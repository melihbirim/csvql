//! Record counting for `SELECT COUNT(*)` with no WHERE, GROUP BY or JOIN.
//!
//! The general scalar-aggregate path splits every row into fields before
//! incrementing a counter it could have incremented from the raw bytes. On a
//! 746 MB file that was 10.6 GB/s where nothing but the record boundaries
//! matter. Counting those directly is memory-bandwidth bound.
//!
//! A record ends at a newline that is not inside a quoted field, so the
//! newline mask has to be filtered by quote state. Quote state is sequential:
//! whether byte N is inside a field depends on every quote before it. The
//! prefix-XOR trick turns that into a few shifts per 64-byte block (the same
//! one `csv.findRecordEndPrefixXor` uses), and `""` needs no special case
//! because two quotes toggle parity twice and land back where they started.
//!
//! Chunks still cannot know whether they begin inside a quote, which is what
//! normally forces this kind of scan to be serial. Instead each chunk carries
//! both answers: for a given block the newlines-outside-quotes mask under
//! "started outside" is `nl & ~px` and under "started inside" is `nl & px`,
//! because the two quote states are exact complements. One pass maintains both
//! counters, and a serial walk over the per-chunk results (one iteration per
//! thread, not per row) picks the right one and threads the parity through.
//!
//! Parity matches csvql's quote rule (a quote opens a quoted field only at the
//! start of a field; inside one, `""` is a quote and a single `"` closes it)
//! only while every quote that parity takes as opening sits at a field start:
//! after a delimiter, a newline, the start of the data, or the quote that
//! just closed (the `""` pair). A quote inside an unquoted field (`x"y`) is
//! literal and would flip parity for the rest of the file, so each chunk
//! also notes, under each hypothesis, whether it saw an opening quote
//! anywhere else; countRecords then returns null and the caller counts with
//! the exact scan. Blocks without a quote skip that check like the rest.
//!
//! The same pass finds the input csvql refuses (wellformed.zig): a quote left
//! open, text after a closing quote, a `\r` that ends no line. The last two
//! are noted under each hypothesis too; the first is the state at the end.

const std = @import("std");
const builtin = @import("builtin");
const file_map = @import("file_map.zig");

const Allocator = std.mem.Allocator;

/// Bytes per SIMD block. 64 keeps each mask in a single u64.
const BLOCK = 64;

inline fn prefixXor(x: u64) u64 {
    var r = x;
    r ^= r << 1;
    r ^= r << 2;
    r ^= r << 4;
    r ^= r << 8;
    r ^= r << 16;
    r ^= r << 32;
    return r;
}

/// Build a bitmask of positions in `block` equal to `needle`, bit 0 = byte 0.
inline fn maskOf(block: *const [BLOCK]u8, needle: u8) u64 {
    const V = @Vector(BLOCK, u8);
    const v: V = block.*;
    const hits = v == @as(V, @splat(needle));
    return @as(u64, @bitCast(hits));
}

/// The counting loop comes in two versions on x86-64. The released programs
/// run on every such chip, so the compiler may use only what the first ones
/// had: no instruction that counts bits, and 16 bytes at a time. `newer` is for
/// chips with AVX2, from about 2013 on, and countRecords asks which it runs on.
/// It is assembly because Zig sets the instructions it may use per build, not
/// per function.
const has_newer = builtin.cpu.arch == .x86_64 and builtin.zig_backend == .stage2_llvm;
/// Whether the compiler may use AVX2 by itself, as in a build for this machine.
const built_newer = has_newer and std.Target.x86.featureSetHas(builtin.cpu.features, .avx2);

const Cpuid = struct { eax: u32, ebx: u32, ecx: u32 };

fn cpuid(leaf: u32) Cpuid {
    var eax: u32 = undefined;
    var ebx: u32 = undefined;
    var ecx: u32 = undefined;
    asm volatile ("cpuid"
        : [eax] "={eax}" (eax),
          [ebx] "={ebx}" (ebx),
          [ecx] "={ecx}" (ecx),
        : [leaf] "{eax}" (leaf),
          [sub] "{ecx}" (@as(u32, 0)),
        : .{ .edx = true });
    return .{ .eax = eax, .ebx = ebx, .ecx = ecx };
}

/// Whether this machine, chip and system, runs the `newer` version.
fn newerCpu() bool {
    if (comptime !has_newer) return false;
    if (cpuid(0).eax < 7) return false;
    const needed = (1 << 23) | (1 << 27) | (1 << 28); // popcnt, xgetbv, AVX
    if (cpuid(1).ecx & needed != needed) return false;
    // The system must keep the wide registers when it switches threads.
    const kept = asm volatile ("xgetbv"
        : [eax] "={eax}" (-> u32),
        : [reg] "{ecx}" (@as(u32, 0)),
        : .{ .edx = true });
    return kept & 6 == 6 and cpuid(7).ebx & (1 << 5) != 0; // AVX2
}

inline fn countBits(comptime newer: bool, x: u64) u64 {
    if (!newer) return @popCount(x);
    return asm ("popcntq %[x], %[n]"
        : [n] "=r" (-> u64),
        : [x] "r" (x),
        : .{ .cc = true });
}

const Masks = struct { quote: u64, newline: u64, cr: u64 };

/// maskOf for the three bytes every block is searched for.
inline fn masksOf(comptime newer: bool, block: *const [BLOCK]u8) Masks {
    if (!newer) return .{ .quote = maskOf(block, '"'), .newline = maskOf(block, '\n'), .cr = maskOf(block, '\r') };
    const wanted = struct {
        const bytes: [96]u8 align(32) = ("\"" ** 32 ++ "\n" ** 32 ++ "\r" ** 32).*;
    };
    var quote: u64 = undefined;
    var newline: u64 = undefined;
    var cr: u64 = undefined;
    var high: u64 = undefined;
    asm volatile (
        \\vmovdqu (%[block]), %%ymm0
        \\vmovdqu 32(%[block]), %%ymm1
        \\vpcmpeqb (%[wanted]), %%ymm0, %%ymm2
        \\vpcmpeqb (%[wanted]), %%ymm1, %%ymm3
        \\vpmovmskb %%ymm2, %[quote:k]
        \\vpmovmskb %%ymm3, %[high:k]
        \\shlq $32, %[high]
        \\orq %[high], %[quote]
        \\vpcmpeqb 32(%[wanted]), %%ymm0, %%ymm2
        \\vpcmpeqb 32(%[wanted]), %%ymm1, %%ymm3
        \\vpmovmskb %%ymm2, %[newline:k]
        \\vpmovmskb %%ymm3, %[high:k]
        \\shlq $32, %[high]
        \\orq %[high], %[newline]
        \\vpcmpeqb 64(%[wanted]), %%ymm0, %%ymm2
        \\vpcmpeqb 64(%[wanted]), %%ymm1, %%ymm3
        \\vpmovmskb %%ymm2, %[cr:k]
        \\vpmovmskb %%ymm3, %[high:k]
        \\shlq $32, %[high]
        \\orq %[high], %[cr]
        \\
    ++
        // The 16-byte code around this is slow while the high halves are in
        // use. A compiler that may use them itself can have values there.
        (if (std.Target.x86.featureSetHas(builtin.cpu.features, .avx)) "" else "vzeroupper")
    : [quote] "=&r" (quote),
      [newline] "=&r" (newline),
      [cr] "=&r" (cr),
      [high] "=&r" (high),
    : [block] "r" (block),
      [wanted] "r" (&wanted.bytes),
    : .{ .xmm0 = true, .xmm1 = true, .xmm2 = true, .xmm3 = true, .cc = true, .memory = true });
    return .{ .quote = quote, .newline = newline, .cr = cr };
}

/// What one chunk contributes, under each hypothesis about its start state.
const ChunkCount = struct {
    /// Newlines outside quotes if the chunk begins outside a quoted field.
    if_outside: u64 = 0,
    /// Newlines outside quotes if the chunk begins inside one.
    if_inside: u64 = 0,
    /// Whether the chunk contains an odd number of quotes, so the caller can
    /// thread the state to the next chunk.
    flips_state: bool = false,
    /// Whether parity, under each hypothesis, opened a quote that is not at
    /// a field start, where csvql reads the quote as a literal byte.
    stray_if_outside: bool = false,
    stray_if_inside: bool = false,
    /// Whether the chunk holds a defect, under each hypothesis.
    bad_if_outside: bool = false,
    bad_if_inside: bool = false,
};

/// Bit i set where byte i+1 of the block at `at` is in `mask`'s class;
/// `next_in` says it of the first byte after the block.
inline fn nextIs(mask: u64, next_in: bool) u64 {
    return (mask >> 1) | (@as(u64, @intFromBool(next_in)) << 63);
}

/// The `\r` of a block that no `\n` follows. The last byte of `data` counts
/// as followed: `tail` is what comes after `data`, or null at the end.
inline fn loneCr(cr: u64, nl: u64, data: []const u8, at: usize, tail: ?u8) u64 {
    if (cr == 0) return 0;
    const next: u8 = if (at + BLOCK < data.len) data[at + BLOCK] else tail orelse '\n';
    return cr & ~nextIs(nl, next == '\n');
}

/// Whether what follows a closing quote may: a delimiter, a line break, the
/// quote of a `""` pair, the end, or spaces before one of those but the quote.
inline fn mayFollowQuote(c: u8, delimiter: u8) bool {
    return c == delimiter or c == '\n' or c == '\r' or c == '"';
}

/// A chunk's `rest` is the data from the chunk's start to the end of the file.
fn quoteMayEndAt(rest: []const u8, at: usize, delimiter: u8) bool {
    if (at + 1 >= rest.len or mayFollowQuote(rest[at + 1], delimiter)) return true;
    const after = @import("wellformed.zig").afterSpaces(rest, at + 1);
    if (after == at + 1) return false;
    return after >= rest.len or (rest[after] != '"' and mayFollowQuote(rest[after], delimiter));
}

/// Whether a quote of `closing` in the block at `at` has something after it
/// that may not be there. `fine` are the bytes that may.
inline fn badClose(closing: u64, fine: u64, rest: []const u8, at: usize, delimiter: u8) bool {
    // A quote that is the block's last byte is always looked at: reading the
    // byte after every block for it cost more.
    var left = closing & ~nextIs(fine, false);
    while (left != 0) : (left &= left - 1) {
        if (!quoteMayEndAt(rest, at + @ctz(left), delimiter)) return true;
    }
    return false;
}

/// Whether a quote right after byte `c` can open a quoted field.
inline fn opensAfter(c: u8, delimiter: u8) bool {
    return c == delimiter or c == '\n' or c == '"';
}

/// Bit 0 of the "a quote here may open a field" mask for the block at `at`.
/// Only blocks with a quote need it, so it is read here, not carried.
inline fn firstOk(data: []const u8, at: usize, delimiter: u8, after_field_start: bool) u64 {
    return @intFromBool(if (at == 0) after_field_start else opensAfter(data[at - 1], delimiter));
}

/// The quotes of `cand`, in the block at `at`, that can open no field. The
/// masks settle all but two kinds: the block's first byte, whose previous byte
/// is in the block before, and a quote after one space at a field's start
/// (simd.opensField). `pre` holds the two bytes before data[0].
inline fn strayQuotes(cand: u64, data: []const u8, at: usize, pre: [2]u8, delimiter: u8, after_field_start: bool) u64 {
    var left = cand;
    while (left != 0) : (left &= left - 1) {
        const pos = at + @ctz(left);
        if (pos == 0 and after_field_start) continue;
        const prev = if (pos >= 1) data[pos - 1] else pre[1];
        if (pos > 0 and opensAfter(prev, delimiter)) continue;
        const prev2 = if (pos >= 2) data[pos - 2] else pre[pos];
        if (prev == ' ' and (prev2 == delimiter or prev2 == '\n')) continue;
        return left; // one settles it
    }
    return 0;
}

/// Whether the newline at data[at] ends a blank line: an empty line, or a
/// lone `\r` before the newline. `pre` holds the two bytes before data[0];
/// pre[1] is '\n' at the start of the data, where a line starts.
fn endsBlankLine(data: []const u8, at: usize, pre: [2]u8) bool {
    const prev = if (at >= 1) data[at - 1] else pre[1];
    if (prev == '\n') return true;
    if (prev != '\r') return false;
    const prev2 = if (at >= 2) data[at - 2] else if (at == 1) pre[1] else pre[0];
    return prev2 == '\n';
}

/// `nl` for the block at `at`, without the newlines that end blank lines,
/// when the file skips them (it has more than one column). A newline can
/// end one only if a newline sits one or two bytes before it; `prev_nl`
/// carries the previous block's newline mask so the first two bytes see
/// across the edge. Each candidate is then checked by reading the bytes.
/// Blank lines are rare, so that is a few shifts per block.
inline fn dropBlankLines(nl: u64, prev_nl: *u64, data: []const u8, at: usize, pre: [2]u8, skip_blank: bool) u64 {
    if (!skip_blank) return nl;
    const p = prev_nl.*;
    prev_nl.* = nl;
    var cand = nl & ((nl << 1) | (p >> 63) | (nl << 2) | (p >> 62));
    if (cand == 0) return nl;
    var out = nl;
    while (cand != 0) : (cand &= cand - 1) {
        const b: u6 = @intCast(@ctz(cand));
        if (endsBlankLine(data, at + b, pre)) out &= ~(@as(u64, 1) << b);
    }
    return out;
}

/// Count newlines outside quoted fields in `data`, both hypotheses at once.
/// `rest` is `data` and what follows it in the file.
/// `after_field_start` says whether the byte before `data` lets a quote at
/// data[0] open a field (true at the start of the data). `mapped` says
/// `data` is a mapped file, whose pages are given back once counted.
fn countChunk(comptime newer: bool, data: []const u8, rest: []const u8, delimiter: u8, after_field_start: bool, pre: [2]u8, skip_blank: bool, mapped: bool) ChunkCount {
    var out = ChunkCount{};
    // Newline mask of the previous block, seeded from the bytes before
    // `data` (bit 63 is the byte just before it).
    var prev_nl: u64 = (@as(u64, @intFromBool(pre[1] == '\n')) << 63) | (@as(u64, @intFromBool(pre[0] == '\n')) << 62);
    var stray0: u64 = 0;
    var stray1: u64 = 0;
    // The same for the defects.
    var bad0 = false;
    var bad1 = false;
    const tail: ?u8 = if (rest.len > data.len) rest[data.len] else null;
    // Quote state for the "started outside" hypothesis. The other hypothesis
    // is always its complement, so one bit tracks both.
    var carry: u1 = 0;

    // Separate accumulators so the adds do not serialize on one register.
    var out_a: u64 = 0;
    var out_b: u64 = 0;
    var in_a: u64 = 0;
    var in_b: u64 = 0;

    var i: usize = 0;
    var release = file_map.Releaser.init(if (mapped) data else &.{}, 0);
    // Two blocks per iteration. Each block's quote parity feeds the next, so
    // the pair is still ordered, but the popcounts interleave.
    while (i + 2 * BLOCK <= data.len) : (i += 2 * BLOCK) {
        release.at(data.ptr + i);
        inline for (0..2) |half| {
            const block: *const [BLOCK]u8 = @ptrCast(data[i + half * BLOCK ..][0..BLOCK]);
            const masks = masksOf(newer, block);
            const q = masks.quote;
            const raw_nl = masks.newline;
            const nl = dropBlankLines(raw_nl, &prev_nl, data, i + half * BLOCK, pre, skip_blank);
            const cr = masks.cr;
            const lone_cr = loneCr(cr, raw_nl, data, i + half * BLOCK, tail);
            if (q == 0) {
                if (lone_cr != 0) {
                    if (carry == 0) bad0 = true else bad1 = true;
                }
                // No quote in this block, so quote state cannot change inside
                // it and every newline is outside a field exactly when the
                // incoming state says so. This is every block of an unquoted
                // file, and it skips the six shift/xor pairs below.
                if (carry == 0) {
                    if (half == 0) out_a += countBits(newer, nl) else out_b += countBits(newer, nl);
                } else {
                    if (half == 0) in_a += countBits(newer, nl) else in_b += countBits(newer, nl);
                }
            } else {
                // Quote state after each byte and before it, under "started
                // outside"; the other hypothesis is the complement. No branch
                // on `carry`, which no predictor can guess.
                const inside = prefixXor(q) ^ (@as(u64, 0) -% @as(u64, carry));
                const before = (inside << 1) | carry;
                const delim = maskOf(block, delimiter);
                const ok = (delim | raw_nl | q) << 1;
                const fine = delim | raw_nl | cr | q;
                // A stray quote settles a hypothesis (countRecords), and the
                // wrong one meets its first within a few fields: no more work
                // for it then.
                if (stray0 == 0) {
                    (if (half == 0) &out_a else &out_b).* += countBits(newer, nl & ~inside);
                    stray0 = strayQuotes(q & ~before & ~ok, data, i + half * BLOCK, pre, delimiter, after_field_start);
                    bad0 = bad0 or (lone_cr & ~inside) != 0 or badClose(q & before, fine, rest, i + half * BLOCK, delimiter);
                }
                if (stray1 == 0) {
                    (if (half == 0) &in_a else &in_b).* += countBits(newer, nl & inside);
                    stray1 = strayQuotes(q & before & ~ok, data, i + half * BLOCK, pre, delimiter, after_field_start);
                    bad1 = bad1 or (lone_cr & inside) != 0 or badClose(q & ~before, fine, rest, i + half * BLOCK, delimiter);
                } else if (stray0 != 0) return .{ .stray_if_outside = true, .stray_if_inside = true };
                carry = @intCast(inside >> 63);
            }
        }
    }
    while (i + BLOCK <= data.len) : (i += BLOCK) {
        const block: *const [BLOCK]u8 = @ptrCast(data[i..][0..BLOCK]);
        const masks = masksOf(newer, block);
        const q = masks.quote;
        const raw_nl = masks.newline;
        const nl = dropBlankLines(raw_nl, &prev_nl, data, i, pre, skip_blank);
        const cr = masks.cr;
        const lone_cr = loneCr(cr, raw_nl, data, i, tail);
        if (q == 0) {
            if (lone_cr != 0) {
                if (carry == 0) bad0 = true else bad1 = true;
            }
            if (carry == 0) out_a += countBits(newer, nl) else in_a += countBits(newer, nl);
        } else {
            const inside = prefixXor(q) ^ (@as(u64, 0) -% @as(u64, carry));
            const before = (inside << 1) | carry;
            const delim = maskOf(block, delimiter);
            const ok = (delim | raw_nl | q) << 1;
            const fine = delim | raw_nl | cr | q;
            // A stray quote settles a hypothesis (countRecords), and the
            // wrong one meets its first within a few fields: no more work
            // for it then.
            if (stray0 == 0) {
                out_a += countBits(newer, nl & ~inside);
                stray0 = strayQuotes(q & ~before & ~ok, data, i, pre, delimiter, after_field_start);
                bad0 = bad0 or (lone_cr & ~inside) != 0 or badClose(q & before, fine, rest, i, delimiter);
            }
            if (stray1 == 0) {
                in_a += countBits(newer, nl & inside);
                stray1 = strayQuotes(q & before & ~ok, data, i, pre, delimiter, after_field_start);
                bad1 = bad1 or (lone_cr & inside) != 0 or badClose(q & ~before, fine, rest, i, delimiter);
            } else if (stray0 != 0) return .{ .stray_if_outside = true, .stray_if_inside = true };
            carry = @intCast(inside >> 63);
        }
    }
    out.if_outside = out_a + out_b;
    out.if_inside = in_a + in_b;

    // Tail shorter than a block: same logic, one byte at a time.
    var in_quote_outside_hyp = carry == 1;
    var tail_ok = firstOk(data, i, delimiter, after_field_start) == 1;
    var stray_tail0 = false;
    var stray_tail1 = false;
    while (i < data.len) : (i += 1) {
        defer tail_ok = opensAfter(data[i], delimiter);
        switch (data[i]) {
            '"' => {
                if (!tail_ok and strayQuotes(1, data, i, pre, delimiter, after_field_start) != 0) {
                    if (in_quote_outside_hyp) stray_tail1 = true else stray_tail0 = true;
                }
                if (!quoteMayEndAt(rest, i, delimiter)) {
                    // It closes a field under the hypothesis that is inside.
                    if (in_quote_outside_hyp) bad0 = true else bad1 = true;
                }
                in_quote_outside_hyp = !in_quote_outside_hyp;
            },
            '\n' => if (!skip_blank or !endsBlankLine(data, i, pre)) {
                if (in_quote_outside_hyp) out.if_inside += 1 else out.if_outside += 1;
            },
            '\r' => if (i + 1 < rest.len and rest[i + 1] != '\n') {
                if (in_quote_outside_hyp) bad1 = true else bad0 = true;
            },
            else => {},
        }
    }
    // `carry` started at 0 for this chunk and `in_quote_outside_hyp` carried
    // it through the tail, so it now holds the chunk's own quote parity.
    out.flips_state = in_quote_outside_hyp;
    out.stray_if_outside = stray0 != 0 or stray_tail0;
    out.stray_if_inside = stray1 != 0 or stray_tail1;
    out.bad_if_outside = bad0;
    out.bad_if_inside = bad1;
    return out;
}

/// countChunk in the version `newer` says.
fn countWith(newer: bool, data: []const u8, rest: []const u8, delimiter: u8, after_field_start: bool, pre: [2]u8, skip_blank: bool, mapped: bool) ChunkCount {
    if (comptime has_newer) {
        if (newer) return countChunk(true, data, rest, delimiter, after_field_start, pre, skip_blank, mapped);
    }
    return countChunk(false, data, rest, delimiter, after_field_start, pre, skip_blank, mapped);
}

const Worker = struct {
    data: []const u8,
    rest: []const u8,
    delimiter: u8,
    after_field_start: bool,
    pre: [2]u8,
    skip_blank: bool,
    mapped: bool,
    newer: bool,
    result: ChunkCount = .{},

    fn run(self: *Worker) void {
        self.result = countWith(self.newer, self.data, self.rest, self.delimiter, self.after_field_start, self.pre, self.skip_blank, self.mapped);
    }
};

/// Number of data records in `data`, excluding the header when `has_header`.
///
/// Counts record-terminating newlines, then adds the final record when the
/// file does not end in one. A file whose last line is empty (trailing
/// newline) contributes no extra record, which is what every other path does.
///
/// Null when a quote sits inside an unquoted field (see the file comment):
/// parity cannot count that file, and the caller must use the exact scan.
/// error.MalformedCsv when the data has a defect; wellformed.explain says
/// which.
///
/// `skip_blank`: blank lines (empty, or a lone `\r`) are not records, as
/// DuckDB reads a file with more than one column. With one column a blank
/// line is a record whose value is empty, and the caller passes false.
///
/// `mapped`: `data` is a read-only file mapping, so its pages may be given
/// back as they are counted. Never true for memory on the heap, which would
/// read as zeros afterwards.
pub fn countRecords(allocator: Allocator, data: []const u8, has_header: bool, thread_count: usize, delimiter: u8, skip_blank: bool, mapped: bool) !?u64 {
    if (data.len == 0) return 0;

    const threads = @max(1, thread_count);
    // Below this, splitting costs more than it saves.
    const min_per_thread = 1 << 20;
    const usable = @min(threads, @max(1, data.len / min_per_thread));

    var newlines: u64 = 0;
    // The data starts a line, as if a newline came before it.
    const start_pre = [2]u8{ 0, '\n' };
    // Asking can take longer than counting a small file.
    const newer = !built_newer and data.len >= 1 << 20 and newerCpu();

    if (usable == 1) {
        const c = countWith(newer, data, data, delimiter, true, start_pre, skip_blank, mapped);
        if (c.stray_if_outside) return null;
        if (c.bad_if_outside or c.flips_state) return error.MalformedCsv;
        newlines = c.if_outside;
    } else {
        const workers = try allocator.alloc(Worker, usable);
        defer allocator.free(workers);
        const handles = try allocator.alloc(std.Thread, usable);
        defer allocator.free(handles);

        const per = data.len / usable;
        for (workers, 0..) |*w, i| {
            const start = i * per;
            const end = if (i == usable - 1) data.len else (i + 1) * per;
            w.* = .{
                .data = data[start..end],
                .rest = data[start..],
                .delimiter = delimiter,
                .after_field_start = start == 0 or opensAfter(data[start - 1], delimiter),
                .pre = if (start == 0) start_pre else .{ if (start >= 2) data[start - 2] else start_pre[1], data[start - 1] },
                .skip_blank = skip_blank,
                .mapped = mapped,
                .newer = newer,
            };
            handles[i] = try @import("platform.zig").spawn(Worker.run, .{w});
        }
        for (handles) |h| h.join();

        // One iteration per thread. A record cannot start inside a quoted
        // field, so the first chunk begins outside one.
        var inside = false;
        var bad = false;
        for (workers) |w| {
            if (if (inside) w.result.stray_if_inside else w.result.stray_if_outside) return null;
            newlines += if (inside) w.result.if_inside else w.result.if_outside;
            bad = bad or if (inside) w.result.bad_if_inside else w.result.bad_if_outside;
            if (w.result.flips_state) inside = !inside;
        }
        if (bad or inside) return error.MalformedCsv;
    }

    // A final record with no trailing newline was never counted, unless it
    // is a blank line (a lone `\r`) the file skips.
    const last = data.len - 1;
    const blank_tail = skip_blank and data[last] == '\r' and (last == 0 or data[last - 1] == '\n');
    const unterminated: u64 = if (data[last] != '\n' and !blank_tail) 1 else 0;
    const total = newlines + unterminated;

    if (!has_header) return total;
    return if (total == 0) 0 else total - 1;
}

test "countRecords: plain rows" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n1\n2\n", true, 1, ',', false, false));
    try std.testing.expectEqual(@as(?u64, 3), try countRecords(a, "h\n1\n2\n", false, 1, ',', false, false));
}

test "countRecords: no trailing newline" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n1\n2", true, 1, ',', false, false));
}

test "countRecords: newline inside a quoted field is not a record end" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 1), try countRecords(a, "h\n\"a\nb\"\n", true, 1, ',', false, false));
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n\"a\nb\"\nc\n", true, 1, ',', false, false));
}

test "countRecords: doubled quotes toggle parity twice" {
    const a = std.testing.allocator;
    // The "" is an escaped quote inside the field, so the field stays open
    // and the newline within it does not end the record.
    try std.testing.expectEqual(@as(?u64, 1), try countRecords(a, "h\n\"a\"\"b\nc\"\n", true, 1, ',', false, false));
}

test "countRecords: empty and header-only" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 0), try countRecords(a, "", true, 1, ',', false, false));
    try std.testing.expectEqual(@as(?u64, 0), try countRecords(a, "h\n", true, 1, ',', false, false));
    try std.testing.expectEqual(@as(?u64, 0), try countRecords(a, "h", true, 1, ',', false, false));
}

test "countRecords: CRLF" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\r\n1\r\n2\r\n", true, 1, ',', false, false));
}

test "countRecords: parallel agrees with serial across block boundaries" {
    const a = std.testing.allocator;
    var buf = std.ArrayList(u8){};
    defer buf.deinit(a);
    try buf.appendSlice(a, "h\n");
    // Long enough to cross many 64-byte blocks and several chunks, with a
    // quoted embedded newline every few rows so quote state straddles both.
    for (0..20000) |i| {
        if (i % 7 == 0) {
            try buf.appendSlice(a, "\"x\ny\",2\n");
        } else {
            try buf.appendSlice(a, "aaaaaaaaaaaaaaaaaaaa,1\n");
        }
    }
    const serial = try countRecords(a, buf.items, true, 1, ',', false, false);
    try std.testing.expectEqual(@as(?u64, 20000), serial);
    for ([_]usize{ 2, 3, 4, 8, 12 }) |t| {
        try std.testing.expectEqual(serial, try countRecords(a, buf.items, true, t, ',', false, false));
    }
}

test "countRecords: a quote inside an unquoted field defers to the exact scan" {
    const a = std.testing.allocator;
    // Tail path (under one block), mid-field quote, and a doubled one.
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, "h\nx\"y\n2\n", true, 1, ',', false, false));
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, "h\nab\"\"c\n2\n", true, 1, ',', false, false));
    // Quotes at field starts, after the delimiter given, are fine.
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n1;\"a\nb\"\n2;\"c\"\"d\"\n", true, 1, ';', false, false));
    // The same quote after a comma is a stray one when the delimiter is ';'.
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, "h\n1,\"a\"\n", true, 1, ';', false, false));

    // Block path and every hypothesis: put one stray quote at each offset of
    // a multi-MB buffer whose quoted fields carry newlines, and count with
    // several threads.
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(a);
    try buf.appendSlice(a, "h\n");
    var rows: u64 = 0;
    while (buf.items.len < 5 << 20) : (rows += 1) {
        try buf.appendSlice(a, if (rows % 3 == 0) "1,\"multi\nline\",x\n" else "22,plain,yy\n");
    }
    for ([_]usize{ 1, 3, 4 }) |t| {
        try std.testing.expectEqual(@as(?u64, rows), try countRecords(a, buf.items, true, t, ',', false, false));
    }
    // Plant `p"q` in an unquoted field at a few places, including inside
    // the second and last thread's chunk.
    const marks = [_]usize{ 100, buf.items.len / 2 + 7, buf.items.len - 40 };
    // A lone quote flips parity for the rest of the file; a doubled one
    // (`pl""n`) does not, so only the check at the quote itself sees it.
    for (marks) |at| for ([_]usize{ 1, 2 }) |width| {
        var copy = try a.dupe(u8, buf.items);
        defer a.free(copy);
        // Find the next "plain" field and turn its middle bytes into quotes.
        const p = std.mem.indexOfPos(u8, copy, at, "plain").?;
        @memset(copy[p + 2 ..][0..width], '"');
        for ([_]usize{ 1, 3, 4 }) |t| {
            try std.testing.expectEqual(@as(?u64, null), try countRecords(a, copy, true, t, ',', false, false));
        }
    };
}

test "countRecords: a stray quote at a block's first byte is still seen" {
    const a = std.testing.allocator;
    // The quote pair sits at bytes 64-65, right after an `a`, so whether it
    // may open a field comes from the previous block's last byte. It is
    // doubled so parity alone never notices it.
    var buf: [256]u8 = undefined;
    @memset(buf[0..64], 'a');
    @memcpy(buf[64..68], "\"\"b\n");
    var i: usize = 68;
    while (i < buf.len) : (i += 2) @memcpy(buf[i..][0..2], "c\n");
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, &buf, false, 1, ',', false, false));
    // A comma there instead makes it a field start: an empty quoted field.
    buf[63] = ',';
    buf[66] = ','; // text may not follow its closing quote
    try std.testing.expectEqual(@as(?u64, 95), try countRecords(a, &buf, false, 1, ',', false, false));
}

/// Byte-at-a-time count for the tests: records end at a newline outside
/// quotes, blank lines (empty or a lone `\r`) are skipped when asked, and a
/// final record without a newline counts unless it is blank.
fn referenceCount(data: []const u8, skip_blank: bool) u64 {
    var n: u64 = 0;
    var in_quote = false;
    var line_start: usize = 0;
    for (data, 0..) |c, i| {
        if (c == '"') in_quote = !in_quote;
        if (c == '\n' and !in_quote) {
            const line = data[line_start..i];
            const blank = line.len == 0 or (line.len == 1 and line[0] == '\r');
            if (!(skip_blank and blank)) n += 1;
            line_start = i + 1;
        }
    }
    const rest = data[line_start..];
    const blank_rest = rest.len == 0 or (rest.len == 1 and rest[0] == '\r');
    if (rest.len > 0 and !(skip_blank and blank_rest)) n += 1;
    return n;
}

test "countRecords: blank lines are skipped when asked, on every block and chunk offset" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 3), try countRecords(a, "\n1,2\n\n3,4\n\n\n5,6\n", false, 1, ',', true, false));
    try std.testing.expectEqual(@as(?u64, 7), try countRecords(a, "\n1,2\n\n3,4\n\n\n5,6\n", false, 1, ',', false, false));
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "1,2\r\n\r\n3,4\r\n\r", false, 1, ',', true, false));
    // A CRLF blank line right after the header, where data starts.
    try std.testing.expectEqual(@as(?u64, 1), try countRecords(a, "\r\n1,2\r\n", false, 1, ',', true, false));
    // A blank line inside a quoted field is part of the field.
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "1,\"x\n\ny\"\n2,3\n", false, 1, ',', true, false));

    var prng = std.Random.DefaultPrng.init(11);
    const r = prng.random();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(a);
    for (0..6) |round| {
        buf.clearRetainingCapacity();
        const crlf = round % 2 == 1;
        const eol: []const u8 = if (crlf) "\r\n" else "\n";
        while (buf.items.len < 3 << 20) {
            switch (r.uintLessThan(u8, 20)) {
                0 => for (0..r.uintLessThan(usize, 3) + 1) |_| try buf.appendSlice(a, eol),
                1 => try buf.print(a, "{d},\"q\n{s}z\"{s}", .{ r.int(u16), eol, eol }),
                // Rows of every length, so newlines land on every offset.
                else => {
                    try buf.print(a, "{d},", .{r.int(u32)});
                    try buf.appendNTimes(a, 'p', r.uintLessThan(usize, 70));
                    try buf.appendSlice(a, eol);
                },
            }
        }
        if (round >= 4) try buf.appendSlice(a, if (crlf) "\r" else "\n\n");
        for ([_]bool{ true, false }) |skip| {
            const want = referenceCount(buf.items, skip);
            for ([_]usize{ 1, 3, 4, 7 }) |t| {
                try std.testing.expectEqual(@as(?u64, want), try countRecords(a, buf.items, false, t, ',', skip, false));
            }
        }
    }
}

test "countChunk: a blank line at the chunk start sees the bytes before the chunk" {
    // 128 bytes so the block loops, not the tail, read the first newline.
    var lf: [128]u8 = undefined;
    @memset(&lf, 'a');
    lf[0] = '\n'; // blank if the chunk starts a line
    lf[127] = '\n';
    var crlf = lf;
    crlf[0] = '\r';
    crlf[1] = '\n'; // blank if the chunk starts a line
    const cases = [_]struct { data: []const u8, pre: [2]u8, want: u64 }{
        .{ .data = &lf, .pre = .{ 'x', '\n' }, .want = 1 },
        .{ .data = &lf, .pre = .{ '\n', '\r' }, .want = 1 },
        .{ .data = &lf, .pre = .{ 'x', '\r' }, .want = 2 },
        .{ .data = &lf, .pre = .{ 'x', 'y' }, .want = 2 },
        .{ .data = &crlf, .pre = .{ 'x', '\n' }, .want = 1 },
        .{ .data = &crlf, .pre = .{ '\n', 'y' }, .want = 2 },
    };
    for (cases) |c| {
        try std.testing.expectEqual(c.want, countChunk(false, c.data, c.data, ',', true, c.pre, true, false).if_outside);
        try std.testing.expectEqual(@as(u64, 2), countChunk(false, c.data, c.data, ',', true, c.pre, false, false).if_outside);
    }
}

test "countChunk: the version for newer x86-64 chips finds the same" {
    // Called directly: a build for this machine may not pick it.
    if (comptime !has_newer) return error.SkipZigTest;
    if (!newerCpu()) return error.SkipZigTest;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    var buf: [1000]u8 = undefined;
    const pre = [2]u8{ 0, '\n' };
    for ([_][]const u8{ "abcdefg,,\n", "ab,\r\n", "a,\"\"\n", "a \",\r\n", "\n\n\r\"" }) |bytes| {
        for (0..2000) |round| {
            const all = buf[0..r.intRangeAtMost(usize, 0, buf.len)];
            for (all) |*b| b.* = bytes[r.uintLessThan(usize, bytes.len)];
            const data = all[0..r.intRangeAtMost(usize, 0, all.len)];
            const skip_blank = round % 2 == 0;
            try std.testing.expectEqual(
                countChunk(false, data, all, ',', true, pre, skip_blank, false),
                countChunk(true, data, all, ',', true, pre, skip_blank, false),
            );
        }
    }
}

test "countRecords: a mapped file counts the same with its pages given back" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(a);
    // Several release steps per thread; quoted newlines and blank lines keep
    // the reads of bytes before a block in play.
    var i: usize = 0;
    while (buf.items.len < 70 << 20) : (i += 1) {
        try buf.appendSlice(a, if (i % 5 == 0) "1,\"multi\n\nline\"\n" else if (i % 7 == 0) "\n" else "22,a plain value of some length to fill the file\n");
    }
    const f = try tmp.dir.createFile("m.csv", .{ .read = true });
    defer f.close();
    try f.writeAll(buf.items);
    const data = try file_map.map(f, buf.items.len);
    defer file_map.unmap(data);
    const want = referenceCount(buf.items, true);
    for ([_]usize{ 1, 3 }) |t| {
        try std.testing.expectEqual(@as(?u64, want), try countRecords(a, data, false, t, ',', true, true));
    }
    try std.testing.expectEqualSlices(u8, buf.items, data);
}
