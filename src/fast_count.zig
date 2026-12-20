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

const std = @import("std");
const builtin = @import("builtin");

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
};

/// Whether a quote right after byte `c` can open a quoted field.
inline fn opensAfter(c: u8, delimiter: u8) bool {
    return c == delimiter or c == '\n' or c == '"';
}

/// Bit 0 of the "a quote here may open a field" mask for the block at `at`.
/// Only blocks with a quote need it, so it is read here, not carried.
inline fn firstOk(data: []const u8, at: usize, delimiter: u8, after_field_start: bool) u64 {
    return @intFromBool(if (at == 0) after_field_start else opensAfter(data[at - 1], delimiter));
}

/// Count newlines outside quoted fields in `data`, both hypotheses at once.
/// `after_field_start` says whether the byte before `data` lets a quote at
/// data[0] open a field (true at the start of the data).
fn countChunk(data: []const u8, delimiter: u8, after_field_start: bool) ChunkCount {
    var out = ChunkCount{};
    var stray0: u64 = 0;
    var stray1: u64 = 0;
    // Quote state for the "started outside" hypothesis. The other hypothesis
    // is always its complement, so one bit tracks both.
    var carry: u1 = 0;

    // Separate accumulators so the adds do not serialize on one register.
    var out_a: u64 = 0;
    var out_b: u64 = 0;
    var in_a: u64 = 0;
    var in_b: u64 = 0;

    var i: usize = 0;
    // Two blocks per iteration. Each block's quote parity feeds the next, so
    // the pair is still ordered, but the popcounts interleave.
    while (i + 2 * BLOCK <= data.len) : (i += 2 * BLOCK) {
        inline for (0..2) |half| {
            const block: *const [BLOCK]u8 = @ptrCast(data[i + half * BLOCK ..][0..BLOCK]);
            const q = maskOf(block, '"');
            const nl = maskOf(block, '\n');
            if (q == 0) {
                // No quote in this block, so quote state cannot change inside
                // it and every newline is outside a field exactly when the
                // incoming state says so. This is every block of an unquoted
                // file, and it skips the six shift/xor pairs below.
                if (carry == 0) {
                    if (half == 0) out_a += @popCount(nl) else out_b += @popCount(nl);
                } else {
                    if (half == 0) in_a += @popCount(nl) else in_b += @popCount(nl);
                }
            } else {
                const px = prefixXor(q);
                // Newlines outside a quoted field, under each hypothesis.
                const when0 = nl & ~px;
                const when1 = nl & px;
                // Quote state before each byte under "started outside", and
                // the bytes a quote may open a field after.
                const before = (px << 1) ^ (@as(u64, 0) -% @as(u64, carry));
                const ok = ((maskOf(block, delimiter) | nl | q) << 1) | firstOk(data, i + half * BLOCK, delimiter, after_field_start);
                stray0 |= q & ~before & ~ok;
                stray1 |= q & before & ~ok;
                if (carry == 0) {
                    if (half == 0) {
                        out_a += @popCount(when0);
                        in_a += @popCount(when1);
                    } else {
                        out_b += @popCount(when0);
                        in_b += @popCount(when1);
                    }
                } else {
                    if (half == 0) {
                        out_a += @popCount(when1);
                        in_a += @popCount(when0);
                    } else {
                        out_b += @popCount(when1);
                        in_b += @popCount(when0);
                    }
                }
                carry ^= @intCast(@popCount(q) & 1);
            }
        }
    }
    while (i + BLOCK <= data.len) : (i += BLOCK) {
        const block: *const [BLOCK]u8 = @ptrCast(data[i..][0..BLOCK]);
        const q = maskOf(block, '"');
        const nl = maskOf(block, '\n');
        if (q == 0) {
            if (carry == 0) out_a += @popCount(nl) else in_a += @popCount(nl);
        } else {
            const px = prefixXor(q);
            const when0 = nl & ~px;
            const when1 = nl & px;
            const before = (px << 1) ^ (@as(u64, 0) -% @as(u64, carry));
            const ok = ((maskOf(block, delimiter) | nl | q) << 1) | firstOk(data, i, delimiter, after_field_start);
            stray0 |= q & ~before & ~ok;
            stray1 |= q & before & ~ok;
            if (carry == 0) {
                out_a += @popCount(when0);
                in_a += @popCount(when1);
            } else {
                out_a += @popCount(when1);
                in_a += @popCount(when0);
            }
            carry ^= @intCast(@popCount(q) & 1);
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
                if (!tail_ok) {
                    if (in_quote_outside_hyp) stray_tail1 = true else stray_tail0 = true;
                }
                in_quote_outside_hyp = !in_quote_outside_hyp;
            },
            '\n' => {
                if (in_quote_outside_hyp) out.if_inside += 1 else out.if_outside += 1;
            },
            else => {},
        }
    }
    // `carry` started at 0 for this chunk and `in_quote_outside_hyp` carried
    // it through the tail, so it now holds the chunk's own quote parity.
    out.flips_state = in_quote_outside_hyp;
    out.stray_if_outside = stray0 != 0 or stray_tail0;
    out.stray_if_inside = stray1 != 0 or stray_tail1;
    return out;
}

const Worker = struct {
    data: []const u8,
    delimiter: u8,
    after_field_start: bool,
    result: ChunkCount = .{},

    fn run(self: *Worker) void {
        self.result = countChunk(self.data, self.delimiter, self.after_field_start);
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
pub fn countRecords(allocator: Allocator, data: []const u8, has_header: bool, thread_count: usize, delimiter: u8) !?u64 {
    if (data.len == 0) return 0;

    const threads = @max(1, thread_count);
    // Below this, splitting costs more than it saves.
    const min_per_thread = 1 << 20;
    const usable = @min(threads, @max(1, data.len / min_per_thread));

    var newlines: u64 = 0;

    if (usable == 1) {
        const c = countChunk(data, delimiter, true);
        if (c.stray_if_outside) return null;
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
            w.* = .{ .data = data[start..end], .delimiter = delimiter, .after_field_start = start == 0 or opensAfter(data[start - 1], delimiter) };
            handles[i] = try std.Thread.spawn(.{}, Worker.run, .{w});
        }
        for (handles) |h| h.join();

        // One iteration per thread. A record cannot start inside a quoted
        // field, so the first chunk begins outside one.
        var inside = false;
        for (workers) |w| {
            if (if (inside) w.result.stray_if_inside else w.result.stray_if_outside) return null;
            newlines += if (inside) w.result.if_inside else w.result.if_outside;
            if (w.result.flips_state) inside = !inside;
        }
    }

    // A final record with no trailing newline was never counted.
    const unterminated: u64 = if (data[data.len - 1] != '\n') 1 else 0;
    const total = newlines + unterminated;

    if (!has_header) return total;
    return if (total == 0) 0 else total - 1;
}

test "countRecords: plain rows" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n1\n2\n", true, 1, ','));
    try std.testing.expectEqual(@as(?u64, 3), try countRecords(a, "h\n1\n2\n", false, 1, ','));
}

test "countRecords: no trailing newline" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n1\n2", true, 1, ','));
}

test "countRecords: newline inside a quoted field is not a record end" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 1), try countRecords(a, "h\n\"a\nb\"\n", true, 1, ','));
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n\"a\nb\"\nc\n", true, 1, ','));
}

test "countRecords: doubled quotes toggle parity twice" {
    const a = std.testing.allocator;
    // The "" is an escaped quote inside the field, so the field stays open
    // and the newline within it does not end the record.
    try std.testing.expectEqual(@as(?u64, 1), try countRecords(a, "h\n\"a\"\"b\nc\"\n", true, 1, ','));
}

test "countRecords: empty and header-only" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 0), try countRecords(a, "", true, 1, ','));
    try std.testing.expectEqual(@as(?u64, 0), try countRecords(a, "h\n", true, 1, ','));
    try std.testing.expectEqual(@as(?u64, 0), try countRecords(a, "h", true, 1, ','));
}

test "countRecords: CRLF" {
    const a = std.testing.allocator;
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\r\n1\r\n2\r\n", true, 1, ','));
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
    const serial = try countRecords(a, buf.items, true, 1, ',');
    try std.testing.expectEqual(@as(?u64, 20000), serial);
    for ([_]usize{ 2, 3, 4, 8, 12 }) |t| {
        try std.testing.expectEqual(serial, try countRecords(a, buf.items, true, t, ','));
    }
}

test "countRecords: a quote inside an unquoted field defers to the exact scan" {
    const a = std.testing.allocator;
    // Tail path (under one block), mid-field quote, and a doubled one.
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, "h\nx\"y\n2\n", true, 1, ','));
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, "h\nab\"\"c\n2\n", true, 1, ','));
    // Quotes at field starts, after the delimiter given, are fine.
    try std.testing.expectEqual(@as(?u64, 2), try countRecords(a, "h\n1;\"a\nb\"\n2;\"c\"\"d\"\n", true, 1, ';'));
    // The same quote after a comma is a stray one when the delimiter is ';'.
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, "h\n1,\"a\"\n", true, 1, ';'));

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
        try std.testing.expectEqual(@as(?u64, rows), try countRecords(a, buf.items, true, t, ','));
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
            try std.testing.expectEqual(@as(?u64, null), try countRecords(a, copy, true, t, ','));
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
    try std.testing.expectEqual(@as(?u64, null), try countRecords(a, &buf, false, 1, ','));
    // A comma there instead makes it a field start: an empty quoted field.
    buf[63] = ',';
    try std.testing.expectEqual(@as(?u64, 95), try countRecords(a, &buf, false, 1, ','));
}
