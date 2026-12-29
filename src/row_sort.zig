//! Full sorts of rows held in memory: the JOIN path's ORDER BY and the
//! parallel multi-key sort with text keys. Rows carry their keys' 8-byte
//! prefixes, so most comparisons read nothing else; workers sort their own
//! runs and the runs are merged and formatted in parallel.
const std = @import("std");
const parser = @import("parser.zig");
const csv = @import("csv.zig");
const fast_sort = @import("fast_sort.zig");
const simd = @import("simd.zig");
const TextCode = @import("text_code.zig").TextCode;
const Allocator = std.mem.Allocator;

/// One ORDER BY key. `col_idx` is where its producer finds the value.
pub const Key = struct {
    col_idx: usize,
    order: parser.SortOrder,
    nulls_first: bool = false,
    /// The output column is text in DuckDB's typing (a text column, a text
    /// MIN/MAX, SUBSTR or STRFTIME): compare strings, never numbers.
    text: bool = false,
    /// For a text key: its values as numbers, which tell more of them apart
    /// than their first 8 bytes.
    code: ?*const TextCode = null,
};

/// A row kept for a full sort, in 32 bytes: its first two keys' 8-byte
/// prefixes (`kv`), its place in input order with their flags (`meta`),
/// and its keys (`blob`). What it writes sits just before the blob, read
/// by its Source: pointer-sized words (`word`: its record in the mapped
/// input, found again as it is written, or the Source's data), or its
/// output record (`stored`). The sort moves rows, so the bytes it does not
/// compare stay out of them.
///
/// `blob` holds, for key 2, an 8-byte prefix and a flags byte; then for
/// every key its length (putLen) and its bytes, except a key whose text
/// code gives them back. Most comparisons read `kv` alone; ties on it read
/// the blob, never the input.
pub const Row = struct {
    /// Keys 0 and 1 as 8 bytes each (fastKey).
    kv: [2]u64 = .{ 0, 0 },
    /// Bits 0-59: place in input order. Bits 60 + 2i and 61 + 2i, for key
    /// i < 2: `kv[i]` holds key i (ok); equal `kv[i]` means equal key i
    /// (exact: a number, NULL, or text of up to 8 bytes with no NUL: its
    /// prefix is all of it).
    meta: u64,
    blob: [*]const u8,

    const fast_keys = 3;
    /// Keys whose prefix is in the row; the rest of the first fast_keys
    /// have theirs in the blob.
    const inline_keys = 2;
    const seq_mask: u64 = (1 << 60) - 1;

    fn okBit(i: usize) u64 {
        return @as(u64, 1) << @intCast(60 + 2 * i);
    }
    fn exactBit(i: usize) u64 {
        return @as(u64, 1) << @intCast(61 + 2 * i);
    }

    const Fast = struct { v: u64, ok: bool, exact: bool };

    /// Room for the bytes of keys that only their code holds (key).
    pub const KeyText = [fast_keys][TextCode.max_text]u8;

    pub fn seq(self: Row) u64 {
        return self.meta & seq_mask;
    }

    /// A key's 8 bytes. A NULL goes first or last as the key says, whatever
    /// DESC is (as keyOrder); a number is its order-preserving bit pattern,
    /// which no NULL value shares; text is its code (Key.code) or its first 8
    /// bytes, which order it unless they are equal. A value of a number key that is not a
    /// number compares by bytes in keyOrder, so it has none.
    fn fastKey(k: Key, v: []const u8) Fast {
        if (v.len == 0) return .{ .v = if (k.nulls_first) 0 else std.math.maxInt(u64), .ok = true, .exact = true };
        const desc = k.order == .desc;
        if (k.text) {
            if (k.code) |c| {
                const x = c.code(v);
                return .{ .v = if (desc) TextCode.max + 1 - x.n else x.n, .ok = true, .exact = x.exact };
            }
            var buf = [_]u8{0} ** 8;
            const n = @min(v.len, 8);
            @memcpy(buf[0..n], v[0..n]);
            const p = std.mem.readInt(u64, &buf, .big);
            // NULL takes 0 and all ones: a text value with those bytes is
            // not exact, so the two never compare equal on `kv` alone.
            const whole = v.len <= 8 and std.mem.indexOfScalar(u8, v, 0) == null and p != std.math.maxInt(u64);
            return .{ .v = if (desc) ~p else p, .ok = true, .exact = whole };
        }
        const num = simd.sortNumber(v);
        if (std.math.isNan(num)) return .{ .v = 0, .ok = false, .exact = false };
        return .{ .v = fast_sort.multiKeyValue(num, desc), .ok = true, .exact = true };
    }

    /// Codes for a sort by several keys (group_table.Parts): `codes[i]` is
    /// fastKey's prefix of key i's value, or a place after every number for a
    /// value of a number key that is not one. Rows whose codes are all equal
    /// are compared by value.
    ///
    /// Values with equal codes that are not exact can differ, and then the next
    /// key's codes must not decide. Such a value goes after the exact one with
    /// its code, if there is one (TextCode), so the next codes are the last
    /// there are, or the first if key i is descending.
    pub const Codes = struct {
        /// What the codes after an inexact one are.
        rest: ?u64 = null,

        pub fn next(self: *Codes, k: Key, v: []const u8) u64 {
            if (self.rest) |r| return r;
            const f = fastKey(k, v);
            if (!f.ok or !f.exact) self.rest = if (k.order == .desc) 0 else std.math.maxInt(u64);
            if (f.ok) return f.v;
            return if (k.order == .desc) 1 else std.math.maxInt(u64) - 1;
        }

        /// next, for a value whose text is that of the number `v`.
        pub fn nextNumber(self: *Codes, k: Key, v: f64) u64 {
            return self.rest orelse numberCode(k, v);
        }
    };

    /// fastKey's prefix of a value whose text is that of the number `v`.
    fn numberCode(k: Key, v: f64) u64 {
        return fast_sort.multiKeyValue(if (std.math.isNan(v)) std.math.inf(f64) else v, k.order == .desc);
    }

    /// Bytes of the blob's prefix part for `n` keys.
    fn headLen(n: usize) usize {
        return 9 * (@as(usize, @min(n, fast_keys)) -| inline_keys);
    }

    /// The bytes of key `i`, whose prefix is `f`, are not in the blob: its
    /// code gives them back.
    inline fn coded(keys: []const Key, i: usize, f: Fast) bool {
        return f.exact and if (keys[i].code) |c| c.hasText() else false;
    }

    /// A row's keys before they have a place in memory: `len` bytes.
    pub const Packed = struct {
        vals: []const []const u8,
        fast: [fast_keys]Fast,
        /// Bit i: key i is not in the blob (coded).
        skip: u8,
        len: usize,
    };

    pub fn pack(keys: []const Key, vals: []const []const u8) Packed {
        var p = Packed{ .vals = vals, .fast = undefined, .skip = 0, .len = headLen(keys.len) };
        for (keys, vals, 0..) |k, v, i| {
            if (i < fast_keys) {
                p.fast[i] = fastKey(k, v);
                if (coded(keys, i, p.fast[i])) {
                    p.skip |= @as(u8, 1) << @intCast(i);
                    continue;
                }
            }
            p.len += lenSize(v.len) + v.len;
        }
        return p;
    }

    /// A row of key values `vals` (one per key) at input place `at`, its
    /// blob allocated from `a` after `words` words (setWord).
    pub fn init(a: Allocator, words: usize, keys: []const Key, vals: []const []const u8, at: u64) !Row {
        const p = pack(keys, vals);
        const buf = try a.alloc(u8, 8 * words + p.len);
        return initIn(buf[8 * words ..], p, at);
    }

    /// As init, with the output values that are not keys, `rest`, before
    /// the blob (restFirst): each its length and its bytes, then their total
    /// length (putLenBack). The keys are not copied twice.
    pub fn initRest(a: Allocator, keys: []const Key, vals: []const []const u8, at: u64, rest: []const []const u8) !Row {
        const p = pack(keys, vals);
        var n: usize = 0;
        for (rest) |v| n += lenSize(v.len) + v.len;
        const buf = try a.alloc(u8, n + lenSize(n) + p.len);
        var pos: usize = 0;
        for (rest) |v| pos += putText(buf[pos..], v);
        putLenBack(buf[n..][0..lenSize(n)], n);
        return initIn(buf[n + lenSize(n) ..], p, at);
    }

    /// A copy, made in `a`, of a row made with initRest.
    pub fn dupeRest(self: Row, a: Allocator, keys: []const Key) !Row {
        const from = self.restFirst();
        const blob = self.blobBytes(keys);
        const before_blob = @intFromPtr(self.blob) - @intFromPtr(from);
        const copy = try a.dupe(u8, from[0 .. before_blob + blob.len]);
        var r = self;
        r.blob = copy.ptr + before_blob;
        return r;
    }

    /// Word `i` before the blob: its Source's data for the row.
    pub fn word(self: Row, i: usize) ?*const anyopaque {
        const p = self.blob - 8 * (i + 1);
        return @ptrFromInt(std.mem.readInt(usize, p[0..@sizeOf(usize)], .little));
    }

    /// Set word `i` of a row made with init (or whose blob has the room).
    pub fn setWord(self: Row, i: usize, v: ?*const anyopaque) void {
        const p: [*]u8 = @constCast(self.blob - 8 * (i + 1));
        std.mem.writeInt(usize, p[0..@sizeOf(usize)], @intFromPtr(v), .little);
    }

    /// Where the row's record starts in the mapped input: word 0
    /// (LineSource, JoinLineSource).
    pub fn line(self: Row) [*]const u8 {
        return @ptrCast(self.word(0).?);
    }

    /// As init, the blob written to `blob` (`p.len` bytes).
    pub fn initIn(blob: []u8, p: Packed, at: u64) Row {
        var r = Row{ .meta = at, .blob = blob.ptr };
        var pos: usize = 0;
        for (p.fast[0..@min(p.vals.len, fast_keys)], 0..) |f, i| {
            if (i < inline_keys) {
                r.kv[i] = f.v;
                if (f.ok) r.meta |= okBit(i);
                if (f.exact) r.meta |= exactBit(i);
            } else {
                std.mem.writeInt(u64, blob[pos..][0..8], f.v, .little);
                blob[pos + 8] = @as(u8, @intFromBool(f.ok)) | @as(u8, @intFromBool(f.exact)) << 1;
                pos += 9;
            }
        }
        for (p.vals, 0..) |v, i| {
            if (i < fast_keys and p.skip >> @intCast(i) & 1 != 0) continue;
            pos += putText(blob[pos..], v);
        }
        return r;
    }

    /// Key `i`'s 8-byte prefix and its ok and exact flags.
    inline fn prefix(self: Row, i: usize) Fast {
        if (i < inline_keys) return .{ .v = self.kv[i], .ok = self.meta & okBit(i) != 0, .exact = self.meta & exactBit(i) != 0 };
        const p = self.blob + 9 * (i - inline_keys);
        return .{ .v = std.mem.readInt(u64, p[0..8], .little), .ok = p[8] & 1 != 0, .exact = p[8] & 2 != 0 };
    }

    /// Whether a row whose first key is the value `v` surely sorts after this one.
    pub fn firstKeyBefore(self: Row, keys: []const Key, v: []const u8) bool {
        const f = fastKey(keys[0], v);
        return f.ok and self.prefix(0).ok and f.v > self.prefix(0).v;
    }

    /// firstKeyBefore for a value whose text is that of the number `v`.
    pub fn firstKeyBeforeNumber(self: Row, keys: []const Key, v: f64) bool {
        if (keys[0].text or !self.prefix(0).ok) return false;
        return numberCode(keys[0], v) > self.prefix(0).v;
    }

    /// Key `i`'s value, written to `buf` if only its code holds it.
    pub fn key(self: Row, keys: []const Key, i: usize, buf: *KeyText) []const u8 {
        if (i < fast_keys) {
            const f = self.prefix(i);
            if (coded(keys, i, f)) {
                if (f.v == 0 or f.v == std.math.maxInt(u64)) return ""; // NULL (fastKey)
                return keys[i].code.?.text(if (keys[i].order == .desc) TextCode.max + 1 - f.v else f.v, &buf[i]);
            }
        }
        var p = self.blob + headLen(keys.len);
        for (0..i) |j| {
            if (j < fast_keys and coded(keys, j, self.prefix(j))) continue;
            _ = takeText(&p);
        }
        return takeText(&p);
    }

    /// The row's whole blob, for copying it.
    pub fn blobBytes(self: Row, keys: []const Key) []const u8 {
        var p = self.blob + headLen(keys.len);
        for (0..keys.len) |j| {
            if (j < fast_keys and coded(keys, j, self.prefix(j))) continue;
            _ = takeText(&p);
        }
        return self.blob[0 .. @intFromPtr(p) - @intFromPtr(self.blob)];
    }

    /// RowSortCtx's order: per key, its prefixes where they decide, else
    /// NULLs (empty) first or last as the key says, numbers by value when
    /// both are (never for a text key), else bytes. Numbers are parsed only
    /// where the prefixes do not decide, rather than kept in every row.
    pub fn order(keys: []const Key, a: Row, b: Row) std.math.Order {
        for (0..keys.len) |i| {
            if (i < fast_keys) {
                const fa = a.prefix(i);
                const fb = b.prefix(i);
                if (fa.ok and fb.ok) {
                    if (fa.v != fb.v) return std.math.order(fa.v, fb.v);
                    if (fa.exact and fb.exact) continue;
                }
            }
            const o = storedOrder(keys, i, a, b);
            if (o != .eq) return o;
        }
        return .eq;
    }

    fn storedOrder(keys: []const Key, i: usize, a: Row, b: Row) std.math.Order {
        @branchHint(.unlikely);
        var at: KeyText = undefined;
        var bt: KeyText = undefined;
        return valueOrder(keys[i], a.key(keys, i, &at), b.key(keys, i, &bt));
    }

    pub fn valueOrder(k: Key, av: []const u8, bv: []const u8) std.math.Order {
        if ((av.len == 0) != (bv.len == 0)) return if ((av.len == 0) == k.nulls_first) .lt else .gt;
        if (av.len == 0) return .eq;
        const an = if (k.text) std.math.nan(f64) else simd.sortNumber(av);
        const bn = if (k.text) std.math.nan(f64) else simd.sortNumber(bv);
        const o: std.math.Order = if (!std.math.isNan(an) and !std.math.isNan(bn))
            std.math.order(an, bn)
        else
            std.mem.order(u8, av, bv);
        return if (k.order == .desc) o.invert() else o;
    }

    /// The order, then input order: a total order, so an unstable sort
    /// gives the stable sort's result.
    fn before(keys: []const Key, a: Row, b: Row) bool {
        return switch (order(keys, a, b)) {
            .lt => true,
            .gt => false,
            .eq => a.seq() < b.seq(),
        };
    }

    pub fn sort(keys: []const Key, rows: []Row) void {
        if (rows.len < 2) return;
        for (1..rows.len) |i| {
            if (!before(keys, rows[i - 1], rows[i])) break;
        } else return; // in order already
        sortBy(keys, rows, 0);
    }

    /// Sort rows that tie on the keys before key `from`: by the prefixes of
    /// key `from`, then, among rows those say are equal, by the next key or,
    /// past the last, by place in the input. A radix sort in place, which
    /// compares only the last few rows of a bucket.
    fn sortBy(keys: []const Key, rows: []Row, from: usize) void {
        var by = from;
        while (true) {
            if (rows.len <= 48) return std.sort.pdq(Row, rows, keys, before);
            var lo: u64 = std.math.maxInt(u64);
            var hi: u64 = 0;
            if (by == keys.len) {
                for (rows) |r| {
                    lo = @min(lo, r.seq());
                    hi = @max(hi, r.seq());
                }
            } else if (by < inline_keys) {
                var flags = okBit(by) | exactBit(by);
                for (rows) |r| {
                    lo = @min(lo, r.kv[by]);
                    hi = @max(hi, r.kv[by]);
                    flags &= r.meta;
                }
                // A prefix that decides nothing, or rows all alike on it
                // whose bytes may differ: compare them.
                if (flags & okBit(by) == 0) return std.sort.pdq(Row, rows, keys, before);
                if (lo == hi) {
                    if (flags & exactBit(by) == 0) return std.sort.pdq(Row, rows, keys, before);
                    by += 1;
                    continue;
                }
            } else return std.sort.pdq(Row, rows, keys, before);
            if (lo == hi) return; // one place in the input: at most one row

            const Bucket = struct {
                by: usize,
                n_keys: usize,
                lo: u64,
                shift: u6,
                inline fn of(b: @This(), r: Row) usize {
                    const v = if (b.by == b.n_keys) r.seq() else r.kv[b.by];
                    return @intCast((v - b.lo) >> b.shift);
                }
            };
            const width = 64 - @as(usize, @clz(hi - lo));
            const bucket = Bucket{ .by = by, .n_keys = keys.len, .lo = lo, .shift = @intCast(width -| 8) };
            var heads = [_]usize{0} ** 256;
            var ends: [256]usize = undefined;
            for (rows) |r| heads[bucket.of(r)] += 1;
            var sum: usize = 0;
            for (&heads, &ends) |*h, *e| {
                const n = h.*;
                h.* = sum;
                sum += n;
                e.* = sum;
            }
            // Take the row at a bucket's head to its bucket, the one there to
            // its own, and so on until one belongs where the first was.
            for (0..256) |b| {
                while (heads[b] < ends[b]) {
                    var r = rows[heads[b]];
                    while (true) {
                        const to = bucket.of(r);
                        if (to == b) break;
                        std.mem.swap(Row, &r, &rows[heads[to]]);
                        heads[to] += 1;
                    }
                    rows[heads[b]] = r;
                    heads[b] += 1;
                }
            }
            var start: usize = 0;
            for (ends) |e| {
                if (e - start > 1) sortBy(keys, rows[start..e], by);
                start = e;
            }
            return;
        }
    }

    /// The output values of a row whose word 0 points to them (ValuesSource).
    pub fn values(self: Row, n: usize) []const []const u8 {
        const p: [*]const []const u8 = @ptrCast(@alignCast(self.word(0).?));
        return p[0..n];
    }

    /// The first of the values a row made by initRest keeps; restNext
    /// gives each in turn.
    pub fn restFirst(self: Row) [*]const u8 {
        const n = (self.blob - 1)[0];
        if (n < long_len) return self.blob - 1 - n;
        return self.blob - 5 - std.mem.readInt(u32, (self.blob - 5)[0..4], .little);
    }

    /// The value at `p` (from restFirst), and `p` moved to the next.
    pub fn restNext(p: *[*]const u8) []const u8 {
        return takeText(p);
    }

    /// The row's record in `data` (the mapped input `line` points into):
    /// from `line` to the record's end, less a trailing CR.
    pub fn record(self: Row, data: []const u8, delimiter: u8) []const u8 {
        const start = @intFromPtr(self.line()) - @intFromPtr(data.ptr);
        var end = csv.findRecordEnd(data, start, delimiter) orelse data.len;
        if (end > start and data[end - 1] == '\r') end -= 1;
        return data[start..end];
    }
};

// A length in a row is one byte, or, from `long_len` up, that and 4 more.
const long_len = 255;

pub fn lenSize(n: usize) usize {
    return if (n < long_len) 1 else 5;
}

/// Write `v`'s length and bytes to `buf`; how many bytes that took.
pub fn putText(buf: []u8, v: []const u8) usize {
    const n = lenSize(v.len);
    if (n == 1) {
        buf[0] = @intCast(v.len);
    } else {
        buf[0] = long_len;
        std.mem.writeInt(u32, buf[1..5], @intCast(v.len), .little);
    }
    @memcpy(buf[n..][0..v.len], v);
    return n + v.len;
}

/// The value putText wrote at `p`, and `p` moved past it.
pub fn takeText(p: *[*]const u8) []const u8 {
    const short = p.*[0];
    const len: usize = if (short < long_len) short else std.mem.readInt(u32, p.*[1..5], .little);
    const v = p.*[lenSize(len)..][0..len];
    p.* += lenSize(len) + len;
    return v;
}

/// Write a length to be read from its end back.
fn putLenBack(buf: []u8, n: usize) void {
    buf[buf.len - 1] = if (buf.len == 1) @intCast(n) else long_len;
    if (buf.len > 1) std.mem.writeInt(u32, buf[0..4], @intCast(n), .little);
}

/// How rows are written: `write` appends a row's output record to `buf`.
pub const Source = struct {
    ctx: *const anyopaque,
    write: *const fn (ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void,
    /// Word 0 of a row is its record in the mapped input (Row.line), which
    /// the merge asks for ahead of time (writeMergedRuns).
    lines: bool = false,
};

/// A writing thread's buffers, reused from row to row.
pub const Scratch = struct {
    gpa: Allocator,
    splitter: simd.FieldSplitter,
    unescape: std.heap.ArenaAllocator,
    vals: std.ArrayListUnmanaged([]const u8) = .empty,
    out: std.ArrayListUnmanaged([]const u8) = .empty,
    key_text: Row.KeyText = undefined,

    pub fn init(gpa: Allocator) Scratch {
        return .{ .gpa = gpa, .splitter = simd.FieldSplitter.init(gpa), .unescape = std.heap.ArenaAllocator.init(gpa) };
    }

    pub fn deinit(self: *Scratch) void {
        self.splitter.deinit();
        self.unescape.deinit();
        self.vals.deinit(self.gpa);
        self.out.deinit(self.gpa);
    }

    /// `line` split into fields with `""` pairs unescaped, as the workers
    /// split it; valid until the next call.
    pub fn split(self: *Scratch, line: []const u8, delimiter: u8) ![][]const u8 {
        _ = self.unescape.reset(.retain_capacity);
        const rec = try self.splitter.split(line, delimiter);
        simd.unescapeSplitFields(self.unescape.allocator(), line, rec);
        return rec;
    }
};

/// Rows whose word 0 points to their `n` output values.
pub const ValuesSource = struct {
    n: usize,
    writer: *const csv.RecordWriter,

    pub fn source(self: *const ValuesSource) Source {
        return .{ .ctx = self, .write = write };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const ValuesSource = @ptrCast(@alignCast(ctx));
        try self.writer.appendRecord(buf, s.gpa, row.values(self.n));
    }
};

/// Where an output column's value is in a row made by initRest: key `idx`,
/// or the next of its other values.
pub const Slot = union(enum) { key: usize, rest };

/// Rows made by initRest: their output values are kept, so writing them
/// reads nothing of the input. `slots` has one per output column.
pub const KeptSource = struct {
    slots: []const Slot,
    keys: []const Key,
    writer: *const csv.RecordWriter,

    pub fn source(self: *const KeptSource) Source {
        return .{ .ctx = self, .write = write };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const KeptSource = @ptrCast(@alignCast(ctx));
        try s.out.resize(s.gpa, self.slots.len);
        self.values(row, s.out.items, &s.key_text);
        try self.writer.appendRecord(buf, s.gpa, s.out.items);
    }

    /// The row's output values, one per slot, some of them in `key_text`.
    pub fn values(self: *const KeptSource, row: Row, out: [][]const u8, key_text: *Row.KeyText) void {
        var p = row.restFirst();
        for (self.slots, out) |slot, *v| v.* = switch (slot) {
            .key => |i| row.key(self.keys, i, key_text),
            .rest => Row.restNext(&p),
        };
    }
};

/// Rows of one table that write their record's columns `output_indices`
/// (a missing column is empty); `data` is the mapped input.
pub const LineSource = struct {
    data: []const u8,
    output_indices: []const usize,
    delimiter: u8,
    writer: *const csv.RecordWriter,

    pub fn source(self: *const LineSource) Source {
        return .{ .ctx = self, .write = write, .lines = true };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const LineSource = @ptrCast(@alignCast(ctx));
        const rec = try s.split(row.record(self.data, self.delimiter), self.delimiter);
        try s.out.resize(s.gpa, self.output_indices.len);
        for (self.output_indices, s.out.items) |c, *v| v.* = if (c < rec.len) rec[c] else "";
        try self.writer.appendRecord(buf, s.gpa, s.out.items);
    }
};

/// Which part of an output is next to format, and which to write.
pub const PartTurns = struct {
    next: std.atomic.Value(usize) = .init(0),
    mutex: std.Thread.Mutex = .{},
    moved: std.Thread.Condition = .{},
    writing: usize = 0,
    /// Output rows of the parts written, for whoever has the turn.
    rows: usize = 0,
    failed: bool = false,

    pub fn take(self: *PartTurns, parts: usize) ?usize {
        const p = self.next.fetchAdd(1, .monotonic);
        return if (p < parts) p else null;
    }

    /// Wait until part `p` is the one to write. False if an earlier part
    /// failed or was the last to write: nothing more is written.
    pub fn wait(self: *PartTurns, p: usize) bool {
        self.mutex.lock();
        defer self.mutex.unlock();
        while (self.writing != p and !self.failed) self.moved.wait(&self.mutex);
        return !self.failed;
    }

    pub fn done(self: *PartTurns, ok: bool) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        self.writing += 1;
        if (!ok) self.failed = true;
        self.moved.broadcast();
    }
};

/// Collects rows made by initRest for a sort: all of them, or the first `k`
/// in sort order (a LIMIT), dropping the others as it goes.
pub const Keeper = struct {
    gpa: Allocator,
    keys: []const Key,
    k: ?usize,
    rows: std.ArrayListUnmanaged(Row) = .empty,
    /// The kept rows' bytes.
    arena: std.heap.ArenaAllocator,
    /// A row that may not be kept.
    trial: std.heap.ArenaAllocator,
    /// The last of `k` rows: one after it is dropped.
    worst: ?Row = null,

    pub fn init(gpa: Allocator, keys: []const Key, k: ?usize) Keeper {
        return .{ .gpa = gpa, .keys = keys, .k = k, .arena = std.heap.ArenaAllocator.init(gpa), .trial = std.heap.ArenaAllocator.init(gpa) };
    }

    pub fn deinit(self: *Keeper) void {
        self.rows.deinit(self.gpa);
        self.arena.deinit();
        self.trial.deinit();
    }

    /// Whether a row whose first key is `v` is surely not among the first `k`.
    pub fn past(self: *const Keeper, v: []const u8) bool {
        const w = self.worst orelse return false;
        return w.firstKeyBefore(self.keys, v);
    }

    /// past, for a value whose text is that of the number `v`.
    pub fn pastNumber(self: *const Keeper, v: f64) bool {
        const w = self.worst orelse return false;
        return w.firstKeyBeforeNumber(self.keys, v);
    }

    /// Row.initRest's arguments.
    pub fn add(self: *Keeper, vals: []const []const u8, at: u64, rest: []const []const u8) !void {
        const k = self.k orelse return self.rows.append(self.gpa, try Row.initRest(self.arena.allocator(), self.keys, vals, at, rest));
        if (k == 0) return;
        if (self.worst) |w| {
            _ = self.trial.reset(.retain_capacity);
            if (!Row.before(self.keys, try Row.initRest(self.trial.allocator(), self.keys, vals, at, rest), w)) return;
        }
        try self.rows.append(self.gpa, try Row.initRest(self.arena.allocator(), self.keys, vals, at, rest));
        if (self.rows.items.len < @max(1024, 2 * k)) return;
        self.finish();
        self.worst = self.rows.items[k - 1];
        // The dropped rows' bytes are half the arena or more: copy the kept
        // ones out and let it go.
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        errdefer arena.deinit();
        for (self.rows.items) |*r| r.* = try r.dupeRest(arena.allocator(), self.keys);
        self.worst = self.rows.items[k - 1];
        self.arena.deinit();
        self.arena = arena;
    }

    /// Sort what was kept, down to the first `k`.
    pub fn finish(self: *Keeper) void {
        Row.sort(self.keys, self.rows.items);
        if (self.k) |k| if (self.rows.items.len > k) self.rows.shrinkRetainingCapacity(k);
    }
};

/// Sorted runs of rows, one row at a time in merged order. On ties a lower
/// run goes first.
pub const Merge = struct {
    gpa: Allocator,
    runs: []const []const Row,
    keys: []const Key,
    heads: []usize,

    pub fn init(gpa: Allocator, runs: []const []const Row, keys: []const Key) !Merge {
        const heads = try gpa.alloc(usize, runs.len);
        @memset(heads, 0);
        return .{ .gpa = gpa, .runs = runs, .keys = keys, .heads = heads };
    }

    pub fn deinit(self: *Merge) void {
        self.gpa.free(self.heads);
    }

    pub fn next(self: *Merge) ?Row {
        var best: ?usize = null;
        for (self.runs, self.heads, 0..) |run, h, r| {
            if (h == run.len) continue;
            if (best == null or Row.order(self.keys, run[h], self.runs[best.?][self.heads[best.?]]) == .lt) best = r;
        }
        const b = best orelse return null;
        self.heads[b] += 1;
        return self.runs[b][self.heads[b] - 1];
    }
};

test "Keeper keeps the first k rows of the whole sort, ties in input order" {
    const gpa = std.testing.allocator;
    const keys = [_]Key{ .{ .col_idx = 0, .order = .desc }, .{ .col_idx = 1, .order = .asc, .text = true } };
    for ([_]?usize{ null, 0, 1, 10, 700, 5000 }) |k| {
        // Falling and rising values: in one half every row beats those before.
        var all = Keeper.init(gpa, &keys, null);
        defer all.deinit();
        var some = Keeper.init(gpa, &keys, k);
        defer some.deinit();
        for (0..6000) |i| {
            var b: [3][16]u8 = undefined;
            const n = if (i < 3000) i / 3 else 6000 - i;
            const v = [_][]const u8{ try std.fmt.bufPrint(&b[0], "{d}", .{n}), try std.fmt.bufPrint(&b[1], "t{d}", .{i % 5}) };
            const rest = [_][]const u8{try std.fmt.bufPrint(&b[2], "{d}", .{i})};
            try all.add(&v, i, &rest);
            try some.add(&v, i, &rest);
        }
        all.finish();
        some.finish();
        try std.testing.expectEqual(@min(k orelse 6000, 6000), some.rows.items.len);
        for (all.rows.items[0..some.rows.items.len], some.rows.items) |a, b| {
            var pa = a.restFirst();
            var pb = b.restFirst();
            try std.testing.expectEqualStrings(Row.restNext(&pa), Row.restNext(&pb));
        }
    }
}

/// How far ahead in a run writeMergedRuns asks for a row's blob and words,
/// and for its record in the file. Per run, so with a run per thread the
/// merge asks about that many times as many rows ahead. The JOIN
/// `SELECT * ... ORDER BY price DESC, id` on 14M rows took 4.7 s with no
/// prefetch, 3.35 s at 4 and 2, and 3.45-3.5 s at 16 and 8.
const blob_ahead = 4;
const line_ahead = 2;

/// The rows of a sorted result to write: `start` skipped, none from `end` on.
pub const Window = struct {
    start: usize = 0,
    end: usize = std.math.maxInt(usize),

    pub const all = Window{};

    pub fn init(offset: i64, limit: i64) Window {
        const start: usize = @intCast(@max(offset, 0));
        return .{ .start = start, .end = if (limit < 0) std.math.maxInt(usize) else start +| @as(usize, @intCast(limit)) };
    }

    pub fn isAll(w: Window) bool {
        return w.start == 0 and w.end == all.end;
    }

    /// The part of `n` rows, the first of them row `at` of the result, that
    /// is in the window: from, to.
    pub fn within(w: Window, at: usize, n: usize) [2]usize {
        const to = @min(w.end -| at, n);
        return .{ @min(w.start -| at, to), to };
    }
};

/// Write the `window` of sorted runs of rows in merged order, as CSV. The merge is cut
/// into parts at rows sampled from the runs (as fast_sort.planMergeMulti);
/// `threads` parts at a time are merged and formatted in parallel, then
/// written in order. A lower run goes first on ties, so rows equal on every
/// key keep the order of the chunks (file order), as the sequential stable
/// sort does.
pub fn writeMergedRuns(
    allocator: Allocator,
    runs: []const []const Row,
    keys: []const Key,
    src: Source,
    window: Window,
    threads: usize,
    writer: *csv.RecordWriter,
) !void {
    var total: usize = 0;
    for (runs) |r| total += r.len;
    if (total == 0) return;
    const part_rows: usize = 64 * 1024;
    const parts = @max(threads, (total + part_rows - 1) / part_rows);

    // Bounds: rows sampled from every run, sorted in merge order (keys, then
    // run, then place in the run); part p starts at the first row of each
    // run not before bound p. Rows tied on every key are cut by run and
    // place too: with few distinct keys (ORDER BY city) a cut on keys alone
    // left whole tied groups in one part, merged by one thread.
    const Sample = struct { row: Row, run: usize, at: usize };
    var samples = std.ArrayListUnmanaged(Sample){};
    defer samples.deinit(allocator);
    const per_run = @min(64 * parts, total);
    for (runs, 0..) |run, r| {
        const n = @min(per_run, run.len);
        for (0..n) |si| try samples.append(allocator, .{ .row = run[si * run.len / n], .run = r, .at = si * run.len / n });
    }
    const Less = struct {
        fn f(ks: []const Key, a: Sample, b: Sample) bool {
            return Row.order(ks, a.row, b.row) == .lt;
        }
    };
    // Stable: samples are taken run by run, each run in order, so ties
    // stay in merge order.
    std.sort.block(Sample, samples.items, keys, Less.f);
    const cuts = try allocator.alloc(usize, (parts + 1) * runs.len);
    defer allocator.free(cuts);
    const Bound = struct {
        row: Row,
        keys: []const Key,
        fn order(b: @This(), e: Row) std.math.Order {
            return Row.order(b.keys, b.row, e);
        }
    };
    for (0..parts + 1) |p| for (runs, 0..) |run, r| {
        cuts[p * runs.len + r] = if (p == 0)
            0
        else if (p == parts)
            run.len
        else blk: {
            const s = samples.items[p * samples.items.len / parts];
            const b = Bound{ .row = s.row, .keys = keys };
            // An earlier run's rows tied with the bound all come before
            // it, a later run's after it, and in its own run those before
            // its place.
            if (r < s.run) break :blk std.sort.upperBound(Row, run, b, Bound.order);
            if (r > s.run) break :blk std.sort.lowerBound(Row, run, b, Bound.order);
            break :blk s.at;
        };
    };

    const Part = struct {
        /// Each thread writes its Part's buffers with every row, so Parts
        /// start on cache lines of their own: packed together, they shared
        /// lines across threads, and the merge of `SELECT * ... ORDER BY
        /// name` on 14M rows took 1.05 s, not 0.79 s.
        runs: []const []const Row align(std.atomic.cache_line),
        keys: []const Key,
        cuts: []const usize,
        window: Window,
        p: usize = 0,
        src: Source,
        scratch: Scratch,
        allocator: Allocator,
        buf: std.ArrayList(u8) = .empty,
        err: ?anyerror = null,

        /// Merge the next part nobody has, write it when all before it are
        /// written, and again.
        fn run(self: *@This(), turns: *PartTurns, parts_n: usize, writer_: *csv.RecordWriter) void {
            while (turns.take(parts_n)) |p| {
                self.p = p;
                self.buf.clearRetainingCapacity();
                self.merge() catch |e| {
                    self.err = e;
                };
                if (!turns.wait(p)) return;
                if (self.err == null) writer_.writeChunk(self.buf.items) catch |e| {
                    self.err = e;
                };
                turns.done(self.err == null);
            }
        }

        fn merge(self: *@This()) !void {
            const k = self.runs.len;
            var heads: [256]usize = undefined;
            var ends: [256]usize = undefined;
            for (0..k) |r| {
                heads[r] = self.cuts[self.p * k + r];
                ends[r] = self.cuts[(self.p + 1) * k + r];
            }
            var at: usize = 0; // the part's first row in the merged order
            var n: usize = 0;
            for (0..k) |r| {
                at += heads[r];
                n += ends[r] - heads[r];
            }
            const from, const to = self.window.within(at, n);
            if (from == to) return;
            n = 0;
            while (n < to) : (n += 1) {
                // Smallest head; on a tie the earlier run wins (strict lt).
                var best: usize = k;
                for (0..k) |r| {
                    if (heads[r] == ends[r]) continue;
                    if (best == k or Row.order(self.keys, self.runs[r][heads[r]], self.runs[best][heads[best]]) == .lt) best = r;
                }
                if (best == k) return;
                // A run's rows are in sort order, so what they point to (their
                // blob, and the record in the file) is spread over all of
                // memory. Ask for the rows a few places ahead in this run now:
                // their blob first, then, once it is in cache, their record.
                const run_rows = self.runs[best];
                const h = heads[best];
                if (h + blob_ahead < ends[best]) {
                    @prefetch(run_rows[h + blob_ahead].blob - 16, .{});
                    @prefetch(run_rows[h + blob_ahead].blob, .{});
                }
                if (self.src.lines and h + line_ahead < ends[best]) {
                    const l = run_rows[h + line_ahead].line();
                    @prefetch(l, .{});
                    @prefetch(l + 64, .{});
                }
                if (n >= from) try self.src.write(self.src.ctx, &self.scratch, self.runs[best][heads[best]], &self.buf);
                heads[best] += 1;
            }
        }
    };
    const workers = try allocator.alloc(Part, threads);
    defer allocator.free(workers);
    for (workers) |*w| w.* = .{ .runs = runs, .keys = keys, .cuts = cuts, .window = window, .src = src, .scratch = Scratch.init(allocator), .allocator = allocator };
    defer for (workers) |*w| {
        w.buf.deinit(allocator);
        w.scratch.deinit();
    };
    const handles = try allocator.alloc(std.Thread, threads);
    defer allocator.free(handles);
    var turns = PartTurns{};
    {
        var spawned: usize = 0;
        defer for (handles[0..spawned]) |t| t.join();
        errdefer turns.done(false); // the threads there are stop
        for (workers, handles) |*w, *h| {
            h.* = try @import("platform.zig").spawn(Part.run, .{ w, &turns, parts, writer });
            spawned += 1;
        }
    }
    for (workers) |w| if (w.err) |e| return e;
}

test "Row is 32 bytes and orders by its keys" {
    try std.testing.expectEqual(@as(usize, 32), @sizeOf(Row));
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const aa = arena.allocator();
    // Keys: text ASC, number DESC NULLS FIRST, text, number (past the
    // prefixes). Values tie on long prefixes, mix NULLs and numbers with
    // text, so every way to decide a key is taken.
    const keys = [_]Key{
        .{ .col_idx = 0, .order = .asc, .text = true },
        .{ .col_idx = 1, .order = .desc, .nulls_first = true },
        .{ .col_idx = 2, .order = .asc, .text = true },
        .{ .col_idx = 3, .order = .asc },
    };
    const t = [_][]const u8{ "Tokyo-Shinjuku", "Tokyo-Shibuya", "Tokyo", "", "\xff\xff\xff\xff\xff\xff\xff\xff", "a\x00" };
    const n = [_][]const u8{ "1", "-0", "0", "2.5", "", "10", "n/a", "1e2" };
    var vals: std.ArrayListUnmanaged([4][]const u8) = .empty;
    for (t) |a| for (n) |b| for (t[0..3]) |c| for (n[0..4]) |d| try vals.append(aa, .{ a, b, c, d });
    const rows = try aa.alloc(Row, vals.items.len);
    for (rows, vals.items, 0..) |*r, *v, i| r.* = try Row.init(aa, 0, &keys, v, i);
    var buf: Row.KeyText = undefined;
    for (rows, vals.items) |r, v| for (0..4) |i| try std.testing.expectEqualStrings(v[i], r.key(&keys, i, &buf));
    for (rows, vals.items) |ra, va| for (rows, vals.items) |rb, vb| {
        var want: std.math.Order = .eq;
        for (keys, 0..) |k, i| {
            want = Row.valueOrder(k, va[i], vb[i]);
            if (want != .eq) break;
        }
        try std.testing.expectEqual(want, Row.order(&keys, ra, rb));
    };
}

test "sort orders rows as comparing them does, and rows give their values back" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const aa = arena.allocator();
    var prng = std.Random.DefaultPrng.init(7);
    const rand = prng.random();
    // Values of each kind a key can have: timestamps, some past what their
    // codes were fitted to; few that repeat; numbers, some not; long ones.
    const long = "x" ** 300;
    const kinds = [_][]const u8{ "timestamp", "few", "number", "long" };
    const n = 5000;
    const cols = try aa.alloc([][]const u8, kinds.len);
    for (cols, 0..) |*col, k| {
        col.* = try aa.alloc([]const u8, n);
        for (col.*) |*v| v.* = if (rand.uintLessThan(u8, 20) == 0) "" else switch (k) {
            0 => switch (rand.uintLessThan(u8, 50)) {
                0 => "2024-01-02T03:04:05Z",
                1 => "1999-01-01 00:00:00",
                2 => "2024-01",
                else => try std.fmt.allocPrint(aa, "2024-{d:0>2}-{d:0>2} 0{d}:00:00", .{ 1 + rand.uintLessThan(u8, 12), 1 + rand.uintLessThan(u8, 28), rand.uintLessThan(u8, 10) }),
            },
            1 => ([_][]const u8{ "Rome", "Oslo", "Oslo-Sentrum", "Osl" })[rand.uintLessThan(usize, 4)],
            2 => if (rand.uintLessThan(u16, 400) == 0) "n/a" else try std.fmt.allocPrint(aa, "{d}", .{@as(i32, rand.uintLessThan(u16, 300)) - 150}),
            else => long[0 .. 250 + rand.uintLessThan(usize, 50)],
        };
    }
    const sets = [_][]const usize{ &.{0}, &.{1}, &.{2}, &.{3}, &.{ 1, 0 }, &.{ 1, 2, 0 }, &.{ 1, 1, 0, 3 }, &.{ 3, 2, 1, 0 } };
    for (sets) |set| for ([_]parser.SortOrder{ .asc, .desc }) |dir| for ([_]bool{ false, true }) |with_code| {
        const keys = try aa.alloc(Key, set.len);
        for (keys, set, 0..) |*k, c, i| {
            k.* = .{ .col_idx = c, .order = if (i % 2 == 0) dir else .asc, .nulls_first = i % 2 == 1, .text = c != 2 };
            if (with_code and k.text) {
                const code = try aa.create(TextCode);
                code.* = try TextCode.fit(aa, cols[c][0..20]);
                k.code = code;
            }
        }
        const rows = try aa.alloc(Row, n);
        const vals = try aa.alloc([]const u8, set.len);
        for (rows, 0..) |*row, i| {
            for (set, vals) |c, *v| v.* = cols[c][i];
            row.* = try Row.initRest(aa, keys, vals, i, &.{ cols[3][i], cols[1][i] });
        }
        const want = try aa.dupe(Row, rows);
        std.sort.block(Row, want, keys, Row.before);
        Row.sort(keys, rows);
        for (want, rows) |w, g| {
            const at = g.seq();
            try std.testing.expectEqual(w.seq(), at);
            const copy = try g.dupeRest(aa, keys);
            for ([_]Row{ g, copy }) |row| {
                var buf: Row.KeyText = undefined;
                for (set, 0..) |c, i| try std.testing.expectEqualStrings(cols[c][at], row.key(keys, i, &buf));
                var p = row.restFirst();
                try std.testing.expectEqualStrings(cols[3][at], Row.restNext(&p));
                try std.testing.expectEqualStrings(cols[1][at], Row.restNext(&p));
            }
        }
        // By the values, as keyOrder has them.
        for (rows[0 .. n - 1], rows[1..]) |a, b| {
            const o = for (keys, set) |k, c| {
                const o = Row.valueOrder(k, cols[c][a.seq()], cols[c][b.seq()]);
                if (o != .eq) break o;
            } else std.math.order(a.seq(), b.seq());
            try std.testing.expectEqual(std.math.Order.lt, o);
        }
    };
}

test "writeMergedRuns keeps rows tied on every key in run order" {
    // Few distinct keys and more rows than one part: the parts are cut
    // inside tied groups, by run and place, and the samples that set the
    // cuts come from runs that each hold every key, so their sort must order
    // ties by run and place as the merge does.
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const aa = arena.allocator();
    const keys = [_]Key{.{ .col_idx = 0, .order = .asc, .text = true }};
    const per = 70_000;
    const names = [_][]const u8{ "a", "b", "c" };
    var runs: [4][]const Row = undefined;
    var want: std.ArrayList(u8) = .empty;
    defer want.deinit(gpa);
    for (&runs, 0..) |*run, r| {
        const rows = try aa.alloc(Row, per);
        for (rows, 0..) |*row, i| {
            const vals = try aa.alloc([]const u8, 2);
            vals[0] = names[i * names.len / per];
            vals[1] = try std.fmt.allocPrint(aa, "{d}-{d}", .{ r, i });
            row.* = try Row.init(aa, 1, &keys, vals[0..1], i);
            row.setWord(0, @ptrCast(vals.ptr));
        }
        run.* = rows;
    }
    for (0..names.len) |k| for (0..runs.len) |r| for (0..per) |i| {
        if (i * names.len / per == k) try want.print(gpa, "{s},{d}-{d}\n", .{ names[k], r, i });
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer f.close();
    var writer = csv.RecordWriter.init(f, .{});
    defer writer.deinit();
    const vs = ValuesSource{ .n = 2, .writer = &writer };
    try writeMergedRuns(gpa, &runs, &keys, vs.source(), .all, 4, &writer);
    try writer.flush();
    try f.seekTo(0);
    const got = try f.readToEndAlloc(gpa, 64 << 20);
    defer gpa.free(got);
    try std.testing.expectEqualStrings(want.items, got);
}
