//! Full sorts of rows held in memory: the JOIN path's ORDER BY and the
//! parallel multi-key sort with text keys. Rows carry their keys' 8-byte
//! prefixes, so most comparisons read nothing else; workers sort their own
//! runs and the runs are merged and formatted in parallel.
const std = @import("std");
const parser = @import("parser.zig");
const csv = @import("csv.zig");
const fast_sort = @import("fast_sort.zig");
const simd = @import("simd.zig");
const Allocator = std.mem.Allocator;

/// One ORDER BY key. `col_idx` is where its producer finds the value.
pub const Key = struct {
    col_idx: usize,
    order: parser.SortOrder,
    nulls_first: bool = false,
    /// The output column is text in DuckDB's typing (a text column, a text
    /// MIN/MAX, SUBSTR or STRFTIME): compare strings, never numbers.
    text: bool = false,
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
/// every key a 4-byte length and its bytes. Most comparisons read `kv`
/// alone; ties on it read the blob, never the input.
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

    pub fn seq(self: Row) u64 {
        return self.meta & seq_mask;
    }

    /// A key's 8 bytes. A NULL goes first or last as the key says, whatever
    /// DESC is (as keyOrder); a number is its order-preserving bit pattern,
    /// which no NULL value shares; text is its first 8 bytes, which order
    /// it unless they are equal. A value of a number key that is not a
    /// number compares by bytes in keyOrder, so it has none.
    fn fastKey(k: Key, v: []const u8) Fast {
        if (v.len == 0) return .{ .v = if (k.nulls_first) 0 else std.math.maxInt(u64), .ok = true, .exact = true };
        const desc = k.order == .desc;
        if (k.text) {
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

    /// Bytes of the blob's prefix part for `n` keys.
    fn headLen(n: usize) usize {
        return 9 * (@as(usize, @min(n, fast_keys)) -| inline_keys);
    }

    /// Bytes `vals` take as a blob.
    pub fn blobLen(vals: []const []const u8) usize {
        var n = headLen(vals.len);
        for (vals) |v| n += 4 + v.len;
        return n;
    }

    /// A row of key values `vals` (one per key) at input place `at`, its
    /// blob allocated from `a` after `words` words (setWord).
    pub fn init(a: Allocator, words: usize, keys: []const Key, vals: []const []const u8, at: u64) !Row {
        const buf = try a.alloc(u8, 8 * words + blobLen(vals));
        return initIn(buf[8 * words ..], keys, vals, at);
    }

    /// As init, with the output values that are not keys, `rest`, before
    /// the blob (restValue): each a 4-byte length and its bytes, then their
    /// total length. The keys are not copied twice.
    pub fn initRest(a: Allocator, keys: []const Key, vals: []const []const u8, at: u64, rest: []const []const u8) !Row {
        var n: usize = 0;
        for (rest) |v| n += 4 + v.len;
        const buf = try a.alloc(u8, n + 4 + blobLen(vals));
        var pos: usize = 0;
        for (rest) |v| {
            std.mem.writeInt(u32, buf[pos..][0..4], @intCast(v.len), .little);
            @memcpy(buf[pos + 4 ..][0..v.len], v);
            pos += 4 + v.len;
        }
        std.mem.writeInt(u32, buf[n..][0..4], @intCast(n), .little);
        return initIn(buf[n + 4 ..], keys, vals, at);
    }

    /// A copy, made in `a`, of a row of `n` keys made with initRest.
    pub fn dupeRest(self: Row, a: Allocator, n: usize) !Row {
        const from = self.restFirst();
        const blob = self.blobBytes(n);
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

    /// As init, the blob written to `blob` (blobLen(vals) bytes).
    pub fn initIn(blob: []u8, keys: []const Key, vals: []const []const u8, at: u64) Row {
        var r = Row{ .meta = at, .blob = blob.ptr };
        var pos: usize = 0;
        for (keys[0..@min(keys.len, fast_keys)], vals[0..@min(keys.len, fast_keys)], 0..) |k, v, i| {
            const f = fastKey(k, v);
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
        for (vals) |v| {
            std.mem.writeInt(u32, blob[pos..][0..4], @intCast(v.len), .little);
            @memcpy(blob[pos + 4 ..][0..v.len], v);
            pos += 4 + v.len;
        }
        return r;
    }

    /// Key `i`'s 8-byte prefix and its ok and exact flags.
    inline fn prefix(self: Row, i: usize) Fast {
        if (i < inline_keys) return .{ .v = self.kv[i], .ok = self.meta & okBit(i) != 0, .exact = self.meta & exactBit(i) != 0 };
        const p = self.blob + 9 * (i - inline_keys);
        return .{ .v = std.mem.readInt(u64, p[0..8], .little), .ok = p[8] & 1 != 0, .exact = p[8] & 2 != 0 };
    }

    /// Key `i`'s value, of `n` keys.
    pub fn key(self: Row, n: usize, i: usize) []const u8 {
        var p = self.blob + headLen(n);
        var j: usize = 0;
        while (true) : (j += 1) {
            const len = std.mem.readInt(u32, p[0..4], .little);
            if (j == i) return p[4..][0..len];
            p += 4 + len;
        }
    }

    /// The whole blob of a row of `n` keys, for copying it.
    pub fn blobBytes(self: Row, n: usize) []const u8 {
        var p = self.blob + headLen(n);
        for (0..n) |_| p += 4 + std.mem.readInt(u32, p[0..4], .little);
        return self.blob[0 .. @intFromPtr(p) - @intFromPtr(self.blob)];
    }

    /// RowSortCtx's order: per key, its prefixes where they decide, else
    /// NULLs (empty) first or last as the key says, numbers by value when
    /// both are (never for a text key), else bytes. Numbers are parsed only
    /// where the prefixes do not decide, rather than kept in every row.
    pub fn order(keys: []const Key, a: Row, b: Row) std.math.Order {
        for (keys, 0..) |k, i| {
            if (i < fast_keys) {
                const fa = a.prefix(i);
                const fb = b.prefix(i);
                if (fa.ok and fb.ok) {
                    if (fa.v != fb.v) return std.math.order(fa.v, fb.v);
                    if (fa.exact and fb.exact) continue;
                }
            }
            const o = valueOrder(k, a.key(keys.len, i), b.key(keys.len, i));
            if (o != .eq) return o;
        }
        return .eq;
    }

    fn valueOrder(k: Key, av: []const u8, bv: []const u8) std.math.Order {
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
        std.sort.pdq(Row, rows, keys, before);
    }

    /// The output values of a row whose word 0 points to them (ValuesSource).
    pub fn values(self: Row, n: usize) []const []const u8 {
        const p: [*]const []const u8 = @ptrCast(@alignCast(self.word(0).?));
        return p[0..n];
    }

    /// The first of the values a row made by initRest keeps; restNext
    /// gives each in turn.
    pub fn restFirst(self: Row) [*]const u8 {
        return self.blob - 4 - std.mem.readInt(u32, (self.blob - 4)[0..4], .little);
    }

    /// The value at `p` (from restFirst), and `p` moved to the next.
    pub fn restNext(p: *[*]const u8) []const u8 {
        const len = std.mem.readInt(u32, p.*[0..4], .little);
        const v = p.*[4..][0..len];
        p.* += 4 + len;
        return v;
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
    delimiter: u8,

    pub fn source(self: *const ValuesSource) Source {
        return .{ .ctx = self, .write = write };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const ValuesSource = @ptrCast(@alignCast(ctx));
        try csv.appendCsvRecord(buf, s.gpa, row.values(self.n), self.delimiter);
    }
};

/// Where an output column's value is in a row made by initRest: key `idx`,
/// or the next of its other values.
pub const Slot = union(enum) { key: usize, rest };

/// Rows made by initRest: their output values are kept, so writing them
/// reads nothing of the input. `slots` has one per output column; `n_keys`
/// is the number of keys.
pub const KeptSource = struct {
    slots: []const Slot,
    n_keys: usize,
    delimiter: u8,

    pub fn source(self: *const KeptSource) Source {
        return .{ .ctx = self, .write = write };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const KeptSource = @ptrCast(@alignCast(ctx));
        try s.out.resize(s.gpa, self.slots.len);
        self.values(row, s.out.items);
        try csv.appendCsvRecord(buf, s.gpa, s.out.items, self.delimiter);
    }

    /// The row's output values, one per slot.
    pub fn values(self: *const KeptSource, row: Row, out: [][]const u8) void {
        var p = row.restFirst();
        for (self.slots, out) |slot, *v| v.* = switch (slot) {
            .key => |i| row.key(self.n_keys, i),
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

    pub fn source(self: *const LineSource) Source {
        return .{ .ctx = self, .write = write, .lines = true };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const LineSource = @ptrCast(@alignCast(ctx));
        const rec = try s.split(row.record(self.data, self.delimiter), self.delimiter);
        try s.out.resize(s.gpa, self.output_indices.len);
        for (self.output_indices, s.out.items) |c, *v| v.* = if (c < rec.len) rec[c] else "";
        try csv.appendCsvRecord(buf, s.gpa, s.out.items, self.delimiter);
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
        for (self.rows.items) |*r| r.* = try r.dupeRest(arena.allocator(), self.keys.len);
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

/// Write sorted runs of rows in merged order, as CSV. The merge is cut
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
    threads: usize,
    output_file: std.fs.File,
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
        p: usize = 0,
        src: Source,
        scratch: Scratch,
        allocator: Allocator,
        buf: std.ArrayList(u8) = .empty,
        err: ?anyerror = null,

        fn run(self: *@This()) void {
            self.merge() catch |e| {
                self.err = e;
            };
        }

        fn merge(self: *@This()) !void {
            const k = self.runs.len;
            var heads: [256]usize = undefined;
            var ends: [256]usize = undefined;
            for (0..k) |r| {
                heads[r] = self.cuts[self.p * k + r];
                ends[r] = self.cuts[(self.p + 1) * k + r];
            }
            while (true) {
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
                try self.src.write(self.src.ctx, &self.scratch, self.runs[best][heads[best]], &self.buf);
                heads[best] += 1;
            }
        }
    };
    const workers = try allocator.alloc(Part, threads);
    defer allocator.free(workers);
    for (workers) |*w| w.* = .{ .runs = runs, .keys = keys, .cuts = cuts, .src = src, .scratch = Scratch.init(allocator), .allocator = allocator };
    defer for (workers) |*w| {
        w.buf.deinit(allocator);
        w.scratch.deinit();
    };
    const handles = try allocator.alloc(std.Thread, threads);
    defer allocator.free(handles);
    var first: usize = 0;
    while (first < parts) : (first += threads) {
        const n = @min(threads, parts - first);
        var spawned: usize = 0;
        defer for (handles[0..spawned]) |t| t.join();
        for (workers[0..n], 0..) |*w, i| {
            w.p = first + i;
            w.buf.clearRetainingCapacity();
            handles[i] = try std.Thread.spawn(.{}, Part.run, .{w});
            spawned += 1;
        }
        for (handles[0..spawned]) |t| t.join();
        spawned = 0;
        for (workers[0..n]) |*w| {
            if (w.err) |e| return e;
            try output_file.writeAll(w.buf.items);
        }
    }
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
    for (rows, vals.items) |r, v| for (0..4) |i| try std.testing.expectEqualStrings(v[i], r.key(4, i));
    for (rows, vals.items) |ra, va| for (rows, vals.items) |rb, vb| {
        var want: std.math.Order = .eq;
        for (keys, 0..) |k, i| {
            want = Row.valueOrder(k, va[i], vb[i]);
            if (want != .eq) break;
        }
        try std.testing.expectEqual(want, Row.order(&keys, ra, rb));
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
    const vs = ValuesSource{ .n = 2, .delimiter = ',' };
    try writeMergedRuns(gpa, &runs, &keys, vs.source(), 4, f);
    try f.seekTo(0);
    const got = try f.readToEndAlloc(gpa, 64 << 20);
    defer gpa.free(got);
    try std.testing.expectEqualStrings(want.items, got);
}
