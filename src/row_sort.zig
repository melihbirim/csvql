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

/// A row kept for a full sort: its ORDER BY key values (`key_vals`), what
/// it writes (`line` and `ext`, read by its Source), and its place in input
/// order (`seq`). Only the keys are copied: a row of the mapped input
/// writes from its record there, split again as it is written, which kept
/// a slice per output column (16 bytes each) for every row otherwise.
pub const Row = struct {
    key_vals: [*]const []const u8,
    /// The row's record in the mapped input; empty where `ext` holds the
    /// output values (ValuesSource).
    line: []const u8 = "",
    /// The source's data for the row: a JOIN's right rows, or the values.
    ext: ?*const anyopaque = null,
    seq: u64,
    /// The first `fast_keys` keys as 8 bytes each that order as keyOrder
    /// orders them (see fastKey), so most comparisons read nothing outside
    /// the row. Bit i of `ok` says key i has one; bit i of `exact` says
    /// equal values mean equal keys (a number, NULL, or text of up to 8
    /// bytes with no NUL: its prefix is all of it).
    kv: [fast_keys]u64 = .{ 0, 0, 0 },
    ok: u8 = 0,
    exact: u8 = 0,

    const fast_keys = 3;

    const Fast = struct { v: u64, ok: bool, exact: bool };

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

    pub fn setFast(self: *Row, keys: []const Key) void {
        for (keys[0..@min(keys.len, fast_keys)], 0..) |k, i| {
            const f = fastKey(k, self.key_vals[i]);
            self.kv[i] = f.v;
            if (f.ok) self.ok |= @as(u8, 1) << @intCast(i);
            if (f.exact) self.exact |= @as(u8, 1) << @intCast(i);
        }
    }

    /// keyOrder, deciding on `kv` where it can.
    pub inline fn order(keys: []const Key, a: Row, b: Row) std.math.Order {
        const n = @min(keys.len, fast_keys);
        for (0..n) |i| {
            const bit = @as(u8, 1) << @intCast(i);
            if (a.ok & b.ok & bit == 0) return keyOrder(keys, a, b);
            if (a.kv[i] != b.kv[i]) return std.math.order(a.kv[i], b.kv[i]);
            if (a.exact & b.exact & bit == 0) return keyOrder(keys, a, b);
        }
        return if (keys.len <= fast_keys) .eq else keyOrder(keys, a, b);
    }

    /// RowSortCtx's order: NULLs (empty) first or last as the key says,
    /// numbers by value when both are (never for a text key), else bytes.
    /// Only reached where `kv` does not decide, so the numbers are parsed
    /// here rather than kept in every row.
    fn keyOrder(keys: []const Key, a: Row, b: Row) std.math.Order {
        for (keys, 0..) |k, ki| {
            const av = a.key_vals[ki];
            const bv = b.key_vals[ki];
            if ((av.len == 0) != (bv.len == 0)) return if ((av.len == 0) == k.nulls_first) .lt else .gt;
            if (av.len == 0) continue;
            const an = if (k.text) std.math.nan(f64) else simd.sortNumber(av);
            const bn = if (k.text) std.math.nan(f64) else simd.sortNumber(bv);
            const o: std.math.Order = if (!std.math.isNan(an) and !std.math.isNan(bn))
                std.math.order(an, bn)
            else
                std.mem.order(u8, av, bv);
            if (o != .eq) return if (k.order == .desc) o.invert() else o;
        }
        return .eq;
    }

    /// keyOrder, then join order: a total order, so an unstable sort gives
    /// the stable sort's result.
    fn before(keys: []const Key, a: Row, b: Row) bool {
        return switch (order(keys, a, b)) {
            .lt => true,
            .gt => false,
            .eq => a.seq < b.seq,
        };
    }

    pub fn sort(keys: []const Key, rows: []Row) void {
        std.sort.pdq(Row, rows, keys, before);
    }

    /// The output values of a row whose `ext` holds them (ValuesSource).
    pub fn values(self: Row, n: usize) []const []const u8 {
        const p: [*]const []const u8 = @ptrCast(@alignCast(self.ext.?));
        return p[0..n];
    }
};

/// How rows are written: `write` appends a row's output record to `buf`.
pub const Source = struct {
    ctx: *const anyopaque,
    write: *const fn (ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void,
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

/// Rows whose `ext` holds their `n` output values.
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

/// Rows of one table that write their record's columns `output_indices`
/// (a missing column is empty).
pub const LineSource = struct {
    output_indices: []const usize,
    delimiter: u8,

    pub fn source(self: *const LineSource) Source {
        return .{ .ctx = self, .write = write };
    }

    fn write(ctx: *const anyopaque, s: *Scratch, row: Row, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const LineSource = @ptrCast(@alignCast(ctx));
        const rec = try s.split(row.line, self.delimiter);
        try s.out.resize(s.gpa, self.output_indices.len);
        for (self.output_indices, s.out.items) |c, *v| v.* = if (c < rec.len) rec[c] else "";
        try csv.appendCsvRecord(buf, s.gpa, s.out.items, self.delimiter);
    }
};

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
        runs: []const []const Row,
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
            row.* = .{ .key_vals = vals.ptr, .ext = @ptrCast(vals.ptr), .seq = i };
            row.setFast(&keys);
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
