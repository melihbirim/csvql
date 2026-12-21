//! Full sorts of rows held in memory: the JOIN path's ORDER BY and the
//! parallel multi-key sort with text keys. Rows carry their keys' 8-byte
//! prefixes, so most comparisons read nothing else; workers sort their own
//! runs and the runs are merged and formatted in parallel.
const std = @import("std");
const parser = @import("parser.zig");
const csv = @import("csv.zig");
const fast_sort = @import("fast_sort.zig");
const Allocator = std.mem.Allocator;

/// One ORDER BY key resolved to an index into the row's values.
pub const Key = struct {
    col_idx: usize,
    order: parser.SortOrder,
    nulls_first: bool = false,
    /// The output column is text in DuckDB's typing (a text column, a text
    /// MIN/MAX, SUBSTR or STRFTIME): compare strings, never numbers.
    text: bool = false,
};

/// A row kept for a full sort: output columns then hidden keys (`vals`),
/// each ORDER BY key's value as a number (`nums`; NaN for a text column,
/// an empty value or text), and its place in input order (`seq`). Parsing once
/// here, not in every comparison, was most of a full sort's time.
pub const Row = struct {
    vals: []const []const u8,
    nums: []const f64,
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
    fn fastKey(k: Key, v: []const u8, num: f64) Fast {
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
        if (std.math.isNan(num)) return .{ .v = 0, .ok = false, .exact = false };
        return .{ .v = fast_sort.multiKeyValue(num, desc), .ok = true, .exact = true };
    }

    pub fn setFast(self: *Row, keys: []const Key) void {
        for (keys[0..@min(keys.len, fast_keys)], 0..) |k, i| {
            const f = fastKey(k, self.vals[k.col_idx], self.nums[i]);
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

    /// RowSortCtx's order on precomputed numbers: NULLs (empty) first or
    /// last as the key says, numbers by value when both are, else bytes.
    fn keyOrder(keys: []const Key, a: Row, b: Row) std.math.Order {
        for (keys, 0..) |k, ki| {
            const av = a.vals[k.col_idx];
            const bv = b.vals[k.col_idx];
            if ((av.len == 0) != (bv.len == 0)) return if ((av.len == 0) == k.nulls_first) .lt else .gt;
            if (av.len == 0) continue;
            const an = a.nums[ki];
            const bn = b.nums[ki];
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
    n_out: usize,
    delimiter: u8,
    threads: usize,
    output_file: std.fs.File,
) !void {
    var total: usize = 0;
    for (runs) |r| total += r.len;
    if (total == 0) return;
    const part_rows: usize = 64 * 1024;
    const parts = @max(threads, (total + part_rows - 1) / part_rows);

    // Bounds: rows sampled from every run, sorted; part p starts at the
    // first row of each run not below bound p.
    var samples = std.ArrayListUnmanaged(Row){};
    defer samples.deinit(allocator);
    const per_run = @min(64 * parts, total);
    for (runs) |run| {
        const n = @min(per_run, run.len);
        for (0..n) |si| try samples.append(allocator, run[si * run.len / n]);
    }
    const Less = struct {
        fn f(ks: []const Key, a: Row, b: Row) bool {
            return Row.order(ks, a, b) == .lt;
        }
    };
    std.sort.pdq(Row, samples.items, keys, Less.f);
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
        else
            std.sort.lowerBound(Row, run, Bound{ .row = samples.items[p * samples.items.len / parts], .keys = keys }, Bound.order);
    };

    const Part = struct {
        runs: []const []const Row,
        keys: []const Key,
        cuts: []const usize,
        p: usize = 0,
        n_out: usize,
        delimiter: u8,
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
                try csv.appendCsvRecord(&self.buf, self.allocator, self.runs[best][heads[best]].vals[0..self.n_out], self.delimiter);
                heads[best] += 1;
            }
        }
    };
    const workers = try allocator.alloc(Part, threads);
    defer allocator.free(workers);
    for (workers) |*w| w.* = .{ .runs = runs, .keys = keys, .cuts = cuts, .n_out = n_out, .delimiter = delimiter, .allocator = allocator };
    defer for (workers) |*w| w.buf.deinit(allocator);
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
