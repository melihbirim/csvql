//! Which CSV columns DuckDB would type as text.
//!
//! DuckDB types each column from a sample of its rows (the first 20,480); a
//! column is text when a value there is neither empty nor a number by its
//! sniffer's rule (csv.sniffsAsNumber). Over a text column MIN/MAX and ORDER
//! BY compare strings: `10 < 100 < 9 < zeta`. csvql has no column types, so
//! the paths that order values ask this instead.

const std = @import("std");
const csv = @import("csv.zig");
const simd = @import("simd.zig");
const file_map = @import("file_map.zig");
const options_mod = @import("options.zig");

const Allocator = std.mem.Allocator;

/// Rows sampled, as many as DuckDB's sniffer reads.
pub const sample_rows = 20_480;

/// One entry per column of the widest sampled row, true for a text column.
/// A column past a row's end counts as empty there.
pub fn sample(allocator: Allocator, data: []const u8, data_start: usize, delimiter: u8) ![]bool {
    return sampleColumns(allocator, data, data_start, delimiter, null);
}

/// `sample` for the columns in `cols` only; null types every column. The
/// other columns stay false and their values are never looked at: on a wide
/// file, typing every field of every sampled row cost several times the scan
/// of a query that reads one column.
pub fn sampleColumns(allocator: Allocator, data: []const u8, data_start: usize, delimiter: u8, cols: ?[]const usize) ![]bool {
    var is_text: std.ArrayList(bool) = .empty;
    errdefer is_text.deinit(allocator);
    var splitter = simd.FieldSplitter.init(allocator);
    defer splitter.deinit();
    var pos = data_start;
    var rows: usize = 0;
    while (pos < data.len and rows < sample_rows) : (rows += 1) {
        const start = pos;
        const nl = csv.findRecordEnd(data, pos, delimiter);
        var end = nl orelse data.len;
        pos = if (nl) |n| n + 1 else data.len;
        if (end > start and data[end - 1] == '\r') end -= 1;
        if (end <= start) continue;
        const rec = try splitter.split(data[start..end], delimiter);
        if (cols) |wanted| {
            for (wanted) |c| {
                if (c >= rec.len) continue;
                if (c >= is_text.items.len) try is_text.appendNTimes(allocator, false, c + 1 - is_text.items.len);
                const v = rec[c];
                if (!is_text.items[c] and v.len > 0 and !csv.sniffsAsNumber(v)) is_text.items[c] = true;
            }
            continue;
        }
        if (rec.len > is_text.items.len) try is_text.appendNTimes(allocator, false, rec.len - is_text.items.len);
        for (rec, is_text.items[0..rec.len]) |v, *t| {
            if (!t.* and v.len > 0 and !csv.sniffsAsNumber(v)) t.* = true;
        }
    }
    return is_text.toOwnedSlice(allocator);
}

/// `sample`, with the columns `opts.forced_text` names for this file (`scope`)
/// typed text too: they held text past the sampled rows on an earlier run.
pub fn sampleScoped(allocator: Allocator, data: []const u8, data_start: usize, opts: options_mod.Options, scope: u16) ![]bool {
    var is_text = try sample(allocator, data, data_start, opts.delimiter);
    return force(allocator, &is_text, opts, scope);
}

/// `sampleScoped` for the columns in `cols` only (sampleColumns).
pub fn sampleScopedColumns(allocator: Allocator, data: []const u8, data_start: usize, opts: options_mod.Options, scope: u16, cols: []const usize) ![]bool {
    var is_text = try sampleColumns(allocator, data, data_start, opts.delimiter, cols);
    return force(allocator, &is_text, opts, scope);
}

fn force(allocator: Allocator, is_text: *[]bool, opts: options_mod.Options, scope: u16) ![]bool {
    for (opts.forced_text) |f| {
        if (f.scope != scope) continue;
        if (f.col >= is_text.len) {
            const old = is_text.len;
            is_text.* = try allocator.realloc(is_text.*, f.col + 1);
            @memset(is_text.*[old..], false);
        }
        is_text.*[f.col] = true;
    }
    return is_text.*;
}

/// `sampleScoped` over a file the caller reads another way. Only the forced
/// columns are text when the file cannot be mapped.
pub fn sampleFile(allocator: Allocator, file: std.fs.File, opts: options_mod.Options, scope: u16) ![]bool {
    return sampleFileColumns(allocator, file, opts, scope, null);
}

/// `sampleFile` for the columns in `cols` only (sampleColumns); null types
/// every column.
pub fn sampleFileColumns(allocator: Allocator, file: std.fs.File, opts: options_mod.Options, scope: u16, cols: ?[]const usize) ![]bool {
    var is_text = sampleMapped(allocator, file, opts, cols) catch |e| switch (e) {
        error.OutOfMemory => return e,
        else => try allocator.alloc(bool, 0),
    };
    return force(allocator, &is_text, opts, scope);
}

fn sampleMapped(allocator: Allocator, file: std.fs.File, opts: options_mod.Options, cols: ?[]const usize) ![]bool {
    const size = (try file.stat()).size;
    if (size == 0) return allocator.alloc(bool, 0);
    const data = try file_map.map(file, size);
    defer file_map.unmap(data);
    const hinfo = try csv.resolveMmapHeader(allocator, data, opts);
    defer hinfo.deinit(allocator);
    return sampleColumns(allocator, data, hinfo.data_start, opts.delimiter, cols);
}

/// Whether `v`, a value of column `col` the sample typed as a number, is
/// text to DuckDB's sniffer: then the whole column is text. Reports it to
/// `opts.late_text`; the caller stops with error.LateTextColumn, before it
/// writes a row, and engine.execute runs the query again.
pub inline fn lateText(opts: options_mod.Options, scope: u16, col: usize, v: []const u8) bool {
    if (v.len == 0 or csv.sniffsAsNumber(v)) return false;
    if (opts.late_text) |lt| lt.report(scope, col);
    return !opts.late_text_defer;
}

/// Late text found by the workers of a chunked parallel scan: one record per
/// worker (options.Options.late_text_defer), reported by `finish` after the
/// coordinator has checked the chunk boundaries, so a chunk read from a wrong
/// boundary and then run again reports nothing.
pub const WorkerLate = struct {
    locals: []options_mod.LateText,

    pub fn init(allocator: Allocator, n: usize) !WorkerLate {
        const locals = try allocator.alloc(options_mod.LateText, n);
        for (locals) |*l| l.* = .{};
        return .{ .locals = locals };
    }

    pub fn deinit(self: WorkerLate, allocator: Allocator) void {
        allocator.free(self.locals);
    }

    /// The options worker `i` runs with.
    pub fn opts(self: WorkerLate, base: options_mod.Options, i: usize) options_mod.Options {
        var o = base;
        o.late_text = &self.locals[i];
        o.late_text_defer = true;
        return o;
    }

    /// Forget what a run whose chunks did not hold found.
    pub fn reset(self: WorkerLate) void {
        for (self.locals) |*l| l.len = 0;
    }

    /// After the chunks held: report what the workers found to `base` and
    /// stop with error.LateTextColumn if they found any.
    pub fn finish(self: WorkerLate, base: options_mod.Options) !void {
        var any = false;
        for (self.locals) |*l| for (l.cols()) |c| {
            any = true;
            if (base.late_text) |lt| lt.report(c.scope, c.col);
        };
        if (any) return error.LateTextColumn;
    }
};

/// lateText for a value that already parsed as a number: only a leading
/// zero ("0123", text to the sniffer) or a leading space can still make it
/// text, so the common case costs one compare.
pub inline fn lateParsed(opts: options_mod.Options, scope: u16, col: usize, v: []const u8) bool {
    return v.len > 1 and (v[0] == '0' or v[0] == ' ') and lateText(opts, scope, col, v);
}

/// Whether column `c` is text in a `sample` result.
pub fn columnIsText(is_text: []const bool, c: usize) bool {
    return c < is_text.len and is_text[c];
}

/// Whether one column is text (sampleScopedColumns: only that column is
/// typed). Numeric-aware (false) if sampling fails.
pub fn isText(allocator: Allocator, data: []const u8, data_start: usize, opts: options_mod.Options, scope: u16, c: usize) bool {
    const is_text = sampleScopedColumns(allocator, data, data_start, opts, scope, &.{c}) catch return false;
    defer allocator.free(is_text);
    return columnIsText(is_text, c);
}

test "sample: a column is text when a sampled value is not a number" {
    const a = std.testing.allocator;
    const data = "n,t,z,e\n1,10,00012,\n2.5,zeta,7,\n-3,9,8\n";
    const got = try sample(a, data, 8, ',');
    defer a.free(got);
    try std.testing.expectEqualSlices(bool, &.{ false, true, true, false }, got);
    try std.testing.expect(!columnIsText(got, 9));
}

test "sampleColumns: types only the columns asked for" {
    const a = std.testing.allocator;
    const data = "n,t,z,e\n1,10,00012,\n2.5,zeta,7,\n-3,9,8\n";
    const got = try sampleColumns(a, data, 8, ',', &.{ 2, 0 });
    defer a.free(got);
    try std.testing.expect(!columnIsText(got, 0));
    try std.testing.expect(columnIsText(got, 2));
    // t is text, but nobody asked.
    try std.testing.expect(!columnIsText(got, 1));
    // A column no sampled row has is not text.
    const far = try sampleColumns(a, data, 8, ',', &.{9});
    defer a.free(far);
    try std.testing.expect(!columnIsText(far, 9));
}

test "sampleColumns: a text column past the 256th field of a wide row" {
    const a = std.testing.allocator;
    var data: std.ArrayListUnmanaged(u8) = .{};
    defer data.deinit(a);
    for (0..3) |r| {
        for (0..300) |c| {
            if (c > 0) try data.append(a, ',');
            if (r == 1 and c == 299) try data.appendSlice(a, "zeta") else try data.print(a, "{d}", .{r + c});
        }
        try data.append(a, '\n');
    }
    const got = try sampleColumns(a, data.items, 0, ',', &.{ 298, 299 });
    defer a.free(got);
    try std.testing.expect(!columnIsText(got, 298));
    try std.testing.expect(columnIsText(got, 299));
    // The same answer as typing every column.
    const all = try sample(a, data.items, 0, ',');
    defer a.free(all);
    try std.testing.expectEqual(columnIsText(all, 298), columnIsText(got, 298));
    try std.testing.expectEqual(columnIsText(all, 299), columnIsText(got, 299));
}
