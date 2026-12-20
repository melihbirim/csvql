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
        if (rec.len > is_text.items.len) try is_text.appendNTimes(allocator, false, rec.len - is_text.items.len);
        for (rec, is_text.items[0..rec.len]) |v, *t| {
            if (!t.* and v.len > 0 and !csv.sniffsAsNumber(v)) t.* = true;
        }
    }
    return is_text.toOwnedSlice(allocator);
}

/// `sample` over a file the caller reads another way. Empty (every column
/// numeric-aware, as before) when the file cannot be mapped.
pub fn sampleFile(allocator: Allocator, file: std.fs.File, opts: options_mod.Options) ![]bool {
    const size = (file.stat() catch return allocator.alloc(bool, 0)).size;
    if (size == 0) return allocator.alloc(bool, 0);
    const data = file_map.map(file, size) catch return allocator.alloc(bool, 0);
    defer file_map.unmap(data);
    const hinfo = try csv.resolveMmapHeader(allocator, data, opts);
    defer hinfo.deinit(allocator);
    return sample(allocator, data, hinfo.data_start, opts.delimiter);
}

/// Whether column `c` is text in a `sample` result.
pub fn columnIsText(is_text: []const bool, c: usize) bool {
    return c < is_text.len and is_text[c];
}

/// Whether one column is text. Numeric-aware (false) if sampling fails.
pub fn isText(allocator: Allocator, data: []const u8, data_start: usize, delimiter: u8, c: usize) bool {
    const is_text = sample(allocator, data, data_start, delimiter) catch return false;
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
