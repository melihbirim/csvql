const std = @import("std");
const Allocator = std.mem.Allocator;
const csv = @import("csv.zig");
const simd = @import("simd.zig");
const wellformed = @import("wellformed.zig");

/// Reads a file or a pipe record by record, from front to back. The memory it
/// takes is a buffer that holds the longest record.
pub const BulkCsvReader = struct {
    file: std.fs.File,
    allocator: Allocator,
    delimiter: u8 = ',',
    buffer: []u8,
    /// buffer[at..len] is read from the file and not yet returned.
    at: usize = 0,
    len: usize = 0,
    eof: bool = false,
    /// Nothing is read yet: a byte order mark may come.
    at_start: bool = true,
    /// Skip blank lines (empty, or a lone \r), as DuckDB does in a file
    /// with more than one column: csv.blankLineIsRow. The caller sets it
    /// once it has read the header. Off, a blank line is one empty field.
    skip_blank: bool = false,
    /// No record is returned yet: blank lines before the first are skipped
    /// whatever its columns, as csv.firstRecord does.
    before_first: bool = true,
    /// The line the record last read starts on, from 1.
    line: usize = 0,
    /// The line the next one does.
    next_line: usize = 1,
    fields: [max_positions + 1][]const u8 = undefined,
    /// For rows of more fields than that.
    splitter: simd.FieldSplitter,
    /// The fields with an escaped "" quote pair of the record last read.
    unescape_arena: std.heap.ArenaAllocator,

    const max_positions = 256;

    /// Reads `file` from its start.
    pub fn init(allocator: Allocator, file: std.fs.File) !BulkCsvReader {
        try file.seekTo(0);
        return initStream(allocator, file);
    }

    /// Reads `file`, which may be a pipe, from where it is.
    pub fn initStream(allocator: Allocator, file: std.fs.File) !BulkCsvReader {
        return .{
            .file = file,
            .allocator = allocator,
            .buffer = try allocator.alloc(u8, 2 * 1024 * 1024),
            .unescape_arena = std.heap.ArenaAllocator.init(allocator),
            .splitter = simd.FieldSplitter.init(allocator),
        };
    }

    pub fn deinit(self: *BulkCsvReader) void {
        self.allocator.free(self.buffer);
        self.unescape_arena.deinit();
        self.splitter.deinit();
    }

    /// Read more behind what is not yet returned, or set `eof`.
    fn fill(self: *BulkCsvReader) !void {
        if (self.eof) return;
        const held = self.len - self.at;
        // Still no end to a record that the last call already read more of:
        // read as much again, as it is scanned again from its start.
        const wanted = if (self.at == 0 and held > 0) 2 * held else held + 1;
        if (self.at > 0) std.mem.copyForwards(u8, self.buffer[0..held], self.buffer[self.at..self.len]);
        self.at = 0;
        self.len = held;
        if (wanted > self.buffer.len) self.buffer = try self.allocator.realloc(self.buffer, @max(wanted, 2 * self.buffer.len));
        try self.readTo(wanted);
        if (self.at_start) {
            // Excel's "CSV UTF-8" begins with a byte order mark, which is not
            // part of the first column's name (#103).
            self.at_start = false;
            try self.readTo(csv.bom.len);
            if (std.mem.startsWith(u8, self.buffer[0..self.len], csv.bom)) self.at = csv.bom.len;
        }
    }

    /// Whether the input goes on.
    fn more(self: *BulkCsvReader) !bool {
        if (self.at == self.len) try self.fill();
        return self.at < self.len;
    }

    /// Read until the buffer holds `wanted` bytes or the file ends.
    fn readTo(self: *BulkCsvReader, wanted: usize) !void {
        while (self.len < wanted and !self.eof) {
            const n = try self.file.read(self.buffer[self.len..]);
            self.len += n;
            self.eof = n == 0;
        }
    }

    /// The bytes ahead, without taking them: `records` records that are not
    /// blank lines, or all there are. Good until the next call.
    pub fn peek(self: *BulkCsvReader, records: usize) ![]const u8 {
        var found: usize = 0;
        var pos: usize = 0; // from `at`
        while (true) {
            const ahead = self.buffer[self.at..self.len];
            while (found < records) {
                const end = csv.findRecordEnd(ahead, pos, self.delimiter) orelse break;
                if (std.mem.trimRight(u8, ahead[pos..end], "\r").len > 0) found += 1;
                pos = end + 1;
            }
            if (found == records) return ahead[0..pos];
            if (self.eof) return ahead;
            try self.fill();
        }
    }

    /// The next record's fields, unquoted, or null at the end. They are good
    /// until the next call.
    pub fn readRecordSlices(self: *BulkCsvReader) !?[]const []const u8 {
        while (true) {
            if (self.at == self.len) {
                if (self.eof) return null;
                try self.fill();
                continue;
            }
            const data = self.buffer[0..self.len];
            const start = self.at;
            var positions: [max_positions]usize = undefined;
            const scan = simd.scanRecordFused(data, start, self.delimiter, &positions);
            const end = scan.end orelse if (self.eof) data.len else {
                try self.fill();
                continue;
            };
            self.at = @min(end + 1, self.len);
            var line = data[start..end];
            self.line = self.next_line;
            self.next_line += 1;
            if (scan.had_quote) self.next_line += std.mem.count(u8, line, "\n");
            if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
            if (line.len == 0 and (self.skip_blank or (self.before_first and try self.more()))) continue;
            self.before_first = false;
            if (scan.suspect) try wellformed.checkRecord(data[start..self.at], self.line, self.delimiter);

            if (scan.comma_count == max_positions) {
                // As many positions as there is room for: maybe not all.
                const fields = try self.splitter.splitWide(line, self.delimiter);
                self.unescape(line, fields);
                return fields;
            }
            const commas = positions[0..scan.comma_count];
            if (scan.had_quote) {
                const fields = simd.fieldsFromPositions(line, start, commas, &self.fields);
                self.unescape(line, fields);
                return fields;
            }
            var from = start;
            for (commas, 0..) |p, i| {
                self.fields[i] = data[from..p];
                from = p + 1;
            }
            self.fields[commas.len] = data[from .. start + line.len];
            return self.fields[0 .. commas.len + 1];
        }
    }

    fn unescape(self: *BulkCsvReader, line: []const u8, fields: [][]const u8) void {
        _ = self.unescape_arena.reset(.retain_capacity);
        simd.unescapeSplitFields(self.unescape_arena.allocator(), line, fields);
    }

    /// The next record, to keep: freeRecord.
    pub fn readRecord(self: *BulkCsvReader) !?[][]u8 {
        const fields = try self.readRecordSlices() orelse return null;
        const record = try self.allocator.alloc([]u8, fields.len);
        var n: usize = 0;
        errdefer {
            for (record[0..n]) |f| self.allocator.free(f);
            self.allocator.free(record);
        }
        for (fields, record) |f, *r| {
            r.* = try self.allocator.dupe(u8, f);
            n += 1;
        }
        return record;
    }

    /// Free a record returned by readRecord
    pub fn freeRecord(self: *BulkCsvReader, record: [][]u8) void {
        for (record) |field| self.allocator.free(field);
        self.allocator.free(record);
    }
};

/// The records of `data`, read from a pipe that gives it in pieces, each field
/// followed by `|` and each record by a newline.
fn readPieces(gpa: Allocator, data: []const u8, piece: usize, skip_blank: bool, peeked: usize) ![]u8 {
    const fds = try std.posix.pipe();
    const out = std.fs.File{ .handle = fds[0] };
    defer out.close();
    const Feed = struct {
        fn run(fd: std.posix.fd_t, bytes: []const u8, n: usize) void {
            const in = std.fs.File{ .handle = fd };
            defer in.close();
            var i: usize = 0;
            while (i < bytes.len) : (i += n) in.writeAll(bytes[i..@min(i + n, bytes.len)]) catch return;
        }
    };
    const feeder = try @import("platform.zig").spawn(Feed.run, .{ fds[1], data, piece });
    defer feeder.join();
    var reader = try BulkCsvReader.initStream(gpa, out);
    defer reader.deinit();
    reader.skip_blank = skip_blank;
    if (peeked > 0) {
        const ahead = try reader.peek(peeked);
        const at: usize = if (std.mem.startsWith(u8, data, csv.bom)) csv.bom.len else 0;
        try std.testing.expect(std.mem.startsWith(u8, data[at..], ahead));
        if (at + ahead.len < data.len) {
            // Whole records, as many as asked for.
            var n: usize = 0;
            var it: usize = 0;
            while (csv.findRecordEnd(ahead, it, ',')) |end| : (it = end + 1) {
                if (end > it and !std.mem.eql(u8, ahead[it..end], "\r")) n += 1;
            }
            try std.testing.expectEqual(ahead.len, it);
            try std.testing.expectEqual(peeked, n);
        }
    }
    var got: std.ArrayListUnmanaged(u8) = .empty;
    errdefer got.deinit(gpa);
    while (try reader.readRecordSlices()) |fields| {
        for (fields) |f| {
            try got.appendSlice(gpa, f);
            try got.append(gpa, '|');
        }
        try got.append(gpa, '\n');
    }
    return got.toOwnedSlice(gpa);
}

test "a pipe's records do not depend on the pieces it gives" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const data = "\xEF\xBB\xBFid,t\r\n1,\"a \"\"b\"\", c\"\n\n2,\"two\nlines\"\r\n\r\n3,\n,\n4,x\r";
    const want = "id|t|\n1|a \"b\", c|\n2|two\nlines|\n3||\n||\n4|x|\n";
    for ([_]usize{ 1, 2, 3, 7, data.len }) |piece| for ([_]usize{ 0, 1, 4, 100 }) |peeked| {
        const got = try readPieces(gpa, data, piece, true, peeked);
        defer gpa.free(got);
        try std.testing.expectEqualStrings(want, got);
    };
    const got = try readPieces(gpa, "a\n\nb", 1, false, 0);
    defer gpa.free(got);
    try std.testing.expectEqualStrings("a|\n|\nb|\n", got);
    const none = try readPieces(gpa, "", 1, false, 3);
    defer gpa.free(none);
    try std.testing.expectEqualStrings("", none);
}

test "a record longer than the buffer, and rows of 256 fields and more" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    // The reader took such a record for the end of the file: the rows after it
    // were lost.
    const gpa = std.testing.allocator;
    var data: std.ArrayListUnmanaged(u8) = .empty;
    defer data.deinit(gpa);
    var want: std.ArrayListUnmanaged(u8) = .empty;
    defer want.deinit(gpa);
    try data.appendSlice(gpa, "1,\"");
    try data.appendNTimes(gpa, 'x', 5 << 20);
    try data.appendSlice(gpa, "\n\"\n2,b\n");
    try want.appendSlice(gpa, "1|");
    try want.appendNTimes(gpa, 'x', 5 << 20);
    try want.appendSlice(gpa, "\n|\n2|b|\n");
    for ([_]usize{ 255, 256, 257, 258, 1000 }) |n| for ([_][]const u8{ "f", "\"g\"" }) |f| {
        for (0..n) |i| {
            if (i > 0) try data.append(gpa, ',');
            try data.appendSlice(gpa, f);
            try want.appendSlice(gpa, std.mem.trim(u8, f, "\""));
            try want.append(gpa, '|');
        }
        try data.append(gpa, '\n');
        try want.append(gpa, '\n');
    };
    for ([_]usize{ 0, 1, 2 }) |peeked| {
        const got = try readPieces(gpa, data.items, 100_000, true, peeked);
        defer gpa.free(got);
        try std.testing.expect(std.mem.eql(u8, want.items, got));
    }
}
