//! Input a CSV reader can only guess at: refused, as DuckDB refuses it
//! (strict_mode, its default), instead of answered with rows or values lost.
//!
//! - a quoted field the file never closes: it swallows every row after it;
//! - text after a closing quote (`"5"x`), which was dropped. Spaces there are
//!   allowed, as in DuckDB;
//! - a `\r` outside quotes that is not part of a `\r\n`: two rows were read as
//!   one, or the `\r` became part of a value.
//!
//! A file whose every line ends in `\r` alone (old Mac exports) is fine, and
//! so is a file without a byte: `replacement` turns both into CSV the engine
//! reads as it is.
//!
//! Not checked, since nothing is lost: `\n` and `\r\n` in one file, and a `\r`
//! that is the last byte of the file. DuckDB refuses those too.

const std = @import("std");
const Allocator = std.mem.Allocator;
const csv = @import("csv.zig");
const fast_count = @import("fast_count.zig");
const file_map = @import("file_map.zig");
const simd = @import("simd.zig");

pub const Error = error{ UnclosedQuote, TextAfterQuote, StrayCarriageReturn };

pub fn refuses(err: anyerror) bool {
    return err == error.UnclosedQuote or err == error.TextAfterQuote or err == error.StrayCarriageReturn;
}

/// 1-based line of what the last Error is about, for the message. Like
/// engine.ragged_line: one query at a time on the CLI and in MCP.
pub var bad_line: usize = 0;

const Defect = struct { at: usize, err: Error };

const Record = struct {
    /// Where the next record starts; past the data after the last one.
    next: usize,
    defect: ?Defect = null,
};

/// The record of `data` at `start`, byte by byte, by csvql's quote rule
/// (simd.opensField), up to its first defect.
fn scanRecord(data: []const u8, start: usize, delimiter: u8) Record {
    var i = start;
    while (i < data.len) : (i += 1) {
        const c = data[i];
        if (c == '"' and simd.opensField(data, start, i, delimiter)) {
            const open = i;
            i += 1;
            while (true) : (i += 1) {
                i = std.mem.indexOfScalarPos(u8, data, i, '"') orelse
                    return .{ .next = data.len + 1, .defect = .{ .at = open, .err = error.UnclosedQuote } };
                if (i + 1 >= data.len or data[i + 1] != '"') break;
                i += 1;
            }
            const after = afterSpaces(data, i + 1);
            if (after < data.len and data[after] != delimiter and data[after] != '\n' and data[after] != '\r')
                return .{ .next = data.len + 1, .defect = .{ .at = i, .err = error.TextAfterQuote } };
        } else if (c == '\n') {
            return .{ .next = i + 1 };
        } else if (c == '\r' and i + 1 < data.len and data[i + 1] != '\n') {
            return .{ .next = data.len + 1, .defect = .{ .at = i, .err = error.StrayCarriageReturn } };
        }
    }
    return .{ .next = data.len + 1 };
}

/// The first byte of `data` from `at` on that is not a space.
pub fn afterSpaces(data: []const u8, at: usize) usize {
    var i = at;
    while (i < data.len and data[i] == ' ') i += 1;
    return i;
}

/// The first defect of the records that start in data[from..to]. Most lines
/// have no quote and no `\r` but their last byte, and are passed over whole.
const Finder = struct {
    data: []const u8,
    from: usize,
    to: usize,
    delimiter: u8,
    defect: ?Defect = null,
    /// See csv.ChunkPlan.accept.
    stop: usize = 0,

    fn run(self: *Finder) void {
        var pages = file_map.Releaser.init(self.data, self.from);
        var at = self.from;
        while (at < self.to) {
            pages.at(self.data.ptr + at);
            const end = std.mem.indexOfScalarPos(u8, self.data, at, '\n') orelse self.data.len;
            const line = self.data[at..end];
            if (std.mem.indexOfScalar(u8, line, '"') == null) {
                const cr = std.mem.indexOfScalar(u8, line, '\r');
                if (cr == null or cr.? + 1 == line.len) {
                    at = end + 1;
                    continue;
                }
            }
            const rec = scanRecord(self.data, at, self.delimiter);
            // The rest of a chunk past a defect is not looked at: `to` as the
            // stop lets the next hand-off stand.
            if (rec.defect) |d| {
                self.defect = d;
                self.stop = self.to;
                return;
            }
            at = rec.next;
        }
        self.stop = @min(at, self.data.len);
    }
};

/// The first defect of `data`, whose first record starts at `start`.
fn find(allocator: Allocator, data: []const u8, start: usize, delimiter: u8, threads: usize) !?Defect {
    if (start >= data.len) return null;
    var plan = try csv.ChunkPlan.init(allocator, data, start, @max(1, @min(threads, data.len - start)), delimiter);
    defer plan.deinit();
    const finders = try allocator.alloc(Finder, plan.count());
    defer allocator.free(finders);
    const handles = try allocator.alloc(std.Thread, plan.count());
    defer allocator.free(handles);
    while (true) {
        for (finders, 0..) |*f, i| f.* = .{ .data = data, .from = plan.start(i), .to = plan.end(i), .delimiter = delimiter };
        {
            var spawned: usize = 0;
            defer for (handles[0..spawned]) |h| h.join();
            for (finders[1..]) |*f| {
                handles[spawned] = try @import("platform.zig").spawn(Finder.run, .{f});
                spawned += 1;
            }
            finders[0].run();
        }
        // Chunk starts are right up to the first hand-off that did not hold,
        // so a defect before it is real whatever comes after.
        for (finders, 0..) |f, i| {
            if (f.defect) |d| return d;
            if (i + 1 < finders.len and f.stop != plan.start(i + 1)) break;
        }
        if (try plan.acceptStops(finders)) return null;
    }
}

fn fail(data: []const u8, d: Defect) Error {
    bad_line = 1 + std.mem.count(u8, data[0..d.at], "\n");
    return d.err;
}

/// Refuse `data`, which is not a mapped file, when it has a defect.
pub fn check(allocator: Allocator, data: []const u8, delimiter: u8, threads: usize) !void {
    const start: usize = if (std.mem.startsWith(u8, data, csv.bom)) csv.bom.len else 0;
    // The record count is not needed, but its scan finds the defects at the
    // speed of memory. It gives up (null) on a quote inside an unquoted field.
    const n = fast_count.countRecords(allocator, data[start..], false, threads, delimiter, false, false) catch |err| switch (err) {
        error.MalformedCsv => null,
        else => return err,
    };
    if (n == null) return explain(allocator, data, delimiter, threads);
}

/// The defect of `data`, with its line, or nothing when it has none.
pub fn explain(allocator: Allocator, data: []const u8, delimiter: u8, threads: usize) !void {
    const start: usize = if (std.mem.startsWith(u8, data, csv.bom)) csv.bom.len else 0;
    if (try find(allocator, data, start, delimiter, threads)) |d| return fail(data, d);
}

/// Refuse the one record `record` (its line break included), which starts on
/// line `line`: for a pipe, which is read once.
pub fn checkRecord(record: []const u8, line: usize, delimiter: u8) Error!void {
    const d = scanRecord(record, 0, delimiter).defect orelse return;
    bad_line = line + std.mem.count(u8, record[0..d.at], "\n");
    return d.err;
}

/// Whether the first line break of `data` outside quotes is a `\r` alone: then
/// every line should end in one.
pub fn endsLinesWithCr(data: []const u8, delimiter: u8) bool {
    const start: usize = if (std.mem.startsWith(u8, data, csv.bom)) csv.bom.len else 0;
    const d = scanRecord(data, start, delimiter).defect orelse return false;
    return d.err == error.StrayCarriageReturn;
}

/// CSV to read in place of `data`, or null to read it as it is. No bytes are
/// one column without a row, which DuckDB names column0. A file with `\r` line
/// breaks gets `\n`; one that has both is refused. The caller frees it.
/// `headed`: the first line is the header (not --no-input-header). Without one
/// there are no bytes for a column without a row: null, and error.EmptyFile.
pub fn replacement(allocator: Allocator, data: []const u8, delimiter: u8, headed: bool) !?[]u8 {
    if (data.len == 0 or std.mem.eql(u8, data, csv.bom)) return if (headed) try allocator.dupe(u8, "column0\n") else null;
    if (!endsLinesWithCr(data, delimiter)) return null;
    const out = try allocator.dupe(u8, data);
    errdefer allocator.free(out);
    var quoted = false;
    var field_start = true;
    var after_space = false; // one, at a field's start (simd.opensField)
    var lines: usize = 1;
    for (out, 0..) |*c, i| {
        if (i < csv.bom.len and std.mem.startsWith(u8, data, csv.bom)) continue;
        if (quoted) {
            // The second quote of a `""` opens the field again.
            if (c.* == '"') quoted = false;
            continue;
        }
        switch (c.*) {
            '"' => if (field_start or after_space or data[i - 1] == '"') {
                quoted = true;
            },
            '\r' => {
                c.* = '\n';
                lines += 1;
            },
            '\n' => {
                bad_line = lines;
                return error.StrayCarriageReturn;
            },
            else => {},
        }
        after_space = field_start and c.* == ' ';
        field_start = c.* == delimiter or c.* == '\n';
    }
    return out;
}

fn expectDefect(want: ?Defect, data: []const u8, threads: usize) !void {
    const a = std.testing.allocator;
    const got = try find(a, data, 0, ',', threads);
    try std.testing.expectEqual(want, got);
    if (want) |w| {
        try std.testing.expectError(w.err, check(a, data, ',', threads));
        try std.testing.expectEqual(1 + std.mem.count(u8, data[0..w.at], "\n"), bad_line);
    } else try check(a, data, ',', threads);
}

test "what is refused and what is not" {
    const Case = struct { []const u8, ?Defect };
    for ([_]Case{
        .{ "a,b\n1,\"x\n", .{ .at = 6, .err = error.UnclosedQuote } },
        .{ "a,b\n1,\"", .{ .at = 6, .err = error.UnclosedQuote } },
        .{ "a,b\n1,\"x\"\"", .{ .at = 6, .err = error.UnclosedQuote } },
        .{ "a\n\"5\"x\n", .{ .at = 4, .err = error.TextAfterQuote } },
        .{ "a,b,c\nx,\"b\"b,y\n", .{ .at = 10, .err = error.TextAfterQuote } },
        .{ "a\n\"5\"\tx\n", .{ .at = 4, .err = error.TextAfterQuote } },
        .{ "a\n\"5\" x\n", .{ .at = 4, .err = error.TextAfterQuote } },
        .{ "a,b\n1,2\r3,4\n", .{ .at = 7, .err = error.StrayCarriageReturn } },
        .{ "a,b\n1,\"2\"\r3,4\n", .{ .at = 9, .err = error.StrayCarriageReturn } },
        .{ "a,b\n\r1,2\n\r", .{ .at = 4, .err = error.StrayCarriageReturn } },
        .{ "a,b\n1,2\r\r\n", .{ .at = 7, .err = error.StrayCarriageReturn } },
        // The first defect, though a literal quote comes before it.
        .{ "a\n5\" x\n\"5\"x\n", .{ .at = 9, .err = error.TextAfterQuote } },
        .{ "", null },
        .{ "a", null },
        .{ "a,b\r\n1,2\r\n\r\n3,4\r", null },
        .{ "a,b\n1,\"x \"\"y\"\"\"\n2,\"\"\n", null },
        .{ "a,b\n\"x\"  ,\"y\" \n", null },
        .{ "a\n\"x\" ", null },
        .{ "a,b\n5\" x,y\"\"z\n \"q,r\"\n", null },
        .{ "a,b\n\"x\ry\",\"\r\n\r\"\r\n", null },
    }) |c| for ([_]usize{ 1, 2, 3, 7 }) |threads| try expectDefect(c[1], c[0], threads);
}

test "the fast scan refuses what the exact one does, at any place and thread count" {
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    const pieces = [_][]const u8{ "x", "yy", ",", ",", "\n", "\n", "\r\n", "\"q\"", "\"q,\n\"", "\"\"", "\"a\"\"b\"", " ", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz" };
    const rare = [_][]const u8{ "\"", "\r", "\"k\"k", "\"k\" ", "\"k\"  k" };
    var data = std.ArrayList(u8){};
    defer data.deinit(a);
    var refused: usize = 0;
    var fast: usize = 0;
    for (0..20000) |_| {
        data.clearRetainingCapacity();
        const defects = r.uintLessThan(usize, 3);
        for (0..r.uintLessThan(usize, 60)) |_| {
            // Quotes mostly at the start of a field, or the exact scan would
            // do all the work.
            const p = pieces[r.uintLessThan(usize, pieces.len)];
            const last = if (data.items.len == 0) '\n' else data.items[data.items.len - 1];
            if (p[0] == '"' and last != ',' and last != '\n') continue;
            if (last == '"' and p[0] != ',' and p[0] != '\n' and p[0] != '\r' and r.uintLessThan(usize, 20) > 0) continue;
            try data.appendSlice(a, p);
        }
        for (0..defects) |_| {
            const at = r.uintAtMost(usize, data.items.len);
            try data.insertSlice(a, at, rare[r.uintLessThan(usize, rare.len)]);
        }
        const want = try find(a, data.items, 0, ',', 1);
        if (want != null) refused += 1;
        for ([_]usize{ 2, 5 }) |t| try std.testing.expectEqual(want, try find(a, data.items, 0, ',', t));
        if (fast_count.countRecords(a, data.items, false, 1, ',', false, false)) |n| {
            if (n != null) {
                fast += 1;
                try std.testing.expectEqual(@as(?Defect, null), want);
            }
        } else |err| {
            fast += 1;
            try std.testing.expectEqual(error.MalformedCsv, err);
            try std.testing.expect(want != null);
        }
    }
    try std.testing.expect(refused > 3000 and fast > 5000);
}

test "replacement: no bytes, and lines that end in a carriage return alone" {
    const a = std.testing.allocator;
    const Case = struct { []const u8, ?[]const u8 };
    for ([_]Case{
        .{ "", "column0\n" },
        .{ csv.bom, "column0\n" },
        .{ "a,b\r1,2\r3,4", "a,b\n1,2\n3,4" },
        .{ csv.bom ++ "a,b\r1,2\r", csv.bom ++ "a,b\n1,2\n" },
        .{ "a\r\"x\r\n\"\"y\"\r2\r", "a\n\"x\r\n\"\"y\"\n2\n" },
        .{ "a,b\n1,2\n", null },
        .{ "a,b\r\n1,2\r\n", null },
        .{ "a,b\r", null },
        .{ "a,b", null },
    }) |c| {
        const got = try replacement(a, c[0], ',', true);
        defer if (got) |g| a.free(g);
        if (c[1]) |w| try std.testing.expectEqualStrings(w, got.?) else try std.testing.expect(got == null);
    }
    try std.testing.expectError(error.StrayCarriageReturn, replacement(a, "a,b\r1,2\r3,4\n", ',', true));
    try std.testing.expect(try replacement(a, "", ',', false) == null);
    try std.testing.expectEqual(@as(usize, 3), bad_line);
}

test "the scan that answers queries finds the same record, fields and defects" {
    var prng = std.Random.DefaultPrng.init(758);
    const random = prng.random();
    var buf: [90]u8 = undefined;
    var refused: usize = 0;
    for (0..200_000) |round| {
        const delimiter: u8 = if (round % 3 == 0) '\t' else ',';
        const text: []const u8 = if (round % 2 == 0) "ab,,\"\"\t \r\n" else "abcdefghijklmnopq,,,\"\"\"\" \t";
        const data = buf[0..random.uintLessThan(usize, buf.len + 1)];
        for (data) |*c| c.* = text[random.uintLessThan(usize, text.len)];
        const start = random.uintLessThan(usize, data.len + 1);

        // The fields byte by byte, by the rule of scanRecord above.
        var want: [90]usize = undefined;
        var n: usize = 0;
        var at = start;
        var quoted = false;
        const end: ?usize = while (at < data.len) : (at += 1) {
            const c = data[at];
            if (quoted) {
                if (c != '"') continue;
                if (at + 1 < data.len and data[at + 1] == '"') at += 1 else quoted = false;
            } else if (c == '\n') {
                break at;
            } else if (c == '"') {
                const before = data[start..at];
                quoted = before.len == 0 or before[before.len - 1] == delimiter or std.mem.eql(u8, before, " ") or
                    (before.len > 1 and before[before.len - 1] == ' ' and before[before.len - 2] == delimiter);
            } else if (c == delimiter) {
                want[n] = at;
                n += 1;
            }
        } else null;
        const defect = scanRecord(data, start, delimiter).defect != null;
        refused += @intFromBool(defect);

        var positions: [90]usize = undefined;
        const got = simd.scanRecordFused(data, start, delimiter, &positions);
        errdefer std.debug.print("{f} from {d}\n", .{ std.json.fmt(data, .{}), start });
        try std.testing.expectEqual(end, got.end);
        try std.testing.expectEqualSlices(usize, want[0..n], positions[0..got.comma_count]);
        try std.testing.expectEqual(defect, got.suspect);
        try std.testing.expect(got.had_quote or !got.suspect);
        const only_end = simd.scanRecordEnd(data, start, delimiter);
        try std.testing.expectEqual(end, only_end.end);
        try std.testing.expectEqual(defect, only_end.suspect);
    }
    try std.testing.expect(refused > 20_000 and refused < 180_000);
}

test "fast_count counts the records, or says it cannot, whatever the quotes" {
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(759);
    const random = prng.random();
    const fields = [_][]const u8{ "", "a", "bcdefghij", " k ", "\"x\"", "\"y,\nz\"", " \"p,\nq\"", " \"r\"  ", "\"s\"\"t\"", "\"\"" };
    const ends = [_][]const u8{ ",", ",", "\n", "\r\n" };
    const odd = [_][]const u8{ "t\"u", "  \"v\"", "\"", "\"w\"x", "\r" };
    var counted: usize = 0;
    var refused: usize = 0;
    var buf = std.ArrayList(u8){};
    defer buf.deinit(a);
    for (0..40_000) |round| {
        buf.clearRetainingCapacity();
        for (0..random.uintLessThan(usize, 120)) |_| {
            // One file in four has a literal quote or a defect here and there.
            const from: []const []const u8 = if (round % 4 == 0 and random.uintLessThan(usize, 40) == 0) &odd else &fields;
            try buf.appendSlice(a, from[random.uintLessThan(usize, from.len)]);
            try buf.appendSlice(a, ends[random.uintLessThan(usize, ends.len)]);
        }
        const data = buf.items;

        var want: u64 = 0;
        var defect = false;
        var literal = false;
        var at: usize = 0;
        while (at < data.len and !defect) {
            const rec = scanRecord(data, at, ',');
            defect = rec.defect != null;
            want += 1;
            // A quote outside a quoted field that opens none.
            var i = at;
            var quoted = false;
            while (i < @min(rec.next, data.len)) : (i += 1) {
                if (data[i] != '"') continue;
                if (!quoted) {
                    quoted = simd.opensField(data, at, i, ',');
                    if (!quoted) literal = true;
                } else if (i + 1 < data.len and data[i + 1] == '"') i += 1 else quoted = false;
            }
            at = rec.next;
        }
        errdefer std.debug.print("{f}: {d} records, defect {}, literal {}\n", .{ std.json.fmt(data, .{}), want, defect, literal });
        const got = fast_count.countRecords(a, data, false, 1 + random.uintLessThan(usize, 4), ',', false, false) catch |err| {
            try std.testing.expectEqual(error.MalformedCsv, err);
            try std.testing.expect(defect);
            refused += 1;
            continue;
        };
        if (got) |count| {
            try std.testing.expect(!defect);
            try std.testing.expectEqual(want, count);
            counted += 1;
        } else try std.testing.expect(literal or defect);
    }
    try std.testing.expect(counted > 30_000 and refused > 1_000);
}
