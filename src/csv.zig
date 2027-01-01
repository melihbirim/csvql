const std = @import("std");
const Allocator = std.mem.Allocator;
const options_mod = @import("options.zig");
const simd = @import("simd.zig");
const file_map = @import("file_map.zig");
const wellformed = @import("wellformed.zig");

/// Re-export options so callers that only import csv can access Options/OutputFormat.
pub const options = options_mod;

/// Header names + where the data begins, for the mmap-based scan paths.
/// With `--no-input-header` the first row is data and names are synthesized c1..cN;
/// otherwise the first line is the header and data starts after it.
pub const MmapHeader = struct {
    names: [][]const u8, // slices into `data`, or allocated when `owned`
    data_start: usize,
    /// The names were allocated: "cN" names under --no-input-header, or a
    /// header with a `""` pair, which is unescaped as every other path does.
    owned: bool,

    pub fn deinit(self: MmapHeader, a: Allocator) void {
        if (self.owned) for (self.names) |n| a.free(n);
        a.free(self.names);
    }
};

/// Find the absolute index of the `\n` that ends the CSV record starting at
/// `start`, skipping `\n` bytes that appear inside a quoted field (RFC 4180
/// allows literal newlines inside `"..."`). Returns null when the record runs
/// to the end of `data` with no terminating newline.
///
/// Mirrors BulkCsvReader.findRecordEnd in bulk_csv.zig, but works on a plain
/// slice with an explicit start offset so mmap-based scan loops that don't
/// go through BulkCsvReader can stay quote-aware too.
pub fn findRecordEnd(data: []const u8, start: usize, delimiter: u8) ?usize {
    // Fast path: SIMD-scan for the next newline, then SIMD-scan the span
    // before it for a quote byte. Most rows have no quotes at all, so this
    // skips the scalar state machine below entirely for the common case.
    // Any quote byte in the span (even one that wouldn't actually open a
    // quoted field, e.g. mid-field) falls back to the scalar path — that's
    // always correct, just conservative.
    const nl = std.mem.indexOfScalarPos(u8, data, start, '\n') orelse return null;
    if (std.mem.indexOfScalarPos(u8, data[0..nl], start, '"') == null) {
        return nl;
    }
    if (findRecordEndPrefixXor(data, start, delimiter)) |e| return e;
    return findRecordEndScalar(data, start, delimiter);
}

/// Byte ranges for parallel workers, made exact by checking each hand-off.
///
/// A split point is first guessed: the byte after the next newline past an
/// even share of the file. That guess assumes the point is outside quotes,
/// and a quoted field holding a newline breaks it: the next worker then
/// starts in the middle of a record. No look at the bytes near the point can
/// tell, because every byte sequence is valid both inside and outside quotes.
///
/// The workers can tell. Worker 0 starts at the first record, and each worker
/// parses its records quote-aware, so it knows where its last record really
/// ends. If that is where the next worker started, the next start is a real
/// record start, and by induction every start is. After the workers ran,
/// `accept` checks each hand-off. On a mismatch it moves the next start to
/// where the record really ends and the caller runs the workers again; each
/// round fixes at least the first wrong start, so the rounds end.
pub const ChunkPlan = struct {
    /// starts[i] is worker i's first byte; starts[n] is data.len.
    starts: []usize,
    data: []const u8,
    delimiter: u8,
    allocator: std.mem.Allocator,

    pub fn init(allocator: std.mem.Allocator, data: []const u8, data_start: usize, n: usize, delimiter: u8) !ChunkPlan {
        return plan(allocator, data, data_start, n, delimiter, false);
    }

    /// The same for many chunks of a mapped file (file_map.map). Each start is
    /// looked up on pages of its own, 64 KB or so: these are given back.
    pub fn initMapped(allocator: std.mem.Allocator, data: []const u8, data_start: usize, n: usize, delimiter: u8) !ChunkPlan {
        return plan(allocator, data, data_start, n, delimiter, true);
    }

    fn plan(allocator: std.mem.Allocator, data: []const u8, data_start: usize, n: usize, delimiter: u8, mapped: bool) !ChunkPlan {
        const starts = try allocator.alloc(usize, n + 1);
        const body = data.len - data_start;
        starts[0] = data_start;
        for (1..n) |i| {
            starts[i] = @max(starts[i - 1], recordAfter(data, data_start + body / n * i, delimiter));
            if (mapped and i % 32 == 0) file_map.releaseRange(data, starts[i - 32], starts[i]);
        }
        starts[n] = data.len;
        return .{ .starts = starts, .data = data, .delimiter = delimiter, .allocator = allocator };
    }

    /// Where the first record that starts after `at` does, if `at` is in no
    /// quoted field: a guess.
    pub fn recordAfter(data: []const u8, at: usize, delimiter: u8) usize {
        return if (findRecordEnd(data, at, delimiter)) |nl| nl + 1 else data.len;
    }

    pub fn deinit(self: *ChunkPlan) void {
        self.allocator.free(self.starts);
    }

    pub fn count(self: ChunkPlan) usize {
        return self.starts.len - 1;
    }

    pub fn start(self: ChunkPlan, i: usize) usize {
        return self.starts[i];
    }

    pub fn end(self: ChunkPlan, i: usize) usize {
        return self.starts[i + 1];
    }

    /// `stops[i]` is what worker i reports: its end when its last record
    /// ended exactly there, the start of its last record when that record
    /// ran past the end, or, for a worker that reads past its end to finish
    /// a record, the byte after that record. Returns true when every
    /// hand-off held. Otherwise moves each start that did not hold to its
    /// predecessor's real record end and returns false: run again.
    /// `accept` on the `stop` field of each worker context. Once every
    /// hand-off holds, a worker that is `suspect` met input csvql refuses: the
    /// error says which (wellformed.zig). Before, it may have started in the
    /// middle of a quoted field and seen it wrong.
    pub fn acceptWorkers(self: *ChunkPlan, contexts: anytype) !bool {
        if (!try self.acceptStops(contexts)) return false;
        for (contexts) |c| {
            if (c.suspect) try wellformed.explain(self.allocator, self.data, self.delimiter, self.count());
        }
        return true;
    }

    /// acceptWorkers for workers that look for no such input.
    pub fn acceptStops(self: *ChunkPlan, contexts: anytype) !bool {
        const stops = try self.allocator.alloc(usize, contexts.len);
        defer self.allocator.free(stops);
        for (contexts, 0..) |c, i| stops[i] = c.stop;
        return self.accept(stops);
    }

    pub fn accept(self: *ChunkPlan, stops: []const usize) bool {
        var ok = true;
        const n = self.count();
        for (0..n - 1) |i| {
            const next = self.starts[i + 1];
            const stop = stops[i];
            if (stop == next or self.starts[i] >= next) continue;
            const real = if (stop > next)
                stop
            else if (findRecordEnd(self.data, stop, self.delimiter)) |nl| nl + 1 else self.data.len;
            if (real == next) continue;
            ok = false;
            self.starts[i + 1] = real;
        }
        if (!ok) {
            for (1..n) |i| {
                if (self.starts[i] < self.starts[i - 1]) self.starts[i] = self.starts[i - 1];
            }
        }
        return ok;
    }
};

/// bit i = XOR of bits 0..i. Six shift-xor pairs; the hardware has a single
/// PMULL that does this, but the portable form is already cheap next to a
/// per-byte loop.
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

/// Find a record end across quoted fields without branching on each quote.
///
/// The scalar path below has to look at every byte because it carries quote
/// state one byte at a time. That is why quoting used to cost csvql its whole
/// advantage: the unquoted path skips 16 bytes whenever no delimiter, newline
/// or quote is present, and a single quote switches that skipping off.
///
/// Prefix XOR over the quote mask recovers it. Each 64-byte block computes
/// which bytes sit inside a quoted field as a bitmask, so newlines inside
/// quotes are masked away arithmetically and the block is still processed in
/// one step.
///
/// Returns null when the block is not well formed under csvql's rule that a
/// quote only opens a field at a field start; the caller then uses the scalar
/// parser, which is always correct, just slower.
fn findRecordEndPrefixXor(data: []const u8, start: usize, delimiter: u8) ?usize {
    const B = 64;
    var i = start;
    var carry: u64 = 0; // all ones while inside a quoted field
    var prev_was_struct: u64 = 1; // `start` is treated as a field start

    while (i + B <= data.len) : (i += B) {
        const chunk: @Vector(B, u8) = data[i..][0..B].*;
        const q: u64 = @bitCast(chunk == @as(@Vector(B, u8), @splat('"')));
        const d: u64 = @bitCast(chunk == @as(@Vector(B, u8), @splat(delimiter)));
        const n: u64 = @bitCast(chunk == @as(@Vector(B, u8), @splat('\n')));

        if (q == 0) {
            const real_nl = n & ~carry;
            if (real_nl != 0) return i + @ctz(real_nl);
            prev_was_struct = ((d | n) >> (B - 1)) & 1;
            continue;
        }

        const in_quote = prefixXor(q) ^ carry;
        const struct_mask = d | n;
        const opens = in_quote & ~((in_quote << 1) | (carry & 1));
        // A field may open after a delimiter or newline. The second quote of an
        // "" escape also reads as an open here, so a preceding quote counts too.
        // Anything else is a stray quote inside an unquoted field, where csvql
        // keeps it as a literal and this would wrongly toggle.
        const prev_ok = (struct_mask << 1) | prev_was_struct | (q << 1);
        if (opens & ~prev_ok != 0) return null;

        const real_nl = n & ~in_quote;
        if (real_nl != 0) return i + @ctz(real_nl);

        carry = @as(u64, 0) -% ((in_quote >> (B - 1)) & 1);
        prev_was_struct = ((struct_mask & ~in_quote) >> (B - 1)) & 1;
    }
    return null; // ran out of whole blocks; the scalar path finishes the tail
}

fn findRecordEndScalar(data: []const u8, start: usize, delimiter: u8) ?usize {
    var i = start;
    var in_quote = false;
    var at_field_start = true;
    while (i < data.len) {
        const c = data[i];
        if (in_quote) {
            if (c == '"') {
                if (i + 1 < data.len and data[i + 1] == '"') {
                    i += 2;
                    continue;
                }
                in_quote = false;
                at_field_start = false;
            }
            i += 1;
            continue;
        }
        if (c == '"' and at_field_start) {
            in_quote = true;
            at_field_start = false;
        } else if (c == delimiter) {
            at_field_start = true;
        } else if (c == '\n') {
            return i;
        } else {
            at_field_start = false;
        }
        i += 1;
    }
    return null;
}

test "ChunkPlan ends with every worker starting at a record" {
    // Workers are simulated: each parses its range quote-aware and reports
    // as the real ones do. Records hold quoted newlines followed by text
    // that looks like records, so many guessed starts are wrong.
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(11);
    const r = prng.random();
    var data = std.ArrayList(u8){};
    defer data.deinit(allocator);
    var real = std.AutoHashMap(usize, void).init(allocator);
    defer real.deinit();
    for (0..200) |_| {
        data.clearRetainingCapacity();
        real.clearRetainingCapacity();
        try data.appendSlice(allocator, "a,b\n");
        const rows = 1 + r.uintLessThan(usize, 60);
        for (0..rows) |_| {
            try real.put(data.items.len, {});
            try data.append(allocator, 'x');
            if (r.boolean()) {
                try data.appendSlice(allocator, ",\"");
                for (0..r.uintLessThan(usize, 4)) |_| try data.appendSlice(allocator, "\n1,2\n\"\"");
                try data.append(allocator, '"');
            }
            try data.append(allocator, '\n');
        }
        try real.put(data.items.len, {});
        for (2..9) |n| {
            var plan = try ChunkPlan.init(allocator, data.items, 4, n, ',');
            defer plan.deinit();
            var stops: [8]usize = undefined;
            var rounds: usize = 0;
            while (true) : (rounds += 1) {
                try std.testing.expect(rounds <= n);
                for (0..n) |i| {
                    // Slice-style worker: parse inside [start, end) only.
                    const s = plan.start(i);
                    const e = plan.end(i);
                    var pos = s;
                    stops[i] = e;
                    while (pos < e) {
                        const nl = findRecordEnd(data.items[0..e], pos, ',') orelse {
                            stops[i] = pos;
                            break;
                        };
                        pos = nl + 1;
                    }
                }
                if (plan.accept(stops[0..n])) break;
            }
            for (0..n) |i| try std.testing.expect(real.contains(plan.start(i)));
        }
    }
}

test "findRecordEndPrefixXor agrees with the scalar path or declines" {
    const T = struct {
        fn both(data: []const u8) !void {
            const want = findRecordEndScalar(data, 0, ',');
            if (findRecordEndPrefixXor(data, 0, ',')) |got| {
                try std.testing.expectEqual(want, @as(?usize, got));
            }
        }
    };
    const pad = "z" ** 70; // force at least one full 64-byte block
    try T.both("a,b,c\n" ++ pad);
    try T.both("a,\"b,c\",d\n" ++ pad);
    try T.both("a,\"b\nc\",d\n" ++ pad);
    try T.both("a,\"b\"\"c\",d\n" ++ pad);
    try T.both("a,b\"c,d\n" ++ pad); // stray quote: must decline, never answer wrongly
    try T.both("\"a\",\"b\",\"c\"\n" ++ pad);
    try T.both("a,\"\",b\n" ++ pad);
    try T.both(pad ++ "\na,b\n");
}

/// UTF-8 byte order mark. Excel's "CSV UTF-8" export writes one at the very
/// start of the file; left in place it glues onto the first header name and
/// breaks every lookup for that column (issue #103).
pub const bom = "\xEF\xBB\xBF";

/// Where the first record starts: after the byte order mark and any blank
/// lines, which DuckDB skips at the top of a file whatever its columns. A file
/// of blank lines only has its last one as its first record.
pub fn firstRecord(data: []const u8) usize {
    const start: usize = if (std.mem.startsWith(u8, data, bom)) bom.len else 0;
    var at = start;
    while (at < data.len) {
        const end = blankLineEnd(data, at) orelse return at;
        if (end == data.len) return at;
        at = end;
    }
    return at;
}

/// Where the line after the blank line at `at` starts, or null when the line
/// there is not blank.
pub fn blankLineEnd(data: []const u8, at: usize) ?usize {
    if (data[at] == '\n') return at + 1;
    if (data[at] == '\r' and at + 1 < data.len and data[at + 1] == '\n') return at + 2;
    return null;
}

pub fn resolveMmapHeader(a: Allocator, data: []const u8, opts: options_mod.Options) !MmapHeader {
    const first = firstRecord(data);
    if (first == data.len) return error.NoHeader;
    // Quote-aware, so a quoted header name may hold the delimiter or a newline.
    // A header that ends the file without one has no rows.
    const nl = findRecordEnd(data, first, opts.delimiter) orelse data.len;
    var line = data[first..nl];
    if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];

    // No column limit: count the fields, then fill exactly that many names.
    var n: usize = 0;
    var count_it = simd.FieldIterator.init(line, opts.delimiter);
    while (count_it.next()) |_| n += 1;

    const names = try a.alloc([]const u8, n);
    errdefer a.free(names);
    if (opts.no_input_header) {
        for (names, 0..) |*nm, i| nm.* = try std.fmt.allocPrint(a, "c{d}", .{i + 1});
        return .{ .names = names, .data_start = first, .owned = true };
    }
    var it = simd.FieldIterator.init(line, opts.delimiter);
    var doubled_quote = false;
    for (names) |*nm| {
        nm.* = it.next().?;
        if (simd.hasDoubledQuote(nm.*)) doubled_quote = true;
    }
    if (doubled_quote) {
        // `"qu""ote"` names the column qu"ote, as the sequential reader and
        // DuckDB read it. Copy every name so the header frees uniformly.
        var done: usize = 0;
        errdefer for (names[0..done]) |nm| a.free(nm);
        for (names) |*nm| {
            const raw = nm.*;
            if (simd.hasDoubledQuote(raw)) {
                // unescapeQuotes returns a prefix of a raw.len allocation.
                const tmp = try simd.unescapeQuotes(a, raw);
                defer a.free(@constCast(tmp.ptr)[0..raw.len]);
                nm.* = try a.dupe(u8, tmp);
            } else {
                nm.* = try a.dupe(u8, raw);
            }
            done += 1;
        }
    }
    return .{ .names = names, .data_start = @min(nl + 1, data.len), .owned = doubled_quote };
}

/// RFC 4180 compliant CSV reader
pub const CsvReader = struct {
    file: std.fs.File,
    allocator: Allocator,
    delimiter: u8,
    buffer: [262144]u8, // Increased to 256KB for fewer syscalls
    buffer_pos: usize,
    buffer_len: usize,
    eof: bool,
    putback_byte: ?u8,
    /// Skip blank lines, as blankLineIsRow says for a file with more than
    /// one column. The caller sets it once it has read the header.
    skip_blank: bool = false,

    pub fn init(allocator: Allocator, file: std.fs.File) CsvReader {
        return CsvReader{
            .file = file,
            .allocator = allocator,
            .delimiter = ',',
            .buffer = undefined,
            .buffer_pos = 0,
            .buffer_len = 0,
            .eof = false,
            .putback_byte = null,
        };
    }

    fn readByte(self: *CsvReader) !?u8 {
        // Check if there's a putback byte first
        if (self.putback_byte) |byte| {
            self.putback_byte = null;
            return byte;
        }

        if (self.buffer_pos >= self.buffer_len) {
            if (self.eof) return null;
            self.buffer_len = try self.file.read(&self.buffer);
            self.buffer_pos = 0;
            if (self.buffer_len == 0) {
                self.eof = true;
                return null;
            }
        }
        const byte = self.buffer[self.buffer_pos];
        self.buffer_pos += 1;
        return byte;
    }

    fn putBackByte(self: *CsvReader, byte: u8) void {
        self.putback_byte = byte;
    }

    /// Batch-copy a run of plain content bytes directly out of the current
    /// buffer, stopping at the first byte that needs its own decision (a
    /// delimiter/CR/LF outside quotes, or a `"` inside quotes) — instead of
    /// the one-append-per-byte cost that dominates readRecord on long
    /// fields (#175 follow-up: this was ~44s of system time on a 345MB
    /// stdin file, from field_buffer reallocating on every single byte).
    /// No-op (falls through to the caller's own per-byte readByte loop)
    /// whenever a putback byte is pending or the buffer is already
    /// exhausted, so it never changes behavior — only batches the common
    /// case where several plain bytes are already sitting in the buffer.
    fn batchAppendPlainRun(self: *CsvReader, field_buffer: *std.ArrayList(u8), in_quotes: bool) !void {
        if (self.putback_byte != null) return;
        var scan = self.buffer_pos;
        while (scan < self.buffer_len) : (scan += 1) {
            const c = self.buffer[scan];
            if (in_quotes) {
                if (c == '"') break;
            } else if (c == self.delimiter or c == '\r' or c == '\n') break;
        }
        if (scan > self.buffer_pos) {
            try field_buffer.appendSlice(self.allocator, self.buffer[self.buffer_pos..scan]);
            self.buffer_pos = scan;
        }
    }

    /// Read the next CSV record
    pub fn readRecord(self: *CsvReader) !?[][]u8 {
        var fields = std.ArrayList([]u8){};
        errdefer {
            for (fields.items) |field| {
                self.allocator.free(field);
            }
            fields.deinit(self.allocator);
        }

        var field_buffer = std.ArrayList(u8){};
        defer field_buffer.deinit(self.allocator);

        var in_quotes = false;
        var at_start = true;

        while (true) {
            const byte_opt = try self.readByte();
            const byte = byte_opt orelse {
                // EOF - handle last field
                if (field_buffer.items.len > 0 or fields.items.len > 0 or !at_start) {
                    try fields.append(self.allocator, try field_buffer.toOwnedSlice(self.allocator));
                }
                if (fields.items.len == 0) {
                    return null;
                }
                return try fields.toOwnedSlice(self.allocator);
            };

            const first = at_start;
            at_start = false;

            if (in_quotes) {
                if (byte == '"') {
                    // Check for escaped quote
                    const next_opt = try self.readByte();
                    if (next_opt) |next| {
                        if (next == '"') {
                            // Escaped quote
                            try field_buffer.append(self.allocator, '"');
                        } else {
                            // End of quoted field
                            in_quotes = false;
                            // Put back the byte
                            self.putBackByte(next);
                        }
                    } else {
                        // EOF after quote
                        in_quotes = false;
                    }
                } else {
                    try field_buffer.append(self.allocator, byte);
                    try self.batchAppendPlainRun(&field_buffer, true);
                }
            } else {
                if (byte == '"' and field_buffer.items.len == 0) {
                    // Start of quoted field
                    in_quotes = true;
                } else if (byte == self.delimiter) {
                    // End of field
                    try fields.append(self.allocator, try field_buffer.toOwnedSlice(self.allocator));
                    field_buffer = std.ArrayList(u8){};
                } else if (byte == '\r') {
                    // Handle CR - check for LF
                    const next_opt = try self.readByte();
                    if (next_opt) |next| {
                        if (next != '\n') {
                            self.putBackByte(next);
                        }
                    }
                    if (first and self.skip_blank) {
                        at_start = true;
                        continue;
                    }
                    // End of record
                    try fields.append(self.allocator, try field_buffer.toOwnedSlice(self.allocator));
                    return try fields.toOwnedSlice(self.allocator);
                } else if (byte == '\n') {
                    if (first and self.skip_blank) {
                        at_start = true;
                        continue;
                    }
                    // End of record
                    try fields.append(self.allocator, try field_buffer.toOwnedSlice(self.allocator));
                    return try fields.toOwnedSlice(self.allocator);
                } else {
                    try field_buffer.append(self.allocator, byte);
                    try self.batchAppendPlainRun(&field_buffer, false);
                }
            }
        }
    }

    /// Free a record returned by readRecord
    pub fn freeRecord(self: *CsvReader, record: [][]u8) void {
        for (record) |field| {
            self.allocator.free(field);
        }
        self.allocator.free(record);
    }
};

/// CSV writer with buffering
pub const CsvWriter = struct {
    file: std.fs.File,
    delimiter: u8,
    buffer: [1048576]u8, // 1MB buffer for fewer write syscalls
    buffer_pos: usize,

    pub fn init(file: std.fs.File) CsvWriter {
        return CsvWriter{
            .file = file,
            .delimiter = ',',
            .buffer = undefined,
            .buffer_pos = 0,
        };
    }

    pub fn writeToBuffer(self: *CsvWriter, data: []const u8) !void {
        if (data.len >= self.buffer.len) {
            try self.flush();
            return self.file.writeAll(data);
        }
        var remaining = data;
        while (remaining.len > 0) {
            const space_left = self.buffer.len - self.buffer_pos;
            if (space_left == 0) {
                try self.flush();
                continue;
            }

            const to_copy = @min(remaining.len, space_left);
            @memcpy(self.buffer[self.buffer_pos..][0..to_copy], remaining[0..to_copy]);
            self.buffer_pos += to_copy;
            remaining = remaining[to_copy..];
        }
    }

    pub fn writeRecord(self: *CsvWriter, fields: []const []const u8) !void {
        for (fields, 0..) |field, i| {
            if (i > 0) {
                try self.writeToBuffer(&[_]u8{self.delimiter});
            }

            if (fieldNeedsQuotes(field, self.delimiter, fields.len)) {
                try self.writeToBuffer("\"");
                // Escape quotes
                for (field) |c| {
                    if (c == '"') {
                        try self.writeToBuffer("\"\"");
                    } else {
                        try self.writeToBuffer(&[_]u8{c});
                    }
                }
                try self.writeToBuffer("\"");
            } else {
                try self.writeToBuffer(field);
            }
        }
        try self.writeToBuffer("\n");
    }

    pub fn flush(self: *CsvWriter) !void {
        if (self.buffer_pos > 0) {
            try self.file.writeAll(self.buffer[0..self.buffer_pos]);
            self.buffer_pos = 0;
        }
    }
};

/// Whether DuckDB's CSV sniffer reads `s` as a number, which decides whether
/// a column is numeric or text (a column is text when a value in its sample
/// is neither empty nor a number). Stricter than the value parsers, which
/// accept `1_000`, `+5` or `inf`: DuckDB casts those too, but its sniffer
/// types such a column as text, so MIN/MAX and ORDER BY compare strings.
///
/// Spaces around the value are allowed. Then: `nan` in any case, with an
/// optional `-`; `0x` + hex digits or `0b` + binary digits, unsigned; or an
/// optional `-`, digits with an optional fraction (`5.`, `.5`) and an
/// optional exponent. An unsigned number whose integer part has a leading
/// zero (`00012`, `012.5`) is text, as zip codes and ids should be.
pub fn sniffsAsNumber(raw: []const u8) bool {
    const s = std.mem.trim(u8, raw, " ");
    if (s.len == 0) return false;
    const neg = s[0] == '-';
    const body = if (neg) s[1..] else s;
    if (std.ascii.eqlIgnoreCase(body, "nan")) return true;
    if (!neg and body.len > 2 and body[0] == '0') {
        const digits = body[2..];
        if (body[1] == 'x' or body[1] == 'X') {
            for (digits) |c| if (!std.ascii.isHex(c)) return false;
            return true;
        }
        if (body[1] == 'b' or body[1] == 'B') {
            for (digits) |c| if (c != '0' and c != '1') return false;
            return true;
        }
    }
    var i: usize = 0;
    while (i < body.len and std.ascii.isDigit(body[i])) i += 1;
    const int_len = i;
    if (!neg and int_len > 1 and body[0] == '0') return false;
    var frac_len: usize = 0;
    if (i < body.len and body[i] == '.') {
        i += 1;
        while (i < body.len and std.ascii.isDigit(body[i])) : (i += 1) frac_len += 1;
    }
    if (int_len + frac_len == 0) return false;
    if (i < body.len and (body[i] == 'e' or body[i] == 'E')) {
        i += 1;
        if (i < body.len and (body[i] == '+' or body[i] == '-')) i += 1;
        const exp_start = i;
        while (i < body.len and std.ascii.isDigit(body[i])) i += 1;
        if (i == exp_start) return false;
    }
    return i == body.len;
}

test "sniffsAsNumber agrees with DuckDB's CSV sniffer" {
    // Each answer is DuckDB 1.5's type for a column holding the value.
    const numbers = [_][]const u8{
        "0",    "7",    "-0",  "-00",    "-012",  "1e3",   "1.5E3",                "1E-3", "1.5e+2", ".5",
        "-.5",  "5.",   "1.",  "0.5",    "0e1",   "1e400", "99999999999999999999", "nan",  "NaN",    "-nan",
        "0x10", "0X10", "0x0", "0x00ff", "0b101", " 7",    "7 ",                   " -7 ",
    };
    const texts = [_][]const u8{
        "",      "1_000", "1_0.5", "_1",    "1__0", "+5",  "+.5", "inf",      "-inf", "Infinity",
        "00012", "00.5",  "012.5", "-0x10", "0xG",  "0b2", "0o7", "0x1p3",    "1e",   "1.2.3",
        "--1",   "-",     ".",     "- 7",   "1d",   "1f",  "abc", "\u{0661}",
    };
    for (numbers) |v| std.testing.expect(sniffsAsNumber(v)) catch |e| {
        std.debug.print("expected a number: [{s}]\n", .{v});
        return e;
    };
    for (texts) |v| std.testing.expect(!sniffsAsNumber(v)) catch |e| {
        std.debug.print("expected text: [{s}]\n", .{v});
        return e;
    };
}

/// Whether a blank line (empty, or a lone \r before the newline) is a
/// record. DuckDB's rule: in a file with more than one column it is skipped;
/// with one column it is a row whose value is empty (NULL in DuckDB). Every
/// scan path asks this with the header's column count.
pub fn blankLineIsRow(n_cols: usize) bool {
    return n_cols <= 1;
}

/// Whether a field is written quoted. A field holding the delimiter, a
/// comma, a quote or a line break must be, or it would not read back as one
/// field. So must the only field of a one-column row when it is empty: the
/// row would otherwise be a blank line, which CSV readers skip.
pub fn fieldNeedsQuotes(field: []const u8, delimiter: u8, n_fields: usize) bool {
    if (field.len == 0) return n_fields == 1;
    if (std.mem.indexOfAny(u8, field, ",\"\r\n") != null) return true;
    return delimiter != ',' and std.mem.indexOfScalar(u8, field, delimiter) != null;
}

/// Appends one CSV record to `out`, byte-for-byte as CsvWriter.writeRecord
/// writes it, so threads can format rows in parallel and concatenate the
/// buffers in order. Keep the two in step.
///
/// Fields that sit one delimiter apart in memory (a row split in place, as
/// the parallel paths do) are written as one copy of the bytes they span
/// when none of them needs quotes: one scan and one memcpy per row, not one
/// check and one append per field.
pub fn appendCsvRecord(out: *std.ArrayList(u8), allocator: Allocator, fields: []const []const u8, delimiter: u8) !void {
    var need: usize = fields.len;
    for (fields) |f| need += f.len;
    try out.ensureUnusedCapacity(allocator, need);
    var i: usize = 0;
    while (i < fields.len) {
        if (i > 0) out.appendAssumeCapacity(delimiter);
        // The longest run fields[i..j] laid out as `f, delimiter, f, ...`.
        var j = i + 1;
        while (j < fields.len) : (j += 1) {
            const prev = fields[j - 1];
            // The byte after a non-empty field shares a page with its last
            // byte or with the next field's first, so it can be read. An
            // empty slice's pointer can be anything: it ends the run.
            if (prev.len == 0) break;
            const end = @intFromPtr(prev.ptr) + prev.len;
            if (@intFromPtr(fields[j].ptr) != end + 1 or prev.ptr[prev.len] != delimiter) break;
        }
        if (j - i > 1) {
            const first = fields[i];
            const last = fields[j - 1];
            const span = first.ptr[0 .. @intFromPtr(last.ptr) + last.len - @intFromPtr(first.ptr)];
            if (spanCopiesVerbatim(span, delimiter, j - i)) {
                out.appendSliceAssumeCapacity(span);
                i = j;
                continue;
            }
        }
        const field = fields[i];
        if (fieldNeedsQuotes(field, delimiter, fields.len)) {
            try out.append(allocator, '"');
            for (field) |c| {
                if (c == '"') try out.append(allocator, '"');
                try out.append(allocator, c);
            }
            try out.append(allocator, '"');
            // Quoting grew the record past the reservation; keep the rest
            // of it reserved for the AssumeCapacity appends.
            try out.ensureUnusedCapacity(allocator, need);
        } else {
            out.appendSliceAssumeCapacity(field);
        }
        i += 1;
    }
    try out.append(allocator, '\n');
}

/// Whether `span`, `fields` fields joined by `delimiter`, needs no quotes in
/// any of them (fieldNeedsQuotes): no '"', '\r' or '\n', no ',' unless it is
/// the delimiter, and no delimiter inside a field (exactly fields - 1).
fn spanCopiesVerbatim(span: []const u8, delimiter: u8, fields: usize) bool {
    const V = @Vector(16, u8);
    const comma_special = delimiter != ',';
    var delims: usize = 0;
    var k: usize = 0;
    while (k + 16 <= span.len) : (k += 16) {
        const c: V = span[k..][0..16].*;
        const bad = (c == @as(V, @splat('"'))) | (c == @as(V, @splat('\r'))) | (c == @as(V, @splat('\n'))) |
            ((c == @as(V, @splat(','))) & @as(@Vector(16, bool), @splat(comma_special)));
        if (@reduce(.Or, bad)) return false;
        delims += std.simd.countTrues(c == @as(V, @splat(delimiter)));
    }
    while (k < span.len) : (k += 1) {
        const c = span[k];
        if (c == '"' or c == '\r' or c == '\n' or (comma_special and c == ',')) return false;
        if (c == delimiter) delims += 1;
    }
    return delims + 1 == fields;
}

test "scanRecordFused end and fieldsFromPositions match findRecordEnd and the splitter on quoted text" {
    // Random records built from pieces that exercise every quote rule: a
    // quote opening a field, a "" pair inside one, a quote mid-field (a
    // plain byte), text after a closing quote, delimiters and newlines
    // inside quotes, an unclosed quote, CRLF, and long runs that cross the
    // scanner's 16-byte chunks.
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xC5F);
    const r = prng.random();
    const pieces = [_][]const u8{ "a", "bc", "12.5", "\"", "\"\"", "\"x,y\"", "\"multi\nline\"", "\"say \"\"hi\"\"\"", "q\"q", "\"c\"tail", "", "0123456789abcdef0123", "\"\"\"", "\"open" };
    var splitter = simd.FieldSplitter.init(allocator);
    defer splitter.deinit();
    for ([_]u8{ ',', ';', '\t' }) |delim| {
        var data: std.ArrayList(u8) = .{};
        defer data.deinit(allocator);
        for (0..3000) |_| {
            const n_fields = r.intRangeAtMost(usize, 1, 6);
            for (0..n_fields) |f| {
                if (f > 0) try data.append(allocator, delim);
                for (0..r.intRangeAtMost(usize, 0, 2)) |_| try data.appendSlice(allocator, pieces[r.uintLessThan(usize, pieces.len)]);
            }
            try data.appendSlice(allocator, if (r.boolean()) "\n" else "\r\n");
        }
        var pos: usize = 0;
        var positions: [256]usize = undefined;
        var out: [257][]const u8 = undefined;
        while (pos < data.items.len) {
            const fused = simd.scanRecordFused(data.items, pos, delim, &positions);
            const want_end = findRecordEnd(data.items, pos, delim);
            try std.testing.expectEqual(want_end, fused.end);
            const end = fused.end orelse data.items.len;
            var line = data.items[pos..end];
            if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
            const want = try splitter.split(line, delim);
            const got = simd.fieldsFromPositions(line, pos, positions[0..fused.comma_count], &out);
            try std.testing.expectEqual(want.len, got.len);
            for (want, got) |w, g| try std.testing.expectEqualStrings(w, g);

            // The unescaping variant against parseCSVFields.
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            var want2: std.ArrayList([]const u8) = .{};
            simd.parseCSVFields(line, &want2, arena.allocator(), delim) catch |err| switch (err) {
                error.TooManyColumns => {},
                else => return err,
            };
            if (line.len > 0 and want2.items.len > 0) {
                var out2: [257][]const u8 = undefined;
                const got2 = try simd.fieldsFromPositionsUnescaped(line, pos, positions[0..fused.comma_count], &out2, arena.allocator());
                try std.testing.expectEqual(want2.items.len, got2.len);
                for (want2.items, got2) |w, g| try std.testing.expectEqualStrings(w, g);
            }
            pos = end + 1;
        }
    }
}

test "appendCsvRecord writes the same bytes as CsvWriter.writeRecord" {
    const allocator = std.testing.allocator;
    const rows = [_][]const []const u8{
        &.{ "plain", "a,b", "say \"hi\"", "line\nbreak", "cr\rx", "" },
        &.{"tab\tonly"},
        &.{ "", "" },
        &.{""},
        &.{ "x;y", "p" },
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]u8{ ',', '\t', ';' }) |delim| {
        const f = try tmp.dir.createFile("w.csv", .{ .read = true });
        defer f.close();
        var w = CsvWriter.init(f);
        w.delimiter = delim;
        var list = std.ArrayList(u8){};
        defer list.deinit(allocator);
        for (rows) |r| {
            try w.writeRecord(r);
            try appendCsvRecord(&list, allocator, r, delim);
        }
        try w.flush();
        try f.seekTo(0);
        const written = try f.readToEndAlloc(allocator, 1 << 20);
        defer allocator.free(written);
        try std.testing.expectEqualStrings(written, list.items);
    }
}

test "appendCsvRecord on fields split in place writes what CsvWriter.writeRecord writes" {
    // Fields that are slices of one line take the one-copy path; random
    // lines put quotes, newlines, CRs, commas and delimiters inside fields,
    // and fields that are not adjacent (quoted, or from elsewhere) between.
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xA11);
    const r = prng.random();
    const alphabet = "ab1,;\t\"\r\n ";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]u8{ ',', ';', '\t' }) |delim| {
        const f = try tmp.dir.createFile("w.csv", .{ .read = true });
        defer f.close();
        var w = CsvWriter.init(f);
        w.delimiter = delim;
        var list = std.ArrayList(u8){};
        defer list.deinit(allocator);
        var line: [64]u8 = undefined;
        var fields: [12][]const u8 = undefined;
        for (0..5000) |_| {
            // A line of plain fields joined by the delimiter, split in place.
            const n = 1 + r.uintLessThan(usize, fields.len);
            var at: usize = 0;
            for (0..n) |fi| {
                if (fi > 0) {
                    line[at] = delim;
                    at += 1;
                }
                const len = r.uintLessThan(usize, 5);
                const start = at;
                for (0..len) |_| {
                    // Mostly plain bytes; sometimes one that needs quotes.
                    line[at] = if (r.uintLessThan(u8, 6) == 0) alphabet[r.uintLessThan(usize, alphabet.len)] else 'p';
                    at += 1;
                }
                fields[fi] = line[start..at];
                // Sometimes a field from elsewhere, so runs break.
                if (r.uintLessThan(u8, 8) == 0) fields[fi] = "x,y";
            }
            try w.writeRecord(fields[0..n]);
            try appendCsvRecord(&list, allocator, fields[0..n], delim);
        }
        try w.flush();
        try f.seekTo(0);
        const written = try f.readToEndAlloc(allocator, 1 << 22);
        defer allocator.free(written);
        try std.testing.expectEqualStrings(written, list.items);
    }
}

test "fieldNeedsQuotes quotes the delimiter and a lone empty field" {
    // A one-column row whose value is empty would otherwise be a blank
    // line, which readers skip; a field with the delimiter in it would
    // otherwise read back as two fields.
    try std.testing.expect(fieldNeedsQuotes("", ',', 1));
    try std.testing.expect(!fieldNeedsQuotes("", ',', 2));
    try std.testing.expect(fieldNeedsQuotes("x;y", ';', 2));
    try std.testing.expect(!fieldNeedsQuotes("x;y", ',', 2));
    try std.testing.expect(fieldNeedsQuotes("x\ty", '\t', 2));
    try std.testing.expect(fieldNeedsQuotes("x,y", ';', 2));
    try std.testing.expect(!fieldNeedsQuotes("plain", ';', 1));
}

/// Returns true if `s` is a valid JSON number literal (integer or float).
/// Used to write numeric CSV values unquoted in JSON output, matching DuckDB behaviour.
pub fn isJsonNumber(s: []const u8) bool {
    if (s.len == 0) return false;
    var i: usize = 0;
    if (s[i] == '-') {
        i += 1;
        if (i >= s.len) return false;
    }
    if (s[i] == '0') {
        i += 1;
    } else {
        if (s[i] < '1' or s[i] > '9') return false;
        i += 1;
        while (i < s.len and s[i] >= '0' and s[i] <= '9') i += 1;
    }
    if (i < s.len and s[i] == '.') {
        i += 1;
        if (i >= s.len or s[i] < '0' or s[i] > '9') return false;
        while (i < s.len and s[i] >= '0' and s[i] <= '9') i += 1;
    }
    if (i < s.len and (s[i] == 'e' or s[i] == 'E')) {
        i += 1;
        if (i < s.len and (s[i] == '+' or s[i] == '-')) i += 1;
        if (i >= s.len or s[i] < '0' or s[i] > '9') return false;
        while (i < s.len and s[i] >= '0' and s[i] <= '9') i += 1;
    }
    return i == s.len;
}

/// Write a JSON-escaped version of `s` into `out` (without surrounding quotes).
pub fn appendJsonEscapedToList(out: *std.ArrayList(u8), allocator: Allocator, s: []const u8) !void {
    var segment_start: usize = 0;
    for (s, 0..) |c, ci| {
        var is_unicode_escape = false;
        var escape_seq: []const u8 = undefined;
        switch (c) {
            '"' => escape_seq = "\\\"",
            '\\' => escape_seq = "\\\\",
            '\n' => escape_seq = "\\n",
            '\r' => escape_seq = "\\r",
            '\t' => escape_seq = "\\t",
            0x00...0x08, 0x0B...0x0C, 0x0E...0x1F => is_unicode_escape = true,
            else => continue,
        }
        if (ci > segment_start) try out.appendSlice(allocator, s[segment_start..ci]);
        if (is_unicode_escape) {
            var buf: [6]u8 = undefined;
            const encoded = std.fmt.bufPrint(&buf, "\\u{X:0>4}", .{c}) catch unreachable;
            try out.appendSlice(allocator, encoded);
        } else {
            try out.appendSlice(allocator, escape_seq);
        }
        segment_start = ci + 1;
    }
    if (segment_start < s.len) try out.appendSlice(allocator, s[segment_start..]);
}

/// Append `v` as a JSON value: a number as it is, anything else a string.
pub fn appendJsonValue(out: *std.ArrayList(u8), allocator: Allocator, v: []const u8) !void {
    if (isJsonNumber(v)) return out.appendSlice(allocator, v);
    try out.append(allocator, '"');
    try appendJsonEscapedToList(out, allocator, v);
    try out.append(allocator, '"');
}

/// Allocate a JSON key fragment like `"colname":` (caller must free with `allocator`).
pub fn allocJsonKeyFragment(allocator: Allocator, key: []const u8) ![]const u8 {
    var out = std.ArrayList(u8){};
    defer out.deinit(allocator);
    try out.append(allocator, '"');
    try appendJsonEscapedToList(&out, allocator, key);
    try out.appendSlice(allocator, "\":");
    return try out.toOwnedSlice(allocator);
}

/// JSON output writer.  Produces either a JSON array (format == .json) or
/// newline-delimited JSON (format == .jsonl) from structured record data.
/// It has no buffer: it writes through the CsvWriter each call is given.
///
/// Usage:
///   1. Call setHeader() with column names before writing any records.
///   2. Call writeRecord() for each row.
///   3. Call finish() to emit the closing bracket for .json mode.
pub const JsonWriter = struct {
    mode: options_mod.OutputFormat, // .json or .jsonl
    /// Column names — a borrowed slice valid for the writer's lifetime.
    header: []const []const u8,
    /// Pre-escaped key fragments like `"col":`, allocated once in setHeader().
    header_key_fragments: []const []const u8,
    /// True until the first record is written (used to emit "[" prefix).
    first_record: bool,

    pub fn init(mode: options_mod.OutputFormat) JsonWriter {
        return JsonWriter{
            .mode = mode,
            .header = &[_][]const u8{},
            .header_key_fragments = &[_][]const u8{},
            .first_record = true,
        };
    }

    pub fn deinit(self: *JsonWriter) void {
        self.freeHeaderKeyFragments();
    }

    /// Store column names (borrowed — must outlive the writer).
    pub fn setHeader(self: *JsonWriter, fields: []const []const u8) !void {
        self.freeHeaderKeyFragments();
        self.header = fields;
        if (fields.len == 0) return;

        const allocator = std.heap.page_allocator;
        const fragments = try allocator.alloc([]const u8, fields.len);
        errdefer allocator.free(fragments);

        var built: usize = 0;
        errdefer {
            for (fragments[0..built]) |frag| allocator.free(frag);
        }

        for (fields, 0..) |key, i| {
            fragments[i] = try allocJsonKeyFragment(allocator, key);
            built += 1;
        }
        self.header_key_fragments = fragments;
    }

    /// Write one data row as a JSON object.
    pub fn writeRecord(self: *JsonWriter, out: *CsvWriter, fields: []const []const u8) !void {
        if (self.mode == .json) {
            if (self.first_record) {
                try out.writeToBuffer("[\n");
            } else {
                try out.writeToBuffer(",\n");
            }
        }
        self.first_record = false;

        try out.writeToBuffer("{");
        for (self.header_key_fragments, 0..) |key_fragment, i| {
            if (i > 0) try out.writeToBuffer(",");
            try out.writeToBuffer(key_fragment);
            if (i < fields.len) {
                try writeJsonValue(out, fields[i]);
            } else {
                try out.writeToBuffer("\"\"");
            }
        }
        try out.writeToBuffer("}");
        if (self.mode == .jsonl) try out.writeToBuffer("\n");
    }

    /// Write a pre-formatted JSON object line (used by ORDER BY sorted output).
    /// `line` must already be a valid JSON object string without trailing newline.
    pub fn writeRawLine(self: *JsonWriter, out: *CsvWriter, line: []const u8) !void {
        if (self.mode == .json) {
            if (self.first_record) {
                try out.writeToBuffer("[\n");
            } else {
                try out.writeToBuffer(",\n");
            }
        }
        self.first_record = false;
        try out.writeToBuffer(line);
        if (self.mode == .jsonl) try out.writeToBuffer("\n");
    }

    /// Finalise output: emit the closing `]` for .json mode.
    pub fn finish(self: *JsonWriter, out: *CsvWriter) !void {
        if (self.mode == .json) {
            if (!self.first_record) {
                try out.writeToBuffer("\n]");
            } else {
                try out.writeToBuffer("[]");
            }
            try out.writeToBuffer("\n");
        }
    }

    fn writeJsonString(out: *CsvWriter, s: []const u8) !void {
        try out.writeToBuffer("\"");
        var segment_start: usize = 0;
        for (s, 0..) |c, i| {
            var is_unicode_escape = false;
            var escape_seq: []const u8 = undefined;

            switch (c) {
                '"' => escape_seq = "\\\"",
                '\\' => escape_seq = "\\\\",
                '\n' => escape_seq = "\\n",
                '\r' => escape_seq = "\\r",
                '\t' => escape_seq = "\\t",
                0x00...0x08, 0x0B...0x0C, 0x0E...0x1F => {
                    is_unicode_escape = true;
                },
                else => continue,
            }

            if (i > segment_start) {
                try out.writeToBuffer(s[segment_start..i]);
            }
            if (is_unicode_escape) {
                // `\uXXXX` is exactly 6 bytes; bufPrint cannot fail with this buffer size.
                var buf: [6]u8 = undefined;
                const encoded = std.fmt.bufPrint(&buf, "\\u{X:0>4}", .{c}) catch unreachable;
                try out.writeToBuffer(encoded);
            } else {
                try out.writeToBuffer(escape_seq);
            }
            segment_start = i + 1;
        }
        if (segment_start < s.len) {
            try out.writeToBuffer(s[segment_start..]);
        }
        try out.writeToBuffer("\"");
    }

    /// Write `s` as a JSON value: unquoted if it is a number, quoted+escaped otherwise.
    fn writeJsonValue(out: *CsvWriter, s: []const u8) !void {
        if (isJsonNumber(s)) {
            try out.writeToBuffer(s);
        } else {
            try writeJsonString(out, s);
        }
    }

    fn freeHeaderKeyFragments(self: *JsonWriter) void {
        if (self.header_key_fragments.len == 0) return;
        const allocator = std.heap.page_allocator;
        for (self.header_key_fragments) |frag| allocator.free(frag);
        allocator.free(self.header_key_fragments);
        self.header_key_fragments = &[_][]const u8{};
    }
};

/// Format-aware record writer that wraps either a CsvWriter or a JsonWriter.
///
/// This is the single output abstraction used by all engine paths.  Callers:
///   1. var writer = RecordWriter.init(output_file, opts);
///   2. try writer.writeHeader(header, opts.no_header);
///   3. try writer.writeRecord(row);          // for each row
///   4. try writer.finish();                  // finalise (closes JSON array etc.)
///   5. try writer.flush();                   // drain write buffer
///
/// One buffer for both formats, and no union of two writers: Zig's own x86-64
/// backend, the default for Debug builds on Linux, copies a union to the stack
/// to reach into it. With a 1 MB buffer in it that was a megabyte for every
/// record written, and most of the time the test suite took.
pub const RecordWriter = struct {
    /// Writes the CSV, and is what `json` writes through.
    csv: CsvWriter,
    json: ?JsonWriter = null,

    /// Create a writer appropriate for the output format specified in `opts`.
    pub fn init(file: std.fs.File, opts: options_mod.Options) RecordWriter {
        var w = RecordWriter{ .csv = CsvWriter.init(file) };
        switch (opts.format) {
            .csv => w.csv.delimiter = opts.delimiter,
            .json, .jsonl => w.json = JsonWriter.init(opts.format),
        }
        return w;
    }

    pub fn deinit(self: *RecordWriter) void {
        if (self.json) |*j| j.deinit();
    }

    /// Write the header row.
    /// For CSV: writes the row unless `no_header` is true.
    /// For JSON/JSONL: stores column names for use as object keys (ignores `no_header`).
    pub fn writeHeader(self: *RecordWriter, fields: []const []const u8, no_header: bool) !void {
        // A quoted identifier carries 0x1F for each space and 0x1E for each
        // comma (parser.ident_space, ident_comma); print those.
        const a = std.heap.page_allocator;
        const shown = try a.alloc([]const u8, fields.len);
        defer a.free(shown);
        defer for (shown[0..fields.len], fields) |sh, f| {
            if (sh.ptr != f.ptr) a.free(sh);
        };
        for (fields, 0..) |f, i| {
            shown[i] = f;
            if (std.mem.indexOfAny(u8, f, "\x1E\x1F") != null) {
                const copy = try a.dupe(u8, f);
                std.mem.replaceScalar(u8, copy, 0x1F, ' ');
                std.mem.replaceScalar(u8, copy, 0x1E, ',');
                shown[i] = copy;
            }
        }
        if (self.json) |*j| return j.setHeader(shown);
        if (!no_header) try self.csv.writeRecord(shown);
    }

    /// The columns' `"name":` for a JSON format, once writeHeader has them.
    pub fn jsonKeys(self: *const RecordWriter) []const []const u8 {
        return if (self.json) |*j| j.header_key_fragments else &.{};
    }

    /// Write a data row.
    pub fn writeRecord(self: *RecordWriter, fields: []const []const u8) !void {
        if (self.json) |*j| return j.writeRecord(&self.csv, fields);
        try self.csv.writeRecord(fields);
    }

    /// writeRecord into `out`, for writeChunk: the same bytes, by a thread that
    /// does not have the writer.
    pub fn appendRecord(self: *const RecordWriter, out: *std.ArrayList(u8), allocator: Allocator, fields: []const []const u8) !void {
        const j = if (self.json) |*j| j else return appendCsvRecord(out, allocator, fields, self.csv.delimiter);
        try out.appendSlice(allocator, if (j.mode == .json) ",\n{" else "{");
        for (j.header_key_fragments, fields, 0..) |key, v, i| {
            if (i > 0) try out.append(allocator, ',');
            try out.appendSlice(allocator, key);
            try appendJsonValue(out, allocator, v);
        }
        try out.appendSlice(allocator, if (j.mode == .json) "}" else "}\n");
    }

    /// Write whole records made by appendRecord.
    pub fn writeChunk(self: *RecordWriter, records: []const u8) !void {
        if (records.len == 0) return;
        var rest = records;
        if (self.json) |*j| if (j.mode == .json and j.first_record) {
            j.first_record = false;
            try self.csv.writeToBuffer("[");
            rest = records[1..]; // no comma before the first
        };
        try self.csv.writeToBuffer(rest);
    }

    /// Write a pre-formatted line directly.
    /// For CSV: `line` is written verbatim followed by "\n".
    /// For JSON/JSONL: `line` must be a JSON object string (no trailing newline).
    pub fn writeRawLine(self: *RecordWriter, line: []const u8) !void {
        if (self.json) |*j| return j.writeRawLine(&self.csv, line);
        try self.csv.writeToBuffer(line);
        try self.csv.writeToBuffer("\n");
    }

    /// Finalise output (emits closing `]` for JSON mode).
    pub fn finish(self: *RecordWriter) !void {
        if (self.json) |*j| try j.finish(&self.csv);
    }

    /// Drain the internal write buffer.
    pub fn flush(self: *RecordWriter) !void {
        try self.csv.flush();
    }
};

test "csv reader simple" {
    const allocator = std.testing.allocator;

    // Create a temporary file
    const file_path = "test_csv_simple.csv";
    var file = try std.fs.cwd().createFile(file_path, .{ .read = true });
    defer {
        file.close();
        std.fs.cwd().deleteFile(file_path) catch {};
    }

    // Write CSV data
    try file.writeAll("name,age\nAlice,30\nBob,25\n");
    try file.seekTo(0);

    // Read CSV
    var reader = CsvReader.init(allocator, file);

    // Read header
    const header = (try reader.readRecord()).?;
    defer reader.freeRecord(header);
    try std.testing.expectEqualStrings("name", header[0]);
    try std.testing.expectEqualStrings("age", header[1]);

    // Read first row
    const row1 = (try reader.readRecord()).?;
    defer reader.freeRecord(row1);
    try std.testing.expectEqualStrings("Alice", row1[0]);
    try std.testing.expectEqualStrings("30", row1[1]);

    // Read second row
    const row2 = (try reader.readRecord()).?;
    defer reader.freeRecord(row2);
    try std.testing.expectEqualStrings("Bob", row2[0]);
    try std.testing.expectEqualStrings("25", row2[1]);

    // No more rows
    try std.testing.expect(try reader.readRecord() == null);
}

test "CsvReader skips blank lines when asked, and keeps a quoted empty field" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "a,b\n\n1,2\r\n\r\n\"\"\n3,4\n\n";
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = data });
    for ([_]bool{ true, false }) |skip| {
        const file = try tmp.dir.openFile("in.csv", .{});
        defer file.close();
        var reader = CsvReader.init(allocator, file);
        reader.skip_blank = skip;
        // Fields joined with '|', one string per record.
        var got: std.ArrayList(u8) = .empty;
        defer got.deinit(allocator);
        while (try reader.readRecord()) |rec| {
            defer reader.freeRecord(rec);
            for (rec, 0..) |f, i| {
                if (i > 0) try got.append(allocator, '|');
                try got.appendSlice(allocator, f);
            }
            try got.append(allocator, ';');
        }
        // `""` is a quoted empty field, not a blank line.
        try std.testing.expectEqualStrings(if (skip) "a|b;1|2;;3|4;" else "a|b;;1|2;;;3|4;;", got.items);
    }
}
