const std = @import("std");

/// Optimized integer parsing used by compareValues in parser.zig and engine.zig.
/// Rejects non-integer strings (e.g. "1117.43") so callers can fall back to
/// parseFloat rather than silently truncating.
pub inline fn parseIntFast(str: []const u8) !i64 {
    var i: usize = 0;
    while (i < str.len and std.ascii.isWhitespace(str[i])) : (i += 1) {}

    if (i >= str.len) return error.InvalidInput;

    var negative = false;
    if (str[i] == '-') {
        negative = true;
        i += 1;
    } else if (str[i] == '+') {
        i += 1;
    }

    if (i >= str.len) return error.InvalidInput;

    var result: i64 = 0;
    while (i < str.len) : (i += 1) {
        const c = str[i];
        if (c < '0' or c > '9') break;
        const digit: i64 = c - '0';
        if (result > @divTrunc(std.math.maxInt(i64) - digit, 10)) return error.InvalidInput;
        result = result * 10 + digit;
    }

    // Reject strings with non-whitespace chars after the digits.
    // "1117.43" must NOT silently truncate to 1117.
    while (i < str.len and std.ascii.isWhitespace(str[i])) : (i += 1) {}
    if (i < str.len) return error.InvalidInput;

    return if (negative) -result else result;
}

/// String equality check used by WHERE clause evaluation in parser.zig.
/// Delegates to std.mem.eql (which may use SIMD internally on supported targets).
pub inline fn stringsEqualFast(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    if (a.ptr == b.ptr) return true;
    return std.mem.eql(u8, a, b);
}

/// SIMD-vectorized delimiter search.
/// Processes 16 bytes at a time using @Vector comparisons (SSE2/NEON).
/// Fills `positions` with the byte offsets of every delimiter found.
/// Returns the number of positions written; stops early if `positions` is full.
pub fn findCommasSIMD(line: []const u8, positions: []usize, delimiter: u8) usize {
    var count: usize = 0;

    const VecSize = 16;
    const Vec = @Vector(VecSize, u8);
    const delim_vec: Vec = @splat(delimiter);

    var i: usize = 0;

    // SIMD main loop — 16 bytes per iteration. Comparison result is bitcast
    // to a u16 bitmask and walked with @ctz/mask-clear so only set bits cost
    // an iteration, instead of always branching over all 16 lanes.
    while (i + VecSize <= line.len) : (i += VecSize) {
        const chunk: Vec = line[i..][0..VecSize].*;
        const matches: @Vector(VecSize, bool) = chunk == delim_vec;
        var bitmask: u16 = @bitCast(matches);
        while (bitmask != 0) {
            if (count >= positions.len) return count;
            const bit = @ctz(bitmask);
            positions[count] = i + bit;
            count += 1;
            bitmask &= bitmask - 1;
        }
    }

    // Scalar tail for remaining bytes (< 16)
    while (i < line.len and count < positions.len) : (i += 1) {
        if (line[i] == delimiter) {
            positions[count] = i;
            count += 1;
        }
    }

    return count;
}

/// Result of a single fused SIMD pass over record data (#139): finds the
/// record's ending newline, every comma position within it, and whether a
/// quote byte was seen — all in one scan instead of three separate passes
/// (findRecordEnd's newline scan, its quote scan, and parseCSVFieldsStatic's
/// comma scan each re-read the same bytes today).
pub const FusedScanResult = struct {
    /// Absolute index of the record-ending '\n', or null if a quote was hit
    /// first (had_quote is set) or data ended before either (end-of-data:
    /// comma_count reflects what was found, caller treats as last record).
    end: ?usize,
    /// Number of comma positions written into the caller's buffer. Only
    /// meaningful when had_quote is false — see below.
    comma_count: usize,
    /// True if a '"' byte was seen before the record end. comma_count
    /// collected so far is unusable in that case — caller must fall back to
    /// the scalar quote-aware state machine for this whole record, same
    /// conservative contract as findRecordEnd's existing fast path.
    had_quote: bool,
    /// The record looks like input csvql refuses (wellformed.zig): text after
    /// a closing quote, a '\r' that ends no line, or, where `end` is null, a
    /// quote still open. Only with had_quote, which is then set too, so that
    /// a caller's path for plain rows need not ask.
    suspect: bool,
};

/// See findCommasSIMD's doc comment for the bitmask/@ctz technique this
/// extends to three simultaneous target bytes instead of one (#139).
pub fn scanRecordFused(data: []const u8, start: usize, delimiter: u8, positions: []usize) FusedScanResult {
    return scanRecord(true, data, start, delimiter, positions);
}

/// scanRecordFused without the delimiters, for a caller that needs the end
/// only: what csv.findRecordEnd returns, and whether the record is suspect.
pub fn scanRecordEnd(data: []const u8, start: usize, delimiter: u8) FusedScanResult {
    return scanRecord(false, data, start, delimiter, &.{});
}

/// Whether the quote at data[pos] opens a field of the record at `start`: it
/// is the field's first byte, or comes after one space, as in DuckDB. After
/// more, or anything else, it is part of the value.
pub inline fn opensField(data: []const u8, start: usize, pos: usize, delimiter: u8) bool {
    if (pos == start) return true;
    const prev = data[pos - 1];
    if (prev == delimiter) return true;
    return prev == ' ' and (pos - 1 == start or data[pos - 2] == delimiter);
}

/// The quote that opens the field at line[i..], by the same rule, or null.
inline fn openingQuote(line: []const u8, i: usize, delimiter: u8) ?usize {
    if (i >= line.len or line[i] > '"') return null; // most fields, in one test
    if (line[i] == '"') return i;
    return if (line[i] == ' ' and i + 1 < line.len and line[i + 1] == '"' and delimiter != ' ') i + 1 else null;
}

/// Whether a quoted field may close before data[from..]: a delimiter, a line
/// break or the end comes next, after any spaces.
fn closesAfterSpaces(data: []const u8, from: usize, delimiter: u8) bool {
    for (data[from..]) |c| if (c != ' ') return c == delimiter or c == '\n' or c == '\r';
    return true;
}

inline fn scanRecord(comptime want_positions: bool, data: []const u8, start: usize, delimiter: u8, positions: []usize) FusedScanResult {
    const VecSize = 16;
    const Vec = @Vector(VecSize, u8);
    // One comparison finds '\n' and '\r' both: the bytes up to '\r', of which
    // the others (a tab, or control bytes) are rare and passed over.
    const ctl_vec: Vec = @splat('\r');
    const q_vec: Vec = @splat('"');
    const delim_vec: Vec = @splat(delimiter);

    var comma_count: usize = 0;
    var i: usize = start;
    var saw_quote = false;
    var in_quote = false;
    var suspect = false;

    while (i + VecSize <= data.len) {
        const chunk: Vec = data[i..][0..VecSize].*;

        // Inside a quoted field only the closing quote matters. A chunk with no
        // quote byte is skipped whole, which is what makes long quoted text scan
        // at full width instead of being handed to a byte loop. This used to
        // return immediately on any quote and let the caller re-scan the record
        // from the start with a scalar parser.
        if (in_quote) {
            const q_mask: u16 = @bitCast(@as(@Vector(VecSize, bool), chunk == q_vec));
            if (q_mask == 0) {
                i += VecSize;
                continue;
            }
            var m = q_mask;
            while (m != 0) {
                const bit = @ctz(m);
                const pos = i + bit;
                if (pos + 1 < data.len and data[pos + 1] == '"') {
                    // "" escape: stays inside the field, skip the pair.
                    if (bit + 1 >= VecSize) {
                        // The pair's second quote opens the next chunk:
                        // resume after it, or that chunk would read it as
                        // the closing quote.
                        i = pos + 2;
                        break;
                    }
                    m &= ~(@as(u16, 1) << @intCast(bit));
                    m &= ~(@as(u16, 1) << @intCast(bit + 1));
                    continue;
                }
                // The closing quote. What follows is nearly always a delimiter,
                // then often the next field's quote, or the line's end: taken
                // here, so that this chunk is not read again to find them.
                in_quote = false;
                i = pos + 1;
                if (i == data.len) break;
                if (data[i] == delimiter) {
                    if (comma_count < positions.len) {
                        positions[comma_count] = i;
                        comma_count += 1;
                    }
                    i += 1;
                    if (openingQuote(data, i, delimiter)) |open| {
                        in_quote = true;
                        i = open + 1;
                    }
                } else if (data[i] == '\n') {
                    return .{ .end = i, .comma_count = comma_count, .had_quote = true, .suspect = suspect };
                } else if (data[i] != '\r' and !closesAfterSpaces(data, i, delimiter)) {
                    suspect = true;
                }
                break;
            } else {
                i += VecSize; // only escaped pairs in this chunk, still inside
            }
            continue;
        }

        // One mask for every byte that matters, and the byte itself says which
        // it is: cheaper than a mask of each to test, and delimiters, most of
        // them, are told first.
        const quotes: u16 = @bitCast(@as(@Vector(VecSize, bool), chunk == q_vec));
        const controls: u16 = @bitCast(@as(@Vector(VecSize, bool), chunk <= ctl_vec));
        const delims: u16 = if (want_positions) @bitCast(@as(@Vector(VecSize, bool), chunk == delim_vec)) else 0;
        var m = quotes | controls | delims;
        while (m != 0) : (m &= m - 1) {
            const pos = i + @ctz(m);
            const c = data[pos];
            if (c == delimiter) {
                if (comma_count < positions.len) {
                    positions[comma_count] = pos;
                    comma_count += 1;
                }
            } else if (c == '\n') {
                return .{ .end = pos, .comma_count = comma_count, .had_quote = saw_quote or suspect, .suspect = suspect };
            } else if (c == '"') {
                saw_quote = true;
                if (opensField(data, start, pos, delimiter)) {
                    in_quote = true;
                    i = pos + 1;
                    break;
                }
            } else if (c == '\r' and pos + 1 < data.len) {
                if (data[pos + 1] == '\n') return .{ .end = pos + 1, .comma_count = comma_count, .had_quote = saw_quote or suspect, .suspect = suspect };
                suspect = true;
            }
        } else {
            i += VecSize; // walked every set bit without leaving this chunk
        }
    }

    // Scalar tail for the remaining < 16 bytes.
    while (i < data.len) : (i += 1) {
        const c = data[i];
        if (in_quote) {
            if (c == '"') {
                if (i + 1 < data.len and data[i + 1] == '"') {
                    i += 1;
                    continue;
                }
                in_quote = false;
                if (!closesAfterSpaces(data, i + 1, delimiter)) suspect = true;
            }
            continue;
        }
        if (c == '"') {
            saw_quote = true;
            if (opensField(data, start, i, delimiter)) in_quote = true;
            continue;
        }
        if (c == '\n') return .{ .end = i, .comma_count = comma_count, .had_quote = saw_quote or suspect, .suspect = suspect };
        if (c == '\r' and i + 1 < data.len and data[i + 1] != '\n') suspect = true;
        if (c == delimiter and comma_count < positions.len) {
            positions[comma_count] = i;
            comma_count += 1;
        }
    }
    suspect = suspect or in_quote;
    return .{ .end = null, .comma_count = comma_count, .had_quote = saw_quote or suspect, .suspect = suspect };
}

/// A field as FieldIterator returns it, from its raw bytes between two
/// delimiters: a field that opens with a quote (see opensField) loses it and
/// everything from its closing quote on (a `""` pair inside stays doubled);
/// any other field is returned as it is.
pub inline fn unquoteRawField(f: []const u8) []const u8 {
    if (f.len == 0 or f[0] > '"') return f; // most fields, in one test
    if (f[0] == '"') return upToClosingQuote(f[1..]);
    return if (f[0] == ' ' and f.len > 1 and f[1] == '"') upToClosingQuote(f[2..]) else f;
}

fn upToClosingQuote(inner: []const u8) []const u8 {
    var i: usize = 0;
    while (true) {
        while (i + 16 <= inner.len) {
            const c: @Vector(16, u8) = inner[i..][0..16].*;
            const quotes: u16 = @bitCast(c == @as(@Vector(16, u8), @splat('"')));
            if (quotes != 0) {
                i += @ctz(quotes);
                break;
            }
            i += 16;
        }
        while (i < inner.len and inner[i] != '"') i += 1;
        if (i + 1 >= inner.len or inner[i + 1] != '"') return inner[0..@min(i, inner.len)];
        i += 2;
    }
}

/// The fields of a record from the delimiter positions scanRecordFused
/// found in it, the same slices FieldIterator gives for `line`. `line`
/// starts at absolute index `line_abs`, where the scan started, and ends
/// before the record's newline (and a '\r' before it). `out` holds at
/// least positions.len + 1 slices.
pub fn fieldsFromPositions(line: []const u8, line_abs: usize, positions: []const usize, out: [][]const u8) [][]const u8 {
    var s: usize = 0;
    for (positions, 0..) |p, k| {
        out[k] = unquoteRawField(line[s .. p - line_abs]);
        s = p - line_abs + 1;
    }
    out[positions.len] = unquoteRawField(line[s..]);
    return out[0 .. positions.len + 1];
}

/// fieldsFromPositions, then each quoted field with a `""` pair unescaped
/// into `allocator`: the fields parseCSVFields gives for `line`.
pub fn fieldsFromPositionsUnescaped(line: []const u8, line_abs: usize, positions: []const usize, out: [][]const u8, allocator: std.mem.Allocator) ![][]const u8 {
    var s: usize = 0;
    for (0..positions.len + 1) |k| {
        const e = if (k < positions.len) positions[k] - line_abs else line.len;
        const raw = line[s..e];
        var f = unquoteRawField(raw);
        // A quoted field starts past its quote.
        if (f.ptr != raw.ptr and hasDoubledQuote(f)) f = try unescapeQuotes(allocator, f);
        out[k] = f;
        s = e + 1;
    }
    return out[0 .. positions.len + 1];
}

/// Collapse `""` escape pairs to `"` within an already quote-stripped field.
/// Always allocates; the caller picks the allocator by how long the value
/// must live (per-row arena, or a persistent one for stored sort keys, #107).
/// Whether `s` contains a doubled quote `""`: the same answer as
/// `std.mem.indexOf(u8, s, "\"\"") != null`. That call builds a 256-entry
/// skip table on every call, which on a per-field check cost about a tenth
/// of a scan; most fields have no quote at all, so look for one byte first.
pub inline fn hasDoubledQuote(s: []const u8) bool {
    const q = std.mem.indexOfScalar(u8, s, '"') orelse return false;
    var i = q;
    while (i + 1 < s.len) : (i += 1) {
        if (s[i] == '"' and s[i + 1] == '"') return true;
    }
    return false;
}

/// Same result as `std.fmt.parseFloat(f64, s)`, bit for bit, faster for the
/// plain decimals CSV numbers usually are: an optional '-', up to 15 digits
/// in all, and an optional '.' with digits after it. The digits form an
/// integer below 2^53 and the divisor is a power of ten up to 10^15, both
/// exact in f64, so one IEEE division rounds correctly, as std does
/// (Clinger's fast path). Anything else goes to std.fmt.parseFloat.
/// The values parseFloatFast's plain-decimal path does not take. As DuckDB
/// reads a number: spaces around it are ignored and `0b101` is binary (5).
/// Everything else (hex, exponents, nan) is std.fmt.parseFloat's.
fn parseSlow(s: []const u8) std.fmt.ParseFloatError!f64 {
    const t = std.mem.trim(u8, s, " ");
    if (t.len > 2 and t[0] == '0' and (t[1] == 'b' or t[1] == 'B')) {
        var v: f64 = 0;
        for (t[2..]) |c| {
            if (c != '0' and c != '1') return error.InvalidCharacter;
            v = v * 2 + @as(f64, @floatFromInt(c - '0'));
        }
        return v;
    }
    return std.fmt.parseFloat(f64, t);
}

/// A sort key's number. NaN marks a key that is not a number (empty or
/// text), so a `nan` value is +inf here: DuckDB sorts NaN after every number.
pub fn sortNumber(s: []const u8) f64 {
    const v = parseFloatFast(s) catch return std.math.nan(f64);
    return if (std.math.isNan(v)) std.math.inf(f64) else v;
}

pub fn parseFloatFast(s: []const u8) std.fmt.ParseFloatError!f64 {
    const pow10 = [_]f64{ 1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15 };
    var i: usize = 0;
    const neg = s.len > 0 and s[0] == '-';
    if (neg) i = 1;
    var mantissa: u64 = 0;
    var digits: usize = 0;
    var frac_digits: usize = 0;
    var int_digits: usize = 0;
    while (i < s.len and s[i] >= '0' and s[i] <= '9') : (i += 1) {
        int_digits += 1;
        if (int_digits > 15) return parseSlow(s); // before the u64 can overflow
        mantissa = mantissa * 10 + (s[i] - '0');
    }
    if (i < s.len and s[i] == '.') {
        i += 1;
        while (i < s.len and s[i] >= '0' and s[i] <= '9') : (i += 1) {
            frac_digits += 1;
            if (int_digits + frac_digits > 15) return parseSlow(s);
            mantissa = mantissa * 10 + (s[i] - '0');
        }
        if (frac_digits == 0) return parseSlow(s);
    }
    digits = int_digits + frac_digits;
    if (i != s.len or int_digits == 0 or digits > 15) return parseSlow(s);
    const v = @as(f64, @floatFromInt(mantissa)) / pow10[frac_digits];
    return if (neg) -v else v;
}

test "hasDoubledQuote agrees with indexOf" {
    const cases = [_][]const u8{ "", "\"", "\"\"", "a\"b", "a\"\"b", "\"a\"", "abc", "x\"y\"\"", "\"\"\"" };
    for (cases) |c| try std.testing.expectEqual(std.mem.indexOf(u8, c, "\"\"") != null, hasDoubledQuote(c));
}

test "parseFloatFast reads numbers as DuckDB does: spaces around, 0b binary" {
    const cases = [_]struct { s: []const u8, v: ?f64 }{
        .{ .s = " 1", .v = 1 },                                   .{ .s = "1 ", .v = 1 },       .{ .s = " -7.5 ", .v = -7.5 },
        .{ .s = "0b101", .v = 5 },                                .{ .s = "0B11", .v = 3 },     .{ .s = " 0b1 ", .v = 1 },
        .{ .s = "0b", .v = null },                                .{ .s = "0b102", .v = null }, .{ .s = "\t1", .v = null },
        .{ .s = "0b" ++ "1" ** 64, .v = 18446744073709551615.0 },
    };
    for (cases) |c| {
        if (c.v) |v| try std.testing.expectEqual(v, try parseFloatFast(c.s)) else try std.testing.expectError(error.InvalidCharacter, parseFloatFast(c.s));
    }
}

test "sortNumber: NaN values sort after every number, a non-number is NaN" {
    try std.testing.expectEqual(std.math.inf(f64), sortNumber("nan"));
    try std.testing.expectEqual(std.math.inf(f64), sortNumber("-NaN"));
    try std.testing.expectEqual(@as(f64, 5), sortNumber("0b101"));
    try std.testing.expect(std.math.isNan(sortNumber("")));
    try std.testing.expect(std.math.isNan(sortNumber("zeta")));
}

test "parseFloatFast matches std.fmt.parseFloat bit for bit" {
    const fixed = [_][]const u8{
        "0",        "-0",              "0.0",              "-0.0",              "1",                "-1",                             "1234.56", "9999.99", "0.1",
        "0.3",      "123456789012345", "1234567890123456", "0.000000000000001", "99999999999999.9", "1.",                             ".5",      "-.5",     "+1",
        "1e5",      "1E-3",            "nan",              "inf",               "-inf",             "",                               "-",       "-0x10",   "1e400",
        "00012.50", "1.2.3",           "12a",              "0x10",              "9007199254740993", "123456789012345678901234567890", "-9.995",  "2.675",   "1_000",
        "١",
    };
    for (fixed) |c| try expectSameParse(c);

    var prng = std.Random.DefaultPrng.init(1);
    const r = prng.random();
    var buf: [24]u8 = undefined;
    for (0..200_000) |_| {
        var n: usize = 0;
        if (r.boolean()) {
            buf[n] = '-';
            n += 1;
        }
        const int_len = r.intRangeAtMost(usize, 1, 10);
        for (0..int_len) |_| {
            buf[n] = '0' + r.intRangeAtMost(u8, 0, 9);
            n += 1;
        }
        if (r.boolean()) {
            buf[n] = '.';
            n += 1;
            for (0..r.intRangeAtMost(usize, 1, 9)) |_| {
                buf[n] = '0' + r.intRangeAtMost(u8, 0, 9);
                n += 1;
            }
        }
        try expectSameParse(buf[0..n]);
    }
}

fn expectSameParse(s: []const u8) !void {
    const want = std.fmt.parseFloat(f64, s);
    const got = parseFloatFast(s);
    if (want) |w| {
        const g = got catch |e| {
            std.debug.print("{s}: std {d}, fast error {}\n", .{ s, w, e });
            return error.TestExpectedEqual;
        };
        if (@as(u64, @bitCast(w)) != @as(u64, @bitCast(g)) and !(std.math.isNan(w) and std.math.isNan(g))) {
            std.debug.print("{s}: std {d}, fast {d}\n", .{ s, w, g });
            return error.TestExpectedEqual;
        }
    } else |we| {
        try std.testing.expectError(we, got);
    }
}

/// FieldSplitter strips a quoted field's outer quotes but leaves its escaped
/// `""` pairs, so a caller that compares or keeps the values unescapes them
/// here. Only a field that opened with a quote is touched: a quote in the
/// middle of an unquoted field is literal. `fields` must be slices of `line`,
/// as FieldSplitter returns them; unescaped values come from `alloc`.
pub fn unescapeSplitFields(alloc: std.mem.Allocator, line: []const u8, fields: [][]const u8) void {
    if (std.mem.indexOfScalar(u8, line, '"') == null) return;
    unescapeQuotedFields(alloc, line, fields);
}

/// unescapeSplitFields without its look for a quote in `base` first, for a
/// caller that already knows the row has one, or whose `base` is a whole
/// chunk the fields were cut from (searching that on every row would cost
/// more than the fields themselves). Each field must be a slice of `base`.
pub fn unescapeQuotedFields(alloc: std.mem.Allocator, base: []const u8, fields: [][]const u8) void {
    for (fields) |*f| f.* = unescapeQuotedField(alloc, base, f.*);
}

/// One field of unescapeQuotedFields: `f` unescaped if it opened with a
/// quote and holds a "" pair, else `f` itself. `f` must be a slice of `base`.
pub fn unescapeQuotedField(alloc: std.mem.Allocator, base: []const u8, f: []const u8) []const u8 {
    if (f.len < 2) return f;
    const b = @intFromPtr(base.ptr);
    const at = @intFromPtr(f.ptr);
    if (at <= b or at > b + base.len) return f;
    if (base[at - b - 1] != '"') return f;
    if (!hasDoubledQuote(f)) return f;
    return unescapeQuotes(alloc, f) catch f;
}

test "unescapeSplitFields unescapes quoted fields only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var splitter = FieldSplitter.init(std.testing.allocator);
    defer splitter.deinit();
    const line = "\"say \"\"hi\"\"\",ab\"\"c,\"\"\"\"\"\",plain,\"\"";
    const fields = try splitter.split(line, ',');
    unescapeSplitFields(arena.allocator(), line, fields);
    try std.testing.expectEqual(@as(usize, 5), fields.len);
    try std.testing.expectEqualStrings("say \"hi\"", fields[0]);
    try std.testing.expectEqualStrings("ab\"\"c", fields[1]);
    try std.testing.expectEqualStrings("\"\"", fields[2]);
    try std.testing.expectEqualStrings("plain", fields[3]);
    try std.testing.expectEqualStrings("", fields[4]);
}

pub fn unescapeQuotes(alloc: std.mem.Allocator, field: []const u8) ![]const u8 {
    const out = try alloc.alloc(u8, field.len);
    var w: usize = 0;
    var i: usize = 0;
    while (i < field.len) {
        if (field[i] == '"' and i + 1 < field.len and field[i + 1] == '"') {
            out[w] = '"';
            w += 1;
            i += 2;
        } else {
            out[w] = field[i];
            w += 1;
            i += 1;
        }
    }
    return out[0..w];
}

/// Quote-aware CSV field splitter into a caller-supplied static buffer.
/// Returns the number of fields written.  All returned slices are zero-copy pointers into `line`.
/// For quoted fields the surrounding `"` characters are stripped; `""` escape sequences are
/// traversed correctly for boundary detection but are NOT unescaped in the returned slice.
/// Use `parseCSVFields` (ArrayList version) when `""` → `"` unescaping is also required.
/// Returns `error.TooManyColumns` if more fields are found than `buf` can hold.
pub fn parseCSVFieldsStatic(line: []const u8, buf: [][]const u8, delimiter: u8) !usize {
    // Fast path: no quotes — SIMD comma scan, preserving the std.mem.splitScalar
    // contract (empty line yields one empty field).
    if (std.mem.indexOfScalar(u8, line, '"') == null) {
        // Request up to buf.len delimiter positions (one more than the
        // buf.len-1 max valid count): if findCommasSIMD fills all buf.len
        // slots, there are >= buf.len delimiters, i.e. >= buf.len+1 fields,
        // which is always an overflow — no ambiguity with "exactly enough".
        var positions_stack: [512]usize = undefined;
        if (buf.len <= positions_stack.len) {
            const positions = positions_stack[0..buf.len];
            const delim_count = findCommasSIMD(line, positions, delimiter);
            if (delim_count == buf.len) return error.TooManyColumns;
            var count: usize = 0;
            var start: usize = 0;
            for (positions[0..delim_count]) |pos| {
                buf[count] = line[start..pos];
                count += 1;
                start = pos + 1;
            }
            buf[count] = line[start..];
            count += 1;
            return count;
        }
        // buf too large for the stack scratch space — scalar fallback.
        var count: usize = 0;
        var iter = std.mem.splitScalar(u8, line, delimiter);
        while (iter.next()) |field| {
            if (count >= buf.len) return error.TooManyColumns;
            buf[count] = field;
            count += 1;
        }
        return count;
    }

    // Quote-aware path: walk byte-by-byte tracking quoted regions.
    var count: usize = 0;
    var i: usize = 0;
    while (true) {
        if (count >= buf.len) return error.TooManyColumns;
        if (openingQuote(line, i, delimiter)) |open| {
            // Quoted field: collect until closing quote, honoring "" escape sequences.
            i = open + 1;
            const start = i;
            while (i < line.len) {
                if (line[i] == '"') {
                    if (i + 1 < line.len and line[i + 1] == '"') {
                        i += 2; // skip "" pair and keep scanning
                        continue;
                    }
                    break; // real closing quote
                }
                i += 1;
            }
            buf[count] = line[start..i];
            if (i < line.len) i += 1; // skip closing quote
            count += 1;
            // Skip any trailing garbage before the next delimiter (RFC tolerance)
            while (i < line.len and line[i] != delimiter) : (i += 1) {}
        } else {
            // Unquoted field
            const start = i;
            while (i < line.len and line[i] != delimiter) : (i += 1) {}
            buf[count] = line[start..i];
            count += 1;
        }
        if (i >= line.len or line[i] != delimiter) break;
        i += 1; // consume delimiter
    }
    return count;
}

/// Walks the fields of one CSV record by the rules of parseCSVFieldsStatic's
/// quote-aware path: a quoted field loses its surrounding quotes (a `""` pair
/// stays as is), anything between a closing quote and the next delimiter is
/// dropped, and an empty line is one empty field.
pub const FieldIterator = struct {
    line: []const u8,
    delimiter: u8,
    i: usize = 0,
    done: bool = false,

    pub fn init(line: []const u8, delimiter: u8) FieldIterator {
        return .{ .line = line, .delimiter = delimiter };
    }

    pub fn next(self: *FieldIterator) ?[]const u8 {
        if (self.done) return null;
        const line = self.line;
        var i = self.i;
        var field: []const u8 = undefined;
        if (openingQuote(line, i, self.delimiter)) |open| {
            i = open + 1;
            const start = i;
            while (i < line.len) {
                if (line[i] == '"') {
                    if (i + 1 < line.len and line[i + 1] == '"') {
                        i += 2;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            field = line[start..i];
            if (i < line.len) i += 1;
            while (i < line.len and line[i] != self.delimiter) : (i += 1) {}
        } else {
            const start = i;
            i = std.mem.indexOfScalarPos(u8, line, i, self.delimiter) orelse line.len;
            field = line[start..i];
        }
        if (i >= line.len) self.done = true else self.i = i + 1;
        return field;
    }
};

/// Splits only the first `buf.len` fields of `line` and returns how many it
/// found (fewer when the line has fewer). Each field it returns is the same
/// slice parseCSVFieldsStatic returns for that position; the rest of the line
/// is never read. For callers that need only the leading columns of a row.
pub fn parseCSVFieldsPrefix(line: []const u8, buf: [][]const u8, delimiter: u8) usize {
    var it = FieldIterator.init(line, delimiter);
    var count: usize = 0;
    while (count < buf.len) : (count += 1) {
        buf[count] = it.next() orelse break;
    }
    return count;
}

/// Most rows fit the fixed array that parseCSVFieldsStatic fills.
pub const max_static_fields: usize = 256;

/// Splits records into fields with no column limit. Rows of up to
/// max_static_fields fields go into a fixed array as before; a wider row, and
/// the row after one, goes into a list that grows as needed and is kept for
/// the next wide row. The returned fields are valid until the next call.
pub const FieldSplitter = struct {
    allocator: std.mem.Allocator,
    fixed: [max_static_fields][]const u8 = undefined,
    wide: std.ArrayListUnmanaged([]const u8) = .{},
    /// The row before this one was wider than `fixed`. The rows of a file are
    /// nearly all one width, so the next goes straight to the list instead of
    /// being scanned into `fixed` first only to overflow it.
    last_wide: bool = false,

    pub fn init(allocator: std.mem.Allocator) FieldSplitter {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *FieldSplitter) void {
        self.wide.deinit(self.allocator);
    }

    /// Same fields as parseCSVFieldsStatic, for a row of any width.
    pub fn split(self: *FieldSplitter, line: []const u8, delimiter: u8) ![][]const u8 {
        if (!self.last_wide) {
            if (parseCSVFieldsStatic(line, &self.fixed, delimiter)) |n| {
                return self.fixed[0..n];
            } else |_| {}
        }
        const fields = try self.splitWide(line, delimiter);
        self.last_wide = fields.len > max_static_fields;
        return fields;
    }

    /// Splits into the growable list; for callers that already know the row
    /// is wider than max_static_fields.
    pub fn splitWide(self: *FieldSplitter, line: []const u8, delimiter: u8) ![][]const u8 {
        self.wide.clearRetainingCapacity();
        if (std.mem.indexOfScalar(u8, line, '"') != null) {
            var it = FieldIterator.init(line, delimiter);
            while (it.next()) |f| try self.wide.append(self.allocator, f);
            return self.wide.items;
        }
        // No quote: every delimiter ends a field, as on parseCSVFieldsStatic's
        // fast path. Find them a block at a time with the same SIMD scan; a
        // search per field cost several times the scan of the whole row.
        var positions: [max_static_fields]usize = undefined;
        var start: usize = 0;
        while (true) {
            const base = start;
            const n = findCommasSIMD(line[base..], &positions, delimiter);
            try self.wide.ensureUnusedCapacity(self.allocator, n + 1);
            for (positions[0..n]) |p| {
                self.wide.appendAssumeCapacity(line[start .. base + p]);
                start = base + p + 1;
            }
            if (n < positions.len) break;
        }
        self.wide.appendAssumeCapacity(line[start..]);
        return self.wide.items;
    }
};

/// CSV field splitter used by parallel_mmap.zig.
/// Uses findCommasSIMD for lines >= 32 bytes that contain no quotes, scalar loop for shorter ones.
/// Zero-copy: returned slices point into the original line buffer when no quoting is present.
/// Quote-aware: when the line contains `"` characters the function falls back to a state-machine
/// that correctly skips delimiters inside quoted fields and strips the surrounding quotes.
/// Quoted field contents are heap-allocated via `allocator`; unquoted fields remain zero-copy.
pub fn parseCSVFields(line: []const u8, fields: *std.ArrayList([]const u8), allocator: std.mem.Allocator, delimiter: u8) !void {
    if (line.len == 0) return;

    // Fast path: no quotes anywhere — use SIMD splitting (fully zero-copy, no allocation).
    if (std.mem.indexOfScalar(u8, line, '"') == null) {
        if (line.len < 32) {
            var start: usize = 0;
            for (line, 0..) |c, i| {
                if (c == delimiter) {
                    try fields.append(allocator, line[start..i]);
                    start = i + 1;
                }
            }
            try fields.append(allocator, line[start..]);
            return;
        }

        // SIMD path: find all delimiter positions at once (up to 64)
        var comma_positions_buf: [64]usize = undefined;
        const comma_count = findCommasSIMD(line, &comma_positions_buf, delimiter);

        // If the buffer is full, check whether more delimiters exist after the last
        // found one — if so the line exceeds 64 fields.
        if (comma_count == comma_positions_buf.len) {
            const last_comma = comma_positions_buf[comma_count - 1];
            if (std.mem.indexOfScalar(u8, line[last_comma + 1 ..], delimiter) != null) {
                return error.TooManyColumns;
            }
        }

        var start: usize = 0;
        for (comma_positions_buf[0..comma_count]) |comma_pos| {
            try fields.append(allocator, line[start..comma_pos]);
            start = comma_pos + 1;
        }
        try fields.append(allocator, line[start..]);
        return;
    }

    // Slow path: quote-aware state machine (RFC 4180).
    // Quoted fields are heap-allocated (quotes stripped, "" → "); unquoted fields are zero-copy.
    var i: usize = 0;
    while (true) {
        if (openingQuote(line, i, delimiter)) |open| {
            // Quoted field: consume content until the matching closing quote.
            i = open + 1;
            var field_buf = std.ArrayList(u8){};
            defer field_buf.deinit(allocator);

            while (i < line.len) {
                const c = line[i];
                if (c == '"') {
                    i += 1;
                    if (i < line.len and line[i] == '"') {
                        // Escaped quote "" → emit single "
                        try field_buf.append(allocator, '"');
                        i += 1;
                    } else {
                        // End of quoted region
                        break;
                    }
                } else {
                    try field_buf.append(allocator, c);
                    i += 1;
                }
            }

            // Skip any trailing garbage between closing quote and next delimiter (RFC tolerance)
            while (i < line.len and line[i] != delimiter) : (i += 1) {}

            try fields.append(allocator, try field_buf.toOwnedSlice(allocator));
        } else {
            // Unquoted field — zero-copy slice into the original line buffer
            const start = i;
            while (i < line.len and line[i] != delimiter) : (i += 1) {}
            try fields.append(allocator, line[start..i]);
        }

        // Advance past delimiter, or stop if we've reached the end of the line.
        if (i >= line.len or line[i] != delimiter) break;
        i += 1; // consume delimiter, continue to next field
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────

test "parseIntFast: valid positive integer" {
    try std.testing.expectEqual(@as(i64, 42), try parseIntFast("42"));
}

test "parseIntFast: valid negative integer" {
    try std.testing.expectEqual(@as(i64, -7), try parseIntFast("-7"));
}

test "parseIntFast: explicit plus sign" {
    try std.testing.expectEqual(@as(i64, 10), try parseIntFast("+10"));
}

test "parseIntFast: leading and trailing whitespace" {
    try std.testing.expectEqual(@as(i64, 99), try parseIntFast("  99  "));
}

test "parseIntFast: float string returns error" {
    try std.testing.expectError(error.InvalidInput, parseIntFast("1117.43"));
}

test "parseIntFast: empty string returns error" {
    try std.testing.expectError(error.InvalidInput, parseIntFast(""));
}

test "parseIntFast: overflowing 20-digit literal returns error instead of wrapping (issue #98)" {
    // Larger than i64 max (9223372036854775807) — must error so callers fall
    // back to parseFloat rather than silently wrapping to a garbage integer.
    try std.testing.expectError(error.InvalidInput, parseIntFast("99999999999999999999"));
}

test "stringsEqualFast: equal strings" {
    try std.testing.expect(stringsEqualFast("hello", "hello"));
}

test "stringsEqualFast: different strings" {
    try std.testing.expect(!stringsEqualFast("hello", "world"));
}

test "stringsEqualFast: different lengths" {
    try std.testing.expect(!stringsEqualFast("hi", "hii"));
}

test "stringsEqualFast: long strings equal (>16 chars)" {
    try std.testing.expect(stringsEqualFast("abcdefghijklmnopq", "abcdefghijklmnopq"));
}

test "stringsEqualFast: long strings not equal" {
    try std.testing.expect(!stringsEqualFast("abcdefghijklmnopq", "abcdefghijklmnopX"));
}

test "parseCSVFields: basic split small line" {
    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(std.testing.allocator);
    try parseCSVFields("a,b,c", &fields, std.testing.allocator, ',');
    try std.testing.expectEqual(@as(usize, 3), fields.items.len);
    try std.testing.expectEqualStrings("a", fields.items[0]);
    try std.testing.expectEqualStrings("b", fields.items[1]);
    try std.testing.expectEqualStrings("c", fields.items[2]);
}

test "parseCSVFields: single field no delimiter" {
    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(std.testing.allocator);
    try parseCSVFields("onlyfield", &fields, std.testing.allocator, ',');
    try std.testing.expectEqual(@as(usize, 1), fields.items.len);
    try std.testing.expectEqualStrings("onlyfield", fields.items[0]);
}

test "parseCSVFields: large line uses position-first path" {
    // Line longer than 32 bytes to exercise the comma_positions_buf path
    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(std.testing.allocator);
    try parseCSVFields("field_one,field_two,field_three,field_four", &fields, std.testing.allocator, ',');
    try std.testing.expectEqual(@as(usize, 4), fields.items.len);
    try std.testing.expectEqualStrings("field_one", fields.items[0]);
    try std.testing.expectEqualStrings("field_four", fields.items[3]);
}

test "parseCSVFields: custom delimiter" {
    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(std.testing.allocator);
    try parseCSVFields("x|y|z", &fields, std.testing.allocator, '|');
    try std.testing.expectEqual(@as(usize, 3), fields.items.len);
    try std.testing.expectEqualStrings("y", fields.items[1]);
}

test "parseCSVFields: returns TooManyColumns for lines with more than 64 fields" {
    // Build a line with 66 comma-separated fields (all "a") — well above the 64 limit
    var line_buf: [66 * 2]u8 = undefined;
    var pos: usize = 0;
    for (0..66) |i| {
        line_buf[pos] = 'a';
        pos += 1;
        if (i < 65) {
            line_buf[pos] = ',';
            pos += 1;
        }
    }
    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(std.testing.allocator);
    try std.testing.expectError(
        error.TooManyColumns,
        parseCSVFields(line_buf[0..pos], &fields, std.testing.allocator, ','),
    );
}

// ── Quoted-field tests (fix for issue #42) ────────────────────────────────

test "parseCSVFields: quoted field with embedded comma (short line)" {
    // Reproduces the bug from issue #42: Bob,"Enjoys biscuits, has a bike"
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(alloc);
    try parseCSVFields("Bob,\"Enjoys biscuits, has a bike\"", &fields, alloc, ',');
    try std.testing.expectEqual(@as(usize, 2), fields.items.len);
    try std.testing.expectEqualStrings("Bob", fields.items[0]);
    try std.testing.expectEqualStrings("Enjoys biscuits, has a bike", fields.items[1]);
}

test "parseCSVFields: quoted field with embedded comma (large line >=32 bytes)" {
    // Verifies that the quote-aware path is also triggered for lines beyond the 32-byte threshold
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(alloc);
    try parseCSVFields("first_column,second_column,\"third, has a comma\",fourth_column", &fields, alloc, ',');
    try std.testing.expectEqual(@as(usize, 4), fields.items.len);
    try std.testing.expectEqualStrings("first_column", fields.items[0]);
    try std.testing.expectEqualStrings("second_column", fields.items[1]);
    try std.testing.expectEqualStrings("third, has a comma", fields.items[2]);
    try std.testing.expectEqualStrings("fourth_column", fields.items[3]);
}

test "parseCSVFields: escaped double-quote inside quoted field" {
    // RFC 4180: "" inside a quoted field is a literal "
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(alloc);
    try parseCSVFields("name,\"She said \"\"hello\"\"\"", &fields, alloc, ',');
    try std.testing.expectEqual(@as(usize, 2), fields.items.len);
    try std.testing.expectEqualStrings("name", fields.items[0]);
    try std.testing.expectEqualStrings("She said \"hello\"", fields.items[1]);
}

test "parseCSVFields: empty quoted field" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(alloc);
    try parseCSVFields("a,\"\",b", &fields, alloc, ',');
    try std.testing.expectEqual(@as(usize, 3), fields.items.len);
    try std.testing.expectEqualStrings("a", fields.items[0]);
    try std.testing.expectEqualStrings("", fields.items[1]);
    try std.testing.expectEqualStrings("b", fields.items[2]);
}

test "parseCSVFields: mixed quoted and unquoted fields" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    var fields = std.ArrayList([]const u8){};
    defer fields.deinit(alloc);
    try parseCSVFields("Garry,Likes beer,active", &fields, alloc, ',');
    try std.testing.expectEqual(@as(usize, 3), fields.items.len);
    try std.testing.expectEqualStrings("Garry", fields.items[0]);
    try std.testing.expectEqualStrings("Likes beer", fields.items[1]);
    try std.testing.expectEqualStrings("active", fields.items[2]);
}

test "parseCSVFieldsPrefix returns the same leading fields as parseCSVFieldsStatic" {
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rnd = prng.random();
    const alphabet = "ab,;\"\" x";
    var line_buf: [64]u8 = undefined;
    for ([_]u8{ ',', ';' }) |delim| {
        for (0..20_000) |_| {
            const len = rnd.uintLessThan(usize, line_buf.len);
            for (line_buf[0..len]) |*c| c.* = alphabet[rnd.uintLessThan(usize, alphabet.len)];
            const line = line_buf[0..len];
            var full: [256][]const u8 = undefined;
            const full_count = try parseCSVFieldsStatic(line, &full, delim);
            for (0..full_count + 2) |want| {
                var pre: [258][]const u8 = undefined;
                const got = parseCSVFieldsPrefix(line, pre[0..want], delim);
                try std.testing.expectEqual(@min(want, full_count), got);
                for (0..got) |k| {
                    try std.testing.expectEqual(full[k].ptr, pre[k].ptr);
                    try std.testing.expectEqual(full[k].len, pre[k].len);
                }
            }
        }
    }
}

test "FieldSplitter matches parseCSVFieldsStatic and splits rows of any width" {
    const allocator = std.testing.allocator;
    var sp = FieldSplitter.init(allocator);
    defer sp.deinit();
    var prng = std.Random.DefaultPrng.init(0xfeed);
    const rnd = prng.random();
    const alphabet = "ab,;\"\" x";
    var line_buf: [64]u8 = undefined;
    for (0..20_000) |_| {
        const len = rnd.uintLessThan(usize, line_buf.len);
        for (line_buf[0..len]) |*c| c.* = alphabet[rnd.uintLessThan(usize, alphabet.len)];
        const line = line_buf[0..len];
        var full: [256][]const u8 = undefined;
        const n = try parseCSVFieldsStatic(line, &full, ',');
        const wide = try sp.splitWide(line, ',');
        try std.testing.expectEqual(n, wide.len);
        for (full[0..n], wide) |a, b| {
            try std.testing.expectEqual(a.ptr, b.ptr);
            try std.testing.expectEqual(a.len, b.len);
        }
    }
    // 1,000 fields, some quoted with an embedded delimiter.
    var row: std.ArrayListUnmanaged(u8) = .{};
    defer row.deinit(allocator);
    for (0..1000) |k| {
        if (k > 0) try row.append(allocator, ',');
        if (k % 7 == 0) try row.print(allocator, "\"q,{d}\"", .{k}) else try row.print(allocator, "{d}", .{k});
    }
    const fields = try sp.split(row.items, ',');
    try std.testing.expectEqual(@as(usize, 1000), fields.len);
    var expect_buf: [16]u8 = undefined;
    for (fields, 0..) |f, k| {
        const want = if (k % 7 == 0) try std.fmt.bufPrint(&expect_buf, "q,{d}", .{k}) else try std.fmt.bufPrint(&expect_buf, "{d}", .{k});
        try std.testing.expectEqualStrings(want, f);
    }
    // A narrow row after a wide one splits as a narrow row.
    try std.testing.expectEqual(@as(usize, 3), (try sp.split("a,b,c", ',')).len);
}

test "FieldSplitter: unquoted rows of any width split as FieldIterator splits them" {
    const allocator = std.testing.allocator;
    var sp = FieldSplitter.init(allocator);
    defer sp.deinit();
    var row: std.ArrayListUnmanaged(u8) = .{};
    defer row.deinit(allocator);
    // Delimiter positions are found 256 at a time, so the widths sit on and
    // around one and two blocks. Every fifth field is empty: the row opens
    // with an empty field and, at 1, 256, 261 and 516 fields, ends with one.
    // The widths are not in order, so split() goes from wide rows to narrow
    // ones and back.
    for ([_]usize{ 700, 1, 257, 2, 256, 258, 261, 3, 512, 513, 514, 516 }) |n| {
        for ([_]u8{ ',', '\t' }) |delim| {
            row.clearRetainingCapacity();
            for (0..n) |k| {
                if (k > 0) try row.append(allocator, delim);
                if (k % 5 != 0) try row.print(allocator, "v{d}", .{k});
            }
            for ([_]bool{ true, false }) |wide_only| {
                const got = if (wide_only) try sp.splitWide(row.items, delim) else try sp.split(row.items, delim);
                try std.testing.expectEqual(n, got.len);
                var it = FieldIterator.init(row.items, delim);
                for (got) |g| {
                    const want = it.next().?;
                    try std.testing.expectEqual(want.ptr, g.ptr);
                    try std.testing.expectEqual(want.len, g.len);
                }
                try std.testing.expect(it.next() == null);
            }
        }
    }
}
