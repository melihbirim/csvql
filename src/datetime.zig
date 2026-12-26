const std = @import("std");

/// Represents a parsed date/time
pub const DateTime = struct {
    year: i32,
    month: u8, // 1-12
    day: u8, // 1-31
    hour: u8 = 0, // 0-23
    minute: u8 = 0, // 0-59
    second: u8 = 0, // 0-59
    millisecond: u16 = 0, // 0-999

    /// Convert DateTime to Unix timestamp (seconds since 1970-01-01 00:00:00 UTC)
    pub fn toTimestamp(self: DateTime) i64 {
        const days = daysFromDate(self.year, self.month, self.day);

        // Convert to seconds and add time components
        return days * 86400 + @as(i64, self.hour) * 3600 + @as(i64, self.minute) * 60 + @as(i64, self.second);
    }

    /// Create DateTime from Unix timestamp
    pub fn fromTimestamp(timestamp: i64) DateTime {
        const date = dateFromDays(@divFloor(timestamp, 86400));
        const seconds = @mod(timestamp, 86400);
        return DateTime{
            .year = date.year,
            .month = date.month,
            .day = date.day,
            .hour = @intCast(@divFloor(seconds, 3600)),
            .minute = @intCast(@divFloor(@mod(seconds, 3600), 60)),
            .second = @intCast(@mod(seconds, 60)),
        };
    }
};

// Dates to days since 1970-01-01 and back, in 400-year cycles of years that
// start in March, so that a leap day is a year's last.
const days_per_cycle = 146097;
const days_to_1970 = 719468; // from 0000-03-01

fn daysFromDate(year: i32, month: u8, day: u8) i64 {
    const y = @as(i64, year) - @intFromBool(month <= 2);
    const cycle = @divFloor(y, 400);
    const year_of_cycle = y - cycle * 400;
    const month_from_march: i64 = if (month > 2) month - 3 else month + 9;
    const day_of_year = @divFloor(153 * month_from_march + 2, 5) + day - 1;
    const day_of_cycle = year_of_cycle * 365 + @divFloor(year_of_cycle, 4) - @divFloor(year_of_cycle, 100) + day_of_year;
    return cycle * days_per_cycle + day_of_cycle - days_to_1970;
}

fn dateFromDays(days: i64) struct { year: i32, month: u8, day: u8 } {
    const z = days + days_to_1970;
    const cycle = @divFloor(z, days_per_cycle);
    const day_of_cycle = z - cycle * days_per_cycle;
    const year_of_cycle = @divFloor(day_of_cycle - @divFloor(day_of_cycle, 1460) + @divFloor(day_of_cycle, 36524) - @divFloor(day_of_cycle, 146096), 365);
    const day_of_year = day_of_cycle - (365 * year_of_cycle + @divFloor(year_of_cycle, 4) - @divFloor(year_of_cycle, 100));
    const month_from_march = @divFloor(5 * day_of_year + 2, 153);
    const month: u8 = @intCast(if (month_from_march < 10) month_from_march + 3 else month_from_march - 9);
    return .{
        .year = std.math.lossyCast(i32, year_of_cycle + cycle * 400 + @intFromBool(month <= 2)),
        .month = month,
        .day = @intCast(day_of_year - @divFloor(153 * month_from_march + 2, 5) + 1),
    };
}

fn isLeapYear(year: i32) bool {
    return (@rem(year, 4) == 0 and @rem(year, 100) != 0) or (@rem(year, 400) == 0);
}

fn daysInMonth(month: u8, year: i32) u8 {
    return switch (month) {
        1, 3, 5, 7, 8, 10, 12 => 31,
        4, 6, 9, 11 => 30,
        2 => if (isLeapYear(year)) @as(u8, 29) else @as(u8, 28),
        else => 0,
    };
}

/// Parse a date/datetime string in various formats, auto-detecting the format
/// Returns Unix timestamp (seconds since epoch)
pub fn parseDateTime(s: []const u8) !i64 {
    return (try parseParts(s)).toTimestamp();
}

/// As parseDateTime, but the date and time as written.
fn parseParts(s: []const u8) !DateTime {
    if (parseFixedISO(s)) |dt| return dt;
    if (s.len == 0) return error.InvalidDate;

    // Try different formats based on separators
    if (std.mem.indexOf(u8, s, "-") != null) {
        // ISO-8601 format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS
        return parseISO(s);
    } else if (std.mem.indexOf(u8, s, "/") != null) {
        // US format: MM/DD/YYYY HH:MM:SS
        return parseSlashDate(s);
    } else if (std.mem.indexOf(u8, s, ".") != null) {
        // EU/Windows format: DD.MM.YYYY HH:MM:SS
        return parseDotDate(s);
    } else if (s.len >= 8) {
        // Try compact format: YYYYMMDD
        var all_digits = true;
        for (s[0..8]) |c| {
            if (!std.ascii.isDigit(c)) {
                all_digits = false;
                break;
            }
        }
        if (all_digits) {
            return parseCompact(s);
        }
    }

    return error.UnknownDateFormat;
}

/// A valid YYYY-MM-DD, alone or followed by a space or `T` and HH:MM:SS: what
/// nearly every value is. Null for any other, which parseParts tries further.
fn parseFixedISO(s: []const u8) ?DateTime {
    if (s.len != 10 and s.len != 19) return null;
    if (s[4] != '-' or s[7] != '-') return null;
    const century = twoDigits(s[0..2]) orelse return null;
    const year = twoDigits(s[2..4]) orelse return null;
    var dt = DateTime{
        .year = @as(i32, century) * 100 + year,
        .month = twoDigits(s[5..7]) orelse return null,
        .day = twoDigits(s[8..10]) orelse return null,
    };
    if (dt.day < 1 or dt.day > daysInMonth(dt.month, dt.year)) return null;
    if (s.len == 10) return dt;
    if ((s[10] != ' ' and s[10] != 'T') or s[13] != ':' or s[16] != ':') return null;
    dt.hour = twoDigits(s[11..13]) orelse return null;
    dt.minute = twoDigits(s[14..16]) orelse return null;
    dt.second = twoDigits(s[17..19]) orelse return null;
    if (dt.hour > 23 or dt.minute > 59 or dt.second > 59) return null;
    return dt;
}

inline fn twoDigits(s: *const [2]u8) ?u8 {
    const a = s[0] -% '0';
    const b = s[1] -% '0';
    if (a > 9 or b > 9) return null;
    return a * 10 + b;
}

/// Parse ISO-8601 format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS or YYYY-MM-DD HH:MM:SS
fn parseISO(s: []const u8) !DateTime {
    // Find date/time separator (T or space); explicit ?usize so null propagates correctly
    const time_sep_idx: ?usize = std.mem.indexOf(u8, s, "T") orelse std.mem.indexOf(u8, s, " ");

    const date_part = if (time_sep_idx) |idx| s[0..idx] else s;
    const time_part = if (time_sep_idx) |idx|
        if (idx + 1 < s.len) s[idx + 1 ..] else null
    else
        null;

    // Parse date: YYYY-MM-DD
    var it = std.mem.splitScalar(u8, date_part, '-');
    const year_str = it.next() orelse return error.InvalidDate;
    const month_str = it.next() orelse return error.InvalidDate;
    const day_str = it.next() orelse return error.InvalidDate;

    const year = try std.fmt.parseInt(i32, year_str, 10);
    const month = try std.fmt.parseInt(u8, month_str, 10);
    const day = try std.fmt.parseInt(u8, day_str, 10);

    if (month < 1 or month > 12) return error.InvalidMonth;
    if (day < 1 or day > daysInMonth(month, year)) return error.InvalidDay;

    var dt = DateTime{
        .year = year,
        .month = month,
        .day = day,
    };

    // Parse time if present: HH:MM:SS or HH:MM:SS.SSS
    if (time_part) |tp| {
        const time_clean = if (std.mem.indexOf(u8, tp, "Z")) |idx| tp[0..idx] else tp;

        var time_it = std.mem.splitScalar(u8, time_clean, ':');
        const hour_str = time_it.next() orelse return error.InvalidTime;
        const minute_str = time_it.next() orelse return error.InvalidTime;

        dt.hour = try std.fmt.parseInt(u8, hour_str, 10);
        dt.minute = try std.fmt.parseInt(u8, minute_str, 10);

        if (time_it.next()) |second_part| {
            // May contain milliseconds: SS.SSS
            if (std.mem.indexOf(u8, second_part, ".")) |dot_idx| {
                dt.second = try std.fmt.parseInt(u8, second_part[0..dot_idx], 10);
                if (dot_idx + 1 < second_part.len) {
                    dt.millisecond = try std.fmt.parseInt(u16, second_part[dot_idx + 1 ..], 10);
                }
            } else {
                dt.second = try std.fmt.parseInt(u8, second_part, 10);
            }
        }

        if (dt.hour > 23) return error.InvalidHour;
        if (dt.minute > 59) return error.InvalidMinute;
        if (dt.second > 59) return error.InvalidSecond;
    }

    return dt;
}

/// Parse US format: MM/DD/YYYY or MM/DD/YYYY HH:MM:SS
fn parseSlashDate(s: []const u8) !DateTime {
    const space_idx = std.mem.indexOf(u8, s, " ");
    const date_part = if (space_idx) |idx| s[0..idx] else s;
    const time_part = if (space_idx) |idx|
        if (idx + 1 < s.len) s[idx + 1 ..] else null
    else
        null;

    // Parse date: MM/DD/YYYY
    var it = std.mem.splitScalar(u8, date_part, '/');
    const month_str = it.next() orelse return error.InvalidDate;
    const day_str = it.next() orelse return error.InvalidDate;
    const year_str = it.next() orelse return error.InvalidDate;

    const month = try std.fmt.parseInt(u8, month_str, 10);
    const day = try std.fmt.parseInt(u8, day_str, 10);
    const year = try std.fmt.parseInt(i32, year_str, 10);

    if (month < 1 or month > 12) return error.InvalidMonth;
    if (day < 1 or day > daysInMonth(month, year)) return error.InvalidDay;

    var dt = DateTime{
        .year = year,
        .month = month,
        .day = day,
    };

    // Parse time if present
    if (time_part) |tp| {
        var time_it = std.mem.splitScalar(u8, tp, ':');
        const hour_str = time_it.next() orelse return error.InvalidTime;
        const minute_str = time_it.next() orelse return error.InvalidTime;

        dt.hour = try std.fmt.parseInt(u8, hour_str, 10);
        dt.minute = try std.fmt.parseInt(u8, minute_str, 10);

        if (time_it.next()) |second_str| {
            dt.second = try std.fmt.parseInt(u8, second_str, 10);
        }

        if (dt.hour > 23) return error.InvalidHour;
        if (dt.minute > 59) return error.InvalidMinute;
        if (dt.second > 59) return error.InvalidSecond;
    }

    return dt;
}

/// Parse EU/Windows format: DD.MM.YYYY or DD.MM.YYYY HH:MM:SS
fn parseDotDate(s: []const u8) !DateTime {
    const space_idx = std.mem.indexOf(u8, s, " ");
    const date_part = if (space_idx) |idx| s[0..idx] else s;
    const time_part = if (space_idx) |idx|
        if (idx + 1 < s.len) s[idx + 1 ..] else null
    else
        null;

    // Parse date: DD.MM.YYYY
    var it = std.mem.splitScalar(u8, date_part, '.');
    const day_str = it.next() orelse return error.InvalidDate;
    const month_str = it.next() orelse return error.InvalidDate;
    const year_str = it.next() orelse return error.InvalidDate;

    const day = try std.fmt.parseInt(u8, day_str, 10);
    const month = try std.fmt.parseInt(u8, month_str, 10);
    const year = try std.fmt.parseInt(i32, year_str, 10);

    if (month < 1 or month > 12) return error.InvalidMonth;
    if (day < 1 or day > daysInMonth(month, year)) return error.InvalidDay;

    var dt = DateTime{
        .year = year,
        .month = month,
        .day = day,
    };

    // Parse time if present
    if (time_part) |tp| {
        var time_it = std.mem.splitScalar(u8, tp, ':');
        const hour_str = time_it.next() orelse return error.InvalidTime;
        const minute_str = time_it.next() orelse return error.InvalidTime;

        dt.hour = try std.fmt.parseInt(u8, hour_str, 10);
        dt.minute = try std.fmt.parseInt(u8, minute_str, 10);

        if (time_it.next()) |second_str| {
            dt.second = try std.fmt.parseInt(u8, second_str, 10);
        }

        if (dt.hour > 23) return error.InvalidHour;
        if (dt.minute > 59) return error.InvalidMinute;
        if (dt.second > 59) return error.InvalidSecond;
    }

    return dt;
}

/// Parse compact format: YYYYMMDD or YYYYMMDDHHMMSS
fn parseCompact(s: []const u8) !DateTime {
    if (s.len < 8) return error.InvalidDate;

    const year = try std.fmt.parseInt(i32, s[0..4], 10);
    const month = try std.fmt.parseInt(u8, s[4..6], 10);
    const day = try std.fmt.parseInt(u8, s[6..8], 10);

    if (month < 1 or month > 12) return error.InvalidMonth;
    if (day < 1 or day > daysInMonth(month, year)) return error.InvalidDay;

    var dt = DateTime{
        .year = year,
        .month = month,
        .day = day,
    };

    // Parse time if present: HHMMSS
    if (s.len >= 14) {
        dt.hour = try std.fmt.parseInt(u8, s[8..10], 10);
        dt.minute = try std.fmt.parseInt(u8, s[10..12], 10);
        dt.second = try std.fmt.parseInt(u8, s[12..14], 10);

        if (dt.hour > 23) return error.InvalidHour;
        if (dt.minute > 59) return error.InvalidMinute;
        if (dt.second > 59) return error.InvalidSecond;
    }

    return dt;
}

/// Format a Unix timestamp as ISO-8601: YYYY-MM-DD HH:MM:SS
pub fn formatDateTime(allocator: std.mem.Allocator, timestamp: i64) ![]u8 {
    const dt = DateTime.fromTimestamp(timestamp);
    return std.fmt.allocPrint(allocator, "{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}", .{
        @as(u32, @intCast(if (dt.year >= 0) dt.year else -dt.year)),
        dt.month,
        dt.day,
        dt.hour,
        dt.minute,
        dt.second,
    });
}

/// Apply a strftime format to an ISO-8601 datetime string (YYYY-MM-DD HH:MM:SS).
/// Writes the result into `buf` (64 bytes) and returns the filled slice.
/// Supported specifiers: %Y %m %d %H %M %S; all other characters are copied literally.
/// Apply a strftime format to a datetime string. Parses `date_str` through
/// `parseDateTime` first (so ISO-8601, US MM/DD/YYYY, EU DD.MM.YYYY, and
/// compact YYYYMMDD are all handled correctly, matching DATEDIFF/DATEADD/
/// EXTRACT's auto-detection) and formats from the resulting DateTime's
/// fields. Falls back to the old fixed-offset ISO-8601 byte slicing only
/// when the string doesn't parse as any recognized date format — garbage
/// input stays garbage-in-garbage-out, but every real supported format now
/// gets its actual year/month/day, not just ones that happen to be
/// ISO-8601-shaped (#140: STRFTIME on a US/EU-formatted date silently
/// returned bytes sliced from the wrong offsets, e.g. "01/20/2026" gave day
/// "26" instead of "20").
pub fn applyStrftime(fmt: []const u8, date_str: []const u8, buf: *[64]u8) []const u8 {
    // An empty value is NULL, and so is STRFTIME of it: not the format's
    // literal characters (`/` for '%m/%d').
    if (date_str.len == 0) return "";
    if (parseParts(date_str)) |dt| {
        return applyStrftimeParsed(fmt, dt, buf);
    } else |_| {
        return applyStrftimeRawFallback(fmt, date_str, buf);
    }
}

fn applyStrftimeParsed(fmt: []const u8, dt: DateTime, buf: *[64]u8) []const u8 {
    var pos: usize = 0;
    var fi: usize = 0;
    while (fi < fmt.len and pos + 4 <= buf.len) : (fi += 1) {
        if (fmt[fi] == '%' and fi + 1 < fmt.len) {
            fi += 1;
            const written = switch (fmt[fi]) {
                'Y' => if (dt.year >= 0 and dt.year <= 9999) blk: {
                    _ = putTwoDigits(buf[pos..][0..2], @intCast(@divFloor(dt.year, 100)));
                    _ = putTwoDigits(buf[pos + 2 ..][0..2], @intCast(@mod(dt.year, 100)));
                    break :blk buf[pos..][0..4];
                } else std.fmt.bufPrint(buf[pos..], "{d:0>4}", .{@abs(dt.year)}) catch "",
                'm' => putTwoDigits(buf[pos..][0..2], dt.month),
                'd' => putTwoDigits(buf[pos..][0..2], dt.day),
                'H' => putTwoDigits(buf[pos..][0..2], dt.hour),
                'M' => putTwoDigits(buf[pos..][0..2], dt.minute),
                'S' => putTwoDigits(buf[pos..][0..2], dt.second),
                else => blk: {
                    if (pos + 2 > buf.len) break :blk "";
                    buf[pos] = '%';
                    buf[pos + 1] = fmt[fi];
                    break :blk buf[pos .. pos + 2];
                },
            };
            pos += written.len;
        } else {
            buf[pos] = fmt[fi];
            pos += 1;
        }
    }
    return buf[0..pos];
}

fn putTwoDigits(buf: *[2]u8, n: u8) []const u8 {
    buf.* = std.fmt.digits2(n);
    return buf;
}

/// Original fixed-offset ISO-8601 (YYYY-MM-DD HH:MM:SS) byte slicing —
/// used only as a fallback when `date_str` doesn't parse as any recognized
/// date format at all.
fn applyStrftimeRawFallback(fmt: []const u8, date_str: []const u8, buf: *[64]u8) []const u8 {
    var pos: usize = 0;
    var fi: usize = 0;
    while (fi < fmt.len and pos + 4 <= buf.len) : (fi += 1) {
        if (fmt[fi] == '%' and fi + 1 < fmt.len) {
            fi += 1;
            switch (fmt[fi]) {
                'Y' => if (date_str.len >= 4) {
                    @memcpy(buf[pos..][0..4], date_str[0..4]);
                    pos += 4;
                },
                'm' => if (date_str.len >= 7) {
                    @memcpy(buf[pos..][0..2], date_str[5..7]);
                    pos += 2;
                },
                'd' => if (date_str.len >= 10) {
                    @memcpy(buf[pos..][0..2], date_str[8..10]);
                    pos += 2;
                },
                'H' => if (date_str.len >= 13) {
                    @memcpy(buf[pos..][0..2], date_str[11..13]);
                    pos += 2;
                },
                'M' => if (date_str.len >= 16) {
                    @memcpy(buf[pos..][0..2], date_str[14..16]);
                    pos += 2;
                },
                'S' => if (date_str.len >= 19) {
                    @memcpy(buf[pos..][0..2], date_str[17..19]);
                    pos += 2;
                },
                else => {
                    buf[pos] = '%';
                    pos += 1;
                    buf[pos] = fmt[fi];
                    pos += 1;
                },
            }
        } else {
            buf[pos] = fmt[fi];
            pos += 1;
        }
    }
    return buf[0..pos];
}

/// Format a Unix timestamp as date only: YYYY-MM-DD
pub fn formatDate(allocator: std.mem.Allocator, timestamp: i64) ![]u8 {
    const dt = DateTime.fromTimestamp(timestamp);
    return std.fmt.allocPrint(allocator, "{d:0>4}-{d:0>2}-{d:0>2}", .{
        @as(u32, @intCast(if (dt.year >= 0) dt.year else -dt.year)),
        dt.month,
        dt.day,
    });
}

/// The SQL clock keywords. `date` is CURRENT_DATE, `timestamp` is NOW() and
/// CURRENT_TIMESTAMP. Both are UTC.
pub const ClockKind = enum { date, timestamp };

pub const ClockMatch = struct { kind: ClockKind, len: usize };

/// Match a clock keyword at the start of `s`: CURRENT_DATE, CURRENT_TIMESTAMP
/// or NOW, each case-insensitive, with an optional `()` after it. NOW is only
/// a keyword when it has the parentheses, so a column called `now` still works.
/// `len` covers the whole match, parentheses included. The caller checks that
/// the match is not part of a longer identifier.
pub fn matchClockKeyword(s: []const u8) ?ClockMatch {
    const names = [_]struct { name: []const u8, kind: ClockKind, needs_parens: bool }{
        .{ .name = "current_timestamp", .kind = .timestamp, .needs_parens = false },
        .{ .name = "current_date", .kind = .date, .needs_parens = false },
        .{ .name = "now", .kind = .timestamp, .needs_parens = true },
    };
    for (names) |n| {
        if (!std.ascii.startsWithIgnoreCase(s, n.name)) continue;
        var end = n.name.len;
        var i = end;
        while (i < s.len and std.ascii.isWhitespace(s[i])) i += 1;
        if (i < s.len and s[i] == '(') {
            i += 1;
            while (i < s.len and std.ascii.isWhitespace(s[i])) i += 1;
            if (i < s.len and s[i] == ')') end = i + 1 else if (n.needs_parens) continue;
        } else if (n.needs_parens) continue;
        return .{ .kind = n.kind, .len = end };
    }
    return null;
}

/// Format `ts` as `YYYY-MM-DD` (date) or `YYYY-MM-DD HH:MM:SS` (timestamp).
pub fn formatClock(buf: *[19]u8, kind: ClockKind, ts: i64) error{InvalidDate}![]const u8 {
    const dt = DateTime.fromTimestamp(ts);
    if (dt.year < 0 or dt.year > 9999) return error.InvalidDate;
    const year: u32 = @intCast(dt.year);
    return switch (kind) {
        .date => std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2}", .{ year, dt.month, dt.day }),
        .timestamp => std.fmt.bufPrint(buf, "{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}", .{ year, dt.month, dt.day, dt.hour, dt.minute, dt.second }),
    } catch unreachable;
}

/// The instant a query sees as "now", in Unix seconds. It is read once per
/// query. `CSVQL_NOW` (`YYYY-MM-DD` or `YYYY-MM-DD HH:MM:SS`, UTC) pins it so
/// scripts and the correctness checks get the same answer every day.
pub fn queryInstant() error{InvalidClockOverride}!i64 {
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const override = std.process.getEnvVarOwned(fba.allocator(), "CSVQL_NOW") catch |err| {
        if (err == error.EnvironmentVariableNotFound) return std.time.timestamp();
        return error.InvalidClockOverride;
    };
    const ts = parseDateTime(override) catch return error.InvalidClockOverride;
    var check: [19]u8 = undefined;
    _ = formatClock(&check, .timestamp, ts) catch return error.InvalidClockOverride;
    return ts;
}

// Tests
test "days since 1970 and dates, one by one" {
    // Every day from 1599 to 2401: both leap-century kinds, before and after 1970.
    var date = DateTime{ .year = 1599, .month = 1, .day = 1 };
    var ts: i64 = -135_505 * 86400;
    while (date.year < 2402) : (ts += 86400) {
        try std.testing.expectEqual(ts, date.toTimestamp());
        try std.testing.expectEqual(date, DateTime.fromTimestamp(ts));
        try std.testing.expectEqual(DateTime{ .year = date.year, .month = date.month, .day = date.day, .hour = 23, .minute = 59, .second = 59 }, DateTime.fromTimestamp(ts + 86399));
        date.day += 1;
        if (date.day > daysInMonth(date.month, date.year)) {
            date.day = 1;
            date.month += 1;
        }
        if (date.month > 12) {
            date.month = 1;
            date.year += 1;
        }
    }
    try std.testing.expectEqual(@as(i64, 0), (DateTime{ .year = 1970, .month = 1, .day = 1 }).toTimestamp());
}

test "parseFixedISO reads what parseISO reads" {
    const values = [_][]const u8{
        "2024-02-29",          "2023-02-29",          "2024-13-01",          "2024-00-10",          "2024-01-00",          "2024-01-32",          "0001-01-01",          "9999-12-31",
        "2024-02-29 23:59:59", "2024-02-29T00:00:00", "2024-02-29 24:00:00", "2024-02-29 23:60:00", "2024-02-29 23:59:60", "2024-02-29x00:00:00", "2024-02-29 00-00:00", "2024-02-29 00:00.00",
        "2024-02-29 0a:00:00", "202a-02-29",          "+024-02-29",          "2024/02/29",          "2_24-02-29",          "2024-2-029",          "2024-02-29 00:00:0Z", "2024-01-05 1:02:03",
        "",
    };
    var fixed: usize = 0;
    for (values) |v| {
        const got = parseFixedISO(v) orelse continue;
        fixed += 1;
        try std.testing.expectEqual(try parseISO(v), got);
    }
    try std.testing.expectEqual(@as(usize, 5), fixed);
}

test "parse ISO-8601 date" {
    const ts = try parseDateTime("2026-01-15");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 15), dt.day);
}

test "parse ISO-8601 datetime with space" {
    const ts = try parseDateTime("2026-01-15 09:30:00");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 15), dt.day);
    try std.testing.expectEqual(@as(u8, 9), dt.hour);
    try std.testing.expectEqual(@as(u8, 30), dt.minute);
    try std.testing.expectEqual(@as(u8, 0), dt.second);
}

test "parse ISO-8601 datetime with T" {
    const ts = try parseDateTime("2026-01-16T10:00:00");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 16), dt.day);
    try std.testing.expectEqual(@as(u8, 10), dt.hour);
    try std.testing.expectEqual(@as(u8, 0), dt.minute);
}

test "parse US format date" {
    const ts = try parseDateTime("01/15/2026");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 15), dt.day);
}

test "parse US format datetime" {
    const ts = try parseDateTime("01/15/2026 08:00:00");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 15), dt.day);
    try std.testing.expectEqual(@as(u8, 8), dt.hour);
}

test "parse EU/Windows format" {
    const ts = try parseDateTime("15.01.2026 07:30:00");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 15), dt.day);
    try std.testing.expectEqual(@as(u8, 7), dt.hour);
    try std.testing.expectEqual(@as(u8, 30), dt.minute);
}

test "parse compact format" {
    const ts = try parseDateTime("20260115");
    const dt = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(@as(i32, 2026), dt.year);
    try std.testing.expectEqual(@as(u8, 1), dt.month);
    try std.testing.expectEqual(@as(u8, 15), dt.day);
}

test "timestamp round-trip" {
    const original = DateTime{
        .year = 2026,
        .month = 1,
        .day = 15,
        .hour = 9,
        .minute = 30,
        .second = 45,
    };
    const ts = original.toTimestamp();
    const restored = DateTime.fromTimestamp(ts);
    try std.testing.expectEqual(original.year, restored.year);
    try std.testing.expectEqual(original.month, restored.month);
    try std.testing.expectEqual(original.day, restored.day);
    try std.testing.expectEqual(original.hour, restored.hour);
    try std.testing.expectEqual(original.minute, restored.minute);
    try std.testing.expectEqual(original.second, restored.second);
}

test "leap year detection" {
    try std.testing.expect(isLeapYear(2000)); // divisible by 400
    try std.testing.expect(isLeapYear(2024)); // divisible by 4, not by 100
    try std.testing.expect(!isLeapYear(1900)); // divisible by 100, not by 400
    try std.testing.expect(!isLeapYear(2023)); // not divisible by 4
}

test "format datetime" {
    const dt = DateTime{
        .year = 2026,
        .month = 1,
        .day = 15,
        .hour = 9,
        .minute = 30,
        .second = 0,
    };
    const ts = dt.toTimestamp();
    const formatted = try formatDateTime(std.testing.allocator, ts);
    defer std.testing.allocator.free(formatted);
    try std.testing.expectEqualStrings("2026-01-15 09:30:00", formatted);
}

test "applyStrftime extracts the correct fields from US and EU formatted dates, not just ISO-8601 (#140)" {
    var buf: [64]u8 = undefined;

    // ISO-8601 — always worked, byte offsets happened to line up.
    try std.testing.expectEqualStrings("15", applyStrftime("%d", "2026-01-15", &buf));
    try std.testing.expectEqualStrings("01", applyStrftime("%m", "2026-01-15", &buf));
    try std.testing.expectEqualStrings("2026", applyStrftime("%Y", "2026-01-15", &buf));

    // US MM/DD/YYYY — day 20, not the "26" the old byte-slicing produced.
    try std.testing.expectEqualStrings("20", applyStrftime("%d", "01/20/2026", &buf));
    try std.testing.expectEqualStrings("01", applyStrftime("%m", "01/20/2026", &buf));
    try std.testing.expectEqualStrings("2026", applyStrftime("%Y", "01/20/2026", &buf));

    // EU DD.MM.YYYY — day 25, not the "26" the old byte-slicing produced.
    try std.testing.expectEqualStrings("25", applyStrftime("%d", "25.01.2026", &buf));
    try std.testing.expectEqualStrings("01", applyStrftime("%m", "25.01.2026", &buf));
    try std.testing.expectEqualStrings("2026", applyStrftime("%Y", "25.01.2026", &buf));

    // Combined format string, EU date with a time component.
    try std.testing.expectEqualStrings("2026-01-25", applyStrftime("%Y-%m-%d", "25.01.2026 14:30:00", &buf));
}

test "matchClockKeyword: keywords, optional parentheses, NOW needs them" {
    const t = std.testing;
    try t.expectEqual(ClockKind.date, matchClockKeyword("CURRENT_DATE").?.kind);
    try t.expectEqual(@as(usize, 14), matchClockKeyword("current_date()").?.len);
    try t.expectEqual(@as(usize, 16), matchClockKeyword("current_date ( ) x").?.len);
    try t.expectEqual(ClockKind.timestamp, matchClockKeyword("Current_Timestamp").?.kind);
    try t.expectEqual(@as(usize, 5), matchClockKeyword("NOW()").?.len);
    try t.expectEqual(@as(usize, 7), matchClockKeyword("now ( ) ").?.len);
    try t.expect(matchClockKeyword("now") == null);
    try t.expect(matchClockKeyword("now(1)") == null);
    try t.expect(matchClockKeyword("nowhere()") == null);
    try t.expect(matchClockKeyword("") == null);
}

test "formatClock: date and timestamp from a fixed instant" {
    var buf: [19]u8 = undefined;
    const ts = try parseDateTime("2026-03-05 07:08:09");
    try std.testing.expectEqualStrings("2026-03-05", try formatClock(&buf, .date, ts));
    try std.testing.expectEqualStrings("2026-03-05 07:08:09", try formatClock(&buf, .timestamp, ts));
    // The last second of a day stays on that day: UTC, no rounding.
    const late = try parseDateTime("2026-12-31 23:59:59");
    try std.testing.expectEqualStrings("2026-12-31", try formatClock(&buf, .date, late));
    try std.testing.expectError(error.InvalidDate, formatClock(&buf, .date, 300_000_000_000_000));
}
