//! Which ORDER BY column a query named that does not exist, and the column it
//! probably meant. An error value cannot carry either, so the lookup that
//! fails notes them here and `engine.describeError` reads them back.
//! One note for the process: the callers that print it (CLI, MCP, playground)
//! run one query at a time. Not threadlocal, which crashes in the shared
//! library (see parallel_mmap.zig); nor a Mutex, whose Debug build has one.
//! That library's callers may run queries on several threads but never read
//! the note, so a thread that finds it `busy` leaves it alone.
const std = @import("std");
const ident_space = @import("parser.zig").ident_space;
const ident_comma = @import("parser.zig").ident_comma;

/// A longer name is left out of the message.
const max_name = 64;

var buf: [256]u8 = undefined;
var text: []const u8 = "";
var may_suggest: bool = true;
var busy: std.atomic.Value(bool) = .init(false);

/// Forget the last query. `suggest` is false when some column names may not
/// be shown (--deny-columns): then only the name the query used is.
pub fn reset(suggest: bool) void {
    if (busy.swap(true, .acquire)) return;
    defer busy.store(false, .release);
    text = "";
    may_suggest = suggest;
}

/// Note that ORDER BY's `name` was not found, and return the error for it.
/// `headers` are the lists of names it could have been.
pub fn orderBy(name: []const u8, headers: []const []const []const u8) error{OrderByColumnNotFound} {
    if (busy.swap(true, .acquire)) return error.OrderByColumnNotFound;
    defer busy.store(false, .release);
    text = "";
    if (name.len == 0 or name.len > max_name) return error.OrderByColumnNotFound;
    var best: ?[]const u8 = null;
    // One typo per three letters, and none in a name too short to tell.
    var limit: usize = if (!may_suggest or name.len < 3) 0 else @max(1, name.len / 3);
    for (headers) |header| for (header) |h| {
        if (limit == 0) break;
        if (h.len == 0 or h.len > max_name) continue;
        const d = distance(name, h);
        if (d > limit) continue;
        best = h;
        limit = d - @min(d, 1); // only a closer one replaces it
    };
    text = (if (best) |b|
        std.fmt.bufPrint(&buf, "ORDER BY column not found: \"{s}\". Did you mean \"{s}\"?", .{ name, b })
    else
        std.fmt.bufPrint(&buf, "ORDER BY column not found: \"{s}\"", .{name})) catch "";
    // A header is file content: no control characters reach the terminal.
    // The parser's stand-in for a space in a quoted name is one of them.
    for (buf[0..text.len]) |*c| {
        if (c.* == ident_space) c.* = ' ' else if (c.* == ident_comma) c.* = ',' else if (std.ascii.isControl(c.*)) c.* = '?';
    }
    return error.OrderByColumnNotFound;
}

/// The message for the last `orderBy`, or null when there is none.
pub fn message() ?[]const u8 {
    return if (text.len > 0) text else null;
}

/// Edits from `a` to `b`, any case: a letter added, dropped or changed, or
/// two neighbours swapped. Both at most `max_name` long.
fn distance(a: []const u8, b: []const u8) usize {
    var rows: [3][max_name + 1]usize = undefined;
    for (0..b.len + 1) |j| rows[0][j] = j;
    for (a, 1..) |ca, i| {
        const row = &rows[i % 3];
        const up = &rows[(i + 2) % 3];
        const up2 = &rows[(i + 1) % 3];
        row[0] = i;
        for (b, 1..) |cb, j| {
            const same = lower(ca) == lower(cb);
            row[j] = @min(up[j] + 1, row[j - 1] + 1, up[j - 1] + @intFromBool(!same));
            if (i > 1 and j > 1 and lower(ca) == lower(b[j - 2]) and lower(a[i - 2]) == lower(cb))
                row[j] = @min(row[j], up2[j - 2] + 1);
        }
    }
    return rows[a.len % 3][b.len];
}

fn lower(c: u8) u8 {
    return if (c == ident_space) ' ' else if (c == ident_comma) ',' else std.ascii.toLower(c);
}

test "distance: typos count one each, case none" {
    try std.testing.expectEqual(@as(usize, 2), distance("custumoer_id", "customer_id"));
    try std.testing.expectEqual(@as(usize, 1), distance("teir", "Tier"));
    try std.testing.expectEqual(@as(usize, 0), distance("AGE", "age"));
    try std.testing.expectEqual(@as(usize, 3), distance("abc", "xyz"));
}

test "orderBy: the closest name, and none when it is far, short or not to be shown" {
    const header = [_][]const u8{ "order_id", "customer_name", "customer_id", "a" };
    const cases = [_]struct { name: []const u8, want: []const u8, suggest: bool = true }{
        .{ .name = "custumoer_id", .want = "ORDER BY column not found: \"custumoer_id\". Did you mean \"customer_id\"?" },
        .{ .name = "zzz", .want = "ORDER BY column not found: \"zzz\"" },
        .{ .name = "b", .want = "ORDER BY column not found: \"b\"" },
        .{ .name = "custumoer_id", .want = "ORDER BY column not found: \"custumoer_id\"", .suggest = false },
        .{ .name = "x\x1b[31m", .want = "ORDER BY column not found: \"x?[31m\"" },
    };
    defer reset(true);
    for (cases) |c| {
        reset(c.suggest);
        try std.testing.expectEqual(error.OrderByColumnNotFound, orderBy(c.name, &.{&header}));
        try std.testing.expectEqualStrings(c.want, message().?);
    }
    reset(true);
    try std.testing.expect(message() == null);
    try std.testing.expectEqual(error.OrderByColumnNotFound, orderBy("n" ** (max_name + 1), &.{&header}));
    try std.testing.expect(message() == null);
}
