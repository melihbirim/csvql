//! sql_text.zig — reading quoted text out of a SQL expression.
//!
//! `'` opens and closes a literal, and `''` inside one stands for a single
//! quote. Everything that looks for the end of a literal, a comma between
//! arguments or a keyword between expressions goes through here, so that text
//! inside quotes is never taken for SQL (#279).
const std = @import("std");
const Allocator = std.mem.Allocator;

/// Index of the quote that closes a literal whose content starts at `from`.
/// A doubled quote inside the literal is an escaped quote, not the end.
pub fn closingQuote(s: []const u8, from: usize) ?usize {
    var i = from;
    while (i < s.len) : (i += 1) {
        if (s[i] != '\'') continue;
        if (i + 1 < s.len and s[i + 1] == '\'') {
            i += 1;
            continue;
        }
        return i;
    }
    return null;
}

/// True when `s` is exactly one quoted literal.
pub fn isQuoted(s: []const u8) bool {
    return s.len >= 2 and s[0] == '\'' and closingQuote(s, 1) == s.len - 1;
}

/// The text of a literal: no surrounding quotes, each doubled quote collapsed
/// to one. Borrows the query text unless a pair had to be collapsed.
pub const Literal = struct {
    text: []const u8,
    owned: bool = false,

    /// Null when `s` is not exactly one quoted literal.
    pub fn parse(allocator: Allocator, s: []const u8) Allocator.Error!?Literal {
        if (!isQuoted(s)) return null;
        const raw = s[1 .. s.len - 1];
        if (std.mem.indexOf(u8, raw, "''") == null) return .{ .text = raw };
        return .{ .text = try std.mem.replaceOwned(u8, allocator, raw, "''", "'"), .owned = true };
    }

    pub fn deinit(self: Literal, allocator: Allocator) void {
        if (self.owned) allocator.free(self.text);
    }
};

/// A call's arguments, trimmed, split at the commas outside quotes. A doubled
/// quote closes and reopens its literal, which leaves the state right.
pub const ArgIterator = struct {
    rest: ?[]const u8,

    pub fn init(args: []const u8) ArgIterator {
        return .{ .rest = args };
    }

    pub fn next(self: *ArgIterator) ?[]const u8 {
        const s = self.rest orelse return null;
        var in_quote = false;
        for (s, 0..) |c, i| {
            if (c == '\'') {
                in_quote = !in_quote;
            } else if (c == ',' and !in_quote) {
                self.rest = s[i + 1 ..];
                return std.mem.trim(u8, s[0..i], &std.ascii.whitespace);
            }
        }
        self.rest = null;
        return std.mem.trim(u8, s, &std.ascii.whitespace);
    }
};

/// Index of the first case-insensitive `needle` that starts outside quotes.
pub fn indexOfOutsideQuotes(s: []const u8, needle: []const u8) ?usize {
    var in_quote = false;
    var i: usize = 0;
    while (i + needle.len <= s.len) : (i += 1) {
        if (s[i] == '\'') {
            in_quote = !in_quote;
        } else if (!in_quote and std.ascii.eqlIgnoreCase(s[i..][0..needle.len], needle)) {
            return i;
        }
    }
    return null;
}

/// The three parts of `CASE WHEN <cond> THEN <a> ELSE <b> END`, trimmed.
pub const CaseParts = struct {
    cond: []const u8,
    then: []const u8,
    @"else": []const u8,

    /// Null when `expr` does not have that shape. One WHEN, no nesting.
    pub fn parse(expr: []const u8) ?CaseParts {
        const ws = &std.ascii.whitespace;
        const t = std.mem.trim(u8, expr, ws);
        if (t.len < 4 or !std.ascii.eqlIgnoreCase(t[0..4], "CASE")) return null;
        const after_case = std.mem.trim(u8, t[4..], ws);
        if (after_case.len < 5 or !std.ascii.eqlIgnoreCase(after_case[0..5], "WHEN ")) return null;
        const cond_and_rest = after_case[5..];
        const then_at = indexOfOutsideQuotes(cond_and_rest, " THEN ") orelse return null;
        const after_then = cond_and_rest[then_at + 6 ..];
        if (after_then.len < 4 or !std.ascii.eqlIgnoreCase(after_then[after_then.len - 3 ..], "END")) return null;
        const body = after_then[0 .. after_then.len - 3];
        const else_at = indexOfOutsideQuotes(body, " ELSE ");
        const then_end = else_at orelse body.len;
        if (else_at == null and !std.ascii.isWhitespace(body[body.len - 1])) return null;
        return .{
            .cond = std.mem.trim(u8, cond_and_rest[0..then_at], ws),
            .then = std.mem.trim(u8, body[0..then_end], ws),
            .@"else" = if (else_at) |at| std.mem.trim(u8, body[at + 6 ..], ws) else "NULL",
        };
    }
};

test "Literal: doubled quotes collapse, anything but one literal is null" {
    const a = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, want: ?[]const u8 }{
        .{ .sql = "'abc'", .want = "abc" },
        .{ .sql = "''", .want = "" },
        .{ .sql = "''''", .want = "'" },
        .{ .sql = "''''''", .want = "''" },
        .{ .sql = "'it''s'", .want = "it's" },
        .{ .sql = "'a''b,c'", .want = "a'b,c" },
        .{ .sql = "'''", .want = null },
        .{ .sql = "'a' 'b'", .want = null },
        .{ .sql = "'a', 'b'", .want = null },
        .{ .sql = "abc", .want = null },
        .{ .sql = "'", .want = null },
        .{ .sql = "", .want = null },
    };
    for (cases) |c| {
        const got = try Literal.parse(a, c.sql);
        defer if (got) |l| l.deinit(a);
        if (c.want) |w| {
            try std.testing.expectEqualStrings(w, got.?.text);
        } else try std.testing.expect(got == null);
    }
}

test "ArgIterator: commas inside quotes do not split" {
    var it = ArgIterator.init("a, 'x,y' ,'''',''',''', 3");
    for ([_][]const u8{ "a", "'x,y'", "''''", "''','''", "3" }) |want| {
        try std.testing.expectEqualStrings(want, it.next().?);
    }
    try std.testing.expect(it.next() == null);
}

test "CaseParts: keywords inside quotes are text" {
    const p = CaseParts.parse("case when s = 'x THEN y' then 'a ELSE b' else 'it''s ELSE' end").?;
    try std.testing.expectEqualStrings("s = 'x THEN y'", p.cond);
    try std.testing.expectEqualStrings("'a ELSE b'", p.then);
    try std.testing.expectEqualStrings("'it''s ELSE'", p.@"else");
    const no_else = CaseParts.parse("CASE WHEN a = 1 THEN 2 END").?;
    try std.testing.expectEqualStrings("2", no_else.then);
    try std.testing.expectEqualStrings("NULL", no_else.@"else");
    try std.testing.expect(CaseParts.parse("CASE WHEN a = 1 THEN weekEND") == null);
    try std.testing.expect(CaseParts.parse("case_id") == null);
}

/// Whether two expressions are the same but for letter case and spaces, which
/// count only inside quotes.
pub fn sameExpr(a: []const u8, b: []const u8) bool {
    var i: usize = 0;
    var j: usize = 0;
    var quote: ?u8 = null;
    while (true) {
        if (quote == null) {
            while (i < a.len and std.ascii.isWhitespace(a[i])) i += 1;
            while (j < b.len and std.ascii.isWhitespace(b[j])) j += 1;
        }
        if (i == a.len or j == b.len) return i == a.len and j == b.len;
        const c = a[i];
        if (quote) |q| {
            if (c != b[j]) return false;
            if (c == q) quote = null;
        } else {
            if (std.ascii.toLower(c) != std.ascii.toLower(b[j])) return false;
            if (c == '\'' or c == '"') quote = c;
        }
        i += 1;
        j += 1;
    }
}

test "sameExpr ignores case and spaces outside quotes only" {
    try std.testing.expect(sameExpr("UPPER( city )", "upper(City)"));
    try std.testing.expect(sameExpr("STRFTIME('%Y', d)", "strftime('%Y',D)"));
    try std.testing.expect(!sameExpr("STRFTIME('%Y', d)", "STRFTIME('%y', d)"));
    try std.testing.expect(!sameExpr("REPLACE(a, ' ', '')", "REPLACE(a, '', '')"));
    try std.testing.expect(!sameExpr("price*2", "price*20"));
}

/// A SELECT item's expression and its AS alias, if it has one. An AS inside
/// parentheses or a text literal is part of the expression.
pub fn splitAlias(expr: []const u8) struct { expr: []const u8, alias: ?[]const u8 } {
    var depth: usize = 0;
    var i: usize = 0;
    var last_as: ?usize = null;
    var last_top_space: ?usize = null;
    while (i < expr.len) {
        if (expr[i] == '\'') {
            i += 1;
            while (i < expr.len and expr[i] != '\'') : (i += 1) {}
            if (i < expr.len) i += 1;
            continue;
        }
        if (expr[i] == '(') {
            depth += 1;
            i += 1;
            continue;
        }
        if (expr[i] == ')') {
            if (depth > 0) depth -= 1;
            i += 1;
            continue;
        }
        // Check for " AS " (space-insensitive keyword) at nesting depth 0
        if (depth == 0 and i + 4 <= expr.len and
            std.ascii.eqlIgnoreCase(expr[i .. i + 4], " as "))
        {
            last_as = i;
        }
        if (depth == 0 and expr[i] == ' ') last_top_space = i;
        i += 1;
    }
    if (last_as) |idx| {
        const alias = std.mem.trim(u8, expr[idx + 4 ..], &std.ascii.whitespace);
        // Alias must be a single bare identifier — no spaces, no parens
        if (alias.len > 0 and
            std.mem.indexOfScalar(u8, alias, ' ') == null and
            std.mem.indexOfScalar(u8, alias, '(') == null)
        {
            return .{
                .expr = std.mem.trim(u8, expr[0..idx], &std.ascii.whitespace),
                .alias = alias,
            };
        }
    }
    // Implicit alias: "expr alias" with no AS keyword, e.g. "COUNT(*) c".
    if (last_top_space) |idx| {
        const head = std.mem.trim(u8, expr[0..idx], &std.ascii.whitespace);
        const tail = std.mem.trim(u8, expr[idx + 1 ..], &std.ascii.whitespace);
        // "price + qty" is arithmetic, not "price +" aliased as qty.
        const ends_in_op = head.len > 0 and std.mem.indexOfScalar(u8, "+-*/", head[head.len - 1]) != null;
        if (head.len > 0 and !ends_in_op and isBareIdent(tail) and !isImplicitAliasStopword(tail)) {
            return .{ .expr = head, .alias = tail };
        }
    }
    return .{ .expr = expr, .alias = null };
}

fn isBareIdent(tok: []const u8) bool {
    if (tok.len == 0) return false;
    if (!(std.ascii.isAlphabetic(tok[0]) or tok[0] == '_')) return false;
    for (tok[1..]) |c| {
        if (!(std.ascii.isAlphanumeric(c) or c == '_')) return false;
    }
    return true;
}

fn isImplicitAliasStopword(tok: []const u8) bool {
    for (implicit_alias_stopwords) |kw| {
        if (std.ascii.eqlIgnoreCase(tok, kw)) return true;
    }
    return false;
}

/// Reserved words that must never be mistaken for an implicit (no-AS) alias
/// trailing a SELECT expression, e.g. "CASE WHEN x THEN 1 ELSE 0 END" must
/// not be read as expr="...END" alias missing / expr="..." alias="END".
const implicit_alias_stopwords = [_][]const u8{
    "end",  "then", "else",     "when", "case", "from", "and",
    "or",   "not",  "is",       "null", "in",   "like", "asc",
    "desc", "as",   "distinct",
};
