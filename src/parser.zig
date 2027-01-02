const std = @import("std");
const simd = @import("simd.zig");
const scalar = @import("scalar.zig");
const datetime = @import("datetime.zig");
const arith = @import("arith.zig");
const sql_text = @import("sql_text.zig");
const Allocator = std.mem.Allocator;

/// Represents a comparison operator
pub const Operator = enum {
    equal,
    not_equal,
    greater,
    greater_equal,
    less,
    less_equal,
    like,
    ilike,
    between,
    is_null,
    is_not_null,

    pub fn fromString(s: []const u8) ?Operator {
        if (std.mem.eql(u8, s, "=")) return .equal;
        if (std.mem.eql(u8, s, "!=") or std.mem.eql(u8, s, "<>")) return .not_equal;
        if (std.mem.eql(u8, s, ">")) return .greater;
        if (std.mem.eql(u8, s, ">=")) return .greater_equal;
        if (std.mem.eql(u8, s, "<")) return .less;
        if (std.mem.eql(u8, s, "<=")) return .less_equal;
        if (std.ascii.eqlIgnoreCase(s, "LIKE")) return .like;
        if (std.ascii.eqlIgnoreCase(s, "ILIKE")) return .ilike;
        return null;
    }
};

/// Match text against a SQL LIKE pattern.
/// `%` matches any sequence of characters (including empty).
/// `_` matches exactly one character (one UTF-8 code point, so 'Z_rich'
/// matches "Zürich").
pub fn matchLike(text: []const u8, pattern: []const u8) bool {
    return matchLikeImpl(text, pattern, false);
}

/// Match text against a SQL ILIKE pattern (case-insensitive variant of LIKE).
/// `%` matches any sequence, `_` matches exactly one character.
pub fn matchILike(text: []const u8, pattern: []const u8) bool {
    return matchLikeImpl(text, pattern, true);
}

fn utf8Len(text: []const u8, t: usize) usize {
    const n = std.unicode.utf8ByteSequenceLength(text[t]) catch 1;
    return @min(n, text.len - t);
}

fn matchLikeImpl(text: []const u8, pattern: []const u8, fold_case: bool) bool {
    var t: usize = 0;
    var p: usize = 0;
    var star_p: usize = std.math.maxInt(usize); // sentinel: no wildcard seen yet
    var star_t: usize = 0;
    while (t < text.len) {
        if (p < pattern.len and pattern[p] == '_') {
            t += utf8Len(text, t);
            p += 1;
        } else if (p < pattern.len and (if (fold_case) std.ascii.toLower(pattern[p]) == std.ascii.toLower(text[t]) else pattern[p] == text[t])) {
            t += 1;
            p += 1;
        } else if (p < pattern.len and pattern[p] == '%') {
            star_p = p;
            star_t = t;
            p += 1;
        } else if (star_p != std.math.maxInt(usize)) {
            // Backtrack by one code point, never into the middle of one.
            star_t += 1;
            while (star_t < text.len and (text[star_t] & 0xC0) == 0x80) star_t += 1;
            t = star_t;
            p = star_p + 1;
        } else {
            return false;
        }
    }
    // Consume trailing %
    while (p < pattern.len and pattern[p] == '%') p += 1;
    return p == pattern.len;
}

/// Scalar function comparison in WHERE clause.
/// e.g. DATEDIFF('day', shipped_at, delivered_at) > 5
pub const ScalarWhereComparison = struct {
    /// Lowercase function name: "datediff", "dateadd", or "extract".
    /// Owned: allocated by the parser allocator, freed in deinit.
    func: []const u8,
    /// Unit string without quotes (e.g. "day") or EXTRACT part (e.g. "year").
    /// Owned: allocated by the parser allocator, freed in deinit.
    unit: []const u8,
    /// First column name (start_col for datediff, date_col for dateadd/extract), lowercase.
    /// Owned: allocated by the parser allocator, freed in deinit.
    col1_name: []const u8,
    /// Second column name (end_col for datediff). null for dateadd/extract.
    /// Owned when non-null: allocated by the parser allocator, freed in deinit.
    col2_name: ?[]const u8,
    /// Numeric amount for DATEADD; unused for datediff/extract
    amount: i32,
    operator: Operator,
    rhs_value: f64,

    pub fn deinit(self: ScalarWhereComparison, allocator: Allocator) void {
        allocator.free(self.func);
        allocator.free(self.unit);
        allocator.free(self.col1_name);
        if (self.col2_name) |c| allocator.free(c);
    }
};

/// Represents a WHERE clause expression
/// `price * qty > 100`, `price > qty * 5`: both sides are arithmetic over
/// columns and numbers, compared as numbers (#281). A side whose whole text is
/// a column name ("unit-price") reads that column instead.
pub const ArithComparison = struct {
    lhs: *arith.Expr,
    rhs: *arith.Expr,
    lhs_text: []const u8, // lowercase, owned
    rhs_text: []const u8, // lowercase, owned
    operator: Operator,

    pub fn deinit(self: ArithComparison, allocator: Allocator) void {
        self.lhs.deinit(allocator);
        self.rhs.deinit(allocator);
        allocator.free(self.lhs_text);
        allocator.free(self.rhs_text);
    }

    fn side(e: *const arith.Expr, text: []const u8, fields: []const []const u8, header: []const []const u8) ?f64 {
        for (header, 0..) |h, i| {
            if (std.mem.eql(u8, h, text)) {
                const v = std.mem.trim(u8, if (i < fields.len) fields[i] else "", &std.ascii.whitespace);
                return std.fmt.parseFloat(f64, v) catch null;
            }
        }
        return e.evalNamed(fields, header);
    }

    /// Null when a side is (an empty or non-numeric operand, x / 0).
    pub fn evalDirect(self: ArithComparison, fields: []const []const u8, header: []const []const u8) ?bool {
        const l = side(self.lhs, self.lhs_text, fields, header) orelse return null;
        const r = side(self.rhs, self.rhs_text, fields, header) orelse return null;
        return compareNums(self.operator, l, r);
    }

    pub fn evalRow(self: ArithComparison, row: std.StringHashMap([]const u8)) ?bool {
        const l = (if (row.get(self.lhs_text)) |v| simd.parseFloatFast(std.mem.trim(u8, v, &std.ascii.whitespace)) catch null else self.lhs.evalRow(row)) orelse return null;
        const r = (if (row.get(self.rhs_text)) |v| simd.parseFloatFast(std.mem.trim(u8, v, &std.ascii.whitespace)) catch null else self.rhs.evalRow(row)) orelse return null;
        return compareNums(self.operator, l, r);
    }

    /// ColumnNotFound unless every column either side reads exists.
    pub fn validate(self: ArithComparison, ctx: anytype) !void {
        if (!ctx.has(self.lhs_text) and self.lhs.missingName(ctx) != null) return error.ColumnNotFound;
        if (!ctx.has(self.rhs_text) and self.rhs.missingName(ctx) != null) return error.ColumnNotFound;
    }
};

/// `x > y`: two columns of the same row. bindColumns makes it from a
/// Comparison whose value names a column.
pub const ColumnComparison = struct {
    /// Lowercase names, for a row read by name (evalRow).
    left: []const u8,
    right: []const u8,
    /// Where they are in a row read by position (evalDirect).
    left_idx: usize,
    right_idx: usize,
    operator: Operator,
    /// Both columns are text (text_columns): compare bytes even where two
    /// values look like numbers.
    as_text: bool,

    /// `right_idx` of the literal NULL.
    pub const null_idx = std.math.maxInt(usize);

    pub fn evalDirect(self: ColumnComparison, fields: []const []const u8) ?bool {
        if (self.left_idx >= fields.len or self.right_idx >= fields.len) return null;
        return self.compare(fields[self.left_idx], fields[self.right_idx]);
    }

    pub fn evalRow(self: ColumnComparison, row: std.StringHashMap([]const u8)) ?bool {
        if (self.right_idx == null_idx) return null;
        return self.compare(row.get(self.left) orelse return null, row.get(self.right) orelse return null);
    }

    fn compare(self: ColumnComparison, l: []const u8, r: []const u8) ?bool {
        if (l.len == 0 or r.len == 0) return null;
        switch (self.operator) {
            .like => return matchLike(l, r),
            .ilike => return matchILike(l, r),
            else => {},
        }
        if (!self.as_text) number: {
            // Whole numbers as such: a double holds only 53 bits of an id.
            if (simd.parseIntFast(l)) |a| {
                if (simd.parseIntFast(r)) |b| return orderMatch(self.operator, std.math.order(a, b)) else |_| {}
            } else |_| {}
            const a = simd.parseFloatFast(l) catch break :number;
            const b = simd.parseFloatFast(r) catch break :number;
            return numMatch(self.operator, a, b);
        }
        return orderMatch(self.operator, std.mem.order(u8, l, r));
    }
};

/// A numeric comparison as DuckDB makes it: NaN equals NaN and is larger
/// than every number. Plain IEEE comparisons are false against NaN, which
/// dropped `nan` rows from `v > 100` and kept them out of `v = 'nan'`.
pub fn numMatch(op: Operator, a: f64, b: f64) bool {
    return orderMatch(op, if (std.math.isNan(a))
        (if (std.math.isNan(b)) .eq else .gt)
    else if (std.math.isNan(b)) .lt else std.math.order(a, b));
}

fn orderMatch(op: Operator, o: std.math.Order) bool {
    return switch (op) {
        .equal => o == .eq,
        .not_equal => o != .eq,
        .greater => o == .gt,
        .greater_equal => o != .lt,
        .less => o == .lt,
        .less_equal => o != .gt,
        else => unreachable,
    };
}

fn compareNums(op: Operator, l: f64, r: f64) bool {
    return switch (op) {
        .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => numMatch(op, l, r),
        else => false,
    };
}

/// Large. Code that runs for every row takes a pointer to it (`|*expr|`):
/// copying it took filters up to a fifth of their time.
pub const Expression = union(enum) {
    comparison: Comparison,
    scalar_comparison: ScalarWhereComparison,
    arith_comparison: ArithComparison,
    /// Never parsed: made by bindColumns, in its caller's arena.
    column_comparison: ColumnComparison,
    binary: *BinaryExpr,
    unary: *UnaryExpr,

    pub fn deinit(self: Expression, allocator: Allocator) void {
        switch (self) {
            .comparison => |c| c.deinit(allocator),
            .scalar_comparison => |sc| sc.deinit(allocator),
            .arith_comparison => |ac| ac.deinit(allocator),
            .column_comparison => {},
            .binary => |b| {
                b.left.deinit(allocator);
                b.right.deinit(allocator);
                allocator.destroy(b);
            },
            .unary => |u| {
                u.expr.deinit(allocator);
                allocator.destroy(u);
            },
        }
    }
};

/// How a value on the right of a comparison is written.
pub const ValueKind = enum {
    /// A number or a single-quoted text.
    literal,
    /// A bare word or a double-quoted one: the column of that name, else text.
    name,
    /// `UPPER(city)`: the column of that name, else an error.
    call,

    fn of(text: []const u8) ValueKind {
        if (text.len == 0 or text[0] == '\'') return .literal;
        if (text[0] == '"') return if (text.len > 2) .name else .literal;
        if (!(std.ascii.isAlphabetic(text[0]) or text[0] == '_' or text[0] >= 0x80)) return .literal;
        if (std.mem.indexOfScalar(u8, text, '(') != null) return .call;
        // nan, inf
        _ = std.fmt.parseFloat(f64, text) catch return .name;
        return .literal;
    }
};

/// Represents a comparison in WHERE clause
pub const Comparison = struct {
    column: []u8,
    operator: Operator,
    value: []u8,
    numeric_value: ?f64,
    /// Non-null when this is an IN (...) expression; holds the list of values to match.
    in_values: ?[][]u8 = null,
    /// true for NOT IN (...) — negates the in_values membership check.
    in_negate: bool = false,
    /// Optional hash-set mirror of in_values, for O(1) membership instead of
    /// in_values' O(n) linear scan. A pointer (not stored by value) so it's
    /// shared correctly across every copy of this Comparison regardless of
    /// how deep in an Expression tree it sits — see the ownership note on
    /// resolveInSubqueries in engine.zig for why that distinction matters
    /// here specifically. Built once, at subquery-resolution time, from a
    /// subquery's result (#124); never built for a literal IN (...) list,
    /// which is always short enough that the linear scan is already fine.
    in_values_set: ?*std.StringHashMap(void) = null,
    /// Non-null when this is IN (SELECT ...) / NOT IN (SELECT ...) — holds the
    /// raw inner query text (#124), not yet executed. The parser can't run it
    /// (no file I/O at parse time); the engine resolves this into in_values
    /// before evaluation, then clears this field. If a query is never
    /// executed (e.g. parse-only validation), this stays set and in_values
    /// stays null — evaluation must treat that as "not yet resolved", never
    /// as "matches nothing".
    in_subquery_sql: ?[]u8 = null,
    /// BETWEEN: upper bound string (value field holds lower bound)
    between_high: ?[]u8 = null,
    /// BETWEEN: upper bound as f64 (null if non-numeric)
    between_high_num: ?f64 = null,
    /// Non-null for "col % divisor op value" — candidate is taken mod this before comparing.
    mod_divisor: ?f64 = null,
    /// How `value`, `between_high` and each of `in_values` were written. One
    /// that may name a column is text until bindColumns has seen the header.
    value_kind: ValueKind = .literal,
    high_kind: ValueKind = .literal,
    /// Null when every value is a literal.
    in_kinds: ?[]ValueKind = null,

    fn hasNames(self: Comparison) bool {
        return self.value_kind != .literal or self.high_kind != .literal or self.in_kinds != null;
    }

    pub fn deinit(self: Comparison, allocator: Allocator) void {
        if (self.in_kinds) |k| allocator.free(k);
        allocator.free(self.column);
        allocator.free(self.value);
        if (self.in_values) |vals| {
            for (vals) |v| allocator.free(v);
            allocator.free(vals);
        }
        if (self.in_values_set) |set| {
            set.deinit();
            allocator.destroy(set);
        }
        if (self.in_subquery_sql) |sql| allocator.free(sql);
        if (self.between_high) |h| allocator.free(h);
    }
};

/// Binary expression (AND, OR)
pub const BinaryExpr = struct {
    op: enum { @"and", @"or" },
    left: Expression,
    right: Expression,
};

/// Unary expression (NOT)
pub const UnaryExpr = struct {
    expr: Expression,
};

/// Represents a parsed SQL query
pub const SortOrder = enum {
    asc,
    desc,
};

/// A single ORDER BY key (one column + direction)
pub const OrderByKey = struct {
    column: []u8,
    order: SortOrder,
    /// NULLS FIRST. DuckDB's default is NULLS LAST, for ASC and DESC alike.
    nulls_first: bool = false,

    pub fn deinit(self: *OrderByKey, allocator: Allocator) void {
        allocator.free(self.column);
    }
};

pub const OrderBy = struct {
    /// Primary sort key (first ORDER BY column)
    column: []u8,
    order: SortOrder,
    /// NULLS FIRST for the primary key (see OrderByKey.nulls_first).
    nulls_first: bool = false,
    /// Additional sort keys (second, third, … ORDER BY columns), empty when none
    secondary: []OrderByKey,

    pub fn deinit(self: *OrderBy, allocator: Allocator) void {
        allocator.free(self.column);
        for (self.secondary) |*k| k.deinit(allocator);
        allocator.free(self.secondary);
    }
};

/// Whether `operand` is `alias.column` (case-insensitive).
fn qualifiedBy(operand: []const u8, alias: []const u8) bool {
    return alias.len > 0 and operand.len > alias.len and operand[alias.len] == '.' and
        std.ascii.eqlIgnoreCase(operand[0..alias.len], alias);
}

/// Describes a JOIN between two CSV files
pub const JoinClause = struct {
    right_file: []u8,
    left_alias: []u8,
    right_alias: []u8,
    left_col: []u8,
    right_col: []u8,
    /// LEFT JOIN: a left row with no match is kept, right columns empty.
    left: bool = false,

    pub fn deinit(self: *JoinClause, allocator: Allocator) void {
        allocator.free(self.right_file);
        allocator.free(self.left_alias);
        allocator.free(self.right_alias);
        allocator.free(self.left_col);
        allocator.free(self.right_col);
    }
};

pub const Query = struct {
    columns: [][]u8,
    all_columns: bool,
    distinct: bool,
    file_path: []u8,
    where_expr: ?Expression,
    having_expr: ?Expression,
    group_by: [][]u8,
    limit: i32,
    offset: i32,
    order_by: ?OrderBy,
    /// All JOIN clauses in order (empty slice when there is no JOIN).
    joins: []JoinClause,
    /// The instant CURRENT_DATE, NOW() and CURRENT_TIMESTAMP resolve to, in
    /// Unix seconds (UTC). Fixed at parse time so every row sees the same value.
    now_ts: i64 = 0,
    /// The SQL text this query was parsed from (owned), for the
    /// --deny-columns check. Empty for simple mode, which has no SQL.
    sql: []const u8 = "",
    allocator: Allocator,

    pub fn deinit(self: *Query) void {
        if (self.sql.len > 0) self.allocator.free(self.sql);
        for (self.columns) |col| {
            self.allocator.free(col);
        }
        self.allocator.free(self.columns);
        self.allocator.free(self.file_path);

        if (self.where_expr) |expr| {
            expr.deinit(self.allocator);
        }

        if (self.having_expr) |expr| {
            expr.deinit(self.allocator);
        }

        for (self.group_by) |col| {
            self.allocator.free(col);
        }
        self.allocator.free(self.group_by);

        if (self.order_by) |*ob| {
            ob.deinit(self.allocator);
        }

        for (self.joins) |*j| {
            j.deinit(self.allocator);
        }
        self.allocator.free(self.joins);
    }
};

/// Describes the position of a JOIN keyword within the FROM clause string
const JoinKeyword = struct {
    /// Index in the source string where the JOIN keyword (or INNER JOIN) begins
    kw_start: usize,
    /// Index in the source string just after the JOIN keyword (points into right-file part)
    kw_end: usize,
    /// LEFT [OUTER] JOIN: keep left rows with no match.
    left: bool = false,
};

/// Returns true if `needle` appears case-insensitively in `s` at a position that is NOT
/// enclosed in single-quotes (so that filenames like '/tmp/left join.csv' are ignored).
fn containsKeywordOutsideQuotes(s: []const u8, needle: []const u8) bool {
    var i: usize = 0;
    while (i < s.len) {
        if (s[i] == '\'') {
            // Skip everything inside the quoted string.
            i += 1;
            while (i < s.len and s[i] != '\'') : (i += 1) {}
            if (i < s.len) i += 1; // skip closing quote
            continue;
        }
        if (i + needle.len <= s.len and std.ascii.eqlIgnoreCase(s[i..][0..needle.len], needle)) {
            return true;
        }
        i += 1;
    }
    return false;
}

fn isSubqueryIdentChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// True if the '(' at `paren_idx` in `s` is immediately preceded (ignoring
/// whitespace) by the standalone word "IN" — i.e. this opens the supported
/// `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` shape rather than some
/// other "(SELECT" occurrence (FROM subquery, scalar subquery in SELECT
/// list, HAVING, etc.). Checking for "IN" alone (not "NOT IN") is enough:
/// "NOT IN (" also ends in the word "IN" immediately before the paren.
fn isInSubqueryParen(s: []const u8, paren_idx: usize) bool {
    var i = paren_idx;
    while (i > 0 and std.ascii.isWhitespace(s[i - 1])) : (i -= 1) {}
    const word_end = i;
    var word_start = word_end;
    while (word_start > 0 and isSubqueryIdentChar(s[word_start - 1])) : (word_start -= 1) {}
    return std.ascii.eqlIgnoreCase(s[word_start..word_end], "IN");
}

/// True if `s` contains a "(SELECT" (outside quotes) that is NOT the
/// supported `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` shape (#124).
fn containsUnsupportedSubquery(s: []const u8) bool {
    const needle = "(SELECT";
    var i: usize = 0;
    while (i < s.len) {
        if (s[i] == '\'') {
            i += 1;
            while (i < s.len and s[i] != '\'') : (i += 1) {}
            if (i < s.len) i += 1;
            continue;
        }
        if (i + needle.len <= s.len and std.ascii.eqlIgnoreCase(s[i..][0..needle.len], needle)) {
            if (!isInSubqueryParen(s, i)) return true;
            i += needle.len;
            continue;
        }
        i += 1;
    }
    return false;
}

/// Returns the position of an INNER JOIN or bare JOIN keyword in `s`, or null if not found.
/// Requires the keyword to be preceded by whitespace (or start of string) and followed by a space
/// so that "join" inside a file name (e.g. 'data_join.csv') is not mistaken for the keyword.
fn detectJoinKeyword(s: []const u8) ?JoinKeyword {
    // Search for " JOIN " (with leading space) to avoid matching inside identifiers,
    // then fold a preceding INNER, LEFT or LEFT OUTER into the keyword span.
    var i: usize = 1;
    while (i + 5 <= s.len) : (i += 1) {
        if (std.ascii.isWhitespace(s[i - 1]) and
            std.ascii.eqlIgnoreCase(s[i .. i + 4], "JOIN") and
            std.ascii.isWhitespace(s[i + 4]))
        {
            var kw = JoinKeyword{ .kw_start = i, .kw_end = i + 4 };
            var w = prevWord(s, i);
            if (std.ascii.eqlIgnoreCase(w.word, "OUTER")) w = prevWord(s, w.start);
            if (std.ascii.eqlIgnoreCase(w.word, "LEFT")) {
                kw.kw_start = w.start;
                kw.left = true;
            } else if (std.ascii.eqlIgnoreCase(w.word, "INNER")) {
                kw.kw_start = w.start;
            }
            return kw;
        }
    }
    return null;
}

/// The word ending just before `end` (skipping whitespace), and where it starts.
fn prevWord(s: []const u8, end: usize) struct { word: []const u8, start: usize } {
    var e = end;
    while (e > 0 and std.ascii.isWhitespace(s[e - 1])) e -= 1;
    var b = e;
    while (b > 0 and std.ascii.isAlphabetic(s[b - 1])) b -= 1;
    return .{ .word = s[b..e], .start = b };
}

const FileAlias = struct { file: []u8, alias: []u8 };

fn isAliasIdentChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}
fn isAliasIdentStartChar(c: u8) bool {
    return std.ascii.isAlphabetic(c) or c == '_';
}

/// Rewrite every "alias.column" reference in `text` to the bare "column"
/// (#121), e.g. "FROM 'f.csv' AS t WHERE t.dept = 'Eng'" needs "t.dept"
/// resolved as "dept". Single alias, no ambiguity tracking needed since a
/// non-JOIN query only ever has the one table.
fn stripSingleAlias(allocator: Allocator, text: []const u8, alias: []const u8) ![]const u8 {
    if (alias.len == 0) return text;
    var out = std.ArrayListUnmanaged(u8){};
    errdefer out.deinit(allocator);
    var i: usize = 0;
    outer: while (i < text.len) {
        const at_boundary = i == 0 or !isAliasIdentChar(text[i - 1]);
        if (at_boundary and i + alias.len < text.len and
            std.ascii.eqlIgnoreCase(text[i .. i + alias.len], alias) and
            text[i + alias.len] == '.' and
            i + alias.len + 1 < text.len and
            isAliasIdentStartChar(text[i + alias.len + 1]))
        {
            i += alias.len + 1; // skip "alias."
            continue :outer;
        }
        try out.append(allocator, text[i]);
        i += 1;
    }
    return out.toOwnedSlice(allocator);
}

/// Strip a leading "AS " (case-insensitive) from an alias candidate, e.g.
/// "AS t" -> "t". No-op when there's no AS keyword (bare "t" is already
/// valid, matching JOIN's existing alias syntax).
fn stripAsKeyword(s: []const u8) []const u8 {
    if (s.len > 3 and std.ascii.eqlIgnoreCase(s[0..3], "AS ")) {
        return std.mem.trim(u8, s[3..], &std.ascii.whitespace);
    }
    return s;
}

/// An alias is one identifier or nothing. Anything else after the file is a
/// misspelled keyword (`WHRE city = 'x'`), which used to be swallowed as the
/// alias and silently return every row.
fn checkAlias(alias: []const u8) !void {
    if (alias.len == 0) return;
    if (!(std.ascii.isAlphabetic(alias[0]) or alias[0] == '_')) return error.UnexpectedTextAfterTable;
    for (alias) |c| if (!(std.ascii.isAlphanumeric(c) or c == '_')) return error.UnexpectedTextAfterTable;
}

/// Extract a file path and optional alias from a string like:
///   'path/to/file.csv' alias
///   'path/to/file.csv' AS alias
///   'path/to/file.csv'
///   path/to/file.csv alias
///   path/to/file.csv
/// The alias is lowercased for case-insensitive matching later.
fn extractFileAndAlias(allocator: Allocator, input: []const u8) !FileAlias {
    const s = std.mem.trim(u8, input, &std.ascii.whitespace);
    if (s.len == 0) return error.InvalidQuery;

    if (s[0] == '\'') {
        // Quoted path: find closing single-quote
        const end_q = std.mem.indexOfScalar(u8, s[1..], '\'') orelse return error.InvalidQuery;
        const file_raw = s[1 .. end_q + 1]; // inside the quotes
        const after = stripAsKeyword(std.mem.trim(u8, s[end_q + 2 ..], &std.ascii.whitespace));
        try checkAlias(after);
        const alias_buf = try std.ascii.allocLowerString(allocator, after);
        return FileAlias{
            .file = try allocator.dupe(u8, file_raw),
            .alias = alias_buf,
        };
    } else {
        // Unquoted path: split on first whitespace
        if (std.mem.indexOfAny(u8, s, &std.ascii.whitespace)) |sp| {
            const file_raw = s[0..sp];
            const after = stripAsKeyword(std.mem.trim(u8, s[sp + 1 ..], &std.ascii.whitespace));
            try checkAlias(after);
            const alias_buf = try std.ascii.allocLowerString(allocator, after);
            return FileAlias{
                .file = try allocator.dupe(u8, file_raw),
                .alias = alias_buf,
            };
        } else {
            return FileAlias{
                .file = try allocator.dupe(u8, s),
                .alias = try allocator.dupe(u8, ""),
            };
        }
    }
}

/// Find the index of the table-level FROM keyword, starting the scan at `from`.
/// Skips any FROM tokens that appear inside parentheses, so that
/// EXTRACT(year FROM col) does not confuse the parser.
/// Returns the byte offset of the 'F' in the matching FROM, or null.
fn findTableFromIdx(s: []const u8, from: usize) ?usize {
    var depth: usize = 0;
    var in_quote = false;
    var i: usize = from;
    while (i < s.len) {
        const c = s[i];
        if (in_quote) {
            if (c == '\'') in_quote = false;
            i += 1;
            continue;
        }
        switch (c) {
            '\'' => {
                in_quote = true;
                i += 1;
            },
            '(' => {
                depth += 1;
                i += 1;
            },
            ')' => {
                if (depth > 0) depth -= 1;
                i += 1;
            },
            else => {
                if (depth == 0 and
                    i + 4 <= s.len and
                    std.ascii.eqlIgnoreCase(s[i .. i + 4], "FROM") and
                    (i == 0 or std.ascii.isWhitespace(s[i - 1])) and
                    (i + 4 >= s.len or std.ascii.isWhitespace(s[i + 4])))
                {
                    return i;
                }
                i += 1;
            },
        }
    }
    return null;
}

/// Split a comma-separated list while respecting nested parentheses and single-quoted strings.
/// Commas inside `(...)` or `'...'` are treated as part of the current token, not separators.
/// Returns an ArrayList of trimmed, allocator-owned strings; caller frees each item + the list.
fn splitCommaTerms(allocator: Allocator, input: []const u8) !std.ArrayList([]u8) {
    var items = std.ArrayList([]u8){};
    errdefer {
        for (items.items) |s| allocator.free(s);
        items.deinit(allocator);
    }
    var depth: usize = 0;
    var in_quote = false;
    var start: usize = 0;
    for (input, 0..) |c, i| {
        if (in_quote) {
            if (c == '\'') in_quote = false;
            continue;
        }
        switch (c) {
            '\'' => in_quote = true,
            '(' => depth += 1,
            ')' => if (depth > 0) {
                depth -= 1;
            },
            ',' => if (depth == 0) {
                const term = std.mem.trim(u8, input[start..i], &std.ascii.whitespace);
                if (term.len > 0) try items.append(allocator, try allocator.dupe(u8, term));
                start = i + 1;
            },
            else => {},
        }
    }
    // Last / only term
    const last = std.mem.trim(u8, input[start..], &std.ascii.whitespace);
    if (last.len > 0) try items.append(allocator, try allocator.dupe(u8, last));
    return items;
}

/// Replace CURRENT_DATE, CURRENT_TIMESTAMP and NOW() outside quotes with
/// quoted literals for the instant `now_ts`, so WHERE, HAVING and the other
/// clauses see an ordinary string value. Returns `text` itself when it holds
/// none. The result is allocated from `allocator` (a scratch arena).
fn resolveClockKeywords(allocator: Allocator, text: []const u8, now_ts: i64) ![]const u8 {
    var out = std.ArrayListUnmanaged(u8){};
    var copied: usize = 0;
    var i: usize = 0;
    while (i < text.len) {
        const c = text[i];
        if (c == '\'' or c == '"' or c == '`' or c == '[') {
            const close: u8 = if (c == '[') ']' else c;
            i += 1;
            while (i < text.len and text[i] != close) : (i += 1) {}
            if (i < text.len) i += 1;
            continue;
        }
        const starts_word = (c == '_' or std.ascii.isAlphabetic(c)) and
            (i == 0 or !(isAliasIdentChar(text[i - 1]) or text[i - 1] == '.'));
        if (starts_word) {
            if (datetime.matchClockKeyword(text[i..])) |m| {
                const end = i + m.len;
                if (end == text.len or !(isAliasIdentChar(text[end]) or text[end] == '.')) {
                    var buf: [19]u8 = undefined;
                    const lit = try datetime.formatClock(&buf, m.kind, now_ts);
                    try out.appendSlice(allocator, text[copied..i]);
                    try out.append(allocator, '\'');
                    try out.appendSlice(allocator, lit);
                    try out.append(allocator, '\'');
                    copied = end;
                    i = end;
                    continue;
                }
            }
        }
        i += 1;
    }
    if (copied == 0) return text;
    try out.appendSlice(allocator, text[copied..]);
    return try out.toOwnedSlice(allocator);
}

/// resolveClockKeywords on the text after the table FROM only. The SELECT
/// list keeps the keywords: scalar.zig resolves them there and the output
/// column keeps the name the caller wrote. Runs on the raw query, before
/// quoted identifiers lose their quotes, so "current_date" stays a column
/// reference (#256). Returns `text` itself when nothing changed.
fn resolveClockKeywordsAfterFrom(allocator: Allocator, text: []const u8, now_ts: i64) ![]const u8 {
    const select_idx = std.ascii.indexOfIgnoreCase(text, "SELECT") orelse return text;
    const from_idx = findTableFromIdx(text, select_idx + 6) orelse return text;
    const tail_in = text[from_idx + 4 ..];
    const tail = try resolveClockKeywords(allocator, tail_in, now_ts);
    if (tail.ptr == tail_in.ptr) return text;
    defer allocator.free(tail);
    return std.mem.concat(allocator, u8, &.{ text[0 .. from_idx + 4], tail });
}

/// Parse a SQL query string. CURRENT_DATE, NOW() and CURRENT_TIMESTAMP
/// resolve to the current time (or `CSVQL_NOW`), read once here.
/// True when `sql` starts with a statement that would write or change state.
/// csvql has none of them; callers say so plainly instead of FileNotFound for
/// INSERT or SubqueriesNotSupported for COPY (#282).
pub fn isWriteStatement(sql: []const u8) bool {
    const t = sql_text.fromFirstWord(sql);
    const end = std.mem.indexOfAny(u8, t, &std.ascii.whitespace) orelse t.len;
    const writes = [_][]const u8{ "insert", "update", "delete", "drop", "create", "alter", "truncate", "copy", "attach", "detach", "merge", "replace", "upsert", "grant", "revoke", "vacuum", "pragma", "install", "load", "export", "import", "set" };
    for (writes) |w| if (std.ascii.eqlIgnoreCase(t[0..end], w)) return true;
    return false;
}

/// A space inside a quoted identifier ("First Name", `First Name`,
/// [First Name]) becomes this byte, so the name stays one token through every
/// clause. Header names get the same mapping (normalizeHeaderName) and output
/// headers turn it back into a space (#280).
pub const ident_space: u8 = 0x1F;

/// The same for a comma ("City, State"), which would split the list the name
/// is in.
pub const ident_comma: u8 = 0x1E;

/// A byte of a column name as the parsed SQL has it.
fn identByte(c: u8) u8 {
    return switch (c) {
        ' ' => ident_space,
        ',' => ident_comma,
        else => c,
    };
}

/// `name`, in place, as the parser writes a quoted identifier.
pub fn hideIdentBytes(name: []u8) void {
    for (name) |*c| c.* = identByte(c.*);
}

/// Whether a FROM names standard input.
pub fn isStdin(path: []const u8) bool {
    return std.mem.eql(u8, path, "-") or std.mem.eql(u8, path, "stdin");
}

/// Lowercase a header name into `dst` (same length) with spaces and
/// commas mapped as identByte does, so it matches a quoted identifier from the query.
pub fn normalizeHeaderName(dst: []u8, src: []const u8) void {
    for (src, 0..) |c, i| dst[i] = std.ascii.toLower(identByte(c));
}

/// Rewrite quoted identifiers to bare names, with identByte for spaces and commas.
/// Backticks and brackets are always identifiers. A double-quoted string is
/// one only where it cannot be a value: not after a comparison operator,
/// LIKE, ILIKE, THEN or ELSE, not inside an IN (...) list, and only when it
/// looks like a name (no leading or trailing space or comma).
fn rewriteQuotedIdentifiers(allocator: Allocator, input: []const u8) ![]u8 {
    var out = std.ArrayList(u8){};
    errdefer out.deinit(allocator);
    var in_list = false;
    var i: usize = 0;
    while (i < input.len) {
        const c = input[i];
        if (c == '\'') {
            // Copy a string literal through its closing quote ('' is an escaped quote).
            var j = i + 1;
            while (j < input.len) : (j += 1) {
                if (input[j] == '\'') {
                    if (j + 1 < input.len and input[j + 1] == '\'') {
                        j += 1;
                        continue;
                    }
                    break;
                }
            }
            const end = @min(j + 1, input.len);
            try out.appendSlice(allocator, input[i..end]);
            i = end;
            continue;
        }
        if (c == '(') {
            in_list = endsWithWord(out.items, "in") and !startsWithWord(input[i + 1 ..], "select");
        } else if (c == ')') {
            in_list = false;
        }
        const close: u8 = switch (c) {
            '`' => '`',
            '[' => ']',
            '"' => '"',
            else => 0,
        };
        if (close != 0) {
            if (std.mem.indexOfScalarPos(u8, input, i + 1, close)) |end| {
                const name = input[i + 1 .. end];
                const is_ident = c != '"' or (!in_list and !inValuePosition(out.items) and looksLikeName(name));
                if (is_ident) {
                    for (name) |ch| try out.append(allocator, identByte(ch));
                } else {
                    try out.appendSlice(allocator, input[i .. end + 1]);
                }
                i = end + 1;
                continue;
            }
        }
        try out.append(allocator, c);
        i += 1;
    }
    return out.toOwnedSlice(allocator);
}

fn looksLikeName(name: []const u8) bool {
    if (name.len == 0) return false;
    for ([_]u8{ name[0], name[name.len - 1] }) |ch| if (ch == ' ' or ch == ',') return false;
    for (name) |ch| if (!(std.ascii.isAlphanumeric(ch) or ch == ' ' or ch == '_' or ch == '-' or ch == '.' or ch == ',')) return false;
    return true;
}

fn inValuePosition(before: []const u8) bool {
    const t = std.mem.trimRight(u8, before, &std.ascii.whitespace);
    if (t.len == 0) return false;
    if (std.mem.indexOfScalar(u8, "=<>!", t[t.len - 1]) != null) return true;
    for ([_][]const u8{ "like", "ilike", "then", "else" }) |w| if (endsWithWord(t, w)) return true;
    return false;
}

fn endsWithWord(text: []const u8, word: []const u8) bool {
    const t = std.mem.trimRight(u8, text, &std.ascii.whitespace);
    if (t.len < word.len or !std.ascii.eqlIgnoreCase(t[t.len - word.len ..], word)) return false;
    return t.len == word.len or !(std.ascii.isAlphanumeric(t[t.len - word.len - 1]) or t[t.len - word.len - 1] == '_');
}

fn startsWithWord(text: []const u8, word: []const u8) bool {
    const t = std.mem.trimLeft(u8, text, &std.ascii.whitespace);
    return t.len >= word.len and std.ascii.eqlIgnoreCase(t[0..word.len], word);
}

pub fn parse(allocator: Allocator, input: []const u8) !Query {
    return parseAt(allocator, input, try datetime.queryInstant());
}

/// `parse` with the instant for CURRENT_DATE, NOW() and CURRENT_TIMESTAMP
/// given as Unix seconds (UTC) instead of read from the clock.
pub fn parseAt(allocator: Allocator, raw_input: []const u8, now_ts: i64) !Query {
    const line = try sql_text.oneLine(allocator, raw_input);
    defer if (line.ptr != raw_input.ptr) allocator.free(line);
    const clocked = try resolveClockKeywordsAfterFrom(allocator, line, now_ts);
    defer if (clocked.ptr != line.ptr) allocator.free(clocked);
    const input = try rewriteQuotedIdentifiers(allocator, clocked);
    var input_owned = true;
    defer if (input_owned) allocator.free(input);
    // Every slice field starts as a valid empty slice (safe to free as a
    // no-op) rather than `undefined`, so the single errdefer below can call
    // query.deinit() from here on regardless of which fields have actually
    // been populated yet when a later parse step fails (#174) — every field
    // this function assigns to on its way to a real value is otherwise
    // leaked on any error after that assignment.
    var query = Query{
        .columns = &.{},
        .all_columns = false,
        .distinct = false,
        .file_path = &.{},
        .where_expr = null,
        .having_expr = null,
        .group_by = &.{},
        .limit = -1,
        .offset = 0,
        .order_by = null,
        .joins = &.{},
        .now_ts = now_ts,
        .allocator = allocator,
    };
    errdefer query.deinit();
    query.sql = input; // the rewritten text is what the --deny-columns check reads
    input_owned = false;

    // This is a simplified parser - full implementation would use proper regex or parser combinator
    // For now, we'll do basic string parsing

    // Scratch space for single-table alias dealiasing (#121) — transient
    // buffers only (rewritten column/clause text), never stored on Query, so
    // a throwaway arena is simpler and safer than tracking individual frees
    // across every early-return path in this function.
    var alias_scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer alias_scratch.deinit();

    var trimmed = std.mem.trim(u8, input, &std.ascii.whitespace);
    // A statement terminator is not part of the query: "WHERE id = 1;" used to
    // compare against the value "1;" and silently match nothing.
    while (trimmed.len > 0 and trimmed[trimmed.len - 1] == ';')
        trimmed = std.mem.trimRight(u8, trimmed[0 .. trimmed.len - 1], &std.ascii.whitespace);
    if (isWriteStatement(trimmed)) return error.ReadOnly;

    // Set operators (UNION/INTERSECT/EXCEPT) and most subqueries aren't
    // supported. Erroring clearly here is far better than silently
    // misparsing into wrong results (#124, #127) — e.g. a bare "INTERSECT"
    // would otherwise just become garbage trailing text on whatever clause
    // precedes it, and "(SELECT ...)" inside HAVING/SELECT/FROM would
    // silently fail column lookup or match nothing instead of raising an
    // error. The one shape that IS supported, `col IN (SELECT ...)` / `col
    // NOT IN (SELECT ...)`, is non-correlated and single-column only — see
    // containsUnsupportedSubquery below and CORRECTNESS.md.
    inline for ([_][]const u8{ " UNION ", " INTERSECT ", " EXCEPT " }) |kw| {
        if (containsKeywordOutsideQuotes(trimmed, kw)) return error.UnsupportedSetOperation;
    }
    if (containsUnsupportedSubquery(trimmed)) return error.SubqueriesNotSupported;

    // Extract SELECT clause
    const select_idx = std.ascii.indexOfIgnoreCase(trimmed, "SELECT") orelse return error.InvalidQuery;
    // Use paren-aware search so EXTRACT(year FROM col) doesn't match as the table FROM.
    const from_idx = findTableFromIdx(trimmed, select_idx + 6) orelse return error.InvalidQuery;

    var columns_part = std.mem.trim(u8, trimmed[select_idx + 6 .. from_idx], &std.ascii.whitespace);

    // Detect DISTINCT keyword after SELECT
    if (columns_part.len >= 8 and std.ascii.eqlIgnoreCase(columns_part[0..8], "DISTINCT")) {
        const after = columns_part[8..];
        // Must be followed by whitespace or end of string
        if (after.len == 0 or std.ascii.isWhitespace(after[0])) {
            query.distinct = true;
            columns_part = std.mem.trim(u8, after, &std.ascii.whitespace);
        }
    }

    // Check for SELECT *
    if (std.mem.eql(u8, columns_part, "*")) {
        query.all_columns = true;
        // FIXED: Always allocate empty slice instead of using static slice
        query.columns = try allocator.alloc([]u8, 0);
    } else {
        // Parse column list — use paren/quote-aware splitter so STRFTIME('%Y-%m', col)
        // is kept as a single token instead of splitting on the inner comma.
        var col_list = try splitCommaTerms(allocator, columns_part);
        defer col_list.deinit(allocator);
        query.columns = try col_list.toOwnedSlice(allocator);
    }
    // query.columns is now covered by the top-level `errdefer query.deinit()`.

    // Extract file path (and optional JOIN clauses) from FROM clause.
    // Supports chained JOINs:  FROM a JOIN b ON ... JOIN c ON ... WHERE ...
    // Clock keywords in this part were already replaced by literals in parseAt.
    const from_rest = trimmed[from_idx + 4 ..];
    var rest: []const u8 = undefined;

    // Reject unsupported JOIN types before they silently fall through to single-file mode.
    // Use the quote-aware scanner so that filenames like '/tmp/left join.csv' are not flagged.
    inline for ([_][]const u8{ "RIGHT JOIN", "RIGHT OUTER JOIN", "FULL JOIN", "FULL OUTER JOIN", "CROSS JOIN" }) |kw| {
        if (containsKeywordOutsideQuotes(from_rest, kw)) {
            return error.UnsupportedJoinType;
        }
    }

    // Collect all JOIN clauses into a temporary list.
    var joins_list = std.ArrayList(JoinClause){};
    // On error, free any already-collected JoinClause items.
    errdefer {
        for (joins_list.items) |*jc| jc.deinit(allocator);
        joins_list.deinit(allocator);
    }

    if (detectJoinKeyword(from_rest)) |first_jk| {
        // ---- There is at least one JOIN ----
        // Left file + optional alias is everything before the first JOIN keyword.
        const first_left_raw = std.mem.trim(u8, from_rest[0..first_jk.kw_start], &std.ascii.whitespace);
        const first_left_info = try extractFileAndAlias(allocator, first_left_raw);
        // first_left_info.file transfers to query.file_path immediately below —
        // covered by the top-level errdefer query.deinit() from here on. Only
        // .alias (not yet owned by query; becomes current_left_alias) needs
        // its own cleanup until a JoinClause takes ownership of it.
        errdefer allocator.free(first_left_info.alias);
        query.file_path = first_left_info.file;

        // Walk the remaining string, collecting one JoinClause per JOIN keyword.
        // `cursor` always points into `from_rest` just after the last consumed JOIN keyword.
        var cursor = std.mem.trimLeft(u8, from_rest[first_jk.kw_end..], &std.ascii.whitespace);
        // left_alias for the *current* join step starts as the alias of the base left file.
        var current_left_alias = first_left_info.alias;
        var current_is_left = first_jk.left;
        // We'll re-assign current_left_alias at each iteration; ownership of the original
        // string is transferred into the JoinClause we pushed in the *previous* iteration
        // (or remains as first_left_info.alias for the very first clause), so no extra free.

        while (true) {
            // cursor = "right_file [alias] ON left.col = right.col [JOIN ...] [WHERE ...]"

            // Find ON keyword for this join step.
            const on_pos = std.ascii.indexOfIgnoreCase(cursor, " ON ") orelse return error.InvalidJoinSyntax;
            const right_raw = std.mem.trim(u8, cursor[0..on_pos], &std.ascii.whitespace);
            const after_on = cursor[on_pos + 4 ..]; // skip " ON "

            // Find end of ON condition: stop at the next JOIN keyword OR at WHERE/GROUP/ORDER/LIMIT/OFFSET.
            // We must stop at the *next* JOIN keyword before any clause keyword so that chained
            // joins are parsed left–to–right rather than lumping everything into one condition.
            const next_join_kw = detectJoinKeyword(after_on);
            const on_where = std.ascii.indexOfIgnoreCase(after_on, "WHERE");
            const on_group = std.ascii.indexOfIgnoreCase(after_on, "GROUP BY");
            const on_order = std.ascii.indexOfIgnoreCase(after_on, "ORDER BY");
            const on_limit = std.ascii.indexOfIgnoreCase(after_on, "LIMIT");
            const on_offset = std.ascii.indexOfIgnoreCase(after_on, "OFFSET");
            var on_end = after_on.len;
            if (next_join_kw) |njk| on_end = @min(on_end, njk.kw_start);
            if (on_where) |i| on_end = @min(on_end, i);
            if (on_group) |i| on_end = @min(on_end, i);
            if (on_order) |i| on_end = @min(on_end, i);
            if (on_limit) |i| on_end = @min(on_end, i);
            if (on_offset) |i| on_end = @min(on_end, i);

            const on_cond = stripParens(std.mem.trim(u8, after_on[0..on_end], &std.ascii.whitespace));

            // Parse right file + alias.
            const right_info = try extractFileAndAlias(allocator, right_raw);
            errdefer {
                allocator.free(right_info.file);
                allocator.free(right_info.alias);
            }

            // Parse ON condition: "left_alias.col = right_alias.col"
            const eq_pos = blk: {
                var si: usize = 0;
                while (si < on_cond.len) : (si += 1) {
                    if (on_cond[si] == '=' and
                        (si == 0 or (on_cond[si - 1] != '<' and on_cond[si - 1] != '>' and on_cond[si - 1] != '!')))
                    {
                        break :blk si;
                    }
                }
                return error.InvalidJoinSyntax;
            };
            var on_left_expr = std.mem.trim(u8, on_cond[0..eq_pos], &std.ascii.whitespace);
            var on_right_expr = std.mem.trim(u8, on_cond[eq_pos + 1 ..], &std.ascii.whitespace);
            // "ON b.id = a.id" names the joined table first; equality is
            // symmetric, so put its operand on the right.
            if (qualifiedBy(on_left_expr, right_info.alias) and !qualifiedBy(on_right_expr, right_info.alias)) {
                std.mem.swap([]const u8, &on_left_expr, &on_right_expr);
            }

            // Preserve the full ON operand (including alias prefix if present).
            // e.g. "a.dept_id" stays "a.dept_id", not stripped to "dept_id".
            // The engine resolves qualified names against alias-range-precise maps.
            const ljc = try std.ascii.allocLowerString(allocator, on_left_expr);
            const rjc = try std.ascii.allocLowerString(allocator, on_right_expr);

            try joins_list.append(allocator, JoinClause{
                .right_file = right_info.file,
                .left_alias = current_left_alias,
                .right_alias = right_info.alias,
                .left_col = ljc,
                .right_col = rjc,
                .left = current_is_left,
            });

            // The right alias of this step becomes the left alias of the *next* step
            // so that the ON condition in the next join can reference columns from the
            // accumulated result.  We hand off ownership of right_info.alias into the
            // JoinClause we just appended; we need a fresh copy for the next iteration.
            if (next_join_kw) |njk| {
                // Alias ownership already transferred above.  Derive new current_left_alias
                // from right_info.alias (already stored in the clause, so dupe it).
                current_left_alias = try allocator.dupe(u8, right_info.alias);
                current_is_left = njk.left;
                cursor = std.mem.trimLeft(u8, after_on[njk.kw_end..], &std.ascii.whitespace);
            } else {
                // current_left_alias was transferred into the JoinClause; we're done.
                rest = after_on[on_end..];
                break;
            }
        }

        query.joins = try joins_list.toOwnedSlice(allocator);
    } else {
        // No JOIN: single-file query — extract file path from between FROM and first clause keyword
        const where_idx_pre = findClauseKeyword(from_rest, "WHERE");
        const group_by_idx_pre = findClauseKeyword(from_rest, "GROUP BY");
        const order_by_idx_pre = findClauseKeyword(from_rest, "ORDER BY");
        const limit_idx_pre = findClauseKeyword(from_rest, "LIMIT");
        const offset_idx_pre = findClauseKeyword(from_rest, "OFFSET");

        var fend = from_rest.len;
        if (where_idx_pre) |i| fend = @min(fend, i);
        if (group_by_idx_pre) |i| fend = @min(fend, i);
        if (order_by_idx_pre) |i| fend = @min(fend, i);
        if (limit_idx_pre) |i| fend = @min(fend, i);
        if (offset_idx_pre) |i| fend = @min(fend, i);

        const fp_raw = std.mem.trim(u8, from_rest[0..fend], &std.ascii.whitespace);
        const file_alias = try extractFileAndAlias(allocator, fp_raw);
        defer allocator.free(file_alias.alias);
        query.file_path = try allocator.dupe(u8, trimQuotes(file_alias.file));
        allocator.free(file_alias.file);
        query.joins = try allocator.alloc(JoinClause, 0);

        if (file_alias.alias.len > 0) {
            // Dealias "alias.col" -> "col" in SELECT columns (already parsed above).
            for (query.columns) |*col| {
                const all = col.len == file_alias.alias.len + 2 and std.ascii.startsWithIgnoreCase(col.*, file_alias.alias) and std.mem.endsWith(u8, col.*, ".*");
                const dealiased = if (all) "*" else try stripSingleAlias(alias_scratch.allocator(), col.*, file_alias.alias);
                if (dealiased.ptr != col.*.ptr) {
                    const owned = try allocator.dupe(u8, dealiased);
                    allocator.free(col.*);
                    col.* = owned;
                }
            }
            // Dealias the remainder (WHERE/GROUP BY/HAVING/ORDER BY raw text)
            // before those clauses are parsed below. Lives in alias_scratch,
            // which outlives the rest of this function.
            rest = try stripSingleAlias(alias_scratch.allocator(), from_rest, file_alias.alias);
            // SELECT t.* is SELECT *.
            if (query.columns.len == 1 and std.mem.eql(u8, query.columns[0], "*")) {
                const none = try allocator.alloc([]u8, 0);
                allocator.free(query.columns[0]);
                allocator.free(query.columns);
                query.columns = none;
                query.all_columns = true;
            }
        } else {
            rest = from_rest;
        }
    }

    // Parse the clause keywords (WHERE / GROUP BY / ORDER BY / LIMIT / OFFSET) from `rest`
    const where_idx = findClauseKeyword(rest, "WHERE");
    const group_by_idx = findClauseKeyword(rest, "GROUP BY");
    const having_idx = findClauseKeyword(rest, "HAVING");
    const order_by_idx = findClauseKeyword(rest, "ORDER BY");
    const limit_idx = findClauseKeyword(rest, "LIMIT");
    const offset_idx = findClauseKeyword(rest, "OFFSET");

    // Parse WHERE clause if present
    if (where_idx) |idx| {
        var where_part = rest[idx + 5 ..];
        var where_end = where_part.len;
        if (group_by_idx) |gidx| {
            if (gidx > idx) where_end = @min(where_end, gidx - idx - 5);
        }
        if (order_by_idx) |oidx| {
            if (oidx > idx) where_end = @min(where_end, oidx - idx - 5);
        }
        if (limit_idx) |lidx| {
            if (lidx > idx) where_end = @min(where_end, lidx - idx - 5);
        }
        if (offset_idx) |oidx| {
            if (oidx > idx) where_end = @min(where_end, oidx - idx - 5);
        }
        where_part = where_part[0..where_end];
        where_part = std.mem.trim(u8, where_part, &std.ascii.whitespace);
        query.where_expr = try parseExpression(allocator, where_part);
    }

    // Parse GROUP BY clause if present
    if (group_by_idx) |idx| {
        var group_by_part = rest[idx + 8 ..];
        var group_by_end = group_by_part.len;
        if (having_idx) |hidx| {
            if (hidx > idx) group_by_end = @min(group_by_end, hidx - idx - 8);
        }
        if (order_by_idx) |oidx| {
            if (oidx > idx) group_by_end = @min(group_by_end, oidx - idx - 8);
        }
        if (limit_idx) |lidx| {
            if (lidx > idx) group_by_end = @min(group_by_end, lidx - idx - 8);
        }
        if (offset_idx) |oidx| {
            if (oidx > idx) group_by_end = @min(group_by_end, oidx - idx - 8);
        }
        group_by_part = group_by_part[0..group_by_end];
        group_by_part = std.mem.trim(u8, group_by_part, &std.ascii.whitespace);

        // Use paren/quote-aware splitter so STRFTIME('%Y-%m', col) stays as one token.
        var group_list = try splitCommaTerms(allocator, group_by_part);
        defer group_list.deinit(allocator);
        query.group_by = try group_list.toOwnedSlice(allocator);
    } else {
        // FIXED: Always allocate empty slice instead of using static slice
        query.group_by = try allocator.alloc([]u8, 0);
    }

    // Parse HAVING clause if present (filter on aggregated results, evaluated post-GROUP-BY)
    if (having_idx) |idx| {
        var having_part = rest[idx + 6 ..];
        var having_end = having_part.len;
        if (order_by_idx) |oidx| {
            if (oidx > idx) having_end = @min(having_end, oidx - idx - 6);
        }
        if (limit_idx) |lidx| {
            if (lidx > idx) having_end = @min(having_end, lidx - idx - 6);
        }
        if (offset_idx) |oidx| {
            if (oidx > idx) having_end = @min(having_end, oidx - idx - 6);
        }
        having_part = having_part[0..having_end];
        having_part = std.mem.trim(u8, having_part, &std.ascii.whitespace);
        query.having_expr = try parseExpression(allocator, having_part);
    }

    // Parse ORDER BY clause if present
    if (order_by_idx) |idx| {
        var order_by_part = rest[idx + 8 ..];
        var order_by_end = order_by_part.len;
        if (limit_idx) |lidx| {
            if (lidx > idx) order_by_end = @min(order_by_end, lidx - idx - 8);
        }
        if (offset_idx) |oidx| {
            if (oidx > idx) order_by_end = @min(order_by_end, oidx - idx - 8);
        }
        order_by_part = order_by_part[0..order_by_end];
        order_by_part = std.mem.trim(u8, order_by_part, &std.ascii.whitespace);

        // Parse all comma-separated ORDER BY keys
        var secondary_list = std.ArrayList(OrderByKey){};
        errdefer {
            for (secondary_list.items) |*k| k.deinit(allocator);
            secondary_list.deinit(allocator);
        }

        var keys = try splitCommaTerms(allocator, order_by_part);
        defer {
            for (keys.items) |k| allocator.free(k);
            keys.deinit(allocator);
        }

        // Each is "<column or expression> [ASC|DESC] [NULLS FIRST|LAST]"
        var primary_column_lower: []u8 = undefined;
        var primary_order: SortOrder = .asc;
        var primary_nulls_first = false;
        var first = true;
        for (keys.items) |key| {
            var token: []const u8 = key;
            var nulls_first = false;
            if (nullsSuffix(token)) |ns| {
                nulls_first = ns.first;
                token = ns.rest;
            }
            var col_part: []const u8 = token;
            var ord: SortOrder = .asc;
            inline for (.{ .{ "desc", SortOrder.desc }, .{ "asc", SortOrder.asc } }) |w| {
                if (token.len > w[0].len and endsWithWord(token, w[0])) {
                    col_part = std.mem.trimRight(u8, token[0 .. token.len - w[0].len], &std.ascii.whitespace);
                    ord = w[1];
                }
            }

            // A key that repeats a selected expression is that column.
            const col_lower = if (selectedPlace(query.columns, col_part)) |place|
                try std.fmt.allocPrint(allocator, "{d}", .{place})
            else
                try std.ascii.allocLowerString(allocator, col_part);

            if (first) {
                primary_column_lower = col_lower;
                primary_order = ord;
                primary_nulls_first = nulls_first;
                first = false;
            } else {
                try secondary_list.append(allocator, OrderByKey{ .column = col_lower, .order = ord, .nulls_first = nulls_first });
            }
        }

        const secondary = try secondary_list.toOwnedSlice(allocator);

        query.order_by = OrderBy{
            .column = primary_column_lower,
            .order = primary_order,
            .nulls_first = primary_nulls_first,
            .secondary = secondary,
        };
    }

    // Parse LIMIT clause if present. A negative value is invalid SQL, not a
    // synonym for "no limit" — reject it explicitly rather than let it reach
    // the query.limit < 0 sentinel used downstream to mean "no LIMIT clause
    // was given at all" (issue #106).
    if (limit_idx) |idx| {
        var limit_part = rest[idx + 5 ..];
        if (offset_idx) |oidx| {
            if (oidx > idx) limit_part = limit_part[0..@min(limit_part.len, oidx - idx - 5)];
        }
        limit_part = std.mem.trim(u8, limit_part, &std.ascii.whitespace);
        const parsed_limit = try std.fmt.parseInt(i32, limit_part, 10);
        if (parsed_limit < 0) return error.NegativeLimitNotAllowed;
        query.limit = parsed_limit;
    }

    if (offset_idx) |idx| {
        var offset_part = rest[idx + 6 ..];
        if (limit_idx) |lidx| {
            if (lidx > idx) offset_part = offset_part[0..@min(offset_part.len, lidx - idx - 6)];
        }
        offset_part = std.mem.trim(u8, offset_part, &std.ascii.whitespace);
        const parsed_offset = try std.fmt.parseInt(i32, offset_part, 10);
        if (parsed_offset < 0) return error.NegativeOffsetNotAllowed;
        query.offset = parsed_offset;
    }

    return query;
}

/// The place, from 1, of the item of the SELECT list that is the expression
/// `key`, whatever its alias. Null for a plain name, which may mean an alias
/// or a column that is not selected, and after a star, whose columns are not
/// known here.
fn selectedPlace(columns: []const []const u8, key: []const u8) ?usize {
    if (for (key) |c| {
        if (!isAliasIdentChar(c) and c != '.' and c != ident_space and c != ident_comma) break false;
    } else true) return null;
    for (columns, 1..) |col, place| {
        const expr = sql_text.splitAlias(col).expr;
        if (std.mem.endsWith(u8, expr, "*")) return null;
        if (sql_text.sameExpr(expr, key)) return place;
    }
    return null;
}

/// Find the first occurrence of `keyword` in `s` that is:
///   - not inside a single-quoted string, and
///   - preceded by whitespace or start-of-string, and
///   - followed by whitespace or end-of-string.
/// Returns the byte index of the start of `keyword` in `s`, or null.
/// Finds a top-level clause keyword (GROUP BY / HAVING / ORDER BY / LIMIT)
/// in `s`, skipping quoted strings AND anything inside parentheses — the
/// latter matters since a `col IN (SELECT ... GROUP BY ... HAVING ...)`
/// subquery (#124) can contain these same keywords in its own clauses, and
/// those must not be mistaken for the outer query's clause boundaries.
/// A trailing `NULLS FIRST` or `NULLS LAST` on one ORDER BY key, any case
/// and spacing: which one, and the key without it.
fn nullsSuffix(token: []const u8) ?struct { first: bool, rest: []const u8 } {
    const ws = &std.ascii.whitespace;
    const t = std.mem.trimRight(u8, token, ws);
    const first = endsWithWord(t, "first");
    if (!first and !endsWithWord(t, "last")) return null;
    const before = std.mem.trimRight(u8, t[0 .. t.len - (if (first) "first".len else "last".len)], ws);
    if (!endsWithWord(before, "nulls")) return null;
    const rest = std.mem.trimRight(u8, before[0 .. before.len - "nulls".len], ws);
    if (rest.len == 0) return null;
    return .{ .first = first, .rest = rest };
}

test "nullsSuffix" {
    const a = nullsSuffix("x DESC NULLS FIRST").?;
    try std.testing.expect(a.first);
    try std.testing.expectEqualStrings("x DESC", a.rest);
    const b = nullsSuffix("x  nulls   last ").?;
    try std.testing.expect(!b.first);
    try std.testing.expectEqualStrings("x", b.rest);
    try std.testing.expect(nullsSuffix("first") == null);
    try std.testing.expect(nullsSuffix("nulls first") == null);
    try std.testing.expect(nullsSuffix("x NULLSFIRST") == null);
    try std.testing.expect(nullsSuffix("xnulls first") == null);
    try std.testing.expect(nullsSuffix("x DESC") == null);
}

fn findClauseKeyword(s: []const u8, keyword: []const u8) ?usize {
    var i: usize = 0;
    var depth: usize = 0;
    while (i < s.len) {
        if (s[i] == '\'') {
            i += 1;
            while (i < s.len and s[i] != '\'') : (i += 1) {}
            if (i < s.len) i += 1;
            continue;
        }
        if (s[i] == '(') {
            depth += 1;
            i += 1;
            continue;
        }
        if (s[i] == ')') {
            if (depth > 0) depth -= 1;
            i += 1;
            continue;
        }
        if (depth == 0 and i + keyword.len <= s.len and
            std.ascii.eqlIgnoreCase(s[i .. i + keyword.len], keyword))
        {
            const pre_ok = (i == 0) or std.ascii.isWhitespace(s[i - 1]);
            const post_idx = i + keyword.len;
            const post_ok = (post_idx >= s.len) or std.ascii.isWhitespace(s[post_idx]);
            if (pre_ok and post_ok) return i;
        }
        i += 1;
    }
    return null;
}

const LeafOpKind = enum { is_not_null, is_null, not_ilike, not_like, ilike, like, not_in, in_kw, percent, ge, le, ne, eq, gt, lt, none };

/// Single left-to-right, quote/paren-depth-aware scan of an already-isolated
/// leaf predicate (parseExpression's OR/AND/BETWEEN splitting above
/// guarantees no top-level AND/OR/BETWEEN remains by the time this runs) for
/// the first leaf-level operator/keyword. Replaces what used to be up to
/// eight independent full-string re-scans — one per candidate operator, in a
/// fixed and easy-to-get-wrong priority order that depended on which `if`
/// happened to run first in source order (that's exactly how #154 and #155
/// slipped through) — with one pass whose priority is data (the order of
/// `candidates` below), not code position: adding operator #9 means adding
/// a table row, not finding the right place in a growing if-cascade.
///
/// NOT IN is checked before IN, and IS NOT NULL before IS NULL, for the same
/// reason the old cascade needed that order: the shorter pattern's text is a
/// substring of the longer one's, so checking short-before-long here would
/// match the wrong one first (#115).
///
/// IN / NOT IN carry a guard: the text before the match must not itself
/// contain an operator/quote/paren character, otherwise this "IN (" isn't
/// really the outer predicate's IN — it's part of something else on the
/// left-hand side. On a guard failure the scan does not stop; it keeps
/// going past that position, mirroring the old cascade's behavior of simply
/// falling through to the next check when a candidate didn't pan out.
fn scanLeafOperator(s: []const u8) struct { op: LeafOpKind, idx: usize } {
    const Candidate = struct { pat: []const u8, op: LeafOpKind };
    const candidates = [_]Candidate{
        .{ .pat = " IS NOT NULL", .op = .is_not_null },
        .{ .pat = " IS NULL", .op = .is_null },
        .{ .pat = " NOT IN (", .op = .not_in },
        .{ .pat = " NOT ILIKE ", .op = .not_ilike },
        .{ .pat = " NOT LIKE ", .op = .not_like },
        .{ .pat = " ILIKE ", .op = .ilike },
        .{ .pat = " LIKE ", .op = .like },
        .{ .pat = " IN (", .op = .in_kw },
        .{ .pat = " % ", .op = .percent },
        .{ .pat = ">=", .op = .ge },
        .{ .pat = "<=", .op = .le },
        .{ .pat = "!=", .op = .ne },
        .{ .pat = "<>", .op = .ne },
    };
    var i: usize = 0;
    var depth: usize = 0;
    scan: while (i < s.len) {
        if (s[i] == '\'') {
            i += 1;
            while (i < s.len and s[i] != '\'') : (i += 1) {}
            if (i < s.len) i += 1;
            continue;
        }
        if (s[i] == '(') {
            depth += 1;
            i += 1;
            continue;
        }
        if (s[i] == ')') {
            if (depth > 0) depth -= 1;
            i += 1;
            continue;
        }
        if (depth == 0) {
            for (candidates) |c| {
                if (i + c.pat.len <= s.len and std.ascii.eqlIgnoreCase(s[i .. i + c.pat.len], c.pat)) {
                    if (c.op == .not_in or c.op == .in_kw) {
                        const col_candidate = std.mem.trim(u8, s[0..i], &std.ascii.whitespace);
                        if (std.mem.indexOfAny(u8, col_candidate, "=<>!'\"(") != null) {
                            i += 1;
                            continue :scan; // guard failed — keep scanning past this position
                        }
                    }
                    return .{ .op = c.op, .idx = i };
                }
            }
            if (s[i] == '=') return .{ .op = .eq, .idx = i };
            if (s[i] == '>') return .{ .op = .gt, .idx = i };
            if (s[i] == '<') return .{ .op = .lt, .idx = i };
        }
        i += 1;
    }
    return .{ .op = .none, .idx = 0 };
}

/// Scan `s` for " KEYWORD " (case-insensitive, with a space on each side) while
/// skipping over single-quoted strings and nested parentheses.
/// Returns the index of the leading space.
fn findTopLevelOp(s: []const u8, keyword: []const u8) ?usize {
    const need = keyword.len + 2; // leading ' ' + keyword + trailing ' '
    if (s.len < need) return null;
    var i: usize = 0;
    var depth: usize = 0;
    while (i < s.len) {
        if (s[i] == '\'') {
            i += 1;
            while (i < s.len and s[i] != '\'') : (i += 1) {}
            if (i < s.len) i += 1; // skip closing quote
            continue;
        }
        if (s[i] == '(') {
            depth += 1;
            i += 1;
            continue;
        }
        if (s[i] == ')') {
            if (depth > 0) depth -= 1;
            i += 1;
            continue;
        }
        if (depth == 0 and s[i] == ' ' and i + need <= s.len and
            std.ascii.eqlIgnoreCase(s[i + 1 .. i + 1 + keyword.len], keyword) and
            s[i + 1 + keyword.len] == ' ')
        {
            return i;
        }
        i += 1;
    }
    return null;
}

/// Same as findTopLevelOp but only searches s[start..], returning an
/// absolute index into s (or null).
fn findTopLevelOpFrom(s: []const u8, keyword: []const u8, start: usize) ?usize {
    if (start > s.len) return null;
    if (findTopLevelOp(s[start..], keyword)) |rel| return start + rel;
    return null;
}

/// Locates the top-level logical AND that splits two predicates, skipping
/// over a BETWEEN clause's own "low AND high" separator — which contains
/// " AND " as syntax, not a logical operator. See the call site (#154) for
/// why this can't just be findTopLevelOp(s, "AND").
fn findLogicalAndIdx(s: []const u8) ?usize {
    var search_start: usize = 0;
    while (findTopLevelOpFrom(s, "AND", search_start)) |and_idx| {
        if (findTopLevelOp(s[search_start..and_idx], "BETWEEN") != null) {
            search_start = and_idx + 5; // past " AND ", resume after BETWEEN's own AND
            continue;
        }
        return and_idx;
    }
    return null;
}

pub fn parseExpression(allocator: Allocator, input: []const u8) !Expression {
    const trimmed = std.mem.trim(u8, input, &std.ascii.whitespace);

    // Strip outer parentheses: (expr) → expr
    if (trimmed.len >= 2 and trimmed[0] == '(' and trimmed[trimmed.len - 1] == ')') {
        // Verify the opening '(' closes at the very last position (not earlier).
        var depth: usize = 0;
        var outer = true;
        for (trimmed, 0..) |c, ci| {
            if (c == '(') depth += 1;
            if (c == ')') {
                depth -= 1;
                if (depth == 0 and ci < trimmed.len - 1) {
                    outer = false;
                    break;
                }
            }
        }
        if (outer) {
            return parseExpression(allocator, trimmed[1 .. trimmed.len - 1]);
        }
    }

    // AND/OR must be split before BETWEEN, IS NULL/IS NOT NULL (and before
    // LIKE/IN/operators) so that compound conditions such as "age IS NOT
    // NULL AND city = 'x'" are split into two predicates first, instead of
    // the plain substring scan for " IS NOT NULL" below grabbing everything
    // before it — including the leading "age" *and* a trailing "AND city =
    // 'x'" — as a single bogus column name/dropped clause (#142). OR has
    // lower precedence → check it first.
    //
    // OR is always safe to split on here: BETWEEN's own grammar ("col
    // BETWEEN low AND high") never contains the word OR.
    if (findTopLevelOp(trimmed, "OR")) |idx| {
        const left = try parseExpression(allocator, trimmed[0..idx]);
        const right = try parseExpression(allocator, std.mem.trim(u8, trimmed[idx + 4 ..], &std.ascii.whitespace));
        const bin = try allocator.create(BinaryExpr);
        bin.* = .{ .op = .@"or", .left = left, .right = right };
        return Expression{ .binary = bin };
    }
    // AND is trickier: "col BETWEEN low AND high" contains " AND " as
    // BETWEEN syntax, not a logical operator, so a naive first-match split
    // on "id BETWEEN 1 AND 5 AND city = 'x'" would split at BETWEEN's own
    // AND, leaving "5 AND city = 'x'" as BETWEEN's (garbage) high bound and
    // silently dropping the second predicate entirely (#154). Skip past a
    // BETWEEN clause's own AND to find the real logical split point.
    if (findLogicalAndIdx(trimmed)) |idx| {
        const left = try parseExpression(allocator, trimmed[0..idx]);
        const right = try parseExpression(allocator, std.mem.trim(u8, trimmed[idx + 5 ..], &std.ascii.whitespace));
        const bin = try allocator.create(BinaryExpr);
        bin.* = .{ .op = .@"and", .left = left, .right = right };
        return Expression{ .binary = bin };
    }

    // NOT prefix. Checked after the OR/AND splits so NOT binds tighter than
    // AND, as in SQL: "NOT a = 1 AND b = 2" is "(NOT a = 1) AND b = 2", not
    // "NOT (a = 1 AND b = 2)". Still before BETWEEN, IS NULL and the leaf
    // operators so "NOT col IS NULL" and "NOT col BETWEEN 1 AND 5" recurse
    // on the inner predicate.
    if (trimmed.len > 4 and std.ascii.eqlIgnoreCase(trimmed[0..4], "NOT ")) {
        const inner = try parseExpression(allocator, std.mem.trim(u8, trimmed[4..], &std.ascii.whitespace));
        const un = try allocator.create(UnaryExpr);
        un.* = .{ .expr = inner };
        return Expression{ .unary = un };
    }

    // BETWEEN — only reached once no top-level OR and no top-level logical
    // AND remains, so any top-level AND still in `trimmed` here is
    // BETWEEN's own "low AND high" separator.
    if (findTopLevelOp(trimmed, "BETWEEN")) |idx| {
        return parseBetween(allocator, trimmed, idx);
    }

    // Everything below here is a single leaf predicate (no top-level
    // AND/OR/BETWEEN remains) — classified in one pass instead of the old
    // cascade of independent scans. See scanLeafOperator.
    const leaf = scanLeafOperator(trimmed);
    switch (leaf.op) {
        .is_not_null, .is_null => {
            const col_part = std.mem.trim(u8, trimmed[0..leaf.idx], &std.ascii.whitespace);
            const col_lower = try std.ascii.allocLowerString(allocator, col_part);
            return Expression{ .comparison = Comparison{
                .column = col_lower,
                .operator = if (leaf.op == .is_not_null) .is_not_null else .is_null,
                .value = try allocator.dupe(u8, ""),
                .numeric_value = null,
            } };
        },
        .ilike => return parseLikeComparison(allocator, trimmed, leaf.idx, " ILIKE ".len, .ilike, false),
        .like => return parseLikeComparison(allocator, trimmed, leaf.idx, " LIKE ".len, .like, false),
        .not_ilike => return parseLikeComparison(allocator, trimmed, leaf.idx, " NOT ILIKE ".len, .ilike, true),
        .not_like => return parseLikeComparison(allocator, trimmed, leaf.idx, " NOT LIKE ".len, .like, true),
        .not_in, .in_kw => return parseInComparison(allocator, trimmed, leaf.idx, leaf.op == .not_in),
        else => {},
    }

    // Scalar function as LHS: DATEDIFF(...) op rhs, DATEADD(...) op rhs,
    // EXTRACT(... FROM ...) op rhs. Every remaining leaf.op case above ends
    // in a bare comparison operator (or nothing, for a bare function call),
    // never IS NULL/LIKE/IN — so this can't misfire against those.
    if (try parseScalarWhereComparison(allocator, trimmed)) |expr| return expr;

    // "col % divisor op value" (#119).
    if (leaf.op == .percent) {
        if (try parseModComparison(allocator, trimmed, leaf.idx)) |expr| return expr;
    }

    return switch (leaf.op) {
        .ge => parseComparison(allocator, trimmed, ">=", leaf.idx),
        .le => parseComparison(allocator, trimmed, "<=", leaf.idx),
        .ne => parseComparison(allocator, trimmed, trimmed[leaf.idx..][0..2], leaf.idx), // != or <>
        .eq => parseComparison(allocator, trimmed, "=", leaf.idx),
        .gt => parseComparison(allocator, trimmed, ">", leaf.idx),
        .lt => parseComparison(allocator, trimmed, "<", leaf.idx),
        else => error.InvalidExpression,
    };
}

fn parseBetween(allocator: Allocator, input: []const u8, between_idx: usize) !Expression {
    // " BETWEEN " is 9 bytes
    var col_part = std.mem.trim(u8, input[0..between_idx], &std.ascii.whitespace);
    // "x NOT BETWEEN 1 AND 5" is "NOT x BETWEEN 1 AND 5".
    if (endsWithWord(col_part, "not") and col_part.len > 3) {
        const un = try allocator.create(UnaryExpr);
        errdefer allocator.destroy(un);
        col_part = std.mem.trimRight(u8, col_part[0 .. col_part.len - 3], &std.ascii.whitespace);
        const positive = try std.mem.concat(allocator, u8, &.{ col_part, input[between_idx..] });
        defer allocator.free(positive);
        un.* = .{ .expr = try parseBetween(allocator, positive, col_part.len) };
        return Expression{ .unary = un };
    }
    col_part = stripParens(col_part);
    const rest = std.mem.trim(u8, input[between_idx + 9 ..], &std.ascii.whitespace);
    // rest = "low AND high" — split on " AND "
    const and_idx = std.ascii.indexOfIgnoreCase(rest, " AND ") orelse return error.InvalidExpression;
    const low_str = stripTypeName(stripParens(std.mem.trim(u8, rest[0..and_idx], &std.ascii.whitespace)));
    const high_str = stripTypeName(stripParens(std.mem.trim(u8, rest[and_idx + 5 ..], &std.ascii.whitespace)));
    // ponytail: bounds are literals or columns; "x BETWEEN y + 1 AND 9" would
    // need the two comparisons parsed apart.
    if (isArithSide(low_str) or isArithSide(high_str)) return error.ArithmeticExpressionsNotSupported;
    const low_clean = trimQuotes(low_str);
    const high_clean = trimQuotes(high_str);

    const col_lower = try std.ascii.allocLowerString(allocator, col_part);

    return Expression{ .comparison = Comparison{
        .column = col_lower,
        .operator = .between,
        .value = try dupeLiteral(allocator, low_str),
        .numeric_value = std.fmt.parseFloat(f64, low_clean) catch null,
        .between_high = try dupeLiteral(allocator, high_str),
        .between_high_num = std.fmt.parseFloat(f64, high_clean) catch null,
        .value_kind = .of(low_str),
        .high_kind = .of(high_str),
    } };
}

fn parseInComparison(allocator: Allocator, input: []const u8, in_idx: usize, negate: bool) !Expression {
    const column_part = std.mem.trim(u8, input[0..in_idx], &std.ascii.whitespace);
    // Skip to the opening paren: " IN (" so paren is 4 chars after in_idx
    const after_in = input[in_idx..];
    const open_paren = std.mem.indexOfScalar(u8, after_in, '(') orelse return error.InvalidExpression;
    const close_paren = std.mem.lastIndexOfScalar(u8, after_in, ')') orelse return error.InvalidExpression;
    if (close_paren <= open_paren) return error.InvalidExpression;
    const inner = std.mem.trim(u8, after_in[open_paren + 1 .. close_paren], &std.ascii.whitespace);

    // col IN (SELECT ...) / col NOT IN (SELECT ...) (#124) — capture the raw
    // inner query text; the engine resolves it into in_values before
    // evaluation (parsing can't execute a query — no file I/O here).
    if (inner.len >= 6 and std.ascii.eqlIgnoreCase(inner[0..6], "SELECT")) {
        const column_lower = try allocator.alloc(u8, column_part.len);
        errdefer allocator.free(column_lower);
        _ = std.ascii.lowerString(column_lower, column_part);
        return Expression{
            .comparison = Comparison{
                .column = column_lower,
                .operator = .equal,
                .value = try allocator.dupe(u8, ""),
                .numeric_value = null,
                .in_subquery_sql = try allocator.dupe(u8, inner),
                .in_negate = negate,
            },
        };
    }

    // Parse comma-separated values, trimming quotes from each
    var values = std.ArrayListUnmanaged([]u8){};
    errdefer {
        for (values.items) |v| allocator.free(v);
        values.deinit(allocator);
    }
    var kinds = std.ArrayListUnmanaged(ValueKind){};
    defer kinds.deinit(allocator);
    var in_quote = false;
    var start: usize = 0;
    var i: usize = 0;
    while (i < inner.len) : (i += 1) {
        const c = inner[i];
        if (in_quote) {
            if (c == '\'') in_quote = false;
            continue;
        }
        if (c == '\'') {
            in_quote = true;
        } else if (c == ',') {
            const t = std.mem.trim(u8, inner[start..i], &std.ascii.whitespace);
            // ponytail: as for BETWEEN, a value is a literal or a column.
            if (isArithSide(t)) return error.ArithmeticExpressionsNotSupported;
            try values.append(allocator, try dupeLiteral(allocator, t));
            try kinds.append(allocator, .of(t));
            start = i + 1;
        }
    }
    const last = std.mem.trim(u8, inner[start..], &std.ascii.whitespace);
    if (isArithSide(last)) return error.ArithmeticExpressionsNotSupported;
    try values.append(allocator, try dupeLiteral(allocator, last));
    try kinds.append(allocator, .of(last));
    const all_literal = std.mem.allEqual(ValueKind, kinds.items, .literal);

    const column_lower = try allocator.alloc(u8, column_part.len);
    errdefer allocator.free(column_lower);
    _ = std.ascii.lowerString(column_lower, column_part);

    return Expression{
        .comparison = Comparison{
            .column = column_lower,
            .operator = .equal,
            .value = try allocator.dupe(u8, ""),
            .numeric_value = null,
            .in_kinds = if (all_literal) null else try kinds.toOwnedSlice(allocator),
            .in_values = try values.toOwnedSlice(allocator),
            .in_negate = negate,
        },
    };
}

/// LIKE / ILIKE / NOT LIKE / NOT ILIKE. `kw_len` is the matched keyword's
/// byte length including its surrounding spaces; `negate` wraps the result in
/// a NOT so "name NOT LIKE '%e'" and "NOT name LIKE '%e'" are the same tree.
fn parseLikeComparison(allocator: Allocator, input: []const u8, kw_idx: usize, kw_len: usize, op: Operator, negate: bool) !Expression {
    const column_part = std.mem.trim(u8, input[0..kw_idx], &std.ascii.whitespace);
    const value_part = std.mem.trim(u8, input[kw_idx + kw_len ..], &std.ascii.whitespace);

    const column_lower = try std.ascii.allocLowerString(allocator, column_part);

    const cmp = Expression{
        .comparison = Comparison{
            .column = column_lower,
            .operator = op,
            .value = try dupeLiteral(allocator, value_part),
            .numeric_value = null, // LIKE is always a string pattern match
            .value_kind = .of(value_part),
        },
    };
    if (!negate) return cmp;
    const un = try allocator.create(UnaryExpr);
    un.* = .{ .expr = cmp };
    return Expression{ .unary = un };
}

/// Attempt to parse a scalar-function comparison such as
///   DATEDIFF('day', col1, col2) > 5
///   EXTRACT(year FROM date_col) = 2024
///   DATEADD('day', 7, date_col) < '2024-06-01'   (treated as string RHS; rarely numeric)
///
/// Returns null when the input does not start with a recognised scalar function name,
/// so the caller can fall through to regular operator parsing.
fn parseScalarWhereComparison(allocator: Allocator, input: []const u8) !?Expression {
    const t = input; // caller has already trimmed

    // Must look like FUNCNAME(...)
    const open = std.mem.indexOfScalar(u8, t, '(') orelse return null;
    const func_raw = std.mem.trim(u8, t[0..open], &std.ascii.whitespace);

    // Reject if func_raw contains whitespace (e.g. column names with spaces never reach here)
    if (std.mem.indexOfAny(u8, func_raw, " \t\r\n") != null) return null;

    var fn_buf: [16]u8 = undefined;
    if (func_raw.len > fn_buf.len) return null;
    const fn_lower = std.ascii.lowerString(fn_buf[0..func_raw.len], func_raw);

    const is_datediff = std.mem.eql(u8, fn_lower, "datediff");
    const is_dateadd = std.mem.eql(u8, fn_lower, "dateadd");
    const is_extract = std.mem.eql(u8, fn_lower, "extract");

    if (!is_datediff and !is_dateadd and !is_extract) return null;

    // Find the matching closing parenthesis (depth-aware)
    var depth: usize = 0;
    var close_idx: ?usize = null;
    for (t[open..], open..) |c, i| {
        if (c == '(') depth += 1;
        if (c == ')') {
            depth -= 1;
            if (depth == 0) {
                close_idx = i;
                break;
            }
        }
    }
    const close = close_idx orelse return error.InvalidExpression;

    const args_str = std.mem.trim(u8, t[open + 1 .. close], &std.ascii.whitespace);

    // Parse operator and RHS that follow the closing paren
    const after_fn = std.mem.trim(u8, t[close + 1 ..], &std.ascii.whitespace);
    if (after_fn.len == 0) return null; // bare function call in WHERE, not a comparison

    const op_str: []const u8 =
        if (std.mem.startsWith(u8, after_fn, ">=")) ">=" else if (std.mem.startsWith(u8, after_fn, "<=")) "<=" else if (std.mem.startsWith(u8, after_fn, "!=")) "!=" else if (std.mem.startsWith(u8, after_fn, "<>")) "<>" else if (after_fn[0] == '=') "=" else if (after_fn[0] == '>') ">" else if (after_fn[0] == '<') "<" else return null;

    const operator = Operator.fromString(op_str) orelse return null;
    const rhs_raw = std.mem.trim(u8, after_fn[op_str.len..], &std.ascii.whitespace);
    const rhs_value = std.fmt.parseFloat(f64, rhs_raw) catch return error.InvalidExpression;

    // Allocate the (lowercase) function name — used as a tag at eval time
    const func_alloc = try allocator.dupe(u8, fn_lower);
    errdefer allocator.free(func_alloc);

    if (is_datediff) {
        // DATEDIFF('unit', start_col, end_col)
        var parts = std.mem.splitScalar(u8, args_str, ',');
        const unit_raw = std.mem.trim(u8, parts.next() orelse return error.InvalidExpression, &std.ascii.whitespace);
        const start_str = std.mem.trim(u8, parts.next() orelse return error.InvalidExpression, &std.ascii.whitespace);
        const end_str = std.mem.trim(u8, parts.next() orelse return error.InvalidExpression, &std.ascii.whitespace);

        const unit_clean = trimQuotes(unit_raw);
        const unit_alloc = try allocator.dupe(u8, unit_clean);
        errdefer allocator.free(unit_alloc);

        const col1_buf = try allocator.alloc(u8, start_str.len);
        errdefer allocator.free(col1_buf);
        _ = std.ascii.lowerString(col1_buf, start_str);

        const col2_buf = try allocator.alloc(u8, end_str.len);
        errdefer allocator.free(col2_buf);
        _ = std.ascii.lowerString(col2_buf, end_str);

        return Expression{ .scalar_comparison = .{
            .func = func_alloc,
            .unit = unit_alloc,
            .col1_name = col1_buf,
            .col2_name = col2_buf,
            .amount = 0,
            .operator = operator,
            .rhs_value = rhs_value,
        } };
    }

    if (is_dateadd) {
        // DATEADD('unit', amount, date_col)
        var parts = std.mem.splitScalar(u8, args_str, ',');
        const unit_raw = std.mem.trim(u8, parts.next() orelse return error.InvalidExpression, &std.ascii.whitespace);
        const amount_str = std.mem.trim(u8, parts.next() orelse return error.InvalidExpression, &std.ascii.whitespace);
        const date_str = std.mem.trim(u8, parts.next() orelse return error.InvalidExpression, &std.ascii.whitespace);

        const unit_clean = trimQuotes(unit_raw);
        const amount = std.fmt.parseInt(i32, amount_str, 10) catch return error.InvalidExpression;

        const unit_alloc = try allocator.dupe(u8, unit_clean);
        errdefer allocator.free(unit_alloc);

        const col1_buf = try allocator.alloc(u8, date_str.len);
        errdefer allocator.free(col1_buf);
        _ = std.ascii.lowerString(col1_buf, date_str);

        return Expression{ .scalar_comparison = .{
            .func = func_alloc,
            .unit = unit_alloc,
            .col1_name = col1_buf,
            .col2_name = null,
            .amount = amount,
            .operator = operator,
            .rhs_value = rhs_value,
        } };
    }

    // is_extract
    // EXTRACT(part FROM date_col)
    // Safety: args_str is the raw content between EXTRACT( and its closing ), e.g.
    // "year FROM event_date". EXTRACT syntax never contains string literals inside
    // the parentheses, so a simple case-insensitive search for " FROM " is safe.
    const from_idx = std.ascii.indexOfIgnoreCase(args_str, " FROM ") orelse return error.InvalidExpression;
    const part_raw = std.mem.trim(u8, args_str[0..from_idx], &std.ascii.whitespace);
    const date_str = std.mem.trim(u8, args_str[from_idx + 6 ..], &std.ascii.whitespace);

    const unit_alloc = try allocator.dupe(u8, part_raw);
    errdefer allocator.free(unit_alloc);

    const col1_buf = try allocator.alloc(u8, date_str.len);
    errdefer allocator.free(col1_buf);
    _ = std.ascii.lowerString(col1_buf, date_str);

    return Expression{ .scalar_comparison = .{
        .func = func_alloc,
        .unit = unit_alloc,
        .col1_name = col1_buf,
        .col2_name = null,
        .amount = 0,
        .operator = operator,
        .rhs_value = rhs_value,
    } };
}

/// `(y)` and `((5))` without the parens around the whole.
fn stripParens(text: []const u8) []const u8 {
    if (text.len < 3 or text[0] != '(' or arith.matchParen(text, 0) != text.len - 1) return text;
    return stripParens(std.mem.trim(u8, text[1 .. text.len - 1], &std.ascii.whitespace));
}

/// `DATE '2024-01-01'` and `TIMESTAMP '...'` without the type: dates compare
/// as their text.
fn stripTypeName(text: []const u8) []const u8 {
    for ([_][]const u8{ "date", "timestamp" }) |t| {
        if (!startsWithWord(text, t)) continue;
        const rest = std.mem.trimLeft(u8, text[t.len..], &std.ascii.whitespace);
        if (rest.len >= 2 and rest[0] == '\'') return rest;
    }
    return text;
}

/// An unquoted side with an operator outside parens that names a column.
/// A bare date like 2024-01-01 has no letters and stays a literal.
fn isArithSide(text: []const u8) bool {
    if (text.len == 0 or text[0] == '\'' or text[0] == '"') return false;
    // "-qty" reads a column; "-5" and "-inf" are numbers.
    if (text[0] == '-' and ValueKind.of(std.mem.trimLeft(u8, text[1..], &std.ascii.whitespace)) == .name) return true;
    if (!arith.hasTopLevelOp(text)) return false;
    for (text) |c| if (std.ascii.isAlphabetic(c) or c == '_') return true;
    return false;
}

fn parseArithComparison(allocator: Allocator, lhs: []const u8, rhs: []const u8, operator: Operator) !Expression {
    const l = try arith.parseNamed(allocator, lhs);
    errdefer l.deinit(allocator);
    const r = try arith.parseNamed(allocator, rhs);
    errdefer r.deinit(allocator);
    const lt = try std.ascii.allocLowerString(allocator, lhs);
    errdefer allocator.free(lt);
    const rt = try std.ascii.allocLowerString(allocator, rhs);
    return .{ .arith_comparison = .{ .lhs = l, .rhs = r, .lhs_text = lt, .rhs_text = rt, .operator = operator } };
}

fn parseComparison(allocator: Allocator, input: []const u8, op_str: []const u8, op_idx: usize) !Expression {
    const column_part = stripParens(std.mem.trim(u8, input[0..op_idx], &std.ascii.whitespace));
    const value_part = stripTypeName(stripParens(std.mem.trim(u8, input[op_idx + op_str.len ..], &std.ascii.whitespace)));

    const operator = Operator.fromString(op_str) orelse return error.InvalidOperator;
    // "v == 1", "v => 1": what is left of the operator would be read as the
    // value, and the query would answer with the wrong rows instead of failing.
    if (value_part.len > 0 and std.mem.indexOfScalar(u8, "=<>!", value_part[0]) != null) return error.InvalidOperator;

    if (isArithSide(column_part) or isArithSide(value_part)) {
        switch (operator) {
            .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => return parseArithComparison(allocator, column_part, value_part, operator),
            else => {},
        }
    }

    // A value starting with a quote must be a complete, properly terminated
    // quoted literal — reject trailing garbage like "'x' IN (1,2)" (#163)
    // rather than silently comparing against the raw, unquoted-looking text.
    if (value_part.len >= 1 and (value_part[0] == '\'' or value_part[0] == '"')) {
        const q = value_part[0];
        if (value_part.len < 2 or value_part[value_part.len - 1] != q) {
            return error.UnterminatedQuotedValue;
        }
    }
    const value_clean = trimQuotes(value_part);
    // A single-quoted literal is text for = and != (#301): code = '007' must not
    // match 7 or 7.0. Range operators keep comparing numbers when both sides
    // parse, so salary > '50000' still means what it says.
    // ponytail: equality only; a range over zero-padded codes still compares numerically.
    const quoted_text = value_part.len >= 2 and value_part[0] == '\'' and (operator == .equal or operator == .not_equal);
    const numeric_value = if (quoted_text) null else std.fmt.parseFloat(f64, value_clean) catch null;

    // FIXED: Normalize column name to lowercase for case-insensitive matching
    const column_lower = try std.ascii.allocLowerString(allocator, column_part);

    return Expression{
        .comparison = Comparison{
            .column = column_lower, // Use lowercased version
            .operator = operator,
            .value = try dupeLiteral(allocator, value_part),
            .numeric_value = numeric_value,
            .value_kind = .of(value_part),
        },
    };
}

/// Parse "col % divisor op value" (#119), e.g. "id % 2 = 0". Returns null
/// when the text after " % " doesn't contain a recognized comparison
/// operator or the divisor/value aren't numeric, letting the caller fall
/// through to the normal comparison paths.
fn parseModComparison(allocator: Allocator, input: []const u8, mod_idx: usize) !?Expression {
    const column_part = std.mem.trim(u8, input[0..mod_idx], &std.ascii.whitespace);
    if (column_part.len == 0) return null;
    const rest = std.mem.trim(u8, input[mod_idx + 3 ..], &std.ascii.whitespace);

    // Longer operators first so "!=" / "<>" / ">=" / "<=" aren't matched as "=" / ">" / "<".
    const ops = [_][]const u8{ "!=", "<>", ">=", "<=", "=", ">", "<" };
    for (ops) |op_str| {
        const op_idx = std.mem.indexOf(u8, rest, op_str) orelse continue;
        const divisor_str = std.mem.trim(u8, rest[0..op_idx], &std.ascii.whitespace);
        const value_str = std.mem.trim(u8, rest[op_idx + op_str.len ..], &std.ascii.whitespace);
        const divisor = std.fmt.parseFloat(f64, divisor_str) catch return null;
        if (divisor == 0) return null;
        _ = std.fmt.parseFloat(f64, value_str) catch return null; // validate it's numeric
        const operator = Operator.fromString(op_str) orelse return null;

        const column_lower = try std.ascii.allocLowerString(allocator, column_part);
        return Expression{
            .comparison = Comparison{
                .column = column_lower,
                .operator = operator,
                .value = try allocator.dupe(u8, value_str),
                // Deliberately left null: every WHERE fast-path call site in
                // engine.zig/parallel_mmap.zig branches on
                // `if (comp.numeric_value) |threshold|` for its own inline
                // numeric switch and only falls back to compareValues() in
                // the else branch. Leaving this null routes mod comparisons
                // through compareValues() everywhere without touching every
                // one of those call sites (#119) — compareValues parses the
                // expected value from comp.value instead.
                .numeric_value = null,
                .mod_divisor = divisor,
            },
        };
    }
    return null;
}

/// Owned copy of the value in `input` with its quotes removed. Inside a
/// single-quoted literal a doubled quote stands for one quote, so 'it''s'
/// becomes it's (#257). Double-quoted and bare values are copied as is.
fn dupeLiteral(allocator: Allocator, input: []const u8) ![]u8 {
    const clean = trimQuotes(input);
    const single_quoted = input.len >= 2 and input[0] == '\'' and input[input.len - 1] == '\'';
    if (!single_quoted) return allocator.dupe(u8, clean);
    return std.mem.replaceOwned(u8, allocator, clean, "''", "'");
}

fn trimQuotes(input: []const u8) []const u8 {
    if (input.len >= 2) {
        if ((input[0] == '\'' and input[input.len - 1] == '\'') or
            (input[0] == '"' and input[input.len - 1] == '"'))
        {
            return input[1 .. input.len - 1];
        }
    }
    return input;
}

/// An empty field is csvql's NULL. A comparison against it is unknown, not
/// false, so NOT / NOT IN / AND / OR follow SQL three-valued logic and a row
/// with a missing age is excluded by both `age > 30` and `NOT age > 30`.
/// `col = ''` and `col != ''` stay plain string comparisons, as before.
fn isUnknown(comp: Comparison, value: []const u8) bool {
    if (value.len != 0) return false;
    if (comp.operator == .is_null or comp.operator == .is_not_null) return false;
    return comp.value.len != 0 or comp.in_values != null or comp.in_values_set != null;
}

fn and3(a: ?bool, b: ?bool) ?bool {
    if (a == false or b == false) return false;
    if (a == null or b == null) return null;
    return true;
}

fn or3(a: ?bool, b: ?bool) ?bool {
    if (a == true or b == true) return true;
    if (a == null or b == null) return null;
    return false;
}

fn not3(a: ?bool) ?bool {
    return if (a) |v| !v else null;
}

/// Evaluate an expression against a row
pub fn evaluate(expr: Expression, row: std.StringHashMap([]const u8)) bool {
    return evaluate3(expr, row) == true;
}

fn evaluate3(expr: Expression, row: std.StringHashMap([]const u8)) ?bool {
    switch (expr) {
        .arith_comparison => |ac| return ac.evalRow(row),
        .column_comparison => |cc| return cc.evalRow(row),
        .comparison => |comp| {
            const value = row.get(comp.column) orelse return false;
            if (isUnknown(comp, value)) return null;
            return compareValues(comp, value);
        },
        .scalar_comparison => |sc| {
            // Evaluate scalar comparison against the HashMap row (used by the JOIN path).
            // Look up column values by name, build a tiny temporary slice, and delegate to
            // the same scalar.eval hot path used by evaluateDirect.
            var stack_buf: [64]u8 = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
            const arena = fba.allocator();

            const result_str: []const u8 = if (std.mem.eql(u8, sc.func, "datediff")) blk: {
                const v1 = row.get(sc.col1_name) orelse return false;
                const col2_name = sc.col2_name orelse return false;
                const v2 = row.get(col2_name) orelse return false;
                const tmp = [_][]const u8{ v1, v2 };
                const spec = scalar.ScalarSpec{ .datediff = .{
                    .unit = sc.unit,
                    .start_col = 0,
                    .end_col = 1,
                } };
                break :blk scalar.eval(spec, &tmp, arena);
            } else if (std.mem.eql(u8, sc.func, "extract")) blk: {
                const v1 = row.get(sc.col1_name) orelse return false;
                const tmp = [_][]const u8{v1};
                const spec = scalar.ScalarSpec{ .extract = .{
                    .part = sc.unit,
                    .date_col = 0,
                } };
                break :blk scalar.eval(spec, &tmp, arena);
            } else return false; // DATEADD returns a datetime string; numeric comparison not supported

            const result = std.fmt.parseFloat(f64, result_str) catch return false;
            return switch (sc.operator) {
                .equal => result == sc.rhs_value,
                .not_equal => result != sc.rhs_value,
                .greater => result > sc.rhs_value,
                .greater_equal => result >= sc.rhs_value,
                .less => result < sc.rhs_value,
                .less_equal => result <= sc.rhs_value,
                .like, .ilike, .between, .is_null, .is_not_null => false,
            };
        },
        .binary => |bin| {
            const left_result = evaluate3(bin.left, row);
            return switch (bin.op) {
                .@"and" => if (left_result == false) false else and3(left_result, evaluate3(bin.right, row)),
                .@"or" => if (left_result == true) true else or3(left_result, evaluate3(bin.right, row)),
            };
        },
        .unary => |un| {
            return not3(evaluate3(un.expr, row));
        },
    }
}

/// Fast expression evaluation without HashMap construction.
/// Takes the parsed field array and lowercase column-name array directly.
/// Avoids per-row heap allocation for AND/OR/NOT WHERE clauses in hot loops.
pub fn evaluateDirect(expr: Expression, fields: []const []const u8, lower_header: []const []const u8) bool {
    return evaluateDirect3(expr, fields, lower_header) == true;
}

fn evaluateDirect3(expr: Expression, fields: []const []const u8, lower_header: []const []const u8) ?bool {
    switch (expr) {
        .arith_comparison => |ac| return ac.evalDirect(fields, lower_header),
        .column_comparison => |cc| return cc.evalDirect(fields),
        .comparison => |comp| {
            for (lower_header, 0..) |col, i| {
                if (std.mem.eql(u8, col, comp.column)) {
                    const value = if (i < fields.len) fields[i] else "";
                    if (isUnknown(comp, value)) return null;
                    return compareValues(comp, value);
                }
            }
            return false;
        },
        .scalar_comparison => |sc| {
            // Resolve col1_name → index
            const col1_idx: usize = blk: {
                for (lower_header, 0..) |col, i| {
                    if (std.mem.eql(u8, col, sc.col1_name)) break :blk i;
                }
                return false; // column not found
            };

            // Build the ScalarSpec and evaluate it using a tiny stack arena
            var stack_buf: [64]u8 = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&stack_buf);
            const arena = fba.allocator();

            const result_str: []const u8 = if (std.mem.eql(u8, sc.func, "datediff")) inner: {
                const col2_name = sc.col2_name orelse return false;
                const col2_idx: usize = idx: {
                    for (lower_header, 0..) |col, i| {
                        if (std.mem.eql(u8, col, col2_name)) break :idx i;
                    }
                    return false;
                };
                const spec = scalar.ScalarSpec{ .datediff = .{
                    .unit = sc.unit,
                    .start_col = col1_idx,
                    .end_col = col2_idx,
                } };
                break :inner scalar.eval(spec, fields, arena);
            } else if (std.mem.eql(u8, sc.func, "dateadd")) {
                // DATEADD returns a formatted datetime string (e.g. "2026-01-22 08:00:00"),
                // which cannot be parsed as f64. Numeric/date comparisons on DATEADD results
                // in WHERE are not supported; skip this predicate.
                return false;
            } else if (std.mem.eql(u8, sc.func, "extract")) inner: {
                const spec = scalar.ScalarSpec{ .extract = .{
                    .part = sc.unit,
                    .date_col = col1_idx,
                } };
                break :inner scalar.eval(spec, fields, arena);
            } else return false;

            const result = std.fmt.parseFloat(f64, result_str) catch return false;

            return switch (sc.operator) {
                .equal => result == sc.rhs_value,
                .not_equal => result != sc.rhs_value,
                .greater => result > sc.rhs_value,
                .greater_equal => result >= sc.rhs_value,
                .less => result < sc.rhs_value,
                .less_equal => result <= sc.rhs_value,
                .like, .ilike, .between, .is_null, .is_not_null => false,
            };
        },
        .binary => |bin| {
            const left_result = evaluateDirect3(bin.left, fields, lower_header);
            return switch (bin.op) {
                .@"and" => if (left_result == false) false else and3(left_result, evaluateDirect3(bin.right, fields, lower_header)),
                .@"or" => if (left_result == true) true else or3(left_result, evaluateDirect3(bin.right, fields, lower_header)),
            };
        },
        .unary => |un| {
            return not3(evaluateDirect3(un.expr, fields, lower_header));
        },
    }
}

/// Recursively validate that every column referenced anywhere in a WHERE
/// expression tree (including inside AND/OR/NOT) actually exists in the
/// header. `evaluate`/`evaluateDirect` above return a plain `bool`, not an
/// error union, so a column that doesn't resolve inside a compound
/// expression has no way to surface as an error from the per-row hot path —
/// it silently reads as "false" for every row instead. Called once at query
/// setup, not per row, so this is cheap: a linear column-vs-header scan per
/// referenced column, not a scan per row.
pub fn validateWhereExprColumns(expr: Expression, lower_header: []const []const u8) !void {
    switch (expr) {
        .arith_comparison => |ac| try ac.validate(struct {
            h: []const []const u8,
            pub fn has(c: @This(), n: []const u8) bool {
                for (c.h) |x| if (std.mem.eql(u8, x, n)) return true;
                return false;
            }
        }{ .h = lower_header }),
        .column_comparison => {}, // bindColumns looked both up
        .comparison => |c| {
            for (lower_header) |lh| {
                if (std.mem.eql(u8, lh, c.column)) return;
            }
            return error.ColumnNotFound;
        },
        .scalar_comparison => |sc| {
            for (lower_header) |lh| {
                if (std.mem.eql(u8, lh, sc.col1_name)) break;
            } else return error.ColumnNotFound;
            if (sc.col2_name) |c2| {
                for (lower_header) |lh| {
                    if (std.mem.eql(u8, lh, c2)) break;
                } else return error.ColumnNotFound;
            }
        },
        .binary => |b| {
            try validateWhereExprColumns(b.left, lower_header);
            try validateWhereExprColumns(b.right, lower_header);
        },
        .unary => |u| try validateWhereExprColumns(u.expr, lower_header),
    }
}

/// Same validation as validateWhereExprColumns, for a map keyed by the names:
/// a JOIN's columns (bare + alias-qualified), and what HAVING may name.
pub fn validateWhereExprColumnsMap(expr: Expression, col_map: anytype) !void {
    switch (expr) {
        .arith_comparison => |ac| try ac.validate(struct {
            m: @TypeOf(col_map),
            pub fn has(c: @This(), n: []const u8) bool {
                return c.m.get(n) != null;
            }
        }{ .m = col_map }),
        .column_comparison => {}, // bindColumns looked both up
        .comparison => |c| {
            if (col_map.get(c.column) == null) return error.ColumnNotFound;
        },
        .scalar_comparison => |sc| {
            if (col_map.get(sc.col1_name) == null) return error.ColumnNotFound;
            if (sc.col2_name) |c2| {
                if (col_map.get(c2) == null) return error.ColumnNotFound;
            }
        },
        .binary => |b| {
            try validateWhereExprColumnsMap(b.left, col_map);
            try validateWhereExprColumnsMap(b.right, col_map);
        },
        .unary => |u| try validateWhereExprColumnsMap(u.expr, col_map),
    }
}

/// Add the columns of `col_map` that `expr` reads to `names`, as it names them.
pub fn whereExprColumns(a: Allocator, expr: Expression, col_map: std.StringHashMap(usize), names: *std.StringArrayHashMapUnmanaged(void)) !void {
    // Says which names are columns, as validateWhereExprColumnsMap does, and
    // notes them.
    const Sink = struct {
        a: Allocator,
        m: std.StringHashMap(usize),
        names: *std.StringArrayHashMapUnmanaged(void),
        failed: *bool,

        pub fn has(c: @This(), n: []const u8) bool {
            if (!c.m.contains(n)) return false;
            c.names.put(c.a, n, {}) catch {
                c.failed.* = true;
            };
            return true;
        }
    };
    var failed = false;
    const sink = Sink{ .a = a, .m = col_map, .names = names, .failed = &failed };
    switch (expr) {
        .arith_comparison => |ac| try ac.validate(sink),
        .column_comparison => |cc| {
            if (!sink.has(cc.left)) return error.ColumnNotFound;
            if (cc.right_idx != ColumnComparison.null_idx and !sink.has(cc.right)) return error.ColumnNotFound;
        },
        .comparison => |c| if (!sink.has(c.column)) return error.ColumnNotFound,
        .scalar_comparison => |sc| {
            if (!sink.has(sc.col1_name)) return error.ColumnNotFound;
            if (sc.col2_name) |c2| if (!sink.has(c2)) return error.ColumnNotFound;
        },
        .binary => |b| {
            try whereExprColumns(a, b.left, col_map, names);
            try whereExprColumns(a, b.right, col_map, names);
        },
        .unary => |u| try whereExprColumns(a, u.expr, col_map, names),
    }
    if (failed) return error.OutOfMemory;
}

/// Whether `expr` has a value that may name a column, for bindColumns.
pub fn hasNamedValues(expr: Expression) bool {
    return switch (expr) {
        .comparison => |c| c.hasNames(),
        .binary => |b| hasNamedValues(b.left) or hasNamedValues(b.right),
        .unary => |u| hasNamedValues(u.expr),
        .scalar_comparison, .arith_comparison, .column_comparison => false,
    };
}

/// `expr` with each value that names a column made a comparison with that
/// column; a bare word that names none stays text. The parser cannot tell: it
/// runs before the header is read. `cols` has `index(name) ?usize`, by
/// lowercase name, and `isText(index) bool`. New nodes are made in `arena`
/// and share the rest with `expr`, which must outlive them.
pub fn bindColumns(arena: Allocator, expr: Expression, cols: anytype) !Expression {
    return switch (expr) {
        .comparison => |c| if (c.hasNames()) bindComparison(arena, c, cols) else expr,
        .binary => |b| bindJoin(arena, b.op, try bindColumns(arena, b.left, cols), try bindColumns(arena, b.right, cols)),
        .unary => |u| bindNot(arena, try bindColumns(arena, u.expr, cols)),
        .scalar_comparison, .arith_comparison, .column_comparison => expr,
    };
}

fn bindJoin(arena: Allocator, op: @FieldType(BinaryExpr, "op"), left: Expression, right: Expression) !Expression {
    const b = try arena.create(BinaryExpr);
    b.* = .{ .op = op, .left = left, .right = right };
    return .{ .binary = b };
}

fn bindNot(arena: Allocator, expr: Expression) !Expression {
    const u = try arena.create(UnaryExpr);
    u.* = .{ .expr = expr };
    return .{ .unary = u };
}

fn bindComparison(arena: Allocator, c: Comparison, cols: anytype) !Expression {
    if (c.in_values) |values| {
        // x IN ('a', y) is x IN ('a') OR x = y.
        var literals = std.ArrayListUnmanaged([]u8){};
        var named: ?Expression = null;
        for (values, c.in_kinds.?) |v, kind| {
            if (try bindValue(arena, c.column, .equal, v, kind, cols)) |e| {
                named = if (named) |n| try bindJoin(arena, .@"or", n, e) else e;
            } else try literals.append(arena, v);
        }
        var any = named orelse return .{ .comparison = c };
        if (literals.items.len > 0) {
            var rest = c;
            rest.in_values = literals.items;
            rest.in_kinds = null;
            rest.in_negate = false;
            any = try bindJoin(arena, .@"or", .{ .comparison = rest }, any);
        }
        return if (c.in_negate) bindNot(arena, any) else any;
    }
    if (c.operator == .between) {
        // x BETWEEN y AND 5 is x >= y AND x <= 5.
        const low = try bindValue(arena, c.column, .greater_equal, c.value, c.value_kind, cols);
        const high = try bindValue(arena, c.column, .less_equal, c.between_high.?, c.high_kind, cols);
        if (low == null and high == null) return .{ .comparison = c };
        return bindJoin(
            arena,
            .@"and",
            low orelse .{ .comparison = .{ .column = c.column, .operator = .greater_equal, .value = c.value, .numeric_value = c.numeric_value } },
            high orelse .{ .comparison = .{ .column = c.column, .operator = .less_equal, .value = c.between_high.?, .numeric_value = c.between_high_num } },
        );
    }
    return try bindValue(arena, c.column, c.operator, c.value, c.value_kind, cols) orelse .{ .comparison = c };
}

/// `column op value` when `value` names a column or is NULL, else null.
fn bindValue(arena: Allocator, column: []const u8, op: Operator, value: []const u8, kind: ValueKind, cols: anytype) !?Expression {
    if (kind == .literal) return null;
    const name = try arena.alloc(u8, value.len);
    normalizeHeaderName(name, value);
    const right = cols.index(name) orelse {
        if (std.mem.eql(u8, name, "null")) return .{ .column_comparison = .{
            .left = column,
            .right = name,
            .left_idx = 0,
            .right_idx = ColumnComparison.null_idx,
            .operator = op,
            .as_text = false,
        } };
        if (kind == .call) return error.UnsupportedWhereFunction;
        // A space or comma there means it was written `First Name` or [First Name].
        if (std.mem.indexOfAny(u8, value, &.{ ident_space, ident_comma }) != null) return error.ColumnNotFound;
        return null;
    };
    const left = cols.index(column) orelse return error.ColumnNotFound;
    return .{ .column_comparison = .{
        .left = column,
        .right = name,
        .left_idx = left,
        .right_idx = right,
        .operator = op,
        .as_text = cols.isText(left) and cols.isText(right),
    } };
}

pub fn compareValues(comp: Comparison, candidate: []const u8) bool {
    // IS NULL / IS NOT NULL
    if (comp.operator == .is_null) return candidate.len == 0;
    if (comp.operator == .is_not_null) return candidate.len != 0;
    // Empty field is NULL: no comparison against it is true, including != and
    // NOT IN. Callers that need the unknown state use isUnknown first.
    if (isUnknown(comp, candidate)) return false;

    // "col % divisor op value" (#119) — truncated remainder, sign follows the
    // dividend, matching SQL's % operator semantics (not Zig's @mod, which
    // follows the divisor's sign).
    if (comp.mod_divisor) |divisor| {
        const val = simd.parseFloatFast(candidate) catch return false;
        const expected = std.fmt.parseFloat(f64, comp.value) catch return false;
        const remainder = @rem(val, divisor);
        return switch (comp.operator) {
            .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => numMatch(comp.operator, remainder, expected),
            .like, .ilike, .between, .is_null, .is_not_null => unreachable,
        };
    }

    // IN (SELECT ...) / NOT IN (SELECT ...) resolved to a hash set (#124
    // follow-up): O(1) membership instead of in_values' O(n) scan below —
    // the two are mutually exclusive (a resolved subquery sets in_values_set
    // AND in_values together, see resolveInSubqueries in engine.zig, but
    // this check always wins when present since it's strictly faster).
    if (comp.in_values_set) |set| {
        return set.contains(candidate) != comp.in_negate;
    }

    // IN (...) / NOT IN (...) — check membership against the list of values
    if (comp.in_values) |vals| {
        for (vals) |v| {
            if (std.mem.eql(u8, candidate, v)) return !comp.in_negate;
        }
        return comp.in_negate;
    }

    // BETWEEN low AND high
    if (comp.operator == .between) {
        if (comp.numeric_value) |low| {
            const high = comp.between_high_num orelse return false;
            const val = simd.parseFloatFast(candidate) catch return false;
            return val >= low and val <= high;
        } else {
            const high = comp.between_high orelse return false;
            return std.mem.order(u8, candidate, comp.value) != .lt and
                std.mem.order(u8, candidate, high) != .gt;
        }
    }

    // LIKE / ILIKE are always string pattern matches — skip numeric path entirely
    if (comp.operator == .like) return matchLike(candidate, comp.value);
    if (comp.operator == .ilike) return matchILike(candidate, comp.value);

    if (comp.numeric_value) |expected| {
        // Try SIMD fast integer parsing first
        if (simd.parseIntFast(candidate)) |candidate_int| {
            const candidate_num: f64 = @floatFromInt(candidate_int);
            return switch (comp.operator) {
                .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => numMatch(comp.operator, candidate_num, expected),
                .like, .ilike, .between, .is_null, .is_not_null => unreachable, // handled above
            };
        } else |_| {
            // Fall back to standard float parsing for decimals or parse errors
            const candidate_num = simd.parseFloatFast(candidate) catch return false;
            return switch (comp.operator) {
                .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => numMatch(comp.operator, candidate_num, expected),
                .like, .ilike, .between, .is_null, .is_not_null => unreachable, // handled above
            };
        }
    }

    // Use SIMD for string equality checks
    if (comp.operator == .equal) {
        return simd.stringsEqualFast(candidate, comp.value);
    } else if (comp.operator == .not_equal) {
        return !simd.stringsEqualFast(candidate, comp.value);
    }

    // Fall back to standard comparison for ordered operators
    const cmp = std.mem.order(u8, candidate, comp.value);
    return switch (comp.operator) {
        .equal => cmp == .eq,
        .not_equal => cmp != .eq,
        .greater => cmp == .gt,
        .greater_equal => cmp == .gt or cmp == .eq,
        .less => cmp == .lt,
        .less_equal => cmp == .lt or cmp == .eq,
        .like => matchLike(candidate, comp.value),
        .ilike => matchILike(candidate, comp.value),
        .between, .is_null, .is_not_null => unreachable, // handled above
    };
}

test "parse simple query" {
    const allocator = std.testing.allocator;

    var query = try parse(allocator, "SELECT name, age FROM 'data.csv' WHERE age > 25 LIMIT 10");
    defer query.deinit();

    try std.testing.expect(!query.all_columns);
    try std.testing.expectEqual(@as(usize, 2), query.columns.len);
    try std.testing.expectEqualStrings("name", query.columns[0]);
    try std.testing.expectEqualStrings("age", query.columns[1]);
    try std.testing.expectEqualStrings("data.csv", query.file_path);
    try std.testing.expectEqual(@as(i32, 10), query.limit);
}

test "quoted literal compares as text for = and != but stays numeric for ranges (#301)" {
    const a = std.testing.allocator;
    var q1 = try parse(a, "SELECT id FROM 'c.csv' WHERE code = '007'");
    defer q1.deinit();
    try std.testing.expect(q1.where_expr.?.comparison.numeric_value == null);
    var q2 = try parse(a, "SELECT id FROM 'c.csv' WHERE code = 7");
    defer q2.deinit();
    try std.testing.expect(q2.where_expr.?.comparison.numeric_value != null);
    var q3 = try parse(a, "SELECT id FROM 'c.csv' WHERE salary > '50000'");
    defer q3.deinit();
    try std.testing.expect(q3.where_expr.?.comparison.numeric_value != null);
}

test "<> is != in WHERE and HAVING, and a malformed operator is an error" {
    const a = std.testing.allocator;
    const same = [_][]const u8{
        "SELECT id FROM 'c.csv' WHERE v {s} 1",
        "SELECT id FROM 'c.csv' WHERE k{s}'b'",
        "SELECT id FROM 'c.csv' WHERE v % 2 {s} 1",
        "SELECT id FROM 'c.csv' WHERE v + 1 {s} 2",
        "SELECT id FROM 'c.csv' WHERE DATEDIFF('day', d, e) {s} 3",
        "SELECT k, COUNT(*) FROM 'c.csv' GROUP BY k HAVING COUNT(*) {s} 2",
    };
    inline for (same) |tmpl| {
        const op = struct {
            fn of(q: Query) Operator {
                return switch (q.where_expr orelse q.having_expr.?) {
                    .comparison => |c| c.operator,
                    .arith_comparison => |c| c.operator,
                    .scalar_comparison => |c| c.operator,
                    else => unreachable,
                };
            }
        }.of;
        const at = comptime std.mem.indexOf(u8, tmpl, "{s}").?;
        var q = try parse(a, tmpl[0..at] ++ "<>" ++ tmpl[at + 3 ..]);
        defer q.deinit();
        try std.testing.expectEqual(Operator.not_equal, op(q));
        var ne = try parse(a, tmpl[0..at] ++ "!=" ++ tmpl[at + 3 ..]);
        defer ne.deinit();
        try std.testing.expectEqual(Operator.not_equal, op(ne));
    }
    for ([_][]const u8{ "v == 1", "v => 1", "v >< 1", "k =! 'b'" }) |cond| {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM 'c.csv' WHERE {s}", .{cond});
        defer a.free(sql);
        try std.testing.expectError(error.InvalidOperator, parse(a, sql));
    }
    // Quoted operator characters are a value.
    var q = try parse(a, "SELECT id FROM 'c.csv' WHERE k = '<>'");
    defer q.deinit();
    try std.testing.expectEqualStrings("<>", q.where_expr.?.comparison.value);
}

test "malformed WHERE with trailing content after quoted value errors (#163)" {
    const allocator = std.testing.allocator;

    try std.testing.expectError(
        error.UnterminatedQuotedValue,
        parse(allocator, "SELECT * FROM 'data.csv' WHERE name = 'x' IN (1,2)"),
    );
    try std.testing.expectError(
        error.UnterminatedQuotedValue,
        parse(allocator, "SELECT * FROM 'data.csv' WHERE name = 'x"),
    );

    // Well-formed quoted comparisons still parse fine.
    var query = try parse(allocator, "SELECT * FROM 'data.csv' WHERE name = 'x'");
    defer query.deinit();
}

test "parse() does not leak the partially-built Query on error (#174)" {
    const allocator = std.testing.allocator;

    // Fails deep in WHERE-clause parsing, well after columns/file_path/joins
    // are already populated on the Query — every field set before the
    // failure point must be freed by the top-level errdefer.
    try std.testing.expectError(
        error.InvalidExpression,
        parse(allocator, "SELECT a, b FROM 'data.csv' WHERE age ~~ 5"),
    );

    // Same, but with a JOIN already parsed before the WHERE clause fails —
    // exercises the file_path/alias hand-off path in the JOIN branch.
    try std.testing.expectError(
        error.InvalidExpression,
        parse(allocator, "SELECT * FROM 'a.csv' JOIN 'b.csv' ON a.id = b.id WHERE age ~~ 5"),
    );

    // Fails in GROUP BY parsing, after WHERE already succeeded.
    try std.testing.expectError(
        error.NegativeLimitNotAllowed,
        parse(allocator, "SELECT a FROM 'data.csv' WHERE age > 1 GROUP BY a LIMIT -1"),
    );
}

test "parse distinct aggregate query" {
    const allocator = std.testing.allocator;

    var query = try parse(allocator, "SELECT DISTINCT COUNT(*) FROM 'data.csv'");
    defer query.deinit();

    try std.testing.expect(query.distinct);
    try std.testing.expect(!query.all_columns);
    try std.testing.expectEqual(@as(usize, 1), query.columns.len);
    try std.testing.expectEqualStrings("COUNT(*)", query.columns[0]);
    try std.testing.expectEqualStrings("data.csv", query.file_path);
}

test "resolveClockKeywords: replaces keywords outside quotes only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const ts = try datetime.parseDateTime("2026-03-05 07:08:09");

    try std.testing.expectEqualStrings(
        "WHERE d >= '2026-03-05' AND t < '2026-03-05 07:08:09' OR u <= '2026-03-05 07:08:09'",
        try resolveClockKeywords(a, "WHERE d >= current_date AND t < NOW() OR u <= Current_Timestamp()", ts),
    );
    // Quoted text, longer identifiers, qualified names and a bare `now` column are left alone.
    const untouched = "WHERE a = 'now()' AND b = \"CURRENT_DATE\" AND `now()` > 1 AND [current_date] > 1 AND current_dates > 1 AND my_now() > 1 AND t.now() > 1 AND now > 1";
    try std.testing.expectEqualStrings(untouched, try resolveClockKeywords(a, untouched, ts));
}

test "parseAt: a quoted clock-keyword identifier in WHERE stays a column (#256)" {
    const a = std.testing.allocator;
    const ts = try datetime.parseDateTime("2026-03-05 07:08:09");
    var q = try parseAt(a, "SELECT id FROM 't.csv' WHERE \"current_date\" < '2024-06-01' AND d >= current_date", ts);
    defer q.deinit();
    const b = q.where_expr.?.binary;
    try std.testing.expectEqualStrings("current_date", b.left.comparison.column);
    try std.testing.expectEqualStrings("2024-06-01", b.left.comparison.value);
    try std.testing.expectEqualStrings("d", b.right.comparison.column);
    try std.testing.expectEqualStrings("2026-03-05", b.right.comparison.value);
}

test "parseAt: query keeps the instant it was parsed with" {
    const ts = try datetime.parseDateTime("2026-03-05 07:08:09");
    var q = try parseAt(std.testing.allocator, "SELECT id, NOW() FROM 'f.csv' WHERE d >= CURRENT_DATE", ts);
    defer q.deinit();
    try std.testing.expectEqual(ts, q.now_ts);
    try std.testing.expectEqualStrings("NOW()", q.columns[1]);
    try std.testing.expectEqualStrings("2026-03-05", q.where_expr.?.comparison.value);
}

test "a doubled single quote in a WHERE literal is one quote (#257)" {
    const allocator = std.testing.allocator;

    var eq = try parse(allocator, "SELECT id FROM 't.csv' WHERE s = 'it''s'");
    defer eq.deinit();
    try std.testing.expectEqualStrings("it's", eq.where_expr.?.comparison.value);

    var like = try parse(allocator, "SELECT id FROM 't.csv' WHERE s LIKE '%it''s%'");
    defer like.deinit();
    try std.testing.expectEqualStrings("%it's%", like.where_expr.?.comparison.value);

    var ilike = try parse(allocator, "SELECT id FROM 't.csv' WHERE s ILIKE 'IT''S'");
    defer ilike.deinit();
    try std.testing.expectEqualStrings("IT'S", ilike.where_expr.?.comparison.value);

    var in = try parse(allocator, "SELECT id FROM 't.csv' WHERE s IN ('a''b', 'c', '''')");
    defer in.deinit();
    const vals = in.where_expr.?.comparison.in_values.?;
    try std.testing.expectEqual(@as(usize, 3), vals.len);
    try std.testing.expectEqualStrings("a'b", vals[0]);
    try std.testing.expectEqualStrings("c", vals[1]);
    try std.testing.expectEqualStrings("'", vals[2]);

    var between = try parse(allocator, "SELECT id FROM 't.csv' WHERE s BETWEEN 'a''b' AND 'c''d'");
    defer between.deinit();
    try std.testing.expectEqualStrings("a'b", between.where_expr.?.comparison.value);
    try std.testing.expectEqualStrings("c'd", between.where_expr.?.comparison.between_high.?);

    // An empty literal and a double-quoted value are unchanged.
    var empty = try parse(allocator, "SELECT id FROM 't.csv' WHERE s != ''");
    defer empty.deinit();
    try std.testing.expectEqualStrings("", empty.where_expr.?.comparison.value);
    var dq = try parse(allocator, "SELECT id FROM 't.csv' WHERE s = \"a''b\"");
    defer dq.deinit();
    try std.testing.expectEqualStrings("a''b", dq.where_expr.?.comparison.value);
}

test "JOIN ON names either table first" {
    // "ON b.id = a.k" failed with JoinColumnNotFound: the engine looks the
    // left operand up in the tables before the JOIN and the right one in
    // the joined table. Equality is symmetric, so the parser swaps them.
    const allocator = std.testing.allocator;
    var q = try parse(allocator, "SELECT * FROM 'x.csv' a JOIN 'y.csv' b ON b.id = a.k JOIN 'z.csv' c ON C.id = b.id");
    defer q.deinit();
    try std.testing.expectEqualStrings("a.k", q.joins[0].left_col);
    try std.testing.expectEqualStrings("b.id", q.joins[0].right_col);
    try std.testing.expectEqualStrings("b.id", q.joins[1].left_col);
    try std.testing.expectEqualStrings("c.id", q.joins[1].right_col);
    // Already in order, or unqualified: unchanged.
    var q2 = try parse(allocator, "SELECT * FROM 'x.csv' a JOIN 'y.csv' b ON k = id");
    defer q2.deinit();
    try std.testing.expectEqualStrings("k", q2.joins[0].left_col);
    try std.testing.expectEqualStrings("id", q2.joins[0].right_col);
}
