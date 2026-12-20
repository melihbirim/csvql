const std = @import("std");
const Allocator = std.mem.Allocator;

/// Aggregate function types
pub const AggregateType = enum {
    count,
    count_distinct,
    sum,
    avg,
    min,
    max,
    // MIN/MAX over a text column: the smallest/largest string. The parser
    // never makes these; the engine turns min/max into them when a sample
    // of the column holds a value that is not a number.
    min_text,
    max_text,
    median,
    quantile, // QUANTILE(col, p): interpolated p-th quantile, p in [0, 1]
    mode, // MODE(col): most frequent non-empty value
    variance, // population variance (VAR_POP)
    stddev, // population standard deviation (STDDEV_POP)
    variance_samp, // sample variance (VAR_SAMP) — bare VARIANCE/VAR default (#110)
    stddev_samp, // sample standard deviation (STDDEV_SAMP) — bare STDDEV default (#110)
    group_concat, // GROUP_CONCAT(col [, 'sep']) — concatenate group values
};

/// Represents an aggregate function in SELECT
pub const AggregateFunc = struct {
    func_type: AggregateType,
    column: ?[]const u8, // null for COUNT(*)
    alias: []const u8, // Original expression
    sep: ?[]const u8 = null, // GROUP_CONCAT separator (allocator-owned); null otherwise
    quantile: f64 = 0.5, // QUANTILE fraction; unused by other aggregates

    pub fn deinit(self: AggregateFunc, allocator: Allocator) void {
        if (self.column) |col| {
            allocator.free(col);
        }
        if (self.sep) |s| allocator.free(s);
        allocator.free(self.alias);
    }
};

/// Parse an aggregate function expression
pub fn parseAggregateFunc(allocator: Allocator, expr: []const u8) !?AggregateFunc {
    const trimmed = std.mem.trim(u8, expr, &std.ascii.whitespace);

    // Check for aggregate function pattern: FUNC(column)
    const open_paren = std.mem.indexOf(u8, trimmed, "(") orelse return null;
    const close_paren = std.mem.lastIndexOf(u8, trimmed, ")") orelse return null;

    if (close_paren <= open_paren) return null;

    // Reject "COUNT(*) * 2", "SUM(x) + 1" etc: trailing content after the
    // call's closing paren means this isn't a bare aggregate call, and
    // silently ignoring the trailing arithmetic would return a wrong value
    // instead of erroring. Returning null here lets it fall through to the
    // regular-column path, which reports error.ArithmeticExpressionsNotSupported.
    if (std.mem.trim(u8, trimmed[close_paren + 1 ..], &std.ascii.whitespace).len != 0) return null;

    const func_name = std.mem.trim(u8, trimmed[0..open_paren], &std.ascii.whitespace);
    const column_part = std.mem.trim(u8, trimmed[open_paren + 1 .. close_paren], &std.ascii.whitespace);

    // Determine function type
    var func_type: AggregateType = undefined;
    const func_lower = try allocator.alloc(u8, func_name.len);
    defer allocator.free(func_lower);
    _ = std.ascii.lowerString(func_lower, func_name);

    if (std.mem.eql(u8, func_lower, "count")) {
        // COUNT(DISTINCT col) or COUNT(*) / COUNT(col)
        if (column_part.len >= 9 and std.ascii.eqlIgnoreCase(column_part[0..9], "DISTINCT ")) {
            func_type = .count_distinct;
        } else {
            func_type = .count;
        }
    } else if (std.mem.eql(u8, func_lower, "sum")) {
        func_type = .sum;
    } else if (std.mem.eql(u8, func_lower, "avg")) {
        func_type = .avg;
    } else if (std.mem.eql(u8, func_lower, "min")) {
        func_type = .min;
    } else if (std.mem.eql(u8, func_lower, "max")) {
        func_type = .max;
    } else if (std.mem.eql(u8, func_lower, "median")) {
        func_type = .median;
    } else if (std.mem.eql(u8, func_lower, "quantile")) {
        func_type = .quantile;
    } else if (std.mem.eql(u8, func_lower, "mode")) {
        func_type = .mode;
    } else if (std.mem.eql(u8, func_lower, "var_pop")) {
        func_type = .variance;
    } else if (std.mem.eql(u8, func_lower, "stddev_pop")) {
        func_type = .stddev;
    } else if (std.mem.eql(u8, func_lower, "variance") or std.mem.eql(u8, func_lower, "var_samp") or std.mem.eql(u8, func_lower, "var")) {
        // Bare VARIANCE defaults to sample (N-1), matching DuckDB/SQL-standard
        // convention — not population, despite the enum member name (#110).
        func_type = .variance_samp;
    } else if (std.mem.eql(u8, func_lower, "stddev") or std.mem.eql(u8, func_lower, "stddev_samp") or std.mem.eql(u8, func_lower, "std")) {
        func_type = .stddev_samp;
    } else if (std.mem.eql(u8, func_lower, "group_concat") or std.mem.eql(u8, func_lower, "string_agg")) {
        func_type = .group_concat;
    } else {
        return null;
    }

    // Handle column (or * for COUNT(*)); strip DISTINCT prefix if present
    var actual_column_part = column_part;
    if (func_type == .count_distinct) {
        // Strip "DISTINCT " prefix (9 chars) already verified above
        actual_column_part = std.mem.trim(u8, column_part[9..], &std.ascii.whitespace);
    }

    // GROUP_CONCAT(col [, 'sep']): the column is the first arg; the optional second
    // arg is the separator literal (default ",").
    var gc_sep: ?[]const u8 = null;
    if (func_type == .group_concat) {
        if (std.mem.indexOfScalar(u8, column_part, ',')) |c| {
            actual_column_part = std.mem.trim(u8, column_part[0..c], &std.ascii.whitespace);
            const sep_raw = std.mem.trim(u8, column_part[c + 1 ..], &std.ascii.whitespace);
            const sep_str = if (sep_raw.len >= 2 and sep_raw[0] == '\'' and sep_raw[sep_raw.len - 1] == '\'')
                sep_raw[1 .. sep_raw.len - 1]
            else
                sep_raw;
            gc_sep = try allocator.dupe(u8, sep_str);
        } else {
            gc_sep = try allocator.dupe(u8, ",");
        }
    }
    errdefer if (gc_sep) |s| allocator.free(s);

    // QUANTILE(col, p): p is a numeric literal in [0, 1].
    var quantile: f64 = 0.5;
    if (func_type == .quantile) {
        const c = std.mem.lastIndexOfScalar(u8, column_part, ',') orelse return error.InvalidQuery;
        actual_column_part = std.mem.trim(u8, column_part[0..c], &std.ascii.whitespace);
        const p_raw = std.mem.trim(u8, column_part[c + 1 ..], &std.ascii.whitespace);
        quantile = std.fmt.parseFloat(f64, p_raw) catch return error.InvalidQuery;
        if (!(quantile >= 0.0 and quantile <= 1.0)) return error.InvalidQuery;
    }

    // Only COUNT(*) has a meaning without a column; for these three the star
    // would otherwise yield an empty field and exit 0 (#254).
    if (std.mem.eql(u8, actual_column_part, "*") and
        (func_type == .median or func_type == .quantile or func_type == .mode))
        return error.InvalidQuery;

    const column = if (std.mem.eql(u8, actual_column_part, "*"))
        null
    else
        try allocator.dupe(u8, actual_column_part);

    return AggregateFunc{
        .func_type = func_type,
        .column = column,
        .alias = try allocator.dupe(u8, trimmed),
        .sep = gc_sep,
        .quantile = quantile,
    };
}

test "parse aggregate functions" {
    const allocator = std.testing.allocator;

    // COUNT(*)
    const count_star = try parseAggregateFunc(allocator, "COUNT(*)");
    try std.testing.expect(count_star != null);
    try std.testing.expectEqual(AggregateType.count, count_star.?.func_type);
    try std.testing.expect(count_star.?.column == null);
    count_star.?.deinit(allocator);

    // SUM(amount)
    const sum_func = try parseAggregateFunc(allocator, "SUM(amount)");
    try std.testing.expect(sum_func != null);
    try std.testing.expectEqual(AggregateType.sum, sum_func.?.func_type);
    try std.testing.expectEqualStrings("amount", sum_func.?.column.?);
    sum_func.?.deinit(allocator);

    // Not an aggregate
    const not_agg = try parseAggregateFunc(allocator, "name");
    try std.testing.expect(not_agg == null);
}

test "MEDIAN, QUANTILE and MODE reject the star form" {
    const allocator = std.testing.allocator;

    try std.testing.expectError(error.InvalidQuery, parseAggregateFunc(allocator, "MEDIAN(*)"));
    try std.testing.expectError(error.InvalidQuery, parseAggregateFunc(allocator, "MODE(*)"));
    try std.testing.expectError(error.InvalidQuery, parseAggregateFunc(allocator, "QUANTILE(*, 0.5)"));
    try std.testing.expectError(error.InvalidQuery, parseAggregateFunc(allocator, "median( * )"));

    // The column forms still parse.
    const median = (try parseAggregateFunc(allocator, "MEDIAN(a)")).?;
    defer median.deinit(allocator);
    try std.testing.expectEqualStrings("a", median.column.?);
}
