/// scalar.zig — Scalar function evaluation for SELECT columns.
///
/// Supports: UPPER, LOWER, TRIM, REVERSE, LENGTH, SUBSTR/SUBSTRING,
///           ABS, SIGN, CEIL, FLOOR, MOD, COALESCE, CAST(col AS type), REPLACE,
///           SPLIT_PART, GREATEST, LEAST, LPAD, RPAD, SQRT, POWER/POW, LN, LOG,
///           EXP, TRUNC, NULLIF, IFNULL,
///           LTRIM, RTRIM, LEFT, RIGHT, REPEAT, POSITION, INSTR,
///           CURRENT_DATE, NOW, CURRENT_TIMESTAMP
///
/// Usage:
///   1. Call tryParseScalar(expr, column_map, allocator) at query setup time to
///      get a ScalarSpec.
///   2. Call eval(spec, record, arena) per row in the hot loop; arena is reset
///      after each row so allocations are free-list amortized.
///   3. Use OutputColSpec + evalOutputCol for unified column projection.
const std = @import("std");
const Allocator = std.mem.Allocator;
const datetime = @import("datetime.zig");
const arith = @import("arith.zig");
const csv_mod = @import("csv.zig");
const sql_text = @import("sql_text.zig");
const parser = @import("parser.zig");
const Literal = sql_text.Literal;

// ──────────────────────────────────────────────────────────────────────────────
// Public types
// ──────────────────────────────────────────────────────────────────────────────

/// A parsed scalar function applied to a single CSV column.
pub const ScalarSpec = union(enum) {
    upper: usize, // UPPER(col)
    lower: usize, // LOWER(col)
    trim: usize, // TRIM(col)
    reverse: usize, // REVERSE(col)
    length: usize, // LENGTH(col) — returns character count as string
    substr: SubstrArgs, // SUBSTR(col, start[, len]) — 1-based SQL semantics
    ltrim: usize, // LTRIM(col) — trim whitespace on the left only
    rtrim: usize, // RTRIM(col) — trim whitespace on the right only
    left: CountArgs, // LEFT(col, n) — first n bytes; negative n drops the last |n|
    right: CountArgs, // RIGHT(col, n) — last n bytes; negative n drops the first |n|
    repeat: CountArgs, // REPEAT(col, n) — n copies; n <= 0, or a result over max_repeat_bytes, is empty
    position: PositionArgs, // POSITION('sub' IN col) / INSTR(col, 'sub') — 1-based byte index, 0 when absent
    lpad: PadArgs, // LPAD(col, len[, pad]) — pad on the left, default pad is a space
    rpad: PadArgs, // RPAD(col, len[, pad]) — pad on the right, default pad is a space
    abs: usize, // ABS(col)
    sign: usize, // SIGN(col)
    ceil: usize, // CEIL(col)
    floor: usize, // FLOOR(col)
    mod_op: ModArgs, // MOD(col, divisor)
    math: MathArgs, // SQRT, POWER/POW, LN, LOG, EXP, TRUNC
    coalesce: CoalesceArgs, // COALESCE(col, fallback_literal); IFNULL is the two-argument form
    nullif: NullifArgs, // NULLIF(col, literal) — empty when the field equals the literal
    cast_int: usize, // CAST(col AS INTEGER/BIGINT)
    cast_float: usize, // CAST(col AS FLOAT/REAL/NUMERIC/DECIMAL)
    cast_text: usize, // CAST(col AS TEXT/VARCHAR/CHAR/STRING) — identity
    datediff: DatediffArgs, // DATEDIFF(unit, start_col, end_col)
    dateadd: DateaddArgs, // DATEADD(unit, amount, date_col)
    extract: ExtractArgs, // EXTRACT(part FROM date_col)
    strftime: StrftimeArgs, // STRFTIME('fmt', date_col) (#133)
    round_op: RoundArgs, // ROUND(col[, digits])
    replace: ReplaceArgs, // REPLACE(col, 'from', 'to') — replace all occurrences
    split_part: SplitPartArgs, // SPLIT_PART(col, 'delim', n) — n-th field (1-based)
    greatest: ConcatArgs, // GREATEST(a, b, ...) — row-wise max, columns and/or literals (#134)
    least: ConcatArgs, // LEAST(a, b, ...) — row-wise min, columns and/or literals (#134)
    concat: ConcatArgs, // CONCAT(a, b, ...) — column refs and/or string literals
    nested: NestedArgs, // UPPER(TRIM(col)) etc — one level of function composition (#120)
    case_when: CaseWhenArgs, // bare CASE WHEN ... THEN ... ELSE ... END (#105)
    is_null_check: IsNullArgs, // col IS NULL / col IS NOT NULL as a SELECT expression
    clock: []const u8, // CURRENT_DATE / NOW() / CURRENT_TIMESTAMP, resolved once per query (#202); owned
    arith: *arith.Expr, // price * qty, (a + b) / 2; owned

    pub const ReplaceArgs = struct {
        col_idx: usize,
        from: Literal,
        to: Literal,
    };

    pub const SplitPartArgs = struct {
        col_idx: usize,
        delim: Literal,
        n: usize, // 1-based field index
    };

    pub const SubstrArgs = struct {
        col_idx: usize,
        start: i32, // 1-based; negative = count from end
        len: ?i32, // null = to end of string; negative = before `start`
    };

    pub const CountArgs = struct {
        col_idx: usize,
        n: i64,
    };

    pub const PositionArgs = struct {
        col_idx: usize,
        needle: Literal,
    };

    pub const PadArgs = struct {
        col_idx: usize,
        target_len: usize,
        pad: Literal, // defaults to " " when omitted
    };

    pub const ModArgs = struct {
        col_idx: usize,
        divisor: f64,
    };

    /// The floating-point math functions. A result that is NaN or infinite
    /// (SQRT of a negative, LN/LOG of zero or a negative, an overflowing
    /// EXP/POWER) is NULL, so it is written as an empty field.
    pub const MathArgs = struct {
        pub const Func = enum { sqrt, power, ln, log, exp, trunc };

        col_idx: usize,
        func: Func,
        /// POWER: the exponent. LOG: the base (10 for the one-argument form).
        param: f64 = 0,

        pub fn apply(self: MathArgs, x: f64) f64 {
            return switch (self.func) {
                .sqrt => @sqrt(x),
                .power => std.math.pow(f64, x, self.param),
                .ln => @log(x),
                .log => if (self.param == 10)
                    @log10(x)
                else if (self.param == 2)
                    @log2(x)
                else
                    @log(x) / @log(self.param),
                .exp => @exp(x),
                .trunc => @trunc(x),
            };
        }
    };

    pub const NullifArgs = struct {
        col_idx: usize,
        /// A quoted literal: compared byte for byte.
        literal: Literal,
        /// Set for a bare numeric literal: the field is compared as a number
        /// instead, so `NULLIF(age, 30)` also matches `30.0`.
        numeric: ?f64,
    };

    /// Inline fixed-size buffer — no heap allocation. Supports up to 8 column args.
    pub const CoalesceArgs = struct {
        cols_buf: [8]usize = undefined,
        cols_len: usize,
        fallback: Literal,

        pub fn cols(self: *const CoalesceArgs) []const usize {
            return self.cols_buf[0..self.cols_len];
        }

        pub fn colsMut(self: *CoalesceArgs) []usize {
            return self.cols_buf[0..self.cols_len];
        }
    };

    pub const DatediffArgs = struct {
        unit: []const u8, // 'second', 'minute', 'hour', 'day', 'week', 'month', 'year'
        start_col: usize,
        end_col: usize,
    };

    pub const DateaddArgs = struct {
        unit: []const u8,
        amount: i32,
        date_col: usize,
    };

    pub const ExtractArgs = struct {
        part: []const u8, // 'year', 'month', 'day', 'hour', 'minute', 'second'
        date_col: usize,
    };

    pub const StrftimeArgs = struct {
        fmt: Literal, // e.g. "%Y-%m"
        date_col: usize,
    };

    pub const RoundArgs = struct {
        col_idx: usize,
        digits: u8, // number of decimal places (0 = round to integer)
    };

    /// THEN/ELSE branch value for a bare CASE WHEN (issue #105): a quoted
    /// string literal, a bare numeric literal, a column reference, or any
    /// other scalar expression such as UPPER(s) or NOW() (#258).
    pub const CaseValue = union(enum) {
        string_lit: Literal,
        numeric_lit: f64,
        col_idx: usize,
        scalar: *const ScalarSpec,
        null_lit, // ELSE NULL, or no ELSE

        pub fn deinit(self: CaseValue, allocator: Allocator) void {
            switch (self) {
                .scalar => |s| {
                    const inner = @constCast(s);
                    inner.deinit(allocator);
                    allocator.destroy(inner);
                },
                .string_lit => |l| l.deinit(allocator),
                .numeric_lit, .col_idx, .null_lit => {},
            }
        }
    };

    pub const CaseOp = enum { eq, ne, gt, ge, lt, le };

    /// One CONCAT argument: either a column reference or a string literal.
    pub const ConcatPart = union(enum) {
        col_idx: usize,
        literal: Literal,
    };

    /// Up to 8 args for CONCAT.
    pub const ConcatArgs = struct {
        parts_buf: [8]ConcatPart = undefined,
        parts_len: usize,

        pub fn parts(self: *const ConcatArgs) []const ConcatPart {
            return self.parts_buf[0..self.parts_len];
        }

        pub fn deinit(self: *const ConcatArgs, allocator: Allocator) void {
            for (self.parts()) |p| if (p == .literal) p.literal.deinit(allocator);
        }
    };

    /// UPPER(TRIM(col)) etc: outer is one of the plain single-arg string
    /// functions, inner is any other ScalarSpec evaluated first against the
    /// same record. Heap-allocated (query-lifetime allocator) since ScalarSpec
    /// can't hold itself by value.
    pub const NestedArgs = struct {
        pub const OuterFn = enum { upper, lower, trim, reverse, length };
        outer_fn: OuterFn,
        inner: *const ScalarSpec,
    };

    pub const IsNullArgs = struct {
        col_idx: usize,
        negate: bool, // true = IS NOT NULL
    };

    /// A bare `CASE WHEN col op value THEN a ELSE b END` in a plain SELECT
    /// column (not wrapped in an aggregate — that path is parseCaseAggCall
    /// in engine.zig, numeric-only). Single condition, no AND/OR/nesting,
    /// same scope the aggregate version already supports.
    pub const CaseWhenArgs = struct {
        cond_col_idx: usize,
        op: CaseOp,
        rhs_numeric: ?f64, // set when the WHEN condition's RHS is numeric
        rhs_string: ?Literal, // set when the WHEN condition's RHS is a string literal
        then_val: CaseValue,
        else_val: CaseValue,
        /// Text the literal slices point into when the caller built it
        /// (engine.parseCaseWithAggCondition's rewritten CASE); freed on deinit.
        owned_text: ?[]const u8 = null,
    };

    /// Return the primary column index this spec operates on.
    pub fn colIdx(self: ScalarSpec) usize {
        return switch (self) {
            .upper, .lower, .trim, .ltrim, .rtrim, .reverse, .length, .abs, .sign, .ceil, .floor, .cast_int, .cast_float, .cast_text => |i| i,
            .substr => |a| a.col_idx,
            .left, .right, .repeat => |a| a.col_idx,
            .position => |a| a.col_idx,
            .lpad, .rpad => |a| a.col_idx,
            .mod_op => |a| a.col_idx,
            .math => |a| a.col_idx,
            .coalesce => |a| a.cols()[0],
            .nullif => |a| a.col_idx,
            .datediff => |a| a.start_col, // return first column
            .dateadd => |a| a.date_col,
            .extract => |a| a.date_col,
            .strftime => |a| a.date_col,
            .round_op => |a| a.col_idx,
            .replace => |a| a.col_idx,
            .split_part => |a| a.col_idx,
            .greatest, .least => |a| for (a.parts()) |p| {
                if (p == .col_idx) break p.col_idx;
            } else 0,
            .case_when => |a| a.cond_col_idx,
            .is_null_check => |a| a.col_idx,
            .concat => |a| for (a.parts()) |p| {
                if (p == .col_idx) break p.col_idx;
            } else 0,
            .nested => |a| a.inner.colIdx(),
            .clock => 0,
            .arith => |e| e.firstCol(),
        };
    }

    /// Whether DuckDB types this function's result as text (VARCHAR), so
    /// ORDER BY compares it as a string: `'10' < '100' < '9'`. `is_text` is
    /// text_columns.sample's answer for the input columns. String functions,
    /// CAST AS VARCHAR and STRFTIME are text; LENGTH, math and CAST AS a
    /// number are not; COALESCE, NULLIF, GREATEST, LEAST and CASE take the
    /// type of their arguments, any text one making the result text.
    pub fn resultIsText(self: ScalarSpec, is_text: []const bool) bool {
        const colText = struct {
            fn f(it: []const bool, c: usize) bool {
                return c < it.len and it[c];
            }
        }.f;
        const litText = struct {
            fn f(s: []const u8) bool {
                return !csv_mod.sniffsAsNumber(s);
            }
        }.f;
        return switch (self) {
            .upper, .lower, .trim, .ltrim, .rtrim, .reverse, .cast_text => true,
            .substr, .left, .right, .repeat, .lpad, .rpad, .replace, .split_part, .concat => true,
            .strftime, .dateadd, .clock => true,
            .length, .position, .abs, .sign, .ceil, .floor, .mod_op, .math => false,
            .cast_int, .cast_float, .datediff, .extract, .round_op, .arith, .is_null_check => false,
            .coalesce => |a| for (a.cols()) |c| {
                if (colText(is_text, c)) break true;
            } else litText(a.fallback.text),
            .nullif => |a| colText(is_text, a.col_idx),
            .greatest, .least => |a| for (a.parts()) |p| switch (p) {
                .col_idx => |c| if (colText(is_text, c)) break true,
                .literal => |l| if (litText(l.text)) break true,
            } else false,
            .nested => |a| a.outer_fn != .length,
            .case_when => |a| caseValueText(a.then_val, is_text) or caseValueText(a.else_val, is_text),
        };
    }

    fn caseValueText(v: CaseValue, is_text: []const bool) bool {
        return switch (v) {
            .string_lit => true,
            .numeric_lit, .null_lit => false,
            .col_idx => |c| c < is_text.len and is_text[c],
            .scalar => |s| s.resultIsText(is_text),
        };
    }

    /// Release query-lifetime allocations owned by this spec.
    pub fn deinit(self: *ScalarSpec, allocator: Allocator) void {
        switch (self.*) {
            .nested => |args| {
                const inner = @constCast(args.inner);
                inner.deinit(allocator);
                allocator.destroy(inner);
            },
            .clock => |text| allocator.free(text),
            .arith => |e| e.deinit(allocator),
            .position => |a| a.needle.deinit(allocator),
            .lpad, .rpad => |a| a.pad.deinit(allocator),
            .replace => |a| {
                a.from.deinit(allocator);
                a.to.deinit(allocator);
            },
            .split_part => |a| a.delim.deinit(allocator),
            .coalesce => |a| a.fallback.deinit(allocator),
            .nullif => |a| a.literal.deinit(allocator),
            .strftime => |a| a.fmt.deinit(allocator),
            .concat, .greatest, .least => |a| a.deinit(allocator),
            .case_when => |a| {
                a.then_val.deinit(allocator);
                a.else_val.deinit(allocator);
                if (a.rhs_string) |r| r.deinit(allocator);
                if (a.owned_text) |txt| allocator.free(txt);
            },
            else => {},
        }
    }
};

/// A SELECT output column: either a direct field pass-through or a scalar transform.
pub const OutputColSpec = union(enum) {
    column: usize,
    scalar: ScalarSpec,

    pub fn deinit(self: *OutputColSpec, allocator: Allocator) void {
        switch (self.*) {
            .scalar => |*spec| spec.deinit(allocator),
            .column => {},
        }
    }
};

/// What a SELECT list without aggregates puts out.
pub const OutputColumns = struct {
    /// A column of the file or a function of the row.
    specs: []const OutputColSpec,
    names: []const []const u8,

    /// `header` as the file has it, `column_map` its names in lower case.
    /// A column without an alias keeps the name it has in the file, however
    /// the query spells it, as in DuckDB. Allocated from `a`, an arena.
    pub fn init(a: Allocator, query: parser.Query, header: []const []const u8, column_map: std.StringHashMap(usize)) !OutputColumns {
        var n = if (query.all_columns) header.len else query.columns.len;
        for (query.columns) |col| {
            if (std.mem.eql(u8, col, "*")) n += header.len - 1;
        }
        const specs = try a.alloc(OutputColSpec, n);
        const names = try a.alloc([]const u8, n);
        if (query.all_columns) {
            for (specs, names, header, 0..) |*spec, *name, h, i| {
                spec.* = .{ .column = i };
                name.* = std.mem.trim(u8, h, " \t\r\n"); // trim header whitespace (#101)
            }
            return .{ .specs = specs, .names = names };
        }
        var i: usize = 0;
        for (query.columns) |col| {
            if (std.mem.eql(u8, col, "*")) { // beside other items
                for (header, 0..) |h, c| {
                    specs[i + c] = .{ .column = c };
                    names[i + c] = std.mem.trim(u8, h, " \t\r\n");
                }
                i += header.len;
                continue;
            }
            const item = sql_text.splitAlias(col);
            if (try tryParseScalarAt(item.expr, column_map, a, query.now_ts)) |function| {
                specs[i] = .{ .scalar = function };
                names[i] = item.alias orelse item.expr;
            } else {
                const idx = column_map.get(try std.ascii.allocLowerString(a, item.expr)) orelse return columnLookupError(item.expr);
                specs[i] = .{ .column = idx };
                names[i] = item.alias orelse std.mem.trim(u8, header[idx], " \t\r\n");
            }
            i += 1;
        }
        return .{ .specs = specs, .names = names };
    }
};

/// A bare column lookup failed. If `expr` looks like an arithmetic expression
/// (`amt*2`, `price/100`) rather than a real column name, say so instead of
/// the misleading ColumnNotFound — csvql doesn't evaluate SELECT-list
/// arithmetic today, and "column not found" reads like a typo in the schema.
pub fn columnLookupError(expr: []const u8) anyerror {
    for (expr) |c| {
        if (c == '*' or c == '/') return error.ArithmeticExpressionsNotSupported;
    }
    return error.ColumnNotFound;
}

// ──────────────────────────────────────────────────────────────────────────────
// Parsing
// ──────────────────────────────────────────────────────────────────────────────

/// Try to parse `expr` (alias already stripped) as a scalar function call.
/// Returns null  — not a scalar function (caller should try plain column lookup).
/// Returns spec  — parsed scalar function.
/// Returns error — function recognised but column/args invalid.
///
/// `column_map` maps lowercase column names to CSV field indices.
/// `allocator`  is used only for temporary lowercase buffers; nothing is retained.
pub fn tryParseScalar(
    expr: []const u8,
    column_map: std.StringHashMap(usize),
    allocator: Allocator,
) !?ScalarSpec {
    return tryParseScalarAt(expr, column_map, allocator, std.time.timestamp());
}

/// `tryParseScalar` with the instant CURRENT_DATE, NOW() and CURRENT_TIMESTAMP
/// resolve to, as Unix seconds (UTC). Queries pass `Query.now_ts` so every
/// expression in one query sees the same instant.
/// Not inferred: CASE branches parse recursively through tryParseScalarAt
/// (#258), and arith.parse already resolves to the global set.
pub const ParseError = anyerror;

pub fn tryParseScalarAt(
    expr: []const u8,
    column_map: std.StringHashMap(usize),
    allocator: Allocator,
    now_ts: i64,
) ParseError!?ScalarSpec {
    const t = std.mem.trim(u8, expr, &std.ascii.whitespace);

    // A column named current_date or current_timestamp wins over the clock
    // (#256); CURRENT_DATE() with parentheses is always the clock.
    if (datetime.matchClockKeyword(t)) |m| {
        if (m.len == t.len and try resolveCol(t, column_map, allocator) == null) {
            var buf: [19]u8 = undefined;
            const text = try datetime.formatClock(&buf, m.kind, now_ts);
            return .{ .clock = try allocator.dupe(u8, text) };
        }
    }

    // col IS NULL / col IS NOT NULL as a SELECT expression has no wrapping
    // parens either, so it must be checked before the paren-based dispatch.
    if (sql_text.indexOfOutsideQuotes(t, " is not null")) |idx| {
        const cidx = try resolveCol(t[0..idx], column_map, allocator) orelse return error.ColumnNotFound;
        return .{ .is_null_check = .{ .col_idx = cidx, .negate = true } };
    }
    if (sql_text.indexOfOutsideQuotes(t, " is null")) |idx| {
        const cidx = try resolveCol(t[0..idx], column_map, allocator) orelse return error.ColumnNotFound;
        return .{ .is_null_check = .{ .col_idx = cidx, .negate = false } };
    }

    // Bare CASE WHEN has no parens at all, so it must be checked before the
    // paren-based dispatch below rejects it outright (#105).
    if (std.ascii.startsWithIgnoreCase(t, "case")) {
        if (try tryParseCaseWhen(t, column_map, allocator, now_ts)) |args| {
            return .{ .case_when = args };
        }
        // "CASE WHEN ..." that did not parse is unsupported CASE syntax, not a
        // missing column (#258). A column named case_id still falls through.
        if (std.ascii.startsWithIgnoreCase(t, "case when ")) return error.UnsupportedCaseExpression;
        return null;
    }

    // price * qty, (a + b) / 2: an operator outside parens, unless the whole
    // text is a column whose name contains one ("unit-price").
    if (arith.hasTopLevelOp(t) and try resolveCol(t, column_map, allocator) == null) {
        return .{ .arith = try arith.parse(allocator, t, column_map) };
    }

    // Must have balanced parens: '(' somewhere and ')' as last non-whitespace char.
    const open = std.mem.indexOf(u8, t, "(") orelse return null;
    if (t[t.len - 1] != ')') return null;

    const func_raw = std.mem.trim(u8, t[0..open], &std.ascii.whitespace);
    const args_str = std.mem.trim(u8, t[open + 1 .. t.len - 1], &std.ascii.whitespace);

    // Lowercase function name (stack buffer for names ≤64 chars)
    var fn_buf: [64]u8 = undefined;
    if (func_raw.len > fn_buf.len) return null;
    const fn_lower = std.ascii.lowerString(fn_buf[0..func_raw.len], func_raw);

    // ── Single-argument functions ──────────────────────────────────────────
    const single_arg_fn = std.mem.eql(u8, fn_lower, "upper") or
        std.mem.eql(u8, fn_lower, "lower") or
        std.mem.eql(u8, fn_lower, "trim") or
        std.mem.eql(u8, fn_lower, "ltrim") or
        std.mem.eql(u8, fn_lower, "rtrim") or
        std.mem.eql(u8, fn_lower, "reverse") or
        std.mem.eql(u8, fn_lower, "length") or
        std.mem.eql(u8, fn_lower, "abs") or
        std.mem.eql(u8, fn_lower, "sign") or
        std.mem.eql(u8, fn_lower, "ceil") or
        std.mem.eql(u8, fn_lower, "ceiling") or
        std.mem.eql(u8, fn_lower, "floor");

    if (single_arg_fn) {
        // Nested call, e.g. LOWER(TRIM(col)) (#120) — args_str itself is a
        // function call rather than a bare column, which resolveCol rejects
        // outright (it treats any '(' in the arg as invalid). Parse the
        // inner expression recursively and compose, restricted to the four
        // outer functions that only need a string in, string out.
        if (std.mem.indexOf(u8, args_str, "(") != null) {
            const outer_fn: ScalarSpec.NestedArgs.OuterFn = if (std.mem.eql(u8, fn_lower, "upper"))
                .upper
            else if (std.mem.eql(u8, fn_lower, "lower"))
                .lower
            else if (std.mem.eql(u8, fn_lower, "trim"))
                .trim
            else if (std.mem.eql(u8, fn_lower, "reverse"))
                .reverse
            else if (std.mem.eql(u8, fn_lower, "length"))
                .length
            else
                return error.NestedFunctionNotSupported;
            var inner_spec = try tryParseScalarAt(args_str, column_map, allocator, now_ts) orelse
                return error.ColumnNotFound;
            errdefer inner_spec.deinit(allocator);
            const inner_ptr = try allocator.create(ScalarSpec);
            inner_ptr.* = inner_spec;
            return .{ .nested = .{ .outer_fn = outer_fn, .inner = inner_ptr } };
        }
        const cidx = try resolveCol(args_str, column_map, allocator) orelse
            return error.ColumnNotFound;
        if (std.mem.eql(u8, fn_lower, "upper")) return .{ .upper = cidx };
        if (std.mem.eql(u8, fn_lower, "lower")) return .{ .lower = cidx };
        if (std.mem.eql(u8, fn_lower, "trim")) return .{ .trim = cidx };
        if (std.mem.eql(u8, fn_lower, "ltrim")) return .{ .ltrim = cidx };
        if (std.mem.eql(u8, fn_lower, "rtrim")) return .{ .rtrim = cidx };
        if (std.mem.eql(u8, fn_lower, "reverse")) return .{ .reverse = cidx };
        if (std.mem.eql(u8, fn_lower, "length")) return .{ .length = cidx };
        if (std.mem.eql(u8, fn_lower, "abs")) return .{ .abs = cidx };
        if (std.mem.eql(u8, fn_lower, "sign")) return .{ .sign = cidx };
        if (std.mem.eql(u8, fn_lower, "ceil") or std.mem.eql(u8, fn_lower, "ceiling")) return .{ .ceil = cidx };
        if (std.mem.eql(u8, fn_lower, "floor")) return .{ .floor = cidx };
    }

    // ── SUBSTR / SUBSTRING ─────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "substr") or std.mem.eql(u8, fn_lower, "substring")) {
        // Split by first comma (col, start[, len])
        const comma1 = std.mem.indexOfScalar(u8, args_str, ',') orelse return null;
        const col_str = std.mem.trim(u8, args_str[0..comma1], &std.ascii.whitespace);
        const rest = std.mem.trim(u8, args_str[comma1 + 1 ..], &std.ascii.whitespace);

        const cidx = try resolveCol(col_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        const comma2 = std.mem.indexOfScalar(u8, rest, ',');
        const start_str = if (comma2) |c| std.mem.trim(u8, rest[0..c], &std.ascii.whitespace) else rest;
        const len_str: ?[]const u8 = if (comma2) |c| std.mem.trim(u8, rest[c + 1 ..], &std.ascii.whitespace) else null;

        const start = std.fmt.parseInt(i32, start_str, 10) catch return null;
        const len: ?i32 = if (len_str) |ls|
            std.fmt.parseInt(i32, ls, 10) catch return null
        else
            null;

        return .{ .substr = .{ .col_idx = cidx, .start = start, .len = len } };
    }

    // ── LEFT / RIGHT(col, n) ───────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "left") or std.mem.eql(u8, fn_lower, "right")) {
        // Exactly two arguments, the second an integer literal.
        const comma = std.mem.indexOfScalar(u8, args_str, ',') orelse return error.InvalidQuery;
        const col_str = std.mem.trim(u8, args_str[0..comma], &std.ascii.whitespace);
        const n_str = std.mem.trim(u8, args_str[comma + 1 ..], &std.ascii.whitespace);
        const n = std.fmt.parseInt(i64, n_str, 10) catch return error.InvalidQuery;
        const cidx = try resolveCol(col_str, column_map, allocator) orelse
            return error.ColumnNotFound;
        if (std.mem.eql(u8, fn_lower, "left")) return .{ .left = .{ .col_idx = cidx, .n = n } };
        return .{ .right = .{ .col_idx = cidx, .n = n } };
    }

    // ── REPEAT(col, n) ─────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "repeat")) {
        const parts = try splitTwoArgs(args_str);
        const n = std.fmt.parseInt(i64, parts[1], 10) catch return error.InvalidQuery;
        const cidx = try resolveCol(parts[0], column_map, allocator) orelse
            return error.ColumnNotFound;
        return .{ .repeat = .{ .col_idx = cidx, .n = n } };
    }

    // ── INSTR(col, 'sub') and POSITION('sub' IN col) ───────────────────────
    if (std.mem.eql(u8, fn_lower, "instr")) {
        const parts = try splitTwoArgs(args_str);
        if (!sql_text.isQuoted(parts[1])) return error.InvalidQuery;
        const cidx = try resolveCol(parts[0], column_map, allocator) orelse
            return error.ColumnNotFound;
        return .{ .position = .{ .col_idx = cidx, .needle = (try Literal.parse(allocator, parts[1])).? } };
    }
    if (std.mem.eql(u8, fn_lower, "position")) {
        if (args_str.len < 2 or args_str[0] != '\'') return error.InvalidQuery;
        const close = sql_text.closingQuote(args_str, 1) orelse return error.InvalidQuery;
        const rest = std.mem.trim(u8, args_str[close + 1 ..], &std.ascii.whitespace);
        if (rest.len < 3 or !std.ascii.eqlIgnoreCase(rest[0..2], "in") or !std.ascii.isWhitespace(rest[2]))
            return error.InvalidQuery;
        const cidx = try resolveCol(rest[2..], column_map, allocator) orelse
            return error.ColumnNotFound;
        return .{ .position = .{ .col_idx = cidx, .needle = (try Literal.parse(allocator, args_str[0 .. close + 1])).? } };
    }

    // ── LPAD / RPAD(col, len[, pad]) ────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "lpad") or std.mem.eql(u8, fn_lower, "rpad")) {
        const comma1 = std.mem.indexOfScalar(u8, args_str, ',') orelse return null;
        const col_str = std.mem.trim(u8, args_str[0..comma1], &std.ascii.whitespace);
        const rest = std.mem.trim(u8, args_str[comma1 + 1 ..], &std.ascii.whitespace);

        const cidx = try resolveCol(col_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        const comma2 = std.mem.indexOfScalar(u8, rest, ',');
        const len_str = if (comma2) |c| std.mem.trim(u8, rest[0..c], &std.ascii.whitespace) else rest;
        const target_len = std.fmt.parseInt(usize, len_str, 10) catch return null;

        const pad: Literal = if (comma2) |c|
            try Literal.parse(allocator, std.mem.trim(u8, rest[c + 1 ..], &std.ascii.whitespace)) orelse return null
        else
            .{ .text = " " };

        if (std.mem.eql(u8, fn_lower, "lpad"))
            return .{ .lpad = .{ .col_idx = cidx, .target_len = target_len, .pad = pad } };
        return .{ .rpad = .{ .col_idx = cidx, .target_len = target_len, .pad = pad } };
    }

    // ── REPLACE(col, 'from', 'to') ─────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "replace")) {
        var args = sql_text.ArgIterator.init(args_str);
        const cidx = try resolveCol(args.next().?, column_map, allocator) orelse
            return error.ColumnNotFound;
        const from = try Literal.parse(allocator, args.next() orelse return null) orelse return null;
        var keep = false;
        defer if (!keep) from.deinit(allocator);
        if (from.text.len == 0) return null; // empty search would be a no-op / infinite
        const to = try Literal.parse(allocator, args.next() orelse return null) orelse return null;
        if (args.next() != null) {
            to.deinit(allocator);
            return null;
        }
        keep = true;
        return .{ .replace = .{ .col_idx = cidx, .from = from, .to = to } };
    }

    // ── SPLIT_PART(col, 'delim', n) ────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "split_part")) {
        var args = sql_text.ArgIterator.init(args_str);
        const cidx = try resolveCol(args.next().?, column_map, allocator) orelse
            return error.ColumnNotFound;
        const delim_str = args.next() orelse return null;
        const n = std.fmt.parseInt(usize, args.next() orelse return null, 10) catch return null;
        if (n == 0 or args.next() != null) return null; // SPLIT_PART is 1-based
        const delim = try Literal.parse(allocator, delim_str) orelse return null;
        if (delim.text.len == 0) return null;
        return .{ .split_part = .{ .col_idx = cidx, .delim = delim, .n = n } };
    }

    // ── GREATEST / LEAST(a, b, ...) — columns and/or numeric literals (#134) ─
    if (std.mem.eql(u8, fn_lower, "greatest") or std.mem.eql(u8, fn_lower, "least")) {
        var v = ScalarSpec.ConcatArgs{ .parts_len = 0 };
        var keep = false;
        defer if (!keep) v.deinit(allocator);
        var args = sql_text.ArgIterator.init(args_str);
        while (args.next()) |arg| {
            if (arg.len == 0) continue;
            if (v.parts_len >= v.parts_buf.len) return error.TooManyArgs;
            v.parts_buf[v.parts_len] = if (try Literal.parse(allocator, arg)) |lit|
                .{ .literal = lit }
            else if (try resolveCol(arg, column_map, allocator)) |cidx|
                .{ .col_idx = cidx }
            else if (std.fmt.parseFloat(f64, arg)) |_|
                // Bare numeric literal, e.g. GREATEST(age, 30). Only
                // numeric — an unquoted non-numeric, non-column token
                // (likely a typo) still errors instead of silently
                // becoming a literal string.
                .{ .literal = .{ .text = arg } }
            else |_|
                return error.ColumnNotFound;
            v.parts_len += 1;
        }
        if (v.parts_len < 2) return null;
        keep = true;
        return if (std.mem.eql(u8, fn_lower, "greatest")) .{ .greatest = v } else .{ .least = v };
    }

    // ── CONCAT(a, b, ...) — column refs and/or 'string' literals ────────────
    if (std.mem.eql(u8, fn_lower, "concat")) {
        var v = ScalarSpec.ConcatArgs{ .parts_len = 0 };
        var keep = false;
        defer if (!keep) v.deinit(allocator);
        var args = sql_text.ArgIterator.init(args_str);
        while (args.next()) |arg| {
            if (arg.len == 0) continue;
            if (v.parts_len >= v.parts_buf.len) return error.TooManyArgs;
            v.parts_buf[v.parts_len] = if (try Literal.parse(allocator, arg)) |lit|
                .{ .literal = lit }
            else
                .{ .col_idx = try resolveCol(arg, column_map, allocator) orelse return error.ColumnNotFound };
            v.parts_len += 1;
        }
        if (v.parts_len < 1) return null;
        keep = true;
        return .{ .concat = v };
    }

    // ── MOD ────────────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "mod")) {
        const comma = std.mem.indexOfScalar(u8, args_str, ',') orelse return null;
        const col_str = std.mem.trim(u8, args_str[0..comma], &std.ascii.whitespace);
        const div_str = std.mem.trim(u8, args_str[comma + 1 ..], &std.ascii.whitespace);

        const cidx = try resolveCol(col_str, column_map, allocator) orelse
            return error.ColumnNotFound;
        const divisor = std.fmt.parseFloat(f64, div_str) catch return null;

        return .{ .mod_op = .{ .col_idx = cidx, .divisor = divisor } };
    }

    // ── SQRT / LN / EXP / TRUNC / LOG / POWER ──────────────────────────────
    if (parseMathFunc(fn_lower)) |func| {
        switch (func) {
            .sqrt, .ln, .exp, .trunc => {
                const cidx = try resolveCol(args_str, column_map, allocator) orelse
                    return error.ColumnNotFound;
                return .{ .math = .{ .col_idx = cidx, .func = func } };
            },
            .log => {
                // LOG(x) is base 10; LOG(base, x) takes a numeric literal base.
                const comma = std.mem.indexOfScalar(u8, args_str, ',') orelse {
                    const cidx = try resolveCol(args_str, column_map, allocator) orelse
                        return error.ColumnNotFound;
                    return .{ .math = .{ .col_idx = cidx, .func = .log, .param = 10 } };
                };
                const base_str = std.mem.trim(u8, args_str[0..comma], &std.ascii.whitespace);
                const col_str = std.mem.trim(u8, args_str[comma + 1 ..], &std.ascii.whitespace);
                const base = std.fmt.parseFloat(f64, base_str) catch return null;
                if (!(base > 0) or base == 1 or !std.math.isFinite(base)) return error.InvalidQuery;
                const cidx = try resolveCol(col_str, column_map, allocator) orelse
                    return error.ColumnNotFound;
                return .{ .math = .{ .col_idx = cidx, .func = .log, .param = base } };
            },
            .power => {
                const comma = std.mem.indexOfScalar(u8, args_str, ',') orelse return null;
                const col_str = std.mem.trim(u8, args_str[0..comma], &std.ascii.whitespace);
                const exp_str = std.mem.trim(u8, args_str[comma + 1 ..], &std.ascii.whitespace);
                const cidx = try resolveCol(col_str, column_map, allocator) orelse
                    return error.ColumnNotFound;
                const exponent = std.fmt.parseFloat(f64, exp_str) catch return null;
                return .{ .math = .{ .col_idx = cidx, .func = .power, .param = exponent } };
            },
        }
    }

    // ── ROUND ──────────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "round")) {
        // ROUND(col) or ROUND(col, digits)
        const comma = std.mem.indexOfScalar(u8, args_str, ',');
        const col_str = std.mem.trim(u8, if (comma) |c| args_str[0..c] else args_str, &std.ascii.whitespace);
        const digits: u8 = if (comma) |c| blk: {
            const d_str = std.mem.trim(u8, args_str[c + 1 ..], &std.ascii.whitespace);
            const d = std.fmt.parseInt(u8, d_str, 10) catch return null;
            break :blk d;
        } else 0;

        const cidx = try resolveCol(col_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        return .{ .round_op = .{ .col_idx = cidx, .digits = digits } };
    }

    // ── COALESCE ───────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "coalesce")) {
        var args = ScalarSpec.CoalesceArgs{ .cols_len = 0, .fallback = .{ .text = "" } };
        var keep = false;
        defer if (!keep) args.fallback.deinit(allocator);

        var it = sql_text.ArgIterator.init(args_str);
        while (it.next()) |arg| {
            if (try Literal.parse(allocator, arg)) |lit| {
                args.fallback.deinit(allocator);
                args.fallback = lit;
            } else if (std.fmt.parseFloat(f64, arg)) |_| {
                // Bare numeric literal fallback, e.g. COALESCE(a, 999) (#109).
                args.fallback.deinit(allocator);
                args.fallback = .{ .text = arg };
            } else |_| {
                if (args.cols_len >= args.cols_buf.len) return error.TooManyArgs;
                const cidx = try resolveCol(arg, column_map, allocator) orelse
                    return error.ColumnNotFound;
                args.cols_buf[args.cols_len] = cidx;
                args.cols_len += 1;
            }
        }

        if (args.cols_len == 0) return null;
        keep = true;
        return .{ .coalesce = args };
    }

    // ── IFNULL(col, fallback) — COALESCE with exactly two arguments ────────
    if (std.mem.eql(u8, fn_lower, "ifnull")) {
        const parts = try splitTwoArgs(args_str);
        var args = ScalarSpec.CoalesceArgs{ .cols_len = 1, .fallback = .{ .text = "" } };
        // COALESCE tries its columns before the fallback whatever their order
        // in the call, so a literal first argument would silently change the
        // result. Require the column first.
        args.cols_buf[0] = try resolveCol(parts[0], column_map, allocator) orelse
            return error.ColumnNotFound;
        const second = parts[1];
        if (try Literal.parse(allocator, second)) |lit| {
            args.fallback = lit;
        } else if (std.fmt.parseFloat(f64, second)) |_| {
            args.fallback = .{ .text = second };
        } else |_| {
            args.cols_buf[1] = try resolveCol(second, column_map, allocator) orelse
                return error.ColumnNotFound;
            args.cols_len = 2;
        }
        return .{ .coalesce = args };
    }

    // ── NULLIF(col, literal) ───────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "nullif")) {
        const parts = try splitTwoArgs(args_str);
        const cidx = try resolveCol(parts[0], column_map, allocator) orelse
            return error.ColumnNotFound;
        const lit = parts[1];
        if (try Literal.parse(allocator, lit)) |text| {
            return .{ .nullif = .{ .col_idx = cidx, .literal = text, .numeric = null } };
        }
        // An unquoted token must be a finite number; anything else is more
        // likely a mistyped column or a forgotten quote than a literal.
        const n = std.fmt.parseFloat(f64, lit) catch return error.InvalidQuery;
        if (!std.math.isFinite(n)) return error.InvalidQuery;
        return .{ .nullif = .{ .col_idx = cidx, .literal = .{ .text = lit }, .numeric = n } };
    }

    // ── CAST ───────────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "cast")) {
        // Expect: col AS type
        const as_idx = std.ascii.indexOfIgnoreCase(args_str, " AS ") orelse return null;
        const col_str = std.mem.trim(u8, args_str[0..as_idx], &std.ascii.whitespace);
        const type_raw = std.mem.trim(u8, args_str[as_idx + 4 ..], &std.ascii.whitespace);

        const cidx = try resolveCol(col_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        var type_buf: [32]u8 = undefined;
        const tlen = @min(type_raw.len, type_buf.len);
        const type_lower = std.ascii.lowerString(type_buf[0..tlen], type_raw[0..tlen]);

        if (std.mem.startsWith(u8, type_lower, "int") or
            std.mem.eql(u8, type_lower, "bigint") or
            std.mem.eql(u8, type_lower, "smallint") or
            std.mem.eql(u8, type_lower, "tinyint"))
            return .{ .cast_int = cidx };

        if (std.mem.startsWith(u8, type_lower, "float") or
            std.mem.startsWith(u8, type_lower, "double") or
            std.mem.startsWith(u8, type_lower, "real") or
            std.mem.startsWith(u8, type_lower, "numeric") or
            std.mem.startsWith(u8, type_lower, "decimal"))
            return .{ .cast_float = cidx };

        if (std.mem.startsWith(u8, type_lower, "text") or
            std.mem.startsWith(u8, type_lower, "varchar") or
            std.mem.startsWith(u8, type_lower, "char") or
            std.mem.startsWith(u8, type_lower, "string") or
            std.mem.startsWith(u8, type_lower, "nvar"))
            return .{ .cast_text = cidx };

        return null; // unknown type — fall through to column lookup
    }

    // ── DATEDIFF ───────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "datediff")) {
        // DATEDIFF(unit, start_col, end_col)
        // Split by commas
        var parts = std.mem.splitScalar(u8, args_str, ',');
        const unit_raw = std.mem.trim(u8, parts.next() orelse return null, &std.ascii.whitespace);
        const start_str = std.mem.trim(u8, parts.next() orelse return null, &std.ascii.whitespace);
        const end_str = std.mem.trim(u8, parts.next() orelse return null, &std.ascii.whitespace);

        // Strip quotes from unit string
        const unit = if (unit_raw.len >= 2 and unit_raw[0] == '\'' and unit_raw[unit_raw.len - 1] == '\'')
            unit_raw[1 .. unit_raw.len - 1]
        else
            unit_raw;

        const start_col = try resolveCol(start_str, column_map, allocator) orelse
            return error.ColumnNotFound;
        const end_col = try resolveCol(end_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        return .{ .datediff = .{ .unit = unit, .start_col = start_col, .end_col = end_col } };
    }

    // ── DATEADD ────────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "dateadd")) {
        // DATEADD(unit, amount, date_col)
        var parts = std.mem.splitScalar(u8, args_str, ',');
        const unit_raw = std.mem.trim(u8, parts.next() orelse return null, &std.ascii.whitespace);
        const amount_str = std.mem.trim(u8, parts.next() orelse return null, &std.ascii.whitespace);
        const date_str = std.mem.trim(u8, parts.next() orelse return null, &std.ascii.whitespace);

        // Strip quotes from unit string
        const unit = if (unit_raw.len >= 2 and unit_raw[0] == '\'' and unit_raw[unit_raw.len - 1] == '\'')
            unit_raw[1 .. unit_raw.len - 1]
        else
            unit_raw;

        const amount = std.fmt.parseInt(i32, amount_str, 10) catch return null;
        const date_col = try resolveCol(date_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        return .{ .dateadd = .{ .unit = unit, .amount = amount, .date_col = date_col } };
    }

    // ── EXTRACT ────────────────────────────────────────────────────────────
    if (std.mem.eql(u8, fn_lower, "extract")) {
        // EXTRACT(part FROM date_col)
        const from_idx = std.ascii.indexOfIgnoreCase(args_str, " FROM ") orelse return null;
        const part_raw = std.mem.trim(u8, args_str[0..from_idx], &std.ascii.whitespace);
        const date_str = std.mem.trim(u8, args_str[from_idx + 6 ..], &std.ascii.whitespace);

        const date_col = try resolveCol(date_str, column_map, allocator) orelse
            return error.ColumnNotFound;

        return .{ .extract = .{ .part = part_raw, .date_col = date_col } };
    }

    // ── STRFTIME('fmt', date_col) (#133), or DuckDB's STRFTIME(date_col, 'fmt')
    if (std.mem.eql(u8, fn_lower, "strftime")) {
        const a = try strftimeArgs(allocator, args_str);
        errdefer a.fmt.deinit(allocator);
        const date_col = try resolveCol(a.col, column_map, allocator) orelse
            return error.ColumnNotFound;
        return .{ .strftime = .{ .fmt = a.fmt, .date_col = date_col } };
    }

    return null; // not a recognized scalar function
}

/// Parse a bare `CASE WHEN col op value THEN a ELSE b END` (no outer
/// aggregate wrapper — that's parseCaseAggCall in engine.zig). `t` is
/// already known to start with "CASE" (case-insensitive).
/// Single condition, no AND/OR/nesting — same scope as the aggregate version.
fn tryParseCaseWhen(t: []const u8, column_map: std.StringHashMap(usize), allocator: Allocator, now_ts: i64) !?ScalarSpec.CaseWhenArgs {
    const parts = sql_text.CaseParts.parse(t) orelse return null;
    const cond_str = parts.cond;

    // Condition: "<col> <op> <value>" — single comparison, matching the
    // aggregate CASE WHEN's scope. Find the operator by scanning for the
    // longest match first so ">=" doesn't get cut short as ">".
    const Op = struct { text: []const u8, op: ScalarSpec.CaseOp };
    const ops = [_]Op{
        .{ .text = "!=", .op = .ne },
        .{ .text = "<>", .op = .ne },
        .{ .text = ">=", .op = .ge },
        .{ .text = "<=", .op = .le },
        .{ .text = "=", .op = .eq },
        .{ .text = ">", .op = .gt },
        .{ .text = "<", .op = .lt },
    };
    var found_op: ?ScalarSpec.CaseOp = null;
    var op_pos: usize = 0;
    var op_len: usize = 0;
    for (ops) |o| {
        if (std.mem.indexOf(u8, cond_str, o.text)) |pos| {
            if (found_op == null or pos < op_pos) {
                found_op = o.op;
                op_pos = pos;
                op_len = o.text.len;
            }
        }
    }
    const op = found_op orelse return null;
    const cond_col_str = std.mem.trim(u8, cond_str[0..op_pos], &std.ascii.whitespace);
    const rhs_str = std.mem.trim(u8, cond_str[op_pos + op_len ..], &std.ascii.whitespace);

    const cond_col_idx = try resolveCol(cond_col_str, column_map, allocator) orelse
        return error.ColumnNotFound;

    var rhs_numeric: ?f64 = null;
    var rhs_string: ?Literal = null;
    if (try Literal.parse(allocator, rhs_str)) |lit| {
        rhs_string = lit;
    } else if (std.fmt.parseFloat(f64, rhs_str)) |v| {
        rhs_numeric = v;
    } else |_| if (datetime.matchClockKeyword(rhs_str)) |m| {
        // WHEN s < NOW(): the clock becomes a string literal, same as in WHERE (#258).
        if (m.len != rhs_str.len) return null;
        var buf: [19]u8 = undefined;
        rhs_string = .{ .text = try allocator.dupe(u8, try datetime.formatClock(&buf, m.kind, now_ts)), .owned = true };
    } else {
        return null; // unrecognized RHS — not a column ref, matches aggregate CASE's scope
    }
    errdefer if (rhs_string) |r| r.deinit(allocator);

    const then_val = try parseCaseValue(parts.then, column_map, allocator, now_ts);
    errdefer then_val.deinit(allocator);
    const else_val = try parseCaseValue(parts.@"else", column_map, allocator, now_ts);

    return ScalarSpec.CaseWhenArgs{
        .cond_col_idx = cond_col_idx,
        .op = op,
        .rhs_numeric = rhs_numeric,
        .rhs_string = rhs_string,
        .then_val = then_val,
        .else_val = else_val,
    };
}

/// THEN/ELSE branch: quoted string literal, numeric literal, column reference,
/// or any scalar expression (UPPER(s), NOW(), a nested CASE) (#258).
fn parseCaseValue(s: []const u8, column_map: std.StringHashMap(usize), allocator: Allocator, now_ts: i64) !ScalarSpec.CaseValue {
    if (std.ascii.eqlIgnoreCase(s, "NULL")) return .null_lit;
    if (try Literal.parse(allocator, s)) |lit| return .{ .string_lit = lit };
    if (std.fmt.parseFloat(f64, s)) |v| {
        return .{ .numeric_lit = v };
    } else |_| {}
    if (try resolveCol(s, column_map, allocator)) |idx| return .{ .col_idx = idx };
    var spec = (try tryParseScalarAt(s, column_map, allocator, now_ts)) orelse return error.ColumnNotFound;
    errdefer spec.deinit(allocator);
    const boxed = try allocator.create(ScalarSpec);
    boxed.* = spec;
    return .{ .scalar = boxed };
}

// ──────────────────────────────────────────────────────────────────────────────
// Evaluation
// ──────────────────────────────────────────────────────────────────────────────

/// Evaluate a scalar spec against a CSV record row.
/// Transformations that produce new strings (UPPER, LOWER, numeric formatting)
/// allocate from `arena`; the caller is responsible for resetting the arena
/// between rows to bound memory usage.
pub fn eval(spec: ScalarSpec, record: []const []const u8, arena: Allocator) []const u8 {
    switch (spec) {
        .upper => |cidx| {
            const v = field(record, cidx);
            if (v.len == 0) return v;
            const buf = arena.alloc(u8, v.len) catch return v;
            return std.ascii.upperString(buf, v);
        },
        .lower => |cidx| {
            const v = field(record, cidx);
            if (v.len == 0) return v;
            const buf = arena.alloc(u8, v.len) catch return v;
            return std.ascii.lowerString(buf, v);
        },
        .trim => |cidx| {
            return std.mem.trim(u8, field(record, cidx), &std.ascii.whitespace);
        },
        .ltrim => |cidx| return std.mem.trimLeft(u8, field(record, cidx), &std.ascii.whitespace),
        .rtrim => |cidx| return std.mem.trimRight(u8, field(record, cidx), &std.ascii.whitespace),
        .left => |args| return leftBytes(field(record, args.col_idx), args.n),
        .right => |args| return rightBytes(field(record, args.col_idx), args.n),
        .repeat => |args| return repeatBytes(field(record, args.col_idx), args.n, arena),
        .position => |args| {
            const v = field(record, args.col_idx);
            if (v.len == 0) return v; // an empty field is NULL
            const pos = if (std.mem.indexOf(u8, v, args.needle.text)) |i| i + 1 else 0;
            const buf = arena.alloc(u8, 20) catch return "0";
            return std.fmt.bufPrint(buf, "{d}", .{pos}) catch "0";
        },
        .reverse => |cidx| {
            const v = field(record, cidx);
            if (v.len == 0) return v;
            const buf = arena.alloc(u8, v.len) catch return v;
            if (!std.unicode.utf8ValidateSlice(v)) {
                @memcpy(buf, v);
                std.mem.reverse(u8, buf);
                return buf;
            }
            var src_end = v.len;
            var dst_start: usize = 0;
            while (src_end > 0) {
                var src_start = src_end - 1;
                while (src_start > 0 and v[src_start] & 0xc0 == 0x80) {
                    src_start -= 1;
                }
                const codepoint = v[src_start..src_end];
                @memcpy(buf[dst_start .. dst_start + codepoint.len], codepoint);
                dst_start += codepoint.len;
                src_end = src_start;
            }
            return buf;
        },
        .replace => |args| {
            const v = field(record, args.col_idx);
            const from = args.from.text;
            const to = args.to.text;
            if (from.len == 0 or std.mem.indexOf(u8, v, from) == null) return v;
            const size = std.mem.replacementSize(u8, v, from, to);
            const buf = arena.alloc(u8, size) catch return v;
            _ = std.mem.replace(u8, v, from, to, buf);
            return buf;
        },
        .split_part => |args| {
            const v = field(record, args.col_idx);
            var it = std.mem.splitSequence(u8, v, args.delim.text);
            var i: usize = 1;
            while (it.next()) |part| : (i += 1) {
                if (i == args.n) return part;
            }
            return "";
        },
        .nested => |args| {
            const inner_val = eval(args.inner.*, record, arena);
            const inner_rec: [1][]const u8 = .{inner_val};
            return switch (args.outer_fn) {
                .upper => eval(.{ .upper = 0 }, &inner_rec, arena),
                .lower => eval(.{ .lower = 0 }, &inner_rec, arena),
                .trim => eval(.{ .trim = 0 }, &inner_rec, arena),
                .reverse => eval(.{ .reverse = 0 }, &inner_rec, arena),
                .length => eval(.{ .length = 0 }, &inner_rec, arena),
            };
        },
        .clock => |text| return text,
        .arith => |e| {
            const v = e.eval(record) orelse return "";
            const buf = arena.alloc(u8, 32) catch return "";
            return fmtArith(buf, v);
        },
        .is_null_check => |args| {
            const is_null = field(record, args.col_idx).len == 0;
            const result = if (args.negate) !is_null else is_null;
            return if (result) "true" else "false";
        },
        .greatest => |args| {
            var vals: [8][]const u8 = undefined;
            for (args.parts(), 0..) |p, idx| {
                vals[idx] = switch (p) {
                    .col_idx => |ci| field(record, ci),
                    .literal => |lit| lit.text,
                };
            }
            return pickExtremeValues(vals[0..args.parts().len], true);
        },
        .least => |args| {
            var vals: [8][]const u8 = undefined;
            for (args.parts(), 0..) |p, idx| {
                vals[idx] = switch (p) {
                    .col_idx => |ci| field(record, ci),
                    .literal => |lit| lit.text,
                };
            }
            return pickExtremeValues(vals[0..args.parts().len], false);
        },
        .concat => |args| {
            var total: usize = 0;
            for (args.parts()) |p| {
                total += switch (p) {
                    .col_idx => |ci| field(record, ci).len,
                    .literal => |lit| lit.text.len,
                };
            }
            const buf = arena.alloc(u8, total) catch return "";
            var off: usize = 0;
            for (args.parts()) |p| {
                const s = switch (p) {
                    .col_idx => |ci| field(record, ci),
                    .literal => |lit| lit.text,
                };
                @memcpy(buf[off .. off + s.len], s);
                off += s.len;
            }
            return buf;
        },
        .length => |cidx| {
            const v = field(record, cidx);
            // An empty field is NULL (what IS NULL / COUNT(col) / COALESCE
            // all treat it as), and NULL has no length — propagate it
            // instead of reporting 0, which is a real length and would turn
            // a missing value into a present one. Every other scalar
            // function here already short-circuits empty this way; LENGTH
            // was the sole outlier. See #147.
            if (v.len == 0) return v;
            const buf = arena.alloc(u8, 20) catch return "0";
            return std.fmt.bufPrint(buf, "{d}", .{v.len}) catch "0";
        },
        .substr => |args| return substrBytes(field(record, args.col_idx), args.start, args.len),
        .lpad => |args| return padTo(field(record, args.col_idx), args.target_len, args.pad.text, true, arena),
        .rpad => |args| return padTo(field(record, args.col_idx), args.target_len, args.pad.text, false, arena),
        .abs => |cidx| {
            const v = field(record, cidx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            const buf = arena.alloc(u8, 32) catch return v;
            return fmtNum(buf, @abs(n));
        },
        .sign => |cidx| {
            const v = field(record, cidx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            return if (n < 0) "-1" else if (n > 0) "1" else "0";
        },
        .ceil => |cidx| {
            const v = field(record, cidx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            const buf = arena.alloc(u8, 32) catch return v;
            return fmtFloat(buf, @ceil(n));
        },
        .floor => |cidx| {
            const v = field(record, cidx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            const buf = arena.alloc(u8, 32) catch return v;
            return fmtFloat(buf, @floor(n));
        },
        .mod_op => |args| {
            const v = field(record, args.col_idx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            const buf = arena.alloc(u8, 32) catch return v;
            return fmtNum(buf, @mod(n, args.divisor));
        },
        .math => |args| {
            const v = field(record, args.col_idx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            const buf = arena.alloc(u8, 32) catch return v;
            return fmtMath(buf, args.apply(n));
        },
        .coalesce => |args| {
            for (args.cols()) |cidx| {
                const v = field(record, cidx);
                if (std.mem.trim(u8, v, &std.ascii.whitespace).len > 0) return v;
            }
            return args.fallback.text;
        },
        .nullif => |args| {
            const v = field(record, args.col_idx);
            if (args.numeric) |want| {
                const n = std.fmt.parseFloat(f64, std.mem.trim(u8, v, &std.ascii.whitespace)) catch return v;
                return if (n == want) "" else v;
            }
            return if (std.mem.eql(u8, v, args.literal.text)) "" else v;
        },
        .cast_int => |cidx| {
            const v = field(record, cidx);
            const n = std.fmt.parseInt(i64, v, 10) catch n: {
                const f = std.fmt.parseFloat(f64, v) catch return v;
                // Past 64 bits, infinite or not a number: as it is.
                if (!(@abs(f) < 0x1p63)) return v;
                break :n @as(i64, @intFromFloat(f));
            };
            const buf = arena.alloc(u8, 32) catch return v;
            return std.fmt.bufPrint(buf, "{d}", .{n}) catch v;
        },
        .cast_float => |cidx| {
            const v = field(record, cidx);
            _ = std.fmt.parseFloat(f64, v) catch return v; // validate; return original if ok (no-op)
            return v;
        },
        .cast_text => |cidx| {
            return field(record, cidx);
        },
        .datediff => |args| {
            const start_val = field(record, args.start_col);
            const end_val = field(record, args.end_col);

            // Parse both dates
            const start_ts = datetime.parseDateTime(start_val) catch return "0";
            const end_ts = datetime.parseDateTime(end_val) catch return "0";

            // Calculate difference based on unit
            const diff_seconds = end_ts - start_ts;
            const result: f64 = if (std.ascii.eqlIgnoreCase(args.unit, "second"))
                @floatFromInt(diff_seconds)
            else if (std.ascii.eqlIgnoreCase(args.unit, "minute"))
                @as(f64, @floatFromInt(diff_seconds)) / 60.0
            else if (std.ascii.eqlIgnoreCase(args.unit, "hour"))
                @as(f64, @floatFromInt(diff_seconds)) / 3600.0
            else if (std.ascii.eqlIgnoreCase(args.unit, "day"))
                @as(f64, @floatFromInt(diff_seconds)) / 86400.0
            else if (std.ascii.eqlIgnoreCase(args.unit, "week"))
                @as(f64, @floatFromInt(diff_seconds)) / 604800.0
            else if (std.ascii.eqlIgnoreCase(args.unit, "month"))
                @as(f64, @floatFromInt(diff_seconds)) / 2592000.0 // approximate: 30 days
            else if (std.ascii.eqlIgnoreCase(args.unit, "year"))
                @as(f64, @floatFromInt(diff_seconds)) / 31536000.0 // 365 days
            else
                0.0;

            const buf = arena.alloc(u8, 32) catch return "0";
            return fmtNum(buf, result);
        },
        .dateadd => |args| {
            const date_val = field(record, args.date_col);
            const base_ts = datetime.parseDateTime(date_val) catch return date_val;

            // Add amount based on unit
            const seconds_to_add: i64 = if (std.ascii.eqlIgnoreCase(args.unit, "second"))
                args.amount
            else if (std.ascii.eqlIgnoreCase(args.unit, "minute"))
                @as(i64, args.amount) * 60
            else if (std.ascii.eqlIgnoreCase(args.unit, "hour"))
                @as(i64, args.amount) * 3600
            else if (std.ascii.eqlIgnoreCase(args.unit, "day"))
                @as(i64, args.amount) * 86400
            else if (std.ascii.eqlIgnoreCase(args.unit, "week"))
                @as(i64, args.amount) * 604800
            else if (std.ascii.eqlIgnoreCase(args.unit, "month"))
                @as(i64, args.amount) * 2592000 // approximate: 30 days
            else if (std.ascii.eqlIgnoreCase(args.unit, "year"))
                @as(i64, args.amount) * 31536000 // 365 days
            else
                0;

            const new_ts = base_ts + seconds_to_add;
            return datetime.formatDateTime(arena, new_ts) catch date_val;
        },
        .round_op => |args| {
            const v = field(record, args.col_idx);
            const n = std.fmt.parseFloat(f64, v) catch return v;
            const buf = arena.alloc(u8, 64) catch return v;
            if (args.digits == 0) {
                const rounded = @round(n);
                return std.fmt.bufPrint(buf, "{d}", .{@as(i64, @intFromFloat(rounded))}) catch v;
            }
            // Shift, round, shift back
            const factor = std.math.pow(f64, 10.0, @as(f64, @floatFromInt(args.digits)));
            const rounded = @round(n * factor) / factor;
            return switch (args.digits) {
                1 => std.fmt.bufPrint(buf, "{d:.1}", .{rounded}) catch v,
                2 => std.fmt.bufPrint(buf, "{d:.2}", .{rounded}) catch v,
                3 => std.fmt.bufPrint(buf, "{d:.3}", .{rounded}) catch v,
                4 => std.fmt.bufPrint(buf, "{d:.4}", .{rounded}) catch v,
                5 => std.fmt.bufPrint(buf, "{d:.5}", .{rounded}) catch v,
                6 => std.fmt.bufPrint(buf, "{d:.6}", .{rounded}) catch v,
                7 => std.fmt.bufPrint(buf, "{d:.7}", .{rounded}) catch v,
                8 => std.fmt.bufPrint(buf, "{d:.8}", .{rounded}) catch v,
                else => std.fmt.bufPrint(buf, "{d:.9}", .{rounded}) catch v,
            };
        },
        .extract => |args| {
            const date_val = field(record, args.date_col);
            const ts = datetime.parseDateTime(date_val) catch return "0";
            const dt = datetime.DateTime.fromTimestamp(ts);

            const result: i64 = if (std.ascii.eqlIgnoreCase(args.part, "year"))
                dt.year
            else if (std.ascii.eqlIgnoreCase(args.part, "month"))
                dt.month
            else if (std.ascii.eqlIgnoreCase(args.part, "day"))
                dt.day
            else if (std.ascii.eqlIgnoreCase(args.part, "hour"))
                dt.hour
            else if (std.ascii.eqlIgnoreCase(args.part, "minute"))
                dt.minute
            else if (std.ascii.eqlIgnoreCase(args.part, "second"))
                dt.second
            else
                0;

            const buf = arena.alloc(u8, 32) catch return "0";
            return std.fmt.bufPrint(buf, "{d}", .{result}) catch "0";
        },
        .strftime => |args| {
            const date_val = field(record, args.date_col);
            var stack_buf: [64]u8 = undefined;
            const formatted = datetime.applyStrftime(args.fmt.text, date_val, &stack_buf);
            const buf = arena.alloc(u8, formatted.len) catch return "";
            @memcpy(buf, formatted);
            return buf;
        },
        .case_when => |args| {
            const fv = field(record, args.cond_col_idx);
            var matches = false;
            if (args.rhs_numeric) |threshold| {
                const val = std.fmt.parseFloat(f64, fv) catch {
                    return resolveCaseValue(args.else_val, record, arena);
                };
                matches = switch (args.op) {
                    .eq => val == threshold,
                    .ne => val != threshold,
                    .gt => val > threshold,
                    .ge => val >= threshold,
                    .lt => val < threshold,
                    .le => val <= threshold,
                };
            } else if (args.rhs_string) |lit| {
                // Byte order, same as WHERE on two strings: right for ISO dates.
                const ord = std.mem.order(u8, fv, lit.text);
                matches = switch (args.op) {
                    .eq => ord == .eq,
                    .ne => ord != .eq,
                    .gt => ord == .gt,
                    .ge => ord != .lt,
                    .lt => ord == .lt,
                    .le => ord != .gt,
                };
            }
            return resolveCaseValue(if (matches) args.then_val else args.else_val, record, arena);
        },
    }
}

fn resolveCaseValue(v: ScalarSpec.CaseValue, record: []const []const u8, arena: Allocator) []const u8 {
    return switch (v) {
        .string_lit => |s| s.text,
        .col_idx => |idx| field(record, idx),
        .numeric_lit => |n| blk: {
            const buf = arena.alloc(u8, 32) catch break :blk "";
            break :blk fmtNum(buf, n);
        },
        .scalar => |sp| eval(sp.*, record, arena),
        .null_lit => "",
    };
}

/// Evaluate an OutputColSpec (direct pass-through or scalar transform).
pub fn evalOutputCol(spec: OutputColSpec, record: []const []const u8, arena: Allocator) []const u8 {
    return switch (spec) {
        .column => |cidx| field(record, cidx),
        .scalar => |sc| eval(sc, record, arena),
    };
}

// ──────────────────────────────────────────────────────────────────────────────
// Internal helpers
// ──────────────────────────────────────────────────────────────────────────────

/// Safe indexed field access (returns "" when index is out of range).
/// Row-wise max/min across columns. Numeric compare when every value parses as a
/// number, otherwise lexicographic. Empty values are NULL and are skipped, as
/// in DuckDB. Returns the winning field slice (no alloc).
fn pickExtremeValues(values: []const []const u8, want_max: bool) []const u8 {
    const all_num = for (values) |v| {
        if (v.len == 0) continue; // NULL
        _ = std.fmt.parseFloat(f64, v) catch break false;
    } else true;
    var best: []const u8 = "";
    var best_num: f64 = 0;
    for (values) |v| {
        if (v.len == 0) continue;
        const n = if (all_num) std.fmt.parseFloat(f64, v) catch 0 else 0;
        const better = if (best.len == 0) true else if (all_num) (if (want_max) n > best_num else n < best_num) else std.mem.order(u8, v, best) == (if (want_max) std.math.Order.gt else .lt);
        if (better) {
            best = v;
            best_num = n;
        }
    }
    return best;
}

/// LPAD/RPAD body: pad `v` out to `target_len` with `pad`, or cut it down to
/// `target_len` when it is already longer — DuckDB and Postgres both truncate
/// rather than returning the value unchanged.
///
/// Lengths are in bytes, like LENGTH and SUBSTR here, so a multi-byte value
/// pads to fewer characters than DuckDB would. The cut is still made on a
/// codepoint boundary so truncation never emits invalid UTF-8.
fn padTo(v: []const u8, target_len: usize, pad: []const u8, comptime left: bool, arena: Allocator) []const u8 {
    // An empty field is NULL, and padding NULL would invent a value. See #147.
    if (v.len == 0 or v.len == target_len) return v;
    if (v.len > target_len) {
        var end = target_len;
        while (end > 0 and v[end] & 0xc0 == 0x80) end -= 1;
        return v[0..end];
    }
    if (pad.len == 0) return v; // nothing to pad with
    const pad_needed = target_len - v.len;
    const buf = arena.alloc(u8, target_len) catch return v;
    var i: usize = 0;
    if (left) {
        while (i < pad_needed) : (i += 1) buf[i] = pad[i % pad.len];
        @memcpy(buf[pad_needed..], v);
    } else {
        @memcpy(buf[0..v.len], v);
        while (i < pad_needed) : (i += 1) buf[v.len + i] = pad[i % pad.len];
    }
    return buf;
}

/// The most bytes REPEAT will produce for one field. A longer result is NULL
/// (an empty field) instead of an allocation sized by the query text.
pub const max_repeat_bytes: usize = 1 << 20;

/// `v` repeated `n` times. An empty field is NULL and stays empty. `n <= 0`
/// gives an empty string, like DuckDB. A result over `max_repeat_bytes` is
/// empty, where DuckDB would build it.
fn repeatBytes(v: []const u8, n: i64, arena: Allocator) []const u8 {
    if (v.len == 0 or n == 1) return v;
    const count = std.math.cast(usize, n) orelse return "";
    const total = std.math.mul(usize, v.len, count) catch return "";
    if (total > max_repeat_bytes) return "";
    const buf = arena.alloc(u8, total) catch return "";
    for (0..count) |i| @memcpy(buf[i * v.len ..][0..v.len], v);
    return buf;
}

/// The first `n` bytes of `v`; a negative `n` drops the last `-n` bytes. Counts
/// are bytes, like LENGTH and SUBSTR, but the cut never lands inside a
/// multi-byte character, so the result is always valid UTF-8 (it can be
/// shorter than `n`).
fn leftBytes(v: []const u8, n: i64) []const u8 {
    if (v.len == 0) return v;
    const len: i64 = @intCast(v.len);
    const m = std.math.clamp(n, -len, len);
    var end: usize = @intCast(if (m >= 0) m else len + m);
    while (end > 0 and end < v.len and v[end] & 0xc0 == 0x80) end -= 1;
    return v[0..end];
}

/// The bytes of `v` at the places `start` up to `start + len`, from 1, as in
/// DuckDB: there is nothing at 0 and before, so `SUBSTR('abc', 0, 2)` is `a`. A
/// negative `start` counts from the end; a negative `len` takes the bytes before
/// `start`. The character-boundary rule is that of `leftBytes`.
fn substrBytes(v: []const u8, start: i32, len: ?i32) []const u8 {
    if (v.len == 0) return v;
    const n: i64 = @intCast(v.len);
    var from: i64 = if (start < 0) n + start else @as(i64, start) - 1;
    var to: i64 = if (len) |l| from + l else n;
    if (to < from) std.mem.swap(i64, &from, &to);
    var a: usize = @intCast(std.math.clamp(from, 0, n));
    var b: usize = @intCast(std.math.clamp(to, 0, n));
    while (a < v.len and v[a] & 0xc0 == 0x80) a += 1;
    while (b > a and b < v.len and v[b] & 0xc0 == 0x80) b -= 1;
    return v[a..@max(a, b)];
}

test "SUBSTR: places before the text, negative lengths, and whole characters" {
    const cases = [_]struct { v: []const u8, start: i32, len: ?i32, want: []const u8 }{
        .{ .v = "hello", .start = 2, .len = 3, .want = "ell" },
        .{ .v = "hello", .start = 2, .len = null, .want = "ello" },
        .{ .v = "hello", .start = 0, .len = 3, .want = "he" },
        .{ .v = "hello", .start = 0, .len = null, .want = "hello" },
        .{ .v = "hello", .start = -3, .len = 2, .want = "ll" },
        .{ .v = "hello", .start = -10, .len = 7, .want = "he" },
        .{ .v = "hello", .start = -10, .len = 3, .want = "" },
        .{ .v = "hello", .start = -10, .len = null, .want = "hello" },
        .{ .v = "hello", .start = 1, .len = -1, .want = "" },
        .{ .v = "hello", .start = 4, .len = -2, .want = "el" },
        .{ .v = "hello", .start = 9, .len = 2, .want = "" },
        .{ .v = "hello", .start = std.math.maxInt(i32), .len = std.math.maxInt(i32), .want = "" },
        .{ .v = "hello", .start = std.math.minInt(i32), .len = std.math.minInt(i32), .want = "" },
        .{ .v = "Zo\u{e9}!", .start = 1, .len = 3, .want = "Zo" },
        .{ .v = "Zo\u{e9}!", .start = 3, .len = 1, .want = "" },
        .{ .v = "Zo\u{e9}!", .start = 3, .len = 2, .want = "\u{e9}" },
        .{ .v = "Zo\u{e9}!", .start = 4, .len = null, .want = "!" },
        .{ .v = "", .start = 1, .len = 2, .want = "" },
    };
    for (cases) |c| try std.testing.expectEqualStrings(c.want, substrBytes(c.v, c.start, c.len));
}

/// The last `n` bytes of `v`; a negative `n` drops the first `-n` bytes. Same
/// byte counting and character-boundary rule as `leftBytes`.
fn rightBytes(v: []const u8, n: i64) []const u8 {
    if (v.len == 0) return v;
    const len: i64 = @intCast(v.len);
    const m = std.math.clamp(n, -len, len);
    var start: usize = @intCast(if (m >= 0) len - m else -m);
    while (start < v.len and v[start] & 0xc0 == 0x80) start += 1;
    return v[start..];
}

inline fn field(record: []const []const u8, idx: usize) []const u8 {
    return if (idx < record.len) record[idx] else "";
}

/// STRFTIME's two arguments in either order: SQLite's `('fmt', col)` or
/// DuckDB's `(col, 'fmt')`. The quoted one is the format; the caller frees it.
pub fn strftimeArgs(allocator: Allocator, args_str: []const u8) !struct { fmt: Literal, col: []const u8 } {
    const ab = try splitTwoArgs(args_str);
    if (try Literal.parse(allocator, ab[0])) |fmt| return .{ .fmt = fmt, .col = ab[1] };
    if (try Literal.parse(allocator, ab[1])) |fmt| return .{ .fmt = fmt, .col = ab[0] };
    return error.InvalidQuery;
}

/// Split a two-argument call's argument list at its one top-level comma. A
/// comma inside a quoted literal does not count. Any other argument count, or
/// an empty argument, is a malformed query.
fn splitTwoArgs(args_str: []const u8) error{InvalidQuery}![2][]const u8 {
    var args = sql_text.ArgIterator.init(args_str);
    const a = args.next().?;
    const b = args.next() orelse return error.InvalidQuery;
    if (args.next() != null or a.len == 0 or b.len == 0) return error.InvalidQuery;
    return .{ a, b };
}

/// Resolve a column name string to its CSV field index.
/// Returns null when `col_str` is not a plain column name (e.g. contains parens).
fn resolveCol(col_str: []const u8, column_map: std.StringHashMap(usize), allocator: Allocator) !?usize {
    const trimmed = std.mem.trim(u8, col_str, &std.ascii.whitespace);
    // Reject anything that looks like a nested function call
    if (std.mem.indexOf(u8, trimmed, "(") != null) return null;

    var buf: [256]u8 = undefined;
    if (trimmed.len > buf.len) {
        // Fallback: heap allocation for very long names
        const lower = try allocator.alloc(u8, trimmed.len);
        defer allocator.free(lower);
        _ = std.ascii.lowerString(lower, trimmed);
        return column_map.get(lower);
    }
    const lower = std.ascii.lowerString(buf[0..trimmed.len], trimmed);
    return column_map.get(lower);
}

/// Format a float as an integer string when it has no fractional part,
/// otherwise format as a float.  Writes into `buf` (must be ≥32 bytes).
pub fn fmtNum(buf: []u8, n: f64) []const u8 {
    if (n == @trunc(n) and n >= -1e15 and n <= 1e15) {
        return std.fmt.bufPrint(buf, "{d}", .{@as(i64, @intFromFloat(n))}) catch buf[0..0];
    }
    return fmtFraction(buf, n);
}

/// `n`, not a whole number, as `{d}` prints it: the shortest digits that read
/// back as `n`. Nothing if they do not fit in `buf`.
pub fn fmtFraction(buf: []u8, n: f64) []const u8 {
    const d = decimalOf(n) orelse return std.fmt.bufPrint(buf, "{d}", .{n}) catch buf[0..0];
    var text: [24]u8 = undefined; // 15 digits, a zero, a point and a sign at most
    var at = text.len;
    var units = @abs(d.units);
    for (0..d.places) |_| {
        at -= 1;
        text[at] = '0' + @as(u8, @intCast(units % 10));
        units /= 10;
    }
    at -= 1;
    text[at] = '.';
    while (true) {
        at -= 1;
        text[at] = '0' + @as(u8, @intCast(units % 10));
        units /= 10;
        if (units == 0) break;
    }
    if (n < 0) {
        at -= 1;
        text[at] = '-';
    }
    if (text.len - at > buf.len) return buf[0..0];
    @memcpy(buf[0 .. text.len - at], text[at..]);
    return buf[0 .. text.len - at];
}

/// `val` as a whole number of 10^-places, for the few decimals money and the
/// like have; null if it takes more. The digits are the shortest that read
/// back as `val`, those `{d}` prints: a decimal of up to 15 digits is the only
/// one of that length that reads as its double. Several times as fast.
fn decimalOf(val: f64) ?struct { units: i64, places: usize } {
    if (!(@abs(val) < 1e13)) return null;
    for ([_]f64{ 1e1, 1e2, 1e3, 1e4 }, 1..) |scale, places| {
        const units = @round(val * scale);
        if (@abs(units) >= 1e15) return null;
        if (units / scale == val) return .{ .units = @intFromFloat(units), .places = places };
    }
    return null;
}

/// Like fmtNum but always emits a decimal point (e.g. "101055.0").
/// Used for CEIL/FLOOR which always return DOUBLE in SQL.
pub fn fmtFloat(buf: []u8, n: f64) []const u8 {
    if (n == @trunc(n) and n >= -1e15 and n <= 1e15) {
        return std.fmt.bufPrint(buf, "{d}.0", .{@as(i64, @intFromFloat(n))}) catch buf[0..0];
    }
    return fmtFraction(buf, n);
}

/// Format a math function result. NaN and infinity become an empty field
/// (NULL). A magnitude too long for `buf` in plain decimal falls back to
/// scientific notation instead of being silently dropped.
fn fmtMath(buf: []u8, n: f64) []const u8 {
    if (!std.math.isFinite(n)) return "";
    const plain = fmtFloat(buf, n);
    if (plain.len > 0) return plain;
    return std.fmt.bufPrint(buf, "{e}", .{n}) catch "";
}

/// Format an arithmetic result: whole numbers without a decimal point, like the
/// integer inputs they usually come from. NaN and infinity become empty (NULL).
fn fmtArith(buf: []u8, n: f64) []const u8 {
    if (!std.math.isFinite(n)) return "";
    const plain = fmtNum(buf, n);
    if (plain.len > 0) return plain;
    return std.fmt.bufPrint(buf, "{e}", .{n}) catch "";
}

fn parseMathFunc(name: []const u8) ?ScalarSpec.MathArgs.Func {
    if (std.mem.eql(u8, name, "sqrt")) return .sqrt;
    if (std.mem.eql(u8, name, "power") or std.mem.eql(u8, name, "pow")) return .power;
    if (std.mem.eql(u8, name, "ln")) return .ln;
    if (std.mem.eql(u8, name, "log")) return .log;
    if (std.mem.eql(u8, name, "exp")) return .exp;
    if (std.mem.eql(u8, name, "trunc")) return .trunc;
    return null;
}

// ──────────────────────────────────────────────────────────────────────────────
// Tests
// ──────────────────────────────────────────────────────────────────────────────

test "COALESCE 2-arg backwards compat" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("name", 0);

    const spec = (try tryParseScalar("COALESCE(name, 'unknown')", column_map, allocator)).?;

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("unknown", eval(spec, &.{""}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("Alice", eval(spec, &.{"Alice"}, fba.allocator()));
}

test "REVERSE supports direct and nested string transforms" {
    var parse_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer parse_arena.deinit();
    const allocator = parse_arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("word", 0);

    var direct = (try tryParseScalar("REVERSE(word)", column_map, allocator)).?;
    defer direct.deinit(allocator);
    var outer = (try tryParseScalar("REVERSE(UPPER(word))", column_map, allocator)).?;
    defer outer.deinit(allocator);
    var inner = (try tryParseScalar("TRIM(REVERSE(word))", column_map, allocator)).?;
    defer inner.deinit(allocator);

    var buf: [128]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("éfac", eval(direct, &.{"café"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("éFAC", eval(outer, &.{"café"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("cba", eval(inner, &.{" abc "}, fba.allocator()));
    fba.reset();
    const invalid = [_]u8{ 0xff, 'a', 0xc0 };
    const expected_invalid = [_]u8{ 0xc0, 'a', 0xff };
    try std.testing.expectEqualSlices(u8, expected_invalid[0..], eval(direct, &.{invalid[0..]}, fba.allocator()));
}

test "COALESCE 3-arg returns first non-empty column" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("phone", 0);
    try column_map.put("email", 1);

    const spec = (try tryParseScalar("COALESCE(phone, email, 'N/A')", column_map, allocator)).?;

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    // phone empty, email has value
    try std.testing.expectEqualStrings("user@example.com", eval(spec, &.{ "", "user@example.com" }, fba.allocator()));
    fba.reset();
    // both empty → fallback literal
    try std.testing.expectEqualStrings("N/A", eval(spec, &.{ "", "" }, fba.allocator()));
    fba.reset();
    // phone has value → return immediately
    try std.testing.expectEqualStrings("555-1234", eval(spec, &.{ "555-1234", "user@example.com" }, fba.allocator()));
}

test "COALESCE: whitespace-only field is treated as empty" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("val", 0);

    const spec = (try tryParseScalar("COALESCE(val, 'default')", column_map, allocator)).?;

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("default", eval(spec, &.{"   "}, fba.allocator()));
}

test "NULLIF: numeric literal compares as a number" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("age", 0);

    const spec = (try tryParseScalar("NULLIF(age, -1)", column_map, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();

    try std.testing.expectEqualStrings("", eval(spec, &.{"-1"}, a));
    try std.testing.expectEqualStrings("", eval(spec, &.{"-1.0"}, a));
    try std.testing.expectEqualStrings("", eval(spec, &.{" -1 "}, a));
    try std.testing.expectEqualStrings("30", eval(spec, &.{"30"}, a));
    try std.testing.expectEqualStrings("", eval(spec, &.{""}, a));
    // Not a number: nothing to compare, the field passes through.
    try std.testing.expectEqualStrings("n/a", eval(spec, &.{"n/a"}, a));
}

test "NULLIF: quoted literal compares byte for byte" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("name", 0);

    const spec = (try tryParseScalar("NULLIF(name, 'N/A, unknown')", column_map, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();

    try std.testing.expectEqualStrings("", eval(spec, &.{"N/A, unknown"}, a));
    try std.testing.expectEqualStrings("n/a, unknown", eval(spec, &.{"n/a, unknown"}, a));
    try std.testing.expectEqualStrings("Alice", eval(spec, &.{"Alice"}, a));

    // A quoted number is a string: "30" does not match "30.0".
    const quoted = (try tryParseScalar("NULLIF(name, '30')", column_map, allocator)).?;
    try std.testing.expectEqualStrings("", eval(quoted, &.{"30"}, a));
    try std.testing.expectEqualStrings("30.0", eval(quoted, &.{"30.0"}, a));
}

test "NULLIF: rejects a wrong argument count and a non-literal second argument" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("age", 0);

    try std.testing.expectError(error.InvalidQuery, tryParseScalar("NULLIF(age)", column_map, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("NULLIF(age, 1, 2)", column_map, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("NULLIF(age, )", column_map, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("NULLIF(age, nan)", column_map, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("NULLIF(age, unquoted)", column_map, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("NULLIF(nope, 1)", column_map, allocator));
}

test "IFNULL: literal and column fallbacks" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("a", 0);
    try column_map.put("b", 1);

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const alloc = fba.allocator();

    const lit = (try tryParseScalar("IFNULL(a, 'x, y')", column_map, allocator)).?;
    try std.testing.expectEqualStrings("x, y", eval(lit, &.{ "", "B" }, alloc));
    try std.testing.expectEqualStrings("x, y", eval(lit, &.{ "  ", "B" }, alloc));
    try std.testing.expectEqualStrings("A", eval(lit, &.{ "A", "B" }, alloc));

    const num = (try tryParseScalar("IFNULL(a, 0)", column_map, allocator)).?;
    try std.testing.expectEqualStrings("0", eval(num, &.{ "", "B" }, alloc));

    const col = (try tryParseScalar("IFNULL(a, b)", column_map, allocator)).?;
    try std.testing.expectEqualStrings("B", eval(col, &.{ "", "B" }, alloc));
    try std.testing.expectEqualStrings("A", eval(col, &.{ "A", "B" }, alloc));
    try std.testing.expectEqualStrings("", eval(col, &.{ "", "" }, alloc));
}

test "IFNULL: needs exactly two arguments with a column first" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("a", 0);
    try column_map.put("b", 1);

    try std.testing.expectError(error.InvalidQuery, tryParseScalar("IFNULL(a)", column_map, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("IFNULL(a, b, 'x')", column_map, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("IFNULL('x', a)", column_map, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("IFNULL(a, nope)", column_map, allocator));
}

test "COALESCE: returns error.TooManyArgs for more than 8 column args" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    for (0..9) |i| {
        var name_buf: [8]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "c{d}", .{i});
        try column_map.put(try allocator.dupe(u8, name), i);
    }

    // 9 column args exceeds the inline buffer limit of 8
    try std.testing.expectError(
        error.TooManyArgs,
        tryParseScalar("COALESCE(c0, c1, c2, c3, c4, c5, c6, c7, c8, 'x')", column_map, allocator),
    );
}

test "CONCAT: mixed columns and string literals" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("name", 0);
    try column_map.put("dept", 1);

    const spec = (try tryParseScalar("CONCAT(name, '-', dept)", column_map, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("Alice-Eng", eval(spec, &.{ "Alice", "Eng" }, fba.allocator()));
}

test "CONCAT: literal containing a comma is not split as a separate arg" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("name", 0);

    const spec = (try tryParseScalar("CONCAT(name, ', hello')", column_map, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("Alice, hello", eval(spec, &.{"Alice"}, fba.allocator()));
}

test "CONCAT: unresolvable column errors" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("name", 0);

    try std.testing.expectError(
        error.ColumnNotFound,
        tryParseScalar("CONCAT(name, missing_col)", column_map, allocator),
    );
}

test "ROUND: digits > 6 produces correct decimal places" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("val", 0);

    const spec7 = (try tryParseScalar("ROUND(val, 7)", column_map, allocator)).?;
    const spec9 = (try tryParseScalar("ROUND(val, 9)", column_map, allocator)).?;

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("1.0000000", eval(spec7, &.{"1.0"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("1.000000000", eval(spec9, &.{"1.0"}, fba.allocator()));
}

test "REPLACE: replaces all occurrences, handles comma literals and no-match" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();

    var column_map = std.StringHashMap(usize).init(allocator);
    try column_map.put("s", 0);

    const dash = (try tryParseScalar("REPLACE(s, '-', '')", column_map, allocator)).?;
    const comma = (try tryParseScalar("REPLACE(s, ',', ';')", column_map, allocator)).?;

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("5551234567", eval(dash, &.{"555-123-4567"}, fba.allocator()));
    fba.reset();
    // from-literal contains a comma; field contains commas
    try std.testing.expectEqualStrings("a;b;c", eval(comma, &.{"a,b,c"}, fba.allocator()));
    fba.reset();
    // no match: passthrough
    try std.testing.expectEqualStrings("hello", eval(dash, &.{"hello"}, fba.allocator()));

    // empty search literal is rejected (would be a no-op / infinite)
    try std.testing.expect((try tryParseScalar("REPLACE(s, '', 'x')", column_map, allocator)) == null);
}

test "SPLIT_PART: n-th field, 1-based, out of range empty" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);
    const sp2 = (try tryParseScalar("SPLIT_PART(s, '@', 2)", cm, allocator)).?;
    const sp5 = (try tryParseScalar("SPLIT_PART(s, '@', 5)", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("example.com", eval(sp2, &.{"alice@example.com"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("", eval(sp5, &.{"alice@example.com"}, fba.allocator()));
    try std.testing.expect((try tryParseScalar("SPLIT_PART(s, '@', 0)", cm, allocator)) == null);
}

test "LTRIM/RTRIM: trim one side only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lt = (try tryParseScalar("LTRIM(s)", cm, allocator)).?;
    const rt = (try tryParseScalar("rtrim(s)", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();

    try std.testing.expectEqualStrings("ab \t", eval(lt, &.{" \t ab \t"}, a));
    try std.testing.expectEqualStrings(" \t ab", eval(rt, &.{" \t ab \t"}, a));
    try std.testing.expectEqualStrings("a b", eval(lt, &.{"a b"}, a));
    try std.testing.expectEqualStrings("", eval(lt, &.{"   "}, a));
    try std.testing.expectEqualStrings("", eval(rt, &.{"   "}, a));
    try std.testing.expectEqualStrings("", eval(lt, &.{""}, a));
}

test "LTRIM/RTRIM: can be the inner call of a nested function" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const spec = (try tryParseScalar("UPPER(LTRIM(s))", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("AB ", eval(spec, &.{"  ab "}, fba.allocator()));
}

test "LEFT/RIGHT: counts, boundaries and negative counts" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();

    const cases = [_]struct { expr: []const u8, input: []const u8, want: []const u8 }{
        .{ .expr = "LEFT(s, 3)", .input = "abcdef", .want = "abc" },
        .{ .expr = "RIGHT(s, 3)", .input = "abcdef", .want = "def" },
        .{ .expr = "LEFT(s, 6)", .input = "abcdef", .want = "abcdef" },
        .{ .expr = "RIGHT(s, 6)", .input = "abcdef", .want = "abcdef" },
        .{ .expr = "LEFT(s, 99)", .input = "abcdef", .want = "abcdef" },
        .{ .expr = "RIGHT(s, 99)", .input = "abcdef", .want = "abcdef" },
        .{ .expr = "LEFT(s, 0)", .input = "abcdef", .want = "" },
        .{ .expr = "RIGHT(s, 0)", .input = "abcdef", .want = "" },
        .{ .expr = "LEFT(s, -2)", .input = "abcdef", .want = "abcd" },
        .{ .expr = "RIGHT(s, -2)", .input = "abcdef", .want = "cdef" },
        .{ .expr = "LEFT(s, -6)", .input = "abcdef", .want = "" },
        .{ .expr = "RIGHT(s, -99)", .input = "abcdef", .want = "" },
        .{ .expr = "LEFT(s, 9223372036854775807)", .input = "abc", .want = "abc" },
        .{ .expr = "RIGHT(s, 9223372036854775807)", .input = "abc", .want = "abc" },
        .{ .expr = "LEFT(s, -9223372036854775808)", .input = "abc", .want = "" },
        .{ .expr = "RIGHT(s, -9223372036854775808)", .input = "abc", .want = "" },
        .{ .expr = "left( s ,2 )", .input = "abc", .want = "ab" },
        .{ .expr = "LEFT(s, 2)", .input = "", .want = "" },
        .{ .expr = "RIGHT(s, 2)", .input = "", .want = "" },
    };
    for (cases) |c| {
        const spec = (try tryParseScalar(c.expr, cm, allocator)).?;
        try std.testing.expectEqualStrings(c.want, eval(spec, &.{c.input}, a));
    }
}

test "LEFT/RIGHT: count bytes but never split a multi-byte character" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();

    // "é" is two bytes (c3 a9), "€" is three.
    const word = "h\xc3\xa9llo";
    const left3 = (try tryParseScalar("LEFT(s, 3)", cm, allocator)).?;
    const left2 = (try tryParseScalar("LEFT(s, 2)", cm, allocator)).?;
    const right4 = (try tryParseScalar("RIGHT(s, 4)", cm, allocator)).?;
    const right5 = (try tryParseScalar("RIGHT(s, 5)", cm, allocator)).?;
    try std.testing.expectEqualStrings("h\xc3\xa9", eval(left3, &.{word}, a));
    try std.testing.expectEqualStrings("h", eval(left2, &.{word}, a));
    try std.testing.expectEqualStrings("llo", eval(right4, &.{word}, a));
    try std.testing.expectEqualStrings("\xc3\xa9llo", eval(right5, &.{word}, a));

    const euro = (try tryParseScalar("LEFT(s, 4)", cm, allocator)).?;
    try std.testing.expectEqualStrings("\xe2\x82\xac", eval(euro, &.{"\xe2\x82\xac\xe2\x82\xac"}, a));
}

test "LEFT/RIGHT: malformed calls are query errors" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    try std.testing.expectError(error.InvalidQuery, tryParseScalar("LEFT(s)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("RIGHT(s, 1, 2)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("LEFT(s, 1.5)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("RIGHT(s, x)", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("LEFT(nope, 1)", cm, allocator));
}

test "LPAD/RPAD: basic pad-left and pad-right" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lp = (try tryParseScalar("LPAD(s, 5, 'x')", cm, allocator)).?;
    const rp = (try tryParseScalar("RPAD(s, 5, 'x')", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("xxxhi", eval(lp, &.{"hi"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("hixxx", eval(rp, &.{"hi"}, fba.allocator()));
}

test "LPAD/RPAD: default pad is a space when the third arg is omitted" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lp = (try tryParseScalar("LPAD(s, 5)", cm, allocator)).?;
    const rp = (try tryParseScalar("RPAD(s, 5)", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("   hi", eval(lp, &.{"hi"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("hi   ", eval(rp, &.{"hi"}, fba.allocator()));
}

test "LPAD/RPAD: a multi-character pad wraps to fill the remaining width" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lp = (try tryParseScalar("LPAD(s, 8, 'ab')", cm, allocator)).?;
    const rp = (try tryParseScalar("RPAD(s, 8, 'ab')", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("abababhi", eval(lp, &.{"hi"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("hiababab", eval(rp, &.{"hi"}, fba.allocator()));
}

test "LPAD/RPAD: a longer string is truncated to the target length" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lp = (try tryParseScalar("LPAD(s, 3, 'x')", cm, allocator)).?;
    const rp = (try tryParseScalar("RPAD(s, 3, 'x')", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    // exactly at target length — unchanged
    try std.testing.expectEqualStrings("cat", eval(lp, &.{"cat"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("cat", eval(rp, &.{"cat"}, fba.allocator()));
    fba.reset();
    // longer than target length — cut down, as DuckDB/Postgres do
    try std.testing.expectEqualStrings("ele", eval(lp, &.{"elephant"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("ele", eval(rp, &.{"elephant"}, fba.allocator()));
    fba.reset();
    // truncating never splits a codepoint: the 2-byte 'é' does not fit in 2
    const lp2 = (try tryParseScalar("LPAD(s, 2, 'x')", cm, allocator)).?;
    try std.testing.expectEqualStrings("h", eval(lp2, &.{"h\u{e9}llo"}, fba.allocator()));
}

test "LPAD/RPAD: an empty field is NULL and is left alone" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lp = (try tryParseScalar("LPAD(s, 5, 'x')", cm, allocator)).?;
    const rp = (try tryParseScalar("RPAD(s, 5, 'x')", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("", eval(lp, &.{""}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("", eval(rp, &.{""}, fba.allocator()));
}

test "LPAD/RPAD: an explicit empty pad string is a no-op when padding is needed" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const lp = (try tryParseScalar("LPAD(s, 5, '')", cm, allocator)).?;
    const rp = (try tryParseScalar("RPAD(s, 5, '')", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);

    try std.testing.expectEqualStrings("hi", eval(lp, &.{"hi"}, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("hi", eval(rp, &.{"hi"}, fba.allocator()));
    fba.reset();
    // truncation needs no pad character, so it still applies
    try std.testing.expectEqualStrings("eleph", eval(lp, &.{"elephant"}, fba.allocator()));
}

fn expectMath(expr: []const u8, input: []const u8, expected: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("v", 0);
    const spec = (try tryParseScalar(expr, cm, allocator)).?;
    try std.testing.expectEqualStrings(expected, eval(spec, &.{input}, allocator));
}

/// Like expectMath, but compares numerically with a relative tolerance.
///
/// IEEE 754 requires `sqrt` to be correctly rounded, so SQRT results are
/// bit-identical on every platform and expectMath is right for them. It does
/// not require that of `exp`, `log` or `pow`, so those are whatever the
/// platform's libm returns and can differ in the last bit: glibc on x86_64
/// gives EXP(1) as 2.7182818284590455 where Apple's libm gives
/// 2.718281828459045, and LOG(3, 81) as 4.000000000000001 rather than 4.0.
/// Asserting an exact decimal string for a transcendental therefore passes on
/// one CI runner and fails on another, which is how this landed red.
fn expectMathApprox(expr: []const u8, input: []const u8, expected: f64) !void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("v", 0);
    const spec = (try tryParseScalar(expr, cm, allocator)).?;
    const out = eval(spec, &.{input}, allocator);
    const got = std.fmt.parseFloat(f64, out) catch {
        std.debug.print("expected a number near {d}, got \"{s}\"\n", .{ expected, out });
        return error.TestExpectedApproxEqAbs;
    };
    // 1e-12 relative is far tighter than any real libm disagreement and far
    // looser than one ulp of decimal formatting.
    try std.testing.expectApproxEqRel(expected, got, 1e-12);
}

test "SQRT: results are doubles, a negative input is NULL" {
    try expectMath("SQRT(v)", "16", "4.0");
    try expectMath("SQRT(v)", "2", "1.4142135623730951");
    try expectMath("SQRT(v)", "0", "0.0");
    try expectMath("sqrt(v)", "2.25", "1.5");
    try expectMath("SQRT(v)", "-4", "");
}

test "POWER/POW: literal exponent, NaN and overflow are NULL" {
    try expectMath("POWER(v, 2)", "3", "9.0");
    try expectMath("POW(v, 2)", "1.5", "2.25");
    try expectMath("POWER(v, 0.5)", "16", "4.0");
    try expectMath("POWER(v, -1)", "4", "0.25");
    try expectMath("POWER(v, 0)", "7", "1.0");
    try expectMath("POWER(v, -1)", "0", "");
    try expectMath("POWER(v, 0.5)", "-4", "");
    try expectMath("POWER(v, 1000)", "10", "");
    try expectMath("POWER(v, 3)", "-2", "-8.0");
}

test "LN: zero and negative inputs are NULL" {
    try expectMath("LN(v)", "1", "0.0");
    try expectMathApprox("LN(v)", "2.718281828459045", 1.0);
    try expectMath("LN(v)", "0", "");
    try expectMath("LN(v)", "-1", "");
}

test "LOG: base 10 by default, optional literal base first" {
    try expectMath("LOG(v)", "1000", "3.0");
    try expectMath("LOG(v)", "0.01", "-2.0");
    try expectMath("LOG(v)", "0", "");
    try expectMath("LOG(v)", "-5", "");
    try expectMath("LOG(2, v)", "8", "3.0");
    try expectMathApprox("LOG(3, v)", "81", 4.0); // ratio of logs, not exact on glibc
    try expectMath("LOG(2.5, v)", "0", "");
    try expectMath("LOG(2, v)", "-8", "");
}

test "LOG: a base that is not positive or is 1 is rejected at parse time" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("v", 0);
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("LOG(1, v)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("LOG(0, v)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("LOG(-2, v)", cm, allocator));
}

test "EXP: overflow is NULL, underflow to zero is kept" {
    try expectMath("EXP(v)", "0", "1.0");
    try expectMathApprox("EXP(v)", "1", 2.718281828459045);
    try expectMath("EXP(v)", "1000", "");
    try expectMath("EXP(v)", "-1000", "0.0");
}

test "TRUNC: rounds toward zero, unlike FLOOR and CEIL" {
    try expectMath("TRUNC(v)", "-2.7", "-2.0");
    try expectMath("TRUNC(v)", "2.7", "2.0");
    try expectMath("TRUNC(v)", "-0.5", "0.0");
    try expectMath("TRUNC(v)", "5", "5.0");
    try expectMath("FLOOR(v)", "-2.7", "-3.0");
    try expectMath("CEIL(v)", "-2.7", "-2.0");
}

test "math functions: empty stays NULL, non-numeric text passes through" {
    const exprs = [_][]const u8{ "SQRT(v)", "POWER(v, 2)", "LN(v)", "LOG(v)", "LOG(2, v)", "EXP(v)", "TRUNC(v)" };
    for (exprs) |expr| {
        try expectMath(expr, "", "");
        try expectMath(expr, "abc", "abc");
    }
}

test "math functions: non-finite input text gives NULL" {
    try expectMath("SQRT(v)", "inf", "");
    try expectMath("TRUNC(v)", "nan", "");
}

test "math functions: huge and tiny results are not dropped" {
    try expectMath("POWER(v, 20)", "10", "100000000000000000000");

    // Too long for the 32-byte buffer in plain decimal, so scientific notation.
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("v", 0);
    const big = (try tryParseScalar("POWER(v, 300)", cm, allocator)).?;
    const big_out = eval(big, &.{"10"}, allocator);
    try std.testing.expect(std.mem.indexOfScalar(u8, big_out, 'e') != null);
    try std.testing.expectApproxEqRel(@as(f64, 1e300), try std.fmt.parseFloat(f64, big_out), 1e-9);
    const tiny = (try tryParseScalar("EXP(v)", cm, allocator)).?;
    const tiny_out = eval(tiny, &.{"-700"}, allocator);
    try std.testing.expect(std.mem.indexOfScalar(u8, tiny_out, 'e') != null);
    try std.testing.expectApproxEqRel(@as(f64, 9.85967654375977e-305), try std.fmt.parseFloat(f64, tiny_out), 1e-9);
}

test "math functions: wrong argument shapes are rejected" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("v", 0);
    try cm.put("w", 1);
    const one_arg = [_][]const u8{ "SQRT", "LN", "EXP", "TRUNC", "LOG" };
    for (one_arg) |name| {
        const two = try std.fmt.allocPrint(allocator, "{s}(v, w, v)", .{name});
        try std.testing.expect((tryParseScalar(two, cm, allocator) catch null) == null);
        const none = try std.fmt.allocPrint(allocator, "{s}()", .{name});
        try std.testing.expectError(error.ColumnNotFound, tryParseScalar(none, cm, allocator));
    }
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("SQRT(v, w)", cm, allocator));
    try std.testing.expect((try tryParseScalar("POWER(v)", cm, allocator)) == null);
    try std.testing.expect((try tryParseScalar("POWER(v, w)", cm, allocator)) == null);
    try std.testing.expect((try tryParseScalar("POWER(v, 2, 3)", cm, allocator)) == null);
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("SQRT(nosuch)", cm, allocator));
}

test "GREATEST/LEAST: numeric and lexicographic" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("a", 0);
    try cm.put("b", 1);
    const g = (try tryParseScalar("GREATEST(a, b)", cm, allocator)).?;
    const l = (try tryParseScalar("LEAST(a, b)", cm, allocator)).?;
    var buf: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    try std.testing.expectEqualStrings("7", eval(g, &.{ "3", "7" }, fba.allocator()));
    fba.reset();
    try std.testing.expectEqualStrings("3", eval(l, &.{ "3", "7" }, fba.allocator()));
    fba.reset();
    // non-numeric → lexicographic
    try std.testing.expectEqualStrings("pear", eval(g, &.{ "apple", "pear" }, fba.allocator()));
    // single arg rejected
    try std.testing.expect((try tryParseScalar("GREATEST(a)", cm, allocator)) == null);
}

test "clock keywords resolve to a fixed instant, alone or nested" {
    const allocator = std.testing.allocator;
    var cm = std.StringHashMap(usize).init(allocator);
    defer cm.deinit();
    const ts = try datetime.parseDateTime("2026-03-05 07:08:09");
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "CURRENT_DATE", .want = "2026-03-05" },
        .{ .sql = "current_date()", .want = "2026-03-05" },
        .{ .sql = "NOW()", .want = "2026-03-05 07:08:09" },
        .{ .sql = "CURRENT_TIMESTAMP", .want = "2026-03-05 07:08:09" },
        .{ .sql = "UPPER(NOW())", .want = "2026-03-05 07:08:09" },
    };
    for (cases) |c| {
        var spec = (try tryParseScalarAt(c.sql, cm, allocator, ts)).?;
        defer spec.deinit(allocator);
        try std.testing.expectEqualStrings(c.want, eval(spec, &.{}, arena.allocator()));
    }
    try std.testing.expect((try tryParseScalarAt("NOW(1)", cm, allocator, ts)) == null);
}

test "CASE WHEN: scalar functions and clock keywords in WHEN, THEN and ELSE (#258)" {
    const allocator = std.testing.allocator;
    var cm = std.StringHashMap(usize).init(allocator);
    defer cm.deinit();
    try cm.put("s", 0);
    try cm.put("v", 1);
    try cm.put("d", 2);
    const ts = try datetime.parseDateTime("2024-06-01 12:34:56");
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();

    const row = [_][]const u8{ "ab", "5", "2024-01-01" };
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "CASE WHEN v = 5 THEN UPPER(s) ELSE 'x' END", .want = "AB" },
        .{ .sql = "CASE WHEN v = 5 THEN NOW() ELSE 'x' END", .want = "2024-06-01 12:34:56" },
        .{ .sql = "CASE WHEN d < NOW() THEN 'old' ELSE 'new' END", .want = "old" },
        .{ .sql = "CASE WHEN d >= CURRENT_DATE THEN 'new' ELSE LENGTH(s) END", .want = "2" },
        .{ .sql = "CASE WHEN s > 'aa' THEN 'gt' ELSE 'le' END", .want = "gt" },
        .{ .sql = "CASE WHEN v = 5 THEN 'a' END", .want = "a" },
        .{ .sql = "CASE WHEN v = 6 THEN 'a' END", .want = "" },
        .{ .sql = "CASE WHEN v = 6 THEN 'a' ELSE null END", .want = "" },
    };
    for (cases) |c| {
        var spec = (try tryParseScalarAt(c.sql, cm, allocator, ts)).?;
        defer spec.deinit(allocator);
        try std.testing.expectEqualStrings(c.want, eval(spec, &row, arena.allocator()));
    }
    try std.testing.expectError(error.ColumnNotFound, tryParseScalarAt("CASE WHEN v = 5 THEN nope ELSE 'x' END", cm, allocator, ts));
    try std.testing.expectError(error.UnsupportedCaseExpression, tryParseScalarAt("CASE WHEN v = 5 THEN 'a'", cm, allocator, ts));
    // A column that merely starts with "case" is still a column.
    try std.testing.expect((try tryParseScalarAt("case_id", cm, allocator, ts)) == null);
}

test "clock keyword names a column when the file has one (#256)" {
    const allocator = std.testing.allocator;
    var cm = std.StringHashMap(usize).init(allocator);
    defer cm.deinit();
    try cm.put("current_date", 0);
    const ts = try datetime.parseDateTime("2026-03-05 07:08:09");
    try std.testing.expect((try tryParseScalarAt("current_date", cm, allocator, ts)) == null);
    var spec = (try tryParseScalarAt("CURRENT_DATE()", cm, allocator, ts)).?;
    defer spec.deinit(allocator);
    try std.testing.expect(spec == .clock);
}

test "REPEAT: counts, empty field, and the output cap" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const cases = [_]struct { expr: []const u8, input: []const u8, want: []const u8 }{
        .{ .expr = "REPEAT(s, 3)", .input = "ab", .want = "ababab" },
        .{ .expr = "REPEAT(s, 1)", .input = "ab", .want = "ab" },
        .{ .expr = "REPEAT(s, 0)", .input = "ab", .want = "" },
        .{ .expr = "REPEAT(s, -2)", .input = "ab", .want = "" },
        .{ .expr = "REPEAT(s, -9223372036854775808)", .input = "ab", .want = "" },
        .{ .expr = "REPEAT(s, 9223372036854775807)", .input = "ab", .want = "" },
        .{ .expr = "repeat( s ,2 )", .input = "x", .want = "xx" },
        .{ .expr = "REPEAT(s, 3)", .input = "", .want = "" },
        // Whole characters are repeated, so multi-byte text stays valid UTF-8.
        .{ .expr = "REPEAT(s, 2)", .input = "\xc3\xa9", .want = "\xc3\xa9\xc3\xa9" },
    };
    for (cases) |c| {
        const spec = (try tryParseScalar(c.expr, cm, allocator)).?;
        try std.testing.expectEqualStrings(c.want, eval(spec, &.{c.input}, allocator));
    }

    // The cap is on the result: exactly max_repeat_bytes is built, one more is empty.
    const exact = (try tryParseScalar("REPEAT(s, 1048576)", cm, allocator)).?;
    const over = (try tryParseScalar("REPEAT(s, 1048577)", cm, allocator)).?;
    const long = (try tryParseScalar("REPEAT(s, 524289)", cm, allocator)).?;
    try std.testing.expectEqual(max_repeat_bytes, eval(exact, &.{"a"}, allocator).len);
    try std.testing.expectEqualStrings("", eval(over, &.{"a"}, allocator));
    try std.testing.expectEqualStrings("", eval(long, &.{"ab"}, allocator));

    try std.testing.expectError(error.InvalidQuery, tryParseScalar("REPEAT(s)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("REPEAT(s, 1, 2)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("REPEAT(s, 1.5)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("REPEAT(s, x)", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("REPEAT(nope, 2)", cm, allocator));
}

test "POSITION/INSTR: 1-based byte index, 0 when absent, empty field is NULL" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const allocator = arena.allocator();
    var cm = std.StringHashMap(usize).init(allocator);
    try cm.put("s", 0);

    const cases = [_]struct { expr: []const u8, input: []const u8, want: []const u8 }{
        .{ .expr = "POSITION('lo' IN s)", .input = "hello", .want = "4" },
        .{ .expr = "INSTR(s, 'lo')", .input = "hello", .want = "4" },
        .{ .expr = "position( 'h' in s )", .input = "hello", .want = "1" },
        .{ .expr = "INSTR(s, 'o')", .input = "hello", .want = "5" },
        .{ .expr = "INSTR(s, 'l')", .input = "hello", .want = "3" },
        .{ .expr = "INSTR(s, 'z')", .input = "hello", .want = "0" },
        .{ .expr = "INSTR(s, 'hello!')", .input = "hello", .want = "0" },
        .{ .expr = "INSTR(s, 'Hello')", .input = "hello", .want = "0" },
        .{ .expr = "INSTR(s, '')", .input = "hello", .want = "1" },
        .{ .expr = "POSITION('' IN s)", .input = "hello", .want = "1" },
        .{ .expr = "INSTR(s, ',')", .input = "a,b", .want = "2" },
        .{ .expr = "POSITION(' IN ' IN s)", .input = "x IN y", .want = "2" },
        .{ .expr = "POSITION('a,b' IN s)", .input = "xa,b", .want = "2" },
        .{ .expr = "INSTR(s, 'a')", .input = "", .want = "" },
        .{ .expr = "POSITION('a' IN s)", .input = "", .want = "" },
        // Bytes, like SUBSTR and LENGTH: "é" is two bytes, so "l" is at byte 4.
        .{ .expr = "INSTR(s, 'l')", .input = "h\xc3\xa9llo", .want = "4" },
        .{ .expr = "INSTR(s, '\xc3\xa9')", .input = "h\xc3\xa9llo", .want = "2" },
    };
    for (cases) |c| {
        const spec = (try tryParseScalar(c.expr, cm, allocator)).?;
        try std.testing.expectEqualStrings(c.want, eval(spec, &.{c.input}, allocator));
    }

    try std.testing.expectError(error.InvalidQuery, tryParseScalar("INSTR(s)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("INSTR(s, a)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("INSTR(s, 'a', 'b')", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("POSITION('a' s)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("POSITION('a' INs)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("POSITION(a IN s)", cm, allocator));
    try std.testing.expectError(error.InvalidQuery, tryParseScalar("POSITION('a)", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("INSTR(nope, 'a')", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("POSITION('a' IN nope)", cm, allocator));
}

test "POSITION/INSTR: a doubled single quote in the literal is one quote (#257)" {
    var cm = std.StringHashMap(usize).init(std.testing.allocator);
    defer cm.deinit();
    try cm.put("s", 0);
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();

    const cases = [_]struct { expr: []const u8, input: []const u8, want: []const u8 }{
        .{ .expr = "INSTR(s, 'it''s')", .input = "say it's ok", .want = "5" },
        .{ .expr = "INSTR(s, 'it''s')", .input = "say it''s ok", .want = "0" },
        .{ .expr = "POSITION('''' IN s)", .input = "it's", .want = "3" },
        .{ .expr = "POSITION('it''s' IN s)", .input = "say it's ok", .want = "5" },
        .{ .expr = "INSTR(s, '''')", .input = "''", .want = "1" },
        .{ .expr = "INSTR(s, '''''')", .input = "a''b", .want = "2" },
    };
    for (cases) |c| {
        // Parse with the testing allocator so deinit must free the needle.
        var spec = (try tryParseScalar(c.expr, cm, std.testing.allocator)).?;
        defer spec.deinit(std.testing.allocator);
        try std.testing.expectEqualStrings(c.want, eval(spec, &.{c.input}, arena.allocator()));
    }
}

test "a doubled quote in any function's literal is one quote (#279)" {
    // The testing allocator reports any literal that deinit does not free.
    const allocator = std.testing.allocator;
    var cm = std.StringHashMap(usize).init(allocator);
    defer cm.deinit();
    try cm.put("s", 0);
    try cm.put("e", 1);
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const row = [_][]const u8{ "it's", "", "x THEN y" };
    try cm.put("k", 2);

    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "REPLACE(s, '''', '_')", .want = "it_s" },
        .{ .sql = "REPLACE(s, 'i', '''')", .want = "'t's" },
        .{ .sql = "REPLACE(s, 'i', 'a''b,c')", .want = "a'b,ct's" },
        .{ .sql = "REPLACE(s, ' is null', 'x')", .want = "it's" },
        .{ .sql = "SPLIT_PART(s, '''', 2)", .want = "s" },
        .{ .sql = "CONCAT('''', s, ''',''')", .want = "'it's','" },
        .{ .sql = "UPPER(CONCAT(s, '''s'))", .want = "IT'S'S" },
        .{ .sql = "LPAD(s, 6, 'a''')", .want = "a'it's" },
        .{ .sql = "RPAD(s, 7, '''b')", .want = "it's'b'" },
        .{ .sql = "COALESCE(e, 'n''a')", .want = "n'a" },
        .{ .sql = "COALESCE(e, 'a,b')", .want = "a,b" },
        .{ .sql = "IFNULL(e, '''')", .want = "'" },
        .{ .sql = "NULLIF(s, 'it''s')", .want = "" },
        .{ .sql = "GREATEST(s, 'z''z')", .want = "z'z" },
        .{ .sql = "LEAST(s, 'a''a')", .want = "a'a" },
        .{ .sql = "CASE WHEN s = 'it''s' THEN 'y''s' ELSE 'n''o' END", .want = "y's" },
        .{ .sql = "CASE WHEN s <> 'it''s' THEN 'y''s' ELSE 'n''o' END", .want = "n'o" },
        .{ .sql = "CASE WHEN k = 'x THEN y' THEN 'a ELSE b' ELSE 'c' END", .want = "a ELSE b" },
    };
    for (cases) |c| {
        var spec = (try tryParseScalar(c.sql, cm, allocator)).?;
        defer spec.deinit(allocator);
        try std.testing.expectEqualStrings(c.want, eval(spec, &row, arena.allocator()));
    }

    // A call rejected after a literal was collapsed must free it.
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("CONCAT('''', nope)", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("COALESCE(e, '''', nope)", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("STRFTIME('%Y''', nope)", cm, allocator));
    try std.testing.expectError(error.ColumnNotFound, tryParseScalar("CASE WHEN s = '''' THEN '''' ELSE nope END", cm, allocator));
    try std.testing.expect((try tryParseScalar("REPLACE(s, '''', 'a', 'b')", cm, allocator)) == null);
    try std.testing.expect((try tryParseScalar("REPLACE(s, '''', x)", cm, allocator)) == null);
    try std.testing.expect((try tryParseScalar("GREATEST('''')", cm, allocator)) == null);
}
