const std = @import("std");
const parser = @import("parser.zig");
const csv = @import("csv.zig");
const bulk_csv = @import("bulk_csv.zig");
const wellformed = @import("wellformed.zig");
const parallel_mmap = @import("parallel_mmap.zig");
const fast_count = @import("fast_count.zig");
const DistinctRows = @import("distinct_rows.zig").DistinctRows;
const fast_sort = @import("fast_sort.zig");
const aggregation = @import("aggregation.zig");
const simd = @import("simd.zig");
const options_mod = @import("options.zig");
const scalar = @import("scalar.zig");
const sql_text = @import("sql_text.zig");
const arith = @import("arith.zig");
const datetime = @import("datetime.zig");
const arena_buffer = @import("arena_buffer.zig");
const memfile = @import("memfile.zig");
const xlsx = @import("xlsx.zig");
const Allocator = std.mem.Allocator;
const builtin = @import("builtin");
const file_map = @import("file_map.zig");
const text_columns = @import("text_columns.zig");
const missing_column = @import("missing_column.zig");
const group_table = @import("group_table.zig");
const row_sort = @import("row_sort.zig");
const ResolvedOrderKey = row_sort.Key;
const JoinSortRow = row_sort.Row;
const writeMergedJoinRuns = row_sort.writeMergedRuns;
const PartTurns = row_sort.PartTurns;
const TextCode = @import("text_code.zig").TextCode;
const join_index = @import("join_index.zig");
const Chain = @import("chain.zig").Chain;
const JoinIndex = join_index.JoinIndex;

/// macOS libc sysctl accessor — resolved at link time via linkLibC().
extern fn sysctlbyname(
    name: [*:0]const u8,
    oldp: ?*anyopaque,
    oldlenp: ?*usize,
    newp: ?*anyopaque,
    newlen: usize,
) c_int;

/// macOS pthread QoS — forces worker threads onto performance cores.
/// QOS_CLASS_USER_INTERACTIVE (0x21) = highest UI priority, P-cores only.
/// No-op on non-macOS (conditional compile).
extern fn pthread_set_qos_class_self_np(qos_class: u32, relative_priority: i32) c_int;

const ArenaBuffer = arena_buffer.ArenaBuffer;
const appendJsonValueToArena = arena_buffer.appendJsonValueToArena;

/// Result row for ORDER BY buffering — uses fast_sort SortKey
const SortEntry = fast_sort.SortKey;

const OutputWindow = struct { start: usize, end: usize };

fn outputWindow(total: usize, offset: i32, limit: i32) OutputWindow {
    const start = @min(total, @as(usize, @intCast(offset)));
    const end = if (limit >= 0)
        @min(total, start + @as(usize, @intCast(limit)))
    else
        total;
    return .{ .start = start, .end = end };
}

fn sortLimit(offset: i32, limit: i32) ?usize {
    if (limit < 0) return null;
    return @as(usize, @intCast(offset)) + @as(usize, @intCast(limit));
}

/// Stores arena-relative offsets for an ORDER BY row during buffering.
/// Converted to real slices (SortEntry) AFTER the arena stops growing.
/// This avoids the dangling-pointer bug where ArenaBuffer.append() can
/// reallocate a.data, invalidating all previously returned slices.
const SortRowOffsets = struct {
    numeric_key: f64,
    sort_key_start: usize,
    sort_key_len: usize,
    line_start: usize,
    line_len: usize,
};

/// Resolve one ORDER BY column name/position to its 0-based output-row index.
/// Returns null when the column is not found (caller decides whether to error or skip).
fn resolveOrderByIdx(
    col: []const u8,
    out_hdr: []const []const u8,
    specs: []const scalar.OutputColSpec,
    low_hdr: []const []const u8,
    alloc: std.mem.Allocator,
) !?usize {
    // Positional reference: "1" → 0, "2" → 1, …
    const pos_num = std.fmt.parseInt(usize, col, 10) catch 0;
    if (pos_num >= 1 and pos_num <= out_hdr.len) return pos_num - 1;
    // Match against output header (supports AS aliases and lowercase)
    for (out_hdr, 0..) |hdr, pos| {
        const lh = try alloc.alloc(u8, hdr.len);
        defer alloc.free(lh);
        _ = std.ascii.lowerString(lh, hdr);
        if (std.mem.eql(u8, lh, col)) return pos;
    }
    // Fall back to raw-header match via output specs
    for (specs, 0..) |spec, pos| {
        const raw_idx: ?usize = switch (spec) {
            .column => |i| i,
            .scalar => null,
        };
        if (raw_idx) |i| {
            if (i < low_hdr.len and std.mem.eql(u8, low_hdr[i], col)) return pos;
        }
    }
    return null;
}

/// Extract the 0-based field `idx` from a plain CSV line (no trailing newline).
/// Handles RFC 4180 double-quoting. Returns an empty slice when `idx` is out of range.
fn csvFieldAtPos(line: []const u8, delimiter: u8, idx: usize) []const u8 {
    var field_num: usize = 0;
    var pos: usize = 0;
    while (pos <= line.len) {
        const field_start = pos;
        if (pos < line.len and line[pos] == '"') {
            // Quoted field — skip past content until closing quote
            pos += 1;
            const content_start = pos;
            while (pos < line.len) {
                if (line[pos] == '"') {
                    if (pos + 1 < line.len and line[pos + 1] == '"') {
                        pos += 2; // escaped double-quote
                    } else {
                        break;
                    }
                } else {
                    pos += 1;
                }
            }
            const content_end = pos;
            if (pos < line.len and line[pos] == '"') pos += 1; // closing quote
            if (field_num == idx) return line[content_start..content_end];
        } else {
            // Unquoted field
            while (pos < line.len and line[pos] != delimiter) pos += 1;
            if (field_num == idx) return line[field_start..pos];
        }
        field_num += 1;
        if (pos < line.len and line[pos] == delimiter) {
            pos += 1;
        } else {
            break;
        }
    }
    return "";
}

/// One ORDER BY key in executeSequential: read from the projected output row
/// when the column is SELECTed, otherwise from the raw source record.
const OrderKeySrc = struct {
    out_idx: ?usize,
    raw_idx: usize,
    order: parser.SortOrder,
    nulls_first: bool = false,
    /// The key is a text column (text_columns.sample): compare strings, as
    /// DuckDB does, instead of numbers where both values parse as one.
    text: bool = false,
    /// The source column of a key typed as a number: each value is checked
    /// for text past the sampled rows (text_columns.lateText).
    check_col: ?usize = null,

    fn value(self: OrderKeySrc, output_row: []const []const u8, record: []const []const u8) []const u8 {
        if (self.out_idx) |oi| return output_row[oi];
        return if (self.raw_idx < record.len) record[self.raw_idx] else "";
    }
};

fn resolveOrderKeySrc(
    col: []const u8,
    order: parser.SortOrder,
    out_hdr: []const []const u8,
    specs: []const scalar.OutputColSpec,
    low_hdr: []const []const u8,
    alloc: std.mem.Allocator,
) !OrderKeySrc {
    if (try resolveOrderByIdx(col, out_hdr, specs, low_hdr, alloc)) |oi| {
        return .{ .out_idx = oi, .raw_idx = 0, .order = order };
    }
    for (low_hdr, 0..) |name, idx| {
        if (std.mem.eql(u8, name, col)) return .{ .out_idx = null, .raw_idx = idx, .order = order };
    }
    return missing_column.orderBy(col, &.{ out_hdr, low_hdr });
}

/// Multi-key sort comparator context — used when ORDER BY has ≥ 2 columns.
/// The entry's sort_key is a CSV line holding every key's value in ORDER BY
/// order (see executeSequential), so position i is key i.
const MultiKeyCtx = struct {
    keys: []const OrderKeySrc,
    delimiter: u8,

    pub fn lessThan(ctx: MultiKeyCtx, a: fast_sort.SortKey, b: fast_sort.SortKey) bool {
        for (ctx.keys, 0..) |k, ki| {
            const a_val = csvFieldAtPos(a.sort_key, ctx.delimiter, ki);
            const b_val = csvFieldAtPos(b.sort_key, ctx.delimiter, ki);
            // An empty value is NULL to DuckDB: first or last whatever the
            // direction (NULLS LAST unless the key says NULLS FIRST).
            if ((a_val.len == 0) != (b_val.len == 0)) return (a_val.len == 0) == k.nulls_first;
            if (a_val.len == 0) continue;
            const a_num = if (k.text) std.math.nan(f64) else simd.sortNumber(a_val);
            const b_num = if (k.text) std.math.nan(f64) else simd.sortNumber(b_val);
            if (!std.math.isNan(a_num) and !std.math.isNan(b_num)) {
                if (a_num < b_num) return k.order != .desc;
                if (a_num > b_num) return k.order == .desc;
                // equal — continue to next key
            } else {
                const cmp = std.mem.order(u8, a_val, b_val);
                if (cmp == .lt) return k.order != .desc;
                if (cmp == .gt) return k.order == .desc;
                // equal — continue to next key
            }
        }
        return false; // fully equal
    }
};

/// Row comparator for GROUP BY output ORDER BY. Sorts materialized output rows
/// by resolved output-column indices — numeric-aware, primary then secondary keys.
const RowSortCtx = struct {
    keys: []const ResolvedOrderKey,

    pub fn lessThan(ctx: RowSortCtx, a: []const []const u8, b: []const []const u8) bool {
        for (ctx.keys) |k| {
            const a_val = if (k.col_idx < a.len) a[k.col_idx] else "";
            const b_val = if (k.col_idx < b.len) b[k.col_idx] else "";
            // An empty value is NULL to DuckDB: first or last whatever the
            // direction (NULLS LAST unless the key says NULLS FIRST).
            if ((a_val.len == 0) != (b_val.len == 0)) return (a_val.len == 0) == k.nulls_first;
            if (a_val.len == 0) continue;
            const a_num = if (k.text) std.math.nan(f64) else simd.sortNumber(a_val);
            const b_num = if (k.text) std.math.nan(f64) else simd.sortNumber(b_val);
            if (!std.math.isNan(a_num) and !std.math.isNan(b_num)) {
                if (a_num < b_num) return k.order != .desc;
                if (a_num > b_num) return k.order == .desc;
            } else {
                const cmp = std.mem.order(u8, a_val, b_val);
                if (cmp == .lt) return k.order != .desc;
                if (cmp == .gt) return k.order == .desc;
            }
        }
        return false; // fully equal
    }
};

/// Resolve a GROUP BY ORDER BY column (name/alias/positional) to a 0-based
/// output-column index. Returns null when not found.
///
/// `raw_columns` is the pre-alias SELECT column text (query.columns) so that
/// e.g. "SELECT department AS d ... ORDER BY department" resolves even though
/// the displayed header is "d", not "department" (#131) — standard SQL lets
/// ORDER BY reference either the alias or the original expression.
/// A resolved ORDER BY column position for GROUP BY output. `.output` indexes
/// the projected output row (as before); `.group_key` indexes `group_specs`/
/// `accum.key_values` directly for a GROUP BY key that wasn't SELECT'd —
/// standard SQL allows ordering by any grouping key even if it isn't
/// projected (#117).
const GroupOrderRef = union(enum) {
    output: usize,
    group_key: usize,
};

fn resolveGroupOrderIdx(col: []const u8, out_hdr: []const []const u8, raw_columns: []const []const u8, group_by: []const []const u8, alloc: std.mem.Allocator) !?GroupOrderRef {
    const pos_num = std.fmt.parseInt(usize, col, 10) catch 0;
    if (pos_num >= 1 and pos_num <= out_hdr.len) return .{ .output = pos_num - 1 };
    const lcol = try alloc.alloc(u8, col.len);
    defer alloc.free(lcol);
    _ = std.ascii.lowerString(lcol, col);
    for (out_hdr, 0..) |hdr, pos| {
        const lh = try alloc.alloc(u8, hdr.len);
        defer alloc.free(lh);
        _ = std.ascii.lowerString(lh, hdr);
        if (std.mem.eql(u8, lh, lcol)) return .{ .output = pos };
    }
    // Fall back to the pre-alias source expression for each SELECT column.
    for (raw_columns, 0..) |raw, pos| {
        const expr = std.mem.trim(u8, splitAlias(raw).expr, &std.ascii.whitespace);
        if (expr.len != col.len) continue;
        var buf: [256]u8 = undefined;
        if (expr.len > buf.len) continue;
        const lexpr = std.ascii.lowerString(buf[0..expr.len], expr);
        if (std.mem.eql(u8, lexpr, lcol)) return .{ .output = pos };
    }
    // Not SELECT'd at all — fall back to a GROUP BY key that isn't projected.
    for (group_by, 0..) |gb, gi| {
        const expr = std.mem.trim(u8, gb, &std.ascii.whitespace);
        if (expr.len != col.len) continue;
        var buf: [256]u8 = undefined;
        if (expr.len > buf.len) continue;
        const lexpr = std.ascii.lowerString(buf[0..expr.len], expr);
        if (std.mem.eql(u8, lexpr, lcol)) return .{ .group_key = gi };
    }
    return null;
}

/// Append one output field to an ArenaBuffer, quoted exactly when
/// CsvWriter.writeRecord would quote it (csv.fieldNeedsQuotes).
fn appendCsvOutputFieldToArena(arena: *ArenaBuffer, field: []const u8, delimiter: u8, n_fields: usize) !void {
    if (!csv.fieldNeedsQuotes(field, delimiter, n_fields)) {
        _ = try arena.append(field);
        return;
    }
    _ = try arena.append("\"");
    var rest = field;
    while (std.mem.indexOfScalar(u8, rest, '"')) |q| {
        _ = try arena.append(rest[0 .. q + 1]);
        _ = try arena.append("\"");
        rest = rest[q + 1 ..];
    }
    _ = try arena.append(rest);
    _ = try arena.append("\"");
}

/// Append a CSV-escaped field to an ArenaBuffer. Used for multi-column sort
/// keys, whose bytes decide the order: output fields go through
/// appendCsvOutputFieldToArena.
/// Fields containing the delimiter, `"`, `\r`, or `\n` are wrapped in
/// double-quotes with any internal `"` doubled (RFC 4180).
fn appendCsvFieldToArena(arena: *ArenaBuffer, field: []const u8, delimiter: u8) !void {
    var needs_quotes = false;
    for (field) |c| {
        if (c == '"' or c == '\r' or c == '\n' or c == delimiter) {
            needs_quotes = true;
            break;
        }
    }
    if (needs_quotes) {
        _ = try arena.append("\"");
        for (field) |c| {
            if (c == '"') {
                _ = try arena.append("\"\"");
            } else {
                _ = try arena.append(&[_]u8{c});
            }
        }
        _ = try arena.append("\"");
    } else {
        _ = try arena.append(field);
    }
}

/// separate parser import — avoiding Zig 0.15 module-duplication errors.
pub const parseQuery = parser.parse;
/// Re-export Query type for the same reason.
pub const Query = parser.Query;

/// Execute a SQL query on a CSV file
/// Confine file access to `roots` when `--root` is set. `path` must resolve
/// (via realpath, which collapses `..` and follows symlinks) to a location inside
/// one of the allowed root trees. Empty `roots` = unrestricted. `-`/stdin allowed.
/// Returns error.PathOutsideAllowedRoot on violation (or if the path can't resolve).
pub fn ensurePathAllowed(allocator: Allocator, path: []const u8, roots: []const []const u8) !void {
    if (roots.len == 0) return;
    if (parser.isStdin(path)) return;
    const real = std.fs.realpathAlloc(allocator, path) catch return error.PathOutsideAllowedRoot;
    defer allocator.free(real);
    for (roots) |root| {
        const rroot = std.fs.realpathAlloc(allocator, root) catch continue;
        defer allocator.free(rroot);
        // Inside root iff real == rroot, or real starts with "rroot/" (the separator
        // check stops "/data-secret" from matching root "/data").
        // A root that already ends in a separator ("/") contains everything under it.
        if (std.mem.startsWith(u8, real, rroot) and
            (real.len == rroot.len or rroot[rroot.len - 1] == std.fs.path.sep or real[rroot.len] == std.fs.path.sep))
            return;
    }
    return error.PathOutsideAllowedRoot;
}

/// The first denied column that `sql` names outside a string literal (bare,
/// quoted or table-qualified), or null. Deliberately conservative: an alias or
/// function that shares a denied column's name is refused too.
pub fn deniedColumnIn(sql: []const u8, deny: []const []const u8) ?[]const u8 {
    for (deny) |name| {
        if (name.len == 0) continue;
        var in_literal = false;
        for (sql, 0..) |c, i| {
            if (c == '\'') in_literal = !in_literal;
            if (in_literal or i + name.len > sql.len) continue;
            if (!sameName(sql[i .. i + name.len], name)) continue;
            const before_ok = i == 0 or !isIdentByte(sql[i - 1]);
            const after_ok = i + name.len == sql.len or !isIdentByte(sql[i + name.len]);
            if (before_ok and after_ok) return name;
        }
    }
    return null;
}

/// Case-insensitive, with a space in `name` also matching parser.ident_space,
/// which is how a quoted identifier's spaces reach the parsed SQL (#280), and a
/// comma parser.ident_comma.
fn sameName(sql_part: []const u8, name: []const u8) bool {
    for (sql_part, name) |a, b| {
        if (b == ' ' and (a == ' ' or a == parser.ident_space)) continue;
        if (b == ',' and (a == ',' or a == parser.ident_comma)) continue;
        if (std.ascii.toLower(a) != std.ascii.toLower(b)) return false;
    }
    return true;
}

fn isIdentByte(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// True when header `name` is a denied column or contains one as a whole word.
fn nameHoldsDenied(name: []const u8, deny: []const []const u8) bool {
    for (deny) |d| {
        if (d.len == 0 or d.len > name.len) continue;
        var i: usize = 0;
        while (i + d.len <= name.len) : (i += 1) {
            if (!std.ascii.eqlIgnoreCase(name[i .. i + d.len], d)) continue;
            const before_ok = i == 0 or !isIdentByte(name[i - 1]);
            const after_ok = i + d.len == name.len or !isIdentByte(name[i + d.len]);
            if (before_ok and after_ok) return true;
        }
    }
    return false;
}

/// The header names of `path` minus the denied ones, for SELECT * under
/// --deny-columns, written the way the parser writes a quoted identifier.
/// A name with quotes or tabs cannot be referenced, so such a file has to
/// name its columns explicitly.
fn allowedColumns(allocator: Allocator, path: []const u8, opts: options_mod.Options) ![][]u8 {
    const f = try std.fs.cwd().openFile(path, .{});
    defer f.close();
    var buf: [64 * 1024]u8 = undefined;
    const n = try f.readAll(&buf);
    const hdr = try csv.resolveMmapHeader(allocator, buf[0..n], opts);
    defer {
        hdr.deinit(allocator);
    }
    var out = std.ArrayList([]u8){};
    errdefer {
        for (out.items) |c| allocator.free(c);
        out.deinit(allocator);
    }
    outer: for (hdr.names) |raw| {
        var name = std.mem.trim(u8, raw, " \t\r");
        if (name.len >= 2 and name[0] == '"' and name[name.len - 1] == '"') name = name[1 .. name.len - 1];
        // A header that holds a denied name as a whole word is left out too:
        // "id;ssn" (a file read with the wrong delimiter), "\u{A0}ssn" (a
        // non-breaking space from a spreadsheet export), "employee ssn".
        if (nameHoldsDenied(name, opts.deny_columns)) continue :outer;
        if (std.mem.indexOfAny(u8, name, "\t\"'") != null) return error.DeniedColumnSelectStar;
        const ref = try allocator.dupe(u8, name);
        parser.hideIdentBytes(ref);
        try out.append(allocator, ref);
    }
    if (out.items.len == 0) return error.DeniedColumn;
    return out.toOwnedSlice(allocator);
}

/// The --root check plus two sandbox rules: no stdin when it is not ours to
/// read (--mcp), and under --root only regular files, since opening a named
/// pipe or a device blocks the server forever.
fn ensureReadable(allocator: Allocator, path: []const u8, opts: options_mod.Options) !void {
    if (parser.isStdin(path)) {
        if (!opts.allow_stdin) return error.PathOutsideAllowedRoot;
        return;
    }
    try ensurePathAllowed(allocator, path, opts.roots);
    if (opts.roots.len == 0) return;
    // Windows reports a directory as IsDir here rather than a stat result.
    const st = std.fs.cwd().statFile(path) catch |e| return if (e == error.IsDir) error.NotARegularFile else error.PathOutsideAllowedRoot;
    if (st.kind != .file) return error.NotARegularFile;
}

/// Runs the non-correlated subquery `sql` (the raw text captured by
/// parseInComparison for `col IN (SELECT ...)`, #124) and returns its single
/// output column's values, owned by `allocator` — the caller attaches this
/// directly to Comparison.in_values. Reuses the full `execute()` (so
/// aggregates/GROUP BY/HAVING/ORDER BY/DISTINCT inside the subquery all just
/// work) by materializing its output to a temp file and reading it back —
/// the same stage-to-temp-file pattern executeStagedJoin already uses
/// below, not a special case invented for this.
// Explicit anyerror (not inferred): this function calls resolveQuery() (to
// resolve a nested IN-subquery inside this subquery, if any) which calls
// resolveInSubqueries() which calls this function right back — a self
// recursive cycle for nested subqueries. An inferred error set on any one
// of these closes a loop the compiler can't resolve; note this is a
// DIFFERENT cycle from the one execute() used to be part of (see the
// comment in executeStagedJoin) — execute() itself no longer
// participates in subquery resolution at all (see resolveInSubqueries).
fn runSubqueryForInList(allocator: Allocator, sql: []const u8, opts: options_mod.Options) anyerror![][]u8 {
    var scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer scratch.deinit();
    const sa = scratch.allocator();

    var subquery = parser.parse(allocator, sql) catch return error.InvalidSubquery;
    defer subquery.deinit();
    if (subquery.all_columns or subquery.columns.len != 1) return error.SubqueryMustSelectOneColumn;
    // Resolve any subquery nested inside THIS subquery (e.g. `col IN (SELECT
    // ... WHERE other_col IN (SELECT ...))`) before running it — subquery
    // itself is the sole, addressable owner here, so this is safe for the
    // same reason resolveQuery must be called on the caller's own Query
    // rather than a copy (see resolveInSubqueries).
    try resolveQuery(allocator, &subquery, opts);

    const captured = blk: {
        const tmp_file = try memfile.createMemoryBackedFile(sa, "insubq");
        defer tmp_file.close();
        var sub_opts = opts;
        sub_opts.no_header = false; // always emit a header so the skip below is reliable
        sub_opts.format = .csv; // read back as CSV below, whatever the outer query prints
        sub_opts.table_mode = .off;
        try execute(allocator, subquery, tmp_file, sub_opts);
        try tmp_file.seekTo(0);
        break :blk try tmp_file.readToEndAlloc(sa, 64 * 1024 * 1024);
    };

    var values = std.ArrayListUnmanaged([]u8){};
    errdefer {
        for (values.items) |v| allocator.free(v);
        values.deinit(allocator);
    }
    const trimmed_out = std.mem.trim(u8, captured, "\n");
    if (trimmed_out.len > 0) {
        var lines = std.mem.splitScalar(u8, trimmed_out, '\n');
        _ = lines.next(); // header row (forced on above)
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            try values.append(allocator, try allocator.dupe(u8, line));
        }
    }
    return values.toOwnedSlice(allocator);
}

/// Walks a WHERE/HAVING expression tree resolving every `col IN (SELECT
/// ...)` / `col NOT IN (SELECT ...)` comparison (in_subquery_sql set) into a
/// concrete in_values list, in place, before the expression is evaluated.
/// Non-correlated by construction: the subquery has no access to the outer
/// row, so a query that would need one (e.g. referencing the outer table's
/// column) fails with a clear ColumnNotFound-style error from the subquery
/// itself rather than silently producing wrong results.
///
/// MUST be called on the caller's own addressable Query (via resolveQuery,
/// e.g. `&query` where `var query = try parser.parse(...)`), never on a
/// by-value copy such as execute()'s own `query` parameter. Expression's
/// `.comparison` variant is stored inline (copied whenever the enclosing
/// Query/Expression is copied), but `.binary`/`.unary` hold heap pointers
/// that are shared across every copy — resolving through a copy would
/// therefore mutate the caller's original data for compound (AND/OR/NOT)
/// conditions but silently miss it for a single bare comparison, which is
/// exactly backwards for freeing later: the shared case (unfixed) would
/// double-free once both the temp copy's cleanup and the original's
/// deinit() ran, and the unshared case would leak. Resolving in place, once,
/// on the one real owner, and leaving in_values for Comparison.deinit() to
/// free as it already does — normally — sidesteps both failure modes.
fn resolveInSubqueries(allocator: Allocator, expr: *parser.Expression, opts: options_mod.Options) anyerror!void {
    switch (expr.*) {
        .comparison => |*c| {
            if (c.in_subquery_sql) |sql| {
                const values = try runSubqueryForInList(allocator, sql, opts);
                allocator.free(sql);
                c.in_subquery_sql = null;
                c.in_values = values;

                // A subquery's result can be arbitrarily large — unlike a
                // hand-typed literal IN (...) list, which is always short
                // enough that in_values' linear scan is fine. Build a hash
                // set alongside it so compareValues does O(1) membership
                // instead of O(n) per row (measured ~20x slower than DuckDB
                // at 10,000 resolved values before this; see CORRECTNESS.md).
                // Heap-allocated (not stored by value) so every copy of this
                // Comparison shares the one set — same reasoning as why this
                // whole function must run on the caller's real Query, not a
                // copy: see the doc comment above.
                const set = try allocator.create(std.StringHashMap(void));
                errdefer allocator.destroy(set);
                set.* = std.StringHashMap(void).init(allocator);
                errdefer set.deinit();
                for (values) |v| try set.put(v, {});
                c.in_values_set = set;
            }
        },
        .scalar_comparison, .arith_comparison, .column_comparison => {},
        .binary => |b| {
            try resolveInSubqueries(allocator, &b.left, opts);
            try resolveInSubqueries(allocator, &b.right, opts);
        },
        .unary => |u| try resolveInSubqueries(allocator, &u.expr, opts),
    }
}

/// Public entry point: resolves every `col IN (SELECT ...)` / `col NOT IN
/// (SELECT ...)` in `query`'s WHERE and HAVING clauses (#124), in place.
/// Callers must invoke this on their own addressable Query — right after
/// parser.parse() and before execute() — never on a copy; see
/// resolveInSubqueries for why that distinction matters here specifically.
pub fn resolveQuery(allocator: Allocator, query: *parser.Query, opts: options_mod.Options) !void {
    if (query.where_expr) |*we| try resolveInSubqueries(allocator, we, opts);
    if (query.having_expr) |*he| try resolveInSubqueries(allocator, he, opts);
}

fn stageXlsx(allocator: Allocator, staged: *std.ArrayList(memfile.FileWithPath), path: []const u8) ![]const u8 {
    const csv_bytes = try xlsx.fileToCsv(allocator, path);
    defer allocator.free(csv_bytes);
    return stageBytes(allocator, staged, csv_bytes);
}

/// The path of a memory-backed file that holds `csv_bytes`.
fn stageBytes(allocator: Allocator, staged: *std.ArrayList(memfile.FileWithPath), csv_bytes: []const u8) ![]const u8 {
    const f = try memfile.createMemoryBackedFileWithPath(allocator, "staged");
    staged.append(allocator, f) catch |err| {
        f.file.close();
        f.cleanup(allocator);
        return err;
    };
    try f.file.writeAll(csv_bytes);
    return f.path;
}

/// Refuse the file when its header is not CSV csvql can answer for, as DuckDB
/// does. The scan that answers the query checks the rows
/// (simd.FusedScanResult.suspect), so no query reads the file once more.
/// Returns what to read in its place when it is empty or its lines end in a
/// carriage return alone (wellformed.replacement), which the caller frees.
fn checkInput(allocator: Allocator, file: std.fs.File, opts: options_mod.Options) !?[]u8 {
    const st = try file.stat();
    if (st.kind != .file) return null;
    if (st.size == 0) {
        // /proc files say 0 and have bytes.
        var byte: [1]u8 = undefined;
        if (try file.pread(&byte, 0) > 0) return null;
        return try wellformed.replacement(allocator, "", opts.delimiter, !opts.no_input_header);
    }
    const data = try file_map.map(file, st.size);
    defer file_map.unmap(data);
    if (try wellformed.replacement(allocator, data, opts.delimiter, !opts.no_input_header)) |bytes| {
        errdefer allocator.free(bytes);
        try wellformed.check(allocator, bytes, opts.delimiter, 1);
        return bytes;
    }
    const first = csv.firstRecord(data);
    const end = csv.findRecordEnd(data, first, opts.delimiter) orelse data.len;
    try wellformed.checkRecord(data[first..end], 1 + std.mem.count(u8, data[0..first], "\n"), opts.delimiter);
    return null;
}

/// checkInput for a file named in the query: the path to read.
fn checkedPath(allocator: Allocator, staged: *std.ArrayList(memfile.FileWithPath), path: []const u8, opts: options_mod.Options) ![]const u8 {
    const file = try std.fs.cwd().openFile(path, .{});
    defer file.close();
    const bytes = try checkInput(allocator, file, opts) orelse return path;
    defer allocator.free(bytes);
    return stageBytes(allocator, staged, bytes);
}

/// checkInput for standard input held in `file`: the file to read, which the
/// caller closes when it is not `file`.
fn checkedFile(allocator: Allocator, file: std.fs.File, opts: options_mod.Options) !std.fs.File {
    const bytes = try checkInput(allocator, file, opts) orelse return file;
    defer allocator.free(bytes);
    return memoryFile(allocator, bytes);
}

fn memoryFile(allocator: Allocator, bytes: []const u8) !std.fs.File {
    const f = try memfile.createMemoryBackedFile(allocator, "staged");
    errdefer f.close();
    try f.writeAll(bytes);
    try f.seekTo(0);
    return f;
}

pub fn execute(allocator: Allocator, parsed: parser.Query, output_file: std.fs.File, opts: options_mod.Options) !void {
    missing_column.reset(opts.deny_columns.len == 0);
    // --root sandbox: reject any file outside the allowed trees before opening.
    try ensureReadable(allocator, parsed.file_path, opts);
    for (parsed.joins) |j| try ensureReadable(allocator, j.right_file, opts);

    var query = parsed;

    // .xlsx: convert the first sheet to an in-memory CSV and point the query at it,
    // so every path below runs unchanged.
    var staged = std.ArrayList(memfile.FileWithPath){};
    defer {
        for (staged.items) |s| {
            s.file.close();
            s.cleanup(allocator);
        }
        staged.deinit(allocator);
    }
    var staged_joins: ?[]parser.JoinClause = null;
    defer if (staged_joins) |j| allocator.free(j);
    if (xlsx.isXlsx(query.file_path)) query.file_path = @constCast(try stageXlsx(allocator, &staged, query.file_path));
    if (!parser.isStdin(query.file_path)) query.file_path = @constCast(try checkedPath(allocator, &staged, query.file_path, opts));
    for (query.joins, 0..) |j, ji| {
        const sheet = if (xlsx.isXlsx(j.right_file)) try stageXlsx(allocator, &staged, j.right_file) else j.right_file;
        const path = try checkedPath(allocator, &staged, sheet, opts);
        if (path.ptr == j.right_file.ptr) continue;
        if (staged_joins == null) staged_joins = try allocator.dupe(parser.JoinClause, query.joins);
        staged_joins.?[ji].right_file = @constCast(path);
    }
    if (staged_joins) |j| query.joins = j;

    // --strict: a row whose field count differs from the header is an error,
    // not a silently padded or truncated row (#300).
    if (opts.strict) {
        if (!parser.isStdin(query.file_path)) try checkFieldCountsAt(allocator, query.file_path, opts);
        for (query.joins) |j| try checkFieldCountsAt(allocator, j.right_file, opts);
    }

    // --deny-columns: refuse a query that names a denied column anywhere, and
    // turn SELECT * into the list of allowed columns.
    var star_cols: ?[][]u8 = null;
    defer if (star_cols) |cols| {
        for (cols) |c| allocator.free(c);
        allocator.free(cols);
    };
    if (opts.deny_columns.len > 0) {
        // Without a header row the columns are c1..cN and the names in the
        // deny list match nothing, so every column would be readable.
        if (opts.no_input_header) return error.DeniedColumn;
        // Simple mode has no SQL text to check, so it is refused outright.
        if (query.sql.len == 0 or deniedColumnIn(query.sql, opts.deny_columns) != null) return error.DeniedColumn;
        for (query.columns) |c| if (starTable(splitAlias(c).expr) != null) return error.DeniedColumnSelectStar;
        if (query.all_columns) {
            if (query.joins.len > 0 or parser.isStdin(query.file_path))
                return error.DeniedColumnSelectStar;
            star_cols = try allowedColumns(allocator, query.file_path, opts);
            query.columns = star_cols.?;
            query.all_columns = false;
        }
    }

    // Normalize DATE_PART(...) → STRFTIME(...) up front so every downstream path
    // (SELECT, GROUP BY, stdin, JOIN) handles it via the existing STRFTIME machinery.
    // Slice backing is shared with the caller; freed entries are replaced with new
    // allocations from the same allocator, so query.deinit() still frees correctly.
    try rewriteDateParts(allocator, query.columns);
    try rewriteDateParts(allocator, query.group_by);

    if (parser.isStdin(query.file_path)) return executeStdin(allocator, query, try stdinFile(), output_file, opts);

    try executeRetryingLateText(allocator, query, output_file, opts, null);
}

fn stdinFile() !std.fs.File {
    return .{ .handle = if (builtin.os.tag == .windows)
        try std.os.windows.GetStdHandle(std.os.windows.STD_INPUT_HANDLE)
    else
        std.posix.STDIN_FILENO };
}

/// Whether standard input is a file, read from its start (`csvql ... < file`).
fn isWholeFile(file: std.fs.File) bool {
    if (builtin.os.tag == .windows) return false;
    const st = file.stat() catch return false;
    return st.kind == .file and (file.getPos() catch return false) == 0;
}

/// A query on `stdin`, which may be a pipe.
fn executeStdin(allocator: Allocator, parsed: parser.Query, stdin: std.fs.File, output_file: std.fs.File, opts: options_mod.Options) !void {
    var query = parsed;
    if (query.joins.len > 0) {
        // A JOIN opens its files by path.
        const spool = try memfile.createMemoryBackedFileWithPath(allocator, "stdin_spool");
        defer spool.cleanup(allocator);
        defer spool.file.close();
        try spoolTo(stdin, spool.file);
        if (try checkInput(allocator, spool.file, opts)) |bytes| {
            defer allocator.free(bytes);
            try spool.file.setEndPos(0);
            try spool.file.seekTo(0);
            try spool.file.writeAll(bytes);
        }
        if (opts.strict) try checkFieldCounts(allocator, spool.file, opts);
        query.file_path = @constCast(spool.path);
        return executeRetryingLateText(allocator, query, output_file, opts, null);
    }
    if (isWholeFile(stdin)) {
        const input = try checkedFile(allocator, stdin, opts);
        defer if (input.handle != stdin.handle) input.close();
        if (opts.strict) try checkFieldCounts(allocator, input, opts);
        return executeRetryingLateText(allocator, query, output_file, opts, input);
    }
    if (hasAggregates(query) or query.group_by.len > 0 or query.order_by != null) {
        // These read a mapped file (#175) and may read it again, for a late
        // text column. Copy the pipe into a memory-backed scratch file (memfd on
        // Linux; an immediately-unlinked temp file elsewhere, see memfile.zig, so
        // no named file is ever left behind even under SIGKILL, #177), passed
        // on as the open handle: nothing downstream opens it by path.
        const spool = try memfile.createMemoryBackedFile(allocator, "stdin_spool");
        defer spool.close();
        try spoolTo(stdin, spool);
        const input = try checkedFile(allocator, spool, opts);
        defer if (input.handle != spool.handle) input.close();
        if (opts.strict) try checkFieldCounts(allocator, input, opts);
        return executeRetryingLateText(allocator, query, output_file, opts, input);
    }
    // The rest streams, in the memory of its longest record.
    var reader = try bulk_csv.BulkCsvReader.initStream(allocator, stdin);
    defer reader.deinit();
    reader.delimiter = opts.delimiter;
    // No line break but `\r` leaves the whole input as the first record.
    const head = try reader.peek(1);
    if (try wellformed.replacement(allocator, head, opts.delimiter, !opts.no_input_header)) |bytes| {
        defer allocator.free(bytes);
        const input = try memoryFile(allocator, bytes);
        defer input.close();
        try wellformed.check(allocator, bytes, opts.delimiter, 1);
        return executeRetryingLateText(allocator, query, output_file, opts, input);
    }
    var bound = std.heap.ArenaAllocator.init(allocator);
    defer bound.deinit();
    if (query.where_expr) |we| if (parser.hasNamedValues(we)) {
        // Two columns compare by their types, those of the rows a file is
        // typed by.
        query.where_expr = try bindToData(bound.allocator(), we, try reader.peek(1 + text_columns.sample_rows), opts);
    };
    try executeSequential(allocator, query, &reader, output_file, opts);
}

/// Run the query; when a path finds text in a column the first 20,480 rows
/// typed as a number (text_columns.lateText), run it again with that column
/// typed text, as DuckDB types it when it reads every row. A path stops with
/// error.LateTextColumn before it writes a row, so the output starts over
/// clean. Every run types at least one more column, so this ends.
fn executeRetryingLateText(allocator: Allocator, parsed: parser.Query, output_file: std.fs.File, opts: options_mod.Options, spool: ?std.fs.File) !void {
    var late = options_mod.LateText{};
    var forced = std.ArrayListUnmanaged(options_mod.TextCol){};
    defer forced.deinit(allocator);
    var o = opts;
    o.late_text = &late;
    var bound = std.heap.ArenaAllocator.init(allocator);
    defer bound.deinit();
    var query = parsed;
    // A JOIN binds its own WHERE: its names are those of the joined row.
    if (query.joins.len == 0) if (query.where_expr) |we| if (parser.hasNamedValues(we)) {
        query.where_expr = try bindToFile(bound.allocator(), we, query.file_path, opts, spool);
    };
    while (true) {
        o.forced_text = forced.items;
        late.len = 0;
        if (spool) |s| try s.seekTo(0);
        const run = if (spool) |s| executeSpooled(allocator, query, output_file, o, s) else executeFileBased(allocator, query, output_file, o);
        run catch |err| {
            if (err != error.LateTextColumn) return err;
            const before = forced.items.len;
            for (late.cols()) |c| {
                for (forced.items) |f| {
                    if (f.scope == c.scope and f.col == c.col) break;
                } else try forced.append(allocator, c);
            }
            if (forced.items.len == before) return err;
            continue;
        };
        return;
    }
}

/// The columns of a mapped file, for parser.bindColumns.
const FileColumns = struct {
    gpa: Allocator,
    header: []const []const u8, // lowercase
    data: []const u8,
    start: usize, // of the first data row
    opts: options_mod.Options,

    pub fn index(self: FileColumns, name: []const u8) ?usize {
        for (self.header, 0..) |h, i| if (std.mem.eql(u8, h, name)) return i;
        return null;
    }

    pub fn isText(self: FileColumns, col: usize) bool {
        return text_columns.isText(self.gpa, self.data, self.start, self.opts, self.opts.text_scope, col);
    }
};

/// parser.bindColumns over the header of the query's file.
fn bindToFile(arena: Allocator, expr: parser.Expression, path: []const u8, opts: options_mod.Options, spool: ?std.fs.File) !parser.Expression {
    const file = spool orelse try std.fs.cwd().openFile(path, .{});
    defer if (spool == null) file.close();
    const size = (try file.stat()).size;
    if (size == 0) return error.EmptyFile;
    const data = try file_map.map(file, size);
    defer file_map.unmap(data);
    return bindToData(arena, expr, data, opts);
}

fn bindToData(arena: Allocator, expr: parser.Expression, data: []const u8, opts: options_mod.Options) !parser.Expression {
    const hinfo = csv.resolveMmapHeader(arena, data, opts) catch |err| switch (err) {
        error.NoHeader => return expr, // a header alone: no row to compare
        else => return err,
    };
    const header = try arena.alloc([]const u8, hinfo.names.len);
    for (header, hinfo.names) |*h, raw| {
        const name = std.mem.trim(u8, raw, " \t\r\n");
        const lower = try arena.alloc(u8, name.len);
        parser.normalizeHeaderName(lower, name);
        h.* = lower;
    }
    return parser.bindColumns(arena, expr, FileColumns{ .gpa = arena, .header = header, .data = data, .start = hinfo.data_start, .opts = opts });
}

/// Whether a DISTINCT without GROUP BY runs as one: all but
/// `SELECT DISTINCT *`, unless it is sorted: whole rows are mostly unique, so
/// the scans that write each new row as they meet it need less memory, and keep
/// the order of the file.
fn distinctAsGroupBy(query: parser.Query) bool {
    if (!query.distinct) return false;
    if (query.order_by != null) return true;
    for (query.columns) |c| if (starTable(c) != null) return false;
    return !query.all_columns;
}

/// The table whose columns a SELECT item stands for: `b` for `b.*`, "" (every
/// table) for `*`. Null for any other item.
fn starTable(item: []const u8) ?[]const u8 {
    if (std.mem.eql(u8, item, "*")) return "";
    if (!std.mem.endsWith(u8, item, ".*")) return null;
    const table = item[0 .. item.len - 2];
    for (table) |c| if (!isIdentChar(c)) return null;
    return if (table.len > 0) table else null;
}

/// DISTINCT without GROUP BY is GROUP BY every select column: the hash-based
/// GROUP BY engine dedups in O(n). For `*` the list stays empty and
/// executeGroupBy takes every column of the file.
fn executeDistinctAsGroupBy(allocator: Allocator, query: parser.Query, output_file: std.fs.File, opts: options_mod.Options, preopened: ?std.fs.File) !void {
    var synth_gb = try allocator.alloc([]u8, if (query.all_columns) 0 else query.columns.len);
    defer allocator.free(synth_gb);
    if (!query.all_columns) for (query.columns, 0..) |col, i| {
        synth_gb[i] = @constCast(splitAlias(col).expr);
    };
    var dq = query;
    dq.distinct = false;
    dq.group_by = synth_gb;
    return executeGroupBy(allocator, dq, output_file, opts, preopened);
}

/// A stdin query that needs every row first (aggregates, GROUP BY, ORDER
/// BY), over stdin spooled to a memory-backed file.
fn executeSpooled(allocator: Allocator, query: parser.Query, output_file: std.fs.File, opts: options_mod.Options, spool: std.fs.File) !void {
    if (query.group_by.len == 0 and hasAggregates(query)) {
        if (hasRegularColumns(query)) return error.MixedAggregateAndNonAggregateSelect;
        return executeScalarAgg(allocator, query, output_file, opts, spool);
    }
    if (hasAggregates(query) or query.group_by.len > 0) return executeGroupBy(allocator, query, output_file, opts, spool);
    // Same routing as executeFileBased, so stdin answers as a file does.
    if (distinctAsGroupBy(query)) return executeDistinctAsGroupBy(allocator, query, output_file, opts, spool);
    return executeOnFile(allocator, query, spool, output_file, opts);
}

/// Copy the rest of `from` into `dest`, a scratch file.
fn spoolTo(from: std.fs.File, dest: std.fs.File) !void {
    var buf: [1024 * 1024]u8 = undefined;
    while (true) {
        const n = try from.read(&buf);
        if (n == 0) break;
        try dest.writeAll(buf[0..n]);
    }
    try dest.seekTo(0);
}

/// File-backed dispatch: every query whose source is a real (or spooled)
/// file on disk goes through here, whether it arrived via a normal FROM
/// clause or was just spooled from stdin for aggregate support (#175).
fn executeFileBased(allocator: Allocator, query: parser.Query, output_file: std.fs.File, opts: options_mod.Options) !void {
    // executeJoin has no aggregates and no GROUP BY, which a DISTINCT is one of:
    // the joined rows are written out first and the query runs on those (#112).
    if (query.joins.len > 0) {
        if (hasAggregates(query) or query.group_by.len > 0 or joinDistinctIsStaged(query)) {
            return executeStagedJoin(allocator, query, output_file, opts);
        }
        return executeJoin(allocator, query, output_file, opts);
    }

    // Scalar aggregate (no GROUP BY): SELECT COUNT(*)/SUM/AVG/MIN/MAX
    if (query.group_by.len == 0 and hasAggregates(query)) {
        if (hasRegularColumns(query)) return error.MixedAggregateAndNonAggregateSelect;
        try executeScalarAgg(allocator, query, output_file, opts, null);
        return;
    }

    // Check for GROUP BY - requires sequential processing
    if (query.group_by.len > 0) {
        try executeGroupBy(allocator, query, output_file, opts, null);
        return;
    }

    // DISTINCT without GROUP BY: equivalent to
    // GROUP BY all select columns. Route through the fast parallel GROUP BY engine
    // for O(n) hash-based dedup instead of the O(n log n) sort-based fallback.
    if (distinctAsGroupBy(query)) return executeDistinctAsGroupBy(allocator, query, output_file, opts, null);

    const file = try std.fs.cwd().openFile(query.file_path, .{});
    defer file.close();
    try executeOnFile(allocator, query, file, output_file, opts);
}

/// A plain LIMIT can stop after a short prefix. Avoid planning chunks and
/// rendering several 8 MiB pieces before the first one is consumed. Filters,
/// DISTINCT and sorting may need the entire file even for a one-row result.
fn shortPrefix(query: parser.Query) bool {
    if (query.where_expr != null or query.distinct or query.order_by != null) return false;
    const end = sortLimit(query.offset, query.limit) orelse return false;
    return end <= 128 * 1024;
}

test "short prefix includes OFFSET and excludes unbounded scans" {
    const cases = [_]struct { []const u8, bool }{
        .{ "SELECT * FROM 't.csv' LIMIT 10", true },
        .{ "SELECT * FROM 't.csv' LIMIT 100001", true },
        .{ "SELECT id FROM 't.csv' LIMIT 131071 OFFSET 1", true },
        .{ "SELECT id FROM 't.csv' LIMIT 131071 OFFSET 2", false },
        .{ "SELECT * FROM 't.csv'", false },
        .{ "SELECT * FROM 't.csv' LIMIT 1000000", false },
        .{ "SELECT * FROM 't.csv' WHERE id > 10 LIMIT 1", false },
        .{ "SELECT DISTINCT id FROM 't.csv' LIMIT 1", false },
        .{ "SELECT id FROM 't.csv' ORDER BY id LIMIT 1", false },
    };
    for (cases) |case| {
        var query = try parser.parse(std.testing.allocator, case[0]);
        defer query.deinit();
        try std.testing.expectEqual(case[1], shortPrefix(query));
    }
}

/// Small files and short prefixes use the sequential reader.
fn executeOnFile(allocator: Allocator, query: parser.Query, file: std.fs.File, output_file: std.fs.File, opts: options_mod.Options) !void {
    const size = (try file.stat()).size;
    if (size > parallel_min_bytes and !shortPrefix(query)) {
        var worker_opts = opts;
        worker_opts.threads = scanWorkers(options_mod.effectiveThreadCount(opts), size);
        return parallel_mmap.executeParallelMapped(allocator, query, file, output_file, worker_opts);
    }
    var reader = try bulk_csv.BulkCsvReader.init(allocator, file);
    defer reader.deinit();
    reader.delimiter = opts.delimiter;
    try executeSequential(allocator, query, &reader, output_file, opts);
}

/// Execute query sequentially, on the records of `reader`. With ORDER BY it
/// reads a file: its key columns are typed first.
fn executeSequential(
    allocator: Allocator,
    query: parser.Query,
    reader: *bulk_csv.BulkCsvReader,
    output_file: std.fs.File,
    opts: options_mod.Options,
) !void {
    var writer = csv.RecordWriter.init(output_file, opts);
    defer writer.deinit();

    // Read row 0. Normally it's the header; with --no-input-header we synthesize
    // c1..cN names and keep this (owned) record as the first data row.
    const first_owned = try reader.readRecord() orelse return error.EmptyFile;
    var synth_names: ?[][]const u8 = null;
    var first_data: ?[]const []const u8 = null;
    defer {
        if (synth_names) |sn| {
            for (sn) |s| allocator.free(s);
            allocator.free(sn);
        }
        reader.freeRecord(first_owned);
    }
    const header: []const []const u8 = if (opts.no_input_header) blk: {
        const names = try allocator.alloc([]const u8, first_owned.len);
        for (names, 0..) |*nm, i| nm.* = try std.fmt.allocPrint(allocator, "c{d}", .{i + 1});
        synth_names = names;
        first_data = first_owned;
        break :blk names;
    } else first_owned;
    reader.skip_blank = !csv.blankLineIsRow(header.len);

    // Build column index map (case-insensitive)
    var column_map = std.StringHashMap(usize).init(allocator);
    defer column_map.deinit();

    // Build lowercase header once for WHERE clause evaluation
    var lower_header = try allocator.alloc([]u8, header.len);
    defer {
        for (lower_header) |lower_name| {
            allocator.free(lower_name);
        }
        allocator.free(lower_header);
    }

    for (header, 0..) |col_name_raw, idx| {
        const col_name = std.mem.trim(u8, col_name_raw, " \t\r\n"); // trim header whitespace (#101)
        // Store lowercase version for case-insensitive lookup
        const lower_name = try allocator.alloc(u8, col_name.len);
        parser.normalizeHeaderName(lower_name, col_name);
        lower_header[idx] = lower_name;
        _ = try column_map.getOrPutValue(lower_name, idx); // first occurrence of a duplicate header name wins (#102)
    }

    var output_arena = std.heap.ArenaAllocator.init(allocator);
    defer output_arena.deinit();
    const output = try scalar.OutputColumns.init(output_arena.allocator(), query, header, column_map);

    // Write output header
    try writer.writeHeader(output.names, opts.no_header);

    if (query.where_expr) |we| try parser.validateWhereExprColumns(we, lower_header);

    // OPTIMIZATION: Find WHERE column index for fast lookup (avoid HashMap in hot path)
    var where_column_idx: ?usize = null;
    if (query.where_expr) |expr| {
        if (expr == .comparison) {
            const comp = expr.comparison;
            // Find the column index using lowercase header
            for (lower_header, 0..) |lower_name, idx| {
                if (std.mem.eql(u8, lower_name, comp.column)) {
                    where_column_idx = idx;
                    break;
                }
            }
            // Unresolved column: error, don't silently treat as zero matches (#138-class bug).
            if (where_column_idx == null) return columnLookupError(comp.column);
        }
    }

    // Buffer for ORDER BY support (offset-based to avoid dangling slices on arena growth)
    var sort_offsets: ?std.ArrayList(SortRowOffsets) = null;
    var arena: ?ArenaBuffer = null;
    // Every ORDER BY key, primary first. A key not in the SELECT list is read
    // from the raw source row instead of the projected output row (#117);
    // standard SQL and DuckDB both allow sorting by an un-projected column.
    var order_keys = std.ArrayList(OrderKeySrc){};
    defer order_keys.deinit(allocator);
    defer {
        if (sort_offsets) |*offsets| offsets.deinit(allocator);
        if (arena) |*a| a.deinit();
    }

    // If ORDER BY is specified, prepare buffer and resolve every key
    if (query.order_by) |order_by| {
        sort_offsets = std.ArrayList(SortRowOffsets){};
        arena = try ArenaBuffer.init(allocator, 16 * 1024 * 1024); // 16MB initial for large result sets

        try order_keys.append(allocator, try resolveOrderKeySrc(order_by.column, order_by.order, output.names, output.specs, lower_header, allocator));
        order_keys.items[0].nulls_first = order_by.nulls_first;
        for (order_by.secondary) |sk| {
            try order_keys.append(allocator, try resolveOrderKeySrc(sk.column, sk.order, output.names, output.specs, lower_header, allocator));
            order_keys.items[order_keys.items.len - 1].nulls_first = sk.nulls_first;
        }
        // Only the key columns are typed, unless a key is a function's
        // result: its type reads its arguments' columns.
        var key_cols: std.ArrayListUnmanaged(usize) = .empty;
        defer key_cols.deinit(allocator);
        const all_cols = for (order_keys.items) |k| {
            if (k.out_idx) |oi| switch (output.specs[oi]) {
                .column => |c| try key_cols.append(allocator, c),
                .scalar => break true,
            } else try key_cols.append(allocator, k.raw_idx);
        } else false;
        const is_text = try text_columns.sampleFileColumns(allocator, reader.file, opts, opts.text_scope, if (all_cols) null else key_cols.items);
        defer allocator.free(is_text);
        for (order_keys.items) |*k| {
            const src: ?usize = if (k.out_idx) |oi| switch (output.specs[oi]) {
                .column => |c| c,
                .scalar => null,
            } else k.raw_idx;
            k.text = if (k.out_idx) |oi| switch (output.specs[oi]) {
                .column => |c| text_columns.columnIsText(is_text, c),
                .scalar => |sc| sc.resultIsText(is_text), // DuckDB's result type
            } else text_columns.columnIsText(is_text, k.raw_idx);
            if (!k.text) k.check_col = src;
        }
    }

    var distinct = DistinctRows.init(allocator);
    defer distinct.deinit();

    // Process rows
    var rows_written: i32 = 0;
    var rows_skipped: i32 = 0;

    // Pre-allocate output row buffer (reused across all rows)
    var output_row = try allocator.alloc([]const u8, output.specs.len);
    defer allocator.free(output_row);

    // Arena for per-row scalar function allocations (UPPER/LOWER/numeric formatting).
    // Retained capacity after each reset so warmup cost is amortised.
    var scalar_arena = std.heap.ArenaAllocator.init(allocator);
    defer scalar_arena.deinit();

    // Process the retained first data row (headerless), then stream the rest.
    var pending_first = first_data;
    while (true) {
        const record = if (pending_first) |p| blk: {
            pending_first = null;
            break :blk p;
        } else (try reader.readRecordSlices()) orelse break;
        // Zero-copy: record slices point into reader buffer, no freeRecord needed
        if (opts.strict and record.len != header.len) {
            ragged_line = reader.line;
            return error.RaggedRow;
        }

        // OPTIMIZATION: Fast WHERE evaluation using direct index lookup
        if (query.where_expr) |*expr| {
            if (expr.* == .comparison) {
                const comp = &expr.comparison;

                // Use precomputed column index for direct access
                if (where_column_idx) |col_idx| {
                    if (col_idx < record.len) {
                        const field_value = record[col_idx];

                        // Fast evaluation without HashMap
                        var matches = false;

                        if (comp.numeric_value) |threshold| {
                            // Numeric comparison
                            const val = simd.parseFloatFast(field_value) catch {
                                if (opts.strict) return error.StrictModeNonNumericValue;
                                continue; // Skip invalid rows
                            };
                            matches = switch (comp.operator) {
                                .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
                                .like => parser.matchLike(field_value, comp.value),
                                .ilike => parser.matchILike(field_value, comp.value),
                                .between, .is_null, .is_not_null => parser.compareValues(comp.*, field_value),
                            };
                        } else {
                            // String comparison
                            matches = parser.compareValues(comp.*, field_value);
                        }

                        if (!matches) continue;
                    } else {
                        continue; // Column doesn't exist in this row
                    }
                } else {
                    // WHERE references a column that isn't a plain header
                    // name (typo, or an unsupported pattern like a scalar
                    // function wrapping the column). Erroring is the correct
                    // behavior here — silently treating this as "zero rows
                    // match" would be indistinguishable from a genuine
                    // negative result to the caller (#138).
                    return columnLookupError(comp.column);
                }
            } else {
                // Complex expressions (AND/OR/NOT): evaluate directly without per-row HashMap
                if (!parser.evaluateDirect(expr.*, record, lower_header)) {
                    continue;
                }
            }
        }

        // Project selected columns using scalar specs (no alloc for plain columns)
        _ = scalar_arena.reset(.retain_capacity);
        for (output.specs, 0..) |spec, i| {
            output_row[i] = scalar.evalOutputCol(spec, record, scalar_arena.allocator());
        }

        if (query.distinct and !try distinct.add(output_row)) continue;

        // Either buffer for ORDER BY or write directly
        if (sort_offsets) |*offsets| {
            for (order_keys.items) |k| if (k.check_col) |c| {
                if (text_columns.lateText(opts, opts.text_scope, c, k.value(output_row, record))) return error.LateTextColumn;
            };
            // Parse numeric key NOW from the source slice (stable, from record).
            // Then store offsets into the arena — NOT slices — because arena can
            // reallocate and invalidate pointers during later rows.
            const sort_val = order_keys.items[0].value(output_row, record);
            // NaN sorts as a string: every key of a text column does.
            const numeric_key = if (order_keys.items[0].text) std.math.nan(f64) else simd.sortNumber(sort_val);
            const a = &(arena.?);
            const sort_key_start = a.pos;
            if (order_keys.items.len > 1) {
                // Multi-key: the sort key is a CSV line of every key's value,
                // so keys that aren't projected still take part (#27-class bug).
                for (order_keys.items, 0..) |k, ki| {
                    if (ki > 0) _ = try a.append(&[_]u8{opts.delimiter});
                    try appendCsvFieldToArena(a, k.value(output_row, record), opts.delimiter);
                }
            } else {
                _ = try a.append(sort_val);
            }
            const sort_key_len = a.pos - sort_key_start;

            // Build the line representation: CSV or JSON depending on format
            const line_start = a.pos;
            switch (opts.format) {
                .csv => {
                    for (output_row, 0..) |field, i| {
                        if (i > 0) _ = try a.append(&[_]u8{opts.delimiter});
                        try appendCsvOutputFieldToArena(a, field, opts.delimiter, output_row.len);
                    }
                },
                .json, .jsonl => {
                    _ = try a.append("{");
                    for (output_row, 0..) |field, i| {
                        if (i > 0) _ = try a.append(",");
                        _ = try a.append(writer.jsonKeys()[i]);
                        try appendJsonValueToArena(a, field);
                    }
                    _ = try a.append("}");
                },
            }
            const line_len = a.pos - line_start;

            try offsets.append(allocator, .{
                .numeric_key = numeric_key,
                .sort_key_start = sort_key_start,
                .sort_key_len = sort_key_len,
                .line_start = line_start,
                .line_len = line_len,
            });
            rows_written += 1;
        } else {
            // Write directly (no ORDER BY)
            // LIMIT 0 must stop before the first write, not after it (#111).
            if (query.limit == 0) break;
            if (rows_skipped < query.offset) {
                rows_skipped += 1;
                continue;
            }
            try writer.writeRecord(output_row);
            rows_written += 1;

            // Check LIMIT
            if (query.limit >= 0 and rows_written >= query.limit) {
                break;
            }

            // Flush periodically (less often with 1MB buffer)
            if (@rem(rows_written, 32768) == 0) {
                try writer.flush();
            }
        }
    }

    // Sort and write buffered rows if ORDER BY is specified
    if (sort_offsets) |*offsets| {
        if (query.order_by) |order_by| {
            // Arena is done growing — now safe to materialise real slices from offsets.
            const a = &(arena.?);
            var entries = std.ArrayList(SortEntry){};
            defer entries.deinit(allocator);
            for (offsets.items) |oe| {
                try entries.append(allocator, fast_sort.makeSortKey(
                    oe.numeric_key,
                    a.data[oe.sort_key_start..][0..oe.sort_key_len],
                    a.data[oe.line_start..][0..oe.line_len],
                    fast_sort.nullRadixKey(order_by.order == .desc, order_by.nulls_first),
                ));
            }

            const limit = sortLimit(query.offset, query.limit);

            // Multi-column ORDER BY: use comparison sort with multi-key context.
            // Single-column: use the hardware-aware fast_sort strategy (radix / heap / comparison).
            if (order_keys.items.len > 1) {
                const ctx = MultiKeyCtx{
                    .keys = order_keys.items,
                    .delimiter = opts.delimiter,
                };
                std.mem.sort(SortEntry, entries.items, ctx, MultiKeyCtx.lessThan);
                const window = outputWindow(entries.items.len, query.offset, query.limit);
                const sorted_items = entries.items[window.start..window.end];

                for (sorted_items) |entry| try writer.writeRawLine(entry.line);
            } else {
                const sorted = try fast_sort.sortEntries(
                    allocator,
                    entries.items,
                    order_by.order == .desc,
                    limit,
                );
                const window = outputWindow(sorted.len, query.offset, query.limit);

                for (sorted[window.start..window.end]) |entry| try writer.writeRawLine(entry.line);
            }
        }
    }

    try writer.finish();
    try writer.flush();
}

/// Pipelined context threaded through the recursive expand-and-emit helper.
const JoinCtx = struct {
    right: []const JoinIndex,
    left_key_idxs: []const usize,
    right_ws: []const usize,
    left_outer: []const bool,
    n_steps: usize,
    /// The functions the SELECT list computes from a merged row, whose values
    /// follow its `total_w` columns, and the memory they are made in.
    computed: []const scalar.ScalarSpec,
    total_w: usize,
    values: std.heap.ArenaAllocator,
    output_indices: []const usize,
    output_row: [][]const u8,
    where_merged_idx: ?usize,
    where_expr: ?parser.Expression,
    /// The columns a WHERE that is not one comparison names, and the map it
    /// is evaluated on, filled again for each row.
    where_cols: []const JoinWhereCol,
    where_map: std.StringHashMap([]const u8),
    /// Where rows go when they are not collected: the output, or the part of
    /// it a worker writes in its turn.
    writer: ?*csv.RecordWriter = null,
    part: ?*JoinPart = null,
    rows_written: i32,
    rows_skipped: i32,
    limit: i32,
    offset: i32,
    /// --max-join-rows (#310): joined rows past WHERE, counted across all
    /// workers. 0 = no cap; then `produced` is never touched.
    max_rows: u64 = 0,
    produced: ?*std.atomic.Value(usize) = null,
    /// ORDER BY or DISTINCT: rows are kept here, not written, and sorted,
    /// deduplicated and cut to OFFSET/LIMIT once the join is done.
    collect: ?*JoinCollect = null,
    /// The base row's record in the mapped file (parallel probe), and the
    /// right row each step put in the merged row (null: a LEFT JOIN step
    /// with no match), for rows kept by their record (JoinCollect.lines).
    base_line: []const u8 = "",
    right_sel: []?join_index.Row = &.{},
};

/// A column a JOIN's WHERE names, as it names it (`col` or `alias.col`), and
/// its place in the merged row.
const JoinWhereCol = struct { name: []const u8, midx: usize };

/// The rows of a JOIN with ORDER BY or DISTINCT: each a copy of its ORDER BY
/// key values, and either its output values (`ext`, row_sort.ValuesSource)
/// or, with `lines`, its base record in the mapped file and the right rows
/// it joined (JoinLineSource), which keeps a row to a few words.
const JoinCollect = struct {
    arena: Allocator,
    gpa: Allocator,
    /// Merged-row values of ORDER BY keys not in SELECT, for JoinTopRows.
    hidden: []const usize,
    /// ORDER BY keys, and the merged-row index of each.
    keys: []const ResolvedOrderKey = &.{},
    key_midx: []const usize = &.{},
    /// Keep rows by record (parallel probe), not by output values.
    lines: bool = false,
    /// With `lines`: keep instead the output values that are not keys,
    /// these merged-row columns (row_sort.Row.initRest, KeptSource), so
    /// the scan can give the file's pages back.
    rest_midx: ?[]const usize = null,
    rows: std.ArrayListUnmanaged(JoinSortRow) = .empty,
    /// ORDER BY with LIMIT and no DISTINCT: only the first OFFSET + LIMIT
    /// rows in sort order are kept, not every joined row.
    top: ?*JoinTopRows = null,
    /// Values that outlive the query need no copy: right-table values (merged
    /// index `base_w` up to `total_w`, arena-owned for the whole query) and, on
    /// the parallel path, base values that point into the mapped file
    /// (`base_data`). Others are only valid for their row.
    base_w: usize,
    total_w: usize,
    base_data: []const u8 = &.{},
    /// Number-typed ORDER BY source columns, checked for text past the type
    /// sample (text_columns.lateText) before a row is kept.
    late: []const JoinLateKey = &.{},
    text_opts: options_mod.Options = .{},

    /// `v`, merged-row column `midx`, as a slice that lives as long as the
    /// collected rows: copied unless it already does.
    fn keep(c: *const JoinCollect, midx: usize, v: []const u8) ![]const u8 {
        if (midx >= c.base_w and midx < c.total_w) return v;
        const d = c.base_data;
        if (d.len > 0 and @intFromPtr(v.ptr) >= @intFromPtr(d.ptr) and @intFromPtr(v.ptr) + v.len <= @intFromPtr(d.ptr) + d.len) return v;
        return c.arena.dupe(u8, v);
    }
};

/// Most output values besides the keys a JOIN row keeps (JoinCollect.rest_midx).
const max_kept_rest = 64;

/// A merged-row column the sample typed as a number: its table's scope and
/// its index within that table.
const JoinLateKey = struct { midx: usize, scope: u16, col: usize };

/// The best `cap` rows of a JOIN in ORDER BY order, as a heap whose root is
/// the worst row kept. Rows equal on every key keep join order (`seq`), so
/// the result is what the stable full sort would give. A row is compared
/// in place (`view` points into the merged row) and copied only if it is
/// kept; a row pushed out is freed.
const JoinTopRows = struct {
    cap: usize,
    keys: []const ResolvedOrderKey,
    /// Output columns then hidden keys of the row being offered.
    view: [][]const u8,
    seq: u64 = 0,
    heap: std.ArrayListUnmanaged(Entry) = .empty,
    /// The first key of the worst row kept once there are `cap`; NaN if that
    /// is no number.
    worst: f64 = std.math.nan(f64),

    const Entry = struct { row: [][]const u8, seq: u64, bytes: []u8 };

    fn before(self: *const JoinTopRows, a: []const []const u8, a_seq: u64, b: []const []const u8, b_seq: u64) bool {
        const ctx = RowSortCtx{ .keys = self.keys };
        if (RowSortCtx.lessThan(ctx, a, b)) return true;
        if (RowSortCtx.lessThan(ctx, b, a)) return false;
        return a_seq < b_seq;
    }

    /// `a` sorts after `b`: it belongs nearer the root.
    fn worse(self: *const JoinTopRows, a: Entry, b: Entry) bool {
        return self.before(b.row, b.seq, a.row, a.seq);
    }

    /// Whether the row being offered sorts after the worst one kept by the first
    /// key alone, as most rows do. False says nothing.
    fn isBehind(self: *const JoinTopRows) bool {
        if (std.math.isNan(self.worst)) return false;
        const k = self.keys[0];
        const v = simd.sortNumber(self.view[k.col_idx]);
        return if (k.order == .desc) v < self.worst else v > self.worst;
    }

    fn offer(self: *JoinTopRows, gpa: Allocator) !void {
        const seq = self.seq;
        self.seq += 1;
        if (self.cap == 0) return;
        const items = self.heap.items;
        if (items.len == self.cap and (self.isBehind() or !self.before(self.view, seq, items[0].row, items[0].seq))) return;
        var total: usize = 0;
        for (self.view) |v| total += v.len;
        const bytes = try gpa.alloc(u8, total);
        errdefer gpa.free(bytes);
        const row = try gpa.alloc([]const u8, self.view.len);
        var at: usize = 0;
        for (self.view, row) |v, *r| {
            @memcpy(bytes[at..][0..v.len], v);
            r.* = bytes[at..][0..v.len];
            at += v.len;
        }
        const e = Entry{ .row = row, .seq = seq, .bytes = bytes };
        if (items.len < self.cap) {
            self.heap.append(gpa, e) catch |err| {
                gpa.free(row);
                return err;
            };
            var i = self.heap.items.len - 1;
            while (i > 0) {
                const p = (i - 1) / 2;
                if (!self.worse(self.heap.items[i], self.heap.items[p])) break;
                std.mem.swap(Entry, &self.heap.items[i], &self.heap.items[p]);
                i = p;
            }
        } else {
            freeEntry(gpa, items[0]);
            items[0] = e;
            var i: usize = 0;
            while (true) {
                var w = i;
                const l = 2 * i + 1;
                const r = l + 1;
                if (l < items.len and self.worse(items[l], items[w])) w = l;
                if (r < items.len and self.worse(items[r], items[w])) w = r;
                if (w == i) break;
                std.mem.swap(Entry, &items[i], &items[w]);
                i = w;
            }
        }
        const k = self.keys[0];
        if (self.heap.items.len == self.cap and !k.text) self.worst = simd.sortNumber(self.heap.items[0].row[k.col_idx]);
    }

    fn freeEntry(gpa: Allocator, e: Entry) void {
        gpa.free(e.row);
        gpa.free(e.bytes);
    }

    /// The kept rows in sort order.
    fn sorted(self: *JoinTopRows) []Entry {
        std.mem.sort(Entry, self.heap.items, self, struct {
            fn lt(s: *JoinTopRows, a: Entry, b: Entry) bool {
                return s.before(a.row, a.seq, b.row, b.seq);
            }
        }.lt);
        return self.heap.items;
    }

    fn deinit(self: *JoinTopRows, gpa: Allocator) void {
        for (self.heap.items) |e| freeEntry(gpa, e);
        self.heap.deinit(gpa);
    }
};

/// Recursively fill `merged[filled_w..]` from right-table matches for `step_idx`,
/// then emit the fully-merged row when all steps are satisfied.
/// Base-row slices in `merged[0..base_w]` are zero-copy (valid for this base row's
/// expansion) and right-table slices point into the indexes (valid for the whole
/// query). A right column the query does not read stays empty.
fn expandAndEmit(merged: [][]const u8, filled_w: usize, step_idx: usize, ctx: *JoinCtx) anyerror!void {
    if (step_idx == ctx.n_steps) {
        // All join steps satisfied — apply WHERE then project and write.
        if (ctx.where_expr) |*expr| {
            if (expr.* == .comparison) {
                const comp = &expr.comparison;
                const wi = ctx.where_merged_idx orelse return; // col not resolved → skip
                const fv = merged[wi];
                const ok = if (comp.numeric_value) |thr| blk: {
                    const v = simd.parseFloatFast(fv) catch return;
                    break :blk switch (comp.operator) {
                        .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, v, thr),
                        .like => parser.matchLike(fv, comp.value),
                        .ilike => parser.matchILike(fv, comp.value),
                        .between, .is_null, .is_not_null => parser.compareValues(comp.*, fv),
                    };
                } else parser.compareValues(comp.*, fv);
                if (!ok) return;
            } else {
                // Complex WHERE (AND/OR/NOT): on a map of the columns it names.
                for (ctx.where_cols) |c| try ctx.where_map.put(c.name, merged[c.midx]);
                if (!parser.evaluate(expr.*, ctx.where_map)) return;
            }
        }
        if (ctx.computed.len > 0) {
            _ = ctx.values.reset(.retain_capacity);
            for (ctx.computed, merged[ctx.total_w..]) |spec, *v| v.* = scalar.eval(spec, merged[0..ctx.total_w], ctx.values.allocator());
        }
        if (ctx.collect) |c| {
            for (c.late) |lk| if (text_columns.lateText(c.text_opts, lk.scope, lk.col, merged[lk.midx])) return error.LateTextColumn;
            if (ctx.max_rows > 0) {
                if (ctx.produced.?.fetchAdd(1, .monotonic) >= ctx.max_rows) return error.JoinRowLimit;
            }
            const n_out = ctx.output_indices.len;
            if (c.top) |t| {
                for (ctx.output_indices, 0..) |midx, oi| t.view[oi] = merged[midx];
                for (c.hidden, 0..) |midx, hi| t.view[n_out + hi] = merged[midx];
                return t.offer(c.gpa);
            }
            // Key values are copied: the sort reads them, and copies made in
            // join order sit together, where the mapped file's are spread over
            // all of it.
            var key_buf: [32][]const u8 = undefined;
            const key_vals = if (c.keys.len <= key_buf.len) key_buf[0..c.keys.len] else try c.arena.alloc([]const u8, c.keys.len);
            for (c.key_midx, key_vals) |midx, *v| v.* = merged[midx];
            // Words: the base record and the right rows (JoinLineSource), or
            // the output values (ValuesSource).
            if (c.rest_midx) |rm| {
                var rest_buf: [max_kept_rest][]const u8 = undefined;
                for (rm, rest_buf[0..rm.len]) |midx, *v| v.* = merged[midx];
                try c.rows.append(c.gpa, try JoinSortRow.initRest(c.arena, c.keys, key_vals, c.rows.items.len, rest_buf[0..rm.len]));
                return;
            }
            const sr = try JoinSortRow.init(c.arena, if (c.lines) 2 else 1, c.keys, key_vals, c.rows.items.len);
            if (c.lines) {
                sr.setWord(0, ctx.base_line.ptr);
                sr.setWord(1, if (ctx.n_steps > 1) @ptrCast((try c.arena.dupe(?join_index.Row, ctx.right_sel)).ptr) else if (ctx.right_sel[0]) |r| @ptrCast(r) else null);
            } else {
                const row = try c.arena.alloc([]const u8, n_out);
                for (ctx.output_indices, row) |midx, *v| v.* = try c.keep(midx, merged[midx]);
                sr.setWord(0, @ptrCast(row.ptr));
            }
            try c.rows.append(c.gpa, sr);
            return;
        }
        if (ctx.limit == 0) return error.LimitReached; // stop before the first write (#111)
        if (ctx.max_rows > 0) {
            if (ctx.part) |p| p.counted += 1;
            if (ctx.produced.?.fetchAdd(1, .monotonic) >= ctx.max_rows) return error.JoinRowLimit;
        }
        if (ctx.rows_skipped < ctx.offset) {
            ctx.rows_skipped += 1;
            return;
        }
        for (ctx.output_indices, 0..) |midx, oi| ctx.output_row[oi] = merged[midx];
        if (ctx.part) |p| return p.add(ctx.output_row);
        try ctx.writer.?.writeRecord(ctx.output_row);
        ctx.rows_written += 1;
        if (ctx.limit >= 0 and ctx.rows_written >= ctx.limit) return error.LimitReached;
        return;
    }

    const lkey = merged[ctx.left_key_idxs[step_idx]];
    return expandMatches(merged, filled_w, step_idx, join_index.hashOf(lkey), ctx);
}

/// expandAndEmit for a step whose left key has the hash `hash`.
fn expandMatches(merged: [][]const u8, filled_w: usize, step_idx: usize, hash: u32, ctx: *JoinCtx) anyerror!void {
    const index = &ctx.right[step_idx];
    const rw = ctx.right_ws[step_idx];
    const right = merged[filled_w..][0..rw];
    var matches = index.find(merged[ctx.left_key_idxs[step_idx]], hash);
    var row = matches.next();
    // INNER: no match, no row. LEFT: one with the right columns empty (NULL).
    if (row == null and !ctx.left_outer[step_idx]) return;
    while (true) {
        if (ctx.right_sel.len > 0) ctx.right_sel[step_idx] = row;
        index.read(row, right);
        try expandAndEmit(merged, filled_w + rw, step_idx + 1, ctx);
        if (row == null) return;
        row = matches.next() orelse return;
    }
}

/// Writes a JOIN row kept by record (JoinCollect.lines): the base record
/// split again, each step's right row (empty for a LEFT JOIN miss), then
/// the output columns of that merged row.
const JoinLineSource = struct {
    /// The mapped base table.
    data: []const u8,
    base_w: usize,
    total_w: usize,
    right: []const JoinIndex,
    right_ws: []const usize,
    computed: []const scalar.ScalarSpec,
    output_indices: []const usize,
    delimiter: u8,
    writer: *const csv.RecordWriter,

    fn source(self: *const JoinLineSource) row_sort.Source {
        return .{ .ctx = self, .write = write, .lines = true };
    }

    fn write(ctx: *const anyopaque, s: *row_sort.Scratch, row: JoinSortRow, buf: *std.ArrayList(u8)) anyerror!void {
        const self: *const JoinLineSource = @ptrCast(@alignCast(ctx));
        const rec = try s.split(row.record(self.data, self.delimiter), self.delimiter);
        try s.vals.resize(s.gpa, self.total_w + self.computed.len);
        const merged = s.vals.items;
        for (0..self.base_w) |ci| merged[ci] = if (ci < rec.len) rec[ci] else "";
        const ext = row.word(1);
        const one: [1]?join_index.Row = .{@ptrCast(ext)};
        const sel: []const ?join_index.Row = if (self.right_ws.len == 1) &one else @as([*]const ?join_index.Row, @ptrCast(@alignCast(ext.?)))[0..self.right_ws.len];
        var at = self.base_w;
        for (self.right, self.right_ws, sel) |*index, rw, r| {
            index.read(r, merged[at..][0..rw]);
            at += rw;
        }
        for (self.computed, merged[at..]) |spec, *v| v.* = scalar.eval(spec, merged[0..self.total_w], s.unescape.allocator());
        try s.out.resize(s.gpa, self.output_indices.len);
        for (self.output_indices, s.out.items) |midx, *v| v.* = merged[midx];
        try self.writer.appendRecord(buf, s.gpa, s.out.items);
    }
};

/// The output of a JOIN with no ORDER BY. The base table is cut into
/// more chunks than there are workers; each worker takes the next one, makes
/// its rows, and writes them when every chunk before it is written.
///
/// Where a chunk starts is a guess (csv.ChunkPlan.recordAfter), made when a
/// worker takes the chunk: making them all at once would read a page of each,
/// 64 MB for a 1 GB file. It is known to be right or wrong
/// once the chunk before it is done. A worker whose guess was wrong has
/// written nothing yet, and makes the chunk's rows again from the right place.
const JoinStream = struct {
    turns: PartTurns = .{},
    /// The base table, whose first record is at `first`.
    data: []const u8,
    first: usize,
    chunks: usize,
    delimiter: u8,
    writer: *csv.RecordWriter,
    /// Where the chunk whose turn it is starts. Its worker sets the next.
    start: usize,
    /// Rows to leave out, and then to write, of that chunk and those after it:
    /// what is still to do of the query's OFFSET and LIMIT.
    skip: usize = 0,
    left: usize = std.math.maxInt(usize),
    /// The rows of one chunk that can be needed, if there is an OFFSET or a LIMIT.
    most: ?usize = null,

    /// Base table bytes to a chunk.
    const chunk_bytes = 1 << 20;

    /// Where chunk `i` starts, or the last one ends.
    fn startOf(self: *const JoinStream, i: usize) usize {
        if (i == 0) return self.first;
        if (i == self.chunks) return self.data.len;
        return csv.ChunkPlan.recordAfter(self.data, self.first + (self.data.len - self.first) / self.chunks * i, self.delimiter);
    }
};

/// The rows of the chunk a worker is at.
const JoinPart = struct {
    gpa: Allocator,
    stream: *JoinStream,
    chunk: usize = 0,
    start: usize = 0,
    /// It is this chunk's turn to write.
    turn: bool = false,
    buf: std.ArrayList(u8) = .empty,
    /// Rows counted against --max-join-rows.
    counted: u64 = 0,
    /// Rows made of the chunk, and where each one in `buf` ends: for an OFFSET
    /// or a LIMIT.
    rows: usize = 0,
    ends: std.ArrayListUnmanaged(usize) = .empty,
    /// The worker the chunk is read by, which may have met input csvql refuses.
    w: *JoinWorkerCtx,

    /// A chunk with this much to write waits for its turn, then writes as it
    /// goes: one base row may join any number of right rows.
    const max_held = 8 << 20;

    fn add(self: *JoinPart, row: []const []const u8) !void {
        try self.stream.writer.appendRecord(&self.buf, self.gpa, row);
        if (self.stream.most) |most| {
            self.rows += 1;
            try self.ends.append(self.gpa, self.buf.items.len);
            if (self.rows == most) return self.flush();
        }
        if (self.buf.items.len >= max_held) try self.flush();
    }

    /// Start the chunk's rows over.
    fn clear(self: *JoinPart) void {
        self.buf.clearRetainingCapacity();
        self.ends.clearRetainingCapacity();
        self.rows = 0;
        self.counted = 0;
        self.w.suspect = false;
    }

    /// Write what is there, once it is this chunk's turn. error.WrongStart: the
    /// chunk starts elsewhere (JoinStream.start). error.Stopped: a chunk
    /// before it failed or was the last. error.LimitReached: this one is.
    fn flush(self: *JoinPart) !void {
        try self.takeTurn();
        const s = self.stream;
        // The chunk starts where it should, so what it met is real. The rows
        // before it are out, none of it is.
        if (self.w.suspect) try wellformed.explain(self.gpa, s.data, s.delimiter, options_mod.effectiveThreadCount(self.w.opts));
        var out = self.buf.items;
        if (s.most != null) {
            const ends = self.ends.items;
            const skip = @min(s.skip, ends.len);
            const end = skip + @min(s.left, ends.len - skip);
            s.skip -= skip;
            s.left -= end - skip;
            out = if (end == skip) &.{} else out[if (skip == 0) 0 else ends[skip - 1]..ends[end - 1]];
            self.ends.clearRetainingCapacity();
        }
        try s.writer.writeChunk(out);
        self.buf.clearRetainingCapacity();
        if (s.left == 0) return error.LimitReached;
    }

    fn takeTurn(self: *JoinPart) error{ Stopped, WrongStart }!void {
        if (self.turn) return;
        if (!self.stream.turns.wait(self.chunk)) return error.Stopped;
        self.turn = true;
        if (self.stream.start != self.start) return error.WrongStart;
    }
};

/// Per-thread context for a parallel JOIN probe. All the join-shape fields are
/// shared read-only.
const JoinWorkerCtx = struct {
    data: []const u8,
    /// The worker's part of the base table; unused with `stream`.
    chunk_start: usize,
    chunk_end: usize,
    delimiter: u8,
    base_w: usize,
    total_w: usize,
    right: []const JoinIndex,
    left_key_idxs: []const usize,
    right_ws: []const usize,
    left_outer: []const bool,
    n_steps: usize,
    computed: []const scalar.ScalarSpec,
    output_indices: []const usize,
    where_merged_idx: ?usize,
    where_expr: ?parser.Expression,
    where_cols: []const JoinWhereCol,
    opts: options_mod.Options,
    parent_allocator: Allocator,
    produced: *std.atomic.Value(usize),
    err: ?anyerror = null,
    /// Where the chunk's last record really ended (see csv.ChunkPlan.accept).
    stop: usize = 0,
    /// It met input csvql refuses (see csv.ChunkPlan.acceptWorkers). Aligned
    /// so that no two workers, side by side in an array, write to one cache
    /// line: a GROUP BY on 4 threads took twice as long when they did.
    suspect: bool align(std.atomic.cache_line) = false,
    /// No ORDER BY: write the rows.
    stream: ?*JoinStream = null,
    /// ORDER BY without LIMIT: keep this chunk's rows (output columns, then
    /// the merged-row values at `hidden`) in `rows`, sorted by `sort_keys`,
    /// for the main thread to merge.
    sort_keys: ?[]const ResolvedOrderKey = null,
    key_midx: []const usize = &.{},
    late: []const JoinLateKey = &.{},
    /// ORDER BY with LIMIT: keep only this chunk's best `top_cap` rows
    /// (OFFSET + LIMIT, output columns then the merged-row values at
    /// `hidden`) in `top`, for the main thread to merge.
    top_cap: ?usize = null,
    hidden: []const usize = &.{},
    top: ?JoinTopRows = null,
    rows_arena: ?std.heap.ArenaAllocator = null,
    rows: std.ArrayListUnmanaged(JoinSortRow) = .empty,
    /// Full sort: keep these output values with each row, not its record
    /// (JoinCollect.rest_midx).
    rest_midx: ?[]const usize = null,

    fn freeRows(self: *JoinWorkerCtx) void {
        if (self.top) |*t| t.deinit(self.parent_allocator);
        self.top = null;
        self.rows.deinit(self.parent_allocator);
        self.rows = .empty;
        if (self.rows_arena) |*a| a.deinit();
        self.rows_arena = null;
    }
};

fn joinWorker(w: *JoinWorkerCtx) void {
    joinWorkerRun(w) catch |e| {
        w.err = e;
    };
}

fn joinWorkerRun(w: *JoinWorkerCtx) !void {
    var arena = std.heap.ArenaAllocator.init(w.parent_allocator);
    defer arena.deinit();
    const wa = arena.allocator();

    var ctx = JoinCtx{
        .right = w.right,
        .left_key_idxs = w.left_key_idxs,
        .right_ws = w.right_ws,
        .left_outer = w.left_outer,
        .n_steps = w.n_steps,
        .computed = w.computed,
        .total_w = w.total_w,
        .values = std.heap.ArenaAllocator.init(w.parent_allocator),
        .output_indices = w.output_indices,
        .output_row = try wa.alloc([]const u8, w.output_indices.len),
        .where_merged_idx = w.where_merged_idx,
        .where_expr = w.where_expr,
        .where_cols = w.where_cols,
        .where_map = std.StringHashMap([]const u8).init(wa),
        .rows_written = 0,
        .rows_skipped = 0,
        .limit = -1, // JoinStream applies them
        .offset = 0,
        .max_rows = w.opts.max_join_rows,
        .produced = w.produced,
    };
    defer ctx.values.deinit();
    var probe = try JoinProbe.init(w, wa);
    defer probe.deinit();

    if (w.stream) |stream| {
        var part = JoinPart{ .gpa = w.parent_allocator, .stream = stream, .w = w };
        defer part.buf.deinit(w.parent_allocator);
        defer part.ends.deinit(w.parent_allocator);
        ctx.part = &part;
        while (stream.turns.take(stream.chunks)) |chunk| {
            part.chunk = chunk;
            part.start = stream.startOf(chunk);
            const to = stream.startOf(chunk + 1);
            part.turn = false;
            const stop = while (true) {
                part.clear();
                const end = probe.run(part.start, to, &ctx);
                // An error too counts only if the chunk started where it should.
                part.takeTurn() catch |e| switch (e) {
                    error.Stopped => return,
                    error.WrongStart => {},
                };
                if (stream.start != part.start) {
                    if (part.counted > 0) _ = w.produced.fetchSub(@intCast(part.counted), .monotonic);
                    part.start = stream.start;
                    continue;
                }
                break end catch |e| {
                    stream.turns.done(false);
                    return if (e != error.LimitReached) e;
                };
            };
            part.flush() catch |e| {
                stream.turns.done(false);
                return if (e != error.LimitReached) e;
            };
            stream.start = stop;
            stream.turns.done(true);
        }
        return;
    }

    var collect: JoinCollect = undefined;
    if (w.top_cap) |cap| {
        w.top = .{ .cap = cap, .keys = w.sort_keys.?, .view = try wa.alloc([]const u8, w.output_indices.len + w.hidden.len) };
        collect = .{ .arena = wa, .gpa = w.parent_allocator, .hidden = w.hidden, .keys = w.sort_keys.?, .top = &w.top.?, .late = w.late, .text_opts = w.opts, .base_w = w.base_w, .total_w = w.total_w };
    } else {
        w.rows_arena = std.heap.ArenaAllocator.init(w.parent_allocator);
        collect = .{ .arena = w.rows_arena.?.allocator(), .gpa = w.parent_allocator, .hidden = &.{}, .keys = w.sort_keys.?, .key_midx = w.key_midx, .lines = true, .rest_midx = w.rest_midx, .late = w.late, .text_opts = w.opts, .base_w = w.base_w, .total_w = w.total_w, .base_data = w.data };
        ctx.right_sel = try wa.alloc(?join_index.Row, w.n_steps);
        // One allocation for about the chunk's rows, sized from the lines in
        // its first MB, so the list is not copied as it grows.
        const chunk = w.data[w.chunk_start..w.chunk_end];
        const first = chunk[0..@min(chunk.len, 1 << 20)];
        const lines = std.mem.count(u8, first, "\n") + 1;
        collect.rows.ensureTotalCapacity(w.parent_allocator, chunk.len / @max(1, first.len / lines) * 9 / 8 + 64) catch {};
    }
    ctx.collect = &collect;
    w.stop = try probe.run(w.chunk_start, w.chunk_end, &ctx);
    if (w.top) |*t| {
        _ = t.sorted();
    } else {
        w.rows = collect.rows;
        // Rows equal on every key keep file order in the chunk (seq).
        JoinSortRow.sort(w.sort_keys.?, w.rows.items);
    }
}

/// Reads base rows and joins them, a few at a time: the first step's slots and
/// then its rows are asked for ahead, as each is a wait for memory when the
/// right table is large.
const JoinProbe = struct {
    w: *JoinWorkerCtx,
    splitter: simd.FieldSplitter,
    unescape: std.heap.ArenaAllocator,
    /// `batch` merged rows of `width` values, one after the other.
    merged: [][]const u8,
    width: usize,

    const batch = 32;

    fn init(w: *JoinWorkerCtx, a: Allocator) !JoinProbe {
        const width = w.total_w + w.computed.len;
        const merged = try a.alloc([]const u8, batch * width);
        @memset(merged, "");
        return .{
            .w = w,
            .splitter = simd.FieldSplitter.init(w.parent_allocator),
            .unescape = std.heap.ArenaAllocator.init(w.parent_allocator),
            .merged = merged,
            .width = width,
        };
    }

    fn deinit(self: *JoinProbe) void {
        self.splitter.deinit();
        self.unescape.deinit();
    }

    /// Join the base records that start in [from, to). Returns where the last
    /// of them ended, or `from`.
    fn run(self: *JoinProbe, from: usize, to: usize, ctx: *JoinCtx) !usize {
        const w = self.w;
        const data = w.data;
        const first = &w.right[0];
        // Pages go back as the scan passes them, unless the full sort keeps
        // rows by their record in the file (JoinCollect.lines): written rows,
        // the top-K heap's copies and kept output values do not read it again.
        var release = file_map.Releaser.init(if (w.sort_keys == null or w.top_cap != null or w.rest_midx != null) data else &.{}, from);
        defer if (w.stream != null) file_map.releaseRange(data, from, @min(to, data.len));
        var lines: [batch][]const u8 = undefined;
        var hashes: [batch]u32 = undefined;
        var pos = from;
        while (pos < to) {
            release.at(data.ptr + pos);
            _ = self.unescape.reset(.retain_capacity);
            var n: usize = 0;
            while (n < batch and pos < to) {
                const scan = simd.scanRecordEnd(data, pos, w.delimiter);
                if (scan.suspect) w.suspect = true;
                const nl = scan.end orelse data.len;
                var end = nl;
                if (end > pos and data[end - 1] == '\r') end -= 1;
                const line = data[pos..end];
                pos = nl + 1;
                // A blank line splits into one empty field: the row it is in a
                // one-column file (csv.blankLineIsRow); otherwise skip it.
                if (line.len == 0 and !csv.blankLineIsRow(w.base_w)) continue;
                const rec = try self.splitter.split(line, w.delimiter);
                simd.unescapeSplitFields(self.unescape.allocator(), line, rec);
                const merged = self.merged[n * self.width ..][0..w.base_w];
                for (merged, 0..) |*v, ci| v.* = if (ci < rec.len) rec[ci] else "";
                lines[n] = line;
                hashes[n] = join_index.hashOf(merged[w.left_key_idxs[0]]);
                first.prefetchSlot(hashes[n]);
                n += 1;
            }
            for (hashes[0..n]) |h| first.prefetchRow(h);
            for (hashes[0..n], lines[0..n], 0..) |h, line, i| {
                ctx.base_line = line;
                try expandMatches(self.merged[i * self.width ..][0..self.width], w.base_w, 0, h, ctx);
            }
        }
        return @min(pos, data.len);
    }
};

fn isIdentChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}
fn isIdentStartChar(c: u8) bool {
    return std.ascii.isAlphabetic(c) or c == '_';
}

/// Rewrite every "alias.column" reference in `text` to the bare "column" —
/// used to translate a query written against qualified JOIN columns into one
/// that can run against the flattened, materialized single-table result
/// (issue #112). Returns error.AmbiguousColumnReference if the bare name
/// collides across the joined tables' own headers, rather than silently
/// picking one.
fn dealiasText(aa: Allocator, text: []const u8, aliases: []const []const u8, dups: *const std.StringHashMap(void)) ![]const u8 {
    var out = std.ArrayListUnmanaged(u8){};
    var i: usize = 0;
    var after_as = false;
    outer: while (i < text.len) {
        // A text literal is no name; what is quoted after AS is an alias.
        if (text[i] == '\'' or (text[i] == '"' and after_as)) {
            const end = std.mem.indexOfScalarPos(u8, text, i + 1, text[i]) orelse text.len - 1;
            try out.appendSlice(aa, text[i .. end + 1]);
            i = end + 1;
            after_as = false;
            continue;
        }
        const at_boundary = i == 0 or !isIdentChar(text[i - 1]);
        if (at_boundary) {
            for (aliases) |al| {
                if (i + al.len < text.len and
                    std.ascii.eqlIgnoreCase(text[i .. i + al.len], al) and
                    text[i + al.len] == '.' and
                    i + al.len + 1 < text.len and
                    isIdentStartChar(text[i + al.len + 1]))
                {
                    var j = i + al.len + 1;
                    while (j < text.len and isIdentChar(text[j])) : (j += 1) {}
                    const bare = text[i + al.len + 1 .. j];
                    var lower_buf: [256]u8 = undefined;
                    if (bare.len <= lower_buf.len) {
                        const lower = std.ascii.lowerString(lower_buf[0..bare.len], bare);
                        if (dups.contains(lower)) {
                            // The staged file names this column "alias.col"
                            // (executeJoinImpl with qualify_dup_headers), so
                            // keep the qualified form.
                            try out.appendSlice(aa, al);
                            try out.append(aa, '.');
                            try out.appendSlice(aa, bare);
                            i = j;
                            continue :outer;
                        }
                    }
                    try out.appendSlice(aa, bare);
                    i = j;
                    continue :outer;
                }
            }
            // A bare name that exists in more than one joined table has no
            // single column to resolve to. The name after AS is an output
            // alias, not a reference.
            if (isIdentStartChar(text[i])) {
                var j = i + 1;
                while (j < text.len and isIdentChar(text[j])) : (j += 1) {}
                const word = text[i..j];
                var lower_buf: [256]u8 = undefined;
                if (!after_as and word.len <= lower_buf.len and (j >= text.len or text[j] != '.')) {
                    const lower = std.ascii.lowerString(lower_buf[0..word.len], word);
                    if (dups.contains(lower)) return error.AmbiguousColumnReference;
                }
                after_as = std.ascii.eqlIgnoreCase(word, "as");
                try out.appendSlice(aa, word);
                i = j;
                continue :outer;
            }
        }
        try out.append(aa, text[i]);
        i += 1;
    }
    return out.items;
}

/// Whether DISTINCT over a JOIN runs on the joined rows as it does on a file
/// (executeStagedJoin): unless it is sorted by what it does not select, or by
/// anything for `*`, which only executeJoin can do.
fn joinDistinctIsStaged(query: parser.Query) bool {
    if (!query.distinct) return false;
    const ob = query.order_by orelse return true;
    if (query.all_columns or !isSelected(query, ob.column)) return false;
    for (ob.secondary) |k| if (!isSelected(query, k.column)) return false;
    return true;
}

/// Whether an ORDER BY key is a SELECT item: its place, its alias, or its text
/// with or without the table's alias.
fn isSelected(query: parser.Query, key: []const u8) bool {
    if (std.fmt.parseInt(usize, key, 10)) |n| return n >= 1 and n <= query.columns.len else |_| {}
    for (query.columns) |c| {
        const item = splitAlias(c);
        if (item.alias) |a| if (std.ascii.eqlIgnoreCase(a, key)) return true;
        if (std.ascii.eqlIgnoreCase(item.expr, key)) return true;
        if (outputName(item.expr)) |name| if (std.ascii.eqlIgnoreCase(name, key)) return true;
        // ORDER BY t.col of a bare `col`.
        if (outputName(key)) |name| if (std.ascii.eqlIgnoreCase(item.expr, name)) return true;
    }
    return false;
}

/// A name of a file's header as the query's names are looked up.
fn normalizedName(a: Allocator, raw: []const u8) ![]u8 {
    const name = std.mem.trim(u8, raw, " \t\r\n"); // (#101)
    const lower = try a.alloc(u8, name.len);
    parser.normalizeHeaderName(lower, name);
    return lower;
}

/// The `col` of an expression that is only `table.col`.
fn outputName(expr: []const u8) ?[]const u8 {
    const dot = std.mem.indexOfScalar(u8, expr, '.') orelse return null;
    for ([_][]const u8{ expr[0..dot], expr[dot + 1 ..] }) |name| {
        if (name.len == 0 or !isIdentStartChar(name[0])) return null;
        for (name) |c| if (!isIdentChar(c)) return null;
    }
    return expr[dot + 1 ..];
}

/// JOIN + aggregate/GROUP BY/HAVING (issue #112) or DISTINCT. executeJoin itself
/// has no aggregation logic — it only does row-by-row projection. Rather than
/// reimplementing accumulation a third time inside the join path, materialize
/// the joined+filtered rows (WHERE already applied) to a temp CSV with a flat
/// (bare-name) schema of the columns the query names, dealias the
/// query's qualified column references to match, and delegate to the
/// existing, already-hardened executeScalarAgg/executeGroupBy machinery.
fn executeStagedJoin(
    allocator: Allocator,
    query: parser.Query,
    output_file: std.fs.File,
    opts: options_mod.Options,
) !void {
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const aa = arena.allocator();

    var aliases = std.ArrayListUnmanaged([]const u8){};
    try aliases.append(aa, query.joins[0].left_alias);
    for (query.joins) |j| try aliases.append(aa, j.right_alias);

    // Each table's column names, as its file has them.
    const table_names = try aa.alloc([]const []const u8, aliases.items.len);

    // Detect bare column names that collide across the joined tables' own
    // headers — a qualified reference to one of these can't be safely
    // dealiased without knowing which table's copy was actually meant.
    var seen_names = std.StringHashMap(void).init(aa);
    var dup_names = std.StringHashMap(void).init(aa);
    {
        var file_paths = std.ArrayListUnmanaged([]const u8){};
        try file_paths.append(aa, query.file_path);
        for (query.joins) |j| try file_paths.append(aa, j.right_file);
        for (file_paths.items, table_names) |fp, *names| {
            const f = try std.fs.cwd().openFile(fp, .{});
            defer f.close();
            const stat = try f.stat();
            const data = try file_map.map(f, stat.size);
            defer file_map.unmap(data);
            const hinfo = try csv.resolveMmapHeader(aa, data, opts);
            const own = try aa.alloc([]const u8, hinfo.names.len);
            names.* = own;
            for (hinfo.names, own) |raw, *name| {
                name.* = try aa.dupe(u8, std.mem.trim(u8, raw, " \t\r\n"));
                const lower = try normalizedName(aa, raw);
                if (seen_names.contains(lower)) {
                    try dup_names.put(lower, {});
                } else {
                    try seen_names.put(lower, {});
                }
            }
        }
    }

    // Dealias SELECT columns and GROUP BY (raw expression text).
    var selected = std.ArrayListUnmanaged([]u8){};
    for (query.columns) |col| {
        if (starTable(col)) |table| {
            var found = false;
            for (aliases.items, table_names) |alias, names| {
                if (table.len > 0 and !std.ascii.eqlIgnoreCase(table, alias)) continue;
                found = true;
                for (names) |name| {
                    const ref = try aa.dupe(u8, name); // as the parser writes a quoted name
                    parser.hideIdentBytes(ref);
                    const dup = dup_names.contains(try normalizedName(aa, name));
                    try selected.append(aa, if (dup) try std.fmt.allocPrint(aa, "{s}.{s} AS {s}", .{ alias, ref, ref }) else ref);
                }
            }
            if (!found) return error.ColumnNotFound;
            continue;
        }
        const text = try dealiasText(aa, col, aliases.items, &dup_names);
        // Still "table.col": a name that both tables have. The output has
        // `col`, as that table's file spells it.
        const name = outputName(text) orelse {
            try selected.append(aa, @constCast(text));
            continue;
        };
        var spelled = name;
        for (aliases.items, table_names) |alias, names| {
            if (!std.ascii.eqlIgnoreCase(alias, text[0 .. text.len - name.len - 1])) continue;
            for (names) |n| if (std.ascii.eqlIgnoreCase(n, name)) {
                spelled = n;
            };
        }
        try selected.append(aa, try std.fmt.allocPrint(aa, "{s} AS {s}", .{ text, spelled }));
    }
    const new_columns = selected.items;
    var new_group_by = try aa.alloc([]u8, query.group_by.len);
    for (query.group_by, 0..) |col, i| {
        new_group_by[i] = @constCast(try dealiasText(aa, col, aliases.items, &dup_names));
    }

    // Dealias HAVING (single top-level comparison — matches this codebase's
    // existing scope for CASE WHEN and similar features).
    var new_having: ?parser.Expression = null;
    if (query.having_expr) |hexpr| {
        if (hexpr == .comparison) {
            var c = hexpr.comparison;
            c.column = @constCast(try dealiasText(aa, c.column, aliases.items, &dup_names));
            new_having = .{ .comparison = c };
        } else {
            new_having = hexpr;
        }
    }

    // Dealias ORDER BY (primary + secondary keys).
    var new_order_by: ?parser.OrderBy = null;
    if (query.order_by) |ob| {
        var secondary = try aa.alloc(parser.OrderByKey, ob.secondary.len);
        for (ob.secondary, 0..) |k, i| {
            secondary[i] = .{ .column = @constCast(try dealiasText(aa, k.column, aliases.items, &dup_names)), .order = k.order, .nulls_first = k.nulls_first };
        }
        new_order_by = .{
            .column = @constCast(try dealiasText(aa, ob.column, aliases.items, &dup_names)),
            .order = ob.order,
            .nulls_first = ob.nulls_first,
            .secondary = secondary,
        };
    }

    // What stage 2 reads: a column is written if its name is anywhere in this.
    var read_text = std.ArrayListUnmanaged(u8){};
    for (new_columns) |c| try read_text.print(aa, "{s}\n", .{c});
    for (new_group_by) |c| try read_text.print(aa, "{s}\n", .{c});
    if (new_order_by) |ob| {
        try read_text.print(aa, "{s}\n", .{ob.column});
        for (ob.secondary) |k| try read_text.print(aa, "{s}\n", .{k.column});
    }
    // HAVING is parsed already: only a single comparison's column is at hand.
    const read_all = if (new_having) |h| h != .comparison else false;
    if (new_having) |h| if (h == .comparison) try read_text.print(aa, "{s}\n", .{h.comparison.column});

    // ── Stage 1: materialize the joined+filtered rows (no LIMIT) ──
    const staged = try memfile.createMemoryBackedFileWithPath(aa, "joinagg");
    defer staged.cleanup(aa);
    // Kept open through stage 2, not just stage 1: on Linux, staged.path is
    // /proc/self/fd/N, which only resolves while fd N is still open in this
    // process — closing it right after stage 1 would make stage 2's reopen
    // of that path fail with ENOENT.
    defer staged.file.close();
    const tmp_path = staged.path;

    {
        const tmp_file = staged.file;
        var stage1_query = query;
        stage1_query.all_columns = true;
        stage1_query.columns = &[_][]u8{};
        stage1_query.group_by = &[_][]u8{};
        stage1_query.having_expr = null;
        stage1_query.order_by = null;
        stage1_query.limit = -1;
        stage1_query.offset = 0;
        stage1_query.distinct = false;
        var stage1_opts = opts;
        stage1_opts.no_header = false;
        stage1_opts.format = .csv;
        // SELECT DISTINCT * keeps the names it would have without DISTINCT.
        const staging: ?JoinStaging = if (query.all_columns) null else .{ .read = if (read_all) null else read_text.items };
        try executeJoinImpl(allocator, stage1_query, tmp_file, stage1_opts, staging);
    }

    // ── Stage 2: run the (dealiased) aggregate/GROUP BY query against it ──
    var stage2_query = query;
    stage2_query.file_path = @constCast(tmp_path);
    stage2_query.joins = &[_]parser.JoinClause{};
    stage2_query.where_expr = null; // already applied in stage 1
    stage2_query.columns = new_columns;
    stage2_query.group_by = new_group_by;
    stage2_query.having_expr = new_having;
    stage2_query.order_by = new_order_by;
    var stage2_opts = opts;
    stage2_opts.no_input_header = false;
    stage2_opts.text_scope = options_mod.materialized_scope;

    // Dispatch directly to the leaf function instead of recursing through
    // execute() — avoids a self-recursive call in the middle of execute()'s
    // own dispatch, which forced an anyerror!void signature and caused a
    // severe compile-time blowup on at least one build configuration.
    if (stage2_query.group_by.len > 0) return executeGroupBy(allocator, stage2_query, output_file, stage2_opts, null);
    if (hasAggregates(stage2_query)) return executeScalarAgg(allocator, stage2_query, output_file, stage2_opts, null);
    if (distinctAsGroupBy(stage2_query)) return executeDistinctAsGroupBy(allocator, stage2_query, output_file, stage2_opts, null);
    try executeOnFile(allocator, stage2_query, staged.file, output_file, stage2_opts);
}

/// Execute a JOIN of two or more CSV files as a pipelined hash join.
///
/// The right-side tables are read into indexes upfront (JoinIndex), with the
/// columns the query reads. The left (base) table is then streamed: for each
/// base row, expandAndEmit() recursively fills a merged_row[] buffer through all
/// join steps and writes matching rows directly to output.
fn executeJoin(
    allocator: Allocator,
    query: parser.Query,
    output_file: std.fs.File,
    opts: options_mod.Options,
) !void {
    return executeJoinImpl(allocator, query, output_file, opts, null);
}

/// How executeStagedJoin stages a join.
const JoinStaging = struct {
    /// The text of the expressions the next stage evaluates: only columns named
    /// in it are written, or all for null.
    read: ?[]const u8,

    fn reads(self: JoinStaging, name: []const u8) bool {
        return namesColumn(self.read orelse return true, name);
    }
};

/// Whether the SQL `text` may name the column `name`: false is certain.
fn namesColumn(text: []const u8, name: []const u8) bool {
    // A name written in quotes may differ from the header's text.
    for (name) |c| if (!isIdentChar(c)) return true;
    var from: usize = 0;
    while (std.ascii.indexOfIgnoreCasePos(text, from, name)) |at| : (from = at + 1) {
        const end = at + name.len;
        if ((at == 0 or !isIdentChar(text[at - 1])) and (end == text.len or !isIdentChar(text[end]))) return true;
    }
    return false;
}

/// The columns of a JOIN's merged row that a table has.
const AliasRange = struct { name: []const u8, start: usize, width: usize };

/// With `staging`, SELECT * output names a column that exists in more than one
/// joined table "alias.col" instead of the bare name, so GROUP BY d.dept can
/// still pick one of two "dept" columns after the join is flattened.
fn executeJoinImpl(
    allocator: Allocator,
    parsed: parser.Query,
    output_file: std.fs.File,
    opts: options_mod.Options,
    staging: ?JoinStaging,
) !void {
    var query = parsed;
    var arena = std.heap.ArenaAllocator.init(allocator);
    defer arena.deinit();
    const aa = arena.allocator();
    const joins = query.joins;
    std.debug.assert(joins.len > 0);
    var join_rows_produced = std.atomic.Value(usize).init(0);

    // ── Step 1: Read base schema (header only; rows are streamed in Step 4) ──
    const base_file = try std.fs.cwd().openFile(query.file_path, .{});
    defer base_file.close();
    var base_reader = try bulk_csv.BulkCsvReader.init(allocator, base_file);
    defer base_reader.deinit();
    base_reader.delimiter = opts.delimiter;

    const base_hdr_raw = try base_reader.readRecord() orelse return error.EmptyFile;
    defer base_reader.freeRecord(base_hdr_raw);
    const base_w = base_hdr_raw.len;
    base_reader.skip_blank = !csv.blankLineIsRow(base_w);
    // Every table's column names, base table first: as they are looked up, and
    // as the files have them. Headerless: c1..cN for each table; base_hdr_raw is
    // then the first data row (Step 4).
    var acc_hdrs = std.ArrayList([]const u8){};
    var file_names = std.ArrayList([]const u8){};
    for (base_hdr_raw, 0..) |col, i| {
        const name = if (opts.no_input_header) try std.fmt.allocPrint(aa, "c{d}", .{i + 1}) else std.mem.trim(u8, col, " \t\r\n");
        try file_names.append(aa, name);
        try acc_hdrs.append(aa, try normalizedName(aa, name));
    }

    // ── Step 2: Read the right tables' headers; resolve the join keys ────────
    // right_srcs[ji] : right table ji, mapped, for its index (Step 4)
    // left_key_idxs[ji]: index of the left join key in the accumulated schema at step ji
    // right_ws[ji]   : column count for right table ji
    //
    // alias_ranges[0] = base table; alias_ranges[1..] = right tables in join order.
    // Each entry records which contiguous slice of acc_hdrs belongs to that alias,
    // enabling precise alias.col → index lookups without first-hit collisions.
    const right_srcs = try aa.alloc(join_index.Source, joins.len);
    @memset(right_srcs, .{ .data = &.{}, .start = 0, .delimiter = opts.delimiter, .key_col = 0, .kept = &.{} });
    defer for (right_srcs) |src| if (src.data.len > 0) file_map.unmap(src.data);
    var left_key_idxs = try aa.alloc(usize, joins.len);
    var right_ws = try aa.alloc(usize, joins.len);
    const left_outer = try aa.alloc(bool, joins.len);
    for (joins, left_outer) |j, *lo| lo.* = j.left;
    var alias_ranges = try aa.alloc(AliasRange, joins.len + 1);
    alias_ranges[0] = .{ .name = joins[0].left_alias, .start = 0, .width = base_w };
    var acc_offset: usize = base_w;

    for (joins, 0..) |join, ji| {
        // Resolve left join key using alias-range-precise lmap.
        // For each table already in acc_hdrs, register both bare (first-seen wins)
        // and alias-qualified (precise, always-correct) names.
        var lmap = std.StringHashMap(usize).init(aa);
        for (alias_ranges[0 .. ji + 1]) |ar| {
            for (0..ar.width) |ci| {
                const idx = ar.start + ci;
                const bare_col = acc_hdrs.items[idx];
                // bare: first-seen wins (unambiguous bare refs still work)
                const bgop = try lmap.getOrPut(bare_col);
                if (!bgop.found_existing) bgop.value_ptr.* = idx;
                // qualified alias.col: always set the correct value for this alias
                if (ar.name.len > 0) {
                    const qname = try std.fmt.allocPrint(aa, "{s}.{s}", .{ ar.name, bare_col });
                    try lmap.put(qname, idx);
                }
            }
        }
        left_key_idxs[ji] = lmap.get(join.left_col) orelse return error.JoinColumnNotFound;

        const rf = try std.fs.cwd().openFile(join.right_file, .{});
        defer rf.close();
        const right_size = (try rf.stat()).size;
        if (right_size == 0) return error.EmptyFile;
        const right_data = try file_map.map(rf, right_size);
        right_srcs[ji].data = right_data;

        const body = csv.firstRecord(right_data);
        const hdr_end = csv.findRecordEnd(right_data, body, opts.delimiter) orelse right_data.len;
        const hdr_line = std.mem.trimRight(u8, right_data[body..hdr_end], "\r");
        var hdr_splitter = simd.FieldSplitter.init(aa);
        const rh_raw = try hdr_splitter.split(hdr_line, opts.delimiter);
        simd.unescapeSplitFields(aa, hdr_line, rh_raw);
        // Headerless: the first record is data, not a header.
        right_srcs[ji].start = if (opts.no_input_header) body else @min(hdr_end + 1, right_data.len);
        const rw = rh_raw.len;
        right_ws[ji] = rw;
        // Record alias range for this right table before extending acc_hdrs.
        alias_ranges[ji + 1] = .{ .name = join.right_alias, .start = acc_offset, .width = rw };
        acc_offset += rw;

        var right_col_map = std.StringHashMap(usize).init(aa);
        for (rh_raw, 0..) |col, i| {
            // Copied: the splitter's fields point into the file, unmapped before
            // the header is written.
            const own = if (opts.no_input_header) try std.fmt.allocPrint(aa, "c{d}", .{i + 1}) else try aa.dupe(u8, std.mem.trim(u8, col, " \t\r\n"));
            const name = try normalizedName(aa, own);
            try file_names.append(aa, own);
            try acc_hdrs.append(aa, name);
            try right_col_map.put(name, i);
            if (join.right_alias.len > 0) {
                const qname = try std.fmt.allocPrint(aa, "{s}.{s}", .{ join.right_alias, name });
                try right_col_map.put(qname, i);
            }
        }
        right_srcs[ji].key_col = right_col_map.get(join.right_col) orelse return error.JoinColumnNotFound;
    }

    const final_headers = acc_hdrs.items;
    const total_w = final_headers.len;

    // ── Step 3: col_map, ambiguity counts, output indices, WHERE index ────────
    var col_map = std.StringHashMap(usize).init(aa);
    var bare_count = std.StringHashMap(usize).init(aa);
    for (final_headers, 0..) |h, i| {
        // bare name: first-seen wins (col_map lookup for unqualified columns)
        const bgop = try col_map.getOrPut(h);
        if (!bgop.found_existing) bgop.value_ptr.* = i;
        const bare_h = if (std.mem.indexOf(u8, h, ".")) |d| h[d + 1 ..] else h;
        const bc_gop = try bare_count.getOrPut(bare_h);
        if (!bc_gop.found_existing) bc_gop.value_ptr.* = 0;
        bc_gop.value_ptr.* += 1;
    }
    // Register alias.col → precise index using alias_ranges.
    // This replaces the old first-hit getOrPut loops that could map b.id → a.id.
    for (alias_ranges) |ar| {
        if (ar.name.len == 0) continue;
        for (0..ar.width) |ci| {
            const idx = ar.start + ci;
            const qname = try std.fmt.allocPrint(aa, "{s}.{s}", .{ ar.name, final_headers[idx] });
            try col_map.put(qname, idx); // always correct: no first-hit collision
        }
    }

    // The names that more than one table has.
    var ambiguous = std.StringArrayHashMapUnmanaged(void){};
    for (final_headers) |h| if ((bare_count.get(h) orelse 0) > 1) try ambiguous.put(aa, h, {});

    // Each output value's place in the merged row. The functions of the SELECT
    // list follow the tables' columns there.
    var output_indices = std.ArrayList(usize){};
    var output_header_names = std.ArrayList([]const u8){};
    var computed = std.ArrayListUnmanaged(scalar.ScalarSpec){};
    var computed_text = std.ArrayListUnmanaged([]const u8){};

    if (query.all_columns) {
        for (0..total_w) |i| {
            const h = final_headers[i];
            const shown = file_names.items[i];
            if (staging) |s| if (!s.reads(h)) continue;
            try output_indices.append(aa, i);
            if (staging != null and (bare_count.get(h) orelse 0) > 1) {
                for (alias_ranges) |ar| {
                    if (ar.name.len > 0 and i >= ar.start and i < ar.start + ar.width) {
                        try output_header_names.append(aa, try std.fmt.allocPrint(aa, "{s}.{s}", .{ ar.name, shown }));
                        break;
                    }
                } else try output_header_names.append(aa, shown);
            } else try output_header_names.append(aa, shown);
        }
        // COUNT(*) alone reads no column but needs the rows.
        if (output_indices.items.len == 0) {
            try output_indices.append(aa, left_key_idxs[0]);
            try output_header_names.append(aa, file_names.items[left_key_idxs[0]]);
        }
    } else {
        for (query.columns) |col| {
            if (starTable(col)) |table| {
                var found = false;
                for (alias_ranges) |ar| {
                    if (table.len > 0 and !std.ascii.eqlIgnoreCase(table, ar.name)) continue;
                    found = true;
                    for (ar.start..ar.start + ar.width) |i| {
                        try output_indices.append(aa, i);
                        try output_header_names.append(aa, file_names.items[i]);
                    }
                }
                if (!found) return error.ColumnNotFound;
                continue;
            }
            const item = splitAlias(col);
            const name = try std.ascii.allocLowerString(aa, item.expr);
            if (col_map.get(name)) |idx| {
                if (ambiguous.contains(name)) return error.AmbiguousColumnReference;
                try output_indices.append(aa, idx);
                try output_header_names.append(aa, item.alias orelse file_names.items[idx]);
                continue;
            }
            const function = try scalar.tryParseScalarAt(item.expr, col_map, aa, query.now_ts) orelse return scalar.columnLookupError(item.expr);
            for (ambiguous.keys()) |n| if (namesColumn(item.expr, n)) {
                // Named, in a string or as `t.name`, or read by that name?
                var others = try col_map.clone();
                _ = others.remove(n);
                _ = scalar.tryParseScalarAt(item.expr, others, aa, query.now_ts) catch return error.AmbiguousColumnReference;
            };
            try output_indices.append(aa, total_w + computed.items.len);
            try output_header_names.append(aa, item.alias orelse item.expr);
            try computed.append(aa, function);
            try computed_text.append(aa, item.expr);
        }
    }

    if (query.where_expr) |we| if (parser.hasNamedValues(we)) {
        const JoinColumns = struct {
            aa: Allocator,
            map: std.StringHashMap(usize),
            ranges: []const AliasRange,
            query: *const parser.Query,
            opts: options_mod.Options,

            pub fn index(self: @This(), name: []const u8) ?usize {
                return self.map.get(name);
            }

            pub fn isText(self: @This(), midx: usize) bool {
                for (self.ranges, 0..) |ar, ri| {
                    if (midx < ar.start or midx >= ar.start + ar.width) continue;
                    const path = if (ri == 0) self.query.file_path else self.query.joins[ri - 1].right_file;
                    const f = std.fs.cwd().openFile(path, .{}) catch return false;
                    defer f.close();
                    const col = midx - ar.start;
                    const is_text = text_columns.sampleFileColumns(self.aa, f, self.opts, @intCast(ri), &.{col}) catch return false;
                    return text_columns.columnIsText(is_text, col);
                }
                return false;
            }
        };
        query.where_expr = try parser.bindColumns(aa, we, JoinColumns{ .aa = aa, .map = col_map, .ranges = alias_ranges, .query = &query, .opts = opts });
    };
    if (query.where_expr) |we| {
        try parser.validateWhereExprColumnsMap(we, col_map);
        var names = std.StringArrayHashMapUnmanaged(void){};
        try parser.whereExprColumns(aa, we, col_map, &names);
        for (names.keys()) |n| if (ambiguous.contains(n)) return error.AmbiguousColumnReference;
    }

    var where_merged_idx: ?usize = null;
    if (query.where_expr) |expr| {
        if (expr == .comparison) {
            const col = expr.comparison.column;
            if (col_map.get(col)) |idx| {
                where_merged_idx = idx;
            } else {
                // Unresolved column (unknown alias, or a bare name that doesn't exist
                // in any joined table) — error, don't silently treat as zero matches
                // (#138-class bug).
                return error.ColumnNotFound;
            }
        }
    }

    // The columns a WHERE that is not one comparison names.
    var where_cols = std.ArrayListUnmanaged(JoinWhereCol){};
    if (query.where_expr) |expr| if (expr != .comparison) {
        var names = std.StringArrayHashMapUnmanaged(void){};
        try parser.whereExprColumns(aa, expr, col_map, &names);
        for (names.keys()) |name| try where_cols.append(aa, .{ .name = name, .midx = col_map.get(name).? });
    };

    // ── Step 4: Stream base rows → expand through the indexes → emit ─────────
    // merged_row[] is allocated once and reused as a workspace for every base row.
    // Slots [0..base_w] are filled from zero-copy slices (valid for the row).
    // Deeper slots are filled by expandAndEmit() with the right tables' values,
    // which last as long as their indexes.
    var writer = csv.RecordWriter.init(output_file, opts);
    defer writer.deinit();
    try writer.writeHeader(output_header_names.items, opts.no_header);

    // ── Parallel probe ───────────────────────────────────────────────────────
    // A base table over 1 MiB is split into line-aligned chunks, and one or more
    // worker threads run expandAndEmit on them and write each chunk's rows in
    // turn (JoinStream), in the base table's order.
    // ORDER BY and DISTINCT need every row before the first is written.
    const buffered = query.order_by != null or query.distinct;

    // ORDER BY keys over the collected rows, and the merged-row values the
    // keys need that SELECT leaves out.
    var join_keys = std.ArrayListUnmanaged(ResolvedOrderKey){};
    var key_midx = std.ArrayListUnmanaged(usize){};
    var hidden = std.ArrayListUnmanaged(usize){};
    var join_late = std.ArrayListUnmanaged(JoinLateKey){};
    var collect = JoinCollect{ .arena = aa, .gpa = allocator, .hidden = &.{}, .text_opts = opts, .base_w = base_w, .total_w = total_w };
    defer collect.rows.deinit(allocator);
    var top: ?JoinTopRows = null;
    defer if (top) |*t| t.deinit(allocator);
    if (buffered) {
        if (query.order_by) |ob| {
            const n_out = output_indices.items.len;
            // Each table's columns typed as DuckDB types them, sampled once.
            const samples = try aa.alloc(?[]bool, alias_ranges.len);
            @memset(samples, null);
            var key_list = std.ArrayListUnmanaged(parser.OrderByKey){};
            try key_list.append(aa, .{ .column = ob.column, .order = ob.order, .nulls_first = ob.nulls_first });
            for (ob.secondary) |sk| try key_list.append(aa, sk);
            for (key_list.items) |k| {
                var pos = std.fmt.parseInt(usize, k.column, 10) catch 0;
                if (pos == 0) {
                    // A SELECT column's output name comes first: ORDER BY id
                    // is the selected a.id even when b has an id too.
                    var hits: usize = 0;
                    for (output_header_names.items, 0..) |h, p| {
                        if (std.ascii.eqlIgnoreCase(h, k.column)) {
                            hits += 1;
                            pos = p + 1;
                        }
                    }
                    if (hits > 1) return error.AmbiguousColumnReference;
                }
                const midx = if (pos >= 1 and pos <= n_out) output_indices.items[pos - 1] else blk: {
                    if (std.mem.indexOfScalar(u8, k.column, '.') == null and (bare_count.get(k.column) orelse 0) > 1)
                        return error.AmbiguousColumnReference;
                    break :blk col_map.get(k.column) orelse {
                        var names = std.ArrayListUnmanaged([]const u8){};
                        var it = col_map.keyIterator();
                        while (it.next()) |name| try names.append(aa, name.*);
                        return missing_column.orderBy(k.column, &.{ output_header_names.items, names.items });
                    };
                };
                const col_idx = if (pos >= 1 and pos <= n_out) pos - 1 else if (std.mem.indexOfScalar(usize, output_indices.items, midx)) |p| p else blk: {
                    const h = std.mem.indexOfScalar(usize, hidden.items, midx) orelse h: {
                        try hidden.append(aa, midx);
                        break :h hidden.items.len - 1;
                    };
                    break :blk n_out + h;
                };
                try join_keys.append(aa, .{ .col_idx = col_idx, .order = k.order, .nulls_first = k.nulls_first });
                try key_midx.append(aa, midx);
            }
            // Each table is typed once, for its key columns and those a key's
            // function names.
            for (alias_ranges, 0..) |ar, ri| {
                var cols = std.ArrayListUnmanaged(usize){};
                for (key_midx.items) |midx| {
                    if (midx >= ar.start and midx < ar.start + ar.width) try cols.append(aa, midx - ar.start);
                    if (midx < total_w) continue;
                    for (final_headers[ar.start..][0..ar.width], 0..) |h, ci| if (namesColumn(computed_text.items[midx - total_w], h)) try cols.append(aa, ci);
                }
                if (cols.items.len == 0) continue;
                const path = if (ri == 0) query.file_path else joins[ri - 1].right_file;
                const f = try std.fs.cwd().openFile(path, .{});
                defer f.close();
                samples[ri] = try text_columns.sampleFileColumns(aa, f, opts, @intCast(ri), cols.items);
            }
            const is_text = try aa.alloc(bool, total_w);
            @memset(is_text, false);
            for (alias_ranges, samples) |ar, sample| if (sample) |s| {
                for (is_text[ar.start..][0..ar.width], 0..) |*t, ci| t.* = text_columns.columnIsText(s, ci);
            };
            for (join_keys.items, key_midx.items) |*jk, midx| {
                if (midx >= total_w) {
                    jk.text = computed.items[midx - total_w].resultIsText(is_text);
                    continue;
                }
                jk.text = for (alias_ranges, 0..) |ar, ri| {
                    if (midx < ar.start or midx >= ar.start + ar.width) continue;
                    if (!is_text[midx]) try join_late.append(aa, .{ .midx = midx, .scope = @intCast(ri), .col = midx - ar.start });
                    break is_text[midx];
                } else false;
            }
        }
        collect.hidden = hidden.items;
        collect.keys = join_keys.items;
        collect.key_midx = key_midx.items;
        collect.late = join_late.items;
    }

    // ORDER BY without LIMIT or DISTINCT sorts on the workers and merges;
    // with LIMIT each worker keeps its best OFFSET + LIMIT rows (JoinTopRows)
    // and the window is merged from those.
    // A window past `max_top` rows is cut from the full sort instead: a heap
    // that large compares far more than the sort does.
    const max_top = 1 << 13;
    const window: usize = if (query.limit >= 0) @as(usize, @intCast(query.limit)) + @as(usize, @intCast(@max(query.offset, 0))) else std.math.maxInt(usize);
    const parallel_top = query.order_by != null and !query.distinct and window <= max_top;
    const parallel_sort = query.order_by != null and !query.distinct and !parallel_top;

    // Read the right tables, keeping the columns that something above reads.
    const read_cols = try aa.alloc(bool, total_w);
    @memset(read_cols, false);
    for (output_indices.items) |m| if (m < total_w) {
        read_cols[m] = true;
    };
    for (computed_text.items) |text| for (final_headers, read_cols) |h, *read| if (namesColumn(text, h)) {
        read.* = true;
    };
    for (left_key_idxs) |m| read_cols[m] = true;
    for (key_midx.items) |m| if (m < total_w) {
        read_cols[m] = true;
    };
    for (hidden.items) |m| read_cols[m] = true;
    for (where_cols.items) |c| read_cols[c.midx] = true;
    if (where_merged_idx) |m| read_cols[m] = true;
    const right = try aa.alloc(JoinIndex, joins.len);
    var right_built: usize = 0;
    defer for (right[0..right_built]) |*r| r.deinit();
    for (right_srcs, right, alias_ranges[1..]) |*src, *r, ar| {
        var kept = std.ArrayListUnmanaged(usize){};
        for (read_cols[ar.start..][0..ar.width], 0..) |read, ci| if (read and ci != src.key_col) try kept.append(aa, ci);
        src.kept = kept.items;
        r.* = try JoinIndex.init(allocator, src.*, scanWorkers(options_mod.effectiveThreadCount(opts), src.data.len));
        right_built += 1;
        file_map.unmap(src.data);
        src.data = &.{};
    }

    parallel: {
        if (query.distinct) break :parallel;
        const cuts = !buffered and (query.limit >= 0 or query.offset > 0);
        // --max-join-rows counts the rows made up to the LIMIT, no others.
        if (cuts and (query.limit == 0 or opts.max_join_rows > 0)) break :parallel;
        const base_size = (base_file.stat() catch break :parallel).size;
        if (base_size <= parallel_min_bytes) break :parallel;
        // writeMergedJoinRuns merges up to 256 runs.
        const nthreads = @min(256, scanWorkers(options_mod.effectiveThreadCount(opts), base_size));

        const base_data = file_map.map(base_file, base_size) catch break :parallel;
        defer file_map.unmap(base_data);
        const hinfo = csv.resolveMmapHeader(aa, base_data, opts) catch break :parallel;
        const first = hinfo.data_start;
        var plan = try csv.ChunkPlan.init(aa, base_data, first, nthreads, opts.delimiter);
        // The header, before the workers' rows. Under ORDER BY it waits: a sort
        // may find a column to be text after all, and the query starts over.
        if (!buffered) try writer.flush();
        var stream = JoinStream{
            .data = base_data,
            .first = first,
            .chunks = @max(nthreads, (base_data.len - first) / JoinStream.chunk_bytes),
            .delimiter = opts.delimiter,
            .writer = &writer,
            .start = first,
        };
        if (cuts) {
            stream.skip = @intCast(@max(query.offset, 0));
            if (query.limit > 0) stream.left = @intCast(query.limit);
            stream.most = stream.skip +| stream.left;
        }

        // A full sort whose output values besides its keys are narrow keeps
        // them with each row (JoinCollect.rest_midx), not the row's record,
        // so the scan gives the base table's pages back. Each output column
        // is a key's value or one of those.
        const slots = try aa.alloc(row_sort.Slot, output_indices.items.len);
        var rest_midx: std.ArrayListUnmanaged(usize) = .empty;
        var rest_base: std.ArrayListUnmanaged(usize) = .empty;
        for (output_indices.items, slots) |midx, *slot| {
            slot.* = if (std.mem.indexOfScalar(usize, key_midx.items, midx)) |i| .{ .key = i } else .rest;
            if (slot.* == .rest) {
                try rest_midx.append(aa, midx);
                if (midx < base_w) try rest_base.append(aa, midx);
                // About as long as what it is made from.
                if (midx >= total_w) for (final_headers[0..base_w], 0..) |h, ci| if (namesColumn(computed_text.items[midx - total_w], h)) try rest_base.append(aa, ci);
            }
        }
        const keep_values = parallel_sort and rest_midx.items.len <= max_kept_rest and
            try parallel_mmap.narrowOutput(allocator, base_data, first, base_data.len, rest_base.items, opts.delimiter, null);

        const workers = try aa.alloc(JoinWorkerCtx, nthreads);
        const threads = try aa.alloc(std.Thread, nthreads);
        const late = try text_columns.WorkerLate.init(aa, nthreads);
        retry: while (true) {
            late.reset();
            join_rows_produced.store(0, .monotonic);
            for (0..nthreads) |i| {
                workers[i] = .{
                    .data = base_data,
                    .chunk_start = plan.start(i),
                    .chunk_end = plan.end(i),
                    .delimiter = opts.delimiter,
                    .base_w = base_w,
                    .total_w = total_w,
                    .right = right,
                    .left_key_idxs = left_key_idxs,
                    .right_ws = right_ws,
                    .left_outer = left_outer,
                    .n_steps = joins.len,
                    .computed = computed.items,
                    .output_indices = output_indices.items,
                    .where_merged_idx = where_merged_idx,
                    .where_expr = query.where_expr,
                    .where_cols = where_cols.items,
                    .stream = if (buffered) null else &stream,
                    .opts = late.opts(opts, i),
                    .parent_allocator = allocator,
                    .produced = &join_rows_produced,
                    .sort_keys = if (parallel_sort or parallel_top) join_keys.items else null,
                    .key_midx = key_midx.items,
                    .late = join_late.items,
                    .top_cap = if (parallel_top) window else null,
                    .hidden = hidden.items,
                    .rest_midx = if (keep_values) rest_midx.items else null,
                };
            }
            {
                var spawned: usize = 0;
                defer for (threads[0..spawned]) |t| t.join();
                errdefer stream.turns.done(false); // the threads there are stop
                for (threads, workers) |*t, *wk| {
                    t.* = try @import("platform.zig").spawn(joinWorker, .{wk});
                    spawned += 1;
                }
            }
            for (workers) |wk| if (wk.err) |e| {
                for (workers) |*x| x.freeRows();
                // The rows that came before end whole.
                if (!buffered and wellformed.refuses(e)) writer.flush() catch {};
                return e;
            };
            if (!buffered) {
                try writer.finish();
                return writer.flush();
            }
            const accepted = plan.acceptWorkers(workers) catch |e| {
                for (workers) |*wk| wk.freeRows();
                return e;
            };
            if (!accepted) {
                for (workers) |*wk| wk.freeRows();
                continue :retry;
            }
            late.finish(opts) catch |e| {
                for (workers) |*wk| wk.freeRows();
                return e;
            };
            if (parallel_top) {
                defer for (workers) |*wk| wk.freeRows();
                // Each worker's rows are sorted; on a tie the earlier chunk
                // wins, so ties keep file order as the sequential heap does.
                const n_out = output_indices.items.len;
                const rsc = RowSortCtx{ .keys = join_keys.items };
                const heads = try aa.alloc(usize, nthreads);
                @memset(heads, 0);
                const start: usize = @intCast(@max(query.offset, 0));
                const end = window;
                var n: usize = 0;
                while (n < end) : (n += 1) {
                    var best: usize = nthreads;
                    for (workers, 0..) |wk, r| {
                        const h = wk.top.?.heap.items;
                        if (heads[r] == h.len) continue;
                        if (best == nthreads or RowSortCtx.lessThan(rsc, h[heads[r]].row, workers[best].top.?.heap.items[heads[best]].row)) best = r;
                    }
                    if (best == nthreads) break;
                    if (n >= start) try writer.writeRecord(workers[best].top.?.heap.items[heads[best]].row[0..n_out]);
                    heads[best] += 1;
                }
                try writer.finish();
                try writer.flush();
                return;
            }
            if (parallel_sort) {
                defer for (workers) |*wk| wk.freeRows();
                const runs = try aa.alloc([]const JoinSortRow, nthreads);
                for (workers, runs) |wk, *r| r.* = wk.rows.items;
                try writer.flush(); // the header
                const line_src = JoinLineSource{ .data = base_data, .base_w = base_w, .total_w = total_w, .right = right, .right_ws = right_ws, .computed = computed.items, .output_indices = output_indices.items, .delimiter = opts.delimiter, .writer = &writer };
                const kept_src = row_sort.KeptSource{ .slots = slots, .keys = join_keys.items, .writer = &writer };
                const src = if (keep_values) kept_src.source() else line_src.source();
                try writeMergedJoinRuns(allocator, runs, join_keys.items, src, .init(query.offset, query.limit), nthreads, &writer);
                try writer.finish();
                try writer.flush();
                return;
            }

            unreachable; // not buffered: written by the workers
        }
    }

    var merged_row = try aa.alloc([]const u8, total_w + computed.items.len);
    @memset(merged_row, "");
    const output_row = try aa.alloc([]const u8, output_indices.items.len);

    var ctx = JoinCtx{
        .right = right,
        .left_key_idxs = left_key_idxs,
        .right_ws = right_ws,
        .left_outer = left_outer,
        .n_steps = joins.len,
        .computed = computed.items,
        .total_w = total_w,
        .values = std.heap.ArenaAllocator.init(allocator),
        .output_indices = output_indices.items,
        .output_row = output_row,
        .where_merged_idx = where_merged_idx,
        .where_expr = query.where_expr,
        .where_cols = where_cols.items,
        .where_map = std.StringHashMap([]const u8).init(aa),
        .writer = &writer,
        .rows_written = 0,
        .rows_skipped = 0,
        .limit = query.limit,
        .offset = query.offset,
        .max_rows = opts.max_join_rows,
        .produced = &join_rows_produced,
    };
    defer ctx.values.deinit();

    if (buffered) {
        ctx.collect = &collect;
        if (query.order_by != null and query.limit >= 0 and !query.distinct) {
            top = .{
                .cap = @as(usize, @intCast(query.limit)) + @as(usize, @intCast(@max(query.offset, 0))),
                .keys = join_keys.items,
                .view = try aa.alloc([]const u8, output_indices.items.len + hidden.items.len),
            };
            collect.top = &top.?;
        }
    }

    // Headerless: base_hdr_raw is the first data row; stream the rest after it.
    var pending_base: ?[]const []const u8 = if (opts.no_input_header) base_hdr_raw else null;
    while (true) {
        const base_row = if (pending_base) |p| blk: {
            pending_base = null;
            break :blk p;
        } else (try base_reader.readRecordSlices()) orelse break;
        for (0..base_w) |ci| merged_row[ci] = if (ci < base_row.len) base_row[ci] else "";
        expandAndEmit(merged_row, base_w, 0, &ctx) catch |err| switch (err) {
            error.LimitReached => break,
            else => return err,
        };
    }

    if (buffered) {
        if (top) |*t| {
            for (t.sorted()) |e| {
                // No keys: only the word, its output values, before an empty blob.
                const r = try JoinSortRow.init(collect.arena, 1, &.{}, &.{}, e.seq);
                r.setWord(0, @ptrCast(e.row.ptr));
                try collect.rows.append(allocator, r);
            }
        }
        const rows = collect.rows.items;
        if (top == null and join_keys.items.len > 0) JoinSortRow.sort(join_keys.items, rows);
        const n_out = output_indices.items.len;
        var distinct = DistinctRows.init(allocator);
        defer distinct.deinit();
        var skipped: i64 = 0;
        var written: i64 = 0;
        for (rows) |r| {
            const row = r.values(n_out);
            if (query.limit >= 0 and written >= query.limit) break;
            if (query.distinct and !try distinct.add(row[0..n_out])) continue;
            if (skipped < query.offset) {
                skipped += 1;
                continue;
            }
            try writer.writeRecord(row[0..n_out]);
            written += 1;
        }
    }

    try writer.finish();
    try writer.flush();
}

/// Describes how each SELECT output column is derived.
const ColKind = union(enum) {
    regular: usize, // direct CSV column index
    group_key: usize, // key_values slot gi (used for STRFTIME group expressions)
    aggregate: usize, // index into AggSpec list
    /// scalar function applied to a group key at output time
    /// (e.g. SELECT UPPER(city), COUNT(*) FROM x GROUP BY city)
    group_key_scalar: struct { gi: usize, spec: scalar.ScalarSpec },
    /// CASE WHEN with an aggregate inside its condition, evaluated once per
    /// group at output time against agg_results[agg_idx] (#113), e.g.
    /// SELECT dept, CASE WHEN AVG(salary) > 80000 THEN 'high' ELSE 'low' END.
    agg_case: struct { agg_idx: usize, spec: scalar.ScalarSpec },
    /// Arithmetic over aggregate results, e.g. SUM(a) / COUNT(*) (#281). Each
    /// call is a hidden AggSpec; expr reads agg_results by index.
    agg_arith: struct { expr: *arith.Expr, digits: ?u8 },

    fn deinit(self: *ColKind, allocator: Allocator) void {
        switch (self.*) {
            .group_key_scalar => |*value| value.spec.deinit(allocator),
            .agg_case => |*value| value.spec.deinit(allocator),
            .agg_arith => |value| value.expr.deinit(allocator),
            else => {},
        }
    }
};

/// Describes how a single GROUP BY key is extracted from a CSV row.
const GroupSpec = union(enum) {
    column: usize, // plain CSV column index
    /// A function of the row, with its text in the query.
    function: struct { spec: scalar.ScalarSpec, text: []const u8 },

    /// The key `expr` stands for; null if it is no column and no function.
    /// Allocated from `a`, an arena.
    fn parse(a: Allocator, expr: []const u8, column_map: std.StringHashMap(usize), now_ts: i64) !?GroupSpec {
        if (column_map.get(try std.ascii.allocLowerString(a, expr))) |i| return .{ .column = i };
        const spec = try scalar.tryParseScalarAt(expr, column_map, a, now_ts) orelse return null;
        return .{ .function = .{ .spec = spec, .text = expr } };
    }
};

/// Map a DATE_PART unit to the equivalent strftime specifier.
fn datePartFmt(unit: []const u8) ?[]const u8 {
    const u = std.mem.trim(u8, unit, &std.ascii.whitespace);
    if (std.ascii.eqlIgnoreCase(u, "year")) return "%Y";
    if (std.ascii.eqlIgnoreCase(u, "month")) return "%m";
    if (std.ascii.eqlIgnoreCase(u, "day")) return "%d";
    if (std.ascii.eqlIgnoreCase(u, "hour")) return "%H";
    if (std.ascii.eqlIgnoreCase(u, "minute")) return "%M";
    if (std.ascii.eqlIgnoreCase(u, "second")) return "%S";
    return null;
}

/// Rewrite one `DATE_PART('unit', col)` occurrence in `e` to `STRFTIME('%x', col)`,
/// returning an allocator-owned string, or null if there is no (recognized) DATE_PART.
/// ponytail: textual alias only, one occurrence per expr. Numeric parts come back
/// zero-padded like STRFTIME (month "03" not 3); 'year' — the common case — is exact.
/// Full integer semantics: give DATE_PART its own scalar op (see datePartFmt callers).
fn rewriteOneDatePart(allocator: Allocator, e: []const u8) !?[]u8 {
    const at = std.ascii.indexOfIgnoreCase(e, "DATE_PART(") orelse return null;
    const inner_start = at + "DATE_PART(".len;
    const close = std.mem.indexOfScalarPos(u8, e, inner_start, ')') orelse return null;
    const inner = e[inner_start..close];
    const q1 = std.mem.indexOfScalar(u8, inner, '\'') orelse return null;
    const q2 = std.mem.indexOfScalarPos(u8, inner, q1 + 1, '\'') orelse return null;
    const unit = inner[q1 + 1 .. q2];
    const comma = std.mem.indexOfScalarPos(u8, inner, q2 + 1, ',') orelse return null;
    const col = std.mem.trim(u8, inner[comma + 1 ..], &std.ascii.whitespace);
    const fmt = datePartFmt(unit) orelse return null;
    return try std.fmt.allocPrint(allocator, "{s}STRFTIME('{s}', {s}){s}", .{ e[0..at], fmt, col, e[close + 1 ..] });
}

/// Rewrite DATE_PART(...) to STRFTIME(...) in place across a set of expressions,
/// so the existing STRFTIME code paths (SELECT and GROUP BY) handle it for free.
fn rewriteDateParts(allocator: Allocator, exprs: [][]u8) !void {
    for (exprs, 0..) |e, i| {
        if (try rewriteOneDatePart(allocator, e)) |rewritten| {
            allocator.free(exprs[i]);
            exprs[i] = rewritten;
        }
    }
}

/// Pre-resolved aggregate function spec — no per-row allocations in hot loop.
const AggSpec = struct {
    func_type: aggregation.AggregateType,
    col_idx: ?usize, // resolved CSV column index (null for COUNT(*))
    alias: []const u8, // output header name (allocator-owned)
    round_digits: ?u8 = null, // non-null for ROUND(expr, n)
    case_when: ?CaseWhenSpec = null, // non-null for CASE WHEN conditional aggregates
    arith: ?*arith.Expr = null, // non-null for SUM(price * qty) and the like; col_idx is then null
    sep: []const u8 = ",", // GROUP_CONCAT separator
    quantile: f64 = 0.5, // QUANTILE fraction in [0, 1]
};

/// Resolve an aggregate's argument to a column, or to an arithmetic
/// expression over columns for SUM(price * qty). Frees agg_func.column.
fn resolveAggArg(allocator: Allocator, agg_func: *aggregation.AggregateFunc, column_map: std.StringHashMap(usize)) !struct { col_idx: ?usize, arith: ?*arith.Expr } {
    const agg_col = agg_func.column orelse return .{ .col_idx = null, .arith = null };
    defer {
        allocator.free(agg_col);
        agg_func.column = null;
    }
    const lower = try std.ascii.allocLowerString(allocator, agg_col);
    defer allocator.free(lower);
    if (column_map.get(lower)) |idx| return .{ .col_idx = idx, .arith = null };
    if (!arith.hasTopLevelOp(agg_col)) return error.ColumnNotFound;
    switch (agg_func.func_type) {
        .sum, .avg, .min, .max, .variance, .stddev, .variance_samp, .stddev_samp => {},
        else => return error.ArithmeticExpressionsNotSupported,
    }
    return .{ .col_idx = null, .arith = try arith.parse(allocator, agg_col, column_map) };
}

/// THEN/ELSE value in a CASE WHEN — either a numeric literal or a column reference.
const CaseWhenValue = union(enum) {
    constant: f64,
    col_idx: usize,
    null_value, // ELSE NULL, or no ELSE

    fn resolve(self: CaseWhenValue, record: []const []const u8) ?f64 {
        return switch (self) {
            .constant => |v| v,
            .col_idx => |idx| if (idx < record.len) parseNumericFast(record[idx]) catch null else null,
            .null_value => null,
        };
    }

    fn isNull(self: CaseWhenValue, record: []const []const u8) bool {
        return switch (self) {
            .constant => false,
            .col_idx => |idx| idx >= record.len or record[idx].len == 0,
            .null_value => true,
        };
    }

    fn parse(allocator: Allocator, text: []const u8, column_map: std.StringHashMap(usize)) !CaseWhenValue {
        if (std.ascii.eqlIgnoreCase(text, "NULL")) return .null_value;
        if (simd.parseFloatFast(text)) |v| return .{ .constant = v } else |_| {}
        const lower = try std.ascii.allocLowerString(allocator, text);
        defer allocator.free(lower);
        return .{ .col_idx = column_map.get(lower) orelse return error.ColumnNotFound };
    }
};

/// Represents a parsed CASE WHEN condition inside an aggregate function,
/// e.g. SUM(CASE WHEN status = 'returned' THEN 1 ELSE 0 END).
/// All string fields inside comp are allocator-owned via comp.deinit().
const CaseWhenSpec = struct {
    cond_col_idx: usize, // pre-resolved column index for the WHEN condition
    comp: parser.Comparison, // comparison operator + values (column field unused at eval time)
    then_val: CaseWhenValue, // value to accumulate when condition is true
    else_val: CaseWhenValue, // value to accumulate when condition is false
    columns: ?parser.ColumnComparison = null, // in place of comp when its value is a column

    /// The branch this row takes.
    inline fn branch(self: *const CaseWhenSpec, record: []const []const u8) CaseWhenValue {
        const holds = if (self.columns) |cc|
            cc.evalDirect(record) == true
        else
            parser.compareValues(self.comp, if (self.cond_col_idx < record.len) record[self.cond_col_idx] else "");
        return if (holds) self.then_val else self.else_val;
    }
};

/// Compact per-group accumulator using flat arrays instead of HashMaps.
///
/// Replaces `aggregation.Aggregator` (which held 6 AutoHashMap per group).
/// For N aggregate functions: N direct array r/w per row vs 2N HashMap ops.
/// Mins initialised to +inf, maxs to -inf — no branch needed in accumulation.
/// Per-group accumulators carry one optional slot array per aggregate kind that
/// buffers values: COUNT(DISTINCT), MEDIAN and GROUP_CONCAT. A query that uses
/// none of them still allocated all three for every single group — at 5M groups
/// that was ~70% of GROUP BY's runtime (by `sample`) and ~150 bytes per group.
///
/// A slot array that will only ever be read as null can be shared by the whole
/// query: reads still see null, and the branches that write one only run when
/// the matching aggregate exists, in which case the array is allocated per group
/// as before.
const OptionalSlots = struct {
    values: ?[]Chain(f64) = null,
    modes: ?[]?std.StringHashMap(u64) = null,
    concat: ?[]Chain(u8) = null,
    text_mins: ?[]?std.ArrayListUnmanaged(u8) = null,
    text_maxs: ?[]?std.ArrayListUnmanaged(u8) = null,
    means: ?[]f64 = null,
    sum_comps: ?[]f64 = null,

    /// Build the shared all-null arrays for whichever kinds `specs` never uses.
    fn forSpecs(ka: Allocator, specs: []const AggSpec, n_aggs: usize) !OptionalSlots {
        var needs_values = false;
        var needs_modes = false;
        var needs_concat = false;
        var needs_means = false;
        var needs_comps = false;
        var needs_text_mins = false;
        var needs_text_maxs = false;
        for (specs) |spec| switch (spec.func_type) {
            .min_text => needs_text_mins = true,
            .max_text => needs_text_maxs = true,
            .median, .quantile => needs_values = true,
            .mode => needs_modes = true,
            .group_concat => needs_concat = true,
            .variance, .stddev, .variance_samp, .stddev_samp => needs_means = true,
            .sum, .avg => needs_comps = true,
            else => {},
        };
        var opt = OptionalSlots{};
        if (!needs_values) {
            const v = try ka.alloc(Chain(f64), n_aggs);
            @memset(v, .{});
            opt.values = v;
        }
        if (!needs_modes) {
            const m = try ka.alloc(?std.StringHashMap(u64), n_aggs);
            for (m) |*x| x.* = null;
            opt.modes = m;
        }
        if (!needs_concat) {
            const c = try ka.alloc(Chain(u8), n_aggs);
            @memset(c, .{});
            opt.concat = c;
        }
        if (!needs_text_mins) opt.text_mins = try nullTexts(ka, n_aggs);
        if (!needs_text_maxs) opt.text_maxs = try nullTexts(ka, n_aggs);
        if (!needs_means) {
            const m = try ka.alloc(f64, n_aggs);
            @memset(m, 0.0);
            opt.means = m;
        }
        if (!needs_comps) {
            const c = try ka.alloc(f64, n_aggs);
            @memset(c, 0.0);
            opt.sum_comps = c;
        }
        return opt;
    }
};

const CompactAccum = struct {
    key_values: [][]const u8, // GROUP BY column values, arena-owned
    count: i64, // row count for COUNT(*)
    sums: []f64, // sum[i] for agg_spec i, arena-alloc, zero-init
    sum_sqs: []f64, // Welford M2[i] for VARIANCE/STDDEV, arena-alloc, zero-init
    means: []f64, // Welford running mean[i], only written when a variance/stddev agg exists
    sum_comps: []f64, // Neumaier compensation term for sums[i], only written when a SUM/AVG agg exists
    sum_counts: []i64, // non-null input count per agg (for AVG), arena-alloc
    mins: []f64, // min[i], arena-alloc, init to +inf
    maxs: []f64, // max[i], arena-alloc, init to -inf
    value_lists: []Chain(f64), // per-slot numeric values for MEDIAN and QUANTILE (buffers all values)
    mode_counts: []?std.StringHashMap(u64), // per-slot value -> occurrences for MODE (O(distinct) per group)
    concat_lists: []Chain(u8), // per-slot result so far of GROUP_CONCAT
    text_mins: []?std.ArrayListUnmanaged(u8), // smallest string so far for MIN over a text column
    text_maxs: []?std.ArrayListUnmanaged(u8), // largest string so far for MAX over a text column

    fn init(ka: Allocator, key_vals: [][]const u8, n_aggs: usize, opt: OptionalSlots) !CompactAccum {
        const sums = try ka.alloc(f64, n_aggs);
        const sum_sqs = try ka.alloc(f64, n_aggs);
        const sum_counts = try ka.alloc(i64, n_aggs);
        const mins = try ka.alloc(f64, n_aggs);
        const maxs = try ka.alloc(f64, n_aggs);
        // MEDIAN, GROUP_CONCAT and COUNT(DISTINCT) slots stay null for the whole
        // query unless some aggregate actually uses them, so every group can
        // share one all-null array instead of allocating three of its own.
        const value_lists = opt.values orelse blk: {
            const v = try ka.alloc(Chain(f64), n_aggs);
            @memset(v, .{});
            break :blk v;
        };
        const mode_counts = opt.modes orelse blk: {
            const m = try ka.alloc(?std.StringHashMap(u64), n_aggs);
            for (m) |*x| x.* = null;
            break :blk m;
        };
        const means = opt.means orelse blk: {
            const m = try ka.alloc(f64, n_aggs);
            @memset(m, 0.0);
            break :blk m;
        };
        const sum_comps = opt.sum_comps orelse blk: {
            const c = try ka.alloc(f64, n_aggs);
            @memset(c, 0.0);
            break :blk c;
        };
        const concat_lists = opt.concat orelse blk: {
            const c = try ka.alloc(Chain(u8), n_aggs);
            @memset(c, .{});
            break :blk c;
        };
        const text_mins = opt.text_mins orelse try nullTexts(ka, n_aggs);
        const text_maxs = opt.text_maxs orelse try nullTexts(ka, n_aggs);
        @memset(sums, 0.0);
        @memset(sum_sqs, 0.0);
        @memset(sum_counts, 0);
        for (mins, maxs) |*mn, *mx| {
            mn.* = std.math.inf(f64);
            mx.* = -std.math.inf(f64);
        }
        return CompactAccum{
            .key_values = key_vals,
            .count = 0,
            .sums = sums,
            .sum_sqs = sum_sqs,
            .means = means,
            .sum_comps = sum_comps,
            .sum_counts = sum_counts,
            .mins = mins,
            .maxs = maxs,
            .value_lists = value_lists,
            .mode_counts = mode_counts,
            .concat_lists = concat_lists,
            .text_mins = text_mins,
            .text_maxs = text_maxs,
        };
    }
};

fn nullTexts(ka: Allocator, n: usize) ![]?std.ArrayListUnmanaged(u8) {
    const t = try ka.alloc(?std.ArrayListUnmanaged(u8), n);
    for (t) |*x| x.* = null;
    return t;
}

/// Keep `v` in `slot` if it is the smallest (`want = .lt`) or largest
/// (`want = .gt`) string seen so far. Empty values are NULL and skipped. The
/// slot's buffer is reused, so a column sorted the "wrong" way costs no more
/// memory than its longest value.
fn textKeep(ka: Allocator, slot: *?std.ArrayListUnmanaged(u8), v: []const u8, comptime want: std.math.Order) !void {
    if (v.len == 0) return;
    if (slot.*) |*cur| {
        if (std.mem.order(u8, v, cur.items) != want) return;
        cur.clearRetainingCapacity();
        try cur.appendSlice(ka, v);
    } else {
        var l = std.ArrayListUnmanaged(u8){};
        try l.appendSlice(ka, v);
        slot.* = l;
    }
}

/// Fold a worker's text MIN/MAX slots into the merged accumulator's.
fn textMerge(ka: Allocator, dst: *CompactAccum, src: *const CompactAccum, i: usize) !void {
    if (src.text_mins[i]) |s| try textKeep(ka, &dst.text_mins[i], s.items, .lt);
    if (src.text_maxs[i]) |s| try textKeep(ka, &dst.text_maxs[i], s.items, .gt);
}

/// MIN/MAX of a plain column, as DuckDB does them: over a text column
/// (text_columns.sample) MIN/MAX compare strings. Arithmetic, CASE and ROUND
/// arguments stay numeric.
fn useTextMinMax(allocator: Allocator, specs: []AggSpec, data: []const u8, data_start: usize, opts: options_mod.Options) !void {
    const eligible = struct {
        fn f(s: AggSpec) bool {
            return (s.func_type == .min or s.func_type == .max) and s.col_idx != null and
                s.arith == null and s.case_when == null and s.round_digits == null;
        }
    }.f;
    // Only the MIN/MAX columns are typed: the sample reads up to 20,480 rows
    // on this one thread before the scan starts, and typing every column of
    // a wide file took longer than the scan.
    var cols: std.ArrayListUnmanaged(usize) = .{};
    defer cols.deinit(allocator);
    for (specs) |s| {
        if (eligible(s)) try cols.append(allocator, s.col_idx.?);
    }
    if (cols.items.len == 0) return;

    const is_text = try text_columns.sampleScopedColumns(allocator, data, data_start, opts, opts.text_scope, cols.items);
    defer allocator.free(is_text);
    for (specs) |*s| {
        if (eligible(s.*) and text_columns.columnIsText(is_text, s.col_idx.?)) s.func_type = if (s.func_type == .min) .min_text else .max_text;
    }
}

/// Fast numeric parser: try fast integer path first (most CSV numbers are
/// integers), fall back to float.  ~3-4x faster than parseFloat on integer
/// strings (salary, age, count columns).
/// Collapse `""` escape pairs to `"` within an already quote-stripped field.
/// Only called when the field is known to contain `""` — see issue #89.
/// Used by the parallel worker threads (#93), which each reset their own
/// per-row arena so this never accumulates across rows.
/// Strip a field's surrounding quotes and unescape "" inside it.
///
/// The fused scan already reports where the fields are, including when they are
/// quoted, because it excludes delimiters found inside a quoted field. So a
/// quoted row needs the same split as an unquoted one plus this per field, not
/// a second full parse of the record.
/// 1-based line of the first ragged row found under --strict, for the error
/// message. One query per process run on the CLI, sequential in MCP.
pub var ragged_line: usize = 0;

fn checkFieldCountsAt(allocator: Allocator, path: []const u8, opts: options_mod.Options) !void {
    const f = try std.fs.cwd().openFile(path, .{});
    defer f.close();
    return checkFieldCounts(allocator, f, opts);
}

/// --strict (#300): every record of `file` must have as many fields as the
/// header. A pass of its own, before the query, so that no row is written of a
/// file that fails; a pipe that streams is checked as it is read.
fn checkFieldCounts(allocator: Allocator, file: std.fs.File, opts: options_mod.Options) !void {
    const size = (try file.stat()).size;
    const data = try file_map.map(file, size);
    defer file_map.unmap(data);
    const threads = scanWorkers(options_mod.effectiveThreadCount(opts), size);
    if (try findRaggedLine(allocator, data, opts.delimiter, threads)) |line| {
        ragged_line = line;
        return error.RaggedRow;
    }
}

/// Counts the fields of the records of one chunk.
const FieldCounter = struct {
    data: []const u8,
    from: usize,
    to: usize,
    delimiter: u8,
    /// Fields a record must have, and where the first that has not starts.
    fields: usize,
    ragged: ?usize = null,
    /// See csv.ChunkPlan.accept.
    stop: usize = 0,
    /// It met input csvql refuses (see csv.ChunkPlan.acceptWorkers). Aligned
    /// so that no two workers, side by side in an array, write to one cache
    /// line: a GROUP BY on 4 threads took twice as long when they did.
    suspect: bool align(std.atomic.cache_line) = false,

    fn run(self: *FieldCounter) void {
        var pages = file_map.Releaser.init(self.data, self.from);
        var at = self.from;
        while (at < self.to) {
            pages.at(self.data.ptr + at);
            const n, const next = count(self.data, at, self.delimiter, &self.suspect);
            if (n != 0 and n != self.fields and self.ragged == null) self.ragged = at;
            at = next;
        }
        self.stop = @min(at, self.data.len);
    }

    /// The fields of the record at `at`, 0 for a blank line, and where the next
    /// one starts.
    fn count(data: []const u8, at: usize, delimiter: u8, suspect: *bool) struct { usize, usize } {
        var delimiters: [256]usize = undefined;
        const scan = simd.scanRecordFused(data, at, delimiter, &delimiters);
        if (scan.suspect) suspect.* = true;
        const end = scan.end orelse data.len;
        const line = std.mem.trimRight(u8, data[at..end], "\r");
        if (line.len == 0) return .{ 0, end + 1 };
        if (scan.comma_count < delimiters.len) return .{ scan.comma_count + 1, end + 1 };
        var n: usize = 0;
        var it = simd.FieldIterator.init(line, delimiter);
        while (it.next()) |_| n += 1;
        return .{ n, end + 1 };
    }
};

/// Returns the 1-based line where the first record with a field count
/// different from the header starts, or null when every record matches.
/// Blank lines are skipped, as the scan paths skip them.
fn findRaggedLine(allocator: Allocator, data: []const u8, delimiter: u8, num_threads: usize) !?usize {
    var start: usize = if (std.mem.startsWith(u8, data, csv.bom)) csv.bom.len else 0;
    var suspect = false; // execute has checked the header
    const fields = while (start < data.len) {
        const n, start = FieldCounter.count(data, start, delimiter, &suspect);
        if (n > 0) break n;
    } else return null;
    if (start >= data.len) return null;

    var plan = try csv.ChunkPlan.init(allocator, data, start, @min(num_threads, data.len - start), delimiter);
    defer plan.deinit();
    const counters = try allocator.alloc(FieldCounter, plan.count());
    defer allocator.free(counters);
    const threads = try allocator.alloc(std.Thread, plan.count());
    defer allocator.free(threads);
    while (true) {
        for (counters, 0..) |*c, i| c.* = .{ .data = data, .from = plan.start(i), .to = plan.end(i), .delimiter = delimiter, .fields = fields };
        {
            var spawned: usize = 0;
            defer for (threads[0..spawned]) |t| t.join();
            for (counters[1..]) |*c| {
                threads[spawned] = try @import("platform.zig").spawn(FieldCounter.run, .{c});
                spawned += 1;
            }
            counters[0].run();
        }
        if (try plan.acceptWorkers(counters)) break;
    }
    for (counters) |c| if (c.ragged) |at| return 1 + std.mem.count(u8, data[0..at], "\n");
    return null;
}

test "findRaggedLine: short and long rows, quotes, CRLF, blank lines" {
    const Case = struct { ?usize, []const u8, u8 };
    for ([_]Case{
        .{ null, "a,b\n1,2\n3,4\n", ',' },
        .{ null, "a,b\r\n1,2\r\n\r\n3,4", ',' },
        .{ 3, "a,b,c\n1,2,3\n4,5\n", ',' },
        .{ 2, "a,b\n1,2,3\n", ',' },
        .{ null, "a,b\n\"x,\ny\",2\n3,4\n", ',' },
        .{ 4, "a,b\n\"x,\ny\",2\n3\n", ',' },
        .{ null, "a\tb\n1\t2\n", '\t' },
        .{ null, "", ',' },
        .{ null, "a,b", ',' },
        .{ null, "\n\n", ',' },
        .{ 5, "\na,b\n1,2\n\n3", ',' },
        .{ null, "\xEF\xBB\xBF\"a,b\",c\n1,2\n", ',' },
        .{ 2, "a" ++ ",a" ** 299 ++ "\n1" ++ ",1" ** 298 ++ "\n", ',' },
        .{ null, "a" ++ ",a" ** 299 ++ "\n1" ++ ",1" ** 299 ++ "\n", ',' },
        // Every chunk boundary but the first falls inside the quotes.
        .{ 41, "a,b\n1,\"" ++ "x,y,z\n" ** 38 ++ "\"\n1,2,3\n", ',' },
    }) |c| for ([_]usize{ 1, 2, 3, 7 }) |threads| {
        try std.testing.expectEqual(c[0], try findRaggedLine(std.testing.allocator, c[1], c[2], threads));
    };
}

/// One plain sentence per error a query can hit, for the CLI and MCP (#302).
/// Unknown errors return null and keep their bare name.
pub fn describeError(err: anyerror) ?[]const u8 {
    return switch (err) {
        error.ColumnNotFound => "column not found",
        error.OrderByColumnNotFound => missing_column.message() orelse "ORDER BY column not found",
        error.JoinColumnNotFound => "JOIN ON column not found",
        error.AmbiguousColumnReference => "column name is ambiguous across joined files; qualify it as table.column",
        error.DeniedColumn => "query reads a column that is denied by --deny-columns",
        error.DeniedColumnSelectStar => "SELECT * cannot run here because a denied column is involved; name the columns instead",
        error.PathOutsideAllowedRoot => "file is outside the allowed --root, or does not exist",
        error.NotARegularFile => "path is not a regular file",
        error.IsDir => "path is a directory, not a file",
        error.EmptyFile => "file is empty",
        error.NoHeader => "file has no header row",
        error.TooManyColumns => "row has more columns than csvql supports",
        error.InvalidQuery, error.InvalidExpression => "query could not be parsed",
        error.InvalidOperator => "unknown comparison operator",
        error.InvalidJoinSyntax => "JOIN syntax not understood; use JOIN 'file' ON a.col = b.col",
        error.UnterminatedQuotedValue => "quoted value is not closed",
        error.UnexpectedTextAfterTable => "unexpected text after the FROM table",
        error.UnsupportedJoinType => "RIGHT, FULL and CROSS JOIN are not supported; use JOIN or LEFT JOIN",
        error.UnsupportedSetOperation => "UNION, INTERSECT and EXCEPT are not supported",
        error.SubqueriesNotSupported => "this kind of subquery is not supported; only col IN (SELECT ...) is",
        error.SubqueryMustSelectOneColumn => "IN (SELECT ...) subquery must select exactly one column",
        error.InvalidSubquery => "subquery could not be parsed",
        error.MixedAggregateAndNonAggregateSelect => "SELECT mixes aggregates and plain columns; add the plain columns to GROUP BY",
        error.NestedFunctionNotSupported => "this function cannot be nested here",
        error.UnsupportedCaseExpression => "this CASE expression is not supported",
        error.UnsupportedHavingComparesTwoAggregates => "HAVING cannot compare two aggregates with each other",
        error.ArithmeticExpressionsNotSupported => "arithmetic is not supported in this position",
        error.UnsupportedWhereFunction => "WHERE cannot compare a column with a function call",
        error.NegativeLimitNotAllowed => "LIMIT cannot be negative",
        error.NegativeOffsetNotAllowed => "OFFSET cannot be negative",
        error.StrictModeNonNumericValue => "--strict: a non-numeric value was compared as a number",
        error.UnclosedQuote => "a quoted field is never closed",
        error.TextAfterQuote => "there is text after the closing quote of a field",
        error.StrayCarriageReturn => "a carriage return outside quotes does not end a line as the others do",
        error.RaggedRow => "--strict: a row has a different number of fields than the header",
        error.JoinRowLimit => "JOIN produced more rows than --max-join-rows allows; add a WHERE filter or check the ON key",
        error.ReadOnly => "csvql is read only; only SELECT is supported",
        error.XlsxNotAZip, error.XlsxBadZip, error.XlsxZip => "file is not a valid .xlsx workbook",
        error.XlsxUnsupportedCompression => ".xlsx uses a compression method csvql cannot read",
        error.XlsxTooLarge => ".xlsx sheet is too large to load",
        error.XlsxNoSheets, error.XlsxMissingSheet => ".xlsx workbook has no readable sheet",
        error.XlsxBadSharedString => ".xlsx shared strings table is damaged",
        else => null,
    };
}

/// The 1-based line of the input an error is about, when it is about one.
pub fn errorLine(err: anyerror) ?usize {
    return switch (err) {
        error.RaggedRow => ragged_line,
        error.UnclosedQuote, error.TextAfterQuote, error.StrayCarriageReturn => wellformed.bad_line,
        else => null,
    };
}

/// True for errors where knowing the column names is the fix.
pub fn wantsColumnHint(err: anyerror) bool {
    return switch (err) {
        error.ColumnNotFound, error.OrderByColumnNotFound, error.JoinColumnNotFound, error.AmbiguousColumnReference => true,
        else => false,
    };
}

test "describeError covers lookup errors and leaves unknown ones alone" {
    try std.testing.expectEqualStrings("column not found", describeError(error.ColumnNotFound).?);
    try std.testing.expect(wantsColumnHint(error.OrderByColumnNotFound));
    try std.testing.expect(!wantsColumnHint(error.DeniedColumn));
    try std.testing.expect(describeError(error.OutOfMemory) == null);
}

inline fn unquoteField(arena: Allocator, f: []const u8) []const u8 {
    // Only a quoted field is unwrapped and unescaped: a quote inside an
    // unquoted field is literal.
    if (!(f.len >= 2 and f[0] == '"' and f[f.len - 1] == '"')) return f;
    const v = f[1 .. f.len - 1];
    if (!simd.hasDoubledQuote(v)) return v;
    return simd.unescapeQuotes(arena, v) catch v;
}

/// MIN as DuckDB orders numbers: NaN is larger than every number, so it is
/// the minimum only of values that are all NaN. `m` starts at +inf, which
/// is also what a worker that saw no value merges in.
inline fn numMin(m: *f64, v: f64) void {
    if (v < m.* or (std.math.isNan(m.*) and v < std.math.inf(f64))) {
        m.* = v;
    } else if (std.math.isNan(v) and m.* == std.math.inf(f64)) m.* = v;
}

/// MAX as DuckDB orders numbers: one NaN makes it NaN. `m` starts at -inf.
inline fn numMax(m: *f64, v: f64) void {
    if (v > m.* or std.math.isNan(v)) m.* = v;
}

inline fn parseNumericFast(s: []const u8) !f64 {
    if (simd.parseIntFast(s)) |iv| {
        return @as(f64, @floatFromInt(iv));
    } else |_| {}
    return simd.parseFloatFast(s);
}

/// Strip a top-level " AS alias" suffix from a SELECT column expression.
/// Scans left-to-right while skipping quoted strings and parenthesised sub-
/// expressions, so `STRFTIME('%Y-%m', col) AS month` correctly splits into
/// `STRFTIME('%Y-%m', col)` and `month`.
/// The returned slices point into the original `expr` memory.
/// Evaluate a scalar spec against a single synthetic value (e.g. a GROUP BY
/// key at output time), remapping the spec's column index/indices to 0 to
/// point into a wrapped one-element record.
///
/// `.nested`'s inner spec is a `*const ScalarSpec` shared across every row —
/// mutating through that pointer to remap it in place would corrupt it for
/// every other row, so nested composition recurses through this same
/// function (on a local copy, never the shared pointer) instead of trying to
/// fit into the generic "zero out this field" switch below.
fn evalScalarOnSingleValue(spec: scalar.ScalarSpec, value: []const u8, arena: Allocator) []const u8 {
    if (spec == .nested) {
        const inner_val = evalScalarOnSingleValue(spec.nested.inner.*, value, arena);
        const inner_rec: [1][]const u8 = .{inner_val};
        return switch (spec.nested.outer_fn) {
            .upper => scalar.eval(.{ .upper = 0 }, &inner_rec, arena),
            .lower => scalar.eval(.{ .lower = 0 }, &inner_rec, arena),
            .trim => scalar.eval(.{ .trim = 0 }, &inner_rec, arena),
            .reverse => scalar.eval(.{ .reverse = 0 }, &inner_rec, arena),
            .length => scalar.eval(.{ .length = 0 }, &inner_rec, arena),
        };
    }

    const rec: [1][]const u8 = .{value};
    var adj_spec = spec;
    switch (adj_spec) {
        .upper => |*ci| ci.* = 0,
        .lower => |*ci| ci.* = 0,
        .trim => |*ci| ci.* = 0,
        .ltrim => |*ci| ci.* = 0,
        .rtrim => |*ci| ci.* = 0,
        .reverse => |*ci| ci.* = 0,
        .length => |*ci| ci.* = 0,
        .abs => |*ci| ci.* = 0,
        .sign => |*ci| ci.* = 0,
        .ceil => |*ci| ci.* = 0,
        .floor => |*ci| ci.* = 0,
        .cast_int => |*ci| ci.* = 0,
        .cast_float => |*ci| ci.* = 0,
        .cast_text => |*ci| ci.* = 0,
        .substr => |*a| a.col_idx = 0,
        .left, .right, .repeat => |*a| a.col_idx = 0,
        .position => |*a| a.col_idx = 0,
        .lpad, .rpad => |*a| a.col_idx = 0,
        .mod_op => |*a| a.col_idx = 0,
        .math => |*a| a.col_idx = 0,
        .nullif => |*a| a.col_idx = 0,
        .coalesce => |*a| {
            for (a.colsMut()) |*ci| ci.* = 0;
        },
        .datediff => |*a| {
            a.start_col = 0;
            a.end_col = 0;
        },
        .dateadd => |*a| a.date_col = 0,
        .extract => |*a| a.date_col = 0,
        .strftime => |*a| a.date_col = 0,
        .round_op => |*a| a.col_idx = 0,
        .replace => |*a| a.col_idx = 0,
        .split_part => |*a| a.col_idx = 0,
        .greatest, .least => |*a| for (a.parts_buf[0..a.parts_len]) |*p| {
            if (p.* == .col_idx) p.* = .{ .col_idx = 0 };
        },
        .case_when => |*cw| {
            cw.cond_col_idx = 0;
            switch (cw.then_val) {
                .col_idx => |*ci| ci.* = 0,
                else => {},
            }
            switch (cw.else_val) {
                .col_idx => |*ci| ci.* = 0,
                else => {},
            }
        },
        .is_null_check => |*a| a.col_idx = 0,
        .clock => {},
        .concat => |*a| for (a.parts_buf[0..a.parts_len]) |*p| {
            if (p.* == .col_idx) p.* = .{ .col_idx = 0 };
        },
        .nested => unreachable, // handled by the early return above
        .arith => unreachable, // rejected as a GROUP BY key expression at setup
    }
    return scalar.eval(adj_spec, &rec, arena);
}

/// Recursively collect every plain Comparison leaf out of a WHERE/HAVING
/// expression tree (AND/OR/NOT combinations), skipping scalar_comparison
/// nodes (DATEDIFF/DATEADD/EXTRACT), which HAVING's extra-aggregate lookup
/// doesn't need to special-case.
/// Heuristic: does `s` look like a function call (IDENT(...)), e.g. from a
/// HAVING RHS like "COUNT(*)"? Used to detect the unsupported
/// aggregate-vs-aggregate HAVING comparison (#135) so it errors instead of
/// silently comparing against the literal text and never matching.
fn looksLikeFunctionCall(s: []const u8) bool {
    if (s.len == 0) return false;
    if (!(std.ascii.isAlphabetic(s[0]) or s[0] == '_')) return false;
    return std.mem.indexOfScalar(u8, s, '(') != null;
}

fn collectComparisons(expr: parser.Expression, out: *std.ArrayListUnmanaged(parser.Comparison), allocator: Allocator) !void {
    switch (expr) {
        .comparison => |c| try out.append(allocator, c),
        .scalar_comparison, .arith_comparison, .column_comparison => {},
        .binary => |b| {
            try collectComparisons(b.left, out, allocator);
            try collectComparisons(b.right, out, allocator);
        },
        .unary => |u| try collectComparisons(u.expr, out, allocator),
    }
}

const splitAlias = sql_text.splitAlias;
const columnLookupError = scalar.columnLookupError;

/// Parse a ROUND(inner_expr, digits) wrapper.  Returns the inner expression and
/// the number of decimal places, or null if the column is not a ROUND() call.
/// Parse a CASE WHEN conditional expression inside an aggregate function call.
/// Supports: FUNC(CASE WHEN col OP val THEN n ELSE m END) where FUNC is
/// SUM, AVG, MIN, MAX, or COUNT, and n/m are numeric constants.
/// Returns null if the expression does not match this pattern.
/// Returns error.ColumnNotFound if the WHEN column is not in the schema.
fn parseCaseAggCall(
    allocator: Allocator,
    expr: []const u8,
    column_map: std.StringHashMap(usize),
    cols: FileColumns,
) !?struct { func_type: aggregation.AggregateType, case_spec: CaseWhenSpec } {
    const t = std.mem.trim(u8, expr, &std.ascii.whitespace);
    // Outer call: FUNCNAME(...)
    const open = std.mem.indexOf(u8, t, "(") orelse return null;
    if (t[t.len - 1] != ')') return null;
    const func_name = std.mem.trim(u8, t[0..open], &std.ascii.whitespace);
    const inner = std.mem.trim(u8, t[open + 1 .. t.len - 1], &std.ascii.whitespace);

    const parts = sql_text.CaseParts.parse(inner) orelse return null;
    const cond_str = parts.cond;

    // THEN/ELSE: numeric constant or column reference.
    const then_val = try CaseWhenValue.parse(allocator, parts.then, column_map);
    const else_val = try CaseWhenValue.parse(allocator, parts.@"else", column_map);

    // Resolve outer function name
    const func_lower_buf = try allocator.alloc(u8, func_name.len);
    defer allocator.free(func_lower_buf);
    _ = std.ascii.lowerString(func_lower_buf, func_name);
    const func_type: aggregation.AggregateType = blk: {
        if (std.mem.eql(u8, func_lower_buf, "sum")) break :blk .sum;
        if (std.mem.eql(u8, func_lower_buf, "avg")) break :blk .avg;
        if (std.mem.eql(u8, func_lower_buf, "min")) break :blk .min;
        if (std.mem.eql(u8, func_lower_buf, "max")) break :blk .max;
        if (std.mem.eql(u8, func_lower_buf, "count")) break :blk .count;
        return null;
    };
    // The values are added up or compared as numbers; only COUNT takes text.
    if (func_type != .count) for ([_]CaseWhenValue{ then_val, else_val }) |v| {
        if (v == .col_idx and cols.isText(v.col_idx)) return error.UnsupportedCaseExpression;
    };

    // Parse the WHEN condition using the existing expression parser.
    // Only simple (single-column) comparisons are supported.
    const cond_expr = try parser.parseExpression(allocator, cond_str);
    if (cond_expr != .comparison) {
        cond_expr.deinit(allocator);
        return null;
    }
    const comp = cond_expr.comparison;
    // comp.column is already lowercase (parseExpression lowercases it)
    const cond_col_idx = column_map.get(comp.column) orelse {
        comp.deinit(allocator);
        return error.ColumnNotFound;
    };
    const columns: ?parser.ColumnComparison = if (parser.hasNamedValues(cond_expr)) blk: {
        errdefer comp.deinit(allocator);
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        var cc = switch (try parser.bindColumns(arena.allocator(), cond_expr, cols)) {
            .comparison => break :blk null,
            .column_comparison => |cc| cc,
            else => return error.UnsupportedCaseExpression, // BETWEEN or IN with a column
        };
        // Read by position only, and the names go with the arena.
        cc.left = "";
        cc.right = "";
        break :blk cc;
    } else null;

    return .{
        .func_type = func_type,
        .case_spec = CaseWhenSpec{
            .cond_col_idx = cond_col_idx,
            .comp = comp,
            .then_val = then_val,
            .else_val = else_val,
            .columns = columns,
        },
    };
}

/// Find a top-level (outside any parens) comparison operator in `cond`,
/// longest match first so ">=" isn't cut short as ">". Used to split
/// "AVG(salary) > 80000" into left/op/right without a real SQL expression
/// parser, since the left side can be an aggregate call, not a plain column.
fn splitCaseCondAtOp(cond: []const u8) ?struct { left: []const u8, op_text: []const u8, right: []const u8 } {
    const ops = [_][]const u8{ "!=", "<>", ">=", "<=", "=", ">", "<" };
    var depth: i32 = 0;
    var i: usize = 0;
    while (i < cond.len) : (i += 1) {
        const c = cond[i];
        if (c == '(') {
            depth += 1;
        } else if (c == ')') {
            depth -= 1;
        } else if (depth == 0) {
            for (ops) |op| {
                if (i + op.len <= cond.len and std.mem.eql(u8, cond[i .. i + op.len], op)) {
                    return .{
                        .left = std.mem.trim(u8, cond[0..i], &std.ascii.whitespace),
                        .op_text = op,
                        .right = std.mem.trim(u8, cond[i + op.len ..], &std.ascii.whitespace),
                    };
                }
            }
        }
    }
    return null;
}

/// A bare "CASE WHEN <agg_call> <op> <value> THEN <a> ELSE <b> END" — the
/// reverse of parseCaseAggCall (there, an aggregate wraps a CASE; here, CASE
/// wraps a condition that itself contains an aggregate), evaluated once per
/// group/scalar-result at output time rather than per row (#113). Single
/// comparison, string/numeric THEN/ELSE — same scope as the other CASE WHEN
/// variants in this codebase.
///
/// Reuses scalar.tryParseScalar/scalar.eval for the actual THEN/ELSE parsing
/// and evaluation (#105's machinery) by rewriting the aggregate call to a
/// placeholder column name, then evaluating that spec at output time against
/// a synthetic single-field record containing the aggregate's computed value.
fn parseCaseWithAggCondition(
    allocator: Allocator,
    expr: []const u8,
    column_map: std.StringHashMap(usize),
    now_ts: i64,
) !?struct { agg_func: aggregation.AggregateFunc, spec: scalar.ScalarSpec } {
    const parts = sql_text.CaseParts.parse(expr) orelse return null;
    const cond_str = parts.cond;
    const then_str = parts.then;
    const else_str = parts.@"else";

    const split = splitCaseCondAtOp(cond_str) orelse return null;
    const agg_func = try aggregation.parseAggregateFunc(allocator, split.left) orelse return null;
    errdefer agg_func.deinit(allocator);

    const placeholder_map_key = "__agg0__";
    var placeholder_map = std.StringHashMap(usize).init(allocator);
    defer placeholder_map.deinit();
    try placeholder_map.put(placeholder_map_key, 0);

    const rewritten = try std.fmt.allocPrint(allocator, "CASE WHEN {s} {s} {s} THEN {s} ELSE {s} END", .{
        placeholder_map_key, split.op_text, split.right, then_str, else_str,
    });
    // The spec's THEN/ELSE literals slice into this text, so the spec owns it
    // (freeing it here was a use after free that printed garbage tiers).
    errdefer allocator.free(rewritten);

    // THEN/ELSE values referencing a real column (not the aggregate
    // placeholder) fail to resolve here — tryParseScalar only sees
    // placeholder_map, not the query's actual columns — so this is the
    // common case that would otherwise leak agg_func (#173 follow-up).
    var spec = (try scalar.tryParseScalarAt(rewritten, placeholder_map, allocator, now_ts)) orelse {
        agg_func.deinit(allocator);
        allocator.free(rewritten);
        return null;
    };
    spec.case_when.owned_text = rewritten;
    _ = column_map; // condition's own column refs (if any beyond the aggregate) aren't supported — matches this codebase's single-comparison CASE scope
    return .{ .agg_func = agg_func, .spec = spec };
}

fn parseRoundWrapper(col: []const u8) ?struct { inner: []const u8, digits: u8 } {
    const t = std.mem.trim(u8, col, &std.ascii.whitespace);
    if (t.len < 9) return null; // minimum length for ROUND(X,0)
    if (!std.ascii.eqlIgnoreCase(t[0..6], "ROUND(")) return null;
    const close = std.mem.lastIndexOfScalar(u8, t, ')') orelse return null;
    if (close != t.len - 1) return null;
    const inner_raw = t[6..close]; // content between ROUND( and )
    const last_comma = std.mem.lastIndexOfScalar(u8, inner_raw, ',') orelse return null;
    const agg_expr = std.mem.trim(u8, inner_raw[0..last_comma], &std.ascii.whitespace);
    const digits_str = std.mem.trim(u8, inner_raw[last_comma + 1 ..], &std.ascii.whitespace);
    const digits = std.fmt.parseInt(u8, digits_str, 10) catch return null;
    return .{ .inner = agg_expr, .digits = digits };
}

/// Format a float with exactly `digits` decimal places (for ROUND(expr, n)).
fn formatF64Rounded(allocator: Allocator, val: f64, digits: u8) ![]u8 {
    return switch (digits) {
        0 => std.fmt.allocPrint(allocator, "{d:.0}", .{val}),
        1 => std.fmt.allocPrint(allocator, "{d:.1}", .{val}),
        2 => std.fmt.allocPrint(allocator, "{d:.2}", .{val}),
        3 => std.fmt.allocPrint(allocator, "{d:.3}", .{val}),
        4 => std.fmt.allocPrint(allocator, "{d:.4}", .{val}),
        5 => std.fmt.allocPrint(allocator, "{d:.5}", .{val}),
        6 => std.fmt.allocPrint(allocator, "{d:.6}", .{val}),
        else => std.fmt.allocPrint(allocator, "{d:.6}", .{val}),
    };
}

/// Format a float aggregate result, applying ROUND if `round_digits` is set.
fn fmtAggrF64(allocator: Allocator, val: f64, round_digits: ?u8) ![]u8 {
    if (round_digits) |d| return formatF64Rounded(allocator, val, d);
    return formatF64(allocator, val);
}

/// Format the MEDIAN of a per-group value list. Sorts the list in place (called
/// once at output time), takes the middle element (mean of the two middles for an
/// even count). Empty/absent list → "".
/// In-place quickselect: return the k-th smallest (0-based), partitioning `a` so
/// that everything before index k is <= a[k] and everything after is >= a[k].
/// O(n) average; median-of-three pivot keeps sorted/adversarial inputs off the
/// O(n^2) path, and a three-way partition (less / equal / greater) puts every
/// element equal to the pivot in the middle band, so a column of equal or
/// low-cardinality values terminates as soon as k falls inside that band.
fn quickselectF64(a: []f64, k: usize) f64 {
    var lo: usize = 0;
    var hi: usize = a.len - 1;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        // Order a[lo] <= a[mid] <= a[hi], then use the median as the pivot value.
        if (a[mid] < a[lo]) std.mem.swap(f64, &a[mid], &a[lo]);
        if (a[hi] < a[lo]) std.mem.swap(f64, &a[hi], &a[lo]);
        if (a[hi] < a[mid]) std.mem.swap(f64, &a[hi], &a[mid]);
        const pivot = a[mid];
        // Invariant: a[lo..lt] < pivot, a[lt..i] == pivot, a[gt..hi + 1] > pivot.
        var lt = lo;
        var i = lo;
        var gt = hi + 1;
        while (i < gt) {
            if (a[i] < pivot) {
                std.mem.swap(f64, &a[lt], &a[i]);
                lt += 1;
                i += 1;
            } else if (a[i] > pivot) {
                gt -= 1;
                std.mem.swap(f64, &a[i], &a[gt]);
            } else {
                i += 1;
            }
        }
        if (k < lt) hi = lt - 1 else if (k >= gt) lo = gt else return pivot;
    }
    return a[k];
}

fn fmtMedian(allocator: Allocator, items: []f64, round_digits: ?u8) ![]u8 {
    if (items.len == 0) return allocator.dupe(u8, "");
    const n = items.len;
    const med = if (n % 2 == 1)
        quickselectF64(items, n / 2)
    else blk: {
        const upper = quickselectF64(items, n / 2); // items[0..n/2] are all <= upper
        var lower = items[0];
        for (items[0 .. n / 2]) |v| {
            if (v > lower) lower = v; // (n/2 - 1)-th smallest = max of the lower partition
        }
        break :blk (lower + upper) / 2.0;
    };
    return fmtAggrF64(allocator, med, round_digits);
}

/// Format the QUANTILE(p) of a per-group value list, interpolating linearly
/// between the two neighbouring order statistics (DuckDB `quantile_cont`).
/// Empty/absent list gives "". Reorders the list in place.
fn fmtQuantile(allocator: Allocator, items: []f64, p: f64, round_digits: ?u8) ![]u8 {
    if (items.len == 0) return allocator.dupe(u8, "");
    const pos = p * @as(f64, @floatFromInt(items.len - 1));
    const lo_idx: usize = @intFromFloat(@floor(pos));
    const frac = pos - @floor(pos);
    var q = quickselectF64(items, lo_idx);
    if (frac > 0.0) {
        // items[lo_idx + 1 ..] are all >= items[lo_idx], so the next order statistic is their minimum.
        var upper = items[lo_idx + 1];
        for (items[lo_idx + 2 ..]) |v| {
            if (v < upper) upper = v;
        }
        q += (upper - q) * frac;
    }
    return fmtAggrF64(allocator, q, round_digits);
}

/// True when `a` sorts before `b` for MODE tie-breaking. Numbers sort before
/// text, numbers by value, everything else by bytes. The class check comes
/// first so the order is total when a tie mixes numeric and text values
/// ("9" < "10" numerically, but "10" < "1a" < "9" by bytes would cycle);
/// a total order keeps ties deterministic across threads.
fn modeKeyLess(a: []const u8, b: []const u8) bool {
    const na: ?f64 = parseNumericFast(a) catch null;
    const nb: ?f64 = parseNumericFast(b) catch null;
    if (na != null and nb != null) {
        if (na.? != nb.?) return na.? < nb.?;
        return std.mem.lessThan(u8, a, b);
    }
    if (na != null) return true;
    if (nb != null) return false;
    return std.mem.lessThan(u8, a, b);
}

test "modeKeyLess: total order when numeric and text keys tie" {
    // Numeric before text, numeric by value, text by bytes.
    try std.testing.expect(modeKeyLess("9", "10"));
    try std.testing.expect(modeKeyLess("10", "1a"));
    try std.testing.expect(modeKeyLess("9", "1a"));
    try std.testing.expect(!modeKeyLess("1a", "9"));
    try std.testing.expect(modeKeyLess("1a", "b"));
    try std.testing.expect(!modeKeyLess("9", "9"));
    // Equal value, different spelling: bytes decide, consistently.
    try std.testing.expect(modeKeyLess("10", "10.0"));
    try std.testing.expect(!modeKeyLess("10.0", "10"));
}

/// Format MODE: the most frequent value; ties go to the smallest by `modeKeyLess`.
/// Empty/absent counts give "".
fn fmtMode(allocator: Allocator, mc: ?std.StringHashMap(u64)) ![]u8 {
    var map = mc orelse return allocator.dupe(u8, "");
    var best: ?[]const u8 = null;
    var best_n: u64 = 0;
    var it = map.iterator();
    while (it.next()) |e| {
        const n = e.value_ptr.*;
        if (n > best_n or (n == best_n and modeKeyLess(e.key_ptr.*, best.?))) {
            best = e.key_ptr.*;
            best_n = n;
        }
    }
    return allocator.dupe(u8, best orelse "");
}

/// Add a partial MODE multiset into `dst`, copying new keys into `ka`.
fn mergeModeCounts(ka: Allocator, dst: *?std.StringHashMap(u64), src: std.StringHashMap(u64)) !void {
    if (dst.* == null) dst.* = std.StringHashMap(u64).init(ka);
    try reserveForMerge(&dst.*.?, &src);
    var it = src.iterator();
    while (it.next()) |e| {
        const gop_e = try dst.*.?.getOrPut(e.key_ptr.*);
        if (gop_e.found_existing) {
            gop_e.value_ptr.* += e.value_ptr.*;
        } else {
            gop_e.key_ptr.* = try ka.dupe(u8, e.key_ptr.*);
            gop_e.value_ptr.* = e.value_ptr.*;
        }
    }
}

/// Add a value to what GROUP_CONCAT has so far. An empty one is NULL and left
/// out, so an empty result has no values yet.
inline fn concatAdd(a: Allocator, so_far: *Chain(u8), value: []const u8, sep: []const u8) !void {
    if (value.len == 0) return;
    if (so_far.len > 0) try so_far.appendSlice(a, sep);
    try so_far.appendSlice(a, value);
}

/// The same for the values of another part of the file.
fn concatMerge(a: Allocator, so_far: *Chain(u8), more: *const Chain(u8), sep: []const u8) !void {
    if (more.len == 0) return;
    if (so_far.len > 0) try so_far.appendSlice(a, sep);
    try so_far.appendChain(a, more);
}

/// True for the aggregates that need Welford state rather than a plain sum.
inline fn needsVariance(t: aggregation.AggregateType) bool {
    return t == .variance or t == .stddev or t == .variance_samp or t == .stddev_samp;
}

/// Add `val` to the running total for slot `i` with Neumaier's compensated
/// summation. `sums[i]` holds the rounded total and `comps[i]` the low-order
/// bits each addition would otherwise have discarded.
///
/// A plain `+=` makes the result depend on the order of the additions, and the
/// parallel path adds in a different order from the sequential one (each worker
/// sums its own chunk, then the partials are added), so the last digits moved
/// with --threads (#185). Carrying the rounding error keeps every partial sum
/// close to exact, so the totals agree however the rows are split.
inline fn sumAdd(sums: []f64, comps: []f64, i: usize, val: f64) void {
    compAdd(&sums[i], &comps[i], val);
}

/// sumAdd on a sum and its compensation wherever they are.
inline fn compAdd(sum: *align(4) f64, comp: *align(4) f64, val: f64) void {
    const s = sum.*;
    const t = s + val;
    comp.* += if (@abs(s) >= @abs(val)) (s - t) + val else (val - t) + s;
    sum.* = t;
}

/// Fold a worker's compensated partial (`src_sum`, `src_comp`) into slot `i`.
inline fn sumMerge(sums: []f64, comps: []f64, src_sum: f64, src_comp: f64, i: usize) void {
    sumAdd(sums, comps, i, src_sum);
    comps[i] += src_comp;
}

/// The final total for slot `i`. The compensation term is NaN whenever the
/// running sum overflowed to infinity (inf - inf), so fall back to the plain
/// sum in that case to keep SUM returning inf/nan as before.
inline fn sumTotal(sums: []const f64, comps: []const f64, i: usize) f64 {
    return compTotal(sums[i], comps[i]);
}

inline fn compTotal(sum: f64, comp: f64) f64 {
    const r = sum + comp;
    return if (std.math.isFinite(r)) r else sum;
}

/// One Welford step for slot `i`. Call AFTER sum_counts[i] has been incremented
/// for this value, since the running count is the divisor.
///
/// The old code accumulated a plain sum of squares and finished with
/// sum_sq/n - mean*mean. Both terms are large and nearly equal once the values
/// are large relative to their spread, so the subtraction cancels the answer
/// away: on a column of unix timestamps it was 84% low, and at 1e9 it returned
/// exactly 0 (#190). Welford never forms those two large terms at all.
inline fn welfordAdd(means: []f64, m2: []f64, n_after: i64, i: usize, val: f64) void {
    welfordStep(&means[i], &m2[i], n_after, val);
}

inline fn welfordStep(mean: *align(4) f64, m2: *align(4) f64, n_after: i64, val: f64) void {
    const n: f64 = @floatFromInt(n_after);
    const delta = val - mean.*;
    mean.* += delta / n;
    m2.* += delta * (val - mean.*);
}

/// Chan's parallel merge: combine two Welford accumulators. `n_a`/`n_b` are the
/// counts BEFORE the caller folds them together.
inline fn welfordMerge(
    mean_a: *f64,
    m2_a: *f64,
    n_a: i64,
    mean_b: f64,
    m2_b: f64,
    n_b: i64,
) void {
    if (n_b == 0) return;
    if (n_a == 0) {
        mean_a.* = mean_b;
        m2_a.* = m2_b;
        return;
    }
    const na: f64 = @floatFromInt(n_a);
    const nb: f64 = @floatFromInt(n_b);
    const n: f64 = na + nb;
    const delta = mean_b - mean_a.*;
    mean_a.* += delta * nb / n;
    m2_a.* += m2_b + delta * delta * na * nb / n;
}

/// Format population VARIANCE (sum_sq/n - mean^2) or STDDEV (its sqrt) from the
/// running sum, sum-of-squares, and count. Empty group → "0".
/// is_sample selects the N-1 (sample) denominator instead of N (population) —
/// #110: bare VARIANCE/STDDEV default to sample, matching DuckDB/SQL-standard
/// convention. Sample variance/stddev is undefined below 2 data points,
/// matching DuckDB's NULL there (csvql's empty-string NULL-equivalent).
fn fmtVarStd(allocator: Allocator, m2: f64, n: i64, is_stddev: bool, is_sample: bool, round_digits: ?u8) ![]u8 {
    if (is_sample) {
        if (n < 2) return allocator.dupe(u8, "");
    } else if (n < 1) {
        return allocator.dupe(u8, "0");
    }
    const nf: f64 = @floatFromInt(n);
    // m2 is Welford's sum of squared deviations, so the variance is a division,
    // not a difference of two large numbers (#190).
    var v = m2 / (if (is_sample) nf - 1.0 else nf);
    if (v < 0) v = 0; // guard tiny negative from float rounding
    if (is_stddev) v = @sqrt(v);
    return fmtAggrF64(allocator, v, round_digits);
}

/// Returns true if any SELECT column is an aggregate expression (no alloc).
/// Turns each aggregate call in `SUM(a) / COUNT(*)` into a hidden AggSpec
/// and hands back its index, for arith.parseCalls (#281).
const AggCallCtx = struct {
    allocator: Allocator,
    agg_specs: *std.ArrayListUnmanaged(AggSpec),
    column_map: std.StringHashMap(usize),

    fn resolve(ptr: *anyopaque, call: []const u8) anyerror!usize {
        const self: *AggCallCtx = @ptrCast(@alignCast(ptr));
        var agg_func = (try aggregation.parseAggregateFunc(self.allocator, call)) orelse return error.ArithmeticExpressionsNotSupported;
        errdefer agg_func.deinit(self.allocator);
        const agg_arg = try resolveAggArg(self.allocator, &agg_func, self.column_map);
        const gc_sep: []const u8 = agg_func.sep orelse ",";
        agg_func.sep = null;
        const idx = self.agg_specs.items.len;
        try self.agg_specs.append(self.allocator, .{
            .func_type = agg_func.func_type,
            .quantile = agg_func.quantile,
            .col_idx = agg_arg.col_idx,
            .arith = agg_arg.arith,
            .alias = agg_func.alias,
            .sep = gc_sep,
        });
        return idx;
    }
};

/// True when `col` has an aggregate call anywhere, e.g. 100.0 * COUNT(*).
fn hasAggregateCall(col: []const u8) bool {
    for (col, 0..) |c, i| {
        if (c != '(' or i == 0) continue;
        var start = i;
        while (start > 0 and (std.ascii.isAlphanumeric(col[start - 1]) or col[start - 1] == '_')) start -= 1;
        if (start < i and isAggregateExpr(col[start..])) return true;
    }
    return false;
}

/// Format an arithmetic-over-aggregates result; null (a NULL operand or a
/// division by zero) prints empty.
fn formatAggArith(allocator: Allocator, v: ?f64, digits: ?u8) ![]u8 {
    const x = v orelse return allocator.dupe(u8, "");
    if (!std.math.isFinite(x)) return allocator.dupe(u8, "");
    return if (digits) |d| formatF64Rounded(allocator, x, d) else formatF64(allocator, x);
}

fn isAggregateExpr(col: []const u8) bool {
    // Check for ROUND(inner, n) wrapper first
    if (parseRoundWrapper(col)) |rw| {
        return isAggregateExpr(rw.inner);
    }
    // CASE WHEN <agg_call> ... END: the aggregate is inside the condition,
    // not at the top level, so the name_part check below (which only looks
    // at text before the first '(') would never see it (#113). Must run
    // before that check's length-based early return kicks in.
    if (std.ascii.startsWithIgnoreCase(std.mem.trim(u8, col, &std.ascii.whitespace), "case")) {
        return conditionHasAggregateCall(col);
    }
    const paren = std.mem.indexOf(u8, col, "(") orelse return false;
    const name_part = std.mem.trim(u8, col[0..paren], &std.ascii.whitespace);
    if (arith.hasTopLevelOp(name_part)) return hasAggregateCall(col); // 100.0 * COUNT(*)
    if (name_part.len == 0 or name_part.len > 12) return false;
    var buf: [12]u8 = undefined;
    const lower = std.ascii.lowerString(buf[0..name_part.len], name_part);
    return std.mem.eql(u8, lower, "count") or
        std.mem.eql(u8, lower, "sum") or
        std.mem.eql(u8, lower, "avg") or
        std.mem.eql(u8, lower, "min") or
        std.mem.eql(u8, lower, "max") or
        std.mem.eql(u8, lower, "group_concat") or
        std.mem.eql(u8, lower, "string_agg") or
        std.mem.eql(u8, lower, "median") or
        std.mem.eql(u8, lower, "quantile") or
        std.mem.eql(u8, lower, "mode") or
        std.mem.eql(u8, lower, "variance") or
        std.mem.eql(u8, lower, "var") or
        std.mem.eql(u8, lower, "var_pop") or
        std.mem.eql(u8, lower, "var_samp") or
        std.mem.eql(u8, lower, "stddev") or
        std.mem.eql(u8, lower, "stddev_pop") or
        std.mem.eql(u8, lower, "stddev_samp") or
        std.mem.eql(u8, lower, "std");
}

/// Heuristic scan for a known aggregate function name immediately followed
/// by '(' anywhere in a CASE WHEN's condition portion (before " THEN ").
/// Word-boundary aware to avoid matching inside a longer identifier.
/// This only decides dispatch routing; parseCaseWithAggCondition does the
/// real, precise parsing once routed to the right execution path.
fn conditionHasAggregateCall(col: []const u8) bool {
    const then_idx = sql_text.indexOfOutsideQuotes(col, " then ") orelse return false;
    const cond = col[0..then_idx];
    const names = [_][]const u8{
        "count",  "sum",      "avg",      "min",      "max", "group_concat", "string_agg",
        "median", "variance", "var_pop",  "var_samp", "var", "stddev_pop",   "stddev_samp",
        "stddev", "std",      "quantile", "mode",
    };
    var i: usize = 0;
    while (i < cond.len) : (i += 1) {
        const at_boundary = i == 0 or !(std.ascii.isAlphanumeric(cond[i - 1]) or cond[i - 1] == '_');
        if (!at_boundary) continue;
        for (names) |name| {
            if (i + name.len < cond.len and
                std.ascii.eqlIgnoreCase(cond[i .. i + name.len], name) and
                cond[i + name.len] == '(')
            {
                return true;
            }
        }
    }
    return false;
}

/// Returns true if any SELECT column is an aggregate expression (no alloc).
fn hasAggregates(query: parser.Query) bool {
    if (query.all_columns) return false;
    for (query.columns) |col| {
        if (isAggregateExpr(col)) return true;
    }
    return false;
}

/// Returns true if any SELECT column is a non-aggregate expression.
fn hasRegularColumns(query: parser.Query) bool {
    if (query.all_columns) return true;
    for (query.columns) |col| {
        if (!isAggregateExpr(col)) return true;
    }
    return false;
}

/// Format an f64 for aggregate output.
/// Whole numbers print as integers; fractional values use Zig's shortest
/// round-trip decimal representation (Ryu algorithm via `{d}`).
fn formatF64(alloc: Allocator, val: f64) ![]u8 {
    const as_int: i64 = @intFromFloat(val);
    if (@as(f64, @floatFromInt(as_int)) == val) return formatInt(alloc, as_int);
    var buf: [32]u8 = undefined;
    const digits = scalar.fmtFraction(&buf, val);
    if (digits.len > 0) return alloc.dupe(u8, digits);
    return std.fmt.allocPrint(alloc, "{d}", .{val});
}

fn formatInt(alloc: Allocator, v: i64) ![]u8 {
    var buf: [24]u8 = undefined;
    return alloc.dupe(u8, buf[0..std.fmt.printInt(&buf, v, 10, .lower, .{})]);
}

test "formatF64 prints the shortest digits that read back" {
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    const fixed = [_]f64{ 0.1, -0.1, 0.05, 0.0001, -0.0123, 1.5, 12.34, 99.99, 0.3, 0.1 + 0.2, 1.0 / 3.0, 123456789012.3, 1e12 + 0.5, 9999999999999.9, 99999999999.9999, 0.00001, 1e-7, 4503599627370497.5, -7.25, 10, -3 };
    for (0..200_000 + fixed.len) |i| {
        const v: f64 = if (i < fixed.len) fixed[i] else switch (i % 4) {
            0 => @as(f64, @floatFromInt(r.intRangeAtMost(i64, -1_000_000_000, 1_000_000_000))) / 100.0,
            1 => @as(f64, @floatFromInt(r.intRangeAtMost(i64, -999, 999))) / 10000.0,
            2 => (r.float(f64) - 0.5) * 1e6,
            // A neighbour of a short decimal is not that decimal.
            else => std.math.nextAfter(f64, @as(f64, @floatFromInt(r.int(u32))) / 1000.0, std.math.inf(f64)),
        };
        const got = try formatF64(a, v);
        defer a.free(got);
        const want = try std.fmt.allocPrint(a, "{d}", .{v});
        defer a.free(want);
        try std.testing.expectEqualStrings(want, got);
    }
}

/// Scans run on workers above this size and on one thread up to it:
/// aggregates, GROUP BY, a plain SELECT with or without ORDER BY, and the base
/// table of a JOIN. The limit was 10 MiB (8 for a JOIN), and from 1 to 10 MiB
/// one thread took several times as long as the workers do: 18.5 ms against
/// 2.3 ms for GROUP BY SUM over a 9.5 MB file of six columns on 12 cores.
const parallel_min_bytes: u64 = 1024 * 1024;

/// What a worker must have to scan for its thread to pay for itself below
/// 10 MiB. Starting a thread costs about 0.03 ms: on files of 1 to 2 MiB, 4 to
/// 12 workers were the fastest and 96 took as long as one thread or longer.
const parallel_bytes_per_worker: u64 = 256 * 1024;

/// Workers for a scan of `file_size` bytes on `num_cores` cores; 1 means scan
/// on the calling thread.
fn scanWorkers(num_cores: usize, file_size: u64) usize {
    if (num_cores <= 1 or file_size <= parallel_min_bytes) return 1;
    // Over 10 MiB every core gets a chunk, as before.
    if (file_size > 10 * 1024 * 1024) return num_cores;
    return @intCast(@min(num_cores, file_size / parallel_bytes_per_worker));
}

test "scanWorkers: one thread up to 1 MiB, then a worker per 256 KiB up to the cores" {
    const kib = 1024;
    const mib = 1024 * kib;
    // One core, or a file no larger than the limit: no workers.
    try std.testing.expectEqual(@as(usize, 1), scanWorkers(1, 500 * mib));
    try std.testing.expectEqual(@as(usize, 1), scanWorkers(12, 0));
    try std.testing.expectEqual(@as(usize, 1), scanWorkers(12, 1 * mib));
    // Just over it: a worker per 256 KiB, never one per core of a big machine.
    try std.testing.expectEqual(@as(usize, 4), scanWorkers(12, 1 * mib + 1));
    try std.testing.expectEqual(@as(usize, 4), scanWorkers(96, 1 * mib + 100 * kib));
    try std.testing.expectEqual(@as(usize, 2), scanWorkers(2, 5 * mib));
    try std.testing.expectEqual(@as(usize, 12), scanWorkers(12, 5 * mib));
    try std.testing.expectEqual(@as(usize, 20), scanWorkers(96, 5 * mib));
    try std.testing.expectEqual(@as(usize, 40), scanWorkers(96, 10 * mib));
    // Over 10 MiB every core gets a chunk, as it always has.
    try std.testing.expectEqual(@as(usize, 96), scanWorkers(96, 10 * mib + 1));
    try std.testing.expectEqual(@as(usize, 12), scanWorkers(12, 500 * mib));
}

/// Execute a scalar aggregate query (aggregate functions without GROUP BY).
/// Performs a single mmap scan accumulating one CompactAccum and emits
/// exactly one result row.  Supports WHERE, all five aggregate functions,
/// and mixed regular+aggregate SELECT lists.
fn executeScalarAgg(
    allocator: Allocator,
    query: parser.Query,
    output_file: std.fs.File,
    opts: options_mod.Options,
    preopened: ?std.fs.File,
) !void {
    // preopened (#177): the stdin-spooled case hands over an already-open,
    // unlinked-on-creation handle rather than a path — the spool file may
    // have no name left on disk to reopen by the time we'd otherwise call
    // openFile, and reusing the same fd across worker threads is safe since
    // pread() is positionless. Caller owns closing it either way.
    const file = preopened orelse try std.fs.cwd().openFile(query.file_path, .{});
    defer if (preopened == null) file.close();

    const file_size = (try file.stat()).size;
    if (file_size == 0) return error.EmptyFile;

    const data = try file_map.map(file, file_size);
    defer file_map.unmap(data);

    var writer = csv.RecordWriter.init(output_file, opts);
    defer writer.deinit();

    // -- Header --
    const hinfo = try csv.resolveMmapHeader(allocator, data, opts);
    defer hinfo.deinit(allocator);
    const header = hinfo.names;

    var lower_header = try allocator.alloc([]u8, header.len);
    defer {
        for (lower_header) |h| allocator.free(h);
        allocator.free(lower_header);
    }
    var column_map = std.StringHashMap(usize).init(allocator);
    defer column_map.deinit();
    for (header, 0..) |col_name_raw, idx| {
        const col_name = std.mem.trim(u8, col_name_raw, " \t\r\n"); // trim header whitespace (#101)
        const lower = try allocator.alloc(u8, col_name.len);
        parser.normalizeHeaderName(lower, col_name);
        lower_header[idx] = lower;
        _ = try column_map.getOrPutValue(lower, idx); // first occurrence of a duplicate header name wins (#102)
    }

    // -- Resolve SELECT into ColKind + AggSpec lists --
    var col_kinds = std.ArrayListUnmanaged(ColKind){};
    defer {
        for (col_kinds.items) |*kind| kind.deinit(allocator);
        col_kinds.deinit(allocator);
    }
    var agg_specs = std.ArrayListUnmanaged(AggSpec){};
    defer {
        for (agg_specs.items) |spec| {
            allocator.free(spec.alias);
            if (spec.case_when) |cw| cw.comp.deinit(allocator);
            if (spec.func_type == .group_concat) allocator.free(spec.sep);
            if (spec.arith) |e| e.deinit(allocator);
        }
        agg_specs.deinit(allocator);
    }
    var out_header_list = std.ArrayListUnmanaged([]const u8){};
    defer out_header_list.deinit(allocator);

    for (query.columns) |col| {
        const sa = splitAlias(col);
        const col_base = sa.expr;
        // Detect ROUND(inner_agg, n) wrapper
        const rw = parseRoundWrapper(col_base);
        const effective_col: []const u8 = if (rw) |r| r.inner else col_base;
        const round_digits: ?u8 = if (rw) |r| r.digits else null;

        // CASE WHEN: check before parseAggregateFunc
        if (std.ascii.indexOfIgnoreCase(effective_col, "CASE") != null) cw_blk: {
            if (try parseCaseAggCall(allocator, effective_col, column_map, .{ .gpa = allocator, .header = lower_header, .data = data, .start = hinfo.data_start, .opts = opts })) |cw_result| {
                const alias = if (sa.alias) |ua|
                    try allocator.dupe(u8, ua)
                else
                    try allocator.dupe(u8, effective_col);
                errdefer allocator.free(alias);
                var cs = cw_result.case_spec;
                errdefer cs.comp.deinit(allocator);
                const agg_idx = agg_specs.items.len;
                try col_kinds.append(allocator, .{ .aggregate = agg_idx });
                try out_header_list.append(allocator, alias);
                try agg_specs.append(allocator, AggSpec{
                    .func_type = cw_result.func_type,
                    .col_idx = null,
                    .alias = alias,
                    .round_digits = round_digits,
                    .case_when = cs,
                });
                continue;
            }
            // CASE WHEN with an aggregate inside its condition (#113).
            if (try parseCaseWithAggCondition(allocator, effective_col, column_map, query.now_ts)) |result| {
                var agg_func = result.agg_func;
                errdefer agg_func.deinit(allocator);
                var case_spec = result.spec;
                errdefer case_spec.deinit(allocator);
                const agg_idx = agg_specs.items.len;
                var col_idx: ?usize = null;
                if (agg_func.column) |agg_col| {
                    const lower = try allocator.alloc(u8, agg_col.len);
                    defer allocator.free(lower);
                    _ = std.ascii.lowerString(lower, agg_col);
                    col_idx = column_map.get(lower) orelse return error.ColumnNotFound;
                    allocator.free(agg_col);
                    agg_func.column = null;
                }
                const display_alias = sa.alias orelse effective_col; // not duped: nothing freed it (leak)
                const gc_sep: []const u8 = agg_func.sep orelse ",";
                agg_func.sep = null;
                try agg_specs.append(allocator, AggSpec{
                    .func_type = agg_func.func_type,
                    .quantile = agg_func.quantile,
                    .col_idx = col_idx,
                    .alias = agg_func.alias,
                    .round_digits = null,
                    .sep = gc_sep,
                });
                try col_kinds.append(allocator, .{ .agg_case = .{ .agg_idx = agg_idx, .spec = case_spec } });
                try out_header_list.append(allocator, display_alias);
                continue;
            }
            break :cw_blk;
        }
        if (arith.hasTopLevelOp(effective_col) and hasAggregateCall(effective_col)) {
            var call_ctx = AggCallCtx{ .allocator = allocator, .agg_specs = &agg_specs, .column_map = column_map };
            const e = try arith.parseCalls(allocator, effective_col, .{ .ctx = &call_ctx, .resolve = AggCallCtx.resolve });
            errdefer e.deinit(allocator);
            try col_kinds.append(allocator, .{ .agg_arith = .{ .expr = e, .digits = round_digits } });
            try out_header_list.append(allocator, if (sa.alias) |a| a else col_base);
            continue;
        }
        if (try aggregation.parseAggregateFunc(allocator, effective_col)) |parsed_agg| {
            var agg_func = parsed_agg;
            errdefer agg_func.deinit(allocator);
            const agg_idx = agg_specs.items.len;
            const agg_arg = try resolveAggArg(allocator, &agg_func, column_map);
            const col_idx = agg_arg.col_idx;
            // User alias overrides the auto-generated one; ROUND wrapper uses col_base
            if (sa.alias) |user_alias| {
                allocator.free(agg_func.alias);
                agg_func.alias = try allocator.dupe(u8, user_alias);
            } else if (rw != null) {
                allocator.free(agg_func.alias);
                agg_func.alias = try allocator.dupe(u8, col_base);
            }
            try col_kinds.append(allocator, .{ .aggregate = agg_idx });
            try out_header_list.append(allocator, agg_func.alias);
            const gc_sep: []const u8 = agg_func.sep orelse ",";
            agg_func.sep = null; // ownership transfers to AggSpec
            try agg_specs.append(allocator, AggSpec{
                .func_type = agg_func.func_type,
                .quantile = agg_func.quantile,
                .col_idx = col_idx,
                .arith = agg_arg.arith,
                .alias = agg_func.alias,
                .round_digits = round_digits,
                .sep = gc_sep,
            });
        } else {
            const lower = try allocator.alloc(u8, effective_col.len);
            defer allocator.free(lower);
            _ = std.ascii.lowerString(lower, effective_col);
            const cidx = column_map.get(lower) orelse return columnLookupError(effective_col);
            try col_kinds.append(allocator, .{ .regular = cidx });
            try out_header_list.append(allocator, if (sa.alias) |a| a else std.mem.trim(u8, header[cidx], " \t\r\n")); // trim header whitespace (#101)
        }
    }
    try writer.writeHeader(out_header_list.items, opts.no_header);

    if (query.where_expr) |we| try parser.validateWhereExprColumns(we, lower_header);

    // -- WHERE fast-path index --
    var where_col_idx: ?usize = null;
    if (query.where_expr) |expr| {
        if (expr == .comparison) {
            for (lower_header, 0..) |lh, i| {
                if (std.mem.eql(u8, lh, expr.comparison.column)) {
                    where_col_idx = i;
                    break;
                }
            }
            // Unresolved column: error, don't silently treat as zero matches (#138-class bug).
            if (where_col_idx == null) return columnLookupError(expr.comparison.column);
        }
    }

    // Single global accumulator
    var ka = std.heap.ArenaAllocator.init(allocator);
    defer ka.deinit();
    const n_aggs = agg_specs.items.len;
    try useTextMinMax(allocator, agg_specs.items, data, hinfo.data_start, opts);
    const empty_keys = try ka.allocator().alloc([]const u8, 0);
    const opt_slots = try OptionalSlots.forSpecs(ka.allocator(), agg_specs.items, n_aggs);
    var accum = try CompactAccum.init(ka.allocator(), empty_keys, n_aggs, opt_slots);

    // -- Scan: a worker per chunk; one runs here, on the calling thread --
    const num_cores_sa = options_mod.effectiveThreadCount(opts);

    // `SELECT COUNT(*)` with nothing to filter on needs record boundaries and
    // nothing else, so it does not have to split a single field. fast_count
    // counts newlines outside quoted fields straight off the bytes (#226).
    // Everything else -- a WHERE, a second aggregate, COUNT(col), CASE WHEN --
    // needs the fields, so it falls through to the general scan below.
    const bare_count_star = query.where_expr == null and
        query.having_expr == null and
        n_aggs == 1 and
        agg_specs.items[0].func_type == .count and
        agg_specs.items[0].col_idx == null and
        agg_specs.items[0].case_when == null;

    // Null when a quote inside an unquoted field defeats its parity count;
    // the general scan below counts those files exactly.
    const fast_count_n: ?u64 = if (bare_count_star) counted: {
        break :counted fast_count.countRecords(
            allocator,
            data[hinfo.data_start..],
            false, // data_start already skips the header
            num_cores_sa,
            opts.delimiter,
            lower_header.len > 1, // DuckDB skips blank lines unless there is one column
            true, // data is the mapped file
        ) catch |err| switch (err) {
            error.MalformedCsv => {
                try wellformed.explain(allocator, data, opts.delimiter, num_cores_sa);
                return err; // not reached: both scans find the same defects
            },
            else => return err,
        };
    } else null;
    if (fast_count_n) |n| {
        accum.count = @intCast(n);
    } else {
        const n_threads = scanWorkers(num_cores_sa, file_size);
        var plan = try csv.ChunkPlan.init(allocator, data, hinfo.data_start, n_threads, opts.delimiter);
        defer plan.deinit();
        retry: while (true) {
            var distinct = try SharedDistinct.init(allocator, agg_specs.items, 0, n_threads);
            defer distinct.deinit();

            var thread_ctxs = try allocator.alloc(ScalarAggWorkerCtx, n_threads);
            defer allocator.free(thread_ctxs);
            const late = try text_columns.WorkerLate.init(allocator, n_threads);
            defer late.deinit(allocator);
            var threads = try allocator.alloc(std.Thread, n_threads);
            defer allocator.free(threads);

            for (0..n_threads) |i| {
                thread_ctxs[i] = .{
                    .file_path = query.file_path,
                    .preopened = preopened,
                    .mapped = if (builtin.os.tag == .linux or n_threads == 1) data else null,
                    .chunk_start = plan.start(i),
                    .chunk_end = plan.end(i),
                    .lower_header = lower_header,
                    .agg_specs = agg_specs.items,
                    .where_col_idx = where_col_idx,
                    .where_expr = query.where_expr,
                    .n_aggs = n_aggs,
                    .delimiter = opts.delimiter,
                    .strict = opts.strict,
                    .text_opts = late.opts(opts, i),
                    .arena = std.heap.ArenaAllocator.init(allocator),
                    .partial_accum = undefined,
                    .distinct = distinct.worker(i),
                    .err = null,
                };
            }
            if (n_threads == 1) {
                scalarAggWorkerThread(&thread_ctxs[0]);
            } else {
                var spawned: usize = 0;
                defer for (threads[0..spawned]) |t| t.join();
                for (thread_ctxs, threads) |*c, *t| {
                    t.* = try @import("platform.zig").spawn(scalarAggWorkerThread, .{c});
                    spawned += 1;
                }
            }

            for (thread_ctxs) |ctx| {
                if (ctx.err) |e| {
                    for (thread_ctxs) |*c| c.arena.deinit();
                    return e;
                }
            }
            const accepted = plan.acceptWorkers(thread_ctxs) catch |e| {
                for (thread_ctxs) |*c| c.arena.deinit();
                return e;
            };
            if (!accepted) {
                for (thread_ctxs) |*c| c.arena.deinit();
                continue :retry;
            }
            late.finish(opts) catch |e| {
                for (thread_ctxs) |*c| c.arena.deinit();
                return e;
            };

            // The lists' final sizes, so that each is copied once.
            for (0..n_aggs) |i| {
                var values: usize = 0;
                var text: usize = 0;
                for (thread_ctxs) |*ctx| {
                    values += ctx.partial_accum.value_lists[i].len;
                    text += ctx.partial_accum.concat_lists[i].len + agg_specs.items[i].sep.len;
                }
                switch (agg_specs.items[i].func_type) {
                    .median, .quantile => try accum.value_lists[i].reserve(ka.allocator(), values),
                    .group_concat => try accum.concat_lists[i].reserve(ka.allocator(), text),
                    else => {},
                }
            }

            // Merge partial accumulators into the single `accum`
            for (thread_ctxs) |*ctx| {
                defer ctx.arena.deinit();
                const partial = &ctx.partial_accum;
                accum.count += partial.count;
                for (0..n_aggs) |i| {
                    sumMerge(accum.sums, accum.sum_comps, partial.sums[i], partial.sum_comps[i], i);
                    welfordMerge(&accum.means[i], &accum.sum_sqs[i], accum.sum_counts[i], partial.means[i], partial.sum_sqs[i], partial.sum_counts[i]);
                    accum.sum_counts[i] += partial.sum_counts[i];
                    numMin(&accum.mins[i], partial.mins[i]);
                    numMax(&accum.maxs[i], partial.maxs[i]);
                    try textMerge(ka.allocator(), &accum, partial, i);
                    // Concatenate MEDIAN value lists
                    if (partial.value_lists[i].len > 0) try accum.value_lists[i].appendChain(ka.allocator(), &partial.value_lists[i]);
                    if (partial.mode_counts[i]) |pm| try mergeModeCounts(ka.allocator(), &accum.mode_counts[i], pm);
                    try concatMerge(ka.allocator(), &accum.concat_lists[i], &partial.concat_lists[i], agg_specs.items[i].sep);
                }
            }
            break :retry;
        }
    }

    // -- Emit one result row --
    const a = ka.allocator();
    const agg_results = try a.alloc([]const u8, n_aggs);
    for (agg_specs.items, 0..) |spec, i| {
        agg_results[i] = switch (spec.func_type) {
            .min_text => if (accum.text_mins[i]) |t| t.items else "",
            .max_text => if (accum.text_maxs[i]) |t| t.items else "",
            .count => if (spec.col_idx != null or spec.case_when != null)
                // COUNT(col): only non-empty values were counted into sum_counts[i]
                try std.fmt.allocPrint(a, "{d}", .{accum.sum_counts[i]})
            else
                // COUNT(*): all rows
                try std.fmt.allocPrint(a, "{d}", .{accum.count}),
            // The values each worker was the first to see.
            .count_distinct => try formatInt(a, accum.sum_counts[i]),
            .sum => blk: {
                // SQL semantics: SUM over zero matching rows is NULL, not 0 (issue #104).
                // COUNT is the only aggregate where "no rows" and "0" coincide.
                break :blk if (accum.sum_counts[i] > 0)
                    try fmtAggrF64(a, sumTotal(accum.sums, accum.sum_comps, i), spec.round_digits)
                else
                    "";
            },
            .avg => blk: {
                const cnt = accum.sum_counts[i];
                break :blk if (cnt > 0)
                    try fmtAggrF64(a, sumTotal(accum.sums, accum.sum_comps, i) / @as(f64, @floatFromInt(cnt)), spec.round_digits)
                else
                    "";
            },
            .min => blk: {
                const v = accum.mins[i];
                break :blk if (v < std.math.inf(f64) or std.math.isNan(v))
                    try fmtAggrF64(a, v, spec.round_digits)
                else
                    "";
            },
            .max => blk: {
                const v = accum.maxs[i];
                break :blk if (v > -std.math.inf(f64) or std.math.isNan(v))
                    try fmtAggrF64(a, v, spec.round_digits)
                else
                    "";
            },
            .variance => try fmtVarStd(a, accum.sum_sqs[i], accum.sum_counts[i], false, false, spec.round_digits),
            .stddev => try fmtVarStd(a, accum.sum_sqs[i], accum.sum_counts[i], true, false, spec.round_digits),
            .variance_samp => try fmtVarStd(a, accum.sum_sqs[i], accum.sum_counts[i], false, true, spec.round_digits),
            .stddev_samp => try fmtVarStd(a, accum.sum_sqs[i], accum.sum_counts[i], true, true, spec.round_digits),
            .median => try fmtMedian(a, try accum.value_lists[i].together(a), spec.round_digits),
            .quantile => try fmtQuantile(a, try accum.value_lists[i].together(a), spec.quantile, spec.round_digits),
            .mode => try fmtMode(a, accum.mode_counts[i]),

            .group_concat => try accum.concat_lists[i].together(a),
        };
    }

    const output_row = try a.alloc([]const u8, col_kinds.items.len);
    for (col_kinds.items, 0..) |kind, i| {
        output_row[i] = switch (kind) {
            .regular => "",
            .group_key => "",
            .group_key_scalar => "",
            .aggregate => |agg_idx| agg_results[agg_idx],
            .agg_arith => |aa| try formatAggArith(a, aa.expr.eval(agg_results), aa.digits),
            // CASE WHEN with an aggregate in its condition (#113).
            .agg_case => |ac| scalar.eval(ac.spec, &.{agg_results[ac.agg_idx]}, a),
        };
    }
    if (query.limit != 0 and query.offset == 0) {
        try writer.writeRecord(output_row);
    }
    try writer.finish();
    try writer.flush();
}

// =============================================================================
// Parallel GROUP BY / Scalar Agg — map-reduce worker infrastructure
//
// Strategy: split the mmap data into N line-aligned chunks (one per core),
// each thread independently accumulates into its own partial HashMap / accum,
// main thread merges arithmetic results (no locking during scan).
// Merge is O(num_groups × num_threads) which is negligible for GROUP BY since
// cardinality is typically tiny (6–50 groups).
// =============================================================================

/// Per-thread context for a parallel GROUP BY chunk scan.
/// All per-thread allocations go through `arena`; calling arena.deinit()
/// after the merge frees everything (partial_map, keys, CompactAccum arrays).
const GbWorkerCtx = struct {
    // Shared read-only inputs
    file_path: []const u8, // path opened independently by each worker thread
    // Set instead of file_path for the stdin-spooled case (#177): the spool
    // file may already be unlinked, so every worker reuses this one shared
    // fd (safe — pread() is positionless) rather than reopening by path.
    preopened: ?std.fs.File = null,
    /// The file as mapped by the caller. When set, the worker reads its
    /// chunk in place instead of copying it out with pread (Linux; on macOS
    /// concurrent page faults on one mapping serialise, so pread stays).
    mapped: ?[]const u8 = null,
    chunk_start: usize, // byte offset into the file where this worker's chunk begins
    chunk_end: usize, // byte offset where this worker's chunk ends (exclusive)
    lower_header: []const []const u8,
    group_specs: []const GroupSpec,
    /// Whether a key is a function, and a row's function values.
    functions: bool,
    scratch: std.heap.ArenaAllocator,
    agg_specs: []const AggSpec,
    where_col_idx: ?usize,
    where_expr: ?parser.Expression, // shallow copy — read-only
    delimiter: u8,
    strict: bool,
    /// For text values past the type sample (see text_columns.lateText).
    text_opts: options_mod.Options = .{},
    // Per-thread outputs (all arena-owned, freed together after merge)
    arena: std.heap.ArenaAllocator,
    layout: *const GroupLayout,
    /// This worker's groups. Past `local_max` of them they are folded into
    /// `shards` and the table starts over, so it stays small enough to be in
    /// cache and each group is built once however many workers see it.
    groups: group_table.Table,
    shards: *group_table.Shards,
    distinct: []?DistinctValues,
    /// Where in the hash order this worker starts folding (Shards.absorb).
    fold_from: f32 = 0,
    folded: bool = false,
    local_max: usize = local_groups_max,
    key_ends: std.ArrayListUnmanaged(u32) = .empty,
    /// Recent groups, so a query with few of them skips the hash table on
    /// most rows (see gbProcessRecordCore).
    group_cache: [group_cache_slots]GroupCacheSlot = [_]GroupCacheSlot{.{}} ** group_cache_slots,
    err: ?anyerror = null,
    /// Where the chunk's last record really ended (see csv.ChunkPlan.accept).
    stop: usize = 0,
    /// It met input csvql refuses (see csv.ChunkPlan.acceptWorkers). Aligned
    /// so that no two workers, side by side in an array, write to one cache
    /// line: a GROUP BY on 4 threads took twice as long when they did.
    suspect: bool align(std.atomic.cache_line) = false,
};

/// WHERE filter + GROUP BY accumulation for a single parsed line.
/// Returns early without error if the row is filtered by WHERE.
fn gbProcessRecord(
    ctx: *GbWorkerCtx,
    aa: Allocator,
    splitter: *simd.FieldSplitter,
    key_buf: *std.ArrayListUnmanaged(u8),
    line: []const u8,
    unescape_arena: *std.heap.ArenaAllocator,
) !void {
    const record = try splitter.split(line, ctx.delimiter);
    // Unescape any quoted field containing an escaped "" quote pair (issue
    // #89). Reset every row — `aa` lives for the whole chunk, this doesn't.
    _ = unescape_arena.reset(.retain_capacity);
    simd.unescapeSplitFields(unescape_arena.allocator(), line, record);
    try gbProcessRecordCore(ctx, aa, key_buf, record);
}

/// Make room in `dst` for every key of `src` before copying them over.
///
/// Iterating a hash map yields its keys in slot order, which is their order in
/// any map with the same hash. Copied into a map that grows as it fills, they
/// all land in the same stretch of slots and each insert walks to its end:
/// 350,000 keys took 2.6 s, against 14 ms with the room made first.
fn reserveForMerge(dst: anytype, src: anytype) !void {
    try dst.ensureUnusedCapacity(src.count());
}

/// One worker's values of a COUNT(DISTINCT), each after the key of the group
/// it is in if there is a GROUP BY. An empty value is NULL and not counted.
///
/// A worker keeps few of them. When its table is full it puts them in one that
/// all workers share, and there each value is new to one worker, which adds 1
/// to its count. So a value is kept once however many workers see it, and the
/// counts of the workers add up like those of a COUNT(*).
const DistinctValues = struct {
    table: group_table.Table,
    /// Null if there is one worker: what is new to its table is new.
    shared: ?*group_table.Shards,
    from: f32,
    key: std.ArrayListUnmanaged(u8) = .empty,
    ends: std.ArrayListUnmanaged(u32) = .empty,

    /// Time to `share`.
    fn full(self: *const DistinctValues) bool {
        return self.table.count >= local_groups_max and self.shared != null;
    }

    /// Share what the worker has, if there are others, and start over. For
    /// `added` see Shards.absorbKeys.
    fn share(self: *DistinctValues, ctx: anytype, comptime added: fn (@TypeOf(ctx), []const group_table.Row) anyerror!void) !void {
        const shared = self.shared orelse return;
        try shared.absorbKeys(&self.table, self.from, ctx, added);
        self.table.clear();
    }

    /// Add a value, in no group. Returns how many new ones there are to count.
    fn addValue(self: *DistinctValues, value: []const u8) !i64 {
        if (value.len == 0) return 0;
        const new = if (self.full()) try self.shareValues() else 0;
        return new + try self.put(value, &.{});
    }

    fn shareValues(self: *DistinctValues) !i64 {
        const Counter = struct {
            fn added(n: *i64, rows: []const group_table.Row) anyerror!void {
                n.* += @intCast(rows.len);
            }
        };
        var n: i64 = 0;
        try self.share(&n, Counter.added);
        return n;
    }

    /// Add a value of `group`, a row of a table laid out as `groups`. Returns
    /// 1 if it is to be counted now.
    fn addInGroup(self: *DistinctValues, groups: group_table.Layout, group: group_table.Row, value: []const u8) !i64 {
        if (value.len == 0) return 0;
        const gpa = self.table.gpa;
        const of = group_table.keyOf(group);
        self.key.clearRetainingCapacity();
        try self.key.ensureTotalCapacity(gpa, of.len + 1 + value.len);
        self.key.appendSliceAssumeCapacity(of);
        self.key.appendAssumeCapacity(0);
        self.key.appendSliceAssumeCapacity(value);
        self.ends.clearRetainingCapacity();
        try self.ends.appendSlice(gpa, groups.ends(group));
        try self.ends.append(gpa, @intCast(of.len));
        return self.put(self.key.items, self.ends.items);
    }

    fn put(self: *DistinctValues, key: []const u8, ends: []const u32) !i64 {
        const f = try self.table.getOrPut(group_table.tagOf(key), key, ends);
        return @intFromBool(f.is_new and self.shared == null);
    }
};

/// The DistinctValues of a query's workers and what they share.
const SharedDistinct = struct {
    gpa: Allocator,
    /// One for each aggregate; null if it is no COUNT(DISTINCT).
    shards: []?group_table.Shards,
    /// Those of worker 0, then those of worker 1, and so on.
    values: []?DistinctValues,

    fn init(gpa: Allocator, specs: []const AggSpec, group_cols: usize, workers: usize) !SharedDistinct {
        const pages = std.heap.page_allocator;
        const layout = group_table.Layout{ .initial = "", .key_cols = group_cols + 1, .flat = true };
        const wanted = for (specs) |s| {
            if (s.func_type == .count_distinct) break true;
        } else false;
        const n = if (wanted) specs.len else 0;
        const shards = try gpa.alloc(?group_table.Shards, if (workers > 1) n else 0);
        @memset(shards, null);
        var self = SharedDistinct{ .gpa = gpa, .shards = shards, .values = &.{} };
        errdefer self.deinit();
        for (shards, specs[0..shards.len]) |*s, spec| {
            if (spec.func_type == .count_distinct) s.* = try .init(gpa, pages, layout, workers);
        }
        self.values = try gpa.alloc(?DistinctValues, n * workers);
        for (self.values, 0..) |*v, k| v.* = if (specs[k % n].func_type != .count_distinct) null else .{
            .table = .init(gpa, pages, layout),
            .shared = if (workers > 1) &shards[k % n].? else null,
            .from = @as(f32, @floatFromInt(k / n)) / @as(f32, @floatFromInt(workers)),
        };
        return self;
    }

    fn deinit(self: *SharedDistinct) void {
        for (self.values) |*v| if (v.*) |*values| {
            values.table.deinit();
            values.key.deinit(self.gpa);
            values.ends.deinit(self.gpa);
        };
        self.gpa.free(self.values);
        for (self.shards) |*s| if (s.*) |*shards| shards.deinit();
        self.gpa.free(self.shards);
    }

    /// Worker `i`'s values, by aggregate. Empty if there is nothing to count.
    fn worker(self: *const SharedDistinct, i: usize) []?DistinctValues {
        const n = if (self.shards.len > 0) self.shards.len else self.values.len;
        return self.values[@min(i * n, self.values.len)..@min((i + 1) * n, self.values.len)];
    }
};

/// Most groups a worker's own table holds before they are folded into the
/// shared ones: about what stays in a core's L2 cache.
const local_groups_max: usize = 16 * 1024;

/// The same for GROUP_CONCAT, which lists values in file order as long as no
/// worker folds before the end.
const local_groups_max_ordered: usize = 50_000;

/// What a group keeps for one aggregate, by the kind of aggregate. These are
/// packed into group_table rows, so a query pays only for what it asks:
/// COUNT(*) keeps 8 bytes a group and SUM 16.
const GroupState = struct {
    /// COUNT(*): rows. COUNT(col): values that are not empty. COUNT(DISTINCT):
    /// see DistinctValues.
    const Count = extern struct { n: i64 align(4) = 0 };

    /// SUM. No count: `sum` holds `none`, which no addition gives, until the
    /// first value, and SUM over no values is NULL (#104).
    const Sum = extern struct {
        sum: f64 align(4) = @bitCast(none),
        comp: f64 align(4) = 0,

        const none: u64 = 0x7ff8_0000_c57a_11e5; // a NaN with a payload

        fn empty(self: *align(4) const Sum) bool {
            return @as(u64, @bitCast(self.sum)) == none;
        }

        fn add(self: *align(4) Sum, v: f64) void {
            if (self.empty()) self.sum = 0;
            compAdd(&self.sum, &self.comp, v);
        }

        fn merge(self: *align(4) Sum, o: *align(4) const Sum) void {
            if (o.empty()) return;
            self.add(o.sum);
            self.comp += o.comp;
        }
    };

    const Avg = extern struct {
        sum: f64 align(4) = 0,
        comp: f64 align(4) = 0,
        n: i64 align(4) = 0,
    };

    /// VARIANCE and STDDEV: Welford's running mean and squared deviations.
    const Moments = extern struct {
        mean: f64 align(4) = 0,
        m2: f64 align(4) = 0,
        n: i64 align(4) = 0,
    };

    const Min = extern struct { v: f64 align(4) = std.math.inf(f64) };
    const Max = extern struct { v: f64 align(4) = -std.math.inf(f64) };

    /// States of no fixed size: a pointer into the arena of the group's table.
    fn Ref(comptime T: type) type {
        return extern struct {
            p: ?*T align(4) = null,

            fn get(self: *align(4) @This(), a: Allocator, init: T) !*T {
                return self.p orelse {
                    const p = try a.create(T);
                    p.* = init;
                    self.p = p;
                    return p;
                };
            }

            fn value(self: *align(4) const @This()) ?T {
                return if (self.p) |p| p.* else null;
            }
        };
    }
    const Values = Ref(Chain(f64)); // MEDIAN, QUANTILE
    const Tally = Ref(std.StringHashMap(u64)); // MODE
    const Joined = Ref(Chain(u8)); // GROUP_CONCAT: the result so far
    const Text = Ref(?std.ArrayListUnmanaged(u8)); // MIN and MAX of a text column
};

/// Where each aggregate's state is in a group's row.
const GroupLayout = struct {
    table: group_table.Layout,
    off: []const usize,

    fn init(a: Allocator, specs: []const AggSpec, key_cols: usize) !GroupLayout {
        var bytes: std.ArrayList(u8) = .empty;
        const off = try a.alloc(usize, specs.len);
        var flat = true;
        for (specs, off) |spec, *o| {
            o.* = bytes.items.len;
            switch (spec.func_type) {
                .count, .count_distinct => try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Count{})),
                .sum => try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Sum{})),
                .avg => try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Avg{})),
                .variance, .stddev, .variance_samp, .stddev_samp => try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Moments{})),
                .min => try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Min{})),
                .max => try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Max{})),
                .median, .quantile, .mode, .group_concat, .min_text, .max_text => {
                    flat = false;
                    try bytes.appendSlice(a, std.mem.asBytes(&GroupState.Values{}));
                },
            }
        }
        return .{ .table = .{ .initial = bytes.items, .key_cols = key_cols, .flat = flat }, .off = off };
    }

    inline fn at(self: *const GroupLayout, comptime T: type, row: group_table.Row, i: usize) *align(4) T {
        return self.table.state(T, row, self.off[i]);
    }
};

/// Add a record to the one row of a scalar aggregate. `a` keeps the values.
inline fn scalarAdd(
    accum: *CompactAccum,
    a: Allocator,
    specs: []const AggSpec,
    distinct: []?DistinctValues,
    opts: options_mod.Options,
    record: []const []const u8,
) !void {
    accum.count += 1; // COUNT(*)
    for (specs, 0..) |*spec, i| {
        const field: []const u8 = if (spec.col_idx) |c| (if (c < record.len) record[c] else "") else "";
        switch (spec.func_type) {
            .min_text => if (spec.col_idx) |c| if (c < record.len) try textKeep(a, &accum.text_mins[i], field, .lt),
            .max_text => if (spec.col_idx) |c| if (c < record.len) try textKeep(a, &accum.text_maxs[i], field, .gt),
            .count => {
                const counts = if (spec.case_when) |*cw| !cw.branch(record).isNull(record) else field.len > 0;
                if (counts) accum.sum_counts[i] += 1;
            },
            .count_distinct => if (spec.col_idx) |c| if (c < record.len) {
                accum.sum_counts[i] += try distinct[i].?.addValue(field);
            },
            .median, .quantile => if (spec.col_idx != null) if (parseNumericFast(field)) |val| {
                try accum.value_lists[i].append(a, val);
            } else |_| {},
            .mode => if (field.len > 0) {
                if (accum.mode_counts[i] == null) accum.mode_counts[i] = std.StringHashMap(u64).init(a);
                const gop = try accum.mode_counts[i].?.getOrPut(field);
                if (!gop.found_existing) {
                    gop.key_ptr.* = try a.dupe(u8, field);
                    gop.value_ptr.* = 0;
                }
                gop.value_ptr.* += 1;
            },
            .group_concat => try concatAdd(a, &accum.concat_lists[i], field, spec.sep),
            .sum, .avg, .variance, .stddev, .variance_samp, .stddev_samp => if (aggNumber(spec, record)) |val| {
                accum.sum_counts[i] += 1;
                if (needsVariance(spec.func_type))
                    welfordAdd(accum.means, accum.sum_sqs, accum.sum_counts[i], i, val)
                else
                    sumAdd(accum.sums, accum.sum_comps, i, val);
            },
            .min, .max => {
                const number = aggNumber(spec, record);
                if (number) |val| if (spec.func_type == .min) numMin(&accum.mins[i], val) else numMax(&accum.maxs[i], val);
                if (spec.col_idx) |c| if (c < record.len) {
                    const late = if (number != null)
                        text_columns.lateParsed(opts, opts.text_scope, c, field)
                    else
                        text_columns.lateText(opts, opts.text_scope, c, field);
                    if (late) return error.LateTextColumn;
                };
            },
        }
    }
}

/// The number a numeric aggregate takes from a record, null if it has none.
inline fn aggNumber(spec: *const AggSpec, record: []const []const u8) ?f64 {
    if (spec.case_when) |*cw| return cw.branch(record).resolve(record);
    if (spec.col_idx) |c| return if (c < record.len) parseNumericFast(record[c]) catch null else null;
    if (spec.arith) |ex| return ex.eval(record);
    return null;
}

/// Add a record to its group. `a` is the arena of the group's table.
fn gbApplyAggs(ctx: *GbWorkerCtx, a: Allocator, row: group_table.Row, record: []const []const u8) !void {
    const L = ctx.layout;
    for (ctx.agg_specs, 0..) |*spec, i| {
        const field: []const u8 = if (spec.col_idx) |c| (if (c < record.len) record[c] else "") else "";
        switch (spec.func_type) {
            .count => if (if (spec.case_when) |*cw| !cw.branch(record).isNull(record) else spec.col_idx == null or field.len > 0) {
                L.at(GroupState.Count, row, i).n += 1;
            },
            .sum => if (aggNumber(spec, record)) |v| L.at(GroupState.Sum, row, i).add(v),
            .avg => if (aggNumber(spec, record)) |v| {
                const st = L.at(GroupState.Avg, row, i);
                compAdd(&st.sum, &st.comp, v);
                st.n += 1;
            },
            .variance, .stddev, .variance_samp, .stddev_samp => if (aggNumber(spec, record)) |v| {
                const st = L.at(GroupState.Moments, row, i);
                st.n += 1;
                welfordStep(&st.mean, &st.m2, st.n, v);
            },
            .min, .max => {
                const v = aggNumber(spec, record);
                if (spec.col_idx) |c| if (c < record.len) {
                    const late = if (v != null)
                        text_columns.lateParsed(ctx.text_opts, ctx.text_opts.text_scope, c, field)
                    else
                        text_columns.lateText(ctx.text_opts, ctx.text_opts.text_scope, c, field);
                    if (late) return error.LateTextColumn;
                };
                const val = v orelse continue;
                if (spec.func_type == .min) {
                    const st = L.at(GroupState.Min, row, i);
                    var m = st.v;
                    numMin(&m, val);
                    st.v = m;
                } else {
                    const st = L.at(GroupState.Max, row, i);
                    var m = st.v;
                    numMax(&m, val);
                    st.v = m;
                }
            },
            .min_text => try textKeep(a, try L.at(GroupState.Text, row, i).get(a, null), field, .lt),
            .max_text => try textKeep(a, try L.at(GroupState.Text, row, i).get(a, null), field, .gt),
            .count_distinct => L.at(GroupState.Count, row, i).n += try ctx.distinct[i].?.addInGroup(L.table, row, field),
            .median, .quantile => if (aggNumber(spec, record)) |v| {
                try (try L.at(GroupState.Values, row, i).get(a, .{})).append(a, v);
            },
            .mode => if (field.len > 0) {
                const tally = try L.at(GroupState.Tally, row, i).get(a, .init(a));
                const gop = try tally.getOrPut(field);
                if (!gop.found_existing) {
                    gop.key_ptr.* = try a.dupe(u8, field);
                    gop.value_ptr.* = 0;
                }
                gop.value_ptr.* += 1;
            },
            .group_concat => if (field.len > 0) {
                try concatAdd(a, try L.at(GroupState.Joined, row, i).get(a, .{}), field, spec.sep);
            },
        }
    }
}

const GroupFold = struct {
    layout: *const GroupLayout,
    specs: []const AggSpec,

    /// Add group `src` of another table to `dst`, a group of `t`. Nothing of
    /// `src` is kept: its strings are copied.
    fn fold(self: GroupFold, t: *group_table.Table, dst: group_table.Row, src: group_table.Row) anyerror!void {
        const L = self.layout;
        const a = t.arena.allocator();
        for (self.specs, 0..) |spec, i| switch (spec.func_type) {
            .count, .count_distinct => L.at(GroupState.Count, dst, i).n += L.at(GroupState.Count, src, i).n,
            .sum => L.at(GroupState.Sum, dst, i).merge(L.at(GroupState.Sum, src, i)),
            .avg => {
                const d = L.at(GroupState.Avg, dst, i);
                const s = L.at(GroupState.Avg, src, i);
                compAdd(&d.sum, &d.comp, s.sum);
                d.comp += s.comp;
                d.n += s.n;
            },
            .variance, .stddev, .variance_samp, .stddev_samp => {
                const d = L.at(GroupState.Moments, dst, i);
                const s = L.at(GroupState.Moments, src, i);
                var mean = d.mean;
                var m2 = d.m2;
                welfordMerge(&mean, &m2, d.n, s.mean, s.m2, s.n);
                d.* = .{ .mean = mean, .m2 = m2, .n = d.n + s.n };
            },
            .min => {
                var m = L.at(GroupState.Min, dst, i).v;
                numMin(&m, L.at(GroupState.Min, src, i).v);
                L.at(GroupState.Min, dst, i).v = m;
            },
            .max => {
                var m = L.at(GroupState.Max, dst, i).v;
                numMax(&m, L.at(GroupState.Max, src, i).v);
                L.at(GroupState.Max, dst, i).v = m;
            },
            .min_text, .max_text => if (L.at(GroupState.Text, src, i).p) |p| if (p.*) |s| {
                const slot = try L.at(GroupState.Text, dst, i).get(a, null);
                if (spec.func_type == .min_text) try textKeep(a, slot, s.items, .lt) else try textKeep(a, slot, s.items, .gt);
            },
            .median, .quantile => if (L.at(GroupState.Values, src, i).p) |s| {
                try (try L.at(GroupState.Values, dst, i).get(a, .{})).appendChain(a, s);
            },
            .mode => if (L.at(GroupState.Tally, src, i).p) |s| {
                var tally: ?std.StringHashMap(u64) = (try L.at(GroupState.Tally, dst, i).get(a, .init(a))).*;
                try mergeModeCounts(a, &tally, s.*);
                L.at(GroupState.Tally, dst, i).p.?.* = tally.?;
            },
            .group_concat => if (L.at(GroupState.Joined, src, i).p) |s| {
                try concatMerge(a, try L.at(GroupState.Joined, dst, i).get(a, .{}), s, spec.sep);
            },
        };
    }
};

const group_cache_slots = 32;

const GroupCacheSlot = struct { row: ?group_table.Row = null };

/// Slot for a key: its length and its first and last bytes, which is cheap
/// and spreads the few distinct values of a low-cardinality column.
inline fn groupCacheSlot(key: []const u8) usize {
    if (key.len == 0) return 0;
    const h = key.len *% 0x9E37 ^ (@as(usize, key[0]) << 5) ^ (@as(usize, key[key.len - 1]) *% 0x2F);
    return h % group_cache_slots;
}

/// The value of one GROUP BY key for a record; a function's may come from `a`.
inline fn groupKeyValue(spec: GroupSpec, record: []const []const u8, a: Allocator) []const u8 {
    return switch (spec) {
        .column => |c| if (c < record.len) record[c] else "",
        .function => |f| scalar.eval(f.spec, record, a),
    };
}

/// Same as gbProcessRecord but takes an already-split, already-unescaped
/// record — used by the fused single-pass scan path, which builds `record`
/// directly from comma positions found during record-end detection instead
/// of re-scanning the line for quotes and delimiters.
fn gbProcessRecordCore(
    ctx: *GbWorkerCtx,
    aa: Allocator,
    key_buf: *std.ArrayListUnmanaged(u8),
    record: []const []const u8,
) !void {
    // WHERE filter
    if (ctx.where_expr) |*expr| {
        if (expr.* == .comparison) {
            const comp = &expr.comparison;
            const cidx = ctx.where_col_idx orelse return;
            if (cidx >= record.len) return;
            const fv = record[cidx];
            if (comp.numeric_value) |threshold| {
                const val = parseNumericFast(fv) catch {
                    if (ctx.strict) return error.StrictModeNonNumericValue;
                    return;
                };
                const matches = switch (comp.operator) {
                    .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
                    .like => parser.matchLike(fv, comp.value),
                    .ilike => parser.matchILike(fv, comp.value),
                    .between, .is_null, .is_not_null => parser.compareValues(comp.*, fv),
                };
                if (!matches) return;
            } else {
                if (!parser.compareValues(comp.*, fv)) return;
            }
        } else {
            if (!parser.evaluateDirect(expr.*, record, ctx.lower_header)) return;
        }
    }

    // The key: the values with a NUL between each two. A single plain column
    // is the key as it stands, with no copy.
    const specs = ctx.group_specs;
    if (ctx.functions) _ = ctx.scratch.reset(.retain_capacity);
    var key: []const u8 = undefined;
    ctx.key_ends.clearRetainingCapacity();
    if (specs.len == 1 and specs[0] == .column) {
        const c = specs[0].column;
        key = if (c < record.len) record[c] else "";
    } else {
        key_buf.clearRetainingCapacity();
        for (specs, 0..) |spec, i| {
            if (i > 0) {
                try ctx.key_ends.append(aa, @intCast(key_buf.items.len));
                try key_buf.append(aa, 0);
            }
            try key_buf.appendSlice(aa, groupKeyValue(spec, record, ctx.scratch.allocator()));
        }
        key = key_buf.items;
    }

    // Before the group's row is looked up: sharing values can start the table
    // over.
    for (ctx.distinct, 0..) |*d, i| if (d.*) |*values| if (values.full()) try gbShareDistinct(ctx, values, i);
    const row = try gbGroup(ctx, key, ctx.key_ends.items);
    try gbApplyAggs(ctx, ctx.groups.arena.allocator(), row, record);
}

/// The row of a group in the worker's own table.
inline fn gbGroup(ctx: *GbWorkerCtx, key: []const u8, ends: []const u32) !group_table.Row {
    const slot = &ctx.group_cache[groupCacheSlot(key)];
    if (slot.row) |row| if (std.mem.eql(u8, group_table.keyOf(row), key)) return row;

    if (ctx.groups.count >= ctx.local_max) {
        try ctx.shards.absorb(&ctx.groups, ctx.fold_from, GroupFold{ .layout = ctx.layout, .specs = ctx.agg_specs }, GroupFold.fold);
        ctx.groups.clear();
        ctx.folded = true;
        ctx.group_cache = [_]GroupCacheSlot{.{}} ** group_cache_slots;
    }
    const row = (try ctx.groups.getOrPut(group_table.tagOf(key), key, ends)).row;
    slot.row = row;
    return row;
}

/// Share the worker's values of aggregate `i`, a COUNT(DISTINCT), and add
/// those no worker had seen to their groups' counts.
fn gbShareDistinct(ctx: *GbWorkerCtx, values: *DistinctValues, i: usize) !void {
    const To = struct {
        ctx: *GbWorkerCtx,
        layout: group_table.Layout,
        i: usize,

        fn added(self: @This(), rows: []const group_table.Row) anyerror!void {
            for (rows) |r| {
                const ends = self.layout.ends(r);
                const last = ends.len - 1; // the group's key ends there
                const row = try gbGroup(self.ctx, group_table.keyOf(r)[0..ends[last]], ends[0..last]);
                self.ctx.layout.at(GroupState.Count, row, self.i).n += 1;
            }
        }
    };
    try values.share(To{ .ctx = ctx, .layout = values.table.layout, .i = i }, To.added);
}

fn gbWorkerThread(ctx: *GbWorkerCtx) void {
    gbWorkerScan(ctx) catch |e| {
        ctx.err = e;
        return;
    };
    for (ctx.distinct, 0..) |*d, i| if (d.*) |*values| gbShareDistinct(ctx, values, i) catch |e| {
        ctx.err = e;
        return;
    };
}

fn gbWorkerScan(ctx: *GbWorkerCtx) !void {
    const aa = ctx.arena.allocator();

    // Each worker opens the file independently and reads via pread.
    // This avoids mmap page-fault serialization on macOS for large files:
    // concurrent pread calls are served by separate kernel I/O paths, letting
    // all 12 cores read in parallel rather than queuing behind a single
    // page-fault handler.
    const file = ctx.preopened orelse try std.fs.cwd().openFile(ctx.file_path, .{});
    defer if (ctx.preopened == null) file.close();

    const IO_BUF: usize = 2 * 1024 * 1024;
    const io_buf = try aa.alloc(u8, IO_BUF);
    var seam_buf = std.ArrayListUnmanaged(u8){};
    var combined_buf = std.ArrayListUnmanaged(u8){};

    var field_stk: [256][]const u8 = undefined;
    var splitter = simd.FieldSplitter.init(ctx.arena.child_allocator);
    defer splitter.deinit();
    var key_buf = std.ArrayListUnmanaged(u8){};

    // Scratch arena for the rare field containing an escaped "" quote pair
    // (issue #89). Reset every row inside gbProcessRecord; `aa` lives for
    // the whole chunk and would leak if used for this instead.
    var unescape_arena = std.heap.ArenaAllocator.init(ctx.arena.child_allocator);
    defer unescape_arena.deinit();

    var file_pos: usize = ctx.chunk_start;
    var release = file_map.Releaser.init(ctx.mapped orelse &.{}, ctx.chunk_start);
    while (file_pos < ctx.chunk_end) {
        var work: []const u8 = undefined;
        if (ctx.mapped) |m| {
            // The whole chunk at once, in place; only a record cut off at
            // the chunk end goes to the seam buffer below.
            work = m[file_pos..ctx.chunk_end];
            file_pos = ctx.chunk_end;
        } else {
            const to_read = @min(IO_BUF, ctx.chunk_end - file_pos);
            const n = try file.pread(io_buf[0..to_read], @intCast(file_pos));
            if (n == 0) break;
            file_pos += n;
            work = io_buf[0..n];
        }

        // Same seam-continuation fix as #139 (engine.zig scalarAggWorkerScan):
        // build the combined seam+fresh buffer before searching for the
        // record end, not after, so findRecordEnd's clean-quote-state
        // assumption holds when a record's opening quote was in the
        // previous read.
        if (seam_buf.items.len > 0) {
            combined_buf.clearRetainingCapacity();
            try combined_buf.appendSlice(aa, seam_buf.items);
            try combined_buf.appendSlice(aa, work);
            seam_buf.clearRetainingCapacity();
            work = combined_buf.items;
        }

        var scan: usize = 0;
        while (scan < work.len) {
            release.at(work.ptr + scan);
            // Fused single-pass scan (same technique as scalarAggWorkerScan,
            // #139 follow-up): finds the record end, every delimiter
            // position, and whether a quote is present in one SIMD sweep,
            // replacing findRecordEnd's own scan followed by splitLine's
            // separate quote-check + delimiter scan over the same bytes.
            // Falls back to the original path whenever a quote is present.
            var comma_positions: [256]usize = undefined;
            const fused = simd.scanRecordFused(work, scan, ctx.delimiter, &comma_positions);

            if (fused.had_quote) {
                // The fused scan is quote-aware since the prefix-XOR change, so
                // its end is valid here and findRecordEnd would just re-walk the
                // record to reach the same answer.
                const nl = fused.end orelse {
                    try seam_buf.appendSlice(aa, work[scan..]);
                    break;
                };
                if (fused.suspect) ctx.suspect = true;
                var line: []const u8 = work[scan..nl];
                if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
                const row_start = scan;
                scan = nl + 1;
                // A blank line splits into one empty field: the row it is in
                // a one-column file (csv.blankLineIsRow); otherwise skip it.
                if (line.len == 0 and !csv.blankLineIsRow(ctx.lower_header.len)) continue;
                if (fused.comma_count == comma_positions.len) {
                    try gbProcessRecord(ctx, aa, &splitter, &key_buf, line, &unescape_arena);
                    continue;
                }
                // The scan's delimiters hold for quoted fields too: unwrap
                // them (fieldsFromPositions gives what splitter.split gives),
                // then unescape as gbProcessRecord does, instead of splitting
                // the record a second time.
                const record = simd.fieldsFromPositions(line, row_start, comma_positions[0..fused.comma_count], &field_stk);
                _ = unescape_arena.reset(.retain_capacity);
                simd.unescapeQuotedFields(unescape_arena.allocator(), line, record);
                try gbProcessRecordCore(ctx, aa, &key_buf, record);
                continue;
            }

            const abs_end = fused.end orelse {
                try seam_buf.appendSlice(aa, work[scan..]);
                break;
            };
            var content_end = abs_end;
            if (content_end > scan and work[content_end - 1] == '\r') content_end -= 1;
            const row_start = scan;
            scan = abs_end + 1;
            if (content_end <= row_start and !csv.blankLineIsRow(ctx.lower_header.len)) continue;

            // 256 positions filled means 257 or more fields: split the
            // (quote-free) row into the splitter's growable list instead.
            if (fused.comma_count == comma_positions.len) {
                try gbProcessRecordCore(ctx, aa, &key_buf, try splitter.splitWide(work[row_start..content_end], ctx.delimiter));
                continue;
            }

            var count: usize = 0;
            var s = row_start;
            for (comma_positions[0..fused.comma_count]) |p| {
                field_stk[count] = work[s..p];
                count += 1;
                s = p + 1;
            }
            field_stk[count] = work[s..content_end];
            count += 1;
            try gbProcessRecordCore(ctx, aa, &key_buf, field_stk[0..count]);
        }
    }
    // Flush any partial line remaining in the seam buffer
    ctx.stop = ctx.chunk_end - seam_buf.items.len;
    if (seam_buf.items.len > 0) {
        if (simd.scanRecordEnd(seam_buf.items, 0, ctx.delimiter).suspect) ctx.suspect = true;
        var line: []const u8 = seam_buf.items;
        if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
        if (line.len > 0 or csv.blankLineIsRow(ctx.lower_header.len)) try gbProcessRecord(ctx, aa, &splitter, &key_buf, line, &unescape_arena);
    }
}

/// Per-thread context for a parallel scalar aggregate chunk scan.
const ScalarAggWorkerCtx = struct {
    file_path: []const u8,
    // See GbWorkerCtx.preopened (#177).
    preopened: ?std.fs.File = null,
    /// See GbWorkerCtx.mapped.
    mapped: ?[]const u8 = null,
    chunk_start: usize,
    chunk_end: usize,
    lower_header: []const []const u8,
    agg_specs: []const AggSpec,
    where_col_idx: ?usize,
    where_expr: ?parser.Expression,
    n_aggs: usize,
    delimiter: u8,
    strict: bool,
    /// For text values past the type sample (see text_columns.lateText).
    text_opts: options_mod.Options = .{},
    arena: std.heap.ArenaAllocator,
    partial_accum: CompactAccum,
    distinct: []?DistinctValues,
    err: ?anyerror = null,
    /// Where the chunk's last record really ended (see csv.ChunkPlan.accept).
    stop: usize = 0,
    /// It met input csvql refuses (see csv.ChunkPlan.acceptWorkers). Aligned
    /// so that no two workers, side by side in an array, write to one cache
    /// line: a GROUP BY on 4 threads took twice as long when they did.
    suspect: bool align(std.atomic.cache_line) = false,
};

fn scalarAggWorkerThread(ctx: *ScalarAggWorkerCtx) void {
    scalarAggWorkerScan(ctx) catch |e| {
        ctx.err = e;
        return;
    };
    for (ctx.distinct, 0..) |*d, i| if (d.*) |*values| {
        ctx.partial_accum.sum_counts[i] += values.shareValues() catch |e| {
            ctx.err = e;
            return;
        };
    };
}

fn scalarAggWorkerScan(ctx: *ScalarAggWorkerCtx) !void {
    const aa = ctx.arena.allocator();
    const empty_keys = try aa.alloc([]const u8, 0);
    const opt_slots = try OptionalSlots.forSpecs(aa, ctx.agg_specs, ctx.n_aggs);
    ctx.partial_accum = try CompactAccum.init(aa, empty_keys, ctx.n_aggs, opt_slots);

    const file = ctx.preopened orelse try std.fs.cwd().openFile(ctx.file_path, .{});
    defer if (ctx.preopened == null) file.close();

    const IO_BUF: usize = 2 * 1024 * 1024;
    const io_buf = try aa.alloc(u8, IO_BUF);
    var seam_buf = std.ArrayListUnmanaged(u8){};
    var combined_buf = std.ArrayListUnmanaged(u8){};

    var field_stk: [256][]const u8 = undefined;
    var splitter = simd.FieldSplitter.init(ctx.arena.child_allocator);
    defer splitter.deinit();

    // Scratch arena for the rare field containing an escaped "" quote pair
    // (issue #89). Reset every row, unlike `aa` which lives for the whole
    // chunk — the common unescaped case allocates nothing here.
    var unescape_arena = std.heap.ArenaAllocator.init(ctx.arena.child_allocator);
    defer unescape_arena.deinit();

    var file_pos: usize = ctx.chunk_start;
    var release = file_map.Releaser.init(ctx.mapped orelse &.{}, ctx.chunk_start);
    while (file_pos < ctx.chunk_end) {
        var work: []const u8 = undefined;
        if (ctx.mapped) |m| {
            // The whole chunk at once, in place; only a record cut off at
            // the chunk end goes to the seam buffer below.
            work = m[file_pos..ctx.chunk_end];
            file_pos = ctx.chunk_end;
        } else {
            const to_read = @min(IO_BUF, ctx.chunk_end - file_pos);
            const n = try file.pread(io_buf[0..to_read], @intCast(file_pos));
            if (n == 0) break;
            file_pos += n;
            work = io_buf[0..n];
        }

        // If a record was left incomplete at the end of the previous read
        // (no closing newline found yet), its quote state (open or not)
        // carries over — findRecordEnd assumes `start` is a genuine record
        // start with clean quote state, so searching io_buf alone here
        // would let an embedded delimiter inside a still-open quoted field
        // (opened before this buffer) get misread as a real one. Search the
        // combined bytes from position 0 instead so that assumption holds.
        if (seam_buf.items.len > 0) {
            combined_buf.clearRetainingCapacity();
            try combined_buf.appendSlice(aa, seam_buf.items);
            try combined_buf.appendSlice(aa, work);
            seam_buf.clearRetainingCapacity();
            work = combined_buf.items;
        }

        var scan: usize = 0;
        while (scan < work.len) {
            release.at(work.ptr + scan);
            // Fused single-pass scan (#139 follow-up): finds the record end,
            // every comma position, and whether a quote is present all in
            // one SIMD sweep, replacing findRecordEnd's own newline+quote
            // scan followed by parseCSVFieldsStatic's separate comma scan
            // over the same bytes. Falls back to the original two-call path
            // whenever a quote is present — same conservative contract as
            // findRecordEnd's own fast path.
            var comma_positions: [256]usize = undefined;
            const fused = simd.scanRecordFused(work, scan, ctx.delimiter, &comma_positions);

            var record: [][]const u8 = undefined;
            var where_prechecked = false;

            if (fused.had_quote) {
                // The fused scan is quote-aware since the prefix-XOR change, so
                // its end is valid here and findRecordEnd would just re-walk the
                // record to reach the same answer.
                const nl = fused.end orelse {
                    try seam_buf.appendSlice(aa, work[scan..]);
                    break;
                };
                if (fused.suspect) ctx.suspect = true;
                var line: []const u8 = work[scan..nl];
                if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
                scan = nl + 1;
                // A blank line splits into one empty field: the row it is in
                // a one-column file (csv.blankLineIsRow); otherwise skip it.
                if (line.len == 0 and !csv.blankLineIsRow(ctx.lower_header.len)) continue;
                record = try splitter.split(line, ctx.delimiter);
            } else {
                const abs_end = fused.end orelse {
                    try seam_buf.appendSlice(aa, work[scan..]);
                    break;
                };
                var content_end = abs_end;
                if (content_end > scan and work[content_end - 1] == '\r') content_end -= 1;
                const row_start = scan;
                scan = abs_end + 1;
                if (content_end <= row_start and !csv.blankLineIsRow(ctx.lower_header.len)) continue;

                // 256 positions filled means 257 or more fields: the
                // positions stop there, so the row goes to the splitter's
                // growable list and skips the pre-check below.
                const wide = fused.comma_count == comma_positions.len;

                // Fast pre-check: for a plain "col OP literal" WHERE, pull
                // just the target column's value out of the comma positions
                // we already have and test it before building the full
                // field array — on a wide table with a selective filter,
                // most rows never need the other N-1 columns materialized
                // at all. Skipped for complex (AND/OR/NOT) expressions or
                // an unresolved WHERE column, which still need the full
                // record either way; that case is handled unchanged below.
                if (!wide) if (ctx.where_expr) |*expr| {
                    if (expr.* == .comparison) {
                        if (ctx.where_col_idx) |cidx| {
                            const total_fields = fused.comma_count + 1;
                            if (cidx >= total_fields) continue;
                            const fstart = if (cidx == 0) row_start else comma_positions[cidx - 1] + 1;
                            const fend = if (cidx == fused.comma_count) content_end else comma_positions[cidx];
                            const fv = work[fstart..fend];
                            const comp = &expr.comparison;
                            var matches = false;
                            if (comp.numeric_value) |threshold| {
                                const val = parseNumericFast(fv) catch {
                                    if (ctx.strict) return error.StrictModeNonNumericValue;
                                    continue;
                                };
                                matches = switch (comp.operator) {
                                    .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
                                    .like => parser.matchLike(fv, comp.value),
                                    .ilike => parser.matchILike(fv, comp.value),
                                    .between, .is_null, .is_not_null => parser.compareValues(comp.*, fv),
                                };
                            } else {
                                matches = parser.compareValues(comp.*, fv);
                            }
                            if (!matches) continue;
                            where_prechecked = true;
                        }
                    }
                };

                if (wide) {
                    record = try splitter.splitWide(work[row_start..content_end], ctx.delimiter);
                } else {
                    var count: usize = 0;
                    var s = row_start;
                    for (comma_positions[0..fused.comma_count]) |p| {
                        field_stk[count] = work[s..p];
                        count += 1;
                        s = p + 1;
                    }
                    field_stk[count] = work[s..content_end];
                    count += 1;
                    record = field_stk[0..count];
                }
            }
            // A "" escaped-quote pair can only exist inside a field that had
            // a quote in the source bytes — skip this scan entirely for the
            // fused no-quote path, where it's provably a no-op.
            if (fused.had_quote) {
                _ = unescape_arena.reset(.retain_capacity);
                simd.unescapeQuotedFields(unescape_arena.allocator(), work, record);
            }
            if (!where_prechecked) if (ctx.where_expr) |*expr| {
                if (expr.* == .comparison) {
                    const comp = &expr.comparison;
                    const cidx = ctx.where_col_idx orelse continue;
                    if (cidx >= record.len) continue;
                    const fv = record[cidx];
                    var matches = false;
                    if (comp.numeric_value) |threshold| {
                        const val = parseNumericFast(fv) catch {
                            if (ctx.strict) return error.StrictModeNonNumericValue;
                            continue;
                        };
                        matches = switch (comp.operator) {
                            .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
                            .like => parser.matchLike(fv, comp.value),
                            .ilike => parser.matchILike(fv, comp.value),
                            .between, .is_null, .is_not_null => parser.compareValues(comp.*, fv),
                        };
                    } else {
                        matches = parser.compareValues(comp.*, fv);
                    }
                    if (!matches) continue;
                } else {
                    if (!parser.evaluateDirect(expr.*, record, ctx.lower_header)) continue;
                }
            };
            try scalarAdd(&ctx.partial_accum, aa, ctx.agg_specs, ctx.distinct, ctx.text_opts, record);
        }
    }
    // Flush remaining seam bytes (last line without trailing newline).
    ctx.stop = ctx.chunk_end - seam_buf.items.len;
    if (seam_buf.items.len > 0) {
        if (simd.scanRecordEnd(seam_buf.items, 0, ctx.delimiter).suspect) ctx.suspect = true;
        var line: []const u8 = seam_buf.items;
        if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
        if (line.len > 0 or csv.blankLineIsRow(ctx.lower_header.len)) row: {
            const record = try splitter.split(line, ctx.delimiter);
            _ = unescape_arena.reset(.retain_capacity);
            simd.unescapeSplitFields(unescape_arena.allocator(), line, record);
            if (ctx.where_expr) |*expr| {
                if (expr.* == .comparison) {
                    const comp = &expr.comparison;
                    const cidx = ctx.where_col_idx orelse break :row;
                    if (cidx >= record.len) break :row;
                    const fv = record[cidx];
                    if (comp.numeric_value) |threshold| {
                        const val = parseNumericFast(fv) catch {
                            if (ctx.strict) return error.StrictModeNonNumericValue;
                            break :row;
                        };
                        const matches = switch (comp.operator) {
                            .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
                            .like => parser.matchLike(fv, comp.value),
                            .ilike => parser.matchILike(fv, comp.value),
                            .between, .is_null, .is_not_null => parser.compareValues(comp.*, fv),
                        };
                        if (!matches) break :row;
                    } else {
                        if (!parser.compareValues(comp.*, fv)) break :row;
                    }
                } else {
                    if (!parser.evaluateDirect(expr.*, record, ctx.lower_header)) break :row;
                }
            }
            try scalarAdd(&ctx.partial_accum, aa, ctx.agg_specs, ctx.distinct, ctx.text_opts, record);
        }
    }
}

/// How a GROUP BY's groups become output rows. Shared by the output threads.
const GroupOutput = struct {
    layout: *const GroupLayout,
    group_specs: []const GroupSpec,
    agg_specs: []const AggSpec,
    kinds: []const ColKind,
    header: []const []const u8,
    query: parser.Query,
    having_extra: []const HavingExtraAgg,
    delimiter: u8,
    order: ?GroupOrder = null,
};

/// An aggregate that only HAVING asks for: its place in the AggSpec list and
/// the text HAVING calls it by.
const HavingExtraAgg = struct { idx: usize, text: []const u8 };

/// ORDER BY over a GROUP BY's output.
const GroupOrder = struct {
    keys: []const ResolvedOrderKey,
    /// Per output column, where row_sort finds its value.
    slots: []const row_sort.Slot,
    /// Key columns the sample typed as numbers. A text value past the sample
    /// changes how they sort, so every group's value is looked at.
    late: []const struct { key: usize, col: usize } = &.{},
    opts: options_mod.Options = .{},

    /// The column of a key that is the whole key of the group.
    const whole_key = std.math.maxInt(usize);

    /// `order` (none: every group is alike), with groups that tie on it in the
    /// order of their keys, which is the output's order without ORDER BY.
    fn tied(a: Allocator, order: ?GroupOrder, n_out: usize) !GroupOrder {
        const last = ResolvedOrderKey{ .col_idx = whole_key, .order = .asc, .nulls_first = true, .text = true };
        if (order) |o| {
            var t = o;
            t.keys = try std.mem.concat(a, ResolvedOrderKey, &.{ o.keys, &.{last} });
            return t;
        }
        const slots = try a.alloc(row_sort.Slot, n_out);
        @memset(slots, .rest);
        return .{ .keys = try a.dupe(ResolvedOrderKey, &.{last}), .slots = slots };
    }

    fn checkLate(self: *const GroupOrder, layout: group_table.Layout, group: group_table.Row) !void {
        for (self.late) |l| {
            if (text_columns.lateText(self.opts, self.opts.text_scope, l.col, layout.keyCol(group, l.key))) return error.LateTextColumn;
        }
    }
};

/// ORDER BY's order of the groups, for group_table.Parts: `n` codes of the
/// first keys, the last key being the groups' own (GroupOrder.tied).
fn GroupSort(comptime n: usize) type {
    return struct {
        maker: GroupRowMaker,
        /// The first keys, with the codes of the text ones.
        keys: [n]row_sort.Key = undefined,
        err: ?anyerror = null,

        const Self = @This();

        pub const codes = n;

        pub fn fit(orders: []Self, a: Allocator, rows: []const group_table.Row) !void {
            const maker = &orders[0].maker;
            for (maker.out.order.?.keys[0..n], 0..) |key, i| {
                var k = key;
                if (k.text) {
                    const values = try a.alloc([]const u8, rows.len);
                    for (rows, values) |row, *v| {
                        maker.nextRow();
                        v.* = try a.dupe(u8, try maker.value(row, k.col_idx));
                    }
                    const code = try a.create(TextCode);
                    code.* = try TextCode.fit(a, values);
                    k.code = code;
                }
                for (orders) |*o| o.keys[i] = k;
            }
        }

        pub fn check(self: *Self, row: group_table.Row) !void {
            return self.maker.out.order.?.checkLate(self.maker.out.layout.table, row);
        }

        pub fn codesOf(self: *Self, row: group_table.Row) ![n]u64 {
            var c: [n]u64 = undefined;
            var values = row_sort.Row.Codes{};
            self.maker.nextRow();
            for (&self.keys, &c) |k, *x| {
                x.* = if (self.maker.number(row, k.col_idx)) |v|
                    values.nextNumber(k, v)
                else
                    values.next(k, try self.maker.value(row, k.col_idx));
            }
            return c;
        }

        pub fn lessThan(self: *Self, a: group_table.Row, b: group_table.Row) bool {
            self.maker.nextRow();
            for (self.maker.out.order.?.keys) |k| {
                const av = self.maker.value(a, k.col_idx) catch |e| return self.failed(e);
                const bv = self.maker.value(b, k.col_idx) catch |e| return self.failed(e);
                const o = row_sort.Row.valueOrder(k, av, bv);
                if (o != .eq) return o == .lt;
            }
            return false;
        }

        fn failed(self: *Self, e: anyerror) bool {
            self.err = e;
            return false;
        }
    };
}

/// One thread's buffers for turning groups into output rows.
const GroupRowMaker = struct {
    /// Aligned so that no two threads' makers, nor what holds them, share a
    /// cache line: each counts its rows.
    out: *const GroupOutput align(std.atomic.cache_line),
    scratch: std.heap.ArenaAllocator,
    made: usize = 0,
    /// Whether an aggregate puts a group's values together in `scratch`.
    lists: bool = false,
    arena: std.heap.ArenaAllocator,
    aggs: [][]const u8,
    row: [][]const u8,
    /// Names HAVING may use, and where each one's value comes from.
    having: std.StringHashMap([]const u8),
    having_from: std.ArrayListUnmanaged(HavingFrom) = .empty,
    having_expr: ?parser.Expression = null,

    const HavingFrom = struct {
        value: *[]const u8,
        from: union(enum) { col: usize, agg: usize, key: usize },
    };

    fn init(gpa: Allocator, out: *const GroupOutput) !GroupRowMaker {
        var self = GroupRowMaker{
            .out = out,
            .scratch = std.heap.ArenaAllocator.init(gpa),
            .arena = std.heap.ArenaAllocator.init(gpa),
            .aggs = &.{},
            .row = &.{},
            .having = undefined,
        };
        errdefer self.deinit();
        const a = self.arena.allocator();
        self.having = .init(a);
        self.lists = for (out.agg_specs) |s| switch (s.func_type) {
            .median, .quantile, .group_concat => break true,
            else => {},
        } else false;
        self.aggs = try a.alloc([]const u8, out.agg_specs.len);
        self.row = try a.alloc([]const u8, out.kinds.len);
        if (out.query.having_expr == null) return self;

        // An output name, the expression it stands for, the aggregates that
        // only HAVING names (#108) and the group keys, selected or not.
        try self.having.ensureTotalCapacity(@intCast(2 * out.header.len + out.having_extra.len + out.group_specs.len));
        for (out.header, 0..) |name, i| try self.addName(try std.ascii.allocLowerString(a, name), true, .{ .value = undefined, .from = .{ .col = i } });
        for (out.query.columns, 0..) |col, i| {
            if (i >= out.kinds.len) break;
            try self.addName(try std.ascii.allocLowerString(a, splitAlias(col).expr), false, .{ .value = undefined, .from = .{ .col = i } });
        }
        for (out.having_extra) |e| try self.addName(e.text, false, .{ .value = undefined, .from = .{ .agg = e.idx } });
        for (out.query.group_by, 0..) |name, g| try self.addName(try std.ascii.allocLowerString(a, name), false, .{ .value = undefined, .from = .{ .key = g } });
        // "HAVING spent > budget": two output columns.
        self.having_expr = try parser.bindColumns(a, out.query.having_expr.?, struct {
            names: *const std.StringHashMap([]const u8),

            pub fn index(cols: @This(), name: []const u8) ?usize {
                return if (cols.names.contains(name)) 0 else null; // read by name
            }

            // ponytail: compared by value: two text keys that look like
            // numbers compare as numbers.
            pub fn isText(_: @This(), _: usize) bool {
                return false;
            }
        }{ .names = &self.having });
        try parser.validateWhereExprColumnsMap(self.having_expr.?, self.having);
        return self;
    }

    fn deinit(self: *GroupRowMaker) void {
        self.scratch.deinit();
        self.arena.deinit();
    }

    /// `last`: a later column of the same name wins.
    fn addName(self: *GroupRowMaker, text: []const u8, last: bool, from: HavingFrom) !void {
        const gop = self.having.getOrPutAssumeCapacity(text);
        if (gop.found_existing and !last) return;
        gop.value_ptr.* = "";
        var f = from;
        f.value = gop.value_ptr;
        try self.having_from.append(self.arena.allocator(), f);
    }

    /// The value of ORDER BY key column `col` for a group. Valid until the
    /// next nextRow.
    fn value(self: *GroupRowMaker, group: group_table.Row, col: usize) ![]const u8 {
        const out = self.out;
        if (col == GroupOrder.whole_key) return group_table.keyOf(group);
        if (col >= out.kinds.len) return out.layout.table.keyCol(group, col - out.kinds.len);
        switch (out.kinds[col]) {
            .agg_arith => for (self.aggs, 0..) |_, i| try self.aggregate(group, i),
            .aggregate => |i| try self.aggregate(group, i),
            .agg_case => |ac| try self.aggregate(group, ac.agg_idx),
            else => {},
        }
        return self.column(group, &out.kinds[col]);
    }

    /// `value` where it is a number and need not be written out to tell:
    /// null if it is not, or NULL.
    fn number(self: *const GroupRowMaker, group: group_table.Row, col: usize) ?f64 {
        const out = self.out;
        if (col >= out.kinds.len or out.kinds[col] != .aggregate) return null;
        const i = out.kinds[col].aggregate;
        return aggValue(out.layout, &out.agg_specs[i], group, i);
    }

    inline fn aggregate(self: *GroupRowMaker, group: group_table.Row, i: usize) !void {
        self.aggs[i] = try aggText(self.scratch.allocator(), self.out.layout, &self.out.agg_specs[i], group, i);
    }

    /// An output column's value, from `aggs` where it reads aggregates.
    inline fn column(self: *GroupRowMaker, group: group_table.Row, kind: *const ColKind) ![]const u8 {
        const a = self.scratch.allocator();
        return switch (kind.*) {
            .regular => |c| self.columnValue(group, c),
            .group_key => |g| self.out.layout.table.keyCol(group, g),
            .aggregate => |i| self.aggs[i],
            .agg_arith => |aa| try formatAggArith(a, aa.expr.eval(self.aggs), aa.digits),
            .group_key_scalar => |*gks| evalScalarOnSingleValue(gks.spec, self.out.layout.table.keyCol(group, gks.gi), a),
            // CASE WHEN over an aggregate (#113): the spec reads slot 0.
            .agg_case => |*ac| scalar.eval(ac.spec, &.{self.aggs[ac.agg_idx]}, a),
        };
    }

    /// The value of the file's column `c`, a GROUP BY key.
    fn columnValue(self: *const GroupRowMaker, group: group_table.Row, c: usize) []const u8 {
        for (self.out.group_specs, 0..) |spec, g| {
            if (spec == .column and spec.column == c) return self.out.layout.table.keyCol(group, g);
        }
        return "";
    }

    /// Make room for a row's texts. Not for every row: a reset costs more
    /// than most rows take.
    inline fn nextRow(self: *GroupRowMaker) void {
        self.made +%= 1;
        const kept = 1024 * 1024;
        if (self.made % 64 == 0 or (self.lists and self.scratch.queryCapacity() > kept)) _ = self.scratch.reset(.{ .retain_with_limit = kept });
    }

    /// The output row of a group, valid until the next call; null when HAVING
    /// drops the group.
    fn make(self: *GroupRowMaker, group: group_table.Row) !?[]const []const u8 {
        self.nextRow();
        const out = self.out;
        for (0..self.aggs.len) |i| try self.aggregate(group, i);
        for (out.kinds, self.row) |*kind, *v| v.* = try self.column(group, kind);
        if (self.having_expr) |expr| {
            for (self.having_from.items) |f| f.value.* = switch (f.from) {
                .col => |c| self.row[c],
                .agg => |i| self.aggs[i],
                .key => |g| out.layout.table.keyCol(group, g),
            };
            if (!parser.evaluate(expr, self.having)) return null;
        }
        return self.row;
    }
};

/// The number aggText writes out, for the aggregates that take no work to
/// tell; null if there is none (NULL), or for the others.
fn aggValue(L: *const GroupLayout, spec: *const AggSpec, row: group_table.Row, i: usize) ?f64 {
    if (spec.round_digits != null) return null;
    switch (spec.func_type) {
        .count, .count_distinct => return @floatFromInt(L.at(GroupState.Count, row, i).n),
        .sum => {
            const st = L.at(GroupState.Sum, row, i);
            return if (st.empty()) null else compTotal(st.sum, st.comp);
        },
        .avg => {
            const st = L.at(GroupState.Avg, row, i);
            return if (st.n == 0) null else compTotal(st.sum, st.comp) / @as(f64, @floatFromInt(st.n));
        },
        else => return null,
    }
}

/// The text of an aggregate's result for a group.
fn aggText(a: Allocator, L: *const GroupLayout, spec: *const AggSpec, row: group_table.Row, i: usize) ![]const u8 {
    const digits = spec.round_digits;
    return switch (spec.func_type) {
        .count, .count_distinct => formatInt(a, L.at(GroupState.Count, row, i).n),
        .sum => blk: {
            const st = L.at(GroupState.Sum, row, i);
            break :blk if (st.empty()) "" else fmtAggrF64(a, compTotal(st.sum, st.comp), digits);
        },
        .avg => blk: {
            const st = L.at(GroupState.Avg, row, i);
            break :blk if (st.n == 0) "" else fmtAggrF64(a, compTotal(st.sum, st.comp) / @as(f64, @floatFromInt(st.n)), digits);
        },
        .min => blk: {
            const v = L.at(GroupState.Min, row, i).v;
            break :blk if (v == std.math.inf(f64)) "" else fmtAggrF64(a, v, digits);
        },
        .max => blk: {
            const v = L.at(GroupState.Max, row, i).v;
            break :blk if (v == -std.math.inf(f64)) "" else fmtAggrF64(a, v, digits);
        },
        .variance, .stddev, .variance_samp, .stddev_samp => |t| blk: {
            const st = L.at(GroupState.Moments, row, i);
            break :blk fmtVarStd(a, st.m2, st.n, t == .stddev or t == .stddev_samp, t == .variance_samp or t == .stddev_samp, digits);
        },
        .min_text, .max_text => if (L.at(GroupState.Text, row, i).value() orelse null) |t| t.items else "",

        .median => fmtMedian(a, if (L.at(GroupState.Values, row, i).p) |l| try l.together(a) else &.{}, digits),
        .quantile => fmtQuantile(a, if (L.at(GroupState.Values, row, i).p) |l| try l.together(a) else &.{}, spec.quantile, digits),
        .mode => fmtMode(a, L.at(GroupState.Tally, row, i).value()),
        .group_concat => if (L.at(GroupState.Joined, row, i).p) |l| try l.together(a) else "",
    };
}

/// Groups in one part of the output: enough that starting a part costs
/// nothing next to it, few enough that a thread's part stays a few MB.
const group_part_rows = 64 * 1024;

/// The rows are all over memory: ask for one a few places ahead.
inline fn prefetchGroup(out: *const GroupOutput, entries: anytype, i: usize) void {
    if (i + 8 >= entries.len) return;
    const row = entries[i + 8].row;
    @prefetch(row, .{});
    @prefetch(row - out.layout.table.initial.len, .{});
}

/// An output thread of a GROUP BY: sorts parts of the groups and writes their
/// rows. `Order`: group_table.ByKey or GroupSort.
fn GroupPartWorker(comptime Order: type) type {
    return struct {
        gpa: Allocator,
        maker: GroupRowMaker,
        order: *Order,
        parts: *const Parts,
        window: row_sort.Window,
        /// Used by one thread at a time, but for its format.
        writer: *csv.RecordWriter,
        scratch: std.ArrayListUnmanaged(Parts.Entry) = .empty,
        /// A part's rows as they are written, and, if `window` is not all of
        /// them, where each ends.
        buf: std.ArrayList(u8) = .empty,
        ends: std.ArrayListUnmanaged(usize) = .empty,
        /// For DISTINCT over the output, which one thread writes.
        seen: ?*DistinctRows = null,
        err: ?anyerror = null,

        const Self = @This();
        const Parts = group_table.Parts(Order);

        fn deinit(self: *Self) void {
            self.maker.deinit();
            self.scratch.deinit(self.gpa);
            self.buf.deinit(self.gpa);
            self.ends.deinit(self.gpa);
        }

        /// Format the next part nobody has, write it when all before it are
        /// written, and again.
        fn run(self: *Self, turns: *PartTurns) void {
            while (turns.take(self.parts.count())) |p| {
                self.format(p) catch |e| {
                    self.err = e;
                };
                if (!turns.wait(p)) return;
                if (self.err == null) self.write(turns) catch |e| {
                    self.err = e;
                };
                turns.done(self.err == null and turns.rows < self.window.end);
            }
        }

        fn format(self: *Self, p: usize) !void {
            self.buf.clearRetainingCapacity();
            self.ends.clearRetainingCapacity();
            const n = self.parts.starts[p + 1] - self.parts.starts[p];
            const windowed = !self.window.isAll();
            if (windowed and self.maker.having_expr == null and self.seen == null) {
                // Every group is a row, so where the part's rows are is known.
                const from, const to = self.window.within(self.parts.starts[p], n);
                if (from == to) return self.ends.appendNTimes(self.gpa, 0, n);
            }
            const entries = try self.parts.sorted(p, &self.scratch, self.order);
            if (windowed) try self.ends.ensureTotalCapacity(self.gpa, n);
            for (entries, 0..) |e, i| {
                prefetchGroup(self.maker.out, entries, i);
                const row = try self.maker.make(e.row) orelse continue;
                if (self.seen) |s| if (!try s.add(row)) continue;
                try self.writer.appendRecord(&self.buf, self.gpa, row);
                if (windowed) self.ends.appendAssumeCapacity(self.buf.items.len);
            }
        }

        fn write(self: *Self, turns: *PartTurns) !void {
            if (self.window.isAll()) return self.writer.writeChunk(self.buf.items);
            const from, const to = self.window.within(turns.rows, self.ends.items.len);
            turns.rows += self.ends.items.len;
            if (from == to) return;
            const start = if (from == 0) 0 else self.ends.items[from - 1];
            try self.writer.writeChunk(self.buf.items[start..self.ends.items[to - 1]]);
        }
    };
}

/// A thread of a GROUP BY with a LIMIT that takes few of the groups: finds the
/// first of its `tables`, which are in no order.
const GroupTopWorker = struct {
    gpa: Allocator,
    maker: GroupRowMaker,
    tables: []const *group_table.Table,
    kept: row_sort.Keeper,
    key_vals: [][]const u8,
    rest: std.ArrayListUnmanaged([]const u8) = .empty,
    err: ?anyerror = null,

    fn deinit(self: *GroupTopWorker) void {
        self.maker.deinit();
        self.kept.deinit();
        self.gpa.free(self.key_vals);
        self.rest.deinit(self.gpa);
    }

    fn run(self: *GroupTopWorker) void {
        self.keep() catch |e| {
            self.err = e;
        };
    }

    fn keep(self: *GroupTopWorker) !void {
        const out = self.maker.out;
        const order = &out.order.?;
        const first = order.keys[0].col_idx;
        for (self.tables) |t| {
            var it = t.rows();
            while (it.next()) |group| {
                try order.checkLate(out.layout.table, group);
                self.maker.nextRow();
                if (if (self.maker.number(group, first)) |v| self.kept.pastNumber(v) else self.kept.past(try self.maker.value(group, first))) continue;
                const row = try self.maker.make(group) orelse continue;
                for (order.keys, self.key_vals) |k, *v| v.* = if (k.col_idx < row.len) row[k.col_idx] else try self.maker.value(group, k.col_idx);
                self.rest.clearRetainingCapacity();
                for (order.slots, row) |slot, v| if (slot == .rest) try self.rest.append(self.gpa, v);
                try self.kept.add(self.key_vals, 0, self.rest.items);
            }
        }
        self.kept.finish();
    }
};

/// Run `f` for each of `workers`, on a thread each if there are several.
fn eachWorker(gpa: Allocator, comptime f: anytype, workers: anytype, args: anytype) !void {
    if (workers.len == 1) {
        @call(.auto, f, .{&workers[0]} ++ args);
    } else {
        const handles = try gpa.alloc(std.Thread, workers.len);
        defer gpa.free(handles);
        var spawned: usize = 0;
        defer for (handles[0..spawned]) |h| h.join();
        for (workers, handles) |*w, *h| {
            h.* = try @import("platform.zig").spawn(f, .{w} ++ args);
            spawned += 1;
        }
    }
}

/// Write the output of a GROUP BY: a row per group in `tables`, in key order
/// or in ORDER BY's, on up to `max_threads` threads. The header is written.
fn writeGroups(
    gpa: Allocator,
    groups_out: *const GroupOutput,
    tables: []const *group_table.Table,
    writer: *csv.RecordWriter,
    max_threads: usize,
) !void {
    const query = groups_out.query;
    const window = row_sort.Window.init(query.offset, query.limit);
    var total: usize = 0;
    for (tables) |t| total += t.count;
    // DISTINCT over the output compares each row with all before it.
    const threads = if (total < 2 * group_part_rows or query.distinct) 1 else @min(max_threads, total / group_part_rows, 256);

    // A LIMIT that takes few of the groups looks for them among all, with the
    // rest in no order.
    const top = !query.distinct and total >= group_part_rows and window.end <= total / 8;
    if (!top and groups_out.order == null) return writeGroupParts(group_table.ByKey, gpa, groups_out, tables, writer, window, threads);

    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var out = groups_out.*;
    out.order = try GroupOrder.tied(arena.allocator(), groups_out.order, groups_out.kinds.len);
    if (top) return writeTopGroups(gpa, &out, tables, writer, window, threads);
    // A first key that is all of the groups' key tells most of them apart.
    const first = out.order.?.keys[0].col_idx;
    const alone = out.group_specs.len == 1 and (first >= out.kinds.len or out.kinds[first] == .regular or out.kinds[first] == .group_key);
    if (alone) return writeGroupParts(GroupSort(1), gpa, &out, tables, writer, window, threads);
    return writeGroupParts(GroupSort(2), gpa, &out, tables, writer, window, threads);
}

fn writeGroupParts(
    comptime Order: type,
    gpa: Allocator,
    out: *const GroupOutput,
    tables: []const *group_table.Table,
    writer: *csv.RecordWriter,
    window: row_sort.Window,
    threads: usize,
) !void {
    const Worker = GroupPartWorker(Order);
    var made: usize = 0;
    const workers = try gpa.alloc(Worker, threads);
    defer gpa.free(workers);
    defer for (workers[0..made]) |*w| w.deinit();
    const orders = try gpa.alloc(Order, threads);
    defer gpa.free(orders);
    var seen = DistinctRows.init(gpa);
    defer seen.deinit();
    var parts: Worker.Parts = undefined;
    for (workers, orders) |*w, *o| {
        w.* = .{ .gpa = gpa, .maker = try GroupRowMaker.init(gpa, out), .order = o, .parts = &parts, .window = window, .writer = writer, .seen = if (out.query.distinct) &seen else null };
        made += 1;
    }
    // An order's maker has values of its own: one thread formats a row and
    // compares others.
    var n_orders: usize = 0;
    defer if (Order != group_table.ByKey) for (orders[0..n_orders]) |*o| o.maker.deinit();
    for (orders) |*o| {
        o.* = if (Order == group_table.ByKey) .{} else .{ .maker = try GroupRowMaker.init(gpa, out) };
        n_orders += 1;
    }

    parts = try Worker.Parts.init(gpa, std.heap.page_allocator, tables, group_part_rows, orders);
    defer parts.deinit();
    var turns = PartTurns{};
    if (window.end > 0) try eachWorker(gpa, Worker.run, workers, .{&turns});
    for (workers) |*w| if (w.err) |e| return e;
    if (Order != group_table.ByKey) for (orders) |*o| if (o.err) |e| return e;
}

fn writeTopGroups(
    gpa: Allocator,
    out: *const GroupOutput,
    tables: []const *group_table.Table,
    writer: *csv.RecordWriter,
    window: row_sort.Window,
    threads: usize,
) !void {
    const order = &out.order.?;
    var made: usize = 0;
    const workers = try gpa.alloc(GroupTopWorker, threads);
    defer gpa.free(workers);
    defer for (workers[0..made]) |*w| w.deinit();
    for (workers, 0..) |*w, i| {
        const key_vals = try gpa.alloc([]const u8, order.keys.len);
        errdefer gpa.free(key_vals);
        w.* = .{
            .gpa = gpa,
            .maker = try GroupRowMaker.init(gpa, out),
            .tables = tables[tables.len * i / threads .. tables.len * (i + 1) / threads],
            .kept = row_sort.Keeper.init(gpa, order.keys, window.end),
            .key_vals = key_vals,
        };
        made += 1;
    }
    try eachWorker(gpa, GroupTopWorker.run, workers, .{});
    for (workers) |*w| if (w.err) |e| return e;

    const runs = try gpa.alloc([]const row_sort.Row, threads);
    defer gpa.free(runs);
    for (workers, runs) |*w, *r| r.* = w.kept.rows.items;
    const kept_src = row_sort.KeptSource{ .slots = order.slots, .keys = order.keys, .writer = writer };
    if (threads > 1) return row_sort.writeMergedRuns(gpa, runs, order.keys, kept_src.source(), window, threads, writer);
    var merge = try row_sort.Merge.init(gpa, runs, order.keys);
    defer merge.deinit();
    const row = try gpa.alloc([]const u8, out.kinds.len);
    defer gpa.free(row);
    var key_text: row_sort.Row.KeyText = undefined;
    var n: usize = 0;
    while (n < window.end) : (n += 1) {
        const r = merge.next() orelse break;
        if (n < window.start) continue;
        kept_src.values(r, row, &key_text);
        try writer.writeRecord(row);
    }
}

/// Execute GROUP BY query.
///
/// Uses mmap for zero-copy sequential scanning and CompactAccum for
/// O(1) aggregate accumulation per row (flat array r/w, no per-group HashMaps).
fn executeGroupBy(
    allocator: Allocator,
    query: parser.Query,
    output_file: std.fs.File,
    opts: options_mod.Options,
    preopened: ?std.fs.File,
) !void {
    // See executeScalarAgg's matching comment (#177).
    const file = preopened orelse try std.fs.cwd().openFile(query.file_path, .{});
    defer if (preopened == null) file.close();

    const file_size = (try file.stat()).size;
    if (file_size == 0) return error.EmptyFile;

    // Memory-map the file: zero-copy sequential scan, better prefetch than
    // buffered I/O for the full-table reads that GROUP BY requires.
    const data = try file_map.map(file, file_size);
    defer file_map.unmap(data);

    var writer = csv.RecordWriter.init(output_file, opts);
    defer writer.deinit();

    // -- Header parsing -----------------------------------------------------
    const hinfo = try csv.resolveMmapHeader(allocator, data, opts);
    defer hinfo.deinit(allocator);
    const header = hinfo.names;

    var lower_header = try allocator.alloc([]u8, header.len);
    defer {
        for (lower_header) |h| allocator.free(h);
        allocator.free(lower_header);
    }
    var column_map = std.StringHashMap(usize).init(allocator);
    defer column_map.deinit();
    for (header, 0..) |col_name_raw, idx| {
        const col_name = std.mem.trim(u8, col_name_raw, " \t\r\n"); // trim header whitespace (#101)
        const lower = try allocator.alloc(u8, col_name.len);
        parser.normalizeHeaderName(lower, col_name);
        lower_header[idx] = lower;
        _ = try column_map.getOrPutValue(lower, idx); // first occurrence of a duplicate header name wins (#102)
    }

    // -- Resolve GROUP BY columns -------------------------------------------
    // SELECT DISTINCT * ... ORDER BY: every column, by position,
    // as a header may repeat a name or hold one that reads as an expression.
    const every_column = query.all_columns and query.group_by.len == 0;
    var spec_arena = std.heap.ArenaAllocator.init(allocator);
    defer spec_arena.deinit();
    const group_specs = try spec_arena.allocator().alloc(GroupSpec, if (every_column) header.len else query.group_by.len);
    if (every_column) {
        for (group_specs, 0..) |*spec, cidx| spec.* = .{ .column = cidx };
    } else for (query.group_by, group_specs) |raw_col, *spec| {
        // Positional GROUP BY (e.g. "GROUP BY 1") resolves to the
        // corresponding SELECT column's expression — same convention
        // positional ORDER BY already supports (#136).
        const col: []const u8 = blk: {
            const pos_num = std.fmt.parseInt(usize, raw_col, 10) catch break :blk raw_col;
            if (pos_num >= 1 and pos_num <= query.columns.len and !query.all_columns) {
                break :blk splitAlias(query.columns[pos_num - 1]).expr;
            }
            break :blk raw_col;
        };
        spec.* = try GroupSpec.parse(spec_arena.allocator(), col, column_map, query.now_ts) orelse blk: {
            // A SELECT alias (e.g. GROUP BY month where SELECT STRFTIME(...) AS month)
            if (!query.all_columns) for (query.columns) |qcol| {
                const sa = splitAlias(qcol);
                if (!std.ascii.eqlIgnoreCase(sa.alias orelse continue, col)) continue;
                break :blk try GroupSpec.parse(spec_arena.allocator(), sa.expr, column_map, query.now_ts);
            };
            break :blk null;
        } orelse return columnLookupError(col);
    }

    // -- Resolve SELECT columns into ColKind + AggSpec lists ---------------
    var col_kinds = std.ArrayListUnmanaged(ColKind){};
    defer {
        for (col_kinds.items) |*kind| kind.deinit(allocator);
        col_kinds.deinit(allocator);
    }

    var agg_specs = std.ArrayListUnmanaged(AggSpec){};
    defer {
        for (agg_specs.items) |spec| {
            if (spec.case_when) |cw| cw.comp.deinit(allocator);
            allocator.free(spec.alias);
            if (spec.func_type == .group_concat) allocator.free(spec.sep);
            if (spec.arith) |e| e.deinit(allocator);
        }
        agg_specs.deinit(allocator);
    }

    var out_header_list = std.ArrayListUnmanaged([]const u8){};
    defer out_header_list.deinit(allocator);

    if (query.all_columns) {
        for (group_specs, 0..) |spec, gi| {
            switch (spec) {
                .column => |cidx| {
                    try col_kinds.append(allocator, .{ .regular = cidx });
                    try out_header_list.append(allocator, std.mem.trim(u8, header[cidx], " \t\r\n")); // (#101)
                },
                .function => |f| {
                    try col_kinds.append(allocator, .{ .group_key = gi });
                    try out_header_list.append(allocator, f.text);
                },
            }
        }
    } else {
        columns: for (query.columns) |col| {
            const sa = splitAlias(col);
            const col_base = sa.expr;
            for (group_specs, 0..) |spec, gi| if (spec == .function and sql_text.sameExpr(col_base, spec.function.text)) {
                try col_kinds.append(allocator, .{ .group_key = gi });
                try out_header_list.append(allocator, sa.alias orelse col_base);
                continue :columns;
            };
            // Detect ROUND(inner_agg, n) wrapper — only when rounding an aggregate
            // (e.g. ROUND(AVG(x), 2)). ROUND(plain_col, n) is a GROUP BY key, not
            // a wrapper, and is resolved via the group-key match below.
            const rw = blk: {
                const r = parseRoundWrapper(col_base) orelse break :blk null;
                break :blk if (isAggregateExpr(r.inner)) r else null;
            };
            const effective_col: []const u8 = if (rw) |r| r.inner else col_base;
            const round_digits: ?u8 = if (rw) |r| r.digits else null;

            // CASE WHEN: check before parseAggregateFunc
            if (std.ascii.indexOfIgnoreCase(effective_col, "CASE") != null) cw_blk: {
                if (try parseCaseAggCall(allocator, effective_col, column_map, .{ .gpa = allocator, .header = lower_header, .data = data, .start = hinfo.data_start, .opts = opts })) |cw_result| {
                    const alias = if (sa.alias) |ua|
                        try allocator.dupe(u8, ua)
                    else
                        try allocator.dupe(u8, effective_col);
                    errdefer allocator.free(alias);
                    var cs = cw_result.case_spec;
                    errdefer cs.comp.deinit(allocator);
                    const agg_idx = agg_specs.items.len;
                    try col_kinds.append(allocator, .{ .aggregate = agg_idx });
                    try out_header_list.append(allocator, alias);
                    try agg_specs.append(allocator, AggSpec{
                        .func_type = cw_result.func_type,
                        .col_idx = null,
                        .alias = alias,
                        .round_digits = round_digits,
                        .case_when = cs,
                    });
                    continue;
                }
                // CASE WHEN with an aggregate inside its condition, e.g.
                // CASE WHEN AVG(salary) > 80000 THEN 'high' ELSE 'low' END (#113).
                if (try parseCaseWithAggCondition(allocator, effective_col, column_map, query.now_ts)) |result| {
                    var agg_func = result.agg_func;
                    errdefer agg_func.deinit(allocator);
                    var case_spec = result.spec;
                    errdefer case_spec.deinit(allocator);
                    const agg_idx = agg_specs.items.len;
                    var col_idx: ?usize = null;
                    if (agg_func.column) |agg_col| {
                        const lower = try allocator.alloc(u8, agg_col.len);
                        defer allocator.free(lower);
                        _ = std.ascii.lowerString(lower, agg_col);
                        col_idx = column_map.get(lower) orelse return error.ColumnNotFound;
                        allocator.free(agg_col);
                        agg_func.column = null;
                    }
                    const display_alias = sa.alias orelse effective_col; // not duped: nothing freed it (leak)
                    const gc_sep: []const u8 = agg_func.sep orelse ",";
                    agg_func.sep = null;
                    try agg_specs.append(allocator, AggSpec{
                        .func_type = agg_func.func_type,
                        .quantile = agg_func.quantile,
                        .col_idx = col_idx,
                        .alias = agg_func.alias,
                        .round_digits = null,
                        .sep = gc_sep,
                    });
                    try col_kinds.append(allocator, .{ .agg_case = .{ .agg_idx = agg_idx, .spec = case_spec } });
                    try out_header_list.append(allocator, display_alias);
                    continue;
                }
                break :cw_blk;
            }
            if (arith.hasTopLevelOp(effective_col) and hasAggregateCall(effective_col)) {
                var call_ctx = AggCallCtx{ .allocator = allocator, .agg_specs = &agg_specs, .column_map = column_map };
                const e = try arith.parseCalls(allocator, effective_col, .{ .ctx = &call_ctx, .resolve = AggCallCtx.resolve });
                errdefer e.deinit(allocator);
                try col_kinds.append(allocator, .{ .agg_arith = .{ .expr = e, .digits = round_digits } });
                try out_header_list.append(allocator, if (sa.alias) |a| a else col_base);
                continue;
            }
            if (try aggregation.parseAggregateFunc(allocator, effective_col)) |parsed_agg| {
                var agg_func = parsed_agg;
                errdefer agg_func.deinit(allocator);
                const agg_idx = agg_specs.items.len;
                const agg_arg = try resolveAggArg(allocator, &agg_func, column_map);
                const col_idx = agg_arg.col_idx;
                // User alias overrides the auto-generated one; ROUND wrapper uses col_base
                if (sa.alias) |user_alias| {
                    allocator.free(agg_func.alias);
                    agg_func.alias = try allocator.dupe(u8, user_alias);
                } else if (rw != null) {
                    allocator.free(agg_func.alias);
                    agg_func.alias = try allocator.dupe(u8, col_base);
                }
                try col_kinds.append(allocator, .{ .aggregate = agg_idx });
                try out_header_list.append(allocator, agg_func.alias);
                // alias + sep ownership transfers to AggSpec
                const gc_sep: []const u8 = agg_func.sep orelse ",";
                agg_func.sep = null;
                try agg_specs.append(allocator, AggSpec{
                    .func_type = agg_func.func_type,
                    .quantile = agg_func.quantile,
                    .col_idx = col_idx,
                    .arith = agg_arg.arith,
                    .alias = agg_func.alias,
                    .round_digits = round_digits,
                    .sep = gc_sep,
                });
            } else {
                const lower = try allocator.alloc(u8, effective_col.len);
                defer allocator.free(lower);
                _ = std.ascii.lowerString(lower, effective_col);
                if (column_map.get(lower)) |cidx| {
                    try col_kinds.append(allocator, .{ .regular = cidx });
                    try out_header_list.append(allocator, if (sa.alias) |a| a else std.mem.trim(u8, header[cidx], " \t\r\n")); // trim header whitespace (#101)
                } else {
                    // Try scalar function applied to a plain GROUP BY column
                    // e.g. SELECT UPPER(city), COUNT(*) FROM x GROUP BY city
                    if (try scalar.tryParseScalarAt(effective_col, column_map, allocator, query.now_ts)) |parsed_spec| {
                        var sc_spec = parsed_spec;
                        {
                            errdefer sc_spec.deinit(allocator);
                            if (sc_spec == .arith) return error.ArithmeticExpressionsNotSupported;
                            // Find which group_spec slot contains this column
                            const sc_col_idx = sc_spec.colIdx();
                            // A clock keyword reads no column, so any key slot will do.
                            var sc_gi: ?usize = if (sc_spec == .clock and group_specs.len > 0) 0 else null;
                            for (group_specs, 0..) |spec, gi| {
                                if (sc_gi != null) break;
                                if (spec == .column and spec.column == sc_col_idx) {
                                    sc_gi = gi;
                                    break;
                                }
                            }
                            if (sc_gi) |gi| {
                                try out_header_list.append(allocator, if (sa.alias) |a| a else effective_col);
                                try col_kinds.append(allocator, .{ .group_key_scalar = .{ .gi = gi, .spec = sc_spec } });
                            } else {
                                return columnLookupError(effective_col);
                            }
                        }
                    } else {
                        return columnLookupError(effective_col);
                    }
                }
            }
        }
    }
    try writer.writeHeader(out_header_list.items, opts.no_header);

    // HAVING may reference an aggregate that isn't in SELECT at all (standard
    // SQL: HAVING SUM(salary) ... HAVING COUNT(*) > 1 is valid even without
    // COUNT(*) projected). If so, accumulate it too — otherwise the HAVING
    // lookup below never finds a value and every row gets filtered out (#108).
    // Walks the whole HAVING expression tree (AND/OR/NOT of multiple
    // comparisons), not just a single top-level comparison (#117-having),
    // since e.g. "HAVING COUNT(*) >= 3 AND MAX(salary) > 80000" needs both.
    var having_extra_aggs = std.ArrayListUnmanaged(HavingExtraAgg){};
    defer {
        for (having_extra_aggs.items) |ea| allocator.free(ea.text);
        having_extra_aggs.deinit(allocator);
    }
    if (query.having_expr) |hexpr| {
        var comparisons = std.ArrayListUnmanaged(parser.Comparison){};
        defer comparisons.deinit(allocator);
        collectComparisons(hexpr, &comparisons, allocator) catch {};
        // HAVING comparing two aggregate expressions (e.g. "HAVING COUNT(*)
        // = COUNT(*)") isn't supported — only "aggregate OP literal". The
        // RHS is parsed as a literal, so if it looks like a function call
        // and doesn't parse as numeric, comparing against it would always
        // silently fail (every group filtered out with no error, #135).
        // Error clearly instead of returning wrong data.
        for (comparisons.items) |hcomp| {
            if (hcomp.numeric_value == null and looksLikeFunctionCall(hcomp.value)) {
                return error.UnsupportedHavingComparesTwoAggregates;
            }
        }
        for (comparisons.items) |hcomp| {
            const hcol = hcomp.column; // already lowercased by the parser
            var already_covered = false;
            for (query.columns) |col| {
                const sa = splitAlias(col);
                var lower_buf: [256]u8 = undefined;
                if (sa.expr.len <= lower_buf.len) {
                    const lower_expr = std.ascii.lowerString(lower_buf[0..sa.expr.len], sa.expr);
                    if (std.mem.eql(u8, lower_expr, hcol)) {
                        already_covered = true;
                        break;
                    }
                }
            }
            if (already_covered) continue;
            // Skip if we already queued this exact expression (e.g. it appears twice).
            var already_queued = false;
            for (having_extra_aggs.items) |ea| {
                if (std.mem.eql(u8, ea.text, hcol)) {
                    already_queued = true;
                    break;
                }
            }
            if (already_queued) continue;
            if (try aggregation.parseAggregateFunc(allocator, hcol)) |parsed_agg| {
                var agg_func = parsed_agg;
                errdefer agg_func.deinit(allocator);
                const agg_arg = try resolveAggArg(allocator, &agg_func, column_map);
                const col_idx = agg_arg.col_idx;
                const gc_sep: []const u8 = agg_func.sep orelse ",";
                agg_func.sep = null;
                try having_extra_aggs.append(allocator, .{ .idx = agg_specs.items.len, .text = try allocator.dupe(u8, hcol) });
                try agg_specs.append(allocator, AggSpec{
                    .func_type = agg_func.func_type,
                    .quantile = agg_func.quantile,
                    .col_idx = col_idx,
                    .arith = agg_arg.arith,
                    .alias = agg_func.alias,
                    .sep = gc_sep,
                });
            }
        }
    }

    if (query.where_expr) |we| try parser.validateWhereExprColumns(we, lower_header);

    // -- Precompute WHERE fast path -----------------------------------------
    var where_col_idx: ?usize = null;
    if (query.where_expr) |expr| {
        if (expr == .comparison) {
            for (lower_header, 0..) |lh, i| {
                if (std.mem.eql(u8, lh, expr.comparison.column)) {
                    where_col_idx = i;
                    break;
                }
            }
            // Unresolved column: error, don't silently treat as zero matches (#138-class bug).
            if (where_col_idx == null) return columnLookupError(expr.comparison.column);
        }
    }

    try useTextMinMax(allocator, agg_specs.items, data, hinfo.data_start, opts);

    var plan_arena = std.heap.ArenaAllocator.init(allocator);
    defer plan_arena.deinit();
    const pa = plan_arena.allocator();
    const layout = try GroupLayout.init(pa, agg_specs.items, group_specs.len);
    const pages = std.heap.page_allocator;

    // -- Scan ---------------------------------------------------------------
    // Each worker groups its own chunk of the file. One worker runs here, on
    // the calling thread.
    const num_cores = options_mod.effectiveThreadCount(opts);
    const n_threads = scanWorkers(num_cores, file_size);
    var plan = try csv.ChunkPlan.init(allocator, data, hinfo.data_start, n_threads, opts.delimiter);
    defer plan.deinit();
    const keeps_order = for (agg_specs.items) |spec| {
        if (spec.func_type == .group_concat) break true;
    } else false;

    const workers = try allocator.alloc(GbWorkerCtx, n_threads);
    defer allocator.free(workers);
    const threads = try allocator.alloc(std.Thread, n_threads);
    defer allocator.free(threads);
    var tables: std.ArrayListUnmanaged(*group_table.Table) = .empty;
    defer tables.deinit(allocator);

    while (true) {
        const late = try text_columns.WorkerLate.init(allocator, n_threads);
        defer late.deinit(allocator);
        var shards = try group_table.Shards.init(allocator, pages, layout.table, n_threads);
        defer shards.deinit();
        var distinct = try SharedDistinct.init(allocator, agg_specs.items, group_specs.len, n_threads);
        defer distinct.deinit();
        for (workers, 0..) |*w, i| w.* = .{
            .file_path = query.file_path,
            .preopened = preopened,
            // One thread's page faults do not get in each other's way, so it
            // reads the mapping on every system.
            .mapped = if (builtin.os.tag == .linux or n_threads == 1) data else null,
            .chunk_start = plan.start(i),
            .chunk_end = plan.end(i),
            .lower_header = lower_header,
            .group_specs = group_specs,
            .functions = for (group_specs) |s| {
                if (s == .function) break true;
            } else false,
            .scratch = std.heap.ArenaAllocator.init(allocator),
            .agg_specs = agg_specs.items,
            .where_col_idx = where_col_idx,
            .where_expr = query.where_expr,
            .delimiter = opts.delimiter,
            .strict = opts.strict,
            .text_opts = late.opts(opts, i),
            .arena = std.heap.ArenaAllocator.init(allocator),
            .layout = &layout,
            .groups = group_table.Table.init(allocator, pages, layout.table),
            .shards = &shards,
            .distinct = distinct.worker(i),
            .fold_from = @as(f32, @floatFromInt(i)) / @as(f32, @floatFromInt(n_threads)),
            // One worker has nobody to share with: its table is the result.
            .local_max = if (n_threads == 1) std.math.maxInt(usize) else if (keeps_order) local_groups_max_ordered else local_groups_max,
        };
        defer for (workers) |*w| {
            w.groups.deinit();
            w.arena.deinit();
            w.scratch.deinit();
        };
        if (n_threads == 1) {
            gbWorkerThread(&workers[0]);
        } else {
            var spawned: usize = 0;
            defer for (threads[0..spawned]) |t| t.join();
            for (workers, threads) |*w, *t| {
                t.* = try @import("platform.zig").spawn(gbWorkerThread, .{w});
                spawned += 1;
            }
        }
        for (workers) |w| if (w.err) |e| return e;
        if (!try plan.acceptWorkers(workers)) continue; // chunks cut in the wrong place: start over
        try late.finish(opts);

        // Fold what the workers still hold, in file order: into the shards if
        // any worker used them, else into the first worker's table.
        const fold = GroupFold{ .layout = &layout, .specs = agg_specs.items };
        const folded = for (workers) |w| {
            if (w.folded) break true;
        } else false;
        tables.clearRetainingCapacity();
        for (workers, 0..) |*w, i| {
            if (folded) try shards.absorb(&w.groups, 0, fold, GroupFold.fold) else if (i > 0) try workers[0].groups.absorb(&w.groups, fold, GroupFold.fold);
            if (folded or i > 0) {
                w.groups.deinit();
                w.groups = group_table.Table.init(allocator, pages, layout.table);
            }
        }
        if (folded) {
            for (shards.shards) |*sh| try tables.append(allocator, &sh.table);
        } else try tables.append(allocator, &workers[0].groups);

        var output = GroupOutput{
            .layout = &layout,
            .group_specs = group_specs,
            .agg_specs = agg_specs.items,
            .kinds = col_kinds.items,
            .header = out_header_list.items,
            .query = query,
            .having_extra = having_extra_aggs.items,
            .delimiter = opts.delimiter,
        };
        if (query.order_by) |ob| output.order = try resolveGroupOrder(pa, ob, &output, data, hinfo.data_start, opts);
        try writeGroups(allocator, &output, tables.items, &writer, num_cores);
        try writer.finish();
        try writer.flush();
        return;
    }
}

/// ORDER BY's keys as places in the output row (past its end: a GROUP BY key
/// that is not selected, #117), and how each compares.
fn resolveGroupOrder(a: Allocator, ob: parser.OrderBy, out: *const GroupOutput, data: []const u8, data_start: usize, opts: options_mod.Options) !GroupOrder {
    const n_out = out.kinds.len;
    const keys = try a.alloc(ResolvedOrderKey, 1 + ob.secondary.len);
    for (keys, 0..) |*k, i| {
        const col, const dir, const nulls_first = if (i == 0) .{ ob.column, ob.order, ob.nulls_first } else .{ ob.secondary[i - 1].column, ob.secondary[i - 1].order, ob.secondary[i - 1].nulls_first };
        const ref = (try resolveGroupOrderIdx(col, out.header, out.query.columns, out.query.group_by, a)) orelse return missing_column.orderBy(col, &.{ out.header, out.query.group_by });
        k.* = .{ .col_idx = switch (ref) {
            .output => |o| o,
            .group_key => |g| n_out + g,
        }, .order = dir, .nulls_first = nulls_first };
    }

    // The GROUP BY key a sort key reads, if it reads one as it is.
    const group_of = try a.alloc(?usize, keys.len);
    for (keys, group_of) |k, *g| g.* = if (k.col_idx >= n_out) k.col_idx - n_out else switch (out.kinds[k.col_idx]) {
        .group_key => |i| i,
        .regular => |c| for (out.group_specs, 0..) |spec, i| {
            if (spec == .column and spec.column == c) break i;
        } else null,
        else => null,
    };
    // Only the columns the keys read are typed; a function's type can be that
    // of any column it reads.
    var cols: std.ArrayListUnmanaged(usize) = .empty;
    var functions = false;
    for (keys, group_of) |k, group| {
        if (group) |g| switch (out.group_specs[g]) {
            .column => |c| try cols.append(a, c),
            .function => functions = true,
        } else switch (out.kinds[k.col_idx]) {
            .aggregate => |i| if (out.agg_specs[i].func_type == .mode) if (out.agg_specs[i].col_idx) |c| try cols.append(a, c),
            .group_key_scalar => functions = true,
            else => {},
        }
    }
    const is_text = if (functions)
        try text_columns.sampleScoped(a, data, data_start, opts, opts.text_scope)
    else
        try text_columns.sampleScopedColumns(a, data, data_start, opts, opts.text_scope, cols.items);
    var late: std.ArrayListUnmanaged(@typeInfo(@FieldType(GroupOrder, "late")).pointer.child) = .empty;
    for (keys, group_of) |*k, group| {
        k.text = if (group) |g| switch (out.group_specs[g]) {
            .column => |c| text_columns.columnIsText(is_text, c),
            .function => |f| f.spec.resultIsText(is_text),
        } else if (k.col_idx < n_out) switch (out.kinds[k.col_idx]) {
            .aggregate => |i| switch (out.agg_specs[i].func_type) {
                .min_text, .max_text, .group_concat => true,
                .mode => if (out.agg_specs[i].col_idx) |c| text_columns.columnIsText(is_text, c) else false,
                else => false,
            },
            .agg_case => |ac| ac.spec.resultIsText(&.{false}),
            .group_key_scalar => |gks| gks.spec.resultIsText(is_text),
            else => false,
        } else false;
        if (group) |g| if (!k.text and out.group_specs[g] == .column) try late.append(a, .{ .key = g, .col = out.group_specs[g].column });
    }

    const slots = try a.alloc(row_sort.Slot, n_out);
    for (slots, 0..) |*s, c| s.* = for (keys, 0..) |k, i| {
        if (k.col_idx == c) break .{ .key = i };
    } else .rest;
    return .{ .keys = keys, .slots = slots, .late = late.items, .opts = opts };
}

// --- Tests ---
// Note: tests use std.testing.tmpDir so that parallel test runs don't race
// on shared temp-file names.

// Run `sql` against `csv_content` and return the output (caller frees).
fn runQueryForTest(allocator: Allocator, tmp: *std.testing.TmpDir, csv_content: []const u8, sql_tmpl: []const u8) ![]u8 {
    return runQueryForTestOpts(allocator, tmp, csv_content, sql_tmpl, .{});
}

fn runQueryForTestOpts(allocator: Allocator, tmp: *std.testing.TmpDir, csv_content: []const u8, sql_tmpl: []const u8, opts: options_mod.Options) ![]u8 {
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }
    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.mem.replaceOwned(u8, allocator, sql_tmpl, "{s}", in_path);
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, opts);
    try out_file.seekTo(0);
    return out_file.readToEndAlloc(allocator, 8 << 20);
}

test "ORDER BY column not found: the message names it and the closest column" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    defer missing_column.reset(true);
    var data = std.ArrayListUnmanaged(u8){};
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "customer_id,Unit Price\n");
    // Once small (executeSequential) and once over 1 MiB (parallel_mmap).
    for ([_]usize{ 3, 200_000 }) |rows| {
        for (0..rows) |_| try data.appendSlice(allocator, "12345,6\n");
        const cases = [_]struct { sql: []const u8, want: []const u8, deny: []const []const u8 = &.{} }{
            .{ .sql = "SELECT * FROM '{s}' ORDER BY custumoer_id LIMIT 1", .want = "\"custumoer_id\". Did you mean \"customer_id\"?" },
            .{ .sql = "SELECT * FROM '{s}' ORDER BY customer_id, custumer_id LIMIT 1", .want = "\"custumer_id\". Did you mean \"customer_id\"?" },
            .{ .sql = "SELECT customer_id FROM '{s}' ORDER BY \"Unit Prize\" LIMIT 1", .want = "\"unit prize\". Did you mean \"unit price\"?" },
            .{ .sql = "SELECT customer_id AS c, COUNT(*) AS total FROM '{s}' GROUP BY customer_id ORDER BY totl", .want = "\"totl\". Did you mean \"total\"?" },
            .{ .sql = "SELECT a.customer_id FROM '{s}' a JOIN '{s}' b ON a.customer_id = b.\"Unit Price\" ORDER BY a.custmer_id", .want = "\"a.custmer_id\". Did you mean \"a.customer_id\"?" },
            .{ .sql = "SELECT * FROM '{s}' ORDER BY nothing_like_it LIMIT 1", .want = "\"nothing_like_it\"" },
            // A denied column's name is not given away.
            .{ .sql = "SELECT * FROM '{s}' ORDER BY custumoer_id LIMIT 1", .want = "\"custumoer_id\"", .deny = &.{"customer_id"} },
        };
        for (cases) |c| {
            try std.testing.expectError(error.OrderByColumnNotFound, runQueryForTestOpts(allocator, &tmp, data.items, c.sql, .{ .deny_columns = c.deny }));
            const got = describeError(error.OrderByColumnNotFound).?;
            errdefer std.debug.print("{d} rows: {s}\n", .{ rows, c.sql });
            try std.testing.expectEqualStrings("ORDER BY column not found: ", got[0..27]);
            try std.testing.expectEqualStrings(c.want, got[27..]);
        }
    }
}

test "arithmetic: SELECT columns, aggregate arguments, GROUP BY and HAVING" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "price,qty,cat\n2.5,4,a\n10,3,b\n,2,a\n1,0,b\n";
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT price * qty AS t, price + qty, price/qty FROM '{s}'", .want = "t,price + qty,price/qty\n10,6.5,0.625\n30,13,3.3333333333333335\n,,\n0,1,\n" },
        .{ .sql = "SELECT SUM(price*qty), MIN(price*qty), MAX((price+1)*2) FROM '{s}'", .want = "SUM(price*qty),MIN(price*qty),MAX((price+1)*2)\n40,0,22\n" },
        .{ .sql = "SELECT cat, SUM(price * qty) AS rev FROM '{s}' GROUP BY cat ORDER BY cat", .want = "cat,rev\na,10\nb,30\n" },
        .{ .sql = "SELECT cat FROM '{s}' GROUP BY cat HAVING SUM(price*qty) > 20", .want = "cat\nb\n" },
    };
    for (cases) |c| {
        const out = try runQueryForTest(allocator, &tmp, data, c.sql);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
    try std.testing.expectError(error.ArithmeticExpressionsNotSupported, runQueryForTest(allocator, &tmp, data, "SELECT COUNT(price*qty) FROM '{s}'"));
    try std.testing.expectError(error.ColumnNotFound, runQueryForTest(allocator, &tmp, data, "SELECT price*nope FROM '{s}'"));
}

test "GROUP BY: ORDER BY aggregate result is applied (issue #46)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // green:2 rows, yellow:3 rows → ORDER BY count DESC must put yellow first.
    const data = "cab,x\ngreen,1\nyellow,1\ngreen,1\nyellow,1\nyellow,1\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT cab, COUNT(*) AS c FROM '{s}' GROUP BY cab ORDER BY c DESC");
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("yellow,3", lines.next().?);
    try std.testing.expectEqualStrings("green,2", lines.next().?);
}

test "GROUP BY ROUND(col) forms a numeric key (issue #47)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // 1.2 and 0.9 both round to 1; 2.4 rounds to 2 → groups {1:2, 2:1}.
    const data = "d\n1.2\n0.9\n2.4\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT ROUND(d) AS r, COUNT(*) AS c FROM '{s}' GROUP BY r ORDER BY r ASC");
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("1,2", lines.next().?);
    try std.testing.expectEqualStrings("2,1", lines.next().?);
}

test "GROUP_CONCAT: default and custom separator" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "g,c\na,x\na,y\nb,p\nb,q\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT g, GROUP_CONCAT(c, '|') AS gc FROM '{s}' GROUP BY g");
    defer allocator.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, "a,x|y") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "b,p|q") != null);
}

test "quickselectF64 returns the k-th smallest (sorted, reverse, single)" {
    var a = [_]f64{ 5, 3, 8, 1, 9, 2, 7 }; // sorted: 1,2,3,5,7,8,9
    try std.testing.expectEqual(@as(f64, 5), quickselectF64(&a, 3));
    var b = [_]f64{ 1, 2, 3, 4, 5 }; // already sorted (pivot stress)
    try std.testing.expectEqual(@as(f64, 3), quickselectF64(&b, 2));
    var c = [_]f64{ 5, 4, 3, 2, 1 }; // reverse sorted
    try std.testing.expectEqual(@as(f64, 1), quickselectF64(&c, 0));
    try std.testing.expectEqual(@as(f64, 5), quickselectF64(&c, 4));
    var d = [_]f64{42};
    try std.testing.expectEqual(@as(f64, 42), quickselectF64(&d, 0));
}

test "quickselectF64 matches a full sort on duplicate-heavy input" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(255);
    const rand = prng.random();
    const n = 2000;
    const buf = try allocator.alloc(f64, n);
    defer allocator.free(buf);
    const expected = try allocator.alloc(f64, n);
    defer allocator.free(expected);
    for ([_]u32{ 1, 2, 3, 10 }) |distinct| {
        for (buf, expected) |*v, *e| {
            v.* = @floatFromInt(rand.uintLessThan(u32, distinct));
            e.* = v.*;
        }
        std.mem.sort(f64, expected, {}, std.sort.asc(f64));
        for ([_]usize{ 0, 1, n / 4, n / 2, n - 2, n - 1 }) |k| {
            const got = quickselectF64(buf, k);
            try std.testing.expectEqual(expected[k], got);
            for (buf[0..k]) |v| try std.testing.expect(v <= got);
            for (buf[k + 1 ..]) |v| try std.testing.expect(v >= got);
        }
    }
}

test "quickselectF64 is linear on a large column of equal or two distinct values" {
    // Lomuto partitioning with a strict less-than made these inputs quadratic.
    const allocator = std.testing.allocator;
    const n = 300_000;
    const buf = try allocator.alloc(f64, n);
    defer allocator.free(buf);
    @memset(buf, 7);
    try std.testing.expectEqual(@as(f64, 7), quickselectF64(buf, n / 2));
    try std.testing.expectEqual(@as(f64, 7), quickselectF64(buf, n - 1));
    for (buf, 0..) |*v, idx| v.* = if (idx % 2 == 0) 1 else 2;
    try std.testing.expectEqual(@as(f64, 1), quickselectF64(buf, n / 2 - 1));
    try std.testing.expectEqual(@as(f64, 2), quickselectF64(buf, n / 2));
}

test "MEDIAN and QUANTILE on a large column of equal values" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const rows = 200_000;
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "v\n");
    for (0..rows) |_| try data.appendSlice(allocator, "7\n");
    const out = try runQueryForTest(allocator, &tmp, data.items, "SELECT MEDIAN(v) AS m, QUANTILE(v, 0.9) AS q FROM '{s}'");
    defer allocator.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, "7,7") != null);
}

test "MEDIAN: odd and even counts, scalar and GROUP BY" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // a: 1,3,5,7 (even -> 4);  b: 2,4,6,8,100 (odd -> 6)
    const data = "g,x\na,1\na,3\na,5\na,7\nb,2\nb,4\nb,6\nb,8\nb,100\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT g, MEDIAN(x) AS m FROM '{s}' GROUP BY g");
    defer allocator.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, "a,4") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "b,6") != null);
}

test "QUANTILE: interpolates, skips NULLs, empty group is empty, GROUP BY" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // a: 1,2,3,4 -> p0.5 = 2.5, p0.25 = 1.75, p0 = 1, p1 = 4, p0.9 = 3.7
    // b: 10 plus an empty cell and text (skipped) -> every p is 10
    // c: only empty cells -> empty result
    const data = "g,x\na,4\na,1\na,3\na,2\nb,10\nb,\nb,n/a\nc,\nc,\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT g, QUANTILE(x, 0.5) AS q50, QUANTILE(x, 0.25) AS q25, QUANTILE(x, 0) AS q0, QUANTILE(x, 1) AS q100, QUANTILE(x, 0.9) AS q90 FROM '{s}' GROUP BY g ORDER BY g");
    defer allocator.free(out);
    try std.testing.expectEqualStrings("g,q50,q25,q0,q100,q90\na,2.5,1.75,1,4,3.7\nb,10,10,10,10,10\nc,,,,,\n", out);

    // Scalar form, ROUND wrapper (unaliased), and agreement with MEDIAN at p = 0.5.
    const one_row = try runQueryForTest(allocator, &tmp, data, "SELECT QUANTILE(x, 0.5) AS q, MEDIAN(x) AS m FROM '{s}'");
    defer allocator.free(one_row);
    try std.testing.expectEqualStrings("q,m\n3,3\n", one_row);
    const rounded = try runQueryForTest(allocator, &tmp, data, "SELECT ROUND(QUANTILE(x, 0.9), 1) FROM '{s}'");
    defer allocator.free(rounded);
    try std.testing.expectEqualStrings("\"ROUND(QUANTILE(x, 0.9), 1)\"\n7.6\n", rounded);
}

test "QUANTILE: p outside [0, 1] or missing is InvalidQuery" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "x\n1\n2\n";
    try std.testing.expectError(error.InvalidQuery, runQueryForTest(allocator, &tmp, data, "SELECT QUANTILE(x, 1.5) FROM '{s}'"));
    try std.testing.expectError(error.InvalidQuery, runQueryForTest(allocator, &tmp, data, "SELECT QUANTILE(x, -0.1) FROM '{s}'"));
    try std.testing.expectError(error.InvalidQuery, runQueryForTest(allocator, &tmp, data, "SELECT QUANTILE(x, nan) FROM '{s}'"));
    try std.testing.expectError(error.InvalidQuery, runQueryForTest(allocator, &tmp, data, "SELECT QUANTILE(x) FROM '{s}'"));
}

test "MODE: most frequent value, ties pick the smallest, NULLs skipped, GROUP BY" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // a: red x3, blue x2          -> red
    // b: 10 x2, 9 x2 (numeric tie) -> 9, not "10" (byte order would say 10)
    // c: x x2, y x2 (text tie)     -> x
    // d: empty cells are not counted even though they are the most common -> z
    // e: only empty cells          -> empty result
    const data = "g,v\na,red\na,blue\na,red\na,blue\na,red\nb,10\nb,9\nb,10\nb,9\nc,y\nc,x\nc,y\nc,x\nd,\nd,\nd,\nd,z\ne,\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT g, MODE(v) AS m FROM '{s}' GROUP BY g ORDER BY g");
    defer allocator.free(out);
    try std.testing.expectEqualStrings("g,m\na,red\nb,9\nc,x\nd,z\ne,\n", out);

    const one_row = try runQueryForTest(allocator, &tmp, data, "SELECT MODE(v) AS m FROM '{s}'");
    defer allocator.free(one_row);
    try std.testing.expectEqualStrings("m\nred\n", one_row);
}

test "QUANTILE / MODE: result does not depend on --threads" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Above the 10 MB threshold so the parallel scan is used.
    const n_rows: usize = 700_000;
    var data = std.ArrayList(u8){};
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "id,g,x\n");
    var line: [64]u8 = undefined;
    for (0..n_rows) |i| {
        const x = (i * 37) % 100_003;
        const row = try std.fmt.bufPrint(&line, "{d},g{d},{d}\n", .{ i, i % 4, x });
        try data.appendSlice(allocator, row);
    }
    try std.testing.expect(data.items.len > 10 * 1024 * 1024);

    const sql = "SELECT g, QUANTILE(x, 0.95), QUANTILE(x, 0.5), MODE(x) FROM '{s}' GROUP BY g ORDER BY g";
    const scalar_sql = "SELECT QUANTILE(x, 0.95), MODE(x) FROM '{s}'";
    const seq = try runQueryForTestOpts(allocator, &tmp, data.items, sql, .{ .threads = 1 });
    defer allocator.free(seq);
    const seq_scalar = try runQueryForTestOpts(allocator, &tmp, data.items, scalar_sql, .{ .threads = 1 });
    defer allocator.free(seq_scalar);
    try std.testing.expect(std.mem.indexOf(u8, seq, "g3,") != null);

    for ([_]usize{ 2, 3, 7 }) |threads| {
        const par = try runQueryForTestOpts(allocator, &tmp, data.items, sql, .{ .threads = threads });
        defer allocator.free(par);
        try std.testing.expectEqualStrings(seq, par);
        const par_scalar = try runQueryForTestOpts(allocator, &tmp, data.items, scalar_sql, .{ .threads = threads });
        defer allocator.free(par_scalar);
        try std.testing.expectEqualStrings(seq_scalar, par_scalar);
    }
}

test "VARIANCE / STDDEV: bare defaults to sample, _POP stays population (#110)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // x = {2,4,4,4,5,5,7,9}: n=8, mean 5, population variance 4, stddev 2.
    // Sample variance = 4 * 8/7 ≈ 4.5714, sample stddev ≈ 2.1381.
    const data = "x\n2\n4\n4\n4\n5\n5\n7\n9\n";

    const out_pop = try runQueryForTest(allocator, &tmp, data, "SELECT VAR_POP(x) AS v, STDDEV_POP(x) AS s FROM '{s}'");
    defer allocator.free(out_pop);
    try std.testing.expect(std.mem.indexOf(u8, out_pop, "4,2") != null);

    const out_bare = try runQueryForTest(allocator, &tmp, data, "SELECT VARIANCE(x) AS v, STDDEV(x) AS s FROM '{s}'");
    defer allocator.free(out_bare);
    try std.testing.expect(std.mem.indexOf(u8, out_bare, "4.571428") != null);
    try std.testing.expect(std.mem.indexOf(u8, out_bare, "2.1380") != null);

    const out_samp = try runQueryForTest(allocator, &tmp, data, "SELECT VAR_SAMP(x) AS v, STDDEV_SAMP(x) AS s FROM '{s}'");
    defer allocator.free(out_samp);
    try std.testing.expect(std.mem.indexOf(u8, out_samp, "4.571428") != null);
    try std.testing.expect(std.mem.indexOf(u8, out_samp, "2.1380") != null);
}

test "VARIANCE / STDDEV: large-magnitude values keep their precision (#190)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Three consecutive integers have a sample variance of exactly 1 at any
    // magnitude. The old sum-of-squares formula computed sum_sq/n - mean*mean,
    // two large and nearly equal terms, and at 1e9 the subtraction cancelled
    // the whole answer away and returned 0.
    const big = "x\n1000000000\n1000000001\n1000000002\n";
    const out_big = try runQueryForTest(allocator, &tmp, big, "SELECT VARIANCE(x) AS v, STDDEV(x) AS s FROM '{s}'");
    defer allocator.free(out_big);
    try std.testing.expect(std.mem.indexOf(u8, out_big, "1,1") != null);

    // Unix timestamps one second apart: 10 rows, sample variance 9.1666...
    const ts = "t\n1727000000\n1727000001\n1727000002\n1727000003\n1727000004\n" ++
        "1727000005\n1727000006\n1727000007\n1727000008\n1727000009\n";
    const out_ts = try runQueryForTest(allocator, &tmp, ts, "SELECT VARIANCE(t) AS v FROM '{s}'");
    defer allocator.free(out_ts);
    try std.testing.expect(std.mem.indexOf(u8, out_ts, "9.16666") != null);
}

test "VARIANCE / STDDEV: sample is undefined (empty) for a single-row group" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "g,v\nA,5\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT STDDEV(v) AS s FROM '{s}'");
    defer allocator.free(out);
    // An empty value, written "" because it is the only column (a blank
    // line would be skipped by CSV readers).
    try std.testing.expectEqualStrings("s\n\"\"\n", out);
}

test "SUM / AVG: result does not depend on --threads (#185)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Above the 10 MB threshold so the parallel scan is used. Amounts are exact
    // cents, so the true group totals are known integers: with a plain f64 `+=`
    // the parallel merge adds them in a different order from the sequential
    // scan and the last digits differ (e.g. 124997499.99999999 vs 124997500).
    const n_rows: usize = 700_000;
    const n_groups = 4;
    var cents = [_]u64{0} ** n_groups;
    var counts = [_]u64{0} ** n_groups;
    var data = std.ArrayList(u8){};
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "id,g,x\n");
    var line: [64]u8 = undefined;
    for (0..n_rows) |i| {
        const c: u64 = (i * 37) % 100_000;
        const g = i % n_groups;
        cents[g] += c;
        counts[g] += 1;
        const row = try std.fmt.bufPrint(&line, "{d},g{d},{d}.{d:0>2}\n", .{ i, g, c / 100, c % 100 });
        try data.appendSlice(allocator, row);
    }
    try std.testing.expect(data.items.len > 10 * 1024 * 1024);

    const sql = "SELECT g, SUM(x), AVG(x) FROM '{s}' GROUP BY g ORDER BY g";
    const scalar_sql = "SELECT SUM(x), AVG(x) FROM '{s}'";

    const seq = try runQueryForTestOpts(allocator, &tmp, data.items, sql, .{ .threads = 1 });
    defer allocator.free(seq);
    const seq_scalar = try runQueryForTestOpts(allocator, &tmp, data.items, scalar_sql, .{ .threads = 1 });
    defer allocator.free(seq_scalar);

    // The sequential answer must itself be the correctly rounded total.
    var expected = std.ArrayList(u8){};
    defer expected.deinit(allocator);
    try expected.appendSlice(allocator, "g,SUM(x),AVG(x)\n");
    for (0..n_groups) |g| {
        const total = @as(f64, @floatFromInt(cents[g])) / 100.0;
        const sum_s = try formatF64(allocator, total);
        defer allocator.free(sum_s);
        const avg_s = try formatF64(allocator, total / @as(f64, @floatFromInt(counts[g])));
        defer allocator.free(avg_s);
        try expected.writer(allocator).print("g{d},{s},{s}\n", .{ g, sum_s, avg_s });
    }
    try std.testing.expectEqualStrings(expected.items, seq);

    for ([_]usize{ 2, 3, 4, 7 }) |threads| {
        const par = try runQueryForTestOpts(allocator, &tmp, data.items, sql, .{ .threads = threads });
        defer allocator.free(par);
        try std.testing.expectEqualStrings(seq, par);

        const par_scalar = try runQueryForTestOpts(allocator, &tmp, data.items, scalar_sql, .{ .threads = threads });
        defer allocator.free(par_scalar);
        try std.testing.expectEqualStrings(seq_scalar, par_scalar);
    }
}

test "--no-input-header: first row is data, columns named c1..cN" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // No header row. 3 data rows.
    const data = "1,green,10\n2,yellow,20\n3,green,30\n";
    {
        const f = try tmp.dir.createFile("h.csv", .{});
        defer f.close();
        try f.writeAll(data);
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("h.csv", &path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT c2, COUNT(*) FROM '{s}' GROUP BY c2", .{path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{ .no_input_header = true });

    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    // Header uses synthesized name c2; row 0 counted (green=2, not 1).
    try std.testing.expect(std.mem.indexOf(u8, out, "c2") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "green,2") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "yellow,1") != null);
}

test "--no-input-header works with JOIN (c1..cN on both tables)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const a = try tmp.dir.createFile("a.csv", .{});
        try a.writeAll("1,alice\n2,bob\n3,carol\n");
        a.close();
        const b = try tmp.dir.createFile("b.csv", .{});
        try b.writeAll("1,NYC\n2,LA\n");
        b.close();
    }
    var ab: [std.fs.max_path_bytes]u8 = undefined;
    var bb: [std.fs.max_path_bytes]u8 = undefined;
    const ap = try tmp.dir.realpath("a.csv", &ab);
    const bp = try tmp.dir.realpath("b.csv", &bb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT a.c2, b.c2 FROM '{s}' a JOIN '{s}' b ON a.c1 = b.c1", .{ ap, bp });
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{ .no_input_header = true });

    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);
    // row 0 counted as data on both sides; inner join keeps matches only
    try std.testing.expect(std.mem.indexOf(u8, out, "alice,NYC") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "bob,LA") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "carol") == null);
}

test "LEFT JOIN keeps unmatched left rows with empty right columns" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "e.csv", .data = "id,name,dept\n1,ann,10\n2,bob,99\n" });
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "dept,dname\n10,eng\n" });
    var eb: [std.fs.max_path_bytes]u8 = undefined;
    var db: [std.fs.max_path_bytes]u8 = undefined;
    const ep = try tmp.dir.realpath("e.csv", &eb);
    const dp = try tmp.dir.realpath("d.csv", &db);

    const sql = try std.fmt.allocPrint(allocator, "SELECT e.name, d.dname FROM '{s}' e LEFT JOIN '{s}' d ON e.dept = d.dept", .{ ep, dp });
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);
    try std.testing.expectEqualStrings("name,dname\nann,eng\nbob,\n", out);
}

test "--max-join-rows: a JOIN past the cap errors, at the cap it runs (#310)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // 3 x 3 rows on one key: 9 joined rows.
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "id,k\n1,a\n2,a\n3,a\n" });
    var sb: [std.fs.max_path_bytes]u8 = undefined;
    const sp = try tmp.dir.realpath("s.csv", &sb);
    for ([_][]const u8{ "SELECT x.id FROM '{s}' x JOIN '{s}' y ON x.k = y.k", "SELECT COUNT(*) FROM '{s}' x JOIN '{s}' y ON x.k = y.k" }) |fmt| {
        const sql = try std.fmt.allocPrint(allocator, "{s}", .{fmt});
        defer allocator.free(sql);
        const full = try std.mem.replaceOwned(u8, allocator, sql, "{s}", sp);
        defer allocator.free(full);
        var query = try parser.parse(allocator, full);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
        defer out_file.close();
        try std.testing.expectError(error.JoinRowLimit, execute(allocator, query, out_file, .{ .max_join_rows = 8 }));
        try execute(allocator, query, out_file, .{ .max_join_rows = 9 });
    }
}

test "nameHoldsDenied: exact, whole word inside a longer header, not a substring" {
    const deny = [_][]const u8{ "ssn", "Total Sales" };
    for ([_][]const u8{ "ssn", "SSN", "id;ssn", "id;ssn;dept", "\xc2\xa0ssn", "employee ssn", "ssn\ttag", "total sales" }) |h|
        try std.testing.expect(nameHoldsDenied(h, &deny));
    for ([_][]const u8{ "ssn_hash", "hasssn", "ssn2", "id", "", "total" }) |h|
        try std.testing.expect(!nameHoldsDenied(h, &deny));
}

test "deny-columns: SELECT * hides a denied name inside a misparsed header, and refuses header-less input" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const deny = options_mod.Options{ .deny_columns = &.{"ssn"} };
    // Semicolon file read as comma CSV: the only column is "id;ssn".
    try std.testing.expectError(error.DeniedColumn, runQueryForTestOpts(allocator, &tmp, "id;ssn\n1;111-11-1111\n", "SELECT * FROM '{s}'", deny));
    // Non-breaking space in front of the name.
    const out = try runQueryForTestOpts(allocator, &tmp, "id,\xc2\xa0ssn\n1,111-11-1111\n", "SELECT * FROM '{s}'", deny);
    defer allocator.free(out);
    try std.testing.expectEqualStrings("id\n1\n", out);
    var no_hdr = deny;
    no_hdr.no_input_header = true;
    try std.testing.expectError(error.DeniedColumn, runQueryForTestOpts(allocator, &tmp, "id,ssn\n1,111-11-1111\n", "SELECT c2 FROM '{s}'", no_hdr));
}

test "ensurePathAllowed confines file access to --root trees" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("data.csv", .{});
        f.close();
    }
    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try tmp.dir.realpath(".", &root_buf);
    const roots = [_][]const u8{root};

    var in_buf: [std.fs.max_path_bytes]u8 = undefined;
    const inside = try tmp.dir.realpath("data.csv", &in_buf);

    // Inside the root: allowed.
    try ensurePathAllowed(allocator, inside, &roots);
    // Empty roots: unrestricted (backwards compatible).
    try ensurePathAllowed(allocator, "/etc/hosts", &.{});
    // Outside the root: rejected.
    try std.testing.expectError(error.PathOutsideAllowedRoot, ensurePathAllowed(allocator, "/etc/hosts", &roots));
    // Traversal escape (realpath collapses `..`): rejected.
    const escape = try std.fmt.allocPrint(allocator, "{s}/../../../etc/hosts", .{root});
    defer allocator.free(escape);
    try std.testing.expectError(error.PathOutsideAllowedRoot, ensurePathAllowed(allocator, escape, &roots));
    // Root "/" (the --mcp opt-out) contains everything.
    if (builtin.os.tag != .windows) try ensurePathAllowed(allocator, inside, &.{"/"});
}

test "DATE_PART('year', col) rewrites to STRFTIME and groups by year" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data = "d\n2008-01-15 10:00:00\n2009-06-01 12:00:00\n2008-12-31 23:59:59\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT DATE_PART('year', d) AS y, COUNT(*) AS c FROM '{s}' GROUP BY y ORDER BY y ASC");
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("2008,2", lines.next().?);
    try std.testing.expectEqualStrings("2009,1", lines.next().?);
}

test "GROUP BY basic: unique values per group" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,department\nAlice,Engineering\nBob,Marketing\nCarol,Engineering\nDave,Marketing\nEve,Sales\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT department FROM '{s}' GROUP BY department", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Header + 3 unique departments
    const trimmed = std.mem.trim(u8, output, "\n");
    var line_count: usize = 0;
    var lines = std.mem.splitScalar(u8, trimmed, '\n');
    while (lines.next()) |_| line_count += 1;
    try std.testing.expectEqual(@as(usize, 4), line_count); // header + 3 groups
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "department"));
}

test "GROUP BY with COUNT(*)" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,department\nAlice,Engineering\nBob,Marketing\nCarol,Engineering\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT department, COUNT(*) FROM '{s}' GROUP BY department", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Should have header + 2 groups
    const trimmed = std.mem.trim(u8, output, "\n");
    var line_count: usize = 0;
    var lines = std.mem.splitScalar(u8, trimmed, '\n');
    while (lines.next()) |_| line_count += 1;
    try std.testing.expectEqual(@as(usize, 3), line_count); // header + 2 groups

    // Engineering appears twice so count should be 2; Marketing once so count is 1.
    // Output is sorted: Engineering row comes first (alphabetically).
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Engineering,2"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Marketing,1"));
}

test "GROUP BY with WHERE clause" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age,department\nAlice,30,Engineering\nBob,22,Marketing\nCarol,35,Engineering\nDave,20,Marketing\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT department FROM '{s}' WHERE age > 25 GROUP BY department", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Alice(30) and Carol(35) → only Engineering survives the WHERE filter
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Engineering"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, output, 1, "Marketing"));
}

test "GROUP BY with LIMIT" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,department\nAlice,Engineering\nBob,Marketing\nCarol,Sales\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT department FROM '{s}' GROUP BY department LIMIT 2", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // header + at most 2 groups (sorted: Engineering, Marketing — Sales excluded by LIMIT)
    const trimmed = std.mem.trim(u8, output, "\n");
    var line_count: usize = 0;
    var lines = std.mem.splitScalar(u8, trimmed, '\n');
    while (lines.next()) |_| line_count += 1;
    try std.testing.expectEqual(@as(usize, 3), line_count); // header + 2 groups (LIMIT 2)
}

test "DISTINCT basic: deduplicates repeated values" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,department\nAlice,Engineering\nBob,Marketing\nCarol,Engineering\nDave,Marketing\nEve,Sales\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT DISTINCT department FROM '{s}'", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    try std.testing.expect(query.distinct);

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Should have header + 3 unique departments (Engineering, Marketing, Sales)
    const trimmed_out = std.mem.trim(u8, output, "\n");
    var lc: usize = 0;
    var ls = std.mem.splitScalar(u8, trimmed_out, '\n');
    while (ls.next()) |_| lc += 1;
    try std.testing.expectEqual(@as(usize, 4), lc); // header + 3 unique values

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Engineering"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Marketing"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Sales"));
    // Each value should appear exactly once
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, output, "Engineering"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, output, "Marketing"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, output, "Sales"));
}

test "DISTINCT with WHERE: deduplicates filtered rows" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age,department\nAlice,30,Engineering\nBob,22,Marketing\nCarol,35,Engineering\nDave,20,Marketing\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT DISTINCT department FROM '{s}' WHERE age > 25", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // age > 25: Alice(30)→Engineering, Carol(35)→Engineering → only 1 unique dept
    const trimmed_out = std.mem.trim(u8, output, "\n");
    var lc: usize = 0;
    var ls = std.mem.splitScalar(u8, trimmed_out, '\n');
    while (ls.next()) |_| lc += 1;
    try std.testing.expectEqual(@as(usize, 2), lc); // header + 1 unique department
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, output, "Engineering"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, output, 1, "Marketing"));
}

test "DISTINCT star: deduplicates full rows" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "city,country\nParis,France\nBerlin,Germany\nParis,France\nTokyo,Japan\nBerlin,Germany\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT DISTINCT * FROM '{s}'", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // 5 rows but only 3 unique (Paris/France ×2, Berlin/Germany ×2, Tokyo/Japan ×1)
    const trimmed_out = std.mem.trim(u8, output, "\n");
    var lc: usize = 0;
    var ls = std.mem.splitScalar(u8, trimmed_out, '\n');
    while (ls.next()) |_| lc += 1;
    try std.testing.expectEqual(@as(usize, 4), lc); // header + 3 unique rows
}

test "DISTINCT with LIMIT: returns limited unique rows" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,department\nAlice,Engineering\nBob,Marketing\nCarol,Engineering\nDave,Sales\nEve,Marketing\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT DISTINCT department FROM '{s}' LIMIT 2", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    const trimmed_out = std.mem.trim(u8, output, "\n");
    var lc: usize = 0;
    var ls = std.mem.splitScalar(u8, trimmed_out, '\n');
    while (ls.next()) |_| lc += 1;
    try std.testing.expectEqual(@as(usize, 3), lc); // header + LIMIT(2) unique rows
}

test "COUNT(*) with GROUP BY: counts per group" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,department\nAlice,Engineering\nBob,Marketing\nCarol,Engineering\nDave,Marketing\nEve,Sales\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT department, COUNT(*) FROM '{s}' GROUP BY department", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Engineering,2"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Marketing,2"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Sales,1"));
}

test "ORDER BY a column not in the SELECT list sorts by the raw source column (#117)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("people.csv", .{});
        defer f.close();
        try f.writeAll("name,salary\ncarol,50000\nalice,90000\nbob,70000\n");
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("people.csv", &path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT name FROM '{s}' ORDER BY salary", .{path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    try std.testing.expectEqualStrings("name\ncarol\nbob\nalice\n", out);
}

test "COUNT(*) with WHERE and GROUP BY" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age,department\nAlice,30,Engineering\nBob,22,Marketing\nCarol,35,Engineering\nDave,20,Marketing\nEve,28,Sales\n";

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT department, COUNT(*) FROM '{s}' WHERE age > 25 GROUP BY department", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // age > 25: Alice(30)→Eng, Carol(35)→Eng, Eve(28)→Sales
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Engineering,2"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "Sales,1"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, output, 1, "Marketing"));
}

test "scalar COUNT(*): counts all rows" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,30\nBob,22\nCarol,35\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT COUNT(*) FROM '{s}'", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "COUNT(*)"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "3"));
}

test "scalar SUM/AVG/MIN/MAX: correct values" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,salary,age\nAlice,60000,30\nBob,40000,22\nCarol,50000,35\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT SUM(salary), MIN(age), MAX(age) FROM '{s}'",
        .{in_path},
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // SUM(salary) = 150000, MIN(age) = 22, MAX(age) = 35
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "150000"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "22"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "35"));
    // Integer SUM should not have .00
    try std.testing.expect(!std.mem.containsAtLeast(u8, output, 1, "150000."));
}

test "scalar COUNT(*) with WHERE filter" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,30\nBob,22\nCarol,35\nDave,25\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT COUNT(*) FROM '{s}' WHERE age > 25", .{in_path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // age > 25: Alice(30), Carol(35) → 2 rows
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "2"));
    // Should NOT count rows where age <= 25
    const trimmed = std.mem.trim(u8, output, "\n");
    var lines = std.mem.splitScalar(u8, trimmed, '\n');
    _ = lines.next(); // skip header
    const data_line = lines.next() orelse "";
    try std.testing.expectEqualStrings("2", std.mem.trim(u8, data_line, "\r"));
}

test "scalar aggregate with missing column returns ColumnNotFound" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,30\nBob,22\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT SUM(missing) FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{});
    defer out_file.close();

    try std.testing.expectError(error.ColumnNotFound, execute(allocator, query, out_file, .{}));
}

test "mixed scalar aggregate and regular column requires GROUP BY" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,30\nBob,22\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT name, COUNT(*) FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{});
    defer out_file.close();

    try std.testing.expectError(error.MixedAggregateAndNonAggregateSelect, execute(allocator, query, out_file, .{}));
}

test "DISTINCT with scalar aggregate follows scalar path" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,30\nBob,22\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT DISTINCT COUNT(*) FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "COUNT(*)"));
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "2"));
}

test "JSON output: basic SELECT produces JSON array" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,35\nBob,42\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT name, age FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.json", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{ .format = .json });

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    const expected =
        \\[
        \\{"name":"Alice","age":35},
        \\{"name":"Bob","age":42}
        \\]
        \\
    ;
    try std.testing.expectEqualStrings(expected, output);
}

test "JSONL output: basic SELECT produces newline-delimited JSON" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,35\nBob,42\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT name, age FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output.jsonl", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{ .format = .jsonl });

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    const expected = "{\"name\":\"Alice\",\"age\":35}\n{\"name\":\"Bob\",\"age\":42}\n";
    try std.testing.expectEqualStrings(expected, output);
}

test "JSON output: WHERE clause filters rows" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,35\nBob,42\nCarol,28\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT name, age FROM '{s}' WHERE age > 30", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output_where.json", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{ .format = .json });

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Only Alice (35) and Bob (42) match age > 30
    const expected =
        \\[
        \\{"name":"Alice","age":35},
        \\{"name":"Bob","age":42}
        \\]
        \\
    ;
    try std.testing.expectEqualStrings(expected, output);
}

test "JSON output: escapes special characters in field values" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // CSV field value contains a literal double-quote via RFC 4180 escaping ("")
    const csv_content = "id,note\n1,\"say \"\"hi\"\"\"\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT id, note FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output_escape.jsonl", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{ .format = .jsonl });

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // The note value `say "hi"` must be JSON-escaped to `say \"hi\"`
    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "\\\"hi\\\""));
}

test "JSON output: ORDER BY path escapes control characters" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "id,note\n2,\"ok\"\n1,\"has\x0Cff\"\n";
    {
        const f = try tmp.dir.createFile("input_order_by_control.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input_order_by_control.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT id, note FROM '{s}' ORDER BY id ASC", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output_order_by_control.jsonl", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{ .format = .jsonl });

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expect(std.mem.containsAtLeast(u8, output, 1, "\\u000C"));
}

test "JSON output: CSV mode still produces CSV-compatible output" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const csv_content = "name,age\nAlice,35\nBob,42\n";
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(csv_content);
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT name, age FROM '{s}'", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("output_csv_compat.csv", .{ .read = true });
    defer out_file.close();

    // Default format is CSV - must produce identical output to old CsvWriter behaviour
    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expectEqualStrings("name,age\nAlice,35\nBob,42\n", output);
}

// --- JOIN integration tests ---

test "INNER JOIN: basic two-file join" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // left: employees
    {
        const f = try tmp.dir.createFile("emp.csv", .{});
        defer f.close();
        try f.writeAll("id,name,dept_id\n1,Alice,10\n2,Bob,20\n3,Carol,10\n");
    }
    // right: departments
    {
        const f = try tmp.dir.createFile("dept.csv", .{});
        defer f.close();
        try f.writeAll("id,dept_name\n10,Engineering\n20,Marketing\n");
    }

    var emp_buf: [std.fs.max_path_bytes]u8 = undefined;
    var dept_buf: [std.fs.max_path_bytes]u8 = undefined;
    const emp_path = try tmp.dir.realpath("emp.csv", &emp_buf);
    const dept_path = try tmp.dir.realpath("dept.csv", &dept_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT a.name, b.dept_name FROM '{s}' a INNER JOIN '{s}' b ON a.dept_id = b.id",
        .{ emp_path, dept_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("join_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Alice → Engineering, Bob → Marketing, Carol → Engineering (order matches left table)
    try std.testing.expectEqualStrings(
        "name,dept_name\nAlice,Engineering\nBob,Marketing\nCarol,Engineering\n",
        output,
    );
}

test "INNER JOIN with WHERE clause" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("emp.csv", .{});
        defer f.close();
        try f.writeAll("id,name,dept_id\n1,Alice,10\n2,Bob,20\n3,Carol,10\n");
    }
    {
        const f = try tmp.dir.createFile("dept.csv", .{});
        defer f.close();
        try f.writeAll("id,dept_name\n10,Engineering\n20,Marketing\n");
    }

    var emp_buf: [std.fs.max_path_bytes]u8 = undefined;
    var dept_buf: [std.fs.max_path_bytes]u8 = undefined;
    const emp_path = try tmp.dir.realpath("emp.csv", &emp_buf);
    const dept_path = try tmp.dir.realpath("dept.csv", &dept_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT a.name, b.dept_name FROM '{s}' a JOIN '{s}' b ON a.dept_id = b.id WHERE b.dept_name = 'Engineering'",
        .{ emp_path, dept_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("join_where_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expectEqualStrings(
        "name,dept_name\nAlice,Engineering\nCarol,Engineering\n",
        output,
    );
}

test "INNER JOIN SELECT *: all columns from both tables" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("l.csv", .{});
        defer f.close();
        try f.writeAll("id,val\n1,aaa\n2,bbb\n");
    }
    {
        const f = try tmp.dir.createFile("r.csv", .{});
        defer f.close();
        try f.writeAll("fk,extra\n1,xxx\n2,yyy\n");
    }

    var lb: [std.fs.max_path_bytes]u8 = undefined;
    var rb: [std.fs.max_path_bytes]u8 = undefined;
    const lp = try tmp.dir.realpath("l.csv", &lb);
    const rp = try tmp.dir.realpath("r.csv", &rb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT * FROM '{s}' l JOIN '{s}' r ON l.id = r.fk",
        .{ lp, rp },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("join_star_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expectEqualStrings(
        "id,val,fk,extra\n1,aaa,1,xxx\n2,bbb,2,yyy\n",
        output,
    );
}

test "INNER JOIN with LIMIT" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("emp.csv", .{});
        defer f.close();
        try f.writeAll("id,name,dept_id\n1,Alice,10\n2,Bob,20\n3,Carol,10\n");
    }
    {
        const f = try tmp.dir.createFile("dept.csv", .{});
        defer f.close();
        try f.writeAll("id,dept_name\n10,Engineering\n20,Marketing\n");
    }

    var emp_buf: [std.fs.max_path_bytes]u8 = undefined;
    var dept_buf: [std.fs.max_path_bytes]u8 = undefined;
    const emp_path = try tmp.dir.realpath("emp.csv", &emp_buf);
    const dept_path = try tmp.dir.realpath("dept.csv", &dept_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT a.name FROM '{s}' a JOIN '{s}' b ON a.dept_id = b.id LIMIT 1",
        .{ emp_path, dept_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("join_limit_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expectEqualStrings("name\nAlice\n", output);
}

test "INNER JOIN chained: three tables" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // employees: id, name, dept_id
    {
        const f = try tmp.dir.createFile("emp.csv", .{});
        defer f.close();
        try f.writeAll("id,name,dept_id\n1,Alice,10\n2,Bob,20\n3,Carol,10\n");
    }
    // departments: id, dept_name, region_id
    {
        const f = try tmp.dir.createFile("dept.csv", .{});
        defer f.close();
        try f.writeAll("id,dept_name,region_id\n10,Engineering,100\n20,Marketing,200\n");
    }
    // regions: id, region_name
    {
        const f = try tmp.dir.createFile("region.csv", .{});
        defer f.close();
        try f.writeAll("id,region_name\n100,West\n200,East\n");
    }

    var emp_buf: [std.fs.max_path_bytes]u8 = undefined;
    var dept_buf: [std.fs.max_path_bytes]u8 = undefined;
    var reg_buf: [std.fs.max_path_bytes]u8 = undefined;
    const emp_path = try tmp.dir.realpath("emp.csv", &emp_buf);
    const dept_path = try tmp.dir.realpath("dept.csv", &dept_buf);
    const reg_path = try tmp.dir.realpath("region.csv", &reg_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT a.name, b.dept_name, c.region_name FROM '{s}' a " ++
            "JOIN '{s}' b ON a.dept_id = b.id " ++
            "JOIN '{s}' c ON b.region_id = c.id",
        .{ emp_path, dept_path, reg_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("join3_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    // Alice → Engineering → West
    // Bob   → Marketing   → East
    // Carol → Engineering → West
    try std.testing.expectEqualStrings(
        "name,dept_name,region_name\nAlice,Engineering,West\nBob,Marketing,East\nCarol,Engineering,West\n",
        output,
    );
}

test "INNER JOIN chained: WHERE on third table" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("emp.csv", .{});
        defer f.close();
        try f.writeAll("id,name,dept_id\n1,Alice,10\n2,Bob,20\n3,Carol,10\n");
    }
    {
        const f = try tmp.dir.createFile("dept.csv", .{});
        defer f.close();
        try f.writeAll("id,dept_name,region_id\n10,Engineering,100\n20,Marketing,200\n");
    }
    {
        const f = try tmp.dir.createFile("region.csv", .{});
        defer f.close();
        try f.writeAll("id,region_name\n100,West\n200,East\n");
    }

    var emp_buf: [std.fs.max_path_bytes]u8 = undefined;
    var dept_buf: [std.fs.max_path_bytes]u8 = undefined;
    var reg_buf: [std.fs.max_path_bytes]u8 = undefined;
    const emp_path = try tmp.dir.realpath("emp.csv", &emp_buf);
    const dept_path = try tmp.dir.realpath("dept.csv", &dept_buf);
    const reg_path = try tmp.dir.realpath("region.csv", &reg_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT a.name FROM '{s}' a " ++
            "JOIN '{s}' b ON a.dept_id = b.id " ++
            "JOIN '{s}' c ON b.region_id = c.id WHERE c.region_name = 'West'",
        .{ emp_path, dept_path, reg_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try std.testing.expectEqual(@as(usize, 2), query.joins.len);

    const out_file = try tmp.dir.createFile("join3_where_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(output);

    try std.testing.expectEqualStrings("name\nAlice\nCarol\n", output);
}

test "INNER JOIN: ambiguous unqualified column returns AmbiguousColumnReference" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Both tables have a column named "id" — SELECT id (unqualified) must error.
    {
        const f = try tmp.dir.createFile("left.csv", .{});
        defer f.close();
        try f.writeAll("id,name\n1,Alice\n2,Bob\n");
    }
    {
        const f = try tmp.dir.createFile("right.csv", .{});
        defer f.close();
        try f.writeAll("id,dept\n1,Engineering\n2,Marketing\n");
    }

    var left_buf: [std.fs.max_path_bytes]u8 = undefined;
    var right_buf: [std.fs.max_path_bytes]u8 = undefined;
    const left_path = try tmp.dir.realpath("left.csv", &left_buf);
    const right_path = try tmp.dir.realpath("right.csv", &right_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' a JOIN '{s}' b ON a.id = b.id",
        .{ left_path, right_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("ambig_out.csv", .{});
    defer out_file.close();

    try std.testing.expectError(error.AmbiguousColumnReference, execute(allocator, query, out_file, .{}));
}

// Regression test: Bug 1 — SELECT b.id must return b's values, not a's.
// When both tables share a bare column name ("id"), the old first-hit getOrPut in col_map
// mapped b.id → a's column index.  alias_ranges-based registration fixes this.
test "INNER JOIN: qualified SELECT on shared column name returns correct table's values" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // a: id,link   – id = 1,2
    {
        const f = try tmp.dir.createFile("a.csv", .{});
        defer f.close();
        try f.writeAll("id,link\n1,X\n2,Y\n");
    }
    // b: link,id   – id = 10,20  (both tables have "id")
    {
        const f = try tmp.dir.createFile("b.csv", .{});
        defer f.close();
        try f.writeAll("link,id\nX,10\nY,20\n");
    }

    var a_buf: [std.fs.max_path_bytes]u8 = undefined;
    var b_buf: [std.fs.max_path_bytes]u8 = undefined;
    const a_path = try tmp.dir.realpath("a.csv", &a_buf);
    const b_path = try tmp.dir.realpath("b.csv", &b_buf);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT b.id FROM '{s}' a JOIN '{s}' b ON a.link = b.link",
        .{ a_path, b_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("bug1_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 4096);
    defer allocator.free(output);

    // Must return b's id values (10, 20), NOT a's id values (1, 2).
    try std.testing.expectEqualStrings("id\n10\n20\n", output);
}

// Regression test: Bug 2 — ON a.id = c.id must probe using a's column index, not b's.
// The old parser stripped alias prefixes (a.id → id) and the engine lmap used put()
// (overwrite), so the last-appended table's bare "id" won.  Preserving full qualified
// names in the parser and building lmap from alias_ranges fixes this.
test "INNER JOIN chained: ON clause uses correct table for join key when column names clash" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // a: id,name
    {
        const f = try tmp.dir.createFile("a.csv", .{});
        defer f.close();
        try f.writeAll("id,name\n1,Alice\n2,Bob\n");
    }
    // b: a_id,id,dept  – b.id = 100,200 (different from a.id = 1,2)
    {
        const f = try tmp.dir.createFile("b.csv", .{});
        defer f.close();
        try f.writeAll("a_id,id,dept\n1,100,Eng\n2,200,Mkt\n");
    }
    // c: id,region  – c.id = 1,2 (matches a.id, NOT b.id)
    {
        const f = try tmp.dir.createFile("c.csv", .{});
        defer f.close();
        try f.writeAll("id,region\n1,West\n2,East\n");
    }

    var a_buf: [std.fs.max_path_bytes]u8 = undefined;
    var b_buf: [std.fs.max_path_bytes]u8 = undefined;
    var c_buf: [std.fs.max_path_bytes]u8 = undefined;
    const a_path = try tmp.dir.realpath("a.csv", &a_buf);
    const b_path = try tmp.dir.realpath("b.csv", &b_buf);
    const c_path = try tmp.dir.realpath("c.csv", &c_buf);

    // Second join: ON a.id = c.id — must use a's id (1,2), not b's id (100,200).
    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT a.name, c.region FROM '{s}' a " ++
            "JOIN '{s}' b ON a.id = b.a_id " ++
            "JOIN '{s}' c ON a.id = c.id",
        .{ a_path, b_path, c_path },
    );
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("bug2_out.csv", .{ .read = true });
    defer out_file.close();

    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const output = try out_file.readToEndAlloc(allocator, 4096);
    defer allocator.free(output);

    // If Bug 2 exists: engine probes c using b.id (100,200) instead of a.id (1,2) → 0 rows.
    // Correct:  Alice → West, Bob → East.
    try std.testing.expectEqualStrings("name,region\nAlice,West\nBob,East\n", output);
}

// Regression: unknown qualified alias in SELECT must return ColumnNotFound, not silently
// fall back to bare-name lookup (e.g. SELECT z.id must not resolve as SELECT id).
test "INNER JOIN: unknown alias in SELECT returns ColumnNotFound" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("left.csv", .{});
        defer f.close();
        try f.writeAll("id,name\n1,Alice\n2,Bob\n");
    }
    {
        const f = try tmp.dir.createFile("right.csv", .{});
        defer f.close();
        try f.writeAll("id,dept\n1,Eng\n2,Mkt\n");
    }

    var lb: [std.fs.max_path_bytes]u8 = undefined;
    var rb: [std.fs.max_path_bytes]u8 = undefined;
    const lp = try tmp.dir.realpath("left.csv", &lb);
    const rp = try tmp.dir.realpath("right.csv", &rb);

    // 'z' is not a registered alias — must error, not silently return a.id rows.
    const sql = try std.fmt.allocPrint(allocator, "SELECT z.id FROM '{s}' a JOIN '{s}' b ON a.id = b.id", .{ lp, rp });
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("unk_sel_out.csv", .{});
    defer out_file.close();

    try std.testing.expectError(error.ColumnNotFound, execute(allocator, query, out_file, .{}));
}

// Regression: unknown qualified alias in WHERE must return ColumnNotFound, not silently
// filter by the bare column (e.g. WHERE z.id = 1 must not behave as WHERE id = 1).
test "INNER JOIN: unknown alias in WHERE returns ColumnNotFound" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("left.csv", .{});
        defer f.close();
        try f.writeAll("id,name\n1,Alice\n2,Bob\n");
    }
    {
        const f = try tmp.dir.createFile("right.csv", .{});
        defer f.close();
        try f.writeAll("id,dept\n1,Eng\n2,Mkt\n");
    }

    var lb: [std.fs.max_path_bytes]u8 = undefined;
    var rb: [std.fs.max_path_bytes]u8 = undefined;
    const lp = try tmp.dir.realpath("left.csv", &lb);
    const rp = try tmp.dir.realpath("right.csv", &rb);

    // 'z' is not a registered alias — must error, not filter by bare 'id'.
    const sql = try std.fmt.allocPrint(allocator, "SELECT a.name FROM '{s}' a JOIN '{s}' b ON a.id = b.id WHERE z.id = 1", .{ lp, rp });
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("unk_whr_out.csv", .{});
    defer out_file.close();

    try std.testing.expectError(error.ColumnNotFound, execute(allocator, query, out_file, .{}));
}

// ── Scalar SELECT function tests ──────────────────────────────────────────────

test "UPPER: transforms column to uppercase" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\nAlice\nbob\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT UPPER(name) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "ALICE"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "BOB"));
}

test "LOWER: transforms column to lowercase" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\nALICE\nBOB\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT LOWER(name) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "alice"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "bob"));
}

test "TRIM: strips leading and trailing whitespace" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\n  hello  \n  world\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT TRIM(name) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "hello"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "world"));
    // whitespace must not surround the values in the output
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "  hello  "));
}

/// Redirects real stdin (fd 0) to `content` for the duration of `run`, then
/// restores the original fd — used to test the FROM '-' path in-process
/// without spawning the actual binary.
fn withStdinContent(content: []const u8, comptime run: anytype, args: anytype) !void {
    if (builtin.os.tag == .windows) return; // dup2/POSIX fds only; stdin path untested on Windows here.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("stdin_src", .{ .read = true });
    defer f.close();
    try f.writeAll(content);
    try f.seekTo(0);

    const saved_stdin = try std.posix.dup(std.posix.STDIN_FILENO);
    defer std.posix.close(saved_stdin);
    try std.posix.dup2(f.handle, std.posix.STDIN_FILENO);
    defer std.posix.dup2(saved_stdin, std.posix.STDIN_FILENO) catch {};

    try @call(.auto, run, args);
}

test "aggregates over stdin (FROM '-') now work via spool-to-memfd (#175)" {
    const allocator = std.testing.allocator;
    const Ctx = struct {
        fn go(alloc: Allocator) !void {
            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            var q = try parser.parse(alloc, "SELECT e, COUNT(*), SUM(e) FROM '-' GROUP BY e");
            defer q.deinit();

            const out = try tmp.dir.createFile("out.csv", .{ .read = true });
            defer out.close();
            try execute(alloc, q, out, .{});

            try out.seekTo(0);
            const data = try out.readToEndAlloc(alloc, 4096);
            defer alloc.free(data);
            try std.testing.expectEqualStrings(
                "e,COUNT(*),SUM(e)\n0,1,0\n1,1,1\n3,2,6\n",
                data,
            );
        }
    };
    try withStdinContent("id,e\n1,0\n2,1\n3,3\n4,3\n", Ctx.go, .{allocator});
}

test "plain SELECT/WHERE over stdin still streams (no aggregate, no spool)" {
    const allocator = std.testing.allocator;
    const Ctx = struct {
        fn go(alloc: Allocator) !void {
            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            var q = try parser.parse(alloc, "SELECT id FROM '-' WHERE e = 3");
            defer q.deinit();

            const out = try tmp.dir.createFile("out.csv", .{ .read = true });
            defer out.close();
            try execute(alloc, q, out, .{});

            try out.seekTo(0);
            const data = try out.readToEndAlloc(alloc, 4096);
            defer alloc.free(data);
            try std.testing.expectEqualStrings("id\n3\n4\n", data);
        }
    };
    try withStdinContent("id,e\n1,0\n2,1\n3,3\n4,3\n", Ctx.go, .{allocator});
}

test "REVERSE: reverses string values" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("word\nabc\nstressed\ncafé\n한글\n\" padded \"\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT REVERSE(word), REVERSE(UPPER(word)), TRIM(REVERSE(word)) FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expectEqualStrings(
        "REVERSE(word),REVERSE(UPPER(word)),TRIM(REVERSE(word))\n" ++
            "cba,CBA,cba\n" ++
            "desserts,DESSERTS,desserts\n" ++
            "éfac,éFAC,éfac\n" ++
            "글한,글한,글한\n" ++
            " deddap , DEDDAP ,deddap\n",
        data,
    );
}

test "CASE WHEN aggregate condition with nested scalar spec doesn't leak on column error (#173)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("dept,salary\nA,100\nB,200\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT dept, CASE WHEN AVG(nosuchcol) > 80000 THEN REVERSE(TRIM(dept)) ELSE 'low' END FROM '{s}' GROUP BY dept",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try std.testing.expectError(error.ColumnNotFound, execute(allocator, q, out, .{}));
}

test "CASE WHEN aggregate condition with literal THEN/ELSE doesn't leak when the aggregate's own column is missing (#173)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("dept,salary\nA,100\nB,200\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT dept, CASE WHEN AVG(nosuchcol) > 80000 THEN 'high' ELSE 'low' END FROM '{s}' GROUP BY dept",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try std.testing.expectError(error.ColumnNotFound, execute(allocator, q, out, .{}));
}

test "LENGTH: returns string length as integer" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\nAlice\nBo\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT LENGTH(name) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "5")); // len("Alice")
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2")); // len("Bo")
}

// #147 — LENGTH was the one scalar function that did not propagate NULL.
// An empty CSV field is csvql's NULL (that is what IS NULL, COUNT(col) and
// COALESCE all agree on), and every other scalar function already returns
// empty for it — UPPER, LOWER, TRIM, SUBSTR, REPLACE, ABS, SIGN, CEIL, FLOOR,
// ROUND, CAST. LENGTH alone measured the empty string and returned "0",
// turning a missing value into a real one.
test "LENGTH: empty field propagates NULL (empty), not 0 (#147)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("id,name\n1,Alice\n2,\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, LENGTH(name) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    // Row 1 keeps a real length; row 2's empty field stays empty, not "0".
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1,5"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2,\n"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "2,0"));
}

test "SUBSTR: extracts substring (1-based start index)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\nAlice\nBobby\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT SUBSTR(name,1,3) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Ali"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Bob"));
}

test "LPAD/RPAD: pads through the full query pipeline" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("code\nab\nxyz\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT LPAD(code,5,'0'), RPAD(code,5,'0') FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "000ab,ab000"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "00xyz,xyz00"));
}

test "LTRIM/RTRIM/LEFT/RIGHT: evaluate through the full query pipeline" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("v\n\"  padded  \"\nreport.csv\n\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT LTRIM(v) AS l, RTRIM(v) AS r, LEFT(v, 6) AS lf, RIGHT(v, 4) AS rt, " ++
            "RIGHT(v, -2) AS rn, UPPER(LTRIM(v)) AS u FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    const expected =
        "l,r,lf,rt,rn,u\n" ++
        "padded  ,  padded,  padd,ed  ,padded  ,PADDED  \n" ++
        "report.csv,report.csv,report,.csv,port.csv,REPORT.CSV\n" ++
        ",,,,,\n";
    try std.testing.expectEqualStrings(expected, data);
}

test "SQRT/POWER/LN/LOG/EXP/TRUNC: evaluate through the full query pipeline" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("v\n16\n-4\n\n0\nabc\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT SQRT(v), POWER(v,2) AS sq, LN(v), LOG(v), LOG(2,v), EXP(v), TRUNC(v) FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    const expected =
        "SQRT(v),sq,LN(v),LOG(v),\"LOG(2,v)\",EXP(v),TRUNC(v)\n" ++
        "4.0,256.0,2.772588722239781,1.2041199826559248,4.0,8886110.520507872,16.0\n" ++
        ",16.0,,,,0.01831563888873418,-4.0\n" ++
        ",,,,,,\n" ++
        "0.0,0.0,,,,1.0,0.0\n" ++
        "abc,abc,abc,abc,abc,abc,abc\n";
    try std.testing.expectEqualStrings(expected, data);
}

test "NULLIF/IFNULL: evaluate through the full query pipeline" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name,age,score\nAlice,30,-1\nBob,-1,\nCara,,7\nDan,30.0,0\nN/A,41,7\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT NULLIF(age, -1) AS a, NULLIF(age, 30) AS b, NULLIF(name, 'N/A') AS c, " ++
            "IFNULL(age, 0) AS d, IFNULL(score, 'none') AS e FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    const expected =
        "a,b,c,d,e\n" ++
        "30,,Alice,30,-1\n" ++
        ",-1,Bob,-1,none\n" ++
        ",,Cara,0,7\n" ++
        "30.0,,Dan,30.0,0\n" ++
        "41,41,,41,7\n";
    try std.testing.expectEqualStrings(expected, data);
}

test "NULLIF: wrong argument count is a query error" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("age\n1\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT NULLIF(age) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try std.testing.expectError(error.InvalidQuery, execute(allocator, q, out, .{}));
}

test "ABS: returns absolute value of negative numbers" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("n\n-42\n7\n-5\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT ABS(n) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "42"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "7"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "5"));
    // negative sign must be gone
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "-42"));
}

test "SIGN: returns -1, 0, or 1" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("n\n-42.5\n0\n7.25\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT SIGN(n) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expectEqualStrings("SIGN(n)\n-1\n0\n1\n", data);
}

test "CEIL: rounds up and emits .0 suffix" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("v\n42.3\n7.0\n-1.7\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT CEIL(v) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "43.0"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "7.0"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "-1.0"));
}

test "FLOOR: rounds down and emits .0 suffix" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("v\n42.9\n7.0\n-1.2\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT FLOOR(v) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "42.0"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "7.0"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "-2.0"));
}

test "MOD: returns remainder" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("n\n10\n9\n6\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT MOD(n,3) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1")); // 10 % 3 = 1
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "0")); // 9 % 3 = 0 and 6 % 3 = 0
}

test "COALESCE: returns fallback for empty field" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\n\nBob\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT COALESCE(name,'unknown') FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "unknown"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Bob"));
}

test "a query over several lines, with tabs, comments or no space around a bracket, is the same query" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "k,v,w\na,1,5\nb,2.55,6\na,4,7\nc,0,8\n";
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT k, v FROM '{s}' WHERE v > 1 AND w < 8 ORDER  BY v\tDESC", .want = "k,v\na,4\nb,2.55\n" },
        .{ .sql = "SELECT k, v\nFROM '{s}'\nWHERE v > 1\n  AND (k = 'a'\n   OR k = 'b')", .want = "k,v\nb,2.55\na,4\n" },
        .{ .sql = "-- by key, FROM 'x\nSELECT k, -- the key\n  COUNT(*)\tAS n, /* total */ SUM(v)\nAS s\nFROM '{s}'\nGROUP\nBY k\nHAVING COUNT(*)\n> 1", .want = "k,n,s\na,2,5\n" },
        .{ .sql = "SELECT k FROM'{s}'WHERE(k='a'OR k='b')AND NOT(v<2)ORDER BY v DESC", .want = "k\na\nb\n" },
        .{ .sql = "SELECT k FROM '{s}' WHERE k\nNOT\nIN('a','b')", .want = "k\nc\n" },
        .{ .sql = "SELECT CASE\nWHEN v > 1\nTHEN'x  y'\nELSE'n'\nEND\nAS c FROM '{s}' WHERE k = 'a'", .want = "c\nn\nx  y\n" },
        // Parentheses around one value or name.
        .{ .sql = "SELECT v FROM '{s}' WHERE v BETWEEN (1) AND (3)", .want = "v\n1\n2.55\n" },
        .{ .sql = "SELECT v FROM '{s}' WHERE (v) NOT BETWEEN (1) AND (3) AND (w) = (8)", .want = "v\n0\n" },
        // ORDER BY: a key with a comma in it, and one that is selected.
        .{ .sql = "SELECT k, ROUND(AVG(v), 1) AS r FROM '{s}' GROUP BY k ORDER BY round( AVG(v),1 ) DESC", .want = "k,r\nb,2.6\na,2.5\nc,0.0\n" },
        .{ .sql = "SELECT k, v*2 AS d FROM '{s}' ORDER BY v * 2 DESC LIMIT 2", .want = "k,d\na,8\nb,5.1\n" },
        .{ .sql = "SELECT UPPER(k) AS u, v FROM '{s}' ORDER BY UPPER(k), v DESC", .want = "u,v\nA,4\nA,1\nB,2.55\nC,0\n" },
    };
    for (cases) |c| {
        const out = try runQueryForTest(allocator, &tmp, data, c.sql);
        defer allocator.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("{s}\n", .{c.sql});
            return e;
        };
    }
}

test "CAST AS INTEGER keeps every digit, and what is past 64 bits as it is" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runQueryForTest(allocator, &tmp, "v\n9007199254740993\n-9223372036854775808\n99999999999999999999\n0042\n1.5e1\ninf\nnan\n", "SELECT CAST(v AS BIGINT) AS i FROM '{s}'");
    defer allocator.free(out);
    try std.testing.expectEqualStrings("i\n9007199254740993\n-9223372036854775808\n99999999999999999999\n42\n15\ninf\nnan\n", out);
}

test "CAST AS INT: truncates float to integer" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("v\n3.7\n-2.1\n5.0\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT CAST(v AS INT) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "3"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "-2"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "5"));
    // decimal form must not appear in the output
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "3.7"));
}

test "CAST AS TEXT: passes value through unchanged" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("v\nhello\n42\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT CAST(v AS TEXT) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "hello"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "42"));
}

test "scalar AS alias: output header uses alias name" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\nAlice\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT UPPER(name) AS uname FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "uname"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "ALICE"));
}

test "ILIKE WHERE: case-insensitive match filters rows" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name\nAlice\nBob\nalice\nALICE\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT name FROM '{s}' WHERE name ILIKE 'alice'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    // all three alice variants must appear
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Alice"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "alice"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "ALICE"));
    // Bob must be absent
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "Bob"));
}

test "WHERE AND: evaluateDirect filters with compound condition" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name,age\nAlice,30\nBob,25\nCarol,30\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT name FROM '{s}' WHERE age = 30 AND name != 'Carol'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Alice"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "Bob"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "Carol"));
}

test "WHERE OR: evaluateDirect passes rows matching either branch" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("sc.csv", .{});
        defer f.close();
        try f.writeAll("name,city\nAlice,NYC\nBob,LA\nCarol,NYC\nDave,Chicago\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("sc.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT name FROM '{s}' WHERE city = 'NYC' OR city = 'LA'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Alice"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Bob"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "Carol"));
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "Dave"));
}

// ── DateTime function tests ────────────────────────────────────────────────────

test "DATEDIFF minutes: calculates time difference in minutes" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,start_time,end_time\n1,2026-01-15 09:30:00,2026-01-15 10:45:00\n2,01/15/2026 08:00:00,01/15/2026 09:30:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, DATEDIFF('minute', start_time, end_time) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "75")); // 1:15 hours = 75 minutes
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "90")); // 1:30 hours = 90 minutes
}

test "DATEDIFF hours: calculates time difference in hours" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,ordered_at,packaged_at\n1,2026-01-15 09:00:00,2026-01-15 11:00:00\n2,2026-01-16T08:00:00,2026-01-16T11:30:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, DATEDIFF('hour', ordered_at, packaged_at) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "id,"));
    // Validate exact per-row values by parsing lines
    var lines_h = std.mem.tokenizeAny(u8, data, "\r\n");
    _ = lines_h.next(); // skip header
    const row1_h = lines_h.next() orelse "";
    const row2_h = lines_h.next() orelse "";
    try std.testing.expectEqualStrings("1,2", row1_h); // row 1: 2 hours
    try std.testing.expectEqualStrings("2,3.5", row2_h); // row 2: 3.5 hours
}

test "DATEDIFF days: calculates date difference in days" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,shipped,delivered\n1,2026-01-15 14:00:00,2026-01-16 10:30:00\n2,15.01.2026 13:00:00,17.01.2026 09:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, DATEDIFF('day', shipped, delivered) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "0.85")); // ~20.5 hours
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1.83")); // ~44 hours
}

test "DATEADD: adds days to date" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,shipped_at\n1,2026-01-20 14:30:00\n2,01/21/2026 13:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, DATEADD('day', 2, shipped_at) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2026-01-22 14:30:00"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2026-01-23 13:00:00"));
}

test "DATEADD: adds hours to datetime" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,time\n1,2026-01-15 09:00:00\n2,2026-01-15 14:30:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, DATEADD('hour', 5, time) FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2026-01-15 14:00:00"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2026-01-15 19:30:00"));
}

test "DateTime workflow: order processing time analysis" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("orders.csv", .{});
        defer f.close();
        try f.writeAll("order_id,ordered_at,picked_at,shipped_at,delivered_at\n1001,2026-01-15 09:30:00,2026-01-15 10:45:00,2026-01-15 14:00:00,2026-01-16 10:30:00\n1002,01/15/2026 08:00:00,01/15/2026 09:30:00,01/15/2026 13:30:00,01/16/2026 11:15:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("orders.csv", &pb);

    const sql = try std.fmt.allocPrint(allocator, "SELECT order_id, DATEDIFF('hour', ordered_at, picked_at) AS pick_hours, DATEDIFF('day', shipped_at, delivered_at) AS ship_days FROM '{s}'", .{p});
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    // Check headers
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "pick_hours"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "ship_days"));
    // Check calculated values - picking takes 1.25-1.5 hours
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1.25") or std.mem.containsAtLeast(u8, data, 1, "1.50"));
}

test "EXTRACT: extracts year, month, day from datetime column" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,event_date\n1,2026-03-15 09:30:00\n2,01/07/2026 14:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql_year = try std.fmt.allocPrint(allocator, "SELECT id, EXTRACT(year FROM event_date) FROM '{s}'", .{p});
    defer allocator.free(sql_year);
    var q = try parser.parse(allocator, sql_year);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_year.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2026")); // year extracted
}

test "EXTRACT: extracts month and day from datetime column" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("dt.csv", .{});
        defer f.close();
        try f.writeAll("id,event_date\n1,2026-03-15 09:30:00\n2,2026-07-04 00:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("dt.csv", &pb);

    const sql_month = try std.fmt.allocPrint(allocator, "SELECT id, EXTRACT(month FROM event_date), EXTRACT(day FROM event_date) FROM '{s}'", .{p});
    defer allocator.free(sql_month);
    var q = try parser.parse(allocator, sql_month);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_month.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "id,"));
    // Validate exact per-row values: id, EXTRACT(month), EXTRACT(day)
    var lines_md = std.mem.tokenizeAny(u8, data, "\r\n");
    _ = lines_md.next(); // skip header
    const row1_md = lines_md.next() orelse "";
    const row2_md = lines_md.next() orelse "";
    try std.testing.expectEqualStrings("1,3,15", row1_md); // March (3), 15th
    try std.testing.expectEqualStrings("2,7,4", row2_md); // July (7), 4th
}

test "EXTRACT: combined with DATEDIFF in same query" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("orders.csv", .{});
        defer f.close();
        try f.writeAll("id,ordered_at,delivered_at\n1,2026-01-15 09:00:00,2026-01-16 09:00:00\n2,2026-03-10 08:00:00,2026-03-11 08:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("orders.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id, EXTRACT(month FROM ordered_at) AS order_month, DATEDIFF('day', ordered_at, delivered_at) AS ship_days FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_combo.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "order_month"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "ship_days"));
    // Validate exact per-row values: id, order_month, ship_days
    var lines_cd = std.mem.tokenizeAny(u8, data, "\r\n");
    _ = lines_cd.next(); // skip header
    const row1_cd = lines_cd.next() orelse "";
    const row2_cd = lines_cd.next() orelse "";
    try std.testing.expectEqualStrings("1,1,1", row1_cd); // January=1, 1 day
    try std.testing.expectEqualStrings("2,3,1", row2_cd); // March=3, 1 day
}

test "ROUND: rounds to integer when no digits given" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("prices.csv", .{});
        defer f.close();
        try f.writeAll("id,price\n1,1.20\n2,5.99\n3,2.30\n4,3.50\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("prices.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id, ROUND(price) AS rounded_price FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_round_int.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "rounded_price"));
    // price=1.20 → 1, price=5.99 → 6, price=2.30 → 2, price=3.50 → 4
    var lines_ri = std.mem.tokenizeAny(u8, data, "\r\n");
    _ = lines_ri.next(); // skip header
    const row1_ri = lines_ri.next() orelse "";
    const row2_ri = lines_ri.next() orelse "";
    const row3_ri = lines_ri.next() orelse "";
    const row4_ri = lines_ri.next() orelse "";
    try std.testing.expectEqualStrings("1,1", row1_ri);
    try std.testing.expectEqualStrings("2,6", row2_ri);
    try std.testing.expectEqualStrings("3,2", row3_ri);
    try std.testing.expectEqualStrings("4,4", row4_ri);
}

test "ROUND: rounds to specified decimal places" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("prices.csv", .{});
        defer f.close();
        try f.writeAll("id,price\n1,1.85\n2,1.20\n3,2.50\n4,5.994\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("prices.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id, ROUND(price, 1) AS price_1dp FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_round_1dp.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "price_1dp"));
    // price=1.85 → 1.9, price=1.20 → 1.2, price=2.50 → 2.5, price=5.994 → 6.0
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1.9"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1.2"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2.5"));
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "6.0"));
}

test "DATEDIFF in WHERE: filters rows by time difference greater than threshold" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("orders.csv", .{});
        defer f.close();
        // order 1: 2 days (keep), order 2: 0.5 days (drop), order 3: 3 days (keep)
        try f.writeAll("order_id,shipped_at,delivered_at\n" ++
            "1001,2026-01-15 08:00:00,2026-01-17 08:00:00\n" ++
            "1002,2026-01-15 08:00:00,2026-01-15 20:00:00\n" ++
            "1003,2026-01-15 08:00:00,2026-01-18 08:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("orders.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT order_id FROM '{s}' WHERE DATEDIFF('day', shipped_at, delivered_at) > 1",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_dd_where.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1001")); // 2 days > 1
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "1002")); // 0.5 days, excluded
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1003")); // 3 days > 1
}

test "DATEDIFF in WHERE: combined with AND condition" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("orders.csv", .{});
        defer f.close();
        // status=delivered: order 1 (75 mins, keep), order 3 (120 mins, keep)
        // status=pending: order 2 (60 mins, excluded by status filter)
        try f.writeAll("order_id,status,ordered_at,picked_at\n" ++
            "1001,delivered,2026-01-15 09:00:00,2026-01-15 10:15:00\n" ++
            "1002,pending,2026-01-15 09:00:00,2026-01-15 10:00:00\n" ++
            "1003,delivered,2026-01-15 09:00:00,2026-01-15 11:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("orders.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT order_id FROM '{s}' WHERE status = 'delivered' AND DATEDIFF('minute', ordered_at, picked_at) > 60",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_dd_and.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1001")); // delivered + 75 min
    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "1002")); // pending, excluded
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "1003")); // delivered + 120 min
}

test "EXTRACT in WHERE: filters rows by year" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("events.csv", .{});
        defer f.close();
        try f.writeAll("id,event_date\n" ++
            "1,2025-06-15 09:00:00\n" ++
            "2,2026-01-10 14:00:00\n" ++
            "3,2026-03-20 08:00:00\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("events.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE EXTRACT(year FROM event_date) = 2026",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();

    const out = try tmp.dir.createFile("out_ext_where.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});

    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);

    try std.testing.expect(!std.mem.containsAtLeast(u8, data, 1, "1,")); // 2025, excluded
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "2")); // 2026
    try std.testing.expect(std.mem.containsAtLeast(u8, data, 1, "3")); // 2026
}

test "GROUP BY: ORDER BY a grouping key not in the SELECT list sorts by that key (#117)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("employees.csv", .{});
        defer f.close();
        try f.writeAll("name,department\n" ++
            "carol,Sales\n" ++
            "alice,Engineering\n" ++
            "bob,Marketing\n");
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("employees.csv", &path_buf);

    // department is a GROUP BY key but not SELECT'd — still a legal ORDER BY target.
    const sql = try std.fmt.allocPrint(allocator, "SELECT name FROM '{s}' GROUP BY name, department ORDER BY department", .{path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    try std.testing.expectEqualStrings("name\nalice\nbob\ncarol\n", out);
}

test "plain SELECT STRFTIME(...) without GROUP BY formats per row (#133)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("events.csv", .{});
        defer f.close();
        try f.writeAll("id,started_at\n1,2026-01-15 09:30:00\n2,2026-03-20 08:00:00\n");
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("events.csv", &path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, STRFTIME('%Y-%m', started_at) FROM '{s}'", .{path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    try std.testing.expect(std.mem.indexOf(u8, out, "1,2026-01") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "2,2026-03") != null);
}

test "WHERE UPPER(col) = ... errors instead of silently returning wrong data on aggregate/GROUP BY paths (#138)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("d.csv", .{});
        defer f.close();
        try f.writeAll("id,dept\n1,Eng\n2,eng\n3,Sales\n");
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("d.csv", &path_buf);

    {
        const sql = try std.fmt.allocPrint(allocator, "SELECT COUNT(*) FROM '{s}' WHERE UPPER(dept) = 'ENG'", .{path});
        defer allocator.free(sql);
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("out1.csv", .{ .read = true });
        defer out_file.close();
        try std.testing.expectError(error.ColumnNotFound, execute(allocator, query, out_file, .{}));
    }
    {
        const sql = try std.fmt.allocPrint(allocator, "SELECT dept, COUNT(*) FROM '{s}' WHERE UPPER(dept) = 'ENG' GROUP BY dept", .{path});
        defer allocator.free(sql);
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("out2.csv", .{ .read = true });
        defer out_file.close();
        try std.testing.expectError(error.ColumnNotFound, execute(allocator, query, out_file, .{}));
    }
}

test "--strict: WHERE numeric comparison against a non-numeric value errors instead of silently skipping the row" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("m.csv", .{});
        defer f.close();
        try f.writeAll("id,amount\n1,100\n2,abc\n3,200\n");
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("m.csv", &path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id FROM '{s}' WHERE amount > 50", .{path});
    defer allocator.free(sql);

    // Default (lenient): the non-numeric row is silently skipped, matches survive.
    {
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("out_lenient.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{});
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 4096);
        defer allocator.free(out);
        try std.testing.expectEqualStrings("id\n1\n3\n", out);
    }

    // --strict: the same query errors instead of silently dropping row 2.
    {
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("out_strict.csv", .{ .read = true });
        defer out_file.close();
        try std.testing.expectError(error.StrictModeNonNumericValue, execute(allocator, query, out_file, .{ .strict = true }));
    }
}

test "plain SELECT DATE_PART(...) without GROUP BY extracts per row (#133)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("events2.csv", .{});
        defer f.close();
        try f.writeAll("id,started_at\n1,2026-01-15 09:30:00\n2,2026-03-20 08:00:00\n");
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("events2.csv", &path_buf);

    const sql = try std.fmt.allocPrint(allocator, "SELECT id, DATE_PART('month', started_at) FROM '{s}'", .{path});
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});

    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    try std.testing.expect(std.mem.indexOf(u8, out, "1,01") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "2,03") != null);
}

// ── WHERE col IN (SELECT ...) — non-correlated, single-column subqueries (#124) ──
// Parsing is covered in tests/parser_test.zig; these are the end-to-end
// resolution + execution tests, since resolving in_subquery_sql into
// in_values requires actually running the inner query against a real file.

fn writeFile(dir: std.fs.Dir, name: []const u8, content: []const u8) !void {
    const f = try dir.createFile(name, .{});
    defer f.close();
    try f.writeAll(content);
}

test "WHERE col IN (SELECT ...) filters using the inner query's result (#124)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id,amount\n1,10,50\n2,20,75\n3,30,20\n");
    try writeFile(tmp.dir, "vip.csv", "customer_id\n10\n30\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var vb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const vp = try tmp.dir.realpath("vip.csv", &vb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id IN (SELECT customer_id FROM '{s}') ORDER BY id",
        .{ op, vp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try resolveQuery(allocator, &query, .{});

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("1", lines.next().?);
    try std.testing.expectEqualStrings("3", lines.next().?);
    try std.testing.expect(lines.next() == null);
}

test "WHERE col NOT IN (SELECT ...) excludes the inner query's result" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id,amount\n1,10,50\n2,20,75\n3,30,20\n");
    try writeFile(tmp.dir, "vip.csv", "customer_id\n10\n30\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var vb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const vp = try tmp.dir.realpath("vip.csv", &vb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id NOT IN (SELECT customer_id FROM '{s}') ORDER BY id",
        .{ op, vp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try resolveQuery(allocator, &query, .{});

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("2", lines.next().?);
    try std.testing.expect(lines.next() == null);
}

test "WHERE col IN (SELECT ... WHERE ...) — the subquery's own WHERE clause is honored" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id\n1,10\n2,20\n3,30\n");
    try writeFile(tmp.dir, "customers.csv", "customer_id,tier\n10,gold\n20,silver\n30,gold\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var cb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const cp = try tmp.dir.realpath("customers.csv", &cb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id IN (SELECT customer_id FROM '{s}' WHERE tier = 'gold') ORDER BY id",
        .{ op, cp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try resolveQuery(allocator, &query, .{});

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("1", lines.next().?);
    try std.testing.expectEqualStrings("3", lines.next().?);
    try std.testing.expect(lines.next() == null);
}

test "WHERE col IN (SELECT ...) with a zero-row subquery result matches nothing" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id\n1,10\n2,20\n");
    try writeFile(tmp.dir, "vip.csv", "customer_id\n999\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var vb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const vp = try tmp.dir.realpath("vip.csv", &vb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id IN (SELECT customer_id FROM '{s}' WHERE customer_id = 12345) ORDER BY id",
        .{ op, vp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try resolveQuery(allocator, &query, .{});

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expect(lines.next() == null);
}

test "WHERE col IN (SELECT a, b ...) — a subquery selecting more than one column errors clearly" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id\n1,10\n");
    try writeFile(tmp.dir, "vip.csv", "customer_id,tier\n10,gold\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var vb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const vp = try tmp.dir.realpath("vip.csv", &vb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id IN (SELECT customer_id, tier FROM '{s}')",
        .{ op, vp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try std.testing.expectError(error.SubqueryMustSelectOneColumn, resolveQuery(allocator, &query, .{}));
}

test "WHERE col IN (SELECT ... GROUP BY ... HAVING ...) — an aggregate subquery is resolved like any other" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id\n1,10\n2,20\n3,30\n");
    try writeFile(tmp.dir, "line_items.csv", "customer_id,qty\n10,1\n10,1\n10,1\n20,1\n30,1\n30,1\n30,1\n30,1\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var lb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const lp = try tmp.dir.realpath("line_items.csv", &lb);

    // Customers with 3+ line items: 10 (3) and 30 (4), not 20 (1).
    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id IN (SELECT customer_id FROM '{s}' GROUP BY customer_id HAVING COUNT(*) >= 3) ORDER BY id",
        .{ op, lp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try resolveQuery(allocator, &query, .{});

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("1", lines.next().?);
    try std.testing.expectEqualStrings("3", lines.next().?);
    try std.testing.expect(lines.next() == null);
}

// Regression test for a real bug found via bench/verify_correctness.sh:
// Expression.binary/.unary hold heap pointers shared across every copy of
// the Query struct, unlike .comparison (stored inline, copied by value).
// Resolving a subquery reached through an AND/OR — as here — mutates that
// SHARED node; resolving one reached as a bare top-level comparison does
// not propagate to the caller's own Query at all. An implementation that
// only handles one of those two cases either double-frees in_values (this
// shape) or leaks it (the bare-comparison shape). See resolveInSubqueries.
test "WHERE col IN (SELECT ...) AND other_condition — subquery inside a compound WHERE" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeFile(tmp.dir, "orders.csv", "id,customer_id,amount\n1,10,50\n2,10,150\n3,20,150\n4,30,150\n");
    try writeFile(tmp.dir, "vip.csv", "customer_id\n10\n30\n");

    var ob: [std.fs.max_path_bytes]u8 = undefined;
    var vb: [std.fs.max_path_bytes]u8 = undefined;
    const op = try tmp.dir.realpath("orders.csv", &ob);
    const vp = try tmp.dir.realpath("vip.csv", &vb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT id FROM '{s}' WHERE customer_id IN (SELECT customer_id FROM '{s}') AND amount > 100 ORDER BY id",
        .{ op, vp },
    );
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    try resolveQuery(allocator, &query, .{});

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(out);

    const body = std.mem.trim(u8, out, "\n");
    var lines = std.mem.splitScalar(u8, body, '\n');
    _ = lines.next(); // header
    try std.testing.expectEqualStrings("2", lines.next().?);
    try std.testing.expectEqualStrings("4", lines.next().?);
    try std.testing.expect(lines.next() == null);
}

test "OFFSET skips rows before applying LIMIT" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const out = try runQueryForTest(
        allocator,
        &tmp,
        "id,name\n1,Alice\n2,Bob\n3,Carol\n4,Dave\n",
        "SELECT id FROM '{s}' LIMIT 2 OFFSET 1",
    );
    defer allocator.free(out);

    try std.testing.expectEqualStrings("id\n2\n3\n", out);
}

test "OFFSET before LIMIT uses the same output window" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const out = try runQueryForTest(
        allocator,
        &tmp,
        "id,name\n1,Alice\n2,Bob\n3,Carol\n4,Dave\n",
        "SELECT id FROM '{s}' OFFSET 1 LIMIT 2",
    );
    defer allocator.free(out);

    try std.testing.expectEqualStrings("id\n2\n3\n", out);
}

test "OFFSET counts rows after WHERE filtering" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const out = try runQueryForTest(
        allocator,
        &tmp,
        "id,score\n1,5\n2,20\n3,10\n4,30\n",
        "SELECT id FROM '{s}' WHERE score >= 10 LIMIT 1 OFFSET 1",
    );
    defer allocator.free(out);

    try std.testing.expectEqualStrings("id\n3\n", out);
}

test "OFFSET is applied after ORDER BY" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const out = try runQueryForTest(
        allocator,
        &tmp,
        "id,score\n1,40\n2,10\n3,30\n4,20\n",
        "SELECT id, score FROM '{s}' ORDER BY score DESC LIMIT 2 OFFSET 1",
    );
    defer allocator.free(out);

    try std.testing.expectEqualStrings("id,score\n3,30\n4,20\n", out);
}

test "OFFSET skips GROUP BY output before applying LIMIT" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const out = try runQueryForTest(
        allocator,
        &tmp,
        "department\nSales\nEngineering\nMarketing\nEngineering\n",
        "SELECT department, COUNT(*) AS count FROM '{s}' GROUP BY department LIMIT 1 OFFSET 1",
    );
    defer allocator.free(out);

    try std.testing.expectEqualStrings("department,count\nMarketing,1\n", out);
}

test "GROUP BY: high-cardinality result is complete and in key order at any thread count" {
    // Big enough to take the parallel path (> 10 MiB) with every worker seeing
    // more than shared_groups_threshold distinct keys, so groups are built in the
    // sharded shared map and the sorted output reads them from there.
    const allocator = std.testing.allocator;
    const n_rows: usize = 800_000;
    const n_keys: usize = 80_000;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var w = f.writer(&buf);
        try w.interface.writeAll("id,key,amount\n");
        for (0..n_rows) |i| try w.interface.print("{d},key-{d},{d}\n", .{ i, i % n_keys, i % 100 });
        try w.interface.flush();
    }

    // Independent expectation: keys sorted as bytes, integer sums (exact in f64).
    const sums = try allocator.alloc(u64, n_keys);
    defer allocator.free(sums);
    @memset(sums, 0);
    for (0..n_rows) |i| sums[i % n_keys] += i % 100;

    const order = try allocator.alloc(usize, n_keys);
    defer allocator.free(order);
    for (order, 0..) |*o, i| o.* = i;
    var name_buf: [2][32]u8 = undefined;
    const KeyOrder = struct {
        fn lessThan(names: *[2][32]u8, a: usize, b: usize) bool {
            const sa = std.fmt.bufPrint(&names[0], "key-{d}", .{a}) catch unreachable;
            const sb = std.fmt.bufPrint(&names[1], "key-{d}", .{b}) catch unreachable;
            return std.mem.order(u8, sa, sb) == .lt;
        }
    };
    std.mem.sort(usize, order, &name_buf, KeyOrder.lessThan);

    var expected: std.Io.Writer.Allocating = .init(allocator);
    defer expected.deinit();
    try expected.writer.writeAll("key,count,total\n");
    for (order) |k| try expected.writer.print("key-{d},{d},{d}\n", .{ k, n_rows / n_keys, sums[k] });

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT key, COUNT(*) AS count, SUM(amount) AS total FROM '{s}' GROUP BY key", .{in_path});
    defer allocator.free(sql);

    for ([_]usize{ 1, 4 }) |threads| {
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{ .threads = threads });
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 16 * 1024 * 1024);
        defer allocator.free(out);
        try std.testing.expect(std.mem.eql(u8, expected.written(), out));
    }
}

fn runAtInstant(allocator: Allocator, tmp: *std.testing.TmpDir, sql_fmt: []const u8, now_text: []const u8) ![]u8 {
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("clock.csv", &pb);
    const sql = try std.mem.replaceOwned(u8, allocator, sql_fmt, "{f}", p);
    defer allocator.free(sql);
    var q = try parser.parseAt(allocator, sql, try datetime.parseDateTime(now_text));
    defer q.deinit();
    const out = try tmp.dir.createFile("out.csv", .{ .read = true, .truncate = true });
    defer out.close();
    try execute(allocator, q, out, .{});
    try out.seekTo(0);
    return out.readToEndAlloc(allocator, 64 * 1024);
}

test "CURRENT_DATE, NOW and CURRENT_TIMESTAMP: SELECT list, header and value" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("clock.csv", .{});
        defer f.close();
        try f.writeAll("id,created_at\n1,2026-03-04\n2,2026-03-05 08:00:00\n");
    }
    const data = try runAtInstant(
        allocator,
        &tmp,
        "SELECT id, CURRENT_DATE, NOW() AS n, current_timestamp() FROM '{f}'",
        "2026-03-05 07:08:09",
    );
    defer allocator.free(data);
    try std.testing.expectEqualStrings(
        "id,CURRENT_DATE,n,current_timestamp()\n" ++
            "1,2026-03-05,2026-03-05 07:08:09,2026-03-05 07:08:09\n" ++
            "2,2026-03-05,2026-03-05 07:08:09,2026-03-05 07:08:09\n",
        data,
    );
}

test "CURRENT_DATE and NOW in WHERE compare against the pinned instant" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("clock.csv", .{});
        defer f.close();
        try f.writeAll("id,created_at,now\n1,2026-03-04,x\n2,2026-03-05,now()\n3,2026-03-05 08:00:00,y\n");
    }
    const since_today = try runAtInstant(allocator, &tmp, "SELECT id FROM '{f}' WHERE created_at >= CURRENT_DATE", "2026-03-05 07:08:09");
    defer allocator.free(since_today);
    try std.testing.expectEqualStrings("id\n2\n3\n", since_today);

    const before_now = try runAtInstant(allocator, &tmp, "SELECT id FROM '{f}' WHERE created_at < NOW()", "2026-03-05 07:08:09");
    defer allocator.free(before_now);
    try std.testing.expectEqualStrings("id\n1\n2\n", before_now);

    // The same query a day later sees a different instant.
    const next_day = try runAtInstant(allocator, &tmp, "SELECT id FROM '{f}' WHERE created_at >= CURRENT_DATE", "2026-03-06 00:00:00");
    defer allocator.free(next_day);
    try std.testing.expectEqualStrings("id\n", next_day);

    // Quoted text and a column that happens to be called `now` are not keywords.
    const literal = try runAtInstant(allocator, &tmp, "SELECT id FROM '{f}' WHERE now = 'now()'", "2026-03-05 07:08:09");
    defer allocator.free(literal);
    try std.testing.expectEqualStrings("id\n2\n", literal);
}

test "NOW() in a GROUP BY query is the same value for every group" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("clock.csv", .{});
        defer f.close();
        try f.writeAll("id,created_at\n1,a\n2,a\n3,b\n");
    }
    const data = try runAtInstant(
        allocator,
        &tmp,
        "SELECT created_at, NOW(), COUNT(*) FROM '{f}' GROUP BY created_at ORDER BY created_at",
        "2026-03-05 07:08:09",
    );
    defer allocator.free(data);
    try std.testing.expectEqualStrings("created_at,NOW(),COUNT(*)\na,2026-03-05 07:08:09,2\nb,2026-03-05 07:08:09,1\n", data);
}

test "REPEAT, POSITION and INSTR: SELECT list, nesting and GROUP BY" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile("rp.csv", .{});
        defer f.close();
        try f.writeAll("v\nab-cd\nab-cd\n\nh\xc3\xa9llo\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("rp.csv", &pb);

    const sql = try std.fmt.allocPrint(
        allocator,
        "SELECT REPEAT(v, 2) AS r, POSITION('-' IN v) AS p, INSTR(v, 'l') AS i, UPPER(REPEAT(v, 0)) AS z FROM '{s}'",
        .{p},
    );
    defer allocator.free(sql);
    var q = try parser.parse(allocator, sql);
    defer q.deinit();
    const out = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out.close();
    try execute(allocator, q, out, .{});
    try out.seekTo(0);
    const data = try out.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(data);
    try std.testing.expectEqualStrings(
        "r,p,i,z\n" ++
            "ab-cdab-cd,3,0,\n" ++
            "ab-cdab-cd,3,0,\n" ++
            ",,,\n" ++
            "h\xc3\xa9llohéllo,0,4,\n",
        data,
    );

    const gsql = try std.fmt.allocPrint(
        allocator,
        "SELECT REPEAT(v, 2), INSTR(v, '-'), COUNT(*) FROM '{s}' WHERE v != '' GROUP BY v ORDER BY v",
        .{p},
    );
    defer allocator.free(gsql);
    var gq = try parser.parse(allocator, gsql);
    defer gq.deinit();
    const gout = try tmp.dir.createFile("gout.csv", .{ .read = true });
    defer gout.close();
    try execute(allocator, gq, gout, .{});
    try gout.seekTo(0);
    const gdata = try gout.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(gdata);
    try std.testing.expectEqualStrings(
        "\"REPEAT(v, 2)\",\"INSTR(v, '-')\",COUNT(*)\nab-cdab-cd,3,2\nh\xc3\xa9llohéllo,0,1\n",
        gdata,
    );
}

test "a doubled single quote in a string literal is one quote (#257)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("ap.csv", .{});
        defer f.close();
        try f.writeAll("id,s\n1,it's\n2,its\n3,say it's ok\n4,x'y\n");
    }
    var pb: [std.fs.max_path_bytes]u8 = undefined;
    const p = try tmp.dir.realpath("ap.csv", &pb);

    const cases = [_]struct { select: []const u8, want: []const u8 }{
        .{ .select = "SELECT id FROM '{s}' WHERE s = 'it''s'", .want = "id\n1\n" },
        .{ .select = "SELECT id FROM '{s}' WHERE s != 'it''s' AND id < 3", .want = "id\n2\n" },
        .{ .select = "SELECT id FROM '{s}' WHERE s IN ('its', 'x''y')", .want = "id\n2\n4\n" },
        .{ .select = "SELECT id FROM '{s}' WHERE s NOT IN ('its', 'x''y') AND id < 4", .want = "id\n1\n3\n" },
        .{ .select = "SELECT id FROM '{s}' WHERE s LIKE '%it''s%'", .want = "id\n1\n3\n" },
        .{ .select = "SELECT id FROM '{s}' WHERE s BETWEEN 'it''s' AND 'its'", .want = "id\n1\n2\n" },
        .{ .select = "SELECT id, INSTR(s, 'it''s') AS i, POSITION('''' IN s) AS q FROM '{s}' WHERE id < 4", .want = "id,i,q\n1,1,3\n2,0,0\n3,5,7\n" },
    };
    for (cases, 0..) |c, n| {
        const sql = try std.mem.replaceOwned(u8, allocator, c.select, "{s}", p);
        defer allocator.free(sql);
        var q = try parser.parse(allocator, sql);
        defer q.deinit();
        var name_buf: [16]u8 = undefined;
        const out_name = try std.fmt.bufPrint(&name_buf, "out{d}.csv", .{n});
        const out = try tmp.dir.createFile(out_name, .{ .read = true });
        defer out.close();
        try execute(allocator, q, out, .{});
        try out.seekTo(0);
        const data = try out.readToEndAlloc(allocator, 64 * 1024);
        defer allocator.free(data);
        std.testing.expectEqualStrings(c.want, data) catch |err| {
            std.debug.print("query: {s}\n", .{c.select});
            return err;
        };
    }
}

test "deniedColumnIn: bare, quoted, qualified and case-insensitive names; not inside literals" {
    const deny = [_][]const u8{ "email", "ssn" };
    try std.testing.expectEqualStrings("email", deniedColumnIn("SELECT email FROM 'a.csv'", &deny).?);
    try std.testing.expectEqualStrings("email", deniedColumnIn("SELECT x FROM 'a.csv' t WHERE t.EMAIL LIKE 'a%'", &deny).?);
    try std.testing.expectEqualStrings("ssn", deniedColumnIn("SELECT COUNT(DISTINCT \"ssn\") FROM 'a.csv'", &deny).?);
    try std.testing.expect(deniedColumnIn("SELECT x FROM 'email.csv' WHERE y = 'email'", &deny) == null);
    try std.testing.expect(deniedColumnIn("SELECT email_count FROM 'a.csv'", &deny) == null);
}

test "--deny-columns: refuses a query naming a denied column, SELECT * leaves it out" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "id,email,dept\n1,a@x,Eng\n2,b@x,Ops\n";
    const opts = options_mod.Options{ .deny_columns = &.{"email"} };
    const out = try runQueryForTestOpts(allocator, &tmp, data, "SELECT * FROM '{s}'", opts);
    defer allocator.free(out);
    try std.testing.expectEqualStrings("id,dept\n1,Eng\n2,Ops\n", out);
    const agg = try runQueryForTestOpts(allocator, &tmp, data, "SELECT dept, COUNT(*) FROM '{s}' GROUP BY dept ORDER BY dept", opts);
    defer allocator.free(agg);
    try std.testing.expectEqualStrings("dept,COUNT(*)\nEng,1\nOps,1\n", agg);
    try std.testing.expectError(error.DeniedColumn, runQueryForTestOpts(allocator, &tmp, data, "SELECT COUNT(*) FROM '{s}' WHERE email LIKE 'a%'", opts));
}

test "IN subquery resolves under JSON output, and sandboxed reads refuse stdin and non-files" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("d.csv", .{});
        defer f.close();
        try f.writeAll("id,dept\n1,Eng\n2,Ops\n");
    }
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("d.csv", &buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT id FROM '{s}' WHERE dept IN (SELECT dept FROM '{s}' WHERE id = 1)", .{ path, path });
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    const opts = options_mod.Options{ .format = .json };
    try resolveQuery(allocator, &query, opts);
    const out_file = try tmp.dir.createFile("out.json", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, opts);
    try out_file.seekTo(0);
    const out = try out_file.readToEndAlloc(allocator, 4096);
    defer allocator.free(out);
    try std.testing.expectEqualStrings("[\n{\"id\":1}\n]\n", out);

    const dir = try tmp.dir.realpath(".", &buf);
    const sandbox = options_mod.Options{ .roots = &.{dir}, .allow_stdin = false };
    try std.testing.expectError(error.PathOutsideAllowedRoot, ensureReadable(allocator, "-", sandbox));
    // A directory is not a regular file either (a FIFO needs libc to create here).
    try tmp.dir.makeDir("sub");
    const sub = try std.fmt.allocPrint(allocator, "{s}/sub", .{dir});
    defer allocator.free(sub);
    try std.testing.expectError(error.NotARegularFile, ensureReadable(allocator, sub, sandbox));
}

test "arithmetic over aggregate results (#281)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "price,qty,cat\n2.5,4,a\n10,3,b\n50,1,a\n";
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT cat, SUM(price*qty) / COUNT(*) AS r FROM '{s}' GROUP BY cat ORDER BY cat", .want = "cat,r\na,30\nb,30\n" },
        .{ .sql = "SELECT 100.0 * COUNT(*) / 4 AS pct, MAX(price) - MIN(price) AS spread FROM '{s}'", .want = "pct,spread\n75,47.5\n" },
        .{ .sql = "SELECT cat, SUM(price) / 0 AS z FROM '{s}' GROUP BY cat ORDER BY cat", .want = "cat,z\na,\nb,\n" },
    };
    for (cases) |c| {
        const out = try runQueryForTest(allocator, &tmp, data, c.sql);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
    try std.testing.expectError(error.ArithmeticExpressionsNotSupported, runQueryForTest(allocator, &tmp, data, "SELECT cat, SUM(price) + qty FROM '{s}' GROUP BY cat"));
}

test "column names with spaces: quoted identifiers, deny list and SELECT * (#280)" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "First Name,Total Sales,city\nAnn,100,New York\nBob,50,Boston\n";
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT \"First Name\", [Total Sales] FROM '{s}' WHERE city = \"New York\"", .want = "First Name,Total Sales\nAnn,100\n" },
        .{ .sql = "SELECT city, SUM(`Total Sales` * 2) AS d FROM '{s}' GROUP BY city ORDER BY city", .want = "city,d\nBoston,100\nNew York,200\n" },
        .{ .sql = "SELECT \"First Name\" FROM '{s}' WHERE \"Total Sales\" > 60", .want = "First Name\nAnn\n" },
    };
    for (cases) |c| {
        const out = try runQueryForTest(allocator, &tmp, data, c.sql);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
    const deny = options_mod.Options{ .deny_columns = &.{"Total Sales"} };
    try std.testing.expectError(error.DeniedColumn, runQueryForTestOpts(allocator, &tmp, data, "SELECT [Total Sales] FROM '{s}'", deny));
    const star = try runQueryForTestOpts(allocator, &tmp, data, "SELECT * FROM '{s}'", deny);
    defer allocator.free(star);
    try std.testing.expectEqualStrings("First Name,city\nAnn,New York\nBob,Boston\n", star);
}

test "a column name with a comma works in every clause" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "a,\"City, State\"\n1,x\n2,y\n3,x\n";
    for ([_][2][]const u8{
        .{ "SELECT \"City, State\", a FROM '{s}'", "\"City, State\",a\nx,1\ny,2\nx,3\n" },
        .{ "SELECT a FROM '{s}' WHERE \"City, State\" = 'y'", "a\n2\n" },
        .{ "SELECT a FROM '{s}' WHERE \"City, State\" IN ('y', 'x,y')", "a\n2\n" },
        .{ "SELECT a FROM '{s}' ORDER BY \"City, State\" DESC, a", "a\n2\n1\n3\n" },
        .{ "SELECT [City, State], SUM(a) AS s FROM '{s}' GROUP BY [City, State] ORDER BY s", "\"City, State\",s\ny,2\nx,4\n" },
        .{ "SELECT MAX(`City, State`) AS m FROM '{s}'", "m\ny\n" },
        .{ "SELECT UPPER(\"City, State\") AS u FROM '{s}' LIMIT 1", "u\nX\n" },
    }) |c| {
        const got = try runQueryForTest(allocator, &tmp, data, c[0]);
        defer allocator.free(got);
        try std.testing.expectEqualStrings(c[1], got);
    }
}

test "ORDER BY on one thread writes the same bytes as on four" {
    // One thread had an engine of its own, which joined fields with a bare ","
    // and never quoted them, so a field with a comma or quote broke the row.
    const allocator = std.testing.allocator;
    const n_rows: usize = 300_000;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    for ([_]u8{ ',', '\t' }) |d| {
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [64 * 1024]u8 = undefined;
            var w = f.writer(&buf);
            try w.interface.print("id{c}name{c}score\n", .{ d, d });
            for (0..n_rows) |i| {
                const score = (i * 7919) % n_rows;
                if (i % 5 == 0) {
                    try w.interface.print("{d}{c}\"item \"\"q\"\", {d}\"{c}{d}\n", .{ i, d, i, d, score });
                } else if (i % 7 == 0) {
                    try w.interface.print("{d}{c}\"two\nlines {d}\"{c}{d}\n", .{ i, d, i, d, score });
                } else {
                    try w.interface.print("{d}{c}item-{d}-padding-to-make-the-file-big-enough{c}{d}\n", .{ i, d, i, d, score });
                }
            }
            try w.interface.flush();
        }

        var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
        const sql = try std.fmt.allocPrint(allocator, "SELECT score, name, id FROM '{s}' ORDER BY score DESC", .{in_path});
        defer allocator.free(sql);

        var outs: [2][]u8 = undefined;
        for ([_]usize{ 1, 4 }, 0..) |threads, k| {
            var query = try parser.parse(allocator, sql);
            defer query.deinit();
            const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
            defer out_file.close();
            try execute(allocator, query, out_file, .{ .threads = threads, .delimiter = d });
            try out_file.seekTo(0);
            outs[k] = try out_file.readToEndAlloc(allocator, 64 * 1024 * 1024);
        }
        defer for (outs) |o| allocator.free(o);
        try std.testing.expectEqualStrings(outs[1], outs[0]);
    }
}

test "text past the type sample makes the column text on every path" {
    // DuckDB types a column from its first 20,480 rows, and a later value
    // that is not a number makes the whole column text. csvql typed from the
    // same sample, so a late "x" (or a zero-padded "007") left the column a
    // number. Now the first such value stops the query and it runs again
    // with the column as text.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "jr.csv", .data = "v,tag\nx,T\n994,U\n6993,W\n" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("jr.csv", &rp_buf);
    // v is (i % 1000) * 7: as numbers 6993 is the largest, as text "994".
    // z is 100 + i % 1000: as numbers 7 would be the least, as text "007".
    // w is 20 + i % 1000 with an "x" at row 26,000.
    const cases = [_][2][]const u8{
        .{ "SELECT v FROM '{f}' ORDER BY v DESC LIMIT 2", "v\nx\n994\n" },
        .{ "SELECT id FROM '{f}' ORDER BY z, id LIMIT 1", "id\n30000\n" },
        .{ "SELECT max(v), min(z) FROM '{f}'", "max(v),min(z)\nx,007\n" },
        .{ "SELECT g, max(v) FROM '{f}' GROUP BY g ORDER BY g", "g,max(v)\ng0,994\ng1,x\n" },
        .{ "SELECT max(z) FROM '{f}'", "max(z)\n999\n" },
        // w is 20 + i % 1000: as numbers 20 is the least, as text "100".
        .{ "SELECT min(w) FROM '{f}'", "min(w)\n100\n" },
        .{ "SELECT g, min(w), min(z) FROM '{f}' GROUP BY g ORDER BY g", "g,min(w),min(z)\ng0,100,007\ng1,1001,1001\n" },
        // Two keys, no LIMIT: z as text puts "999" above "1005".
        .{ "SELECT id FROM '{f}' WHERE id = 30000 OR (id >= 30895 AND id <= 30905) ORDER BY z DESC, id", "id\n30899\n30898\n30897\n30896\n30895\n30905\n30904\n30903\n30902\n30901\n30900\n30000\n" },
        .{ "SELECT g, max(z) FROM '{f}' GROUP BY g ORDER BY g", "g,max(z)\ng0,998\ng1,999\n" },
        .{ "SELECT DISTINCT v FROM '{f}' ORDER BY v DESC LIMIT 2", "v\nx\n994\n" },
        .{ "SELECT v, count(*) FROM '{f}' GROUP BY v ORDER BY v DESC LIMIT 1", "v,count(*)\nx,1\n" },
        .{ "SELECT a.v, b.tag FROM '{f}' a JOIN '{r}' b ON a.v = b.v ORDER BY a.v DESC LIMIT 2", "v,tag\nx,T\n994,U\n" },
    };
    // Under 5 MB (sequential) and over 10 MB (mmap with 1 thread, parallel).
    for ([_]struct { rows: usize, pad: []const u8 }{
        .{ .rows = 40_000, .pad = "p" },
        .{ .rows = 400_000, .pad = "padding-to-make-the-file-big" },
    }) |size| {
        {
            const f = try tmp.dir.createFile("t.csv", .{});
            defer f.close();
            var buf: [64 * 1024]u8 = undefined;
            var w = f.writer(&buf);
            try w.interface.writeAll("id,g,v,z,w,pad\n");
            for (0..size.rows) |i| {
                try w.interface.print("{d},g{d},", .{ i, i % 2 });
                if (i == 25_001) try w.interface.writeAll("x") else try w.interface.print("{d}", .{(i % 1000) * 7});
                if (i == 30_000) try w.interface.writeAll(",007") else try w.interface.print(",{d}", .{100 + i % 1000});
                if (i == 26_000) try w.interface.writeAll(",x") else try w.interface.print(",{d}", .{20 + i % 1000});
                try w.interface.print(",{s}\n", .{size.pad});
            }
            try w.interface.flush();
        }
        var fp_buf: [std.fs.max_path_bytes]u8 = undefined;
        const fp = try tmp.dir.realpath("t.csv", &fp_buf);
        for (cases) |c| {
            const with_f = try std.mem.replaceOwned(u8, allocator, c[0], "{f}", fp);
            defer allocator.free(with_f);
            const sql = try std.mem.replaceOwned(u8, allocator, with_f, "{r}", rp);
            defer allocator.free(sql);
            for ([_]usize{ 1, 4 }) |threads| {
                var query = try parser.parse(allocator, sql);
                defer query.deinit();
                const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
                defer out_file.close();
                try execute(allocator, query, out_file, .{ .threads = threads });
                try out_file.seekTo(0);
                const out = try out_file.readToEndAlloc(allocator, 1 << 20);
                defer allocator.free(out);
                std.testing.expectEqualStrings(c[1], out) catch |e| {
                    std.debug.print("rows={d} threads={d}: {s}\n", .{ size.rows, threads, c[0] });
                    return e;
                };
            }
        }
    }
}

test "DISTINCT with ORDER BY and LIMIT on the parallel path keeps LIMIT distinct rows" {
    // The parallel sort cut to LIMIT rows before the duplicates were dropped,
    // so a file with repeated rows wrote fewer than LIMIT.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("dup.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var w = f.writer(&buf);
        try w.interface.writeAll("a,b,pad\n");
        // 31 x 4 distinct rows, each repeated many times; over 10 MiB.
        for (0..400_000) |i| {
            try w.interface.print("{d},{d},padding-to-make-the-file-big\n", .{ i % 31, (i / 31) % 4 });
        }
        try w.interface.flush();
    }
    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("dup.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT DISTINCT * FROM '{s}' ORDER BY a DESC LIMIT 6", .{in_path});
    defer allocator.free(sql);

    for ([_]usize{ 1, 2, 4 }) |threads| {
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{ .threads = threads });
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 1024 * 1024);
        defer allocator.free(out);
        // Header, the four a=30 rows in any order, then two a=29 rows.
        var lines = std.mem.splitScalar(u8, std.mem.trimRight(u8, out, "\n"), '\n');
        try std.testing.expectEqualStrings("a,b,pad", lines.next().?);
        var seen = [_]bool{false} ** 4;
        var n: usize = 0;
        while (lines.next()) |line| : (n += 1) {
            const want_a: []const u8 = if (n < 4) "30," else "29,";
            try std.testing.expect(std.mem.startsWith(u8, line, want_a));
            if (n < 4) {
                const b = line[3] - '0';
                try std.testing.expect(!seen[b]);
                seen[b] = true;
            }
        }
        try std.testing.expectEqual(@as(usize, 6), n);
    }
}

test "ORDER BY full sort on the parallel path: complete, ordered and quoted like the serial writer" {
    // Over 10 MiB so it takes parallel_mmap, no LIMIT so every row is written,
    // with more rows than one output batch so batch boundaries are crossed.
    const allocator = std.testing.allocator;
    const n_rows: usize = 600_000;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // score is a permutation of 0..n_rows (7919 is prime and coprime to
    // n_rows), so there are no ties and the order is fully defined.
    const scoreOf = struct {
        fn f(i: usize) usize {
            return (i * 7919) % n_rows;
        }
    }.f;
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var w = f.writer(&buf);
        try w.interface.writeAll("id,name,score\n");
        for (0..n_rows) |i| {
            if (i % 5 == 0) {
                try w.interface.print("{d},\"item \"\"q\"\", {d}\",{d}\n", .{ i, i, scoreOf(i) });
            } else {
                try w.interface.print("{d},item-{d}-padding-to-make-the-file-big,{d}\n", .{ i, i, scoreOf(i) });
            }
        }
        try w.interface.flush();
    }

    // Independent expectation: invert the permutation, walk scores high to low.
    const by_score = try allocator.alloc(usize, n_rows);
    defer allocator.free(by_score);
    for (0..n_rows) |i| by_score[scoreOf(i)] = i;
    var expected: std.Io.Writer.Allocating = .init(allocator);
    defer expected.deinit();
    try expected.writer.writeAll("score,name,id\n");
    var s: usize = n_rows;
    while (s > 0) {
        s -= 1;
        const i = by_score[s];
        if (i % 5 == 0) {
            try expected.writer.print("{d},\"item \"\"q\"\", {d}\",{d}\n", .{ s, i, i });
        } else {
            try expected.writer.print("{d},item-{d}-padding-to-make-the-file-big,{d}\n", .{ s, i, i });
        }
    }

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT score, name, id FROM '{s}' ORDER BY score DESC", .{in_path});
    defer allocator.free(sql);

    for ([_]usize{ 1, 2, 4 }) |threads| {
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{ .threads = threads });
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 64 * 1024 * 1024);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(expected.written(), out);
    }
}

test "ORDER BY full sort: tied keys keep file order, and a non-numeric key falls back to the same result" {
    // Over 10 MiB so threads = 4 takes parallel_mmap. score repeats every
    // 1,000 rows, so each value has 600 tied rows; a stable sort keeps them in
    // file order. The second file blanks every 50,000th score, which is not a
    // number, so the numeric fast path cannot be used and the query must come
    // out the way the general sort orders it.
    const allocator = std.testing.allocator;
    const n_rows: usize = 600_000;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    for ([_]bool{ false, true }) |with_blanks| {
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [64 * 1024]u8 = undefined;
            var w = f.writer(&buf);
            try w.interface.writeAll("id,note,score\n");
            for (0..n_rows) |i| {
                if (with_blanks and i % 50_000 == 7) {
                    try w.interface.print("{d},padding-padding-padding-padding,\n", .{i});
                } else {
                    try w.interface.print("{d},padding-padding-padding-padding,{d}\n", .{ i, i % 1000 });
                }
            }
            try w.interface.flush();
        }

        // Expected: scores high to low, ties in file order. The general sort
        // compares numbers with numbers and puts a blank (not a number) by
        // its text, which sorts below every digit, so blanks come last in
        // DESC, in file order.
        var expected: std.Io.Writer.Allocating = .init(allocator);
        defer expected.deinit();
        try expected.writer.writeAll("id,score\n");
        var s: usize = 1000;
        while (s > 0) {
            s -= 1;
            var i: usize = s;
            while (i < n_rows) : (i += 1000) {
                if (with_blanks and i % 50_000 == 7) continue;
                try expected.writer.print("{d},{d}\n", .{ i, s });
            }
        }
        if (with_blanks) {
            var i: usize = 7;
            while (i < n_rows) : (i += 50_000) try expected.writer.print("{d},\n", .{i});
        }

        var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
        const sql = try std.fmt.allocPrint(allocator, "SELECT id, score FROM '{s}' ORDER BY score DESC", .{in_path});
        defer allocator.free(sql);

        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{ .threads = 4 });
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 64 * 1024 * 1024);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(expected.written(), out);
    }
}

fn runLargeQueryForTest(allocator: Allocator, tmp: *std.testing.TmpDir, sql_tmpl: []const u8, opts: options_mod.Options) ![]u8 {
    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.mem.replaceOwned(u8, allocator, sql_tmpl, "{s}", in_path);
    defer allocator.free(sql);
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();
    try execute(allocator, query, out_file, opts);
    try out_file.seekTo(0);
    return out_file.readToEndAlloc(allocator, 256 * 1024 * 1024);
}

/// What the other engines must write: for a plain SELECT the answer of the
/// sequential engine, which otherwise takes files of up to 1 MiB, else that of
/// one worker.
fn runReferenceForTest(allocator: Allocator, tmp: *std.testing.TmpDir, sql_tmpl: []const u8, opts: options_mod.Options) ![]u8 {
    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.mem.replaceOwned(u8, allocator, sql_tmpl, "{s}", in_path);
    defer allocator.free(sql);
    var parsed = try parser.parse(allocator, sql);
    defer parsed.deinit();
    var query = parsed;
    if (query.joins.len > 0 or hasAggregates(query) or query.group_by.len > 0 or distinctAsGroupBy(query)) {
        var one = opts;
        one.threads = 1;
        return runLargeQueryForTest(allocator, tmp, sql_tmpl, one);
    }
    var bound = std.heap.ArenaAllocator.init(allocator);
    defer bound.deinit();
    if (query.where_expr) |we| query.where_expr = try bindToFile(bound.allocator(), we, in_path, opts, null);
    const in_file = try tmp.dir.openFile("input.csv", .{});
    defer in_file.close();
    var reader = try bulk_csv.BulkCsvReader.init(allocator, in_file);
    defer reader.deinit();
    reader.delimiter = opts.delimiter;
    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();
    try executeSequential(allocator, query, &reader, out_file, opts);
    try out_file.seekTo(0);
    return out_file.readToEndAlloc(allocator, 256 * 1024 * 1024);
}

test "MIN and MAX of a text column compare strings, as DuckDB does" {
    // A column whose values are not all numbers is text: MIN/MAX are the
    // smallest and largest strings in byte order ("10" before "9", "Z"
    // before "a"), empty values skipped. A numeric column with empty values
    // stays numeric (9 before 10).
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "input.csv", .data = "g,t,n\na,pear,9\nb,,10\na,Zebra,\nb,\"x, y\",-3\na,10,4\nb,9,\n" });
    const cases = [_][2][]const u8{
        .{ "SELECT MIN(t), MAX(t), MIN(n), MAX(n) FROM '{s}'", "MIN(t),MAX(t),MIN(n),MAX(n)\n10,\"x, y\",-3,10\n" },
        .{ "SELECT g, MIN(t), MAX(t), MAX(n) FROM '{s}' GROUP BY g ORDER BY g", "g,MIN(t),MAX(t),MAX(n)\na,10,pear,9\nb,9,\"x, y\",10\n" },
        .{ "SELECT MAX(t) FROM '{s}' WHERE n > 100", "MAX(t)\n\"\"\n" },
    };
    for (cases) |c| {
        const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = 1 });
        defer allocator.free(got);
        try std.testing.expectEqualStrings(c[1], got);
    }
}

test "one-thread GROUP BY and aggregates unescape quoted keys and filters" {
    // The single-threaded scans split rows with FieldSplitter, which strips a
    // quoted field's quotes but leaves its "" pairs, so a key came out as
    // say ""hi"" and a WHERE on 'say "hi"' matched nothing. A quote inside an
    // unquoted field is literal and stays as it is (DuckDB agrees).
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "input.csv", .data = "k,v\n\"say \"\"hi\"\"\",1\n\"say \"\"hi\"\"\",2\nplain,3\nab\"\"c,4\n" });
    const cases = [_][2][]const u8{
        .{ "SELECT k, COUNT(*), SUM(v) FROM '{s}' GROUP BY k ORDER BY k", "k,COUNT(*),SUM(v)\n\"ab\"\"\"\"c\",1,4\nplain,1,3\n\"say \"\"hi\"\"\",2,3\n" },
        .{ "SELECT DISTINCT k FROM '{s}' ORDER BY k", "k\n\"ab\"\"\"\"c\"\nplain\n\"say \"\"hi\"\"\"\n" },
        .{ "SELECT COUNT(*), SUM(v) FROM '{s}' WHERE k = 'say \"hi\"'", "COUNT(*),SUM(v)\n2,3\n" },
        .{ "SELECT k, SUM(v) FROM '{s}' WHERE k = 'say \"hi\"' GROUP BY k", "k,SUM(v)\n\"say \"\"hi\"\"\",3\n" },
    };
    for (cases) |c| {
        const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = 1 });
        defer allocator.free(got);
        try std.testing.expectEqualStrings(c[1], got);
    }
}

test "ORDER BY a text column compares strings even where values parse as numbers" {
    // DuckDB types a column from its first 20,480 rows: one with leading
    // zeros (z) or a word (m) there is text, and sorts as strings, so
    // "1000" < "14" < "7". csvql compared any two values that parse as
    // numbers by value. Three sizes: the sequential engine, then
    // fewer workers than cores, then one a core; single-key, top-N, multi-key and GROUP BY ordering.
    const allocator = std.testing.allocator;
    const sizes = [_]struct { rows: usize, min: u64, max: u64 }{
        .{ .rows = 20_000, .min = 0, .max = 1 << 20 },
        .{ .rows = 150_000, .min = 5 << 20, .max = 10 << 20 },
        .{ .rows = 300_000, .min = 10 << 20, .max = 1 << 30 },
    };
    for (sizes) |size| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const zs = try aa.alloc([]const u8, size.rows);
        const ms = try aa.alloc([]const u8, size.rows);
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,z,m,pad\n");
            for (0..size.rows) |i| {
                zs[i] = if (i % 4 == 0) try std.fmt.allocPrint(aa, "{d:0>6}", .{i}) else try std.fmt.allocPrint(aa, "{d}", .{i * 7});
                ms[i] = if (i % 50 == 0) "n/a" else try std.fmt.allocPrint(aa, "{d}", .{i % 200});
                try w.print("{d},{s},{s},padding-to-make-the-file-large\n", .{ i, zs[i], ms[i] });
            }
            try w.flush();
        }
        const file_size = (try tmp.dir.statFile("input.csv")).size;
        try std.testing.expect(file_size >= size.min and file_size < size.max);

        const byText = struct {
            fn lt(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.lessThan(u8, a, b);
            }
        }.lt;
        const z_sorted = try aa.dupe([]const u8, zs);
        std.mem.sort([]const u8, z_sorted, {}, byText);
        const m_sorted = try aa.dupe([]const u8, ms);
        std.mem.sort([]const u8, m_sorted, {}, byText);

        var z_first: std.ArrayList(u8) = .empty;
        try z_first.appendSlice(aa, "z\n");
        for (z_sorted[0..5]) |v| try z_first.print(aa, "{s}\n", .{v});
        var z_last: std.ArrayList(u8) = .empty;
        try z_last.appendSlice(aa, "z\n");
        for (0..5) |k| try z_last.print(aa, "{s}\n", .{z_sorted[z_sorted.len - 1 - k]});
        // Every z value has a number's shape, so a full sort that keys
        // numbers into fixed-size entries would take z without falling back.
        var z_all_desc: std.ArrayList(u8) = .empty;
        try z_all_desc.appendSlice(aa, "z\n");
        for (0..z_sorted.len) |k| try z_all_desc.print(aa, "{s}\n", .{z_sorted[z_sorted.len - 1 - k]});
        var m_all: std.ArrayList(u8) = .empty;
        try m_all.appendSlice(aa, "m\n");
        for (m_sorted) |v| try m_all.print(aa, "{s}\n", .{v});
        // Groups of m in string order, with their counts.
        var m_groups: std.ArrayList(u8) = .empty;
        try m_groups.appendSlice(aa, "m,COUNT(*)\n");
        var g: usize = 0;
        while (g < m_sorted.len) {
            var e = g;
            while (e < m_sorted.len and std.mem.eql(u8, m_sorted[e], m_sorted[g])) e += 1;
            try m_groups.print(aa, "{s},{d}\n", .{ m_sorted[g], e - g });
            g = e;
        }
        // Multi-key: z is unique, so id never decides; z by string, DESC.
        var zid: std.ArrayList(u8) = .empty;
        try zid.appendSlice(aa, "z,id\n");
        for (0..3) |k| {
            const v = z_sorted[z_sorted.len - 1 - k];
            const id = for (zs, 0..) |x, i| {
                if (std.mem.eql(u8, x, v)) break i;
            } else unreachable;
            try zid.print(aa, "{s},{d}\n", .{ v, id });
        }
        const minmax = try std.fmt.allocPrint(aa, "MIN(z),MAX(z)\n{s},{s}\n", .{ z_sorted[0], z_sorted[z_sorted.len - 1] });

        const cases = [_][2][]const u8{
            .{ "SELECT z FROM '{s}' ORDER BY z LIMIT 5", z_first.items },
            .{ "SELECT z FROM '{s}' ORDER BY z DESC LIMIT 5", z_last.items },
            .{ "SELECT z FROM '{s}' ORDER BY z DESC", z_all_desc.items },
            .{ "SELECT m FROM '{s}' ORDER BY m", m_all.items },
            .{ "SELECT m, COUNT(*) FROM '{s}' GROUP BY m ORDER BY m", m_groups.items },
            .{ "SELECT z, id FROM '{s}' ORDER BY z DESC, id LIMIT 3", zid.items },
            .{ "SELECT MIN(z), MAX(z) FROM '{s}'", minmax },
        };
        for (cases) |c| {
            for ([_]usize{ 1, 4 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
                defer allocator.free(got);
                std.testing.expectEqualStrings(c[1], got) catch |e| {
                    std.debug.print("rows={d} threads={d} sql={s}\n", .{ size.rows, threads, c[0] });
                    return e;
                };
            }
        }
    }
}

test "blank lines: skipped with several columns, an empty row with one, on every path" {
    // DuckDB's rule (csv.blankLineIsRow). Paths disagreed: COUNT(*)'s fast
    // count and the sequential reader kept blank lines in a file with
    // several columns, and the mmap, parallel and GROUP BY scans dropped
    // them from a file with one. Three sizes: the sequential engine, then
    // fewer workers than cores, then one a core; no quotes, so COUNT(*) takes the fast count.
    const allocator = std.testing.allocator;
    const sizes = [_]struct { multi: usize, single: usize, min: u64, max: u64 }{
        .{ .multi = 20_000, .single = 20_000, .min = 0, .max = 1 << 20 },
        .{ .multi = 150_000, .single = 300_000, .min = 5 << 20, .max = 10 << 20 },
        .{ .multi = 300_000, .single = 600_000, .min = 10 << 20, .max = 1 << 30 },
    };
    for (sizes) |size| {
        // Several columns: blank lines (LF and CRLF, runs of them, one right
        // after the header and some at the end) are not rows.
        {
            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            var n_k = [_]usize{0} ** 3;
            var all_ids: std.ArrayList(u8) = .empty;
            defer all_ids.deinit(allocator);
            try all_ids.appendSlice(allocator, "id\n0\n");
            {
                const f = try tmp.dir.createFile("input.csv", .{});
                defer f.close();
                var buf: [4096]u8 = undefined;
                var fw = f.writer(&buf);
                const w = &fw.interface;
                // Row 0 has an empty key, so a blank right-table line kept
                // as a row (key "") would join it.
                try w.writeAll("id,k,pad\n\n0,,padding-to-make-the-file-large\n");
                for (0..size.multi) |i| {
                    if (i % 97 == 5) try w.writeAll("\n");
                    if (i % 211 == 9) try w.writeAll("\r\n\n");
                    try w.print("{d},k{d},padding-to-make-the-file-large\n", .{ i + 1, i % 3 });
                    n_k[i % 3] += 1;
                    try all_ids.print(allocator, "{d}\n", .{i + 1});
                }
                try w.writeAll("\n\n");
                try w.flush();
            }
            const file_size = (try tmp.dir.statFile("input.csv")).size;
            try std.testing.expect(file_size >= size.min and file_size < size.max);
            const count_all = try std.fmt.allocPrint(allocator, "COUNT(*)\n{d}\n", .{size.multi + 1});
            defer allocator.free(count_all);
            const groups = try std.fmt.allocPrint(allocator, "k,COUNT(*)\nk0,{d}\nk1,{d}\nk2,{d}\n,1\n", .{ n_k[0], n_k[1], n_k[2] });
            defer allocator.free(groups);
            // A JOIN reads both tables: blank lines in either are not rows.
            try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "k,w\n\nk0,a\n\r\nk1,b\n\n" });
            var right_buf: [std.fs.max_path_bytes]u8 = undefined;
            const right = try tmp.dir.realpath("right.csv", &right_buf);
            const join_count = try std.mem.replaceOwned(u8, allocator, "SELECT COUNT(*) FROM '{s}' n JOIN '{r}' r ON n.k = r.k", "{r}", right);
            defer allocator.free(join_count);
            const want_join_count = try std.fmt.allocPrint(allocator, "COUNT(*)\n{d}\n", .{n_k[0] + n_k[1]});
            defer allocator.free(want_join_count);
            const join_groups = try std.mem.replaceOwned(u8, allocator, "SELECT r.w, COUNT(*) FROM '{s}' n LEFT JOIN '{r}' r ON n.k = r.k GROUP BY r.w ORDER BY r.w", "{r}", right);
            defer allocator.free(join_groups);
            const want_join_groups = try std.fmt.allocPrint(allocator, "w,COUNT(*)\na,{d}\nb,{d}\n,{d}\n", .{ n_k[0], n_k[1], n_k[2] + 1 });
            defer allocator.free(want_join_groups);
            const cases = [_][2][]const u8{
                .{ join_count, want_join_count },
                .{ join_groups, want_join_groups },
                .{ "SELECT COUNT(*) FROM '{s}'", count_all },
                .{ "SELECT k, COUNT(*) FROM '{s}' GROUP BY k ORDER BY k", groups },
                .{ "SELECT id FROM '{s}'", all_ids.items },
                // An empty key sorts first, so a blank row would lead.
                .{ "SELECT id FROM '{s}' ORDER BY id LIMIT 2", "id\n0\n1\n" },
                .{ "SELECT k, id FROM '{s}' ORDER BY k NULLS FIRST, id LIMIT 2", "k,id\n,0\nk0,1\n" },
            };
            for (cases) |c| {
                // A JOIN has two paths, sequential under 8 MB and parallel
                // over; the middle size adds nothing but time.
                if (size.multi == 150_000 and std.mem.indexOf(u8, c[0], "JOIN") != null) continue;
                for ([_]usize{ 1, 4 }) |threads| {
                    const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
                    defer allocator.free(got);
                    std.testing.expectEqualStrings(c[1], got) catch |e| {
                        std.debug.print("multi rows={d} threads={d} sql={s}\n", .{ size.multi, threads, c[0] });
                        return e;
                    };
                }
            }
        }
        // One column: a blank line is a row whose value is empty.
        {
            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            var n_v = [_]usize{0} ** 3;
            var n_blank: usize = 0;
            var all: std.ArrayList(u8) = .empty;
            defer all.deinit(allocator);
            try all.appendSlice(allocator, "v\n");
            {
                const f = try tmp.dir.createFile("input.csv", .{});
                defer f.close();
                var buf: [4096]u8 = undefined;
                var fw = f.writer(&buf);
                const w = &fw.interface;
                try w.writeAll("v\n");
                for (0..size.single) |i| {
                    if (i % 37 == 0) {
                        try w.writeAll(if (i % 74 == 0) "\n" else "\r\n");
                        n_blank += 1;
                        try all.appendSlice(allocator, "\"\"\n");
                    } else {
                        try w.print("v{d}-padding-padding\n", .{i % 3});
                        n_v[i % 3] += 1;
                        try all.print(allocator, "v{d}-padding-padding\n", .{i % 3});
                    }
                }
                try w.flush();
            }
            const file_size = (try tmp.dir.statFile("input.csv")).size;
            try std.testing.expect(file_size >= size.min and file_size < size.max);
            const count_all = try std.fmt.allocPrint(allocator, "COUNT(*)\n{d}\n", .{size.single});
            defer allocator.free(count_all);
            const count_v1 = try std.fmt.allocPrint(allocator, "COUNT(*),COUNT(v)\n{d},{d}\n", .{ n_v[1], n_v[1] });
            defer allocator.free(count_v1);
            const count_both = try std.fmt.allocPrint(allocator, "COUNT(*),COUNT(v)\n{d},{d}\n", .{ size.single, size.single - n_blank });
            defer allocator.free(count_both);
            const groups = try std.fmt.allocPrint(allocator, "v,COUNT(*)\nv0-padding-padding,{d}\nv1-padding-padding,{d}\nv2-padding-padding,{d}\n,{d}\n", .{ n_v[0], n_v[1], n_v[2], n_blank });
            defer allocator.free(groups);
            // A JOIN on a one-column base table keeps its blank rows too.
            try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "k,w\nv1-padding-padding,a\n" });
            var right_buf: [std.fs.max_path_bytes]u8 = undefined;
            const right = try tmp.dir.realpath("right.csv", &right_buf);
            const join_groups = try std.mem.replaceOwned(u8, allocator, "SELECT r.w, COUNT(*) FROM '{s}' n LEFT JOIN '{r}' r ON n.v = r.k GROUP BY r.w ORDER BY r.w", "{r}", right);
            defer allocator.free(join_groups);
            const want_join_groups = try std.fmt.allocPrint(allocator, "w,COUNT(*)\na,{d}\n,{d}\n", .{ n_v[1], size.single - n_v[1] });
            defer allocator.free(want_join_groups);
            var upper_blank: std.ArrayList(u8) = .empty;
            defer upper_blank.deinit(allocator);
            try upper_blank.appendSlice(allocator, "u\n");
            for (0..n_blank) |_| try upper_blank.appendSlice(allocator, "\"\"\n");
            const cases = [_][2][]const u8{
                .{ "SELECT COUNT(*) FROM '{s}'", count_all },
                .{ "SELECT COUNT(*), COUNT(v) FROM '{s}'", count_both },
                .{ "SELECT COUNT(*), COUNT(v) FROM '{s}' WHERE v = 'v1-padding-padding'", count_v1 },
                .{ "SELECT v, COUNT(*) FROM '{s}' GROUP BY v ORDER BY v", groups },
                .{ "SELECT * FROM '{s}'", all.items },
                .{ "SELECT v FROM '{s}' ORDER BY v NULLS FIRST LIMIT 2", "v\n\"\"\n\"\"\n" },
                // Scalar functions, no LIMIT: the parallel scalar path.
                .{ "SELECT UPPER(v) AS u FROM '{s}' WHERE v = ''", upper_blank.items },
                .{ join_groups, want_join_groups },
            };
            for (cases) |c| {
                if (size.multi == 150_000 and std.mem.indexOf(u8, c[0], "JOIN") != null) continue;
                for ([_]usize{ 1, 4 }) |threads| {
                    const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
                    defer allocator.free(got);
                    std.testing.expectEqualStrings(c[1], got) catch |e| {
                        std.debug.print("single rows={d} threads={d} sql={s}\n", .{ size.single, threads, c[0] });
                        return e;
                    };
                }
            }
        }
    }
}

test "a quote inside an unquoted field stays literal on every path" {
    // `x"y` and `ab""c` written without surrounding quotes are literal text
    // (DuckDB agrees): only a quote at the start of a field opens a quoted
    // one. Paths that unescaped `""` anywhere turned ab""c into ab"c, and
    // COUNT(*)'s quote-parity count took x"y as opening a quoted field.
    // Three sizes: the sequential engine, then fewer workers than cores, then
    // one a core.
    const allocator = std.testing.allocator;
    const sizes = [_]struct { rows: usize, min: u64, max: u64 }{
        .{ .rows = 20_000, .min = 0, .max = 1 << 20 },
        .{ .rows = 150_000, .min = 5 << 20, .max = 10 << 20 },
        .{ .rows = 300_000, .min = 10 << 20, .max = 1 << 30 },
    };
    for (sizes) |size| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var n_x: usize = 0;
        var n_ab: usize = 0;
        var n_q: usize = 0;
        var n_p = [_]usize{0} ** 5;
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,s,pad\n");
            for (0..size.rows) |i| {
                try w.print("{d},", .{i});
                switch (i % 50) {
                    7 => {
                        try w.writeAll("x\"y");
                        n_x += 1;
                    },
                    13 => {
                        try w.writeAll("ab\"\"c");
                        n_ab += 1;
                    },
                    21 => {
                        try w.writeAll("\"q\"\"z\"");
                        n_q += 1;
                    },
                    else => {
                        try w.print("p{d}", .{i % 5});
                        n_p[i % 5] += 1;
                    },
                }
                try w.writeAll(",padding-to-make-the-file-large\n");
            }
            try w.flush();
        }
        const file_size = (try tmp.dir.statFile("input.csv")).size;
        try std.testing.expect(file_size >= size.min and file_size < size.max);

        var groups: std.ArrayList(u8) = .empty;
        defer groups.deinit(allocator);
        try groups.print(allocator, "s,COUNT(*)\n\"ab\"\"\"\"c\",{d}\n", .{n_ab});
        for (n_p, 0..) |n, k| try groups.print(allocator, "p{d},{d}\n", .{ k, n });
        try groups.print(allocator, "\"q\"\"z\",{d}\n\"x\"\"y\",{d}\n", .{ n_q, n_x });

        const count_all = try std.fmt.allocPrint(allocator, "COUNT(*)\n{d}\n", .{size.rows});
        defer allocator.free(count_all);
        const count_ab = try std.fmt.allocPrint(allocator, "COUNT(*)\n{d}\n", .{n_ab});
        defer allocator.free(count_ab);

        const cases = [_][2][]const u8{
            .{ "SELECT COUNT(*) FROM '{s}'", count_all },
            .{ "SELECT COUNT(*) FROM '{s}' WHERE s = 'ab\"\"c'", count_ab },
            .{ "SELECT s, COUNT(*) FROM '{s}' GROUP BY s ORDER BY s", groups.items },
            .{ "SELECT MIN(s), MAX(s) FROM '{s}'", "MIN(s),MAX(s)\n\"ab\"\"\"\"c\",\"x\"\"y\"\n" },
            .{ "SELECT id, s FROM '{s}' WHERE id = 7 OR id = 13 OR id = 21", "id,s\n7,\"x\"\"y\"\n13,\"ab\"\"\"\"c\"\n21,\"q\"\"z\"\n" },
            .{ "SELECT id, s FROM '{s}' WHERE s = 'x\"y' ORDER BY id LIMIT 2", "id,s\n7,\"x\"\"y\"\n57,\"x\"\"y\"\n" },
            .{ "SELECT s FROM '{s}' ORDER BY s LIMIT 2", "s\n\"ab\"\"\"\"c\"\n\"ab\"\"\"\"c\"\n" },
            .{ "SELECT s FROM '{s}' ORDER BY s DESC LIMIT 2", "s\n\"x\"\"y\"\n\"x\"\"y\"\n" },
        };
        for (cases) |c| {
            for ([_]usize{ 1, 4 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
                defer allocator.free(got);
                std.testing.expectEqualStrings(c[1], got) catch |e| {
                    std.debug.print("rows={d} threads={d} sql={s}\n", .{ size.rows, threads, c[0] });
                    return e;
                };
            }
        }
    }
}

test "COUNT(DISTINCT) skips empty values and counts each value once across workers" {
    // Over 10 MiB, with more values and more groups than a worker keeps to
    // itself (local_groups_max), so both go through the shared tables more
    // than once and every value is seen by every worker.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n_rows = 400_000;
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("g,big,v,none,pad\n");
        // v: 50,000 values, every eighth row empty. g: v's last digit, and x
        // with nothing but empty values. big: v without its last digit.
        for (0..n_rows) |i| {
            const v = i * 7919 % 50_000;
            if (i % 8 == 0)
                try w.print("x,{d},,,padding-to-make-it-large\n", .{v / 2})
            else
                try w.print("g{d},{d},{d},,padding-to-make-it-large\n", .{ v % 10, v / 2, v });
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 * 1024 * 1024);

    // What the file holds, counted here with plain arrays.
    const seen = try allocator.alloc(bool, 50_000);
    defer allocator.free(seen);
    @memset(seen, false);
    for (0..n_rows) |i| if (i % 8 != 0) {
        seen[i * 7919 % 50_000] = true;
    };
    var total: usize = 0;
    var per_group = [_]usize{0} ** 10;
    var pairs: usize = 0; // groups of `big` with two values
    for (seen, 0..) |s, v| if (s) {
        total += 1;
        per_group[v % 10] += 1;
        if (v % 2 == 1 and seen[v - 1]) pairs += 1;
    };
    const whole = try std.fmt.allocPrint(allocator, "COUNT(DISTINCT v),COUNT(DISTINCT none),COUNT(DISTINCT g)\n{d},0,11\n", .{total});
    defer allocator.free(whole);
    var by_g = std.ArrayList(u8){};
    defer by_g.deinit(allocator);
    try by_g.appendSlice(allocator, "g,COUNT(DISTINCT v),COUNT(DISTINCT none)\n");
    for (per_group, 0..) |n, g| try by_g.print(allocator, "g{d},{d},0\n", .{ g, n });
    try by_g.appendSlice(allocator, "x,0,0\n");

    for ([_]usize{ 1, 2, 4 }) |threads| {
        const all = try runLargeQueryForTest(allocator, &tmp, "SELECT COUNT(DISTINCT v), COUNT(DISTINCT none), COUNT(DISTINCT g) FROM '{s}'", .{ .threads = threads });
        defer allocator.free(all);
        try std.testing.expectEqualStrings(whole, all);
        const grouped = try runLargeQueryForTest(allocator, &tmp, "SELECT g, COUNT(DISTINCT v), COUNT(DISTINCT none) FROM '{s}' GROUP BY g ORDER BY g", .{ .threads = threads });
        defer allocator.free(grouped);
        try std.testing.expectEqualStrings(by_g.items, grouped);
        const many = try runLargeQueryForTest(allocator, &tmp, "SELECT big, COUNT(DISTINCT v) FROM '{s}' GROUP BY big HAVING COUNT(DISTINCT v) = 2", .{ .threads = threads });
        defer allocator.free(many);
        try std.testing.expectEqual(pairs + 1, std.mem.count(u8, many, "\n"));
    }
}

test "MIN and MAX of a text column agree across worker merges" {
    // Over 10 MiB so the scalar and GROUP BY workers run and their text
    // slots go through the merges. Each group's smallest and largest names
    // sit in different parts of the file, so a worker that drops its slot
    // or a merge that keeps the wrong side changes the answer.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("g,name,pad\n");
        const n_rows = 300_000;
        for (0..n_rows) |i| {
            const name: []const u8 = if (i == 1000) "AAA first" else if (i == n_rows - 1000) "zzz last" else "mmm";
            try w.print("g{d},{s}{d},padding-to-make-the-file-large\n", .{ i % 3, name, i % 7 });
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 * 1024 * 1024);
    const cases = [_][2][]const u8{
        .{ "SELECT MIN(name), MAX(name) FROM '{s}'", "MIN(name),MAX(name)\nAAA first6,zzz last2\n" },
        .{ "SELECT g, MIN(name), MAX(name) FROM '{s}' GROUP BY g ORDER BY g", "g,MIN(name),MAX(name)\ng0,mmm0,mmm6\ng1,AAA first6,mmm6\ng2,mmm0,zzz last2\n" },
    };
    for (cases) |c| {
        for ([_]usize{ 1, 2, 4 }) |threads| {
            const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
            defer allocator.free(got);
            try std.testing.expectEqualStrings(c[1], got);
        }
    }
}

test "CSV output quotes the delimiter and a lone empty field on every path" {
    // Every writer must quote a field holding the output delimiter (it was
    // only quoted for a comma, so with -d ';' the row "1;x;y" read back as
    // three fields) and write a one-column empty value as "" rather than a
    // blank line, which CSV readers skip. Small and over-10 MiB files at 1
    // and 4 threads cover the sequential, sort, top-N and parallel writers.
    // Shape 1 is mostly short plain values, so the full sort carries rows
    // inside its entries (parallel_mmap.formatInline) and must refuse the
    // few that need quotes.
    const allocator = std.testing.allocator;
    const quoted = [_][]const u8{ "\"\"", "\"x;y\"", "p", "\"say \"\"hi\"\"\"" };
    const Shape = struct {
        fn pick(shape: usize, i: usize) usize {
            if (shape == 0) return i % 4;
            return switch (i % 50) {
                0 => 1,
                1 => 0,
                else => 2,
            };
        }
    };
    for ([_][2]usize{ .{ 0, 2_000 }, .{ 0, 450_000 }, .{ 1, 450_000 } }) |sn| {
        const shape = sn[0];
        const n_rows = sn[1];
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("a;b;pad\n");
            for (0..n_rows) |i| try w.print("{d};{s};padding-to-make-the-file-large\n", .{ i, switch (Shape.pick(shape, i)) {
                0 => "",
                1 => "\"x;y\"",
                2 => "p",
                else => "\"say \"\"hi\"\"\"",
            } });
            try w.flush();
        }
        if (n_rows > 100_000) try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 * 1024 * 1024);

        // Expected bytes: b alone, and a;b, in file order.
        var want_b = std.ArrayList(u8){};
        defer want_b.deinit(allocator);
        var want_ab = std.ArrayList(u8){};
        defer want_ab.deinit(allocator);
        try want_b.appendSlice(allocator, "b\n");
        try want_ab.appendSlice(allocator, "a;b\n");
        for (0..n_rows) |i| {
            const k = Shape.pick(shape, i);
            try want_b.print(allocator, "{s}\n", .{quoted[k]});
            try want_ab.print(allocator, "{d};{s}\n", .{ i, if (k == 0) "" else quoted[k] });
        }
        const top = blk: {
            var end: usize = 0;
            var lines: usize = 0;
            while (lines < 11) : (lines += 1) end = std.mem.indexOfScalarPos(u8, want_b.items, end, '\n').? + 1;
            break :blk want_b.items[0..end];
        };
        const cases = [_][2][]const u8{
            .{ "SELECT b FROM '{s}'", want_b.items },
            .{ "SELECT b FROM '{s}' ORDER BY a", want_b.items },
            .{ "SELECT b FROM '{s}' ORDER BY a LIMIT 10", top },
            .{ "SELECT a, b FROM '{s}' ORDER BY a", want_ab.items },
        };
        for (cases) |c| {
            for ([_]usize{ 1, 4 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads, .delimiter = ';' });
                defer allocator.free(got);
                try std.testing.expectEqualStrings(c[1], got);
            }
        }
    }
}

test "GROUP BY group cache: a lookup that grows the map does not lose a count" {
    // getOrPut grows a full map even when the key is already there. Every
    // k<n> here is followed by a key that exists and then by itself again, so
    // whenever adding k<n> filled the map, "hot" grows it and the second k<n>
    // would count into the copy of its group the map had moved away from.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n_keys = 70_000;
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        const pad = "padding-to-make-the-file-large-enough-for-workers";
        try w.writeAll("k,v,pad\n");
        for (0..n_keys) |i| try w.print("k{d},1,{s}\nhot,1,{s}\nk{d},1,{s}\n", .{ i, pad, pad, i, pad });
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 * 1024 * 1024);
    const sql = "SELECT k, COUNT(*) AS n FROM '{s}' GROUP BY k HAVING COUNT(*) != 2";
    for ([_]usize{ 1, 2, 4 }) |threads| {
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
        defer allocator.free(got);
        try std.testing.expectEqualStrings("k,n\nhot,70000\n", got);
    }
}

test "GROUP BY group cache: same result as one thread with colliding keys and map growth" {
    // Workers keep recent groups in a small cache (GbWorkerCtx.group_cache).
    // Keys "k<n>" spread over the slots by length and last digit, many to a
    // slot, so they collide, and about 3000 groups make each worker's map
    // grow several times, which moves every value: a cached pointer must
    // not outlive that. Over 10 MiB so the parallel workers run.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("k,v,pad\n");
        var prng = std.Random.DefaultPrng.init(3);
        const r = prng.random();
        for (0..400_000) |i| {
            // Few groups early, then new groups keep arriving.
            const n_groups: usize = if (i < 50_000) 20 else 3000;
            try w.print("k{d},{d},padding-to-make-the-file-large\n", .{ r.uintLessThan(usize, n_groups), i % 97 });
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 * 1024 * 1024);
    const sql = "SELECT k, COUNT(*), SUM(v), MAX(v) FROM '{s}' GROUP BY k ORDER BY k";
    const want = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 1 });
    defer allocator.free(want);
    for ([_]usize{ 2, 4 }) |threads| {
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
        defer allocator.free(got);
        try std.testing.expectEqualStrings(want, got);
    }
}

test "parallel paths split exactly when quoted fields hold newlines" {
    // Quoted fields here hold newlines followed by text that looks like a
    // whole record ("7,3,gX"), so a worker boundary guessed at a newline
    // inside one starts a worker mid-record, where it reads bogus gX rows.
    // Every boundary must be checked and moved (csv.ChunkPlan); the
    // one-thread run, which never splits, is the reference. Over 10 MiB so
    // the GROUP BY and aggregate paths run in parallel too.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,t,g\n");
        var prng = std.Random.DefaultPrng.init(7);
        const r = prng.random();
        for (0..240_000) |i| { // about 12 MB
            const k = r.uintLessThan(usize, 7);
            if (k == 0) {
                try w.print("{d},plain,g{d}\n", .{ i, i % 3 });
                continue;
            }
            try w.print("{d},\"q", .{i});
            for (0..k) |j| try w.print("\n{d},{d},gX", .{ i, j });
            if (r.boolean()) try w.writeAll("\n\"\",x");
            try w.print("\n\",g{d}\n", .{i % 3});
        }
        try w.flush();
    }
    // Checked by name once closed: Windows refuses stat on a write-only handle.
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 * 1024 * 1024);
    const queries = [_][]const u8{
        "SELECT g, COUNT(*), SUM(id) FROM '{s}' GROUP BY g ORDER BY g",
        "SELECT DISTINCT g FROM '{s}' ORDER BY g",
        "SELECT COUNT(*), SUM(id), COUNT(DISTINCT g), MIN(t) FROM '{s}'",
        "SELECT UPPER(g), id FROM '{s}'",
        "SELECT id, t, g FROM '{s}'",
        "SELECT id, g FROM '{s}' ORDER BY id DESC",
        "SELECT id, t FROM '{s}' ORDER BY id DESC LIMIT 5",
        "SELECT id, g FROM '{s}' WHERE id > 5 LIMIT 100000",
    };
    for (queries) |sql| {
        const want = try runReferenceForTest(allocator, &tmp, sql, .{});
        defer allocator.free(want);
        // The reference itself must not see the record-like text as rows.
        if (std.mem.startsWith(u8, sql, "SELECT g,")) try std.testing.expect(std.mem.indexOf(u8, want, "gX") == null);
        for ([_]usize{ 1, 2, 3, 8 }) |threads| {
            const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
            defer allocator.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }
}

test "a file of a few MiB: workers give the one-thread result" {
    // Between 1 and 10 MiB aggregates, GROUP BY, plain scans and sorts run on
    // workers (scanWorkers), each with a chunk of a few hundred KiB. The quoted
    // fields hold newlines followed by text that looks like a whole record,
    // as in the test above, and one record is about 400 KiB, longer than a
    // chunk: the workers whose chunks fall inside it have no record of their
    // own. The one-thread run is the reference.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,t,g,a\n");
        var prng = std.Random.DefaultPrng.init(11);
        const r = prng.random();
        for (0..60_000) |i| { // about 3 MB
            const k = r.uintLessThan(usize, 7);
            const cents = i * 37 % 100_003; // a: an amount with two decimals
            if (k == 0) {
                try w.print("{d},plain,g{d},{d}.{d:0>2}\n", .{ i, i % 3, cents / 100, cents % 100 });
                continue;
            }
            try w.print("{d},\"q", .{i});
            const lines: usize = if (i == 30_000) 60_000 else k;
            for (0..lines) |j| try w.print("\n{d},{d},gX", .{ i % 10, j % 10 });
            if (r.boolean()) try w.writeAll("\n\"\",x");
            try w.print("\n\",g{d},{d}.{d:0>2}\n", .{ i % 3, cents / 100, cents % 100 });
        }
        try w.flush();
    }
    const size = (try tmp.dir.statFile("input.csv")).size;
    try std.testing.expect(size > 2 * 1024 * 1024 and size < 10 * 1024 * 1024);
    const queries = [_][]const u8{
        "SELECT g, COUNT(*), SUM(id) FROM '{s}' GROUP BY g ORDER BY g",
        "SELECT g, MIN(t), MAX(id), AVG(id) FROM '{s}' WHERE id > 100 GROUP BY g ORDER BY g",
        "SELECT DISTINCT g FROM '{s}' ORDER BY g",
        "SELECT COUNT(*), SUM(id), COUNT(DISTINCT g), MIN(t) FROM '{s}'",
        "SELECT COUNT(*), MAX(id) FROM '{s}' WHERE g = 'g1'",
        "SELECT g, SUM(a), AVG(a) FROM '{s}' GROUP BY g ORDER BY g",
        // Plain scans and sorts.
        "SELECT id, t, g, a FROM '{s}'",
        "SELECT id, g FROM '{s}' WHERE id > 5 AND g = 'g2'",
        "SELECT id, a FROM '{s}' WHERE t LIKE 'pl%'",
        "SELECT id, g FROM '{s}' ORDER BY id DESC",
        "SELECT id, a FROM '{s}' ORDER BY a DESC, id",
        "SELECT id, t FROM '{s}' ORDER BY id DESC LIMIT 5",
    };
    for (queries) |sql| {
        const want = try runReferenceForTest(allocator, &tmp, sql, .{});
        defer allocator.free(want);
        if (std.mem.startsWith(u8, sql, "SELECT g,")) try std.testing.expect(std.mem.indexOf(u8, want, "gX") == null);
        for ([_]usize{ 1, 2, 3, 8, 64 }) |threads| {
            const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
            defer allocator.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    // VARIANCE and STDDEV merge their workers' Welford partials
    // (welfordMerge), and that merge rounds differently for each split of the
    // rows: the last two or three digits move with the thread count, here as
    // they do above 10 MiB. They must agree well past the digits anyone reads.
    const var_sql = "SELECT g, VARIANCE(a), STDDEV(a) FROM '{s}' GROUP BY g ORDER BY g";
    const var_want = try runLargeQueryForTest(allocator, &tmp, var_sql, .{ .threads = 1 });
    defer allocator.free(var_want);
    for ([_]usize{ 2, 3, 8, 64 }) |threads| {
        const got = try runLargeQueryForTest(allocator, &tmp, var_sql, .{ .threads = threads });
        defer allocator.free(got);
        var want_it = std.mem.tokenizeAny(u8, var_want, ",\n");
        var got_it = std.mem.tokenizeAny(u8, got, ",\n");
        while (want_it.next()) |want_tok| {
            const got_tok = got_it.next().?;
            const want_num = std.fmt.parseFloat(f64, want_tok) catch {
                try std.testing.expectEqualStrings(want_tok, got_tok);
                continue;
            };
            try std.testing.expectApproxEqRel(want_num, try std.fmt.parseFloat(f64, got_tok), 1e-10);
        }
        try std.testing.expect(got_it.next() == null);
    }
}

test "multi-column ORDER BY on the parallel path writes what the sequential engine writes" {
    // Every key has few
    // distinct values, so rows tie on one key and are ordered by the next,
    // and many rows tie on all of them and must keep file order. b holds -0
    // and 0, which compare equal. The sequential engine's MultiKeyCtx is
    // the reference. name is text, so a query sorting on it, like one with
    // more keys than a sort entry holds, sorts rows (rowSort).
    // A full sort of narrow columns carries each row's output in its sort
    // entry; some names are quoted with a comma, hold a doubled quote or
    // are too long for that, and those rows are read from the file.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var w = f.writer(&buf);
        try w.interface.writeAll("id,a,b,c,name,pad\n");
        const bs = [_][]const u8{ "-0", "0", "1.5", "-2", "3e1", "7", "0.25" };
        var x: u64 = 0x2545F4914F6CDD1D;
        for (0..120_000) |i| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            try w.interface.print("{d},{d},{s},{d},", .{ i, x % 21, bs[(x >> 8) % bs.len], @as(i64, @intCast((x >> 16) % 11)) - 5 });
            if (i % 97 == 5) {
                try w.interface.print("\"p,{d}\"", .{i % 7});
            } else if (i % 89 == 3) {
                try w.interface.print("\"say \"\"hi\"\" {d}\"", .{i % 5});
            } else if (i % 79 == 2) {
                // 14, 15 and 16 bytes: a 2-word payload holds 15.
                try w.interface.writeAll("qqqqqqqqqqqqqqqq"[0 .. 14 + i % 3]);
            } else if (i % 83 == 1) {
                try w.interface.print("a-name-much-longer-than-a-payload-{d}", .{i % 3});
            } else {
                try w.interface.print("n{d}", .{(x >> 24) % 100});
            }
            try w.interface.writeAll("," ++ ("padding-" ** 10) ++ "\n");
        }
        try w.interface.flush();
        try std.testing.expect(try f.getEndPos() > 10 * 1024 * 1024);
    }

    const queries = [_][]const u8{
        "SELECT * FROM '{s}' ORDER BY a, b",
        "SELECT id, b AS bb FROM '{s}' ORDER BY bb DESC, 1",
        "SELECT id, name FROM '{s}' ORDER BY a DESC, b",
        "SELECT name, c FROM '{s}' ORDER BY c, a",
        "SELECT name FROM '{s}' ORDER BY b, a DESC",
        // One key: the same entry sort, radix-sorted in pieces.
        "SELECT id, name FROM '{s}' ORDER BY b DESC",
        "SELECT name FROM '{s}' ORDER BY a",
        "SELECT * FROM '{s}' ORDER BY c",
        "SELECT id, a FROM '{s}' ORDER BY c, a DESC, b, id DESC LIMIT 50000",
        "SELECT * FROM '{s}' WHERE c > 0 ORDER BY b, a DESC LIMIT 1000",
        "SELECT id, a FROM '{s}' ORDER BY a, b LIMIT 0",
        "SELECT id FROM '{s}' ORDER BY b DESC, c LIMIT 200000",
        "SELECT id, name FROM '{s}' ORDER BY a, name LIMIT 5000",
    };
    for (queries) |sql| {
        const want = try runReferenceForTest(allocator, &tmp, sql, .{});
        defer allocator.free(want);
        for ([_]usize{ 1, 3, 4 }) |threads| {
            const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
            defer allocator.free(got);
            std.testing.expectEqualStrings(want, got) catch |err| {
                std.debug.print("query: {s}, threads: {d}\n", .{ sql, threads });
                return err;
            };
        }
    }

    // The reference itself: a ASC, then b ASC with -0 = 0, then file order.
    const out = try runLargeQueryForTest(allocator, &tmp, "SELECT id, a, b FROM '{s}' ORDER BY a, b", .{ .threads = 4 });
    defer allocator.free(out);
    var lines = std.mem.splitScalar(u8, out, '\n');
    _ = lines.next();
    var prev: ?[3]f64 = null;
    var n: usize = 0;
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        var it = std.mem.splitScalar(u8, line, ',');
        var cur: [3]f64 = undefined;
        for (&cur) |*v| v.* = try std.fmt.parseFloat(f64, it.next().?);
        if (prev) |p| {
            const in_order = p[1] < cur[1] or (p[1] == cur[1] and (p[2] < cur[2] or (p[2] == cur[2] and p[0] < cur[0])));
            try std.testing.expect(in_order);
        }
        prev = cur;
        n += 1;
    }
    try std.testing.expectEqual(@as(usize, 120_000), n);
}

test "ORDER BY on the parallel path: CRLF, empty fields, key in the last column, quoted rows mixed in" {
    // Over 10 MiB so threads = 4 takes parallel_mmap's sort worker, which
    // splits unquoted records in one fused pass and quoted ones the old way.
    // The key is the last field, so a stray '\r' left on it would break the
    // numeric sort; the last line has no newline.
    const allocator = std.testing.allocator;
    const n_rows: usize = 400_000;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const keyOf = struct {
        fn f(i: usize) usize {
            return (i * 7919) % n_rows;
        }
    }.f;
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var w = f.writer(&buf);
        try w.interface.writeAll("id,mid,key\r\n");
        for (0..n_rows) |i| {
            const sep = if (i + 1 == n_rows) "" else "\r\n";
            if (i % 11 == 0) {
                try w.interface.print("{d},\"q, {d}\",{d}{s}", .{ i, i, keyOf(i), sep });
            } else if (i % 3 == 0) {
                try w.interface.print("{d},,{d}{s}", .{ i, keyOf(i), sep });
            } else {
                try w.interface.print("{d},middle-field-padding-padding,{d}{s}", .{ i, keyOf(i), sep });
            }
        }
        try w.interface.flush();
    }
    const by_key = try allocator.alloc(usize, n_rows);
    defer allocator.free(by_key);
    for (0..n_rows) |i| by_key[keyOf(i)] = i;

    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    for ([_]?usize{ null, 1000 }) |limit| {
        var expected: std.Io.Writer.Allocating = .init(allocator);
        defer expected.deinit();
        try expected.writer.writeAll("id,mid,key\n");
        var k: usize = n_rows;
        var written: usize = 0;
        while (k > 0 and (limit == null or written < limit.?)) : (written += 1) {
            k -= 1;
            const i = by_key[k];
            if (i % 11 == 0) {
                try expected.writer.print("{d},\"q, {d}\",{d}\n", .{ i, i, k });
            } else if (i % 3 == 0) {
                try expected.writer.print("{d},,{d}\n", .{ i, k });
            } else {
                try expected.writer.print("{d},middle-field-padding-padding,{d}\n", .{ i, k });
            }
        }
        const sql = if (limit) |l|
            try std.fmt.allocPrint(allocator, "SELECT * FROM '{s}' ORDER BY key DESC LIMIT {d}", .{ in_path, l })
        else
            try std.fmt.allocPrint(allocator, "SELECT * FROM '{s}' ORDER BY key DESC", .{in_path});
        defer allocator.free(sql);
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{ .threads = 4 });
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 64 * 1024 * 1024);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(expected.written(), out);
    }
}

test "rows wider than 256 fields: every engine path gives the narrow file's answers" {
    // A 300-column file and a narrow file holding only the columns the
    // queries use must give the same output. Sizes pick the engine: small →
    // sequential, over 1 MiB → parallel_mmap. Every 7th row quotes c150 around a comma, so
    // wide rows take both the quote-free and the quote-aware splits.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n_cols = 300;
    const Case = struct { rows: usize, threads: usize };
    const cases = [_]Case{
        .{ .rows = 1_000, .threads = 1 },
        .{ .rows = 12_000, .threads = 1 },
        .{ .rows = 24_000, .threads = 4 },
    };
    const queries = [_][]const u8{
        "SELECT c0, c150, c299 FROM '{s}' WHERE c1 = 3",
        "SELECT SUM(c299) FROM '{s}'",
        "SELECT c299 FROM '{s}' WHERE c1 > 5 AND c0 < 500",
        "SELECT c0, c150, c299 FROM '{s}' ORDER BY c299 DESC",
        "SELECT c0, c299 FROM '{s}' ORDER BY c299 DESC LIMIT 10",
        "SELECT c1, COUNT(*), SUM(c299) FROM '{s}' GROUP BY c1",
    };
    for (cases) |cs| {
        const keyOf = struct {
            fn f(i: usize, n: usize) usize {
                return (i * 7919) % n;
            }
        }.f;
        var wide: std.Io.Writer.Allocating = .init(allocator);
        defer wide.deinit();
        var narrow: std.Io.Writer.Allocating = .init(allocator);
        defer narrow.deinit();
        for (0..n_cols) |k| try wide.writer.print("{s}c{d}", .{ if (k == 0) "" else ",", k });
        try wide.writer.writeAll("\n");
        try narrow.writer.writeAll("c0,c1,c150,c299\n");
        for (0..cs.rows) |i| {
            var c150_buf: [32]u8 = undefined;
            const c150 = if (i % 7 == 0) try std.fmt.bufPrint(&c150_buf, "\"x,{d}\"", .{i}) else "v";
            const key = keyOf(i, cs.rows);
            for (0..n_cols) |k| {
                if (k > 0) try wide.writer.writeAll(",");
                switch (k) {
                    0 => try wide.writer.print("{d}", .{i}),
                    1 => try wide.writer.print("{d}", .{i % 10}),
                    150 => try wide.writer.writeAll(c150),
                    299 => try wide.writer.print("{d}", .{key}),
                    else => try wide.writer.writeAll("z"),
                }
            }
            try wide.writer.writeAll("\n");
            try narrow.writer.print("{d},{d},{s},{d}\n", .{ i, i % 10, c150, key });
        }
        try tmp.dir.writeFile(.{ .sub_path = "wide.csv", .data = wide.written() });
        try tmp.dir.writeFile(.{ .sub_path = "narrow.csv", .data = narrow.written() });
        var wide_path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const wide_path = try tmp.dir.realpath("wide.csv", &wide_path_buf);
        var narrow_path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const narrow_path = try tmp.dir.realpath("narrow.csv", &narrow_path_buf);

        const run = struct {
            fn f(a: Allocator, dir: std.fs.Dir, sql: []const u8, threads: usize) ![]u8 {
                var query = try parser.parse(a, sql);
                defer query.deinit();
                const out_file = try dir.createFile("out.csv", .{ .read = true });
                defer out_file.close();
                try execute(a, query, out_file, .{ .threads = threads });
                try out_file.seekTo(0);
                return out_file.readToEndAlloc(a, 256 * 1024 * 1024);
            }
        }.f;

        // SELECT * writes the input back unchanged: same quoting, same order.
        {
            const sql = try std.fmt.allocPrint(allocator, "SELECT * FROM '{s}'", .{wide_path});
            defer allocator.free(sql);
            const out = try run(allocator, tmp.dir, sql, cs.threads);
            defer allocator.free(out);
            try std.testing.expectEqualStrings(wide.written(), out);
        }
        inline for (queries) |q| {
            const wide_sql = try std.fmt.allocPrint(allocator, q, .{wide_path});
            defer allocator.free(wide_sql);
            const narrow_sql = try std.fmt.allocPrint(allocator, q, .{narrow_path});
            defer allocator.free(narrow_sql);
            const got = try run(allocator, tmp.dir, wide_sql, cs.threads);
            defer allocator.free(got);
            const want = try run(allocator, tmp.dir, narrow_sql, cs.threads);
            defer allocator.free(want);
            if (comptime std.mem.indexOf(u8, q, "GROUP BY") != null) {
                // Group order is not defined; compare the sorted lines.
                const sortLines = struct {
                    fn f(a: Allocator, text: []const u8) ![][]const u8 {
                        var lines: std.ArrayListUnmanaged([]const u8) = .{};
                        var it = std.mem.splitScalar(u8, text, '\n');
                        while (it.next()) |l| try lines.append(a, l);
                        std.mem.sort([]const u8, lines.items, {}, struct {
                            fn lt(_: void, x: []const u8, y: []const u8) bool {
                                return std.mem.lessThan(u8, x, y);
                            }
                        }.lt);
                        return lines.toOwnedSlice(a);
                    }
                }.f;
                const g = try sortLines(allocator, got);
                defer allocator.free(g);
                const w = try sortLines(allocator, want);
                defer allocator.free(w);
                try std.testing.expectEqual(w.len, g.len);
                for (w, g) |x, y| try std.testing.expectEqualStrings(x, y);
            } else {
                std.testing.expectEqualStrings(want, got) catch |e| {
                    std.debug.print("rows={d} threads={d} {s}\n", .{ cs.rows, cs.threads, q });
                    return e;
                };
            }
        }
    }
}

test "a row wider than the header: extra fields are ignored on every engine path" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][2]usize{ .{ 2_000, 1 }, .{ 450_000, 1 }, .{ 900_000, 4 } }) |cs| {
        var data: std.Io.Writer.Allocating = .init(allocator);
        defer data.deinit();
        var want: std.Io.Writer.Allocating = .init(allocator);
        defer want.deinit();
        try data.writer.writeAll("a,b,c\n");
        try want.writer.writeAll("a,b,c\n");
        for (0..cs[0]) |i| {
            try data.writer.print("{d},b,{d}", .{ i, i });
            if (i == cs[0] / 2) for (0..300) |k| try data.writer.print(",{d}", .{k});
            try data.writer.writeAll("\n");
            try want.writer.print("{d},b,{d}\n", .{ i, i });
        }
        try tmp.dir.writeFile(.{ .sub_path = "ragged.csv", .data = data.written() });
        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = try tmp.dir.realpath("ragged.csv", &path_buf);
        const sql = try std.fmt.allocPrint(allocator, "SELECT * FROM '{s}'", .{path});
        defer allocator.free(sql);
        var query = try parser.parse(allocator, sql);
        defer query.deinit();
        const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
        defer out_file.close();
        try execute(allocator, query, out_file, .{ .threads = cs[1] });
        try out_file.seekTo(0);
        const out = try out_file.readToEndAlloc(allocator, 64 * 1024 * 1024);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(want.written(), out);
    }
}

test "quoted header names and --no-input-header read the same on every engine path" {
    // Sizes pick the engine: small → sequential, over 1 MiB → parallel_mmap.
    // One thread had an engine of its own that split the header on every
    // delimiter, so a quoted name holding one shifted every later column, and it
    // ignored --no-input-header.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][2]usize{ .{ 1_000, 1 }, .{ 450_000, 1 }, .{ 900_000, 4 } }) |cs| {
        var data: std.Io.Writer.Allocating = .init(allocator);
        defer data.deinit();
        try data.writer.writeAll("\"id, number\",\"na,me\",\"qu\"\"ote\",val\r\n");
        for (0..cs[0]) |i| try data.writer.print("{d},n{d},q,{d}\r\n", .{ i, i, i % 97 });
        try tmp.dir.writeFile(.{ .sub_path = "h.csv", .data = data.written() });
        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const path = try tmp.dir.realpath("h.csv", &path_buf);

        var want_star: std.Io.Writer.Allocating = .init(allocator);
        defer want_star.deinit();
        try want_star.writer.writeAll("\"id, number\",\"na,me\",\"qu\"\"ote\",val\n");
        var want_noh: std.Io.Writer.Allocating = .init(allocator);
        defer want_noh.deinit();
        try want_noh.writer.writeAll("c2,c4\n\"na,me\",val\n");
        for (0..cs[0]) |i| if (i % 97 == 5) {
            try want_star.writer.print("{d},n{d},q,5\n", .{ i, i });
            try want_noh.writer.print("n{d},5\n", .{i});
        };

        const Run = struct { sql: []const u8, no_input_header: bool, want: []const u8 };
        const star_sql = try std.fmt.allocPrint(allocator, "SELECT * FROM '{s}' WHERE val = 5", .{path});
        defer allocator.free(star_sql);
        const noh_sql = try std.fmt.allocPrint(allocator, "SELECT c2, c4 FROM '{s}' WHERE c4 = 'val' OR c4 = '5'", .{path});
        defer allocator.free(noh_sql);
        const runs = [_]Run{
            .{ .sql = star_sql, .no_input_header = false, .want = want_star.written() },
            .{ .sql = noh_sql, .no_input_header = true, .want = want_noh.written() },
        };
        for (runs) |r| {
            var query = try parser.parse(allocator, r.sql);
            defer query.deinit();
            const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
            defer out_file.close();
            try execute(allocator, query, out_file, .{ .threads = cs[1], .no_input_header = r.no_input_header });
            try out_file.seekTo(0);
            const out = try out_file.readToEndAlloc(allocator, 16 * 1024 * 1024);
            defer allocator.free(out);
            std.testing.expectEqualStrings(r.want, out) catch |e| {
                std.debug.print("rows={d} threads={d} {s}\n", .{ cs[0], cs[1], r.sql });
                return e;
            };
        }
    }
}

test "ORDER BY a function's result sorts it as DuckDB types it" {
    // DuckDB types CAST AS VARCHAR, REPLACE, CONCAT, STRFTIME and a CASE with
    // string results as text, LENGTH and ABS as numbers, and COALESCE by its
    // arguments. csvql sorted every function's result as a number when it
    // looked like one: `10 < 100 < 3 < 9` came out `3 < 9 < 10 < 100`.
    // STRFTIME also takes DuckDB's argument order, and of an empty date is
    // NULL, not the format's literal characters.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "n,t,d\n10,b,2024-01-05\n9,B,2023-12-31\n100,a10,2024-01-05\n,a9,\n3,a100,2022-02-01\n";
    const cases = [_][2][]const u8{
        .{ "SELECT CAST(n AS VARCHAR) AS v FROM '{s}' ORDER BY v", "v\n10\n100\n3\n9\n\"\"\n" },
        .{ "SELECT CAST(n AS VARCHAR) AS v FROM '{s}' ORDER BY v DESC", "v\n9\n3\n100\n10\n\"\"\n" },
        .{ "SELECT replace(t, 'a', '') AS v FROM '{s}' ORDER BY v", "v\n10\n100\n9\nB\nb\n" },
        .{ "SELECT concat(n, 'x') AS v FROM '{s}' ORDER BY v", "v\n100x\n10x\n3x\n9x\nx\n" },
        .{ "SELECT CASE WHEN n > 9 THEN '5' ELSE '10' END AS v, n FROM '{s}' ORDER BY v, n", "v,n\n10,3\n10,9\n10,\n5,10\n5,100\n" },
        .{ "SELECT CASE WHEN n > 9 THEN 5 ELSE 10 END AS v, n FROM '{s}' ORDER BY v, n", "v,n\n5,10\n5,100\n10,3\n10,9\n10,\n" },
        .{ "SELECT length(t) AS v, t FROM '{s}' ORDER BY v DESC, t", "v,t\n4,a100\n3,a10\n2,a9\n1,B\n1,b\n" },
        .{ "SELECT coalesce(n, 5) AS v FROM '{s}' ORDER BY v", "v\n3\n5\n9\n10\n100\n" },
        .{ "SELECT coalesce(t, 'x') AS v FROM '{s}' ORDER BY v", "v\nB\na10\na100\na9\nb\n" },
        .{ "SELECT coalesce(n, 'x') AS v FROM '{s}' ORDER BY v", "v\n10\n100\n3\n9\nx\n" },
        .{ "SELECT strftime(d, '%m/%d') AS v FROM '{s}' ORDER BY v", "v\n01/05\n01/05\n02/01\n12/31\n\"\"\n" },
        .{ "SELECT strftime('%m/%d', d) AS v FROM '{s}' ORDER BY v DESC", "v\n12/31\n02/01\n01/05\n01/05\n\"\"\n" },
        .{ "SELECT strftime(d, '%Y') AS y, COUNT(*) FROM '{s}' GROUP BY strftime(d, '%Y') ORDER BY y", "y,COUNT(*)\n2022,1\n2023,1\n2024,2\n,1\n" },
    };
    for (cases) |c| {
        const got = try runQueryForTest(allocator, &tmp, data, c[0]);
        defer allocator.free(got);
        std.testing.expectEqualStrings(c[1], got) catch |e| {
            std.debug.print("sql={s}\n", .{c[0]});
            return e;
        };
    }
    // LENGTH is a number: 2 < 9 < 12, where text would give 12 < 2 < 9.
    const got = try runQueryForTest(allocator, &tmp, "t\nabcdefghijkl\nab\nabcdefghi\n", "SELECT length(t) AS v FROM '{s}' ORDER BY v");
    defer allocator.free(got);
    try std.testing.expectEqualStrings("v\n2\n9\n12\n", got);
}

test "0b binary and NaN values read as DuckDB does on every path" {
    // DuckDB reads `0b101` as 5 and orders NaN (`nan`, `NaN`, `-nan`) after
    // every number and equal to itself: MAX is NaN, `v > k` keeps NaN rows.
    // csvql skipped binary values, sorted `-nan` before every number and let
    // NaN drop out of comparisons. Three sizes: the sequential engine,
    // then fewer workers than cores, then one a core; full sorts, top-N, WHERE and aggregates.
    const allocator = std.testing.allocator;
    const sizes = [_]struct { rows: usize, min: u64, max: u64 }{
        .{ .rows = 20_000, .min = 0, .max = 1 << 20 },
        .{ .rows = 150_000, .min = 5 << 20, .max = 10 << 20 },
        .{ .rows = 300_000, .min = 10 << 20, .max = 1 << 30 },
    };
    const Kind = enum { num, nan, empty };
    const Row = struct { id: usize, kind: Kind, v: i64 };
    for (sizes) |size| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        var rows: std.ArrayList(Row) = .empty;
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,v,pad\n");
            const nans = [_][]const u8{ "nan", "NaN", "-nan" };
            for (0..size.rows) |i| {
                const half: i64 = @intCast(size.rows / 2);
                const nv: i64 = @as(i64, @intCast((i * 7919) % size.rows)) - half;
                if (i % 23 == 11) {
                    try rows.append(aa, .{ .id = i, .kind = .empty, .v = 0 });
                    try w.print("{d},,padding-to-make-the-file-large\n", .{i});
                } else if (i % 13 == 3) {
                    try rows.append(aa, .{ .id = i, .kind = .nan, .v = 0 });
                    try w.print("{d},{s},padding-to-make-the-file-large\n", .{ i, nans[i % 3] });
                } else {
                    try rows.append(aa, .{ .id = i, .kind = .num, .v = nv });
                    if (nv >= 0 and i % 17 == 5)
                        try w.print("{d},0b{b},padding-to-make-the-file-large\n", .{ i, nv })
                    else
                        try w.print("{d},{d},padding-to-make-the-file-large\n", .{ i, nv });
                }
            }
            try w.flush();
        }
        const file_size = (try tmp.dir.statFile("input.csv")).size;
        try std.testing.expect(file_size >= size.min and file_size < size.max);

        const Ord = struct {
            // ASC: numbers, NaN, then NULL; ties by id.
            fn asc(_: void, a: Row, b: Row) bool {
                if (a.kind != b.kind) return @intFromEnum(a.kind) < @intFromEnum(b.kind);
                if (a.kind == .num and a.v != b.v) return a.v < b.v;
                return a.id < b.id;
            }
            // DESC: NaN, numbers high to low, then NULL; ties by id.
            fn desc(_: void, a: Row, b: Row) bool {
                const ra: u8 = switch (a.kind) {
                    .nan => 0,
                    .num => 1,
                    .empty => 2,
                };
                const rb: u8 = switch (b.kind) {
                    .nan => 0,
                    .num => 1,
                    .empty => 2,
                };
                if (ra != rb) return ra < rb;
                if (a.kind == .num and a.v != b.v) return a.v > b.v;
                return a.id < b.id;
            }
        };
        const asc = try aa.dupe(Row, rows.items);
        std.mem.sort(Row, asc, {}, Ord.asc);
        const desc = try aa.dupe(Row, rows.items);
        std.mem.sort(Row, desc, {}, Ord.desc);
        var asc_ids: std.ArrayList(u8) = .empty;
        try asc_ids.appendSlice(aa, "id\n");
        for (asc) |r| try asc_ids.print(aa, "{d}\n", .{r.id});
        var desc_ids: std.ArrayList(u8) = .empty;
        try desc_ids.appendSlice(aa, "id\n");
        for (desc) |r| try desc_ids.print(aa, "{d}\n", .{r.id});
        var desc_top: std.ArrayList(u8) = .empty;
        try desc_top.appendSlice(aa, "id\n");
        for (desc[0..4]) |r| try desc_top.print(aa, "{d}\n", .{r.id});
        var asc_top: std.ArrayList(u8) = .empty;
        try asc_top.appendSlice(aa, "id\n");
        for (asc[0..4]) |r| try asc_top.print(aa, "{d}\n", .{r.id});

        const k: i64 = @intCast(size.rows / 4);
        var above: usize = 0;
        var sum: i64 = 0;
        var lo: i64 = std.math.maxInt(i64);
        var lo3: i64 = std.math.maxInt(i64); // rows from id 3, a NaN, on
        var hi: i64 = std.math.minInt(i64);
        for (rows.items) |r| switch (r.kind) {
            .nan => above += 1,
            .num => {
                if (r.v > k) above += 1;
                sum += r.v;
                lo = @min(lo, r.v);
                if (r.id >= 3) lo3 = @min(lo3, r.v);
                hi = @max(hi, r.v);
            },
            .empty => {},
        };
        const cases = [_][2][]const u8{
            .{ "SELECT id FROM '{s}' ORDER BY v, id", asc_ids.items },
            .{ "SELECT id FROM '{s}' ORDER BY v DESC, id", desc_ids.items },
            .{ "SELECT id FROM '{s}' ORDER BY v DESC, id LIMIT 4", desc_top.items },
            .{ "SELECT id FROM '{s}' ORDER BY v, id LIMIT 4", asc_top.items },
            .{ "SELECT MAX(v), MIN(v) FROM '{s}'", try std.fmt.allocPrint(aa, "MAX(v),MIN(v)\nnan,{d}\n", .{lo}) },
            .{ "SELECT MAX(v) FROM '{s}' WHERE v < 1e300", try std.fmt.allocPrint(aa, "MAX(v)\n{d}\n", .{hi}) },
            .{ "SELECT SUM(v) FROM '{s}' WHERE v <= 1e300", try std.fmt.allocPrint(aa, "SUM(v)\n{d}\n", .{sum}) },
            .{ "SELECT COUNT(*) FROM '{s}' WHERE v > {k}", try std.fmt.allocPrint(aa, "COUNT(*)\n{d}\n", .{above}) },
            .{ "SELECT MIN(v) FROM '{s}' WHERE v > 1e300", "MIN(v)\nnan\n" },
            .{ "SELECT MIN(v) FROM '{s}' WHERE id >= 3", try std.fmt.allocPrint(aa, "MIN(v)\n{d}\n", .{lo3}) },
        };
        var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
        const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
        for (cases) |c| {
            const with_path = try std.mem.replaceOwned(u8, aa, c[0], "{s}", in_path);
            const sql = try std.mem.replaceOwned(u8, aa, with_path, "{k}", try std.fmt.allocPrint(aa, "{d}", .{k}));
            var query = try parser.parse(allocator, sql);
            defer query.deinit();
            const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
            defer out_file.close();
            try execute(allocator, query, out_file, .{});
            try out_file.seekTo(0);
            const got = try out_file.readToEndAlloc(aa, 64 << 20);
            std.testing.expectEqualStrings(c[1], got) catch |e| {
                std.debug.print("rows={d} sql={s}\n", .{ size.rows, c[0] });
                return e;
            };
        }
    }
}

test "empty values sort as NULL: last by default, first with NULLS FIRST, on every path" {
    // DuckDB reads an empty value (bare or "") as NULL and sorts NULLs last
    // for ASC and DESC alike; csvql sorted them as the smallest value. Three
    // sizes: the sequential engine, then fewer workers than cores, then one a
    // core; full sorts, top-N (the heap), multi-key and GROUP BY. t also checks
    // text top-N past the first 8 bytes, which the heap's radix key alone does
    // not order.
    const allocator = std.testing.allocator;
    const sizes = [_]struct { rows: usize, min: u64, max: u64 }{
        .{ .rows = 12_000, .min = 0, .max = 1 << 20 },
        .{ .rows = 150_000, .min = 5 << 20, .max = 10 << 20 },
        .{ .rows = 300_000, .min = 10 << 20, .max = 1 << 30 },
    };
    for (sizes) |size| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        var ns: std.ArrayList(i64) = .empty; // non-empty n values
        var ts: std.ArrayList([]const u8) = .empty; // non-empty t values
        var null_ids: std.ArrayList(usize) = .empty; // rows whose n is empty
        var g_null_ids: std.ArrayList(usize) = .empty; // rows whose g is empty
        var g_counts = [_]usize{0} ** 3;
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,n,t,g,pad\n");
            for (0..size.rows) |i| {
                const half: i64 = @intCast(size.rows / 2);
                const nv: i64 = @as(i64, @intCast((i * 7919) % size.rows)) - half;
                const n_txt = if (i % 9 == 4) "" else if (i % 37 == 5) "\"\"" else try std.fmt.allocPrint(aa, "{d}", .{nv});
                if (n_txt.len == 0 or n_txt[0] == '"') try null_ids.append(aa, i) else try ns.append(aa, nv);
                const t_txt = if (i % 11 == 7) "" else try std.fmt.allocPrint(aa, "commonprefix_{d:0>6}", .{(i * 104729) % size.rows});
                if (t_txt.len > 0) try ts.append(aa, t_txt);
                const g_txt = if (i % 5 == 0) "" else try std.fmt.allocPrint(aa, "{d}", .{i % 3});
                if (g_txt.len == 0) try g_null_ids.append(aa, i) else g_counts[i % 3] += 1;
                try w.print("{d},{s},{s},{s},padding-to-make-the-file-large\n", .{ i, n_txt, t_txt, g_txt });
            }
            try w.flush();
        }
        const file_size = (try tmp.dir.statFile("input.csv")).size;
        try std.testing.expect(file_size >= size.min and file_size < size.max);
        std.mem.sort(i64, ns.items, {}, std.sort.asc(i64));
        std.mem.sort([]const u8, ts.items, {}, struct {
            fn lt(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.lessThan(u8, a, b);
            }
        }.lt);
        const n_nulls = null_ids.items.len;

        var n_asc: std.ArrayList(u8) = .empty; // ORDER BY n: numbers, then NULLs
        try n_asc.appendSlice(aa, "n\n");
        for (ns.items) |v| try n_asc.print(aa, "{d}\n", .{v});
        for (0..n_nulls) |_| try n_asc.appendSlice(aa, "\"\"\n");
        var n_desc_nf: std.ArrayList(u8) = .empty; // DESC NULLS FIRST
        try n_desc_nf.appendSlice(aa, "n\n");
        for (0..n_nulls) |_| try n_desc_nf.appendSlice(aa, "\"\"\n");
        for (0..ns.items.len) |k| try n_desc_nf.print(aa, "{d}\n", .{ns.items[ns.items.len - 1 - k]});
        var n_top: std.ArrayList(u8) = .empty;
        try n_top.appendSlice(aa, "n\n");
        for (ns.items[0..5]) |v| try n_top.print(aa, "{d}\n", .{v});
        var n_top_desc: std.ArrayList(u8) = .empty;
        try n_top_desc.appendSlice(aa, "n\n");
        for (0..5) |k| try n_top_desc.print(aa, "{d}\n", .{ns.items[ns.items.len - 1 - k]});
        const n_top_nf = "n\n\"\"\n\"\"\n\"\"\n\"\"\n\"\"\n";
        var id_nf: std.ArrayList(u8) = .empty; // ORDER BY n NULLS FIRST, id
        try id_nf.appendSlice(aa, "id,n\n");
        for (null_ids.items[0..8]) |id| try id_nf.print(aa, "{d},\n", .{id});
        var t_top: std.ArrayList(u8) = .empty;
        try t_top.appendSlice(aa, "t\n");
        for (ts.items[0..5]) |v| try t_top.print(aa, "{s}\n", .{v});
        var t_top_desc: std.ArrayList(u8) = .empty;
        try t_top_desc.appendSlice(aa, "t\n");
        for (0..5) |k| try t_top_desc.print(aa, "{s}\n", .{ts.items[ts.items.len - 1 - k]});
        var t_all: std.ArrayList(u8) = .empty;
        try t_all.appendSlice(aa, "t\n");
        for (ts.items) |v| try t_all.print(aa, "{s}\n", .{v});
        for (0..size.rows - ts.items.len) |_| try t_all.appendSlice(aa, "\"\"\n");
        const g_asc = try std.fmt.allocPrint(aa, "g,COUNT(*)\n0,{d}\n1,{d}\n2,{d}\n,{d}\n", .{ g_counts[0], g_counts[1], g_counts[2], g_null_ids.items.len });
        const g_desc_nf = try std.fmt.allocPrint(aa, "g,COUNT(*)\n,{d}\n2,{d}\n1,{d}\n0,{d}\n", .{ g_null_ids.items.len, g_counts[2], g_counts[1], g_counts[0] });
        // ORDER BY g, n NULLS FIRST: the secondary key's NULLs lead g = 0.
        const g0_nf = "g,n\n0,\n0,\n0,\n";
        var g_ids: std.ArrayList(u8) = .empty; // ORDER BY g DESC NULLS FIRST, id DESC
        try g_ids.appendSlice(aa, "id,g\n");
        for (0..3) |k| try g_ids.print(aa, "{d},\n", .{g_null_ids.items[g_null_ids.items.len - 1 - k]});

        const cases = [_][2][]const u8{
            .{ "SELECT n FROM '{s}' ORDER BY n", n_asc.items },
            .{ "SELECT n FROM '{s}' ORDER BY n DESC NULLS FIRST", n_desc_nf.items },
            .{ "SELECT n FROM '{s}' ORDER BY n LIMIT 5", n_top.items },
            .{ "SELECT n FROM '{s}' ORDER BY n DESC LIMIT 5", n_top_desc.items },
            .{ "SELECT n FROM '{s}' ORDER BY n NULLS FIRST LIMIT 5", n_top_nf },
            .{ "SELECT id, n FROM '{s}' ORDER BY n NULLS FIRST, id LIMIT 8", id_nf.items },
            .{ "SELECT t FROM '{s}' ORDER BY t LIMIT 5", t_top.items },
            .{ "SELECT t FROM '{s}' ORDER BY t DESC LIMIT 5", t_top_desc.items },
            .{ "SELECT t FROM '{s}' ORDER BY t", t_all.items },
            .{ "SELECT g, COUNT(*) FROM '{s}' GROUP BY g ORDER BY g", g_asc },
            .{ "SELECT g, COUNT(*) FROM '{s}' GROUP BY g ORDER BY g DESC NULLS FIRST", g_desc_nf },
            .{ "SELECT id, g FROM '{s}' ORDER BY g DESC NULLS FIRST, id DESC LIMIT 3", g_ids.items },
            .{ "SELECT g, n FROM '{s}' ORDER BY g, n NULLS FIRST LIMIT 3", g0_nf },
        };
        for (cases) |c| {
            for ([_]usize{ 1, 4 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
                defer allocator.free(got);
                std.testing.expectEqualStrings(c[1], got) catch |e| {
                    std.debug.print("rows={d} threads={d} sql={s}\n", .{ size.rows, threads, c[0] });
                    return e;
                };
            }
        }
    }
}

test "NULLS FIRST survives the alias rewrite of a JOIN with GROUP BY" {
    // executeStagedJoin rewrites ORDER BY aliases into a new OrderBy;
    // each key's NULLS FIRST has to come along. Outputs checked in DuckDB.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "input.csv", .data = "id,g,h\n1,a,1\n2,,2\n3,a,\n4,,\n5,b,3\n" });
    try tmp.dir.writeFile(.{ .sub_path = "jr.csv", .data = "id,w\n1,x\n2,x\n3,x\n4,x\n5,x\n" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("jr.csv", &rp_buf);
    const cases = [_][2][]const u8{
        .{ "SELECT a.g AS gg, COUNT(*) AS n FROM '{s}' a JOIN '{r}' b ON a.id = b.id GROUP BY a.g ORDER BY gg NULLS FIRST", "gg,n\n,2\na,2\nb,1\n" },
        .{ "SELECT a.g AS gg, a.h AS hh, COUNT(*) AS n FROM '{s}' a JOIN '{r}' b ON a.id = b.id GROUP BY a.g, a.h ORDER BY gg DESC, hh NULLS FIRST", "gg,hh,n\nb,3,1\na,,1\na,1,1\n,,1\n,2,1\n" },
    };
    for (cases) |c| {
        const sql = try std.mem.replaceOwned(u8, allocator, c[0], "{r}", rp);
        defer allocator.free(sql);
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{});
        defer allocator.free(got);
        try std.testing.expectEqualStrings(c[1], got);
    }
}

test "JOIN: an empty key is NULL and matches nothing, not even another" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "k,w\na,10\n,20\n\"\",30\nb,40\na,60" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    const data = "id,k,v\n1,a,x\n2,,y\n3,b,z\n4,\"\",w\n5,c,q\n";
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT l.id, r.w FROM '{s}' l JOIN '{r}' r ON l.k = r.k", .want = "id,w\n1,10\n1,60\n3,40\n" },
        .{ .sql = "SELECT l.id, r.k, r.w FROM '{s}' l LEFT JOIN '{r}' r ON l.k = r.k", .want = "id,k,w\n1,a,10\n1,a,60\n2,,\n3,b,40\n4,,\n5,,\n" },
        .{ .sql = "SELECT COUNT(*) FROM '{s}' l JOIN '{r}' r ON l.k = r.k", .want = "COUNT(*)\n3\n" },
        // Only the columns named are staged for the aggregate, by any of
        // SELECT, WHERE, GROUP BY, HAVING and ORDER BY.
        .{ .sql = "SELECT l.v, SUM(r.w) AS s FROM '{s}' l LEFT JOIN '{r}' r ON l.k = r.k WHERE l.id < 5 GROUP BY l.v ORDER BY s DESC, l.v", .want = "v,s\nx,70\nz,40\nw,\ny,\n" },
        .{ .sql = "SELECT r.k FROM '{s}' l JOIN '{r}' r ON l.k = r.k GROUP BY r.k HAVING COUNT(*) > 1", .want = "k\na\n" },
        .{ .sql = "SELECT l.id FROM '{s}' l JOIN '{r}' r ON l.k = r.k WHERE r.w > 10 AND (l.v = 'x' OR r.k = 'b')", .want = "id\n1\n3\n" },
    };
    for (cases) |c| {
        const sql = try std.mem.replaceOwned(u8, allocator, c.sql, "{r}", rp);
        defer allocator.free(sql);
        const out = try runQueryForTest(allocator, &tmp, data, sql);
        defer allocator.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "JOIN writes each chunk's rows once, in the base table's order" {
    // Over 4 MB: more chunks than workers. Records of hundreds of KB hold
    // quoted lines that read as records, so that chunks are first cut inside
    // them; and one key joins enough rows that a chunk writes before it ends.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,k,note\n");
        for (0..30_000) |i| {
            if (i % 3000 == 1500) {
                try w.print("{d},k1,\"", .{i});
                for (0..20_000) |j| try w.print("{d},k2,not a row\n", .{j});
                try w.writeAll("\"\n");
            } else try w.print("{d},{s},some text to fill the row\n", .{ i, if (i >= 7000 and i < 7005) "many" else ([_][]const u8{ "k0", "k1", "k2", "none", "" })[i % 5] });
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 4 << 20);
    {
        const f = try tmp.dir.createFile("right.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("k,tag\nk0,x\nk1,y\nk2,z\nk1,yy\n");
        for (0..3000) |i| try w.print("many,{d}{s}\n", .{ i, "-" ** 900 });
        try w.flush();
    }
    var bp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const bp = try tmp.dir.realpath("input.csv", &bp_buf);
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    for ([_][]const u8{ "JOIN", "LEFT JOIN" }) |join| {
        const sql = try std.fmt.allocPrint(allocator, "SELECT a.id, b.tag FROM '{s}' a {s} '{s}' b ON a.k = b.k", .{ bp, join, rp });
        defer allocator.free(sql);
        // --max-join-rows with a LIMIT joins one base row after the other.
        const limited = try std.fmt.allocPrint(allocator, "{s} LIMIT 2000000", .{sql});
        defer allocator.free(limited);
        const all = try runLargeQueryForTest(allocator, &tmp, limited, .{ .max_join_rows = 1 << 40 });
        defer allocator.free(all);
        try std.testing.expect(all.len > JoinPart.max_held * 3 / 2);
        // Where each line of it ends: the header's, then the rows'.
        var ends: std.ArrayListUnmanaged(usize) = .empty;
        defer ends.deinit(allocator);
        for (all, 1..) |c, i| if (c == '\n') try ends.append(allocator, i);
        const n = ends.items.len - 1;
        for ([_]usize{ 1, 4 }) |threads| {
            const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
            defer allocator.free(got);
            try std.testing.expect(std.mem.eql(u8, all, got));
            // The same rows where the header is one of them.
            const bare_sql = try std.fmt.allocPrint(allocator, "SELECT a.c1, b.c2 FROM '{s}' a {s} '{s}' b ON a.c2 = b.c1", .{ bp, join, rp });
            defer allocator.free(bare_sql);
            const bare = try runLargeQueryForTest(allocator, &tmp, bare_sql, .{ .threads = threads, .no_input_header = true });
            defer allocator.free(bare);
            try std.testing.expectStringStartsWith(bare, "c1,c2\n");
            try std.testing.expect(std.mem.eql(u8, all, bare["c1,c2\n".len..]));
            for ([_][2]usize{ .{ 0, 1 }, .{ 0, 9000 }, .{ 5000, 3 }, .{ 9000, 12_000 }, .{ n - 2, 5 }, .{ n, 1 }, .{ n - 7, 0 }, .{ 12_345, 0 } }) |c| {
                const from, const most = c;
                const cut_sql = if (most == 0)
                    try std.fmt.allocPrint(allocator, "{s} OFFSET {d}", .{ sql, from })
                else
                    try std.fmt.allocPrint(allocator, "{s} LIMIT {d} OFFSET {d}", .{ sql, most, from });
                defer allocator.free(cut_sql);
                const cut = try runLargeQueryForTest(allocator, &tmp, cut_sql, .{ .threads = threads });
                defer allocator.free(cut);
                errdefer std.debug.print("{s} LIMIT {d} OFFSET {d}, {d} threads\n", .{ join, most, from, threads });
                const head = ends.items[0];
                try std.testing.expect(std.mem.eql(u8, all[0..head], cut[0..head]));
                const to = if (most == 0) n else @min(n, from + most);
                try std.testing.expect(std.mem.eql(u8, all[ends.items[from]..ends.items[to]], cut[head..]));
            }
        }
    }
}

test "DISTINCT and GROUP BY over a JOIN: names both tables have, JSON, text literals" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "k,label\nx,one\ny,two\nx,uno\n" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    for ([_]usize{ 1, 20_000 }) |times| {
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [64 * 1024]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,k,city,pad\n");
            for (0..times) |_| try w.writeAll("2,y,Rome,p\n1,x,\"Oslo, NO\",p\n3,,Bern,p\n1,x,Rome,padding-to-make-it-over-a-megabyte\n");
            try w.flush();
        }
        for ([_][2][]const u8{
            .{ "SELECT DISTINCT a.k, b.k, b.label FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.label, a.k", "k,k,label\nx,x,one\ny,y,two\nx,x,uno\n" },
            .{ "SELECT DISTINCT a.city FROM '{s}' a LEFT JOIN '{r}' b ON a.k = b.k ORDER BY city DESC LIMIT 2 OFFSET 1", "city\n\"Oslo, NO\"\nBern\n" },
            .{ "SELECT DISTINCT UPPER(a.city) AS c FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY c", "c\n\"OSLO, NO\"\nROME\n" },
            // Sorted by what it does not select: the first row of each value counts.
            .{ "SELECT DISTINCT a.city FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY a.id DESC", "city\nRome\n\"Oslo, NO\"\n" },
            .{ "SELECT DISTINCT * FROM '{s}' a JOIN '{r}' b ON a.k = b.k WHERE a.id = 1 LIMIT 3", "id,k,city,pad,k,label\n1,x,\"Oslo, NO\",p,x,one\n1,x,\"Oslo, NO\",p,x,uno\n1,x,Rome,padding-to-make-it-over-a-megabyte,x,one\n" },
            .{ "SELECT DISTINCT a.k FROM '{s}' a JOIN '{r}' b ON a.k = b.k LIMIT 0", "k\n" },
            .{ "SELECT a.k, b.k, MIN(a.id) AS m FROM '{s}' a JOIN '{r}' b ON a.k = b.k GROUP BY a.k, b.k ORDER BY a.k DESC", "k,k,m\ny,y,2\nx,x,1\n" },
            .{ "SELECT CASE WHEN a.k = 'k' THEN 'label' ELSE 'k' END AS \"k\", MAX(b.label) AS m FROM '{s}' a JOIN '{r}' b ON a.k = b.k GROUP BY CASE WHEN a.k = 'k' THEN 'label' ELSE 'k' END", "k,m\nk,uno\n" },
        }) |c| {
            const sql = try std.mem.replaceOwned(u8, allocator, c[0], "{r}", rp);
            defer allocator.free(sql);
            errdefer std.debug.print("query: {s}\n", .{sql});
            for ([_]usize{ 1, 3 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
                defer allocator.free(got);
                try std.testing.expectEqualStrings(c[1], got);
            }
        }
        const json_sql = try std.fmt.allocPrint(allocator, "SELECT a.city AS town, b.k, MAX(a.id) AS m FROM '{{s}}' a JOIN '{s}' b ON a.k = b.k GROUP BY a.city, b.k ORDER BY town, b.k", .{rp});
        defer allocator.free(json_sql);
        const json = try runLargeQueryForTest(allocator, &tmp, json_sql, .{ .format = .jsonl });
        defer allocator.free(json);
        try std.testing.expectEqualStrings("{\"town\":\"Oslo, NO\",\"k\":\"x\",\"m\":1}\n{\"town\":\"Rome\",\"k\":\"x\",\"m\":1}\n{\"town\":\"Rome\",\"k\":\"y\",\"m\":2}\n", json);
    }
}

test "a JOIN's SELECT list: aliases, functions, stars, and names both tables have" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const left = "Id, City,n\n1,Oslo,5\n2,Rome,7\n3,Oslo,x\n4,,1\n"; // " City": spaces around a name do not count
    try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "City,Zone Name,n\nOslo,North,1\nRome,South,2\n" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    const cases = [_]struct { select: []const u8, rest: []const u8 = "", left: bool = false, want: anyerror![]const u8 }{
        // Names as the files spell them.
        .{ .select = "*", .want = "Id,City,n,City,Zone Name,n\n1,Oslo,5,Oslo,North,1\n2,Rome,7,Rome,South,2\n3,Oslo,x,Oslo,North,1\n" },
        .{ .select = "a.id AS x, b.\"zone name\", b.n m", .want = "x,Zone Name,m\n1,North,1\n2,South,2\n3,North,1\n" },
        .{ .select = "b.*, a.id", .want = "City,Zone Name,n,Id\nOslo,North,1,1\nRome,South,2,2\nOslo,North,1,3\n" },
        .{ .select = "a.*, 1 + b.n AS m", .rest = "WHERE a.n > 0", .want = "Id,City,n,m\n1,Oslo,5,2\n2,Rome,7,3\n" },
        .{ .select = "*, UPPER(a.city)", .rest = "LIMIT 1 OFFSET 1", .want = "Id,City,n,City,Zone Name,n,UPPER(a.city)\n2,Rome,7,Rome,South,2,ROME\n" },
        .{ .select = "COALESCE(b.city, 'none') AS c, LENGTH(b.\"zone name\") AS l, a.id * 10 AS t", .left = true, .want = "c,l,t\nOslo,5,10\nRome,5,20\nOslo,5,30\nnone,,40\n" },
        .{ .select = "a.id * 10 AS t, a.id", .rest = "ORDER BY t DESC LIMIT 2", .want = "t,Id\n30,3\n20,2\n" },
        // An alias goes before a column of that name.
        .{ .select = "CONCAT(b.\"zone name\", '-', a.id) AS id", .rest = "ORDER BY id DESC", .want = "id\nSouth-2\nNorth-3\nNorth-1\n" },
        .{ .select = "DISTINCT b.*", .want = "City,Zone Name,n\nOslo,North,1\nRome,South,2\n" },
        .{ .select = "DISTINCT b.*, a.city AS c", .rest = "ORDER BY c DESC", .want = "City,Zone Name,n,c\nRome,South,2,Rome\nOslo,North,1,Oslo\n" },
        .{ .select = "a.CITY, COUNT(*) AS c", .rest = "GROUP BY a.city ORDER BY a.city", .want = "City,c\nOslo,2\nRome,1\n" },
        .{ .select = "city", .want = error.AmbiguousColumnReference },
        .{ .select = "UPPER(city)", .want = error.AmbiguousColumnReference },
        .{ .select = "a.id + n", .want = error.AmbiguousColumnReference },
        .{ .select = "a.id", .rest = "WHERE n > 1", .want = error.AmbiguousColumnReference },
        .{ .select = "a.id", .rest = "WHERE a.n > 1 AND b.n < n", .want = error.AmbiguousColumnReference },
        .{ .select = "CONCAT(a.id, 'n') AS c", .want = "c\n1n\n2n\n3n\n" }, // a text, no name
        .{ .select = "c.*", .want = error.ColumnNotFound },
        .{ .select = "UPPER(a.nope)", .want = error.ColumnNotFound },
    };
    for (cases) |c| {
        const sql = try std.fmt.allocPrint(allocator, "SELECT {s} FROM '{{s}}' a {s} '{s}' b ON a.city = b.city {s}", .{ c.select, if (c.left) "LEFT JOIN" else "JOIN", rp, c.rest });
        defer allocator.free(sql);
        errdefer std.debug.print("query: {s}\n", .{sql});
        const got = runQueryForTest(allocator, &tmp, left, sql);
        defer if (got) |g| allocator.free(g) else |_| {};
        if (c.want) |want| try std.testing.expectEqualStrings(want, try got) else |e| try std.testing.expectError(e, got);
        // --deny-columns: a star may not show what it hides.
        if (std.mem.indexOf(u8, c.select, "*,") != null or std.mem.endsWith(u8, c.select, ".*"))
            try std.testing.expectError(error.DeniedColumnSelectStar, runQueryForTestOpts(allocator, &tmp, left, sql, .{ .deny_columns = &.{"Zone Name"} }));
    }
}

test "functions over a JOIN write what they write over the base table" {
    // Each base row has one right row, so the join has the rows of the base
    // table, on every path of each: streamed, sorted with the values kept or
    // with the record (`pad` is long), the first rows of an order, cut.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "g,label\ng0,zero\ng1,one\ng2,two\n" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    for ([_]usize{ 300, 40_000 }) |rows| {
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [64 * 1024]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,g,t,n,pad\n");
            for (0..rows) |i| {
                const x = i *% 7919 % 1009;
                try w.print("{d},g{d},", .{ i, i % 3 });
                switch (x % 5) {
                    0 => {},
                    1 => try w.print("\"Say \"\"{d}\"\", ok\"", .{x}),
                    2 => try w.print("\"two\nlines {d}\"", .{x % 40}),
                    else => try w.print("word{d}", .{x}),
                }
                if (x % 7 == 0) try w.writeAll(",,") else try w.print(",{d}.{d},", .{ x % 50, x % 100 });
                try w.print("padding-{d}-to-make-each-record-of-the-file-longer\n", .{x});
            }
            try w.flush();
        }
        for ([_][]const u8{
            "UPPER($t) AS u, $id",
            "$id, $n * 2 AS d, $pad WHERE $n > 25",
            "$id*2 AS d, LENGTH($t) AS l LIMIT 90 OFFSET 170",
            "UPPER($t) AS u, $id ORDER BY u, $id",
            "UPPER($t) AS u, $pad, $n + 1 AS m, $id ORDER BY m DESC, $id",
            "$n * -1.5 AS d, $id ORDER BY d DESC NULLS FIRST, $id LIMIT 20 OFFSET 30",
            "SUBSTR($t, 2, 4) AS s, $id ORDER BY s NULLS FIRST, $id DESC LIMIT 35",
            "REVERSE($t) AS r, $g ORDER BY $n, $id LIMIT 20000",
        }) |tail| {
            // The clauses start at the first WHERE, ORDER BY or LIMIT.
            var cut = tail.len;
            for ([_][]const u8{ " WHERE", " ORDER BY", " LIMIT" }) |kw| cut = @min(cut, std.mem.indexOf(u8, tail, kw) orelse cut);
            const plain = try std.mem.replaceOwned(u8, allocator, tail, "$", "");
            defer allocator.free(plain);
            const joined = try std.mem.replaceOwned(u8, allocator, tail, "$", "a.");
            defer allocator.free(joined);
            const plain_cut = cut - std.mem.count(u8, tail[0..cut], "$");
            const joined_cut = cut + std.mem.count(u8, tail[0..cut], "$");
            const base_sql = try std.fmt.allocPrint(allocator, "SELECT {s} FROM '{{s}}'{s}", .{ plain[0..plain_cut], plain[plain_cut..] });
            defer allocator.free(base_sql);
            const join_sql = try std.fmt.allocPrint(allocator, "SELECT {s} FROM '{{s}}' a JOIN '{s}' b ON a.g = b.g{s}", .{ joined[0..joined_cut], rp, joined[joined_cut..] });
            defer allocator.free(join_sql);
            errdefer std.debug.print("{d} rows, query: {s}\n", .{ rows, join_sql });
            for ([_]options_mod.OutputFormat{ .csv, .jsonl }) |format| {
                const want = try runLargeQueryForTest(allocator, &tmp, base_sql, .{ .format = format });
                defer allocator.free(want);
                for ([_]usize{ 1, 4 }) |threads| {
                    const got = try runLargeQueryForTest(allocator, &tmp, join_sql, .{ .threads = threads, .format = format });
                    defer allocator.free(got);
                    try std.testing.expect(std.mem.eql(u8, want, got));
                }
            }
        }
    }
}

test "SELECT t.* is SELECT *, and a star stands beside other items" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var data: std.ArrayListUnmanaged(u8) = .empty;
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "Id,City\n1,Oslo\n2,Rome\n1,Oslo\n");
    for (0..2) |size| {
        if (size == 1) for (0..100_000) |_| try data.appendSlice(allocator, "1,Oslo City\n");
        for ([_][2][]const u8{
            .{ "SELECT t.* FROM '{s}' t WHERE t.id = 2", "Id,City\n2,Rome\n" },
            .{ "SELECT *, UPPER(city) AS u FROM '{s}' LIMIT 2", "Id,City,u\n1,Oslo,OSLO\n2,Rome,ROME\n" },
            .{ "SELECT t.id + 1 AS n, t.*, t.city c FROM '{s}' t ORDER BY n DESC, 3 LIMIT 2", "n,Id,City,c\n3,2,Rome,Rome\n2,1,Oslo,Oslo\n" },
            .{ "SELECT DISTINCT *, LENGTH(city) AS l FROM '{s}' LIMIT 2", "Id,City,l\n1,Oslo,4\n2,Rome,4\n" },
        }) |c| {
            errdefer std.debug.print("query: {s}\n", .{c[0]});
            const got = try runQueryForTest(allocator, &tmp, data.items, c[0]);
            defer allocator.free(got);
            try std.testing.expectEqualStrings(c[1], got);
        }
        for ([_][]const u8{ "SELECT *, 1 + id FROM '{s}'", "SELECT id, t.* FROM '{s}' t", "SELECT DISTINCT *, id AS i FROM '{s}'" }) |sql|
            try std.testing.expectError(error.DeniedColumnSelectStar, runQueryForTestOpts(allocator, &tmp, data.items, sql, .{ .deny_columns = &.{"city"} }));
        const shown = try runQueryForTestOpts(allocator, &tmp, data.items, "SELECT t.* FROM '{s}' t LIMIT 1", .{ .deny_columns = &.{"city"} });
        defer allocator.free(shown);
        try std.testing.expectEqualStrings("Id\n1\n", shown);
    }
}

test "JOIN ORDER BY writes what the same sort of the base table writes" {
    // Each base row matches exactly one right row, so the join's rows are
    // the base table's: its ORDER BY must write what the single-table
    // engine writes for the same ORDER BY (a separate sort), on every path
    // of each. Over 8 MB so
    // the parallel probe sorts per chunk and merges; keys mix short and
    // long text, text that is all 0xFF bytes, NULLs, numbers with text
    // among them, -0, and quoted values.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,t,n,k,pad\n");
        var prng = std.Random.DefaultPrng.init(42);
        const r = prng.random();
        const texts = [_][]const u8{ "Tokyo", "Osaka", "Tokyo-Shinjuku", "Tokyo-Shibuya", "\xff\xff\xff\xff\xff\xff\xff\xff", "", "a", "\"x, y\"", "\"say \"\"hi\"\"\"", "zz" };
        const nums = [_][]const u8{ "1", "-0", "0", "2.5", "", "10", "-3", "n/a", "1e2", "7" };
        for (0..220_000) |i| {
            try w.print("{d},{s},{s},k{d},padding-to-make-it-big\n", .{ i, texts[r.uintLessThan(usize, texts.len)], nums[r.uintLessThan(usize, nums.len)], i % 3 });
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 8 << 20);
    try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "k,tag\nk0,x\nk1,y\nk2,z\n" });
    var bp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const bp = try tmp.dir.realpath("input.csv", &bp_buf);
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    const orders = [_][]const u8{
        "t, n DESC, id",
        "t DESC NULLS FIRST, id",
        "n, id",
        "n DESC NULLS FIRST, t, id",
        "t NULLS FIRST, n NULLS FIRST, id DESC",
        // Ties on every key: file order, across the merged chunks too.
        "t",
        "n DESC",
        // LIMIT and OFFSET windows: small ones from each worker's heap,
        // cut through tied rows too; large ones from the full sort.
        "t LIMIT 25",
        "n DESC, t LIMIT 40 OFFSET 1000",
        "t DESC NULLS FIRST LIMIT 9000 OFFSET 3",
        "n, id OFFSET 219990",
        "t LIMIT 0",
    };
    for (orders) |ob| {
        // "t, n DESC" -> "a.t, a.n DESC" for the join.
        const keys = try std.mem.replaceOwned(u8, allocator, ob, ", ", ", a.");
        defer allocator.free(keys);
        const qualified = try std.fmt.allocPrint(allocator, "SELECT a.id, a.t, a.n FROM '{s}' a JOIN '{s}' b ON a.k = b.k ORDER BY a.{s}", .{ bp, rp, keys });
        defer allocator.free(qualified);
        const base_sql = try std.fmt.allocPrint(allocator, "SELECT id, t, n FROM '{s}' ORDER BY {s}", .{ bp, ob });
        defer allocator.free(base_sql);
        const want = try runLargeQueryForTest(allocator, &tmp, base_sql, .{ .threads = 1 });
        defer allocator.free(want);
        for ([_]usize{ 1, 4 }) |threads| {
            for ([_][]const u8{ qualified, base_sql }) |sql| {
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
                defer allocator.free(got);
                std.testing.expectEqualStrings(want, got) catch |e| {
                    std.debug.print("threads={d}: {s}\n", .{ threads, sql });
                    return e;
                };
            }
        }
    }
}

test "streamed scan writes what one thread writes, and finishes a file of quoted newlines" {
    // Over 30 MB: the scan is written piece by piece as workers finish
    // (parallel_mmap.streamScan). The first part is plain rows, so its
    // pieces stream; quoted fields holding newlines and lines that look
    // like records then start, so a planned piece start lands inside one
    // and the rest of the file runs in checked chunks (finishScan). The
    // output must be what one thread writes, as CSV, JSON and JSONL.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,t,n\n");
        var prng = std.Random.DefaultPrng.init(11);
        const r = prng.random();
        for (0..900_000) |i| {
            const n = r.uintLessThan(u32, 100);
            if (i < 600_000) {
                try w.print("{d},plain-{d}-padding-padding,{d}\n", .{ i, i, n });
            } else if (r.uintLessThan(u32, 4) == 0) {
                try w.print("{d},\"one\n{d},looks,like a row\n\"\"q\"\" end\",{d}\n", .{ i, i, n });
            } else {
                try w.print("{d},plain-{d},{d}\n", .{ i, i, n });
            }
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 30 << 20);
    const queries = [_][]const u8{
        "SELECT * FROM '{s}'",
        "SELECT id, n FROM '{s}' WHERE n > 50",
        "SELECT t FROM '{s}' WHERE n < 3",
        "SELECT id FROM '{s}' WHERE n > 1000",
    };
    for (queries) |sql| {
        for ([_]options_mod.OutputFormat{ .csv, .json, .jsonl }) |format| {
            const want = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 1, .format = format });
            defer allocator.free(want);
            for ([_]usize{ 2, 4 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads, .format = format });
                defer allocator.free(got);
                std.testing.expectEqualStrings(want, got) catch |e| {
                    std.debug.print("threads={d} format={s}: {s}\n", .{ threads, @tagName(format), sql });
                    return e;
                };
            }
        }
    }
}

test "parallel ORDER BY with text keys writes what the sequential engine writes" {
    // Over the 10 MB parallel threshold. Text keys (one or more), more keys
    // than an entry holds, and a number key with a value that is not a
    // number all take the parallel row sort; LIMIT and OFFSET windows use its top-K heap.
    // Keys mix short and long shared-prefix text, 0xFF bytes, NULLs, "",
    // pairs and -0; `m` is a number column until a text value well past the
    // type sample, which makes it text (the query runs again); `z` is text
    // to DuckDB ("007"), so "10" sorts before "9".
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,t,n,m,u,z,pad\n");
        var prng = std.Random.DefaultPrng.init(7);
        const r = prng.random();
        const texts = [_][]const u8{ "Tokyo", "Osaka", "Tokyo-Shinjuku-Nishi", "Tokyo-Shinjuku-Higashi", "\xff\xff\xff\xff\xff\xff\xff\xff", "\xff\xff\xff\xff\xff\xff\xff\xff\xff", "", "a", "\"x, y\"", "\"say \"\"hi\"\"\"", "zz" };
        const nums = [_][]const u8{ "1", "-0", "0", "2.5", "", "10", "-3", "n/a", "1e2", "7" };
        const zs = [_][]const u8{ "007", "10", "9", "100", "08" };
        for (0..260_000) |i| {
            const m: []const u8 = if (i == 150_000) "x9" else nums[r.uintLessThan(usize, 6)];
            try w.print("{d},{s},{s},{s},{s},{s},padding-to-make-it-big-enough\n", .{ i, texts[r.uintLessThan(usize, texts.len)], nums[r.uintLessThan(usize, nums.len)], m, texts[r.uintLessThan(usize, texts.len)], zs[r.uintLessThan(usize, zs.len)] });
        }
        try w.flush();
    }
    try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 10 << 20);
    const queries = [_][]const u8{
        "SELECT id, t, n FROM '{s}' ORDER BY t, n DESC, id",
        "SELECT * FROM '{s}' ORDER BY t DESC NULLS FIRST, u, id",
        "SELECT id FROM '{s}' ORDER BY u, t",
        "SELECT id, t FROM '{s}' ORDER BY n, t NULLS FIRST, u DESC, m, id",
        "SELECT id, n FROM '{s}' ORDER BY n DESC NULLS FIRST, id",
        "SELECT id, m FROM '{s}' ORDER BY m, id",
        "SELECT id, t, u FROM '{s}' WHERE n > 1 ORDER BY t, u",
        "SELECT id, t, u FROM '{s}' WHERE t LIKE 'Tokyo%' OR n = 7 ORDER BY u DESC, t",
        "SELECT id, t FROM '{s}' ORDER BY t, id LIMIT 25",
        "SELECT id, t FROM '{s}' ORDER BY t DESC, n LIMIT 40 OFFSET 1000",
        "SELECT id, u FROM '{s}' ORDER BY u, n DESC, id OFFSET 259990",
        "SELECT id FROM '{s}' ORDER BY t, u LIMIT 0",
        "SELECT id, z FROM '{s}' ORDER BY z, id",
        // One key: ties keep file order across the merged chunks.
        "SELECT id, t FROM '{s}' ORDER BY t",
        "SELECT * FROM '{s}' ORDER BY u DESC NULLS FIRST",
        "SELECT id FROM '{s}' ORDER BY z DESC",
        "SELECT id, n FROM '{s}' ORDER BY n NULLS FIRST",
        "SELECT id, m FROM '{s}' ORDER BY m DESC",
        "SELECT id, u FROM '{s}' WHERE n >= 0 ORDER BY t",
        "SELECT id, z FROM '{s}' ORDER BY z DESC, n LIMIT 50",
        // Each worker's heap cuts through rows tied on every key: the
        // earliest are kept, as the stable sort keeps them.
        "SELECT id, t FROM '{s}' ORDER BY t DESC, n DESC LIMIT 300 OFFSET 2",
        "SELECT id, n FROM '{s}' ORDER BY n, id LIMIT 30 OFFSET 5",
    };
    for (queries) |sql| {
        const want = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 1 });
        defer allocator.free(want);
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 4 });
        defer allocator.free(got);
        std.testing.expectEqualStrings(want, got) catch |e| {
            std.debug.print("{s}\n", .{sql});
            return e;
        };
    }
}

test "JOIN applies ORDER BY, DISTINCT, OFFSET and LIMIT" {
    // The join streamed rows straight out: ORDER BY and DISTINCT were
    // ignored and LIMIT took the first rows found. A base under and over the
    // 8 MB parallel-probe threshold, 1 and 4 threads.
    const allocator = std.testing.allocator;
    for ([_]usize{ 2_000, 200_000 }) |rows| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,k,pad\n");
            // k cycles k0..k3; k3 has no right row.
            for (0..rows) |i| try w.print("{d},k{d},padding-to-make-the-file-large-enough-for-parallel\n", .{ i, i % 4 });
            try w.flush();
        }
        if (rows > 2_000) try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 8 << 20);
        // s is text to DuckDB (007): "007" < "10" < "9". w is empty for k2.
        try tmp.dir.writeFile(.{ .sub_path = "jr.csv", .data = "k,w,s\nk0,b,10\nk1,a,007\nk2,,9\n" });
        var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
        const rp = try tmp.dir.realpath("jr.csv", &rp_buf);
        const last = rows - 1; // k = last % 4 = 3: unmatched
        const top_desc = try std.fmt.allocPrint(allocator, "id,w\n{d},\n{d},a\n{d},b\n", .{ last - 1, last - 2, last - 3 });
        defer allocator.free(top_desc);
        // Full sorts (no LIMIT: the parallel probe sorts per chunk and
        // merges). By w: a (k1), b (k0), then NULL (k2), each in file order.
        var by_w: std.ArrayList(u8) = .empty;
        defer by_w.deinit(allocator);
        try by_w.appendSlice(allocator, "id,w\n");
        for ([_]struct { k: usize, w: []const u8 }{ .{ .k = 1, .w = "a" }, .{ .k = 0, .w = "b" }, .{ .k = 2, .w = "" } }) |g| {
            var id = g.k;
            while (id < rows) : (id += 4) try by_w.print(allocator, "{d},{s}\n", .{ id, g.w });
        }
        // By s DESC as text ("9" > "10" > "007"), id DESC; s not selected.
        var by_s: std.ArrayList(u8) = .empty;
        defer by_s.deinit(allocator);
        try by_s.appendSlice(allocator, "id\n");
        for ([_]usize{ 2, 0, 1 }) |k| {
            var id = (rows - 4) + k;
            while (true) : (id -= 4) {
                try by_s.print(allocator, "{d}\n", .{id});
                if (id < 4) break;
            }
        }
        const cases = [_][2][]const u8{
            .{ "SELECT a.id, b.w FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY a.id DESC LIMIT 3", top_desc },
            .{ "SELECT a.id, b.w FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.w", by_w.items },
            .{ "SELECT a.id FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.s DESC, a.id DESC", by_s.items },
            .{ "SELECT a.id FROM '{s}' a LEFT JOIN '{r}' b ON a.k = b.k ORDER BY b.w NULLS FIRST, a.id LIMIT 3", "id\n2\n3\n6\n" },
            .{ "SELECT a.id FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.s, a.id LIMIT 2 OFFSET 1", "id\n5\n9\n" },
            .{ "SELECT DISTINCT b.w FROM '{s}' a LEFT JOIN '{r}' b ON a.k = b.k ORDER BY b.w DESC", "w\nb\na\n\"\"\n" },
            .{ "SELECT DISTINCT a.k, b.s FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY 2", "k,s\nk1,007\nk0,10\nk2,9\n" },
            // Ties on every key keep join order (base file order), so a
            // top-N heap must give the stable sort's rows.
            .{ "SELECT a.id FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.w LIMIT 3", "id\n1\n5\n9\n" },
            .{ "SELECT a.id FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.w DESC LIMIT 2 OFFSET 2", "id\n8\n12\n" },
            .{ "SELECT a.id FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY a.id LIMIT 0", "id\n" },
            // k is in both tables; ORDER BY k names the selected a.k.
            .{ "SELECT a.k, a.id FROM '{s}' a JOIN '{r}' b ON a.k = b.k ORDER BY k DESC, id LIMIT 2", "k,id\nk2,2\nk2,6\n" },
        };
        for (cases) |c| {
            for ([_]usize{ 1, 4 }) |threads| {
                const sql = try std.mem.replaceOwned(u8, allocator, c[0], "{r}", rp);
                defer allocator.free(sql);
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
                defer allocator.free(got);
                std.testing.expectEqualStrings(c[1], got) catch |e| {
                    std.debug.print("rows={d} threads={d} sql={s}\n", .{ rows, threads, c[0] });
                    return e;
                };
            }
        }
    }
}

test "WHERE compares two columns, not a column and the name of one" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // ids 9007199254740992 and ...993 are one double; "10" and "9" are text
    // in t and u; First Name is a number column.
    const data =
        "id,x,y,b1,b2,t,u,First Name\n" ++
        "1,5,3,9007199254740993,9007199254740992,a,b,5\n" ++
        "2,3,5,9007199254740992,9007199254740992,10,9,1\n" ++
        "3,,5,1,2,b,b,\n" ++
        "4,4,,3,2,,a,4\n" ++
        "5,10,9,1,1,ab,a%,7\n" ++
        "6,7,7,2,1,y,x,7\n";
    const cases = [_][2][]const u8{
        .{ "x > y", "1 5" },
        .{ "x>y", "1 5" },
        .{ "X > (Y)", "1 5" },
        .{ "x = \"y\"", "6" },
        .{ "x != `y`", "1 2 5" },
        .{ "x <= [y]", "2 6" },
        .{ "NOT x > y", "2 6" }, // empty is unknown, either way
        .{ "x = `First Name`", "1 4 6" },
        .{ "x = \"First Name\"", "1 4 6" },
        .{ "b1 > b2", "1 4 6" },
        .{ "t > u", "6 5" }, // "10" < "9": both columns are text
        .{ "t = 'y'", "6" },
        .{ "t = y", "" }, // the column y, not the text
        .{ "t = b", "3" }, // no such column: text
        .{ "t LIKE u", "3 5" },
        .{ "t NOT LIKE u", "1 2 6" },
        .{ "x BETWEEN y AND 9", "1 6" },
        .{ "x NOT BETWEEN y AND 9", "2 5" },
        .{ "x NOT BETWEEN 4 AND 7", "2 5" },
        .{ "x IN (y, 3)", "2 6" },
        .{ "x NOT IN (y, 3)", "1 5" },
        .{ "x > y AND t = 'a' OR x = y", "1 6" },
        .{ "x > y + 1", "1" },
        .{ "x > -y", "1 2 5 6" },
        .{ "NOT x + 1 > y", "2" },
        .{ "x = NULL", "" },
        .{ "x != NULL", "" },
        .{ "x IN (NULL, 3)", "2" },
        .{ "x NOT IN (NULL, 3)", "" },
        .{ "t = DATE 'a'", "1" },
    };
    for (cases) |c| {
        const sql = try std.fmt.allocPrint(allocator, "SELECT id FROM '{{s}}' WHERE {s}", .{c[0]});
        defer allocator.free(sql);
        const out = try runQueryForTest(allocator, &tmp, data, sql);
        defer allocator.free(out);
        var want = std.ArrayList(u8){};
        defer want.deinit(allocator);
        try want.appendSlice(allocator, "id\n");
        // In file order.
        for ("123456") |id| if (std.mem.indexOfScalar(u8, c[1], id) != null) try want.appendSlice(allocator, &.{ id, '\n' });
        std.testing.expectEqualStrings(want.items, out) catch |err| {
            std.debug.print("WHERE {s}\n", .{c[0]});
            return err;
        };
    }
    const errors = [_]struct { where: []const u8, err: anyerror }{
        .{ .where = "t = UPPER(u)", .err = error.UnsupportedWhereFunction },
        .{ .where = "x = `No Such`", .err = error.ColumnNotFound },
        .{ .where = "x BETWEEN y - 1 AND 9", .err = error.ArithmeticExpressionsNotSupported },
        .{ .where = "x IN (y + 1, 9)", .err = error.ArithmeticExpressionsNotSupported },
    };
    for (errors) |c| {
        const sql = try std.fmt.allocPrint(allocator, "SELECT id FROM '{{s}}' WHERE {s}", .{c.where});
        defer allocator.free(sql);
        try std.testing.expectError(c.err, runQueryForTest(allocator, &tmp, data, sql));
    }
}

test "two columns compare in GROUP BY, CASE, HAVING and a JOIN" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "right.csv", .data = "id,w,t\n1,4,a\n2,4,z\n3,1,b\n4,,c\n" });
    var rp_buf: [std.fs.max_path_bytes]u8 = undefined;
    const rp = try tmp.dir.realpath("right.csv", &rp_buf);
    const data = "id,g,x,y,t\n1,a,5,3,a\n2,a,3,5,b\n3,b,,5,b\n4,b,4,1,c\n";
    const cases = [_][2][]const u8{
        .{ "SELECT g, COUNT(*) AS n FROM '{s}' WHERE x > y GROUP BY g", "g,n\na,1\nb,1\n" },
        .{ "SELECT SUM(CASE WHEN x > y THEN 1 ELSE 0 END) AS n FROM '{s}'", "n\n2\n" },
        .{ "SELECT g, SUM(CASE WHEN x <= y THEN 10 ELSE 1 END) AS n FROM '{s}' GROUP BY g", "g,n\na,11\nb,2\n" },
        .{ "SELECT g, SUM(x) AS sx, SUM(y) AS sy FROM '{s}' GROUP BY g HAVING sx < sy", "g,sx,sy\nb,4,6\n" },
        .{ "SELECT DISTINCT g FROM '{s}' WHERE x < y", "g\na\n" },
        .{ "SELECT id FROM '{s}' WHERE x > y ORDER BY id DESC", "id\n4\n1\n" },
        .{ "SELECT l.id FROM '{s}' l JOIN '{r}' r ON l.id = r.id WHERE l.x > r.w", "id\n1\n" },
        .{ "SELECT l.id FROM '{s}' l JOIN '{r}' r ON l.id = r.id WHERE l.t = r.t AND l.x + 1 > y", "id\n1\n4\n" },
        .{ "SELECT l.id FROM '{s}' l LEFT JOIN '{r}' r ON l.id = r.id WHERE w BETWEEN x AND y", "id\n2\n" },
        .{ "SELECT l.g, COUNT(*) AS n FROM '{s}' l JOIN '{r}' r ON l.id = r.id WHERE l.x < r.w GROUP BY l.g", "g,n\na,1\n" },
    };
    for (cases) |c| {
        const sql = try std.mem.replaceOwned(u8, allocator, c[0], "{r}", rp);
        defer allocator.free(sql);
        const out = try runQueryForTest(allocator, &tmp, data, sql);
        defer allocator.free(out);
        std.testing.expectEqualStrings(c[1], out) catch |err| {
            std.debug.print("{s}\n", .{c[0]});
            return err;
        };
    }
}

test "a stream types the columns it compares by the rows a file would be typed by" {
    // t and u look like numbers up to row 15,000: they are text, so "10" is
    // before "9" from the first row on.
    const allocator = std.testing.allocator;
    var data = std.ArrayList(u8){};
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "id,t,u\n");
    for (0..30_000) |i| try data.writer(allocator).print("{d},{s},{s}\n", .{ i, if (i == 15_000) "x" else "10", if (i == 15_001) "a" else "9" });
    const Ctx = struct {
        fn go(alloc: Allocator) !void {
            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            var q = try parser.parse(alloc, "SELECT id FROM '-' WHERE t > u OR id = 29999");
            defer q.deinit();
            const out = try tmp.dir.createFile("out.csv", .{ .read = true });
            defer out.close();
            try execute(alloc, q, out, .{});
            try out.seekTo(0);
            const got = try out.readToEndAlloc(alloc, 4096);
            defer alloc.free(got);
            try std.testing.expectEqualStrings("id\n15000\n29999\n", got);
        }
    };
    try withStdinContent(data.items, Ctx.go, .{allocator});
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runQueryForTest(allocator, &tmp, data.items, "SELECT id FROM '{s}' WHERE t > u OR id = 29999");
    defer allocator.free(out);
    try std.testing.expectEqualStrings("id\n15000\n29999\n", out);
}

test "an empty value is NULL in LEAST, GROUP_CONCAT and CASE, and HAVING sees every group key" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "id,g,a,b,t\n1,p,4,,x\n2,p,,-3,\n3,q,10,9,y\n4,q,,,\n5,r,,,\n";
    const cases = [_][2][]const u8{
        .{ "SELECT id, LEAST(a, b) AS l, GREATEST(a, b, 5) AS h FROM '{s}'", "id,l,h\n1,4,5\n2,-3,5\n3,9,10\n4,,5\n5,,5\n" },
        .{ "SELECT id, LEAST(t, 'm') AS l, GREATEST(t, 'm') AS h FROM '{s}' WHERE id < 3", "id,l,h\n1,m,x\n2,m,m\n" },
        .{ "SELECT g, GROUP_CONCAT(t) AS s FROM '{s}' GROUP BY g", "g,s\np,x\nq,y\nr,\n" },
        .{ "SELECT STRING_AGG(a, '|') AS s FROM '{s}'", "s\n4|10\n" },
        // An empty column in THEN or ELSE is NULL, not 0.
        .{ "SELECT AVG(CASE WHEN id > 0 THEN a ELSE 0 END) AS v, COUNT(CASE WHEN id > 0 THEN a ELSE 0 END) AS n FROM '{s}'", "v,n\n7,2\n" },
        .{ "SELECT MIN(CASE WHEN id > 0 THEN a ELSE 0 END) AS l, MAX(CASE WHEN id > 1 THEN b ELSE a END) AS h FROM '{s}'", "l,h\n4,9\n" },
        .{ "SELECT g, SUM(CASE WHEN id > 0 THEN a ELSE 0 END) AS s, MIN(CASE WHEN id > 0 THEN b ELSE 0 END) AS l FROM '{s}' GROUP BY g", "g,s,l\np,4,-3\nq,10,9\nr,,\n" },
        // No ELSE is ELSE NULL.
        .{ "SELECT COUNT(CASE WHEN a > 3 THEN 1 END) AS n, SUM(CASE WHEN a > 3 THEN 1 ELSE NULL END) AS s, COUNT(CASE WHEN id > 0 THEN t END) AS t FROM '{s}'", "n,s,t\n2,2,2\n" },
        .{ "SELECT g, COUNT(CASE WHEN a > 3 THEN 1 END) AS n FROM '{s}' GROUP BY g", "g,n\np,1\nq,1\nr,0\n" },
        .{ "SELECT id, CASE WHEN a > 3 THEN a END AS k FROM '{s}' ORDER BY k DESC, id", "id,k\n3,10\n1,4\n2,\n4,\n5,\n" },
        // Group keys that are not selected.
        .{ "SELECT COUNT(*) AS n FROM '{s}' GROUP BY g HAVING g = 'q'", "n\n2\n" },
        .{ "SELECT SUM(a) AS s FROM '{s}' GROUP BY g HAVING g != 'q' AND COUNT(*) > 1", "s\n4\n" },
        .{ "SELECT COUNT(*) AS n FROM '{s}' GROUP BY g, a HAVING a IS NULL AND g < 'r'", "n\n1\n1\n" },
    };
    for ([_]options_mod.Options{ .{}, .{ .threads = 1 } }) |opts| for (cases) |c| {
        const out = try runQueryForTestOpts(allocator, &tmp, data, c[0], opts);
        defer allocator.free(out);
        std.testing.expectEqualStrings(c[1], out) catch |err| {
            std.debug.print("{s}\n", .{c[0]});
            return err;
        };
    };
    const errors = [_]struct { sql: []const u8, err: anyerror }{
        // Dropped every group without a word.
        .{ .sql = "SELECT g FROM '{s}' GROUP BY g HAVING nosuch > 3", .err = error.ColumnNotFound },
        .{ .sql = "SELECT g FROM '{s}' GROUP BY g HAVING a > 3", .err = error.ColumnNotFound },
        // Added up text as 0.
        .{ .sql = "SELECT MIN(CASE WHEN id > 0 THEN t ELSE 0 END) FROM '{s}'", .err = error.UnsupportedCaseExpression },
    };
    for (errors) |c| try std.testing.expectError(c.err, runQueryForTest(allocator, &tmp, data, c.sql));
}

test "scalar aggregates of a file cut into chunks take every row once, CASE included" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        try fw.interface.writeAll("id,v,pad\n");
        // Over 10 MB, the size every core gets a chunk of; every third v is empty.
        for (0..200_000) |i| {
            if (i % 3 == 0) try fw.interface.print("{d},,", .{i}) else try fw.interface.print("{d},{d},", .{ i, i % 100 });
            try fw.interface.writeAll("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n");
        }
        try fw.interface.flush();
    }
    const sql = "SELECT COUNT(*) AS n, COUNT(v) AS v, COUNT(CASE WHEN id >= 100000 THEN v END) AS c, SUM(CASE WHEN id >= 100000 THEN 1 ELSE 0 END) AS s, MIN(CASE WHEN id >= 199990 THEN v ELSE id END) AS l, MAX(CASE WHEN v > 50 THEN id END) AS h FROM '{s}'";
    for ([_]usize{ 1, 3, 0 }) |threads| {
        const out = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
        defer allocator.free(out);
        try std.testing.expectEqualStrings("n,v,c,s,l,h\n200000,133333,66667,100000,0,199999\n", out);
    }
}

test "DISTINCT compares whole rows, however long" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // The key was cut at 8192 bytes (#97).
    const long = "x" ** 8200;
    const data = "a,b\n" ++ long ++ "1,1\n" ++ long ++ "2,1\n" ++ long ++ "2,2\n" ++ long ++ "1,1\n";
    const cases = [_]struct { sql: []const u8, rows: usize }{
        .{ .sql = "SELECT DISTINCT * FROM '{s}'", .rows = 3 },
        .{ .sql = "SELECT DISTINCT * FROM '{s}' LIMIT 9", .rows = 3 },
        .{ .sql = "SELECT DISTINCT * FROM '{s}' ORDER BY b", .rows = 3 },
        .{ .sql = "SELECT DISTINCT UPPER(a) AS u FROM '{s}'", .rows = 2 },
        .{ .sql = "SELECT DISTINCT UPPER(a) AS u FROM '{s}' ORDER BY u", .rows = 2 },
    };
    for (cases) |c| {
        const out = try runQueryForTest(allocator, &tmp, data, c.sql);
        defer allocator.free(out);
        try std.testing.expectEqual(c.rows + 1, std.mem.count(u8, out, "\n"));
    }
}

test "SELECT DISTINCT * takes every column by position" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // A repeated name, and names that read as a call, a number and an alias.
    const data = " a ,a,COUNT(x),1,b AS c\n1,2,x,,p\n1,3,x,,p\n1,2,x,,p\n1,2,\"x\",,p\n1,2,x,4,p\n";
    const out = try runQueryForTest(allocator, &tmp, data, "SELECT DISTINCT * FROM '{s}'");
    defer allocator.free(out);
    try std.testing.expectEqualStrings("a,a,COUNT(x),1,b AS c\n1,2,x,,p\n1,3,x,,p\n1,2,x,4,p\n", out);
    const sorted = try runQueryForTest(allocator, &tmp, data, "SELECT DISTINCT * FROM '{s}' ORDER BY 2 DESC, 4 LIMIT 2");
    defer allocator.free(sorted);
    try std.testing.expectEqualStrings("a,a,COUNT(x),1,b AS c\n1,3,x,,p\n1,2,x,4,p\n", sorted);
}

test "whole rows with quoted fields on several threads: DISTINCT * and a large LIMIT" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n = 260_000;
    var data: std.ArrayList(u8) = .empty;
    defer data.deinit(allocator);
    var rows: std.ArrayList(usize) = .empty; // where each row ends
    defer rows.deinit(allocator);
    try data.appendSlice(allocator, "id,t\n");
    for (0..n) |i| {
        // Escaped quotes and quoted newlines, which each worker unescapes
        // into memory of its own.
        if (i % 3 == 0)
            try data.print(allocator, "{d},\"say \"\"{d}\"\"\nand, more\"\n", .{ i % 200_000, i % 5 })
        else
            try data.print(allocator, "{d},\"q, {d}\"\n", .{ i % 200_000, i % 5 });
        try rows.append(allocator, data.items.len);
    }
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll(data.items);
    }
    for ([_]usize{ 1, 3 }) |threads| {
        const opts = options_mod.Options{ .threads = threads };
        // The rows are written as the file has them, so a LIMIT is a prefix.
        for ([_]usize{ 100_001, 199_999, n, n + 5 }) |limit| {
            const sql = try std.fmt.allocPrint(allocator, "SELECT * FROM '{{s}}' LIMIT {d}", .{limit});
            defer allocator.free(sql);
            const out = try runLargeQueryForTest(allocator, &tmp, sql, opts);
            defer allocator.free(out);
            try std.testing.expect(std.mem.eql(u8, data.items[0..rows.items[@min(limit, n) - 1]], out));
        }
        const json = try runLargeQueryForTest(allocator, &tmp, "SELECT id FROM '{s}' WHERE id >= 10 LIMIT 150000", .{ .threads = threads, .format = .json });
        defer allocator.free(json);
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, json, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(@as(usize, 150_000), parsed.value.array.items.len);
        try std.testing.expectEqual(@as(i64, 150_009), parsed.value.array.items[149_999].object.get("id").?.integer);
        // Rows 200,000 on repeat the first ones' id; their t differs or not.
        const all = try runLargeQueryForTest(allocator, &tmp, "SELECT DISTINCT * FROM '{s}'", opts);
        defer allocator.free(all);
        const named = try runLargeQueryForTest(allocator, &tmp, "SELECT DISTINCT id, t FROM '{s}'", opts);
        defer allocator.free(named);
        try std.testing.expectEqual(named.len, all.len);
        try std.testing.expect(all.len > rows.items[199_999] and all.len < data.items.len);
    }
}

test "functions with ORDER BY, OFFSET and a large LIMIT: several threads write what one does" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("Id,city,name,n\n");
        const cities = [_][]const u8{ "Oslo", "oslo", "", "\"Rio, RJ\"", "\"the \"\"Hague\"\"\"", "\"two\nlines\"", "Rome" };
        var prng = std.Random.DefaultPrng.init(4);
        const r = prng.random();
        for (0..150_000) |i| {
            try w.print("{d},{s},name {d} of many,", .{ i, cities[r.uintLessThan(usize, cities.len)], r.uintLessThan(u32, 5000) });
            if (i % 11 != 0) try w.print("{d}.{d}", .{ r.uintLessThan(u32, 900), r.uintLessThan(u32, 100) });
            try w.writeByte('\n');
        }
        try w.flush();
    }
    for ([_][]const u8{
        "SELECT id, UPPER(city) AS c FROM '{s}' ORDER BY c",
        "SELECT id, UPPER(city) AS c, n*2 AS d FROM '{s}' ORDER BY d DESC, c LIMIT 25",
        "SELECT id, n*2 AS d FROM '{s}' ORDER BY d LIMIT 40 OFFSET 3000",
        "SELECT ROUND(n) AS k, id FROM '{s}' ORDER BY k NULLS FIRST, id DESC LIMIT 120000 OFFSET 9",
        "SELECT id, LENGTH(city) AS l FROM '{s}' WHERE n > 100 ORDER BY 2 DESC, name OFFSET 70000",
        "SELECT CASE WHEN n > 450 THEN 'b' ELSE 'a' END AS k, id FROM '{s}' ORDER BY k, n LIMIT 10",
        // A function that no key reads.
        "SELECT UPPER(name), id FROM '{s}' ORDER BY id DESC LIMIT 5",
        "SELECT UPPER(name), city IS NULL, id FROM '{s}' ORDER BY city, id",
        // Number keys alone, in a heap or all sorted, and rows WHERE leaves few of.
        "SELECT id, n FROM '{s}' ORDER BY n DESC, id LIMIT 12",
        "SELECT id, n FROM '{s}' ORDER BY n, id DESC LIMIT 9 OFFSET 120000",
        "SELECT id FROM '{s}' ORDER BY n LIMIT 100001",
        "SELECT * FROM '{s}' WHERE n > 880 ORDER BY n DESC, id",
        "SELECT * FROM '{s}' WHERE n > 880 ORDER BY n",
        "SELECT * FROM '{s}' WHERE city = 'Rio, RJ' AND n > 800 ORDER BY name",
        "SELECT * FROM '{s}' WHERE id = 77777 ORDER BY n",
        // Without ORDER BY: streamed.
        "SELECT UPPER(city), id FROM '{s}'",
        "SELECT UPPER(city), n/2 FROM '{s}' WHERE n < 500 LIMIT 110000",
    }) |sql| for ([_]options_mod.OutputFormat{ .csv, .json }) |format| {
        const want = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 1, .format = format });
        defer allocator.free(want);
        try std.testing.expect(want.len > 0);
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 3, .format = format });
        defer allocator.free(got);
        std.testing.expectEqualStrings(want, got) catch |e| {
            std.debug.print("query: {s}, {t}\n", .{ sql, format });
            return e;
        };
    };
    // Columns are named as in the file, on every path, and as in the query
    // where it names them.
    for ([_]usize{ 1, 3 }) |threads| for ([_][2][]const u8{
        .{ "SELECT ID, NAME FROM '{s}'", "Id,name\n" },
        .{ "SELECT ID AS Nr, upper( name ) FROM '{s}'", "Nr,upper( name )\n" },
        .{ "SELECT ID FROM '{s}' ORDER BY NAME, id", "Id\n" },
    }) |c| {
        const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
        defer allocator.free(got);
        try std.testing.expectStringStartsWith(got, c[1]);
    };
}

test "a GROUP BY or DISTINCT key can be any function of the row" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = "id,d,city\n1,2024-01-05,Oslo\n2,2023-02-05,oslo\n3,2024-07-01,Rome\n4,,\n5,1924-07-01,\"Rio, RJ\"\n";
    for ([_][2][]const u8{
        .{ "SELECT UPPER(city) AS c, COUNT(*) FROM '{s}' GROUP BY UPPER(city) ORDER BY c", "c,COUNT(*)\nOSLO,2\n\"RIO, RJ\",1\nROME,1\n,1\n" },
        .{ "SELECT upper( city ), SUM(id) AS s FROM '{s}' GROUP BY UPPER(city) ORDER BY 2 DESC", "upper( city ),s\n\"RIO, RJ\",5\n,4\nOSLO,3\nROME,3\n" },
        .{ "SELECT LENGTH(city) AS n, COUNT(*) FROM '{s}' GROUP BY n HAVING n > 0 ORDER BY n DESC", "n,COUNT(*)\n7,1\n4,3\n" },
        .{ "SELECT id*2 AS x FROM '{s}' GROUP BY id*2 ORDER BY x DESC LIMIT 2", "x\n10\n8\n" },
        .{ "SELECT COUNT(*) AS n FROM '{s}' GROUP BY city IS NULL ORDER BY n", "n\n1\n4\n" },
        .{ "SELECT CASE WHEN id > 2 THEN 'late' ELSE 'early' END AS k, MAX(id) FROM '{s}' GROUP BY 1 ORDER BY 1", "k,MAX(id)\nearly,2\nlate,5\n" },
        .{ "SELECT DISTINCT UPPER(city) FROM '{s}' ORDER BY UPPER(city) DESC", "UPPER(city)\nROME\n\"RIO, RJ\"\nOSLO\n\"\"\n" },
        .{ "SELECT DISTINCT id/id AS one, city IS NULL AS e FROM '{s}' ORDER BY e", "one,e\n1,false\n1,true\n" },
        // 10 after 9: numbers. As text it would be before.
        .{ "SELECT DISTINCT id+6 AS x FROM '{s}' ORDER BY x", "x\n7\n8\n9\n10\n11\n" },
        .{ "SELECT DISTINCT CONCAT(id, '') AS x FROM '{s}' WHERE id < 3 ORDER BY x DESC", "x\n2\n1\n" },
    }) |c| {
        const got = try runQueryForTest(allocator, &tmp, data, c[0]);
        defer allocator.free(got);
        std.testing.expectEqualStrings(c[1], got) catch |e| {
            std.debug.print("query: {s}\n", .{c[0]});
            return e;
        };
    }
    // Text in quotes keeps its case: %y is not %Y, which is not a key here.
    try std.testing.expectError(error.ColumnNotFound, runQueryForTest(allocator, &tmp, data, "SELECT STRFTIME('%y', d) FROM '{s}' GROUP BY STRFTIME('%Y', d)"));
}

test "many groups in ORDER BY's order, in any window: ties in key order, on any number of threads" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // Groups enough for several output threads. Few have a `g` that begins
    // with X, Y or Z, so the sample the text codes are fitted to has none or
    // some of those: their codes are alike, and the next key must not decide.
    const Group = struct {
        g: []const u8,
        k: u32,
        n: u32 = 0,
        s: u64 = 0,

        fn text(self: @This(), b: *[64]u8) []const u8 {
            return std.fmt.bufPrint(b, "{s}\x00{d}", .{ self.g, self.k }) catch unreachable;
        }
        fn byKey(_: void, a: @This(), b: @This()) bool {
            var ab: [64]u8 = undefined;
            var bb: [64]u8 = undefined;
            return std.mem.lessThan(u8, a.text(&ab), b.text(&bb));
        }
        fn byG(_: void, a: @This(), b: @This()) bool {
            return std.mem.lessThan(u8, a.g, b.g);
        }
        fn byGThenSDesc(_: void, a: @This(), b: @This()) bool {
            return if (std.mem.eql(u8, a.g, b.g)) a.s > b.s else std.mem.lessThan(u8, a.g, b.g);
        }
        fn byNDescThenKNumber(_: void, a: @This(), b: @This()) bool {
            return if (a.n == b.n) a.k < b.k else a.n > b.n;
        }
        fn bySDesc(_: void, a: @This(), b: @This()) bool {
            return a.s > b.s;
        }
        fn byGDesc(_: void, a: @This(), b: @This()) bool {
            return std.mem.lessThan(u8, b.g, a.g);
        }
    };
    const n_groups = 200_000;
    const groups = try allocator.alloc(Group, n_groups);
    defer allocator.free(groups);
    const rare = [_][]const u8{ "Xanten", "Xi'an", "Yalta", "Zagreb", "Zeist", "Zürich" };
    const common = [_][]const u8{ "Ankara", "Bern", "Bern-Nord", "Cairo" };
    for (groups, 0..) |*g, i| g.* = .{ .g = if (i % 1500 == 7) rare[i / 1500 % rare.len] else common[i % common.len], .k = @intCast(i) };
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("g,k,v\n");
        for (0..2) |round| for (groups, 0..) |*g, i| {
            if (round == 1 and i % 3 != 0) continue;
            const v = i * 7919 % 1000;
            g.n += 1;
            g.s += v;
            try w.print("{s},{d},{d}\n", .{ g.g, g.k, v });
        };
        try w.flush();
    }
    std.sort.pdq(Group, groups, {}, Group.byKey);
    const Case = struct { order: []const u8, less: ?*const fn (void, Group, Group) bool };
    const Limit = struct { sql: []const u8, start: usize = 0, end: usize = n_groups };
    const sorted = try allocator.alloc(Group, n_groups);
    defer allocator.free(sorted);
    for ([_]Case{
        .{ .order = "", .less = null },
        .{ .order = "ORDER BY g", .less = Group.byG },
        .{ .order = "ORDER BY g DESC", .less = Group.byGDesc },
        .{ .order = "ORDER BY g, s DESC", .less = Group.byGThenSDesc },
        .{ .order = "ORDER BY n DESC, k", .less = Group.byNDescThenKNumber },
        .{ .order = "ORDER BY SUM(v) DESC", .less = Group.bySDesc },
    }) |c| {
        @memcpy(sorted, groups);
        if (c.less) |less| std.sort.block(Group, sorted, less, struct {
            fn f(l: *const fn (void, Group, Group) bool, a: Group, b: Group) bool {
                return l({}, a, b);
            }
        }.f);
        for ([_]Limit{
            .{ .sql = "" },
            .{ .sql = "LIMIT 20", .end = 20 },
            .{ .sql = "LIMIT 70000 OFFSET 64000", .start = 64_000, .end = 134_000 },
            .{ .sql = "OFFSET 199990", .start = 199_990 },
            .{ .sql = "OFFSET 300000", .start = n_groups },
        }) |l| for ([_]bool{ false, true }) |having| {
            var want: std.ArrayList(u8) = .empty;
            defer want.deinit(allocator);
            try want.appendSlice(allocator, "g,k,n,s\n");
            var at: usize = 0;
            for (sorted) |g| {
                if (having and g.s <= 400) continue;
                if (at >= l.start and at < l.end) try want.print(allocator, "{s},{d},{d},{d}\n", .{ g.g, g.k, g.n, g.s });
                at += 1;
            }
            const sql = try std.fmt.allocPrint(allocator, "SELECT g, k, COUNT(*) AS n, SUM(v) AS s FROM '{{s}}' GROUP BY g, k {s} {s} {s}", .{ if (having) "HAVING SUM(v) > 400" else "", c.order, l.sql });
            defer allocator.free(sql);
            for ([_]usize{ 1, 3 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
                defer allocator.free(got);
                if (std.mem.eql(u8, want.items, got)) continue;
                std.debug.print("query: {s}, threads: {d}\n", .{ sql, threads });
                return error.TestExpectedEqual;
            }
        };
    }
    // The other formats are cut into the same parts.
    for ([_]options_mod.OutputFormat{ .json, .jsonl }) |format| for ([_][]const u8{ "", "OFFSET 65530", "HAVING n > 5" }) |tail| {
        const sql = try std.fmt.allocPrint(allocator, "SELECT g, k, COUNT(*) AS n FROM '{{s}}' GROUP BY g, k {s}", .{tail});
        defer allocator.free(sql);
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 3, .format = format });
        defer allocator.free(got);
        const rows: usize = if (tail.len == 0) n_groups else if (tail[0] == 'O') n_groups - 65_530 else 0;
        if (format == .jsonl) {
            try std.testing.expectEqual(rows, std.mem.count(u8, got, "\n"));
            continue;
        }
        const parsed = try std.json.parseFromSlice(std.json.Value, allocator, got, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(rows, parsed.value.array.items.len);
        if (rows > 0) try std.testing.expectEqualStrings(groups[n_groups - 1].g, parsed.value.array.items[rows - 1].object.get("g").?.string);
    };
}

test "JSON holds the rows CSV does, on one thread and several: sorted, joined, none" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        var buf: [64 * 1024]u8 = undefined;
        var fw = f.writer(&buf);
        const w = &fw.interface;
        try w.writeAll("id,k,name,pad\n");
        for (0..60_000) |i| {
            try w.print("{d},{d}.5,", .{ i, i * 7919 % 1000 });
            if (i % 5 == 0) try w.print("\"say \"\"{d}\"\",\tand\nmore\"", .{i % 90}) else if (i % 7 != 0) try w.print("n{d}", .{i % 90});
            try w.print(",padding-to-make-it-over-a-megabyte-{d}\n", .{i});
        }
        try w.flush();
    }
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "id,label\n7,seven\n8,\"ei\\ght \"\"8\"\"\"\n7,again\n59999,last\n" });
    var right_buf: [std.fs.max_path_bytes]u8 = undefined;
    const right = try tmp.dir.realpath("r.csv", &right_buf);
    for ([_]struct { sql: []const u8, first: []const u8 }{
        .{ .sql = "SELECT id AS \"the id\", k, name FROM '{s}' ORDER BY k, id LIMIT 5", .first = "{\"the id\":0,\"k\":0.5,\"name\":\"say \\\"0\\\",\\tand\\nmore\"}" },
        .{ .sql = "SELECT id, k FROM '{s}' ORDER BY k DESC, id", .first = "{\"id\":321,\"k\":999.5}" },
        .{ .sql = "SELECT id, k FROM '{s}' ORDER BY k", .first = "{\"id\":0,\"k\":0.5}" },
        .{ .sql = "SELECT * FROM '{s}' ORDER BY k DESC, id OFFSET 100", .first = "" },
        .{ .sql = "SELECT id, name FROM '{s}' ORDER BY name", .first = "{\"id\":1,\"name\":\"n1\"}" },
        .{ .sql = "SELECT id, name FROM '{s}' ORDER BY name DESC, k LIMIT 40", .first = "" },
        .{ .sql = "SELECT id, UPPER(name) AS u FROM '{s}' ORDER BY u, id LIMIT 3", .first = "{\"id\":1,\"u\":\"N1\"}" },
        .{ .sql = "SELECT id, k FROM '{s}' WHERE id < 0 ORDER BY k, id", .first = "[]" },
        .{ .sql = "SELECT k, COUNT(*) AS n FROM '{s}' GROUP BY k ORDER BY n DESC, k LIMIT 3", .first = "{\"k\":0.5,\"n\":60}" },
        .{ .sql = "SELECT id, COUNT(*) AS n FROM '{s}' GROUP BY id ORDER BY id DESC LIMIT 3", .first = "{\"id\":59999,\"n\":1}" },
        .{ .sql = "SELECT a.id, b.label FROM '{s}' a JOIN '{r}' b ON a.id = b.id", .first = "{\"id\":7,\"label\":\"seven\"}" },
        .{ .sql = "SELECT a.id, a.name, b.label FROM '{s}' a LEFT JOIN '{r}' b ON a.id = b.id", .first = "" },
        .{ .sql = "SELECT a.id, b.label FROM '{s}' a JOIN '{r}' b ON a.id = b.id ORDER BY b.label", .first = "{\"id\":7,\"label\":\"again\"}" },
        .{ .sql = "SELECT a.id, b.label FROM '{s}' a JOIN '{r}' b ON a.id = b.id WHERE a.id > 60000", .first = "[]" },
    }) |c| {
        const sql = try std.mem.replaceOwned(u8, allocator, c.sql, "{r}", right);
        defer allocator.free(sql);
        errdefer std.debug.print("query: {s}\n", .{sql});
        for ([_]options_mod.OutputFormat{ .json, .jsonl }) |format| {
            const one = try runReferenceForTest(allocator, &tmp, sql, .{ .format = format });
            defer allocator.free(one);
            for ([_]usize{ 1, 3 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads, .format = format });
                defer allocator.free(got);
                try std.testing.expectEqualStrings(one, got);
            }
            if (format == .jsonl) {
                if (c.first.len > 2) try std.testing.expectStringStartsWith(one, c.first);
                continue;
            }
            // An array of as many records as there are lines without one.
            const parsed = try std.json.parseFromSlice(std.json.Value, allocator, one, .{});
            defer parsed.deinit();
            const jsonl = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = 3, .format = .jsonl });
            defer allocator.free(jsonl);
            try std.testing.expectEqual(std.mem.count(u8, jsonl, "\n"), parsed.value.array.items.len);
            if (std.mem.eql(u8, c.first, "[]")) try std.testing.expectEqual(@as(usize, 0), parsed.value.array.items.len);
        }
    }
}

test "LIMIT, OFFSET and DISTINCT cut a parallel scan where they cut a sequential one" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n = 260_000;
    // The pieces of the second file start inside quotes: the scan starts over.
    for ([_]bool{ false, true }) |newlines| {
        {
            const f = try tmp.dir.createFile("input.csv", .{});
            defer f.close();
            var buf: [64 * 1024]u8 = undefined;
            var fw = f.writer(&buf);
            const w = &fw.interface;
            try w.writeAll("id,k,name,pad\n");
            for (0..n) |i| {
                try w.print("{d},{d},", .{ i, i % 1000 });
                if (newlines) try w.print("\"a\n{d},b\n{d},c\"", .{ i % 10, i % 10 }) else try w.print("n{d}", .{i % 10});
                try w.writeAll(",padding-to-make-it-over-sixteen-megabytes-long-enough\n");
            }
            try w.flush();
        }
        try std.testing.expect((try tmp.dir.statFile("input.csv")).size > 2 * 8 << 20);
        for ([_][]const u8{
            "SELECT id FROM '{s}' LIMIT 0",
            "SELECT id, name FROM '{s}' LIMIT 3",
            "SELECT id FROM '{s}' LIMIT 1 OFFSET 259999",
            "SELECT id FROM '{s}' LIMIT 5 OFFSET 260000",
            "SELECT id FROM '{s}' OFFSET 259990",
            "SELECT * FROM '{s}' LIMIT 100000 OFFSET 100000",
            "SELECT id, name FROM '{s}' WHERE k = 999 LIMIT 100 OFFSET 101",
            "SELECT id FROM '{s}' WHERE k = 999 AND id > 259000 LIMIT 5",
            "SELECT id FROM '{s}' WHERE id < k OFFSET 3",
            "SELECT id FROM '{s}' WHERE k > 1000 LIMIT 5",
            "SELECT UPPER(name) AS u, id * 2 FROM '{s}' LIMIT 3 OFFSET 200000",
            "SELECT DISTINCT * FROM '{s}' LIMIT 4 OFFSET 150000",
            "SELECT DISTINCT * FROM '{s}' OFFSET 259999",
        }) |sql| for ([_]options_mod.OutputFormat{ .csv, .json, .jsonl }) |format| {
            const want = try runReferenceForTest(allocator, &tmp, sql, .{ .format = format });
            defer allocator.free(want);
            for ([_]usize{ 1, 3 }) |threads| {
                const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads, .format = format });
                defer allocator.free(got);
                if (std.mem.eql(u8, want, got)) continue;
                std.debug.print("query: {s}, threads: {d}, {t}\n", .{ sql, threads, format });
                return error.TestExpectedEqual;
            }
        };
    }
    // A LIMIT does not read on to a value that --strict refuses.
    {
        const f = try tmp.dir.createFile("input.csv", .{ .truncate = false });
        defer f.close();
        try f.seekFromEnd(0);
        try f.writeAll("1,x,y,z\n");
    }
    const strict = options_mod.Options{ .strict = true, .threads = 3 };
    const got = try runLargeQueryForTest(allocator, &tmp, "SELECT id FROM '{s}' WHERE k > 997 LIMIT 2", strict);
    defer allocator.free(got);
    try std.testing.expectEqualStrings("id\n998\n999\n", got);
    try std.testing.expectError(error.StrictModeNonNumericValue, runLargeQueryForTest(allocator, &tmp, "SELECT id FROM '{s}' WHERE k > 997", strict));
}

/// `sql` on standard input: `data` through a pipe, or the file itself.
fn runStdinForTest(allocator: Allocator, tmp: *std.testing.TmpDir, data: []const u8, piped: bool, sql: []const u8, opts: options_mod.Options) ![]u8 {
    var query = try parser.parse(allocator, sql);
    defer query.deinit();
    const out_file = try tmp.dir.createFile("output.csv", .{ .read = true });
    defer out_file.close();
    if (piped) {
        const Feed = struct {
            fn run(fd: std.posix.fd_t, bytes: []const u8) void {
                const f = std.fs.File{ .handle = fd };
                defer f.close();
                f.writeAll(bytes) catch {}; // a LIMIT closes the pipe early
            }
        };
        const fds = try std.posix.pipe();
        const feeder = try @import("platform.zig").spawn(Feed.run, .{ fds[1], data });
        defer feeder.join();
        const in = std.fs.File{ .handle = fds[0] };
        defer in.close();
        try executeStdin(allocator, query, in, out_file, opts);
    } else {
        const in = try tmp.dir.openFile("input.csv", .{});
        defer in.close();
        try executeStdin(allocator, query, in, out_file, opts);
    }
    try out_file.seekTo(0);
    return out_file.readToEndAlloc(allocator, 256 * 1024 * 1024);
}

test "columns in any order, on rows of every shape, over 1 MiB" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var prng = std.Random.DefaultPrng.init(416);
    const random = prng.random();
    const values = [_][]const u8{ "", "", "7", "plain", "sixteen bytes ab", "with no comma but longer than one copy step", "a value of thirty-two bytes, no.", "one that is longer than two steps of the copy, so it loops again" };
    const orders = [_][5]?usize{
        .{ 1, 0, 2, 3, 4 },          .{ 4, 3, 2, 1, 0 },             .{ 0, 1, 2, 3, 4 },          .{ 2, 2, 3, null, null },
        .{ 3, 4, null, null, null }, .{ 1, null, null, null, null }, .{ 4, 0, null, null, null },
    };
    for ([_][]const u8{ "\n", "\r\n" }) |end| {
        var text = std.ArrayList(u8){};
        defer text.deinit(a);
        var want: [orders.len]std.ArrayList(u8) = @splat(.empty);
        defer for (&want) |*w| w.deinit(a);
        const names = [_][]const u8{ "a", "b", "c", "d", "e" };
        try text.appendSlice(a, "a,b,c,d,e");
        var row = names;
        var line: usize = 0;
        while (true) : (line += 1) {
            for (orders, &want) |order, *w| {
                var out: [5][]const u8 = undefined;
                var n: usize = 0;
                for (order) |col| if (col) |c| {
                    out[n] = row[c];
                    n += 1;
                };
                try csv.appendCsvRecord(w, a, out[0..n], ',');
            }
            if (text.items.len > 1_200_000) break; // no line end after the last row
            try text.appendSlice(a, end);
            // One row in eight is short, one too long: padded, and cut.
            const fields: usize = switch (random.uintLessThan(usize, 8)) {
                0 => random.intRangeAtMost(usize, 1, 4),
                1 => 7,
                else => 5,
            };
            row = @splat("");
            for (0..fields) |i| {
                // Never blank: that line is skipped.
                const v = if (i == 0) "1" else values[random.uintLessThan(usize, values.len)];
                if (i < 5) row[i] = v;
                if (i > 0) try text.append(a, ',');
                const quoted = std.mem.indexOfScalar(u8, v, ',') != null;
                if (quoted) try text.append(a, '"');
                try text.appendSlice(a, v);
                if (quoted) try text.append(a, '"');
            }
        }
        for (orders, want) |order, w| {
            var sql = std.ArrayList(u8){};
            defer sql.deinit(a);
            try sql.appendSlice(a, "SELECT ");
            for (order, 0..) |col, i| if (col) |c| {
                if (i > 0) try sql.append(a, ',');
                try sql.appendSlice(a, names[c]);
            };
            try sql.appendSlice(a, " FROM '{s}'");
            const got = try runQueryForTest(a, &tmp, text.items, sql.items);
            defer a.free(got);
            try std.testing.expectEqualStrings(w.items, got);
        }
    }
}

test "standard input answers as a file does, from a pipe and from a redirect" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    // A LIMIT leaves the pipe before its writer is done.
    var ignore: std.posix.Sigaction = .{ .handler = .{ .handler = std.posix.SIG.IGN }, .mask = std.posix.sigemptyset(), .flags = 0 };
    var before: std.posix.Sigaction = undefined;
    std.posix.sigaction(std.posix.SIG.PIPE, &ignore, &before);
    defer std.posix.sigaction(std.posix.SIG.PIPE, &before, null);
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "g,label\ng1,one\n\"g,2\",two\n" });
    var right_buf: [std.fs.max_path_bytes]u8 = undefined;
    const right = try tmp.dir.realpath("r.csv", &right_buf);
    var data: std.ArrayListUnmanaged(u8) = .empty;
    defer data.deinit(allocator);
    for ([_]usize{ 3, 60_000 }) |rows| {
        data.clearRetainingCapacity();
        try data.appendSlice(allocator, "\xEF\xBB\xBFid,g,v,w\r\n");
        for (0..rows) |i| {
            const g = ([_][]const u8{ "g1", "\"g,2\"", "\"a\n\"\"b\"\"\"", "" })[i % 4];
            // v is a number up to the rows a file is typed by, w is text.
            try data.print(allocator, "{d},{s},{d},{s}{d}\r\n", .{ i, g, (i * 7919) % 1000, if (i % 100 == 2) "w" else "", (i * 104729) % 1000 });
            if (i % 50 == 1) try data.appendSlice(allocator, "\r\n");
        }
        try tmp.dir.writeFile(.{ .sub_path = "input.csv", .data = data.items });
        for ([_][]const u8{
            "SELECT * FROM '-'",
            "SELECT id, g FROM 'stdin' WHERE v > 990",
            "SELECT id, UPPER(g) AS u FROM '-' WHERE g LIKE 'a%' LIMIT 7 OFFSET 2",
            "SELECT id FROM '-' LIMIT 2",
            "SELECT id FROM '-' WHERE v < w",
            "SELECT id FROM '-' WHERE v < id AND id < 900",
            "SELECT DISTINCT g FROM '-' ORDER BY g",
            "SELECT DISTINCT * FROM '-'",
            "SELECT id, v FROM '-' ORDER BY v DESC, id LIMIT 9",
            "SELECT id, w FROM '-' ORDER BY w",
            "SELECT g, COUNT(*), SUM(v) FROM '-' GROUP BY g ORDER BY g",
            "SELECT COUNT(*), MAX(w) FROM '-'",
            "SELECT a.id, b.label FROM '-' a JOIN '{r}' b ON a.g = b.g",
            "SELECT a.id, b.label FROM '-' a LEFT JOIN '{r}' b ON a.g = b.g ORDER BY a.v, a.id LIMIT 5",
            "SELECT b.label, COUNT(*) FROM '-' a JOIN '{r}' b ON a.g = b.g GROUP BY b.label ORDER BY b.label",
        }) |tmpl| for ([_]bool{ false, true }) |no_header| {
            if (no_header and std.mem.indexOf(u8, tmpl, "* FROM") == null) continue;
            const sql = try std.mem.replaceOwned(u8, allocator, tmpl, "{r}", right);
            defer allocator.free(sql);
            errdefer std.debug.print("query: {s}\n", .{sql});
            const from_file = try std.mem.replaceOwned(u8, allocator, sql, if (std.mem.indexOf(u8, sql, "'stdin'") != null) "'stdin'" else "'-'", "'{s}'");
            defer allocator.free(from_file);
            const opts = options_mod.Options{ .threads = 2, .no_input_header = no_header };
            const want = try runLargeQueryForTest(allocator, &tmp, from_file, opts);
            defer allocator.free(want);
            for ([_]bool{ true, false }) |piped| {
                const got = try runStdinForTest(allocator, &tmp, data.items, piped, sql, opts);
                defer allocator.free(got);
                try std.testing.expectEqualStrings(want, got);
            }
        };
    }
    const none = try runStdinForTest(allocator, &tmp, "", true, "SELECT * FROM '-'", .{});
    defer allocator.free(none);
    try std.testing.expectEqualStrings("column0\n", none);
    try std.testing.expectError(error.EmptyFile, runStdinForTest(allocator, &tmp, "", true, "SELECT * FROM '-'", .{ .no_input_header = true }));

    // --strict checks a pipe too: its rows as they come, or all of them first.
    const ragged = "a,b\n1,\"x\ny\"\n\n2\n";
    try tmp.dir.writeFile(.{ .sub_path = "input.csv", .data = ragged });
    for ([_][]const u8{ "SELECT a FROM '-'", "SELECT COUNT(*) FROM '-'", "SELECT a FROM '-' ORDER BY a" }) |sql| for ([_]bool{ true, false }) |piped| {
        ragged_line = 0;
        try std.testing.expectError(error.RaggedRow, runStdinForTest(allocator, &tmp, ragged, piped, sql, .{ .strict = true }));
        try std.testing.expectEqual(@as(usize, 5), ragged_line);
    };
}

test "a record longer than the read buffer does not end the file" {
    // Whatever followed one was dropped, without an error, by every query that
    // reads record by record.
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll("id,t\n1,a\n2,\"" ++ "x" ** (3 << 20) ++ "\"\n3,c\n4,d\n");
    }
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "id,label\n2,two\n4,four\n" });
    var right_buf: [std.fs.max_path_bytes]u8 = undefined;
    const right = try tmp.dir.realpath("r.csv", &right_buf);
    const join = try std.fmt.allocPrint(allocator, "SELECT a.id, b.label FROM '{{s}}' a JOIN '{s}' b ON a.id = b.id LIMIT 9", .{right});
    defer allocator.free(join);
    for ([_][2][]const u8{
        .{ "SELECT id FROM '{s}'", "id\n1\n2\n3\n4\n" },
        .{ "SELECT id FROM '{s}' LIMIT 10", "id\n1\n2\n3\n4\n" },
        .{ "SELECT id, LENGTH(t) AS n FROM '{s}' OFFSET 1", "id,n\n2,3145728\n3,1\n4,1\n" },
        .{ join, "id,label\n2,two\n4,four\n" },
    }) |c| {
        const want = try runReferenceForTest(allocator, &tmp, c[0], .{});
        defer allocator.free(want);
        try std.testing.expectEqualStrings(c[1], want);
        for ([_]usize{ 1, 2 }) |threads| {
            const got = try runLargeQueryForTest(allocator, &tmp, c[0], .{ .threads = threads });
            defer allocator.free(got);
            try std.testing.expectEqualStrings(c[1], got);
        }
    }
}

test "CURRENT_DATE needs no parentheses in a file of any size" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]usize{ 2, 100_000 }) |rows| {
        {
            const f = try tmp.dir.createFile("clock.csv", .{});
            defer f.close();
            var buf: [4096]u8 = undefined;
            var fw = f.writer(&buf);
            try fw.interface.writeAll("id,pad\n");
            for (0..rows) |i| try fw.interface.print("{d},padding-to-make-it-large\n", .{i});
            try fw.interface.flush();
        }
        const got = try runAtInstant(allocator, &tmp, "SELECT id, CURRENT_DATE FROM '{f}' WHERE id < 2", "2026-03-05 07:08:09");
        defer allocator.free(got);
        try std.testing.expectEqualStrings("id,CURRENT_DATE\n0,2026-03-05\n1,2026-03-05\n", got);
    }
}

test "--spill-dir: a sort through spilled runs writes what it writes without them" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var data: std.ArrayListUnmanaged(u8) = .empty;
    defer data.deinit(allocator);
    try data.appendSlice(allocator, "id,k,m,name\n");
    // k and m tie often, so the order of equal rows is checked too; a few
    // names are too long for an entry to carry.
    // Big enough that the sort runs on the parallel engine and spills.
    for (0..150_000) |i| {
        try data.print(allocator, "{d},{d},{d},n{d}{s}\n", .{ i, (i * 7919) % 500, (i * 104729) % 37, i % 91, if (i % 4001 == 0) "-a-name-far-too-long-for-an-entry-to-hold" else "" });
    }
    try tmp.dir.writeFile(.{ .sub_path = "input.csv", .data = data.items });
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir = try tmp.dir.realpath(".", &dir_buf);
    for ([_][]const u8{
        "SELECT id, k FROM '{s}' ORDER BY k",
        "SELECT name, k FROM '{s}' ORDER BY k DESC",
        "SELECT * FROM '{s}' ORDER BY m DESC, k",
        "SELECT id FROM '{s}' WHERE m > 3 ORDER BY k, m DESC",
        "SELECT id, name FROM '{s}' ORDER BY k LIMIT 30000 OFFSET 25000",
        "SELECT id FROM '{s}' ORDER BY k LIMIT 7",
    }) |sql| for ([_]usize{ 1, 3 }) |threads| {
        errdefer std.debug.print("query: {s}, threads: {d}\n", .{ sql, threads });
        const want = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads });
        defer allocator.free(want);
        const got = try runLargeQueryForTest(allocator, &tmp, sql, .{ .threads = threads, .spill_dir = dir });
        defer allocator.free(got);
        try std.testing.expect(std.mem.eql(u8, want, got));
    };
    // The file of runs has no name: the directory holds what it held.
    var it = tmp.dir.iterate();
    var entries: usize = 0;
    while (try it.next()) |_| entries += 1;
    try std.testing.expectEqual(@as(usize, 2), entries); // input.csv, output.csv
}

test "input a reader can only guess at is refused, and odd but clear input is read, as in DuckDB" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const queries = [_][]const u8{ "SELECT COUNT(*) FROM '{s}'", "SELECT COUNT(*) AS n, MAX(a) FROM '{s}'", "SELECT * FROM '{s}'", "SELECT a FROM '{s}' ORDER BY a", "SELECT a, COUNT(*) FROM '{s}' GROUP BY a", "SELECT * FROM '{s}' LIMIT 9" };
    for ([_]struct { []const u8, anyerror, usize }{
        .{ "a,b\n1,2\n1,\"x\n3,4\n", error.UnclosedQuote, 3 },
        .{ "a,\"b\n1,2\n", error.UnclosedQuote, 1 }, // in the header
        .{ "a,b\n\"5\"x,2\n", error.TextAfterQuote, 2 },
        .{ "a,b\n5\" x,2\n\"5\"x,2\n", error.TextAfterQuote, 3 }, // after a literal quote
        .{ "a,b\n1,2\r3,4\n", error.StrayCarriageReturn, 2 },
        .{ "a,b\r1,2\r3,4\n", error.StrayCarriageReturn, 3 },
        .{ "a,b\n\r1,2\n\r3,4\n\r", error.StrayCarriageReturn, 2 },
    }) |c| for (queries) |q| {
        try std.testing.expectError(c[1], runQueryForTest(allocator, &tmp, c[0], q));
        try std.testing.expectEqual(@as(?usize, c[2]), errorLine(c[1]));
        if (builtin.os.tag == .windows) continue; // runStdinForTest needs POSIX pipes
        const sql = try std.mem.replaceOwned(u8, allocator, q, "{s}", "-");
        defer allocator.free(sql);
        for ([_]bool{ true, false }) |piped| {
            try std.testing.expectError(c[1], runStdinForTest(allocator, &tmp, c[0], piped, sql, .{}));
            try std.testing.expectEqual(@as(?usize, c[2]), errorLine(c[1]));
        }
    };
    for ([_][3][]const u8{
        .{ "\n\r\na,b\n1,2\n", "SELECT * FROM '{s}'", "a,b\n1,2\n" },
        .{ "\na,b\n1,2\n", "SELECT COUNT(*) FROM '{s}'", "COUNT(*)\n1\n" },
        .{ "a,b\r1,\"x\ry\"\r3,4", "SELECT * FROM '{s}'", "a,b\n1,\"x\ry\"\n3,4\n" },
        .{ "a,b", "SELECT COUNT(*) FROM '{s}'", "COUNT(*)\n0\n" },
        .{ "a,b", "SELECT a, COUNT(*) FROM '{s}' GROUP BY a", "a,COUNT(*)\n" },
        .{ "", "SELECT * FROM '{s}'", "column0\n" },
        .{ "", "SELECT COUNT(*) FROM '{s}'", "COUNT(*)\n0\n" },
        .{ "a\n\"x\"  \n", "SELECT * FROM '{s}'", "a\nx\n" },
    }) |c| {
        const got = try runQueryForTest(allocator, &tmp, c[0], c[1]);
        defer allocator.free(got);
        try std.testing.expectEqualStrings(c[2], got);
        if (builtin.os.tag == .windows) continue; // runStdinForTest needs POSIX pipes
        const sql = try std.mem.replaceOwned(u8, allocator, c[1], "{s}", "-");
        defer allocator.free(sql);
        for ([_]bool{ true, false }) |piped| {
            const in = try runStdinForTest(allocator, &tmp, c[0], piped, sql, .{});
            defer allocator.free(in);
            try std.testing.expectEqualStrings(c[2], in);
        }
    }
}

test "one space before a quote opens the field on every route, two do not, as in DuckDB" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // A file for the sequential path, and one over its 1 MiB.
    for ([_]usize{ 1, 160_000 }) |rows| {
        var text = std.ArrayList(u8){};
        defer text.deinit(a);
        try text.appendSlice(a, "a, \"b\"\n");
        for (0..rows) |_| try text.appendSlice(a, "1,plain\n");
        try text.appendSlice(a, " \"2\", \"x,\"\"y\nz\" \n3,  \"two\"\n");
        const count = try std.fmt.allocPrint(a, "COUNT(*)\n{d}\n", .{rows + 2});
        defer a.free(count);
        for ([_][2][]const u8{
            .{ "SELECT COUNT(*) FROM '{s}'", count },
            .{ "SELECT a, b FROM '{s}' WHERE b <> 'plain'", "a,b\n2,\"x,\"\"y\nz\"\n3,\"  \"\"two\"\"\"\n" },
            .{ "SELECT b FROM '{s}' ORDER BY a DESC LIMIT 2", "b\n\"  \"\"two\"\"\"\n\"x,\"\"y\nz\"\n" },
            .{ "SELECT MAX(a), MAX(b) FROM '{s}' WHERE a = 2", "MAX(a),MAX(b)\n2,\"x,\"\"y\nz\"\n" },
            .{ "SELECT b, COUNT(*) FROM '{s}' WHERE a > 1 GROUP BY b ORDER BY b DESC LIMIT 1", "b,COUNT(*)\n\"x,\"\"y\nz\",1\n" },
        }) |c| {
            const got = try runQueryForTest(a, &tmp, text.items, c[0]);
            defer a.free(got);
            try std.testing.expectEqualStrings(c[1], got);
        }
    }
}
