const std = @import("std");
const builtin = @import("builtin");
const parser = @import("parser.zig");
const sql_text = @import("sql_text.zig");
const simple_parser = @import("simple_parser.zig");
const engine = @import("engine.zig");
const options_mod = @import("options.zig");
const mcp = @import("mcp.zig");
const install = @import("install.zig");
const xlsx = @import("xlsx.zig");
const audit = @import("audit.zig");
const memfile = @import("memfile.zig");
const zigtable = @import("zigtable");
const Allocator = std.mem.Allocator;

const version = "3.5.1";

const help_text =
    \\csvql — SQL on CSV files in place, read-only
    \\
    \\USAGE:
    \\  csvql <file> [columns] [where] [limit] [orderby]
    \\  csvql "SELECT ... FROM 'file.csv' ..."
    \\  cat file.csv | csvql "SELECT ... FROM '-' ..."
    \\
    \\SQL MODE:
    \\  csvql "SELECT name, age FROM 'data.csv'"
    \\  csvql "SELECT * FROM 'data.csv' WHERE age > 30"
    \\  csvql "SELECT name FROM 'data.csv' WHERE age > 30 ORDER BY name ASC"
    \\  csvql "SELECT * FROM 'data.csv' ORDER BY salary DESC LIMIT 10"
    \\  csvql "SELECT * FROM 'data.csv' WHERE age > 25 AND city = 'NYC'"
    \\  csvql "SELECT * FROM 'data.csv' WHERE status = 'active' OR score >= 90"
    \\
    \\SIMPLE MODE:
    \\  csvql data.csv                                    # all columns, default limit 10
    \\  csvql data.csv "name,age,city"                    # select columns
    \\  csvql data.csv "*" "age>30"                       # WHERE filter
    \\  csvql data.csv "name,salary" "salary>0" 10 "salary:desc"
    \\  csvql data.csv "*" "" 0 "name:asc"               # 0 = no limit
    \\
    \\PIPE MODE (use '-' as filename):
    \\  cat data.csv | csvql "SELECT name FROM '-' WHERE age > 25"
    \\  tail -f logs.csv | csvql "SELECT * FROM '-' WHERE level = 'ERROR'"
    \\
    \\SUPPORTED SQL:
    \\  SELECT   column list or *
    \\  FROM     'file.csv' (single-quoted path)
    \\  WHERE    comparisons with =, !=, >, >=, <, <=
    \\           combine with AND, OR, NOT, parentheses
    \\           string values: city = 'NYC'
    \\           numeric values: age > 30
    \\           LIKE / ILIKE pattern matching: name LIKE 'A%'
    \\           IN list: status IN ('active', 'pending')
    \\           IN subquery: id IN (SELECT id FROM 'other.csv' WHERE ...)
    \\           BETWEEN range: age BETWEEN 18 AND 65
    \\           IS NULL / IS NOT NULL
    \\  GROUP BY column grouping with aggregate functions
    \\  HAVING   post-aggregation filter
    \\  ORDER BY one or more columns, each ASC|DESC (positional ORDER BY 1 supported)
    \\  LIMIT    number of rows
    \\  AS       column aliases: SELECT name AS n
    \\  DISTINCT deduplicate output rows
    \\  SELECT   aggregate functions: COUNT, SUM, AVG, MIN, MAX, VARIANCE, STDDEV, MEDIAN, QUANTILE, MODE, GROUP_CONCAT, COUNT(DISTINCT)
    \\  JOIN     inner or LEFT join: SELECT ... FROM 'a.csv' JOIN 'b.csv' ON a.id = b.id
    \\
    \\NOT SUPPORTED:
    \\  correlated subqueries, subqueries in FROM/SELECT-list/HAVING-comparison
    \\  (col IN (SELECT ...) is the one supported subquery shape, single column,
    \\  non-correlated — see CORRECTNESS.md), scalar functions in WHERE other
    \\  than DATEDIFF/DATEADD/EXTRACT, RIGHT/FULL/CROSS JOIN, window functions,
    \\  UNION, INTERSECT, EXCEPT, INSERT/UPDATE/DELETE
    \\
    \\OPTIONS:
    \\  -h, --help              Show this help
    \\  -v, --version           Show version
    \\  --no-header             Suppress header row in output
    \\  --no-input-header       Treat the first row as data; name columns c1..cN
    \\  -o, --output <file>     Write results to a file instead of stdout
    \\  -d, --delimiter <char>  Field delimiter (default: ',')  e.g. -d '\t' for TSV
    \\  --json                  Output results as a JSON array of objects
    \\  --jsonl                 Output results as newline-delimited JSON (NDJSON)
    \\  --table                 Always render output as a table (default: auto on TTY)
    \\  --no-table              Never render output as a table
    \\  --markdown              Render output as a GitHub-flavored Markdown table
    \\  --wrap                  Wrap long cell text across lines instead of dropping columns
    \\  --threads <N>           Worker threads for parallel execution (0 = auto)
    \\  --strict                Error on a WHERE numeric comparison against a non-numeric
    \\                          value instead of silently skipping that row, and on a row
    \\                          whose field count differs from the header
    \\  --schema <file>         Show column names, inferred types, row count, and file size
    \\  --mcp                   Start as an MCP (Model Context Protocol) server
    \\                          Exposes csv_query, csv_schema, csv_list tools
    \\  --root <dir>[,<dir>]    Confine all file access to these directories (blocks
    \\                          traversal/symlink escape). With --mcp the default is the
    \\                          working directory; --root / allows the whole filesystem.
    \\  --deny-columns <a,b>    Refuse any query that reads these columns; SELECT * leaves
    \\                          them out. For personal data an agent must never see.
    \\  --max-join-rows <N>     Refuse a JOIN that produces more than N rows (0 = no cap).
    \\                          Default: no cap on the CLI, 10000000 with --mcp
    \\  --audit <file>          Append a JSONL record per query (timestamp, SQL) for compliance
    \\  --spill-dir <dir>       Let a full ORDER BY write its sorted runs to a nameless file
    \\                          in <dir>, to sort in less memory. Off unless given
    \\  install                 Register csvql as an MCP server in Claude (Code + Desktop),
    \\                          no manual config. Claude Desktop gets --root set to the
    \\                          current folder (or --root <dir>). Add --print to dry-run.
    \\
    \\EXAMPLES:
    \\  csvql "SELECT * FROM 'users.csv' WHERE age >= 18 LIMIT 100"
    \\  csvql "SELECT * FROM 'data.csv' WHERE status = 'active'" > out.csv
    \\  csvql "SELECT email FROM 'users.csv'" | wc -l
    \\
    \\EXIT CODES:
    \\  0  success
    \\  1  uncategorized failure (IO error, internal error, file not found)
    \\  2  the query is wrong (bad/unsupported SQL, unresolved column) — your bug
    \\  3  the data defeated csvql (--strict: non-numeric WHERE value, ragged row)
    \\
;

/// Exit codes, for callers that are shell scripts rather than humans:
///   0 = success
///   1 = uncategorized failure (IO error, internal error, file not found)
///   2 = the query is wrong — bad/unsupported SQL, unresolved column, a
///       structural mismatch between the query and the file. The user's bug.
///   3 = the data defeated csvql — --strict's non-numeric WHERE comparison
///       or a ragged row. A data-quality signal, not a query bug; script
///       callers may want to route this differently (e.g. quarantine the
///       file) instead of treating it the same as a typo'd query.
/// Exact codes are part of the CLI contract — treat changes here as breaking.
fn exitCodeForError(err: anyerror) u8 {
    return switch (err) {
        error.InvalidQuery,
        error.InvalidOperator,
        error.UnsupportedJoinType,
        error.UnsupportedSetOperation,
        error.SubqueriesNotSupported,
        error.SubqueryMustSelectOneColumn,
        error.InvalidSubquery,
        error.ColumnNotFound,
        error.OrderByColumnNotFound,
        error.MixedAggregateAndNonAggregateSelect,
        error.NestedFunctionNotSupported,
        error.UnsupportedCaseExpression,
        error.PathOutsideAllowedRoot,
        error.UnterminatedQuotedValue,
        error.ArithmeticExpressionsNotSupported,
        error.DeniedColumn,
        error.DeniedColumnSelectStar,
        error.UnexpectedTextAfterTable,
        error.JoinRowLimit,
        error.NotARegularFile,
        error.ReadOnly,
        => 2,
        error.StrictModeNonNumericValue,
        error.RaggedRow,
        error.UnclosedQuote,
        error.TextAfterQuote,
        error.StrayCarriageReturn,
        error.EmptyFile,
        error.NoHeader,
        => 3,
        else => 1,
    };
}

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    // Get command line arguments
    const args = try std.process.argsAlloc(allocator);
    defer std.process.argsFree(allocator, args);

    const stdout_file = stdFile(.out);
    const stderr_file = stdFile(.err);

    // --root <dir>[,<dir>...] and --audit <file> — parse from anywhere (may precede
    // --mcp). Empty roots = unrestricted; null audit = off.
    var roots_list = std.ArrayList([]const u8){};
    defer roots_list.deinit(allocator);
    var audit_path: ?[]const u8 = null;
    var spill_dir: ?[]const u8 = null;
    var max_join_rows: ?u64 = null;
    var deny_list = std.ArrayList([]const u8){};
    defer deny_list.deinit(allocator);
    if (unknownFlag(args[1..])) |bad| {
        std.debug.print("error: unknown flag '{s}'\n\nRun 'csvql --help' for usage information.\n", .{bad});
        std.process.exit(2);
    }
    {
        var i: usize = 1;
        while (i < args.len) : (i += 1) {
            if (flagValue(args, &i, "--root")) |v| {
                const before = roots_list.items.len;
                var it = std.mem.splitScalar(u8, v, ',');
                while (it.next()) |r| if (r.len > 0) try roots_list.append(allocator, r);
                // An empty --root would mean "unrestricted", the opposite of what was asked.
                if (roots_list.items.len == before) {
                    try stderr_file.writeAll("error: --root requires a directory argument\n");
                    std.process.exit(2);
                }
            } else if (flagValue(args, &i, "--deny-columns")) |v| {
                var it = std.mem.splitScalar(u8, v, ',');
                while (it.next()) |c| {
                    const t = std.mem.trim(u8, c, " \t");
                    if (t.len > 0) try deny_list.append(allocator, t);
                }
                if (deny_list.items.len == 0) {
                    try stderr_file.writeAll("error: --deny-columns requires a column list\n");
                    std.process.exit(2);
                }
            } else if (flagValue(args, &i, "--max-join-rows")) |v| {
                max_join_rows = std.fmt.parseInt(u64, v, 10) catch {
                    try stderr_file.writeAll("error: --max-join-rows requires a whole number (0 = no cap)\n");
                    std.process.exit(2);
                };
            } else if (flagValue(args, &i, "--audit")) |v| {
                if (v.len == 0) {
                    try stderr_file.writeAll("error: --audit requires a file path argument\n");
                    std.process.exit(2);
                }
                audit_path = v;
            } else if (flagValue(args, &i, "--spill-dir")) |v| {
                if (v.len == 0) {
                    try stderr_file.writeAll("error: --spill-dir requires a directory argument\n");
                    std.process.exit(2);
                }
                spill_dir = v;
            }
        }
    }
    if (spill_dir) |dir| {
        if (builtin.os.tag == .windows) {
            try stderr_file.writeAll("error: --spill-dir is not supported on Windows\n");
            std.process.exit(2);
        }
        var d = std.fs.cwd().openDir(dir, .{}) catch {
            try stderr_file.writeAll("error: --spill-dir is not a directory that can be opened\n");
            std.process.exit(2);
        };
        d.close();
        // Held to --root as -o is: a sort's rows are the file's data.
        engine.ensurePathAllowed(allocator, dir, roots_list.items) catch {
            try stderr_file.writeAll("error: --spill-dir is outside the allowed --root\n");
            std.process.exit(2);
        };
    }
    const roots = roots_list.items;
    const deny_columns = deny_list.items;

    // Check for early-exit flags first (before any filtering)
    if (args.len >= 2) {
        if (std.mem.eql(u8, args[1], "--version") or std.mem.eql(u8, args[1], "-v")) {
            try stderr_file.writeAll("csvql " ++ version ++ "\n");
            return;
        }
        if (std.mem.eql(u8, args[1], "--help") or std.mem.eql(u8, args[1], "-h")) {
            try stdout_file.writeAll(help_text);
            return;
        }
        if (argHas(args, "--mcp")) {
            // An agent is confined by default: without --root it gets the working
            // directory only. `--root /` opts back into the whole filesystem.
            // A client that starts us in the filesystem root (Claude Desktop does on
            // macOS) would make that default everything, so refuse instead.
            if (roots.len == 0 and cwdIsFilesystemRoot()) {
                try stderr_file.writeAll("error: csvql --mcp started in the filesystem root with no --root.\n" ++
                    "Add --root <folder> to choose what the agent can read, or run 'csvql install' from that folder.\n");
                std.process.exit(2);
            }
            try mcp.run(allocator, if (roots.len > 0) roots else &.{"."}, audit_path, deny_columns, max_join_rows orelse mcp.default_max_join_rows);
            return;
        }
        if (std.mem.eql(u8, args[1], "install")) {
            try install.run(allocator, argHas(args, "--print"), roots);
            return;
        }
        // --schema <file>, anywhere in the arguments, so `--root d --schema f`
        // works the same as `--schema f --root d`. It used to be recognised
        // only as the first argument and otherwise fell through to query mode.
        var si: usize = 1;
        while (si < args.len) : (si += 1) {
            const schema_path = flagValue(args, &si, "--schema") orelse
                flagValue(args, &si, "-schema") orelse
                flagValue(args, &si, "-s") orelse continue;
            if (schema_path.len == 0) {
                try stderr_file.writeAll("error: --schema requires a file path argument\n");
                std.process.exit(1);
            }
            engine.ensurePathAllowed(allocator, schema_path, roots) catch {
                try stderr_file.writeAll("error: path outside allowed --root\n");
                std.process.exit(1);
            };
            try runSchema(allocator, schema_path, stdout_file, stderr_file);
            return;
        }
    }

    // Strip --no-header / -d / --delimiter flags; collect remainder for query parsing.
    var opts = options_mod.Options{ .roots = roots, .audit_path = audit_path, .spill_dir = spill_dir, .deny_columns = deny_columns, .max_join_rows = max_join_rows orelse 0 };
    var output_path: ?[]const u8 = null;
    var clean_args = try std.ArrayList([]const u8).initCapacity(allocator, args.len);
    defer clean_args.deinit(allocator);
    try clean_args.append(allocator, args[0]); // keep program name at [0]

    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const arg = args[i];
        if (std.mem.eql(u8, arg, "--no-header")) {
            opts.no_header = true;
        } else if (std.mem.eql(u8, arg, "--json")) {
            opts.format = .json;
        } else if (std.mem.eql(u8, arg, "--jsonl")) {
            opts.format = .jsonl;
        } else if (std.mem.eql(u8, arg, "--table")) {
            opts.table_mode = .on;
        } else if (std.mem.eql(u8, arg, "--wrap")) {
            opts.wrap_cells = true;
        } else if (std.mem.eql(u8, arg, "--no-input-header")) {
            opts.no_input_header = true;
        } else if (std.mem.eql(u8, arg, "--no-table")) {
            opts.table_mode = .off;
        } else if (std.mem.eql(u8, arg, "--markdown")) {
            opts.table_mode = .markdown;
        } else if (std.mem.eql(u8, arg, "--strict")) {
            opts.strict = true;
        } else if (std.mem.eql(u8, arg, "--threads")) {
            i += 1;
            if (i >= args.len) {
                try stderr_file.writeAll("error: --threads requires a non-negative integer argument\n");
                std.process.exit(1);
            }
            opts.threads = std.fmt.parseInt(usize, args[i], 10) catch {
                try stderr_file.writeAll("error: --threads requires a non-negative integer argument\n");
                std.process.exit(1);
            };
        } else if (std.mem.eql(u8, arg, "-d") or std.mem.eql(u8, arg, "--delimiter")) {
            i += 1;
            if (i >= args.len) {
                try stderr_file.writeAll("error: --delimiter requires a character argument\n");
                std.process.exit(1);
            }
            opts.delimiter = parseDelimiter(args[i]);
        } else if (std.mem.eql(u8, arg, "--root") or std.mem.eql(u8, arg, "--audit") or std.mem.eql(u8, arg, "--spill-dir") or std.mem.eql(u8, arg, "--deny-columns") or std.mem.eql(u8, arg, "--max-join-rows")) {
            i += 1; // value already parsed into opts above; skip it here
        } else if (std.mem.startsWith(u8, arg, "--root=") or std.mem.startsWith(u8, arg, "--audit=") or std.mem.startsWith(u8, arg, "--spill-dir=") or std.mem.startsWith(u8, arg, "--deny-columns=") or std.mem.startsWith(u8, arg, "--max-join-rows=")) {
            // parsed above
        } else if (std.mem.eql(u8, arg, "-o") or std.mem.eql(u8, arg, "--output")) {
            i += 1;
            if (i >= args.len) {
                try stderr_file.writeAll("error: --output requires a file path argument\n");
                std.process.exit(1);
            }
            output_path = args[i];
        } else {
            try clean_args.append(allocator, arg);
        }
    }

    if (opts.no_input_header and deny_columns.len > 0) {
        try stderr_file.writeAll("error: --deny-columns needs the header row; it cannot be combined with --no-input-header\n");
        std.process.exit(2);
    }

    // Detect query mode: simple vs SQL
    if (clean_args.items.len > 1 and parser.isWriteStatement(clean_args.items[1])) {
        try stderr_file.writeAll("error: csvql is read-only; it runs SELECT queries and never writes files\n");
        std.process.exit(2);
    }
    var query = if (clean_args.items.len > 1 and !isSQL(clean_args.items[1])) blk: {
        // Simple mode: csvql file.csv [columns] [where] [limit] [orderby]
        break :blk simple_parser.parseSimple(allocator, clean_args.items[1..]) catch |err| {
            std.debug.print("error: {}\n", .{err});
            std.debug.print("\nRun 'csvql --help' for usage information.\n", .{});
            auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
            std.process.exit(2); // the query is wrong, not csvql
        };
    } else blk: {
        // SQL mode: csvql "SELECT ..."
        const query_text = try getQueryFromArgs(allocator, clean_args.items);
        defer allocator.free(query_text);

        break :blk parser.parse(allocator, query_text) catch |err| {
            printQueryError(err);
            std.debug.print("\nRun 'csvql --help' for usage information.\n", .{});
            auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
            std.process.exit(2); // the query is wrong, not csvql
        };
    };
    defer query.deinit();

    // Resolve any `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` (#124)
    // against `query` itself — the one addressable, canonical copy — before
    // any of execute()'s several call sites below run. Must happen here,
    // not inside execute(), since execute() only ever sees a by-value copy;
    // see engine.zig's resolveInSubqueries for why that distinction matters.
    engine.resolveQuery(allocator, &query, opts) catch |err| {
        printQueryError(err);
        auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
        std.process.exit(exitCodeForError(err));
    };

    if (opts.table_mode == .markdown) {
        if (opts.format != .csv) {
            try stderr_file.writeAll("error: --markdown cannot be combined with --json or --jsonl\n");
            std.process.exit(1);
        }
        if (opts.no_header) {
            try stderr_file.writeAll("error: --markdown cannot be combined with --no-header (a Markdown table needs a header row)\n");
            std.process.exit(1);
        }
    }

    if (output_path) |p| {
        if (outputPathProblem(allocator, p, query, roots)) |msg| {
            try stderr_file.writeAll(msg);
            auditCli(allocator, audit_path, clean_args.items[1..], "OutputPathRefused");
            std.process.exit(2);
        }
    }

    // Determine whether to render as a table
    const use_table = opts.format == .csv and !opts.no_header and switch (opts.table_mode) {
        .on, .markdown => true,
        .off => false,
        .auto => isTty(stdFile(.out)),
    };

    if (opts.table_mode == .markdown) {
        const md_out = if (output_path) |p| std.fs.cwd().createFile(p, .{ .truncate = true }) catch {
            try stderr_file.writeAll("error: cannot open --output file for writing\n");
            std.process.exit(1);
        } else stdout_file;
        defer if (output_path != null) md_out.close();
        renderTableOutput(allocator, query, md_out, opts) catch |err| {
            printQueryError(err);
            auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
            std.process.exit(exitCodeForError(err));
        };
    } else if (output_path) |p| {
        // Write results straight to a file (no table rendering).
        const out = std.fs.cwd().createFile(p, .{ .truncate = true }) catch {
            try stderr_file.writeAll("error: cannot open --output file for writing\n");
            std.process.exit(1);
        };
        defer out.close();
        engine.execute(allocator, query, out, opts) catch |err| {
            printQueryError(err);
            auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
            std.process.exit(exitCodeForError(err));
        };
    } else if (use_table) {
        renderTableOutput(allocator, query, stdout_file, opts) catch |err| {
            printQueryError(err);
            auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
            std.process.exit(exitCodeForError(err));
        };
    } else {
        engine.execute(allocator, query, stdout_file, opts) catch |err| {
            printQueryError(err);
            auditCli(allocator, audit_path, clean_args.items[1..], @errorName(err));
            std.process.exit(exitCodeForError(err));
        };
    }

    // Audit the query after it ran (best-effort). Descriptor = the query text/args.
    auditCli(allocator, audit_path, clean_args.items[1..], null);
}

/// Print a query error as a sentence plus the error name, with a hint when
/// the column names would fix it (#302). Exit codes are unchanged.
fn printQueryError(err: anyerror) void {
    if (engine.describeError(err)) |msg| {
        std.debug.print("error: {s} ({s})\n", .{ msg, @errorName(err) });
    } else {
        std.debug.print("execution error: {}\n", .{err});
    }
    if (engine.wantsColumnHint(err)) std.debug.print("hint: csvql --schema <file> lists the columns\n", .{});
    if (engine.errorLine(err)) |line| std.debug.print("first at line {d}\n", .{line});
}

/// Append one audit record for this CLI run. `err_name` is set when the query
/// was refused or failed, so blocked attempts leave a trace too (#308).
fn auditCli(allocator: std.mem.Allocator, audit_path: ?[]const u8, args: []const []const u8, err_name: ?[]const u8) void {
    const ap = audit_path orelse return;
    const desc = std.mem.join(allocator, " ", args) catch return;
    defer allocator.free(desc);
    audit.record(allocator, ap, desc, null, null, err_name);
}

/// Run the engine into a memory-backed scratch file, read back, parse CSV,
/// render via zigtable.
fn renderTableOutput(allocator: Allocator, query: parser.Query, out_file: std.fs.File, opts: options_mod.Options) !void {
    const tmp_file = try memfile.createMemoryBackedFile(allocator, "table");
    defer tmp_file.close();
    try engine.execute(allocator, query, tmp_file, opts);
    try tmp_file.seekTo(0);
    const csv_data = try tmp_file.readToEndAlloc(allocator, 4 * 1024 * 1024 * 1024);
    defer allocator.free(csv_data);

    var table_buf: std.ArrayList(u8) = .{};
    defer table_buf.deinit(allocator);
    try renderCsvTable(allocator, csv_data, opts, &table_buf);
    scrubControlBytes(table_buf.items);
    try out_file.writeAll(table_buf.items);
}

/// Replace terminal control bytes in rendered table text with '?', in place.
/// A cell holding ESC sequences could otherwise retitle or clear the terminal
/// of whoever reads the result. Newline and tab stay; so does all other UTF-8,
/// except the C1 controls (U+0080..U+009F), which some terminals also obey.
fn scrubControlBytes(text: []u8) void {
    for (text, 0..) |c, i| {
        if ((c < 0x20 and c != '\n' and c != '\t') or c == 0x7f) {
            text[i] = '?';
        } else if (c == 0xC2 and i + 1 < text.len and text[i + 1] >= 0x80 and text[i + 1] <= 0x9F) {
            text[i] = '?';
            text[i + 1] = '?';
        }
    }
}

/// Why `-o path` must be refused, or null. Two rules: the target stays inside
/// --root when one is set, and it is never a file the query reads, because
/// creating it truncates the input before the first row is read.
fn outputPathProblem(allocator: Allocator, path: []const u8, query: parser.Query, roots: []const []const u8) ?[]const u8 {
    const real_out: ?[]u8 = std.fs.realpathAlloc(allocator, path) catch null;
    defer if (real_out) |r| allocator.free(r);
    if (roots.len > 0) {
        // A new file has no realpath yet, so its directory is what gets checked.
        const dir = std.fs.path.dirname(path) orelse ".";
        engine.ensurePathAllowed(allocator, dir, roots) catch return "error: --output path is outside the allowed --root\n";
        if (real_out != null) engine.ensurePathAllowed(allocator, path, roots) catch return "error: --output path is outside the allowed --root\n";
    }
    const out = real_out orelse return null; // does not exist yet: cannot be an input
    const clash = "error: --output would overwrite a file the query reads\n";
    if (sameFile(allocator, out, query.file_path)) return clash;
    for (query.joins) |j| if (sameFile(allocator, out, j.right_file)) return clash;
    // Subquery files: every quoted literal in the SQL that names a real file.
    var it = std.mem.splitScalar(u8, query.sql, '\'');
    _ = it.next();
    while (it.next()) |lit| {
        if (sameFile(allocator, out, lit)) return clash;
        _ = it.next();
    }
    return null;
}

fn sameFile(allocator: Allocator, real: []const u8, candidate: []const u8) bool {
    const r = std.fs.realpathAlloc(allocator, candidate) catch return false;
    defer allocator.free(r);
    return std.mem.eql(u8, r, real);
}

/// Render CSV text as a table into `table_buf`. Markdown mode ignores the
/// terminal width so a pasted table is never truncated, and escapes cells.
fn renderCsvTable(allocator: Allocator, csv_data: []const u8, opts: options_mod.Options, table_buf: *std.ArrayList(u8)) !void {
    const markdown = opts.table_mode == .markdown;

    // Use a quote-aware record iterator so multiline quoted fields are not split prematurely.
    var records = CsvRecordIterator.init(csv_data);

    // Track sanitized allocations; they must outlive table.render().
    var owned: std.ArrayList([]u8) = .{};
    defer {
        for (owned.items) |s| allocator.free(s);
        owned.deinit(allocator);
    }

    // Parse header
    const header_record = records.next() orelse return;
    var col_list: std.ArrayList(zigtable.Column) = .{};
    defer col_list.deinit(allocator);
    var hdr_it = CsvRowIterator.init(header_record, opts.delimiter);
    while (hdr_it.next()) |col_name| {
        if (markdown) {
            if (try markdownCell(allocator, col_name, hdr_it.last_quoted)) |escaped| {
                try owned.append(allocator, escaped);
                try col_list.append(allocator, .{ .name = escaped });
                continue;
            }
        }
        try col_list.append(allocator, .{ .name = col_name });
    }
    if (col_list.items.len == 0) return;

    var table = zigtable.Table.init(allocator, col_list.items);
    defer table.deinit();
    if (markdown) {
        table.border_style = .markdown;
    } else {
        table.terminal_width = getTerminalWidth();
        table.wrap_cells = opts.wrap_cells;
    }

    // Add data rows; sanitize embedded newlines so the table renders correctly.
    var row_fields: std.ArrayList([]const u8) = .{};
    defer row_fields.deinit(allocator);
    while (records.next()) |raw_record| {
        row_fields.clearRetainingCapacity();
        var row_it = CsvRowIterator.init(raw_record, opts.delimiter);
        while (row_it.next()) |field| {
            const cell = if (markdown)
                try markdownCell(allocator, field, row_it.last_quoted)
            else
                try sanitizeField(allocator, field);
            if (cell) |sanitized| {
                try owned.append(allocator, sanitized);
                try row_fields.append(allocator, sanitized);
            } else {
                try row_fields.append(allocator, field);
            }
        }
        try table.addRow(row_fields.items);
    }

    const BufWriter = struct {
        buf: *std.ArrayList(u8),
        alloc: Allocator,
        const WriteError = error{OutOfMemory};
        pub fn write(self: @This(), data: []const u8) WriteError!usize {
            try self.buf.appendSlice(self.alloc, data);
            return data.len;
        }
    };
    try table.render(BufWriter{ .buf = table_buf, .alloc = allocator });
}

/// Make a CSV field safe for a Markdown table cell: undo CSV quote doubling,
/// escape `|`, turn line breaks into `<br>`. Returns null when the field
/// needs no change.
fn markdownCell(allocator: Allocator, field: []const u8, was_quoted: bool) !?[]u8 {
    var needs = false;
    for (field) |c| {
        if (c == '|' or c == '\n' or c == '\r' or (was_quoted and c == '"')) {
            needs = true;
            break;
        }
    }
    if (!needs) return null;
    var buf = std.ArrayList(u8){};
    errdefer buf.deinit(allocator);
    var i: usize = 0;
    while (i < field.len) : (i += 1) {
        switch (field[i]) {
            '|' => try buf.appendSlice(allocator, "\\|"),
            '\n' => try buf.appendSlice(allocator, "<br>"),
            '\r' => {},
            '"' => {
                try buf.append(allocator, '"');
                if (was_quoted and i + 1 < field.len and field[i + 1] == '"') i += 1;
            },
            else => |c| try buf.append(allocator, c),
        }
    }
    return try buf.toOwnedSlice(allocator);
}

/// Cross-platform wrappers for standard file handles.
fn stdFile(comptime which: enum { in, out, err }) std.fs.File {
    if (builtin.os.tag == .windows) {
        const id = switch (which) {
            .in => std.os.windows.STD_INPUT_HANDLE,
            .out => std.os.windows.STD_OUTPUT_HANDLE,
            .err => std.os.windows.STD_ERROR_HANDLE,
        };
        return .{ .handle = std.os.windows.GetStdHandle(id) catch @ptrFromInt(0xFFFFFFFF) };
    }
    return .{ .handle = switch (which) {
        .in => std.posix.STDIN_FILENO,
        .out => std.posix.STDOUT_FILENO,
        .err => std.posix.STDERR_FILENO,
    } };
}

fn isTty(file: std.fs.File) bool {
    if (builtin.os.tag == .windows) {
        var mode: std.os.windows.DWORD = 0;
        return std.os.windows.kernel32.GetConsoleMode(file.handle, &mode) != 0;
    }
    return std.posix.isatty(file.handle);
}

/// Return the current terminal width in columns.
/// Checks $COLUMNS env var first, then TIOCGWINSZ via libc ioctl, then falls back to 80.
fn getTerminalWidth() usize {
    if (std.process.getEnvVarOwned(std.heap.page_allocator, "COLUMNS") catch null) |s| {
        defer std.heap.page_allocator.free(s);
        if (std.fmt.parseInt(usize, std.mem.trim(u8, s, " \t"), 10) catch null) |n| {
            if (n >= 20) return n;
        }
    }
    if (builtin.os.tag == .windows) return 80;
    // TIOCGWINSZ via libc (works on macOS and Linux; we always link libc).
    const WinSize = extern struct { ws_row: u16, ws_col: u16, ws_xpixel: u16, ws_ypixel: u16 };
    const tiocgwinsz: c_uint = switch (builtin.os.tag) {
        .macos, .ios, .tvos, .watchos => 0x40087468,
        else => 0x5413, // Linux / FreeBSD
    };
    var ws = std.mem.zeroes(WinSize);
    _ = std.c.ioctl(std.posix.STDOUT_FILENO, tiocgwinsz, @intFromPtr(&ws));
    if (ws.ws_col >= 20) return @as(usize, ws.ws_col);
    return 80;
}

/// Analyse a CSV file and print a schema table: column index, name, inferred type,
/// non-empty count, and empty count.  Also prints a summary header line.
/// True if `tok` appears anywhere in args[1..].
/// Flags that consume the next argument as their value.
const value_flags = [_][]const u8{ "--threads", "-d", "--delimiter", "--root", "--audit", "--spill-dir", "--deny-columns", "--max-join-rows", "-o", "--output", "--schema", "-schema", "-s" };
/// Flags that stand alone.
const bare_flags = [_][]const u8{ "--no-header", "--json", "--jsonl", "--table", "--wrap", "--no-input-header", "--no-table", "--markdown", "--strict", "--mcp", "--version", "-v", "--help", "-h", "--print" };

fn inList(list: []const []const u8, a: []const u8) bool {
    for (list) |f| if (std.mem.eql(u8, f, a)) return true;
    return false;
}

/// First argument that looks like a long flag csvql does not know, or null.
/// Unknown flags used to fall through as query text, so a typo like `--rot`
/// silently ran with no sandbox at all (#265). Anything containing whitespace
/// is query text (a query may start with a `--` SQL comment), not a flag.
fn unknownFlag(args: anytype) ?[]const u8 {
    var i: usize = 0;
    while (i < args.len) : (i += 1) {
        const a: []const u8 = args[i];
        if (inList(&value_flags, a)) {
            i += 1;
        } else if (inList(&bare_flags, a) or
            std.mem.startsWith(u8, a, "--root=") or std.mem.startsWith(u8, a, "--audit=") or std.mem.startsWith(u8, a, "--spill-dir=") or
            std.mem.startsWith(u8, a, "--deny-columns=") or std.mem.startsWith(u8, a, "--max-join-rows=") or std.mem.startsWith(u8, a, "--schema="))
        {
            continue;
        } else if (std.mem.startsWith(u8, a, "--") and std.mem.indexOfAny(u8, a, " \t\r\n") == null) {
            return a;
        }
    }
    return null;
}

/// Value of `name` given as either `name <value>` (advancing `i.*`) or
/// `name=<value>`. A missing value comes back as "" so the caller can reject it.
fn flagValue(args: anytype, i: *usize, name: []const u8) ?[]const u8 {
    const a: []const u8 = args[i.*];
    if (std.mem.eql(u8, a, name)) {
        i.* += 1;
        return if (i.* < args.len) args[i.*] else "";
    }
    if (a.len > name.len and std.mem.startsWith(u8, a, name) and a[name.len] == '=') return a[name.len + 1 ..];
    return null;
}

fn argHas(args: []const [:0]u8, tok: []const u8) bool {
    for (args[1..]) |a| if (std.mem.eql(u8, a, tok)) return true;
    return false;
}

fn runSchema(allocator: Allocator, raw_path: []const u8, stdout_file: std.fs.File, stderr_file: std.fs.File) !void {
    // Strip surrounding quotes that users sometimes include in shell invocations.
    const file_path = blk: {
        var p = raw_path;
        if (p.len >= 2 and ((p[0] == '\'' and p[p.len - 1] == '\'') or (p[0] == '"' and p[p.len - 1] == '"'))) {
            p = p[1 .. p.len - 1];
        }
        break :blk p;
    };

    // Stat the file for size.
    const stat = std.fs.cwd().statFile(file_path) catch |err| {
        const msg = try std.fmt.allocPrint(allocator, "error: cannot open '{s}': {}\n", .{ file_path, err });
        defer allocator.free(msg);
        try stderr_file.writeAll(msg);
        std.process.exit(1);
    };
    const file_size = stat.size;

    // Read the whole file (.xlsx: its first sheet as CSV).
    const csv_data = if (xlsx.isXlsx(file_path)) try xlsx.fileToCsv(allocator, file_path) else blk: {
        const file = try std.fs.cwd().openFile(file_path, .{});
        defer file.close();
        break :blk try file.readToEndAlloc(allocator, 4 * 1024 * 1024 * 1024);
    };
    defer allocator.free(csv_data);

    var records = CsvRecordIterator.init(csv_data);

    // --- Parse header ---
    const header_record = records.next() orelse {
        try stderr_file.writeAll("error: file is empty\n");
        std.process.exit(1);
    };
    var col_names = std.ArrayList([]const u8){};
    defer col_names.deinit(allocator);
    var hdr_it = CsvRowIterator.init(header_record, ',');
    while (hdr_it.next()) |name| try col_names.append(allocator, name);

    const n_cols = col_names.items.len;
    if (n_cols == 0) {
        try stderr_file.writeAll("error: no columns found\n");
        std.process.exit(1);
    }

    // Per-column accumulators.
    const ColStats = struct {
        non_empty: u64 = 0,
        empty: u64 = 0,
        all_int: bool = true,
        all_float: bool = true,
    };
    var stats = try allocator.alloc(ColStats, n_cols);
    defer allocator.free(stats);
    for (stats) |*s| s.* = .{};

    var total_rows: u64 = 0;

    while (records.next()) |raw_record| {
        total_rows += 1;
        var ci: usize = 0;
        var row_it = CsvRowIterator.init(raw_record, ',');
        while (row_it.next()) |field| : (ci += 1) {
            if (ci >= n_cols) break;
            const trimmed = std.mem.trim(u8, field, " \t\r");
            if (trimmed.len == 0) {
                stats[ci].empty += 1;
            } else {
                stats[ci].non_empty += 1;
                if (stats[ci].all_int) {
                    _ = std.fmt.parseInt(i64, trimmed, 10) catch {
                        stats[ci].all_int = false;
                    };
                }
                if (stats[ci].all_float) {
                    _ = std.fmt.parseFloat(f64, trimmed) catch {
                        stats[ci].all_float = false;
                    };
                }
            }
        }
        // Fill missing columns as empty.
        while (ci < n_cols) : (ci += 1) {
            stats[ci].empty += 1;
        }
    }

    // --- Format file size ---
    var size_buf: [32]u8 = undefined;
    const size_str: []const u8 = blk: {
        if (file_size >= 1024 * 1024 * 1024) {
            break :blk try std.fmt.bufPrint(&size_buf, "{d:.1} GB", .{@as(f64, @floatFromInt(file_size)) / (1024 * 1024 * 1024)});
        } else if (file_size >= 1024 * 1024) {
            break :blk try std.fmt.bufPrint(&size_buf, "{d:.1} MB", .{@as(f64, @floatFromInt(file_size)) / (1024 * 1024)});
        } else if (file_size >= 1024) {
            break :blk try std.fmt.bufPrint(&size_buf, "{d:.1} KB", .{@as(f64, @floatFromInt(file_size)) / 1024});
        } else {
            break :blk try std.fmt.bufPrint(&size_buf, "{d} B", .{file_size});
        }
    };

    // --- Summary header lines ---
    const summary = try std.fmt.allocPrint(allocator, "File: {s}\nRows: {d}  |  Columns: {d}  |  Size: {s}\n", .{
        file_path, total_rows, n_cols, size_str,
    });
    defer allocator.free(summary);
    try stdout_file.writeAll(summary);

    // --- Build schema table ---
    const schema_cols = [_]zigtable.Column{
        .{ .name = "#" },
        .{ .name = "Column" },
        .{ .name = "Type" },
        .{ .name = "Non-Empty" },
        .{ .name = "Empty" },
    };
    var table = zigtable.Table.init(allocator, &schema_cols);
    defer table.deinit();

    // Reusable buffers for row fields (all owned, freed after render).
    var owned_bufs = std.ArrayList([]u8){};
    defer {
        for (owned_bufs.items) |b| allocator.free(b);
        owned_bufs.deinit(allocator);
    }

    for (col_names.items, 0..) |col_name, i| {
        const s = &stats[i];
        const type_str: []const u8 = if (s.non_empty == 0)
            "TEXT"
        else if (s.all_int)
            "INTEGER"
        else if (s.all_float)
            "FLOAT"
        else
            "TEXT";

        const idx_s = try std.fmt.allocPrint(allocator, "{d}", .{i + 1});
        try owned_bufs.append(allocator, idx_s);
        const ne_s = try std.fmt.allocPrint(allocator, "{d}", .{s.non_empty});
        try owned_bufs.append(allocator, ne_s);
        const em_s = try std.fmt.allocPrint(allocator, "{d}", .{s.empty});
        try owned_bufs.append(allocator, em_s);

        try table.addRow(&.{ idx_s, col_name, type_str, ne_s, em_s });
    }

    // Render.
    const BufWriter = struct {
        buf: *std.ArrayList(u8),
        alloc: Allocator,
        const WriteError = error{OutOfMemory};
        pub fn write(self: @This(), data: []const u8) WriteError!usize {
            try self.buf.appendSlice(self.alloc, data);
            return data.len;
        }
    };
    var out_buf = std.ArrayList(u8){};
    defer out_buf.deinit(allocator);
    try table.render(BufWriter{ .buf = &out_buf, .alloc = allocator });
    try stdout_file.writeAll(out_buf.items);
}

/// Replace embedded '\n'/'\r' in a field value with the literal two-character string "\n".
/// Returns an owned slice only when replacement is needed; null means use the original.
fn sanitizeField(allocator: Allocator, field: []const u8) !?[]u8 {
    var needs = false;
    for (field) |c| {
        if (c == '\n' or c == '\r') {
            needs = true;
            break;
        }
    }
    if (!needs) return null;
    var buf = std.ArrayList(u8){};
    errdefer buf.deinit(allocator);
    for (field) |c| {
        switch (c) {
            '\n' => try buf.appendSlice(allocator, "\\n"),
            '\r' => {}, // drop bare \r
            else => try buf.append(allocator, c),
        }
    }
    return try buf.toOwnedSlice(allocator);
}

/// Quote-aware CSV record iterator over an in-memory buffer.
/// Treats '\n' inside a quoted field as part of the record, not a boundary.
/// Empty lines (blank records) are skipped automatically.
const CsvRecordIterator = struct {
    data: []const u8,
    pos: usize,

    fn init(data: []const u8) CsvRecordIterator {
        return .{ .data = data, .pos = 0 };
    }

    fn next(self: *CsvRecordIterator) ?[]const u8 {
        while (self.pos < self.data.len) {
            const start = self.pos;
            var in_quote = false;
            while (self.pos < self.data.len) {
                const c = self.data[self.pos];
                if (c == '"') {
                    if (in_quote) {
                        // "" escaped quote — stay inside
                        if (self.pos + 1 < self.data.len and self.data[self.pos + 1] == '"') {
                            self.pos += 2;
                            continue;
                        }
                        in_quote = false;
                    } else {
                        in_quote = true;
                    }
                    self.pos += 1;
                } else if (c == '\n' and !in_quote) {
                    var end = self.pos;
                    if (end > start and self.data[end - 1] == '\r') end -= 1;
                    self.pos += 1;
                    const record = self.data[start..end];
                    if (record.len > 0) return record;
                    break; // empty line — restart outer loop
                } else {
                    self.pos += 1;
                }
            }
            // End of data without trailing newline
            if (self.pos > start) {
                const record = self.data[start..self.pos];
                self.pos = self.data.len;
                return record;
            }
        }
        return null;
    }
};

/// Minimal CSV field iterator: handles quoted and unquoted fields.
/// Returns slices into the original line (quotes stripped, no unescape).
const CsvRowIterator = struct {
    line: []const u8,
    pos: usize,
    delimiter: u8,
    done: bool = false,
    /// True when the field most recently returned by next() was quoted.
    last_quoted: bool = false,

    fn init(line: []const u8, delimiter: u8) CsvRowIterator {
        return .{ .line = line, .pos = 0, .delimiter = delimiter };
    }

    fn next(self: *CsvRowIterator) ?[]const u8 {
        self.last_quoted = false;
        if (self.done) return null;
        if (self.pos > self.line.len) return null;
        // Trailing empty field after a delimiter at end
        if (self.pos == self.line.len) {
            self.done = true;
            return "";
        }
        if (self.line[self.pos] == '"') {
            // Quoted field
            self.last_quoted = true;
            self.pos += 1;
            const start = self.pos;
            while (self.pos < self.line.len) {
                if (self.line[self.pos] == '"') {
                    if (self.pos + 1 < self.line.len and self.line[self.pos + 1] == '"') {
                        self.pos += 2; // skip escaped quote
                    } else {
                        const field = self.line[start..self.pos];
                        self.pos += 1; // skip closing quote
                        if (self.pos < self.line.len and self.line[self.pos] == self.delimiter) {
                            self.pos += 1;
                        } else {
                            self.done = true;
                        }
                        return field;
                    }
                } else {
                    self.pos += 1;
                }
            }
            self.done = true;
            return self.line[start..self.pos];
        } else {
            // Unquoted field
            const start = self.pos;
            while (self.pos < self.line.len and self.line[self.pos] != self.delimiter) {
                self.pos += 1;
            }
            const field = self.line[start..self.pos];
            if (self.pos < self.line.len) {
                self.pos += 1; // skip delimiter
            } else {
                self.done = true;
            }
            return field;
        }
    }
};

/// Detect if argument is SQL query (starts with SELECT)
fn isSQL(arg: []const u8) bool {
    return std.ascii.startsWithIgnoreCase(sql_text.fromFirstWord(arg), "SELECT");
}

fn cwdIsFilesystemRoot() bool {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const cwd = std.fs.cwd().realpath(".", &buf) catch return false;
    return std.fs.path.dirname(cwd) == null;
}

/// Join clean_args[1..] into a single query string, or read from stdin.
fn getQueryFromArgs(allocator: Allocator, clean_args: []const []const u8) ![]u8 {
    if (clean_args.len > 1) {
        return try std.mem.join(allocator, " ", clean_args[1..]);
    }

    // Read query from stdin
    const stdin = stdFile(.in);

    // If stdin is a TTY (no pipe), nothing will ever come — show help instead.
    if (isTty(stdin)) {
        try stdFile(.out).writeAll(help_text);
        std.process.exit(0);
    }

    const query = try stdin.readToEndAlloc(allocator, 1024 * 1024);
    const trimmed = std.mem.trim(u8, query, &std.ascii.whitespace);

    if (trimmed.len == 0) {
        try stdFile(.err).writeAll("error: no query provided\n\nRun 'csvql --help' for usage information.\n");
        std.process.exit(1);
    }

    const result = try allocator.dupe(u8, trimmed);
    allocator.free(query);
    return result;
}

/// Parse a delimiter argument, supporting \t, \n, \r escapes.
fn parseDelimiter(arg: []const u8) u8 {
    if (arg.len == 1) return arg[0];
    // Handle 2-char escape sequences passed as literal strings (e.g. shell: -d '\t')
    if (arg.len == 2 and arg[0] == '\\') {
        return switch (arg[1]) {
            't' => '\t',
            'n' => '\n',
            'r' => '\r',
            '|' => '|',
            ';' => ';',
            else => arg[1],
        };
    }
    // Fallback: use first byte
    return arg[0];
}

test "the version string agrees with src/mcp.zig" {
    // Four files carry the version: this one, src/mcp.zig, nodejs/package.json
    // and python/pyproject.toml. release.yml rewrites the latter two from the
    // git tag but neither Zig source, so these two are the drift-prone pair and
    // the only ones @embedFile can reach from inside the package. src/mcp.zig
    // reported 1.0.1 to every MCP client for forty-seven releases because
    // nothing reads that field and so nothing noticed. All four are checked by
    // scripts/check_versions.sh in CI.
    const mcp_src = @embedFile("mcp.zig");
    const needle = "\\\"version\\\":\\\"";
    const at = std.mem.indexOf(u8, mcp_src, needle) orelse return error.VersionNotFoundInMcp;
    const rest = mcp_src[at + needle.len ..];
    const end = std.mem.indexOf(u8, rest, "\\") orelse return error.VersionNotFoundInMcp;
    try std.testing.expectEqualStrings(version, rest[0..end]);
}

test "exitCodeForError classifies bad-query, strict-mode, and uncategorized errors distinctly" {
    // Bad query / unresolved reference — the user's SQL is wrong.
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.ColumnNotFound));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.OrderByColumnNotFound));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.SubqueriesNotSupported));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.SubqueryMustSelectOneColumn));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.InvalidSubquery));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.UnsupportedSetOperation));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.InvalidQuery));
    try std.testing.expectEqual(@as(u8, 2), exitCodeForError(error.ArithmeticExpressionsNotSupported));

    // --strict / data-quality signal — the data defeated csvql, not a query bug.
    try std.testing.expectEqual(@as(u8, 3), exitCodeForError(error.StrictModeNonNumericValue));

    // Anything else falls back to the uncategorized bucket.
    try std.testing.expectEqual(@as(u8, 1), exitCodeForError(error.FileNotFound));
    try std.testing.expectEqual(@as(u8, 1), exitCodeForError(error.OutOfMemory));
}

fn renderMarkdownForTest(allocator: Allocator, csv_data: []const u8) ![]u8 {
    var buf: std.ArrayList(u8) = .{};
    errdefer buf.deinit(allocator);
    try renderCsvTable(allocator, csv_data, .{ .table_mode = .markdown }, &buf);
    return buf.toOwnedSlice(allocator);
}

test "scrubControlBytes: ESC, BEL, DEL and C1 controls become '?', text stays" {
    var buf = "a\x1b]0;T\x07b\x7f\xc2\x9bc\tr\n\xc3\xa9\xe2\x94\x82".*;
    scrubControlBytes(&buf);
    try std.testing.expectEqualStrings("a?]0;T?b???c\tr\n\xc3\xa9\xe2\x94\x82", &buf);
}

test "table output carries no escape sequence from a cell" {
    const allocator = std.testing.allocator;
    var buf: std.ArrayList(u8) = .{};
    defer buf.deinit(allocator);
    try renderCsvTable(allocator, "note\n\x1b[2Jx\n", .{ .table_mode = .markdown }, &buf);
    scrubControlBytes(buf.items);
    try std.testing.expect(std.mem.indexOfScalar(u8, buf.items, 0x1b) == null);
    try std.testing.expect(std.mem.indexOf(u8, buf.items, "?[2Jx") != null);
}

test "markdown: header, separator and rows" {
    const allocator = std.testing.allocator;
    const out = try renderMarkdownForTest(allocator, "name,age\nAlice,35\nBob,4\n");
    defer allocator.free(out);
    try std.testing.expectEqualStrings(
        "| name  | age |\n" ++
            "| :---- | :-- |\n" ++
            "| Alice | 35  |\n" ++
            "| Bob   | 4   |\n",
        out,
    );
}

test "markdown: empty result keeps header and separator" {
    const allocator = std.testing.allocator;
    const out = try renderMarkdownForTest(allocator, "name,age\n");
    defer allocator.free(out);
    try std.testing.expectEqualStrings("| name | age |\n| :--- | :-- |\n", out);
}

test "markdown: pipes, newlines, quotes and empty cells are escaped" {
    const allocator = std.testing.allocator;
    const csv_data = "a|b,note\n\"x|y\",\"line1\nline2\"\n,\"say \"\"hi\"\"\"\n";
    const out = try renderMarkdownForTest(allocator, csv_data);
    defer allocator.free(out);
    try std.testing.expectEqualStrings(
        "| a\\|b | note           |\n" ++
            "| :--- | :------------- |\n" ++
            "| x\\|y | line1<br>line2 |\n" ++
            "|      | say \"hi\"       |\n",
        out,
    );
}

test "markdown: output is not truncated to the terminal width" {
    const allocator = std.testing.allocator;
    const wide = "w" ** 300;
    const out = try renderMarkdownForTest(allocator, "c\n" ++ wide ++ "\n");
    defer allocator.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, wide) != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "…") == null);
}

test "markdown: engine output renders end to end" {
    const allocator = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const f = try tmp.dir.createFile("input.csv", .{});
        defer f.close();
        try f.writeAll("name,tag\nAlice,a|b\nBob,\n");
    }
    var in_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const in_path = try tmp.dir.realpath("input.csv", &in_path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT name, tag FROM '{s}' ORDER BY name", .{in_path});
    defer allocator.free(sql);

    var query = try parser.parse(allocator, sql);
    defer query.deinit();

    const out_file = try tmp.dir.createFile("out.csv", .{ .read = true });
    defer out_file.close();
    try engine.execute(allocator, query, out_file, .{});
    try out_file.seekTo(0);
    const csv_data = try out_file.readToEndAlloc(allocator, 64 * 1024);
    defer allocator.free(csv_data);

    const out = try renderMarkdownForTest(allocator, csv_data);
    defer allocator.free(out);
    try std.testing.expectEqualStrings(
        "| name  | tag  |\n" ++
            "| :---- | :--- |\n" ++
            "| Alice | a\\|b |\n" ++
            "| Bob   |      |\n",
        out,
    );
}

test "unknownFlag: rejects unknown long flags, accepts known ones and their values (#265)" {
    try std.testing.expectEqual(@as(?[]const u8, null), unknownFlag(&[_][]const u8{ "SELECT * FROM 'a.csv'", "--root", "/x", "--json" }));
    try std.testing.expectEqual(@as(?[]const u8, null), unknownFlag(&[_][]const u8{ "--root=/x,/y", "--audit=a.jsonl", "--mcp" }));
    try std.testing.expectEqual(@as(?[]const u8, null), unknownFlag(&[_][]const u8{ "-o", "--weird-but-a-value", "q" }));
    try std.testing.expectEqual(@as(?[]const u8, null), unknownFlag(&[_][]const u8{"-- comment\nSELECT 1 FROM 'a.csv'"}));
    try std.testing.expectEqualStrings("--rot", unknownFlag(&[_][]const u8{ "--mcp", "--rot", "/x" }).?);
    try std.testing.expectEqualStrings("--bogus", unknownFlag(&[_][]const u8{ "SELECT 1 FROM 'a.csv'", "--bogus" }).?);
    try std.testing.expectEqualStrings("--rootx=/x", unknownFlag(&[_][]const u8{"--rootx=/x"}).?);
}

test "flagValue: space and equals forms, missing value is empty" {
    var i: usize = 0;
    const a = [_][]const u8{ "--root", "/x" };
    try std.testing.expectEqualStrings("/x", flagValue(&a, &i, "--root").?);
    try std.testing.expectEqual(@as(usize, 1), i);
    i = 0;
    try std.testing.expectEqualStrings("/a,/b", flagValue(&[_][]const u8{"--root=/a,/b"}, &i, "--root").?);
    i = 0;
    try std.testing.expectEqualStrings("", flagValue(&[_][]const u8{"--root"}, &i, "--root").?);
    i = 0;
    try std.testing.expectEqualStrings("", flagValue(&[_][]const u8{"--root="}, &i, "--root").?);
    i = 0;
    try std.testing.expectEqual(@as(?[]const u8, null), flagValue(&[_][]const u8{"--rootx"}, &i, "--root"));
}
