//! MCP (Model Context Protocol) server for csvql.
//! Implements the stdio transport: newline-delimited JSON-RPC 2.0.
//!
//! Exposed tools:
//!   csv_query(sql)           — execute any SQL, return JSON results
//!   csv_schema(file)         — column names + sample rows
//!   csv_list(directory?)     — list CSV files in a directory and its subfolders
//!
//! Usage:  csvql --mcp
//! Config (Claude Desktop example):
//!   ~/.config/claude/claude_desktop_config.json
//!   { "mcpServers": { "csvql": { "command": "/path/to/csvql", "args": ["--mcp"] } } }

const std = @import("std");
const builtin = @import("builtin");
const parser = @import("parser.zig");
const engine = @import("engine.zig");
const options_mod = @import("options.zig");
const audit = @import("audit.zig");
const Allocator = std.mem.Allocator;

// Zig 0.15: std.ArrayList is unmanaged (allocator per-call).
// std.array_list.Managed is the old managed type with stored allocator.
const ManagedList = std.array_list.Managed(u8);

// ---------------------------------------------------------------------------
// Tool definitions
// ---------------------------------------------------------------------------

const INIT_RESULT =
    "{\"protocolVersion\":\"2024-11-05\",\"capabilities\":{\"tools\":{}},\"serverInfo\":{\"name\":\"csvql\",\"version\":\"3.5.0\"}}";

// Multiline for readability; flattened to single line before sending.
const TOOLS_JSON =
    \\{"tools":[
    \\{"name":"csv_query","description":"Execute a SQL query against CSV or .xlsx files (first sheet) and return results as JSON. Supports SELECT, WHERE, GROUP BY, ORDER BY, LIMIT, JOIN, COUNT/SUM/AVG/MIN/MAX, DISTINCT, LIKE. File paths must be single-quoted in FROM. Results are capped (~100 rows / 12KB): do NOT SELECT * on large files — aggregate (COUNT/SUM/AVG with GROUP BY) or add WHERE/LIMIT to answer questions without pulling raw rows. Example: SELECT dept, COUNT(*) FROM 'data.csv' GROUP BY dept","inputSchema":{"type":"object","properties":{"sql":{"type":"string","description":"SQL query with single-quoted file paths in FROM clause"}},"required":["sql"]}},
    \\{"name":"csv_schema","description":"Show column names and a few sample rows from a CSV file. Call this before csv_query to understand column names and data types.","inputSchema":{"type":"object","properties":{"file":{"type":"string","description":"Path to the CSV file"}},"required":["file"]}},
    \\{"name":"csv_list","description":"List CSV files in a directory and its subfolders (up to 200).","inputSchema":{"type":"object","properties":{"directory":{"type":"string","description":"Directory to search (defaults to current working directory)"}}}}
    \\]}
;

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

// Server-wide --root sandbox, set once at startup. Empty = unrestricted.
// ponytail: global — the MCP server is a single sequential process, so one
// server-wide config is correct; no per-request roots needed.
var g_roots: []const []const u8 = &.{};
var g_deny: []const []const u8 = &.{};
// Optional audit-log path, set once at startup. null = off.
var g_audit: ?[]const u8 = null;

/// One runaway JOIN must not take the host down (#310).
pub const default_max_join_rows: u64 = 10_000_000;
var g_max_join_rows: u64 = default_max_join_rows;

pub fn run(allocator: Allocator, roots: []const []const u8, audit_path: ?[]const u8, deny_columns: []const []const u8, max_join_rows: u64) !void {
    g_max_join_rows = max_join_rows;
    g_roots = roots;
    g_deny = deny_columns;
    g_audit = audit_path;
    const stdin = if (builtin.os.tag == .windows)
        std.fs.File{ .handle = std.os.windows.GetStdHandle(std.os.windows.STD_INPUT_HANDLE) catch return error.NoStdin }
    else
        std.fs.File{ .handle = std.posix.STDIN_FILENO };
    const stdout = if (builtin.os.tag == .windows)
        std.fs.File{ .handle = std.os.windows.GetStdHandle(std.os.windows.STD_OUTPUT_HANDLE) catch return error.NoStdout }
    else
        std.fs.File{ .handle = std.posix.STDOUT_FILENO };

    const r = stdin.deprecatedReader();

    var line_buf = ManagedList.init(allocator);
    defer line_buf.deinit();

    var resp_buf = ManagedList.init(allocator);
    defer resp_buf.deinit();

    while (true) {
        line_buf.clearRetainingCapacity();
        r.readUntilDelimiterArrayList(&line_buf, '\n', 64 * 1024 * 1024) catch |err| {
            if (err == error.EndOfStream) break;
            return err;
        };

        const line = std.mem.trim(u8, line_buf.items, "\r\n\t ");
        if (line.len == 0) continue;

        resp_buf.clearRetainingCapacity();
        processMessage(allocator, line, &resp_buf) catch |err| {
            std.debug.print("[csvql-mcp] error processing message: {s}\n", .{@errorName(err)});
        };
        if (resp_buf.items.len > 0) {
            try stdout.writeAll(resp_buf.items);
        }
    }
}

// ---------------------------------------------------------------------------
// Message dispatch
// ---------------------------------------------------------------------------

fn processMessage(allocator: Allocator, line: []const u8, resp: *ManagedList) !void {
    var parsed = try std.json.parseFromSlice(std.json.Value, allocator, line, .{});
    defer parsed.deinit();

    if (parsed.value != .object) return;
    const obj = parsed.value.object;

    const method_val = obj.get("method") orelse return;
    if (method_val != .string) return;
    const method = method_val.string;

    // id is absent for notifications; we must not reply to them.
    const id: ?std.json.Value = obj.get("id");
    const is_notification = (id == null);

    if (std.mem.eql(u8, method, "initialize")) {
        if (!is_notification) try sendResult(id, INIT_RESULT, resp);
    } else if (std.mem.eql(u8, method, "ping")) {
        if (!is_notification) try sendResult(id, "{}", resp);
    } else if (std.mem.eql(u8, method, "tools/list")) {
        if (!is_notification) {
            var flat = ManagedList.init(allocator);
            defer flat.deinit();
            for (TOOLS_JSON) |c| {
                if (c != '\n') try flat.append(c);
            }
            try sendResult(id, flat.items, resp);
        }
    } else if (std.mem.eql(u8, method, "tools/call")) {
        if (!is_notification) {
            const params_val = obj.get("params") orelse {
                try sendRpcError(id, -32602, "Missing params", resp);
                return;
            };
            if (params_val != .object) {
                try sendRpcError(id, -32602, "params must be an object", resp);
                return;
            }
            try dispatchToolCall(allocator, id, params_val.object, resp);
        }
    }
    // notifications/initialized and unknown methods: no response needed.
}

fn dispatchToolCall(
    allocator: Allocator,
    id: ?std.json.Value,
    params: std.json.ObjectMap,
    resp: *ManagedList,
) !void {
    const name_val = params.get("name") orelse {
        try sendToolError(allocator, id, "Missing tool name", resp);
        return;
    };
    if (name_val != .string) {
        try sendToolError(allocator, id, "Tool name must be a string", resp);
        return;
    }
    const name = name_val.string;

    const args: ?std.json.ObjectMap = if (params.get("arguments")) |a|
        if (a == .object) a.object else null
    else
        null;

    if (std.mem.eql(u8, name, "csv_query")) {
        try toolCsvQuery(allocator, id, args, resp);
    } else if (std.mem.eql(u8, name, "csv_schema")) {
        try toolCsvSchema(allocator, id, args, resp);
    } else if (std.mem.eql(u8, name, "csv_list")) {
        try toolCsvList(allocator, id, args, resp);
    } else {
        const msg = try std.fmt.allocPrint(allocator, "Unknown tool: {s}", .{name});
        defer allocator.free(msg);
        try sendToolError(allocator, id, msg, resp);
    }
}

// ---------------------------------------------------------------------------
// Tool: csv_query
// ---------------------------------------------------------------------------

fn toolCsvQuery(
    allocator: Allocator,
    id: ?std.json.Value,
    args: ?std.json.ObjectMap,
    resp: *ManagedList,
) !void {
    const sql = getStringArg(args, "sql") orelse {
        try sendToolError(allocator, id, "Missing required argument: sql", resp);
        return;
    };

    const res = runQuery(allocator, sql, .json) catch |err| {
        // Refused or failed queries are audited too: blocked attempts are what
        // a reviewer looks for first (#308).
        if (g_audit) |ap| audit.record(allocator, ap, sql, null, null, @errorName(err));
        var line_buf: [48]u8 = undefined;
        const msg = if (engine.describeError(err)) |d|
            try std.fmt.allocPrint(allocator, "Query error: {s} ({s}){s}{s}", .{ d, @errorName(err), atLine(&line_buf, err), if (engine.wantsColumnHint(err)) ". Call csv_schema to see the columns." else "" })
        else
            try std.fmt.allocPrint(allocator, "Query error: {s}", .{@errorName(err)});
        defer allocator.free(msg);
        try sendToolError(allocator, id, msg, resp);
        return;
    };
    defer allocator.free(res.output);

    const trimmed = std.mem.trim(u8, res.output, "\r\n ");

    // Audit the executed query (best-effort). Records even when the result is
    // then refused below, because the query still read the data.
    if (g_audit) |ap| audit.record(allocator, ap, sql, std.mem.count(u8, trimmed, "{"), trimmed.len, null);

    // runQuery already tried shrinking LIMIT to fit MAX_RESULT_BYTES. This
    // only fires when even a single row doesn't fit (pathologically wide).
    if (trimmed.len > MAX_RESULT_BYTES) {
        const msg = try std.fmt.allocPrint(allocator, "Result is {d} bytes — too large to return even at a single row. Narrow it: select fewer columns, add a WHERE filter, or aggregate (COUNT/SUM/AVG with GROUP BY) instead of selecting raw rows.", .{trimmed.len});
        defer allocator.free(msg);
        try sendToolError(allocator, id, msg, resp);
        return;
    }

    const rows = std.mem.count(u8, trimmed, "{");
    if (res.shrunk_for_bytes) {
        // Adaptive shaping kicked in: even the default row cap was too wide
        // for the byte budget, so we returned fewer rows than usual instead
        // of erroring outright.
        const withNote = try std.fmt.allocPrint(allocator, "{s}\n\n[Showing {d} rows — narrowed automatically to fit the response size budget (columns are wide). Add LIMIT/WHERE or aggregate for different results.]", .{ trimmed, res.shrunk_to });
        defer allocator.free(withNote);
        try sendToolResult(allocator, id, withNote, resp);
    } else if (res.row_capped and rows >= DEFAULT_ROW_CAP) {
        const withNote = try std.fmt.allocPrint(allocator, "{s}\n\n[Showing first {d} rows — no LIMIT was given. Add LIMIT/WHERE or aggregate for complete or narrower results.]", .{ trimmed, DEFAULT_ROW_CAP });
        defer allocator.free(withNote);
        try sendToolResult(allocator, id, withNote, resp);
    } else if (rows == 0) {
        // Zero rows on its own is ambiguous — confirmed negative or a
        // silently broken query look identical. Say what was actually
        // scanned so the caller can trust the negative (#130).
        const withNote = if (res.zero_rows_file_total) |total|
            try std.fmt.allocPrint(allocator, "{s}\n\n[0 rows matched — full file scanned ({d} total rows in the source file).]", .{ trimmed, total })
        else
            try std.fmt.allocPrint(allocator, "{s}\n\n[0 rows matched.]", .{trimmed});
        defer allocator.free(withNote);
        try sendToolResult(allocator, id, withNote, resp);
    } else {
        try sendToolResult(allocator, id, trimmed, resp);
    }
}

// ---------------------------------------------------------------------------
// Tool: csv_schema
// ---------------------------------------------------------------------------

fn toolCsvSchema(
    allocator: Allocator,
    id: ?std.json.Value,
    args: ?std.json.ObjectMap,
    resp: *ManagedList,
) !void {
    const file = getStringArg(args, "file") orelse {
        try sendToolError(allocator, id, "Missing required argument: file", resp);
        return;
    };

    const sql = try std.fmt.allocPrint(allocator, "SELECT * FROM '{s}' LIMIT 5", .{file});
    defer allocator.free(sql);

    const res = runQuery(allocator, sql, .json) catch |err| {
        if (g_audit) |ap| audit.record(allocator, ap, sql, null, null, @errorName(err));
        var line_buf: [48]u8 = undefined;
        const msg = try std.fmt.allocPrint(
            allocator,
            "Error reading '{s}': {s}{s}",
            .{ file, @errorName(err), atLine(&line_buf, err) },
        );
        defer allocator.free(msg);
        try sendToolError(allocator, id, msg, resp);
        return;
    };
    defer allocator.free(res.output);

    const out = std.mem.trim(u8, res.output, "\r\n ");
    // csv_schema returns real sample rows, so it is audited like a query (#309).
    if (g_audit) |ap| audit.record(allocator, ap, sql, std.mem.count(u8, out, "{"), out.len, null);
    try sendToolResult(allocator, id, out, resp);
}

// ---------------------------------------------------------------------------
// Tool: csv_list
// ---------------------------------------------------------------------------

const max_list_files = 200;
const max_list_visits = 20_000;

fn toolCsvList(
    allocator: Allocator,
    id: ?std.json.Value,
    args: ?std.json.ObjectMap,
    resp: *ManagedList,
) !void {
    const dir_path = getStringArg(args, "directory") orelse ".";

    // --root sandbox: refuse to list directories outside the allowed trees.
    engine.ensurePathAllowed(allocator, dir_path, g_roots) catch {
        try sendToolError(allocator, id, "directory outside allowed --root", resp);
        return;
    };

    var dir = std.fs.cwd().openDir(dir_path, .{ .iterate = true }) catch |err| {
        const msg = try std.fmt.allocPrint(
            allocator,
            "Cannot open directory '{s}': {s}",
            .{ dir_path, @errorName(err) },
        );
        defer allocator.free(msg);
        try sendToolError(allocator, id, msg, resp);
        return;
    };
    defer dir.close();

    // Collect file names — use unmanaged ArrayList since we pass allocator per-call.
    var files = std.ArrayList([]const u8){};
    defer {
        for (files.items) |f| allocator.free(f);
        files.deinit(allocator);
    }

    // Walk subfolders too: an agent that lists "." and sees nothing concludes
    // the data isn't there. The walker does not follow symlinked folders, so it
    // stays inside --root. Both caps bound the time and size of one call.
    var walker = try dir.walk(allocator);
    defer walker.deinit();
    var visited: usize = 0;
    var truncated = false;
    while (try walker.next()) |entry| {
        visited += 1;
        if (visited > max_list_visits or files.items.len >= max_list_files) {
            truncated = true;
            break;
        }
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.basename, ".csv") and !std.mem.endsWith(u8, entry.basename, ".xlsx")) continue;
        try files.append(allocator, try allocator.dupe(u8, entry.path));
    }

    std.mem.sort([]const u8, files.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);

    var result = ManagedList.init(allocator);
    defer result.deinit();

    if (files.items.len == 0) {
        try result.appendSlice("No CSV files found in '");
        try result.appendSlice(dir_path);
        try result.appendSlice("'.");
    } else {
        for (files.items) |f| {
            try result.appendSlice(dir_path);
            if (dir_path[dir_path.len - 1] != '/') try result.append('/');
            try result.appendSlice(f);
            try result.append('\n');
        }
        if (truncated) try result.appendSlice("(list truncated; pass a narrower directory)\n");
    }

    const trimmed = std.mem.trim(u8, result.items, "\n");
    try sendToolResult(allocator, id, trimmed, resp);
}

// ---------------------------------------------------------------------------
// Core query execution
// ---------------------------------------------------------------------------

// Token guardrails: an agent that does `SELECT * FROM huge.csv` would otherwise
// dump millions of tokens back into context and defeat the whole point of querying
// instead of pasting. We cap rows (when the query gives no LIMIT) and hard-cap the
// response bytes, so the result stays a few hundred tokens regardless of file size.
const DEFAULT_ROW_CAP: i32 = 100;
const MAX_RESULT_BYTES: usize = 12 * 1024;

const QueryResult = struct {
    output: []u8, // caller frees
    row_capped: bool, // true when we injected DEFAULT_ROW_CAP (result may be partial)
    shrunk_for_bytes: bool = false, // true when we auto-narrowed LIMIT to fit MAX_RESULT_BYTES
    shrunk_to: i32 = 0, // the LIMIT we shrank to, when shrunk_for_bytes is true
    /// Set when the primary result had zero rows: total rows in the source
    /// file, so the caller can distinguish a confirmed negative ("full file
    /// scanned, N rows total, none matched") from a silently broken query
    /// that also happens to return nothing (#130). Null if the total-count
    /// probe itself failed — never block the primary (already-successful)
    /// result on that.
    zero_rows_file_total: ?i64 = null,
};

/// Run one query to a temp file and return its raw output.
/// Uses the OS temp dir (TMPDIR/TEMP) with a unique name so it works on
/// Windows too and parallel test processes don't collide.
fn runOnce(allocator: Allocator, q: parser.Query, format: options_mod.OutputFormat) ![]u8 {
    const tmp_base = if (builtin.os.tag == .windows)
        (std.process.getEnvVarOwned(allocator, "TEMP") catch null)
    else
        (std.process.getEnvVarOwned(allocator, "TMPDIR") catch null);
    defer if (tmp_base) |b| allocator.free(b);
    const base = tmp_base orelse (if (builtin.os.tag == .windows) "." else "/tmp");

    const name = try std.fmt.allocPrint(allocator, ".csvql_mcp_{d}.tmp", .{std.time.nanoTimestamp()});
    defer allocator.free(name);
    const tmp_path = try std.fs.path.join(allocator, &.{ base, name });
    defer allocator.free(tmp_path);
    const absolute = std.fs.path.isAbsolute(tmp_path);

    const tmp_file = if (absolute)
        try std.fs.createFileAbsolute(tmp_path, .{ .read = true })
    else
        try std.fs.cwd().createFile(tmp_path, .{ .read = true });
    defer {
        tmp_file.close();
        if (absolute) std.fs.deleteFileAbsolute(tmp_path) catch {} else std.fs.cwd().deleteFile(tmp_path) catch {};
    }

    try engine.execute(allocator, q, tmp_file, sandboxOptions(format));

    try tmp_file.seekTo(0);
    return try tmp_file.readToEndAlloc(allocator, 100 * 1024 * 1024);
}

/// Every query an agent sends runs with the server's sandbox. stdin is the
/// JSON-RPC stream itself, so it is never a readable file here.
fn sandboxOptions(format: options_mod.OutputFormat) options_mod.Options {
    return .{ .format = format, .roots = g_roots, .deny_columns = g_deny, .allow_stdin = false, .max_join_rows = g_max_join_rows };
}

fn runQuery(allocator: Allocator, sql: []const u8, format: options_mod.OutputFormat) !QueryResult {
    var q = try parser.parse(allocator, sql);
    defer q.deinit();
    // `col IN (SELECT ...)` was never resolved here, so it silently matched nothing.
    try engine.resolveQuery(allocator, &q, sandboxOptions(format));

    // No LIMIT given → bound the row count so a bare SELECT can't dump the table.
    var row_capped = false;
    if (q.limit < 0) {
        q.limit = DEFAULT_ROW_CAP;
        row_capped = true;
    }

    var output = try runOnce(allocator, q, format);

    // Token-aware adaptive shaping: wide columns can blow the byte budget
    // even at DEFAULT_ROW_CAP rows. Rather than hard-reject and force the
    // agent into a blind retry loop, shrink LIMIT to what actually fits and
    // say so — a narrower real answer beats an error for a caller that's
    // paying for every round trip in tokens.
    var shrunk_for_bytes = false;
    var shrunk_to: i32 = 0;
    if (output.len > MAX_RESULT_BYTES and q.limit > 1) {
        const rows_returned = std.mem.count(u8, output, "{");
        if (rows_returned > 0) {
            const avg_bytes = output.len / rows_returned;
            const budget = MAX_RESULT_BYTES - 512; // leave room for the note we append
            const target_rows: i32 = @intCast(@max(1, budget / (avg_bytes + 8)));
            if (target_rows < q.limit) {
                allocator.free(output);
                q.limit = target_rows;
                output = try runOnce(allocator, q, format);
                row_capped = true;
                shrunk_for_bytes = true;
                shrunk_to = target_rows;
            }
        }
    }

    // Zero rows is ambiguous on its own — a genuine "nothing matched" and a
    // silently broken query (misparsed WHERE, wrong column resolution) look
    // identical to the caller. Probe the source file's total row count so a
    // confirmed negative can say so (#130). Best-effort: any failure here
    // just leaves the hint null, never disturbs the already-successful
    // primary result.
    var zero_rows_file_total: ?i64 = null;
    if (std.mem.count(u8, std.mem.trim(u8, output, "\r\n "), "{") == 0) {
        zero_rows_file_total = probeFileTotalRows(allocator, q.file_path) catch null;
    }

    return .{ .output = output, .row_capped = row_capped, .shrunk_for_bytes = shrunk_for_bytes, .shrunk_to = shrunk_to, .zero_rows_file_total = zero_rows_file_total };
}

/// SELECT COUNT(*) against the same source file, no WHERE — the "how many
/// rows does this file actually have" context for a zero-row result (#130).
fn probeFileTotalRows(allocator: Allocator, file_path: []const u8) !?i64 {
    const count_sql = try std.fmt.allocPrint(allocator, "SELECT COUNT(*) FROM '{s}'", .{file_path});
    defer allocator.free(count_sql);
    var count_q = try parser.parse(allocator, count_sql);
    defer count_q.deinit();
    const count_output = try runOnce(allocator, count_q, .json);
    defer allocator.free(count_output);

    // Output looks like [{"COUNT(*)":123}] — pull out the first number.
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, count_output, .{}) catch return null;
    defer parsed.deinit();
    const arr = parsed.value.array;
    if (arr.items.len == 0) return null;
    var it = arr.items[0].object.iterator();
    const first = it.next() orelse return null;
    return switch (first.value_ptr.*) {
        .integer => |n| n,
        .float => |f| @intFromFloat(f),
        else => null,
    };
}

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

fn getStringArg(args: ?std.json.ObjectMap, key: []const u8) ?[]const u8 {
    const a = args orelse return null;
    const val = a.get(key) orelse return null;
    return if (val == .string) val.string else null;
}

/// Write a complete JSON-RPC 2.0 response line into resp.
fn sendResult(id: ?std.json.Value, result_json: []const u8, resp: *ManagedList) !void {
    try resp.appendSlice("{\"jsonrpc\":\"2.0\",\"id\":");
    if (id) |i| {
        try writeJsonValue(i, resp);
    } else {
        try resp.appendSlice("null");
    }
    try resp.appendSlice(",\"result\":");
    try resp.appendSlice(result_json);
    try resp.appendSlice("}\n");
}

/// Send a successful MCP tool result (content envelope, isError: false).
fn sendToolResult(
    allocator: Allocator,
    id: ?std.json.Value,
    text: []const u8,
    resp: *ManagedList,
) !void {
    var buf = ManagedList.init(allocator);
    defer buf.deinit();
    try buf.appendSlice("{\"content\":[{\"type\":\"text\",\"text\":");
    try writeJsonString(text, &buf); // escapes \n, ", etc.
    try buf.appendSlice("}],\"isError\":false}");
    try sendResult(id, buf.items, resp);
}

/// Send a tool error result (isError: true).
/// Where in the file the error is, when it is about one line of it.
fn atLine(buf: []u8, err: anyerror) []const u8 {
    const line = engine.errorLine(err) orelse return "";
    return std.fmt.bufPrint(buf, ", first at line {d}", .{line}) catch "";
}

fn sendToolError(
    allocator: Allocator,
    id: ?std.json.Value,
    msg: []const u8,
    resp: *ManagedList,
) !void {
    var buf = ManagedList.init(allocator);
    defer buf.deinit();
    try buf.appendSlice("{\"content\":[{\"type\":\"text\",\"text\":");
    try writeJsonString(msg, &buf);
    try buf.appendSlice("}],\"isError\":true}");
    try sendResult(id, buf.items, resp);
}

/// Send a JSON-RPC protocol-level error (for malformed requests).
fn sendRpcError(
    id: ?std.json.Value,
    code: i32,
    message: []const u8,
    resp: *ManagedList,
) !void {
    try resp.appendSlice("{\"jsonrpc\":\"2.0\",\"id\":");
    if (id) |i| {
        try writeJsonValue(i, resp);
    } else {
        try resp.appendSlice("null");
    }
    try resp.appendSlice(",\"error\":{\"code\":");
    var code_buf: [16]u8 = undefined;
    const code_str = std.fmt.bufPrint(&code_buf, "{d}", .{code}) catch "0";
    try resp.appendSlice(code_str);
    try resp.appendSlice(",\"message\":");
    try writeJsonString(message, resp);
    try resp.appendSlice("}}\n");
}

/// Append a JSON-encoded string (with surrounding quotes and proper escaping).
fn writeJsonString(s: []const u8, buf: *ManagedList) !void {
    try buf.append('"');
    for (s) |c| {
        switch (c) {
            '"' => try buf.appendSlice("\\\""),
            '\\' => try buf.appendSlice("\\\\"),
            '\n' => try buf.appendSlice("\\n"),
            '\r' => try buf.appendSlice("\\r"),
            '\t' => try buf.appendSlice("\\t"),
            0x00...0x08, 0x0b...0x0c, 0x0e...0x1f => {
                var hex: [6]u8 = undefined;
                const s2 = std.fmt.bufPrint(&hex, "\\u{x:0>4}", .{c}) catch continue;
                try buf.appendSlice(s2);
            },
            else => try buf.append(c),
        }
    }
    try buf.append('"');
}

/// Append a JSON-encoded Value (id can be integer, string, or null).
fn writeJsonValue(v: std.json.Value, buf: *ManagedList) !void {
    switch (v) {
        .null => try buf.appendSlice("null"),
        .bool => |b| try buf.appendSlice(if (b) "true" else "false"),
        .integer => |n| {
            var int_buf: [32]u8 = undefined;
            const s = std.fmt.bufPrint(&int_buf, "{d}", .{n}) catch "0";
            try buf.appendSlice(s);
        },
        .float => |f| {
            var float_buf: [64]u8 = undefined;
            const s = std.fmt.bufPrint(&float_buf, "{d}", .{f}) catch "0";
            try buf.appendSlice(s);
        },
        .number_string => |s| try buf.appendSlice(s),
        .string => |s| try writeJsonString(s, buf),
        .array, .object => try buf.appendSlice("null"),
    }
}

// --- Tests ---

test "runQuery injects DEFAULT_ROW_CAP when the query has no LIMIT" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // 150 rows > DEFAULT_ROW_CAP (100)
    var csv = std.array_list.Managed(u8).init(allocator);
    defer csv.deinit();
    try csv.appendSlice("id\n");
    var i: usize = 0;
    while (i < 150) : (i += 1) try csv.writer().print("{d}\n", .{i});
    {
        const f = try tmp.dir.createFile("t.csv", .{});
        defer f.close();
        try f.writeAll(csv.items);
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("t.csv", &path_buf);

    const sql_no_limit = try std.fmt.allocPrint(allocator, "SELECT id FROM '{s}'", .{path});
    defer allocator.free(sql_no_limit);
    const capped = try runQuery(allocator, sql_no_limit, .json);
    defer allocator.free(capped.output);
    try std.testing.expect(capped.row_capped);
    try std.testing.expectEqual(@as(usize, DEFAULT_ROW_CAP), std.mem.count(u8, capped.output, "{"));

    const sql_limit = try std.fmt.allocPrint(allocator, "SELECT id FROM '{s}' LIMIT 5", .{path});
    defer allocator.free(sql_limit);
    const limited = try runQuery(allocator, sql_limit, .json);
    defer allocator.free(limited.output);
    try std.testing.expect(!limited.row_capped);
    try std.testing.expectEqual(@as(usize, 5), std.mem.count(u8, limited.output, "{"));
}

test "an error about a broken CSV names the line" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "a,b\n1,2\n3,\"x\n" });
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try tmp.dir.realpath("t.csv", &path_buf);
    const sql = try std.fmt.allocPrint(allocator, "SELECT COUNT(*) FROM '{s}'", .{path});
    defer allocator.free(sql);

    var args = std.json.ObjectMap.init(allocator);
    defer args.deinit();
    try args.put("sql", .{ .string = sql });
    try args.put("file", .{ .string = path });
    for ([_]*const @TypeOf(toolCsvQuery){ toolCsvQuery, toolCsvSchema }) |tool| {
        var resp = ManagedList.init(allocator);
        defer resp.deinit();
        try tool(allocator, null, args, &resp);
        try std.testing.expect(std.mem.indexOf(u8, resp.items, "UnclosedQuote") != null);
        try std.testing.expect(std.mem.indexOf(u8, resp.items, "first at line 3") != null);
    }
}

test "csv_list finds CSV files in subfolders" {
    const allocator = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("data/2026");
    for ([_][]const u8{ "top.csv", "data/orders.csv", "data/2026/jan.csv", "data/notes.txt" }) |p| {
        const f = try tmp.dir.createFile(p, .{});
        f.close();
    }
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try tmp.dir.realpath(".", &path_buf);

    var args = std.json.ObjectMap.init(allocator);
    defer args.deinit();
    try args.put("directory", .{ .string = root });
    var resp = ManagedList.init(allocator);
    defer resp.deinit();
    try toolCsvList(allocator, null, args, &resp);

    try std.testing.expect(std.mem.indexOf(u8, resp.items, "top.csv") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.items, "orders.csv") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.items, "jan.csv") != null);
    try std.testing.expect(std.mem.indexOf(u8, resp.items, "notes.txt") == null);
}
