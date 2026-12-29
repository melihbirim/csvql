const std = @import("std");

/// Output format for query results.
pub const OutputFormat = enum {
    /// Comma-separated values (default).
    csv,
    /// JSON array of objects: [{"col":"val",...},...]
    json,
    /// Newline-delimited JSON (one object per line).
    jsonl,
};

/// Table rendering mode.
pub const TableMode = enum {
    /// Auto-detect: use table when stdout is a TTY and format is csv.
    auto,
    /// Always render as a table (--table flag).
    on,
    /// Never render as a table (--no-table flag).
    off,
    /// Render as a GitHub-flavored Markdown table (--markdown flag).
    markdown,
};

/// Runtime options parsed from CLI flags.
/// A column DuckDB's 20,480-row sample types as a number but that holds text
/// further on: with every row read (sample_size=-1) DuckDB types it text,
/// and ORDER BY and MIN/MAX compare strings. `scope` names the file: 0 the
/// FROM file, i + 1 the i-th JOIN's right file, `materialized_scope` a
/// JOIN's rows staged for an aggregate.
pub const TextCol = struct { scope: u16, col: usize };
pub const materialized_scope: u16 = std.math.maxInt(u16);

/// Where a query's paths report such columns as they find them, from any
/// thread. engine.execute then runs the query again with them typed text.
pub const LateText = struct {
    mutex: std.Thread.Mutex = .{},
    buf: [64]TextCol = undefined,
    len: usize = 0,

    pub fn report(self: *LateText, scope: u16, col: usize) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        for (self.buf[0..self.len]) |c| if (c.scope == scope and c.col == col) return;
        if (self.len < self.buf.len) {
            self.buf[self.len] = .{ .scope = scope, .col = col };
            self.len += 1;
        }
    }

    pub fn cols(self: *const LateText) []const TextCol {
        return self.buf[0..self.len];
    }
};

pub const Options = struct {
    /// Suppress the header row in output.
    no_header: bool = false,
    /// Field delimiter byte (default: comma).
    delimiter: u8 = ',',
    /// Output format (default: csv).
    format: OutputFormat = .csv,
    /// Table rendering mode (default: auto TTY detection).
    table_mode: TableMode = .auto,
    /// Wrap cell content to multiple lines instead of truncating with '…'.
    wrap_cells: bool = false,
    /// Number of worker threads. 0 = auto-detect logical CPU count.
    threads: usize = 0,
    /// Treat the first row as data (not a header) and auto-name columns c1..cN.
    no_input_header: bool = false,
    /// Append a JSONL audit record per query to this file (`--audit`). null = off.
    audit_path: ?[]const u8 = null,
    /// A directory a full sort may write its sorted runs to (`--spill-dir`), so
    /// it holds a bounded part of them in memory. null = never write them.
    spill_dir: ?[]const u8 = null,
    /// Allowed root directories (`--root`). Empty = unrestricted (current behavior).
    /// When set, file access is confined to these trees (see engine.ensurePathAllowed).
    roots: []const []const u8 = &.{},
    /// Columns no query may read (`--deny-columns`). A query naming one is
    /// refused and SELECT * leaves them out (see engine.execute).
    deny_columns: []const []const u8 = &.{},
    /// Whether `-`/`stdin` may be read. Off for --mcp, where stdin is the protocol.
    allow_stdin: bool = true,
    /// Strict mode (`--strict`): a WHERE numeric comparison against a
    /// non-numeric field value errors instead of silently skipping the row.
    /// Default (false) matches long-standing behavior — CSV columns have no
    /// enforced type, so a stray non-numeric value in an otherwise-numeric
    /// column is common and usually meant to be skipped, not fatal. Strict
    /// mode is for callers who'd rather find out their data has a type
    /// mismatch than get a silently-partial result.
    strict: bool = false,
    /// Cap on joined rows (`--max-join-rows`, #310). 0 = no cap. --mcp
    /// defaults to 10 million so one runaway JOIN cannot exhaust memory.
    /// ponytail: caps joins only; a huge single-file GROUP BY or ORDER BY can
    /// still use a lot of memory. Add a byte budget if that shows up.
    max_join_rows: u64 = 0,
    /// Columns typed text whatever their sample says: found holding text past
    /// it on an earlier run of this query (LateText).
    forced_text: []const TextCol = &.{},
    /// Where the query reports such a column; engine.execute sets it.
    late_text: ?*LateText = null,
    /// Set on a worker of a chunked parallel scan: text_columns.lateText
    /// records into `late_text` (the worker's own) and lets the scan go on.
    /// A chunk can start at a guessed boundary inside a quoted field and read
    /// bogus values; its coordinator reports them (WorkerLate.finish) only
    /// once the chunk plan holds.
    late_text_defer: bool = false,
    /// The scope (TextCol) of the file the query's own paths read.
    text_scope: u16 = 0,
};

/// Resolve the configured worker count.
/// A value of 0 preserves the current automatic CPU-count behavior.
/// The effective value is clamped to the range 1...1024.
pub fn effectiveThreadCount(opts: Options) usize {
    const n = if (opts.threads != 0)
        opts.threads
    else
        (std.Thread.getCpuCount() catch 1);

    return @max(1, @min(n, 1024));
}

test "effectiveThreadCount uses configured value" {
    const opts = Options{ .threads = 4 };
    try std.testing.expectEqual(@as(usize, 4), effectiveThreadCount(opts));
}

test "effectiveThreadCount auto-detects when threads is zero" {
    const opts = Options{};
    try std.testing.expect(effectiveThreadCount(opts) >= 1);
}

test "effectiveThreadCount caps configured value" {
    const opts = Options{ .threads = 2_000_000 };
    try std.testing.expectEqual(@as(usize, 1024), effectiveThreadCount(opts));
}
