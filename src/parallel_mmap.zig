const std = @import("std");
const builtin = @import("builtin");
const file_map = @import("file_map.zig");
const parser = @import("parser.zig");
const csv = @import("csv.zig");
const simd = @import("simd.zig");
const fast_sort = @import("fast_sort.zig");
const options_mod = @import("options.zig");
const Allocator = std.mem.Allocator;

const WorkChunk = struct {
    start: usize,
    end: usize,
    thread_id: usize,
};

/// Lightweight sort entry — zero-copy slices into mmap data
const SortLine = struct {
    numeric_key: f64, // pre-parsed numeric value (NaN if not numeric)
    sort_key: []const u8, // the sort column value (slice into mmap)
    line: []const u8, // the full raw CSV line (slice into mmap)
};

const WorkerResult = struct {
    // Store output rows as arrays of zero-copy slices into mmap data
    rows: std.ArrayList([][]const u8),
    allocator: Allocator,

    fn deinit(self: *WorkerResult) void {
        for (self.rows.items) |row| {
            // Only free the outer array — field slices point into mmap data
            self.allocator.free(row);
        }
        self.rows.deinit(self.allocator);
    }
};

const WorkerContext = struct {
    data: []const u8, // mmap slice — used only when use_parallel_output=false (LIMIT/DISTINCT)
    file_path: []const u8, // used by pread path (use_parallel_output=true)
    chunk: WorkChunk,
    query: parser.Query,
    lower_header: []const []const u8,
    output_indices: []const usize,
    where_column_idx: ?usize,
    result: std.ArrayList([][]const u8),
    /// When true, workers serialize output directly into `output_buf` instead of collecting rows.
    /// key_fragments holds pre-computed `"colname":` strings shared across workers (read-only).
    use_parallel_output: bool,
    output_buf: std.ArrayList(u8),
    key_fragments: []const []const u8,
    format: options_mod.OutputFormat,
    allocator: Allocator,
    mutex: *std.Thread.Mutex,
    delimiter: u8,
    strict: bool,
    err: ?anyerror = null,
};

/// Worker context for ORDER BY — stores lightweight SortLine entries
const SortWorkerContext = struct {
    data: []const u8,
    chunk: WorkChunk,
    query: parser.Query,
    lower_header: []const []const u8,
    where_column_idx: ?usize,
    order_by_col_idx: usize, // column index in the raw CSV (not output)
    result: std.ArrayList(SortLine),
    /// Bounded top-K heap, used instead of `result` when the query has a
    /// LIMIT. Without it each worker appends every row it sees, so
    /// `ORDER BY x LIMIT 10` over 20M rows built 20M SortLine entries and
    /// then copied them into 20M SortKeys only for fast_sort to throw all
    /// but 10 away (#224). The heap keeps K per worker instead, so the
    /// merge sorts threads*K entries rather than the whole file.
    topk: ?fast_sort.TopKHeap = null,
    /// Full numeric sort: 16-byte entries instead of SortLine (see
    /// fast_sort.CompactEntry). A worker that meets a sort value it cannot
    /// store this way sets `compact_failed`, and every worker stops; the
    /// query then runs again on SortLine entries.
    compact_mode: bool = false,
    compact: std.ArrayList(fast_sort.CompactEntry) = .{},
    compact_failed: *std.atomic.Value(bool),
    /// Sort direction, for sorting `compact` at the end of the scan.
    descending: bool = false,
    allocator: Allocator,
    delimiter: u8,
    strict: bool,
    err: ?anyerror = null,
};

/// Parallel memory-mapped CSV processing
pub fn executeParallelMapped(
    allocator: Allocator,
    query: parser.Query,
    input_file: std.fs.File,
    output_file: std.fs.File,
    opts: options_mod.Options,
) !void {
    const file_size = (try input_file.stat()).size;

    const data = try file_map.map(input_file, file_size);
    defer file_map.unmap(data);

    // Resolve header (or synthesize c1..cN with --no-input-header) and data start.
    const hinfo = try csv.resolveMmapHeader(allocator, data, opts);
    defer hinfo.deinit(allocator);
    const header = hinfo.names;

    // Build column map
    var column_map = std.StringHashMap(usize).init(allocator);
    defer column_map.deinit();

    var lower_header = try allocator.alloc([]u8, header.len);
    defer {
        for (lower_header) |lower_name| {
            allocator.free(lower_name);
        }
        allocator.free(lower_header);
    }

    for (header, 0..) |col_name_raw, idx| {
        const col_name = std.mem.trim(u8, col_name_raw, " \t\r\n"); // trim header whitespace (#101)
        const lower_name = try allocator.alloc(u8, col_name.len);
        parser.normalizeHeaderName(lower_name, col_name);
        lower_header[idx] = lower_name;
        _ = try column_map.getOrPutValue(lower_name, idx); // first occurrence of a duplicate header name wins (#102)
    }

    // Determine output columns
    var output_indices = std.ArrayList(usize){};
    defer output_indices.deinit(allocator);

    if (query.all_columns) {
        for (0..header.len) |idx| {
            try output_indices.append(allocator, idx);
        }
    } else {
        for (query.columns) |col| {
            // Strip AS alias: "name AS n" → look up "name", output as "n"
            const expr_part = if (std.ascii.indexOfIgnoreCase(col, " as ")) |as_idx|
                std.mem.trim(u8, col[0..as_idx], &std.ascii.whitespace)
            else
                col;
            const lower_col = try allocator.alloc(u8, expr_part.len);
            defer allocator.free(lower_col);
            _ = std.ascii.lowerString(lower_col, expr_part);
            const idx = column_map.get(lower_col) orelse return error.ColumnNotFound;
            try output_indices.append(allocator, idx);
        }
    }

    // Write output header
    var writer = csv.RecordWriter.init(output_file, opts);
    defer writer.deinit();

    var output_header = std.ArrayList([]const u8){};
    defer output_header.deinit(allocator);

    if (query.all_columns) {
        for (output_indices.items) |idx| {
            try output_header.append(allocator, std.mem.trim(u8, header[idx], " \t\r\n")); // trim header whitespace (#101)
        }
    } else {
        for (query.columns) |col| {
            // Use alias as the output column name when present
            const out_name = if (std.ascii.indexOfIgnoreCase(col, " as ")) |as_idx|
                std.mem.trim(u8, col[as_idx + 4 ..], &std.ascii.whitespace)
            else
                col;
            try output_header.append(allocator, out_name);
        }
    }
    try writer.writeHeader(output_header.items, opts.no_header);

    if (query.where_expr) |we| try parser.validateWhereExprColumns(we, lower_header);

    // Find WHERE column index for fast lookup (avoid HashMap in hot path)
    var where_column_idx: ?usize = null;
    if (query.where_expr) |expr| {
        if (expr == .comparison) {
            const comp = expr.comparison;
            // Find the column index
            for (lower_header, 0..) |name, idx| {
                if (std.mem.eql(u8, name, comp.column)) {
                    where_column_idx = idx;
                    break;
                }
            }
            // Unresolved column: error, don't silently treat as zero matches (#138-class bug).
            if (where_column_idx == null) return error.ColumnNotFound;
        }
    }

    // Process data in parallel
    const data_start = hinfo.data_start;
    const data_len = data.len - data_start;

    // Resolve the requested worker count; 0 preserves automatic CPU detection.
    // Never use more workers than there are data bytes, otherwise chunk_size can become 0.
    const num_threads = @min(
        options_mod.effectiveThreadCount(opts),
        @max(@as(usize, 1), data_len),
    );

    // Split into chunks aligned to line boundaries
    const chunk_size = data_len / num_threads;
    var chunks = try allocator.alloc(WorkChunk, num_threads);
    defer allocator.free(chunks);

    for (0..num_threads) |i| {
        var start = data_start + (i * chunk_size);
        var end = if (i == num_threads - 1) data.len else data_start + ((i + 1) * chunk_size);

        if (i > 0) {
            if (csv.findRecordEnd(data, start, opts.delimiter)) |newline| {
                start = newline + 1;
            }
        }
        if (i < num_threads - 1) {
            if (csv.findRecordEnd(data, end, opts.delimiter)) |newline| {
                end = newline + 1;
            }
        }

        chunks[i] = WorkChunk{ .start = start, .end = end, .thread_id = i };
    }

    if (query.order_by) |order_by| {
        // ===== ORDER BY path: lightweight SortLine entries (zero per-row allocs) =====

        // Find ORDER BY column index in raw CSV header.
        // Supports positional ("ORDER BY 1") and alias-aware matching.
        var order_by_raw_idx: ?usize = null;

        // Positional ORDER BY: "ORDER BY 1" → first output column (raw index)
        const pos_num = std.fmt.parseInt(usize, order_by.column, 10) catch 0;
        if (pos_num >= 1 and pos_num <= output_indices.items.len) {
            order_by_raw_idx = output_indices.items[pos_num - 1];
        }

        if (order_by_raw_idx == null) {
            // Match against output header (supports AS aliases)
            for (output_header.items, 0..) |hdr, pos| {
                const lower_hdr = try allocator.alloc(u8, hdr.len);
                defer allocator.free(lower_hdr);
                _ = std.ascii.lowerString(lower_hdr, hdr);
                if (std.mem.eql(u8, lower_hdr, order_by.column)) {
                    order_by_raw_idx = output_indices.items[pos];
                    break;
                }
            }
        }

        if (order_by_raw_idx == null) {
            for (lower_header, 0..) |name, idx| {
                if (std.mem.eql(u8, name, order_by.column)) {
                    order_by_raw_idx = idx;
                    break;
                }
            }
        }
        if (order_by_raw_idx == null) return error.OrderByColumnNotFound;

        var threads = try allocator.alloc(std.Thread, num_threads);
        defer allocator.free(threads);

        var sort_contexts = try allocator.alloc(SortWorkerContext, num_threads);
        defer allocator.free(sort_contexts);

        // ORDER BY ... LIMIT K only ever needs K rows per worker. DISTINCT is
        // excluded because dedup happens after the sort, so a row dropped here
        // could be the one that survives dedup there.
        const topk_k: ?usize = if (query.limit >= 0 and !query.distinct)
            @as(usize, @intCast(query.offset)) + @as(usize, @intCast(query.limit))
        else
            null;

        // A full sort into CSV, the case writeSortedParallel serves, first
        // tries 16-byte entries; any worker that cannot use them stops every
        // worker, and the scan runs again with SortLine entries.
        var compact_mode = query.limit < 0 and !query.distinct and opts.format == .csv and num_threads > 1 and num_threads <= 256; // mergeSortedRuns takes up to 256 runs
        var compact_failed = std.atomic.Value(bool).init(false);

        while (true) {
            for (0..num_threads) |i| {
                sort_contexts[i] = SortWorkerContext{
                    .data = data,
                    .chunk = chunks[i],
                    .query = query,
                    .lower_header = lower_header,
                    .where_column_idx = where_column_idx,
                    .order_by_col_idx = order_by_raw_idx.?,
                    .result = std.ArrayList(SortLine){},
                    .allocator = allocator,
                    .delimiter = opts.delimiter,
                    .strict = opts.strict,
                    .compact_mode = compact_mode,
                    .compact_failed = &compact_failed,
                    .descending = order_by.order == .desc,
                    .topk = if (topk_k) |k|
                        try fast_sort.TopKHeap.init(allocator, k, order_by.order == .desc)
                    else
                        null,
                };
                threads[i] = try std.Thread.spawn(.{}, sortWorkerThread, .{&sort_contexts[i]});
            }

            for (threads) |thread| thread.join();

            // A worker thread error (including --strict's non-numeric WHERE
            // value) was previously only printed to stderr and dropped — the
            // query would return exit 0 with a partial/wrong result. Propagate
            // the first one found instead.
            for (sort_contexts) |*ctx| {
                if (ctx.err) |e| {
                    for (sort_contexts) |*c| {
                        c.compact.deinit(allocator);
                        c.result.deinit(allocator);
                        if (c.topk) |*h| h.deinit();
                    }
                    return e;
                }
            }

            if (!compact_mode) break;
            if (compact_failed.load(.monotonic)) {
                for (sort_contexts) |*ctx| ctx.compact.deinit(allocator);
                compact_mode = false;
                continue;
            }

            // Each worker sorted its own chunk. Merging the runs in worker
            // order, which is file order, gives the stable sort of the whole
            // file, so tied rows keep their order as before.
            var total: usize = 0;
            for (sort_contexts) |ctx| total += ctx.compact.items.len;
            const entries = try allocator.alloc(fast_sort.CompactEntry, total);
            defer allocator.free(entries);
            {
                const runs = try allocator.alloc([]const fast_sort.CompactEntry, num_threads);
                defer allocator.free(runs);
                for (sort_contexts, 0..) |ctx, i| runs[i] = ctx.compact.items;
                defer for (sort_contexts) |*ctx| ctx.compact.deinit(allocator);
                try fast_sort.mergeSortedRuns(allocator, runs, entries, order_by.order == .desc, num_threads);
            }
            try writer.flush(); // the header goes out before any row
            try writeSortedParallel(allocator, .{ .compact = .{ .entries = entries, .data = data } }, output_indices.items, num_threads, opts.delimiter, output_file);
            return;
        }

        // Merge all sort entries and convert to fast_sort.SortKey
        var total_entries: usize = 0;
        for (sort_contexts) |ctx| {
            total_entries += if (ctx.topk) |h| h.len else ctx.result.items.len;
        }

        var all_entries = try allocator.alloc(fast_sort.SortKey, total_entries);
        defer allocator.free(all_entries);

        var offset: usize = 0;
        for (sort_contexts) |*ctx| {
            if (ctx.topk) |*heap| {
                // Heap order is not sorted order; the global sort below fixes
                // that. Only membership matters here.
                @memcpy(all_entries[offset..][0..heap.len], heap.items[0..heap.len]);
                offset += heap.len;
                heap.deinit();
                ctx.topk = null;
            } else {
                for (ctx.result.items) |entry| {
                    all_entries[offset] = fast_sort.makeSortKey(
                        entry.numeric_key,
                        entry.sort_key,
                        entry.line,
                    );
                    offset += 1;
                }
                ctx.result.deinit(allocator);
            }
        }

        // Sort using hardware-aware strategy (radix/heap/comparison)
        const limit: ?usize = if (query.limit >= 0) @intCast(query.limit) else null;
        const sorted = try fast_sort.sortEntries(
            allocator,
            all_entries,
            order_by.order == .desc,
            limit,
        );

        // A full sort writes every row. Re-parsing each sorted line on one
        // thread was most of the run time on large files: the lines sit in
        // sort order, so each one is a random read into the file. Format
        // them on all workers instead and write the buffers in order. LIMIT,
        // DISTINCT and JSON keep the serial loop below.
        if (query.limit < 0 and !query.distinct and opts.format == .csv and
            num_threads > 1 and sorted.len >= parallel_output_min_rows)
        {
            try writer.flush(); // the header goes out before any row
            try writeSortedParallel(allocator, .{ .keys = sorted }, output_indices.items, num_threads, opts.delimiter, output_file);
            return;
        }

        // Write top K rows — re-parse only these lines to extract output columns
        var output_row = try allocator.alloc([]const u8, output_indices.items.len);
        defer allocator.free(output_row);

        var ob_distinct_arena = std.heap.ArenaAllocator.init(allocator);
        defer ob_distinct_arena.deinit();
        var ob_distinct_seen = std.StringHashMap(void).init(allocator);
        defer ob_distinct_seen.deinit();

        // Scratch arena for the rare field containing an escaped "" quote pair
        // (issue #89). Reset every row; ob_distinct_arena above must persist
        // for the whole loop instead, so it can't double as this scratch space.
        var unescape_arena = std.heap.ArenaAllocator.init(allocator);
        defer unescape_arena.deinit();

        var out_splitter = simd.FieldSplitter.init(allocator);
        defer out_splitter.deinit();

        var written: usize = 0;
        for (sorted) |entry| {
            if (query.limit >= 0 and written >= @as(usize, @intCast(query.limit))) break;

            // Parse the raw line to extract output columns (quote-aware)
            const field_buf = try out_splitter.split(entry.line, opts.delimiter);
            const field_count = field_buf.len;
            _ = unescape_arena.reset(.retain_capacity);
            for (field_buf[0..field_count]) |*f| {
                if (simd.hasDoubledQuote(f.*)) {
                    f.* = simd.unescapeQuotes(unescape_arena.allocator(), f.*) catch f.*;
                }
            }

            for (output_indices.items, 0..) |idx, j| {
                output_row[j] = if (idx < field_count) field_buf[idx] else "";
            }

            // DISTINCT dedup on the projected output row
            if (query.distinct) {
                var key_buf: [8192]u8 = undefined;
                var klen: usize = 0;
                for (output_row, 0..) |field, fi| {
                    if (fi > 0 and klen < key_buf.len) {
                        key_buf[klen] = 0;
                        klen += 1;
                    }
                    const n = @min(field.len, key_buf.len - klen);
                    if (n > 0) @memcpy(key_buf[klen..][0..n], field[0..n]);
                    klen += n;
                }
                const row_key = key_buf[0..klen];
                if (ob_distinct_seen.contains(row_key)) continue;
                try ob_distinct_seen.put(try ob_distinct_arena.allocator().dupe(u8, row_key), {});
            }

            try writer.writeRecord(output_row);
            written += 1;
        }
    } else {
        // ===== Non-ORDER BY path =====
        var threads = try allocator.alloc(std.Thread, num_threads);
        defer allocator.free(threads);

        var contexts = try allocator.alloc(WorkerContext, num_threads);
        defer allocator.free(contexts);

        var mutex = std.Thread.Mutex{};

        // For unlimited JSON/JSONL/CSV queries (no DISTINCT, no LIMIT): let workers
        // serialize directly into per-thread byte buffers, eliminating the single-threaded
        // serialization bottleneck.
        const use_parallel_output = query.limit < 0 and !query.distinct;
        var key_fragments: []const []const u8 = &[_][]const u8{};
        defer {
            if (key_fragments.len > 0) {
                for (key_fragments) |frag| allocator.free(frag);
                allocator.free(key_fragments);
            }
        }
        if (use_parallel_output and opts.format != .csv) {
            const frags = try allocator.alloc([]const u8, output_header.items.len);
            for (output_header.items, 0..) |key, ki| {
                frags[ki] = try csv.allocJsonKeyFragment(allocator, key);
            }
            key_fragments = frags;
        }

        for (0..num_threads) |i| {
            contexts[i] = WorkerContext{
                .data = data,
                .file_path = query.file_path,
                .chunk = chunks[i],
                .query = query,
                .lower_header = lower_header,
                .output_indices = output_indices.items,
                .where_column_idx = where_column_idx,
                .result = std.ArrayList([][]const u8){},
                .use_parallel_output = use_parallel_output,
                .output_buf = std.ArrayList(u8){},
                .key_fragments = key_fragments,
                .format = opts.format,
                .allocator = allocator,
                .mutex = &mutex,
                .delimiter = opts.delimiter,
                .strict = opts.strict,
            };
            threads[i] = try std.Thread.spawn(.{}, workerThread, .{&contexts[i]});
        }

        for (threads) |thread| thread.join();

        // A worker error used to be printed and dropped, so the query exited
        // 0 with the rows of the other chunks. Return the first one instead.
        for (contexts) |*ctx| {
            if (ctx.err) |e| {
                for (contexts) |*c| {
                    for (c.result.items) |row| allocator.free(row);
                    c.result.deinit(allocator);
                    c.output_buf.deinit(allocator);
                }
                return e;
            }
        }

        // Fast path: stitch per-thread output buffers directly to output_file.
        // Workers serialized in parallel so we only need to concatenate here.
        if (use_parallel_output) {
            defer {
                for (contexts) |*ctx| {
                    ctx.result.deinit(allocator);
                    ctx.output_buf.deinit(allocator);
                }
            }
            // Flush the writer so any buffered header bytes reach the file first.
            try writer.flush();
            if (opts.format == .json) {
                var first_non_empty = true;
                for (contexts) |*ctx| {
                    if (ctx.output_buf.items.len == 0) continue;
                    if (first_non_empty) {
                        try output_file.writeAll("[\n");
                    } else {
                        try output_file.writeAll(",\n");
                    }
                    try output_file.writeAll(ctx.output_buf.items);
                    first_non_empty = false;
                }
                if (first_non_empty) {
                    try output_file.writeAll("[]\n");
                } else {
                    try output_file.writeAll("\n]\n");
                }
            } else {
                // JSONL or CSV: just concatenate chunks in order
                for (contexts) |*ctx| {
                    if (ctx.output_buf.items.len > 0) {
                        try output_file.writeAll(ctx.output_buf.items);
                    }
                }
            }
            return;
        }

        // CSV mode (or JSON with finite LIMIT): use writer.writeRecord with DISTINCT + LIMIT
        var distinct_arena = std.heap.ArenaAllocator.init(allocator);
        defer distinct_arena.deinit();
        var distinct_seen = std.StringHashMap(void).init(allocator);
        defer distinct_seen.deinit();

        var total_written: usize = 0;
        for (contexts) |*ctx| {
            defer ctx.result.deinit(allocator);
            defer ctx.output_buf.deinit(allocator);

            for (ctx.result.items) |row| {
                defer allocator.free(row);

                if (query.distinct) {
                    var key_buf: [8192]u8 = undefined;
                    var klen: usize = 0;
                    for (row, 0..) |field, fi| {
                        if (fi > 0 and klen < key_buf.len) {
                            key_buf[klen] = 0;
                            klen += 1;
                        }
                        const n = @min(field.len, key_buf.len - klen);
                        if (n > 0) @memcpy(key_buf[klen..][0..n], field[0..n]);
                        klen += n;
                    }
                    const row_key = key_buf[0..klen];
                    if (distinct_seen.contains(row_key)) continue;
                    try distinct_seen.put(try distinct_arena.allocator().dupe(u8, row_key), {});
                }

                if (query.limit == 0) break; // stop before the first write (#111)
                try writer.writeRecord(row);
                total_written += 1;

                if (query.limit >= 0 and total_written >= @as(usize, @intCast(query.limit))) break;
            }

            if (query.limit >= 0 and total_written >= @as(usize, @intCast(query.limit))) break;
        }
    }

    try writer.finish();
    try writer.flush();
}

/// Below this many sorted rows the serial loop is fast enough; threads and
/// buffers would cost more than they save.
const parallel_output_min_rows: usize = 100_000;

/// Rows each worker formats per batch. Batches bound the memory held in
/// output buffers to about threads * batch_rows rows, however large the sort.
const output_batch_rows: usize = 256 * 1024;

/// How many rows ahead OutputWorker prefetches.
const output_prefetch_distance: usize = 16;

/// Sorted rows for writeSortedParallel: SortKeys, or compact entries that
/// locate their lines in `data`.
const SortedRows = union(enum) {
    keys: []const fast_sort.SortKey,
    compact: struct { entries: []const fast_sort.CompactEntry, data: []const u8 },

    fn len(self: SortedRows) usize {
        return switch (self) {
            .keys => |k| k.len,
            .compact => |c| c.entries.len,
        };
    }

    fn slice(self: SortedRows, lo: usize, hi: usize) SortedRows {
        return switch (self) {
            .keys => |k| .{ .keys = k[lo..hi] },
            .compact => |c| .{ .compact = .{ .entries = c.entries[lo..hi], .data = c.data } },
        };
    }

    fn line(self: SortedRows, i: usize) []const u8 {
        return switch (self) {
            .keys => |k| k[i].line,
            .compact => |c| c.entries[i].line(c.data),
        };
    }
};

const OutputWorker = struct {
    rows: SortedRows,
    output_indices: []const usize,
    delimiter: u8,
    allocator: Allocator,
    buf: std.ArrayList(u8) = .{},
    err: ?anyerror = null,

    fn run(self: *OutputWorker) void {
        self.format() catch |e| {
            self.err = e;
        };
    }

    /// Same per-row work as the serial ORDER BY loop: parse the raw line,
    /// unescape "" pairs (issue #89), project, and skip a line that fails
    /// to parse.
    fn format(self: *OutputWorker) !void {
        const output_row = try self.allocator.alloc([]const u8, self.output_indices.len);
        defer self.allocator.free(output_row);
        var unescape_arena = std.heap.ArenaAllocator.init(self.allocator);
        defer unescape_arena.deinit();

        // Only the columns up to the last one written are split; the rest of
        // the row is never read.
        var need: usize = 0;
        for (self.output_indices) |idx| need = @max(need, idx + 1);
        const field_buf = try self.allocator.alloc([]const u8, need);
        defer self.allocator.free(field_buf);

        const n = self.rows.len();
        for (0..n) |r| {
            // Rows sit in sort order, so each is a random read into the file.
            // Ask for a row a few ahead now, so it is in cache when its turn comes.
            if (r + output_prefetch_distance < n) {
                const ahead = self.rows.line(r + output_prefetch_distance);
                if (ahead.len > 0) {
                    @prefetch(ahead.ptr, .{ .locality = 0 });
                    @prefetch(ahead.ptr + ahead.len - 1, .{ .locality = 0 });
                }
            }
            const field_count = simd.parseCSVFieldsPrefix(self.rows.line(r), field_buf, self.delimiter);
            _ = unescape_arena.reset(.retain_capacity);
            for (field_buf[0..field_count]) |*f| {
                if (simd.hasDoubledQuote(f.*)) {
                    f.* = simd.unescapeQuotes(unescape_arena.allocator(), f.*) catch f.*;
                }
            }
            for (self.output_indices, 0..) |idx, j| {
                output_row[j] = if (idx < field_count) field_buf[idx] else "";
            }
            try csv.appendCsvRecord(&self.buf, self.allocator, output_row, self.delimiter);
        }
    }
};

/// Writes sorted rows as CSV, formatting each batch on `num_threads` threads
/// and writing the per-thread buffers in order, so the output is the same
/// bytes the serial loop writes.
fn writeSortedParallel(
    allocator: Allocator,
    sorted: SortedRows,
    output_indices: []const usize,
    num_threads: usize,
    delimiter: u8,
    output_file: std.fs.File,
) !void {
    const workers = try allocator.alloc(OutputWorker, num_threads);
    defer allocator.free(workers);
    for (workers) |*w| w.* = .{ .rows = sorted.slice(0, 0), .output_indices = output_indices, .delimiter = delimiter, .allocator = allocator };
    defer for (workers) |*w| w.buf.deinit(allocator);
    const threads = try allocator.alloc(std.Thread, num_threads);
    defer allocator.free(threads);

    const batch = num_threads * output_batch_rows;
    var start: usize = 0;
    while (start < sorted.len()) : (start += batch) {
        const end = @min(start + batch, sorted.len());
        const per = (end - start + num_threads - 1) / num_threads;
        var spawned: usize = 0;
        defer for (threads[0..spawned]) |t| t.join();
        for (workers, 0..) |*w, i| {
            const lo = @min(start + i * per, end);
            const hi = @min(lo + per, end);
            w.rows = sorted.slice(lo, hi);
            w.buf.clearRetainingCapacity();
            threads[i] = try std.Thread.spawn(.{}, OutputWorker.run, .{w});
            spawned += 1;
        }
        for (threads[0..spawned]) |t| t.join();
        spawned = 0;
        for (workers) |*w| {
            if (w.err) |e| return e;
            try output_file.writeAll(w.buf.items);
        }
    }
}

fn sortWorkerThread(ctx: *SortWorkerContext) void {
    processSortChunk(ctx) catch |err| {
        ctx.err = err;
        return;
    };
    // Each worker sorts its own entries, so the sort runs on every core and
    // the caller only merges.
    if (ctx.compact_mode and !ctx.compact_failed.load(.monotonic)) {
        fast_sort.radixSortCompact(ctx.allocator, ctx.compact.items, ctx.descending) catch |err| {
            ctx.err = err;
        };
    }
}

/// ORDER BY worker: collects {sort_key, raw_line} with zero per-row allocations
fn processSortChunk(ctx: *SortWorkerContext) !void {
    const chunk_data = ctx.data[ctx.chunk.start..ctx.chunk.end];
    const order_col = ctx.order_by_col_idx;

    // Scratch arena for transient doubled-quote unescaping (WHERE-filter
    // only — see the sort-key comment below for why that one is separate).
    var unescape_arena = std.heap.ArenaAllocator.init(ctx.allocator);
    defer unescape_arena.deinit();
    var splitter = simd.FieldSplitter.init(ctx.allocator);
    defer splitter.deinit();
    var eval_wide: std.ArrayListUnmanaged([]const u8) = .{};
    defer eval_wide.deinit(ctx.allocator);

    var line_start: usize = 0;
    while (line_start < chunk_data.len) {
        // One fused pass finds the record end and every delimiter (#139), as
        // the plain scan path does. Before, findRecordEnd scanned each line
        // for its newline and for a quote, then parseCSVFieldsStatic scanned
        // it for a quote again and for delimiters: about 60% of a top-K
        // ORDER BY. A record with a quote takes the original two-step path.
        var field_buf: [256][]const u8 = undefined;
        var comma_positions: [256]usize = undefined;
        const fused = simd.scanRecordFused(chunk_data, line_start, ctx.delimiter, &comma_positions);
        const line_end = if (fused.had_quote)
            (csv.findRecordEnd(chunk_data, line_start, ctx.delimiter) orelse chunk_data.len) - line_start
        else
            (fused.end orelse chunk_data.len) - line_start;

        var line = chunk_data[line_start..][0..line_end];
        if (line.len > 0 and line[line.len - 1] == '\r') {
            line = line[0 .. line.len - 1];
        }

        if (line.len > 0) {
            const fields: [][]const u8 = if (fused.had_quote)
                try splitter.split(line, ctx.delimiter)
            else if (fused.comma_count == comma_positions.len)
                // All 256 position slots filled means 256 or more
                // delimiters: the row goes to the splitter's growable list.
                try splitter.splitWide(line, ctx.delimiter)
            else blk: {
                var s: usize = 0;
                for (comma_positions[0..fused.comma_count], 0..) |p, k| {
                    field_buf[k] = line[s .. p - line_start];
                    s = p - line_start + 1;
                }
                field_buf[fused.comma_count] = line[s..];
                break :blk field_buf[0 .. fused.comma_count + 1];
            };
            const field_count = fields.len;

            // Top-K: once the heap is full, most rows cannot beat its worst
            // entry. A plain decimal key is bounded by its whole-number part,
            // so such a row is dropped here, before the WHERE check, the
            // full number parse and the heap. Dropping a row WHERE would
            // also drop changes nothing.
            if (ctx.topk) |*heap| {
                if (order_col < field_count and heap.rejectsDecimal(fields[order_col])) {
                    line_start += line_end + 1;
                    continue;
                }
            }

            // Transient unescaped copies for WHERE-filter comparisons only
            // (issue #107) — field_buf itself stays raw so the sort-key
            // extraction below can unescape independently into a persistent
            // allocator instead of this per-row-reset one.
            //
            // `var eval_buf: [256][]const u8 = field_buf` copies the whole
            // fixed-size array, which is 256 slices and so 4 KB per row no
            // matter how many fields the row has, and it ran even when the
            // query had no WHERE for it to feed. That was the cost of
            // ORDER BY: 0.33s on a 20M-row file where SUM over the same
            // column took 0.08s, and it scaled with row count rather than
            // field count, which is how a per-row fixed-size copy behaves.
            // Nothing below reads eval_buf unless where_expr is non-null.
            var eval_storage: [256][]const u8 = undefined;
            var eval_buf: [][]const u8 = fields;
            if (ctx.query.where_expr != null) {
                _ = unescape_arena.reset(.retain_capacity);
                if (field_count <= eval_storage.len) {
                    eval_buf = eval_storage[0..field_count];
                } else {
                    try eval_wide.resize(ctx.allocator, field_count);
                    eval_buf = eval_wide.items;
                }
                @memcpy(eval_buf, fields);
                for (eval_buf) |*f| {
                    if (simd.hasDoubledQuote(f.*)) {
                        f.* = simd.unescapeQuotes(unescape_arena.allocator(), f.*) catch f.*;
                    }
                }
            }

            // Fast WHERE evaluation
            if (ctx.query.where_expr) |expr| {
                if (expr == .comparison) {
                    const comp = expr.comparison;
                    if (ctx.where_column_idx) |col_idx| {
                        if (col_idx < field_count) {
                            const field_value = eval_buf[col_idx];
                            if (comp.numeric_value) |threshold| {
                                const val = simd.parseFloatFast(field_value) catch {
                                    if (ctx.strict) return error.StrictModeNonNumericValue;
                                    line_start += line_end + 1;
                                    continue;
                                };
                                const matches = switch (comp.operator) {
                                    .equal => val == threshold,
                                    .not_equal => val != threshold,
                                    .greater => val > threshold,
                                    .greater_equal => val >= threshold,
                                    .less => val < threshold,
                                    .less_equal => val <= threshold,
                                    .like => parser.matchLike(field_value, comp.value),
                                    .ilike => parser.matchILike(field_value, comp.value),
                                    .between, .is_null, .is_not_null => parser.compareValues(comp, field_value),
                                };
                                if (!matches) {
                                    line_start += line_end + 1;
                                    continue;
                                }
                            } else {
                                if (!parser.compareValues(comp, field_value)) {
                                    line_start += line_end + 1;
                                    continue;
                                }
                            }
                        } else {
                            line_start += line_end + 1;
                            continue;
                        }
                    } else {
                        // Column not found via precomputed index: fall back to direct eval
                        if (!parser.evaluateDirect(expr, eval_buf, ctx.lower_header)) {
                            line_start += line_end + 1;
                            continue;
                        }
                    }
                } else {
                    // Complex expression (AND/OR/NOT): evaluate directly
                    if (!parser.evaluateDirect(expr, eval_buf, ctx.lower_header)) {
                        line_start += line_end + 1;
                        continue;
                    }
                }
            }
            if (ctx.compact_mode) {
                // A number never holds a doubled quote, so a raw value with
                // one, a value that is not a number, NaN, or a line that does
                // not fit the packed location sends the query back to the
                // general path, whose sort handles all of them.
                const raw = if (order_col < field_count) fields[order_col] else "";
                const offset = @intFromPtr(line.ptr) - @intFromPtr(ctx.data.ptr);
                const value: ?f64 = if (simd.hasDoubledQuote(raw))
                    null
                else
                    simd.parseFloatFast(raw) catch null;
                if (value == null or std.math.isNan(value.?) or
                    offset >= fast_sort.CompactEntry.max_offset or line.len >= fast_sort.CompactEntry.max_len)
                {
                    ctx.compact_failed.store(true, .monotonic);
                    return;
                }
                try ctx.compact.append(ctx.allocator, fast_sort.CompactEntry.init(value.?, offset, line.len));
                if (ctx.compact.items.len % 65536 == 0 and ctx.compact_failed.load(.monotonic)) return;
                line_start += line_end + 1;
                continue;
            }

            // Extract sort key and pre-parse numeric value — zero per-row allocation
            // in the common case. Unescape via ctx.allocator (not the per-row
            // unescape_arena above) when needed, since this value is stored in
            // ctx.result and must outlive this iteration (issue #107).
            const raw_sort_key = if (order_col < field_count) fields[order_col] else "";
            const sort_key = if (simd.hasDoubledQuote(raw_sort_key))
                simd.unescapeQuotes(ctx.allocator, raw_sort_key) catch raw_sort_key
            else
                raw_sort_key;
            const numeric_key = simd.parseFloatFast(sort_key) catch std.math.nan(f64);
            if (ctx.topk) |*heap| {
                // Same comparator the global heap_topk strategy uses, so
                // pushing the limit down selects the same rows it would.
                heap.insert(fast_sort.makeSortKey(numeric_key, sort_key, line));
            } else {
                try ctx.result.append(ctx.allocator, SortLine{
                    .numeric_key = numeric_key,
                    .sort_key = sort_key,
                    .line = line,
                });
            }
        }

        line_start += line_end + 1;
    }
}

fn workerThread(ctx: *WorkerContext) void {
    processChunk(ctx) catch |err| {
        ctx.err = err;
    };
}

/// Process a single CSV line: apply WHERE filter then serialize or collect the result.
/// Called by both the pread (use_parallel_output=true) and mmap scan loops in processChunk.
/// Returns immediately (row skipped) when the WHERE condition is not satisfied.
fn processOneLine(
    ctx: *WorkerContext,
    arena_alloc: Allocator,
    fields: *std.ArrayList([]const u8),
    line: []const u8,
) !void {
    fields.clearRetainingCapacity();
    try simd.parseCSVFields(line, fields, arena_alloc, ctx.delimiter);
    try processFields(ctx, fields.items);
}

/// WHERE filter + projection for an already-split record. Shared by the
/// quote-aware parseCSVFields path and the fused single-pass scan path,
/// which builds `fields` directly from comma positions found during
/// record-end detection instead of re-scanning the line.
fn processFields(
    ctx: *WorkerContext,
    fields: []const []const u8,
) !void {
    // Fast WHERE evaluation using direct index lookup (avoid HashMap!)
    if (ctx.query.where_expr) |expr| {
        if (expr == .comparison) {
            const comp = expr.comparison;
            if (ctx.where_column_idx) |col_idx| {
                if (col_idx < fields.len) {
                    const field_value = fields[col_idx];
                    if (comp.numeric_value) |threshold| {
                        const val = simd.parseFloatFast(field_value) catch {
                            if (ctx.strict) return error.StrictModeNonNumericValue;
                            return;
                        };
                        const matches = switch (comp.operator) {
                            .equal => val == threshold,
                            .not_equal => val != threshold,
                            .greater => val > threshold,
                            .greater_equal => val >= threshold,
                            .less => val < threshold,
                            .less_equal => val <= threshold,
                            .like => parser.matchLike(field_value, comp.value),
                            .ilike => parser.matchILike(field_value, comp.value),
                            .between, .is_null, .is_not_null => parser.compareValues(comp, field_value),
                        };
                        if (!matches) return;
                    } else {
                        if (!parser.compareValues(comp, field_value)) return;
                    }
                } else return;
            } else {
                if (!parser.evaluateDirect(expr, fields, ctx.lower_header)) return;
            }
        } else {
            if (!parser.evaluateDirect(expr, fields, ctx.lower_header)) return;
        }
    }

    if (ctx.use_parallel_output) {
        if (ctx.format == .csv) {
            for (ctx.output_indices, 0..) |idx, j| {
                if (j > 0) try ctx.output_buf.append(ctx.allocator, ctx.delimiter);
                const value = if (idx < fields.len) fields[idx] else "";
                var needs_quote = false;
                for (value) |c| {
                    if (c == ctx.delimiter or c == '"' or c == '\r' or c == '\n') {
                        needs_quote = true;
                        break;
                    }
                }
                if (needs_quote) {
                    try ctx.output_buf.append(ctx.allocator, '"');
                    for (value) |c| {
                        if (c == '"') try ctx.output_buf.append(ctx.allocator, '"');
                        try ctx.output_buf.append(ctx.allocator, c);
                    }
                    try ctx.output_buf.append(ctx.allocator, '"');
                } else {
                    try ctx.output_buf.appendSlice(ctx.allocator, value);
                }
            }
            try ctx.output_buf.append(ctx.allocator, '\n');
        } else {
            const is_jsonl = ctx.format == .jsonl;
            if (ctx.output_buf.items.len > 0 and !is_jsonl) {
                try ctx.output_buf.appendSlice(ctx.allocator, ",\n");
            }
            try ctx.output_buf.append(ctx.allocator, '{');
            for (ctx.output_indices, 0..) |idx, j| {
                if (j > 0) try ctx.output_buf.append(ctx.allocator, ',');
                try ctx.output_buf.appendSlice(ctx.allocator, ctx.key_fragments[j]);
                const value = if (idx < fields.len) fields[idx] else "";
                if (csv.isJsonNumber(value)) {
                    try ctx.output_buf.appendSlice(ctx.allocator, value);
                } else {
                    try ctx.output_buf.append(ctx.allocator, '"');
                    try csv.appendJsonEscapedToList(&ctx.output_buf, ctx.allocator, value);
                    try ctx.output_buf.append(ctx.allocator, '"');
                }
            }
            try ctx.output_buf.append(ctx.allocator, '}');
            if (is_jsonl) try ctx.output_buf.append(ctx.allocator, '\n');
        }
    } else {
        // mmap path: build row from slices pointing into mmap data (valid until munmap)
        var output_row = try ctx.allocator.alloc([]const u8, ctx.output_indices.len);
        for (ctx.output_indices, 0..) |idx, j| {
            output_row[j] = if (idx < fields.len) fields[idx] else "";
        }
        try ctx.result.append(ctx.allocator, output_row);
    }
}

fn processChunk(ctx: *WorkerContext) !void {
    var arena = std.heap.ArenaAllocator.init(ctx.allocator);
    defer arena.deinit();
    const arena_alloc = arena.allocator();

    var fields = try std.ArrayList([]const u8).initCapacity(arena_alloc, 20);
    var field_stk: [256][]const u8 = undefined;
    var splitter = simd.FieldSplitter.init(ctx.allocator);
    defer splitter.deinit();

    if (ctx.use_parallel_output) {
        // pread path: each worker opens its own file descriptor and issues independent
        // pread calls. Avoids mmap page-fault serialization on macOS for large files —
        // concurrent pread calls on the same file hit separate kernel I/O channels,
        // letting all cores read in parallel instead of queuing at the page-fault handler.
        const file = try std.fs.cwd().openFile(ctx.file_path, .{});
        defer file.close();

        const IO_BUF: usize = 2 * 1024 * 1024;
        const io_buf = try arena_alloc.alloc(u8, IO_BUF);
        var seam_buf = std.ArrayListUnmanaged(u8){};
        var combined_buf = std.ArrayListUnmanaged(u8){};

        var file_pos: usize = ctx.chunk.start;
        while (file_pos < ctx.chunk.end) {
            const to_read = @min(IO_BUF, ctx.chunk.end - file_pos);
            const n = try std.posix.pread(file.handle, io_buf[0..to_read], @intCast(file_pos));
            if (n == 0) break;
            file_pos += n;

            // If a record was left incomplete at the end of the previous read
            // (no closing newline found yet), its quote state (open or not)
            // carries over — findRecordEnd assumes `start` is a genuine record
            // start with clean quote state, so searching io_buf alone here
            // would let an embedded delimiter inside a still-open quoted field
            // (opened before this buffer) get misread as a real one (same bug
            // class as #139, found in engine.zig's scalarAggWorkerScan and
            // fixed the same way there). Search the combined bytes from
            // position 0 instead so that assumption holds.
            var work: []const u8 = io_buf[0..n];
            if (seam_buf.items.len > 0) {
                combined_buf.clearRetainingCapacity();
                try combined_buf.appendSlice(arena_alloc, seam_buf.items);
                try combined_buf.appendSlice(arena_alloc, io_buf[0..n]);
                seam_buf.clearRetainingCapacity();
                work = combined_buf.items;
            }

            var scan: usize = 0;
            while (scan < work.len) {
                // Fused single-pass scan (same technique as engine.zig's
                // scalarAggWorkerScan/gbWorkerScan/scalarProcessChunk, #139
                // follow-up): finds the record end, every delimiter
                // position, and whether a quote is present in one SIMD
                // sweep, replacing findRecordEnd's own scan followed by
                // parseCSVFields's separate quote-check + delimiter scan
                // over the same bytes. Falls back to the original quote-aware
                // path whenever a quote is present.
                var comma_positions: [256]usize = undefined;
                const fused = simd.scanRecordFused(work, scan, ctx.delimiter, &comma_positions);

                if (fused.had_quote) {
                    const nl = csv.findRecordEnd(work, scan, ctx.delimiter) orelse {
                        try seam_buf.appendSlice(arena_alloc, work[scan..]);
                        break;
                    };
                    var line: []const u8 = work[scan..nl];
                    if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
                    scan = nl + 1;
                    if (line.len == 0) continue;
                    try processOneLine(ctx, arena_alloc, &fields, line);
                    continue;
                }

                const abs_end = fused.end orelse {
                    try seam_buf.appendSlice(arena_alloc, work[scan..]);
                    break;
                };
                var content_end = abs_end;
                if (content_end > scan and work[content_end - 1] == '\r') content_end -= 1;
                const row_start = scan;
                scan = abs_end + 1;
                if (content_end <= row_start) continue;

                // 256 positions filled means 257 or more fields: split the
                // (quote-free) row into the splitter's growable list instead.
                if (fused.comma_count == comma_positions.len) {
                    try processFields(ctx, try splitter.splitWide(work[row_start..content_end], ctx.delimiter));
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
                try processFields(ctx, field_stk[0..count]);
            }
        }
        // Flush any partial line in the seam buffer (last line without trailing newline)
        if (seam_buf.items.len > 0) {
            var line: []const u8 = seam_buf.items;
            if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
            if (line.len > 0) try processOneLine(ctx, arena_alloc, &fields, line);
        }
    } else {
        // mmap path: for LIMIT/DISTINCT collect-rows queries.
        // Field slices point into the mmap'd data and remain valid until munmap (after thread join).
        const chunk_data = ctx.data[ctx.chunk.start..ctx.chunk.end];
        var line_start: usize = 0;
        while (line_start < chunk_data.len) {
            const remaining = chunk_data[line_start..];
            const line_end = (csv.findRecordEnd(chunk_data, line_start, ctx.delimiter) orelse chunk_data.len) - line_start;
            var line = remaining[0..line_end];
            if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
            if (line.len > 0) try processOneLine(ctx, arena_alloc, &fields, line);
            line_start += line_end + 1;
        }
    }
}
