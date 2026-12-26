const std = @import("std");
const builtin = @import("builtin");
const file_map = @import("file_map.zig");
const RowIndex = @import("row_index.zig").RowIndex;
const parser = @import("parser.zig");
const csv = @import("csv.zig");
const text_columns = @import("text_columns.zig");
const simd = @import("simd.zig");
const fast_sort = @import("fast_sort.zig");
const row_sort = @import("row_sort.zig");
const scalar = @import("scalar.zig");
const TextCode = @import("text_code.zig").TextCode;
const DistinctRows = @import("distinct_rows.zig").DistinctRows;
const options_mod = @import("options.zig");
const Allocator = std.mem.Allocator;

const WorkChunk = struct {
    start: usize,
    end: usize,
    thread_id: usize,
};

/// Column numbers from here on are functions of the row, not columns of the
/// file: `first_computed + i` is `computed[i]` of whoever reads the row.
const first_computed: usize = std.math.maxInt(usize) / 2 + 1;

/// The value of column `col` in a row of `fields`; a function's may come from `a`.
inline fn rowValue(computed: []const scalar.ScalarSpec, fields: []const []const u8, col: usize, a: Allocator) []const u8 {
    if (col < fields.len) return fields[col];
    if (col < first_computed) return "";
    return scalar.eval(computed[col - first_computed], fields, a);
}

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
    data: []const u8, // the mapped file, read in place on Linux
    file_path: []const u8, // read with pread elsewhere
    chunk: WorkChunk,
    query: parser.Query,
    lower_header: []const []const u8,
    output_indices: []const usize,
    computed: []const scalar.ScalarSpec,
    /// A row's function values.
    scratch: std.heap.ArenaAllocator,
    where_column_idx: ?usize,
    /// The chunk's rows as they are written out, and how many.
    output_buf: std.ArrayList(u8),
    rows: usize = 0,
    /// Rendering stops with error.RowLimit instead of adding a row to this many.
    max_rows: usize = std.math.maxInt(usize),
    /// For DISTINCT: each row of output_buf, and the line being rendered.
    marks: std.ArrayList(RowMark) = .empty,
    line_at: usize = 0,
    /// Pre-computed `"colname":` strings shared across workers (read-only).
    key_fragments: []const []const u8,
    format: options_mod.OutputFormat,
    allocator: Allocator,
    delimiter: u8,
    strict: bool,
    err: ?anyerror = null,
    /// Where the chunk's last record really ended (see csv.ChunkPlan.accept).
    stop: usize = 0,

    fn deinit(ctx: *WorkerContext) void {
        ctx.output_buf.deinit(ctx.allocator);
        ctx.marks.deinit(ctx.allocator);
        ctx.scratch.deinit();
    }

    fn clear(ctx: *WorkerContext) void {
        ctx.output_buf.clearRetainingCapacity();
        ctx.marks.clearRetainingCapacity();
        ctx.rows = 0;
    }

    /// Bytes between two rows of output_buf.
    fn separator(ctx: *const WorkerContext) []const u8 {
        return if (ctx.format == .json) ",\n" else "";
    }

    /// Render the chunk again, only its first `n` rows.
    fn cutTo(ctx: *WorkerContext, n: usize) !void {
        ctx.clear();
        ctx.max_rows = n;
        processChunk(ctx) catch |err| if (err != error.RowLimit) return err;
    }
};

/// A row a worker rendered for DISTINCT.
const RowMark = struct {
    /// Of its output, which starts at `out` in output_buf.
    hash: u64,
    out: usize,
    /// Where its line starts in the file.
    at: usize,
};

/// The rows a DISTINCT has written, and what it takes to render one again.
const WrittenRows = struct {
    index: RowIndex,
    /// Renders an earlier row to compare it with a new one.
    again: WorkerContext,
    data: []const u8,
    compared: bool = false,

    fn init(allocator: Allocator, template: WorkerContext) !WrittenRows {
        var again = template;
        again.query.distinct = false;
        return .{ .index = try RowIndex.init(allocator), .again = again, .data = template.data };
    }

    fn deinit(self: *WrittenRows) void {
        self.index.deinit();
        self.again.deinit();
    }

    const Candidate = struct { rows: *WrittenRows, at: usize, out: []const u8 };

    /// Whether the row whose line starts at `other` has the same output.
    fn same(c: Candidate, other: u64) !bool {
        const self = c.rows;
        self.compared = true;
        const line = self.lineAt(c.at);
        const line2 = self.lineAt(@intCast(other));
        if (std.mem.eql(u8, line, line2)) return true;
        // Written differently (`"x"` and `x`), or only some hash bits match.
        self.again.clear();
        var arena = std.heap.ArenaAllocator.init(self.again.allocator);
        defer arena.deinit();
        var fields: std.ArrayList([]const u8) = .empty;
        if (line2.len > 0) try processOneLine(&self.again, arena.allocator(), &fields, line2) else try processBlankLine(&self.again);
        return std.mem.eql(u8, self.again.output_buf.items, c.out);
    }

    fn lineAt(self: *const WrittenRows, at: usize) []const u8 {
        const end = csv.findRecordEnd(self.data, at, self.again.delimiter) orelse self.data.len;
        return std.mem.trimRight(u8, self.data[at..end], "\r");
    }

    /// Cut a chunk's output to its first `limit` rows not written before.
    fn keepNew(self: *WrittenRows, ctx: *WorkerContext, limit: usize) !void {
        const out = ctx.output_buf.items;
        const sep = ctx.separator();
        const marks = ctx.marks.items;
        var len: usize = 0;
        ctx.rows = 0;
        for (marks, 0..) |m, i| {
            if (ctx.rows == limit) break;
            if (i + 16 < marks.len) self.index.prefetch(marks[i + 16].hash);
            const row = out[m.out..if (i + 1 < marks.len) marks[i + 1].out - sep.len else out.len];
            if (!try self.index.add(m.hash, m.at, Candidate{ .rows = self, .at = m.at, .out = row }, same)) continue;
            if (ctx.rows > 0) {
                @memcpy(out[len..][0..sep.len], sep);
                len += sep.len;
            }
            if (len != m.out) std.mem.copyForwards(u8, out[len..], row);
            len += row.len;
            ctx.rows += 1;
        }
        ctx.output_buf.shrinkRetainingCapacity(len);
        // Comparing read pages that were given back.
        if (self.compared) file_map.releaseRange(self.data, 0, ctx.chunk.end);
        self.compared = false;
    }
};

/// Worker context for ORDER BY — stores lightweight SortLine entries
const SortWorkerContext = struct {
    data: []const u8,
    chunk: WorkChunk,
    query: parser.Query,
    lower_header: []const []const u8,
    where_column_idx: ?usize,
    order_by_col_idx: usize, // column index in the raw CSV (not output)
    /// The ORDER BY column is text: every key is NaN, which sorts as a string.
    order_text: bool = false,
    /// fast_sort.nullRadixKey of the ORDER BY key, for the worker's top-K heap.
    null_key: u64 = 0,
    result: std.ArrayList(SortLine),
    /// Where a sort key with a `""` pair is unescaped. It must outlive the
    /// worker; null only on the multi-key entry sort, which keeps no keys.
    key_allocator: ?Allocator = null,
    /// Bounded top-K heap, used instead of `result` when the query has a
    /// LIMIT. Without it each worker appends every row it sees, so
    /// `ORDER BY x LIMIT 10` over 20M rows built 20M SortLine entries and
    /// then copied them into 20M SortKeys only for fast_sort to throw all
    /// but 10 away (#224). The heap keeps K per worker instead, so the
    /// merge sorts threads*K entries rather than the whole file.
    topk: ?fast_sort.TopKHeap = null,
    /// Set by any worker of the entry sort below that meets a value it
    /// cannot store; every worker then stops.
    compact_failed: *std.atomic.Value(bool),
    /// Entry sort, for a full sort on one key and for multi-column ORDER BY:
    /// the raw column of every key, primary first, and each key's direction.
    /// Each row stores one oriented u64 per key and then its packed
    /// location, the layout of fast_sort.MultiKeyEntry(K). A key that is not
    /// a plain number sets `compact_failed`: a multi-column query then runs
    /// on the sequential engine, a one-key query on SortLine entries.
    multi_cols: []const usize = &.{},
    multi_desc: []const bool = &.{},
    multi: std.ArrayListUnmanaged(u64) = .{},
    /// ORDER BY ... LIMIT: keep only the best `multi_topk` rows, as a
    /// max-heap in `multi` (worst row first).
    multi_topk: ?usize = null,
    /// Payload mode: each entry also carries `payload_words` words holding
    /// the row's output record, pre-formatted (see formatInline), so the
    /// output step writes it without going back to the file. With
    /// out_of_line_words the one word locates a copy of the record in
    /// `record_allocator` instead (RecordCopier).
    payload_words: usize = 0,
    /// Where out-of-line records are copied; it outlives the worker.
    record_allocator: ?Allocator = null,
    output_indices: []const usize = &.{},
    num_workers: usize = 1,
    /// The query's options, for reporting a key value that is text past the
    /// sampled rows (text_columns.lateText).
    text_opts: options_mod.Options = .{},
    allocator: Allocator,
    delimiter: u8,
    strict: bool,
    err: ?anyerror = null,
    /// Where the chunk's last record really ended (see csv.ChunkPlan.accept).
    stop: usize = 0,
    /// Row sort (rowSort): keep each row that passes WHERE here, not as an
    /// entry, and sort them when the chunk is done.
    row_run: ?*RowRun = null,
};

/// One ORDER BY key of rowSort: its raw column and how it sorts.
const RawKey = struct {
    col: usize,
    order: parser.SortOrder,
    nulls_first: bool,
    text: bool,
};

/// A worker's rows for rowSort. Without LIMIT a row keeps copies of its key
/// values (copies made in file order sit together, so the sort reads less
/// memory than it would in the mapped file) and either its record in the
/// mapped file, split again as it is written (row_sort.LineSource), or,
/// where the output is narrow (copy_out), its output values that are not
/// keys, so the scan gives the file's pages back (row_sort.KeptSource).
/// With LIMIT a
/// kept row owns its key values and output values (ownRow), as the heap
/// frees the rows it pushes out (row_sort.ValuesSource).
const RowRun = struct {
    /// Each worker's run starts on a cache line of its own: every row bumps
    /// the arena, grows `rows`, `seq` and resets `scratch`, and runs side
    /// by side in one array shared lines across workers.
    arena: std.heap.ArenaAllocator align(std.atomic.cache_line),
    rows: std.ArrayListUnmanaged(row_sort.Row) = .empty,
    keys: []const row_sort.Key,
    raw_keys: []const RawKey,
    output_indices: []const usize,
    /// ORDER BY ... LIMIT: keep only the best OFFSET + LIMIT rows, as a heap
    /// whose root is the worst row kept. Each kept row is one allocation
    /// (ownRow), freed when a better row pushes it out.
    cap: ?usize = null,
    seq: u64 = 0,
    /// The row being offered to the heap, before it is known to be kept.
    scratch: std.heap.ArenaAllocator,
    /// Without LIMIT: keep each row's output record (see the type's doc).
    copy_out: bool = false,
    /// With copy_out: the output columns that are not keys, in output order.
    rest_cols: []const usize = &.{},
    computed: []const scalar.ScalarSpec = &.{},
    /// DISTINCT: the output rows met so far, of which only the first is kept.
    seen: ?DistinctRows = null,

    fn deinit(self: *RowRun, gpa: Allocator) void {
        if (self.seen) |*s| s.deinit();
        self.clear(gpa);
        self.rows.deinit(gpa);
        self.arena.deinit();
        self.scratch.deinit();
    }

    fn clear(self: *RowRun, gpa: Allocator) void {
        if (self.cap != null) for (self.rows.items) |r| freeRow(gpa, r, self.keys, self.output_indices.len);
        self.rows.clearRetainingCapacity();
    }

    /// No row after those kept can be in the output: a DISTINCT with a LIMIT
    /// and no order has its first rows.
    fn full(self: *const RowRun) bool {
        return self.keys.len == 0 and self.cap != null and self.rows.items.len == self.cap.?;
    }

    fn add(self: *RowRun, ctx: *SortWorkerContext, line: []const u8, raw: []const []const u8) !void {
        _ = self.scratch.reset(.retain_capacity);
        const sa = self.scratch.allocator();
        var fields = raw;
        if (self.computed.len > 0 and std.mem.indexOfScalar(u8, line, '"') != null) {
            // Functions read values, not what the file has between quotes.
            const values = try sa.dupe([]const u8, raw);
            simd.unescapeQuotedFields(sa, line, values);
            fields = values;
        }
        // A full heap's worst row, which this one has to sort before.
        const worst = if (self.cap != null and self.keys.len > 0 and self.rows.items.len == self.cap.? and self.cap.? > 0) self.rows.items[0] else null;
        var past = false;
        const key_vals = try sa.alloc([]const u8, self.keys.len);
        for (self.raw_keys, key_vals, 0..) |rk, *v, i| {
            if (i == 0) if (worst) |w| if (self.arithmetic(fields, rk.col)) |n| if (w.firstKeyBeforeNumber(self.keys, n)) {
                // Most rows end here, and formatting the number would be
                // most of what they cost.
                past = true;
                continue;
            };
            v.* = self.value(sa, line, fields, rk.col);
            // Recorded for the coordinator (WorkerLate), which fails the
            // query once the chunks hold, so it runs again as text.
            if (!rk.text and rk.col < first_computed) _ = text_columns.lateText(ctx.text_opts, ctx.text_opts.text_scope, rk.col, v.*);
        }
        if (past) return;
        if (worst) |w| if (w.firstKeyBefore(self.keys, key_vals[0])) return;
        if (self.seen) |*s| {
            const out = try sa.alloc([]const u8, self.output_indices.len);
            for (self.output_indices, out) |c, *v| v.* = self.value(sa, line, fields, c);
            if (!try s.add(out)) return;
        }
        const at = self.seq;
        self.seq += 1;
        if (self.cap) |cap| {
            const out = try sa.alloc([]const u8, self.output_indices.len);
            for (self.output_indices, out) |c, *v| v.* = self.value(sa, line, fields, c);
            return self.offer(ctx.allocator, key_vals, out, at, cap);
        }
        if (self.copy_out) {
            const rest = try sa.alloc([]const u8, self.rest_cols.len);
            for (self.rest_cols, rest) |c, *v| v.* = self.value(sa, line, fields, c);
            return self.rows.append(ctx.allocator, try row_sort.Row.initRest(self.arena.allocator(), self.keys, key_vals, at, rest));
        }
        const r = try row_sort.Row.init(self.arena.allocator(), 1, self.keys, key_vals, at);
        r.setWord(0, line.ptr);
        try self.rows.append(ctx.allocator, r);
    }

    fn value(self: *const RowRun, a: Allocator, line: []const u8, fields: []const []const u8, col: usize) []const u8 {
        if (col < fields.len) return simd.unescapeQuotedField(a, line, fields[col]);
        return rowValue(self.computed, fields, col, a);
    }

    /// The result of column `col` where it is arithmetic and a number.
    fn arithmetic(self: *const RowRun, fields: []const []const u8, col: usize) ?f64 {
        if (col < first_computed) return null;
        return switch (self.computed[col - first_computed]) {
            .arith => |e| if (e.eval(fields)) |n| if (std.math.isFinite(n)) n else null else null,
            else => null,
        };
    }

    /// `a` sorts after `b`: keys, then input order.
    fn worse(keys: []const row_sort.Key, a: row_sort.Row, b: row_sort.Row) bool {
        return switch (row_sort.Row.order(keys, a, b)) {
            .gt => true,
            .lt => false,
            .eq => a.seq() > b.seq(),
        };
    }

    fn offer(self: *RowRun, gpa: Allocator, key_vals: []const []const u8, out: []const []const u8, at: u64, cap: usize) !void {
        if (cap == 0) return;
        const h = self.rows.items;
        // Rows come in input order: one that ties the worst kept is later
        // and loses, as a stable sort would place it.
        const p = row_sort.Row.pack(self.keys, key_vals);
        if (h.len == cap) {
            const blob = try self.scratch.allocator().alloc(u8, p.len);
            if (!worse(self.keys, h[0], row_sort.Row.initIn(blob, p, at))) return;
        }
        const owned = try ownRow(gpa, p, out, at);
        if (h.len < cap) {
            try self.rows.append(gpa, owned);
            const items = self.rows.items;
            var i = items.len - 1;
            while (i > 0) {
                const parent = (i - 1) / 2;
                if (!worse(self.keys, items[i], items[parent])) break;
                std.mem.swap(row_sort.Row, &items[i], &items[parent]);
                i = parent;
            }
            return;
        }
        freeRow(gpa, h[0], self.keys, self.output_indices.len);
        h[0] = owned;
        var i: usize = 0;
        while (true) {
            const l = 2 * i + 1;
            if (l >= h.len) break;
            var m = l;
            if (l + 1 < h.len and worse(self.keys, h[l + 1], h[l])) m = l + 1;
            if (!worse(self.keys, h[m], h[i])) break;
            std.mem.swap(row_sort.Row, &h[i], &h[m]);
            i = m;
        }
    }

    /// A row owning one allocation: its output value slices, then their
    /// bytes, then a word pointing to the slices, then its key blob.
    fn ownRow(gpa: Allocator, keys: row_sort.Row.Packed, out: []const []const u8, at: u64) !row_sort.Row {
        var bytes: usize = 0;
        for (out) |v| bytes += v.len;
        const head = out.len * @sizeOf([]const u8);
        const buf = try gpa.alignedAlloc(u8, .@"16", head + bytes + 8 + keys.len);
        const vals: [][]const u8 = @as([*][]const u8, @ptrCast(buf.ptr))[0..out.len];
        var pos = head;
        for (out, vals) |v, *d| {
            @memcpy(buf[pos..][0..v.len], v);
            d.* = buf[pos..][0..v.len];
            pos += v.len;
        }
        const r = row_sort.Row.initIn(buf[pos + 8 ..], keys, at);
        r.setWord(0, @ptrCast(vals.ptr));
        return r;
    }

    fn freeRow(gpa: Allocator, r: row_sort.Row, keys: []const row_sort.Key, n_out: usize) void {
        const vals = r.values(n_out);
        var bytes: usize = 0;
        for (vals) |v| bytes += v.len;
        const base: [*]align(16) u8 = @ptrCast(@alignCast(@constCast(vals.ptr)));
        gpa.free(base[0 .. n_out * @sizeOf([]const u8) + bytes + 8 + r.blobBytes(keys).len]);
    }
};

/// Orders sort entries by where their lines sit in the mapped file.
fn lineAddressLess(_: void, a: fast_sort.SortKey, b: fast_sort.SortKey) bool {
    return @intFromPtr(a.line.ptr) < @intFromPtr(b.line.ptr);
}

/// Parallel memory-mapped CSV processing
pub fn executeParallelMapped(
    allocator: Allocator,
    query: parser.Query,
    input_file: std.fs.File,
    output_file: std.fs.File,
    opts: options_mod.Options,
) !void {
    // A sorted DISTINCT is a GROUP BY (engine.distinctAsGroupBy).
    std.debug.assert(!query.distinct or query.order_by == null);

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

    // Determine output columns: the file's, or functions of the row.
    var output_arena = std.heap.ArenaAllocator.init(allocator);
    defer output_arena.deinit();
    const output = try scalar.OutputColumns.init(output_arena.allocator(), query, header, column_map);
    const output_header = output.names;
    const output_indices = try output_arena.allocator().alloc(usize, output.specs.len);
    var computed_list: std.ArrayListUnmanaged(scalar.ScalarSpec) = .empty;
    for (output.specs, output_indices) |spec, *idx| switch (spec) {
        .column => |c| idx.* = c,
        .scalar => |s| {
            idx.* = first_computed + computed_list.items.len;
            try computed_list.append(output_arena.allocator(), s);
        },
    };
    const computed = computed_list.items;

    // Write output header
    var writer = csv.RecordWriter.init(output_file, opts);
    defer writer.deinit();

    // The multi-column sort can still hand the query to the sequential
    // engine after this point, which only works while the header sits
    // unflushed in the writer's buffer. A header that could fill it goes
    // to the sequential engine now.
    const by_rows = if (query.order_by) |ob| ob.secondary.len > 0 or computed.len > 0 else query.distinct and computed.len > 0;
    if (by_rows) {
        var header_bytes: usize = 0;
        for (output_header) |h| header_bytes += 2 * h.len + 3;
        if (header_bytes > 256 * 1024) return error.MultiKeyFallback;
    }
    try writer.writeHeader(output_header, opts.no_header);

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

    // Split into chunks at record boundaries. A guessed boundary can sit
    // inside a quoted field; each path below checks the hand-offs after its
    // workers ran and, if one did not hold, runs them again (csv.ChunkPlan).
    var plan = try csv.ChunkPlan.init(allocator, data, data_start, num_threads, opts.delimiter);
    defer plan.deinit();
    var chunks = try allocator.alloc(WorkChunk, num_threads);
    defer allocator.free(chunks);

    retry: while (true) {
        for (0..num_threads) |i| {
            chunks[i] = WorkChunk{ .start = plan.start(i), .end = plan.end(i), .thread_id = i };
        }

        if (by_rows) {
            return executeMultiKeySort(allocator, query, data, chunks, &plan, lower_header, where_column_idx, output_indices, computed, output_header, opts, &writer, output_file) catch |err| {
                if (err == error.ChunkRetry) continue :retry;
                return err;
            };
        }

        if (query.order_by) |order_by| {
            // ===== ORDER BY path: lightweight SortLine entries (zero per-row allocs) =====

            const order_by_raw_idx = try resolveOrderRawIdx(allocator, order_by.column, output_indices, output_header, lower_header) orelse
                return error.OrderByColumnNotFound;
            // A text column (DuckDB's type, text_columns) sorts as strings
            // even where its values parse as numbers.
            const order_text = text_columns.isText(allocator, data, data_start, opts, opts.text_scope, order_by_raw_idx);

            var threads = try allocator.alloc(std.Thread, num_threads);
            defer allocator.free(threads);

            var sort_contexts = try allocator.alloc(SortWorkerContext, num_threads);
            defer allocator.free(sort_contexts);
            // Unescaped sort keys outlive the workers (the sort reads them),
            // so each worker gets an arena that lives until the query ends.
            const key_arenas = try allocator.alloc(std.heap.ArenaAllocator, num_threads);
            defer allocator.free(key_arenas);
            for (key_arenas) |*a| a.* = std.heap.ArenaAllocator.init(allocator);
            defer for (key_arenas) |*a| a.deinit();

            // ORDER BY ... LIMIT K only ever needs K rows per worker.
            const topk_k = topRows(query, max_top_rows);

            // A full sort into CSV first tries fixed-size entries (the one-key
            // case of the multi-column sort: radix-sorted runs, merged straight
            // into the output). A value they cannot hold stops every worker, and
            // the scan runs again with SortLine entries below.
            const merges = topk_k == null and opts.format == .csv and num_threads > 1 and num_threads <= 256; // the merge takes up to 256 runs
            if (!order_text and merges) {
                const cols = [_]usize{order_by_raw_idx};
                const desc = [_]bool{order_by.order == .desc};
                const payload_words = try choosePayloadWords(allocator, data, chunks[0].start, data.len, output_indices, opts.delimiter);
                const done = switch (payload_words) {
                    inline 0, out_of_line_words, 2, 3, 4 => |W| multiKeySortK(1, W, allocator, query, data, chunks, &plan, lower_header, where_column_idx, output_indices, opts, &writer, output_file, &cols, &desc),
                    else => unreachable,
                };
                if (done) |_| return else |err| switch (err) {
                    error.MultiKeyFallback => {},
                    error.ChunkRetry => continue :retry,
                    else => return err,
                }
            }

            // A text key, or a number key the entries could not hold, sorts
            // as rows (rowSort): each worker sorts its own and the runs
            // merge in parallel. With LIMIT the SortLine top-K below keeps
            // fewer rows.
            if (merges) {
                const rk = [_]RawKey{.{ .col = order_by_raw_idx, .order = order_by.order, .nulls_first = order_by.nulls_first, .text = order_text }};
                if (rowSort(allocator, query, data, chunks, &plan, lower_header, where_column_idx, output_indices, &.{}, &rk, opts, &writer, output_file)) |_| return else |err| switch (err) {
                    error.ChunkRetry => continue :retry,
                    else => return err,
                }
            }

            var compact_failed = std.atomic.Value(bool).init(false); // only the entry sort sets it
            {
                const late = try text_columns.WorkerLate.init(allocator, num_threads);
                defer late.deinit(allocator);
                for (0..num_threads) |i| {
                    sort_contexts[i] = SortWorkerContext{
                        .data = data,
                        .chunk = chunks[i],
                        .query = query,
                        .lower_header = lower_header,
                        .where_column_idx = where_column_idx,
                        .order_by_col_idx = order_by_raw_idx,
                        .order_text = order_text,
                        .null_key = fast_sort.nullRadixKey(order_by.order == .desc, order_by.nulls_first),
                        .result = std.ArrayList(SortLine){},
                        .allocator = allocator,
                        .key_allocator = key_arenas[i].allocator(),
                        .delimiter = opts.delimiter,
                        .strict = opts.strict,
                        .text_opts = late.opts(opts, i),
                        .compact_failed = &compact_failed,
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
                            c.result.deinit(allocator);
                            if (c.topk) |*h| h.deinit();
                        }
                        return e;
                    }
                }
                if (!try plan.acceptWorkers(sort_contexts)) {
                    for (sort_contexts) |*c| {
                        c.result.deinit(allocator);
                        if (c.topk) |*h| h.deinit();
                    }
                    continue :retry;
                }
                late.finish(opts) catch |e| {
                    for (sort_contexts) |*c| {
                        c.result.deinit(allocator);
                        if (c.topk) |*h| h.deinit();
                    }
                    return e;
                };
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
                    // that. It keeps rows with equal keys in the order they arrive
                    // in, though, so each worker's rows go back into file order
                    // first: tied rows then leave in file order, as on the
                    // one-thread engines. In heap order they did not.
                    const kept = all_entries[offset..][0..heap.len];
                    @memcpy(kept, heap.items[0..heap.len]);
                    std.sort.pdq(fast_sort.SortKey, kept, {}, lineAddressLess);
                    offset += heap.len;
                    heap.deinit();
                    ctx.topk = null;
                } else {
                    for (ctx.result.items) |entry| {
                        all_entries[offset] = fast_sort.makeSortKey(
                            entry.numeric_key,
                            entry.sort_key,
                            entry.line,
                            fast_sort.nullRadixKey(order_by.order == .desc, order_by.nulls_first),
                        );
                        offset += 1;
                    }
                    ctx.result.deinit(allocator);
                }
            }

            // Sort using hardware-aware strategy (radix/heap/comparison).
            const all_sorted = try fast_sort.sortEntries(
                allocator,
                all_entries,
                order_by.order == .desc,
                topk_k,
            );
            const from, const to = row_sort.Window.init(query.offset, query.limit).within(0, all_sorted.len);
            const sorted = all_sorted[from..to];

            // A full sort writes every row. Re-parsing each sorted line on one
            // thread was most of the run time on large files: the lines sit in
            // sort order, so each one is a random read into the file. Format
            // them on all workers instead and write the buffers in order. LIMIT
            // and JSON keep the serial loop below.
            if (query.limit < 0 and opts.format == .csv and
                num_threads > 1 and sorted.len >= parallel_output_min_rows)
            {
                try writer.flush(); // the header goes out before any row
                try writeSortedParallel(allocator, .{ .keys = sorted }, output_indices, num_threads, opts.delimiter, output_file);
                return;
            }

            const lines = try allocator.alloc([]const u8, sorted.len);
            defer allocator.free(lines);
            for (sorted, lines) |entry, *line| line.* = entry.line;
            try writeLines(allocator, data, lines, output_indices, opts.delimiter, &writer);
        } else {
            // ===== Non-ORDER BY path =====
            // Workers render rows as output bytes, written in file order.
            var key_fragments: []const []const u8 = &[_][]const u8{};
            defer {
                if (key_fragments.len > 0) {
                    for (key_fragments) |frag| allocator.free(frag);
                    allocator.free(key_fragments);
                }
            }
            if (opts.format != .csv) {
                const frags = try allocator.alloc([]const u8, output_header.len);
                for (output_header, 0..) |key, ki| {
                    frags[ki] = try csv.allocJsonKeyFragment(allocator, key);
                }
                key_fragments = frags;
            }
            const template = WorkerContext{
                .data = data,
                .file_path = query.file_path,
                .chunk = undefined,
                .query = query,
                .lower_header = lower_header,
                .output_indices = output_indices,
                .computed = computed,
                .scratch = std.heap.ArenaAllocator.init(allocator),
                .where_column_idx = where_column_idx,
                .output_buf = std.ArrayList(u8){},
                .key_fragments = key_fragments,
                .format = opts.format,
                .allocator = allocator,
                .delimiter = opts.delimiter,
                .strict = opts.strict,
            };
            try writer.flush(); // the header goes out before any row
            return streamScan(allocator, data, data_start, num_threads, template, opts.format == .json, output_file);
        }
        break :retry;
    }

    try writer.finish();
    try writer.flush();
}

/// A LIMIT whose rows, with those its OFFSET skips, are up to this many keeps
/// the best of them in a heap per worker. A longer one sorts every row and
/// writes the window: a heap of a million rows misses the cache at every
/// level, and `ORDER BY city LIMIT 1000000` on 14M rows took 4.5 s with one.
const max_top_rows = 100_000;

/// The same for rowSort, whose heap copies the values of each row it takes.
const max_top_values = 32_000;

/// How many rows each worker of a sort has to keep, or null for all: a LIMIT
/// that needs more than `max` sorts them all.
fn topRows(query: parser.Query, max: usize) ?usize {
    if (query.limit < 0) return null;
    const end = row_sort.Window.init(query.offset, query.limit).end;
    return if (end <= max) end else null;
}

/// Write the records at `lines`, places in the mapped file, in that order.
///
/// A sorted result's rows are spread over the whole file, and each one read
/// maps the pages around it: the 100,000 rows of a LIMIT mapped all of a 1 GB
/// file. So few rows are first copied, front to back, giving pages back on
/// the way. More rows are read where they are, as pages given back between
/// two rounds of copying would be mapped again in each.
fn writeLines(
    allocator: Allocator,
    data: []const u8,
    lines: [][]const u8,
    output_indices: []const usize,
    delimiter: u8,
    writer: *csv.RecordWriter,
) !void {
    const output_row = try allocator.alloc([]const u8, output_indices.len);
    defer allocator.free(output_row);
    // For the rare field with an escaped "" quote pair (issue #89), per row.
    var unescape_arena = std.heap.ArenaAllocator.init(allocator);
    defer unescape_arena.deinit();
    var splitter = simd.FieldSplitter.init(allocator);
    defer splitter.deinit();

    var bytes: usize = 0;
    for (lines) |l| bytes += l.len;
    var copy: []u8 = &.{};
    defer allocator.free(copy);
    if (lines.len <= max_top_rows and bytes <= 64 << 20) {
        copy = try allocator.alloc(u8, bytes);
        const order = try allocator.alloc(u32, lines.len);
        defer allocator.free(order);
        for (order, 0..) |*o, i| o.* = @intCast(i);
        std.sort.pdq(u32, order, lines, struct {
            fn less(ls: [][]const u8, a: u32, b: u32) bool {
                return @intFromPtr(ls[a].ptr) < @intFromPtr(ls[b].ptr);
            }
        }.less);
        var release = file_map.Releaser.init(data, 0);
        var n: usize = 0;
        for (order) |o| {
            const l = lines[o];
            release.at(l.ptr);
            @memcpy(copy[n..][0..l.len], l);
            lines[o] = copy[n..][0..l.len];
            n += l.len;
        }
        file_map.releaseRange(data, 0, data.len);
    }

    for (lines) |line| {
        const fields = try splitter.split(line, delimiter);
        _ = unescape_arena.reset(.retain_capacity);
        simd.unescapeSplitFields(unescape_arena.allocator(), line, fields);
        for (output_indices, output_row) |idx, *v| v.* = if (idx < fields.len) fields[idx] else "";
        try writer.writeRecord(output_row);
    }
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
    /// Entries of `stride` words: the packed location at `loc_word`, then
    /// `payload_words` payload words (fillPayload).
    flat: Flat,

    const Flat = struct {
        words: []align(1) const u64,
        stride: usize,
        loc_word: usize,
        payload_words: usize,
        data: []const u8,
    };

    fn len(self: SortedRows) usize {
        return switch (self) {
            .keys => |k| k.len,
            .flat => |f| f.words.len / f.stride,
        };
    }

    fn slice(self: SortedRows, lo: usize, hi: usize) SortedRows {
        return switch (self) {
            .keys => |k| .{ .keys = k[lo..hi] },
            .flat => |f| blk: {
                var g = f;
                g.words = f.words[lo * f.stride .. hi * f.stride];
                break :blk .{ .flat = g };
            },
        };
    }

    fn line(self: SortedRows, i: usize) []const u8 {
        return switch (self) {
            .keys => |k| k[i].line,
            .flat => |f| (fast_sort.CompactEntry{ .key = 0, .loc = f.words[i * f.stride + f.loc_word] }).line(f.data),
        };
    }

    /// The row's pre-formatted output record, if its entry carries one.
    fn inlineRecord(self: *const SortedRows, i: usize) ?[]const u8 {
        switch (self.*) {
            .flat => |*f| {
                if (f.payload_words == 0) return null;
                if (f.payload_words == out_of_line_words) return RecordCopier.record(f.words[i * f.stride + f.loc_word + 1]);
                const bytes = std.mem.sliceAsBytes(f.words[i * f.stride + f.loc_word + 1 ..][0..f.payload_words]);
                const n = bytes[bytes.len - 1];
                return if (n == payload_none) null else bytes[0..n];
            },
            else => return null,
        }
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

        // Every column in file order: a row that formatting would leave as
        // it is goes out as its own bytes (see copiesVerbatim).
        var all_columns = true;
        for (self.output_indices, 0..) |idx, j| {
            if (idx != j) all_columns = false;
        }

        const n = self.rows.len();
        for (0..n) |r| {
            if (self.rows.inlineRecord(r)) |rec| {
                try self.buf.ensureUnusedCapacity(self.allocator, rec.len + 1);
                self.buf.appendSliceAssumeCapacity(rec);
                self.buf.appendAssumeCapacity('\n');
                continue;
            }
            // Rows sit in sort order, so each is a random read into the file
            // (or into the out-of-line records). Ask for a row a few ahead
            // now, so it is in cache when its turn comes.
            if (r + output_prefetch_distance < n) {
                const ahead = self.rows.inlineRecord(r + output_prefetch_distance) orelse self.rows.line(r + output_prefetch_distance);
                if (ahead.len > 0) {
                    @prefetch(ahead.ptr, .{ .locality = 0 });
                    @prefetch(ahead.ptr + ahead.len - 1, .{ .locality = 0 });
                }
            }
            if (all_columns) {
                const line = self.rows.line(r);
                if (copiesVerbatim(line, self.delimiter, self.output_indices.len)) {
                    try self.buf.ensureUnusedCapacity(self.allocator, line.len + 1);
                    self.buf.appendSliceAssumeCapacity(line);
                    self.buf.appendAssumeCapacity('\n');
                    continue;
                }
            }
            const field_count = simd.parseCSVFieldsPrefix(self.rows.line(r), field_buf, self.delimiter);
            _ = unescape_arena.reset(.retain_capacity);
            simd.unescapeSplitFields(unescape_arena.allocator(), self.rows.line(r), field_buf[0..field_count]);
            for (self.output_indices, 0..) |idx, j| {
                output_row[j] = if (idx < field_count) field_buf[idx] else "";
            }
            try csv.appendCsvRecord(&self.buf, self.allocator, output_row, self.delimiter);
        }
    }
};

/// True when writing every field of `line` with csv.appendCsvRecord gives
/// `line` itself: no quote (so no field is quoted or holds an escape), no
/// '\r', no ',' unless it is the delimiter (appendCsvRecord quotes those),
/// and exactly `fields` fields, since a short row is padded and a long one
/// cut. Such a row can be copied instead of split and written again.
fn copiesVerbatim(line: []const u8, delimiter: u8, fields: usize) bool {
    // A lone empty field is written "" (csv.fieldNeedsQuotes), not as it is.
    if (line.len == 0 and fields == 1) return false;
    const V = @Vector(16, u8);
    const comma_special = delimiter != ',';
    var delims: usize = 0;
    var i: usize = 0;
    while (i + 16 <= line.len) : (i += 16) {
        const c: V = line[i..][0..16].*;
        const bad = (c == @as(V, @splat('"'))) | (c == @as(V, @splat('\r'))) |
            ((c == @as(V, @splat(','))) & @as(@Vector(16, bool), @splat(comma_special)));
        if (@reduce(.Or, bad)) return false;
        delims += std.simd.countTrues(c == @as(V, @splat(delimiter)));
    }
    while (i < line.len) : (i += 1) {
        const c = line[i];
        if (c == '"' or c == '\r' or (comma_special and c == ',')) return false;
        if (c == delimiter) delims += 1;
    }
    return delims + 1 == fields;
}

/// Rows per merge part in writeMergedParallel: big enough that a part's
/// set-up is small next to its rows, small enough that every thread's part
/// buffer stays a few MB.
const merge_part_rows = 256 * 1024;

/// Merges sorted MultiKeyEntry runs and writes them as CSV. The merge is
/// cut into parts; each thread merges one part into its own buffer and
/// formats it, and the formatted parts are written in order. Only one part
/// per thread is held at a time, not the whole merged output.
fn writeMergedParallel(
    comptime E: type,
    allocator: Allocator,
    runs: []const []const E,
    total: usize,
    window: row_sort.Window,
    data: []const u8,
    output_indices: []const usize,
    num_threads: usize,
    delimiter: u8,
    output_file: std.fs.File,
) !void {
    const parts = @max(num_threads, total / merge_part_rows);
    const plan = try fast_sort.planMergeMulti(E, allocator, runs, parts);
    defer plan.deinit(allocator);

    const Worker = struct {
        out: OutputWorker,
        entries: std.ArrayListUnmanaged(E) = .{},
        runs: []const []const E,
        plan: fast_sort.MergePlan,
        part: usize = 0,
        /// The part's rows to write.
        from: usize = 0,
        to: usize = 0,
        data: []const u8,

        fn run(self: *@This()) void {
            self.mergeAndFormat() catch |e| {
                self.out.err = e;
            };
        }

        fn mergeAndFormat(self: *@This()) !void {
            if (self.from == self.to) return;
            const n = self.plan.partLen(self.part);
            try self.entries.resize(self.out.allocator, n);
            fast_sort.mergePartMulti(E, self.runs, self.plan, self.part, self.entries.items);
            const K = @typeInfo(@FieldType(E, "keys")).array.len;
            const W = @typeInfo(@FieldType(E, "payload")).array.len;
            self.out.rows = .{ .flat = .{
                .words = std.mem.bytesAsSlice(u64, std.mem.sliceAsBytes(self.entries.items[self.from..self.to])),
                .stride = K + 1 + W,
                .loc_word = K,
                .payload_words = W,
                .data = self.data,
            } };
            try self.out.format();
        }
    };

    const workers = try allocator.alloc(Worker, num_threads);
    defer allocator.free(workers);
    for (workers) |*w| w.* = .{
        .out = .{ .rows = .{ .keys = &.{} }, .output_indices = output_indices, .delimiter = delimiter, .allocator = allocator },
        .runs = runs,
        .plan = plan,
        .data = data,
    };
    defer for (workers) |*w| {
        w.out.buf.deinit(allocator);
        w.entries.deinit(allocator);
    };
    const threads = try allocator.alloc(std.Thread, num_threads);
    defer allocator.free(threads);

    var first: usize = 0;
    var at: usize = 0; // the part's first row in the merged order
    while (first < plan.parts and at < window.end) : (first += num_threads) {
        var spawned: usize = 0;
        defer for (threads[0..spawned]) |t| t.join();
        for (workers, 0..) |*w, i| {
            if (first + i >= plan.parts) break;
            w.part = first + i;
            w.from, w.to = window.within(at, plan.partLen(w.part));
            at += plan.partLen(w.part);
            w.out.buf.clearRetainingCapacity();
            threads[i] = try std.Thread.spawn(.{}, Worker.run, .{w});
            spawned += 1;
        }
        for (threads[0..spawned]) |t| t.join();
        const done = spawned;
        spawned = 0;
        for (workers[0..done]) |*w| {
            if (w.out.err) |e| return e;
            try output_file.writeAll(w.out.buf.items);
        }
    }
}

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

/// Raw column of an ORDER BY key: a position in the SELECT list
/// ("ORDER BY 1"), then an output name (AS aliases), then a header name.
fn resolveOrderRawIdx(
    allocator: Allocator,
    column: []const u8,
    output_indices: []const usize,
    output_header: []const []const u8,
    lower_header: []const []const u8,
) !?usize {
    const pos_num = std.fmt.parseInt(usize, column, 10) catch 0;
    if (pos_num >= 1 and pos_num <= output_indices.len) return output_indices[pos_num - 1];

    for (output_header, 0..) |hdr, pos| {
        const lower_hdr = try allocator.alloc(u8, hdr.len);
        defer allocator.free(lower_hdr);
        _ = std.ascii.lowerString(lower_hdr, hdr);
        if (std.mem.eql(u8, lower_hdr, column)) return output_indices[pos];
    }

    for (lower_header, 0..) |name, idx| {
        if (std.mem.eql(u8, name, column)) return idx;
    }
    return null;
}

/// ORDER BY on several keys, or with functions in SELECT, and DISTINCT with
/// functions, into CSV. Up to max_multi_keys numeric columns are sorted as
/// fixed-size entries, all else as rows (rowSort). For the entries each worker stores fixed-size entries (fast_sort.MultiKeyEntry) and
/// radix-sorts them; the runs are merged in file order, so tied rows keep
/// file order, as the sequential engine's stable sort does. Returns
/// error.MultiKeyFallback, before writing any row, for a query or a value
/// this path does not take; the caller then runs the sequential engine.
fn executeMultiKeySort(
    allocator: Allocator,
    query: parser.Query,
    data: []const u8,
    chunks: []const WorkChunk,
    plan: *csv.ChunkPlan,
    lower_header: []const []const u8,
    where_column_idx: ?usize,
    output_indices: []const usize,
    computed: []const scalar.ScalarSpec,
    output_header: []const []const u8,
    opts: options_mod.Options,
    writer: *csv.RecordWriter,
    output_file: std.fs.File,
) !void {
    const num_keys = if (query.order_by) |ob| 1 + ob.secondary.len else 0;
    if (opts.format != .csv or
        chunks.len < 2 or chunks.len > 256) // the merges take up to 256 runs
        return error.MultiKeyFallback;

    const raw_keys = try allocator.alloc(RawKey, num_keys);
    defer allocator.free(raw_keys);
    {
        const cols = try allocator.alloc(usize, num_keys);
        defer allocator.free(cols);
        var functions = false;
        for (raw_keys, cols, 0..) |*rk, *col, i| {
            const ob = query.order_by.?;
            const k: parser.OrderByKey = if (i == 0) .{ .column = ob.column, .order = ob.order, .nulls_first = ob.nulls_first } else ob.secondary[i - 1];
            col.* = try resolveOrderRawIdx(allocator, k.column, output_indices, output_header, lower_header) orelse return error.MultiKeyFallback;
            rk.* = .{ .col = col.*, .order = k.order, .nulls_first = k.nulls_first, .text = false };
            functions = functions or col.* >= first_computed;
        }
        // Only the key columns are typed (a wide file's other columns cost
        // more to type than the sort), unless a key is a function: the type
        // of its result reads its arguments' columns.
        const is_text = if (functions)
            try text_columns.sampleScoped(allocator, data, chunks[0].start, opts, opts.text_scope)
        else
            try text_columns.sampleScopedColumns(allocator, data, chunks[0].start, opts, opts.text_scope, cols);
        defer allocator.free(is_text);
        for (raw_keys) |*rk| rk.text = if (rk.col >= first_computed)
            computed[rk.col - first_computed].resultIsText(is_text)
        else
            text_columns.columnIsText(is_text, rk.col);
    }
    // The entries hold each key as a number. A text column (DuckDB's type,
    // text_columns) sorts as strings even where its values parse as numbers
    // (zip codes, `1_000`), so it, more keys than an entry holds, and a
    // value that is not a plain number go to rowSort.
    var cols: [max_multi_keys]usize = undefined;
    var desc: [max_multi_keys]bool = undefined;
    if (computed.len > 0 or num_keys > max_multi_keys) return rowSort(allocator, query, data, chunks, plan, lower_header, where_column_idx, output_indices, computed, raw_keys, opts, writer, output_file);
    for (raw_keys, 0..) |rk, i| {
        if (rk.text) return rowSort(allocator, query, data, chunks, plan, lower_header, where_column_idx, output_indices, &.{}, raw_keys, opts, writer, output_file);
        cols[i] = rk.col;
        desc[i] = rk.order == .desc;
    }

    // A payload pays off when every row is written: LIMIT writes few.
    const payload_words = if (chunks.len > 0 and topRows(query, max_top_rows) == null)
        try choosePayloadWords(allocator, data, chunks[0].start, data.len, output_indices, opts.delimiter)
    else
        0;
    switch (num_keys) {
        inline 2...max_multi_keys => |K| switch (payload_words) {
            inline 0, out_of_line_words, 2, 3, 4 => |W| return multiKeySortK(K, W, allocator, query, data, chunks, plan, lower_header, where_column_idx, output_indices, opts, writer, output_file, cols[0..K], desc[0..K]) catch |err| switch (err) {
                error.MultiKeyFallback => rowSort(allocator, query, data, chunks, plan, lower_header, where_column_idx, output_indices, &.{}, raw_keys, opts, writer, output_file),
                else => err,
            },
            else => unreachable,
        },
        else => unreachable,
    }
}

/// ORDER BY on any keys, into CSV: each worker keeps its rows that pass
/// WHERE (RowRun) and sorts them; the runs are merged in parallel
/// (row_sort.writeMergedRuns), earlier chunks first on ties, so tied rows
/// keep file order, as all do without keys (DISTINCT alone). Rows sort as the
/// sequential engine's MultiKeyCtx sorts them. For DISTINCT a worker keeps
/// the first of its equal rows, and this thread the first of the workers'.
fn rowSort(
    allocator: Allocator,
    query: parser.Query,
    data: []const u8,
    chunks: []const WorkChunk,
    plan: *csv.ChunkPlan,
    lower_header: []const []const u8,
    where_column_idx: ?usize,
    output_indices: []const usize,
    computed: []const scalar.ScalarSpec,
    raw_keys: []const RawKey,
    opts: options_mod.Options,
    writer: *csv.RecordWriter,
    output_file: std.fs.File,
) !void {
    const keys = try allocator.alloc(row_sort.Key, raw_keys.len);
    defer allocator.free(keys);
    for (raw_keys, keys) |rk, *k| k.* = .{ .col_idx = rk.col, .order = rk.order, .nulls_first = rk.nulls_first, .text = rk.text };
    var code_arena = std.heap.ArenaAllocator.init(allocator);
    defer code_arena.deinit();
    if (chunks.len > 0) try fitTextCodes(code_arena.allocator(), keys, computed, data, chunks[0].start, opts.delimiter);
    const cap = topRows(query, max_top_values);
    // Each output column is a key's value or one kept besides the keys.
    const slots = try allocator.alloc(row_sort.Slot, output_indices.len);
    defer allocator.free(slots);
    var rest_cols: std.ArrayList(usize) = .empty;
    defer rest_cols.deinit(allocator);
    for (output_indices, slots) |c, *slot| {
        slot.* = .rest;
        for (raw_keys, 0..) |rk, i| if (rk.col == c) {
            slot.* = .{ .key = i };
            break;
        };
        if (slot.* == .rest) try rest_cols.append(allocator, c);
    }
    // A function's value is not in the file, and comparing rows for DISTINCT
    // needs their values.
    const copy_out = cap == null and chunks.len > 0 and (computed.len > 0 or query.distinct or
        try narrowOutput(allocator, data, chunks[0].start, data.len, rest_cols.items, opts.delimiter));

    const num_threads = chunks.len;
    var failed = std.atomic.Value(bool).init(false); // set only by the entry sort
    const contexts = try allocator.alloc(SortWorkerContext, num_threads);
    defer allocator.free(contexts);
    const runs = try allocator.alloc(RowRun, num_threads);
    defer allocator.free(runs);
    const threads = try allocator.alloc(std.Thread, num_threads);
    defer allocator.free(threads);
    const late = try text_columns.WorkerLate.init(allocator, num_threads);
    defer late.deinit(allocator);
    var spawned: usize = 0;
    defer for (runs[0..spawned]) |*r| r.deinit(allocator);
    for (0..num_threads) |i| {
        runs[i] = .{
            .arena = std.heap.ArenaAllocator.init(allocator),
            .scratch = std.heap.ArenaAllocator.init(allocator),
            .keys = keys,
            .raw_keys = raw_keys,
            .output_indices = output_indices,
            .cap = cap,
            .copy_out = copy_out,
            .rest_cols = rest_cols.items,
            .computed = computed,
            .seen = if (query.distinct) DistinctRows.init(allocator) else null,
        };
        contexts[i] = SortWorkerContext{
            .data = data,
            .chunk = chunks[i],
            .query = query,
            .lower_header = lower_header,
            .where_column_idx = where_column_idx,
            .order_by_col_idx = 0, // for entries and top-K heaps, which a row sort has not
            .result = std.ArrayList(SortLine){},
            .allocator = allocator,
            .delimiter = opts.delimiter,
            .strict = opts.strict,
            .text_opts = late.opts(opts, i),
            .compact_failed = &failed,
            .num_workers = num_threads,
            .row_run = &runs[i],
        };
        threads[i] = std.Thread.spawn(.{}, sortWorkerThread, .{&contexts[i]}) catch |err| {
            for (threads[0..spawned]) |t| t.join();
            runs[i].deinit(allocator);
            return err;
        };
        spawned += 1;
    }
    for (threads) |t| t.join();
    for (contexts) |c| if (c.err) |e| return e;
    // After a worker with all the rows the query takes, the others' do not
    // count, nor where they started.
    for (runs, 0..) |*r, i| if (r.full()) {
        for (runs[i + 1 ..], contexts[i + 1 ..]) |*other, *c| {
            other.clear(allocator);
            c.stop = c.chunk.end;
        }
        break;
    };
    if (!try plan.acceptWorkers(contexts)) return error.ChunkRetry; // the deferred deinit frees the rows
    try late.finish(opts);

    const lists = try allocator.alloc([]const row_sort.Row, num_threads);
    defer allocator.free(lists);
    for (runs, lists) |r, *l| l.* = r.rows.items;

    const line_src = row_sort.LineSource{ .data = data, .output_indices = output_indices, .delimiter = opts.delimiter };
    const values_src = row_sort.ValuesSource{ .n = output_indices.len, .delimiter = opts.delimiter };
    const kept_src = row_sort.KeptSource{ .slots = slots, .keys = keys, .delimiter = opts.delimiter };
    const src = if (copy_out) kept_src.source() else if (cap == null) line_src.source() else values_src.source();
    if (query.distinct) {
        const row = try allocator.alloc([]const u8, output_indices.len);
        defer allocator.free(row);
        var key_text: row_sort.Row.KeyText = undefined;
        const seen = &runs[0].seen.?;
        for (runs[1..]) |*r| {
            r.seen.?.deinit();
            r.seen = null;
        }
        for (runs[1..], lists[1..]) |*r, *l| {
            var n: usize = 0;
            for (r.rows.items) |x| {
                if (copy_out) kept_src.values(x, row, &key_text);
                if (try seen.add(if (copy_out) row else x.values(row.len))) {
                    r.rows.items[n] = x;
                    n += 1;
                } else if (cap != null) RowRun.freeRow(allocator, x, keys, output_indices.len);
            }
            r.rows.shrinkRetainingCapacity(n);
            l.* = r.rows.items;
        }
    }
    try writer.flush(); // the header goes out before any row
    return row_sort.writeMergedRuns(allocator, lists, keys, src, .init(query.offset, query.limit), num_threads, output_file);
}

fn multiKeySortK(
    comptime K: usize,
    comptime W: usize,
    allocator: Allocator,
    query: parser.Query,
    data: []const u8,
    chunks: []const WorkChunk,
    plan: *csv.ChunkPlan,
    lower_header: []const []const u8,
    where_column_idx: ?usize,
    output_indices: []const usize,
    opts: options_mod.Options,
    writer: *csv.RecordWriter,
    output_file: std.fs.File,
    cols: []const usize,
    desc: []const bool,
) !void {
    const Entry = fast_sort.MultiKeyEntry(K, W);
    const num_threads = chunks.len;
    var failed = std.atomic.Value(bool).init(false);

    const contexts = try allocator.alloc(SortWorkerContext, num_threads);
    defer allocator.free(contexts);
    const threads = try allocator.alloc(std.Thread, num_threads);
    defer allocator.free(threads);

    const late = try text_columns.WorkerLate.init(allocator, num_threads);
    defer late.deinit(allocator);
    // Out-of-line records live until every row is written.
    const record_arenas = try allocator.alloc(RecordArena, if (W == out_of_line_words) num_threads else 0);
    defer allocator.free(record_arenas);
    for (record_arenas) |*a| a.* = .{ .arena = std.heap.ArenaAllocator.init(allocator) };
    defer for (record_arenas) |*a| a.arena.deinit();
    var spawned: usize = 0;
    defer for (contexts[0..spawned]) |*c| c.multi.deinit(allocator);
    for (0..num_threads) |i| {
        contexts[i] = SortWorkerContext{
            .data = data,
            .chunk = chunks[i],
            .query = query,
            .lower_header = lower_header,
            .where_column_idx = where_column_idx,
            .order_by_col_idx = cols[0],
            .result = std.ArrayList(SortLine){},
            .allocator = allocator,
            .delimiter = opts.delimiter,
            .strict = opts.strict,
            .text_opts = late.opts(opts, i),
            .compact_failed = &failed,
            .multi_cols = cols,
            .multi_desc = desc,
            .payload_words = W,
            .record_allocator = if (W == out_of_line_words) record_arenas[i].arena.allocator() else null,
            .output_indices = output_indices,
            .num_workers = num_threads,
            .multi_topk = topRows(query, max_top_rows),
        };
        threads[i] = std.Thread.spawn(.{}, sortWorkerThread, .{&contexts[i]}) catch |err| {
            failed.store(true, .monotonic); // stops the workers already running
            for (threads[0..spawned]) |t| t.join();
            return err;
        };
        spawned += 1;
    }
    for (threads) |t| t.join();

    for (contexts) |c| if (c.err) |e| return e;
    if (failed.load(.monotonic)) return error.MultiKeyFallback;
    if (!try plan.acceptWorkers(contexts)) return error.ChunkRetry; // the deferred deinit frees the runs
    try late.finish(opts);

    var total: usize = 0;
    for (contexts) |c| total += c.multi.items.len / (K + 1 + W);

    var runs_list: std.ArrayListUnmanaged([]const Entry) = .{};
    defer runs_list.deinit(allocator);
    for (contexts) |c| {
        const items = multiEntries(Entry, c.multi.items);
        // A one-key worker sorted its run in pieces; each is a run here,
        // in order, so the merge stays in file order.
        const pieces = if (K == 1) radixPieces(items.len, num_threads) else 1;
        for (0..pieces) |p| try runs_list.append(allocator, items[p * items.len / pieces .. (p + 1) * items.len / pieces]);
    }
    const runs = runs_list.items;

    const window = row_sort.Window.init(query.offset, query.limit);
    if (topRows(query, max_top_rows) == null) {
        // Full sort: merge part by part straight into the output, so the
        // whole merged copy of the entries is never built.
        try writer.flush(); // the header goes out before any row
        return writeMergedParallel(Entry, allocator, runs, total, window, data, output_indices, num_threads, opts.delimiter, output_file);
    }

    const merged = try allocator.alloc(Entry, total);
    defer allocator.free(merged);
    try fast_sort.mergeSortedRunsMulti(Entry, allocator, runs, merged, num_threads);
    for (contexts) |*c| {
        c.multi.deinit(allocator);
        c.multi = .{};
    }

    const from, const to = window.within(0, total);
    const lines = try allocator.alloc([]const u8, to - from);
    defer allocator.free(lines);
    for (merged[from..to], lines) |entry, *line| {
        const loc = entry.loc;
        line.* = data[loc >> 24 ..][0 .. loc & 0xFFFFFF];
    }
    try writeLines(allocator, data, lines, output_indices, opts.delimiter, writer);
}

fn sortWorkerThread(ctx: *SortWorkerContext) void {
    if (ctx.row_run) |run| if (run.cap == null) {
        // One allocation for the chunk's rows, sized from the lines in its
        // first MB, so the list is not copied as it grows.
        const chunk = ctx.data[ctx.chunk.start..ctx.chunk.end];
        const probe = chunk[0..@min(chunk.len, 1 << 20)];
        const lines = std.mem.count(u8, probe, "\n") + 1;
        const est = chunk.len / @max(1, probe.len / lines) * 9 / 8 + 64;
        run.rows.ensureTotalCapacity(ctx.allocator, est) catch {};
    };
    processSortChunk(ctx) catch |err| {
        ctx.err = err;
        return;
    };
    if (ctx.row_run) |run| {
        // Rows equal on every key keep file order in the chunk (seq).
        row_sort.Row.sort(run.keys, run.rows.items);
        return;
    }
    // Each worker sorts its own entries, so the sort runs on every core and
    // the caller only merges.
    if (ctx.multi_cols.len > 0 and !ctx.compact_failed.load(.monotonic)) {
        switch (ctx.multi_cols.len) {
            inline 1...max_multi_keys => |K| switch (ctx.payload_words) {
                inline 0, out_of_line_words, 2, 3, 4 => |W| {
                    const E = fast_sort.MultiKeyEntry(K, W);
                    const items = multiEntries(E, ctx.multi.items);
                    if (K == 1) {
                        // One key: radix is stable, so ties keep file order.
                        // The run is sorted in pieces that share one scratch
                        // array, a fraction of the run's size; the merge
                        // takes the pieces as runs of their own.
                        const pieces = radixPieces(items.len, ctx.num_workers);
                        const scratch = ctx.allocator.alloc(E, (items.len + pieces - 1) / pieces) catch |err| {
                            ctx.err = err;
                            return;
                        };
                        defer ctx.allocator.free(scratch);
                        for (0..pieces) |p| {
                            fast_sort.radixSortFirstKeyScratch(E, items[p * items.len / pieces .. (p + 1) * items.len / pieces], scratch);
                        }
                    } else {
                        std.sort.pdq(E, items, {}, E.lessThanThenLoc);
                    }
                },
                else => unreachable,
            },
            else => unreachable,
        }
    }
}

/// Row `a` sorts before row `b`: keys, then file location.
fn multiRowLess(a: []const u64, b: []const u64) bool {
    return std.mem.order(u64, a, b) == .lt;
}

/// Offer `row` to a max-heap of up to `cap` rows of `row.len` u64s each,
/// stored flat in `heap`, worst row first. Rows come in file order, so a
/// row that ties the worst on every key is later in the file and loses,
/// as a stable sort would order it.
fn multiHeapOffer(allocator: Allocator, heap: *std.ArrayListUnmanaged(u64), row: []const u64, cap: usize) !void {
    const s = row.len;
    const items = heap;
    if (items.items.len < cap * s) {
        try items.appendSlice(allocator, row);
        var i = items.items.len / s - 1;
        while (i > 0) {
            const p = (i - 1) / 2;
            if (!multiRowLess(items.items[p * s ..][0..s], items.items[i * s ..][0..s])) break;
            multiSwap(items.items, p, i, s);
            i = p;
        }
        return;
    }
    if (!multiRowLess(row, items.items[0..s])) return;
    @memcpy(items.items[0..s], row);
    const n = cap;
    var i: usize = 0;
    while (true) {
        const l = 2 * i + 1;
        if (l >= n) break;
        var big = l;
        const r = l + 1;
        if (r < n and multiRowLess(items.items[l * s ..][0..s], items.items[r * s ..][0..s])) big = r;
        if (!multiRowLess(items.items[i * s ..][0..s], items.items[big * s ..][0..s])) break;
        multiSwap(items.items, i, big, s);
        i = big;
    }
}

fn multiSwap(flat: []u64, a: usize, b: usize, s: usize) void {
    for (0..s) |k| std.mem.swap(u64, &flat[a * s + k], &flat[b * s + k]);
}

/// Most ORDER BY keys the parallel multi-column sort takes. More keys run
/// on the sequential engine.
const max_multi_keys = 4;

fn multiEntries(comptime E: type, flat: []u64) []E {
    return @alignCast(std.mem.bytesAsSlice(E, std.mem.sliceAsBytes(flat)));
}

/// Pieces a worker sorts its one-key run in (see sortWorkerThread). Each
/// piece is a run of the merge, which takes up to 256.
fn radixPieces(len: usize, num_workers: usize) usize {
    // Tests use small files, so pieces start far sooner there.
    const min_len: usize = if (builtin.is_test) 4096 else 1 << 20;
    if (len < min_len) return 1;
    return @max(1, @min(4, 256 / num_workers));
}

/// Most payload words an entry carries.
const max_payload_words = 4;

/// Payload words of an entry whose output record is kept out of line
/// (RecordCopier): one word, the record's address and length.
const out_of_line_words = 1;

/// Out-of-line payload: each row's output record, as the output step would
/// write it from the file (OutputWorker.format: the fields unescaped, then
/// csv.appendCsvRecord), is copied to its worker's records, and the entry's
/// one payload word locates the copy. A sort whose records do not fit
/// inline then still gives the file's pages back as it scans.
const RecordCopier = struct {
    /// The word of a record that is not copied: the output step formats
    /// its row from the file.
    const none: u64 = len_none;
    const len_none: u64 = 0xFFFF;

    /// Copies the record of the row `line` split into `fields` to
    /// `records`, written once at its exact length (fieldLen), and returns
    /// its word: the address above the low 16 bits, the length in them. A
    /// record of len_none bytes or more, or one at an address that does
    /// not fit 48 bits, is not copied (none).
    ///
    /// Not inlined: processSortChunk's loop serves every sort, and with
    /// this inlined into it a text-key sort that never copies ran 15%
    /// slower (id, city ORDER BY city: 1.42 s -> 1.66 s on 14M rows).
    noinline fn copy(records: Allocator, line: []const u8, fields: []const []const u8, output_indices: []const usize, delimiter: u8) !u64 {
        const n = output_indices.len;
        var len: usize = n -| 1;
        for (output_indices) |idx| len += fieldLen(line, fieldAt(fields, idx), delimiter, n);
        if (len >= len_none) return none;
        const rec = try records.alloc(u8, len);
        const addr: u64 = @intFromPtr(rec.ptr);
        if (addr >> 48 != 0) return none;
        var at: usize = 0;
        for (output_indices, 0..) |idx, j| {
            if (j > 0) {
                rec[at] = delimiter;
                at += 1;
            }
            at += putField(rec[at..], line, fieldAt(fields, idx), delimiter, n);
        }
        std.debug.assert(at == len);
        return addr << 16 | len;
    }

    fn fieldAt(fields: []const []const u8, idx: usize) []const u8 {
        return if (idx < fields.len) fields[idx] else "";
    }

    /// Whether `f`, as split from `line`, is a quoted field holding a ""
    /// pair: the one case simd.unescapeQuotedField changes. Unescaped it
    /// holds a quote, so it is written quoted, its quotes doubled again:
    /// `f` itself between quotes.
    fn escaped(line: []const u8, f: []const u8) bool {
        if (f.len < 2) return false;
        const b = @intFromPtr(line.ptr);
        const at = @intFromPtr(f.ptr);
        if (at <= b or at > b + line.len) return false;
        return line[at - b - 1] == '"' and simd.hasDoubledQuote(f);
    }

    /// The bytes appendCsvRecord writes for the field `f` unescaped.
    fn fieldLen(line: []const u8, f: []const u8, delimiter: u8, n: usize) usize {
        if (escaped(line, f)) return f.len + 2;
        if (!csv.fieldNeedsQuotes(f, delimiter, n)) return f.len;
        return f.len + 2 + std.mem.count(u8, f, "\"");
    }

    /// Writes those bytes to `out` and returns how many.
    fn putField(out: []u8, line: []const u8, f: []const u8, delimiter: u8, n: usize) usize {
        if (escaped(line, f)) {
            out[0] = '"';
            @memcpy(out[1..][0..f.len], f);
            out[f.len + 1] = '"';
            return f.len + 2;
        }
        if (!csv.fieldNeedsQuotes(f, delimiter, n)) {
            @memcpy(out[0..f.len], f);
            return f.len;
        }
        var k: usize = 0;
        out[k] = '"';
        k += 1;
        for (f) |c| {
            if (c == '"') {
                out[k] = '"';
                k += 1;
            }
            out[k] = c;
            k += 1;
        }
        out[k] = '"';
        return k + 1;
    }

    /// The record a word locates, or null for none.
    fn record(word: u64) ?[]const u8 {
        const len = word & len_none;
        if (len == len_none) return null;
        const ptr: [*]const u8 = @ptrFromInt(@as(usize, @intCast(word >> 16)));
        return ptr[0..@intCast(len)];
    }
};

/// One worker's out-of-line records. Every worker bumps its arena on every
/// row, so each sits on cache lines of its own: side by side they made the
/// scan about twice as slow.
const RecordArena = struct {
    arena: std.heap.ArenaAllocator align(std.atomic.cache_line),
};

/// The output record of a row, as appendCsvRecord would write it without
/// its newline, into `out` when it fits and no field needs quoting.
/// Returns its length, or null. `fields` are the row's fields as the
/// splitter returns them: a quoted field without its quotes, and with any
/// "" pair still doubled, so such a field holds a quote and is refused.
fn formatInline(out: []u8, fields: []const []const u8, output_indices: []const usize, delimiter: u8) ?usize {
    var n: usize = 0;
    for (output_indices, 0..) |idx, j| {
        const f = if (idx < fields.len) fields[idx] else "";
        if (j > 0) {
            if (n >= out.len) return null;
            out[n] = delimiter;
            n += 1;
        }
        if (f.len > out.len - n) return null;
        if (csv.fieldNeedsQuotes(f, delimiter, output_indices.len)) return null;
        @memcpy(out[n..][0..f.len], f);
        n += f.len;
    }
    return n;
}

/// Payload words: the record bytes, and in the last byte their length, or
/// payload_none when the output step must format the row from the file.
fn fillPayload(words: []u64, fields: []const []const u8, output_indices: []const usize, delimiter: u8) void {
    const bytes = std.mem.sliceAsBytes(words);
    const len = formatInline(bytes[0 .. bytes.len - 1], fields, output_indices, delimiter);
    bytes[bytes.len - 1] = if (len) |l| @intCast(l) else payload_none;
}

const payload_none: u8 = 0xFF;

/// Rows sampled at evenly spaced points of the file (not only at its start,
/// where values such as row ids are shorter than further on), up to 256 at
/// each point, without their line ends.
const SampleRows = struct {
    data: []const u8,
    start: usize,
    end: usize,
    delimiter: u8,
    point: usize = 0,
    pos: usize = 0,
    taken: usize = 0,

    const points = 16;

    fn next(self: *SampleRows) ?[]const u8 {
        while (self.point < points) {
            if (self.taken == 0 and self.pos == 0) {
                var pos = self.start + (self.end - self.start) / points * self.point;
                // Start at a record boundary, except at the very start.
                if (self.point > 0) pos = (csv.findRecordEnd(self.data, pos, self.delimiter) orelse self.end) + 1;
                self.pos = pos;
            }
            while (self.pos < self.end and self.taken < 256) {
                const rec_end = csv.findRecordEnd(self.data, self.pos, self.delimiter) orelse self.end;
                var line = self.data[self.pos..@min(rec_end, self.end)];
                self.pos = rec_end + 1;
                if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
                if (line.len == 0) continue;
                self.taken += 1;
                return line;
            }
            self.point += 1;
            self.pos = 0;
            self.taken = 0;
        }
        return null;
    }
};

/// Give the text keys codes fitted to sampled rows' values. Allocated from `a`.
fn fitTextCodes(a: Allocator, keys: []row_sort.Key, computed: []const scalar.ScalarSpec, data: []const u8, start: usize, delimiter: u8) !void {
    const any = for (keys) |k| {
        if (k.text) break true;
    } else false;
    if (!any) return;
    var splitter = simd.FieldSplitter.init(a);
    const values = try a.alloc(std.ArrayListUnmanaged([]const u8), keys.len);
    @memset(values, .empty);
    var sample = SampleRows{ .data = data, .start = start, .end = data.len, .delimiter = delimiter };
    while (sample.next()) |line| {
        const fields = try splitter.split(line, delimiter);
        for (keys, values) |k, *v| {
            if (k.text) try v.append(a, rowValue(computed, fields, k.col_idx, a));
        }
    }
    for (keys, values) |*k, v| if (k.text) {
        const code = try a.create(TextCode);
        code.* = try TextCode.fit(a, v.items);
        k.code = code;
    };
}

/// Whether sampled rows' output values that are not keys (`rest_cols`;
/// the keys are kept anyway) take at most half the bytes of their lines,
/// so a full sort keeps them (RowRun.copy_out) and gives the mapped file
/// back as it scans: a narrow SELECT then holds far less than the file,
/// where a wide one would hold about as much again.
pub fn narrowOutput(allocator: Allocator, data: []const u8, start: usize, end: usize, rest_cols: []const usize, delimiter: u8) !bool {
    var splitter = simd.FieldSplitter.init(allocator);
    defer splitter.deinit();
    var sample = SampleRows{ .data = data, .start = start, .end = end, .delimiter = delimiter };
    var line_bytes: usize = 0;
    var out_bytes: usize = 0;
    while (sample.next()) |line| {
        const fields = try splitter.split(line, delimiter);
        line_bytes += line.len + 1;
        out_bytes += 4 * rest_cols.len + 4; // their lengths and their total
        for (rest_cols) |c| {
            if (c < fields.len) out_bytes += fields[c].len;
        }
    }
    return line_bytes > 0 and out_bytes * 2 <= line_bytes;
}

/// Payload words for a query: the fewest (2, 3 or 4) that hold nearly
/// every sampled row's output record (SampleRows). Failing that,
/// out_of_line_words when the records with their word take at most half
/// the bytes of their lines, so copying them (RecordCopier) holds far less
/// than the file they let go of; else 0, and the output step reads the
/// rows from the file. Each word less is 8 bytes less per row.
fn choosePayloadWords(allocator: Allocator, data: []const u8, start: usize, end: usize, output_indices: []const usize, delimiter: u8) !usize {
    var splitter = simd.FieldSplitter.init(allocator);
    defer splitter.deinit();
    var buf: [max_payload_words * 8]u8 = undefined;
    var rows: usize = 0;
    var fit = [_]usize{0} ** (max_payload_words + 1); // fit[w]: within w words
    var line_bytes: usize = 0;
    var copy_bytes: usize = 0;
    var sample = SampleRows{ .data = data, .start = start, .end = end, .delimiter = delimiter };
    while (sample.next()) |line| {
        rows += 1;
        const fields = try splitter.split(line, delimiter);
        if (formatInline(buf[0 .. max_payload_words * 8 - 1], fields, output_indices, delimiter)) |n| {
            for (2..max_payload_words + 1) |w| {
                if (n <= w * 8 - 1) fit[w] += 1;
            }
        }
        line_bytes += line.len + 1;
        // The record (a field as split keeps its "" pairs, so quoting
        // adds its two quotes) and the entry's word.
        copy_bytes += 8 + output_indices.len;
        for (output_indices) |idx| {
            const f = if (idx < fields.len) fields[idx] else "";
            copy_bytes += f.len + @as(usize, if (csv.fieldNeedsQuotes(f, delimiter, output_indices.len)) 2 else 0);
        }
    }
    if (rows == 0) return 0;
    for (2..max_payload_words + 1) |w| {
        if (fit[w] * 100 >= rows * 95) return w;
    }
    return if (copy_bytes * 2 <= line_bytes) out_of_line_words else 0;
}

/// ORDER BY worker: collects {sort_key, raw_line} with zero per-row allocations
fn processSortChunk(ctx: *SortWorkerContext) !void {
    const chunk_data = ctx.data[ctx.chunk.start..ctx.chunk.end];
    const order_col = ctx.order_by_col_idx;
    ctx.stop = ctx.chunk.end;

    // Scratch arena for transient doubled-quote unescaping (WHERE-filter
    // only — see the sort-key comment below for why that one is separate).
    var unescape_arena = std.heap.ArenaAllocator.init(ctx.allocator);
    defer unescape_arena.deinit();
    var splitter = simd.FieldSplitter.init(ctx.allocator);
    defer splitter.deinit();
    var eval_wide: std.ArrayListUnmanaged([]const u8) = .{};
    defer eval_wide.deinit(ctx.allocator);

    // A full sort writes its rows from the file afterwards, so only a
    // LIMIT's top-K, or rows that keep their output (copy_out, or entries
    // with payload words), give its pages back as they go. An entry whose
    // output did not fit its payload reads its line again from the page
    // cache: released pages read the same (file_map.Releaser).
    const copies = if (ctx.row_run) |run| run.copy_out else ctx.payload_words > 0;
    var release = file_map.Releaser.init(if (ctx.query.limit >= 0 or copies) ctx.data else &.{}, ctx.chunk.start);

    var line_start: usize = 0;
    while (line_start < chunk_data.len) {
        release.at(chunk_data.ptr + line_start);
        // One fused pass finds the record end and every delimiter (#139), as
        // the plain scan path does. Before, findRecordEnd scanned each line
        // for its newline and for a quote, then parseCSVFieldsStatic scanned
        // it for a quote again and for delimiters: about 60% of a top-K
        // ORDER BY. The scan is quote-aware, so a record with quotes uses its
        // result too; only its quoted fields need unwrapping
        // (fieldsFromPositions). It used to be scanned again by findRecordEnd
        // and then by the splitter.
        var field_buf: [256][]const u8 = undefined;
        var comma_positions: [256]usize = undefined;
        const fused = simd.scanRecordFused(chunk_data, line_start, ctx.delimiter, &comma_positions);
        // A record that runs past the chunk means the next chunk did not
        // start at a record; record where this one began.
        if (fused.end == null) ctx.stop = ctx.chunk.start + line_start;
        const line_end = (fused.end orelse chunk_data.len) - line_start;

        var line = chunk_data[line_start..][0..line_end];
        if (line.len > 0 and line[line.len - 1] == '\r') {
            line = line[0 .. line.len - 1];
        }

        // A blank line splits into one empty field below: a row only when
        // the file has one column (csv.blankLineIsRow).
        if (line.len > 0 or csv.blankLineIsRow(ctx.lower_header.len)) {
            const fields: [][]const u8 = if (fused.comma_count == comma_positions.len)
                // All 256 position slots filled means 256 or more
                // delimiters: the row goes to the splitter's growable list.
                try splitter.splitWide(line, ctx.delimiter)
            else if (fused.had_quote)
                simd.fieldsFromPositions(line, line_start, comma_positions[0..fused.comma_count], &field_buf)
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
                simd.unescapeSplitFields(unescape_arena.allocator(), line, eval_buf);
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
                                    .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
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
            if (ctx.row_run) |run| {
                try run.add(ctx, line, fields);
                if (run.full()) {
                    ctx.stop = ctx.chunk.end;
                    return;
                }
                line_start += line_end + 1;
                continue;
            }
            if (ctx.multi_cols.len > 0) {
                // Same rule as compact mode below, for every key.
                const offset = @intFromPtr(line.ptr) - @intFromPtr(ctx.data.ptr);
                if (offset >= fast_sort.CompactEntry.max_offset or line.len >= fast_sort.CompactEntry.max_len) {
                    ctx.compact_failed.store(true, .monotonic);
                    return;
                }
                const stride = ctx.multi_cols.len + 1 + ctx.payload_words;
                var row: [max_multi_keys + 1 + max_payload_words]u64 = undefined;
                var rejected = false;
                for (ctx.multi_cols, ctx.multi_desc, 0..) |col, desc, ki| {
                    const raw = if (col < field_count) fields[col] else "";
                    // Recorded for the coordinator (WorkerLate); a value that
                    // is not a number falls back just below.
                    _ = text_columns.lateText(ctx.text_opts, ctx.text_opts.text_scope, col, raw);
                    const value: ?f64 = if (simd.hasDoubledQuote(raw))
                        null
                    else
                        simd.sortNumber(raw);
                    if (value == null or std.math.isNan(value.?)) {
                        ctx.compact_failed.store(true, .monotonic);
                        return;
                    }
                    row[ki] = if (ctx.multi_cols.len == 1)
                        fast_sort.firstKeyValue(value.?, desc)
                    else
                        fast_sort.multiKeyValue(value.?, desc);
                    // A full heap's worst row beats this one on the first
                    // key: the other keys cannot change that. They are
                    // still parsed when this key is the last one checked.
                    if (ki == 0) if (ctx.multi_topk) |cap| {
                        if (cap == 0 or (ctx.multi.items.len == cap * stride and row[0] > ctx.multi.items[0])) {
                            rejected = true;
                        }
                    };
                }
                row[ctx.multi_cols.len] = (@as(u64, offset) << 24) | @as(u64, line.len);
                if (rejected) {} else if (ctx.record_allocator) |records| {
                    row[ctx.multi_cols.len + 1] = try RecordCopier.copy(records, line, fields, ctx.output_indices, ctx.delimiter);
                } else if (ctx.payload_words > 0) {
                    fillPayload(row[ctx.multi_cols.len + 1 ..][0..ctx.payload_words], fields, ctx.output_indices, ctx.delimiter);
                }
                if (!rejected) {
                    if (ctx.multi_topk) |cap| {
                        try multiHeapOffer(ctx.allocator, &ctx.multi, row[0..stride], cap);
                    } else {
                        try ctx.multi.appendSlice(ctx.allocator, row[0..stride]);
                    }
                }
                if (ctx.multi.items.len % 65536 < ctx.multi_cols.len + 1 and ctx.compact_failed.load(.monotonic)) return;
                line_start += line_end + 1;
                continue;
            }
            // Extract sort key and pre-parse numeric value — zero per-row allocation
            // in the common case. Unescape via the key arena (not the per-row
            // unescape_arena above) when needed, since this value is stored in
            // ctx.result and must outlive this iteration (issue #107).
            const raw_sort_key = if (order_col < field_count) fields[order_col] else "";
            const sort_key = simd.unescapeQuotedField(ctx.key_allocator.?, line, raw_sort_key);
            if (!ctx.order_text and text_columns.lateText(ctx.text_opts, ctx.text_opts.text_scope, order_col, sort_key)) return error.LateTextColumn;
            const numeric_key = if (ctx.order_text) std.math.nan(f64) else simd.sortNumber(sort_key);
            if (ctx.topk) |*heap| {
                // Same comparator the global heap_topk strategy uses, so
                // pushing the limit down selects the same rows it would.
                heap.insert(fast_sort.makeSortKey(numeric_key, sort_key, line, ctx.null_key));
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

/// A scan written as it is made: the input is
/// cut into pieces of about `piece` bytes (8 MB), workers render them in order of
/// piece and give the piece's mapped pages back as soon as it is rendered
/// (file_map.releaseRange), and this thread writes each one once those
/// before it are out, then frees it. Workers stay at most `window` pieces
/// ahead, so the output held is a few pieces, not the whole result as when
/// each worker kept its chunk's.
///
/// The pages went back only once a piece was written. A worker slowed by
/// other processes then held up the pieces after its own, each with its
/// output and its pages, up to the window: `SELECT * WHERE price > 900` on
/// a 1 GB file peaked at 71-91 MB alone and at up to 194 MB on a busy
/// machine. With the pages given back at once and a window of two pieces a
/// thread (it was four), it peaks at 69-72 MB alone and 71-85 MB with two
/// of four CPUs busy.
///
/// A planned start is a guess (csv.ChunkPlan) that can sit inside a quoted
/// field: each piece is checked against where the one before it really
/// ended, before it is written. At the first that did not start or end on
/// that record boundary, streaming stops and the rest of the file runs as
/// the unstreamed scan runs, in one chunk per worker checked and run again
/// until every hand-off holds (finishScan). A file whose quoted fields hold
/// newlines can miss on most pieces, and running each again here, one at a
/// time, took three times as long.
///
/// With a LIMIT, the piece that holds its last row is rendered again up to
/// that row, and nothing after it is written. With DISTINCT, workers also
/// hash each row, and this thread drops those written before (WrittenRows),
/// so the rows stay in file order.
fn streamScan(
    allocator: Allocator,
    data: []const u8,
    data_start: usize,
    num_threads: usize,
    template: WorkerContext,
    json: bool,
    output_file: std.fs.File,
) !void {
    const piece: usize = 8 << 20;
    const n = std.math.clamp((data.len - data_start) / piece, num_threads, 1 << 16);
    var plan = try csv.ChunkPlan.init(allocator, data, data_start, n, template.delimiter);
    defer plan.deinit();

    const Stream = struct {
        slots: []WorkerContext,
        done: []bool,
        mutex: std.Thread.Mutex = .{},
        cond: std.Thread.Condition = .{},
        next: usize = 0,
        written: usize = 0,
        window: usize,
        failed: bool = false,

        fn work(st: *@This()) void {
            while (true) {
                st.mutex.lock();
                while (!st.failed and st.next < st.slots.len and st.next >= st.written + st.window) st.cond.wait(&st.mutex);
                if (st.failed or st.next >= st.slots.len) {
                    st.mutex.unlock();
                    return;
                }
                const i = st.next;
                st.next += 1;
                st.mutex.unlock();
                processChunk(&st.slots[i]) catch |e| {
                    st.slots[i].err = e;
                };
                // The output is rendered: the piece's pages are not read
                // again, unless the hand-off check finds it misplaced, and
                // then they read the same from the page cache.
                const c = &st.slots[i];
                file_map.releaseRange(c.data, c.chunk.start, @max(c.chunk.end, c.stop));
                st.mutex.lock();
                st.done[i] = true;
                if (st.slots[i].err != null) st.failed = true;
                st.cond.broadcast();
                st.mutex.unlock();
            }
        }
    };
    const slots = try allocator.alloc(WorkerContext, n);
    defer allocator.free(slots);
    const done = try allocator.alloc(bool, n);
    defer allocator.free(done);
    @memset(done, false);
    for (slots, 0..) |*c, i| {
        c.* = template;
        c.chunk = .{ .start = plan.start(i), .end = plan.end(i), .thread_id = i };
    }
    defer for (slots) |*c| c.deinit();
    var written: ?WrittenRows = if (template.query.distinct) try WrittenRows.init(allocator, template) else null;
    defer if (written) |*w| w.deinit();
    var st = Stream{ .slots = slots, .done = done, .window = 2 * num_threads };

    const threads = try allocator.alloc(std.Thread, num_threads);
    defer allocator.free(threads);
    var spawned: usize = 0;
    defer {
        st.mutex.lock();
        st.failed = true; // stops workers still waiting, after an error here
        st.cond.broadcast();
        st.mutex.unlock();
        for (threads[0..spawned]) |t| t.join();
    }
    for (threads) |*t| {
        t.* = try std.Thread.spawn(.{}, Stream.work, .{&st});
        spawned += 1;
    }

    var expected = data_start; // where the next piece must start
    var any = false;
    var left: usize = if (template.query.limit >= 0) @intCast(template.query.limit) else std.math.maxInt(usize);
    for (slots, 0..) |*c, k| {
        st.mutex.lock();
        while (!done[k]) st.cond.wait(&st.mutex);
        st.mutex.unlock();
        if (c.err) |e| return e;
        const end = c.chunk.end;
        const real_end = if (end >= data.len or c.stop == end)
            end
        else if (c.stop > end)
            c.stop
        else if (csv.findRecordEnd(data, c.stop, c.delimiter)) |nl| nl + 1 else data.len;
        if (c.chunk.start != expected or real_end != end) {
            // Stop the workers before the rest runs on all of them.
            st.mutex.lock();
            st.failed = true;
            st.cond.broadcast();
            st.mutex.unlock();
            for (threads[0..spawned]) |t| t.join();
            spawned = 0;
            try finishScan(allocator, data, expected, num_threads, template, json, any, left, if (written) |*w| w else null, output_file);
            return;
        }
        expected = end;
        if (written) |*w| try w.keepNew(c, left) else if (c.rows > left) try c.cutTo(left);
        left -= c.rows;
        const out = c.output_buf.items;
        if (out.len > 0) {
            if (json) try output_file.writeAll(if (any) ",\n" else "[\n");
            try output_file.writeAll(out);
            any = true;
        }
        c.output_buf.clearAndFree(allocator);
        c.marks.clearAndFree(allocator);
        if (left == 0) break;
        st.mutex.lock();
        st.written = k + 1;
        st.cond.broadcast();
        st.mutex.unlock();
    }
    if (json) try output_file.writeAll(if (any) "\n]\n" else "[]\n");
}

/// The rest of streamScan's file, from the record start `from`: one chunk
/// per worker, checked and run again until every hand-off holds
/// (csv.ChunkPlan.acceptWorkers), each chunk's output held until then.
/// `any_before`: JSON objects were already written. `limit`: rows to write.
fn finishScan(
    allocator: Allocator,
    data: []const u8,
    from: usize,
    num_threads: usize,
    template: WorkerContext,
    json: bool,
    any_before: bool,
    limit: usize,
    written: ?*WrittenRows,
    output_file: std.fs.File,
) !void {
    var plan = try csv.ChunkPlan.init(allocator, data, from, num_threads, template.delimiter);
    defer plan.deinit();
    const contexts = try allocator.alloc(WorkerContext, num_threads);
    defer allocator.free(contexts);
    for (contexts) |*c| c.* = template;
    defer for (contexts) |*c| c.deinit();
    const threads = try allocator.alloc(std.Thread, num_threads);
    defer allocator.free(threads);
    while (true) {
        for (contexts, 0..) |*c, i| {
            c.clear();
            c.err = null;
            c.chunk = .{ .start = plan.start(i), .end = plan.end(i), .thread_id = i };
        }
        var spawned: usize = 0;
        defer for (threads[0..spawned]) |t| t.join();
        for (contexts, threads) |*c, *t| {
            t.* = try std.Thread.spawn(.{}, workerThread, .{c});
            spawned += 1;
        }
        for (threads) |t| t.join();
        spawned = 0;
        for (contexts) |c| if (c.err) |e| return e;
        if (try plan.acceptWorkers(contexts)) break;
    }
    var any = any_before;
    var left = limit;
    for (contexts) |*c| {
        if (left == 0) break;
        if (written) |w| try w.keepNew(c, left) else if (c.rows > left) try c.cutTo(left);
        left -= c.rows;
        if (c.output_buf.items.len == 0) continue;
        if (json) try output_file.writeAll(if (any) ",\n" else "[\n");
        try output_file.writeAll(c.output_buf.items);
        any = true;
    }
    if (json) try output_file.writeAll(if (any) "\n]\n" else "[]\n");
}

fn workerThread(ctx: *WorkerContext) void {
    processChunk(ctx) catch |err| {
        ctx.err = err;
    };
}

/// Process a single CSV line: apply the WHERE filter, then serialize it.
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
/// The row a blank line stands for in a one-column file (csv.blankLineIsRow).
const blank_row = [_][]const u8{""};

/// A blank line: skipped, or with one column, a row whose value is empty.
fn processBlankLine(ctx: *WorkerContext) !void {
    if (csv.blankLineIsRow(ctx.lower_header.len)) try processFields(ctx, &blank_row);
}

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
                            .equal, .not_equal, .greater, .greater_equal, .less, .less_equal => parser.numMatch(comp.operator, val, threshold),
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

    if (ctx.rows == ctx.max_rows) return error.RowLimit;
    if (ctx.rows > 0) try ctx.output_buf.appendSlice(ctx.allocator, ctx.separator());
    ctx.rows += 1;
    if (ctx.computed.len > 0) _ = ctx.scratch.reset(.retain_capacity);
    const scratch = ctx.scratch.allocator();
    const out = ctx.output_buf.items.len;
    if (ctx.format == .csv) {
        for (ctx.output_indices, 0..) |idx, j| {
            if (j > 0) try ctx.output_buf.append(ctx.allocator, ctx.delimiter);
            const value = rowValue(ctx.computed, fields, idx, scratch);
            if (csv.fieldNeedsQuotes(value, ctx.delimiter, ctx.output_indices.len)) {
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
        try ctx.output_buf.append(ctx.allocator, '{');
        for (ctx.output_indices, 0..) |idx, j| {
            if (j > 0) try ctx.output_buf.append(ctx.allocator, ',');
            try ctx.output_buf.appendSlice(ctx.allocator, ctx.key_fragments[j]);
            const value = rowValue(ctx.computed, fields, idx, scratch);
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
    if (ctx.query.distinct) try ctx.marks.append(ctx.allocator, .{
        .hash = std.hash.Wyhash.hash(0, ctx.output_buf.items[out..]),
        .out = out,
        .at = ctx.line_at,
    });
}

fn processChunk(ctx: *WorkerContext) !void {
    var arena = std.heap.ArenaAllocator.init(ctx.allocator);
    defer arena.deinit();
    const arena_alloc = arena.allocator();

    var fields = try std.ArrayList([]const u8).initCapacity(arena_alloc, 20);
    var field_stk: [256][]const u8 = undefined;
    var splitter = simd.FieldSplitter.init(ctx.allocator);
    defer splitter.deinit();
    ctx.stop = ctx.chunk.end;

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
        // On Linux the chunk is read in place from the mapping: no copy
        // (engine.zig GbWorkerCtx.mapped). pread stays for macOS.
        var work: []const u8 = undefined;
        if (builtin.os.tag == .linux) {
            work = ctx.data[file_pos..ctx.chunk.end];
            file_pos = ctx.chunk.end;
        } else {
            const to_read = @min(IO_BUF, ctx.chunk.end - file_pos);
            const n = try std.posix.pread(file.handle, io_buf[0..to_read], @intCast(file_pos));
            if (n == 0) break;
            file_pos += n;
            work = io_buf[0..n];
        }

        // If a record was left incomplete at the end of the previous read
        // (no closing newline found yet), its quote state (open or not)
        // carries over — findRecordEnd assumes `start` is a genuine record
        // start with clean quote state, so searching io_buf alone here
        // would let an embedded delimiter inside a still-open quoted field
        // (opened before this buffer) get misread as a real one (same bug
        // class as #139, found in engine.zig's scalarAggWorkerScan and
        // fixed the same way there). Search the combined bytes from
        // position 0 instead so that assumption holds.
        if (seam_buf.items.len > 0) {
            combined_buf.clearRetainingCapacity();
            try combined_buf.appendSlice(arena_alloc, seam_buf.items);
            try combined_buf.appendSlice(arena_alloc, work);
            seam_buf.clearRetainingCapacity();
            work = combined_buf.items;
        }

        // Where `work` starts in the file.
        const work_at = file_pos - work.len;
        var scan: usize = 0;
        while (scan < work.len) {
            ctx.line_at = work_at + scan;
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
                // The scan is quote-aware: its end and delimiters hold for
                // a quoted record too, so only the fields need unwrapping.
                const nl = fused.end orelse {
                    try seam_buf.appendSlice(arena_alloc, work[scan..]);
                    break;
                };
                var line: []const u8 = work[scan..nl];
                if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
                const row_start = scan;
                scan = nl + 1;
                if (line.len == 0) {
                    try processBlankLine(ctx);
                    continue;
                }
                if (fused.comma_count == comma_positions.len) {
                    try processOneLine(ctx, arena_alloc, &fields, line);
                } else {
                    try processFields(ctx, try simd.fieldsFromPositionsUnescaped(line, row_start, comma_positions[0..fused.comma_count], &field_stk, arena_alloc));
                }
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
            if (content_end <= row_start) {
                try processBlankLine(ctx);
                continue;
            }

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
        ctx.stop = ctx.chunk.end - seam_buf.items.len;
        ctx.line_at = ctx.stop;
        var line: []const u8 = seam_buf.items;
        if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
        if (line.len > 0) try processOneLine(ctx, arena_alloc, &fields, line) else try processBlankLine(ctx);
    }
}

test "copiesVerbatim only accepts rows that formatting leaves as they are" {
    // Random rows from pieces with and without quotes, CRs, commas and
    // delimiters. Whenever copiesVerbatim says a row can be copied, the
    // usual path (split, unescape, csv.appendCsvRecord) must write exactly
    // the row and a newline. Rows it must turn down are also checked.
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0xC0B1);
    const r = prng.random();
    const pieces = [_][]const u8{ "a", "12.5", "", "x y", "\"q\"", "a\"b", "\r", ",", ";", "\t", "0123456789abcdefghij" };
    var field_buf: [16][]const u8 = undefined;
    var out: std.ArrayList(u8) = .{};
    defer out.deinit(allocator);
    var line: std.ArrayList(u8) = .{};
    defer line.deinit(allocator);
    var accepted: usize = 0;
    for ([_]u8{ ',', ';', '\t' }) |delim| {
        for (0..20_000) |_| {
            line.clearRetainingCapacity();
            const n_fields = r.intRangeAtMost(usize, 1, 6);
            for (0..n_fields) |f| {
                if (f > 0) try line.append(allocator, delim);
                for (0..r.intRangeAtMost(usize, 0, 2)) |_| try line.appendSlice(allocator, pieces[r.uintLessThan(usize, pieces.len)]);
            }
            const want_fields = r.intRangeAtMost(usize, 1, 6);
            if (!copiesVerbatim(line.items, delim, want_fields)) continue;
            accepted += 1;
            var arena = std.heap.ArenaAllocator.init(allocator);
            defer arena.deinit();
            const count = simd.parseCSVFieldsPrefix(line.items, field_buf[0..want_fields], delim);
            var row: [16][]const u8 = undefined;
            for (0..want_fields) |j| {
                var f: []const u8 = if (j < count) field_buf[j] else "";
                if (simd.hasDoubledQuote(f)) f = try simd.unescapeQuotes(arena.allocator(), f);
                row[j] = f;
            }
            out.clearRetainingCapacity();
            try csv.appendCsvRecord(&out, allocator, row[0..want_fields], delim);
            try std.testing.expectEqualStrings(line.items, out.items[0 .. out.items.len - 1]);
        }
    }
    try std.testing.expect(accepted > 1000);
    try std.testing.expect(!copiesVerbatim("a,\"b\",c", ',', 3));
    try std.testing.expect(!copiesVerbatim("a,b,c\r", ',', 3));
    try std.testing.expect(!copiesVerbatim("a;b,c;d", ';', 3));
    try std.testing.expect(!copiesVerbatim("a,b", ',', 3));
    try std.testing.expect(copiesVerbatim("a;b;c", ';', 3));
}

test "RecordCopier writes a record as the output step writes it from the file" {
    const a = std.testing.allocator;
    var records = std.heap.ArenaAllocator.init(a);
    defer records.deinit();
    var splitter = simd.FieldSplitter.init(a);
    defer splitter.deinit();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var want: std.ArrayList(u8) = .empty;
    defer want.deinit(a);
    const lines = [_][]const u8{
        "1,\"a \"\"q\"\" b, c\",x",
        "2,\"x,y\",\"line\nbreak\"",
        "3,,ab\"\"c",
        "4,\"plain\",\"\"",
        "5,\"\"\"\"\"\",tail",
        "6,short",
    };
    const outputs = [_][]const usize{ &.{ 1, 2 }, &.{ 2, 0, 1 }, &.{1}, &.{ 2, 9 } };
    for (lines) |line| {
        for (outputs) |out| {
            const fields = try splitter.split(line, ',');
            const word = try RecordCopier.copy(records.allocator(), line, fields, out, ',');
            // What OutputWorker.format writes for the row.
            const values = try scratch.allocator().alloc([]const u8, out.len);
            for (out, values) |idx, *v| v.* = if (idx < fields.len) fields[idx] else "";
            simd.unescapeSplitFields(scratch.allocator(), line, values);
            want.clearRetainingCapacity();
            try csv.appendCsvRecord(&want, a, values, ',');
            try std.testing.expectEqualStrings(want.items[0 .. want.items.len - 1], RecordCopier.record(word).?);
        }
    }
    // A lone empty field is written "" (csv.fieldNeedsQuotes).
    const one = try splitter.split("7,", ',');
    try std.testing.expectEqualStrings("\"\"", RecordCopier.record(try RecordCopier.copy(records.allocator(), "7,", one, &.{1}, ',')).?);
    // A record too long for its word is left to the output step.
    const long = try a.alloc(u8, RecordCopier.len_none);
    defer a.free(long);
    @memset(long, 'L');
    try std.testing.expectEqual(@as(?[]const u8, null), RecordCopier.record(try RecordCopier.copy(records.allocator(), long, &.{long}, &.{0}, ',')));
}
