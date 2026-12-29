//! The groups of a GROUP BY (and the values of a DISTINCT): one packed row
//! per distinct key, found through an open-addressing table of 8-byte slots.
//!
//! A row holds only what the query's aggregates keep, then the key's bytes:
//!
//!     [state][ends of all key columns but the last: u32 each][key length: u32][key]
//!
//! A `Row` points at the key length, so a key can be read without the layout.
//! Rows are written to 256 KiB chunks and never move, whatever the table's
//! slots do.
//!
//! A key's slot is its hash scaled to the table's size, so slots are in hash
//! order. The top bits of the hash also pick the key's shard, so walking a
//! worker's table slot by slot meets the shards one after another, and inside
//! a shard the rows go to rising slots. That is what makes `Shards.absorb`
//! cheap: one lock for a few hundred rows, with their memory asked for ahead.
const std = @import("std");
const file_map = @import("file_map.zig");
const fast_sort = @import("fast_sort.zig");
const TextCode = @import("text_code.zig").TextCode;
const Allocator = std.mem.Allocator;

/// A group. Points at its key length; see the file comment.
pub const Row = [*]align(4) u8;

pub fn keyOf(row: Row) []const u8 {
    const len = @as(*const u32, @ptrCast(row)).*;
    return row[4..][0..len];
}

/// What the rows of one query look like.
pub const Layout = struct {
    /// A new row's state. Its length is a multiple of 4.
    initial: []const u8,
    /// Key columns. A key is their values with a NUL between each two.
    key_cols: usize,
    /// No state points to memory of its own: a row can be copied as it is.
    flat: bool = false,

    fn head(self: Layout) usize {
        return self.initial.len + 4 * (self.key_cols -| 1);
    }

    /// The part of the row's state that starts at `off`.
    pub inline fn state(self: Layout, comptime T: type, row: Row, off: usize) *align(4) T {
        return @ptrCast(@alignCast(row - self.head() + off));
    }

    /// Where the row's key columns but the last end.
    pub fn ends(self: Layout, row: Row) []u32 {
        const n = self.key_cols -| 1;
        return @as([*]u32, @ptrCast(@alignCast(row - 4 * n)))[0..n];
    }

    /// The value of key column `i`.
    pub fn keyCol(self: Layout, row: Row, i: usize) []const u8 {
        const key = keyOf(row);
        const e = self.ends(row);
        const from = if (i == 0) 0 else e[i - 1] + 1;
        return key[from..if (i == e.len) key.len else e[i]];
    }

    /// Bytes of a row with a key of `key_len`.
    fn rowLen(self: Layout, key_len: usize) usize {
        return self.head() + std.mem.alignForward(usize, 4 + key_len, 4);
    }
};

/// The 32 bits a table knows a key by.
pub fn tagOf(key: []const u8) u32 {
    return @truncate(std.hash.Wyhash.hash(0, key) >> 32);
}

pub const Found = struct { row: Row, is_new: bool };

pub const Table = struct {
    layout: Layout,
    gpa: Allocator,
    /// Backs the chunks and the larger slot arrays, so that what is freed
    /// goes back to the system and not to a heap that keeps it.
    pages: Allocator,
    slots: []Slot = &.{},
    count: usize = 0,
    /// The most rows the slots take before the table grows.
    limit: usize = 0,
    chunks: std.ArrayListUnmanaged(Chunk) = .empty,
    /// The chunk new rows go to.
    open: usize = 0,
    /// Every key of the table has the same top `shard_bits` bits in its tag.
    shard_bits: u5 = 0,
    /// For states that point to memory of their own (a set, a list).
    arena: std.heap.ArenaAllocator,

    /// `ref` is the row's chunk (high half) and its place there in 4-byte
    /// units. 0 is an empty slot: no row is at the start of the first chunk.
    const Slot = packed struct(u64) { ref: u32 = 0, tag: u32 = 0 };
    const Chunk = struct { mem: []align(4) u8, used: usize };

    const chunk_len = 1 << 18; // 2^16 units
    const min_slots = 64;

    pub fn init(gpa: Allocator, pages: Allocator, layout: Layout) Table {
        std.debug.assert(layout.initial.len % 4 == 0);
        return .{ .layout = layout, .gpa = gpa, .pages = pages, .arena = std.heap.ArenaAllocator.init(gpa) };
    }

    pub fn deinit(self: *Table) void {
        self.freeSlots();
        for (self.chunks.items) |c| self.pages.free(c.mem);
        self.chunks.deinit(self.gpa);
        self.arena.deinit();
    }

    fn slotAllocator(self: *const Table, n: usize) Allocator {
        return if (n * @sizeOf(Slot) >= 1 << 16) self.pages else self.gpa;
    }

    /// Give the slots back once no more keys are looked up. The rows stay.
    pub fn freeSlots(self: *Table) void {
        if (self.slots.len > 0) self.slotAllocator(self.slots.len).free(self.slots);
        self.slots = &.{};
        self.limit = 0;
    }

    /// Drop every row, keeping the memory for the next ones.
    pub fn clear(self: *Table) void {
        @memset(self.slots, .{});
        self.count = 0;
        self.open = 0;
        var i: usize = 0;
        while (i < self.chunks.items.len) {
            if (self.chunks.items[i].mem.len == chunk_len) {
                self.chunks.items[i].used = 0;
                i += 1;
            } else self.pages.free(self.chunks.swapRemove(i).mem);
        }
        _ = self.arena.reset(.retain_capacity);
    }

    /// The slot a tag's search starts at: the tag, without the bits all keys
    /// share, scaled to the number of slots.
    inline fn home(self: *const Table, tag: u32) usize {
        return @intCast((@as(u64, tag << self.shard_bits) * self.slots.len) >> 32);
    }

    inline fn rowAt(self: *const Table, ref: u32) Row {
        return @alignCast(self.chunks.items[ref >> 16].mem.ptr + 4 * @as(usize, ref & 0xffff));
    }

    /// Make room for `n` more rows.
    pub fn reserve(self: *Table, n: usize) !void {
        const want = self.count + n;
        if (want <= self.limit) return;
        // Full at 4/5, and half as large again each time: a third of the slots
        // are empty on average, where doubling a table full at 4/5 leaves more.
        var len = @max(min_slots, self.slots.len + self.slots.len / 2);
        while (len / 5 * 4 < want) len += len / 2;
        const new = try self.slotAllocator(len).alloc(Slot, len);
        file_map.hugePages(std.mem.sliceAsBytes(new));
        @memset(new, .{});
        const old = self.slots;
        self.slots = new;
        self.limit = len / 5 * 4;
        for (old) |s| {
            if (s.ref == 0) continue;
            var i = self.home(s.tag);
            while (new[i].ref != 0) i = if (i + 1 == len) 0 else i + 1;
            new[i] = s;
        }
        if (old.len > 0) self.slotAllocator(old.len).free(old);
    }

    /// The row of `key`, added with the layout's initial state if there is
    /// none. `ends` are where its columns but the last end.
    pub fn getOrPut(self: *Table, tag: u32, key: []const u8, ends: []const u32) !Found {
        const i = switch (try self.find(tag, key)) {
            .row => |row| return .{ .row = row, .is_new = false },
            .slot => |i| i,
        };
        if (key.len > std.math.maxInt(u32)) return error.KeyTooLong;
        const row = try self.addRow(i, tag, self.layout.rowLen(key.len));
        @memcpy((row - self.layout.head())[0..self.layout.initial.len], self.layout.initial);
        @memcpy(self.layout.ends(row), ends);
        @as(*u32, @ptrCast(row)).* = @intCast(key.len);
        @memcpy(row[4..][0..key.len], key);
        return .{ .row = row, .is_new = true };
    }

    /// The row of `key`, or the empty slot it would have.
    inline fn find(self: *Table, tag: u32, key: []const u8) !union(enum) { row: Row, slot: usize } {
        if (self.count == self.limit) try self.reserve(1);
        var i = self.home(tag);
        while (self.slots[i].ref != 0) : (i = if (i + 1 == self.slots.len) 0 else i + 1) {
            if (self.slots[i].tag != tag) continue;
            const row = self.rowAt(self.slots[i].ref);
            if (std.mem.eql(u8, keyOf(row), key)) return .{ .row = row };
        }
        return .{ .slot = i };
    }

    /// A new row of `n` bytes, to be filled in, for empty slot `i`.
    fn addRow(self: *Table, i: usize, tag: u32, n: usize) !Row {
        const at = try self.space(n);
        const chunk = &self.chunks.items[at];
        const start = chunk.used + self.layout.head();
        chunk.used += n;
        self.slots[i] = .{ .ref = @intCast(at << 16 | start / 4), .tag = tag };
        self.count += 1;
        return @alignCast(chunk.mem.ptr + start);
    }

    /// The chunk that has `n` bytes free.
    fn space(self: *Table, n: usize) !usize {
        if (self.chunks.items.len == 0) try self.addChunk(chunk_len, 4);
        if (self.open == 0 and self.chunks.items[0].used == 0) self.chunks.items[0].used = 4;
        if (self.chunks.items[self.open].used + n <= chunk_len) return self.open;
        // A row that no chunk can hold gets one of its own size.
        if (n > chunk_len) {
            try self.addChunk(n, 0);
            return self.chunks.items.len - 1;
        }
        var next = self.open + 1;
        while (next < self.chunks.items.len and self.chunks.items[next].used > 0) next += 1;
        if (next == self.chunks.items.len) try self.addChunk(chunk_len, 0);
        self.open = next;
        return next;
    }

    fn addChunk(self: *Table, len: usize, used: usize) !void {
        if (self.chunks.items.len > std.math.maxInt(u16)) return error.OutOfMemory; // 16 GB of rows
        try self.chunks.ensureUnusedCapacity(self.gpa, 1);
        self.chunks.appendAssumeCapacity(.{ .mem = try self.pages.alignedAlloc(u8, .@"4", len), .used = used });
    }

    /// Every row, in no order.
    pub fn rows(self: *const Table) Rows {
        return .{ .table = self };
    }

    pub const Rows = struct {
        table: *const Table,
        chunk: usize = 0,
        at: usize = 4,

        pub fn next(self: *Rows) ?Row {
            const chunks = self.table.chunks.items;
            while (self.chunk < chunks.len and self.at >= chunks[self.chunk].used) {
                self.chunk += 1;
                self.at = 0;
            }
            if (self.chunk == chunks.len) return null;
            const layout = self.table.layout;
            const row: Row = @alignCast(chunks[self.chunk].mem.ptr + self.at + layout.head());
            self.at += layout.rowLen(keyOf(row).len);
            return row;
        }
    };

    /// Fold every row of `src` into this table: `fold(ctx, self, dst, row)`
    /// with `dst` this table's row of the same key, in its initial state if
    /// it is new. In a flat layout a new row is `row` as it is.
    pub fn absorb(self: *Table, src: *const Table, ctx: anytype, comptime fold: fn (@TypeOf(ctx), *Table, Row, Row) anyerror!void) !void {
        // All the room first. Slots are in hash order, so into a table that
        // grows as it goes they would all go to its first few slots.
        try self.reserve(src.count);
        for (src.slots) |s| if (s.ref != 0) try self.absorbRow(src, s, ctx, fold);
    }

    inline fn absorbRow(self: *Table, src: *const Table, s: Slot, ctx: anytype, comptime fold: fn (@TypeOf(ctx), *Table, Row, Row) anyerror!void) !void {
        const row = src.rowAt(s.ref);
        const key = keyOf(row);
        if (self.layout.flat) switch (try self.find(s.tag, key)) {
            .row => |dst| return fold(ctx, self, dst, row),
            .slot => |i| {
                const n = self.layout.rowLen(key.len);
                const head = self.layout.head();
                const dst = try self.addRow(i, s.tag, n);
                @memcpy((dst - head)[0..n], (row - head)[0..n]);
                return;
            },
        };
        const f = try self.getOrPut(s.tag, key, src.layout.ends(row));
        try fold(ctx, self, f.row, row);
    }
};

/// Tables that several workers fill at once, each holding the keys whose hash
/// starts with its number.
pub const Shards = struct {
    gpa: Allocator,
    shards: []Shard,
    bits: u5,

    const Shard = struct {
        mutex: std.Thread.Mutex align(std.atomic.cache_line) = .{},
        table: Table,
    };

    /// At least eight shards a worker, so that two seldom want the same one.
    pub fn init(gpa: Allocator, pages: Allocator, layout: Layout, workers: usize) !Shards {
        const bits: u5 = @intCast(@min(16, @max(6, std.math.log2_int_ceil(usize, 8 * workers))));
        const shards = try gpa.alloc(Shard, @as(usize, 1) << bits);
        for (shards) |*s| {
            s.* = .{ .table = Table.init(gpa, pages, layout) };
            s.table.shard_bits = bits;
        }
        return .{ .gpa = gpa, .shards = shards, .bits = bits };
    }

    pub fn deinit(self: *Shards) void {
        for (self.shards) |*s| s.table.deinit();
        self.gpa.free(self.shards);
    }

    /// Fold every row of a worker's table into the shards (see Table.absorb).
    /// `from`, in [0, 1), is where in the hash order to start: workers that
    /// start apart stay out of each other's way.
    pub fn absorb(self: *Shards, src: *const Table, from: f32, ctx: anytype, comptime fold: fn (@TypeOf(ctx), *Table, Row, Row) anyerror!void) !void {
        return self.absorbAll(src, from, ctx, fold, null);
    }

    /// The same for tables of keys alone: `added(ctx, rows)` gets the rows of
    /// `src` whose keys were in no shard yet. Each key is new to one worker.
    pub fn absorbKeys(self: *Shards, src: *const Table, from: f32, ctx: anytype, comptime added: fn (@TypeOf(ctx), []const Row) anyerror!void) !void {
        const none = struct {
            fn fold(_: @TypeOf(ctx), _: *Table, _: Row, _: Row) anyerror!void {}
        };
        return self.absorbAll(src, from, ctx, none.fold, added);
    }

    fn absorbAll(self: *Shards, src: *const Table, from: f32, ctx: anytype, comptime fold: anytype, comptime added: anytype) !void {
        const n = src.slots.len;
        const start: usize = @intFromFloat(from * @as(f32, @floatFromInt(n)));
        var batch: [256]Table.Slot = undefined;
        var len: usize = 0;
        var shard: usize = 0;
        for (0..n) |k| {
            const s = src.slots[if (start + k < n) start + k else start + k - n];
            if (s.ref == 0) continue;
            const its = s.tag >> @intCast(32 - @as(u6, self.bits));
            if (len == batch.len or (len > 0 and its != shard)) {
                try self.absorbBatch(shard, src, batch[0..len], ctx, fold, added);
                len = 0;
            }
            shard = its;
            batch[len] = s;
            len += 1;
        }
        if (len > 0) try self.absorbBatch(shard, src, batch[0..len], ctx, fold, added);
    }

    fn absorbBatch(self: *Shards, shard: usize, src: *const Table, batch: []const Table.Slot, ctx: anytype, comptime fold: anytype, comptime added: anytype) !void {
        var new: [256]Row = undefined;
        const n_new = try self.absorbLocked(shard, src, batch, ctx, fold, &new);
        if (@TypeOf(added) != @TypeOf(null)) try added(ctx, new[0..n_new]);
    }

    fn absorbLocked(self: *Shards, shard: usize, src: *const Table, batch: []const Table.Slot, ctx: anytype, comptime fold: anytype, new: *[256]Row) !usize {
        const sh = &self.shards[shard];
        sh.mutex.lock();
        defer sh.mutex.unlock();
        const t = &sh.table;
        try t.reserve(batch.len);
        // A large table's slots and rows are not in cache. Ask for all of the
        // batch's slots, then all of its rows, so the waits overlap.
        for (batch) |s| @prefetch(&t.slots[t.home(s.tag)], .{ .rw = .write });
        for (batch) |s| {
            var i = t.home(s.tag);
            while (t.slots[i].ref != 0 and t.slots[i].tag != s.tag) i = if (i + 1 == t.slots.len) 0 else i + 1;
            if (t.slots[i].ref == 0) continue;
            const row = t.rowAt(t.slots[i].ref);
            @prefetch(row - t.layout.head(), .{ .rw = .write });
            @prefetch(row, .{ .rw = .write });
        }
        var n_new: usize = 0;
        for (batch) |s| {
            const before = t.count;
            try t.absorbRow(src, s, ctx, fold);
            new[n_new] = src.rowAt(s.ref);
            n_new += t.count - before;
        }
        return n_new;
    }
};

/// The byte order of the groups' keys, for Parts.
pub const ByKey = struct {
    code: *const TextCode = undefined,

    pub const codes = 1;

    pub fn fit(orders: []ByKey, a: Allocator, rows: []const Row) !void {
        const keys = try a.alloc([]const u8, rows.len);
        for (rows, keys) |row, *k| k.* = keyOf(row);
        const code = try a.create(TextCode);
        code.* = try TextCode.fit(a, keys);
        for (orders) |*o| o.code = code;
    }

    pub fn check(_: *ByKey, _: Row) !void {}

    pub inline fn codesOf(self: *ByKey, row: Row) ![1]u64 {
        return .{self.code.code(keyOf(row)).n};
    }

    pub fn lessThan(_: *ByKey, a: Row, b: Row) bool {
        return std.mem.order(u8, keyOf(a), keyOf(b)) == .lt;
    }
};

/// The rows of some tables, cut into ranges that rise in `Order`. A range is
/// sorted when it is asked for (`sorted`), by the thread that needs it and in
/// that core's cache, so there is no sort of the whole and no merge.
///
/// An Order gives a row `codes` numbers that sort as it does, compared one
/// after the other (codesOf), so that most comparisons read nothing else, and
/// compares two rows whose codes are all equal (lessThan), both of which `fit`
/// prepares with some of the rows. `check` sees each row once. A key's first
/// 8 bytes, which were here before codes, are the same for a day's
/// timestamps: `GROUP BY sold_at` with 13M groups took 3.4 s, half of it
/// comparing keys.
pub fn Parts(comptime Order: type) type {
    return struct {
        gpa: Allocator,
        pages: Allocator,
        entries: []Entry,
        /// Part p is entries[starts[p]..starts[p + 1]].
        starts: []usize,

        const Self = @This();

        pub const Entry = struct {
            /// The codes; fast_sort's radix sort reads the first.
            keys: [Order.codes]u64,
            row: Row,

            fn init(row: Row, order: *Order) !Entry {
                return .{ .keys = try order.codesOf(row), .row = row };
            }

            fn lessThan(order: *Order, a: Entry, b: Entry) bool {
                for (a.keys, b.keys) |x, y| if (x != y) return x < y;
                return order.lessThan(a.row, b.row);
            }
        };

        pub fn count(self: Self) usize {
            return self.starts.len - 1;
        }

        /// Part `p` in order. Once for each part. `scratch` and `order` are the
        /// calling thread's, kept from part to part.
        pub fn sorted(self: Self, p: usize, scratch: *std.ArrayListUnmanaged(Entry), order: *Order) ![]const Entry {
            const part = self.entries[self.starts[p]..self.starts[p + 1]];
            try scratch.resize(self.gpa, part.len);
            sortBy(part, scratch.items, 0, order);
            return part;
        }

        /// Sort rows alike in the codes before `by`.
        fn sortBy(part: []Entry, scratch: []Entry, comptime by: usize, order: *Order) void {
            if (by == Order.codes or part.len < 256) return std.sort.pdq(Entry, part, order, Entry.lessThan);
            if (by > 0) for (part) |*e| std.mem.swap(u64, &e.keys[0], &e.keys[by]);
            fast_sort.radixSortFirstKeyScratch(Entry, part, scratch);
            if (by > 0) for (part) |*e| std.mem.swap(u64, &e.keys[0], &e.keys[by]);
            // Rows alike in this code too are in no order yet.
            var from: usize = 0;
            for (1..part.len + 1) |i| {
                if (i < part.len and part[i].keys[by] == part[from].keys[by]) continue;
                if (i - from > 1) sortBy(part[from..i], scratch, @min(by + 1, Order.codes), order);
                from = i;
            }
        }

        pub fn deinit(self: Self) void {
            self.pages.free(self.entries);
            self.gpa.free(self.starts);
        }

        /// Parts of about `part_len` rows, made on a thread for each of
        /// `orders`. The tables' slots are given back, so once for a table: the
        /// entries take the memory they leave.
        pub fn init(gpa: Allocator, pages: Allocator, tables: []const *Table, part_len: usize, orders: []Order) !Self {
            var total: usize = 0;
            for (tables) |t| total += t.count;
            const n_parts = @max(1, total / part_len);

            // Rows for the codes and the parts' bounds. Slots are in hash order,
            // so those at even steps are a random sample.
            var arena = std.heap.ArenaAllocator.init(gpa);
            defer arena.deinit();
            const a = arena.allocator();
            var rows: std.ArrayListUnmanaged(Row) = .empty;
            const wanted = 64 * @max(n_parts, 8);
            for (tables) |t| {
                const n = if (t.count == 0) 0 else @max(1, @min(t.count, wanted * t.count / total));
                for (0..n) |i| {
                    const s = t.slots[i * t.slots.len / n];
                    if (s.ref != 0) try rows.append(a, t.rowAt(s.ref));
                }
                t.freeSlots();
            }
            try Order.fit(orders, a, rows.items);
            const samples = try a.alloc(Entry, rows.items.len);
            for (rows.items, samples) |row, *s| s.* = try Entry.init(row, &orders[0]);
            std.sort.pdq(Entry, samples, &orders[0], Entry.lessThan);
            const bounds = try a.alloc(Entry, if (samples.len == 0) 0 else n_parts - 1);
            for (bounds, 1..) |*b, p| b.* = samples[p * samples.len / n_parts];
            const guide = try Guide.init(a, bounds);

            const threads = orders.len;
            const workers = try gpa.alloc(Worker, threads);
            defer gpa.free(workers);
            for (workers, orders, 0..) |*w, *order, i| w.* = .{
                .tables = tables[tables.len * i / threads .. tables.len * (i + 1) / threads],
                .order = order,
                .bounds = bounds,
                .guide = &guide,
                .at = &.{},
            };
            defer for (workers) |w| gpa.free(w.at);

            // How many rows each worker has for each part, then where each
            // worker's go: part by part, and in a part worker by worker.
            for (workers) |*w| {
                w.at = try gpa.alloc(usize, bounds.len + 1);
                @memset(w.at, 0);
            }
            try each(gpa, workers, Worker.tally);
            const starts = try gpa.alloc(usize, bounds.len + 2);
            errdefer gpa.free(starts);
            var at: usize = 0;
            for (0..bounds.len + 1) |p| {
                starts[p] = at;
                for (workers) |*w| {
                    const n = w.at[p];
                    w.at[p] = at;
                    at += n;
                }
            }
            starts[bounds.len + 1] = at;
            std.debug.assert(at == total);
            const entries = try pages.alloc(Entry, total);
            for (workers) |*w| w.entries = entries;
            errdefer pages.free(entries);
            try each(gpa, workers, Worker.place);
            return .{ .gpa = gpa, .pages = pages, .entries = entries, .starts = starts };
        }

        /// Run `f` on every worker, each on a thread of its own.
        fn each(gpa: Allocator, workers: []Worker, comptime f: fn (*Worker) anyerror!void) !void {
            const run = struct {
                fn run(w: *Worker) void {
                    f(w) catch |err| {
                        w.err = err;
                    };
                }
            }.run;
            const handles = try gpa.alloc(std.Thread, workers.len - 1);
            defer gpa.free(handles);
            {
                var spawned: usize = 0;
                defer for (handles[0..spawned]) |h| h.join();
                for (workers[1..], handles) |*w, *h| {
                    h.* = try @import("platform.zig").spawn(run, .{w});
                    spawned += 1;
                }
                run(&workers[0]);
            }
            for (workers) |w| if (w.err) |err| return err;
        }

        /// Where to look for a code among the bounds: the range between the
        /// first and the last in even steps, many to a part, so that few rows
        /// look further. Halving the bounds takes eight steps for 200 of them,
        /// and the CPU guesses half of those wrong.
        const Guide = struct {
            lo: u64 = 0,
            hi: u64 = 0,
            shift: u6 = 0,
            /// Per step, how many bounds are in the steps before it; then all.
            before: []u32,

            const steps = 1 << 12;

            fn init(a: Allocator, bounds: []const Entry) !Guide {
                var self = Guide{ .before = try a.alloc(u32, steps + 1) };
                @memset(self.before, 0);
                if (bounds.len == 0) return self;
                self.lo = bounds[0].keys[0];
                self.hi = bounds[bounds.len - 1].keys[0];
                while ((self.hi - self.lo) >> self.shift >= steps) self.shift += 1;
                var n: u32 = 0;
                for (self.before, 0..) |*b, s| {
                    b.* = n;
                    while (n < bounds.len and self.step(bounds[n].keys[0]) == s) n += 1;
                }
                return self;
            }

            inline fn step(self: *const Guide, code: u64) usize {
                return @intCast((@min(code, self.hi) -| self.lo) >> self.shift);
            }
        };

        const Worker = struct {
            tables: []const *Table,
            order: *Order,
            bounds: []const Entry,
            guide: *const Guide,
            at: []usize,
            entries: []Entry = &.{},
            err: ?anyerror = null,

            /// The part a row belongs to: the number of bounds not after it.
            inline fn partOf(self: *const Worker, e: Entry) usize {
                const step = self.guide.step(e.keys[0]);
                var from = self.guide.before[step];
                var to = self.guide.before[step + 1];
                // Many bounds in a step are many rows with one first code.
                while (to - from > 4) {
                    const mid = from + (to - from) / 2;
                    if (Entry.lessThan(self.order, e, self.bounds[mid])) to = mid else from = mid + 1;
                }
                while (from < to and !Entry.lessThan(self.order, e, self.bounds[from])) from += 1;
                return from;
            }

            fn tally(self: *Worker) anyerror!void {
                for (self.tables) |t| {
                    if (self.bounds.len == 0) {
                        self.at[0] += t.count;
                        continue;
                    }
                    var it = t.rows();
                    while (it.next()) |row| self.at[self.partOf(try Entry.init(row, self.order))] += 1;
                }
            }

            fn place(self: *Worker) anyerror!void {
                for (self.tables) |t| {
                    var it = t.rows();
                    while (it.next()) |row| {
                        try self.order.check(row);
                        const e = try Entry.init(row, self.order);
                        const p = self.partOf(e);
                        self.entries[self.at[p]] = e;
                        self.at[p] += 1;
                    }
                }
            }
        };
    };
}

const TestState = extern struct { n: u64 align(4) = 0 };

fn testFold(layout: Layout, _: *Table, dst: Row, src: Row) anyerror!void {
    layout.state(TestState, dst, 0).n += layout.state(TestState, src, 0).n;
}

test "Table: counts, key columns, long keys and reuse after clear" {
    const a = std.testing.allocator;
    const layout = Layout{ .initial = std.mem.asBytes(&TestState{}), .key_cols = 2 };
    var t = Table.init(a, a, layout);
    defer t.deinit();
    const long = try a.alloc(u8, Table.chunk_len + 10);
    defer a.free(long);
    @memset(long, 'x');
    for (0..3) |round| {
        // A key too long for a chunk, first on every other round.
        for (0..2) |_| if (round != 1) {
            const f = try t.getOrPut(tagOf(long), long, &.{5});
            layout.state(TestState, f.row, 0).n += 1;
        };
        var buf: [32]u8 = undefined;
        for (0..60_000) |i| {
            const v = i % 20_000;
            // A NUL inside a value: the ends tell it from the separator.
            const first = try std.fmt.bufPrint(&buf, "{d}\x00", .{v});
            const end: u32 = @intCast(first.len);
            const key = try std.fmt.bufPrint(&buf, "{d}\x00\x00{d}", .{ v, v % 7 });
            const f = try t.getOrPut(tagOf(key), key, &.{end});
            try std.testing.expectEqual(i < 20_000, f.is_new);
            layout.state(TestState, f.row, 0).n += 1;
        }
        const want: usize = if (round != 1) 20_001 else 20_000;
        try std.testing.expectEqual(want, t.count);
        var seen: usize = 0;
        var it = t.rows();
        while (it.next()) |row| : (seen += 1) {
            if (keyOf(row).len == long.len) {
                try std.testing.expectEqual(@as(u64, 2), layout.state(TestState, row, 0).n);
                try std.testing.expectEqual(@as(usize, 5), layout.keyCol(row, 0).len);
                try std.testing.expectEqual(long.len - 6, layout.keyCol(row, 1).len);
                continue;
            }
            try std.testing.expectEqual(@as(u64, 3), layout.state(TestState, row, 0).n);
            const k0 = layout.keyCol(row, 0);
            const v = try std.fmt.parseInt(usize, k0[0 .. k0.len - 1], 10);
            try std.testing.expectEqual(v % 7, try std.fmt.parseInt(usize, layout.keyCol(row, 1), 10));
        }
        try std.testing.expectEqual(want, seen);
        t.clear();
        try std.testing.expectEqual(@as(usize, 0), t.count);
        var none = t.rows();
        try std.testing.expect(none.next() == null);
    }
}

test "Shards: workers' tables fold into one count per key" {
    const a = std.testing.allocator;
    const layout = Layout{ .initial = std.mem.asBytes(&TestState{}), .key_cols = 1, .flat = true };
    var shards = try Shards.init(a, a, layout, 4);
    defer shards.deinit();
    const Worker = struct {
        fn run(sh: *Shards, w: usize) !void {
            var local = Table.init(std.testing.allocator, std.testing.allocator, sh.shards[0].table.layout);
            defer local.deinit();
            var buf: [16]u8 = undefined;
            const from = @as(f32, @floatFromInt(w)) / 4;
            for (0..90_000) |i| {
                if (local.count == 1000) {
                    try sh.absorb(&local, from, local.layout, testFold);
                    local.clear();
                }
                const key = try std.fmt.bufPrint(&buf, "{d}", .{(i * 7919 + w) % 30_000});
                const f = try local.getOrPut(tagOf(key), key, &.{});
                local.layout.state(TestState, f.row, 0).n += 1;
            }
            try sh.absorb(&local, from, local.layout, testFold);
        }
    };
    var threads: [4]std.Thread = undefined;
    for (&threads, 0..) |*t, w| t.* = try @import("platform.zig").spawn(Worker.run, .{ &shards, w });
    for (threads) |t| t.join();
    var total: usize = 0;
    for (shards.shards, 0..) |*s, i| {
        total += s.table.count;
        var it = s.table.rows();
        while (it.next()) |row| {
            try std.testing.expectEqual(@as(u64, 12), layout.state(TestState, row, 0).n);
            try std.testing.expectEqual(i, tagOf(keyOf(row)) >> @intCast(32 - @as(u6, shards.bits)));
        }
    }
    try std.testing.expectEqual(@as(usize, 30_000), total);

    // One table takes them all too, and two tables that share every key.
    var one = Table.init(a, a, layout);
    defer one.deinit();
    for (shards.shards) |*s| try one.absorb(&s.table, layout, testFold);
    var two = Table.init(a, a, layout);
    defer two.deinit();
    for (0..2) |_| try two.absorb(&one, layout, testFold);
    try std.testing.expectEqual(@as(usize, 30_000), two.count);
    var it = two.rows();
    while (it.next()) |row| try std.testing.expectEqual(@as(u64, 24), layout.state(TestState, row, 0).n);

    const KeyParts = Parts(ByKey);
    var orders = [_]ByKey{.{}} ** 3;
    var scratch: std.ArrayListUnmanaged(KeyParts.Entry) = .empty;
    defer scratch.deinit(a);
    for ([_]usize{ 1, 3 }) |n| for ([_]usize{ 100, 7000, 50_000 }) |part_len| {
        // Parts takes the tables' slots, so these are copies.
        var copies: [5]Table = undefined;
        var tables: [copies.len]*Table = undefined;
        for (&copies, &tables) |*c, *t| {
            c.* = Table.init(a, a, layout);
            t.* = c;
        }
        defer for (&copies) |*c| c.deinit();
        for (shards.shards, 0..) |*s, i| try copies[i % 4].absorb(&s.table, layout, testFold); // the last stays empty
        const parts = try KeyParts.init(a, a, &tables, part_len, orders[0..n]);
        defer parts.deinit();
        try std.testing.expectEqual(@max(1, 30_000 / part_len), parts.count());
        var prev: ?[]const u8 = null;
        var seen: usize = 0;
        for (0..parts.count()) |p| for (try parts.sorted(p, &scratch, &orders[0])) |e| {
            if (prev) |k| try std.testing.expect(std.mem.lessThan(u8, k, keyOf(e.row)));
            prev = keyOf(e.row);
            seen += 1;
        };
        try std.testing.expectEqual(@as(usize, 30_000), seen);
    };
}

test "Shards.absorbKeys: each key is new to one worker" {
    const a = std.testing.allocator;
    const layout = Layout{ .initial = "", .key_cols = 2, .flat = true };
    var shards = try Shards.init(a, a, layout, 4);
    defer shards.deinit();
    const Worker = struct {
        table: Table,
        shards: *Shards,
        new: usize = 0,
        bad: bool = false,

        fn added(self: *@This(), rows: []const Row) anyerror!void {
            self.new += rows.len;
            for (rows) |r| if (self.table.layout.keyCol(r, 0).len != 1) {
                self.bad = true;
            };
        }

        fn run(self: *@This(), from: usize) void {
            var buf: [32]u8 = undefined;
            // Workers' keys overlap, and each one's come back after a clear.
            for (0..20_000) |i| {
                const key = std.fmt.bufPrint(&buf, "{d}\x00{d}", .{ i % 3, (from + i) % 9_000 }) catch unreachable;
                if (self.table.count == 1000) {
                    self.shards.absorbKeys(&self.table, 0.25, self, added) catch unreachable;
                    self.table.clear();
                }
                _ = self.table.getOrPut(tagOf(key), key, &.{1}) catch unreachable;
            }
            self.shards.absorbKeys(&self.table, 0, self, added) catch unreachable;
        }
    };
    var workers: [4]Worker = undefined;
    var threads: [4]std.Thread = undefined;
    for (&workers) |*w| w.* = .{ .table = Table.init(a, a, layout), .shards = &shards };
    defer for (&workers) |*w| w.table.deinit();
    for (&threads, &workers, 0..) |*t, *w, i| t.* = try @import("platform.zig").spawn(Worker.run, .{ w, 3_000 * i });
    for (threads) |t| t.join();
    var new: usize = 0;
    for (workers) |w| {
        new += w.new;
        try std.testing.expect(!w.bad);
    }
    var total: usize = 0;
    for (shards.shards) |*s| total += s.table.count;
    // 3000 * i is a multiple of 3 and so is 9000: i % 3 goes with the value.
    try std.testing.expectEqual(@as(usize, 9_000), total);
    try std.testing.expectEqual(total, new);
}

test "Parts: byte order of the keys, whatever they have in common" {
    const a = std.testing.allocator;
    const layout = Layout{ .initial = "", .key_cols = 1 };
    const keys = [_][]const u8{ "b", "abcdefgh2", "", "abcdefgh", "ab", "ab\x00", "abcdefgh10", "a", "\xff", "abcdefg", "abcdefgh1" };
    const KeyParts = Parts(ByKey);
    var orders = [_]ByKey{.{}} ** 3;
    var scratch: std.ArrayListUnmanaged(KeyParts.Entry) = .empty;
    defer scratch.deinit(a);
    const want = [_][]const u8{ "", "a", "ab", "ab\x00", "abcdefg", "abcdefgh", "abcdefgh1", "abcdefgh10", "abcdefgh2", "b", "\xff" };
    for ([_][]const u8{ "", "x", "a longer start than a prefix " }) |common| for ([_]usize{ 2, 100 }) |part_len| {
        var t = Table.init(a, a, layout);
        defer t.deinit();
        var buf: [64]u8 = undefined;
        for (keys) |k| {
            const key = try std.fmt.bufPrint(&buf, "{s}{s}", .{ common, k });
            _ = try t.getOrPut(tagOf(key), key, &.{});
        }
        const parts = try KeyParts.init(a, a, &.{&t}, part_len, orders[0..1]);
        defer parts.deinit();
        var n: usize = 0;
        for (0..parts.count()) |p| for (try parts.sorted(p, &scratch, &orders[0])) |e| {
            try std.testing.expectEqualStrings(want[n], keyOf(e.row)[common.len..]);
            n += 1;
        };
        try std.testing.expectEqual(want.len, n);
    };
    // Enough keys for the radix sort, most of them alike in the first bytes.
    {
        var t = Table.init(a, a, layout);
        defer t.deinit();
        var buf: [64]u8 = undefined;
        for (0..3000) |i| {
            const key = try std.fmt.bufPrint(&buf, "{d}-customer-{d}", .{ i % 7, i * 7919 % 3001 });
            _ = try t.getOrPut(tagOf(key), key, &.{});
        }
        const parts = try KeyParts.init(a, a, &.{&t}, 1000, orders[0..1]);
        defer parts.deinit();
        var prev: []const u8 = "";
        for (0..parts.count()) |p| for (try parts.sorted(p, &scratch, &orders[0])) |e| {
            try std.testing.expect(std.mem.lessThan(u8, prev, keyOf(e.row)));
            prev = keyOf(e.row);
        };
    }
    // No rows at all.
    var t = Table.init(a, a, layout);
    defer t.deinit();
    const parts = try KeyParts.init(a, a, &.{&t}, 10, orders[0..2]);
    defer parts.deinit();
    try std.testing.expectEqual(@as(usize, 0), (try parts.sorted(0, &scratch, &orders[0])).len);
}
