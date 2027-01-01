//! The right side of a hash join: its rows by join key.
//!
//! Each row holds its key and the columns the query reads, packed one after
//! the other in large blocks, and is linked to the next row of its slot. The
//! file is read, and the rows linked, on several threads; the rows of a key
//! come in file order all the same.
const std = @import("std");
const csv = @import("csv.zig");
const simd = @import("simd.zig");
const file_map = @import("file_map.zig");
const row_sort = @import("row_sort.zig");
const Allocator = std.mem.Allocator;
const lenSize = row_sort.lenSize;
const putText = row_sort.putText;
const takeText = row_sort.takeText;

/// The next row of the slot (8 bytes, 0 for none), the length of what
/// follows (row_sort.putText's), the key, then each kept column's value.
pub const Row = [*]const u8;

const next_len = 8;

fn nextOf(row: Row) ?Row {
    return @ptrFromInt(@as(usize, @intCast(std.mem.readInt(u64, row[0..8], .little))));
}

/// A slot: the address of its first row in the low 48 bits, 0 for none, and
/// above it a bit for each of its rows' hashes, so that most keys with no row
/// here are told from the slot alone.
const addr_mask: u64 = (1 << 48) - 1;

fn hashBit(hash: u32) u64 {
    return @as(u64, 1) << @intCast(48 + (hash & 15));
}

pub fn hashOf(key: []const u8) u32 {
    return @truncate(std.hash.Wyhash.hash(0, key) >> 32);
}

/// What to read of the right table.
pub const Source = struct {
    /// The mapped file, and where its first record starts.
    data: []const u8,
    start: usize,
    delimiter: u8,
    /// The column the join compares.
    key_col: usize,
    /// The other columns to keep, in rising order.
    kept: []const usize,
};

pub const JoinIndex = struct {
    gpa: Allocator,
    key_col: usize,
    kept: []const usize,
    slots: []u64,
    /// A hash's slot is its top bits: `hash >> shift`.
    shift: u6,
    stores: []Store,

    /// Read the right table on up to `threads` threads. `src.kept` must
    /// outlive the index; `src.data` need not. A row whose key is empty
    /// (NULL) is left out: it equals nothing.
    pub fn init(gpa: Allocator, src: Source, threads: usize) !JoinIndex {
        var plan = try csv.ChunkPlan.init(gpa, src.data, src.start, @max(threads, 1), src.delimiter);
        defer plan.deinit();
        const stores = try gpa.alloc(Store, plan.count());
        for (stores) |*s| s.* = .{ .gpa = gpa };
        errdefer {
            for (stores) |*s| s.deinit();
            gpa.free(stores);
        }
        const readers = try gpa.alloc(Reader, stores.len);
        defer gpa.free(readers);
        while (true) {
            for (readers, stores, 0..) |*r, *s, i| r.* = .{ .src = src, .store = s, .from = plan.start(i), .to = plan.end(i) };
            try runAll(gpa, Reader, readers, Reader.run);
            for (readers) |r| if (r.err) |e| return e;
            if (try plan.acceptWorkers(readers)) break;
            for (stores) |*s| {
                s.deinit();
                s.* = .{ .gpa = gpa };
            }
        }

        var n: usize = 0;
        for (stores) |s| n += s.hashes.items.len;
        const bits = std.math.clamp(std.math.log2_int_ceil(usize, @max(n, 1)), 4, 32);
        var self = JoinIndex{ .gpa = gpa, .key_col = src.key_col, .kept = src.kept, .slots = undefined, .shift = @intCast(32 - bits), .stores = stores };
        self.slots = try std.heap.page_allocator.alloc(u64, @as(usize, 1) << @intCast(bits));
        errdefer std.heap.page_allocator.free(self.slots);
        file_map.hugePages(std.mem.sliceAsBytes(self.slots));

        const linkers = try gpa.alloc(Linker, if (n < 1 << 16) 1 else stores.len);
        defer gpa.free(linkers);
        for (linkers, 0..) |*l, i| l.* = .{
            .index = &self,
            .from = self.slots.len / linkers.len * i,
            .to = if (i + 1 == linkers.len) self.slots.len else self.slots.len / linkers.len * (i + 1),
        };
        try runAll(gpa, Linker, linkers, Linker.run);
        for (stores) |*s| s.hashes.clearAndFree(gpa);
        return self;
    }

    pub fn deinit(self: *JoinIndex) void {
        std.heap.page_allocator.free(self.slots);
        for (self.stores) |*s| s.deinit();
        self.gpa.free(self.stores);
    }

    /// The rows of one key, in file order.
    pub const Matches = struct {
        key: []const u8,
        row: ?Row,

        pub fn next(self: *Matches) ?Row {
            while (self.row) |row| {
                self.row = nextOf(row);
                var p = row + next_len;
                p += lenAt(p).size;
                if (std.mem.eql(u8, takeText(&p), self.key)) return row;
            }
            return null;
        }
    };

    /// `hash` is hashOf(key).
    pub fn find(self: *const JoinIndex, key: []const u8, hash: u32) Matches {
        const slot = self.slots[hash >> @intCast(self.shift)];
        const none = slot & hashBit(hash) == 0 or key.len == 0;
        return .{ .key = key, .row = if (none) null else @ptrFromInt(@as(usize, @intCast(slot & addr_mask))) };
    }

    /// Ask for the slot of a hash that `find` will look for soon.
    pub inline fn prefetchSlot(self: *const JoinIndex, hash: u32) void {
        @prefetch(&self.slots[hash >> @intCast(self.shift)], .{});
    }

    /// As prefetchSlot, for the slot's first row, once the slot is there.
    pub inline fn prefetchRow(self: *const JoinIndex, hash: u32) void {
        const slot = self.slots[hash >> @intCast(self.shift)];
        if (slot & hashBit(hash) != 0) @prefetch(@as(Row, @ptrFromInt(@as(usize, @intCast(slot & addr_mask)))), .{});
    }

    /// Set the key's and the kept columns' places in `out`, which has one for
    /// each of the table's columns, to the row's values, or to empty for no
    /// row. The values last as long as the index.
    pub fn read(self: *const JoinIndex, row: ?Row, out: [][]const u8) void {
        var p = (row orelse {
            out[self.key_col] = "";
            for (self.kept) |c| out[c] = "";
            return;
        }) + next_len;
        p += lenAt(p).size;
        out[self.key_col] = takeText(&p);
        for (self.kept) |c| out[c] = takeText(&p);
    }
};

/// A length written by row_sort.putText at `p`, and the bytes it takes.
fn lenAt(p: [*]const u8) struct { len: usize, size: usize } {
    var end = p;
    const v = takeText(&end);
    return .{ .len = v.len, .size = lenSize(v.len) };
}

/// The rows one thread read. Each block is filled from its end down, so that
/// walking it up, and the blocks from the last, meets the last row first.
const Store = struct {
    gpa: Allocator,
    blocks: std.ArrayListUnmanaged(Block) = .empty,
    /// Its rows' hashes, first row first, until they are linked.
    hashes: std.ArrayListUnmanaged(u32) = .empty,

    const Block = struct {
        mem: []u8,
        /// Where its rows start: free below.
        at: usize,
    };

    const first_block = 16 << 10;
    const max_block = 4 << 20;

    fn deinit(self: *Store) void {
        for (self.blocks.items) |b| std.heap.page_allocator.free(b.mem);
        self.blocks.deinit(self.gpa);
        self.hashes.deinit(self.gpa);
    }

    fn add(self: *Store, key: []const u8, fields: []const []const u8, kept: []const usize) !void {
        var len = lenSize(key.len) + key.len;
        for (kept) |c| {
            const v = if (c < fields.len) fields[c] else "";
            len += lenSize(v.len) + v.len;
        }
        const buf = try self.take(next_len + lenSize(len) + len);
        var pos: usize = next_len + putLen(buf[next_len..], len);
        pos += putText(buf[pos..], key);
        for (kept) |c| pos += putText(buf[pos..], if (c < fields.len) fields[c] else "");
        try self.hashes.append(self.gpa, hashOf(key));
    }

    fn take(self: *Store, n: usize) ![]u8 {
        const blocks = self.blocks.items;
        if (blocks.len == 0 or blocks[blocks.len - 1].at < n) {
            const size = @max(n, if (blocks.len == 0) first_block else @min(2 * blocks[blocks.len - 1].mem.len, max_block));
            const mem = try std.heap.page_allocator.alloc(u8, size);
            errdefer std.heap.page_allocator.free(mem);
            file_map.hugePages(mem);
            try self.blocks.append(self.gpa, .{ .mem = mem, .at = size });
        }
        const b = &self.blocks.items[self.blocks.items.len - 1];
        b.at -= n;
        return b.mem[b.at..][0..n];
    }
};

/// A length alone, as row_sort.putText writes it before its bytes.
fn putLen(buf: []u8, n: usize) usize {
    const size = lenSize(n);
    if (size == 1) {
        buf[0] = @intCast(n);
    } else {
        buf[0] = 255;
        std.mem.writeInt(u32, buf[1..5], @intCast(n), .little);
    }
    return size;
}

const Reader = struct {
    src: Source,
    store: *Store,
    from: usize,
    to: usize,
    /// Where its last record really ended (csv.ChunkPlan.accept).
    stop: usize = 0,
    /// It met input csvql refuses (see csv.ChunkPlan.acceptWorkers). Aligned
    /// so that no two workers write to one cache line.
    suspect: bool align(std.atomic.cache_line) = false,
    err: ?anyerror = null,

    fn run(self: *Reader) void {
        self.read() catch |e| {
            self.err = e;
        };
    }

    fn read(self: *Reader) !void {
        const gpa = self.store.gpa;
        const src = self.src;
        var splitter = simd.FieldSplitter.init(gpa);
        defer splitter.deinit();
        var unescape = std.heap.ArenaAllocator.init(gpa);
        defer unescape.deinit();
        var release = file_map.Releaser.init(src.data, self.from);
        var pos = self.from;
        while (pos < self.to) {
            release.at(src.data.ptr + pos);
            const scan = simd.scanRecordEnd(src.data, pos, src.delimiter);
            if (scan.suspect) self.suspect = true;
            const nl = scan.end orelse src.data.len;
            var end = nl;
            if (end > pos and src.data[end - 1] == '\r') end -= 1;
            const line = src.data[pos..end];
            pos = nl + 1;
            if (line.len == 0) continue; // a blank line, or a lone empty key
            const fields = try splitter.split(line, src.delimiter);
            if (src.key_col >= fields.len) continue;
            _ = unescape.reset(.retain_capacity);
            simd.unescapeSplitFields(unescape.allocator(), line, fields);
            const key = fields[src.key_col];
            if (key.len == 0) continue;
            try self.store.add(key, fields, src.kept);
        }
        self.stop = @min(pos, src.data.len);
    }
};

/// Links the rows whose slot is in [from, to), those of every store.
const Linker = struct {
    index: *JoinIndex,
    from: usize,
    to: usize,

    fn run(self: *Linker) void {
        const slots = self.index.slots;
        const shift: u5 = @intCast(self.index.shift);
        @memset(slots[self.from..self.to], 0);
        // Last row first, each put before those already in its slot.
        var s = self.index.stores.len;
        while (s > 0) {
            s -= 1;
            const store = &self.index.stores[s];
            const hashes = store.hashes.items;
            var h = hashes.len;
            var b = store.blocks.items.len;
            while (b > 0) {
                b -= 1;
                const block = store.blocks.items[b];
                var at = block.at;
                while (at < block.mem.len) {
                    h -= 1;
                    if (h >= 16) {
                        const ahead = hashes[h - 16] >> shift;
                        if (ahead >= self.from and ahead < self.to) @prefetch(&slots[ahead], .{ .rw = .write });
                    }
                    const row = block.mem[at..];
                    const slot = hashes[h] >> shift;
                    if (slot >= self.from and slot < self.to) {
                        std.mem.writeInt(u64, row[0..8], slots[slot] & addr_mask, .little);
                        slots[slot] = slots[slot] & ~addr_mask | hashBit(hashes[h]) | @intFromPtr(row.ptr);
                    }
                    const rest = lenAt(row.ptr + next_len);
                    at += next_len + rest.size + rest.len;
                }
            }
        }
    }
};

fn runAll(gpa: Allocator, comptime T: type, items: []T, comptime run: fn (*T) void) !void {
    if (items.len == 1) return run(&items[0]);
    const threads = try gpa.alloc(std.Thread, items.len);
    defer gpa.free(threads);
    var spawned: usize = 0;
    defer for (threads[0..spawned]) |t| t.join();
    for (items, threads) |*item, *t| {
        t.* = try @import("platform.zig").spawn(run, .{item});
        spawned += 1;
    }
}

test "JoinIndex gives every row of a key, in file order" {
    const gpa = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(4);
    const r = prng.random();
    // Unique keys, repeated ones, empty ones, quoted ones with a newline in
    // them (a chunk may be cut there), short rows, blank lines, long values.
    var text: std.ArrayList(u8) = .empty;
    try text.appendSlice(a, "x,k,v\n");
    const Want = std.StringArrayHashMapUnmanaged(std.ArrayListUnmanaged([2][]const u8));
    var want: Want = .empty;
    const n = 20_000;
    for (0..n) |i| {
        const kind = r.uintLessThan(u8, 20);
        const key = switch (kind) {
            0 => "",
            1 => "same\nkey, \"quoted\"",
            2, 3, 4 => try std.fmt.allocPrint(a, "few{d}", .{r.uintLessThan(u8, 50)}),
            else => try std.fmt.allocPrint(a, "{d}", .{i}),
        };
        const x = try std.fmt.allocPrint(a, "{d}", .{i});
        const v = if (kind == 5) "y" ** 700 else if (kind == 6) "" else x;
        try text.print(a, "{s},", .{x});
        if (kind == 1) try text.appendSlice(a, "\"same\nkey, \"\"quoted\"\"\"") else try text.appendSlice(a, key);
        if (kind != 6) try text.print(a, ",{s}", .{v}); // a short row: v is empty
        try text.appendSlice(a, if (i % 7 == 0) "\r\n" else "\n");
        if (i % 100 == 0) {
            try text.append(a, '\n');
            try text.appendSlice(a, "lone\n"); // no key at all
        }
        if (key.len == 0) continue;
        const gop = try want.getOrPut(a, key);
        if (!gop.found_existing) gop.value_ptr.* = .empty;
        try gop.value_ptr.append(a, .{ x, v });
    }
    for ([_]usize{ 1, 3, 8 }) |threads| {
        const src = Source{ .data = text.items, .start = "x,k,v\n".len, .delimiter = ',', .key_col = 1, .kept = &.{ 0, 2 } };
        var index = try JoinIndex.init(gpa, src, threads);
        defer index.deinit();
        var it = want.iterator();
        while (it.next()) |e| {
            const key = e.key_ptr.*;
            var m = index.find(key, hashOf(key));
            for (e.value_ptr.items) |w| {
                var out = [_][]const u8{""} ** 3;
                index.read(m.next().?, &out);
                try std.testing.expectEqualStrings(w[0], out[0]);
                try std.testing.expectEqualStrings(key, out[1]);
                try std.testing.expectEqualStrings(w[1], out[2]);
            }
            try std.testing.expectEqual(@as(?Row, null), m.next());
        }
        for ([_][]const u8{ "", "nope", "few", "lone", "20000" }) |key| {
            var m = index.find(key, hashOf(key));
            try std.testing.expectEqual(@as(?Row, null), m.next());
        }
    }
}

test "JoinIndex of a table with no rows" {
    var index = try JoinIndex.init(std.testing.allocator, .{ .data = "k\n", .start = 2, .delimiter = ',', .key_col = 0, .kept = &.{} }, 4);
    defer index.deinit();
    var m = index.find("k", hashOf("k"));
    try std.testing.expectEqual(@as(?Row, null), m.next());
    var out = [_][]const u8{"old"};
    index.read(null, &out);
    try std.testing.expectEqualStrings("", out[0]);
}
