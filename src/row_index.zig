//! Which rows of a file were taken already, by where each starts.

const std = @import("std");
const Allocator = std.mem.Allocator;

/// Set of rows, each held as 8 bytes: 20 bits of its hash and its offset in
/// the file, where a row whose hash bits match is read back and compared.
/// 14M distinct rows of 66 bytes take about 190 MB, where keeping their text
/// took over a gigabyte.
///
/// The slots are split over many small tables by the first bits of the hash,
/// each growing on its own, so growing never holds two copies of the whole.
pub const RowIndex = struct {
    gpa: Allocator,
    parts: []Part,

    const part_bits = 12;
    const tag_bits = 20;
    const at_bits = 64 - tag_bits; // files up to 16 TiB
    const first_slots = 16;

    /// A slot is 0, or a hash tag above an offset plus one.
    const Part = struct { slots: []u64 = &.{}, used: usize = 0 };

    pub fn init(gpa: Allocator) !RowIndex {
        const parts = try gpa.alloc(Part, 1 << part_bits);
        @memset(parts, .{});
        return .{ .gpa = gpa, .parts = parts };
    }

    pub fn deinit(self: *RowIndex) void {
        for (self.parts) |p| self.gpa.free(p.slots);
        self.gpa.free(self.parts);
    }

    fn partOf(self: *const RowIndex, hash: u64) *Part {
        return &self.parts[@intCast(hash >> (64 - part_bits))];
    }

    fn tagOf(hash: u64) u64 {
        return (hash >> (64 - part_bits - tag_bits)) & ((1 << tag_bits) - 1);
    }

    /// Where a tag's search starts in a table of `n` slots, a power of two up
    /// to 1 << tag_bits: from the tag alone, as growing has nothing else.
    fn home(tag: u64, n: usize) usize {
        return @intCast((tag * n) >> tag_bits);
    }

    /// Fetch the slot a later `add` of `hash` looks at first.
    pub fn prefetch(self: *const RowIndex, hash: u64) void {
        const p = self.partOf(hash);
        if (p.slots.len > 0) @prefetch(&p.slots[home(tagOf(hash), p.slots.len)], .{ .rw = .write });
    }

    /// Add the row at `at`. False if an equal one is there: `same(ctx, other)`
    /// tells whether the row at `other`, whose hash bits match, equals it.
    pub fn add(self: *RowIndex, hash: u64, at: u64, ctx: anytype, comptime same: fn (@TypeOf(ctx), u64) anyerror!bool) !bool {
        if (at >= (1 << at_bits) - 1) return error.FileTooBig;
        const p = self.partOf(hash);
        if (p.used * 4 >= p.slots.len * 3) try self.grow(p);
        const tag = tagOf(hash);
        var i = home(tag, p.slots.len);
        while (p.slots[i] != 0) : (i = (i + 1) & (p.slots.len - 1)) {
            if (p.slots[i] >> at_bits == tag and try same(ctx, (p.slots[i] & ((1 << at_bits) - 1)) - 1)) return false;
        }
        p.slots[i] = tag << at_bits | (at + 1);
        p.used += 1;
        return true;
    }

    fn grow(self: *RowIndex, p: *Part) !void {
        const n = if (p.slots.len == 0) first_slots else p.slots.len * 2;
        if (n > 1 << tag_bits) return error.OutOfMemory; // over 3 billion rows
        const slots = try self.gpa.alloc(u64, n);
        @memset(slots, 0);
        for (p.slots) |s| if (s != 0) {
            var i = home(s >> at_bits, n);
            while (slots[i] != 0) i = (i + 1) & (n - 1);
            slots[i] = s;
        };
        self.gpa.free(p.slots);
        p.slots = slots;
    }
};

test "RowIndex keeps the first of equal rows, also where hash bits collide" {
    const Rows = struct {
        values: []const u32,
        at: usize,
        compared: *usize,
        fn same(self: @This(), other: u64) !bool {
            self.compared.* += 1;
            return self.values[self.at] == self.values[@intCast(other)];
        }
    };
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    const values = try a.alloc(u32, 200_000);
    defer a.free(values);
    for (values) |*v| v.* = r.uintLessThan(u32, 70_000);
    // The whole hash, and hashes that share all but a few of the bits used.
    for ([_]u64{ std.math.maxInt(u64), 0x0010_00FF_0000_0000, 0 }) |mask| {
        const n: usize = if (mask == 0) 3000 else values.len;
        var index = try RowIndex.init(a);
        defer index.deinit();
        var expected = std.AutoHashMap(u32, void).init(a);
        defer expected.deinit();
        var compared: usize = 0;
        for (values[0..n], 0..) |v, i| {
            const hash = std.hash.Wyhash.hash(0, std.mem.asBytes(&v)) & mask;
            index.prefetch(hash);
            const new = try index.add(hash, i, Rows{ .values = values, .at = i, .compared = &compared }, Rows.same);
            try std.testing.expectEqual(!(try expected.getOrPut(v)).found_existing, new);
            if (mask == 0x0010_00FF_0000_0000 and i == 20_000) break;
        }
        if (mask == std.math.maxInt(u64)) try std.testing.expect(compared < n + 100);
    }
    var index = try RowIndex.init(a);
    defer index.deinit();
    var compared: usize = 0;
    try std.testing.expectError(error.FileTooBig, index.add(1, 1 << 44, Rows{ .values = values, .at = 0, .compared = &compared }, Rows.same));
}
