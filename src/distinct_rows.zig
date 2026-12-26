//! The rows a SELECT DISTINCT has already written.

const std = @import("std");
const Allocator = std.mem.Allocator;

/// Set of rows, compared by their output values. Each value goes into the key
/// whole and after its length, so neither a long row nor a value holding a
/// separator can pass for another row.
pub const DistinctRows = struct {
    arena: std.heap.ArenaAllocator,
    seen: std.StringHashMapUnmanaged(void) = .empty,
    key: std.ArrayListUnmanaged(u8) = .empty,

    pub fn init(gpa: Allocator) DistinctRows {
        return .{ .arena = std.heap.ArenaAllocator.init(gpa) };
    }

    pub fn deinit(self: *DistinctRows) void {
        self.arena.deinit();
    }

    /// False if a row of the same values was added before.
    pub fn add(self: *DistinctRows, row: []const []const u8) !bool {
        const a = self.arena.allocator();
        self.key.clearRetainingCapacity();
        for (row) |v| {
            try self.key.appendSlice(a, std.mem.asBytes(&@as(u32, @intCast(v.len))));
            try self.key.appendSlice(a, v);
        }
        const gop = try self.seen.getOrPut(a, self.key.items);
        if (!gop.found_existing) gop.key_ptr.* = try a.dupe(u8, self.key.items);
        return !gop.found_existing;
    }
};

test "DistinctRows tells long rows and rows with separators apart" {
    var rows = DistinctRows.init(std.testing.allocator);
    defer rows.deinit();
    const long = "A" ** 9000;
    try std.testing.expect(try rows.add(&.{ long ++ "X", "1" }));
    try std.testing.expect(try rows.add(&.{ long ++ "Y", "1" }));
    try std.testing.expect(try rows.add(&.{ long ++ "X", "2" }));
    try std.testing.expect(!try rows.add(&.{ long ++ "X", "1" }));
    try std.testing.expect(try rows.add(&.{ "a\x00b", "c" }));
    try std.testing.expect(try rows.add(&.{ "a", "b\x00c" }));
    try std.testing.expect(try rows.add(&.{ "", "" }));
    try std.testing.expect(!try rows.add(&.{ "", "" }));
}
