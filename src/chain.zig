//! A list for values that come one at a time and are read together, once, at
//! the end: what MEDIAN, QUANTILE and GROUP_CONCAT keep of a group.
//!
//! It grows by adding a piece and moves nothing. An ArrayList in an arena
//! leaves behind each buffer it has outgrown, unless it was the last thing
//! the arena gave out, and with a few groups growing side by side it never
//! is: `GROUP_CONCAT(quantity) GROUP BY city` took 980 MB to write 53 MB.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub fn Chain(comptime T: type) type {
    return struct {
        first: ?*Piece = null,
        last: ?*Piece = null,
        len: usize = 0,

        const Self = @This();
        const Piece = struct {
            next: ?*Piece = null,
            used: usize = 0,
            items: []T,
        };

        /// Pieces double in size up to this many bytes, so that a list wastes
        /// less than half of what it takes, and a long one next to nothing.
        const largest = 256 * 1024 / @sizeOf(T);
        const smallest = @max(2, 16 / @sizeOf(T));

        /// `a` is an arena: nothing is freed.
        pub inline fn append(self: *Self, a: Allocator, v: T) !void {
            const p = self.last;
            if (p == null or p.?.used == p.?.items.len) return self.appendSlice(a, &.{v});
            p.?.items[p.?.used] = v;
            p.?.used += 1;
            self.len += 1;
        }

        pub fn appendSlice(self: *Self, a: Allocator, values: []const T) !void {
            var rest = values;
            while (rest.len > 0) {
                const p = try self.room(a, rest.len);
                const n = @min(rest.len, p.items.len - p.used);
                @memcpy(p.items[p.used..][0..n], rest[0..n]);
                p.used += n;
                self.len += n;
                rest = rest[n..];
            }
        }

        /// Room for `n` values in one piece, in an empty list.
        pub fn reserve(self: *Self, a: Allocator, n: usize) !void {
            std.debug.assert(self.first == null);
            if (n > 0) try self.addPiece(a, n);
        }

        /// Add what `other` holds, copied.
        pub fn appendChain(self: *Self, a: Allocator, other: *const Self) !void {
            var it = other.first;
            while (it) |p| : (it = p.next) try self.appendSlice(a, p.items[0..p.used]);
        }

        /// The values one after the other: the list's own memory if they are
        /// so already, else a copy in `a`.
        pub fn together(self: *const Self, a: Allocator) ![]T {
            const p = self.first orelse return &.{};
            if (p.next == null) return p.items[0..p.used];
            const out = try a.alloc(T, self.len);
            var n: usize = 0;
            var it = self.first;
            while (it) |q| : (it = q.next) {
                @memcpy(out[n..][0..q.used], q.items[0..q.used]);
                n += q.used;
            }
            return out;
        }

        /// The last piece if it has room, else a new one for some of the
        /// `want` values to come.
        fn room(self: *Self, a: Allocator, want: usize) !*Piece {
            if (self.last) |p| if (p.used < p.items.len) return p;
            try self.addPiece(a, std.math.clamp(@max(want, self.len), smallest, largest));
            return self.last.?;
        }

        fn addPiece(self: *Self, a: Allocator, n: usize) !void {
            const p = try a.create(Piece);
            p.* = .{ .items = try a.alloc(T, n) };
            if (self.last) |l| l.next = p else self.first = p;
            self.last = p;
        }
    };
}

test "Chain: any mix of appends reads back as one list" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();

    inline for (.{ u8, f64 }) |T| {
        for ([_]usize{ 0, 1, 2, 17, 1000, 300_000 }) |n| {
            var want: std.ArrayList(T) = .empty;
            var chain: Chain(T) = .{};
            var values: [700]T = undefined;
            while (want.items.len < n) {
                for (&values) |*v| v.* = if (T == u8) r.int(u8) else r.float(f64);
                const some = values[0..r.uintAtMost(usize, @min(values.len, n - want.items.len))];
                try want.appendSlice(a, some);
                if (r.boolean()) try chain.appendSlice(a, some) else for (some) |v| try chain.append(a, v);
            }
            try std.testing.expectEqual(want.items.len, chain.len);
            try std.testing.expectEqualSlices(T, want.items, try chain.together(a));

            var two: Chain(T) = .{};
            if (r.boolean()) try two.reserve(a, r.uintAtMost(usize, n));
            try two.appendSlice(a, want.items[0 .. want.items.len / 3]);
            var tail: Chain(T) = .{};
            try tail.appendSlice(a, want.items[want.items.len / 3 ..]);
            try two.appendChain(a, &tail);
            try std.testing.expectEqualSlices(T, want.items, try two.together(a));
        }
    }
}
