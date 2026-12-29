//! Text as a number that sorts as its bytes do, fitted to one column.
//!
//! A sort key's first 8 bytes decide little where values start alike: of
//! `2024-01-02 03:04:05` they hold the year and month. But each place of such
//! a value takes few different bytes, so a number has room for all of it.
//!
//! A sample gives what the values start with in common and, at each place
//! after that, the bytes that occur. A place is then a digit: 0 for no byte
//! (the value has ended), then one for each of those bytes, in order. A value
//! with another byte gets the digit of the one below it, or 0, and all ones
//! after it: no value with that digit is after it in code, and it is not in
//! bytes. So every value sorts right against each with another code, and one
//! with the same code is compared by its bytes. Of values with one code at most
//! one is exact, and it is the first of them. The sample decides how much a
//! code tells, never whether it is right.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const TextCode = struct {
    /// What all sampled values start with.
    common: []const u8,
    places: []const Place,
    /// Bits the places take, below the common start's digit.
    bits: u6,

    const Place = struct {
        /// Per byte its digit, or that of the byte below it with `other` set.
        digit: [256]u16,
        /// Per digit its byte.
        byte: [257]u8,
        /// The digit's place in the code, and its width in bits.
        shift: u6,
        width: u6,

        const other = 1 << 15;
    };

    /// `n` is in [1, max]. If `exact`, the values that are not exact and have
    /// this code sort after this one, no other exact one has it, and `text`
    /// gives the value back.
    pub const Code = struct { n: u64, exact: bool };

    pub const max: u64 = (1 << 62) - 1;
    /// The longest value `text` gives back.
    pub const max_text = 64;

    // The common start's digit: before it, it, after it.
    const start_before = 1;
    const start_same = 2;
    const start_after = 3;
    const start_bits = 2;

    /// Codes for values like `samples`, of which empty ones are ignored.
    /// Allocated from `a`.
    pub fn fit(a: Allocator, samples: []const []const u8) !TextCode {
        var shared: ?[]const u8 = null;
        for (samples) |s| {
            if (s.len == 0) continue;
            const c = shared orelse s;
            shared = c[0 .. std.mem.indexOfDiff(u8, c, s) orelse @min(c.len, s.len)];
        }
        const common = shared orelse "";

        // Places until the bits run out.
        var places: std.ArrayListUnmanaged(Place) = .empty;
        var bits: usize = 0;
        while (true) {
            const at = common.len + places.items.len;
            var used = std.StaticBitSet(256).initEmpty();
            for (samples) |s| if (s.len > at) used.set(s[at]);
            const n = used.count();
            if (n == 0) break; // no sample goes on
            const width = 64 - @clz(@as(u64, n));
            if (start_bits + bits + width > 62) break;
            bits += width;
            const p = try places.addOne(a);
            p.shift = 0;
            p.width = @intCast(width);
            var d: u16 = 0;
            for (&p.digit, 0..) |*digit, b| {
                if (used.isSet(b)) {
                    d += 1;
                    p.byte[d] = @intCast(b);
                    digit.* = d;
                } else digit.* = d | Place.other;
            }
        }
        var left = bits;
        for (places.items) |*p| {
            left -= p.width;
            p.shift = @intCast(left);
        }
        return .{ .common = try a.dupe(u8, common), .places = places.items, .bits = @intCast(bits) };
    }

    pub fn code(self: *const TextCode, v: []const u8) Code {
        if (!std.mem.startsWith(u8, v, self.common)) {
            const start: u64 = if (std.mem.lessThan(u8, v, self.common)) start_before else start_after;
            return .{ .n = start << self.bits, .exact = false };
        }
        const rest = v[self.common.len..];
        var n = @as(u64, start_same) << self.bits;
        for (self.places[0..@min(rest.len, self.places.len)], rest[0..@min(rest.len, self.places.len)]) |*p, b| {
            const digit = p.digit[b];
            n |= @as(u64, digit & ~@as(u16, Place.other)) << p.shift;
            if (digit & Place.other != 0) return .{ .n = n | ((@as(u64, 1) << p.shift) - 1), .exact = false };
        }
        return .{ .n = n, .exact = rest.len <= self.places.len };
    }

    /// Whether `text` can give every exact code's value back.
    pub fn hasText(self: *const TextCode) bool {
        return self.common.len + self.places.len <= max_text;
    }

    /// The value of the exact code `n`, written to `buf`.
    pub fn text(self: *const TextCode, n: u64, buf: *[max_text]u8) []const u8 {
        @memcpy(buf[0..self.common.len], self.common);
        var len = self.common.len;
        for (self.places) |*p| {
            const digit = n >> p.shift & (@as(u64, 1) << p.width) - 1;
            if (digit == 0) break;
            buf[len] = p.byte[@intCast(digit)];
            len += 1;
        }
        return buf[0..len];
    }
};

fn expectOrder(c: *const TextCode, values: []const []const u8) !void {
    for (values) |x| for (values) |y| {
        const cx = c.code(x);
        const cy = c.code(y);
        try std.testing.expect(cx.n >= 1 and cx.n <= TextCode.max);
        if (cx.exact and c.hasText()) {
            var buf: [TextCode.max_text]u8 = undefined;
            try std.testing.expectEqualStrings(x, c.text(cx.n, &buf));
        }
        const want = std.mem.order(u8, x, y);
        if (cx.n != cy.n) try std.testing.expectEqual(want, std.math.order(cx.n, cy.n));
        if (cx.n == cy.n and cx.exact) try std.testing.expectEqual(if (cy.exact) std.math.Order.eq else std.math.Order.lt, want);
    };
}

test "TextCode: a timestamp fits whole" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var samples: [600][]const u8 = undefined;
    var prng = std.Random.DefaultPrng.init(1);
    const r = prng.random();
    for (&samples) |*s| s.* = try std.fmt.allocPrint(a, "20{d:0>2}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2}", .{ r.uintLessThan(u8, 30), 1 + r.uintLessThan(u8, 12), 1 + r.uintLessThan(u8, 28), r.uintLessThan(u8, 24), r.uintLessThan(u8, 60), r.uintLessThan(u8, 60) });
    const c = try TextCode.fit(a, &samples);
    for (samples) |s| try std.testing.expect(c.code(s).exact);
    try expectOrder(&c, &samples);
    // Values the sample does not have.
    try expectOrder(&c, &.{ "2024-01-02 03:04:05", "2024-01-02 03:04:05.123", "2024-01-02", "1999-12-31 23:59:59", "2101-01-01 00:00:00", "20", "2", "n/a", "2024/01/02", "2024-01-02T03:04:05", "2024-13-99 99:99:99", "\xff", "\x00", "2024-01-02 03:04:0\x00", "" });
}

test "TextCode orders any bytes, whatever it was fitted to" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(3);
    const r = prng.random();
    for (0..300) |round| {
        // Few different bytes at first, so that values share starts and end
        // where others go on; in later rounds any byte.
        const spread: u8 = @intCast(1 + round * 254 / 299);
        const base = r.int(u8);
        const start = r.uintLessThan(usize, 4);
        var values: [24][]const u8 = undefined;
        for (&values, 0..) |*v, i| {
            const s = try a.alloc(u8, 1 + r.uintLessThan(usize, 20));
            for (s, 0..) |*b, k| b.* = if (k < start and i % 8 != 7) 'c' else base +% r.uintLessThan(u8, spread);
            v.* = s;
        }
        const c = try TextCode.fit(a, values[0..r.uintAtMost(usize, values.len)]);
        try expectOrder(&c, &values);
        _ = arena.reset(.retain_capacity);
    }
}

test "TextCode: nothing to fit to" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    for ([_][]const []const u8{ &.{}, &.{ "", "" }, &.{ "same", "same" } }) |samples| {
        const c = try TextCode.fit(arena.allocator(), samples);
        try expectOrder(&c, &.{ "same", "sam", "samee", "a", "z", "\xff\xff", "\x00" });
    }
}
