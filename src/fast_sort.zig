const std = @import("std");
const Allocator = std.mem.Allocator;
const builtin = @import("builtin");
const file_map = @import("file_map.zig");

// ============================================================================
// Hardware-Aware Sort Strategy Selection
// ============================================================================

/// Sort strategy based on data size, LIMIT, and hardware
pub const SortStrategy = enum {
    /// Min-heap top-K: O(N log K) — best when K << N
    heap_topk,
    /// Radix sort on u64 keys: O(8N) — best for large N, numeric data
    radix,
    /// Fallback comparison sort: O(N log N) — for mixed/string-heavy data
    comparison,
};

/// Detect optimal L1 cache-friendly heap size based on architecture.
/// On ARM (M1/M2), L1 data cache is 128KB per performance core.
/// Each heap entry is ~32 bytes (u64 key + 2 slices), so ~4000 entries fit in L1.
/// We use a conservative threshold to leave room for other working data.
pub const HEAP_MAX_K: usize = if (builtin.cpu.arch == .aarch64)
    2048 // ARM M1/M2: 128KB L1, heap fits comfortably
else if (builtin.cpu.arch == .x86_64)
    1024 // x86: typically 32-48KB L1
else
    512; // Conservative default

/// Minimum dataset size where radix sort beats comparison sort.
/// Radix has fixed overhead (8 passes × counting arrays). Below this,
/// pdqsort (Zig's std.mem.sort) is faster due to cache locality.
pub const RADIX_MIN_N: usize = if (builtin.cpu.arch == .aarch64)
    8192 // ARM: lower threshold due to efficient sequential access
else
    16384; // x86: higher due to different cache behavior

/// Choose the optimal sort strategy
pub fn chooseStrategy(n: usize, limit: ?usize, all_numeric: bool) SortStrategy {
    const k = limit orelse n;

    // If K is small relative to N and fits in L1 cache, use heap
    if (k <= HEAP_MAX_K and k < n / 4) {
        return .heap_topk;
    }

    // For large numeric datasets, radix sort is O(N) with no comparisons
    if (all_numeric and n >= RADIX_MIN_N) {
        return .radix;
    }

    // Fallback: comparison sort (pdqsort)
    return .comparison;
}

// ============================================================================
// Generic Sort Entry — used by all engines via this module
// ============================================================================

/// A sortable entry with a u64 key for radix sort compatibility.
/// The u64 key is derived from either f64 (numeric) or first 8 bytes (string).
pub const SortKey = struct {
    /// Radix-sortable key (f64→u64 or string→u64)
    radix_key: u64,
    /// Original numeric key for comparison fallback
    numeric_key: f64,
    /// Original string key for tiebreaking
    sort_key: []const u8,
    /// Payload: the CSV line (arena or mmap slice)
    line: []const u8,
};

// ============================================================================
// Key Conversion: f64 → sortable u64, string → sortable u64
// ============================================================================

/// Convert f64 to a u64 that preserves sort order.
/// IEEE 754 trick: positive floats sort correctly as u64 after flipping sign bit.
/// Negative floats need all bits flipped.
pub fn f64ToSortableU64(val: f64) u64 {
    const bits: u64 = @bitCast(val);
    // Negative: flip all bits. Positive: flip only sign bit.
    const mask: u64 = if (bits >> 63 != 0) 0xFFFFFFFFFFFFFFFF else 0x8000000000000000;
    return bits ^ mask;
}

/// Inverse: convert sortable u64 back to f64 (for verification/debugging)
pub fn sortableU64ToF64(key: u64) f64 {
    const mask: u64 = if (key >> 63 != 0) 0x8000000000000000 else 0xFFFFFFFFFFFFFFFF;
    const bits = key ^ mask;
    return @bitCast(bits);
}

/// Convert the first 8 bytes of a string to a sortable u64 (big-endian).
/// Shorter strings are zero-padded on the right, giving correct lexicographic order.
pub fn stringToSortableU64(s: []const u8) u64 {
    var key: u64 = 0;
    const len = @min(s.len, 8);
    for (0..len) |i| {
        key |= @as(u64, s[i]) << @intCast((7 - i) * 8);
    }
    // 0 and the largest key are NULL's (nullRadixKey). A text value whose
    // first 8 bytes are all 0xFF (or 0) would tie with NULL and then sort
    // by its bytes against "", before it. Kept strictly between them; the
    // key only orders text whose prefixes differ, which this keeps.
    return std.math.clamp(key, 1, std.math.maxInt(u64) - 1);
}

/// The radix key of an empty value (NULL to DuckDB), which sorts first or
/// last whatever the direction: 0 or the largest key, before a descending
/// sort inverts it. The order of an ORDER BY key's empty values.
pub fn nullRadixKey(descending: bool, nulls_first: bool) u64 {
    return if (nulls_first == descending) std.math.maxInt(u64) else 0;
}

/// An empty value: no number, no text. DuckDB reads it as NULL.
pub fn isNullKey(k: SortKey) bool {
    return std.math.isNan(k.numeric_key) and k.sort_key.len == 0;
}

/// Build a SortKey from the pre-parsed numeric_key and raw sort string.
/// Automatically chooses numeric or string key encoding; an empty value
/// takes `null_key` (nullRadixKey).
pub fn makeSortKey(numeric_key: f64, sort_key: []const u8, line: []const u8, null_key: u64) SortKey {
    const is_numeric = !std.math.isNan(numeric_key);
    return SortKey{
        .radix_key = if (is_numeric) f64ToSortableU64(numeric_key) else if (sort_key.len == 0) null_key else stringToSortableU64(sort_key),
        .numeric_key = numeric_key,
        .sort_key = sort_key,
        .line = line,
    };
}

/// Ascending order of two keys: the radix key, then for two text values
/// with the same first 8 bytes the whole text. The radix key alone tied
/// `commonprefix_9` with `commonprefix_1`, and a top-K kept either.
pub fn keyOrder(a: SortKey, b: SortKey) std.math.Order {
    if (a.radix_key != b.radix_key) return std.math.order(a.radix_key, b.radix_key);
    if (std.math.isNan(a.numeric_key) and std.math.isNan(b.numeric_key)) return std.mem.order(u8, a.sort_key, b.sort_key);
    return .eq;
}

// ============================================================================
// Min-Heap Top-K: O(N log K) — for small LIMIT values
// ============================================================================

/// A max-heap of size K for finding the K smallest (ASC) or K largest (DESC) elements.
/// For ASC ORDER BY: we maintain a max-heap; any element smaller than the max gets swapped in.
/// For DESC ORDER BY: we maintain a min-heap; any element larger than the min gets swapped in.
pub const TopKHeap = struct {
    items: []SortKey,
    len: usize,
    capacity: usize,
    descending: bool,
    allocator: Allocator,

    pub fn init(allocator: Allocator, k: usize, descending: bool) !TopKHeap {
        const items = try allocator.alloc(SortKey, k);
        return TopKHeap{
            .items = items,
            .len = 0,
            .capacity = k,
            .descending = descending,
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *TopKHeap) void {
        self.allocator.free(self.items);
    }

    /// Insert an element. If heap is full, only insert if better than current worst.
    pub fn insert(self: *TopKHeap, entry: SortKey) void {
        // k=0 (LIMIT 0): nothing to insert into a zero-capacity heap. Without
        // this guard the else branch below reads self.items[0] on an empty
        // slice — undefined behavior, segfaults under ReleaseFast (#111).
        if (self.capacity == 0) return;
        if (self.len < self.capacity) {
            self.items[self.len] = entry;
            self.len += 1;
            if (self.len == self.capacity) {
                // Build heap when full
                self.buildHeap();
            }
        } else {
            // Compare with root (worst element in our top-K)
            if (self.isBetter(entry, self.items[0])) {
                self.items[0] = entry;
                self.siftDown(0);
            }
        }
    }

    /// True when the heap is full and the plain decimal `raw` cannot beat its
    /// worst entry, so the row can be dropped without parsing the number.
    /// Only `-?digits` or `-?digits.digits` with at most 15 whole-number
    /// digits qualifies; anything else returns false and takes the full path.
    /// Such a value lies in [I, I+1] (or [-(I+1), -I]) for whole-number part
    /// I, even after rounding, so comparing that bound with the worst entry
    /// gives the same answer insert() would.
    pub fn rejectsDecimal(self: *const TopKHeap, raw: []const u8) bool {
        if (self.capacity == 0 or self.len < self.capacity) return false;
        const worst = self.items[0].numeric_key;
        if (std.math.isNan(worst)) return false; // worst entry sorts as a string
        const neg = raw.len > 0 and raw[0] == '-';
        var i: usize = @intFromBool(neg);
        const int_start = i;
        var int_part: u64 = 0;
        while (i < raw.len and raw[i] >= '0' and raw[i] <= '9') : (i += 1) {
            if (i - int_start == 15) return false; // a 16th digit: past the exact range
            int_part = int_part * 10 + (raw[i] - '0');
        }
        if (i == int_start) return false;
        if (i < raw.len) {
            if (raw[i] != '.' or i + 1 == raw.len) return false;
            i += 1;
            while (i < raw.len) : (i += 1) {
                if (raw[i] < '0' or raw[i] > '9') return false;
            }
        }
        const mag_lo: f64 = @floatFromInt(int_part);
        const mag_hi = mag_lo + 1;
        const lo = if (neg) -mag_hi else mag_lo;
        const hi = if (neg) -mag_lo else mag_hi;
        // insert() keeps an entry only if strictly better than the worst.
        return if (self.descending) hi <= worst else lo >= worst;
    }

    /// Is `a` "better" than `b` for our top-K?
    /// For ASC (we want smallest K): a is better if a < b
    /// For DESC (we want largest K): a is better if a > b
    /// The heap root is the WORST element (largest for ASC, smallest for DESC).
    fn isBetter(self: *const TopKHeap, a: SortKey, b: SortKey) bool {
        return self.isWorse(b, a);
    }

    /// Is `a` "worse" than `b`? (Used for heap property: parent is worst)
    /// Equal keys: the later row is worse, so rows tied at the cutoff are
    /// kept in input order, as the stable sort keeps them. Every caller's
    /// lines lie in input order in one buffer (the mapped file or the sort
    /// arena), so the line's address gives that order.
    fn isWorse(self: *const TopKHeap, a: SortKey, b: SortKey) bool {
        return switch (keyOrder(a, b)) {
            .eq => @intFromPtr(a.line.ptr) > @intFromPtr(b.line.ptr),
            else => |o| o == (if (self.descending) std.math.Order.lt else .gt),
        };
    }

    fn buildHeap(self: *TopKHeap) void {
        if (self.len <= 1) return;
        var i: usize = self.len / 2;
        while (i > 0) {
            i -= 1;
            self.siftDown(i);
        }
    }

    fn siftDown(self: *TopKHeap, start: usize) void {
        var pos = start;
        while (true) {
            var worst = pos;
            const left = 2 * pos + 1;
            const right = 2 * pos + 2;

            if (left < self.len and self.isWorse(self.items[left], self.items[worst])) {
                worst = left;
            }
            if (right < self.len and self.isWorse(self.items[right], self.items[worst])) {
                worst = right;
            }
            if (worst == pos) break;

            const tmp = self.items[pos];
            self.items[pos] = self.items[worst];
            self.items[worst] = tmp;
            pos = worst;
        }
    }

    /// Extract sorted results (best to worst). Sorts the heap in-place.
    pub fn getSorted(self: *TopKHeap) []SortKey {
        const items = self.items[0..self.len];
        // Sort by radix_key with tiebreaking
        const Ctx = struct {
            desc: bool,
            pub fn lessThan(ctx: @This(), a: SortKey, b: SortKey) bool {
                return switch (keyOrder(a, b)) {
                    .eq => @intFromPtr(a.line.ptr) < @intFromPtr(b.line.ptr),
                    else => |o| o == (if (ctx.desc) std.math.Order.gt else .lt),
                };
            }
        };
        std.mem.sort(SortKey, items, Ctx{ .desc = self.descending }, Ctx.lessThan);
        return items;
    }
};

// ============================================================================
// Radix Sort: O(8N) — for large numeric datasets
// ============================================================================

/// LSD (Least Significant Digit) radix sort on u64 keys.
/// 8 passes, one per byte, 256 buckets per pass.
/// Sorts in ascending order; caller reverses for DESC.
/// Compact key+index pair for indirect radix sort (12 bytes vs 48-byte SortKey).
/// Sorting these instead of full SortKey structs gives ~4x less data movement.
const KeyIndex = struct {
    key: u64,
    idx: u32,
};

/// Indirect radix sort with pass-skipping and optional DESC support.
/// 1. Extracts (key, index) pairs — 12 bytes each instead of 48-byte SortKey
/// 2. Skips byte passes where all keys share the same byte value (common for
///    integer salary data where upper bytes are identical)
/// 3. For DESC: XOR keys before sorting to reverse order, avoiding a separate reverse pass
/// After sorting, gathers results back into the original items array.
pub fn radixSortU64(allocator: Allocator, items: []SortKey, descending: bool) !void {
    if (items.len <= 1) return;

    const n = items.len;

    // Build indirect key+index array (12 bytes each vs 48 bytes for full SortKey)
    const keys = try allocator.alloc(KeyIndex, n);
    defer allocator.free(keys);
    const temp = try allocator.alloc(KeyIndex, n);
    defer allocator.free(temp);

    // For DESC, XOR keys to flip sort order — ascending on flipped keys = descending on original
    const xor_mask: u64 = if (descending) 0xFFFFFFFFFFFFFFFF else 0;
    for (items, 0..) |entry, i| {
        keys[i] = .{ .key = entry.radix_key ^ xor_mask, .idx = @intCast(i) };
    }

    // Pre-scan: detect which byte positions actually vary across keys.
    // Skip passes where all keys have the same byte (e.g., upper bytes of small integers).
    var byte_varies: [8]bool = .{ false, false, false, false, false, false, false, false };
    var active_passes: usize = 0;
    {
        const first_key = keys[0].key;
        for (0..8) |byte_idx| {
            const shift: u6 = @intCast(byte_idx * 8);
            const ref_byte: u8 = @truncate(first_key >> shift);
            for (keys[1..]) |ki| {
                const b: u8 = @truncate(ki.key >> shift);
                if (b != ref_byte) {
                    byte_varies[byte_idx] = true;
                    active_passes += 1;
                    break;
                }
            }
        }
    }

    // If no bytes vary, all keys are identical — already sorted
    if (active_passes == 0) return;

    var src = keys;
    var dst = temp;
    var passes_done: usize = 0;

    for (0..8) |byte_idx| {
        if (!byte_varies[byte_idx]) continue;

        const shift: u6 = @intCast(byte_idx * 8);

        // Count occurrences of each byte value
        var counts: [256]usize = [_]usize{0} ** 256;
        for (src) |ki| {
            const byte_val: u8 = @truncate(ki.key >> shift);
            counts[byte_val] += 1;
        }

        // Prefix sum → output positions
        var total: usize = 0;
        for (&counts) |*c| {
            const count = c.*;
            c.* = total;
            total += count;
        }

        // Scatter to destination
        for (src) |ki| {
            const byte_val: u8 = @truncate(ki.key >> shift);
            dst[counts[byte_val]] = ki;
            counts[byte_val] += 1;
        }

        // Swap src and dst for next pass
        const tmp = src;
        src = dst;
        dst = tmp;
        passes_done += 1;
    }

    // Gather: reorder items in-place using the sorted indices.
    // We need a temporary copy of the original items for gathering.
    const items_copy = try allocator.alloc(SortKey, n);
    defer allocator.free(items_copy);
    @memcpy(items_copy, items);

    for (src, 0..) |ki, i| {
        items[i] = items_copy[ki.idx];
    }
}

// ============================================================================
// Compact entries — full numeric sorts on large files
// ============================================================================

/// A row in a full numeric sort: the radix key and where its line is in the
/// file, 16 bytes in all. A SortKey is 48 bytes and the radix sort adds a
/// 16-byte index and a 48-byte gather copy per row, about 12 GB at 100M rows
/// against 3.2 GB for these and their scratch array.
pub const CompactEntry = extern struct {
    /// f64ToSortableU64 of the sort value.
    key: u64,
    /// Line offset in the file (high 40 bits) and length (low 24 bits).
    loc: u64,

    pub const max_offset: u64 = 1 << 40;
    pub const max_len: u64 = 1 << 24;

    /// Caller checks offset < max_offset and len < max_len.
    pub fn init(numeric_key: f64, offset: usize, len: usize) CompactEntry {
        return .{ .key = f64ToSortableU64(numeric_key), .loc = (@as(u64, offset) << 24) | @as(u64, len) };
    }

    pub fn line(self: CompactEntry, data: []const u8) []const u8 {
        const offset: usize = @intCast(self.loc >> 24);
        const len: usize = @intCast(self.loc & (max_len - 1));
        return data[offset..][0..len];
    }
};

/// Stable LSD radix sort of MultiKeyEntry rows by their first key, in
/// place, with one scratch array of the same size. Rows with equal keys keep
/// their order, which is file order, so the result is the order
/// lessThanThenLoc gives when locations rise in file order.
pub fn radixSortFirstKey(comptime E: type, allocator: Allocator, items: []E) !void {
    if (items.len <= 1) return;
    const temp = try allocator.alloc(E, items.len);
    defer allocator.free(temp);
    radixSortFirstKeyScratch(E, items, temp);
}

/// radixSortFirstKey with caller-given scratch space of at least
/// items.len rows.
pub fn radixSortFirstKeyScratch(comptime E: type, items: []E, scratch: []E) void {
    if (items.len <= 1) return;

    // Skip byte positions where every key has the same byte.
    var byte_varies = [_]bool{false} ** 8;
    const first = items[0].keys[0];
    for (items[1..]) |e| {
        const diff = e.keys[0] ^ first;
        for (0..8) |b| {
            if ((diff >> @intCast(b * 8)) & 0xFF != 0) byte_varies[b] = true;
        }
    }

    var src = items;
    var dst = scratch[0..items.len];
    for (0..8) |b| {
        if (!byte_varies[b]) continue;
        const shift: u6 = @intCast(b * 8);
        var counts = [_]usize{0} ** 256;
        for (src) |e| counts[@as(u8, @truncate(e.keys[0] >> shift))] += 1;
        var total: usize = 0;
        for (&counts) |*c| {
            const n = c.*;
            c.* = total;
            total += n;
        }
        for (src) |e| {
            const byte: u8 = @truncate(e.keys[0] >> shift);
            dst[counts[byte]] = e;
            counts[byte] += 1;
        }
        const t = src;
        src = dst;
        dst = t;
    }
    if (src.ptr != items.ptr) @memcpy(items, src);
}

/// A row of a multi-column ORDER BY: one sortable value per key, already
/// oriented (a descending key is stored inverted), so ascending
/// lexicographic order of `keys` is the sort order, and the row's location
/// packed as in CompactEntry.
pub fn MultiKeyEntry(comptime K: usize, comptime W: usize) type {
    return extern struct {
        keys: [K]u64,
        loc: u64,
        /// W words of pre-formatted output (see parallel_mmap's payload
        /// mode); not part of the order.
        payload: [W]u64,

        const Self = @This();

        pub fn line(self: Self, data: []const u8) []const u8 {
            return (CompactEntry{ .key = 0, .loc = self.loc }).line(data);
        }

        pub fn lessThan(_: void, a: Self, b: Self) bool {
            inline for (0..K) |i| {
                if (a.keys[i] != b.keys[i]) return a.keys[i] < b.keys[i];
            }
            return false;
        }

        /// lessThan, then file order: a total order, so an unstable sort
        /// of one run gives the stable result.
        pub fn lessThanThenLoc(_: void, a: Self, b: Self) bool {
            inline for (0..K) |i| {
                if (a.keys[i] != b.keys[i]) return a.keys[i] < b.keys[i];
            }
            return a.loc < b.loc;
        }
    };
}

/// The sortable value of one ORDER BY key: f64ToSortableU64 of `v`, with -0
/// taken as 0 (a numeric comparison finds them equal), inverted when the
/// key sorts descending.
/// The sortable value of a one-key ORDER BY: f64ToSortableU64 of `v`,
/// inverted when it sorts descending. Unlike multiKeyValue it keeps -0
/// below 0, as the general one-key sort (radixSortU64) does.
pub fn firstKeyValue(v: f64, descending: bool) u64 {
    const k = f64ToSortableU64(v);
    return if (descending) ~k else k;
}

pub fn multiKeyValue(v: f64, descending: bool) u64 {
    const k = f64ToSortableU64(if (v == 0) 0 else v);
    return if (descending) ~k else k;
}

/// Where `parts` slices of a merge of sorted runs start in each run: part
/// p takes rows cuts[p * runs + r] up to cuts[(p + 1) * runs + r] of run r,
/// and the parts in order are the whole merge. Each part is merged on its
/// own (mergePartMulti), so a caller can merge part by part and never hold
/// the whole merged output.
pub const MergePlan = struct {
    cuts: []usize,
    parts: usize,
    runs: usize,

    pub fn partLen(self: MergePlan, p: usize) usize {
        var n: usize = 0;
        for (0..self.runs) |r| n += self.cuts[(p + 1) * self.runs + r] - self.cuts[p * self.runs + r];
        return n;
    }

    pub fn deinit(self: MergePlan, allocator: Allocator) void {
        allocator.free(self.cuts);
    }
};

/// Plans a merge of MultiKeyEntry runs, each sorted by lessThanThenLoc, into
/// `parts` parts of about equal size, cut at sampled rows.
pub fn planMergeMulti(comptime E: type, allocator: Allocator, runs: []const []const E, parts_wanted: usize) !MergePlan {
    return planMergeMultiMapped(E, allocator, runs, parts_wanted, &.{});
}

/// planMergeMulti for runs that are slices of the mapped file `mapped`
/// (a sort's spill file): planning reads rows all over every run, which
/// would leave the whole file counted in memory, so each run's pages are
/// given back once it is read.
pub fn planMergeMultiMapped(comptime E: type, allocator: Allocator, runs: []const []const E, parts_wanted: usize, mapped: []const u8) !MergePlan {
    if (runs.len > 256) return error.TooManyRuns;
    const parts = @max(@as(usize, 1), parts_wanted);

    const samples_per_run: usize = 64 * parts;
    var samples = std.ArrayList(E){};
    defer samples.deinit(allocator);
    for (runs) |run| {
        if (run.len == 0) continue;
        const n = @min(samples_per_run, run.len);
        for (0..n) |s| try samples.append(allocator, run[s * run.len / n]);
        releaseRun(E, mapped, run);
    }
    std.mem.sort(E, samples.items, {}, E.lessThan);

    // cuts[p * runs.len + r] = first index in run r not below part p's
    // starting bound; part 0 starts at 0 and the last part ends at run.len.
    const cuts = try allocator.alloc(usize, (parts + 1) * runs.len);
    for (runs, 0..) |run, r| {
        defer releaseRun(E, mapped, run);
        for (0..parts + 1) |p| {
            cuts[p * runs.len + r] = if (p == 0)
                0
            else if (p == parts or samples.items.len == 0)
                run.len
            else
                std.sort.lowerBound(E, run, samples.items[p * samples.items.len / parts], struct {
                    fn order(bound: E, e: E) std.math.Order {
                        return if (E.lessThan({}, e, bound)) .gt else if (E.lessThan({}, bound, e)) .lt else .eq;
                    }
                }.order);
        }
    }
    return .{ .cuts = cuts, .parts = parts, .runs = runs.len };
}

fn releaseRun(comptime E: type, mapped: []const u8, run: []const E) void {
    if (mapped.len == 0) return;
    const from = @intFromPtr(run.ptr) - @intFromPtr(mapped.ptr);
    file_map.releaseRange(mapped, from, from + run.len * @sizeOf(E));
}

/// Merges part `p` of `plan` into `out` (plan.partLen(p) rows). Equal rows
/// come out run by run in run order, so consecutive runs of the input merge
/// into its stable sort.
pub fn mergePartMulti(comptime E: type, runs: []const []const E, plan: MergePlan, p: usize, out: []E) void {
    const k = runs.len;
    var heads: [256]usize = undefined;
    var ends: [256]usize = undefined;
    for (0..k) |r| {
        heads[r] = plan.cuts[p * k + r];
        ends[r] = plan.cuts[(p + 1) * k + r];
    }
    for (out) |*slot| {
        // Smallest row; on a tie the earlier run wins (strict <).
        var best: usize = k;
        for (0..k) |r| {
            if (heads[r] == ends[r]) continue;
            if (best == k or E.lessThan({}, runs[r][heads[r]], runs[best][heads[best]])) best = r;
        }
        slot.* = runs[best][heads[best]];
        heads[best] += 1;
    }
}

/// mergeSortedRuns for MultiKeyEntry runs each sorted by lessThanThenLoc,
/// into `out`, one part per thread.
pub fn mergeSortedRunsMulti(
    comptime E: type,
    allocator: Allocator,
    runs: []const []const E,
    out: []E,
    num_threads: usize,
) !void {
    const plan = try planMergeMulti(E, allocator, runs, num_threads);
    defer plan.deinit(allocator);

    const Part = struct {
        fn run(rs: []const []const E, pl: MergePlan, p: usize, o: []E) void {
            mergePartMulti(E, rs, pl, p, o);
        }
    };

    const threads = try allocator.alloc(std.Thread, plan.parts);
    defer allocator.free(threads);
    var spawned: usize = 0;
    defer for (threads[0..spawned]) |t| t.join();
    var at: usize = 0;
    for (0..plan.parts) |p| {
        const size = plan.partLen(p);
        const part_out = out[at..][0..size];
        at += size;
        if (size == 0) continue;
        threads[spawned] = try @import("platform.zig").spawn(Part.run, .{ runs, plan, p, part_out });
        spawned += 1;
    }
    std.debug.assert(at == out.len);
}

test "radixSortFirstKey: same order as radixSortU64, ties stable, both directions" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(42);
    const r = prng.random();
    const n = 50_000;
    const vals = try allocator.alloc(f64, n);
    defer allocator.free(vals);
    for (vals) |*v| v.* = @as(f64, @floatFromInt(r.intRangeAtMost(i32, -500, 500))) / 4.0;
    vals[7] = -0.0; // sorts before 0, as in radixSortU64
    vals[8] = 0.0;

    const E = MultiKeyEntry(1, 0);
    for ([_]bool{ false, true }) |desc| {
        const entries = try allocator.alloc(E, n);
        defer allocator.free(entries);
        const keys = try allocator.alloc(SortKey, n);
        defer allocator.free(keys);
        for (vals, 0..) |v, i| {
            entries[i] = .{ .keys = .{firstKeyValue(v, desc)}, .loc = i << 24, .payload = .{} };
            keys[i] = makeSortKey(v, "", "", 0);
            keys[i].line.len = i; // carries the row number through the sort
        }
        try radixSortFirstKey(E, allocator, entries);
        try radixSortU64(allocator, keys, desc);
        for (entries, keys) |e, k| {
            try std.testing.expectEqual(@as(u64, k.line.len), e.loc >> 24);
        }
    }
}

test "CompactEntry packs offset and length" {
    const data = "abcdefghij";
    const e = CompactEntry.init(1.5, 3, 4);
    try std.testing.expectEqualStrings("defg", e.line(data));
    try std.testing.expectEqual(@as(f64, 1.5), sortableU64ToF64(e.key));
}

// ============================================================================
// Unified Sort Interface — used by all engines
// ============================================================================

/// Sort entries using the optimal strategy. Returns sorted slice ready for output.
/// For heap_topk: only the top K entries are returned (already sorted).
/// For radix/comparison: all entries are sorted; caller applies LIMIT during output.
pub fn sortEntries(
    allocator: Allocator,
    items: []SortKey,
    descending: bool,
    limit: ?usize,
) ![]SortKey {
    const all_numeric = blk: {
        for (items) |entry| {
            if (std.math.isNan(entry.numeric_key)) break :blk false;
        }
        break :blk true;
    };

    const strategy = chooseStrategy(items.len, limit, all_numeric);

    switch (strategy) {
        .heap_topk => {
            const k = limit orelse items.len;
            var heap = try TopKHeap.init(allocator, k, descending);
            defer heap.deinit();

            for (items) |entry| {
                heap.insert(entry);
            }

            const sorted = heap.getSorted();
            // Copy results back to the beginning of items
            @memcpy(items[0..sorted.len], sorted);
            return items[0..sorted.len];
        },
        .radix => {
            try radixSortU64(allocator, items, descending);
            if (limit) |k| {
                return items[0..@min(k, items.len)];
            }
            return items;
        },
        .comparison => {
            const Ctx = struct {
                desc: bool,
                pub fn lessThan(ctx: @This(), a: SortKey, b: SortKey) bool {
                    // An empty value's radix key places it (nullRadixKey).
                    if (isNullKey(a) or isNullKey(b)) {
                        if (ctx.desc) return a.radix_key > b.radix_key else return a.radix_key < b.radix_key;
                    }
                    const a_is_num = !std.math.isNan(a.numeric_key);
                    const b_is_num = !std.math.isNan(b.numeric_key);
                    if (a_is_num and b_is_num) {
                        if (ctx.desc) return b.numeric_key < a.numeric_key else return a.numeric_key < b.numeric_key;
                    }
                    if (ctx.desc) return std.mem.lessThan(u8, b.sort_key, a.sort_key) else return std.mem.lessThan(u8, a.sort_key, b.sort_key);
                }
            };
            std.mem.sort(SortKey, items, Ctx{ .desc = descending }, Ctx.lessThan);
            if (limit) |k| {
                return items[0..@min(k, items.len)];
            }
            return items;
        },
    }
}

// ============================================================================
// Tests
// ============================================================================

test "f64 to sortable u64 preserves order" {
    const vals = [_]f64{ -1000.0, -1.0, -0.0, 0.0, 0.001, 1.0, 100.0, 1000.0 };
    var prev: u64 = 0;
    for (vals) |v| {
        const key = f64ToSortableU64(v);
        try std.testing.expect(key >= prev);
        prev = key;
    }
}

test "f64 roundtrip through sortable u64" {
    const vals = [_]f64{ -999.5, -1.0, 0.0, 1.0, 42.0, 99999.0 };
    for (vals) |v| {
        const key = f64ToSortableU64(v);
        const back = sortableU64ToF64(key);
        try std.testing.expectEqual(v, back);
    }
}

test "string to sortable u64 preserves lexicographic order" {
    const a = stringToSortableU64("Alice");
    const b = stringToSortableU64("Bob");
    const c = stringToSortableU64("Charlie");
    const z = stringToSortableU64("Zebra");
    try std.testing.expect(a < b);
    try std.testing.expect(b < c);
    try std.testing.expect(c < z);
}

test "TopKHeap finds top 3 ascending" {
    const allocator = std.testing.allocator;
    var heap = try TopKHeap.init(allocator, 3, false);
    defer heap.deinit();

    const vals = [_]f64{ 50, 10, 80, 30, 90, 20, 70 };
    for (vals) |v| {
        heap.insert(makeSortKey(v, "", "", 0));
    }

    const sorted = heap.getSorted();
    try std.testing.expectEqual(@as(usize, 3), sorted.len);
    // ASC top 3: 10, 20, 30
    try std.testing.expectEqual(@as(f64, 10), sortableU64ToF64(sorted[0].radix_key));
    try std.testing.expectEqual(@as(f64, 20), sortableU64ToF64(sorted[1].radix_key));
    try std.testing.expectEqual(@as(f64, 30), sortableU64ToF64(sorted[2].radix_key));
}

test "TopKHeap finds top 3 descending" {
    const allocator = std.testing.allocator;
    var heap = try TopKHeap.init(allocator, 3, true);
    defer heap.deinit();

    const vals = [_]f64{ 50, 10, 80, 30, 90, 20, 70 };
    for (vals) |v| {
        heap.insert(makeSortKey(v, "", "", 0));
    }

    const sorted = heap.getSorted();
    try std.testing.expectEqual(@as(usize, 3), sorted.len);
    // DESC top 3: 90, 80, 70
    try std.testing.expectEqual(@as(f64, 90), sortableU64ToF64(sorted[0].radix_key));
    try std.testing.expectEqual(@as(f64, 80), sortableU64ToF64(sorted[1].radix_key));
    try std.testing.expectEqual(@as(f64, 70), sortableU64ToF64(sorted[2].radix_key));
}

test "radix sort ascending" {
    const allocator = std.testing.allocator;
    var items = [_]SortKey{
        makeSortKey(50, "", "", 0),
        makeSortKey(10, "", "", 0),
        makeSortKey(80, "", "", 0),
        makeSortKey(30, "", "", 0),
        makeSortKey(20, "", "", 0),
    };

    try radixSortU64(allocator, &items, false);

    try std.testing.expectEqual(@as(f64, 10), sortableU64ToF64(items[0].radix_key));
    try std.testing.expectEqual(@as(f64, 20), sortableU64ToF64(items[1].radix_key));
    try std.testing.expectEqual(@as(f64, 30), sortableU64ToF64(items[2].radix_key));
    try std.testing.expectEqual(@as(f64, 50), sortableU64ToF64(items[3].radix_key));
    try std.testing.expectEqual(@as(f64, 80), sortableU64ToF64(items[4].radix_key));
}

test "radix sort with negative numbers" {
    const allocator = std.testing.allocator;
    var items = [_]SortKey{
        makeSortKey(10, "", "", 0),
        makeSortKey(-5, "", "", 0),
        makeSortKey(0, "", "", 0),
        makeSortKey(-100, "", "", 0),
        makeSortKey(50, "", "", 0),
    };

    try radixSortU64(allocator, &items, false);

    try std.testing.expectEqual(@as(f64, -100), sortableU64ToF64(items[0].radix_key));
    try std.testing.expectEqual(@as(f64, -5), sortableU64ToF64(items[1].radix_key));
    try std.testing.expectEqual(@as(f64, 0), sortableU64ToF64(items[2].radix_key));
    try std.testing.expectEqual(@as(f64, 10), sortableU64ToF64(items[3].radix_key));
    try std.testing.expectEqual(@as(f64, 50), sortableU64ToF64(items[4].radix_key));
}

test "chooseStrategy selects heap for small limit" {
    try std.testing.expectEqual(SortStrategy.heap_topk, chooseStrategy(100000, 10, true));
    try std.testing.expectEqual(SortStrategy.heap_topk, chooseStrategy(100000, 100, true));
    // HEAP_MAX_K is arch-dependent (2048 on ARM, 1024 on x86), so test with a value that fits both
    try std.testing.expectEqual(SortStrategy.heap_topk, chooseStrategy(100000, 512, true));
}

test "chooseStrategy selects radix for large numeric data" {
    try std.testing.expectEqual(SortStrategy.radix, chooseStrategy(100000, null, true));
    try std.testing.expectEqual(SortStrategy.radix, chooseStrategy(100000, 90000, true));
}

test "chooseStrategy selects comparison for string data" {
    try std.testing.expectEqual(SortStrategy.comparison, chooseStrategy(100000, null, false));
    try std.testing.expectEqual(SortStrategy.comparison, chooseStrategy(100000, 90000, false));
}

test "chooseStrategy selects comparison for small datasets" {
    try std.testing.expectEqual(SortStrategy.comparison, chooseStrategy(100, null, true));
}

test "sortEntries unified interface ascending" {
    const allocator = std.testing.allocator;
    var items_arr = [_]SortKey{
        makeSortKey(50, "", "line50", 0),
        makeSortKey(10, "", "line10", 0),
        makeSortKey(80, "", "line80", 0),
    };
    const result = try sortEntries(allocator, &items_arr, false, null);
    try std.testing.expectEqual(@as(f64, 10), sortableU64ToF64(result[0].radix_key));
    try std.testing.expectEqual(@as(f64, 50), sortableU64ToF64(result[1].radix_key));
    try std.testing.expectEqual(@as(f64, 80), sortableU64ToF64(result[2].radix_key));
}

test "sortEntries with limit" {
    const allocator = std.testing.allocator;
    var items_arr = [_]SortKey{
        makeSortKey(50, "", "", 0),
        makeSortKey(10, "", "", 0),
        makeSortKey(80, "", "", 0),
        makeSortKey(30, "", "", 0),
        makeSortKey(90, "", "", 0),
    };
    const result = try sortEntries(allocator, &items_arr, false, 2);
    try std.testing.expectEqual(@as(usize, 2), result.len);
    try std.testing.expectEqual(@as(f64, 10), sortableU64ToF64(result[0].radix_key));
    try std.testing.expectEqual(@as(f64, 30), sortableU64ToF64(result[1].radix_key));
}

test "TopKHeap.rejectsDecimal only drops values insert would drop" {
    const simd = @import("simd.zig");
    var prng = std.Random.DefaultPrng.init(0xbeef);
    const rnd = prng.random();
    var bufs: [4000][24]u8 = undefined;
    const genRaw = struct {
        fn f(r: std.Random, buf: *[24]u8) []const u8 {
            return switch (r.uintLessThan(u8, 10)) {
                0 => std.fmt.bufPrint(buf, "{d}", .{r.intRangeAtMost(i64, -30, 30)}) catch unreachable,
                1 => std.fmt.bufPrint(buf, "-0.{d}", .{r.uintLessThan(u32, 100)}) catch unreachable,
                2 => std.fmt.bufPrint(buf, "abc{d}", .{r.uintLessThan(u32, 100)}) catch unreachable,
                3 => std.fmt.bufPrint(buf, "{d}.", .{r.uintLessThan(u32, 100)}) catch unreachable,
                4 => std.fmt.bufPrint(buf, "0.99999999999999999{d}", .{r.uintLessThan(u32, 10)}) catch unreachable,
                5 => std.fmt.bufPrint(buf, "1{d}", .{r.int(u64)}) catch unreachable,
                else => std.fmt.bufPrint(buf, "{d}.{d:0>2}", .{ r.intRangeAtMost(i32, -30, 30), r.uintLessThan(u32, 100) }) catch unreachable,
            };
        }
    }.f;
    for ([_]bool{ false, true }) |desc| {
        for ([_]usize{ 1, 7, 100 }) |k| {
            var heap = try TopKHeap.init(std.testing.allocator, k, desc);
            defer heap.deinit();
            var rejected: usize = 0;
            for (&bufs) |*b| {
                const raw = genRaw(rnd, b);
                const key = makeSortKey(simd.sortNumber(raw), raw, raw, 0);
                if (heap.rejectsDecimal(raw)) {
                    rejected += 1;
                    try std.testing.expect(!heap.isBetter(key, heap.items[0]));
                }
                heap.insert(key);
            }
            try std.testing.expect(rejected > 0);
        }
    }
    // Not full yet: nothing is rejected.
    var heap = try TopKHeap.init(std.testing.allocator, 3, true);
    defer heap.deinit();
    heap.insert(makeSortKey(5, "5", "", 0));
    try std.testing.expect(!heap.rejectsDecimal("1"));
}

test "per-run lessThanThenLoc sort and mergeSortedRunsMulti give the stable lexicographic sort" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x3141);
    const r = prng.random();
    inline for ([_]usize{ 1, 2, 3 }) |K| {
        const E = MultiKeyEntry(K, 0);
        for ([_]usize{ 1, 2, 4, 7 }) |n_runs| {
            const n = 5000;
            const rows = try allocator.alloc(E, n);
            defer allocator.free(rows);
            for (rows, 0..) |*e, i| {
                // Few distinct values per key, so most rows tie on some keys;
                // loc records the input position to check stability.
                inline for (0..K) |ki| {
                    const v: f64 = @floatFromInt(r.intRangeAtMost(i32, -3, 3));
                    e.keys[ki] = multiKeyValue(if (r.boolean()) v else -v * 0.5, ki == 1);
                }
                e.loc = i;
            }
            const want = try allocator.dupe(E, rows);
            defer allocator.free(want);
            std.sort.insertion(E, want, {}, E.lessThan); // stable reference

            const runs = try allocator.alloc([]const E, n_runs);
            defer allocator.free(runs);
            for (0..n_runs) |k| {
                const lo = k * n / n_runs;
                const hi = (k + 1) * n / n_runs;
                std.sort.pdq(E, rows[lo..hi], {}, E.lessThanThenLoc);
                runs[k] = rows[lo..hi];
            }
            const got = try allocator.alloc(E, n);
            defer allocator.free(got);
            try mergeSortedRunsMulti(E, allocator, runs, got, 3);
            for (want, got) |w, g| {
                try std.testing.expectEqual(w.loc, g.loc);
            }

            // Merged part by part, as the streaming output does, with more
            // parts than runs and some parts likely empty.
            for ([_]usize{ 1, 13, 200 }) |parts| {
                const plan = try planMergeMulti(E, allocator, runs, parts);
                defer plan.deinit(allocator);
                @memset(std.mem.sliceAsBytes(got), 0);
                var at: usize = 0;
                for (0..plan.parts) |p| {
                    const len = plan.partLen(p);
                    mergePartMulti(E, runs, plan, p, got[at..][0..len]);
                    at += len;
                }
                try std.testing.expectEqual(n, at);
                for (want, got) |w, g| {
                    try std.testing.expectEqual(w.loc, g.loc);
                }
            }
        }
    }
    // -0 and 0 are one value; a descending key inverts.
    try std.testing.expectEqual(multiKeyValue(0, false), multiKeyValue(-0.0, false));
    try std.testing.expect(multiKeyValue(2, true) < multiKeyValue(1, true));
}

test "an empty value sorts first or last as asked, in every strategy and direction" {
    const allocator = std.testing.allocator;
    // 0..n-1 as numbers, every 7th empty; and the same as text.
    const n = 40_000;
    for ([_]bool{ false, true }) |text| {
        for ([_]bool{ false, true }) |desc| {
            for ([_]bool{ false, true }) |nulls_first| {
                for ([_]?usize{ null, 5, 30_000 }) |limit| {
                    var bufs = try allocator.alloc([8]u8, n);
                    defer allocator.free(bufs);
                    const items = try allocator.alloc(SortKey, n);
                    defer allocator.free(items);
                    const nk = nullRadixKey(desc, nulls_first);
                    var nulls: usize = 0;
                    for (items, 0..) |*it, i| {
                        if (i % 7 == 3) {
                            it.* = makeSortKey(std.math.nan(f64), "", "", nk);
                            nulls += 1;
                        } else if (text) {
                            const s = std.fmt.bufPrint(&bufs[i], "k{d:0>6}", .{i}) catch unreachable;
                            it.* = makeSortKey(std.math.nan(f64), s, s, nk);
                        } else {
                            it.* = makeSortKey(@floatFromInt(i), "", "x", nk);
                        }
                    }
                    const sorted = try sortEntries(allocator, items, desc, limit);
                    const want_len = @min(limit orelse n, n);
                    try std.testing.expectEqual(want_len, sorted.len);
                    for (sorted, 0..) |e, pos| {
                        const null_here = if (nulls_first) pos < nulls else pos >= n - nulls;
                        try std.testing.expectEqual(null_here, isNullKey(e));
                    }
                    // The values in between keep their direction.
                    var prev: ?SortKey = null;
                    for (sorted) |e| {
                        if (isNullKey(e)) continue;
                        if (prev) |p| {
                            const before = if (text) std.mem.lessThan(u8, p.sort_key, e.sort_key) else p.numeric_key < e.numeric_key;
                            try std.testing.expectEqual(!desc, before);
                        }
                        prev = e;
                    }
                }
            }
        }
    }
}

test "top-K orders text values that share their first 8 bytes" {
    const allocator = std.testing.allocator;
    var bufs: [2000][24]u8 = undefined;
    var vals: [2000][]const u8 = undefined;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    for (&bufs, &vals) |*b, *v| v.* = std.fmt.bufPrint(b, "commonprefix_{d:0>5}", .{r.intRangeLessThan(u32, 0, 100_000)}) catch unreachable;
    const sorted_vals = try allocator.dupe([]const u8, &vals);
    defer allocator.free(sorted_vals);
    std.mem.sort([]const u8, sorted_vals, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    for ([_]bool{ false, true }) |desc| {
        var items: [2000]SortKey = undefined;
        for (&items, vals) |*it, v| it.* = makeSortKey(std.math.nan(f64), v, v, 0);
        const got = try sortEntries(allocator, &items, desc, 10);
        for (got, 0..) |e, i| {
            const want = if (desc) sorted_vals[sorted_vals.len - 1 - i] else sorted_vals[i];
            try std.testing.expectEqualStrings(want, e.sort_key);
        }
    }
}
