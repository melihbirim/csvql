const std = @import("std");
const Allocator = std.mem.Allocator;
const builtin = @import("builtin");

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
    return key;
}

/// Build a SortKey from the pre-parsed numeric_key and raw sort string.
/// Automatically chooses numeric or string key encoding.
pub fn makeSortKey(numeric_key: f64, sort_key: []const u8, line: []const u8) SortKey {
    const is_numeric = !std.math.isNan(numeric_key);
    return SortKey{
        .radix_key = if (is_numeric) f64ToSortableU64(numeric_key) else stringToSortableU64(sort_key),
        .numeric_key = numeric_key,
        .sort_key = sort_key,
        .line = line,
    };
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
        if (self.descending) {
            return a.radix_key > b.radix_key;
        } else {
            return a.radix_key < b.radix_key;
        }
    }

    /// Is `a` "worse" than `b`? (Used for heap property: parent is worst)
    fn isWorse(self: *const TopKHeap, a: SortKey, b: SortKey) bool {
        if (self.descending) {
            return a.radix_key < b.radix_key;
        } else {
            return a.radix_key > b.radix_key;
        }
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
                if (ctx.desc) return a.radix_key > b.radix_key else return a.radix_key < b.radix_key;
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

/// Stable LSD radix sort of compact entries by key, in place, with one
/// scratch array of the same size. Rows with equal keys keep their order,
/// which is file order, as with radixSortU64.
pub fn radixSortCompact(allocator: Allocator, items: []CompactEntry, descending: bool) !void {
    if (items.len <= 1) return;
    const xor_mask: u64 = if (descending) 0xFFFFFFFFFFFFFFFF else 0;

    // Skip byte positions where every key has the same byte.
    var byte_varies = [_]bool{false} ** 8;
    const first = items[0].key ^ xor_mask;
    for (items[1..]) |e| {
        const diff = (e.key ^ xor_mask) ^ first;
        for (0..8) |b| {
            if ((diff >> @intCast(b * 8)) & 0xFF != 0) byte_varies[b] = true;
        }
    }

    const temp = try allocator.alloc(CompactEntry, items.len);
    defer allocator.free(temp);
    var src = items;
    var dst = temp;
    for (0..8) |b| {
        if (!byte_varies[b]) continue;
        const shift: u6 = @intCast(b * 8);
        var counts = [_]usize{0} ** 256;
        for (src) |e| counts[@as(u8, @truncate((e.key ^ xor_mask) >> shift))] += 1;
        var total: usize = 0;
        for (&counts) |*c| {
            const n = c.*;
            c.* = total;
            total += n;
        }
        for (src) |e| {
            const byte: u8 = @truncate((e.key ^ xor_mask) >> shift);
            dst[counts[byte]] = e;
            counts[byte] += 1;
        }
        const t = src;
        src = dst;
        dst = t;
    }
    if (src.ptr != items.ptr) @memcpy(items, src);
}

/// Merges runs, each sorted by radixSortCompact in the same direction, into
/// `out` (whose length is the sum of the runs') on up to `num_threads`
/// threads. Equal keys come out run by run in run order, so if the runs are
/// consecutive pieces of the input, the result is the stable sort of the
/// whole: the same as radixSortCompact on the concatenation.
///
/// The key range is cut at boundaries sampled from the runs; each thread
/// merges one range from every run. All rows with one key fall in one range,
/// so a file where most rows share a key merges mostly on one thread, which
/// is correct, only not parallel.
pub fn mergeSortedRuns(
    allocator: Allocator,
    runs: []const []const CompactEntry,
    out: []CompactEntry,
    descending: bool,
    num_threads: usize,
) !void {
    const xor_mask: u64 = if (descending) 0xFFFFFFFFFFFFFFFF else 0;
    const parts = @max(@as(usize, 1), num_threads);

    // Boundaries: `parts - 1` keys chosen from evenly spaced samples of the runs.
    const samples_per_run: usize = 64 * parts;
    var samples = std.ArrayList(u64){};
    defer samples.deinit(allocator);
    for (runs) |run| {
        if (run.len == 0) continue;
        const n = @min(samples_per_run, run.len);
        for (0..n) |s| try samples.append(allocator, run[s * run.len / n].key ^ xor_mask);
    }
    std.mem.sort(u64, samples.items, {}, std.sort.asc(u64));

    // bounds[p] = key range start of part p (part p holds keys in
    // [bounds[p], bounds[p+1])); part 0 starts at the smallest key.
    const bounds = try allocator.alloc(u64, parts + 1);
    defer allocator.free(bounds);
    bounds[0] = 0;
    for (1..parts) |p| {
        bounds[p] = if (samples.items.len == 0) std.math.maxInt(u64) else samples.items[p * samples.items.len / parts];
    }
    bounds[parts] = std.math.maxInt(u64);

    // cuts[p * runs.len + r] = first index in run r with key >= bounds[p].
    const cuts = try allocator.alloc(usize, (parts + 1) * runs.len);
    defer allocator.free(cuts);
    for (0..parts + 1) |p| {
        for (runs, 0..) |run, r| {
            cuts[p * runs.len + r] = if (p == 0) 0 else if (p == parts) run.len else lowerBound(run, bounds[p], xor_mask);
        }
    }

    const Part = struct {
        runs: []const []const CompactEntry,
        cuts: []const usize,
        p: usize,
        out: []CompactEntry,
        xor_mask: u64,

        fn run(self: @This()) void {
            const k = self.runs.len;
            var heads: [256]usize = undefined;
            var ends: [256]usize = undefined;
            for (0..k) |r| {
                heads[r] = self.cuts[self.p * k + r];
                ends[r] = self.cuts[(self.p + 1) * k + r];
            }
            for (self.out) |*slot| {
                // Smallest key; on a tie the earlier run wins (strict <).
                var best: usize = k;
                var best_key: u64 = 0;
                for (0..k) |r| {
                    if (heads[r] == ends[r]) continue;
                    const key = self.runs[r][heads[r]].key ^ self.xor_mask;
                    if (best == k or key < best_key) {
                        best = r;
                        best_key = key;
                    }
                }
                slot.* = self.runs[best][heads[best]];
                heads[best] += 1;
            }
        }
    };

    if (runs.len > 256) return error.TooManyRuns;
    const threads = try allocator.alloc(std.Thread, parts);
    defer allocator.free(threads);
    var spawned: usize = 0;
    defer for (threads[0..spawned]) |t| t.join();
    var at: usize = 0;
    for (0..parts) |p| {
        var size: usize = 0;
        for (0..runs.len) |r| size += cuts[(p + 1) * runs.len + r] - cuts[p * runs.len + r];
        const part = Part{ .runs = runs, .cuts = cuts, .p = p, .out = out[at..][0..size], .xor_mask = xor_mask };
        at += size;
        if (size == 0) continue;
        threads[spawned] = try std.Thread.spawn(.{}, Part.run, .{part});
        spawned += 1;
    }
    std.debug.assert(at == out.len);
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
    if (runs.len > 256) return error.TooManyRuns;
    const parts = @max(@as(usize, 1), parts_wanted);

    const samples_per_run: usize = 64 * parts;
    var samples = std.ArrayList(E){};
    defer samples.deinit(allocator);
    for (runs) |run| {
        if (run.len == 0) continue;
        const n = @min(samples_per_run, run.len);
        for (0..n) |s| try samples.append(allocator, run[s * run.len / n]);
    }
    std.mem.sort(E, samples.items, {}, E.lessThan);

    // cuts[p * runs.len + r] = first index in run r not below part p's
    // starting bound; part 0 starts at 0 and the last part ends at run.len.
    const cuts = try allocator.alloc(usize, (parts + 1) * runs.len);
    for (0..parts + 1) |p| {
        for (runs, 0..) |run, r| {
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
        threads[spawned] = try std.Thread.spawn(.{}, Part.run, .{ runs, plan, p, part_out });
        spawned += 1;
    }
    std.debug.assert(at == out.len);
}

/// First index in `run` (sorted ascending by key ^ xor_mask) whose key is >= `bound`.
fn lowerBound(run: []const CompactEntry, bound: u64, xor_mask: u64) usize {
    var lo: usize = 0;
    var hi: usize = run.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (run[mid].key ^ xor_mask < bound) lo = mid + 1 else hi = mid;
    }
    return lo;
}

test "mergeSortedRuns: same result as one stable sort of the whole, ties and skew included" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    // distinct values: 3 (heavy ties), 1 (every key equal), 1000
    for ([_]i32{ 3, 1, 1000 }) |spread| {
        for ([_]usize{ 1, 3, 4, 7 }) |n_runs| {
            for ([_]bool{ false, true }) |desc| {
                const n = 20_000;
                const all = try allocator.alloc(CompactEntry, n);
                defer allocator.free(all);
                for (all, 0..) |*e, i| e.* = CompactEntry.init(@floatFromInt(r.intRangeLessThan(i32, 0, spread)), i, 1);

                // Runs: consecutive pieces of uneven size, one of them empty.
                const runs = try allocator.alloc([]CompactEntry, n_runs);
                defer allocator.free(runs);
                var at: usize = 0;
                for (runs, 0..) |*run, k| {
                    const len = if (k == n_runs - 1) n - at else if (k == 1) 0 else (n - at) / 3;
                    run.* = try allocator.dupe(CompactEntry, all[at..][0..len]);
                    at += len;
                    try radixSortCompact(allocator, run.*, desc);
                }
                defer for (runs) |run| allocator.free(run);

                const merged = try allocator.alloc(CompactEntry, n);
                defer allocator.free(merged);
                const const_runs = try allocator.alloc([]const CompactEntry, n_runs);
                defer allocator.free(const_runs);
                for (runs, 0..) |run, k| const_runs[k] = run;
                try mergeSortedRuns(allocator, const_runs, merged, desc, 4);

                try radixSortCompact(allocator, all, desc);
                for (all, merged) |a, m| {
                    try std.testing.expectEqual(a.key, m.key);
                    try std.testing.expectEqual(a.loc, m.loc);
                }
            }
        }
    }
}

test "radixSortCompact: same order as radixSortU64, ties stable, both directions" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(42);
    const r = prng.random();
    const n = 50_000;
    const vals = try allocator.alloc(f64, n);
    defer allocator.free(vals);
    for (vals) |*v| v.* = @as(f64, @floatFromInt(r.intRangeAtMost(i32, -500, 500))) / 4.0;

    for ([_]bool{ false, true }) |desc| {
        const compact = try allocator.alloc(CompactEntry, n);
        defer allocator.free(compact);
        const keys = try allocator.alloc(SortKey, n);
        defer allocator.free(keys);
        for (vals, 0..) |v, i| {
            compact[i] = CompactEntry.init(v, i, 1);
            keys[i] = makeSortKey(v, "", "");
            keys[i].line.len = i; // carries the row number through the sort
        }
        try radixSortCompact(allocator, compact, desc);
        try radixSortU64(allocator, keys, desc);
        for (compact, keys) |c, k| {
            try std.testing.expectEqual(k.radix_key, c.key);
            try std.testing.expectEqual(@as(u64, k.line.len), c.loc >> 24);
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
        heap.insert(makeSortKey(v, "", ""));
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
        heap.insert(makeSortKey(v, "", ""));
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
        makeSortKey(50, "", ""),
        makeSortKey(10, "", ""),
        makeSortKey(80, "", ""),
        makeSortKey(30, "", ""),
        makeSortKey(20, "", ""),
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
        makeSortKey(10, "", ""),
        makeSortKey(-5, "", ""),
        makeSortKey(0, "", ""),
        makeSortKey(-100, "", ""),
        makeSortKey(50, "", ""),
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
        makeSortKey(50, "", "line50"),
        makeSortKey(10, "", "line10"),
        makeSortKey(80, "", "line80"),
    };
    const result = try sortEntries(allocator, &items_arr, false, null);
    try std.testing.expectEqual(@as(f64, 10), sortableU64ToF64(result[0].radix_key));
    try std.testing.expectEqual(@as(f64, 50), sortableU64ToF64(result[1].radix_key));
    try std.testing.expectEqual(@as(f64, 80), sortableU64ToF64(result[2].radix_key));
}

test "sortEntries with limit" {
    const allocator = std.testing.allocator;
    var items_arr = [_]SortKey{
        makeSortKey(50, "", ""),
        makeSortKey(10, "", ""),
        makeSortKey(80, "", ""),
        makeSortKey(30, "", ""),
        makeSortKey(90, "", ""),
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
                const key = makeSortKey(simd.parseFloatFast(raw) catch std.math.nan(f64), raw, raw);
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
    heap.insert(makeSortKey(5, "5", ""));
    try std.testing.expect(!heap.rejectsDecimal("1"));
}

test "per-run lessThanThenLoc sort and mergeSortedRunsMulti give the stable lexicographic sort" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x3141);
    const r = prng.random();
    inline for ([_]usize{ 2, 3 }) |K| {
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
