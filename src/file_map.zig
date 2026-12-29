//! Read-only memory mapping of a whole file, on POSIX and Windows.
//!
//! Windows used to fall back to readToEndAlloc: a single-threaded copy of the
//! entire file into the heap before the first byte was scanned, plus a
//! file-sized allocation (8 GB for an 8 GB CSV). A mapped view instead lets
//! the parallel scanners fault pages in concurrently straight from the page
//! cache, the same as mmap on POSIX.

const std = @import("std");
const builtin = @import("builtin");

const win = struct {
    const windows = std.os.windows;
    const PAGE_READONLY: windows.DWORD = 0x02;
    const FILE_MAP_READ: windows.DWORD = 0x04;

    extern "kernel32" fn CreateFileMappingW(
        hFile: windows.HANDLE,
        lpFileMappingAttributes: ?*anyopaque,
        flProtect: windows.DWORD,
        dwMaximumSizeHigh: windows.DWORD,
        dwMaximumSizeLow: windows.DWORD,
        lpName: ?windows.LPCWSTR,
    ) callconv(.winapi) ?windows.HANDLE;

    extern "kernel32" fn MapViewOfFile(
        hFileMappingObject: windows.HANDLE,
        dwDesiredAccess: windows.DWORD,
        dwFileOffsetHigh: windows.DWORD,
        dwFileOffsetLow: windows.DWORD,
        dwNumberOfBytesToMap: usize,
    ) callconv(.winapi) ?[*]u8;

    extern "kernel32" fn UnmapViewOfFile(lpBaseAddress: *const anyopaque) callconv(.winapi) windows.BOOL;
};

/// Gives back a worker's mapped pages once it has read past them, so the
/// mapped file does not count whole in the process's memory: a scan of a
/// 1 GB file held 1 GB of file pages to the end. The pages stay in the OS
/// cache; a slice kept into a released page reads it again from there, so
/// releasing never changes what is read, only what it costs to read it
/// again. Call `at` with the worker's read position, in or out of `data`.
pub const Releaser = struct {
    data: []const u8,
    /// Offset in `data` below which this worker's pages are released.
    from: usize,

    /// Bytes read between releases: one madvise per step.
    const step = 16 << 20;

    pub fn init(data: []const u8, start: usize) Releaser {
        return .{ .data = data, .from = start };
    }

    /// The worker has read up to `p`. Ignored where `p` is not in `data`
    /// (a pread or seam buffer).
    pub inline fn at(self: *Releaser, p: [*]const u8) void {
        const off = @intFromPtr(p) -% @intFromPtr(self.data.ptr);
        if (off <= self.data.len and off -% self.from >= step and off > self.from) self.release(off);
    }

    fn release(self: *Releaser, off: usize) void {
        releaseRange(self.data, self.from, off);
        self.from = off;
    }
};

/// Give back the whole pages of `data` from offset `from` to `to`, as
/// Releaser does: they read the same again, from the page cache.
pub fn releaseRange(data: []const u8, from: usize, to: usize) void {
    if (builtin.os.tag == .windows) return;
    if (comptime builtin.os.tag == .wasi) return; // nothing is mapped: see `map`
    const page = std.heap.pageSize();
    const base = @intFromPtr(data.ptr);
    const lo = std.mem.alignForward(usize, base + from, page);
    const hi = std.mem.alignBackward(usize, base + @min(to, data.len), page);
    if (hi > lo) {
        const ptr: [*]align(std.heap.page_size_min) u8 = @ptrFromInt(lo);
        if (comptime builtin.os.tag.isDarwin()) {
            if (remapped.release(ptr, hi - lo)) return;
        }
        std.posix.madvise(ptr, hi - lo, std.posix.MADV.DONTNEED) catch {};
    }
}

/// macOS keeps a mapped file's pages in the process's resident memory after
/// madvise(DONTNEED): a 1 GB scan still peaked at 1 GB. Mapping the same part
/// of the file again over its own addresses does give them back (33 MB), and
/// unlike msync(MS_INVALIDATE) leaves them in the OS cache, so the next read
/// of the file is as fast. That needs the file, which `map` keeps open here.
const remapped = struct {
    const Mapping = struct { base: usize = 0, len: usize = 0, fd: std.posix.fd_t = -1 };
    // ponytail: a fixed table under one lock, a map past 16 open files falls back to madvise
    var table: [16]Mapping = @splat(.{});
    var lock: std.Thread.Mutex = .{};

    fn add(data: []const u8, fd: std.posix.fd_t) void {
        const own = std.posix.dup(fd) catch return;
        lock.lock();
        defer lock.unlock();
        for (&table) |*m| if (m.len == 0) {
            m.* = .{ .base = @intFromPtr(data.ptr), .len = data.len, .fd = own };
            return;
        };
        std.posix.close(own);
    }

    fn remove(data: []const u8) void {
        lock.lock();
        defer lock.unlock();
        for (&table) |*m| if (m.len != 0 and m.base == @intFromPtr(data.ptr)) {
            std.posix.close(m.fd);
            m.* = .{};
            return;
        };
    }

    /// False where the pages are of no file kept here, or it could not be done.
    fn release(ptr: [*]align(std.heap.page_size_min) u8, len: usize) bool {
        const at = @intFromPtr(ptr);
        lock.lock();
        defer lock.unlock();
        for (table) |m| if (m.len != 0 and at >= m.base and at + len <= m.base + m.len) {
            _ = std.posix.mmap(ptr, len, std.posix.PROT.READ, .{ .TYPE = .SHARED, .FIXED = true }, m.fd, at - m.base) catch return false;
            return true;
        };
        return false;
    }
};

/// Ask for large pages for memory that is read all over: each place in it is
/// then found with one step less. Only whole pages of 2 MiB in it can be large,
/// and each counts whole once it is touched. Linux only, and a hint there.
pub fn hugePages(mem: []u8) void {
    if (builtin.os.tag != .linux) return;
    const page = std.heap.pageSize();
    const lo = std.mem.alignForward(usize, @intFromPtr(mem.ptr), page);
    const hi = std.mem.alignBackward(usize, @intFromPtr(mem.ptr) + mem.len, page);
    if (hi < lo + huge_page) return;
    const ptr: [*]align(std.heap.page_size_min) u8 = @ptrFromInt(lo);
    std.posix.madvise(ptr, hi - lo, std.posix.MADV.HUGEPAGE) catch {};
}

pub const huge_page = 2 << 20;

/// What the WebAssembly host provides in place of mmap.
const wasi_host = struct {
    /// The address, in this module's memory, of the whole content of the
    /// open file `fd`, or 0 where the host does not hold it.
    extern "env" fn csvql_map(fd: i32) usize;
};

/// Map `size` bytes of `file` read-only. Release with `unmap`.
/// A zero-length file yields an empty slice (neither OS can map 0 bytes).
pub fn map(file: std.fs.File, size: u64) ![]const u8 {
    if (size == 0) return &.{};
    const len = std.math.cast(usize, size) orelse return error.FileTooBig;

    if (builtin.os.tag == .windows) {
        const mapping = win.CreateFileMappingW(file.handle, null, win.PAGE_READONLY, 0, 0, null) orelse
            return error.MapFailed;
        // The view keeps the mapping object alive; the handle can go now.
        defer std.os.windows.CloseHandle(mapping);
        const ptr = win.MapViewOfFile(mapping, win.FILE_MAP_READ, 0, 0, len) orelse
            return error.MapFailed;
        return ptr[0..len];
    }

    if (comptime builtin.os.tag == .wasi) {
        // No mmap in WebAssembly. The host already holds the whole file in
        // this module's memory (src/wasm.zig), so it gives that back: no copy.
        const at = wasi_host.csvql_map(file.handle);
        if (at == 0) return error.MapFailed;
        return @as([*]const u8, @ptrFromInt(at))[0..len];
    }

    const mapped = try std.posix.mmap(null, len, std.posix.PROT.READ, .{ .TYPE = .SHARED }, file.handle, 0);
    std.posix.madvise(mapped.ptr, mapped.len, std.posix.MADV.SEQUENTIAL) catch {};
    if (comptime builtin.os.tag.isDarwin()) remapped.add(mapped, file.handle);
    return mapped;
}

pub fn unmap(data: []const u8) void {
    if (data.len == 0) return;
    if (comptime builtin.os.tag == .wasi) return; // the host owns the bytes
    if (builtin.os.tag == .windows) {
        _ = win.UnmapViewOfFile(data.ptr);
    } else {
        if (comptime builtin.os.tag.isDarwin()) remapped.remove(data);
        std.posix.munmap(@alignCast(data));
    }
}

test "map reads a file's exact bytes and unmaps" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const content = "id,name\n1,a\n2,b\n";
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = content });
    const f = try tmp.dir.openFile("t.csv", .{});
    defer f.close();
    const data = try map(f, (try f.stat()).size);
    defer unmap(data);
    try std.testing.expectEqualStrings(content, data);
}

test "map of an empty file is an empty slice" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "e.csv", .data = "" });
    const f = try tmp.dir.openFile("e.csv", .{});
    defer f.close();
    const data = try map(f, 0);
    defer unmap(data);
    try std.testing.expectEqual(@as(usize, 0), data.len);
}

test "Releaser gives pages back and they read the same again" {
    if (builtin.os.tag == .windows) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n = 3 * Releaser.step + 12345;
    {
        const f = try tmp.dir.createFile("big.bin", .{});
        defer f.close();
        var buf: [4096]u8 = undefined;
        var written: usize = 0;
        while (written < n) {
            const len = @min(buf.len, n - written);
            for (buf[0..len], written..) |*b, i| b.* = @truncate(i *% 2654435761 >> 7);
            try f.writeAll(buf[0..len]);
            written += len;
        }
    }
    const f = try tmp.dir.openFile("big.bin", .{});
    defer f.close();
    const data = try map(f, n);
    defer unmap(data);
    var r = Releaser.init(data, 100);
    var sum: u64 = 0;
    for (0..n) |i| {
        r.at(data.ptr + i);
        sum +%= data[i];
    }
    try std.testing.expect(r.from > 2 * Releaser.step);
    // Pointers outside the mapping are ignored.
    const other = [_]u8{0} ** 8;
    const before = r.from;
    r.at(&other);
    try std.testing.expectEqual(before, r.from);
    // Every byte, released or not, reads as written.
    var again: u64 = 0;
    for (data, 0..) |b, i| {
        try std.testing.expectEqual(@as(u8, @truncate(i *% 2654435761 >> 7)), b);
        again +%= b;
    }
    try std.testing.expectEqual(sum, again);
}
