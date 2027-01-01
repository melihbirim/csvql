//! csvql for the browser: the engine as a `wasm32-wasi` module with threads.
//!
//! Build: zig build wasm -Doptimize=ReleaseFast   (→ zig-out/playground/)
//!
//! The host (web/) gives the module a shared memory, a WASI file layer whose
//! files are byte ranges of that same memory, and a pool of workers for
//! `wasi.thread-spawn`. Nothing is read from or sent to a network: a file the
//! user drops is copied once into this memory and queried there.
//!
//! Exports:
//!   csvql_alloc / csvql_free   memory for the SQL text and for file contents
//!   csvql_run                  run one query; the result goes to fd 1,
//!                              an error message to fd 2
const std = @import("std");
const parser = @import("parser.zig");
const engine = @import("engine.zig");
const options_mod = @import("options.zig");

/// Zig's own page allocator does not build for wasm with threads, and the
/// malloc of the bundled wasi-libc (emmalloc) takes no lock: two workers
/// allocating at once corrupted its heap. So every allocation of the engine,
/// `std.heap.page_allocator` included (std reads this override), goes
/// through malloc under one mutex.
// ponytail: one global lock; give workers their own arenas if it shows in profiles
var locked: std.heap.ThreadSafeAllocator = .{ .child_allocator = std.heap.c_allocator };

pub const os = struct {
    pub const heap = struct {
        pub const page_allocator: std.mem.Allocator = locked.allocator();
    };
};

const gpa = std.heap.page_allocator;

/// `n` bytes, or null. The host writes SQL text and file contents here.
export fn csvql_alloc(n: usize) ?[*]u8 {
    const m = gpa.alloc(u8, n) catch return null;
    return m.ptr;
}

/// Give back what `csvql_alloc(n)` returned.
export fn csvql_free(p: [*]u8, n: usize) void {
    gpa.free(p[0..n]);
}

fn run(sql: []const u8, threads: usize, format: options_mod.OutputFormat) !void {
    var query = try parser.parse(gpa, sql);
    defer query.deinit();
    const opts = options_mod.Options{ .format = format, .table_mode = .off, .threads = threads };
    try engine.resolveQuery(gpa, &query, opts);
    try engine.execute(gpa, query, std.fs.File.stdout(), opts);
}

/// Run `sql` on `threads` workers (0 is not allowed here: the host knows the
/// core count, WASI does not). `format`: 0 CSV, 1 JSON, 2 JSONL.
/// Returns 0, or 1 after writing the same message the CLI prints to fd 2.
export fn csvql_run(sql: [*]const u8, len: usize, threads: usize, format: u32) c_int {
    const fmt: options_mod.OutputFormat = switch (format) {
        1 => .json,
        2 => .jsonl,
        else => .csv,
    };
    run(sql[0..len], @max(threads, 1), fmt) catch |err| {
        var buf: [512]u8 = undefined;
        const msg = if (engine.describeError(err)) |text|
            std.fmt.bufPrint(&buf, "{s} ({s})", .{ text, @errorName(err) }) catch @errorName(err)
        else
            @errorName(err);
        std.fs.File.stderr().writeAll(msg) catch {};
        if (engine.errorLine(err)) |line|
            std.fs.File.stderr().writeAll(std.fmt.bufPrint(&buf, "\nfirst at line {d}", .{line}) catch "") catch {};
        return 1;
    };
    return 0;
}
