//! What differs on a target that is not a desktop OS. Today that is
//! `wasm32-wasi`, the build the browser playground runs (src/wasm.zig).
const std = @import("std");
const builtin = @import("builtin");

pub const is_wasi = builtin.os.tag == .wasi;

/// `std.Thread.spawn(.{}, f, args)`, which is all this is off WASI.
///
/// On WASI std's spawn has a race (Zig 0.15.2, std/Thread.zig,
/// WasiThreadImpl): the host starts the thread, and only once the host call
/// returns does the spawner store the thread's id. A thread that has already
/// finished by then cleared that id first, the spawner writes it back, and
/// `join` waits forever for it to clear. It showed as a query that never
/// returned, now and then, on a machine under load. So here a new thread
/// first waits at a gate that its spawner opens after `spawn` has returned,
/// which is after the id is stored.
pub fn spawn(comptime f: anytype, args: anytype) std.Thread.SpawnError!std.Thread {
    if (!is_wasi) return std.Thread.spawn(.{}, f, args);

    // WASI has no kernel to give a thread its stack: std takes it from an
    // allocator and refuses to spawn without one.
    const a = std.heap.page_allocator;
    const Gate = std.atomic.Value(u32);
    const gate = try a.create(Gate);
    gate.* = .init(0);
    const Gated = struct {
        fn run(g: *Gate, inner: @TypeOf(args)) @typeInfo(@TypeOf(f)).@"fn".return_type.? {
            while (g.load(.acquire) == 0) std.Thread.Futex.wait(g, 0);
            std.heap.page_allocator.destroy(g);
            return @call(.auto, f, inner);
        }
    };
    const thread = std.Thread.spawn(.{ .allocator = a }, Gated.run, .{ gate, args }) catch |err| {
        a.destroy(gate);
        return err;
    };
    gate.store(1, .release);
    std.Thread.Futex.wake(gate, 1);
    return thread;
}
