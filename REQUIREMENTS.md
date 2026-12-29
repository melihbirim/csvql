# Requirements: csvql playground

Status: requirements agreed 2026-12-29. First version built and deployed the same day to Cloudflare Pages (`csvql.pages.dev`). The optional real dataset is not built. The spike section below is a record of the feasibility test, not of the shipped code.

## Goal

csvql has enough functionality to attract developers. Discovery and experimentation must be effortless: a developer runs their first query within seconds of landing, with nothing to install and nothing to sign up for.

This is the highest priority.

## Product requirements

| # | Requirement |
|---|---|
| R1 | Drag and drop a CSV onto the page. |
| R2 | Execute SQL directly in the browser, with the real Zig engine compiled to WebAssembly. |
| R3 | A sample dataset of one million rows is one click away. |
| R4 | Every query shows its execution time. |
| R5 | Data never leaves the user's device. No upload, no server-side query. |
| R6 | Every query shows the equivalent CLI command. |
| R7 | No registration. No installation. |

## Decisions

| Topic | Decision |
|---|---|
| Domain | `csvql.birim.one` |
| Hosting | Cloudflare Pages (static; it can send the COOP/COEP headers threads need) |
| Threads | Multi-threaded WASM from the first release |
| Sample data | Generated in the browser by default (no download); a real dataset as an optional download |

## Open questions

1. Is there a file-size ceiling for drag and drop? wasm32 memory tops out at 4 GB; the input and the result both live in it.
2. Does the playground live in this repo (for example `web/`) or in its own?
3. Which real dataset for the optional download?
4. What should the page do in a browser without cross-origin isolation or threads: run on one thread, or refuse?

## Feasibility spike (2026-12-29)

Question: can the engine be ported to WebAssembly with threads, without major changes?

Answer: yes. A scratch copy of `src/` built for `wasm32-wasi` with threads and ran real queries on a worker pool, with output byte-identical to the native binary.

### What was built

- Target: `wasm32-wasi`, `-mcpu=generic+atomics+bulk_memory+simd128`, shared imported memory, reactor model, `ReleaseFast`, Zig 0.15.2.
- A new 35-line root file exporting `csvql_alloc`, `csvql_free` and `csvql_run(sql, len, threads)`; the result goes to fd 1.
- Host: Node 22 with a worker pool and a small in-memory WASI shim (about 100 lines of JavaScript).

### Changes the engine needed

About 40 changed lines in 9 existing files. None touches query logic.

| Blocker | Where | Change in the spike |
|---|---|---|
| `std.Thread.spawn` needs an allocator on WASI | 23 spawn sites in 8 files | Pass `.allocator` in the spawn config |
| `std.heap.page_allocator` does not compile for threaded wasm | 10 uses | Override once from the root file (`root.os.heap.page_allocator`) |
| `mmap` does not exist | `file_map.map`, `unmap`, `releaseRange` | Read the file into memory on WASI; release is a no-op |
| 64-bit atomics rejected on wasm32 | 4 `std.atomic.Value(u64)` | `usize` |
| `u64` used where `usize` is expected | 6 expressions in `text_code.zig`, `join_index.zig`, `parallel_mmap.zig`, `engine.zig` | `@intCast` |
| libc `malloc` is not thread-safe in Zig's bundled wasi-libc (emmalloc): the heap was corrupted on the third threaded run | allocator | A mutex around it (`std.heap.ThreadSafeAllocator`) |

Not needed: any change to the parser, SIMD code (`@Vector` maps to wasm `simd128`), sorting, grouping or joins.

### What the host must provide

- `wasi.thread-spawn`: must return synchronously, so workers are started ahead of time and woken through a `SharedArrayBuffer` mailbox with `Atomics.notify`. Each worker instantiates the same module on the same memory and calls `wasi_thread_start`.
- 21 `wasi_snapshot_preview1` imports. Engine workers open the input file themselves, so the file table and the file bytes are shared by every worker.
- The engine call blocks, so in a browser it must run in a Worker, never on the page's main thread.

### Results

1,000,000 rows, 50 MB, 7 columns. 4-core Linux VM, Node 22. Third run of each query. All 20 comparisons (10 queries at 1 and 4 threads) were byte-identical to native.

| Query | WASM, 1 thread | WASM, 4 threads | Native, 4 threads |
|---|---|---|---|
| `COUNT(*)` | 57 ms | 43 ms | 6 ms |
| `WHERE amount > 990 AND city = 'Tokyo'` | 120 ms | 66 ms | 23 ms |
| `ORDER BY amount DESC LIMIT 10` | 51 ms | 30 ms | 17 ms |
| `SELECT * ORDER BY amount DESC` (all rows out) | 336 ms | 167 ms | 103 ms |
| `GROUP BY category, city` with `AVG`, `MAX` | 151 ms | 118 ms | 41 ms |
| `SELECT DISTINCT city` | 64 ms | 48 ms | 18 ms |
| `GROUP BY customer ORDER BY total DESC LIMIT 5` | 140 ms | 113 ms | 54 ms |
| `LIMIT 20` with `UPPER` and arithmetic | 28 ms | 28 ms | 3 ms |
| Self-join on `id` with a filter | 446 ms | 260 ms | 90 ms |
| `SELECT *` (all rows out) | 235 ms | 104 ms | 81 ms |

Native timings include process start; WASM timings are the engine call only.

Binary size: 2.8 MB stripped, 738 KB gzipped.

### What the spike did not prove

- **It ran in Node, not in a browser.** Chrome shares Node's WASM engine, so the risk there is low. Firefox and Safari are untested.
- **Thread scaling is weak** (1.2x to 2.3x on 4 threads; native gets more). Two known suspects, neither measured: every query copies the whole file into memory first (a fixed cost of roughly 25 ms on 50 MB, visible in the `LIMIT 20` row), and every allocation takes one global lock.
- Spill files for sorts larger than memory are not supported by the shim (`fd_pwrite` returns "not supported"). No test query reached that path.
- Pipes, stdin, XLSX input, the MCP server and the installer were not built for wasm; the playground does not need them.
- The repository's test suite was not run against the wasm build.

### Design consequences

1. A dropped file should be written once into WASM memory and registered by name, and `file_map.map` should return that slice. That removes the per-query copy and halves peak memory.
2. The global allocator lock should be replaced or avoided on hot paths before timings are published on the page.
3. The wasm build must be a build target in `build.zig` and built in CI, or it will rot.
4. The wasm changes belong behind `builtin.os.tag == .wasi` checks so the native build is unchanged.
