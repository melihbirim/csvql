# csvql

SQL `SELECT` on CSV files where they sit. One Zig binary, no import step, no server.

Read `REQUIREMENTS.md` first: it holds the current priority (the browser playground), the decisions already made and the open questions.

## Working rules

- Ask before writing code. Requirements and questions come first.
- Keep changes focused: one logical change per pull request.
- Output must stay byte-identical to the existing engine. Performance claims need a measurement.
- Do not publish a timing on the site or in docs that was not measured.

## Layout

| Path | What |
|---|---|
| `src/main.zig` | CLI entry point |
| `src/lib.zig` | C ABI shared library (Python, FFI) |
| `src/node_binding.zig`, `nodejs/` | Node.js addon and package |
| `src/engine.zig` | `engine.execute`, the single entry point for every query, and its routing |
| `src/parser.zig` | SQL parser |
| `src/parallel_mmap.zig` | Parallel scan and sort over a mapped file |
| `src/file_map.zig` | File mapping; the one place the engine calls `mmap` |
| `src/mcp.zig` | MCP server |
| `python/` | Python package |
| `docs/` | GitHub Pages site (Jekyll) |
| `bench/` | Benchmarks and the DuckDB differential correctness suite |
| `tests/` | Unit and regression tests |

`ARCHITECTURE.md` explains the execution tiers. `SQL_REFERENCE.md` lists the supported SQL. `CORRECTNESS.md` explains how results are verified.

## Build and test

Zig 0.15.2.

```bash
zig build -Doptimize=ReleaseFast     # zig-out/bin/csvql
zig build test                       # unit tests
zig build verify -Doptimize=ReleaseFast   # diff against DuckDB (needs duckdb in PATH)
zig build lib -Doptimize=ReleaseFast # shared library
```

## Playground (in progress)

- Target: `csvql.birim.one` on Cloudflare Pages, multi-threaded WASM, data stays in the browser.
- The engine builds for `wasm32-wasi` with threads after small, mechanical changes. The exact list and the measurements are in `REQUIREMENTS.md` under "Feasibility spike".
- There is no wasm build target in `build.zig` yet.
- The engine assumes 64-bit `usize` in a few places. New code that indexes with a `u64` needs an `@intCast` to build for wasm32.
- Threads on WASI need an allocator in the `std.Thread.spawn` config.
