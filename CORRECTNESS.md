# Correctness

csvql treats [DuckDB](https://duckdb.org) as the reference implementation and diffs its own
output against DuckDB's for every query shape it supports. This page documents what is
tested, how, and — just as important — what isn't tested yet or isn't supported at all.

Run it yourself: `zig build verify -Doptimize=ReleaseFast` (or directly:
`./bench/verify_correctness.sh`). Needs a `duckdb` binary in `PATH` (or set
`DUCKDB_BIN=/path/to/duckdb`). Takes well under a minute.

## What is tested

- **102 differential checks** in `bench/verify_correctness.sh` (103 when the optional
  multi-GB taxi fixture is present locally — see below), covering: SELECT/projection,
  every WHERE operator (`=`, comparisons, `LIKE`/`ILIKE`, `BETWEEN`, `IN`/`NOT IN`
  (literal list and `IN (SELECT ...)` subquery, #124), `IS NULL`, modulo, compound
  `AND`/`OR`/`NOT`), GROUP BY + all aggregate functions
  (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `VARIANCE`, `STDDEV`, `MEDIAN`, `QUANTILE`, `MODE`, `GROUP_CONCAT`,
  `COUNT(DISTINCT)`), HAVING, DISTINCT, ORDER BY (single/multi-column, positional, alias),
  LIMIT, every scalar function (`UPPER`/`LOWER`/`TRIM`/`LTRIM`/`RTRIM`/`LENGTH`/
  `SUBSTR`/`LEFT`/`RIGHT`/`REPEAT`/`INSTR`/`POSITION`/`REPLACE`/`SPLIT_PART`/
  `GREATEST`/`LEAST`/`ABS`/`CEIL`/`FLOOR`/`MOD`/`ROUND`/`COALESCE`/`NULLIF`/`IFNULL`/
  `CAST`, one level of nesting), date/time functions (`DATEDIFF`, `DATEADD`, `STRFTIME`,
  `DATE_PART`, `CURRENT_DATE`/`NOW()` pinned through `CSVQL_NOW`, including mixed
  ISO/US/EU date formats in a single column), JOIN
  (including a 3-table chain and a 50K-row hash probe), table aliases, and a wide
  adversarial CSV fixture set: embedded commas/newlines/quotes, escaped `""`, CRLF line
  endings, a UTF-8 BOM, emoji/RTL/combining-mark unicode (matched via `LIKE`, not
  diffed raw — see below), scientific notation and negative zero, header-only/
  single-row/single-column files, ragged rows, a zero-byte file, and values near
  i64/f64 limits.
- **567 unit tests** (`zig build test`) covering internals differential testing can't
  reach directly: parser edge cases, arena-buffer offset safety across reallocation,
  overflow handling, TDD regression tests for every numbered bug fix referenced below.
- **2 platforms in CI**: `ubuntu-latest` (x86_64) and `macos-14` (Apple Silicon,
  aarch64) — both run the full differential suite against DuckDB, not just the build.
  ARM matters here specifically because csvql's speed comes from SIMD, and ARM is where
  most desktop users actually run it.
- **Self-differential guard for the #139 bug class**: a ~44MB synthetic quote-heavy
  fixture (row boundaries deliberately drift across many 2MB marks) run at
  `--threads 1` vs `--threads 0` (auto) and diffed against *itself* — no DuckDB needed,
  catches the parallel-scan-loses-quote-state-across-a-buffer-boundary shape of bug
  directly.
- **Differential query generator** (`bench/query_fuzz.sh`, #141): template-based, not a
  full grammar fuzzer — single table, WHERE predicates (numeric + string columns,
  compound AND/OR, `LIKE`, `IS NULL`/`IS NOT NULL`) and aggregates
  (`COUNT`/`SUM`/`AVG`/`MIN`/`MAX`, scalar and `GROUP BY`) against the existing fixture
  schema. No JOINs, no subqueries, no window functions — out of scope by design, see
  the issue for why. Deterministic seeding (`--seed`) so every mismatch reproduces with
  one command — see [Determinism guarantees](#determinism-guarantees) for what that
  actually rests on and how it's verified, not just asserted; failures dump to
  `tests/regressions/` permanently instead of using a shrinker. DuckDB's side runs as
  one batched process (materialized table + all
  queries in a single `duckdb -f` invocation) rather than one process per query —
  the difference between hundreds and tens of thousands of queries in the same wall
  time.
  - **Per PR**: fixed seed, 300 queries (~15s) — catches a regression before merge.
  - **Nightly**: random seed, higher volume — this is where the cumulative number
    comes from. Every run appends one line to [VERIFICATION-LOG.md](VERIFICATION-LOG.md),
    win or lose; a mismatch stays in the log with its count, not just the zeros.
  - **Per release tag**: not yet wired up — see Known gaps.
- **Messy-quoting differential** (`bench/verify_messy.py`, per PR): the fixture above
  has no quotes, embedded newlines or empty fields. This script writes three files
  with quoted delimiters, `""` escapes, quoted newlines, empty fields, needlessly
  quoted values, literal quotes inside unquoted fields (`ab""c`), blank lines and
  columns DuckDB types as text though most values parse as numbers (zero-padded,
  `n/a`), integers written in binary and hex (`0b101`, `0x1f`) and decimals with
  `nan`, sized for each execution path (up to 1 MiB, 1 to 10 MiB, over 10 MiB), and
  compares 46 queries (scalar and `GROUP BY` aggregates, text `MIN`/`MAX`,
  `DISTINCT`, filters on quoted values, projections, full and top-N sorts, sorts of
  those text columns, `NULL` ordering with and without `NULLS FIRST`, text top-N
  past an 8-byte shared prefix, `JOIN` with `ORDER BY`, `DISTINCT`, `OFFSET` and `LIMIT`, aggregates, filters
  and sorts over the binary and NaN columns). Three one-column files with blank lines get 8
  more, since a blank line is a row there. All at `--threads 1`, `3` and the
  default against DuckDB, and every ordered query once more reading the file from
  a pipe: 684 comparisons per seed. Run against the builds before
  #334, #338, #339, #342, #343, #344, #345, #346, #349 and the stdin `ORDER BY` fix it fails on
  each of those bugs.
  `python3 bench/verify_messy.py --seed N --keep DIR` keeps the files to reproduce.
- **Column-comparison differential** (`bench/verify_columns.py`, per PR): conditions with a
  column on the right (`x > y`, `BETWEEN lo AND hi`, `IN (y, z)`, `LIKE u`, `x + 1 > y`,
  `HAVING a > b`, `CASE WHEN x > y`, `a.x > b.x` in a `JOIN`). Until this script every
  generated value was a literal, and csvql up to 3.3.1 compared `x` with the *text* `y`:
  no error, wrong rows. 210 random queries per seed over three file sizes, at 1 thread, at
  the default and from a pipe; the columns hold empty fields, ids past 2^53, `nan`, dates,
  numbers as text and quoted fields.
- **Malformed-input differential** (`bench/verify_malformed.py`, per PR): one defect, or one
  odd but valid shape, near the start, in the middle or at the end of a file sized for each
  execution path, read by path, from a pipe and from a redirect: 8,568 comparisons. See
  [Input that is refused](#input-that-is-refused).

## Oracle methodology

- **Reference**: DuckDB CLI, `duckdb --version` printed at the top of every suite run.
  Version is pinned via `bench/DUCKDB_VERSION` (currently `1.5.5`) and bumped
  deliberately, not tracked to `latest` — see [Determinism guarantees](#determinism-guarantees).
- **Comparison rule**: exact string equality on row output, *except* for results
  containing a float (`AVG`, `VARIANCE`, `STDDEV`, non-integer `SUM`), which go through
  `check_approx` — see [Float tolerance](#float-tolerance) below.
- **Row order**: compared **exactly** when the query has an `ORDER BY` — order is a
  claim under test, sorting both sides before diffing would hide a wrong-order bug.
  Sorted before diffing only when the query has no defined order (JOIN, GROUP BY/DISTINCT
  without ORDER BY), where the two engines' internal row order is legitimately allowed to
  differ. Every ORDER BY check in the suite sorts on a column combination that's unique
  per row (adding `id` as a tiebreaker where the natural key isn't unique), so exact-order
  comparison is well-defined rather than coincidentally passing.
- **A check FAILs, never silently passes, when**: either engine exits non-zero (crash,
  parse error, anything) — the captured stderr is printed; or both sides return zero
  rows, since an empty-vs-empty "match" on a suite where no check is designed to expect
  an empty result is almost always two broken queries, not a real one.
- **Unicode fields are compared via a `WHERE ... LIKE` predicate that returns only the
  id column**, not by diffing the raw field value directly. DuckDB's CSV writer quotes
  any field containing non-ASCII bytes; csvql only quotes per RFC 4180 (delimiter/quote/
  newline present). Diffing the quoted-vs-unquoted output directly would fail on that
  formatting difference, not a content difference.
- **A few fixtures compare against csvql alone, not DuckDB**, when DuckDB's own behavior
  isn't a meaningful reference for that specific input (a leading `+`/`0` making DuckDB's
  CSV sniffer bail to `VARCHAR`, DuckDB reformatting a huge integer through `DOUBLE`
  rounding on a plain projection, ragged rows confusing DuckDB's header detection
  entirely, DuckDB silently returning empty for a 0-byte file instead of erroring). These
  pin down csvql's own current, deliberate behavior instead — see the table below.

## Determinism guarantees

`bench/query_fuzz.sh` and its `VERIFICATION-LOG.md` are only evidence if a logged row can
actually be replayed. That rests on three separate guarantees — worth stating explicitly,
because only some of them are automatic and the others silently stop holding if broken:

- **Same seed → same query stream.** `bench/query_fuzz.sh` seeds its *own* PRNG
  (`mysrand`/`myrand`, a small MINSTD LCG implemented directly in the awk script) rather
  than calling awk's built-in `srand()`/`rand()`. This isn't a style preference: it was
  found, while adding this section, that at least one `mawk` build (compiled against
  `arc4random` for its rand-funcs backend — visible via `awk -W version`) silently ignores
  `srand()`'s seed argument and reseeds from OS entropy on every process start, so the
  *same* `--seed` produced a *different* query stream on every single invocation. Rolling
  our own seeded LCG removes the dependency on the host's awk build entirely. This is
  verified continuously, not just asserted: `./bench/query_fuzz.sh --seed N --count M
  --check-determinism` regenerates the stream twice and diffs them, and runs in CI
  (`ci.yml`, before either engine is even invoked) on every PR.
- **Query-space size, honestly.** Two numbers, because deduping on SQL *text* and deduping
  on query *shape* answer different questions, and only the second one is a coverage
  signal. Text: **~95% distinct** at `--count 50000` and 88% at `--count 400000` — but
  that number is dominated by the randomly-drawn literals (`WHERE salary != 90483` vs
  `WHERE salary != 4122` are two distinct queries exercising one code path), so it cannot
  signal saturation. Shape (literals normalized, columns collapsed to their type class):
  **68,375 / 68,646 / 68,423 templates** at `--count 200000` for seeds 99 / 12345 / 7, a
  property of the generator rather than the seed. It no longer plateaus at the volumes
  run here: `--count 50000` reaches about 23,500 and `--count 400000` 111,545, so a
  nightly run sees a small part of the space. Both are reported per run in
  `VERIFICATION-LOG.md` (`Distinct` and `Templates`); `Templates` is the one to watch
  against the SQL surface csvql actually supports — see that file for the list of
  supported shapes this generator still emits zero of.
- **See it without reading awk.** `bench/sample-queries.sql` is 50 real generated queries
  (`./bench/query_fuzz.sh --seed 1 --count 50 --csv large_test.csv --dump-queries bench/sample-queries.sql`,
  committed) — regenerate it after any change to the generator's template logic so it
  stays representative. `--dump-queries` writes the generated SQL and exits without
  touching either engine.
- **Same seed → same fixture.** The query stream is generated *against* `large_test.csv`,
  so reproducing it also requires the fixture to be byte-identical. `bench/gen_fixture.sh`
  is the single source of truth for that file — it used to be duplicated inline in
  `ci.yml` and `nightly-fuzz.yml`, which worked only as long as both copies stayed in
  sync. It's deterministic (no randomness, no timestamps: pure modulo arithmetic over a
  row index), so `./bench/gen_fixture.sh` always produces the same bytes.
- **Same versions → same result.** A replayed seed against a *different* csvql or DuckDB
  version is a legitimate regression check, not a reproduction of the original logged
  result — the whole point of running new code against an old query set. DuckDB is
  pinned via `bench/DUCKDB_VERSION` (bumped deliberately, not tracked to `latest`) so the
  oracle a log row names is the oracle that actually ran; csvql's version is whatever's
  checked out. Every `VERIFICATION-LOG.md` row records both, plus the exact `Command` to
  run, so a row is self-contained: check out the named csvql version, install the named
  DuckDB version, run `gen_fixture.sh`, then the row's `Command` verbatim.

### Float tolerance

`check_approx` rounds every numeric-looking field on both sides to 4 decimal places
before diffing (configurable per-check). This is a **formatting** tolerance, not a
numerical-accuracy one — both engines compute with `f64`, so any genuine precision
divergence beyond float-rounding noise still fails at 4 decimal places. It exists because
csvql and DuckDB can format the identical `f64` value with a different number of trailing
digits (`2600` vs `2600.0`), which isn't a correctness bug.

## Known differences (intentional)

Found via differential testing, kept as deliberate design choices rather than "fixed" —
documented so they don't surprise anyone migrating queries from DuckDB. Full detail and
examples in [SQL_REFERENCE.md](SQL_REFERENCE.md#known-differences-from-duckdb).

**Audited 2026-08-26** against csvql 2.5.0 / DuckDB 1.5.5 by running every row. A table
like this is the load-bearing honesty claim in this file — it's what someone migrating
from DuckDB relies on — so it's worth re-running rather than trusting. Five of the seven
rows then present reproduced exactly as written. Two did not, and both have been corrected
above:

- **"Empty CSV field → stays an empty string" was wrong**, and it understated csvql.
  csvql treats an empty field as `NULL` everywhere it matters and *agrees* with DuckDB on
  `IS NULL`, `IS NOT NULL`, `COUNT(col)`, `SUM`, `AVG`, and `COALESCE` — `COALESCE(name,
  'MISSING')` returns `MISSING` on both engines, which is csvql's own model saying the
  cell is `NULL`. The audit did find one real inconsistency behind that row: `LENGTH` was
  the sole scalar function that did not propagate `NULL`, returning `0` for a missing
  value while `UPPER`, `LOWER`, `TRIM`, `SUBSTR`, `REPLACE`, `ABS`, `CEIL`, `FLOOR`,
  `ROUND` and `CAST` all already returned empty. That was
  [#147](https://github.com/melihbirim/csvql/issues/147), **now fixed** — there was no
  design decision to make, since the engine had already made it everywhere else. What
  remains is one genuine behavioral difference (`col = ''` matching an empty field) and
  one rendering convention (how a `NULL` is written to CSV), both listed above.
- **The huge-integer row's example didn't trigger its own claim.** It cited
  `9223372036854775807` — exactly `BIGINT` max, which DuckDB stores and prints
  exactly, so anyone reproducing from the doc would have found no difference and
  concluded the doc was wrong. The behavior is real but starts one past that value,
  at `9223372036854775808`; the row now cites a value that actually reproduces.

| Behavior | csvql | DuckDB |
| -------- | ----- | ------ |
| `LENGTH(col)` on a unicode string | Byte length (UTF-8 bytes) | Character count (codepoints) |
| `LEFT(col, n)` / `RIGHT(col, n)` on a unicode string | `n` counts bytes; a character that would be split is dropped, so the result may be shorter than `n` | `n` counts codepoints |
| `POSITION` / `INSTR` after a unicode character | The index counts bytes | The index counts codepoints |
| Empty CSV field, compared as a **value** (`col = ''`) | Matches the empty field | No match (`NULL = ''` is not true) |
| How a `NULL` result is written to CSV output | An empty field (RFC 4180 — survives a round-trip back into csvql as `NULL`); in a one-column result, `""`, since a blank line is skipped by CSV readers | The DuckDB CLI's CSV mode writes the literal text `NULL` |
| `DATEDIFF('hour'/'minute'/etc, a, b)` on a non-exact interval | Fractional (e.g. `8.5`) | Truncated (e.g. `8`) |
| Numeric literal with a leading `0` (`007`) or `+` (`+5`) | Parses as a number (`SUM` works) | CSV sniffer infers `VARCHAR` for the whole column, `SUM`/etc then error |
| An integer literal **too large for `BIGINT`** (e.g. `9223372036854775808`) in a plain (non-aggregate) `SELECT` | Passed through unchanged, exact text preserved | CSV sniffer infers `DOUBLE`, reformats via IEEE-754 rounding + scientific notation even with no computation — and reformats the column's *other* values too (`123` → `123.0`) |
| Ragged rows (fewer/more fields than the header) | Short rows padded with empty fields, long rows truncated to header width | CSV sniffer can lose confidence in the header entirely and re-infer the first row as data (`column0`, `column1`, ...) |
| `\n` and `\r\n` line ends in one file, or a `\r` as its last byte | Read: every row is right | Error |

These are intentionally excluded from the differential suite's pass/fail assertions —
asserting parity here would be asserting the wrong thing. The rows from the leading `0`
to the ragged rows are locked in as csvql-only regression checks in `bench/verify_correctness.sh` instead of a DuckDB
diff, since DuckDB's own behavior in each case isn't the property being tested.

### Input that is refused

DuckDB stops at input a CSV reader can only guess at, and so does csvql (exit 3, with
the line):

- a quoted field that is never closed: it swallows every row after it;
- text after a closing quote (`"5"x`), unless it is spaces;
- a `\r` outside quotes that is not part of a `\r\n`. A file whose every line ends in
  `\r` alone is read.

Up to 3.4.0 csvql answered these with rows or values missing, and `COUNT(*)` could
disagree with `COUNT(col)`. The scan that answers the query finds the defect, so the
file is not read once more for it. An aggregate, `GROUP BY` or `ORDER BY` writes
nothing. A plain `SELECT` or JOIN may have written rows by then, all from before the
defect, so check the exit code; DuckDB's shell does the same. A `LIMIT` that is met
before the defect never sees it; `--strict` reads the whole file first.
`bench/verify_malformed.py` plants each defect in files of every size and compares csvql
with DuckDB by path, pipe and redirect (8,568 comparisons).

One space before an opening quote (`1, "a,b"`) is skipped; after two or more the quote is
part of the value. Blank lines before the header are skipped, a header without a line
break has no rows, and an empty file is one column, `column0`, without a row, all as in
DuckDB.

### Column types past DuckDB's sample

DuckDB types a CSV column from its first 20,480 rows. A later value that isn't a
number (`x`, or a zero-padded `007`) makes `read_csv(..., sample_size=-1)` type the
whole column as text, and the default `read_csv` errors. csvql samples the same rows,
then checks every value it is about to compare as a number: ORDER BY keys (sequential,
parallel, pipe and JOIN), MIN/MAX, and GROUP BY / DISTINCT keys under ORDER BY.
The first text value stops the query before any row is written, and it runs again with
that column as text. On the 1 GB benchmark file this costs nothing measurable. `bench/verify_late_text.py`
(per PR) compares 147 queries with DuckDB's `read_csv(..., sample_size=-1)` across every
path.

One case still differs: a value in a row that WHERE or a JOIN drops is never compared, so
it doesn't change csvql's type for the column, while DuckDB's type covers every row.

## Subqueries

The one supported shape is `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` (#124) —
non-correlated (the subquery has no access to the outer row) and single-column (the
subquery must project exactly one column). It's resolved once, before the outer query
runs: the inner query executes as a complete, ordinary csvql query in its own right —
its own `WHERE`, `GROUP BY`/`HAVING`, `ORDER BY`, `DISTINCT`, `LIMIT` all work normally —
and its output column becomes the membership list for the outer `IN`/`NOT IN`. A
correlated subquery (referencing the outer table's column) isn't silently wrong: the
inner query simply doesn't have that column, so it fails with a clear `ColumnNotFound`
rather than an incorrect result. Every other subquery shape — `FROM (SELECT ...)`, a
scalar subquery in the `SELECT` list, `HAVING agg > (SELECT ...)` — is still a clear
`error.SubqueriesNotSupported`, not a silent misparse.

Three real bugs were found and fixed while adding this (TDD + differential testing
against DuckDB doing exactly what they're for):
- `bench/verify_correctness.sh` caught a **segfault** on `col IN (SELECT ...) AND
  other_condition` — `Expression`'s `.binary`/`.unary` variants hold heap pointers shared
  across every copy of a `Query`, while `.comparison` is stored inline and copied by
  value. Resolving a subquery through a copy handled those two cases in exactly the
  wrong way (double-free for the shared/compound case, a leak for the bare-comparison
  case). Fixed by resolving on the caller's one addressable `Query`, before it's ever
  copied — see `resolveInSubqueries` in `engine.zig` for the detailed reasoning.
- A subquery with its own `GROUP BY`/`HAVING`/`ORDER BY`/`LIMIT` — e.g. `col IN (SELECT
  ... GROUP BY ... HAVING ...)` — was parsed wrong: `findClauseKeyword` located the
  *outer* query's clause boundaries with a scan that wasn't parenthesis-depth-aware, so
  it matched those same keywords *inside* the subquery's own parens. Not reachable before
  subqueries existed (nothing else could put `GROUP BY`/`HAVING` text inside a WHERE
  clause's parens), so it was a latent bug this feature was the first thing to expose.
- `zig build test`'s leak checker caught a **pre-existing, unrelated** leak in
  `executeGroupBy`: a `HAVING COUNT(*) >= N` referencing an aggregate not also in
  `SELECT` allocates `having_extra_aggs`/`comparisons` bookkeeping that was never freed.
  Reproduces on a plain `GROUP BY ... HAVING COUNT(*) >= N` query with no subquery
  involved at all — simply never exercised by an existing test before one of the new
  subquery tests happened to hit that exact shape.

### Performance vs. DuckDB

`col IN (SELECT ...)` is semantically a semi-join — probe a hash table built from the
right side (the subquery), keep only left rows that match, project only left-side
columns — not "a WHERE clause that happens to run a query first." Measured directly
(2M-row orders table, `WHERE customer_id IN (SELECT customer_id FROM customers WHERE
tier = 'gold')`), same result set both engines:

| Subquery result size | csvql | DuckDB | Result |
| --------------------- | ----- | ------ | ------ |
| 6 (a typical lookup-table filter) | **0.034s** | 0.17s | csvql ~5x faster |
| 10,000 | **0.045s** | 0.17s | csvql ~3.8x faster |
| 100,000 | **0.088s** | 0.21s | csvql ~2.3x faster |
| 1,000,000 | 0.358s | 0.357s | dead even |

Correctness held at every step above (identical row counts on both engines, verified
directly, not just assumed from the query shape matching).

The 10,000 case was originally **3.5s** (DuckDB ~20x faster) — `Comparison.in_values`
membership testing (`compareValues` in `parser.zig`) was a linear scan per row, fine for a
literal `IN ('a','b','c')` list (always short, someone typed it by hand) but a genuine
bottleneck once a subquery could produce a list with thousands of entries. Fixed by
attaching a `std.StringHashMap(void)` (`Comparison.in_values_set`, built once at
subquery-resolution time, alongside `in_values`) so membership is O(1) instead of O(n) —
the same hash-build-then-probe shape csvql's own JOINs already use, not new infrastructure.
Not built for a literal `IN (...)` list, which is never large enough for the scan to
matter. The 78x improvement (3.5s → 0.045s at 10,000) is the semi-join reframing paying
off, not a one-off tuning trick: any future genuinely-large IN-list — subquery or not —
gets it too.

The scaling trend (5x → 3.8x → 2.3x → even, as the resolved list grows from 6 to 1M) is
the expected shape for a hash-build-then-probe design, not a sign the fix is incomplete:
building and probing a larger hash set has real, non-zero cost, it's just linear now
instead of quadratic. No cliff was found up to 1M resolved values.

Reproduce: [`bench/bench_insubquery.sh`](bench/bench_insubquery.sh).

## Known gaps (open issues)

Not yet supported. All of these **error clearly** rather than silently returning wrong
data — see [Error behaviour](#error-behaviour) for why that distinction is the entire
point.

| Gap | Tracking |
| --- | -------- |
| Subqueries other than `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` — correlated subqueries, subqueries in `FROM`/`SELECT`-list/`HAVING`-comparison position | [#124](https://github.com/melihbirim/csvql/issues/124) |
| `UNION` / `INTERSECT` / `EXCEPT` | [#122](https://github.com/melihbirim/csvql/issues/122), [#127](https://github.com/melihbirim/csvql/issues/127) |
| Window functions (`RANK() OVER (...)`, etc.) | [#126](https://github.com/melihbirim/csvql/issues/126) |
| Per-release-tag differential fuzz run (bigger volume than nightly, recorded in the release notes) isn't wired up yet — only per-PR (fixed seed, smoke scale) and nightly (random seed, volume) exist | [#141](https://github.com/melihbirim/csvql/issues/141) |
| Coverage measurement (line coverage per module) not wired up | not yet filed |
| No Windows-specific adversarial subset in CI (CRLF is tested on macOS/Linux; Windows' own line-ending and path-separator handling isn't independently verified) | not yet filed |

## What is not supported

Anything not listed under "Supported" in [SQL_REFERENCE.md](SQL_REFERENCE.md#supported)
is not supported. `INSERT`/`UPDATE`/`DELETE` — csvql is read-only by design, it queries
CSV files, it does not mutate them.

## Error behaviour

The entire premise of this document is that a wrong number with no error is worse than a
crash. Every gap listed above raises a clear error (`error.SubqueriesNotSupported`,
`error.UnsupportedSetOperation`, `error.ColumnNotFound`, etc.) instead of returning an
empty, zero, or partial result. **The goal is for this section to have nothing else to
say** — every previously-found silent-wrong-answer bug (unresolved WHERE columns
silently matching zero rows, aggregate scans dropping a row's value, ORDER BY on an
un-projected column) has been converted to a loud failure, and stays covered by a
regression check in `bench/verify_correctness.sh` or a `zig build test` unit test so it
can't silently reappear.

If you find a case where csvql returns a plausible-looking wrong answer instead of
erroring, that is the highest-priority class of bug this project tracks — please
[file an issue](https://github.com/melihbirim/csvql/issues/new).

### `--strict` and exit codes

`--strict` is scoped to *refuse the unknown*, not *refuse the divergent*: it does not
turn the [documented intentional differences](#known-differences-intentional) from
DuckDB into errors — those are deliberate design choices, not risk. What it does refuse:
a `WHERE` numeric comparison (`age > 30`) against a field value that doesn't parse as a
number. Default behavior (unchanged) silently skips that row, on the theory that CSV
columns have no enforced type and a stray non-numeric value in an otherwise-numeric
column is common and usually meant to be filtered out, not fatal. `--strict` is for
callers who'd rather find out their data has a type mismatch than get a silently-partial
result.

This is deliberately narrow — it does **not** become a place for a known-wrong bug to
hide behind an opt-in flag. Anything `--strict` refuses was already merely *risky* under
the default, never *silently wrong*: if a case is ever found where the default returns
a plausible-looking wrong answer, the fix is to make the default error (or return the
right answer), not to gate correctness behind `--strict`.

Exit codes distinguish who's at fault, since the caller of a CLI tool in a pipeline is
usually a script, not a human:

| Code | Meaning |
| ---- | ------- |
| 0 | success |
| 1 | uncategorized failure (IO error, internal error, file not found) |
| 2 | the query is wrong — bad/unsupported SQL, unresolved column. The user's bug. |
| 3 | the data defeated csvql — currently only `--strict`'s non-numeric WHERE value. A data-quality signal, not a query bug; script callers may want to route this differently (e.g. quarantine the file) rather than treating it identically to a typo'd query. |

These codes are part of the CLI contract; changing what maps to which is a breaking change.
