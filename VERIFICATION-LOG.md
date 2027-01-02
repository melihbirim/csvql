# Verification Log

Append-only record of `bench/query_fuzz.sh` (#141) nightly runs. Each row is meant to be
self-contained: check out the `csvql` version named, install the `DuckDB` version named,
run `./bench/gen_fixture.sh` to regenerate the exact fixture (deterministic, no
randomness), then run the `Command` cell verbatim. See CORRECTNESS.md's "Determinism
guarantees" section for why all three of those steps matter, not just the seed.

`Distinct` and `Templates` are two different coverage numbers, and the difference between
them matters:

- **`Distinct`** — unique query *text* out of `Queries` total. Because query text embeds
  the randomly-drawn literals, this mostly measures literal churn rather than coverage:
  `WHERE salary != 90483` and `WHERE salary != 4122` count as two distinct queries while
  testing one code path. It does **not** saturate, so **it is not the saturation signal**.
- **`Templates`** — unique query *shape*: the same queries with literals normalized away
  and column names collapsed to their type class, leaving just the SQL surface exercised.
  It is a property of the generator rather than the seed: 68,375 / 68,646 / 68,423 at
  count=200000 for seeds 99 / 12345 / 7 (measured 2026-12-26; the earlier ~8,900 dates
  from a narrower generator). count=50000 reaches about 23,500 and count=400000 111,545,
  so a nightly row covers a small part of the space and is still finding new shapes.

Scope, stated honestly: single table, WHERE predicates (numeric + string columns,
compound AND/OR, LIKE, IS NULL/IS NOT NULL) and five aggregates (COUNT/SUM/AVG/MIN/MAX,
scalar and GROUP BY) against a fixed 6-column schema. Nine operators in total: `=`, `!=`,
`<`, `<=`, `>`, `>=`, `LIKE`, `IS NULL`, `IS NOT NULL`.

**`IS NULL` / `IS NOT NULL` are emitted but not meaningfully tested, and listing them
above without this caveat overstated what these runs prove.** `gen_fixture.sh` produces no
empty fields, so on this fixture `IS NULL` matches zero rows and `IS NOT NULL` matches
every row, always — the two engines are being asked to agree on a constant, not on NULL
semantics. That is 15% of every generated predicate (`query_fuzz.sh`'s `gen_predicate`
picks them at `r < 0.15`; measured 84,442 of 560,070 predicate occurrences across 400,000
queries). Three-valued logic — `NULL` inside `AND`/`OR` chains, `COUNT(col)` vs
`COUNT(*)`, `GROUP BY` over a nullable column, aggregates skipping nulls — is
**not covered by any of the rows in this log**. It is covered only by hand-written checks
in `bench/verify_correctness.sh`. Fixing this needs empty fields in the fixture, which
needs fixture versioning first: these rows' replay contract is "run `gen_fixture.sh`, then
the `Command` cell", so changing that script's schema silently invalidates every row above
it.

What that leaves untested by *this* generator, counted directly over 400,000 generated
queries — every one of these appeared exactly **zero** times, and every one of them is
SQL csvql supports: `JOIN`, `DISTINCT`, `LIMIT`, `BETWEEN`, `IN` / `NOT IN` (literal or
subquery), `HAVING`, `COUNT(DISTINCT ...)`, every scalar function (`UPPER`/`LOWER`/
`TRIM`/`SUBSTR`/`REPLACE`/`COALESCE`/`CAST`/`ROUND`/...), and every date function
(`DATEDIFF`/`DATEADD`/`STRFTIME`/`DATE_PART`). Those shapes are covered only by the ~95
hand-written differential checks in `bench/verify_correctness.sh`, not by generated
volume. See [CORRECTNESS.md](CORRECTNESS.md) and issue #141 for what's in and out of
scope, and why.

A mismatch here means a real bug was found — when that happens, the entry stays in this
log with the mismatch count, and the fix is a separate commit/issue referenced in the
line below. Zero mismatches forever would mean the generator stopped finding anything
new, not that csvql is bug-free outside this scope.

Rows before 2026-08-26 predate the `Distinct` and `Command` columns; `Distinct` is left
blank for them rather than backfilled, since recomputing it would require re-running the
generator and isn't guaranteed to reproduce byte-for-byte if the generator's template set
has changed since. `Command` is backfilled — it's fully determined by the `Seed` and
`Queries` columns already recorded.

`Templates` is backfilled for the 2026-08-26 row only. That backfill is exact rather than
estimated: re-running its recorded seed reproduced its `Distinct` value of 40707 on the
nose, which is direct evidence the generator is byte-for-byte unchanged since that run, so
the template count derived from the same replay is the number that run would have printed.
Earlier rows are left blank under the same policy as `Distinct` above.

| Date | Seed | Queries | Distinct | Templates | Mismatches | csvql | DuckDB | Command | Notes |
| ---- | ---- | ------- | -------- | --------- | ---------- | ----- | ------ | ------- | ----- |
<!-- nightly-fuzz.yml appends new rows below this line -->
| 2026-08-22 | 1897126267 | 50000 |  |  | 0 | 2.5.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1897126267 --count 50000` |  |
| 2026-08-23 | 2459520179 | 50000 |  |  | 0 | 2.5.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2459520179 --count 50000` |  |
| 2026-08-24 | 422312471 | 50000 |  |  | 0 | 2.5.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 422312471 --count 50000` |  |
| 2026-08-25 | 3027931993 | 50000 |  |  | 0 | 2.5.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 3027931993 --count 50000` |  |
| 2026-08-26 | 880127841 | 50000 | 40707 | 6214 | 0 | 2.5.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 880127841 --count 50000` |  |
| 2026-08-27 | 164236225 | 50000 | 41074 | 6255 | 0 | 2.5.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 164236225 --count 50000` |  |
| 2026-08-28 | 2576729949 | 50000 | 40831 | 6261 | 0 | 2.6.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2576729949 --count 50000` |  |
| 2026-08-29 | 179854169 | 50000 | 40917 | 6228 | 0 | 2.6.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 179854169 --count 50000` |  |
| 2026-08-30 | 296285844 | 50000 | 40821 | 6231 | 0 | 2.6.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 296285844 --count 50000` |  |
| 2026-08-31 | 1719510575 | 50000 | 40994 | 6286 | 0 | 2.6.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1719510575 --count 50000` |  |
| 2026-09-01 | 49724792 | 50000 | 40979 | 6279 | 0 | 2.6.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 49724792 --count 50000` |  |
| 2026-09-02 | 387528791 | 50000 | 46298 | 19509 | 0 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 387528791 --count 50000` |  |
| 2026-09-03 | 2045725327 | 50000 | 46302 | 19790 | 3 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 2045725327 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-04 | 72174489 | 50000 | 46417 | 19839 | 5 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 72174489 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-05 | 1338727148 | 50000 | 46267 | 19555 | 5 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 1338727148 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-06 | 759225994 | 50000 | 46289 | 19628 | 3 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 759225994 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-07 | 103085 | 50000 | 46357 | 19854 | 2 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 103085 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-08 | 1001928431 | 50000 | 46397 | 19755 | 2 | 2.6.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 1001928431 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-09 | 1964715881 | 50000 | 46313 | 19571 | 5 | 2.6.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 1964715881 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-10 | 97922906 | 50000 | 46267 | 19524 | 2 | 2.6.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 97922906 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-11 | 2689928610 | 50000 | 46215 | 19689 | 7 | 2.6.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 2689928610 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-12 | 2657615369 | 50000 | 46275 | 19720 | 0 | 2.6.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 2657615369 --count 50000` |  |
| 2026-09-13 | 1323724337 | 50000 | 46327 | 19547 | 0 | 2.6.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 1323724337 --count 50000` |  |
| 2026-09-14 | 2184530613 | 50000 | 46206 | 19632 | 1 | 2.6.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 2184530613 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-15 | 156035442 | 50000 | 46353 | 19829 | 1 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 156035442 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-16 | 847526832 | 50000 | 46369 | 19719 | 2 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 847526832 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-17 | 2756815709 | 50000 | 46223 | 19564 | 2 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2756815709 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-18 | 85351829 | 50000 | 46339 | 19773 | 3 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 85351829 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-19 | 76792769 | 50000 | 46325 | 19596 | 3 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 76792769 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-20 | 102543766 | 50000 | 46379 | 19731 | 2 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 102543766 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-21 | 2526323541 | 50000 | 46305 | 19569 | 1 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2526323541 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-22 | 799823483 | 50000 | 46283 | 19668 | 2 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 799823483 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-23 | 1235312771 | 50000 | 46409 | 19938 | 3 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1235312771 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-24 | 2392414344 | 50000 | 46250 | 19580 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2392414344 --count 50000` |  |
| 2026-09-25 | 1425326468 | 50000 | 46412 | 19786 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1425326468 --count 50000` |  |
| 2026-09-26 | 191917385 | 50000 | 46306 | 19692 | 7 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 191917385 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-27 | 96418151 | 50000 | 46267 | 19720 | 3 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 96418151 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-28 | 2667231988 | 50000 | 46275 | 19633 | 2 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2667231988 --count 50000` | see tests/regressions/ from this run's artifact |
| 2026-09-29 | 30241739 | 50000 | 46293 | 19769 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 30241739 --count 50000` |  |
| 2026-09-30 | 323616520 | 50000 | 46276 | 19600 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 323616520 --count 50000` |  |
| 2026-10-01 | 3082013191 | 50000 | 46349 | 19753 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 3082013191 --count 50000` |  |
| 2026-10-02 | 1543727793 | 50000 | 46383 | 19697 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1543727793 --count 50000` |  |
| 2026-10-03 | 320749140 | 50000 | 46210 | 19612 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 320749140 --count 50000` |  |
| 2026-10-04 | 82318272 | 50000 | 46448 | 19756 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 82318272 --count 50000` |  |
| 2026-10-05 | 6381354 | 50000 | 46375 | 19661 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 6381354 --count 50000` |  |
| 2026-10-06 | 2747532506 | 50000 | 46299 | 19710 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2747532506 --count 50000` |  |
| 2026-10-07 | 82265912 | 50000 | 46392 | 19714 | 0 | 2.7.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 82265912 --count 50000` |  |
| 2026-10-08 | 1574318992 | 50000 | 46371 | 19703 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1574318992 --count 50000` |  |
| 2026-10-09 | 271523604 | 50000 | 46294 | 19677 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 271523604 --count 50000` |  |
| 2026-10-10 | 502919362 | 50000 | 46226 | 19686 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 502919362 --count 50000` |  |
| 2026-10-11 | 3118120541 | 50000 | 46441 | 19736 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 3118120541 --count 50000` |  |
| 2026-10-12 | 144719969 | 50000 | 46226 | 19682 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 144719969 --count 50000` |  |
| 2026-10-13 | 3140018665 | 50000 | 46198 | 19530 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 3140018665 --count 50000` |  |
| 2026-10-14 | 666429179 | 50000 | 46338 | 19662 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 666429179 --count 50000` |  |
| 2026-10-15 | 3167524778 | 50000 | 46280 | 19596 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 3167524778 --count 50000` |  |
| 2026-10-16 | 181314714 | 50000 | 46326 | 19715 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 181314714 --count 50000` |  |
| 2026-10-17 | 286577897 | 50000 | 46260 | 19703 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 286577897 --count 50000` |  |
| 2026-10-18 | 287215626 | 50000 | 46249 | 19681 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 287215626 --count 50000` |  |
| 2026-10-19 | 1769628238 | 50000 | 46251 | 19664 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1769628238 --count 50000` |  |
| 2026-10-20 | 263303732 | 50000 | 46321 | 19772 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 263303732 --count 50000` |  |
| 2026-10-21 | 2115132367 | 50000 | 46329 | 19751 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2115132367 --count 50000` |  |
| 2026-10-22 | 2266731585 | 50000 | 46216 | 19717 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2266731585 --count 50000` |  |
| 2026-10-23 | 236989456 | 50000 | 46360 | 19634 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 236989456 --count 50000` |  |
| 2026-10-24 | 1796116634 | 50000 | 46262 | 19762 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1796116634 --count 50000` |  |
| 2026-10-25 | 1507530184 | 50000 | 46325 | 19596 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1507530184 --count 50000` |  |
| 2026-10-26 | 490827816 | 50000 | 46370 | 19796 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 490827816 --count 50000` |  |
| 2026-10-27 | 78116529 | 50000 | 46287 | 19631 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 78116529 --count 50000` |  |
| 2026-10-28 | 604417085 | 50000 | 46311 | 19741 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 604417085 --count 50000` |  |
| 2026-10-29 | 3261115969 | 50000 | 46254 | 19664 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 3261115969 --count 50000` |  |
| 2026-10-30 | 1082028846 | 50000 | 46363 | 19706 | 0 | 2.9.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1082028846 --count 50000` |  |
| 2026-10-31 | 1030823072 | 50000 | 46327 | 19624 | 0 | 2.10.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1030823072 --count 50000` |  |
| 2026-11-01 | 1384310258 | 50000 | 46216 | 19446 | 0 | 2.10.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1384310258 --count 50000` |  |
| 2026-11-02 | 268933013 | 50000 | 46210 | 19498 | 0 | 3.0.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 268933013 --count 50000` |  |
| 2026-11-03 | 2941329821 | 50000 | 46375 | 19750 | 0 | 3.0.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 2941329821 --count 50000` |  |
| 2026-11-04 | 151991540 | 50000 | 46254 | 19618 | 0 | 3.0.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 151991540 --count 50000` |  |
| 2026-11-05 | 1481410086 | 50000 | 46303 | 19689 | 0 | 3.0.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 1481410086 --count 50000` |  |
| 2026-11-06 | 2914618521 | 50000 | 46411 | 19632 | 0 | 3.0.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 2914618521 --count 50000` |  |
| 2026-11-07 | 2756722702 | 50000 | 46326 | 19738 | 0 | 3.0.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 2756722702 --count 50000` |  |
| 2026-11-08 | 248122034 | 50000 | 46362 | 19763 | 0 | 3.0.2 | 1.5.5 | `./bench/query_fuzz.sh --seed 248122034 --count 50000` |  |
| 2026-11-09 | 178718036 | 50000 | 46341 | 19752 | 0 | 3.0.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 178718036 --count 50000` |  |
| 2026-11-10 | 1582432340 | 50000 | 46250 | 19652 | 0 | 3.0.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 1582432340 --count 50000` |  |
| 2026-11-11 | 289524838 | 50000 | 46297 | 19627 | 0 | 3.0.3 | 1.5.5 | `./bench/query_fuzz.sh --seed 289524838 --count 50000` |  |
| 2026-11-12 | 1613417400 | 50000 | 46398 | 19851 | 0 | 3.0.4 | 1.5.5 | `./bench/query_fuzz.sh --seed 1613417400 --count 50000` |  |
| 2026-11-13 | 94941121 | 50000 | 46286 | 19608 | 0 | 3.0.4 | 1.5.5 | `./bench/query_fuzz.sh --seed 94941121 --count 50000` |  |
| 2026-11-14 | 1342822725 | 50000 | 46317 | 19684 | 0 | 3.0.4 | 1.5.5 | `./bench/query_fuzz.sh --seed 1342822725 --count 50000` |  |
| 2026-11-15 | 2773430623 | 50000 | 46240 | 19679 | 0 | 3.0.4 | 1.5.5 | `./bench/query_fuzz.sh --seed 2773430623 --count 50000` |  |
| 2026-11-16 | 1469018528 | 50000 | 46315 | 19702 | 0 | 3.0.4 | 1.5.5 | `./bench/query_fuzz.sh --seed 1469018528 --count 50000` |  |
| 2026-11-17 | 299397629 | 50000 | 46181 | 19550 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 299397629 --count 50000` |  |
| 2026-11-18 | 290352690 | 50000 | 46325 | 19664 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 290352690 --count 50000` |  |
| 2026-11-19 | 2962215412 | 50000 | 46389 | 19615 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2962215412 --count 50000` |  |
| 2026-11-20 | 183391905 | 50000 | 46266 | 19562 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 183391905 --count 50000` |  |
| 2026-11-21 | 191116258 | 50000 | 46288 | 19864 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 191116258 --count 50000` |  |
| 2026-11-22 | 371919709 | 50000 | 46344 | 19788 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 371919709 --count 50000` |  |
| 2026-11-23 | 2260725044 | 50000 | 46316 | 19773 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2260725044 --count 50000` |  |
| 2026-11-24 | 307834567 | 50000 | 46372 | 19818 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 307834567 --count 50000` |  |
| 2026-11-25 | 213972534 | 50000 | 46326 | 19600 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 213972534 --count 50000` |  |
| 2026-11-26 | 11565314 | 50000 | 46345 | 19723 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 11565314 --count 50000` |  |
| 2026-11-27 | 515932062 | 50000 | 46322 | 19766 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 515932062 --count 50000` |  |
| 2026-11-28 | 1600530721 | 50000 | 46245 | 19703 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1600530721 --count 50000` |  |
| 2026-11-29 | 58283948 | 50000 | 46312 | 19742 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 58283948 --count 50000` |  |
| 2026-11-30 | 227448929 | 50000 | 46289 | 19760 | 0 | 3.1.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 227448929 --count 50000` |  |
| 2026-12-01 | 1308531337 | 50000 | 46426 | 19893 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1308531337 --count 50000` |  |
| 2026-12-02 | 192326462 | 50000 | 46305 | 19645 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 192326462 --count 50000` |  |
| 2026-12-03 | 2660630917 | 50000 | 46200 | 19566 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2660630917 --count 50000` |  |
| 2026-12-04 | 2327023342 | 50000 | 46244 | 19449 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2327023342 --count 50000` |  |
| 2026-12-05 | 2719026632 | 50000 | 46244 | 19609 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2719026632 --count 50000` |  |
| 2026-12-06 | 29341467 | 50000 | 46381 | 19647 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 29341467 --count 50000` |  |
| 2026-12-07 | 2597817535 | 50000 | 46328 | 19624 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2597817535 --count 50000` |  |
| 2026-12-08 | 1075315570 | 50000 | 46238 | 19631 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1075315570 --count 50000` |  |
| 2026-12-09 | 774930849 | 50000 | 46314 | 19690 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 774930849 --count 50000` |  |
| 2026-12-10 | 1135327939 | 50000 | 46309 | 19541 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1135327939 --count 50000` |  |
| 2026-12-11 | 853525120 | 50000 | 46206 | 19681 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 853525120 --count 50000` |  |
| 2026-12-12 | 1629021417 | 50000 | 46441 | 19580 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1629021417 --count 50000` |  |
| 2026-12-13 | 109856369 | 50000 | 46415 | 19765 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 109856369 --count 50000` |  |
| 2026-12-14 | 2321913828 | 50000 | 46408 | 19738 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2321913828 --count 50000` |  |
| 2026-12-15 | 739824103 | 50000 | 46271 | 19792 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 739824103 --count 50000` |  |
| 2026-12-16 | 2275818344 | 50000 | 46242 | 19709 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2275818344 --count 50000` |  |
| 2026-12-17 | 749510122 | 50000 | 46356 | 19454 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 749510122 --count 50000` |  |
| 2026-12-18 | 1332231975 | 50000 | 46416 | 19781 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1332231975 --count 50000` |  |
| 2026-12-19 | 2905625541 | 50000 | 46295 | 19890 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2905625541 --count 50000` |  |
| 2026-12-20 | 2736815515 | 50000 | 46400 | 19733 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 2736815515 --count 50000` |  |
| 2026-12-22 | 210025143 | 50000 | 46426 | 19734 | 0 | 3.2.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 210025143 --count 50000` |  |
| 2026-12-23 | 1164453 | 50000 | 46251 | 19549 | 0 | 3.3.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1164453 --count 50000` |  |
| 2026-12-24 | 248918883 | 50000 | 46362 | 19598 | 0 | 3.3.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 248918883 --count 50000` |  |
| 2026-12-25 | 357229526 | 50000 | 46348 | 19556 | 0 | 3.3.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 357229526 --count 50000` |  |
| 2026-12-26 | 442920496 | 50000 | 46762 | 20949 | 0 | 3.3.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 442920496 --count 50000` |  |
| 2026-12-27 | 3176310937 | 50000 | 47694 | 23572 | 0 | 3.3.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 3176310937 --count 50000` |  |
| 2026-12-28 | 3273019484 | 50000 | 47678 | 23578 | 0 | 3.3.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 3273019484 --count 50000` |  |
| 2026-12-29 | 299983843 | 50000 | 47774 | 23596 | 0 | 3.4.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 299983843 --count 50000` |  |
| 2026-12-30 | 1173827876 | 50000 | 47797 | 23567 | 0 | 3.4.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1173827876 --count 50000` |  |
| 2026-12-31 | 675222252 | 50000 | 47594 | 23520 | 0 | 3.4.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 675222252 --count 50000` |  |
| 2027-01-01 | 1509221252 | 50000 | 47693 | 23587 | 0 | 3.4.0 | 1.5.5 | `./bench/query_fuzz.sh --seed 1509221252 --count 50000` |  |
| 2027-01-02 | 145510436 | 50000 | 47676 | 23507 | 0 | 3.5.1 | 1.5.5 | `./bench/query_fuzz.sh --seed 145510436 --count 50000` |  |
