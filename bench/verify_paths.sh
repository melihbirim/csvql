#!/usr/bin/env bash
# verify_paths.sh — Run the correctness battery on every execution path.
#
# engine.zig dispatches on input size and thread count:
#
#   one thread, under 5 MB .... executeSequential
#   one thread, over 5 MB ..... mmap_engine.executeMapped
#   2+ threads, over 1 MB ..... parallel_mmap.executeParallelMapped
#
# The parallel limit was 10 MB until aggregates, GROUP BY, plain scans and
# sorts took workers from 1 MB; a file under 10 MB gets fewer of them than
# there are cores (engine.zig scanWorkers).
#
# Both differential suites used to run only on the default fixture from
# gen_fixture.sh, which is 20,000 rows and 0.65 MB, so every query in CI took
# the sequential path and the two mmap paths were never executed at all. That
# is how #223 shipped for fifty releases: multi-key ORDER BY returned
# rows sorted on the primary key only, on any file over 5 MB, because neither
# mmap path resolved the secondary keys and no test ever crossed the threshold.
#
# This runs verify_correctness.sh once per path, on a fixture sized to land in
# it, plus once more over the 12 MB fixture with --threads 1, which drops that
# file from parallel_mmap to mmap_engine and so compares two paths over the
# same bytes. Agreeing with DuckDB separately is weaker than agreeing with each
# other, because two paths can both be wrong in the same way and still match
# the oracle on a query shape the oracle normalises.
#
# The six batteries run concurrently, so wall time is the slowest battery
# rather than the sum. They are separate processes with
# their own temp dirs, and nothing here measures time, so CPU contention is
# harmless.
#
# Usage:
#   ./bench/verify_paths.sh
#
# Environment overrides:
#   DUCKDB_BIN   — path to duckdb binary (default: duckdb in PATH)
#   KEEP         — set to 1 to keep the generated fixtures for inspection
#
# Exit code: 0 = every path passed and the paths agree, 1 = otherwise.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CSVQL="$ROOT/zig-out/bin/csvql"
DUCKDB="${DUCKDB_BIN:-duckdb}"

GREEN='\033[0;32m'
RED='\033[0;31m'
BOLD='\033[1m'
RESET='\033[0m'

[[ -x "$CSVQL" ]] || { echo "csvql not found at $CSVQL — run: zig build -Doptimize=ReleaseFast"; exit 1; }
command -v "$DUCKDB" >/dev/null 2>&1 || { echo "duckdb not found (set DUCKDB_BIN)"; exit 1; }

WORK="$(mktemp -d)"
cleanup() { [[ "${KEEP:-0}" == "1" ]] && echo "fixtures kept in $WORK" || rm -rf "$WORK"; }
trap cleanup EXIT

# Row counts chosen to land either side of the 5 MB and 10 MB thresholds.
# gen_fixture.sh is deterministic, so these are the same bytes every run.
#   60,000 rows  ~=  2.0 MB   sequential, pinned to one thread
#  210,000 rows  ~=  7.0 MB   mmap_engine, pinned to one thread
#  360,000 rows  ~= 12.0 MB   parallel_mmap
# With two or more threads every file over 1 MB takes the workers, so the two
# smaller fixtures are pinned to one thread to stay on their paths, and run
# once more without the pin: the same bytes on a few workers each.
declare -a NAMES=("sequential" "mmap" "parallel")
declare -a ROWS=(60000 210000 360000)

# --threads 1 fails the "2+ threads" condition, so a file runs on the
# one-thread path for its size.
SHIM="$WORK/csvql_t1"
cat > "$SHIM" <<SH
#!/usr/bin/env bash
exec "$CSVQL" --threads 1 "\$@"
SH
chmod +x "$SHIM"

echo ""
echo -e "${BOLD}Execution-path coverage${RESET}"
echo ""

FAILED=0

# Each battery is a separate process with its own mktemp dir and reads nothing
# the others write, so they run concurrently. These are correctness checks, not
# timings, so contending for CPU costs nothing that matters, and wall time
# becomes the slowest battery rather than the sum of all of them.
declare -a PIDS=()
declare -a LABELS=()

for i in "${!NAMES[@]}"; do
  name="${NAMES[$i]}"
  rows="${ROWS[$i]}"
  csv="$WORK/path_${name}.csv"
  "$SCRIPT_DIR/gen_fixture.sh" "$csv" "$rows" >/dev/null
  mb=$(awk -v b="$(wc -c < "$csv")" 'BEGIN{printf "%.1f", b/1048576}')
  LABELS+=("${name} path (${mb} MB, ${rows} rows)")
  if [[ "$name" == "parallel" ]]; then
    "$SCRIPT_DIR/verify_correctness.sh" "$csv" > "$WORK/out_${name}.txt" 2>&1 &
  else
    CSVQL_BIN="$SHIM" "$SCRIPT_DIR/verify_correctness.sh" "$csv" > "$WORK/out_${name}.txt" 2>&1 &
  fi
  PIDS+=("$!")
done

# The two smaller fixtures again without the pin: workers over a file between
# 1 and 10 MB.
for name in sequential mmap; do
  csv="$WORK/path_${name}.csv"
  mb=$(awk -v b="$(wc -c < "$csv")" 'BEGIN{printf "%.1f", b/1048576}')
  LABELS+=("workers over the ${mb} MB fixture")
  NAMES+=("workers_${name}")
  "$SCRIPT_DIR/verify_correctness.sh" "$csv" > "$WORK/out_workers_${name}.txt" 2>&1 &
  PIDS+=("$!")
done

# Pinned to one thread, the 12 MB fixture drops from parallel_mmap to
# mmap_engine. Same bytes, different path.
big="$WORK/path_parallel.csv"
LABELS+=("mmap_engine over the 12 MB fixture (--threads 1)")
NAMES+=("threads1")
CSVQL_BIN="$SHIM" "$SCRIPT_DIR/verify_correctness.sh" "$big" > "$WORK/out_threads1.txt" 2>&1 &
PIDS+=("$!")

for i in "${!PIDS[@]}"; do
  if wait "${PIDS[$i]}"; then
    echo -e "${BOLD}── ${LABELS[$i]}${RESET}"
    tail -4 "$WORK/out_${NAMES[$i]}.txt" | grep -E "Total|Pass|All" || true
  else
    FAILED=1
    echo -e "${BOLD}── ${LABELS[$i]}${RESET}"
    echo -e "  ${RED}FAILED${RESET}"
    grep -E "FAIL" "$WORK/out_${NAMES[$i]}.txt" | head -20
  fi
  echo ""
done

# A query battery that agrees with DuckDB on both paths can still differ
# between them in row order, which matters for ORDER BY and LIMIT. Compare the
# two paths' raw output directly on the shapes where order is the answer.
echo ""
echo -e "${BOLD}── row order, path against path${RESET}"
# @ stands in for the table; bash parameter substitution treats a backslash in
# the pattern as literal, so the placeholder has to be quote-free.
ORDER_QUERIES=(
  "SELECT department, age FROM @ ORDER BY department ASC, age DESC LIMIT 20"
  "SELECT name, salary FROM @ ORDER BY salary DESC LIMIT 10"
  "SELECT name, salary FROM @ ORDER BY salary ASC LIMIT 10"
  "SELECT city, name FROM @ ORDER BY city ASC, name DESC LIMIT 25"
  "SELECT department, salary, age FROM @ ORDER BY department, salary DESC, age ASC LIMIT 30"
  "SELECT name FROM @ WHERE age > 40 ORDER BY name ASC LIMIT 15"
)
order_fail=0
# Inside double quotes bash does not treat \' as an escape, so building the
# quoted path with a backslash inserts a literal one and the engine gets a
# path that does not exist. Hold the quote in a variable instead.
SQ="'"
for q in "${ORDER_QUERIES[@]}"; do
  qq="${q/@/$SQ$big$SQ}"
  dq="${q/@/read_csv($SQ$big$SQ)}"
  if ! "$CSVQL" "$qq" > "$WORK/o_par.csv" 2>"$WORK/o_par.err"; then
    order_fail=1; FAILED=1
    echo -e "  ${RED}csvql FAILED${RESET}  ${q:0:52}  $(head -1 "$WORK/o_par.err")"
    continue
  fi
  "$CSVQL" --threads 1 "$qq" > "$WORK/o_seq.csv" 2>/dev/null
  # DuckDB as the third opinion: a difference between our paths is a bug, and
  # which one is wrong is what this tells us.
  if ! "$DUCKDB" -csv -c "$dq" > "$WORK/o_dd.csv" 2>"$WORK/o_dd.err"; then
    order_fail=1; FAILED=1
    echo -e "  ${RED}duckdb FAILED${RESET}  ${q:0:52}  $(head -1 "$WORK/o_dd.err")"
    continue
  fi
  # An empty result on both sides is two broken queries, not agreement.
  if [[ ! -s "$WORK/o_dd.csv" ]]; then
    order_fail=1; FAILED=1
    echo -e "  ${RED}duckdb returned no rows${RESET}  ${q:0:52}"
    continue
  fi
  if ! diff -q "$WORK/o_par.csv" "$WORK/o_seq.csv" >/dev/null 2>&1; then
    order_fail=1; FAILED=1
    echo -e "  ${RED}PATHS DISAGREE${RESET}  ${q:0:64}"
  elif ! diff -q "$WORK/o_par.csv" "$WORK/o_dd.csv" >/dev/null 2>&1; then
    order_fail=1; FAILED=1
    echo -e "  ${RED}BOTH DIFFER FROM DUCKDB${RESET}  ${q:0:64}"
  fi
done
[[ $order_fail -eq 0 ]] && echo -e "  ${GREEN}all ${#ORDER_QUERIES[@]} order-sensitive queries agree across paths and with DuckDB${RESET}"

echo ""
if [[ $FAILED -eq 0 ]]; then
  echo -e "${GREEN}${BOLD}Every execution path matches DuckDB and the paths agree with each other.${RESET}"
else
  echo -e "${RED}${BOLD}Execution paths are not equivalent — see above.${RESET}"
fi
echo ""
exit $FAILED
