#!/usr/bin/env bash
# =============================================================================
# bench_vastgrid.sh — sorting vastgrid's 100M-row benchmark file, from the CSV
#
# vastgrid reports a 100-million-row Parquet sort with its first rows ready in
# 953 ms (DuckDB 2.0, Apple M2 Pro, file already open, OS cache warm). That
# number starts from Parquet. This script starts from the CSV and counts the
# CSV→Parquet conversion as a cost, the same principle as bench_parquet.sh.
#
# Data: vastgrid's own generator SQL (packages/duckdb-engine/bench/files.ts):
# 8 columns, quoted fields with "" and commas, multi-line notes, price a DOUBLE.
#
# Queries, on the sort vastgrid times (price DESC):
#   top 1,000  — SELECT * ... ORDER BY price DESC LIMIT 1000  (their "first rows")
#   full sort  — SELECT id ... ORDER BY price DESC, every row written to
#                /dev/null  (their "built" view is the full sorted order)
#
# Conversion: DuckDB COPY from read_csv to Parquet, ZSTD (as vastgrid's files)
# and DuckDB's default (Snappy). Break-even = conversion time / time saved per
# query against csvql on the CSV.
#
# Usage:
#   ./bench/bench_vastgrid.sh                 # 100M rows, best-of-3
#   ROWS=10000000 N=5 ./bench/bench_vastgrid.sh
#   DATA_DIR=/big/disk ./bench/bench_vastgrid.sh
#
# Needs: csvql built (zig build -Doptimize=ReleaseFast), duckdb on PATH
# (or DUCKDB_BIN). 100M rows need about 10 GB of disk (7 GB CSV, 2 Parquet).
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$SCRIPT_DIR/.."
CSVQL="${CSVQL_BIN:-$ROOT/zig-out/bin/csvql}"
DUCKDB="${DUCKDB_BIN:-duckdb}"
RUNS="${N:-3}"
ROWS="${ROWS:-100000000}"
DATA_DIR="${DATA_DIR:-$SCRIPT_DIR/.vastgrid-data}"

CSV="$DATA_DIR/sales-$ROWS.csv"
PQ_ZSTD="$DATA_DIR/sales-$ROWS.zstd.parquet"
PQ_DEFAULT="$DATA_DIR/sales-$ROWS.default.parquet"

[ -x "$CSVQL" ] || { echo "csvql not found at $CSVQL (build: zig build -Doptimize=ReleaseFast)"; exit 1; }
command -v "$DUCKDB" >/dev/null || { echo "duckdb not found (set DUCKDB_BIN)"; exit 1; }
mkdir -p "$DATA_DIR"

best_of() {
  # best_of <n> <cmd...> — min wall time in seconds over n runs, stdout discarded
  local n="$1"; shift
  local best=""
  for _ in $(seq 1 "$n"); do
    local t0 t1 dt
    t0=$(date +%s.%N)
    "$@" >/dev/null 2>&1
    t1=$(date +%s.%N)
    dt=$(echo "$t1 - $t0" | bc)
    if [ -z "$best" ] || (( $(echo "$dt < $best" | bc -l) )); then best="$dt"; fi
  done
  echo "$best"
}

if [ ! -f "$CSV" ]; then
  echo "Generating $CSV ($ROWS rows, vastgrid's generator SQL)…"
  "$DUCKDB" -c "COPY (
    SELECT i AS id,
      'item-' || (i % 50000)::VARCHAR || CASE WHEN i % 7 = 0 THEN ' \"special\", limited' ELSE '' END AS name,
      ['Tokyo','Osaka','Nagoya','Fukuoka','Sapporo','Sendai','Hiroshima','Naha'][(i % 8) + 1] AS city,
      round((hash(i) % 1000000) / 100.0, 2)::DOUBLE AS price,
      (hash(i * 31) % 500)::INTEGER AS quantity,
      TIMESTAMP '2020-01-01' + to_seconds((hash(i * 17) % 157680000)::BIGINT) AS sold_at,
      (i % 3 = 0) AS member,
      CASE WHEN i % 1000 = 0 THEN 'multi' || chr(10) || 'line' WHEN i % 10 = 0 THEN NULL
           ELSE 'note ' || (i % 97)::VARCHAR END AS note
    FROM range($ROWS) t(i)) TO '$CSV' (HEADER)"
fi

echo "CSV:     $CSV ($(du -hL "$CSV" | cut -f1))"
echo "csvql:   $("$CSVQL" --version 2>&1 | head -1)"
echo "DuckDB:  $("$DUCKDB" --version | head -1), default settings"
echo "Machine: $(uname -sm), $(getconf _NPROCESSORS_ONLN 2>/dev/null || sysctl -n hw.ncpu) cores"
echo "Runs:    best-of-$RUNS"
echo

# ── CSV → Parquet conversion, timed ───────────────────────────────────────
convert() { # convert <out> <copy options>
  rm -f "$1"
  "$DUCKDB" -c "COPY (SELECT * FROM read_csv('$CSV')) TO '$1' ($2)"
}
CONV_ZSTD=$(best_of "$RUNS" convert "$PQ_ZSTD" "FORMAT parquet, COMPRESSION zstd")
convert "$PQ_ZSTD" "FORMAT parquet, COMPRESSION zstd"
CONV_DEFAULT=$(best_of "$RUNS" convert "$PQ_DEFAULT" "FORMAT parquet")
convert "$PQ_DEFAULT" "FORMAT parquet"
printf "Conversion CSV → Parquet ZSTD:    %8.2fs  (%s)\n" "$CONV_ZSTD" "$(du -h "$PQ_ZSTD" | cut -f1)"
printf "Conversion CSV → Parquet default: %8.2fs  (%s)\n" "$CONV_DEFAULT" "$(du -h "$PQ_DEFAULT" | cut -f1)"
echo

# ── Queries ───────────────────────────────────────────────────────────────
top_csvql()  { "$CSVQL" "SELECT * FROM '$CSV' ORDER BY price DESC LIMIT 1000"; }
full_csvql() { "$CSVQL" "SELECT id FROM '$CSV' ORDER BY price DESC"; }
top_duck()   { "$DUCKDB" -csv -c "SELECT * FROM $1 ORDER BY price DESC LIMIT 1000"; }
full_duck()  { "$DUCKDB" -c "COPY (SELECT id FROM $1 ORDER BY price DESC) TO '/dev/null' (FORMAT csv)"; }

declare -A T
T[csvql,top]=$(best_of "$RUNS" top_csvql);  T[csvql,full]=$(best_of "$RUNS" full_csvql)
for src in csv zstd default; do
  case $src in
    csv) from="read_csv('$CSV')" ;;
    zstd) from="'$PQ_ZSTD'" ;;
    default) from="'$PQ_DEFAULT'" ;;
  esac
  T[$src,top]=$(best_of "$RUNS" top_duck "$from")
  T[$src,full]=$(best_of "$RUNS" full_duck "$from")
done

breakeven() { # breakeven <conversion> <csvql time> <parquet time>
  # Smallest N with conversion + N * parquet <= N * csvql.
  if (( $(echo "$3 < $2" | bc -l) )); then
    local n; n=$(echo "x = $1 / ($2 - $3); s = scale; scale = 0; c = x / 1; scale = s; if (x > c) c += 1; c" | bc -l)
    if [ "$n" -le 1 ]; then echo "1st query"; else echo "$n queries"; fi
  else
    echo "never"
  fi
}

printf "%-34s %12s %12s\n" "" "top 1,000" "full sort"
printf "%-34s %11.2fs %11.2fs\n" "csvql, CSV" "${T[csvql,top]}" "${T[csvql,full]}"
printf "%-34s %11.2fs %11.2fs\n" "DuckDB, CSV" "${T[csv,top]}" "${T[csv,full]}"
for src in zstd default; do
  conv=$([ $src = zstd ] && echo "$CONV_ZSTD" || echo "$CONV_DEFAULT")
  printf "%-34s %11.2fs %11.2fs\n" "DuckDB, Parquet $src (query only)" "${T[$src,top]}" "${T[$src,full]}"
  printf "%-34s %11.2fs %11.2fs\n" "  + conversion (first query)" \
    "$(echo "$conv + ${T[$src,top]}" | bc)" "$(echo "$conv + ${T[$src,full]}" | bc)"
  printf "%-34s %12s %12s\n" "  Parquet ahead from" \
    "$(breakeven "$conv" "${T[csvql,top]}" "${T[$src,top]}")" "$(breakeven "$conv" "${T[csvql,full]}" "${T[$src,full]}")"
done
