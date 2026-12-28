#!/usr/bin/env python3
"""CSV vs Parquet across libraries: query time + peak RSS, conversion cost, break-even.

    CSVQL_BIN=/path/to/csvql query_bench.py <csv> <workdir> [rounds]

Rounds are interleaved across engines; the first round is discarded (page cache);
the rest are reported as the median. Writes results.json into <workdir>.
"""
import json, os, statistics, subprocess, sys

CSV, WORK = sys.argv[1], sys.argv[2]
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 5
HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(HERE, "worker.py")
SHAPES = os.environ.get("SHAPES", "count sum groupby where topn limit").split()
TAG = os.environ.get("TAG", "all")
SKIP_CONVERT = os.environ.get("SKIP_CONVERT") == "1"
CSV_ENGINES = ["csvql", "duckdb", "polars", "pandas", "pyarrow", "datafusion", "clickhouse"]
PY_ENGINES = ["duckdb", "polars", "pandas", "pyarrow"]
PQ_ENGINES = ["duckdb", "polars", "pandas", "pyarrow", "datafusion", "clickhouse"]
CONVERTERS = ["duckdb-snappy", "duckdb-zstd", "polars", "pyarrow", "pandas"]


def worker(*args):
    out = subprocess.run([sys.executable, WORKER, *args], capture_output=True, text=True)
    if out.returncode != 0:
        sys.exit(f"worker {args} failed:\n{out.stderr[-2000:]}")
    t, rss = out.stdout.split()
    return float(t), int(rss)


def med(samples):
    kept = samples[1:] if len(samples) > 1 else samples
    return statistics.median(s[0] for s in kept), statistics.median(s[1] for s in kept)


res = {"csv_bytes": os.path.getsize(CSV), "rounds": ROUNDS, "import": {}, "convert": {}, "query": {}}

if not SKIP_CONVERT:
    # baseline: what each engine costs in memory before it touches a file
    for e in PY_ENGINES:
        res["import"][e] = med([worker("import", e) for _ in range(3)])[1]

    # conversion: time, peak RSS, output bytes
    conv = {c: [] for c in CONVERTERS}
    for _ in range(3):
        for c in CONVERTERS:
            out = os.path.join(WORK, f"{c}.parquet")
            if os.path.exists(out):
                os.remove(out)
            conv[c].append(worker("convert", c, CSV, out))
    for c in CONVERTERS:
        t, rss = med(conv[c])
        res["convert"][c] = {"s": t, "rss": rss, "bytes": os.path.getsize(os.path.join(WORK, f"{c}.parquet"))}


# queries: Parquet side reads DuckDB's default (Snappy) file, the common case
PQ = os.path.join(WORK, "duckdb-snappy.parquet")
for shape in SHAPES:
    cells = {("csv", e): [] for e in CSV_ENGINES} | {("parquet", e): [] for e in PQ_ENGINES}
    for _ in range(ROUNDS):
        for (fmt, e), acc in cells.items():
            acc.append(worker("query", e, fmt, shape, CSV if fmt == "csv" else PQ))
    res["query"][shape] = {f"{fmt}:{e}": dict(zip(("s", "rss"), med(acc))) for (fmt, e), acc in cells.items()}
    print("done", shape, file=sys.stderr, flush=True)

with open(os.path.join(WORK, f"results_{TAG}.json"), "w") as fh:
    json.dump(res, fh, indent=1)

MB = 1048576
print(f"\nCSV {res['csv_bytes']/MB:.1f} MB, median of {ROUNDS-1} rounds (first discarded)\n")
if not SKIP_CONVERT:
    print("import baseline, peak RSS MB:  " + "  ".join(f"{e} {res['import'][e]/MB:.0f}" for e in PY_ENGINES))
    print("\nconversion CSV -> Parquet")
    print(f"  {'converter':<14}{'seconds':>9}{'peak MB':>9}{'file MB':>9}{'% of CSV':>10}")
    for c, v in res["convert"].items():
        print(f"  {c:<14}{v['s']:>9.3f}{v['rss']/MB:>9.0f}{v['bytes']/MB:>9.1f}{100*v['bytes']/res['csv_bytes']:>9.1f}%")
cols = [f"csv:{e}" for e in CSV_ENGINES] + [f"parquet:{e}" for e in PQ_ENGINES]
for key, unit, f in (("s", "seconds", lambda x: f"{x:.3f}"), ("rss", "peak RSS MB", lambda x: f"{x/MB:.0f}")):
    print(f"\nquery {unit}")
    print(f"  {'shape':<8}" + "".join(f"{c.replace('parquet:','pq:').replace('csv:','').replace('clickhouse','clickh').replace('datafusion','datafus'):>10}" for c in cols))
    for shape in SHAPES:
        print(f"  {shape:<8}" + "".join(f"{f(res['query'][shape][c][key]):>10}" for c in cols))
