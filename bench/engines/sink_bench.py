#!/usr/bin/env python3
"""Queries whose full result is written to a CSV file, per engine, CSV and Parquet input.

    CSVQL_BIN=... SHAPES="filter all" TAG=x sink_bench.py <csv> <parquet> <workdir> [rounds]

Fresh process per number, engines interleaved, first round discarded, median of the rest.
Also records how many lines each engine really wrote, so a truncated result shows up.
"""
import json, os, statistics, subprocess, sys

CSV, PQ, WORK = sys.argv[1], sys.argv[2], sys.argv[3]
ROUNDS = int(sys.argv[4]) if len(sys.argv) > 4 else 4
SHAPES = os.environ["SHAPES"].split()
TAG = os.environ.get("TAG", "sink")
WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")
CSV_ENGINES = ["csvql", "duckdb", "polars", "pandas", "pyarrow", "datafusion", "clickhouse"]
CSV_ENGINES = [e for e in CSV_ENGINES if e not in os.environ.get("SKIP", "").split()]
PQ_ENGINES = ["duckdb", "polars", "pandas", "pyarrow", "datafusion", "clickhouse"]
OUT = os.path.join(WORK, "_sink.csv")
MB = 1048576


def worker(e, fmt, shape):
    if os.path.exists(OUT):
        os.remove(OUT)
    r = subprocess.run([sys.executable, WORKER, "sink", e, fmt, shape, CSV if fmt == "csv" else PQ, OUT],
                       capture_output=True, text=True)
    if r.returncode != 0:
        return None, r.stderr.strip().splitlines()[-1][:120] if r.stderr.strip() else "failed"
    t, rss, nl, nb = r.stdout.split()
    return (float(t), int(rss), int(nl), int(nb)), None


res = {}
cols = [("csv", e) for e in CSV_ENGINES] + [("parquet", e) for e in PQ_ENGINES]
for shape in SHAPES:
    acc = {c: [] for c in cols}
    err = {}
    for _ in range(ROUNDS):
        for c in cols:
            if c in err:
                continue
            got, e = worker(c[1], c[0], shape)
            if got is None:
                err[c] = e
            else:
                acc[c].append(got)
    res[shape] = {}
    for c in cols:
        k = f"{c[0]}:{c[1]}"
        if c in err:
            res[shape][k] = {"error": err[c]}
            continue
        kept = acc[c][1:] if len(acc[c]) > 1 else acc[c]
        res[shape][k] = {"s": statistics.median(x[0] for x in kept), "rss": statistics.median(x[1] for x in kept),
                         "lines": kept[-1][2], "bytes": kept[-1][3]}
    print("done", shape, file=sys.stderr, flush=True)
    with open(os.path.join(WORK, f"results_{TAG}.json"), "w") as fh:
        json.dump(res, fh, indent=1)
if os.path.exists(OUT):
    os.remove(OUT)

names = [f"{'pq:' if f == 'parquet' else ''}{e.replace('clickhouse', 'clickh').replace('datafusion', 'datafus')}" for f, e in cols]
keys = [f"{f}:{e}" for f, e in cols]
for key, unit, fmt in (("s", "seconds", lambda x: f"{x:.3f}"), ("rss", "peak RSS MB", lambda x: f"{x / MB:.0f}"),
                       ("lines", "lines written (incl. header)", lambda x: f"{x}")):
    print(f"\n{unit}, median of {ROUNDS - 1} (first discarded)")
    print(f"  {'shape':<14}" + "".join(f"{n:>11}" for n in names))
    for shape in SHAPES:
        print(f"  {shape:<14}" + "".join(f"{(fmt(res[shape][k][key]) if key in res[shape][k] else 'ERR'):>11}" for k in keys))
for shape in SHAPES:
    for k in keys:
        if "error" in res[shape][k]:
            print(f"  ERR {shape} {k}: {res[shape][k]['error']}")
