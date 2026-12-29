#!/usr/bin/env python3
"""Do all engines give the same answer for the benchmarked queries?

    CSVQL_BIN=... VERIFY=1 verify.py <csv> <parquet>

Runs the exact callables the benchmark times (worker.make_query), reduces each
result to a canonical form and compares it with a reference computed by plain
Python over the CSV (no engine involved). Deletes nothing, writes nothing.
"""
import csv, io, os, sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import worker

CSV, PQ = sys.argv[1], sys.argv[2]
SHAPES = ["count", "sum", "groupby", "where", "topn", "limit"]
CSV_ENGINES = ["csvql", "duckdb", "polars", "pandas", "pyarrow", "datafusion", "clickhouse"]
PQ_ENGINES = ["duckdb", "polars", "pandas", "pyarrow", "datafusion", "clickhouse"]

# ---- reference: straight Python over the file -------------------------------
n = s = boston = 0
g = defaultdict(lambda: [0, 0])
sal, head = [], []
with open(CSV, newline="") as fh:
    for r in csv.DictReader(fh):
        v = int(r["salary"])
        n += 1; s += v
        boston += r["city"] == "Boston"
        g[r["department"]][0] += 1; g[r["department"]][1] += v
        sal.append(v)
        if len(head) < 10:
            head.append((r["name"], v))
REF = {
    "count": n, "sum": s, "where": boston,
    "groupby": sorted((d, c, round(t / c, 4)) for d, (c, t) in g.items()),
    "topn": sorted(sal, reverse=True)[:10],
    "limit": 10,
}


def rows_of(engine, raw):
    """Any engine's return value -> list of row lists."""
    if isinstance(raw, str):  # CLI text
        if engine == "datafusion":  # ascii table: | a | b |
            lines = [l for l in raw.splitlines() if l.startswith("|")]
            return [[c.strip() for c in l.strip("|").split("|")] for l in lines[1:]]
        if engine == "clickhouse":
            return [l.split("\t") for l in raw.splitlines() if l]
        return list(csv.reader(io.StringIO(raw)))[1:]  # csvql: CSV with header
    if hasattr(raw, "fetchall"):
        return [list(r) for r in raw.fetchall()]
    if hasattr(raw, "to_pylist"):  # pyarrow Table / RecordBatch
        return [list(d.values()) for d in raw.to_pylist()]
    if hasattr(raw, "rows"):  # polars
        return [list(r) for r in raw.rows()]
    if hasattr(raw, "itertuples"):  # pandas DataFrame
        idx = raw.index.name is not None
        return [list(t) for t in raw.itertuples(index=idx)]
    if isinstance(raw, list):
        return [list(r) for r in raw]
    return [[raw]]  # scalar


def canon(engine, shape, raw):
    rows = rows_of(engine, raw)
    if shape in ("count", "sum", "where"):
        return int(float(rows[0][0]))
    if shape == "groupby":
        out = []
        for r in rows:
            dept = next(x for x in r if isinstance(x, str) and not x.replace(".", "").replace("-", "").isdigit())
            nums = sorted(float(x) for x in r if x is not dept)
            out.append((dept, int(nums[-1]), round(nums[0], 4)))  # count is the big one, avg the small
        return sorted(out)
    if shape == "topn":
        return sorted((int(float(x)) for r in rows for x in r if str(x).replace(".", "").isdigit()), reverse=True)
    return len(rows)  # limit


bad = 0
for fmt, engines, path in (("csv", CSV_ENGINES, CSV), ("parquet", PQ_ENGINES, PQ)):
    print(f"\n{fmt}: " + "  ".join(f"{e:>10}" for e in engines))
    for shape in SHAPES:
        cells = []
        for e in engines:
            try:
                got = canon(e, shape, worker.make_query(e, fmt, shape, path)())
                ok = got == REF[shape]
                cells.append("ok" if ok else "DIFF")
                if not ok:
                    bad += 1
                    print(f"    {e} {shape}: got {str(got)[:160]}\n    {' '*len(e)} {' '*len(shape)}  ref {str(REF[shape])[:160]}")
            except Exception as ex:  # report, keep going
                bad += 1
                cells.append("ERR")
                print(f"    {e} {shape}: {type(ex).__name__}: {str(ex)[:160]}")
        print(f"  {shape:<8}" + "  ".join(f"{c:>10}" for c in cells))

# first-10-rows check: is LIMIT returning the head of the file, or any 10 rows?
print("\nlimit returns the first 10 rows of the file?")
for fmt, engines, path in (("csv", CSV_ENGINES, CSV), ("parquet", PQ_ENGINES, PQ)):
    for e in engines:
        rows = rows_of(e, worker.make_query(e, fmt, "limit", path)())
        got = [(str(r[0]), int(float(r[1]))) for r in rows]
        print(f"  {fmt:>7} {e:<10} {'yes' if got == head else 'no (other rows)'}")
print(f"\nreference: count={REF['count']:,} sum={REF['sum']:,} where={REF['where']:,} top10={REF['topn'][:3]}...")
print("mismatches:", bad)
