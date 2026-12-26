#!/usr/bin/env python3
"""Differential check against DuckDB for text that appears after the type sample.

DuckDB types a CSV column from its first 20,480 rows. With sample_size=-1 a
later value that is not a number (`zeta`, or a zero-padded `0123`) makes the
whole column VARCHAR, so ORDER BY, MIN/MAX and GROUP BY keys compare it as
text. csvql types from the same sample, then checks each value it compares
as a number and runs the query again with the column as text when one is not.

This script writes three files, all over the 1 MiB from which a file takes the
parallel workers (every core gets one from 10 MiB), with text in `v`
after row 30,000 and zero-padded values in `z` after row 25,000, runs each
query at 1 thread, the default and through a pipe, which plain SELECTs read
record by record (executeSequential), and JOIN queries at 1 thread
and the default, and compares with DuckDB's read_csv(..., sample_size=-1).

usage: bench/verify_late_text.py [--seed N] [--csvql PATH] [--duckdb PATH] [--keep DIR]
Exit status 1 if any query differs or fails.
"""
import argparse
import csv
import io
import os
import random
import shutil
import subprocess
import sys
import tempfile

QUERIES = [
    ("SELECT id, v FROM {f} ORDER BY v, id", True),
    ("SELECT id, v FROM {f} ORDER BY v DESC, id", True),
    ("SELECT id, v FROM {f} ORDER BY v DESC, id LIMIT 5", True),
    ("SELECT v FROM {f} ORDER BY v DESC LIMIT 5", True),
    ("SELECT v FROM {f} ORDER BY v LIMIT 5", True),
    ("SELECT id, z FROM {f} ORDER BY z DESC, id LIMIT 5", True),
    ("SELECT id FROM {f} ORDER BY z, id", True),
    ("SELECT id, w FROM {f} ORDER BY w, v DESC, id LIMIT 8", True),
    ("SELECT id, w, v FROM {f} ORDER BY w, v DESC, id", True),
    ("SELECT max(v), min(v), max(z), min(z) FROM {f}", False),
    ("SELECT g, max(v), min(z) FROM {f} GROUP BY g", False),
    ("SELECT v, count(*) FROM {f} GROUP BY v ORDER BY v DESC LIMIT 5", True),
    ("SELECT DISTINCT v FROM {f} ORDER BY v DESC LIMIT 5", True),
]
JOIN_QUERIES = [
    "SELECT a.id, a.v FROM {f} a JOIN {r} b ON a.id = b.id ORDER BY a.v DESC, a.id LIMIT 5",
    "SELECT a.id, a.v FROM {f} a JOIN {r} b ON a.id = b.id ORDER BY a.v, a.id",
    "SELECT max(a.v), min(a.z) FROM {f} a JOIN {r} b ON a.id = b.id",
    "SELECT b.tag, max(a.v) FROM {f} a JOIN {r} b ON a.id = b.id GROUP BY b.tag ORDER BY b.tag",
    "SELECT a.id, b.tag FROM {r} b JOIN {f} a ON a.id = b.id ORDER BY a.z DESC, a.id LIMIT 5",
]


def gen(path, n, r):
    with open(path, "w") as f:
        f.write("id,g,v,z,w,pad\n")
        for i in range(n):
            v = str(r.randint(-500, 500))
            if i > 30000 and r.random() < 0.0005:
                v = r.choice(["zeta", "n/a", "Alpha"])
            z = str(r.randint(1, 99999))
            if i > 25000 and r.random() < 0.001:
                z = "0" + z  # zero-padded: text to the sniffer
            # One of each in a row the JOIN keeps (r.csv has every 7th id):
            # csvql types a column by the rows a query keeps (CORRECTNESS.md).
            if i == 35000:
                v, z = "zeta", "0" + z.lstrip("0")
            w = str(r.randint(0, 50))
            f.write(f"{i},g{r.randint(0, 6)},{v},{z},{w},{'p' * 40}\n")


def run(cmd, piped=None):
    p = subprocess.run(cmd, capture_output=True, text=True, input=piped)
    if p.returncode:
        return "ERR " + (p.stderr.strip().splitlines() or [""])[0][:100]
    rows = list(csv.reader(io.StringIO(p.stdout)))[1:]
    return [tuple("" if c == "NULL" else c for c in row) for row in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--csvql", default="./zig-out/bin/csvql")
    ap.add_argument("--duckdb", default=shutil.which("duckdb") or "duckdb")
    ap.add_argument("--keep", help="write the files here and keep them")
    args = ap.parse_args()
    d = args.keep or tempfile.mkdtemp(prefix="late_text_")
    os.makedirs(d, exist_ok=True)
    r = random.Random(args.seed)
    files = []
    for name, n in (("s", 60000), ("m", 110000), ("l", 400000)):
        path = os.path.join(d, f"{name}.csv")
        gen(path, n, r)
        files.append(path)
    right = os.path.join(d, "r.csv")
    with open(right, "w") as f:
        f.write("id,tag\n")
        for i in range(0, 400000, 7):
            f.write(f"{i},t{i % 5}\n")

    bad = total = 0

    def check(label, q, a, b, ordered=True):
        nonlocal bad, total
        total += 1
        if not ordered and isinstance(a, list) and isinstance(b, list):
            a, b = sorted(a), sorted(b)
        if a == b:
            return
        bad += 1
        print(f"DIFF {label}: {q}")
        if isinstance(a, list) and isinstance(b, list):
            i = next((k for k in range(min(len(a), len(b))) if a[k] != b[k]), min(len(a), len(b)))
            print(f"  row {i}: csvql {a[i] if i < len(a) else '(none)'}  duckdb {b[i] if i < len(b) else '(none)'}")
        else:
            print(f"  csvql : {str(a)[:150]}\n  duckdb: {str(b)[:150]}")

    for f in files:
        base = os.path.basename(f)
        for q, ordered in QUERIES:
            want = run([args.duckdb, "-csv", "-c", q.format(f=f"read_csv('{f}', sample_size=-1)")])
            for mode in (["--threads", "1"], [], ["pipe"]):
                if mode == ["pipe"]:
                    with open(f) as fin:
                        got = run([args.csvql, q.format(f="'-'")], piped=fin.read())
                else:
                    got = run([args.csvql] + mode + [q.format(f=f"'{f}'")])
                check(f"{base} {' '.join(mode) or 'default'}", q, got, want, ordered)
        for q in JOIN_QUERIES:
            want = run([args.duckdb, "-csv", "-c", q.format(f=f"read_csv('{f}', sample_size=-1)", r=f"'{right}'")])
            for mode in (["--threads", "1"], []):
                got = run([args.csvql] + mode + [q.format(f=f"'{f}'", r=f"'{right}'")])
                check(f"{base} {' '.join(mode) or 'default'}", q, got, want)

    if not args.keep:
        shutil.rmtree(d)
    print(f"SUMMARY {total - bad}/{total} passed (seed {args.seed})")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
