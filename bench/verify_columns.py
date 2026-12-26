#!/usr/bin/env python3
"""Differential check against DuckDB for conditions between two columns.

`WHERE x > y` used to compare x with the text "y": no error, wrong rows. The
other scripts did not see it, because a value on the right of a comparison
was always a literal in them. This one puts columns there: comparisons,
BETWEEN, IN and LIKE, arithmetic, NOT, CASE in an aggregate, HAVING between
two outputs, and WHERE across a JOIN. The columns hold what is easy to get
wrong: empty values, ids past 2^53, nan, dates, text that looks like numbers,
quoted fields and a name with a space.

Each query runs over one of three files (the smallest under the 1 MiB from
which a file takes the parallel workers) at the default threads, at 1 thread
and through a pipe, which plain SELECTs read record by record, and
is compared with DuckDB's read_csv(..., sample_size=-1).

usage: bench/verify_columns.py [--seed N] [--count N] [--csvql PATH] [--duckdb PATH] [--keep DIR]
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
from concurrent.futures import ThreadPoolExecutor

HEADER = ["id", "x", "y", "f1", "f2", "b1", "b2", "t", "u", "d1", "d2", "s1", "s2", "First Name", "n1", "n2", "g"]
NUM = ["x", "y", "f1", "f2", '"First Name"', "id"]
TEXT = ["t", "u"]
DATE = ["d1", "d2"]
OPS = ["=", "!=", "<>", "<", "<=", ">", ">="]
# 2^53 and up: neighbours a double cannot tell apart.
BIG = [9007199254740992 + i for i in range(4)] + [1234567890123456789, 1234567890123456790]
WORDS = ["", "a", "b", "10", "9", "B", "007", "7", '"x, y"', '"say ""hi"""', "a%", "a_", "\u00e9", "zz top"]

SELECTS = [
    "SELECT id FROM {f} WHERE {c}",
    "SELECT COUNT(*), SUM(x) FROM {f} WHERE {c}",
    "SELECT g, COUNT(*) AS n FROM {f} WHERE {c} GROUP BY g",
    "SELECT id, t FROM {f} WHERE {c} ORDER BY id DESC LIMIT 20",
    "SELECT id, UPPER(g) FROM {f} WHERE {c}",
    "SELECT DISTINCT g FROM {f} WHERE {c}",
    "SELECT * FROM {f} WHERE {c}",
]
AGGREGATES = [
    "SELECT SUM(CASE WHEN {c} THEN 1 ELSE 0 END) FROM {f}",
    "SELECT g, SUM(CASE WHEN {c} THEN 1 ELSE 0 END) AS s, COUNT(*) FROM {f} GROUP BY g",
    "SELECT g, MAX(x) AS a, MAX(y) AS b, SUM(x) AS c, SUM(y) AS d FROM {f} GROUP BY g HAVING {h}",
]
JOINS = [
    "SELECT a.id, b.w FROM {f} a {j} {r} b ON a.id = b.id WHERE {c}",
    "SELECT a.g, COUNT(*) AS n FROM {f} a {j} {r} b ON a.id = b.id WHERE {c} GROUP BY a.g",
    "SELECT a.id, b.w FROM {f} a {j} {r} b ON a.id = b.id WHERE {c} ORDER BY a.id LIMIT 30",
]
HAVING = ["a > b", "c > d", "a = b OR c < d", "NOT c > d", "a >= b AND c < 100000"]


def write_files(d, r):
    def num():
        return r.choice(["", str(r.randint(-9, 9)), str(r.randint(-9, 9)), str(r.randint(-300, 300))])

    def dec():
        return r.choice(["", f"{r.randint(-9, 9)}.{r.randint(0, 9)}", f"{r.randint(-9, 9)}.0"])

    def date():
        return f"2024-{r.randint(1, 12):02d}-{r.randint(1, 28):02d}"

    def stamp():
        return f"{date()} {r.randint(0, 23):02d}:00:00"

    def nan():
        return r.choice(["nan", "1", "2.5", ""])

    files = {}
    for name, n in (("s", 3000), ("m", 90000), ("l", 160000)):
        files[name] = os.path.join(d, name + ".csv")
        with open(files[name], "w", encoding="utf-8") as f:
            f.write(",".join(HEADER) + "\n")
            for i in range(n):
                row = [i, num(), num(), dec(), dec(), r.choice(BIG), r.choice(BIG), r.choice(WORDS), r.choice(WORDS)]
                row += [date(), date(), stamp(), stamp(), num(), nan(), nan(), f"g{i % 5}"]
                f.write(",".join(map(str, row)) + "\n")
    right = os.path.join(d, "r.csv")
    with open(right, "w", encoding="utf-8") as f:
        f.write("id,x,w,t,d1\n")
        for i in range(0, 160000, 3):
            x, w = r.choice(["", str(r.randint(-9, 9))]), r.randint(-9, 9)
            f.write(f"{i},{x},{w},{r.choice(['a', 'b', '10', '9', 'zz top', ''])},2024-{r.randint(1, 12):02d}-15\n")
    return files, right


class Conditions:
    def __init__(self, r):
        self.r = r

    def pair(self, cols):
        a, b = self.r.sample(cols, 2)
        return f"{a} {self.r.choice(OPS)} {b}"

    def leaf(self, prefix="", num=NUM):
        r = self.r
        num = [prefix + c for c in num]
        text, dates = [prefix + c for c in TEXT], [prefix + c for c in DATE]
        plain = [c for c in num if '"' not in c]
        neg = r.choice(["", "NOT "])
        k = r.random()
        if k < 0.30:
            return self.pair(num)
        if k < 0.42:
            return self.pair(text)
        if k < 0.50:
            return self.pair(dates)
        if k < 0.58:
            a, b, c = r.sample(num, 3)
            return f"{a} {neg}BETWEEN {b} AND {r.choice([c, str(r.randint(0, 9))])}"
        if k < 0.66:
            a, b, c = r.sample(num, 3)
            return f"{a} {neg}IN ({b}, {c})"
        if k < 0.70:
            a, b = r.sample(text, 2)
            return f"{a} {neg}IN ('a', {b}, '10')"
        if k < 0.76:
            a, b = r.sample(text, 2)
            return f"{a} {r.choice(['LIKE', 'NOT LIKE', 'ILIKE'])} {b}"
        if k < 0.84:
            a, b = r.sample(plain, 2)
            return f"{a} {r.choice('+-*')} {r.randint(1, 3)} {r.choice(OPS)} {b}"
        if k < 0.88:
            a, b = r.sample(plain, 2)
            return f"{a} {r.choice(OPS)} -{b}"
        if k < 0.92:
            return f"{r.choice(num)} {r.choice(OPS)} {r.randint(-5, 5)}"
        if k < 0.95:
            return f"{r.choice(dates)} {r.choice(OPS)} DATE '2024-0{r.randint(1, 9)}-10'"
        if k < 0.97:
            return f"{r.choice(num)} {r.choice(OPS)} NULL"
        return f"{r.choice(num)} IS {neg}NULL"

    def table(self):
        k = self.r.random()
        if k < 0.12:
            return self.pair(["b1", "b2"])
        if k < 0.18:
            return self.pair(["s1", "s2"])
        if k < 0.24:
            return self.pair(["n1", "n2"])
        return self.leaf()

    def join(self):
        r = self.r
        k = r.random()
        if k < 0.40:
            return f"a.{r.choice(['x', 'y', 'f1'])} {r.choice(OPS)} {r.choice(['b.x', 'b.w', 'w'])}"
        if k < 0.55:
            return f"a.{r.choice(TEXT)} {r.choice(OPS)} b.t"
        if k < 0.65:
            return f"a.d1 {r.choice(OPS)} b.d1"
        if k < 0.75:
            return f"a.x + {r.randint(1, 3)} {r.choice(OPS)} b.x"
        if k < 0.85:
            return "b.w BETWEEN a.x AND a.y"
        return self.leaf("a.", ["x", "y", "f1", "f2"])

    def tree(self, leaf, depth=0):
        k = self.r.random()
        if depth < 2 and k < 0.22:
            return f"{self.tree(leaf, depth + 1)} {self.r.choice(['AND', 'OR'])} {self.tree(leaf, depth + 1)}"
        if depth < 2 and k < 0.32:
            return f"NOT ({self.tree(leaf, depth + 1)})"
        return leaf()


def queries(r, count):
    cond = Conditions(r)
    for i in range(count):
        k = r.random()
        if k < 0.62:
            q, modes = r.choice(SELECTS).replace("{c}", cond.tree(cond.table)), ("default", "1 thread", "pipe")
        elif k < 0.75:
            a, b = r.choice([("x", "y"), ("t", "u"), ("d1", "d2"), ("f1", "x"), ("b1", "b2"), ("t", "'a'")])
            q, modes = r.choice(AGGREGATES), ("default", "1 thread", "pipe")
            q = q.replace("{c}", f"{a} {r.choice(OPS)} {b}").replace("{h}", r.choice(HAVING))
        else:
            q, modes = r.choice(JOINS).replace("{c}", cond.tree(cond.join)), ("default", "1 thread")
            q = q.replace("{j}", r.choice(["JOIN", "JOIN", "LEFT JOIN"]))
        yield q, "sml"[i % 3], modes


def rows(text, ordered):
    def cell(c):
        try:
            return repr(float(c)) if len(c) < 16 else c
        except ValueError:
            return c

    out = [tuple(cell(c) for c in row) for row in list(csv.reader(io.StringIO(text)))[1:]]
    return out if ordered else sorted(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--count", type=int, default=210)
    ap.add_argument("--csvql", default="./zig-out/bin/csvql")
    ap.add_argument("--duckdb", default=shutil.which("duckdb") or "duckdb")
    ap.add_argument("--keep", help="write the files here and keep them")
    args = ap.parse_args()
    d = args.keep or tempfile.mkdtemp(prefix="verify_columns_")
    os.makedirs(d, exist_ok=True)
    r = random.Random(args.seed)
    files, right = write_files(d, r)
    contents = {}
    for size, path in files.items():
        with open(path, encoding="utf-8", newline="") as f:
            contents[size] = f.read()

    def check(work):
        q, size, modes = work
        ordered = "ORDER BY" in q
        duck = q.replace("{f}", f"read_csv('{files[size]}', sample_size=-1)").replace("{r}", f"read_csv('{right}', sample_size=-1)")
        p = subprocess.run([args.duckdb, "-csv", "-nullvalue", "", "-c", duck], capture_output=True, text=True, encoding="utf-8")
        if p.returncode:
            return [f"DUCKDB FAILED {q}\n  {p.stderr.strip()[:200]}"]
        want, bad = rows(p.stdout, ordered), []
        for mode in modes:
            sql = q.replace("{f}", "'-'" if mode == "pipe" else f"'{files[size]}'").replace("{r}", f"'{right}'")
            cmd = [args.csvql] + (["--threads", "1"] if mode == "1 thread" else []) + [sql]
            p = subprocess.run(cmd, input=contents[size] if mode == "pipe" else "", capture_output=True, text=True, encoding="utf-8")
            if p.returncode:
                bad.append(f"FAILED {size}.csv {mode}: {q}\n  {p.stderr.strip()[:200]}")
                continue
            got = rows(p.stdout, ordered)
            if got == want:
                continue
            i = next((k for k in range(min(len(got), len(want))) if got[k] != want[k]), min(len(got), len(want)))
            a, b = (x[i] if i < len(x) else "(none)" for x in (got, want))
            bad.append(f"DIFF {size}.csv {mode}: {q}\n  {len(got)} rows, DuckDB {len(want)}; row {i}: csvql {a}  duckdb {b}")
        return bad

    work = list(queries(r, args.count))
    with ThreadPoolExecutor(max(1, (os.cpu_count() or 2) - 1)) as pool:
        bad = [b for res in pool.map(check, work) for b in res]
    for b in bad:
        print(b)
    if not args.keep:
        shutil.rmtree(d)
    total = sum(len(modes) for _, _, modes in work)
    print(f"SUMMARY {total - len(bad)}/{total} passed (seed {args.seed})")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
