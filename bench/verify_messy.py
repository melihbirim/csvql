#!/usr/bin/env python3
"""Differential check against DuckDB on CSV files with messy quoting.

bench/verify_correctness.sh and bench/query_fuzz.sh run on the fixture from
bench/gen_fixture.sh, which has no quotes, no embedded newlines and no empty
fields, and is small enough to take only the sequential path. Bugs in quote
handling never show there: a "" pair across a 16-byte SIMD block (#333),
worker boundaries inside quoted newlines (#334), escaped quotes left in
one-thread GROUP BY keys (#338), text MIN/MAX (#339), and literal quotes
inside unquoted fields (`ab""c` unescaped to `ab"c`, and COUNT(*)'s quote
parity reading `x"y` as opening a quoted field), and blank lines: DuckDB skips
them in a file with several columns and reads them as a NULL row in a file
with one, where csvql's paths disagreed with it and with each other. And
columns DuckDB's sniffer types as text (a zero-padded value, an `n/a`) though
most values parse as numbers: csvql sorted them as numbers. And empty values
in ORDER BY, which DuckDB reads as NULL and sorts last (csvql sorted them
first), and text top-N, which csvql ordered by the first 8 bytes only. And
JOIN, which ignored ORDER BY and DISTINCT. And numbers written `0b101`
(binary, which csvql did not read) and `nan`, which DuckDB orders after
every number (csvql dropped it from MAX and comparisons). And ORDER BY over
stdin, which csvql ignored: it wrote the rows in input order. And text
literals in function calls: '''' is one quote, and a comma, THEN or ELSE
inside quotes is text (#279). And whole rows: DISTINCT * and a LIMIT over
100,000 crashed on a quoted field.

This script writes three files with the same messy content (quoted
delimiters, "" escapes, quoted newlines, empty fields, needlessly quoted
values, literal quotes in unquoted fields, blank lines, number-like text
columns), one per execution
path (on one thread engine.zig dispatches on size: under 5 MB sequential,
over 5 MB mmap_engine; with two or more threads a file over 1 MB takes the
parallel workers), plus three one-column files with blank
lines, runs a set of queries on each at 1 thread, 3 threads and the default, and compares the
parsed result with DuckDB's. Same seed, same files, same queries.

usage: bench/verify_messy.py [--seed N] [--csvql PATH] [--duckdb PATH] [--keep DIR]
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

WORDS = ["alpha", "beta", "gamma", "delta", "eps", "zeta", "eta", "theta", "Omega", "10", "9", "it's"]
KEYS = ["red", "green", "blue", "cyan, dark", 'say "hi"', "multi\nline", "plain", ""]

# (name, rows, min bytes, max bytes): one file per execution path.
FILES = [
    ("seq", 20_000, 0, 5 * 1024 * 1024),
    ("mmap", 150_000, 5 * 1024 * 1024, 10 * 1024 * 1024),
    ("par", 330_000, 10 * 1024 * 1024, 1 << 40),
]

# (sql, ordered): unordered results are compared as sorted row lists.
QUERIES = [
    ("SELECT COUNT(*) FROM '{f}'", False),
    ("SELECT SUM(y), MIN(x), MAX(x), MIN(id), MAX(id) FROM '{f}'", False),
    ("SELECT MIN(s), MAX(s), MIN(k), MAX(k) FROM '{f}'", False),
    ("SELECT k, COUNT(*), SUM(y) FROM '{f}' GROUP BY k", False),
    ("SELECT k, COUNT(*), MIN(s), MAX(x) FROM '{f}' WHERE x > 0 GROUP BY k", False),
    ("SELECT COUNT(*), SUM(y) FROM '{f}' WHERE x > 500", False),
    # Binary and hex integers, NaN decimals.
    ("SELECT SUM(b), MIN(b), MAX(b), MAX(f), MIN(f) FROM '{f}'", False),
    ("SELECT COUNT(*), SUM(b) FROM '{f}' WHERE f > 50 AND b < 100", False),
    ("SELECT k, MAX(f), MIN(f), MAX(b) FROM '{f}' GROUP BY k", False),
    ("SELECT id, f FROM '{f}' ORDER BY f DESC, id LIMIT 10", True),
    ("SELECT id FROM '{f}' ORDER BY b, id LIMIT 10", True),
    ("SELECT COUNT(*), SUM(y) FROM '{f}' WHERE k = 'say \"hi\"'", False),
    ("SELECT id, s FROM '{f}' WHERE x > 990", False),
    ("SELECT id, s, k FROM '{f}' WHERE k = 'multi\nline' AND y > 45", False),
    ("SELECT id, k FROM '{f}' WHERE s LIKE '%\"q\"%' AND y = 7", False),
    ("SELECT DISTINCT k FROM '{f}'", False),
    # Whole rows, and a LIMIT over 100,000, which scans in parallel: both
    # crashed on a quoted field with two or more threads.
    ("SELECT DISTINCT * FROM '{f}'", False),
    ("SELECT DISTINCT * FROM '{f}' WHERE y > 0 ORDER BY id DESC", True),
    ("SELECT * FROM '{f}' LIMIT 120000", True),
    ("SELECT id, s, k FROM '{f}' WHERE y > -20 LIMIT 100001", True),
    ("SELECT s, COUNT(*), SUM(y) FROM '{f}' WHERE s LIKE 'mid%' GROUP BY s", False),
    ("SELECT COUNT(*) FROM '{f}' WHERE s = 'midalpha\"\"beta'", False),
    ("SELECT id, s FROM '{f}' WHERE s LIKE 'mid%' ORDER BY s, id LIMIT 40", True),
    ("SELECT id, x FROM '{f}' ORDER BY x DESC, id LIMIT 50", True),
    ("SELECT * FROM '{f}' ORDER BY x, id LIMIT 30", True),
    ("SELECT * FROM '{f}' ORDER BY x DESC, id", True),
    ("SELECT id, s FROM '{f}' ORDER BY id DESC", True),
    ("SELECT * FROM '{f}' WHERE y = -50", False),
    ("SELECT s FROM '{f}' WHERE id % 1000 = 7", False),
    # z and m are text to DuckDB (z has leading zeros, m has n/a), though
    # most of their values parse as numbers: they sort as strings.
    ("SELECT z FROM '{f}' ORDER BY z LIMIT 20", True),
    ("SELECT m FROM '{f}' ORDER BY m DESC LIMIT 20", True),
    ("SELECT id, z FROM '{f}' ORDER BY z, id LIMIT 30", True),
    ("SELECT m FROM '{f}' ORDER BY m", True),
    ("SELECT id, m FROM '{f}' ORDER BY m DESC, id", True),
    ("SELECT m, COUNT(*) FROM '{f}' GROUP BY m ORDER BY m", True),
    ("SELECT MIN(z), MAX(z), MIN(m), MAX(m) FROM '{f}'", False),
    ("SELECT id, y FROM '{f}'", False),
    # NULLs (empty values) sort last by default, ASC and DESC, unless the
    # key says NULLS FIRST.
    ("SELECT n FROM '{f}' ORDER BY n", True),
    ("SELECT id, n FROM '{f}' ORDER BY n DESC, id", True),
    ("SELECT n FROM '{f}' ORDER BY n NULLS FIRST LIMIT 30", True),
    ("SELECT n FROM '{f}' ORDER BY n DESC NULLS FIRST", True),
    ("SELECT k, COUNT(*) FROM '{f}' GROUP BY k ORDER BY k DESC NULLS FIRST", True),
    ("SELECT id, s FROM '{f}' ORDER BY s DESC NULLS FIRST, id LIMIT 40", True),
    # Text top-N: s values share long prefixes.
    ("SELECT s FROM '{f}' ORDER BY s LIMIT 25", True),
    # JOIN with ORDER BY / DISTINCT ({r} is RIGHT_ROWS, keyed by k; no empty
    # key, so a row with an empty k only survives the LEFT JOIN).
    ("SELECT a.id, b.label FROM '{f}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.label, a.id DESC LIMIT 50", True),
    ("SELECT a.id, b.score FROM '{f}' a LEFT JOIN '{r}' b ON a.k = b.k ORDER BY b.score NULLS FIRST, a.id LIMIT 60", True),
    ("SELECT a.id, a.n FROM '{f}' a JOIN '{r}' b ON a.k = b.k ORDER BY a.n DESC, a.id", True),
    ("SELECT a.id FROM '{f}' a JOIN '{r}' b ON a.k = b.k ORDER BY b.score, a.id LIMIT 20 OFFSET 10", True),
    ("SELECT DISTINCT b.label, a.y FROM '{f}' a JOIN '{r}' b ON a.k = b.k", False),
    # Text literals in function calls: a doubled quote is one quote, and a
    # comma or keyword inside quotes is text.
    ("SELECT id, REPLACE(s, '''', '_'), REPLACE(s, ' ', ''',''') FROM '{f}'", False),
    ("SELECT id, SPLIT_PART(s, '''', 2), SPLIT_PART(s, ', ', 1) FROM '{f}'", False),
    ("SELECT id, CONCAT('''', k, ''', '), COALESCE(k, 'n''a, b') FROM '{f}'", False),
    ("SELECT id, CASE WHEN s = 'it''s' THEN 'a ELSE b' ELSE 'n''o THEN' END FROM '{f}'", False),
    ("SELECT id, CONCAT(s, '''s') AS t FROM '{f}' ORDER BY t, id LIMIT 40", True),
    ("SELECT SUM(CASE WHEN s = 'it''s' THEN 1 ELSE 0 END), COUNT(*) FROM '{f}'", False),
    ("SELECT COUNT(*) FROM '{f}' WHERE s = 'it''s' OR s LIKE '%it''s 10%'", False),
    ("SELECT DISTINCT a.k FROM '{f}' a LEFT JOIN '{r}' b ON a.k = b.k ORDER BY a.k", True),
]

# The right side of the JOIN queries: one row per non-empty key of KEYS,
# some labels and scores empty (NULL).
RIGHT_ROWS = [
    ("red", "warm", "3"),
    ("green", "", "1"),
    ("blue", "cool", ""),
    ("cyan, dark", "cool", "7"),
    ('say "hi"', "", ""),
    ("multi\nline", "odd", "-2"),
    ("plain", "warm", "10"),
]

# A file with one column, where DuckDB reads a blank line as a row whose
# value is NULL (with two or more columns it skips the line). Same three
# sizes, so each path meets blank lines either way.
FILES1 = [
    ("seq1", 60_000, 0, 5 * 1024 * 1024),
    ("mmap1", 900_000, 5 * 1024 * 1024, 10 * 1024 * 1024),
    ("par1", 1_800_000, 10 * 1024 * 1024, 1 << 40),
]

QUERIES1 = [
    ("SELECT COUNT(*) FROM '{f}'", False),
    ("SELECT COUNT(v) FROM '{f}'", False),
    ("SELECT v, COUNT(*) FROM '{f}' GROUP BY v", False),
    ("SELECT DISTINCT v FROM '{f}'", False),
    ("SELECT DISTINCT * FROM '{f}'", False),
    ("SELECT * FROM '{f}' LIMIT 200000", True),
    ("SELECT * FROM '{f}'", False),
    ("SELECT COUNT(*) FROM '{f}' WHERE v LIKE 'a%'", False),
    ("SELECT v FROM '{f}' ORDER BY v DESC LIMIT 20", True),
    ("SELECT v FROM '{f}' ORDER BY v", True),
]

THREADS = [["--threads", "1"], ["--threads", "3"], []]


def text_value(r):
    w = " ".join(r.choice(WORDS) for _ in range(r.randint(1, 4)))
    kind = r.random()
    if kind < 0.10:
        w += ", " + r.choice(WORDS)  # delimiter inside
    elif kind < 0.20:
        w = r.choice(WORDS) + ' "q" ' + w  # escaped quotes
    elif kind < 0.27:
        w += "\n" + r.choice(WORDS)  # newline inside
    elif kind < 0.30:
        w = '"' + w + '"'  # starts and ends with a quote
    elif kind < 0.32:
        w = "x" * r.randint(1, 40) + '""'  # "" pairs at every offset of a 16-byte block
    return w


def literal_quote_value(r):
    """An unquoted value with a quote inside it, which is literal: ab""c
    stays ab""c, as DuckDB reads it. Never starts with a quote, never holds
    a delimiter or line break, so it is written bare."""
    return "mid" + r.choice(WORDS) + r.choice(['""', '"', 'x""y']) + r.choice(WORDS)


def field(s, r):
    """Quote when needed, and sometimes when not."""
    if any(c in s for c in ',"\n\r') or (s and r.random() < 0.15):
        return '"' + s.replace('"', '""') + '"'
    return s


def write_file(path, rows, r):
    with open(path, "w", newline="") as f:
        f.write("id,s,k,x,y,z,m,n,b,f\n")
        for i in range(1, rows + 1):
            # Blank lines, which a file with several columns skips: one
            # right after the header, runs of them, and some at the end.
            if i == 1 or r.random() < 0.01:
                f.write("\n" * r.choice([1, 1, 1, 2, 3]))
            fid = field(str(i), r) if r.random() < 0.02 else str(i)
            pick = r.random()
            if pick < 0.02:
                s_out = ""
            elif pick < 0.05:
                s_out = literal_quote_value(r)
            else:
                s_out = field(text_value(r), r)
            z = f"{r.randint(0, 99999):05d}" if i == 1 or r.random() < 0.3 else str(r.randint(0, 99999))
            m = "n/a" if i == 1 or r.random() < 0.02 else str(r.randint(0, 200))
            # A number column with empty values, bare and quoted: NULL to DuckDB.
            pick = r.random()
            n = "" if i == 2 or pick < 0.04 else '""' if pick < 0.05 else str(r.randint(-500, 500))
            # Integers written in binary and hex now and then, and decimals
            # with NaN in three spellings.
            bv = r.randint(0, 300)
            pick = r.random()
            b = bin(bv) if pick < 0.05 else hex(bv) if pick < 0.08 else str(bv)
            pick = r.random()
            fv = r.choice(["nan", "NaN", "-nan"]) if i == 3 or pick < 0.02 else f"{r.uniform(-100, 100):.2f}"
            row = [fid, s_out, field(r.choice(KEYS), r), f"{r.uniform(-1000, 1000):.3f}", str(r.randint(-50, 50)), z, m, n, b, fv]
            f.write(",".join(row) + "\n")
        f.write("\n\n")


def write_file1(path, rows, r):
    with open(path, "w", newline="") as f:
        f.write("v\n")
        for i in range(1, rows + 1):
            pick = r.random()
            if i == 1 or pick < 0.02:
                f.write("\n")  # a row whose value is NULL
            elif pick < 0.03:
                f.write("\"\"\n")  # quoted empty
            else:
                f.write(field(r.choice(WORDS) + "-" + str(i % 97), r) + "\n")
        f.write("\n")


def norm(v):
    # DuckDB's CLI prints NULL; csvql writes an empty field. The generator
    # never writes the text NULL, so the two can be folded together.
    if v == "NULL":
        return ""
    # DuckDB prints a binary or hex integer in decimal; csvql passes it through.
    if v[:2] in ("0b", "0x"):
        return str(int(v, 0))
    # NaN in any spelling: csvql passes it through, DuckDB prints nan or -nan.
    if v.lower() in ("nan", "-nan"):
        return "nan"
    try:
        fv = float(v)
    except ValueError:
        return v
    # -0 and 0 are one number. DuckDB keeps the sign (SELECT x prints
    # -0.0) except where it sorts on the column: ORDER BY x writes it back
    # as 0.0. csvql writes the file's own text, -0.000.
    if fv == 0 and v.startswith("-"):
        v, fv = v[1:], 0.0
    return f"{fv:.6g}" if ("." in v or "e" in v.lower()) else v


def rows_of(out):
    # csvql writes a one-column row whose value is empty as a blank line,
    # which the csv module reads as no fields; DuckDB writes NULL.
    return [tuple(norm(v) for v in row) or ("",) for row in csv.reader(io.StringIO(out))]


def run(cmd, stdin=None):
    p = subprocess.run(cmd, capture_output=True, text=True, stdin=stdin)
    return p.returncode, p.stdout, p.stderr


def main():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--csvql", default=os.environ.get("CSVQL_BIN", os.path.join(root, "zig-out", "bin", "csvql")))
    ap.add_argument("--duckdb", default=os.environ.get("DUCKDB", "duckdb"))
    ap.add_argument("--keep", help="write the files here and keep them, to reproduce a failure")
    args = ap.parse_args()

    work = args.keep or tempfile.mkdtemp(prefix="verify_messy_")
    os.makedirs(work, exist_ok=True)
    r = random.Random(args.seed)
    total = fails = 0
    try:
        rpath = os.path.join(work, "right.csv")
        with open(rpath, "w", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["k", "label", "score"])
            w.writerows(RIGHT_ROWS)
        jobs = [(n, rows, lo, hi, write_file, QUERIES) for n, rows, lo, hi in FILES]
        jobs += [(n, rows, lo, hi, write_file1, QUERIES1) for n, rows, lo, hi in FILES1]
        for name, rows, lo, hi, writer, queries in jobs:
            path = os.path.join(work, f"{name}.csv")
            writer(path, rows, r)
            size = os.path.getsize(path)
            if not lo <= size < hi:
                print(f"FAIL {name}.csv is {size} bytes, outside [{lo}, {hi}): it would not take the {name} path")
                return 1
            for sql_t, ordered in queries:
                sql = sql_t.format(f=path, r=rpath)
                # Every ordered query also reads the file from stdin, once.
                variants = THREADS + ([["stdin"]] if ordered and "{r}" not in sql_t else [])
                rc2, o2, e2 = run([args.duckdb, "-csv", "-c", sql])  # the same for every variant
                for threads in variants:
                    total += 1
                    label = f"{name}.csv {' '.join(threads) or 'default threads'}: {sql_t}"
                    if threads == ["stdin"]:
                        with open(path) as fin:
                            rc1, o1, e1 = run([args.csvql, sql_t.format(f="-", r=rpath)], stdin=fin)
                    else:
                        rc1, o1, e1 = run([args.csvql] + threads + [sql])
                    if rc1 or rc2:
                        fails += 1
                        print(f"FAIL {label}\n  csvql exit {rc1}: {e1.strip()[:300]}\n  duckdb exit {rc2}: {e2.strip()[:300]}")
                        continue
                    # Data rows only: the two engines name expression columns differently.
                    a, b = rows_of(o1)[1:], rows_of(o2)[1:]
                    if not ordered:
                        a, b = sorted(a), sorted(b)
                    if a != b:
                        fails += 1
                        print(f"FAIL {label}  ({len(a)} rows from csvql, {len(b)} from DuckDB)")
                        for x, y in zip(a, b):
                            if x != y:
                                print(f"  csvql  {x!r}\n  duckdb {y!r}")
                                break
    finally:
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)
    print(f"SUMMARY {total - fails}/{total} passed (seed {args.seed})")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
