#!/usr/bin/env python3
"""Differential check against DuckDB on input that is not well-formed CSV.

DuckDB refuses it by default (strict_mode) where csvql used to answer with
rows or values missing: COUNT(*) was one short when a quote was left open,
`"5"x` read as 5, and a lone carriage return merged two rows. This plants one
defect, or one odd but valid shape, near the start, in the middle or at the end
of files sized for each execution path, and runs each through csvql by path,
from a pipe and from a redirected file, at 1 thread and the default.

csvql must refuse what DuckDB refuses, naming the line, and answer as DuckDB
does otherwise. It checks a file as it reads it, so a plain scan may have
written rows by then: those, and only those, that come before the defect. DuckDB is told the quote, delimiter and header: left to guess,
it may turn quoting off for a file with a bad quote near its start.

One difference is deliberate (CORRECTNESS.md) and listed as `lenient`: csvql
reads files that mix \\n and \\r\\n, where DuckDB stops. Nothing is lost there.

Usage: python3 bench/verify_malformed.py [--csvql PATH] [--duckdb PATH]
"""
import argparse, os, subprocess, sys, tempfile
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--csvql", default=os.path.join(ROOT, "zig-out/bin/csvql"))
ap.add_argument("--duckdb", default="duckdb")
args = ap.parse_args()

# name, the row that replaces row K (without its line end), the file's line end
SHAPES = [
    ("fine", "{k},q", "\n"), ("fine crlf", "{k},q", "\r\n"), ("fine cr", "{k},q", "\r"),
    ("open quote", '{k},"q', "\n"), ("text after quote", '{k},"b"b', "\n"),
    ("text after quote, first column", '"{k}"x,q', "\n"), ("tab after quote", '{k},"b"\t', "\n"),
    ("text after quote and space", '{k},"b" b', "\n"),
    ("space after quote", '{k},"b" ', "\n"), ("spaces before delimiter", '"{k}"   ,b', "\n"),
    ("lone cr", "{k},q\r{k},r", "\n"), ("lone cr in crlf", "{k},q\r{k},r", "\r\n"),
    ("cr before delimiter", "{k}\r,q", "\n"), ("cr cr lf", "{k},q\r\r", "\r\n"), ("lf cr", "{k},q\n\r1,2", "\n"),
    ("quote then lone cr", '{k},"q"\r{k},r', "\n"),
    ("lf in a cr file", "{k},q\n{k},r", "\r"), ("crlf in a cr file", "{k},q\r\n{k},r", "\r"),
    ("cr in quotes", '{k},"q\rz"', "\n"), ("lf in quotes", '{k},"q\nz"', "\n"), ("lf in quotes, cr file", '{k},"q\nz"', "\r"),
    ("literal quote", '{k},a"b', "\n"), ("literal quote pair", '{k},a""b', "\n"), ("escaped quotes", '{k},"a""b"""', "\n"),
    ("blank line", "{k},q\n", "\n"),
    ("space before quote", '{k}, "q, z"', "\n"), ("space before first quote", ' "{k}", "q""z" ', "\n"),
    ("space before quote, cr file", '{k}, "q\nz"', "\r"), ("lf after a space and a quote", '{k}, "q\nz"', "\n"),
    ("two spaces before quote", '{k},  "q"', "\n"), ("space, open quote", '{k}, "q', "\n"),
    ("space, text after quote", '{k}, "b"b', "\n"),
]
LENIENT = [("lf in crlf", "{k},q\n{k},r", "\r\n"), ("crlf in lf", "{k},q\r\n{k},r", "\n")]
# rows, to land under 1 MiB, between 1 and 10, and over 10
SIZES = [400, 90_000, 500_000]
QUERIES = [
    "SELECT COUNT(*) FROM {f}", "SELECT COUNT(a), MIN(b), MAX(b) FROM {f}",
    "SELECT a, b FROM {f} WHERE a LIKE '%{k}%'", "SELECT a, b FROM {f} ORDER BY b, a LIMIT 3",
    "SELECT b, COUNT(*) FROM {f} GROUP BY b ORDER BY b", "SELECT a FROM {f} WHERE b = 'plain'",
    "SELECT t.a FROM {f} t JOIN {small} s ON t.b = s.b",
]


def run(cmd, **kw):
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kw)
    return p.returncode, p.stdout, p.stderr.decode(errors="replace")


def write(path, rows, at, row, end):
    k = f"r{at}"  # text, so both engines sort the column the same way
    with open(path, "w", newline="") as f:
        f.write("a,b" + end)
        f.write("".join((row.format(k=k) if i == at else f'r{i},"x, y"' if i % 3 else f"r{i},plain") + end for i in range(1, rows + 1)))


def check(job):
    tmp, n, (name, row, end), rows, where, lenient = job
    at = {"start": 2, "middle": rows // 2, "end": rows}[where]
    path = os.path.join(tmp, f"f{n}.csv")
    write(path, rows, at, row, end)
    label = f"{name}, {rows} rows, {where}"
    bad, done = [], 0
    queries = [q.format(f="{f}", k=f"r{at}", small=f"'{os.path.join(tmp, 'small.csv')}'") for q in QUERIES]
    src = f"read_csv('{path}', header=true, delim=',', quote='\"', escape='\"', columns={{'a': 'VARCHAR', 'b': 'VARCHAR'}}, auto_detect=false)"
    if end == "\r" or "\r" in row:
        src = src.replace("auto_detect=false", "auto_detect=true")
        # (line breaks are found by its sniffer only)
    duck = []
    for q in queries:
        code, out, err = run([args.duckdb, "-csv", "-nullvalue", "", "-c", q.replace("{f}", src)])
        duck.append((code, out.replace(b"\r\n", b"\n") if end != "\r" and "\r" not in row else out, err))
    # DuckDB's shell may exit 0, without a message, when the error comes after
    # the first rows of a scan went out. Its aggregates tell whether it refuses
    # the file.
    if duck[1][0] != 0:
        duck = [(code or 1, out, err) for code, out, err in duck]
    # What a scan may write before it meets the defect. No row before `at` has
    # its number in it.
    before = {queries[2]: b"a,b\n", queries[5]: "".join(["a\n"] + [f"r{i}\n" for i in range(3, at, 3)]).encode()}
    before[queries[6]] = before[queries[5]]
    for q, (dcode, dout, derr) in zip(queries, duck):
        runs = []
        for threads in ("1", "0"):
            runs.append((f"threads {threads}", run([args.csvql, "--threads", threads, q.replace("{f}", f"'{path}'")])))
        with open(path, "rb") as f:
            runs.append(("redirected", run([args.csvql, q.replace("{f}", "'-'")], stdin=f)))
        with open(path, "rb") as f:
            cat = subprocess.Popen(["cat"], stdin=f, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            runs.append(("pipe", run([args.csvql, q.replace("{f}", "'-'")], stdin=cat.stdout)))
            cat.stdout.close()
            cat.wait()
        for how, (code, out, err) in runs:
            done += 1
            if lenient:
                ok = dcode != 0 and code == 0 and (not q.startswith("SELECT COUNT(*)") or out.split()[-1] == str(rows + 1).encode())
            elif dcode != 0:
                ok = code == 3 and "first at line" in err
                ok = ok and (out == b"" or (q in before and before[q].startswith(out) and out.endswith(b"\n")))
            else:
                ok = code == 0 and sorted(out.split(b"\n")[1:]) == sorted(dout.split(b"\n")[1:])
            if not ok:
                bad.append(f"FAIL {label}, {how}: {q}\n  duckdb {dcode} {dout[:120]!r} {derr[:160]!r}\n  csvql  {code} {out[:120]!r} {err[:160]!r}")
    os.unlink(path)
    return done, bad


with tempfile.TemporaryDirectory() as tmp:
    with open(os.path.join(tmp, "small.csv"), "w") as f:
        f.write("b\nplain\nother\n")
    jobs = []
    for shapes, lenient in ((SHAPES, False), (LENIENT, True)):
        for s in shapes:
            for rows in SIZES:
                for where in ("start", "middle", "end"):
                    jobs.append((tmp, len(jobs), s, rows, where, lenient))
    with ThreadPoolExecutor(os.cpu_count() or 2) as pool:
        results = list(pool.map(check, jobs))
fails = [b for _, bad in results for b in bad]
for b in fails[:20]:
    print(b)
total = sum(n for n, _ in results)
print(f"SUMMARY {total - len(fails)}/{total} passed")
sys.exit(1 if fails or not total else 0)
