#!/usr/bin/env python3
"""One measurement, one process. Prints: <seconds> <peak_rss_bytes>

    worker.py query   <engine> <format csv|parquet> <shape> <path>
    worker.py sink    <engine> <format csv|parquet> <shape> <path> <out.csv>
    worker.py convert <engine> <csv> <out.parquet>
    worker.py import  <engine>            # baseline: interpreter + import only

Engines: csvql, duckdb, polars, pandas, pyarrow (Python packages, except
csvql), datafusion (datafusion-cli) and clickhouse (clickhouse local).
Needs CSVQL_BIN, the csvql binary to measure. CSVQL_ARGS adds flags to it in
sink mode, DATASET picks the columns the sink shapes use (see DATASETS).

Method follows bench/bench_vs_polars.sh: fresh process per
number, time taken around the query only (import excluded), peak RSS is the
process high-water mark (import included; see the `import` baseline).
csvql is the CLI binary run as a child, so its time includes process start and
its RSS is the child's own.
"""
import os, resource, subprocess, sys, time

CSVQL_BIN = os.environ["CSVQL_BIN"]
SHAPES = ("count", "sum", "groupby", "where", "topn", "limit")


def sql(shape, src):
    return {
        "count":   f"SELECT COUNT(*) FROM {src}",
        "sum":     f"SELECT SUM(salary) FROM {src}",
        "groupby": f"SELECT department, COUNT(*), AVG(salary) FROM {src} GROUP BY department",
        "where":   f"SELECT COUNT(*) FROM {src} WHERE city = 'Boston'",
        "topn":    f"SELECT name, salary FROM {src} ORDER BY salary DESC LIMIT 10",
        "limit":   f"SELECT name, salary FROM {src} LIMIT 10",
    }[shape]


# columns each shape needs: pandas and pyarrow are given only these, on both formats
COLS = {"count": ["id"], "sum": ["salary"], "groupby": ["department", "salary"],
        "where": ["city"], "topn": ["name", "salary"], "limit": ["name", "salary"]}


CLI_ENGINES = ("csvql", "datafusion", "clickhouse", "sqlite")


def make_query(engine, fmt, shape, path):
    if engine in CLI_ENGINES:
        if engine == "csvql":
            cmd = [CSVQL_BIN, sql(shape, f"'{path}'")]
        elif engine == "datafusion":
            cmd = ["datafusion-cli", "-q", "-c", sql(shape, f"'{path}'")]
        elif engine == "clickhouse":
            f = "CSVWithNames" if fmt == "csv" else "Parquet"
            cmd = ["clickhouse", "local", "-q", sql(shape, f"file('{path}', {f})")]
        else:  # sqlite has no CSV scan: importing the file is part of answering
            cmd = ["sqlite3", ":memory:", "-cmd", f".import --csv {path} t", sql(shape, "t")]
        if os.environ.get("VERIFY") == "1":
            return lambda: subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
        return lambda: subprocess.run(cmd, stdout=subprocess.DEVNULL, check=True)

    if engine == "duckdb":
        import duckdb
        src = f"read_csv('{path}')" if fmt == "csv" else f"read_parquet('{path}')"
        q = sql(shape, src)
        return lambda: duckdb.sql(q).fetchall()

    if engine == "polars":
        import polars as pl
        scan = (lambda: pl.scan_csv(path)) if fmt == "csv" else (lambda: pl.scan_parquet(path))
        return {
            "count":   lambda: scan().select(pl.len()).collect(),
            "sum":     lambda: scan().select(pl.col("salary").sum()).collect(),
            "groupby": lambda: scan().group_by("department").agg(pl.len(), pl.col("salary").mean()).collect(),
            "where":   lambda: scan().filter(pl.col("city") == "Boston").select(pl.len()).collect(),
            "topn":    lambda: scan().sort("salary", descending=True).head(10).select("name", "salary").collect(),
            "limit":   lambda: scan().select("name", "salary").head(10).collect(),
        }[shape]

    if engine == "pandas":
        import pandas as pd
        cols = COLS[shape]
        if fmt == "csv":
            load = lambda **kw: pd.read_csv(path, usecols=cols, **kw)
        else:
            load = lambda **kw: pd.read_parquet(path, columns=cols)
        return {
            "count":   lambda: len(load()),
            "sum":     lambda: load()["salary"].sum(),
            "groupby": lambda: load().groupby("department")["salary"].agg(["count", "mean"]),
            "where":   lambda: int((load()["city"] == "Boston").sum()),
            "topn":    lambda: load().nlargest(10, "salary"),
            "limit":   (lambda: load(nrows=10)) if fmt == "csv" else (lambda: load().head(10)),
        }[shape]

    if engine == "pyarrow":
        import pyarrow as pa, pyarrow.compute as pc, pyarrow.csv as pacsv, pyarrow.parquet as pq
        cols = COLS[shape]
        if fmt == "csv":
            load = lambda: pacsv.read_csv(path, convert_options=pacsv.ConvertOptions(include_columns=cols))
        else:
            load = lambda: pq.ParquetFile(path).read(columns=cols)  # not read_table: dataset layer costs ~300 ms on first call

        def limit():
            if fmt == "csv":
                rd = pacsv.open_csv(path, convert_options=pacsv.ConvertOptions(include_columns=cols))
                return rd.read_next_batch().slice(0, 10)
            return next(pq.ParquetFile(path).iter_batches(batch_size=10, columns=cols))

        def topn():
            t = load()
            return t.take(pc.select_k_unstable(t, 10, [("salary", "descending")]))

        return {
            # Parquet keeps the row count in its footer; using it is the fair Parquet answer
            "count":   (lambda: load().num_rows) if fmt == "csv" else (lambda: pq.read_metadata(path).num_rows),
            "sum":     lambda: pc.sum(load()["salary"]).as_py(),
            "groupby": lambda: load().group_by("department").aggregate([("salary", "count"), ("salary", "mean")]),
            "where":   lambda: pc.sum(pc.equal(load()["city"], "Boston")).as_py(),
            "topn":    topn,
            "limit":   limit,
        }[shape]
    raise SystemExit(f"unknown engine {engine}")


def make_convert(engine, csv, out):
    if engine in ("duckdb-snappy", "duckdb-zstd"):
        import duckdb
        codec = "" if engine == "duckdb-snappy" else ", COMPRESSION ZSTD"
        q = f"COPY (SELECT * FROM read_csv('{csv}')) TO '{out}' (FORMAT PARQUET{codec})"
        return lambda: duckdb.sql(q)
    if engine == "polars":
        import polars as pl
        return lambda: pl.scan_csv(csv).sink_parquet(out)
    if engine == "pyarrow":
        import pyarrow.csv as pacsv, pyarrow.parquet as pq
        return lambda: pq.write_table(pacsv.read_csv(csv), out)
    if engine == "pandas":
        import pandas as pd
        return lambda: pd.read_csv(csv).to_parquet(out)
    raise SystemExit(f"unknown converter {engine}")


# What the sink shapes read, per dataset: the column and value of the filter,
# the sort key with the column written beside it, and a key that is almost
# unique for the group by. `fixture` is bench/gen_fixture.sh, `taxi` is the
# NYC taxi CSV of bench/bench_taxi.sh.
#
# `infer` is how many rows a typed engine reads to choose column types. The
# taxi file needs it: improvement_surcharge is 0 for its first rows and 0.3
# later, and with their defaults Polars (100 rows), DataFusion (1000) and
# ClickHouse (25000) take it for an integer and then fail on SELECT *.
# DuckDB, pandas and PyArrow read the file with their defaults.
DATASETS = {
    "fixture": {"fcol": "city", "fval": "Boston", "key": "salary", "with": "name", "gkey": "id", "infer": None},
    "taxi": {"fcol": "passenger_count", "fval": 2, "key": "total_amount", "with": "trip_id", "gkey": "trip_id", "infer": 100_000},
}
D = DATASETS[os.environ.get("DATASET", "fixture")]
FCOL, FVAL, KEY, WITH, GKEY, INFER = D["fcol"], D["fval"], D["key"], D["with"], D["gkey"], D["infer"]


def sink_sql(shape, src):
    kind, _, n = shape.partition(":")
    lit = f"'{FVAL}'" if isinstance(FVAL, str) else FVAL
    return {
        "filter": f"SELECT * FROM {src} WHERE {FCOL} = {lit}",
        "all":    f"SELECT * FROM {src}",
        "sort":   f"SELECT {WITH}, {KEY} FROM {src} ORDER BY {KEY} DESC",
        "gbid":   f"SELECT {GKEY}, COUNT(*) AS n FROM {src} GROUP BY {GKEY}",
        "limit":  f"SELECT * FROM {src} LIMIT {n}",
        "topn":   f"SELECT {WITH}, {KEY} FROM {src} ORDER BY {KEY} DESC LIMIT {n}",
    }[kind]


def make_sink(engine, fmt, shape, path, out):
    """Same idea as make_query, but the full result is written to `out` as CSV with a
    header, through each engine's own writer. Nothing is printed or thrown away."""
    kind, _, n = shape.partition(":")
    n = int(n) if n else 0
    if engine == "csvql":
        cmd = [CSVQL_BIN, *os.environ.get("CSVQL_ARGS", "").split(), sink_sql(shape, f"'{path}'"), "-o", out]
        return lambda: subprocess.run(cmd, stdout=subprocess.DEVNULL, check=True)
    if engine == "datafusion":
        cmd = ["datafusion-cli", "-q"]
        src = f"'{path}'"
        if INFER and fmt == "csv":
            cmd += ["-c", f"CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '{path}' "
                          f"OPTIONS ('format.has_header' 'true', 'format.schema_infer_max_rec' '{INFER}')"]
            src = "t"
        cmd += ["-c", f"COPY ({sink_sql(shape, src)}) TO '{out}' STORED AS CSV"]
        return lambda: subprocess.run(cmd, stdout=subprocess.DEVNULL, check=True)
    if engine == "clickhouse":
        f = "CSVWithNames" if fmt == "csv" else "Parquet"
        cmd = ["clickhouse", "local"]
        if INFER and fmt == "csv":
            cmd += [f"--input_format_max_rows_to_read_for_schema_inference={INFER}",
                    "--input_format_max_bytes_to_read_for_schema_inference=1000000000"]
        cmd += ["-q", sink_sql(shape, f"file('{path}', {f})") + " FORMAT CSVWithNames"]

        def run():
            with open(out, "w") as fh:
                subprocess.run(cmd, stdout=fh, check=True)
        return run
    if engine == "duckdb":
        import duckdb
        src = f"read_csv('{path}')" if fmt == "csv" else f"read_parquet('{path}')"
        q = f"COPY ({sink_sql(shape, src)}) TO '{out}' (FORMAT CSV, HEADER)"
        return lambda: duckdb.sql(q)
    if engine == "polars":
        import polars as pl
        kw = {"infer_schema_length": INFER} if INFER else {}
        scan = (lambda: pl.scan_csv(path, **kw)) if fmt == "csv" else (lambda: pl.scan_parquet(path))
        lf = {
            "filter": lambda: scan().filter(pl.col(FCOL) == FVAL),
            "all":    lambda: scan(),
            "sort":   lambda: scan().sort(KEY, descending=True).select(WITH, KEY),
            "gbid":   lambda: scan().group_by(GKEY).agg(pl.len().alias("n")),
            "limit":  lambda: scan().head(n),
            "topn":   lambda: scan().sort(KEY, descending=True).head(n).select(WITH, KEY),
        }[kind]
        return lambda: lf().sink_csv(out)
    if engine == "pandas":
        import pandas as pd
        if fmt == "csv":
            load = lambda cols=None, **kw: pd.read_csv(path, usecols=cols, **kw)
        else:
            load = lambda cols=None, **kw: pd.read_parquet(path, columns=cols)
        df = {
            "filter": lambda: load()[lambda d: d[FCOL] == FVAL],
            "all":    lambda: load(),
            "sort":   lambda: load([WITH, KEY]).sort_values(KEY, ascending=False),
            "gbid":   lambda: load([GKEY]).groupby(GKEY).size().rename("n").reset_index(),
            # pandas has no row limit for Parquet: it reads the file, then takes the head
            "limit":  (lambda: load(nrows=n)) if fmt == "csv" else (lambda: load().head(n)),
            "topn":   lambda: load([WITH, KEY]).nlargest(n, KEY),
        }[kind]
        return lambda: df().to_csv(out, index=False)
    if engine == "pyarrow":
        import pyarrow as pa, pyarrow.compute as pc, pyarrow.csv as pacsv, pyarrow.parquet as pq

        def load(cols=None):
            if fmt == "csv":
                return pacsv.read_csv(path, convert_options=pacsv.ConvertOptions(include_columns=cols or []))
            return pq.ParquetFile(path).read(columns=cols)  # not read_table: dataset layer costs ~300 ms on first call

        def head():
            it = pacsv.open_csv(path) if fmt == "csv" else pq.ParquetFile(path).iter_batches(batch_size=min(max(n, 1), 65536))
            got, rows = [], 0
            for b in it:
                got.append(b); rows += b.num_rows
                if rows >= n:
                    break
            return pa.Table.from_batches(got).slice(0, n)

        def topn():
            t = load([WITH, KEY])
            return t.take(pc.select_k_unstable(t, n, [(KEY, "descending")]))

        def filt():
            t = load()
            return t.filter(pc.equal(t[FCOL], FVAL))

        tbl = {
            "filter": filt,
            "all":    lambda: load(),
            "sort":   lambda: load([WITH, KEY]).sort_by([(KEY, "descending")]),
            "gbid":   lambda: load([GKEY]).group_by(GKEY).aggregate([([], "count_all")]),
            "limit":  head,
            "topn":   topn,
        }[kind]
        return lambda: pacsv.write_csv(tbl(), out)
    raise SystemExit(f"unknown engine {engine}")


if __name__ == "__main__":
    mode, engine = sys.argv[1], sys.argv[2]
    if mode == "query":
        run = make_query(engine, sys.argv[3], sys.argv[4], sys.argv[5])
    elif mode == "sink":
        run = make_sink(engine, sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6])
    elif mode == "convert":
        run = make_convert(engine, sys.argv[3], sys.argv[4])
    else:  # import baseline
        if engine not in CLI_ENGINES:
            __import__({"pyarrow": "pyarrow.parquet"}.get(engine, engine))
        run = lambda: None

    s = time.perf_counter()
    run()
    dt = time.perf_counter() - s
    who = resource.RUSAGE_CHILDREN if (engine in CLI_ENGINES and mode in ("query", "sink")) else resource.RUSAGE_SELF
    rss = resource.getrusage(who).ru_maxrss
    if sys.platform != "darwin":
        rss *= 1024  # Linux reports KiB, macOS bytes
    if mode == "sink":  # after the clock stops: how much actually landed in the file
        with open(sys.argv[6], "rb") as fh:
            nl = sum(chunk.count(b"\n") for chunk in iter(lambda: fh.read(1 << 20), b""))
        print(f"{dt:.6f} {rss} {nl} {os.path.getsize(sys.argv[6])}")
    else:
        print(f"{dt:.6f} {rss}")
