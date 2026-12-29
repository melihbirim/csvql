# Engine comparison

csvql against DuckDB, Polars, pandas, PyArrow, DataFusion and ClickHouse, on the same CSV and on a Parquet copy of it. Every engine writes its full result to a CSV file, so no engine gets away with printing 40 rows.

## What is measured

One process per number. Engines take turns inside a round, the first round is thrown away, and the median of the rest is reported. Time is taken around the query only. Peak RSS is the high water mark of the process, read with `getrusage`. csvql, DataFusion and ClickHouse run as command line children, the others as Python packages.

`sink_bench.py` also records how many lines each engine wrote. A result that was cut short shows up there.

## Setup

```bash
python3 -m venv .venv
.venv/bin/pip install duckdb==2.0.1 polars==2.2.0 pandas==3.1.2 pyarrow==27.0.0
zig build -Doptimize=ReleaseFast
```

`datafusion-cli` and `clickhouse` must be on the PATH. The results here used datafusion-cli 52.1.0 and ClickHouse local 26.1.3.

## Run

Synthetic file, 28 M rows, about 1 GB:

```bash
./bench/gen_fixture.sh /tmp/big.csv 28000000
.venv/bin/python -c "import duckdb; duckdb.sql(\"COPY (SELECT * FROM read_csv('/tmp/big.csv')) TO '/tmp/big.parquet' (FORMAT PARQUET)\")"
CSVQL_BIN=zig-out/bin/csvql SHAPES="filter all sort gbid limit:100000 topn:1000" TAG=run .venv/bin/python bench/engines/sink_bench.py /tmp/big.csv /tmp/big.parquet /tmp 4
```

NYC taxi sample, 1 M rows, 51 columns. `bench/bench_taxi.sh --sample` fetches it to `bench/.taxi-data/sample.csv`. Convert it the same way, then add `DATASET=taxi` to the command.

Shapes: `filter`, `all`, `sort`, `gbid` (group by a key that is almost unique), `limit:N`, `topn:N`. `SKIP="csvql"` leaves an engine out of the CSV side. `CSVQL_ARGS="--spill-dir /tmp"` passes flags to csvql.

`query_bench.py` times queries with a small answer (count, sum, group by) and the cost of converting to Parquet. `verify.py` checks every engine's answer to those against plain Python. Both work on the synthetic file only.

## Type inference on the taxi file

The column `improvement_surcharge` is 0 for the first rows and 0.3 later. With their defaults Polars, DataFusion and ClickHouse take it for an integer and fail on `SELECT *`. The taxi run gives those three a window of 100,000 rows to choose types from, and that cost is in their numbers. PyArrow's streaming reader fails the same way on `limit:100000` and is reported as an error. csvql, DuckDB and pandas read the file with their defaults.

## Results

`results/` holds the raw numbers from an Apple M2 Pro with 16 GB, warm cache. `fixture_1gb_*.json` is the synthetic file, `taxi_1m_*.json` the taxi sample. csvql was built from the branch of #399. Seconds are `s`, peak RSS in bytes is `rss`.

One machine, one size per data set, and some cells of the 1 GB run are a single measurement. Read them as a first look, not as a final table.
