---
layout: post
title: "One \"n/a\" at Row 40,000: What a CSV Number Column Does in csvql, DuckDB, Polars and DataFusion"
description: "One n/a deep in a CSV number column makes some tools stop and others sort 999 above 1000. What four engines do with the same file, and how to fix each one."
date: 2026-12-29
---

You sort a CSV by amount, largest first, and the top number is 999. You know there is a 1000 in there. Or the query worked on last month's export and today it stops with `Could not convert string "n/a" to 'BIGINT'`.

Both can have the same cause: a column of numbers with one value that is not a number, far enough down that nobody saw it. CSV has no types, so every tool has to guess them. I ran the same file through csvql, DuckDB, Polars and DataFusion to see what each guess costs. csvql is mine, and it is the one that says the least.

## The file

50,000 rows, two columns. `amount` runs from 1 to 1000, except at row 40,000, where it is `n/a`:

```bash
awk 'BEGIN{print "id,amount"; for(i=1;i<=50000;i++) print i "," (i==40000 ? "n/a" : (i*37)%1000+1)}' > orders.csv
```

Four queries: the top 3 by amount, the sum, the minimum and maximum, and a count of amounts over 990. The correct answers, ignoring the `n/a`, are 1000 for the top amount, 25024999, 1 and 1000, and 500.

Versions: csvql 3.4.0, DuckDB 2.0.1, Polars 2.2.0 and DataFusion 56.0.0, the last three from PyPI, on Linux x86_64. Everything about them below is what they did in this run.

## csvql: an answer every time, and no warning

```bash
$ csvql "SELECT id, amount FROM 'orders.csv' ORDER BY amount DESC LIMIT 3"
id,amount
40000,n/a
54,999
1054,999
```

That is a text sort. `n/a` comes first because letters sort after digits, then 999, because as text "999" is greater than "1000". csvql starts out treating the column as numbers, meets `n/a`, and runs the query again with the column as text. It exits 0 and prints nothing about it.

`MAX` has the same problem, and `SUM` goes the other way:

```bash
$ csvql "SELECT SUM(amount), AVG(amount), COUNT(amount), MIN(amount), MAX(amount) FROM 'orders.csv'"
SUM(amount),AVG(amount),COUNT(amount),MIN(amount),MAX(amount)
25024999,500.509990199804,50000,1,n/a
```

`SUM` and `AVG` skip the `n/a`, also without a warning. `COUNT(amount)` includes it, because the field is not empty. So `SUM / COUNT` is not `AVG` here: the average is over 49,999 values and the count says 50,000. `WHERE amount > 990` skips the row too, and returns 500.

If skipping is what you wanted, the sum is right. If `n/a` stood for an order somebody forgot to fill in, nothing told you.

## DuckDB, Polars and DataFusion: an error by default

With default settings, all three refused all four queries. DuckDB:

```text
Conversion Error: CSV Error on Line: 40001
Original Line: 40000,n/a
Error when converting column "amount". Could not convert string "n/a" to 'BIGINT'
```

Polars:

```text
could not parse `n/a` as dtype `i64` at column 'amount' (column number 2)
```

DataFusion:

```text
Error while parsing value 'n/a' as type 'Int64' for column 1 at line 40000. Row data: '[40000,n/a]'
```

Each one read the start of the file, decided `amount` was an integer, and stopped at the value that broke the decision. DuckDB and Polars also print a list of settings to try. For this file I think an error is the better default: it names the value, and DuckDB and DataFusion give you the row.

## The error depends on where the "n/a" is

The error is not a check for bad values. It appears only when the bad value is past the part of the file the tool samples. I moved the `n/a` up and down and ran the sort again:

| Tool, default settings | Last row where `n/a` makes the column text | From the next row on |
|---|---|---|
| DuckDB 2.0.1 | 20,479 | error |
| Polars 2.2.0 | 100 | error |
| DataFusion 56.0.0 | 1,000 | error |
| csvql 3.4.0 | any row | no error, text |

With `n/a` at row 10, all four return the same thing: `n/a`, 999, 999. No error, no warning, from any of them. A file that sorts wrongly today can fail tomorrow only because the bad row moved.

## DuckDB with sample_size=-1

DuckDB's error message suggests `sample_size=-1`, which makes it look at the whole file before choosing types. That removes the conversion error, and the column becomes text:

```python
import duckdb
duckdb.sql("SELECT id, amount FROM read_csv('orders.csv', sample_size=-1) ORDER BY amount DESC LIMIT 3").fetchall()
# [(40000, 'n/a'), (1054, '999'), (2054, '999')]
```

The sort and the `MIN`/`MAX` now give the same text answers as csvql, silently. The other two queries still fail, which is where DuckDB is stricter:

| Query | csvql | DuckDB, default | DuckDB, `sample_size=-1` |
|---|---|---|---|
| `ORDER BY amount DESC` | text order | error | text order |
| `MIN`, `MAX` | `1`, `n/a` | error | `1`, `n/a` |
| `SUM` | 25024999, skips `n/a` | error | error: no `sum(VARCHAR)` |
| `WHERE amount > 990` | 500, skips `n/a` | error | error: cannot compare |

So `sample_size=-1` gets the file read. It does not make the column numeric.

## The fix: say that "n/a" means missing

**DuckDB**

```python
duckdb.sql("SELECT SUM(amount), MAX(amount) FROM read_csv('orders.csv', nullstr='n/a')").fetchall()
# [(25024999, 1000)]
```

`ignore_errors=true` also makes the queries run, but it drops the whole row, not just the value: `COUNT(*), COUNT(amount)` gave 49,999 for both. With `nullstr` it is 50,000 and 49,999.

**Polars**

```python
import polars as pl
pl.scan_csv("orders.csv", null_values="n/a").sql("SELECT SUM(amount) AS total, MAX(amount) AS top FROM self").collect().rows()
# [(25024999, 1000)]
```

In a descending sort Polars and DataFusion put the missing value first, so add `NULLS LAST`.

**DataFusion**

```python
from datafusion import SessionContext
ctx = SessionContext()
ctx.sql("""CREATE EXTERNAL TABLE orders STORED AS CSV LOCATION 'orders.csv'
           OPTIONS ('format.has_header' 'true', 'format.null_regex' '^(n/a)?$')""")
ctx.sql("SELECT SUM(amount) AS total, MAX(amount) AS top FROM orders").to_pydict()
# {'total': [25024999], 'top': [1000]}
```

**csvql**

There is no flag for this. You do it in the query, with `NULLIF`:

```bash
$ csvql "SELECT id, NULLIF(amount, 'n/a') AS a FROM 'orders.csv' ORDER BY a DESC LIMIT 3"
id,a
27,1000
1027,1000
2027,1000
```

The alias is needed: `ORDER BY NULLIF(amount, 'n/a')` directly gives `OrderByColumnNotFound`. For `MIN` and `MAX`, filter the value out:

```bash
$ csvql "SELECT MIN(amount), MAX(amount) FROM 'orders.csv' WHERE amount != 'n/a'"
MIN(amount),MAX(amount)
1,1000
```

If you will query the file more than once, write a clean copy and use that:

```bash
csvql "SELECT id, NULLIF(amount, 'n/a') AS amount FROM 'orders.csv'" > fixed.csv
```

Every query above gives the numeric answer on `fixed.csv`, and `COUNT(amount)` is 49,999.

## Checking a file before you trust it

Since csvql will not warn you, ask it. `--schema` reads the types:

```bash
$ csvql --schema orders.csv
File: orders.csv
Rows: 50000  |  Columns: 2  |  Size: 472.2 KB
┌───┬────────┬─────────┬───────────┬───────┐
│ # │ Column │ Type    │ Non-Empty │ Empty │
├───┼────────┼─────────┼───────────┼───────┤
│ 1 │ id     │ INTEGER │ 50000     │ 0     │
├───┼────────┼─────────┼───────────┼───────┤
│ 2 │ amount │ TEXT    │ 50000     │ 0     │
└───┴────────┴─────────┴───────────┴───────┘
```

`TEXT` on a column you think of as numbers is the sign. To see the values, sort them. Words land at the top:

```bash
$ csvql "SELECT DISTINCT amount FROM 'orders.csv' ORDER BY amount DESC LIMIT 3"
amount
n/a
999
998
```

In a script, `--strict` turns the `WHERE` case into an error with exit code 3:

```bash
$ csvql "SELECT COUNT(*) FROM 'orders.csv' WHERE amount > 990" --strict
error: --strict: a non-numeric value was compared as a number (StrictModeNonNumericValue)
```

It covers only that case. With `--strict`, the `SUM` and the `ORDER BY` above still return what they returned without it.

## Related

- [How to run SQL on a CSV file from the command line](run-sql-on-a-csv-file.html)
- [One comment on a benchmark post turned into 18 filed bugs](what-one-comment-found.html), on testing csvql against DuckDB with awkward files
- [CORRECTNESS.md](https://github.com/melihbirim/csvql/blob/main/CORRECTNESS.md#column-types-past-duckdbs-sample), on how csvql picks a column's type and where it differs from DuckDB
