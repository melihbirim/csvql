---
layout: post
title: "A Newline Inside a Quoted CSV Field Can Break a Parallel Scan. Here Is How csvql Checks."
description: "A line break inside quotes makes it impossible to split a CSV safely by looking for newlines. How csvql checks each split, and what a wrong guess costs."
date: 2027-01-01
---

You sum a column and the total is too high. Or the row count changes with the number of threads. Or a CSV reader complains about a line that is not a row at all, but the last line of somebody's comment.

One cause is a line break inside a quoted field. It is valid CSV: [RFC 4180](https://www.rfc-editor.org/rfc/rfc4180) says fields containing line breaks should be enclosed in double quotes. It is also the reason you cannot cut a CSV file into pieces just by looking for newlines, which is what a parallel reader would like to do.

csvql got this wrong until 3.3.0, released on 23 December. This post shows the wrong answer, the fix, and the files on which the fix is slow.

## The file

One million orders. Each has a note, and in each note a customer pasted a small list:

```bash
awk 'BEGIN{print "id,amount,note"; for(i=1;i<=1000000;i++) printf "%d,%d,\"Hi, this is the list I sent:\n1,1000000,refund\n2,1000000,refund\nThanks, Sam\"\n", i, i%100+1}' > orders.csv
```

The first record:

```text
1,2,"Hi, this is the list I sent:
1,1000000,refund
2,1000000,refund
Thanks, Sam"
```

The file is 87 MB and has 4,000,001 lines for 1,000,000 records. The correct sum of `amount` is 50,500,000 and the largest amount is 100. The millions are text inside a note.

## The wrong answer

This is csvql 3.2.0, the last release before the fix:

```bash
$ csvql "SELECT COUNT(*), SUM(amount), MAX(amount) FROM 'orders.csv'" --threads 1
COUNT(*),SUM(amount),MAX(amount)
1000000,50500000,100

$ csvql "SELECT COUNT(*), SUM(amount), MAX(amount) FROM 'orders.csv'" --threads 4
COUNT(*),SUM(amount),MAX(amount)
1000006,53500000,1000000
```

Six rows that do not exist, a sum that is 3,000,000 too high, and no error. With 2 threads there were three extra rows, and with 8 threads twelve.

To give each thread a share, csvql went to an even split point in the file and moved forward to the next newline. If the split point was inside a note, that newline was inside the note too. The thread started there and read `1,1000000,refund` as an order.

## Why you cannot tell by looking

The obvious fix is to look around the split point and work out whether it is inside quotes. That does not work in general. Take these bytes from the middle of a file:

```text
1,1000000,refund
2,1000000,refund
```

They are two records, or part of a note. Both are valid CSV. What decides it is a quote that may be any distance back, so to be certain you have to read from the start, and that is the single-threaded scan you wanted to avoid.

This is a known problem. A 2019 SIGMOD paper from Microsoft Research, [Speculative Distributed CSV Data Parsing](https://www.microsoft.com/en-us/research/publication/speculative-distributed-csv-data-parsing-for-big-data-analytics/), proposes guessing and then dealing with the guesses that fail. csvql does a simple version of that.

## Guess, scan, check

csvql still guesses the same way: the next newline after an even split. The difference is what happens after the threads have run.

1. Thread 1 starts at the first record, so its start is right.
2. Each thread follows the quotes as it reads, so it knows where its last record really ended.
3. If thread 1's last record ended exactly where thread 2 started, thread 2's start was right as well. The same goes for thread 3, and so on.
4. If one does not match, csvql moves that start to where the record really ended, throws the results away and scans again.

Each round corrects at least the first wrong start, so it has to finish. The code is `ChunkPlan` in [src/csv.zig](https://github.com/melihbirim/csvql/blob/main/src/csv.zig), and the change was [#334](https://github.com/melihbirim/csvql/pull/334).

On csvql 3.4.0, the same query returns `1000000,50500000,100` with 1, 2, 3, 4 and 8 threads.

A query that writes rows as it goes, such as `SELECT id, amount ... WHERE amount > 99`, cannot take back what it has written. There the file is cut into pieces of about 8 MB, and each piece is checked before its rows go out. At the first bad piece csvql stops streaming and runs the rest of the file with the method above.

## COUNT(*) keeps both answers

`SELECT COUNT(*)` with no filter does not need to guess. Each thread counts its newlines twice in one pass: once as if its part began outside quotes, once as if it began inside. It also notes whether its part has an odd number of quotes. Afterwards csvql walks over the parts in order and picks the right count for each.

That is why plain `COUNT(*)` returned 1,000,000 even in 3.2.0, while `COUNT(*)` next to a `SUM` did not. A quote in the middle of an unquoted field, like `5"`, breaks the odd-or-even trick, so csvql notices it and uses the general scan.

## What a wrong guess costs

I made two more files. `flat.csv` is `orders.csv` with the newlines in the notes replaced by spaces, so it is the same size. In `hard.csv` the last line of each note is only the closing quote:

```text
1,2,"Hi, this is the list I sent:
1,1000000,refund
2,1000000,refund
"
```

That small change matters. In `orders.csv` a lost thread reads `Thanks, Sam"` as a broken row, and is back in step on the next line. In `hard.csv` it meets a quote at the start of a line and takes it for an opening quote. From there it has inside and outside swapped, and it stays wrong to the end of its part.

To count the rounds I built 3.4.0 from source with one added debug print. The times are from the released binary: csvql 3.4.0, Linux, 4-core shared cloud VM (Xeon at 2.30 GHz, 15 GB), file in the page cache, median of 15 runs, for the `COUNT(*), SUM(amount), MAX(amount)` query.

| File | Scans with 4 threads | 1 thread | 4 threads | CPU time, 4 threads |
|---|---|---|---|---|
| `flat.csv`, no newlines in notes | 1 | 87 ms | 37 ms | 114 ms |
| `orders.csv` | 2 | 89 ms | 70 ms | 205 ms |
| `hard.csv` | 4 | 82 ms | 207 ms | 616 ms |

If the guesses hold, there is one scan. On `orders.csv` every thread corrects itself quickly, so the second scan is right, and most of the gain from four threads is gone.

On `hard.csv` four threads take 2.5 times as long as one. Each round only tells csvql where the next thread should have started, because every later thread was reading the file inside out. With 8 threads it took 8 scans. The answer is correct each time, but for a file like this `--threads 1` is the better choice, and csvql does not pick that for you.

In 3.2.0, the same file at 4 threads gave 2,497,806 rows and a sum of 1,497,817,680,449.

Plain `COUNT(*)` does not have this problem: 13 to 14 ms with 4 threads on all three files.

## DuckDB and Polars on the same files

DuckDB 2.0.1 and Polars 2.2.0, both from PyPI. Polars gave the right answer on both `orders.csv` and `hard.csv` with default settings.

DuckDB stopped on both. On `orders.csv`:

```text
Conversion Error: CSV Error on Line: 185360
Original Line: Thanks, Sam"
Error when converting column "amount". Could not convert string " Sam"" to 'BIGINT'
```

The "line" is the end of a note, so it looks like the same problem. Giving the column types, `sample_size=-1` and `SET threads=1` did not help. Turning off [the parallel CSV reader](https://duckdb.org/docs/2.0/data/csv/overview.html) did:

```python
import duckdb
duckdb.sql("SELECT COUNT(*), SUM(amount), MAX(amount) FROM read_csv('orders.csv', parallel=false)").fetchall()
# [(1000000, 50500000, 100)]
```

My file is built to be awkward: every record has lines that look like records. An error here is also better than what csvql 3.2.0 did, which was to return a wrong number.

## If your files have line breaks in them

- On csvql older than 3.3.0, upgrade, or add `--threads 1`, which gave the right answer in 3.2.0.
- To test any CSV tool, run the same aggregate on one thread and on many. If the results differ, suspect the splits.
- Do not use `wc -l` to count records. Here it says 4,000,001.

I also owe a correction. In [Closing the loop](closing-the-loop.html) I wrote that making the splitting function follow quotes had closed the boundary problem. It had not: following quotes from a starting point that is itself a guess is still a guess.

## Related

- [Closing the loop: 18 of 19 bugs fixed](closing-the-loop.html), the first round of fixes for quoted newlines
- [The journey to 10x DuckDB on CSV parsing](journey-to-10x-duckdb-csv.html), on reading quoted fields 64 bytes at a time
- [One "n/a" at row 40,000](number-column-turns-to-text-late-in-csv.html), another way a CSV gives a wrong answer without an error
- [CORRECTNESS.md](https://github.com/melihbirim/csvql/blob/main/CORRECTNESS.md), on how results are checked against DuckDB
