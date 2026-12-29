<p align="center">
  <img src="logo.svg" alt="csvql" width="420"/>
</p>

[![CI](https://github.com/melihbirim/csvql/actions/workflows/ci.yml/badge.svg)](https://github.com/melihbirim/csvql/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE.md)
[![Release](https://img.shields.io/github/v/release/melihbirim/csvql)](https://github.com/melihbirim/csvql/releases)

**csvql runs SQL `SELECT` on CSV files where they sit.** One binary: no import, no server, no database.

```bash
$ csvql "SELECT cab_type, COUNT(*) FROM 'trips.csv' GROUP BY cab_type"
cab_type,COUNT(*)
green,32447
yellow,967553
```

**[Try it in your browser](https://csvql.birim.one)**: drop in a CSV and query it. Nothing to install, and the file is not uploaded.

## Installation

```bash
brew install melihbirim/csvql/csvql    # macOS and Linux
pip install csvql-query                # Python library
npm install csvql-query                # Node.js library and CLI
```

Prebuilt binaries for macOS, Linux and Windows, building from source and shell completions: [docs/INSTALL.md](docs/INSTALL.md).

## Usage

```bash
csvql "SELECT name, salary FROM 'data.csv' WHERE age > 30 ORDER BY salary DESC LIMIT 10"
csvql data.csv "name,salary" "age>30" 10 "salary:desc"             # the same query without SQL
cat data.csv | csvql "SELECT name, age FROM '-' WHERE age > 25"    # from a pipe
csvql "SELECT name, age FROM 'data.tsv'" -d $'\t'                  # TSV
csvql "SELECT name, age FROM 'data.csv' LIMIT 3" --json            # or --jsonl, --markdown
csvql --schema data.csv                                            # what is in this file?
```

Every flag is in `csvql --help`.

## What it is

- **Read-only, no network.** The SQL has no `INSERT`, `UPDATE`, `DELETE` or `DROP`, and the binary has no network code. [SECURITY.md](SECURITY.md)
- **Flat memory on aggregates.** A `GROUP BY` over a 0.7 GB file takes 0.2 s and 74 MB; over an 8 GB file, 2.4 s and the same 74 MB. `ORDER BY` has to keep rows, so it does not stay flat. [BENCHMARKS.md](BENCHMARKS.md)
- **An MCP server for agents.** `csvql --mcp` gives an agent the same queries, confined to one folder, with results capped at about 100 rows per call. [docs/MCP.md](docs/MCP.md)

## What it is not

- **Not a database.** No `UNION`, no window functions, inner and left joins only, and the only subquery is `col IN (SELECT ...)`. Unsupported SQL errors rather than returning wrong data. If you need full SQL, use DuckDB.
- **Not for every file.** Input is CSV, TSV or the first sheet of an `.xlsx`. No Parquet and no JSON input.
- **Not fast everywhere.** Quoted CSV takes 2 to 3 times as long as unquoted, and a `GROUP BY` with ten million groups or more takes about as long as in DuckDB.

Every limitation, with its tracking issue: [SQL_REFERENCE.md#known-limitations](SQL_REFERENCE.md#known-limitations).

## SQL

`SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, `JOIN`, `LEFT JOIN`, `DISTINCT`, `CASE WHEN`, arithmetic, aggregates, and string, math and date functions. Syntax and examples are in [SQL_REFERENCE.md](SQL_REFERENCE.md); what is tested against DuckDB is in [CORRECTNESS.md](CORRECTNESS.md).

## MCP

```bash
cd ~/data && csvql install    # registers csvql in Claude Code and Claude Desktop
```

Other clients, the three tools, and running it over SSH next to the data: [docs/MCP.md](docs/MCP.md).

## Documentation

| Document | Description |
| --- | --- |
| [docs/INSTALL.md](docs/INSTALL.md) | Binaries, libraries, building from source, shell completions |
| [docs/MCP.md](docs/MCP.md) | MCP setup, tools, sandbox, remote access |
| [SQL_REFERENCE.md](SQL_REFERENCE.md) | Full SQL syntax, runnable examples, DuckDB differences, limitations |
| [SECURITY.md](SECURITY.md) | Security posture, network and disk-write guarantees, hardening |
| [CORRECTNESS.md](CORRECTNESS.md) | What is tested against DuckDB, how, known gaps, error behaviour |
| [BENCHMARKS.md](BENCHMARKS.md) | Full performance analysis vs DuckDB, polars, pandas, DataFusion |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Engine design, optimization techniques |
| [SIMPLE_QUERY_LANGUAGE.md](SIMPLE_QUERY_LANGUAGE.md) | Simple mode syntax reference |
| [docs/PYTHON.md](docs/PYTHON.md) · [docs/NODE.md](docs/NODE.md) · [docs/LIBRARY.md](docs/LIBRARY.md) | Python, Node.js and Zig library APIs |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Contribution guidelines |

Website and blog: [melihbirim.github.io/csvql](https://melihbirim.github.io/csvql/).

## License

MIT, see [LICENSE.md](LICENSE.md).
