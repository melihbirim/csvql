# csvql-query

[![CI](https://github.com/melihbirim/csvql/actions/workflows/ci.yml/badge.svg)](https://github.com/melihbirim/csvql/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://github.com/melihbirim/csvql/blob/main/LICENSE.md)
[![PyPI](https://img.shields.io/pypi/v/csvql-query)](https://pypi.org/project/csvql-query/)

**SQL `SELECT` on CSV files where they sit, from Python.** No import, no server, no database, and no dependencies. It is the [csvql](https://github.com/melihbirim/csvql) engine as a native library.

## Install

```bash
pip install csvql-query
```

Python 3.10 or later. Wheels for macOS (arm64, x86_64), Linux (x86_64, aarch64) and Windows (x64).

## Usage

```python
import csvql

# SQL in, list of dicts out
rows = csvql.query("SELECT name, salary FROM 'employees.csv' WHERE salary > 100000 ORDER BY salary DESC")
# [{'name': 'Alice', 'salary': '185000'}, ...]

# CSV text
csv_text = csvql.query_csv("SELECT * FROM 'employees.csv' LIMIT 10")

# pandas DataFrame (needs pandas)
df = csvql.query_df("SELECT department, COUNT(*) AS n FROM 'employees.csv' GROUP BY department")

# (headers, rows) tuples
headers, rows = csvql.query_tuples("SELECT name, age FROM 'employees.csv' WHERE age > 25")
```

| Function | Returns |
| --- | --- |
| `query(sql)` | `list[dict]` |
| `query_csv(sql)` | `str` |
| `query_df(sql)` | pandas `DataFrame` |
| `query_tuples(sql)` | `(list[str], list[tuple])` |

File paths go in single quotes inside `FROM`. Full API: [docs/PYTHON.md](https://github.com/melihbirim/csvql/blob/main/docs/PYTHON.md).

## What it is, and is not

- **Read-only.** `SELECT` only: no `INSERT`, `UPDATE`, `DELETE` or `DROP`, and no network code.
- **Not a database.** No `UNION`, no window functions, inner and left joins only. Unsupported SQL errors rather than returning wrong data.
- **Not the MCP server.** That is in the standalone `csvql` binary: [docs/MCP.md](https://github.com/melihbirim/csvql/blob/main/docs/MCP.md).

Supported SQL: [SQL_REFERENCE.md](https://github.com/melihbirim/csvql/blob/main/SQL_REFERENCE.md). What is tested against DuckDB: [CORRECTNESS.md](https://github.com/melihbirim/csvql/blob/main/CORRECTNESS.md).

## License

MIT · [github.com/melihbirim/csvql](https://github.com/melihbirim/csvql)
