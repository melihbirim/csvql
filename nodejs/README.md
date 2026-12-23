# csvql-query

**SQL `SELECT` on CSV files where they sit, from Node.js.** No import, no server, no database. It is the [csvql](https://github.com/melihbirim/csvql) engine as a native addon, with prebuilt binaries for macOS (arm64, x64), Linux (x64, arm64) and Windows (x64), so there is nothing to compile.

## Try it

```bash
npx csvql-query "SELECT city, COUNT(*) AS n FROM 'data.csv' GROUP BY city ORDER BY n DESC"
```

File paths go in single quotes inside `FROM`. `--json` writes JSON, `-d '\t'` reads TSV, and `--help` lists the rest. Exit codes: `0` success, `1` usage error, `2` query error, `3` file or IO error.

## Install

```bash
npm install csvql-query
```

## Usage

```js
const csvql = require('csvql-query');

// SQL in, array of objects out
const rows = csvql.query("SELECT name, salary FROM 'employees.csv' WHERE salary > 100000");

// CSV text instead of objects
const csv = csvql.queryCsv("SELECT city, COUNT(*) FROM 'employees.csv' GROUP BY city");

// Filter, sort and limit without writing SQL
const top = csvql.find('employees.csv', {
  columns: ['name', 'city', 'salary'],
  where:   'salary>100000 AND department=Engineering',
  orderBy: 'salary:desc',
  limit:   10,
});
```

| Function | Returns |
| --- | --- |
| `query(sql, opts?)` | `Object[]` |
| `queryCsv(sql, opts?)` | `string` |
| `find(file, opts?)` | `Object[]` |

`opts` is `{ delimiter, comment, skipEmptyLines }`, for TSV and for files with comment or blank lines. TypeScript declarations are bundled. Full API: [docs/NODE.md](https://github.com/melihbirim/csvql/blob/main/docs/NODE.md).

## What it is, and is not

- **Read-only.** `SELECT` only: no `INSERT`, `UPDATE`, `DELETE` or `DROP`, and no network code.
- **Not a database.** No `UNION`, no window functions, inner and left joins only. Unsupported SQL errors rather than returning wrong data.
- **Not the MCP server.** That is in the standalone `csvql` binary: [docs/MCP.md](https://github.com/melihbirim/csvql/blob/main/docs/MCP.md).

Supported SQL: [SQL_REFERENCE.md](https://github.com/melihbirim/csvql/blob/main/SQL_REFERENCE.md). What is tested against DuckDB: [CORRECTNESS.md](https://github.com/melihbirim/csvql/blob/main/CORRECTNESS.md).

## License

MIT · [github.com/melihbirim/csvql](https://github.com/melihbirim/csvql)
