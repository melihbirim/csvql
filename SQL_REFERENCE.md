# SQL Reference

Full syntax reference and runnable examples for every SQL feature csvql supports. For a quick-glance summary, see the [README](README.md#sql-reference).

## Supported

| Feature       | Syntax                                                                  |
| ------------- | ----------------------------------------------------------------------- |
| **SELECT**    | `SELECT col1, col2` or `SELECT *`. `*` can stand beside other items (`SELECT *, price * qty AS total`), and `t.*` is every column of the table with the alias `t` |
| **AS alias**  | `SELECT expr AS alias` — rename any column or expression in output; `AS` is optional (`SELECT expr alias` also works) |
| **DISTINCT**  | `SELECT DISTINCT col1, col2` — deduplicates output rows, in no fixed order. `SELECT DISTINCT *` removes repeated rows and keeps the order of the file |
| **Input files** | `.csv`, `.tsv` and `.xlsx`. The delimiter is `,` unless you pass `-d`, so a TSV needs `-d '\t'`; the file extension does not pick it. `.xlsx` reads the first worksheet only, entirely in memory: formulas give their saved value, dates come out as `YYYY-MM-DD`. Other sheets, `.xls` and `.xlsb` are not supported |
| **FROM**      | `FROM 'file.csv'` or `FROM -` (stdin); optional table alias — `FROM 'file.csv' AS t` or bare `FROM 'file.csv' t`, reference columns as `t.col` |
| **WHERE**     | `=`, `!=`, `>`, `>=`, `<`, `<=`. An unquoted number compares numerically when the field parses as a number, so `code = 7` matches `7`, `007` and `7.0`. A single-quoted literal is text for `=` and `!=`: `code = '007'` matches only `007`. `<`, `>`, `<=`, `>=` and `BETWEEN` compare numerically whenever both sides parse, quoted or not, so `salary > '50000'` is a numeric comparison |
| **Column on the right** | `WHERE spent > budget`, `BETWEEN low AND high`, `IN (a, b)`, `LIKE pattern_col`, `HAVING s1 > s2` on output names, across a `JOIN` (`a.x > b.y`) and in `CASE WHEN` inside an aggregate. A bare or double-quoted word is the column of that name; if there is none it is text, so `city = Paris` works and a mistyped column gives no error (DuckDB gives one). Write text in single quotes. Two numbers compare as numbers, two text columns byte by byte (`'10' < '9'`), and an empty field on either side matches nothing. The left side must be a column: write `y < 5`, not `5 > y`. Arithmetic is supported beside `=`, `<`, `>` and the like, not inside `BETWEEN` or `IN`; a function call on the right is an error |
| **NULL and typed literals** | `x = NULL` and `x != NULL` match nothing, as in SQL; use `IS NULL`. `DATE '2025-01-31'` and `TIMESTAMP '...'` are read as the text in the quotes |
| **Modulo**    | `WHERE col % n = val` — integer remainder test in WHERE (also `MOD(col, n)` as a SELECT expression) |
| **LIKE / NOT LIKE** | `WHERE col LIKE 'pattern'`, `WHERE col NOT LIKE 'pattern'` — `%` any sequence, `_` any single character (one UTF-8 character, so `'Z_rich'` matches `Zürich`) |
| **ILIKE / NOT ILIKE** | `WHERE col ILIKE 'pattern'`, `WHERE col NOT ILIKE 'pattern'` — same as LIKE but case-insensitive (ASCII letters) |
| **BETWEEN**   | `WHERE col [NOT] BETWEEN low AND high` — inclusive numeric or string range |
| **IN / NOT IN** | `WHERE col IN ('a', 'b', 'c')`, `WHERE col NOT IN ('a', 'b')` — membership test and its negation |
| **IN (subquery)** | `WHERE col IN (SELECT col FROM 'other.csv' WHERE ...)` — non-correlated, subquery must select exactly one column (also `NOT IN`); see [CORRECTNESS.md](CORRECTNESS.md#subqueries) |
| **IS NULL**   | `WHERE col IS NULL` / `WHERE col IS NOT NULL` — empty-field test; also usable as a SELECT expression (`SELECT col IS NOT NULL AS has_val`), returns `true`/`false` |
| **NOT**       | `WHERE NOT expr` — logical negation of any condition. Binds tighter than AND and OR, as in SQL: `NOT a = 1 AND b = 2` is `(NOT a = 1) AND b = 2`; use parentheses for `NOT (a = 1 AND b = 2)`. An empty field is unknown, not false: `NOT age > 30`, `age != 30` and `age NOT IN (30)` all exclude a row with an empty `age`, same as `age > 30` does. Only `IS NULL`, `IS NOT NULL` and a comparison against `''` see the empty field itself |
| **AND / OR**  | `WHERE cond1 AND cond2` / `WHERE cond1 OR cond2` — compound conditions  |
| **JOIN**      | `FROM 'a.csv' a [INNER] JOIN 'b.csv' b ON a.key = b.key`. The `SELECT` list takes what it takes for one file: aliases, functions, arithmetic (`a.price * b.rate AS total`) and `b.*` |
| **LEFT JOIN** | `FROM 'a.csv' a LEFT [OUTER] JOIN 'b.csv' b ON a.key = b.key` — every left row is kept; right columns are empty where nothing matched. Joins can be chained. `RIGHT`, `FULL` and `CROSS JOIN` are not supported |
| **Arithmetic** | `+ - * /` with the usual precedence (`*` and `/` before `+` and `-`) and parentheses, in the `SELECT` list (`price * qty AS total`, `(a + b) / 2`), in `WHERE` (`WHERE price * qty > 100`), inside aggregates (`SUM(price * qty)`) and over aggregate results (`SUM(a) / COUNT(*)`). Division by zero gives an empty field (NULL), not an error. A non-numeric operand gives an empty field |
| **Quoted identifiers** | A column name with spaces or a reserved word can be written `"First Name"`, `` `First Name` `` or `[First Name]`. Backticks and brackets are always identifiers. A double-quoted token is an identifier when it names a column; on the right side of a `WHERE` comparison it is a value if no column has that name. The output header is the column name without quotes |
| **GROUP BY**  | `GROUP BY col1` or `GROUP BY alias` — groups rows; accepts SELECT aliases |
| **COUNT**     | `COUNT(*)` or `COUNT(col)` — with or without `GROUP BY`                 |
| **SUM**       | `SUM(col)` or `SUM(CASE WHEN cond THEN n ELSE m END)` — conditional sum |
| **AVG**       | `AVG(col)` — full precision; with or without `GROUP BY`                 |
| **VARIANCE / STDDEV** | `VARIANCE(col)`, `STDDEV(col)` — sample variance / std deviation, N-1 denominator (aliases `VAR`, `VAR_SAMP`, `STDDEV_SAMP`). Population variants: `VAR_POP(col)`, `STDDEV_POP(col)` |
| **MEDIAN** | `MEDIAN(col)` — median of numeric values (mean of the two middles for an even count) |
| **QUANTILE** | `QUANTILE(col, p)` — the `p`-th quantile of numeric values, `p` a numeric literal from 0 to 1 (`QUANTILE(latency_ms, 0.95)` is the p95). Interpolates linearly between the two nearest values, like DuckDB's `quantile_cont`, so `QUANTILE(col, 0.5)` equals `MEDIAN(col)`. Empty and non-numeric fields are skipped; a group with none gives an empty field. A `p` outside 0 to 1, or a missing `p`, is a query error. Like `MEDIAN`, it buffers every value of a group, so memory is O(rows) rather than O(groups); several `QUANTILE`/`MEDIAN` calls in one query each keep their own buffer |
| **MODE**      | `MODE(col)` — the most frequent value, as text. Empty fields are not counted; a group with no values gives an empty field. Ties go to the smallest value (numerically when both are numbers, otherwise byte order), so the result does not depend on row order or `--threads`. Memory is O(distinct values) per group |
| **GROUP_CONCAT** | `GROUP_CONCAT(col [, 'sep'])` — concatenate group values, empty ones left out (default separator `,`; alias `STRING_AGG`) |
| **CASE WHEN** | `CASE WHEN col OP val THEN n [ELSE m] END` inside `SUM`, `AVG`, `MIN`, `MAX` or `COUNT` (without `ELSE` the other rows are NULL, so `COUNT(CASE WHEN x > 5 THEN 1 END)` counts matches; an empty `THEN` or `ELSE` column is NULL too), or wrapping an aggregate in its own condition — `CASE WHEN AVG(col) > n THEN ... END`. As a plain `SELECT` column, `THEN` and `ELSE` take a literal, a column or any scalar expression (`UPPER(s)`, `NOW()`, a nested `CASE`), and the `WHEN` value may be a literal or a clock keyword (`WHEN d < NOW()`); string comparisons use byte order. One condition, no `AND`/`OR`; other shapes fail with `UnsupportedCaseExpression` |
| **MIN / MAX** | `MIN(col)`, `MAX(col)` — with or without `GROUP BY`                     |
| **HAVING**    | `HAVING expr` — filter groups after aggregation (e.g. `HAVING COUNT(*) > 5`); aggregates and group keys need not be in `SELECT` (e.g. `HAVING COUNT(*) > 5 AND MAX(col) > 100 AND region != 'EU'`). A name that is neither an output column nor a group key is an error |
| **STRFTIME**  | `STRFTIME('%Y-%m', col)` — date bucketing in `SELECT` and `GROUP BY`    |
| **DATE_PART** | `DATE_PART('year', col)` — extract `year`/`month`/`day`/`hour`/`minute`/`second`; alias for `STRFTIME` in `SELECT` and `GROUP BY` |
| **UPPER / LOWER** | `SELECT UPPER(col), LOWER(col)` — case conversion; one level of nesting supported, e.g. `LOWER(TRIM(col))` |
| **TRIM**      | `SELECT TRIM(col)` — strip leading and trailing whitespace; nestable, e.g. `TRIM(UPPER(col))` |
| **REVERSE**   | `SELECT REVERSE(col)` — reverse a string by Unicode code point; nestable, e.g. `REVERSE(TRIM(col))` |
| **LENGTH**    | `SELECT LENGTH(col)` — byte length of the value; nestable, e.g. `LENGTH(TRIM(col))` |
| **CONCAT**    | `SELECT CONCAT(col1, '-', col2, ...)` — concatenate columns and/or string literals |
| **LTRIM / RTRIM** | `SELECT LTRIM(col)`, `RTRIM(col)` — trim ASCII whitespace from the left or right side only (`TRIM` does both); nestable as the inner call, e.g. `UPPER(LTRIM(col))` |
| **LEFT / RIGHT** | `SELECT LEFT(col, n)`, `RIGHT(col, n)` — the first or last `n` bytes. A negative `n` drops that many bytes from the other end (`LEFT('abcdef', -2)` is `abcd`, `RIGHT('abcdef', -2)` is `cdef`). `n` larger than the value returns the whole value; `0` returns an empty field. `n` is an integer literal. Counts are bytes, like `LENGTH` and `SUBSTR`, but a cut never lands inside a multi-byte character, so the result is always valid UTF-8 and can be shorter than `n`. An empty field stays empty |
| **REPEAT** | `SELECT REPEAT(col, n)` — `col` repeated `n` times. `n` is an integer literal. `n` of `0` or less returns an empty field. A result longer than 1 MiB (1,048,576 bytes) is also an empty field, so a typo cannot allocate gigabytes; DuckDB would build it. An empty field stays empty |
| **POSITION / INSTR** | `SELECT POSITION('sub' IN col)`, `INSTR(col, 'sub')` — the 1-based index of the first occurrence of the quoted literal `sub` in `col`, or `0` when it is absent, so a value from either can feed `SUBSTR`. Matching is case-sensitive and the index counts bytes, like `LENGTH` and `SUBSTR`, so it is larger than the character index after a multi-byte character. An empty `sub` gives `1`. An empty field stays empty. `sub` must be a quoted literal, not a column |
| **SUBSTR**    | `SELECT SUBSTR(col, start, len)` — `len` bytes from byte `start`, counted from 1; without `len`, the rest. A negative `start` counts from the end, a negative `len` takes the bytes before `start`, and there is nothing at 0 or before it: `SUBSTR('hello', 0, 3)` is `he`. A cut never lands inside a multi-byte character, as with `LEFT` |
| **REPLACE**   | `SELECT REPLACE(col, 'from', 'to')` — replace all occurrences of a substring |
| **SPLIT_PART**| `SELECT SPLIT_PART(col, 'delim', n)` — n-th field (1-based) after splitting on delim |
| **LPAD / RPAD** | `SELECT LPAD(col, n [, 'pad'])`, `RPAD(col, n [, 'pad'])` — pad a string to length `n` on the left/right; `pad` defaults to a single space when omitted. A longer value is truncated to `n`; an empty field stays empty |
| **GREATEST / LEAST** | `SELECT GREATEST(a, b, ...)`, `LEAST(a, b, ...)` — row-wise max/min (numeric or lexicographic); empty values are skipped, and all empty gives an empty field |
| **ABS / SIGN / CEIL / FLOOR** | `SELECT ABS(col), SIGN(col), CEIL(col), FLOOR(col)` — numeric functions; `SIGN` returns `-1`, `0`, or `1` |
| **MOD**       | `SELECT MOD(col, n)` — modulo by a numeric literal                      |
| **SQRT / POWER / LN / LOG / EXP / TRUNC** | `SELECT SQRT(col)`, `POWER(col, n)` (alias `POW`), `LN(col)`, `LOG(col)` (base 10), `LOG(base, col)`, `EXP(col)`, `TRUNC(col)` (toward zero, so `TRUNC(-2.7)` is `-2.0`). `n` and `base` are numeric literals. Results are doubles and print with a decimal point, like `CEIL`/`FLOOR`. A result that is not a finite number (`SQRT` of a negative, `LN`/`LOG` of zero or a negative, an overflowing `EXP`/`POWER`) is NULL and written as an empty field, where DuckDB raises an error. An empty field stays empty and non-numeric text is returned unchanged. A `LOG` base that is not positive or is `1` is a query error. `LOG(base, col)` for a base other than 2 or 10 is computed as a ratio of logarithms, so an answer that is mathematically a whole number can come back a last-bit off and can differ from other engines: `LOG(3, 243)` is `4.999999999999999` here against DuckDB's `5.0`, and `LOG(6, 216)` is `3.0000000000000004` against DuckDB's `2.9999999999999996`. Neither is more correct; there is no ratio of logarithms that is exact for every base. Wrap in `ROUND` if you need a stable result |
| **ROUND**     | `SELECT ROUND(col)` — round to integer; `ROUND(col, n)` — round to `n` decimal places |
| **COALESCE**  | `SELECT COALESCE(col, 'default')` — replace empty/null with fallback    |
| **NULLIF / IFNULL** | `SELECT NULLIF(col, -1)`, `NULLIF(col, 'N/A')`, `IFNULL(col, 0)`. `NULLIF` turns a sentinel into NULL (an empty field) when the field equals the literal. A bare number compares as a number, so `NULLIF(age, 30)` also matches `30.0` and ` 30 `; a quoted literal compares byte for byte, so `NULLIF(code, '30')` does not match `30.0`. Anything else passes through unchanged, including an empty field. `IFNULL(col, fallback)` is `COALESCE` with exactly two arguments: the first must be a column, the second a column or a literal. A wrong argument count, or an unquoted non-numeric second argument to `NULLIF`, is a query error. These work in the SELECT list; like every scalar function they cannot yet be wrapped in an aggregate such as `AVG(NULLIF(col, -1))` |
| **CAST**      | `SELECT CAST(col AS INTEGER/FLOAT/TEXT)` — type conversion; `INTEGER` drops the fraction, and a value that is not a number, or not one of 64 bits, stays as it is |
| **DATEDIFF**  | `DATEDIFF('unit', start_col, end_col)` — duration between two datetime columns. Units: `second`, `minute`, `hour`, `day`, `week`, `month` (≈30 days), `year` (≈365 days). Auto-detects ISO-8601, US (MM/DD/YYYY), EU (DD.MM.YYYY) and mixed formats in the same file |
| **DATEADD**   | `DATEADD('unit', amount, date_col)` — add/subtract interval from a datetime column. `amount` may be negative. Units: `second`, `minute`, `hour`, `day`, `week`, `month` (≈30 days), `year` (≈365 days). Returns `YYYY-MM-DD HH:MM:SS` |
| **CURRENT_DATE / NOW() / CURRENT_TIMESTAMP** | The current UTC date or time: `CURRENT_DATE` is `YYYY-MM-DD`, `NOW()` and `CURRENT_TIMESTAMP` are `YYYY-MM-DD HH:MM:SS`. The parentheses are optional on `CURRENT_DATE` and `CURRENT_TIMESTAMP` and required on `NOW()`, so a column called `now` still works. Usable in the `SELECT` list (the header is the text you wrote unless you give an alias) and as the value on the right of a `WHERE` comparison, e.g. `WHERE created_at >= CURRENT_DATE`. The clock is read once when the query is parsed, so every row, and a `col IN (SELECT ...)` subquery, sees the same instant. Set `CSVQL_NOW` to `YYYY-MM-DD` or `YYYY-MM-DD HH:MM:SS` (UTC) to pin it for scripts and tests; a value that does not parse is a query error. Not supported: arithmetic such as `CURRENT_DATE - 7`, `DATEADD`/`DATEDIFF` on the keywords (those take a column), and the keywords on the left of a `WHERE` comparison. Quoted text and longer identifiers such as `current_dates` are left alone. A column named `current_date` or `current_timestamp` wins over the clock in the `SELECT` list (write `CURRENT_DATE()` for the clock there); in `WHERE` the bare word is always the clock, so quote the column: `WHERE "current_date" < '2024-06-01'` |
| **ORDER BY**  | `ORDER BY col [ASC\|DESC]`, multi-column `ORDER BY col1 ASC, col2 DESC`, alias, positional (`ORDER BY 1`), an expression that is in the `SELECT` list (`ORDER BY SUM(price) DESC`), or a column that is not (sorts by the raw source/grouping column) |
| **Layout**    | A query may run over several lines, with any white space and with comments: `-- to the end of the line`, `/* ... */` |
| **LIMIT / OFFSET** | `LIMIT n [OFFSET m]` — return up to `n` rows after skipping the first `m` result rows |

## Known differences from DuckDB

Intentional differences, found via differential testing against DuckDB (see the [blog post](https://melihbirim.github.io/csvql/blog/what-one-comment-found.html)) and kept as-is rather than "fixed", documented here so they don't surprise anyone migrating queries:

| Behavior | csvql | DuckDB |
| -------- | ----- | ------ |
| `LENGTH(col)` on a unicode string | Byte length (UTF-8 bytes) | Character count (codepoints) |
| `LEFT(col, n)` / `RIGHT(col, n)` / `SUBSTR` / `LPAD` / `RPAD` on a unicode string | Counts are bytes; a character that would be split is dropped | Counts are codepoints |
| `CAST(2.7 AS INTEGER)` | Drops the fraction: `2` | Rounds: `3` |
| `UPPER` / `LOWER` | Change the letters A to Z only | Change every letter (`é` to `É`) |
| `1` and `1.00` as `GROUP BY`, `DISTINCT`, `COUNT(DISTINCT)` or `JOIN` keys | Two values: keys compare as written | One value in a column of numbers |
| `POSITION` / `INSTR` after a unicode character | The index counts bytes | The index counts codepoints |
| Empty CSV field | Stays an empty string in output and in `GROUP BY`; in `WHERE` it behaves like `NULL` (no comparison, `!=`, `NOT` or `NOT IN` matches it, and neither does a `JOIN` key; `IS NULL` and `= ''` do) | Inferred as `NULL` |
| `MODE(col)` with several equally frequent values | The smallest value | Not specified |
| `DATEDIFF('hour'/'minute'/etc, a, b)` on a non-exact interval | Fractional (e.g. `8.5` hours) | Truncated to whole units (e.g. `8`) |
| A row with fewer or more fields than the header | Padded with empty fields or truncated, silently. `--strict` makes it an error (exit 3) naming the first such line; from a pipe, the rows before it may be written already | Error by default; padded only with `null_padding` or `ignore_errors` |
| `col < '10'` on a column of zero-padded codes | Numeric comparison when both sides parse | String comparison when the column was inferred as `VARCHAR` |

CSV columns have no declared type here, so a quoted literal only switches to text comparison for `=` and `!=`. Use `=` or `IN` for codes and ids with leading zeros.

If you need character count instead of byte length, NULL instead of empty-string semantics, or truncated instead of fractional interval math, be aware the two engines diverge here rather than assume identical output.

## Known limitations

Not yet supported — these error clearly rather than silently returning wrong data, and are tracked as open issues:

| Limitation | Tracking |
| ---------- | -------- |
| Subqueries other than `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` (non-correlated, single-column — see [CORRECTNESS.md](CORRECTNESS.md#subqueries)) | [#124](https://github.com/melihbirim/csvql/issues/124) |
| `UNION` / `INTERSECT` / `EXCEPT` | [#122](https://github.com/melihbirim/csvql/issues/122), [#127](https://github.com/melihbirim/csvql/issues/127) |
| Window functions (`RANK() OVER (...)`, etc.) | [#126](https://github.com/melihbirim/csvql/issues/126) |

## Aggregate Examples

```bash
# Scalar aggregates (whole table)
csvql "SELECT COUNT(*), SUM(salary), AVG(salary), MIN(age), MAX(age) FROM 'data.csv'"

# Grouped aggregates
csvql "SELECT department, COUNT(*), AVG(salary) FROM 'data.csv' GROUP BY department ORDER BY department"

# Tail latency and most common value per group
csvql "SELECT endpoint, QUANTILE(latency_ms, 0.95) AS p95, MODE(status) AS common_status FROM 'logs.csv' GROUP BY endpoint"

# HAVING — filter groups after aggregation
csvql "SELECT department, SUM(salary) FROM 'data.csv' GROUP BY department HAVING SUM(salary) > 500000"
csvql "SELECT category, COUNT(*) FROM 'orders.csv' GROUP BY category HAVING COUNT(*) > 1000"

# CASE WHEN inside aggregates — conditional counting and summing
csvql "SELECT department, COUNT(*) AS total, SUM(CASE WHEN city = 'London' THEN 1 ELSE 0 END) AS london_count FROM 'data.csv' GROUP BY department"
csvql "SELECT SUM(CASE WHEN status = 'active' THEN 1 ELSE 0 END) AS active, SUM(CASE WHEN status = 'inactive' THEN 1 ELSE 0 END) AS inactive FROM 'data.csv'"
csvql "SELECT product, COUNT(*) AS total, SUM(CASE WHEN status = 'returned' THEN 1 ELSE 0 END) AS returns FROM 'orders.csv' GROUP BY product ORDER BY returns DESC"

# DISTINCT
csvql "SELECT DISTINCT city FROM 'data.csv' ORDER BY city"
csvql "SELECT DISTINCT city, department FROM 'data.csv'"
csvql "SELECT DISTINCT LOWER(city) FROM 'data.csv'"

# Remove repeated rows from a file
csvql "SELECT DISTINCT * FROM 'data.csv'" > unique.csv

# DISTINCT with WHERE
csvql "SELECT DISTINCT department FROM 'data.csv' WHERE salary > 100000"
```

## Scalar Function Examples

Scalar functions transform column values row-by-row in `SELECT`. They can also be used in `GROUP BY` projections.

```bash
# String functions
csvql "SELECT UPPER(name), LOWER(city), TRIM(notes) FROM 'data.csv'"
csvql "SELECT name, LENGTH(name), SUBSTR(name, 1, 3) FROM 'data.csv'"
csvql "SELECT LTRIM(name), RTRIM(name), LEFT(code, 2), RIGHT(file, 4) FROM 'data.csv'"
csvql "SELECT REPEAT(code, 3), POSITION('@' IN email), INSTR(email, '.') FROM 'data.csv'"

# Numeric functions
csvql "SELECT name, ABS(balance), SIGN(balance), CEIL(score), FLOOR(score) FROM 'data.csv'"
csvql "SELECT name, MOD(age, 10) AS age_decade FROM 'data.csv'"
csvql "SELECT SQRT(area), POWER(side, 2), LN(price), LOG(2, size), TRUNC(delta) FROM 'data.csv'"
csvql "SELECT name, ROUND(price) AS rounded, ROUND(price, 2) AS price_2dp FROM 'data.csv'"

# COALESCE — replace empty values with a fallback
csvql "SELECT name, COALESCE(email, 'unknown') FROM 'data.csv'"
csvql "SELECT COALESCE(phone, COALESCE(email, 'no contact')) FROM 'contacts.csv'"

# NULLIF turns a sentinel into NULL; IFNULL is COALESCE with two arguments
csvql "SELECT name, NULLIF(age, -1) AS age, IFNULL(email, 'unknown') AS email FROM 'data.csv'"

# CAST — explicit type conversion
csvql "SELECT name, CAST(price AS INTEGER), CAST(id AS TEXT) FROM 'products.csv'"
csvql "SELECT CAST(year AS INTEGER) AS yr, SUM(revenue) FROM 'data.csv' GROUP BY yr"

# ILIKE — case-insensitive LIKE
csvql "SELECT * FROM 'data.csv' WHERE name ILIKE '%smith%'"
csvql "SELECT * FROM 'data.csv' WHERE email ILIKE '%@gmail.com'"

# Scalar functions work with GROUP BY
csvql "SELECT UPPER(city), COUNT(*) FROM 'data.csv' GROUP BY city"
csvql "SELECT LOWER(department) AS dept, AVG(salary) FROM 'data.csv' GROUP BY department"

# Mix scalars with AS aliases
csvql "SELECT UPPER(name) AS Name, CAST(salary AS INTEGER) AS Salary FROM 'data.csv' ORDER BY Salary DESC"

# CONCAT — combine columns and string literals
csvql "SELECT CONCAT(first_name, ' ', last_name) AS full_name FROM 'data.csv'"
csvql "SELECT CONCAT(name, ' (', department, ')') FROM 'data.csv'"

# Nested functions — one level of composition
csvql "SELECT name, LOWER(TRIM(department)) FROM 'data.csv'"
csvql "SELECT department, LENGTH(TRIM(department)) FROM 'data.csv' GROUP BY department"

# IS NULL / IS NOT NULL as a SELECT expression
csvql "SELECT name, email IS NOT NULL AS has_email FROM 'data.csv'"

# Table alias outside JOIN
csvql "SELECT t.name, t.salary FROM 'data.csv' AS t WHERE t.salary > 100000"
```

## WHERE Filter Examples

```bash
# Comparison operators
csvql "SELECT name, salary FROM 'data.csv' WHERE salary > 80000"

# Two columns of the same row
csvql "SELECT project FROM 'projects.csv' WHERE spent > budget"
csvql "SELECT id FROM 'orders.csv' WHERE shipped_date NOT BETWEEN order_date AND due_date"

# BETWEEN — inclusive range (numeric or string)
csvql "SELECT name, salary FROM 'data.csv' WHERE salary BETWEEN 50000 AND 80000"
csvql "SELECT * FROM 'orders.csv' WHERE order_date BETWEEN '2025-01-01' AND '2025-12-31'"

# IN — membership test
csvql "SELECT name FROM 'data.csv' WHERE city IN ('London', 'Paris', 'Berlin')"

# IS NULL / IS NOT NULL — test for missing (empty) fields
csvql "SELECT * FROM 'data.csv' WHERE email IS NULL"
csvql "SELECT * FROM 'data.csv' WHERE email IS NOT NULL"

# NOT — negate any condition
csvql "SELECT * FROM 'data.csv' WHERE NOT city IN ('London', 'Paris')"
csvql "SELECT * FROM 'data.csv' WHERE NOT salary BETWEEN 40000 AND 60000"

# AND / OR — compound conditions
csvql "SELECT * FROM 'data.csv' WHERE age > 30 AND department = 'Engineering'"
csvql "SELECT * FROM 'data.csv' WHERE city = 'London' OR city = 'Berlin'"
csvql "SELECT * FROM 'data.csv' WHERE status LIKE 'active%' AND salary > 50000"

# AS alias + ORDER BY alias or positional
csvql "SELECT name AS employee, salary AS pay FROM 'data.csv' ORDER BY pay DESC LIMIT 10"
csvql "SELECT city, COUNT(*) AS cnt FROM 'data.csv' GROUP BY city ORDER BY cnt DESC"
csvql "SELECT name, salary FROM 'data.csv' ORDER BY 2 DESC LIMIT 5"  # ORDER BY positional
```

## ORDER BY Examples

```bash
# Single-column ORDER BY
csvql "SELECT name, salary FROM 'data.csv' ORDER BY salary DESC LIMIT 10"
csvql "SELECT * FROM 'data.csv' ORDER BY name ASC"

# Multi-column ORDER BY — sort by primary key, then break ties with secondary key(s)
csvql "SELECT name, department, salary FROM 'data.csv' ORDER BY department ASC, salary DESC"
csvql "SELECT * FROM 'data.csv' ORDER BY city, age, name"
csvql "SELECT name, city, salary FROM 'employees.csv' WHERE salary > 80000 ORDER BY city ASC, salary DESC"

# Multi-column ORDER BY with GROUP BY results
csvql "SELECT department, AVG(salary) AS avg_sal FROM 'data.csv' GROUP BY department ORDER BY avg_sal DESC, department ASC"

# ORDER BY alias (resolved from SELECT clause)
csvql "SELECT name, salary AS pay FROM 'data.csv' ORDER BY pay DESC LIMIT 5"

# ORDER BY positional (1-based column index)
csvql "SELECT name, city, salary FROM 'data.csv' ORDER BY 3 DESC LIMIT 10"
```

## Time-Series and Date Bucketing

`STRFTIME('%fmt', column)` extracts or truncates date components for time-series aggregation.

Supported format specifiers: `%Y` (year), `%m` (month), `%d` (day), `%H` (hour), `%M` (minute), `%S` (second).

Input dates can be ISO-8601 date (`YYYY-MM-DD`) or datetime (`YYYY-MM-DD HH:MM:SS`).

```bash
# Monthly revenue trend — GROUP BY the full STRFTIME expression
csvql "SELECT STRFTIME('%Y-%m', order_date), COUNT(*), SUM(price) FROM 'orders.csv' GROUP BY STRFTIME('%Y-%m', order_date)"

# The key can be any function or arithmetic of the row
csvql "SELECT UPPER(city), COUNT(*) FROM 'orders.csv' GROUP BY UPPER(city)"
csvql "SELECT ROUND(price) AS euros, COUNT(*) FROM 'orders.csv' GROUP BY euros ORDER BY euros"
csvql "SELECT CASE WHEN price > 100 THEN 'high' ELSE 'low' END AS band, SUM(price) FROM 'orders.csv' GROUP BY band"

# Monthly revenue again, using an AS alias — GROUP BY the alias name
csvql "SELECT STRFTIME('%Y-%m', order_date) AS month, COUNT(*) AS orders, SUM(price) AS revenue FROM 'orders.csv' GROUP BY month ORDER BY month"

# Year-over-year breakdown by category
csvql "SELECT category, STRFTIME('%Y', order_date) AS yr, SUM(price) FROM 'orders.csv' GROUP BY category, yr"

# Date range filter + monthly bucketing + HAVING
csvql "SELECT STRFTIME('%Y-%m', order_date) AS month, COUNT(*), SUM(price) FROM 'orders.csv' WHERE order_date >= '2026-01-01' GROUP BY month HAVING COUNT(*) > 1000000"

# Daily active users
csvql "SELECT STRFTIME('%Y-%m-%d', event_date) AS day, COUNT(DISTINCT user_id) FROM 'events.csv' GROUP BY day ORDER BY day"
```

## DateTime and Duration Functions

`DATEDIFF` and `DATEADD` work with **four datetime formats** in the same CSV — no pre-processing needed:

| Format | Example |
|--------|---------|
| ISO-8601 (space) | `2026-01-15 09:30:00` |
| ISO-8601 (T) | `2026-01-16T10:00:00` |
| US (MM/DD/YYYY) | `01/15/2026 08:00:00` |
| EU (DD.MM.YYYY) | `15.01.2026 07:30:00` |

```bash
# Order workflow: time from order to pick (in minutes)
csvql "SELECT order_id, DATEDIFF('minute', ordered_at, picked_at) AS pick_min FROM 'orders.csv' WHERE picked_at != ''"

# Delivery time in days
csvql "SELECT order_id, DATEDIFF('day', shipped_at, delivered_at) AS ship_days FROM 'orders.csv' WHERE shipped_at != '' AND delivered_at != '' ORDER BY ship_days DESC"

# SLA check — DATEDIFF, DATEADD and EXTRACT can be compared in WHERE (other scalar functions are SELECT-only for now)
csvql "SELECT order_id, customer_name, DATEDIFF('hour', ordered_at, picked_at) AS hrs FROM 'orders.csv' WHERE DATEDIFF('hour', ordered_at, picked_at) > 2"

# Average processing time by status
csvql "SELECT status, AVG(DATEDIFF('minute', ordered_at, packaged_at)) AS avg_proc_min FROM 'orders.csv' WHERE packaged_at != '' GROUP BY status ORDER BY avg_proc_min"

# DATEADD — compute SLA deadlines
csvql "SELECT order_id, ordered_at, DATEADD('hour', 2, ordered_at) AS pick_deadline FROM 'orders.csv'"

# Estimated delivery date (ship date + 2 days)
csvql "SELECT order_id, shipped_at, DATEADD('day', 2, shipped_at) AS est_delivery FROM 'orders.csv' WHERE shipped_at != ''"

# Supported units for both functions: second, minute, hour, day, week, month (approx 30 days), year (approx 365 days)
csvql "SELECT order_id, DATEDIFF('second', ordered_at, picked_at) AS pick_secs FROM 'orders.csv'"
csvql "SELECT order_id, DATEADD('week', -1, delivered_at) AS sent_reminder FROM 'orders.csv'"
```

```bash
# Relative to now: the clock is fixed once per query
csvql "SELECT COUNT(*) FROM 'events.csv' WHERE created_at >= CURRENT_DATE"
csvql "SELECT id, NOW() AS queried_at FROM 'events.csv' LIMIT 5"

# Pin the clock for a reproducible run
CSVQL_NOW="2026-03-05 07:08:09" csvql "SELECT CURRENT_DATE, NOW() FROM 'events.csv' LIMIT 1"
```

**Mixed formats work automatically** — a single CSV can have some dates as `2026-01-15 09:30:00`, others as `01/15/2026 08:00:00`, and `DATEDIFF` handles them all.

## JOIN Examples

```bash
# Basic INNER JOIN — select columns from both tables using aliases
csvql "SELECT e.name, d.dept_name FROM 'employees.csv' e INNER JOIN 'departments.csv' d ON e.dept_id = d.id"

# Bare JOIN (INNER is optional)
csvql "SELECT e.name, d.dept_name FROM 'employees.csv' e JOIN 'departments.csv' d ON e.dept_id = d.id"

# JOIN with WHERE — filter on joined columns
csvql "SELECT e.name, d.dept_name FROM 'employees.csv' e JOIN 'departments.csv' d ON e.dept_id = d.id WHERE d.dept_name = 'Engineering'"

# SELECT * on join returns all columns from both tables
csvql "SELECT * FROM 'orders.csv' o JOIN 'customers.csv' c ON o.customer_id = c.id"

# JOIN with LIMIT
csvql "SELECT e.name, d.dept_name FROM 'employees.csv' e JOIN 'departments.csv' d ON e.dept_id = d.id LIMIT 10"
```

# LEFT JOIN keeps every employee, with an empty dept_name where there is no match
csvql "SELECT e.name, d.dept_name FROM 'employees.csv' e LEFT JOIN 'departments.csv' d ON e.dept_id = d.id"

# Chained joins
csvql "SELECT o.id, c.name, p.title FROM 'orders.csv' o JOIN 'customers.csv' c ON o.customer_id = c.id LEFT JOIN 'products.csv' p ON o.product_id = p.id"
```

## Arithmetic Examples

```bash
# In the SELECT list, with an alias
csvql "SELECT id, price * qty AS total FROM 'orders.csv'"

# Precedence and parentheses: * before +, parentheses first
csvql "SELECT price + qty * 2, (price + qty) / 2 FROM 'orders.csv'"

# In WHERE, inside an aggregate, and over aggregate results
csvql "SELECT region, SUM(price * qty) AS revenue FROM 'orders.csv' WHERE price * qty > 100 GROUP BY region"
csvql "SELECT SUM(revenue) / COUNT(*) AS avg_revenue FROM 'orders.csv'"
```

## Quoted Identifiers and Excel Examples

```bash
# Column names with spaces: three equivalent spellings; the header prints as First Name
csvql "SELECT \"First Name\", [Last Name], `Employee ID` FROM 'staff.csv'"

# Leading zeros: quote the literal so it compares as text
csvql "SELECT * FROM 'accounts.csv' WHERE code = '007'"

# First worksheet of an Excel file
csvql "SELECT region, SUM(amount) FROM 'sales.xlsx' GROUP BY region"

# TSV needs the delimiter
csvql "SELECT name FROM 'data.tsv'" -d '\t'
```

**Join notes:**
- Table aliases are required when using qualified column references (`alias.col`)
- A column name that more than one table has must be written with its table (`a.id`); alone it is an error
- The right table is indexed in memory (the hash and place of each row, not the rows themselves); the left table is streamed. Put the smaller file on the right
- An empty join key matches nothing, not even another empty key: it is NULL, as in SQL. A `LEFT JOIN` still keeps the row
- Without `ORDER BY`, rows come out in the left table's order

## Simple Mode

Positional args: `csvql <file> [columns] [filter] [limit] [sort]`

```bash
csvql data.csv "name,salary" "age>30" 10 "salary:desc"
```

See [SIMPLE_QUERY_LANGUAGE.md](SIMPLE_QUERY_LANGUAGE.md) for the full reference.
