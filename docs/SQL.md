# SQL Engine & Interactive CLI (`fdb-sql`)

`fdb` includes a **100% synchronous, OLTP-first SQL engine** ([`src/sql/`](../src/sql/), and [`crates/fdb-query/src/sql/`](../crates/fdb-query/src/sql/) for queries) built on [`sqlparser`](https://crates.io/crates/sqlparser) (`0.64`, `PostgreSqlDialect`) with zero async runtime overhead (`no tokio`), microsecond OLTP fast paths, prepared statement plan caching, vectorized Apache Arrow PAX scan pushdown, MVCC transactions, and native SQL compilation into live DBSP materialized views.

This document is the user-facing SQL language, operator/function, type-system, and `fdb-sql` CLI reference. For compiler IR, decorrelation, and cost-based optimizer internals, see [SQL_INTERNALS.md](SQL_INTERNALS.md). For the morsel-driven vectorized pipeline, spilling, and memory limits, see [EXECUTION.md](EXECUTION.md).

---

## 1. Design Rationale: Why a Custom Synchronous Engine on `sqlparser`?

Because `fdb` is an **OLTP-first HTAP storage engine** (~1.4 µs point reads, ~3.5 µs MVCC updates on 32 KiB pages, synchronous `std::sync` buffer pool and WAL), routing every query through an OLAP-oriented async engine introduces significant OLTP downsides:

- **Planning & batching overhead:** 200 µs–1+ ms per query (100×–1,000× slower than `fdb`'s point primitives) plus unnecessary `VALUES -> Arrow RecordBatch -> Vec<Value>` round-trips on single-row inserts.
- **Async/blocking impedance mismatch:** Running synchronous `pread`/`pwrite`/`fdatasync` inside an async executor risks stalling worker threads, while blocking-pool hops add latency to microsecond operations.
- **OLTP semantics & index integration:** Prepared physical plan caching, `RETURNING`, `BEGIN`/`COMMIT`/`ROLLBACK` MVCC snapshot management, and B+ tree secondary index scans / index nested-loop joins fit naturally into a synchronous planner tailored directly to `fdb`.

Using `sqlparser` alone keeps the dependency footprint small while retaining full control over OLTP fast paths, Arrow PAX scan pushdown, and DBSP view compilation.

---

## 2. Compilation & Execution Pipeline

A SQL statement passes through four stages: **parsing & binding** ([`statement/`](../src/sql/statement/mod.rs), [`binder/`](../crates/fdb-query/src/sql/binder/mod.rs)) to a typed HIR, **logical IR lowering** ([`lower.rs`](../crates/fdb-query/src/sql/ir/lower.rs)) to a `PlanGraph`, **stratified optimization** ([`crates/fdb-query/src/sql/opt/`](../crates/fdb-query/src/sql/opt/)), and **target lowering** ([`planner.rs`](../crates/fdb-query/src/sql/planner.rs)) into either an OLTP fast path or a vectorized `PipelinePlan` executed by [`executor.rs`](../src/sql/executor.rs) and [`crates/fdb-query/src/exec/pipeline/`](../crates/fdb-query/src/exec/pipeline/).

```mermaid
flowchart TB
    SQL["SQL String + Optional Positional Params ($1, $2, ...)"] --> PARSE["Parse & Bind (src/sql/statement/, crates/fdb-query/src/sql/binder/)\nsqlparser 0.64 PostgreSqlDialect -> HIR"]
    PARSE --> IR["Logical IR Lowering (crates/fdb-query/src/sql/ir/lower.rs)\nPlanGraph + Apply nodes + validation"]
    IR --> OPT["Stratified Optimizer (crates/fdb-query/src/sql/opt/)\nDecorrelate -> Rewrites -> Join Order -> Access Paths"]
    OPT --> PLAN["Target Lowering (crates/fdb-query/src/sql/planner.rs, statement_plan.rs)\nOLTP fast path or PipelinePlan"]

    PLAN -- "PreparedStatement\n(cached PhysicalPlan + catalog stamps)" --> EXEC["Synchronous Executor (src/sql/executor.rs)\nAutocommit or explicit BEGIN..COMMIT"]

    EXEC --> FastPaths["OLTP Fast Paths\nPointGet / PointUpdate / PointDelete / ValuesInsert"]
    EXEC --> Pipe["Vectorized Pipeline (crates/fdb-query/src/exec/pipeline/)\nPaxScan / IndexScan / Joins / Agg / Sort / Window"]
    EXEC --> DDLViews["DDL, Transactions & DBSP Views\nCatalog DDL, BEGIN/COMMIT/ROLLBACK, Materialized Views"]
```

For the full IR specification, rewrite rules, DPccp join enumeration, and access-path extraction, see [SQL_INTERNALS.md](SQL_INTERNALS.md). For pipeline scheduling, vectorized expression evaluation, and bounded-memory spilling, see [EXECUTION.md](EXECUTION.md).

---

## 3. Data Types, Literals & Identifiers

### 3.1 Data Types & SQL Aliases

Type mapping is implemented in `sql_data_type_to_fdb` ([`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)) over the nine scalar types (`ScalarType`) and bounded-depth typed arrays (`DataType::List { elem: ScalarType, depth: NonZeroU8 }`) defined in [`crates/fdb-query/src/types.rs`](../crates/fdb-query/src/types.rs).

| `fdb::DataType` | Accepted SQL Type Names | Arrow Representation | PAX Slot Width | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `Bool` | `BOOL`, `BOOLEAN` | `Boolean` | 1 bit (packed) | `ceil(N / 64) * 8` bytes per column array |
| `Int32` | `INT`, `INTEGER`, `INT4`, `INT32`, `SMALLINT`, `INT2`, `INT16`, `TINYINT` | `Int32` | 4 bytes | Checked overflow in arithmetic; length modifiers like `INT(11)` are ignored |
| `Int64` | `BIGINT`, `INT8`, `INT64` | `Int64` | 8 bytes | Default type for integer literals fitting in `i64` |
| `UInt64` | `UINT64`, `UBIGINT`, `U64`, `BIGINT UNSIGNED`, `INT8 UNSIGNED` | `UInt64` | 8 bytes | Matches `_row_id` type |
| `Float32` | `REAL`, `FLOAT4`, `FLOAT32`, `FLOAT(1)` to `FLOAT(24)` | `Float32` | 4 bytes | IEEE-754 `total_cmp` ordering everywhere (see [§4.2](#42-exact-numeric-comparisons--ieee-754-total-ordering)) |
| `Float64` | `FLOAT`, `DOUBLE`, `DOUBLE PRECISION`, `FLOAT8`, `FLOAT64`, `FLOAT(25)` to `FLOAT(53)` | `Float64` | 8 bytes | Default type for decimal/scientific literals |
| `Timestamp` | `TIMESTAMP`, `DATETIME` | `Timestamp(Microsecond, None)` | 8 bytes (`i64` µs) | Microseconds since Unix epoch (`1970-01-01 00:00:00 UTC`); precision/timezone modifiers are ignored |
| `VarChar` | `VARCHAR`, `TEXT`, `STRING`, `CHAR`, `CHARACTER`, `CHARACTER VARYING`, `CHAR VARYING`, `NVARCHAR` | `Utf8View` | 16 bytes (`ByteView`) | Unbounded UTF-8; length modifiers like `VARCHAR(64)` are parsed and ignored |
| `VarBytes` | `VARBINARY`, `BINARY`, `BYTEA`, `BLOB`, `BYTES`, `VARBYTES` | `BinaryView` | 16 bytes (`ByteView`) | Arbitrary byte slices; supports hex literals `X'deadbeef'` |
| `List { elem, depth }` | `T[]`, `T[][]` (depth `1..=4`), `T ARRAY` | Nested Arrow `List` (`i32` offsets, depth `1..=4`) | 16-byte `VarSlot` with packed list payload | Homogeneous typed arrays with nullable elements; bounded by `MAX_LIST_DEPTH = 4` and `MAX_ARRAY_ELEMENTS = 1 << 24` elements per value |

> **SQL types not supported:** `DECIMAL` / `NUMERIC`, `DATE`, `TIME`, stored `INTERVAL`, `UUID`, `JSON` / `JSONB`, arrays nested beyond depth `4`, enums, and composite types are rejected at bind time with `Error::SqlPlan`.

### 3.2 Literals & Positional Parameters

Literal binding is implemented in `bind_literal_value_hir` and `bind_hir_expr_inner` ([`crates/fdb-query/src/sql/binder/expr.rs`](../crates/fdb-query/src/sql/binder/expr.rs)):

| Syntax | Bound `fdb::Value` / `DataType` | Notes |
| :--- | :--- | :--- |
| `NULL` | `Value::Null` (untyped) | Takes its type from surrounding context or defaults to `VARCHAR` in `SELECT NULL` |
| `TRUE`, `FALSE` | `Value::Bool` (`BOOL`) | Case-insensitive keywords |
| `42`, `9223372036854775807` | `Value::Int64` (`INT64`) | Parsed as `i64` first |
| `9223372036854775808` .. `18446744073709551615` | `Value::UInt64` (`UINT64`) | Positive integers exceeding `i64::MAX` fall back to `u64` |
| `3.14`, `1e20`, `18446744073709551616` | `Value::Float64` (`FLOAT64`) | Any numeric token not fitting in `i64`/`u64` falls back to `f64` |
| `'hello'` | `Value::VarChar` (`VARCHAR`) | Single-quoted string; escape a single quote with `''` |
| `X'deadbeef'`, `x'0102'` | `Value::VarBytes` (`VARBYTES`) | Hex string literal; must contain an even number of ASCII hex digits (optional `0x`/`0X` prefix also accepted by `decode_hex_bytes`) |
| `TIMESTAMP '2026-05-01 12:30:00'`, `INT '42'` | Coerced via `coerce_value` | Any supported SQL type name followed by a string literal (`AstExpr::TypedString`) |
| `ARRAY[1, 2, NULL]`, `ARRAY[]::BIGINT[]` | `Value::List` (`List { elem, depth }`) | Homogeneous array literal up to depth `4`; an untyped empty `ARRAY[]` must be explicitly cast (`ARRAY[]::T[]`) |
| `'{1,2,NULL}'::BIGINT[]`, `'{{1,2},{3,NULL}}'::BIGINT[][]` | `Value::List` (`List { elem, depth }`) | PostgreSQL array literal string cast via `CAST(VARCHAR AS T[])` |
| `ARRAY(SELECT expr ...)` | `Value::List` (`List { elem, depth }`) | Single-column array subquery (correlated or uncorrelated); preserves `ORDER BY` and yields an empty array `[]` when the subquery returns 0 rows |
| `$1`, `$2`, ... | `BoundExpr::Param { index }` | 1-based PostgreSQL positional parameters for `execute_params` / `execute_prepared`. `?`, `$0`, and named parameters (`:name`) are rejected with `Error::SqlParse`. |

**A parameter has no type while its query is checked.** It takes one from what is next to it, for example the other branch of a `UNION`, and `SELECT $1` is a `VARCHAR`. If the type matters, write `CAST($1 AS BIGINT)`.

In a [`LocalQuery`](../crates/fdb-query/src/local.rs), the app declares the types of the parameters, so they differ there:

| Query with the number `1` as `$1` | `execute_params` | `LocalQuery`, `$1` declared as `BIGINT` |
| :--- | :--- | :--- |
| `SELECT $1` | `VARCHAR` | `BIGINT` |
| `SELECT $1 UNION ALL SELECT 'a'` | `VARCHAR`, the number becomes `'1'` | Error, as with `CAST(1 AS BIGINT)` |
| `SELECT id FROM t WHERE name = $1` | Error when the first row is compared | Error of `LocalQuery::new`, without rows |

In both, `ORDER BY $1` and `GROUP BY $1` never refer to a column by its position.

### 3.3 Identifiers, Case Folding & System Columns

- **Case folding (`normalize_ident`, [`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)):** Follows PostgreSQL rules. Unquoted identifiers fold to ASCII lowercase (`SELECT Name` → `name`); double-quoted identifiers preserve exact case (`"MixedCase"`).
- **Table aliases (`BoundRelation::matches_qualifier`, [`crates/fdb-query/src/sql/binder/hir.rs`](../crates/fdb-query/src/sql/binder/hir.rs)):** An explicit table alias hides the underlying table/CTE/view name within that query block (`FROM items AS i` requires `i.price`, not `items.price`). Unaliased derived tables (`FROM (SELECT 1 AS x)`) have no qualifier.
- **Virtual system column (`_row_id`):** Every base table exposes a read-only virtual column `_row_id: UINT64` holding the stable clustered B+ tree `RowId`.
  - Excluded from `SELECT *`, `SELECT t.*`, and `RETURNING *`.
  - Rejected as a column name in `CREATE TABLE`, `ALTER TABLE ADD COLUMN`, `CREATE INDEX`, `INSERT`, `UPDATE`, `ON CONFLICT DO UPDATE`, `CREATE VIEW`, and `CREATE MATERIALIZED VIEW` (`WHERE`, `GROUP BY`, `SELECT`, or `JOIN ON`).
  - Readable everywhere else: `SELECT _row_id`, `WHERE _row_id = 42`, `JOIN ... ON o.user_id = u._row_id`, `ORDER BY _row_id`, and `RETURNING _row_id, *`.
- **Reserved column name (`_weight`):** `RESERVED_COLUMN_NAMES` ([`src/sql/statement/ddl.rs`](../src/sql/statement/ddl.rs)) reserves both `_row_id` and `_weight` against being created as user columns in `CREATE TABLE` or `ALTER TABLE ADD COLUMN`. Unlike `_row_id`, `_weight` is not a readable column (`SELECT _weight` fails with `unknown column '_weight'`); Z-set weights travel out-of-band in the CDC log (see [CDC.md](CDC.md)).

---

## 4. Type Coercion, Numeric Rules & Three-Valued Logic

### 4.1 Numeric Arithmetic Promotion & Overflow

Binary arithmetic operators (`+`, `-`, `*`, `/`, `%`) promote their operands using `promote_numeric_type` ([`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)), then coerce both operands to the common type via `coerce_value` and evaluate in `eval_arith_scalar` ([`crates/fdb-query/src/sql/expr.rs`](../crates/fdb-query/src/sql/expr.rs)) or `eval_binary_arith` ([`crates/fdb-query/src/exec/vec_expr/mod.rs`](../crates/fdb-query/src/exec/vec_expr/mod.rs)).

| Left \ Right | `INT32` | `INT64` | `UINT64` | `FLOAT32` | `FLOAT64` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`INT32`** | `INT32` | `INT64` | `INT64` | `FLOAT64` | `FLOAT64` |
| **`INT64`** | `INT64` | `INT64` | `INT64` | `FLOAT64` | `FLOAT64` |
| **`UINT64`** | `INT64` | `INT64` | `UINT64` | `FLOAT64` | `FLOAT64` |
| **`FLOAT32`** | `FLOAT64` | `FLOAT64` | `FLOAT64` | `FLOAT32` | `FLOAT64` |
| **`FLOAT64`** | `FLOAT64` | `FLOAT64` | `FLOAT64` | `FLOAT64` | `FLOAT64` |

Key arithmetic rules:

- **Mixed signed/unsigned integers:** Combining `UINT64` with `INT32` or `INT64` promotes to `INT64`; any `UINT64` operand exceeding `i64::MAX` raises `Error::SqlExec("integer ... out of range for INT64")`.
- **Checked integer arithmetic:** `INT32`, `INT64`, and `UINT64` operations (`+`, `-`, `*`, `/`, `%`, unary `-`, and `ABS`) use checked Rust arithmetic and raise `Error::SqlExec` on overflow (including `i32::MIN / -1`, `i32::MIN % -1`, `i64::MIN / -1`, `i64::MIN % -1`, `0u64 - 1u64`, and `ABS(i64::MIN)`).
- **Division and modulo by zero:** Always raises `Error::SqlExec` — for integers (`"division by zero"` / `"modulo by zero"`) **and** for floats (`0.0` or `-0.0` raises `"division by zero"` rather than producing `Infinity` or `NaN`).
- **Integer division:** Truncates toward zero (standard Rust `/` and `%`).
- **Float arithmetic overflow:** Follows IEEE-754 (e.g., `1e308 * 10.0` yields `inf`; `inf - inf` yields `NaN`).
- **Non-numeric types:** Arithmetic on `BOOL`, `TIMESTAMP`, `VARCHAR`, or `VARBYTES` raises `Error::SqlExec`.

### 4.2 Exact Numeric Comparisons & IEEE-754 Total Ordering

Comparison semantics (`sql_compare` in [`crates/fdb-query/src/sql/expr.rs`](../crates/fdb-query/src/sql/expr.rs), `SqlNumber` in [`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs), and `OrdValue` in [`crates/fdb-query/src/types.rs`](../crates/fdb-query/src/types.rs)) are shared consistently across scalar evaluation, vectorized filters, PAX scan pushdown (`numeric_comparison_pivot`), secondary index probes, `_row_id` point fast paths (`row_id_comparison_pivot`), hash joins, `ORDER BY`, `GROUP BY`, `DISTINCT`, and DBSP views:

1. **Exact cross-type numeric comparisons (`SqlNumber`):**
   - `INT32`, `INT64`, and `UINT64` are compared exactly in `i128` (`u64::MAX > -1` is `true`, never wraps).
   - Comparing an integer against `FLOAT32` or `FLOAT64` compares the exact `i128` value against the float without rounding large 64-bit integers to `f64` (`9007199254740993 > 9007199254740992.0` is `true`; `3 = 3.5` is `false`; `3 < 3.5` is `true`).
   - An integral float in `[i64::MIN, 2^64)` (other than `-0.0`) shares the exact same comparison and hash-join key as the equal integer (`3 = 3.0` is `true`).
2. **IEEE-754 `total_cmp` for floats:**
   - Every float comparison uses Rust's `f32::total_cmp` / `f64::total_cmp` total order:
     $$-\text{NaN} < -\infty < \dots < -0.0 < +0.0 < \dots < +\infty < +\text{NaN}$$
   - Consequently:
     - **`-0.0 = +0.0` is `false`**, **`-0.0 = 0` is `false`**, and **`-0.0 < +0.0` is `true`**.
     - **`NaN = NaN` is `true`** (for identical bit patterns), **`+NaN > +Infinity` is `true`**, and **`-NaN < -Infinity` is `true`**.
     - A `UNIQUE` index accepts both `-0.0` and `+0.0` as distinct keys.
     - Widening `FLOAT32` NaNs to `FLOAT64` preserves the sign bit and payload (`widen_float` in [`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)), and CLI/`CAST(... AS VARCHAR)` renders negative NaN explicitly as `-NaN`.
3. **Timestamp vs. string comparisons:** Comparing `TIMESTAMP` with `VARCHAR` parses the string with `parse_timestamp_micros` and compares microsecond values (`TIMESTAMP '2026-05-01 12:30:00' = '2026-05-01T12:30:00Z'` is `true`). Comparing `TIMESTAMP` with an integer requires an explicit `CAST`.
4. **Incompatible types:** Comparing unrelated non-NULL types (such as `INT64` and `VARCHAR`, or `BOOL` and `INT32`) raises `Error::SqlExec("cannot compare <T1> and <T2>")`.

```sql
SELECT
    9007199254740993 > 9007199254740992.0 AS exact_i64_vs_f64,
    -0.0 = 0.0 AS neg_zero_eq,
    -0.0 < 0.0 AS neg_zero_lt,
    CAST('NaN' AS DOUBLE) > CAST('Infinity' AS DOUBLE) AS nan_gt_inf,
    CAST('-NaN' AS DOUBLE) < CAST('-Infinity' AS DOUBLE) AS neg_nan_lt_neg_inf;
-- Result: true | false | true | true | true
```

### 4.3 Explicit Casting & Coercion Matrix

`CAST(expr AS type)`, PostgreSQL shorthand `expr::type`, typed string literals (`TYPE '...'`), `INSERT`/`UPDATE` column assignment, and `DEFAULT` values all use `coerce_value` ([`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)) (and its vectorized mirror `eval_cast` in [`crates/fdb-query/src/exec/vec_expr/mod.rs`](../crates/fdb-query/src/exec/vec_expr/mod.rs)). `NULL` casts to `NULL` for every target type.

| Source \ Target | `BOOL` | `INT32` | `INT64` | `UINT64` | `FLOAT32` | `FLOAT64` | `TIMESTAMP` | `VARCHAR` | `VARBYTES` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`BOOL`** | identity | error | error | error | error | error | error | `'true'` / `'false'` | error |
| **`INT32`** | error | identity | widen | checked `>= 0` | `as f32` | exact `f64` | raw µs (`i64`) | decimal string | error |
| **`INT64`** | error | checked range | identity | checked `>= 0` | `as f32` | `as f64` | raw µs (`i64`) | decimal string | error |
| **`UINT64`** | error | checked range | checked range | identity | `as f32` | `as f64` | checked `i64` µs | decimal string | error |
| **`FLOAT32`** | error | round + bounds | round + bounds | round + bounds | identity | exact `f64` | error | display (`-NaN` kept) | error |
| **`FLOAT64`** | error | round + bounds | round + bounds | round + bounds | checked `f32` | identity | error | display (`-NaN` kept) | error |
| **`TIMESTAMP`** | error | error | raw µs (`i64`) | error | error | error | identity | ISO-8601 UTC | error |
| **`VARCHAR`** | parse bool | parse `i32` | parse `i64` | parse `u64` | parse `f32` | parse `f64` | parse ISO-8601 or `i64` | identity | UTF-8 bytes |
| **`VARBYTES`** | error | error | error | error | error | error | error | UTF-8 decode (checked) | identity |

Specific conversion rules:

- **Float to integer (`float_to_integer`, [`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)):** Rounds to the nearest integer, and to the even one of two that are equally near (`-1.9 → -2`, `2.5 → 2`, `5.5 → 6`), like PostgreSQL. Rejects `NaN`, `±Infinity`, and out-of-range values with `Error::SqlExec`. For `UINT64`, any negative float (even `-0.5`) is rejected (`0.0 <= value < 2^64`).
- **Too large for a float:** A finite number that would become infinite is an error, in `CAST(1e300 AS REAL)`, in `CAST('1e999' AS DOUBLE)` and as a literal (`1e999`). Write `CAST('Infinity' AS DOUBLE)` if you mean infinity.
- **Decimals are only rounded on request:** A `CAST`, the type of a column that is written and a typed literal are such requests. If an expression of an integer type gets a value with decimals in any other way, for example from a parameter, the statement fails and asks for a `CAST`.
- **String to `BOOL`:** Trims whitespace and matches ASCII case-insensitively: `'true'`, `'t'`, `'1'`, `'yes'` → `true`; `'false'`, `'f'`, `'0'`, `'no'` → `false`; anything else fails with `Error::SqlExec`.
- **String to `TIMESTAMP` (`parse_timestamp_micros`, [`crates/fdb-query/src/sql/types.rs`](../crates/fdb-query/src/sql/types.rs)):**
  - Trims whitespace. If the whole string parses as a signed 64-bit integer, interprets it as raw microseconds since Unix epoch.
  - Otherwise parses proleptic Gregorian ISO-8601: `YYYY-MM-DD[ (T|t| ) HH:MM[:SS][.ffffff] ][Z|z]`.
  - Validates calendar leap years and days in month (e.g., rejects `2025-02-29`, `1900-02-29`, `2026-04-31`; accepts `2000-02-29`), hours `0..24`, minutes/seconds `0..60`, and `i64` microsecond overflow.
  - Fractional seconds with fewer than 6 digits are right-padded with zeros (`.5` → `.500000`); more than 6 digits are truncated to microseconds.
  - Numeric timezone offsets (such as `+02:00`) are not supported; only an optional trailing `Z`/`z` is accepted.
- **`TIMESTAMP` to `VARCHAR` (`format_timestamp_micros`):** Formats as `YYYY-MM-DD HH:MM:SS` when sub-second microseconds are `0`, or `YYYY-MM-DD HH:MM:SS.ffffff` otherwise.
- **`VARBYTES` to `VARCHAR`:** `CAST(bytes AS VARCHAR)` validates and decodes UTF-8 (`CAST(X'6869' AS VARCHAR)` → `'hi'`; invalid UTF-8 raises `Error::SqlExec`). In contrast, CLI display, `||`, and `CONCAT` format `VARBYTES` using `format_value` as lowercase hex `\xdeadbeef`.
- **Array casts (`List` ↔ `List`, `VARCHAR` → `List`, `List` → `VARCHAR`):** `CAST(arr AS T[])` converts elements recursively at matching depth via `coerce_value` (preserving element `NULL`s and enforcing range/overflow checks). `CAST(str AS T[])` parses PostgreSQL `{...}` array syntax (supporting double-quoted elements with `\"` / `\\` escapes, unquoted `NULL`, and nested braces up to depth `4`). `CAST(arr AS VARCHAR)` formats arrays as `{...}`. Casting between mismatched nesting depths raises `Error::SqlPlan` / `Error::SqlExec`.

```sql
SELECT
    CAST(2147483646.9 AS INT32) AS round_i32,
    CAST(-1.9 AS INT64) AS round_i64,
    CAST('2026-05-01T12:30:00Z' AS TIMESTAMP) AS ts,
    CAST(TIMESTAMP '1970-01-01 00:00:01' AS INT64) AS ts_us,
    CAST(X'6869' AS VARCHAR) AS bytes_to_str,
    CAST('hi' AS VARBYTES) AS str_to_bytes;
-- Result: 2147483647 | -1 | 2026-05-01 12:30:00 | 1000000 | hi | \x6869
```

### 4.4 Set Operation, `VALUES`, `CASE` & `COALESCE` Type Unification

- **`UNION` / `INTERSECT` / `EXCEPT` and `VALUES` (`unify_column_types`, [`crates/fdb-query/src/sql/binder/query.rs`](../crates/fdb-query/src/sql/binder/query.rs)):**
  - Untyped `NULL` or parameter positions adopt the other branch's type.
  - Equal types stay as-is; distinct numeric types promote via `promote_numeric_type`; `TIMESTAMP` + `VARCHAR` unifies to `TIMESTAMP`; matching-depth `List` types unify their element types recursively (e.g., `INT32[]` + `INT64[]` → `INT64[]`).
  - Any other pair fails at bind time with `Error::SqlPlan`. If all rows in a `VALUES` column are untyped `NULL`, its column type defaults to `VARCHAR`.
- **`CASE` and `COALESCE`:**
  - Binding, logical planning and vector evaluation share the [branch rules](../crates/fdb-query/src/sql/types.rs). Untyped NULLs do not constrain the result. Equal types stay unchanged. `INT32` and `INT64` widen to `INT64`. A float paired with `INT32` or a different float type widens to `FLOAT64`.
  - If all arms are numbers and at least one is a float, the result is `FLOAT64`, also for `INT64` and `UINT64`. The same holds for `GREATEST` and `LEAST`. Integers above 2^53 can lose their last digits there, as in PostgreSQL.
  - A mix of text and numbers has no single static type. Runtime values keep their original types until an explicit output conversion. Only active arms are evaluated.
  - Unary negation of `UINT64` has checked `INT64` output.

### 4.5 NULL Semantics & Three-Valued Logic (3VL)

`fdb` implements strict SQL three-valued logic (`TRUE`, `FALSE`, `NULL` / unknown) in both the scalar evaluator ([`crates/fdb-query/src/sql/expr.rs`](../crates/fdb-query/src/sql/expr.rs)) and the vectorized evaluator ([`crates/fdb-query/src/exec/vec_expr/mod.rs`](../crates/fdb-query/src/exec/vec_expr/mod.rs)):

#### Boolean Truth Tables (`AND`, `OR`, `NOT`)

| `A` | `B` | `A AND B` | `A OR B` | `NOT A` |
| :--- | :--- | :--- | :--- | :--- |
| `TRUE` | `TRUE` | `TRUE` | `TRUE` | `FALSE` |
| `TRUE` | `FALSE` | `FALSE` | `TRUE` | `FALSE` |
| `TRUE` | `NULL` | `NULL` | `TRUE` | `FALSE` |
| `FALSE` | `TRUE` | `FALSE` | `TRUE` | `TRUE` |
| `FALSE` | `FALSE` | `FALSE` | `FALSE` | `TRUE` |
| `FALSE` | `NULL` | `FALSE` | `NULL` | `TRUE` |
| `NULL` | `TRUE` | `NULL` | `TRUE` | `NULL` |
| `NULL` | `FALSE` | `FALSE` | `NULL` | `NULL` |
| `NULL` | `NULL` | `NULL` | `NULL` | `NULL` |

- **Short-circuiting:** Both `eval_expr` and `eval_bool_chain` short-circuit left-to-right for `FALSE AND <fallible>` and `TRUE OR <fallible>` (e.g., `x != 0 AND 10 / x > 1` skips division when `x = 0`). Rows where the left side is `NULL` still evaluate the right side because `NULL AND FALSE` is `FALSE` and `NULL OR TRUE` is `TRUE`.
- **Order across joins and subqueries:** The order of conditions is only guaranteed among conditions on the same table. The optimizer may evaluate a condition below a join, grouping, `EXISTS` or `IN (SELECT ...)`, and therefore on rows which these would remove. This also applies to conditions on a view that contains them. Protect an expression that can fail with `CASE`, for example `CASE WHEN x <> 0 THEN 10 / x > 1 END`.
- **Predicate positions (`WHERE`, `HAVING`, `JOIN ON`, searched `CASE WHEN`):** Only `TRUE` passes; both `FALSE` and `NULL` are treated as falsy (`eval_predicate`). Non-boolean expressions in boolean positions raise `Error::SqlExec`.
- **Standard comparisons vs. `IS [NOT] DISTINCT FROM`:** `=`, `!=`/`<>`, `<`, `<=`, `>`, `>=` return `NULL` whenever either side is `NULL` (`NULL = NULL` → `NULL`). `IS DISTINCT FROM` and `IS NOT DISTINCT FROM` always return a non-null `BOOL` (`NULL IS NOT DISTINCT FROM NULL` → `true`).
- **`BETWEEN`:** `x BETWEEN lo AND hi` evaluates `(x >= lo) AND (x <= hi)` under 3VL: `5 BETWEEN NULL AND 10` → `NULL`, while `15 BETWEEN NULL AND 10` → `false` (because `15 <= 10` is `false`). `NOT BETWEEN` negates that 3VL result.
- **`IN (...)` / `NOT IN (...)`:**
  - If the left-hand side is `NULL`, the result is `NULL` (even for an empty-match check).
  - `1 IN (1, NULL)` → `true`; `2 IN (1, NULL)` → `NULL`.
  - `1 NOT IN (1, NULL)` → `false`; `2 NOT IN (1, NULL)` → `NULL` (falsy in `WHERE`).
- **Grouping, `DISTINCT`, sorting, and `UNIQUE`:**
  - `GROUP BY` and `SELECT DISTINCT` treat all `NULL`s in a column as equal (one group / one distinct row).
  - `ORDER BY` defaults to PostgreSQL order: `ASC` implies `NULLS LAST`, `DESC` implies `NULLS FIRST` (overridable with explicit `NULLS FIRST` / `NULLS LAST`).
  - `UNIQUE` indexes use SQL `NULLS DISTINCT` semantics: multiple rows with `NULL` in an indexed column are permitted.
- **String concatenation:** `a || b` returns `NULL` if either operand is `NULL`; `CONCAT(a, b, ...)` ignores `NULL` arguments and never returns `NULL`.

---

## 5. SQL Statement Reference

Multiple statements in one script (via `SqlSession::execute_batch` or `fdb-sql`) are split on `;` by `parse_sql_statements` ([`src/sql/statement/parse.rs`](../src/sql/statement/parse.rs)). `SqlSession::execute` and `SqlSession::prepare` accept a single statement.

### 5.1 DDL & Maintenance

> **Transaction restriction:** Permanent DDL (including `TRUNCATE` of any permanent table), `VACUUM`, and `CHECKPOINT` is rejected inside an explicit `BEGIN ... COMMIT` block (`Error::SqlExec`).

> **Copies of another database:** Only its subscription may change a [copied table](RUST_API.md#copying-tables-of-another-database-ingestsubscriberrs). DML on it, directly or through a view, `TRUNCATE`, `DROP TABLE`, `ADD COLUMN`, a rename and `CREATE UNIQUE INDEX` fail with `Error::ReplicatedTableReadOnly`. Subscriptions are created in Rust, not in SQL.

#### `CREATE TABLE`

```sql
CREATE TABLE [IF NOT EXISTS] table_name (
    col_name data_type [NOT NULL | NULL] [DEFAULT const_expr]
        [[CONSTRAINT cname] PRIMARY KEY [NOT DEFERRABLE] [INITIALLY IMMEDIATE] [USING BTREE]]
        [[CONSTRAINT cname] UNIQUE [NULLS DISTINCT] [NOT DEFERRABLE] [INITIALLY IMMEDIATE] [USING BTREE]]
    [, ...]
    [, [CONSTRAINT cname] PRIMARY KEY (col_name [, ...])]
    [, [CONSTRAINT cname] UNIQUE [NULLS DISTINCT] (col_name [, ...])]
);

CREATE TABLE [IF NOT EXISTS] table_name [(col_alias [, ...])] AS
    select_query [WITH [NO] DATA];
```

- Columns are nullable by default unless `NOT NULL` or `PRIMARY KEY` is specified.
- `DEFAULT` accepts any constant expression (no column references or parameters), evaluated once at `CREATE TABLE` time and coerced to the column type.
- `PRIMARY KEY` forces `NOT NULL` on every key column and creates a unique primary-key B+ tree index (default name `<table>_pkey`). Only one `PRIMARY KEY` per table is allowed.
- `UNIQUE` creates a unique secondary B+ tree index (default name `<table>_<col1>_<col2>_key`) with `NULLS DISTINCT` semantics.
- Constraint enforcement is **immediate on every write**. `NOT DEFERRABLE` and `INITIALLY IMMEDIATE` are accepted; `DEFERRABLE`, `INITIALLY DEFERRED`, `NOT ENFORCED`, `NULLS NOT DISTINCT`, `INCLUDE (...)`, and non-`BTREE` `USING` methods are rejected at bind time.
- **`CREATE TABLE ... AS` (CTAS):** Infers column types from `select_query` (rejecting untyped `NULL` or parameter output columns without an explicit `CAST`) and creates nullable columns with no constraints. Optional bare column aliases `(col_alias, ...)` override output column names. `WITH NO DATA` creates an empty table without executing the query; `IF NOT EXISTS` short-circuits before running `select_query` when the table already exists. Permanent CTAS materializes the query, creates the table, and populates it in one WAL-logged bulk-insert transaction (rejected inside explicit transactions).
- Permanent tables, ordinary views and materialized views share a namespace.

#### Session temporary tables

```sql
CREATE {TEMP | TEMPORARY} TABLE [IF NOT EXISTS] name (column_defs)
    [ON COMMIT {PRESERVE ROWS | DELETE ROWS | DROP}];
CREATE {TEMP | TEMPORARY} TABLE [IF NOT EXISTS] name [(col_alias [, ...])]
    AS select_query [WITH [NO] DATA];
```

A temporary table is private to its `SqlSession`. Its name shadows a permanent table or view until the temporary table is dropped or renamed. `SHOW TABLES` identifies it as `TEMPORARY TABLE`. Use `DESCRIBE` and `SHOW INDEXES` to inspect it. Prepared statements that reference it work only in the creating session. Re-prepare after a rename, drop or change in name resolution. `DROP TABLE`, `DROP INDEX`, `TRUNCATE`, `VACUUM`, `DESCRIBE` and `SHOW INDEXES` look their target up by name on every run, so a prepared `DROP TABLE IF EXISTS t` can run again after `t` was dropped or recreated. Such a statement fails only if the name moves between a temporary and a permanent object, so it never reaches the permanent table that a temporary table shadowed.

Temporary tables support arrays, primary keys, unique constraints, secondary indexes on scalar columns, `ON CONFLICT` and `RETURNING`. Inside `BEGIN` you can create, populate, truncate, rename and drop them, and create or drop their indexes. `ROLLBACK` reverses these changes. `ON COMMIT PRESERVE ROWS` is the default. `DELETE ROWS` empties the table at each commit and `DROP` removes it. Autocommit applies these actions at statement completion, so use an explicit transaction to use an `ON COMMIT DROP` table across statements.

Temporary data lives in the private spill directory, consumes the shared [memory and disk budgets](CONFIGURATION.md#executionconfig-vectorized-execution-and-spilling), and disappears when the session ends. Each session caches it in a small buffer pool of 4 to 64 pages, so a scan of a temporary table uses at most one worker per 8 pages of that pool. Temporary table and index IDs are counted per session and are never reused within it. It does not enter WAL, checkpoints or CDC. Materialized views, replication slots and CDC configuration cannot target temporary tables.

#### `ALTER TABLE`

```sql
ALTER TABLE table_name
    ADD [COLUMN] col_name data_type [NOT NULL | NULL] [DEFAULT const_expr];

ALTER TABLE table_name RENAME TO new_name;
ALTER TABLE table_name ENABLE CDC;
ALTER TABLE table_name DISABLE CDC;
ALTER TABLE table_name SET CDC RETENTION (option = value | DEFAULT [, ...]);
ALTER TABLE table_name RESET CDC RETENTION;
```

- `RENAME TO` preserves the table ID, rows and indexes, and increments the schema version. A permanent rename fails if a table or view already owns the target name or if an ordinary or materialized view depends on the source. A temporary rename can shadow a permanent object. Only `RENAME TO` is supported on temporary tables.
- `ADD COLUMN` uses `fdb`'s lazy schema evolution without rewriting existing PAX leaf pages (existing rows read the new column's `DEFAULT`, or `NULL` if nullable). Only one `ALTER TABLE` operation per statement is supported; adding `PRIMARY KEY` or `UNIQUE` inline is rejected (use `CREATE UNIQUE INDEX` instead). Once a row is written to an old page, all rows there get the default. If it is longer than an eighth of a page (4 KiB by default), each of them gets its own [overflow pages](STORAGE_FORMAT.md#35-free-space--variable-length-heap), so give large tables short defaults.
- `ENABLE CDC` / `DISABLE CDC` add or remove the table from `CdcConfig::capture` (`DISABLE CDC` is rejected when database capture is `ALL TABLES`).
- `SET CDC RETENTION (...)` / `RESET CDC RETENTION` configure per-table `min_retention_secs`, `max_retention_secs`, and `max_retention_bytes` overrides (passing `DEFAULT` clears an individual field back to the database default). Must run outside an explicit transaction.

#### `ALTER DATABASE` & `ALTER MATERIALIZED VIEW` (CDC Configuration)

```sql
ALTER DATABASE SET CDC (option = value [, ...]);
ALTER DATABASE SET CDC CAPTURE {AUTO | ALL TABLES | TABLES (t1 [, ...])};
ALTER DATABASE RESET CDC;

ALTER MATERIALIZED VIEW view_name SET CDC RETENTION (option = value | DEFAULT [, ...]);
ALTER MATERIALIZED VIEW view_name RESET CDC RETENTION;
```

`ALTER MATERIALIZED VIEW` also sets the [TTL](#delete-unused-views) of a view.

- Persists internal `CdcConfig` settings in WAL-backed `CatalogData` (`segment_size_bytes`, `min_retention_secs`, `max_retention_secs`, `max_retention_bytes`, `view_min_retention_secs`, `view_max_retention_secs`, `view_max_retention_bytes`, `wal_chunk_rows`, `wal_chunk_bytes`, `max_txn_frame_bytes`, `max_txn_delta_rows`, `max_txn_delta_bytes`, `sync_on_append`).
- `ALTER MATERIALIZED VIEW ... SET/RESET CDC RETENTION` configures per-view 6C output log retention (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`). All CDC DDL must run outside an explicit transaction.

#### `DROP TABLE` & `TRUNCATE`

```sql
DROP TABLE [IF EXISTS] table_name;
TRUNCATE [TABLE] table_name [, ...];
```

- **`DROP TABLE`:** Reclaims all table internal, leaf, overflow, and secondary index pages to the free list. For permanent tables, blocked while any transaction (including an active `SqlBatchStream`) is open or while any ordinary or materialized view depends on the table.
- **`TRUNCATE`:** Removes all rows from one or more tables. A temporary table gets fresh roots and retains its schema and indexes. Only lists of exclusively temporary tables are allowed inside explicit transactions. When a permanent table has CDC capture enabled or dependent materialized views, `TRUNCATE` executes a transactional full-table retraction emitting exact `-1` Z-set deltas. Otherwise, it atomically swaps in empty table and index root pages, logs `WalRecord::TruncateTable`, resets `_row_id` to `1`, and reclaims old pages without per-row work (requiring no active transactions).

#### `CREATE INDEX` & `DROP INDEX`

```sql
CREATE [UNIQUE] INDEX [IF NOT EXISTS] [index_name]
    ON table_name [USING BTREE] (col_name [ASC] [NULLS LAST] [, ...]);

DROP INDEX [IF EXISTS] index_name;
```

- Builds a secondary B+ tree index mapping `(indexed_cols -> RowId)` for all rows of the table. Other sessions can read and write meanwhile, and their transactions can stay open ([how it works](INDEXES.md#14-how-an-index-is-built)). If `index_name` is omitted, defaults to `<table>_<col1>_<col2>_idx`.
- Every index in `fdb` is an ascending `NULLS LAST` B+ tree. `USING` methods other than `BTREE`, `DESC`, `NULLS FIRST`, expression keys, operator classes, partial `WHERE` predicates, `INCLUDE (...)`, `NULLS NOT DISTINCT`, `CONCURRENTLY`, and indexing `_row_id` are all rejected at bind time.
- Primary-key indexes cannot be dropped independently via `DROP INDEX`; they are removed with `DROP TABLE`.
- See [INDEXES.md](INDEXES.md) for index layout, leftmost-prefix lookup rules, and maintenance details.

#### `CREATE VIEW` and `DROP VIEW`

```sql
CREATE VIEW [IF NOT EXISTS] view_name [(column_name [, ...])] AS query
    [WITH [LOCAL | CASCADED] CHECK OPTION];
DROP VIEW [IF EXISTS] view_name;
```

An ordinary view saves a query in the catalog. Each reference runs the query
in the caller's transaction, including its uncommitted changes. Ordinary views
have no refresh process, storage for rows, CDC pin or TTL. `INSERT`, `UPDATE`
and `DELETE` work on [simple views](#writes-through-ordinary-views) and on views
with an [`INSTEAD OF` trigger](#create-trigger-and-drop-trigger).

```sql
CREATE TABLE stock (sku INT PRIMARY KEY, qty BIGINT);
CREATE VIEW available (item, units) AS SELECT sku, qty FROM stock WHERE qty > 0;
INSERT INTO stock VALUES (1, 5), (2, 0);
SELECT * FROM available;  -- (1, 5)
DROP VIEW available;
```

- A definition can read permanent tables and other ordinary views. Joins, grouping, filters, subqueries and CTEs use the normal query binder. A single statement may expand up to 256 ordinary view references with at most 32 levels of nesting.
- Use unique output names and explicit casts for untyped nulls. A column list must name every output in order. The output schema and the expansion of `*` are fixed on creation, even after `ALTER TABLE ADD COLUMN` and restart.
- Parameters, system columns, volatile functions, temporary tables and materialized views are rejected in definitions. A materialized view cannot depend on an ordinary view. A regular query can combine both. Caller aliases, CTEs and temporary tables cannot redirect a stored reference.
- Create and drop outside explicit transactions. Drop dependent views first, including before dropping or renaming their source tables. `DROP VIEW` only removes ordinary views. Use `DROP MATERIALIZED VIEW` for DBSP views. `DROP TABLE`, `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX` and `VACUUM` reject an ordinary view with `Error::SqlPlan`. A definition that would overflow the shared catalog page fails with `Error::PageFull`.
- Use `SHOW TABLES` to list views, `DESCRIBE` to inspect columns and `EXPLAIN SELECT ...` to see the expanded plan.

#### Writes through ordinary views

A write to a simple view changes the table below it. A view is simple if it and
every view below it is one `SELECT` over a single table or view with an optional
`WHERE` and at least one writable output. Joins, subqueries, CTEs, grouping, aggregates,
window functions, `DISTINCT`, set operations, `ORDER BY`, `LIMIT` and `OFFSET`
make a view read-only, even where they have no effect.

```sql
CREATE TABLE products (id BIGINT PRIMARY KEY, price BIGINT NOT NULL,
                       listed BOOLEAN DEFAULT TRUE);
CREATE VIEW catalog (sku, price, listed, double_price) AS
    SELECT id, price, listed, price * 2 FROM products WHERE listed
    WITH CHECK OPTION;
INSERT INTO catalog (sku, price) VALUES (10, 25) RETURNING *;  -- (10, 25, true, 50)
UPDATE catalog SET price = price + 5 WHERE sku = 10;           -- 1 row
UPDATE catalog SET listed = FALSE WHERE sku = 10;              -- fails the check
```

- An output is writable if it is a plain column that no other output of that view repeats. Expressions and casts are read-only. Assigning to them fails with `Error::SqlPlan`, even if no row matches. An `INSERT` without a column list names every column of the view.
- `INSERT` fills table columns that the view does not show with their defaults. A hidden `NOT NULL` column without a default makes the insert fail. `UPDATE` and `DELETE` only reach rows that the view shows, and keep hidden columns as they are.
- `RETURNING` and the affected count describe the changed table rows as the view would compute them, including rows that no longer satisfy its filter.
- `WITH CHECK OPTION` rejects a new row that the view's filter does not accept, with `Error::SqlExec` naming the view. `FALSE` and `NULL` both fail. `CASCADED`, the default, also checks every view below. `LOCAL` checks this view and those below that have a check option of their own. Only a simple view can have the option. It does not constrain writes made directly to the table.
- `ON CONFLICT`, `DEFAULT`, `DEFAULT VALUES`, `UPDATE ... FROM`, `DELETE ... USING` and `MERGE` do not accept a view as target. Reading a view in those statements is allowed.
- The rows to change are chosen before the first write, so `INSERT INTO v SELECT ... FROM v` reads the view once. Those rows and the `RETURNING` results are held in memory and count toward `statement_memory_limit_bytes`.

#### `CREATE TRIGGER` and `DROP TRIGGER`

```sql
CREATE TRIGGER trigger_name INSTEAD OF {INSERT | UPDATE | DELETE} ON view_name
    FOR EACH ROW [WHEN (condition)]
    BEGIN
        action;
        [action; ...]
    END;
DROP TRIGGER [IF EXISTS] trigger_name ON view_name;
SHOW TRIGGERS [ON view_name];
```

A trigger replaces one kind of write to an ordinary view of any shape. Its
actions run once for each row of the view that the statement would write.

```sql
CREATE TABLE people (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL);
CREATE TABLE phones (person_id BIGINT PRIMARY KEY, phone VARCHAR NOT NULL);
CREATE VIEW contacts AS
    SELECT p.id, p.name, t.phone FROM people p JOIN phones t ON p.id = t.person_id;
CREATE TRIGGER add_contact INSTEAD OF INSERT ON contacts FOR EACH ROW
BEGIN
    INSERT INTO people VALUES (NEW.id, NEW.name);
    INSERT INTO phones VALUES (NEW.id, NEW.phone);
END;
INSERT INTO contacts VALUES (7, 'Ada', '123');  -- 1 row
```

- `NEW` is the proposed row of an `INSERT` or `UPDATE` and `OLD` the existing row of an `UPDATE` or `DELETE`. Always qualify their columns. Columns that an `INSERT` omits are `NULL` in `NEW`. An `UPDATE` can assign to any column of the view, including computed ones.
- Actions are `INSERT ... VALUES`, `UPDATE` and `DELETE` on permanent tables. Subqueries, parameters, volatile functions, `RETURNING` and writes to views are rejected when the trigger is created, as is everything that a view target rejects.
- All rows are read before the first action. For each row, a `WHEN` condition that is false or `NULL` skips the row. Otherwise the actions run in order and see what earlier ones wrote. If any fails, the whole statement fails.
- Every row whose actions ran counts as one, whatever the actions changed. `RETURNING` reports `NEW`, or `OLD` for `DELETE`, and does not read the view again.
- A view has at most one trigger per event. Names are unique within a view. A trigger takes precedence over the automatic write. A trigger on a view below makes the automatic write of that event through an outer view fail, so write to the inner view or give the outer one a trigger too.
- A view with a check option, and the views below it, cannot have `INSERT` or `UPDATE` triggers.
- Create and drop triggers outside explicit transactions. A table that an action writes cannot be dropped or renamed while the trigger exists. `DROP VIEW` drops the triggers of the view.
- SQL cannot write to materialized views, and they cannot have triggers. They follow the table changes that a view write or a trigger makes. From Rust, simple ones accept [Z-set deltas](RUST_API.md#views-as-targets).

#### `CREATE MATERIALIZED VIEW` & `DROP MATERIALIZED VIEW`

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] view_name
    [REFRESH SYNC | REFRESH ASYNC]
    [IN MEMORY [(limit_bytes = N, limit_step_ms = N, contents = none)]]
    [WITH (ttl_secs = N)]
    AS select_query;

ALTER MATERIALIZED VIEW view_name SET (ttl_secs = N);
ALTER MATERIALIZED VIEW view_name RESET (ttl_secs);

DROP MATERIALIZED VIEW [IF EXISTS] view_name;
```

The options may come in any order, each at most once. So may those of `IN MEMORY`, and each can be left out.

- Compiles any incrementalizable SQL query through the optimizer (`PlanGraph -> DbspCircuit`) into a unified out-of-core spine-backed `MaterializedView` (`REFRESH SYNC` by default; `REFRESH ASYNC` spawns a background worker tailing CDC). See [§9](#9-sql--live-dbsp-materialized-views) for the exact supported constructs and `Error::ViewNotIncremental` rules.
- `IN MEMORY` keeps the view in RAM only and deletes it when the database closes. See [In-memory views](#in-memory-views). With `contents = none`, it does not keep its rows either. See [Views without contents](#views-without-contents).
- `ttl_secs` deletes the view after it has not been used for that long. See [Delete unused views](#delete-unused-views).
- For views without `IN MEMORY`, these statements are durable when they return. The view's text is stored in the catalog page, which all tables, indexes and views share. If it does not fit, the statement fails with `Error::PageFull`.
- Dropping a view referenced by another view, or named by a [durable subscription](CDC.md#durable-view-subscriptions), fails with `Error::SqlExec`.

#### Native Scalar Functions

Compiled Rust or C scalar functions (`LANGUAGE native`, Linux x86-64 only) execute inside confined out-of-process [`fdb-udf-worker`](../crates/fdb-udf-worker/README.md) workers. Native functions are **disabled by default** and must be opted into per open via [`DbConfig::udf.enabled`](CONFIGURATION.md#udfconfig-native-scalar-functions) (never persisted on disk).

```sql
CREATE FUNCTION name (arg_type [, ...]) RETURNS return_type
    LANGUAGE native [IMMUTABLE]
    AS '<hex-encoded ELF shared object>' [, '<export_symbol>'];
DROP FUNCTION [IF EXISTS] name;
SHOW FUNCTIONS;
GRANT EXECUTE ON FUNCTION name TO user;
REVOKE EXECUTE ON FUNCTION name FROM user;
SHOW GRANTS [ON FUNCTION name | FOR user];
```

- **Worker installation & compilation:** Build the matching worker with `cargo build --locked --release --bin fdb-udf-worker` and install it beside the host executable in a trusted directory. Compile self-contained shared objects (`<= 4 MiB`, relative relocations only, no external libraries) using `fdb-udf` (`#![no_std]` with `runtime!()`, `scalar!`, `batch!`) or `crates/fdb-udf/include/fdb_udf.h` (`crates/fdb-udf/fixtures/build.sh` builds `rust.so` and `c.so` for baseline `x86-64` or optional `x86-64-v3`). Only register artifacts whose CPU instruction baseline is supported by the host CPU; unsupported instructions terminate the worker with `UdfFailure::Crash`. On non-Linux or non-x86-64 hosts, `CREATE FUNCTION` fails with `Error::UdfUnavailable { reason: UnsupportedPlatform }`.
- **Signatures & naming:** Function names are case-folded to ASCII lowercase, cannot overload, cannot shadow built-in functions or aliases, and cannot use `CREATE OR REPLACE`. Parameter and return types must be scalar (`BOOL`, `INT`, `BIGINT`, `UINT64`, `REAL`, `DOUBLE`, `TIMESTAMP`, `VARCHAR`/`TEXT`, `VARBYTES`/`BYTES`; arrays are not supported in V1). At most 8 input pointer entries are allowed (`VARCHAR` and `VARBYTES` consume 2 entries each; fixed-width scalars consume 1). Any `NULL` argument skips the worker for that row and produces `NULL` (strict / null-propagating semantics).
- **Host-only administration & `EXECUTE` rights:** Only the host can run `CREATE FUNCTION`, `DROP FUNCTION`, `GRANT EXECUTE ON FUNCTION`, and `REVOKE EXECUTE ON FUNCTION` (permanent DDL, outside explicit transactions). `SHOW FUNCTIONS` returns metadata only (`function_name`, `parameters`, `return_type`, `export`, `immutable`, `memory_bytes`, `timeout_ms`, `code_bytes`) — ELF bytes never appear in `SHOW FUNCTIONS`, `EXPLAIN`, or error text. Users see only functions for which they hold `EXECUTE`; calling a function without `EXECUTE` returns an unknown function error indistinguishable from a nonexistent name. Worker processes are strictly partitioned by `(database_open, function_id, effective_principal, invoker_principal, rights_generation)` so users and distinct callers of an ordinary view never share worker memory or state.
- **Immutability (`IMMUTABLE`) and views:** Only `IMMUTABLE` native functions are allowed in ordinary views, materialized views, and `LocalView`s (checked before optimization so dead branches and unused CTEs are also rejected). Views execute native functions with their creator's `EXECUTE` right; revoking a creator's `EXECUTE` right drops dependent materialized views (and invalidates ordinary views) under the same rules as `SELECT` revocation. `DROP FUNCTION` is refused while any ordinary view, stored materialized view, or in-memory view references the function.
  > [!WARNING]
  > **Violating `IMMUTABLE` corrupts incremental views:** `fdb` cannot prove purity of arbitrary machine code. Incremental view maintenance retracts updated or deleted rows by re-evaluating view expressions on the old row values. If a function declared `IMMUTABLE` returns different results for the same inputs (for example, by depending on mutable process state or changing across worker restarts), retractions will not match earlier insertions and can leave incorrect or orphaned rows in materialized views. Fixing such corruption requires dropping and recreating the affected views.
- **Forbidden contexts:** Native scalar functions are rejected in `GRANT ... WHERE` row predicates, column `DEFAULT` expressions, `INSTEAD OF` trigger `WHEN` clauses, and CDC subscription predicates.
- **Disabled opens:** When `DbConfig::udf.enabled = false`, stored definitions remain intact in `fdb_functions`; `SHOW FUNCTIONS`, `Database::list_functions`, and host `DROP FUNCTION` continue to work without starting workers, while creating or calling a function fails with `Error::UdfUnavailable { reason: Disabled }` (for the host or authorized users).

#### Users and Rights

```sql
CREATE USER name;
DROP USER name;
GRANT action [(column [, ...])] [, ...] ON relation TO user [WHERE condition];
GRANT { CREATE TABLE | CREATE VIEW } [, ...] ON DATABASE TO user;
REVOKE { action [, ...] | ALL } ON relation FROM user;
REVOKE { CREATE TABLE | CREATE VIEW } [, ...] ON DATABASE FROM user;
SHOW USERS;
SHOW FUNCTIONS;
SHOW GRANTS [ON relation | ON FUNCTION name | FOR user];
```

> [!IMPORTANT]
> **A session has every right until the host calls [`SqlSession::set_user`](RUST_API.md#sessions-with-a-user).** With a user, SQL and [Z-sets](RUST_API.md#z-sets-of-a-user) can only do what its rights allow.

A user stands for a program whose SQL the host runs, not for a person. `action` is `SELECT`, `INSERT`, `UPDATE` or `DELETE`, and `relation` is a permanent table, an ordinary view or a materialized view. Temporary tables are never meant, even if one has the same name.

- **Users.** Names follow the rules for table names, in a namespace of their own. A new user has no rights. Dropping a user removes its rights and [its views](#views-of-a-user), and a new user with the same name does not get them back.
- **One right per user, relation and action.** A later `GRANT` of the same action replaces its columns and its condition. Revoking a right that does not exist succeeds. `REVOKE` always removes the right to all columns.
- **Columns.** `SELECT`, `INSERT` and `UPDATE` can be limited to columns. Without a list, the right covers all of them, also those added later.
- **Condition.** It limits every action of the statement to rows for which it is `TRUE`. It is a Boolean expression on the columns of the relation, also those that the user may not read. **It must not be able to fail**, so only comparisons, `BETWEEN`, `IN` lists of literals, `LIKE` and `IS NULL` on columns and literals of matching types are allowed, combined with `AND`, `OR` and `NOT`. Arithmetic, casts, functions, subqueries and parameters are not. A string is not converted either: write `TIMESTAMP '2026-01-01 00:00:00'` instead of the string alone.
- **Renamed and dropped relations.** A right follows a renamed relation. Its condition may keep using the old name. Dropping a relation removes the rights to it, and a new one of the same name starts without any. The rights to an in-memory view end when the database closes.
- **When it applies.** A change is durable when the statement returns, also if `sync_on_commit` is off. The statements must run outside an explicit transaction, except for `SHOW`. [`Database::change_rights`](RUST_API.md#users-and-rights-rightsstorers) runs several of them as one change.
- **Reading as a user.** Without a right, a relation does not exist for the user (`table 't' not found`). With other rights than `SELECT`, reading fails with `access denied`. Otherwise the relation has only the readable columns and rows. `SELECT *` leaves the others out, and naming one fails as if it did not exist. This also applies to `_row_id`, always.
- **Views run with the rights of whoever created them.** A user needs a right to the view, but not to what the view reads. The host has every right, for users see [Views of a user](#views-of-a-user). The definition of a view runs in full before the conditions of the user, so **no expression in a statement can fail because of a hidden row**. This can cost time, see [Boundaries](SQL_INTERNALS.md#boundaries).
- **Statements of a user.** Allowed are `SELECT`, [writes](#writes-of-a-user), `BEGIN`, `COMMIT`, `ROLLBACK`, `SHOW TABLES`, `SHOW INDEXES`, `DESCRIBE`, `CREATE` and `DROP` of [views](#views-of-a-user), and creating and changing [its own tables](#tables-of-a-user). Everything else fails with `access denied`, also `EXPLAIN` and `SET`. `COMMIT` and `ROLLBACK` also end a transaction that the host has begun. The three introspection statements only show what the user can read, and an index only if the user reads all its columns. Temporary tables of the session do not exist for users.
- **`SHOW USERS`:** Returns `(user_name VARCHAR)`, ordered by name.
- **`SHOW FUNCTIONS`:** Metadata-only listing of registered native scalar functions (host sees all; users see only functions they hold `EXECUTE` on).
- **`SHOW GRANTS`:** Returns `(user_name VARCHAR, action VARCHAR, relation_name VARCHAR, columns VARCHAR, condition VARCHAR, problem VARCHAR)`, ordered by user and target (including `EXECUTE` grants on functions via `SHOW GRANTS ON FUNCTION <name>`). `relation_name` is `NULL` for the database, and `columns` is `NULL` for all columns or functions. **If `problem` is not `NULL`, the right grants nothing.** The stored right is then damaged, or its condition can no longer be bound. Run the `GRANT` again.

##### Writes of a user

`INSERT`, `UPDATE`, `DELETE` and `MERGE` need the right to every action that they contain, also if it never runs. The same applies to `ON CONFLICT DO UPDATE`.

- **Columns.** Every column that a statement reads needs `SELECT`, also in `WHERE`, `SET` and `RETURNING`. `UPDATE` needs the right to all columns in `SET`, even if their values stay the same. `INSERT` can only name columns with the `INSERT` right, and the others get their defaults. Without a list, it means the columns of `SELECT *`.
- **Rows that the user cannot read are not found.** They count as missing for `WHERE`, `FROM`, `USING` and `MERGE`.
- **Rows that it can read but not write fail the whole statement** with `access denied`. An `UPDATE` checks the condition of the right for the old and the new row, a `DELETE` for the old one and an `INSERT` for the new one. A new row must also be readable afterwards.
- **Inserting without `SELECT`** works, if the statement reads nothing of the table: no `RETURNING`, no `DO UPDATE` and no named conflict target. Any row that the `INSERT` right allows can then be written.
- **Views.** A new row must stay visible in every view that it is written through, as if all had `WITH CASCADED CHECK OPTION`.
- **Writing can make more rows readable.** If a user may read a view and also write a column that this view filters by, it can bring rows into the view and then read them there. Do not grant writing to such a column if the view is meant to hide those rows.
- **Triggers.** The rights apply to the rows of the view that an `INSTEAD OF` trigger gets. Its statements belong to the host and have no limits.
- **Hidden rows can cause conflicts.** An `INSERT` then fails with a violation of the unique constraint, also with `ON CONFLICT`, even with `DO NOTHING`. **So a user can find out whether a key exists.** But the condition for new rows is checked first, so this only works for keys that it may insert. Use keys that contain what the condition checks, such as `(space, id)`.

##### Tables of a user

With the right `CREATE TABLE`, a user can create permanent tables, also with `CREATE TABLE ... AS` and `SELECT ... INTO`. It has all rights to them.

- **Only the creator and the host** can use `ALTER TABLE ... ADD COLUMN`, `ALTER TABLE ... RENAME TO`, `CREATE INDEX`, `DROP INDEX`, `TRUNCATE` and `DROP TABLE` on a table. For other users with a right to it this fails with `access denied`, and for the rest the table does not exist.
- **Only the host can grant rights,** also to the tables of a user.
- **Losing the right `CREATE TABLE`** has no effect on existing tables. **After `DROP USER`, they stay** and belong to the host. A new user of the same name does not get them.
- **Views of others.** A table cannot be dropped or renamed while a view reads it. The error only names views that the user can read, but it shows that there are others.
- **Users cannot create temporary tables.**

##### Views of a user

With the right `CREATE VIEW`, a user can create ordinary and materialized views over everything that it reads. It has all rights to them and is the only user who can drop them. The host can too.

- **A view reads and writes with the rights that its creator has now,** whoever uses it. To let somebody else use it, the host grants a right to the view. That can limit columns and rows further, but it never adds what the creator lacks. This also applies to the host: a write through the view fails with `access denied` if the creator could not make it. The statements of an `INSTEAD OF` trigger belong to the host and have no limits.
- **An ordinary view follows every change of rights.** It fails with [`RightsChanged`](ERRORS.md) as long as its creator lacks a right that the view needs. It also does if the view uses `SELECT *` and the creator now reads other columns than before. It works again once the rights are back.
- **A materialized view is dropped if a `SELECT` right that it was built with changes,** because it contains rows that the creator could read before. Its columns and its condition count, a larger right too. Durable slots of the view and all materialized views above it go with it, also those of the host. **Nobody can read it anymore when `GRANT` or `REVOKE` returns.** Prepared statements, streams, slots and waiting readers then fail with `RightsChanged`. A crash changes nothing about this: the rights are compared again before the database opens.
- **Losing the right `CREATE VIEW`** has no effect on existing views.
- **Several users can follow one view.** A host can [hand out the changes](RUST_API.md#follow-a-view-with-the-rights-of-a-user) of a materialized view to every user who reads the same of its sources as its creator. No right to the view is needed for this.
- **`DROP USER` drops the views of the user.** If somebody else has a view that reads one of them, it fails, names both views and changes nothing. Several users can be dropped in [one change](RUST_API.md#users-and-rights-rightsstorers).
- **Error messages do not name hidden relations.** If a view cannot be dropped because others read it, only those are named that the user can read. **A name that is taken by a hidden relation cannot be hidden:** creating a view of that name fails.
- **A view with `REFRESH SYNC` is part of every commit to its sources.** If its expression fails for a new row, such as `1 / (n - 5)`, the commit fails, **also one of the host or of another user**. Only an [in-memory view](#in-memory-views) is given up instead. Both kinds make these commits slower. The host can allow [only in-memory views](CONFIGURATION.md#executionconfig-vectorized-execution-and-spilling) and [limit their time](#limit-the-time-of-a-view). Without that, grant `CREATE VIEW` only to users that may do this.
- **Users cannot create triggers or use `ALTER MATERIALIZED VIEW`.**

#### Introspection, Session Settings & Maintenance

```sql
SHOW TABLES;
SHOW INDEXES [{ON | FROM} table_name];
SHOW CDC CONFIG;
SHOW CDC OBJECTS;
SHOW INGEST STREAMS;
SHOW SUBSCRIPTIONS;
SHOW USERS;
SHOW FUNCTIONS;
SHOW GRANTS [ON relation | ON FUNCTION name | FOR user];
SHOW { setting_name | ALL };
SET [SESSION | LOCAL] setting_name { = | TO } { literal | DEFAULT };
RESET { setting_name | ALL };
{DESCRIBE | DESC} table_or_view_name;
EXPLAIN [LOGICAL | DBSP] statement;
VACUUM [table_name];
CHECKPOINT;
```

- **`SHOW TABLES`:** Returns `(name VARCHAR, type VARCHAR)` with `type` in `{'TABLE', 'TEMPORARY TABLE', 'VIEW', 'MATERIALIZED VIEW', 'IN MEMORY MATERIALIZED VIEW'}`.
- **`SHOW INDEXES [ON | FROM table]`:** Returns `(index_name VARCHAR, table_name VARCHAR, columns VARCHAR, unique BOOL, primary BOOL)`.
- **`SHOW TRIGGERS [ON view]`:** Returns `(view_name VARCHAR, trigger_name VARCHAR, event VARCHAR, timing VARCHAR)`, ordered by view and trigger name.
- **`SHOW CDC CONFIG`:** Returns `(setting VARCHAR, value VARCHAR)` rows for all persisted database-wide `CdcConfig` fields plus `effective_scope`. Supported in both `execute` and `execute_stream`.
- **`SHOW CDC OBJECTS`:** Returns `(object_type VARCHAR, object_id INT64, object_name VARCHAR, explicit BOOLEAN, views INT64, slots INT64, enabled BOOLEAN, complete_from INT64, min_available INT64, min_retention_secs INT64, max_retention_secs INT64, max_retention_bytes INT64)` for base tables and materialized views. Supported in both `execute` and `execute_stream`.
- **`SHOW INGEST STREAMS`:** Returns `(stream_name VARCHAR, epoch INT64, last_seq INT64, as_of_commit_ts INT64)`, ordered by name. `epoch` counts how often the [stream](RUST_API.md#applying-each-batch-once-ingeststreamrs) was opened. Supported in both `execute` and `execute_stream`.
- **`SHOW SUBSCRIPTIONS`:** Returns `(subscription_name VARCHAR, activity VARCHAR, position INT64, source_commit_ts INT64, applied_commits INT64, applied_rows INT64, last_applied TIMESTAMP, failed_commit_ts INT64, last_error VARCHAR)`, ordered by name. `activity` is `Bootstrapping`, `Detached`, `Running`, `Retrying`, `Halted` or `Dropping`. The difference between `source_commit_ts` and `position` is the lag of the [copies](RUST_API.md#following-the-source-ingestfollowrs). `last_applied` is in UTC. Only `position` survives a restart. Supported in both `execute` and `execute_stream`. There is no `CREATE SUBSCRIPTION`, because the source is a Rust object.
- **`SET` / `RESET` / `SHOW` (Session Settings):** Configures session settings (`max_recursion_rounds`, `max_recursion_rows`, `multiway_join`, `random_seed`, `recursive_lazy_build_threshold`, `statement_memory_limit_bytes`, `worker_threads`). Settings are non-persistent and allowed inside explicit transactions. `SET LOCAL` applies until the enclosing explicit transaction ends (`COMMIT` or `ROLLBACK`); outside an explicit transaction it validates the value and acts as a no-op. `SHOW <name>` returns `(name VARCHAR, value VARCHAR)` and `SHOW ALL` returns sorted `(name VARCHAR, value VARCHAR, description VARCHAR)`. See [CONFIGURATION.md](CONFIGURATION.md#session-settings-set--show--reset).
- **`DESCRIBE` / `DESC`:** Returns `(column_name VARCHAR, data_type VARCHAR, nullable BOOL, default VARCHAR)` for a table, ordinary view or materialized view (excludes `_row_id`).
- **`EXPLAIN` / `EXPLAIN ANALYZE` / `EXPLAIN LOGICAL` / `EXPLAIN DBSP`:** Returns `(QUERY PLAN VARCHAR)`. `EXPLAIN` prints the physical execution plan (OLTP fast path or `PipelinePlan`); `EXPLAIN ANALYZE` (also `EXPLAIN (ANALYZE)` and `EXPLAIN (ANALYZE TRUE)`) runs a query and prints the physical plan with measured rows, time, spill and peak memory per pipeline and the per-round statistics of each recursion (see [Reading `EXPLAIN ANALYZE` output](#reading-explain-analyze-output)); `EXPLAIN LOGICAL` prints the optimized logical `PlanGraph` IR; `EXPLAIN DBSP` validates incrementalizability and prints the compiled `DbspCircuit` operator DAG, spine key specs, and commit mode (works on queries and `CREATE MATERIALIZED VIEW ...` without registering the view). `EXPLAIN ANALYZE` accepts queries only (`SELECT`, `VALUES`, `WITH`); it rejects DML and DDL rather than writing. Other modifiers (`VERBOSE`, `QUERY PLAN`, `ESTIMATE`, `FORMAT`, any other `EXPLAIN (...)` option) and nested `EXPLAIN` are rejected at bind time.
- **`VACUUM [table]`:** Reclaims MVCC versions that [nobody can see](TRANSACTIONS.md#which-versions-are-dead), compacts fragmented PAX leaves, and prunes dead secondary index entries. Without a table name, vacuums all tables.
- **`CHECKPOINT`:** Flushes dirty buffer-pool frames, writes a durable WAL checkpoint, and truncates the WAL when idle. See [OPERATIONS.md](OPERATIONS.md).

### 5.2 DML & `RETURNING`

#### `INSERT`

```sql
INSERT INTO table_name [AS alias] [(col_name [, ...])]
    { VALUES (expr [, ...]) [, ...] | query }
    [ON CONFLICT [ (col_name [, ...]) | ON CONSTRAINT constraint_name ]
        { DO NOTHING
        | DO UPDATE SET col_name = expr [, ...] [WHERE predicate] }]
    [RETURNING { * | expr [[AS] alias] } [, ...]];
```

- Omitted columns receive their `DEFAULT` value if defined, or `NULL` if nullable; omitting a `NOT NULL` column with no default raises `Error::NotNullViolation`.
- `INSERT ... SELECT` materializes the source query before mutating so self-inserts (`INSERT INTO t SELECT * FROM t`) terminate safely.
- **`ON CONFLICT` rules (`bind_on_conflict`, [`src/sql/statement/dml.rs`](../src/sql/statement/dml.rs)):**
  - `DO NOTHING` may omit the conflict target (matches any unique or primary-key index) or name specific columns / `ON CONSTRAINT name`.
  - `DO UPDATE` **requires** a conflict target matching an existing `UNIQUE` or `PRIMARY KEY` index (column order in `(c1, c2)` may differ from the index definition as long as the column set matches).
  - Inside `DO UPDATE SET` and its optional `WHERE` clause, unqualified column names and `table.col` (or `alias.col`) refer to the existing conflicting row; `EXCLUDED.col` refers to the proposed inserted row.
  - Upserts maintain all secondary indexes and emit exact retraction/insertion deltas to CDC and live DBSP views.

```sql
INSERT INTO items (id, category, price, sku) VALUES (2, 'book', 25, 'SKU-2')
ON CONFLICT (id) DO UPDATE
    SET price = EXCLUDED.price
    WHERE items.price < EXCLUDED.price
RETURNING _row_id, id, price;
```

#### `UPDATE`

```sql
UPDATE table_name [[AS] alias]
    SET col_name = expr [, ...]
    [FROM from_list]
    [WHERE predicate]
    [RETURNING { * | alias.* | expr [[AS] alias] } [, ...]];
```

- Collects matching `(RowId, updates)` before applying mutations, preventing the Halloween problem (including self-joins such as `UPDATE t AS a SET v = a.v + b.v FROM t AS b ...`).
- **`UPDATE ... FROM`:** Joins the target table against `from_list` through the full query optimizer and vectorized pipeline. For determinism, if a target row matches more than one source row, the statement raises `Error::SqlExec("UPDATE ... FROM matched a target row more than once")` before applying mutations. `RETURNING` sees post-update values for target columns alongside joined source columns (`RETURNING *` returns target columns followed by `FROM` table columns).
- Single-table `UPDATE` uses `PointUpdate` for `_row_id = <expr>` and `IndexScan` when `WHERE` matches a secondary index. Skips secondary index writes when no indexed column changed.
- Each target column may appear at most once in `SET`.

#### `DELETE`

```sql
DELETE FROM table_name [[AS] alias]
    [USING from_list]
    [WHERE predicate]
    [RETURNING { * | alias.* | expr [[AS] alias] } [, ...]];
```

- **`DELETE ... USING`:** Joins the target table against `from_list` through the full query optimizer and collects matching target `RowId`s before deleting (preventing the Halloween problem). Multiple source matches for the same target row are deduplicated so each matched target row is deleted and returned once.
- Single-table `DELETE` uses `PointDelete` for `_row_id = <expr>` and `IndexScan` when `WHERE` matches a secondary index.
- `RETURNING` projects expressions over the deleted row values (including `_row_id`) and, for `DELETE ... USING`, joined `USING` columns.

> **Row ordering:** A `SELECT` without `ORDER BY` has unspecified row order because parallel morsel workers emit batches in claim order. DML scans are pinned to serial scan order, so `UPDATE`/`DELETE ... RETURNING` yields rows deterministically (`_row_id` order for a table scan, or index key order when `WHERE` uses a secondary `IndexScan`), and `INSERT INTO t SELECT ...` assigns `_row_id`s in source-query order deterministically.

#### `MERGE`

```sql
MERGE INTO table_name [[AS] alias]
USING source [[AS] alias] ON predicate
{ WHEN MATCHED [AND condition] THEN { UPDATE SET col = expr [, ...] | DELETE | DO NOTHING }
| WHEN NOT MATCHED [BY TARGET] [AND condition] THEN { INSERT [(col [, ...])] VALUES (expr [, ...]) | DO NOTHING }
| WHEN NOT MATCHED BY SOURCE [AND condition] THEN { UPDATE SET col = expr [, ...] | DELETE | DO NOTHING }
} [...]
[RETURNING select_item [, ...]];
```

- `source` is a table, view or parenthesized query. Each row of the join takes the first clause that applies to it, and rows without one are left alone.
- All rows are read before the first write. If two source rows would update or delete the same target row, the statement fails with `Error::SqlExec` and changes nothing.
- An unmatched source row can only use its own columns in `INSERT`. Conditions and values cannot contain subqueries. Put them into `source` instead.
- `RETURNING` sees the source columns, then the target row as written, or as it was before a `DELETE`.

### 5.3 Queries

```sql
[WITH cte_name [(col_alias [, ...])] AS [[NOT] MATERIALIZED] (query) [, ...]]
query_body
[ORDER BY expr [ASC | DESC] [NULLS FIRST | NULLS LAST] [, ...]]
[LIMIT count_expr [OFFSET offset_expr] | OFFSET offset_expr [LIMIT count_expr] | LIMIT offset_expr, count_expr]
```

Where `query_body` is one of:

```sql
-- SELECT block
SELECT [DISTINCT [ON (expr [, ...])]] select_item [, ...]
[INTO [TEMP | TEMPORARY] [TABLE] new_table]
[FROM table_factor [join_clause ...] [, ...]]
[WHERE predicate]
[GROUP BY expr [, ...]]
[HAVING predicate]
[WINDOW name AS (window_definition) [, ...]]

-- Set operations (left-associative)
query_body { UNION | INTERSECT | EXCEPT | MINUS } [ALL | DISTINCT] query_body

-- Standalone VALUES
VALUES (expr [, ...]) [, ...]

-- Parenthesized query
(query)
```

Where `table_factor` and `join_clause` are:

```sql
table_factor :=
    table_or_view_or_cte [[AS] alias [(col_alias [, ...])]]
  | [LATERAL] (query) [[AS] alias [(col_alias [, ...])]]
  | [LATERAL] generate_series(start, stop [, step]) [WITH ORDINALITY] [[AS] alias [(col_alias [, ...])]]
  | [LATERAL] unnest(array_expr [, ...]) [WITH ORDINALITY] [[AS] alias [(col_alias [, ...])]]

join_clause :=
    [INNER] JOIN [LATERAL] table_factor [ON predicate | USING (col [, ...])]
  | LEFT [OUTER] JOIN [LATERAL] table_factor [ON predicate | USING (col [, ...])]
  | RIGHT [OUTER] JOIN table_factor [ON predicate | USING (col [, ...])]
  | FULL [OUTER] JOIN table_factor [ON predicate | USING (col [, ...])]
  | NATURAL [INNER | LEFT | RIGHT | FULL] JOIN table_factor
  | CROSS JOIN [LATERAL] table_factor
```

Key query semantics:

- **CTEs (`WITH`):** A later CTE may reference earlier CTEs in the same `WITH` list. A CTE referenced multiple times is materialized once into a spool (`CteSpool`) and replayed. If it only reads a table, filters and calculates, references that may need fewer rows get a copy instead, as with `NOT MATERIALIZED`. `AS MATERIALIZED` also spools a CTE with one reference and keeps outer filters out of it. `AS NOT MATERIALIZED` copies a non-recursive CTE into each reference, so that each copy gets its own filters and columns.
- **Joins & `LATERAL`:** Supports `INNER JOIN`, `LEFT [OUTER] JOIN`, `RIGHT [OUTER] JOIN`, `FULL [OUTER] JOIN`, `CROSS JOIN`, `ASOF JOIN`, and comma-separated `FROM a, b` (desugared to `CROSS JOIN`). `RIGHT OUTER JOIN` preserves left-to-right `SELECT *` column order and lowers to `Project(B LEFT JOIN A)`. `FULL OUTER JOIN` runs in both in-memory/Grace hash join and in-memory/spilled nested-loop join. `LATERAL` derived tables and table functions are supported on `INNER`, `CROSS`, `LEFT [OUTER]`, and comma joins (table functions are implicitly lateral and may reference columns from preceding `FROM` items without writing `LATERAL`); `LATERAL` on `RIGHT`, `FULL`, or `ASOF` joins is rejected with `Error::SqlPlan`. Mixing comma-joins with explicit `JOIN` in the same `FROM` clause is rejected.
- **`USING` and `NATURAL` joins:** `USING (c)` joins on equal `c` and returns it once, before the other columns of `SELECT *`. The unqualified name `c` is the left column, the right one for `RIGHT JOIN`, or `COALESCE(l.c, r.c)` for `FULL JOIN`. `l.c` and `r.c` stay available. `NATURAL` uses every column name that both sides share, and is a cross join when there is none.
- **`DISTINCT ON (keys)`:** Keeps the first row of each group of equal keys in `ORDER BY` order. The first `ORDER BY` expressions must be the keys, in any order.
- **`INTERSECT ALL` and `EXCEPT ALL`:** Count duplicates. A row that occurs `m` times on the left and `n` times on the right is returned `min(m, n)` or `max(m - n, 0)` times.
- **Table Functions (`generate_series`, `unnest`):**
  - `generate_series(start, stop [, step])`: Generates an inclusive `INT64` sequence (default `step = 1`, or `-1` only when explicitly specified; empty when `(step > 0 AND start > stop)` or `(step < 0 AND start < stop)`) or a `TIMESTAMP` sequence with an `INTERVAL` step (`step` is required for timestamps). A `0` step raises `Error::SqlExec`; any `NULL` argument yields 0 rows.
  - `unnest(a1 [, a2 ...])`: Expands one or more array expressions by peeling one nesting level per argument (e.g., `BIGINT[][]` → `BIGINT[]`), zipping multiple arguments position-by-position and padding shorter arrays with `NULL` to the longest argument's length (`NULL` or empty arrays contribute 0 rows).
  - **`WITH ORDINALITY`:** Appends a 1-based non-null `ordinality: INT64` column to either table function.
- **Subqueries:** Supported in `WHERE`, `HAVING`, `SELECT`, `INNER JOIN ON`, `LEFT JOIN ON`, and `ORDER BY`:
  - Scalar subqueries `(SELECT ...)` (must return 1 column; returning >1 row at runtime raises `Error::SqlExec`; 0 rows yields `NULL`).
  - Array subqueries `ARRAY(SELECT ...)` (must return 1 column; preserves `ORDER BY`; 0 rows yields an empty array `[]` of the element type).
  - `[NOT] EXISTS (SELECT ...)`.
  - `expr [NOT] IN (SELECT ...)` (subquery must return 1 column; follows SQL 3VL `NULL` semantics).
  - `expr <op> ANY (SELECT ...)`, `SOME`, and `ALL` with `=`, `<>`, `<`, `<=`, `>`, `>=`. `ANY` over no rows is `FALSE` and `ALL` is `TRUE`. Otherwise a `NULL` comparison that could decide the result makes it `NULL`.
  - `(a, b) [NOT] IN (SELECT x, y ...)` and `(a, b) <op> ANY | ALL (SELECT x, y ...)` compare rows.
  - Correlated subqueries and `LATERAL` joins (including correlated `LIMIT`/`OFFSET`, window subqueries, recursive CTEs, and table functions) are decorrelated into set-oriented joins or streaming `TableFunc` operators by [`crates/fdb-query/src/sql/opt/decorrelate.rs`](../crates/fdb-query/src/sql/opt/decorrelate.rs).
- **`SELECT ... INTO name`:** Creates a table from the result, as `CREATE TABLE name AS` does. It is allowed only in a top-level `SELECT`. `INTO TEMP name` creates a [session temporary table](#session-temporary-tables).
- **`ORDER BY`:** Supports 1-based select-list ordinals (`ORDER BY 1`), output aliases (`ORDER BY total DESC`), and arbitrary expressions (appended as hidden sort keys unless `SELECT DISTINCT`, where every `ORDER BY` expression must appear in the `SELECT` list). Defaults: `ASC` → `NULLS LAST`, `DESC` → `NULLS FIRST`.
- **`LIMIT` and `OFFSET`:** Accept constant expressions or positional parameters (`$1`). Values are coerced to `INT64`; negative values and `NULL` raise `Error::SqlExec` (`eval_usize_limit`, [`crates/fdb-query/src/exec/pipeline/scan.rs`](../crates/fdb-query/src/exec/pipeline/scan.rs)).
- **Query and expression safety budgets ([`crates/fdb-query/src/sql/binder/budget.rs`](../crates/fdb-query/src/sql/binder/budget.rs)):** To prevent stack overflow on pathological queries, the binder enforces upfront limits returning `Error::SqlPlan`:
  - `MAX_EXPR_DEPTH = 128` (flat chains of the same `AND` or `OR` operator are unwound iteratively and do not count toward depth).
  - `MAX_EXPR_NODES = 8192` per expression.
  - `MAX_RELATION_NESTING_DEPTH = 64` (CTEs, derived tables, parenthesized queries along one path).
  - `MAX_SET_OP_BRANCHES = 65` along one set-operation chain.
  - `MAX_PATH_EXPR_DEPTH = 512`, the expression depth summed over all expressions that enclose a subquery.
  - `MAX_SYNTAX_LEVELS = 65536`, a bound on syntax depth taken from the tokens before parsing. It only affects single expressions or chains tens of thousands of terms long. Bulk `VALUES` and long `IN` lists do not count toward it.

### 5.4 Transaction Control

```sql
BEGIN [TRANSACTION | WORK];
START TRANSACTION;
COMMIT [TRANSACTION | WORK];
ROLLBACK [TRANSACTION | WORK];
```

- Nested transactions are not supported (`BEGIN` while already in a transaction raises `Error::SqlExec`).
- `COMMIT` and `ROLLBACK` outside an explicit transaction raise `Error::SqlExec`.
- See [§8](#8-transactions--mvcc-semantics) and [TRANSACTIONS.md](TRANSACTIONS.md) for Snapshot Isolation and conflict semantics.

---

## 6. Function & Operator Reference

All scalar expressions are bound in [`crates/fdb-query/src/sql/binder/expr.rs`](../crates/fdb-query/src/sql/binder/expr.rs) and evaluated identically by the row evaluator ([`crates/fdb-query/src/sql/expr.rs`](../crates/fdb-query/src/sql/expr.rs)) and the vectorized evaluator ([`crates/fdb-query/src/exec/vec_expr/mod.rs`](../crates/fdb-query/src/exec/vec_expr/mod.rs)).

### 6.1 Arithmetic, Logical, Comparison & Pattern Operators

| Operator | Syntax | Input Types | Return Type | NULL Behavior | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Addition | `a + b` | Numeric | `promote_numeric_type(a, b)` | Propagates `NULL` | Checked integer overflow |
| Subtraction | `a - b` | Numeric | `promote_numeric_type(a, b)` | Propagates `NULL` | Checked integer overflow |
| Multiplication | `a * b` | Numeric | `promote_numeric_type(a, b)` | Propagates `NULL` | Checked integer overflow |
| Division | `a / b` | Numeric | `promote_numeric_type(a, b)` | Propagates `NULL` | Integer truncates toward 0; error on `/ 0` (int & float) and `MIN / -1` |
| Modulo | `a % b` | Numeric | `promote_numeric_type(a, b)` | Propagates `NULL` | Error on `% 0` (int & float) and `MIN % -1` |
| Unary plus | `+a` | Numeric | Same as `a` | `NULL` → `NULL` | Identity on numeric types |
| Unary minus | `-a` | Numeric | Same as `a` (`INT64` at runtime for `UINT64`) | `NULL` → `NULL` | Checked overflow (`-i32::MIN`, `-i64::MIN`, `UINT64 > i64::MAX`) |
| Bitwise AND, OR, XOR | `a & b`, `a \| b`, `a # b` | `INT`, `BIGINT`, `UINT64` | Wider signed type, or `UINT64` if either operand is unsigned | Propagates `NULL` | A signed operand paired with `UINT64` must be nonnegative |
| Bitwise complement | `~a` | Integer | Same as `a` | Propagates `NULL` | Inverts every bit |
| Shift | `a << n`, `a >> n` | Integer pair | Same as `a` | Propagates `NULL` | Counts outside 0–31 for `INT` or 0–63 for `BIGINT` and `UINT64` raise an execution error. Right shift sign-extends signed values and zero-fills unsigned values. |
| Logical AND | `a AND b` | `BOOL` | `BOOL` | 3VL (`FALSE AND NULL` → `FALSE`) | Left-to-right short-circuit |
| Logical OR | `a OR b` | `BOOL` | `BOOL` | 3VL (`TRUE OR NULL` → `TRUE`) | Left-to-right short-circuit |
| Logical NOT | `NOT a` | `BOOL` | `BOOL` | `NOT NULL` → `NULL` | |
| Comparisons | `=`, `!=` / `<>`, `<`, `<=`, `>`, `>=` | Same type, any numeric pair, `TIMESTAMP` ↔ `VARCHAR`, or matching-depth compatible `List`s | `BOOL` | `NULL` if either top-level side is `NULL` | Exact `SqlNumber` & IEEE `total_cmp` (see [§4.2](#42-exact-numeric-comparisons--ieee-754-total-ordering)). Arrays compare lexicographically with element `NULL`s equal to `NULL` and sorting after non-`NULL` elements. |
| Null-safe distinctness | `a IS [NOT] DISTINCT FROM b` | Comparable types | `BOOL` | Never `NULL` (`NULL IS NOT DISTINCT FROM NULL` → `true`) | Uses `sql_compare` when both non-NULL |
| Null tests | `a IS [NOT] NULL` | Any | `BOOL` | Never `NULL` | |
| Range check | `x [NOT] BETWEEN lo AND hi` | Comparable types | `BOOL` | 3VL (`(x >= lo) AND (x <= hi)`) | Inclusive endpoints |
| Membership list | `x [NOT] IN (v1, v2, ...)` | Comparable types | `BOOL` | 3VL (see [§4.5](#45-null-semantics--three-valued-logic-3vl)) | Vectorized `ConstInSet` hash/set probe for constant lists |
| Pattern match | `s [NOT] LIKE pat`, `s [NOT] ILIKE pat` | `VARCHAR`, `VARCHAR` | `BOOL` | `NULL` if either side is `NULL` | `%` = 0+ chars, `_` = 1 Unicode scalar value, `\` escapes next char (trailing `\` is literal). `ILIKE` uses full Unicode lowercasing for non-ASCII strings. Precompiled linear/KMP matcher in [`crates/fdb-query/src/sql/expr/like.rs`](../crates/fdb-query/src/sql/expr/like.rs). |
| Concatenation | `a \|\| b` | `List \|\| List`, `List \|\| elem`, `elem \|\| List`, or any scalars | Unified `List` or `VARCHAR` | For `List \|\| List` / scalars: `NULL` if either side is `NULL`; for `List \|\| elem` / `elem \|\| List`: appending/prepending `NULL` element to a non-null array produces an array containing `NULL`, while a `NULL` array propagates `NULL` | Overloaded: dispatches to `array_cat`, `array_append`, or `array_prepend` when either operand is a `List`, else formats scalars as `VARCHAR` (`\x...` for `VARBYTES`) |
| Array subscript & slice | `a[i]`, `a[i][j]`, `a[i:j]` | `List`, integer indices | Element type (`a[i]`) or same `List` (`a[i:j]`) | `NULL` if array or index is `NULL`; out-of-bounds `a[i]` returns `NULL` | 1-based indexing. Slices are inclusive (`[i..=j]`), clamped to array bounds, and return `[]` when `i > j`. Subscripts chain up to the array's depth. |
| Array containment & overlap | `a @> b`, `a <@ b`, `a && b` | Compatible `List` pair | `BOOL` | `NULL` if either top-level array is `NULL` | Set semantics over top-level elements (`@>` = `a` contains all of `b`, `<@` = `a` contained by `b`, `&&` = non-empty intersection); element `NULL` matches element `NULL` |
| Row comparisons | `(a, b) <op> (c, d)`, `ROW(a, b) <op> ROW(c, d)`, `IN`, `BETWEEN`, `IS [NOT] DISTINCT FROM`, `IS [NOT] NULL` | Rows of equal length with comparable columns | `BOOL` | `=` is `FALSE` if any pair differs, else `NULL` if any pair is unknown. For `<`, `<=`, `>` and `>=` the first pair that is not equal decides, and is unknown if it has a `NULL`. | Rows compare left to right. `IS NULL` needs every column to be `NULL`, and `IS NOT NULL` needs none to be. A row is not a value of its own: it cannot be selected, stored or passed to a function other than `ARG_MIN` and `ARG_MAX`. |
| Quantified array comparisons | `e <op> ANY (a)`, `e <op> ALL (a)` (`=`, `<>`, `<`, `<=`, `>`, `>=`) | Comparable scalar/inner-list `e`, `List` `a` | `BOOL` | Full 3VL: `NULL` array → `NULL`; empty array → `FALSE` (`ANY`) / `TRUE` (`ALL`); `NULL` element yields `NULL` unless short-circuited by a `TRUE` (`ANY`) or `FALSE` (`ALL`) | Equivalent to combining `e <op> a[k]` with SQL 3VL `OR` (`ANY`) or `AND` (`ALL`) |

### 6.2 String, Math, Array, Hash & PRNG Scalar Functions

| Function | Signature / Aliases | Input Types | Return Type | NULL Behavior | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Bit count | `bit_count(x)` | `INT`, `BIGINT`, `UINT64` | `BIGINT` | Propagates `NULL` | Counts set bits at the input width. For example, `bit_count(CAST(-1 AS INT))` returns 32. |
| `LOWER` | `LOWER(s)` | `VARCHAR` | `VARCHAR` | `NULL` → `NULL` | Full Unicode `str::to_lowercase` |
| `UPPER` | `UPPER(s)` | `VARCHAR` | `VARCHAR` | `NULL` → `NULL` | Full Unicode `str::to_uppercase` |
| `LENGTH` | `LENGTH(x)`, `CHAR_LENGTH(x)`, `CHARACTER_LENGTH(x)` | `VARCHAR` or `VARBYTES` | `INT64` | `NULL` → `NULL` | Unicode scalar value count (`chars().count()`) for `VARCHAR`; byte length (`len()`) for `VARBYTES` |
| `SUBSTRING` | `SUBSTRING(s, start [, len])`, `SUBSTR(s, start [, len])`, `SUBSTRING(s [FROM start] [FOR len])` | `VARCHAR`, integer-coercible `start` [, integer-coercible `len`] | `VARCHAR` | `NULL` if any evaluated arg is `NULL` (short-circuits: if `s` is `NULL`, `start`/`len` are skipped) | 1-based character (Unicode scalar value) indexing. Non-positive `start` intersects `[start, start + len)` with `[1, ∞)` (PostgreSQL behavior: `SUBSTRING('héllo', 0, 3)` → `'hé'`, `SUBSTRING('héllo', -1, 3)` → `'h'`). Omitting `FROM` in `SUBSTRING(s FOR len)` defaults `start` to `1`. Negative `len` raises `Error::SqlExec`. |
| `TRIM` | `TRIM(s)` | `VARCHAR` | `VARCHAR` | `NULL` → `NULL` | Trims leading and trailing Unicode whitespace (`str::trim`). `LEADING`, `TRAILING` and other characters are [not supported](#10-not-supported). |
| `CONCAT` | `CONCAT(e1 [, e2, ...])` (≥ 1 arg) | Any (formatted via `format_value`) | `VARCHAR` | Skips `NULL` arguments (returns `''` if all args are `NULL`) | Never returns `NULL` |
| `ABS` | `ABS(x)` | Numeric | Same as `x` | `NULL` → `NULL` | Checked overflow on `INT32::MIN` and `INT64::MIN`; identity on `UINT64`; clears sign bit on floats |
| `POWER` | `POWER(a, b)`, `POW(a, b)` | Numeric | `FLOAT64` | `NULL` if either arg is `NULL` | Uses Rust `f64::powf`; errors (`Error::SqlExec`) on `0^neg` or `neg^non_int` |
| `SQRT` / `CBRT` | `SQRT(x)`, `CBRT(x)` | Numeric | `FLOAT64` | `NULL` → `NULL` | Uses Rust `f64::{sqrt, cbrt}`; `SQRT(x < 0)` raises `Error::SqlExec` |
| `EXP` / `LN` / `LOG` | `EXP(x)`, `LN(x)`, `LOG(x)`, `LOG(b, x)`, `LOG10(x)`, `LOG2(x)` | Numeric | `FLOAT64` | `NULL` if any arg is `NULL` | Uses Rust `std` `f64` methods. `LOG(x)` is base-10 (`LOG10`). `LN`/`LOG`/`LOG10`/`LOG2` error on `x <= 0`; `LOG(b, x)` also errors on `b <= 0` or `b = 1` |
| `FLOOR` / `CEIL` | `FLOOR(x)`, `CEIL(x)`, `CEILING(x)` | Numeric | Same as `x` | `NULL` → `NULL` | Preserves integer types; rejects date/time `TO <unit>` qualifiers |
| `ROUND` / `TRUNC` | `ROUND(x [, n])`, `TRUNC(x [, n])` | Numeric `x`, integer `n` | Same as `x` | `NULL` if any arg is `NULL` | Rounds half away from zero (`ROUND`) or toward zero (`TRUNC`). Preserves integer types and supports negative scales `n < 0` on integers (checked overflow) and floats |
| `SIGN` | `SIGN(x)` | Numeric | Same as `x` | `NULL` → `NULL` | Returns `-1`, `0`, or `1` (for `UINT64`, `0` or `1`; for floats, `NaN` → `NaN`, `±0.0` → `0.0`) |
| `MOD` | `MOD(a, b)` | Numeric | `promote_numeric_type(a, b)` | `NULL` if either arg is `NULL` | Errors on `b = 0`; `i32::MIN % -1` and `i64::MIN % -1` return `0` |
| `PI` / `DEGREES` / `RADIANS` | `PI()`, `DEGREES(x)`, `RADIANS(x)` | None / Numeric | `FLOAT64` | `NULL` → `NULL` | `std::f64::consts::PI`, `f64::to_degrees`, `f64::to_radians` |
| `ARRAY_CAT` / `ARRAY_APPEND` / `ARRAY_PREPEND` | `ARRAY_CAT(a, b)`, `ARRAY_APPEND(a, e)`, `ARRAY_PREPEND(e, a)` | Compatible `List` / element | Unified `List` | `ARRAY_CAT` propagates `NULL`; `ARRAY_APPEND`/`ARRAY_PREPEND` propagate `NULL` array and retain `NULL` element | Functional forms of `\|\|`; enforce `MAX_ARRAY_ELEMENTS` |
| `CARDINALITY` | `CARDINALITY(a)` | `List` | `INT64` | `NULL` → `NULL` | Total leaf element count across all dimensions (returns `0` for empty arrays) |
| `ARRAY_LENGTH` | `ARRAY_LENGTH(a, dim)` | `List`, integer `dim` | `INT64` | `NULL` if `a` or `dim` is `NULL`, `dim` out of `1..=depth`, or dimension is empty | 1-based length along dimension `dim` |
| `ARRAY_POSITION` / `ARRAY_CONTAINS` | `ARRAY_POSITION(a, e)`, `ARRAY_CONTAINS(a, e)` | `List`, comparable `e` | `INT64` / `BOOL` | `NULL` array → `NULL`; searching for `NULL` matches `NULL` elements | `ARRAY_POSITION` returns 1-based first match index (or `NULL` if absent); `ARRAY_CONTAINS` returns `BOOL` |
| `ARRAY_SORT` | `ARRAY_SORT(a)` | `List` | Same as `a` | `NULL` array → `NULL` | Ascending elements in SQL total order, `NULL` elements last |
| `ARRAY_DISTINCT` | `ARRAY_DISTINCT(a)` | `List` | Same as `a` | `NULL` array → `NULL`; keeps one `NULL` element | The first occurrence of each element, in the original order |
| `HASH64` | `HASH64(e1 [, e2, ...])` (≥ 1 arg) | Any | `UINT64` (non-null) | Never `NULL`; `NULL` encodes distinctly as `0x00` | Pure-Rust **XXH3-64** (default secret, seed `0`, [`crates/fdb-query/src/exec/xxh3.rs`](../crates/fdb-query/src/exec/xxh3.rs)) over `[arity: u32 LE]` + canonical tagged argument encodings (`SqlNumber` cross-numeric parity: `hash64(3) = hash64(3.0)`, type-tagged non-numeric separation: `hash64(1) <> hash64('1')`, arity-separated tuples). Deterministic across threads and allowed in materialized views. |
| `RANDOM` | `RANDOM()` | None | `FLOAT64` (non-null) | Never `NULL` | Uniform `f64` in `[0.0, 1.0)` from a statement-scoped SplitMix64 PRNG seeded by session `random_seed` (or entropy when unset). Reproducible with `SET worker_threads = 1` + `setseed(x)` / `SET random_seed = x`; under `worker_threads > 1`, parallel worker draw order is unspecified (prefer `hash64(seed, ...)` for parallel-reproducible sampling). Rejected in materialized views (`Error::ViewNotIncremental`). |
| `SETSEED` | `SETSEED(x)` | Numeric `x` in `[-1.0, 1.0]` | `NULL` (`INT32`) | `NULL` → `NULL` (no-op) | Validates finite `x ∈ [-1.0, 1.0]`, updates the statement PRNG, and persists `random_seed` in the session upon statement completion. Rejected in materialized views (`Error::ViewNotIncremental`). |

### 6.3 Conditional Functions & Expressions

| Construct | Syntax | Return Type | NULL Behavior | Notes |
| :--- | :--- | :--- | :--- | :--- |
| Searched `CASE` | `CASE WHEN cond1 THEN r1 [WHEN ...] [ELSE r_else] END` | Lossless common branch type or dynamic (see [§4.4](#44-set-operation-values-case--coalesce-type-unification)) | `NULL` conditions do not match; omitted `ELSE` returns `NULL` | Short-circuits: `THEN` and later `WHEN` branches evaluate only for active unmatched rows |
| Simple `CASE` | `CASE op WHEN v1 THEN r1 [WHEN ...] [ELSE r_else] END` | Same as searched `CASE` | Compares `op = v_i` with `sql_compare` (`NULL = NULL` does **not** match) | Short-circuits matching rows |
| `COALESCE` | `COALESCE(e1 [, e2, ...])` (≥ 1 arg) | Lossless common argument type or dynamic | Returns first non-`NULL` argument, or `NULL` if all are `NULL` | Short-circuits: remaining args are evaluated only for still-`NULL` rows |
| `NULLIF` | `NULLIF(a, b)` | Type of `a` | Returns `NULL` if `a = b` (`sql_compare` returns `Equal`); otherwise returns `a` (if `a` is `NULL` returns `NULL`; if `b` is `NULL` returns `a`) | Cross-numeric comparison works (`NULLIF(1, 1.0)` → `NULL`) |
| `GREATEST` / `LEAST` | `GREATEST(e1 [, e2, ...])`, `LEAST(e1 [, e2, ...])` (≥ 1 arg) | Lossless common argument type or dynamic (`CASE`/`COALESCE` rules) | Ignores `NULL` arguments; returns `NULL` only if all arguments are `NULL` | Compares non-`NULL` arguments using `sql_compare` / `total_cmp`; incompatible non-`NULL` types raise `Error::SqlExec` |

### 6.4 Date & Time Support

`fdb` provides the `TIMESTAMP` data type (microseconds since `1970-01-01 00:00:00 UTC`), ISO-8601 parsing/formatting via `CAST` and `TIMESTAMP '...'` typed literals (see [§4.3](#43-explicit-casting--coercion-matrix)), and implicit `TIMESTAMP` ↔ ISO-8601 `VARCHAR` comparisons (see [§4.2](#42-exact-numeric-comparisons--ieee-754-total-ordering)).

Fixed durations accept signed decimal quantities in microseconds, milliseconds, seconds, minutes, hours or days. A day is 86,400 seconds. Calendar units and fractions of a microsecond are rejected. Timestamp differences and standalone durations yield signed `BIGINT` microseconds. A projected duration becomes an ordinary integer across a query boundary. Checked arithmetic reports overflow on active rows.

```sql
SELECT TIMESTAMP '2026-05-01 12:30:00' + INTERVAL '1 hour' AS plus_1h;

WITH RECURSIVE reach(v) AS (
  SELECT v FROM roots
  UNION
  SELECT e.dst FROM reach r JOIN edges e ON e.src = r.v
)
SELECT v FROM reach;

SELECT l.id, r.id AS rid, l.ts - r.ts AS age_us
FROM trades l JOIN quotes r ON l.symbol = r.symbol
 AND r.ts >= l.ts - INTERVAL '2 minutes' AND r.ts <= l.ts;

SELECT l.id, r.id AS rid FROM trades l ASOF JOIN quotes r
  MATCH_CONDITION (l.ts >= r.ts) ON l.symbol = r.symbol;

SELECT id, SUM(qty) OVER (PARTITION BY symbol ORDER BY ts
  RANGE BETWEEN INTERVAL '2 minutes' PRECEDING AND INTERVAL '1 minute' FOLLOWING)
FROM trades;
```

#### Recursive queries

In **Mode F** (fixed point), join two or more branches with either `UNION` or `UNION ALL`. Use the same quantifier throughout. Branches without a self-reference are anchors. Under `UNION ALL` each remaining branch must read the working table exactly once. Under `UNION` a step may read it more than once (non-linear recursion), as in transitive closure by path doubling, which needs only `O(log diameter)` rounds:

```sql
WITH RECURSIVE tc(a, b) AS (
  SELECT src, dst FROM edges
  UNION
  SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a
)
SELECT COUNT(*) FROM tc;
```

The combined anchors fix the column types. Cast ambiguous anchors and any step expression that would otherwise widen a column.

**Mutual recursion.** A CTE in a `WITH RECURSIVE` list may reference CTEs defined later in the list. CTEs that reference each other in a cycle form one recursive group and reach their fixed point together. Every member of a group uses the same quantifier, the group needs at least one anchor branch, and a member may consist of steps only. A member may read a lower group or an earlier CTE anywhere, but references to its own group must be plain `FROM` or `JOIN` inputs, not subqueries. This odd/even reachability tests whether a graph is bipartite:

```sql
WITH RECURSIVE
  ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
  even(v) AS (SELECT CAST($1 AS BIGINT) UNION SELECT u.b FROM odd o JOIN ue u ON u.a = o.v),
  odd(v) AS (SELECT u.b FROM even x JOIN ue u ON u.a = x.v)
SELECT EXISTS (SELECT 1 FROM even JOIN odd ON even.v = odd.v) AS not_bipartite;
```

**Cycle detection.** `CYCLE c SET flag [TO v DEFAULT d] USING path` after a Mode F CTE body appends two columns: `flag` (`BOOLEAN`, or the type of `v` and `d`) and `path`, the array of `c` values from the anchor row to the current row. A row whose `c` already occurs in its path is emitted with `flag` set to `TRUE` (or `v`) and is not expanded further, so `UNION ALL` walks terminate on cyclic graphs:

```sql
WITH RECURSIVE p(v, depth) AS (
  SELECT CAST($1 AS BIGINT), 0
  UNION ALL
  SELECT e.dst, p.depth + 1 FROM p JOIN edges e ON e.src = p.v
) CYCLE v SET is_cycle USING path
SELECT path FROM p WHERE is_cycle;
```

`CYCLE a, b SET ...` compares the columns together. Its path holds the text of each row, such as `(1,2)`.

**Search order.** `SEARCH DEPTH FIRST BY c SET ord` adds a column that sorts rows as a depth-first walk, and `SEARCH BREADTH FIRST BY c SET ord` adds the depth of the row, starting at 0. The clause goes before `CYCLE`. It does not order the result by itself:

```sql
WITH RECURSIVE r(n) AS (
  SELECT 1
  UNION ALL
  SELECT t.child FROM r JOIN tree t ON t.parent = r.n
) SEARCH DEPTH FIRST BY n SET ord
SELECT n FROM r ORDER BY ord;
```

A depth-first `ord` is the array of `c` values from the anchor to the row, so several columns need a common type. A breadth-first `ord` is only the depth. Add the columns to `ORDER BY` to order the rows of one level.

`SEARCH` and `CYCLE` are rejected on keyed iteration (`USING KEY`), on mutual recursion and on non-linear CTEs.

Each round reads the previous frontier. `UNION` discovers each full row once, so a cycle stops producing rows when it revisits known vertices. `UNION ALL` preserves multiplicity. Give bag queries a termination condition. Steps may use subqueries over independent relations, including correlated predicates on the current row, `LATERAL` joins with the working table on the left, and table functions (`generate_series`, `unnest`), and may put the working table on the preserved side of a `LEFT JOIN`. Step `SELECT DISTINCT` is allowed with `UNION`. Use keyed iteration for aggregation, windows, or multiple references within one step.

In **Mode I** (keyed iteration), declare one or more output columns with `USING KEY`. This breadth-first search records a level for each reachable vertex.

```sql
WITH RECURSIVE bfs(v, lvl) USING KEY (v) AS (
  SELECT 0, 0
  UNION
  SELECT e.dst, MIN(b.lvl) + 1
  FROM bfs b JOIN edges e ON e.src = b.v
  WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs s WHERE s.v = e.dst)
  GROUP BY e.dst
)
SELECT v, lvl FROM bfs ORDER BY lvl, v;
```

The anchor initializes both tables. In the step, `bfs` reads the working table and `recurring.bfs` reads all current rows. Both stay fixed for the entire round. A step may read either table repeatedly, including in subqueries, aggregates, windows and outer joins. Parenthesize a branch with its own `ORDER BY` and `LIMIT`. Both union quantifiers have identical keyed semantics. Each key must occur at most once in the combined anchors and once in each combined step result. NULL keys compare equal. Use `GROUP BY` to resolve competing candidates.

Each round inserts new keys and replaces changed rows. Keys absent from the step retain their old rows. The query returns the final state. By default only new or changed rows enter the next working table, and iteration stops when no row changes. This differs from DuckDB. Write `USING KEY (v) KEEP UNCHANGED` for DuckDB-style propagation of every produced row. In that case the step must produce **zero rows** to stop.

Both modes use [session limits](CONFIGURATION.md#recursive-and-temporal-limits). The default allows 10,000 nonempty frontiers including the anchor. A final empty check is allowed. Keyed iteration is available in batch queries only.

**Nested recursion.** The step of a keyed CTE may contain its own `WITH RECURSIVE`, in either mode, which may read the outer working table and `recurring` table. It runs to completion in every outer round. This merges components in Borůvka's algorithm, for example. A `UNION` or `UNION ALL` step may contain a recursive CTE only if that CTE does not read the outer one.

**Correlated recursion.** A recursive CTE inside `LATERAL` or a subquery may use columns of the outer row in its anchors and steps. This finds the distances from every node:

```sql
SELECT n.id, r.v, r.d
FROM nodes n, LATERAL (
  WITH RECURSIVE bfs(v, d) USING KEY (v) AS (
    SELECT n.id, 0
    UNION ALL
    SELECT DISTINCT e.dst, f.d + 1
    FROM bfs f JOIN edges e ON e.src = f.v
    LEFT JOIN recurring.bfs s ON s.v = e.dst
    WHERE s.v IS NULL
  )
  SELECT v, d FROM bfs
) r;
```

The optimizer runs the recursions of all distinct outer rows as one. The round and row limits apply to that combined recursion.

**Filters outside.** A view can hold a whole recursion, such as the distances between all nodes, and a query with `WHERE root = 5 AND d <= 2` still computes only what it needs. This works for a column that every step passes on unchanged, and for upper limits on a column that grows by a constant in every step. A recursion with `USING KEY` has to exclude known keys for a limit on the depth, as in the examples above, and all first rows must start with the same depth. Such a condition can also decide whether the query succeeds: a recursion that never ends for root 2 ends with `WHERE root = 1`.

**Early stop.** A recursion ends as soon as the answer is complete, even if it has no end of its own, or if a later round would fail. The query must be the only reader of the CTE, and rows that are there must not change anymore: that is always so with `UNION` and `UNION ALL`, and with `USING KEY` if every step excludes known keys. It then ends early

- with `LIMIT`, once there are `OFFSET + LIMIT` rows. Conditions and calculations may be in between, but no join, aggregate or `ORDER BY`;
- in `EXISTS (SELECT … FROM r WHERE …)`, once there is a row, if the subquery does not refer to the query around it;
- with `USING KEY`, once there is the row for a condition that fixes the whole key, such as `WHERE root = 5 AND v = 9`.

`EXPLAIN` shows this as `stop_after`.

**Both directions.** To follow edges in both directions, join with `ON e.src = r.v OR e.dst = r.v` and select `CASE WHEN e.src = r.v THEN e.dst ELSE e.src END`. The planner looks up each of the two in its own index or hash table.

ASOF preserves each left occurrence. The greatest non-NULL right timestamp at or before the left time wins. Ties use the greatest canonical right row in bound user-column order, including unprojected columns. Identical copies yield one winner. Missing matches and NULL left times yield NULL right fields. Reverse the operands with `<=` for the same match. Use equality or `IS NOT DISTINCT FROM` keys, or omit `ON` for a global timeline. Extra winner filters and forward matches are unsupported. Band joins return all matching pairs with their multiplicities.

### 6.5 Aggregate Functions

Aggregate binding is implemented in `try_bind_aggregate` ([`crates/fdb-query/src/sql/binder/aggregate.rs`](../crates/fdb-query/src/sql/binder/aggregate.rs)) and executed by `HashAggregateSink` / `ColAggAcc` ([`crates/fdb-query/src/exec/pipeline/agg/mod.rs`](../crates/fdb-query/src/exec/pipeline/agg/mod.rs)). Standard single-argument aggregates accept an optional `DISTINCT` modifier (except `COUNT(*)` and `ARG_MIN`/`ARG_MAX`), and **every aggregate accepts an optional `FILTER (WHERE predicate)` clause** in both grouped and ungrouped queries.

| Function | Signature | Return Type | NULL Input Handling | Empty Input / All-NULL Group | Overflow & Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `COUNT(*)` | `COUNT(*) [FILTER (WHERE p)]` | `INT64` | Counts all qualifying rows including `NULL`s | `0` (non-null) | `COUNT(DISTINCT *)` is rejected |
| `COUNT` | `COUNT([DISTINCT] expr) [FILTER (WHERE p)]` | `INT64` | Ignores `NULL` values | `0` (non-null) | `DISTINCT` uses `OrdValue` equality (`-0.0` ≠ `+0.0`) |
| `SUM` | `SUM([DISTINCT] expr) [FILTER (WHERE p)]` | `INT32`/`INT64` → `INT64`; `UINT64` → `UINT64`; `FLOAT32`/`FLOAT64` → `FLOAT64` | Ignores `NULL` values | `NULL` | `INT32`/`INT64` accumulate in `i128` and check `i64` range on finalization (`Error::SqlExec` on overflow). `UINT64` uses checked `u64` addition. Floating-point inputs are summed exactly before rounding to `FLOAT64`. `SUM(DISTINCT float)` deduplicates by the coerced `FLOAT64` bit pattern. |
| `AVG` | `AVG([DISTINCT] expr) [FILTER (WHERE p)]` | `FLOAT64` | Ignores `NULL` values | `NULL` | Integer inputs accumulate in `i128` and floating-point inputs accumulate in a separate exact subtotal. The two subtotals are converted to and added in `FLOAT64`, then divided by the count converted to `FLOAT64`. |
| `MIN` | `MIN([DISTINCT] expr) [FILTER (WHERE p)]` | Same as `expr` (or `VARCHAR` if untyped) | Ignores `NULL` values | `NULL` | Works on all 9 data types; floats use IEEE `total_cmp` (`-NaN` is smallest). |
| `MAX` | `MAX([DISTINCT] expr) [FILTER (WHERE p)]` | Same as `expr` (or `VARCHAR` if untyped) | Ignores `NULL` values | `NULL` | Works on all 9 data types; floats use IEEE `total_cmp` (`+NaN` is largest). |
| `BOOL_AND` / `EVERY`, `BOOL_OR` | `BOOL_AND([DISTINCT] b)`, `EVERY(b)`, `BOOL_OR([DISTINCT] b)` | `BOOL` | Ignores `NULL` | `NULL` | Tests whether all or any non-null Boolean inputs are true |
| `BIT_AND`, `BIT_OR`, `BIT_XOR` | `BIT_AND([DISTINCT] x)`, `BIT_OR([DISTINCT] x)`, `BIT_XOR([DISTINCT] x)` | Same as `x` | Ignores `NULL` | `NULL` | Combines `INT`, `BIGINT` or `UINT64` masks. Repeated inputs cancel in pairs under XOR. |
| `ARG_MIN` / `MIN_BY` | `ARG_MIN(arg, key) [FILTER (WHERE p)]`, `MIN_BY(arg, key)` | Same as `arg` | Ignores rows where `key` is `NULL` (retains rows with `NULL` `arg`) | `NULL` | Returns `arg` from the row with minimal `key`. Ties on equal `key` break deterministically by choosing the smallest `arg` in SQL total order (`NULL` `arg` last). `key` may be a row: `ARG_MIN(arg, ROW(k1, k2))` skips rows with a `NULL` in any key column. `DISTINCT` is rejected. |
| `ARG_MAX` / `MAX_BY` | `ARG_MAX(arg, key) [FILTER (WHERE p)]`, `MAX_BY(arg, key)` | Same as `arg` | Ignores rows where `key` is `NULL` (retains rows with `NULL` `arg`) | `NULL` | Returns `arg` from the row with maximal `key`. Ties break deterministically by smallest `arg` (`NULL` `arg` last). `DISTINCT` is rejected. |
| `ARRAY_AGG` | `ARRAY_AGG([DISTINCT] expr [ORDER BY ...]) [FILTER (WHERE p)]` | `List` of `expr` type | Retains `NULL` elements (unlike scalar aggregates) | `NULL` | Collects group elements into a typed array (up to `MAX_LIST_DEPTH = 4` and `MAX_ARRAY_ELEMENTS`). With `ORDER BY`, ties break deterministically by ascending value order (`NULL` last). |
| `STRING_AGG` | `STRING_AGG([DISTINCT] expr, sep [ORDER BY ...]) [FILTER (WHERE p)]` | `VARCHAR` | Ignores rows where `expr` or `sep` is `NULL` | `NULL` | Concatenates strings with `sep`. With `ORDER BY`, ties break deterministically by ascending value, then separator. Without it, the order is unspecified in a query and ascending in a materialized view. |
| `VAR_POP`, `VAR_SAMP` / `VARIANCE` | `VAR_POP([DISTINCT] x) [FILTER (WHERE p)]` | `FLOAT64` | Ignores `NULL` | `NULL` (also `VAR_SAMP` of one value) | Population and sample variance. The sums of `x` and `x²` are exact, so the result does not depend on row order or threads. Any NaN or infinity gives NaN. Raises `Error::SqlExec` if the square of a finite value is out of range. |
| `STDDEV_POP`, `STDDEV_SAMP` / `STDDEV` | `STDDEV_POP([DISTINCT] x) [FILTER (WHERE p)]` | `FLOAT64` | Ignores `NULL` | As the variance | Square root of the variance. |
| `MODE` | `MODE() WITHIN GROUP (ORDER BY x) [FILTER (WHERE p)]` | Same as `x` | Ignores `NULL` | `NULL` | The most frequent value. Ties take the value that sorts first. Batch-only. |

Additional aggregate rules:

- **`FILTER (WHERE predicate)`:** Only rows where `predicate` evaluates to `TRUE` enter the aggregate (argument expressions are evaluated only on passing rows, avoiding spurious errors such as `SUM(1 / x) FILTER (WHERE x <> 0)`). If no rows pass `FILTER`, `COUNT` returns `0` and all other aggregates return `NULL`. Nested aggregates, window functions, and subqueries inside `FILTER` are rejected.

- **Empty input table:** An ungrouped aggregate query (`SELECT COUNT(*), SUM(v) FROM empty_t`) returns **1 row** (`0`, `NULL`). A grouped query (`SELECT k, COUNT(*) FROM empty_t GROUP BY k`) returns **0 rows**.
- **Floating-point results:** Grouped and ungrouped `SUM` and `AVG` use the same rounding in memory and on spill, including with `DISTINCT`. Each exact floating subtotal rounds to nearest `FLOAT64` with ties to even. An exact zero subtotal becomes positive zero, including after cancellation or input of only negative zeros. `AVG` division can underflow to a signed zero or yield infinity if the rounded floating subtotal overflowed before division.
- **Non-finite inputs:** Any NaN, or the presence of both signs of infinity, yields the canonical quiet NaN (bits `0x7ff8000000000000`). Otherwise an infinity retains its sign. Deduplication happens before accumulation and retains the existing value identity, including distinct positive and negative zeros.
- **Compound expressions:** Arbitrary arithmetic, `CASE`, scalar functions, subqueries, and window functions may wrap aggregates and group keys in `SELECT`, `HAVING`, and `ORDER BY` (e.g., `HAVING COUNT(*) >= 2`, `RANK() OVER (ORDER BY SUM(price) DESC)`).

```sql
SELECT
    category,
    COUNT(*) AS cnt,
    SUM(price) AS total,
    AVG(price) AS avg_price,
    RANK() OVER (ORDER BY SUM(price) DESC) AS spend_rank
FROM items
GROUP BY category
HAVING COUNT(*) >= 1
ORDER BY spend_rank;
```

### 6.6 Window Functions & Frames

Window functions are bound by `bind_window_call` / `resolve_window_kind_and_type` ([`crates/fdb-query/src/sql/binder/window.rs`](../crates/fdb-query/src/sql/binder/window.rs)) and executed by `WindowSink` ([`crates/fdb-query/src/exec/pipeline/window/mod.rs`](../crates/fdb-query/src/exec/pipeline/window/mod.rs)).

```sql
window_func(...) [FILTER (WHERE predicate)] OVER { name | (
    [name]
    [PARTITION BY expr [, ...]]
    [ORDER BY expr [ASC | DESC] [NULLS FIRST | NULLS LAST] [, ...]]
    [{ROWS | RANGE} { frame_start | BETWEEN frame_start AND frame_end }]
) }
```

| Function | Signature | Return Type | Nullable | Frame-Dependent? | Behavior & NULL Semantics |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `ROW_NUMBER` | `ROW_NUMBER()` | `INT64` | No | No | Sequential `1, 2, ...` per partition |
| `RANK` | `RANK()` | `INT64` | No | No | 1-based rank with gaps on ties (`1, 1, 3`); without `ORDER BY`, all rows in a partition are peers (`1`) |
| `DENSE_RANK` | `DENSE_RANK()` | `INT64` | No | No | 1-based rank without gaps (`1, 1, 2`); without `ORDER BY`, returns `1` |
| `LAG` | `LAG(expr [, offset [, default]])` | Type of `expr` | Yes | No | Looks `offset` rows backward in partition (default `offset = 1`, `default = NULL`). `offset` must be a non-negative integer (`< 0` raises `Error::SqlExec`). **If `offset` is `NULL`, returns `NULL` even when `default` is supplied.** |
| `LEAD` | `LEAD(expr [, offset [, default]])` | Type of `expr` | Yes | No | Looks `offset` rows forward in partition; same `offset` and `default` rules as `LAG` |
| `FIRST_VALUE` | `FIRST_VALUE(expr)` | Type of `expr` | Yes | Yes | Value of `expr` at the first row of the current frame (`NULL` if frame is empty or that row's value is `NULL`) |
| `LAST_VALUE` | `LAST_VALUE(expr)` | Type of `expr` | Yes | Yes | Value of `expr` at the last row of the current frame (remember default `ORDER BY` frame ends at `CURRENT ROW`) |
| `NTH_VALUE` | `NTH_VALUE(expr, n)` | Type of `expr` | Yes | Yes | Value of `expr` at row `n` of the current frame, counted from 1 (`NULL` if the frame is shorter or `n` is `NULL`). `n < 1` raises `Error::SqlExec`. |
| `NTILE` | `NTILE(n)` | `INT64` | Yes | No | Splits the partition into `n` buckets of nearly equal size, larger ones first. `n < 1` raises `Error::SqlExec`. |
| `PERCENT_RANK` | `PERCENT_RANK()` | `FLOAT64` | No | No | `(RANK - 1) / (rows - 1)`, or `0` in a partition of one row |
| `CUME_DIST` | `CUME_DIST()` | `FLOAT64` | No | No | Share of the partition's rows that sort before the current row or are its peers |
| `COUNT(*)` | `COUNT(*)` | `INT64` | No | Yes | Count of rows in the current frame (`0` if frame is empty) |
| `COUNT` | `COUNT(expr)` | `INT64` | No | Yes | Count of non-`NULL` `expr` values in the current frame (`0` if empty/all-`NULL`) |
| `SUM` | `SUM(expr)` | `INT32`/`INT64` → `INT64`; `UINT64` → `UINT64`; floats → `FLOAT64` | Yes | Yes | Sum of non-`NULL` values in frame (`NULL` if empty/all-`NULL`); checked integer overflow |
| `AVG` | `AVG(expr)` | `FLOAT64` | Yes | Yes | Average of non-`NULL` values in frame (`NULL` if empty/all-`NULL`); `i128` exact integer accumulation |
| `MIN` / `MAX` | `MIN(expr)`, `MAX(expr)` | Type of `expr` | Yes | Yes | Extremum of non-`NULL` values in frame (`NULL` if empty/all-`NULL`); `total_cmp` for floats |

**Window frame rules (`bind_window_frame`, [`crates/fdb-query/src/sql/binder/window.rs`](../crates/fdb-query/src/sql/binder/window.rs)):**

- **Named windows:** `WINDOW w AS (...)` defines a window for `OVER w`. `OVER (w ...)` extends it: the copy keeps the partitioning, may add an `ORDER BY` if `w` has none, and cannot copy a `w` that has a frame.
- **`FILTER`:** Is allowed on aggregates used as window functions and leaves out the rows of the frame that fail the predicate. Other window functions reject it.
- **Default frame with `ORDER BY`:** `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` (peer group includes all rows with equal `ORDER BY` keys).
- **Default frame without `ORDER BY`:** `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` (entire partition).
- **Short form (`ROWS frame_start` / `RANGE frame_start`):** Sets `frame_end` to `CURRENT ROW`.
- **Allowed bounds for `ROWS`:** `UNBOUNDED PRECEDING`, `<n> PRECEDING`, `CURRENT ROW`, `<n> FOLLOWING`, `UNBOUNDED FOLLOWING`, where `<n>` is a constant non-negative integer expression.
- **Allowed bounds for `RANGE`:** `UNBOUNDED PRECEDING`, `CURRENT ROW`, `UNBOUNDED FOLLOWING`, and nonnegative constant `PRECEDING` or `FOLLOWING` distances. Distances require one integral sort key for integer offsets or one `TIMESTAMP` for interval offsets. Bounds follow sort direction, include peers and use widened arithmetic. A NULL center with finite bounds sees only NULL peers.
- **Invalid bound combinations** (such as `UNBOUNDED FOLLOWING` as start, `UNBOUNDED PRECEDING` as end, or `CURRENT ROW` to `<n> PRECEDING`) are rejected at bind time.
- **Allowed clauses:** Window functions are allowed in `SELECT` and `ORDER BY` (including over post-aggregate expressions in grouped queries), and rejected in `WHERE`, `GROUP BY`, `HAVING`, `JOIN ON`, and nested inside another window function.

```sql
WITH book_items AS (
    SELECT id, category, price FROM items WHERE category = 'book'
)
SELECT
    id,
    price,
    ROW_NUMBER() OVER (ORDER BY price) AS rn,
    SUM(price) OVER (ORDER BY price ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
    LAG(price, 1, 0) OVER (ORDER BY price) AS prev_price
FROM book_items
ORDER BY price;
```

---

## 7. Query Planning, `EXPLAIN` & Prepared Statements

The stratified optimizer ([`crates/fdb-query/src/sql/opt/`](../crates/fdb-query/src/sql/opt/)) decorrelates subqueries, pushes predicates and prunes columns to a fixed point, chooses join orders (DPccp up to 10 relations, greedy beyond), and extracts `_row_id` range bounds and secondary-index access paths. Target lowering ([`crates/fdb-query/src/sql/planner.rs`](../crates/fdb-query/src/sql/planner.rs)) then selects either an OLTP fast path or a vectorized `PipelinePlan`:

| Query Pattern | Physical Operator | Execution Behavior |
| :--- | :--- | :--- |
| `SELECT ... WHERE _row_id = <expr>` | `PointGet` | Direct `OwnedTransaction::get_projected()` with only referenced columns; zero Arrow scan overhead |
| `UPDATE t SET ... WHERE _row_id = <expr>` | `PointUpdate` | Single-row lookup + `OwnedTransaction::update()` |
| `DELETE FROM t WHERE _row_id = <expr>` | `PointDelete` | Direct `OwnedTransaction::delete()` (reads row only if residual filter or `RETURNING` needs it) |
| `INSERT INTO t VALUES (...)` | `ValuesInsert` | Evaluates scalar expressions directly into `Vec<Value>` and calls `OwnedTransaction::insert()` (or conflict-checked upsert) |
| Indexed equality / prefix / range predicates | `IndexScan` | Leftmost-prefix secondary B+ tree lookup (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`) + projected PAX fetch + MVCC recheck |
| Filtered or bounded table scans | `PaxScan` (`EXPLAIN`: `PaxMorselSource`) | Minimal projection, `_row_id` range bounds, vectorized `ColumnPredicate` pushdown, and early `LIMIT` stop |
| Indexed equi-joins | `IndexNestedLoopJoin` | Probes right-side secondary B+ tree per outer row for full unique/PK lookups or selective outer inputs |
| Cyclic inner equi-joins | `MultiwayJoin` | Intersects shared keys directly for triangles, four-cycles and other eligible cyclic joins |
| Equi-joins (`ON a.k = b.k`) | `HashJoin` | Build-right hash join with exact `SqlNumber` key matching across mixed numeric types |
| Non-equi / `CROSS` joins | `NestedLoopJoin` | Full 3-valued `ON` evaluation with `LEFT JOIN` NULL-padding |

All pipeline breakers (sort, top-k, hash aggregate, distinct, window, hash join build, CTE spool) run under the shared `MemoryManager` configured by `ExecutionConfig` (`memory_limit_bytes` default 512 MiB, `spill_trigger_ratio` default `0.75`) and spill to disk rather than growing unboundedly. See [SQL_INTERNALS.md](SQL_INTERNALS.md), [EXECUTION.md](EXECUTION.md), and [CONFIGURATION.md](CONFIGURATION.md) for details.

The default `multiway_join = auto` compares the estimated size of binary join intermediates under skew with a bound for the cyclic join. Use `SET multiway_join = on` to force eligible cores, `SET multiway_join = off` to keep binary joins, or `RESET multiway_join` to restore automatic selection. Changing the effective setting invalidates prepared statements. Materialized views always use binary joins.

### Reading `EXPLAIN` output

Run these statements on the `items` table with `idx_cat_price ON items (category, price)` (matching the [tutorial](GETTING_STARTED.md)):

```sql
EXPLAIN SELECT id, price FROM items
WHERE category = 'book' AND price >= 15 AND price < 35
ORDER BY id;

EXPLAIN LOGICAL SELECT id, price FROM items
WHERE category = 'book' AND price >= 15 AND price < 35
ORDER BY id;
```

Physical plan (`EXPLAIN`):

```text
Pipeline #0 [sort_0]:
  IndexScan [table=items, index=idx_cat_price, unique=false, eq_prefix=['book'], range=[15,35), projection=[0, 1, 2], row_id=false, filters=[(category = 'book') AND (price >= 15) AND (price < 35)]]
  -> Project [cols=2]
  => Sort [spool=#0, keys=1]
FinalPipeline:
  SpoolSource [spool=#0, ordered=true]
```

Logical plan (`EXPLAIN LOGICAL`):

```text
Output: [c0(id), c2(price)]
n2: TopK [order=[c0(id) ASC], est_rows=1.0]
  n1: Project [exprs=[c0:=c0(id), c2:=c2(price)], est_rows=1.0]
    n0: Scan [table=items, cols=[u0->c0(id), u1->c1(category), u2->c2(price)], index=idx_cat_price(eq=1, range=(true,true)), filters=[(c1(category) = 'book') AND (c2(price) >= 15) AND (c2(price) < 35)], est_rows=1.0]
```

In the physical plan, follow `Pipeline #0` from `IndexScan` through `Project` to `Sort`. `eq_prefix=['book']` fixes the first index column and `range=[15,35)` bounds the second. `projection=[0, 1, 2]` includes `category` for the residual filter; `Project [cols=2]` leaves only `id` and `price`. `FinalPipeline` streams the ordered result from `SpoolSource`.

In the logical plan, `index=idx_cat_price(eq=1, range=(true,true))` shows 1 equality prefix column and both lower and upper range bounds. `est_rows` is the optimizer's cardinality estimate; confirm the actual operators chosen in the physical `EXPLAIN`.

### Reading `EXPLAIN ANALYZE` output

`EXPLAIN ANALYZE` runs the query in the current transaction (or a read-only snapshot), discards its rows, and annotates the physical plan. For reachability over a binary tree of 4,095 vertices whose `edges` table is indexed on `src`:

```sql
EXPLAIN ANALYZE WITH RECURSIVE r(v) AS (
  SELECT 0 UNION SELECT e.dst FROM r JOIN edges e ON e.src = r.v
) SELECT COUNT(*) FROM r;
```

```text
Pipeline #0 [recursive_group_r_0]: (actual rows=4095, time=4.304 ms, spill=0 B, peak_mem=3118847 B)
  Empty
  => RecursiveGroup [members=[r(mode=UNION, spool=#0)], captured=[], multi_row_indexes=0, variants=1]
    Anchor r#0:
      Values [rows=1]
      -> Project [cols=1]
    StepVariant #0 [target=r, label=recursive_step_r_b0_v0]:
      Pipeline #0 [hash_join_build_0 [hoisted]]:
        PaxMorselSource [table=edges, projection=[0, 1], row_id=false]
        => HashJoinBuildSink [#0, build_keys=[src]]
      FinalPipeline:
        SpoolSource [spool=#0, ordered=false]
        -> HashJoin [#0, Inner, probe_keys=[v]]
        -> Project [cols=1]
    AdaptiveIndexVariant #0 [tables=[edges], label=recursive_step_r_b0_v0_index]:
      SpoolSource [spool=#0, ordered=false]
      -> IndexNestedLoopJoin [Inner, table=edges, index=edges_src, probes=[v]]
      -> Project [cols=1]
  Recursion: rounds=12, termination=fixpoint, invariant_builds=1, frontier first=1 last=2048 max=2048 total=4095, histogram=[1:1 2-8:3 9-64:3 65-512:3 513-4096:2]
  Adaptive: index_rounds=6, hash_rounds=6, switch_round=7
Pipeline #1 [hash_agg_1]: (actual rows=4095, time=0.031 ms, spill=0 B, peak_mem=100474 B)
  SpoolSource [spool=#0, ordered=false]
  => HashAggregate [spool=#1, groups=0, aggs=1]
FinalPipeline: (actual rows=1, time=0.003 ms, spill=0 B, peak_mem=32984 B)
  SpoolSource [spool=#1, ordered=false]
  -> Project [cols=1]
Execution: time=4.346 ms, rows_scanned=4220, peak_mem=3118847 B, spill=0 B, spill_files=0
Recursion totals: rounds=12, frontier_rows=4095, max_frontier=2048, invariant_builds=1, index_rounds=6, hash_rounds=6
```

The frontier doubles each round. The step probes `edges_src` while the frontier is small, then builds the hoisted hash table once at round 7 and hashes for the remaining rounds.

- **Pipeline annotations:** `rows` counts the rows reaching the pipeline's sink, `time` its wall time, `spill` the bytes it wrote to spill files, and `peak_mem` the highest tracked memory while it ran. A pipeline that did not run shows `(never executed)`.
- **`Recursion:`** `rounds` counts executed step rounds (the anchor is not a round; the last round may find nothing new). `termination` is `fixpoint` when deduplication or keyed state stopped producing changes, `row limit` when a `LIMIT` ended a `UNION ALL` recursion early, or `empty frontier` for `UNION ALL` and `KEEP UNCHANGED`. `invariant_builds` counts hash tables and spools built once and reused by every round. `frontier` reports the first, last and largest nonempty frontier and their total (rows the recursion produced, anchor included), and `histogram` counts frontiers by size bucket (`1`, `2-8`, `9-64`, `65-512`, `513-4096`, `>4096`).
- **`Adaptive:`** appears when a step probes an indexed table adaptively. It counts the rounds that probed the index and that probed the hash table, and the round of the switch (see `recursive_lazy_build_threshold`).
- **`Multiway joins:`** reports the number of joins, the number of spill partitions processed and `peak_intermediate_rows`. This peak counts the largest set of partial key bindings at any depth, before a final aggregation such as `COUNT(*)`.
- **`Execution:`** and **`Recursion totals:`** repeat the statement's `ExecutionStats`.

Statistics are measured per pipeline, not per operator, and times cover execution, not planning. A `_row_id` point lookup runs no pipeline; `EXPLAIN ANALYZE` prints its plain plan. Streaming callers can watch a running recursion with `SqlBatchStream::progress()` or `CancelToken::progress()` ([RUST_API.md](RUST_API.md#streaming-queries-canceltoken-and-readonlyguard)).

### Prepared Statements (`SqlSession::prepare`)

`prepare()` parses, binds, optimizes, and plans once, recording catalog and session guards in the `PreparedStatement` ([`src/sql/prepared.rs`](../src/sql/prepared.rs), [`src/sql/statement_plan.rs`](../src/sql/statement_plan.rs)):

- a session stamp for changes to `multiway_join`,
- `(TableId, schema_version)` for every referenced base table,
- catalog identity for ordinary views and registration identity for materialized views,
- for a write to an ordinary view, whether each view on its path has a trigger for that event, and
- a weak pointer to the `Database` handle.

`execute_prepared(&stmt, params)` validates these stamps in place and executes with zero re-parsing or re-planning. If a referenced table is altered (`ALTER TABLE`) or dropped (`DROP TABLE`), or a referenced view is dropped or recreated, `execute_prepared` returns `Error::StatementInvalidated` instead of reading stale metadata. Incremental row changes to tables or views preserve the binding.

**If an index of one of its tables is created or dropped, the statement is planned again** the next time that it is executed. So it uses a new index and goes on without a dropped one, and all clones and sessions that share the statement get the new plan. It only fails with `StatementInvalidated` if it cannot do without the dropped index, like an `ON CONFLICT (sku)` without another unique index on `sku`. A stream that is already open and reads the index fails too.

For a costed parameterized index range, `EXPLAIN` marks the provisional choice with `recheck_at_bind`. After stamp validation, execution estimates the concrete index bounds against current table statistics and chooses between the index and a PAX scan. Both retain the residual filters. If estimates are unavailable, execution keeps the planned choice.

The statement is also planned again when one of its tables has become a different one, for example because it has twice as many rows, or because about as many rows were changed as there were. The database notices that by itself, usually within milliseconds, but at most every 10 seconds for a table that does not grow. Call `Database::refresh_statistics` if the next execution must have the best plan. If the statement reads a materialized view, it is also planned again once the view has twice as many rows, or half as many.

**A statement with a join can have more than one plan.** If the parameters of an execution match more than 8 times as many rows as usual, or fewer than an eighth, according to an index or to the sample of the table, the statement is planned for them, and keeps up to four such plans next to the usual one. For example, a customer with 1,250 orders needs another plan than one with 5. All plans return the same rows. `execute_params` plans for its values from the start.

**Pass parameters with the type of their column** if the query has a join. With `c.id = $1` and `o.customer = c.id`, the planner also looks for `o.customer = $1`, but only if the value can be compared with that column: any number with a `BIGINT`, but no text. For a `TIMESTAMP`, pass a timestamp and not its text. The rows and errors are the same either way, only the plan can be slower.

### SQL text that comes again

`execute`, `execute_params` and `execute_stream*` keep the plans of the last 64 texts of the session. The same text then runs almost as fast as a prepared statement: a read by key takes 8 µs instead of 100. You do not have to do anything for that, and rows and errors are the same as without. It only works if the text is really the same, so use parameters instead of writing values into it.

After a change of the schema, the text is simply planned again, where a prepared statement can fail with `StatementInvalidated`.

### Diagnosing prepared statement invalidation

`execute_prepared` returns `Error::StatementInvalidated` for a stale table or view binding, or if `ON CONFLICT` has lost its unique index, `Error::RightsChanged` if the statement was prepared for another user or before a change of the rights that it depends on, and `Error::SqlExec` with `prepared statement belongs to a different database handle` for another handle (including a database reopened at the same path). Re-prepare the SQL against the current catalog and adjust the query if the schema changed.

```rust
use fdb::{Error, SqlSession, Value};

fn refresh_after_schema_change(session: &mut SqlSession) -> fdb::Result<()> {
    session.execute("CREATE TABLE readings (value BIGINT)")?;
    session.execute("INSERT INTO readings VALUES (24)")?;
    let query = "SELECT value FROM readings WHERE value >= $1";
    let params = [Value::Int64(20)];
    let prepared = session.prepare(query)?;

    session.execute("ALTER TABLE readings ADD COLUMN label VARCHAR")?;
    assert!(matches!(
        session.execute_prepared(&prepared, &params),
        Err(Error::StatementInvalidated(_))
    ));

    let refreshed = session.prepare(query)?;
    let result = session.execute_prepared(&refreshed, &params)?;
    assert!(matches!(result, fdb::SqlResult::Query { rows, .. }
        if rows == vec![vec![Value::Int64(24)]]));
    Ok(())
}
```

---

## 8. Transactions & MVCC Semantics

Each `SqlSession` holds an `Arc<Database>` and `active_txn: Option<OwnedTransaction>` ([`src/sql/mod.rs`](../src/sql/mod.rs), [`src/sql/executor.rs`](../src/sql/executor.rs)):

- **Autocommit mode (no `BEGIN`):**
  - Read queries (`SELECT`) open an `OwnedTransaction` wrapped in a `ReadOnlyGuard` to pin the MVCC GC horizon and end it via `OwnedTransaction::finish_readonly()` — **zero WAL frames written**.
  - Write DML (`INSERT`, `UPDATE`, `DELETE`) opens an `OwnedTransaction`, applies all mutations, and commits (or aborts automatically on error, giving statement-level atomicity).
- **Explicit transactions (`BEGIN` ... `COMMIT` / `ROLLBACK`):**
  - All statements inside the block share one Snapshot Isolation transaction (no dirty reads, repeatable reads across concurrent commits).
  - Concurrent updates to the same row surface `Error::WriteConflict` (First-Updater-Wins).
  - If a write statement fails after mutating rows, the explicit transaction enters a needs-abort state: subsequent reads, writes, and `COMMIT` fail with `Error::TxnNeedsAbort` until `ROLLBACK`. A recoverable error before any row changes leaves the transaction usable.
  - `ROLLBACK` (or dropping `SqlSession` while in a transaction) immediately undoes uncommitted versions and discards pending CDC/DBSP deltas.

See [TRANSACTIONS.md](TRANSACTIONS.md) and [ERRORS.md](ERRORS.md) for isolation guarantees and error recovery patterns.

---

## 9. SQL ↔ Live DBSP Materialized Views

`CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [REFRESH SYNC | ASYNC] AS <query>` lowers the query through the full SQL binder and stratified optimizer (`PlanGraph -> DbspCircuit`, [`src/sql/views.rs`](../src/sql/views.rs), [`crates/fdb-query/src/dbsp/circuit/mod.rs`](../crates/fdb-query/src/dbsp/circuit/mod.rs)) into a unified, out-of-core spine-backed `MaterializedView`:

- **Stateless linear operators:** `SELECT *` / expressions / `WHERE` (arbitrary SQL predicates) / `PROJECT` / `UNION ALL` / `VALUES`.
- **Set operations & deduplication:** `SELECT DISTINCT`, `UNION`, `INTERSECT [ALL]`, `EXCEPT [ALL]`.
- **Joins:** Multi-way joins, self-joins, `INNER`, `CROSS`, `LEFT`, `RIGHT` and `FULL OUTER`, `SEMI`, and `ANTI` joins (including decorrelated `EXISTS` / `IN` / `NOT EXISTS` subqueries), composite keys, cross-numeric and `Timestamp`/`VarChar` keys, `IS NOT DISTINCT FROM`, and residual predicates.
- **Aggregates & `HAVING`:** `GROUP BY` (including arbitrary expressions), ungrouped global aggregates (exact SQL empty-table row semantics), `HAVING`, `COUNT(*)`, `COUNT(expr)`, `SUM` (`Int32`/`Int64`/`UInt64`/`Float32`/`Float64` with checked integer overflow and retraction-exact float sums), `AVG`, `MIN`, `MAX`, and `DISTINCT` inside aggregates (`COUNT(DISTINCT x)`, `SUM(DISTINCT x)`, etc.). Also `FILTER (WHERE ...)`, `BOOL_AND`/`BOOL_OR`, `BIT_AND`/`BIT_OR`/`BIT_XOR`, `ARG_MIN`/`ARG_MAX`, `ARRAY_AGG`, `STRING_AGG`, `VAR_*` and `STDDEV_*`, with exact retraction. `ARRAY_AGG` and `STRING_AGG` rebuild the result of a group from its stored inputs whenever the group changes.
- **Table functions:** `generate_series` and `unnest`, alone or in a `LATERAL` join.
- **Recursion:** `UNION` and `UNION ALL` recursive CTEs with one or more steps, including non-linear, mutual and correlated recursion, `SEARCH`, `CYCLE`, and steps with a `LEFT JOIN`, `EXISTS` or `NOT EXISTS`. Keyed recursion (`USING KEY`) is rejected.
- **Window functions:** `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `PERCENT_RANK`, `CUME_DIST`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, and running `SUM`/`COUNT`/`AVG`/`MIN`/`MAX` over `ROWS` or standard `RANGE` frames (including out-of-core spilled partition replay).
- **Bounded Top-K & CTEs:** `ORDER BY ... LIMIT K [OFFSET M]`, multi-reference CTEs, `DISTINCT ON`, and derived tables.
- **Cascading & Async views:** `REFRESH SYNC` views can depend on other `REFRESH SYNC` views (maintained in strict topological order at commit Stage 3); `REFRESH ASYNC` views spawn a background worker tailing `CdcReader` (enabling selective base-table CDC automatically for their transitive source tables under default `CdcCaptureMode::Auto`, and disabling unshared tables automatically when dropped) and can depend on any existing view.
- **Inspection & streaming:** Inspect plans with `EXPLAIN DBSP <sql>`, query lock-free via `SELECT ... FROM view_name` (`SpineScanSource`), inspect metadata via `SHOW TABLES` / `DESCRIBE`, wait on async catch-up via `Database::wait_for_view_commit_ts`, and subscribe to view deltas via `Database::open_view_cdc_reader` / `open_view_cdc_reader_with_snapshot`.

Constructs that cannot be maintained incrementally (unbounded `ORDER BY` without `LIMIT`, `OFFSET` without `LIMIT`, `_row_id`, query parameters `$1`, scalar subqueries `Join(Single)`, expression-position `Join(Mark)`, recursion with `USING KEY`, `MODE`, non-deterministic `random()`/`setseed()`, and `REFRESH SYNC` depending on `REFRESH ASYNC`) are rejected upfront with `Error::ViewNotIncremental`. Deterministic `hash64(...)` is fully supported inside materialized views.

**Lifecycle:** Creating a view seeds it from a consistent MVCC snapshot at the current `commit_ts`. The view and its contents survive restarts, including crashes. `CHECKPOINT` also saves the state of all views, which shortens the next open. See [Keep views across restarts](DBSP_ZSETS.md#keep-views-across-restarts). A view's output columns are fixed at creation: `ALTER TABLE ADD COLUMN` on a source table preserves existing view bindings and continues maintaining them cleanly.

### In-memory views

```sql
CREATE MATERIALIZED VIEW hot IN MEMORY (limit_bytes = 16777216) AS
    SELECT g, COUNT(*) AS n FROM t GROUP BY g;
```

An in-memory view accepts the same queries as any other view and is read the same way. The differences:

- **Nothing survives a restart.** The view is not in the catalog or the WAL. After a close or a crash it is gone, and the application has to create it again.
- **Its contents never go to disk.** Commits do no extra I/O for a `REFRESH SYNC` view. A `REFRESH ASYNC` view still needs the CDC log of its source tables. While the view is being created, reading its input may use temporary files.
- **Its memory has a hard limit**, `limit_bytes`, from 1 MiB to 4 GiB minus one byte. The default is `exec.in_memory_view_default_limit_bytes`. Live memory across all in-memory views together must fit `exec.in_memory_view_budget_bytes`, which is separate from the memory of queries and is charged lazily as views allocate state. If the host sets `exec.in_memory_view_user_budget_bytes`, the views that a [user](#users-and-rights) creates [share one cap](CONFIGURATION.md#memory-for-the-views-of-a-user) under the global budget, and `limit_bytes` is the most that one of them may use.
- **A view that outgrows its limit, or finds the pool of its user full, is evicted.** If the shared global budget `exec.in_memory_view_budget_bytes` fills up during a commit, `fdb` evicts the largest view of the largest consumer to make room. The commit succeeds. The evicted view gives up its contents, and so does every in-memory view that reads it. From then on, reading it fails with `Error::ViewEvicted`, never with old or missing rows. Drop it and create it again, with a larger limit if needed. `IF NOT EXISTS` does not replace an evicted view.
- **So is a view whose query fails for a new row,** for example with a division by zero, an overflow or a recursion limit. The commit succeeds, and `Error::ViewEvicted` tells why. A durable `REFRESH SYNC` view makes the commit fail instead. The same holds if a bug makes the computation panic, see `Panicked` in [ERRORS.md](ERRORS.md).
- **Its work can have a time limit.** See [Limit the time of a view](#limit-the-time-of-a-view).
- **A view that does not fit when it is created** fails with `Error::ViewMemoryExceeded` (for its own limit or its user's pool) or `Error::MemoryLimitExceeded` with `MemoryLimitScope::GlobalViewPool` (if the global budget is full; `CREATE` never evicts existing views).
- Changes queued for a [change subscription](RUST_API.md) count towards the limit. By default a subscriber may hold a quarter of the limit, and in the pool of a user at most an eighth of what is left there. One that falls further behind gets `Error::CdcSlotExpired`, and the view stays.
- A durable view cannot read an in-memory one. The opposite works.
- **`ORDER BY .. LIMIT` over one table** needs memory only for the first rows and 1,000 spare ones, see [which views](DBSP_ZSETS.md#limit-views-that-keep-only-the-first-rows). This also holds for durable views. A commit that removes more rows than that from the start of the order waits until they are read again.
- A transaction that wrote to a source table before the view was created, and commits afterwards, can fail with `Error::CdcConsumerRaced`. This holds for every view, but in-memory views are created at each start. Create them before you let writers in, or enable `DbConfig::always_buffer_logical_deltas` / `Database::set_delta_buffering`.
- Checkpoints of the view, durable CDC slots, view CDC retention and event-time floors are not supported.

`SHOW TABLES` lists these views as `IN MEMORY MATERIALIZED VIEW`, and `EXPLAIN DBSP` shows their storage and limits. For sizing, see [OPERATIONS.md](OPERATIONS.md#size-in-memory-views).

#### Views without contents

```sql
CREATE MATERIALIZED VIEW open_tasks IN MEMORY (contents = none) AS
    SELECT list, id, title FROM tasks WHERE NOT done;
```

Such a view only tells its readers which rows each commit adds to the result or removes from it. An application that shows a part of a large table reads the rows with an ordinary query, and [follows the view](RUST_API.md#follow-a-view-without-contents) for the changes.

- **Creating it reads no table,** so it takes as long for ten million rows as for none. It still waits for commits that are running.
- **It needs memory only for the work of a commit and for changes that its readers have not read.** These count towards `limit_bytes` or the pool of the user, as for every in-memory view. Each open reader also reserves its queue at once, up to 128 KiB.
- **The query may only have columns, expressions, `WHERE` and `UNION ALL` over tables.** Everything else needs contents, such as joins, `GROUP BY`, `DISTINCT`, `LIMIT` and other materialized views as sources. `CREATE` then fails with `Error::ViewNotIncremental`. Conditions of [rights](#users-and-rights) are fine.
- **Reading it is an error,** `Error::ViewWithoutContents`, and never an empty result. This also holds for a query that uses it somewhere inside, for another view over it, and for writing deltas to it.
- **Rows that are already there are not checked.** If the query fails for one of them, for example with a division by zero, creating the view still works. The view is evicted once a commit changes such a row.
- **It needs `REFRESH SYNC`,** which is the default.

Everything else is as for other in-memory views: eviction, time limits, TTL and rights.

#### Limit the time of a view

```sql
CREATE MATERIALIZED VIEW hot IN MEMORY (limit_step_ms = 50) AS
    SELECT a.id, b.id AS other FROM t a JOIN t b ON a.n < b.n;
```

A commit computes the changes of every `REFRESH SYNC` view of its tables, except for those [that it cannot concern](#many-views-on-one-table). Until that is done, other commits to these tables wait. `limit_step_ms` bounds the time that one view may take for this in one commit.

- **A view that needs more is evicted,** like one that outgrows its memory. The commit succeeds, usually a few milliseconds after the limit. `Error::ViewEvicted` has the reason `EvictionReason::TooSlow`.
- **It counts the computing time of the committing thread.** A busy or suspended computer does not make a view slow. If a commit tries a view more than once, all attempts share the limit.
- **It is per view.** A commit that changes the tables of ten views can take ten times as long. The host can also limit [all views of a user together](CONFIGURATION.md#time-for-the-views-of-a-user).
- **`0` means no limit.** That is also the default, which `exec.in_memory_view_default_limit_step_ms` changes. If it does, a view that a [user](#users-and-rights) creates gets at most that much time: a larger `limit_step_ms`, or `0`, is lowered to it without an error.
- **One transaction can use other limits,** for example for a large import: `Transaction::set_view_step_limits`.
- **Creating the view is limited only at its end.** Commits go on while it reads its input. Then it catches up with the last commits, and others wait for that. If this takes longer than the limit, it lets them go on and tries again. After three times, `CREATE` fails with `Error::ViewTooSlow`.
- **`REFRESH ASYNC` views have no such limit,** because no commit waits for them. Setting one is an error, and the default does not apply to them.
- **Time limits need Linux or Android.** On other systems, a limit fails with `Error::Unsupported`.

### Many views on one table

A commit does not compute views that read only rows with another value in some column. So a view for each list costs a commit next to nothing, except for the lists that it changes:

```sql
CREATE MATERIALIZED VIEW list_3 IN MEMORY AS SELECT id, title FROM tasks WHERE list = 3 AND NOT done;
CREATE MATERIALIZED VIEW list_4 IN MEMORY AS SELECT id, title FROM tasks WHERE list = 4 AND NOT done;
```

- **The condition must be `column = constant`,** alone or connected to others by `AND`. One is enough. Conditions of [rights](#users-and-rights) count as well.
- **The column can have any type except a floating-point number or an array.** For a number, the constant must be an integer.
- **If the view reads the table more than once,** as in a join with itself, each of these needs such a condition.
- **A row that moves from one list to another** concerns the views of both.
- **`>`, `IN`, `OR` or an expression such as `list + 0 = 3` do not count,** and neither does a condition behind another one that can fail, such as `1 / n > 0`. Every commit to the table computes such a view.

This holds for `REFRESH SYNC` views. If all lists can share one view, that is still better, because it also saves the memory.

### Delete unused views

```sql
CREATE MATERIALIZED VIEW report WITH (ttl_secs = 604800) AS SELECT ...;
ALTER MATERIALIZED VIEW report SET (ttl_secs = 86400);
ALTER MATERIALIZED VIEW report RESET (ttl_secs);
```

A view with a TTL is dropped once nobody has used it for `ttl_secs` seconds. Without a TTL it stays until you drop it.

> [!WARNING]
> Expiry is a real `DROP MATERIALIZED VIEW`. The definition and all saved state are deleted, and cannot be brought back.

- **Use** is what users do with the view: queries that read it, reads and waits from Rust, [deltas applied to it](RUST_API.md#views-as-targets), open change subscriptions, `ALTER`, and an explicit checkpoint of the view. Changes to its source tables, background work, `SHOW` and `DESCRIBE` are not use.
- A view does not expire while a query reads it, another view reads it, or a durable CDC slot names it.
- **Opening the database gives every view its full TTL again.** Only the TTL is saved, not the time a view has been unused. A database that is reopened more often than the TTL never deletes the view.

---

## 10. Not Supported

The SQL binder ([`src/sql/statement/`](../src/sql/statement/mod.rs), [`crates/fdb-query/src/sql/binder/`](../crates/fdb-query/src/sql/binder/mod.rs)), IR lowering ([`crates/fdb-query/src/sql/ir/lower.rs`](../crates/fdb-query/src/sql/ir/lower.rs)), materialized view compiler ([`src/sql/views.rs`](../src/sql/views.rs)), and executor ([`src/sql/executor.rs`](../src/sql/executor.rs)) explicitly reject the following features (returning `Error::SqlPlan` or `Error::SqlExec`):

| Category | Unsupported Features |
| :--- | :--- |
| **DDL & Constraints** | Array-valued index keys; `CREATE OR REPLACE VIEW` and temporary views; `CREATE TABLE` with table-level `CHECK` or `FOREIGN KEY` constraints; `UNIQUE NULLS NOT DISTINCT`; `DEFERRABLE` / `INITIALLY DEFERRED` / `NOT ENFORCED` constraints; `PRIMARY KEY` / `UNIQUE` / `CREATE INDEX` `INCLUDE (...)`; `ALTER TABLE` operations other than a single `ADD COLUMN` or `RENAME TO` (no `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN`, or adding constraints via `ALTER TABLE`); `DROP` of multiple objects in one statement; `CREATE INDEX` with non-`BTREE` `USING` methods, `DESC`, `NULLS FIRST`, expressions, operator classes, partial `WHERE` predicates, or `CONCURRENTLY`; `TRUNCATE` modifiers (`RESTART/CONTINUE IDENTITY`, `CASCADE/RESTRICT`, `ONLY`); `CREATE SCHEMA` / multi-schema namespaces (a name can have the schema `public`, any other is an error); column options other than `NULL`, `NOT NULL`, `DEFAULT`, `PRIMARY KEY` and `UNIQUE`, such as `CHECK`, `REFERENCES`, `GENERATED` and `COLLATE`; `INHERITS`, `LIKE`, `PARTITION BY`, `WITH (...)`, `TABLESPACE`, `UNLOGGED` and other table options; `CREATE SEQUENCE`; triggers on tables, `BEFORE`, `AFTER` and statement-level triggers; stored procedures. |
| **DML** | Tuple assignments (`SET (a, b) = (1, 2)`); subqueries in `MERGE` conditions and values, `merge_action()`; `COPY`; partial index predicates in `ON CONFLICT (...) WHERE ...`; `ON DUPLICATE KEY UPDATE` (use `ON CONFLICT`); `INSERT` / `UPDATE` / `DELETE` on a materialized view, or on an ordinary view that is neither [simple](#writes-through-ordinary-views) nor has a trigger for the event. |
| **Queries & Joins** | Non-linear `UNION ALL` recursion; references to a CTE's own recursive group inside a subquery; keyed iteration (`USING KEY`) inside a mutual recursion group; `SEARCH` and `CYCLE` with `USING KEY`, mutual or non-linear recursion; a recursive CTE that reads an enclosing `UNION` or `UNION ALL` recursion; `ROW(...)` as a value of its own; `RIGHT`/`FULL`/`ASOF JOIN LATERAL`; mixing comma-joins with explicit `JOIN`s; `GROUP BY ALL` / `ROLLUP` / `CUBE` / `GROUPING SETS`; `ORDER BY ALL`; table-valued functions other than `generate_series` and `unnest`, `TABLESAMPLE`, time-travel / `VERSION`, `PARTITION`, `JSON` paths, `WITH` hints, index directives, and `ONLY`/`*` inheritance modifiers in `FROM`; `SELECT *` / `t.*` in grouped queries; subqueries inside `CROSS JOIN` or non-`INNER`/`LEFT` `JOIN ON`; `FOR UPDATE` / `FOR SHARE` row locking; `FETCH FIRST` (use `LIMIT`); `QUALIFY`, `TOP`, `CONNECT BY`; `ORDER BY ... USING`; a `JOIN` without a condition (use `CROSS JOIN`). |
| **Aggregates & Windows** | `IGNORE NULLS` / `RESPECT NULLS`; `DISTINCT` inside window functions or `ARG_MIN`/`ARG_MAX`; `GROUPS` window frames; ordered-set aggregates other than `MODE`. |
| **Expressions & Functions** | Date/time functions (`NOW`, `EXTRACT`, `DATE_TRUNC`); trigonometric/hyperbolic math functions (`SIN`, `COS`, `TAN`, etc.); string functions beyond `LOWER`/`UPPER`/`LENGTH`/`SUBSTRING`/`TRIM`/`CONCAT` (no `REPLACE`, `SPLIT_PART`, `POSITION`, `LPAD`/`RPAD`, regex `~`/`SIMILAR TO`); the `^` spelling for XOR (use `#`); `?` / `:name` parameter placeholders (use `$1`, `$2`, ...); 3+ part compound identifiers (`schema.table.col`); `LIKE ... ESCAPE` with anything but `\`, `LIKE ANY`; `TRIM(LEADING ...)`, `TRIM(TRAILING ...)` and `TRIM` of given characters. |
| **Transactions & `EXPLAIN`** | Nested transactions / `SAVEPOINT` / `RELEASE SAVEPOINT` / `ROLLBACK TO`; permanent DDL, permanent `TRUNCATE`, `VACUUM`, or `CHECKPOINT` inside an open transaction; `EXPLAIN ANALYZE` of DML or DDL; `EXPLAIN VERBOSE`, `EXPLAIN QUERY PLAN`, `EXPLAIN ESTIMATE`, `EXPLAIN FORMAT ...`, `EXPLAIN (...)` options other than `ANALYZE`, and nested `EXPLAIN`. |
| **Materialized Views** | Non-incremental constructs (`Error::ViewNotIncremental`): unbounded `ORDER BY` without `LIMIT`, `OFFSET` without `LIMIT`, `_row_id`, query parameters `$1`, scalar subqueries (`Join(Single)`), expression-position mark joins (`Join(Mark)`), recursion with `USING KEY`, `MODE`, non-deterministic functions (`random`/`setseed`), `REFRESH SYNC` depending on `REFRESH ASYNC`, a durable view depending on an in-memory one; manual `REFRESH MATERIALIZED VIEW` statement. |

---

## 11. Rust Library API Example

Every type used below is re-exported at the crate root ([`src/lib.rs`](../src/lib.rs)). For streaming `SqlBatchStream` queries, `CancelToken`, and low-level `Transaction` / Arrow PAX APIs, see [RUST_API.md](RUST_API.md).

```rust
use std::sync::Arc;
use fdb::{Database, DbConfig, SqlResult, SqlSession, Value};

let db = Arc::new(Database::open("/tmp/my_fdb", DbConfig::default())?);
let mut session = SqlSession::new(Arc::clone(&db));

session.execute("CREATE TABLE accounts (owner VARCHAR NOT NULL, balance BIGINT NOT NULL)")?;

// Prepare once, execute repeatedly with positional parameters ($1, $2)
let insert = session.prepare(
    "INSERT INTO accounts (owner, balance) VALUES ($1, $2) RETURNING _row_id",
)?;
let lookup = session.prepare(
    "SELECT owner, balance FROM accounts WHERE _row_id = $1",
)?;

let res = session.execute_prepared(
    &insert,
    &[Value::VarChar("alice".into()), Value::Int64(500)],
)?;
if let SqlResult::Query { rows, .. } = res {
    let row_id = &rows[0][0];
    let out = session.execute_prepared(&lookup, std::slice::from_ref(row_id))?;
    println!("{}", out.format_pretty());
}
```

---

## 12. Interactive CLI REPL (`fdb-sql`)

Implemented in [`src/bin/fdb-sql.rs`](../src/bin/fdb-sql.rs).

```bash
# Interactive REPL (opens or creates a database directory)
cargo run --locked --bin fdb-sql -- /tmp/my_fdb

# Specify page size when creating a new database (8192, 16384, 32768, 65536)
cargo run --locked --bin fdb-sql -- /tmp/my_fdb --page-size 16384

# Execute one or more semicolon-separated SQL statements non-interactively
cargo run --locked --bin fdb-sql -- /tmp/my_fdb -c "SHOW TABLES; SELECT COUNT(*) FROM accounts;"

# Pipe a SQL script via stdin
cargo run --locked --bin fdb-sql -- /tmp/my_fdb < schema_and_seed.sql
```

### Command-Line Arguments & Flags

| Argument / Flag | Required | Default | Description |
| :--- | :--- | :--- | :--- |
| `<db_dir>` | Yes | — | Path to an existing or new `fdb` database directory (exactly one positional argument) |
| `--page-size <bytes>` | No | `DEFAULT_PAGE_SIZE` (`32768`) | Page size in bytes when creating a new database (`8192`, `16384`, `32768`, `65536`) |
| `--user <name>` | No | — | Run all SQL with the rights of this [user](#users-and-rights). `.stats` still counts the whole database |
| `-c "<sql>"`, `--command "<sql>"` | No | — | Execute one or more semicolon-separated SQL statements non-interactively and exit (dot-commands are not interpreted in `-c` mode) |
| `-h`, `--help` | No | — | Print usage information to `stderr` and exit with status `0` |

**Exit codes:**

| Exit Code | Meaning |
| :--- | :--- |
| `0` | Success (including `-h` / `--help`) |
| `1` | Failed to open database, unknown `--user`, I/O error, or SQL error in `-c` or non-interactive piped `stdin` mode |
| `2` | Invalid CLI usage (missing `<db_dir>`, unknown flag, missing flag value, invalid `--page-size`, or extra positional argument) |

### Prompts & Multi-Line Buffering

- **Prompts (TTY only):** `fdb> ` (autocommit), `fdb*> ` (inside an explicit `BEGIN` transaction), `...> ` (multi-line SQL continuation until a terminating `;` is lexed by `statement_buffer_complete`; the `;` after a trigger action does not end the statement).
- **EOF behavior:** On EOF (`Ctrl-D` or end of piped script), any trailing buffered SQL without a final `;` is still executed before exiting.
- **Error handling:** In interactive TTY mode, SQL errors print to `stderr` and the REPL continues; in `-c` and piped `stdin` mode, execution stops immediately with exit code `1`.

### Dot-Commands

Dot-commands are recognized on any line starting with `.` when the multi-line SQL buffer is empty (both interactively and in piped `stdin` scripts):

| Command | Aliases | Arguments | Action |
| :--- | :--- | :--- | :--- |
| `.help` | `.h` | None | Print dot-command list and supported SQL summary |
| `.tables` | — | None | Run `SHOW TABLES` (lists tables and views) |
| `.indexes` | — | `[table]` | Run `SHOW INDEXES` or `SHOW INDEXES ON <table>` |
| `.schema` | — | `[name]` | Run `DESCRIBE <name>` (a quoted name may contain spaces), or describe all tables and views if `<name>` is omitted |
| `.stats` | — | None | Print `page_size`, `pages_allocated`, `tables`, `commit_ts`, `lsn`, and buffer pool metrics (`resident`/`capacity`, `hits`, `misses`, `inplace_mutations`, `cow_clones`, `evictions`), and `data_written`, the bytes written to `data.pax` since opening |
| `.timing` | — | None | Toggle per-statement execution timing display (`µs` below 1 ms, `ms` otherwise); defaults to off |
| `.checkpoint` | — | None | Run `CHECKPOINT` |
| `.quit` | `.exit`, `.q` | None | Exit the REPL cleanly (dropping `SqlSession` aborts any uncommitted transaction) |
