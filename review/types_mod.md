# Review: src/sql/types.rs, src/sql/mod.rs, src/bin/fdb-sql.rs

Scope: timestamp parsing/formatting, numeric coercion, prepared-statement invalidation,
Arrow RecordBatch extraction, REPL statement splitting & transaction lifecycle.

---

## [high] `parse_timestamp_micros` accepts calendar-invalid dates and silently rolls them into a different date

**Location:** `src/sql/types.rs:287-291` (validation), `src/sql/types.rs:342-344` and `348-357` (`days_from_civil`)

**Code:**
```rust
if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
    return Err(Error::SqlExec(format!(
        "invalid date in TIMESTAMP '{input}'"
    )));
}
...
let days = days_from_civil(year, month, day);
```

`days_from_civil` (Howard Hinnant's algorithm, lines 348-357) is a pure day-count
formula: it does not reject out-of-range days, it just arithmetically rolls them into
the following month(s).

**Scenario:** `CAST('2026-02-30 00:00:00' AS TIMESTAMP)` or an `INSERT` with a
`VARCHAR` literal coerced to `TIMESTAMP`. `month=2`, `day=30` both pass the
`1..=12` / `1..=31` range check (February's actual max is 28 in 2026, a non-leap
year), so `days_from_civil(2026, 2, 30)` is called and returns the day count for
**2026-03-02** (Feb has 28 days, so day 30 overflows by 2 into March). The literal
silently becomes a *different, valid-looking* timestamp two days later than the one
the user typed — no error, no warning. Same issue for e.g. `2026-04-31` (April has
30 days, not 31) silently becoming `2026-05-01`, or `2025-02-29` (not a leap year)
silently becoming `2025-03-01`.

This is a pure data-corruption bug: any upstream validation that merely checks "is
this a plausible-looking date string" will pass bad input straight into storage with
a wrong value substituted silently.

**Why existing tests miss it:** `tests/sql_tests.rs` has no test that exercises a
day-of-month overflow (e.g. Feb 30, Apr 31, non-leap Feb 29) or verifies that such
inputs are rejected — only well-formed, calendar-valid timestamp literals appear in
the test file (`grep -n "TIMESTAMP" tests/sql_tests.rs` shows only valid dates like
`2026-05-01 12:30:00`). A round-trip test with a valid date can't catch a silent
reinterpretation of an invalid one.

---

## [high] Prepared-statement cache invalidation (`schema_stamps`) does not cover materialized views at all

**Location:** `src/sql/mod.rs:101-120` (`execute_prepared`), `src/sql/planner.rs:830-835`
(`plan_single_relation`, `BoundSource::View` arm)

**Code (mod.rs):**
```rust
for &(tid, expected_ver) in &stmt.schema_stamps {
    let schema = self.db.table_schema(tid).map_err(|_| { ... })?;
    if schema.version != expected_ver {
        return Err(Error::SqlExec(format!(
            "prepared statement invalidated: schema of table '{}' changed (v{} -> v{})",
            schema.name, expected_ver, schema.version
        )));
    }
}
```

**Code (planner.rs, `plan_single_relation`):**
```rust
match &rel.source {
    BoundSource::View(view_name) => QueryNode::ViewScan {
        view_name: view_name.clone(),
        width: rel.width,
        filter: combine_conjuncts(local_filters.to_vec()),
    },
    BoundSource::Table(table_id) => {
        if let Some(ver) = rel.schema_version {
            push_stamp(stamps, *table_id, ver);   // <-- only Table sources get a stamp
        }
        ...
```

Confirmed by `grep -n push_stamp src/sql/planner.rs`: the function is only ever
called for `BoundSource::Table`. The `BoundSource::View` arm never calls
`push_stamp`, and `RegisteredView`/`DistinctView`/`GroupByView`/`JoinView`
(`src/dbsp/view.rs`) carry no version/generation field at all — there is no
versioning concept for views anywhere in the codebase (`grep -n version
src/dbsp/view.rs` returns nothing).

**Scenario:** This directly violates the documented contract in `docs/SQL.md` §4:
> "If a referenced table is altered (`ALTER TABLE`) or dropped (`DROP TABLE`) after
> `prepare()`, `execute_prepared` returns `Error::SqlExec` instead of reading stale
> column indices."

Concretely:
```sql
CREATE MATERIALIZED VIEW v AS SELECT dept, COUNT(*) AS cnt FROM t GROUP BY dept;
-- prepare() binds output_exprs/projections against v's 2-column (VarChar, Int64) shape
PREPARE p AS SELECT * FROM v WHERE dept = $1;   -- stmt.schema_stamps is EMPTY (no Table source)

DROP MATERIALIZED VIEW v;
CREATE MATERIALIZED VIEW v AS SELECT dept, SUM(amount) AS total, MAX(amount) AS peak FROM t2 GROUP BY dept;
-- same name, 3 columns now, different aggregate types

EXECUTE p('eng');
```
`execute_prepared` iterates `stmt.schema_stamps`, which is empty for this plan, so
the loop is a no-op and invalidation silently succeeds. Execution proceeds to
`QueryNode::ViewScan` (`src/sql/executor.rs:826-845`), which does
`db.get_view(view_name)` — a fresh, dynamic, **by-name** lookup that returns the
*new* view with its *new* column layout, while the bound `filter`/output
expressions baked into the plan still reference column positions/types from the
*old* 2-column view. Depending on the type of the recreated column at that index,
this either silently returns wrong data (if types happen to coerce) or panics
during evaluation (type-confusion) rather than returning the clean
`Error::SqlExec` the documentation promises for this exact "schema changed between
prepare and execute" scenario.

Unlike base tables — which legitimately are versioned and correctly protected
(`rel.schema_version` is compared against the live `TableSchema::version`) — views
have no analogous generation counter, so there is no mechanism by which this path
even *could* be protected today, despite the identical hazard (stale column
indices) that `schema_stamps` was built specifically to prevent for tables.

**Why existing tests miss it:** `tests/sql_tests.rs` exercises `PreparedStatement`
invalidation only for base tables, and exercises materialized views only without
`prepare()`/`execute_prepared()` in between a drop/recreate cycle — the two features
are never combined in the suite, and there is no `TableId`-equivalent allocated to
views that a test could even assert on.

---

## [medium] Float→integer `CAST`/coercion silently saturates instead of erroring, inconsistent with integer→integer coercion in the same function

**Location:** `src/sql/types.rs:198-202`

**Code:**
```rust
(Value::Float32(x), DataType::Int32) => Ok(Value::Int32(x as i32)),
(Value::Float32(x), DataType::Int64) => Ok(Value::Int64(x as i64)),
(Value::Float64(x), DataType::Int32) => Ok(Value::Int32(x as i32)),
(Value::Float64(x), DataType::Int64) => Ok(Value::Int64(x as i64)),
```
compared to the integer→integer arms a few lines above:
```rust
(Value::Int64(x), DataType::Int32) => i32::try_from(x)
    .map(Value::Int32)
    .map_err(|_| Error::SqlExec(format!("integer {x} out of range for INT32"))),
```

**Scenario:** `SELECT CAST(1.0e20 AS INT32)`. Rust's `as` float→int cast saturates
(since Rust 1.45) rather than panicking or erroring, so this silently returns
`2147483647` (`i32::MAX`) with no error — a value the user never specified and
that bears no numeric relationship to `1e20`. Compare with the semantically
equivalent integer path: `CAST(5000000000 AS INT32)` (an `Int64` literal that
overflows `i32`) correctly returns `Error::SqlExec("integer 5000000000 out of
range for INT32")` via `i32::try_from`. The same logical operation — "this value
doesn't fit in INT32" — is silently accepted via one coercion path and correctly
rejected via the other, inside the very same `match` in `coerce_value`. This
directly contradicts `docs/SQL.md` §3.1's claim that `Int32` has "Checked overflow
in arithmetic" and `docs/IMPLEMENTATION_PLAN.md`'s general correctness framing —
overflow checking exists for int-sourced casts but is silently bypassed for
float-sourced casts into the exact same target type.

Note also the matrix is asymmetric in coverage: there is a guarded
`(Value::Float64(x), DataType::UInt64) if x >= 0.0 => ...` arm but no
`(Value::Float32(x), DataType::UInt64)` arm at all (falls through to the generic
"cannot convert" error) — further evidence this conversion matrix was extended
ad hoc rather than systematically.

**Why existing tests miss it:** no test in `tests/sql_tests.rs` casts an
out-of-range float literal to an integer type; existing `CAST` tests all use
in-range values, so the saturating-vs-checked asymmetry never gets exercised.

---

## [medium] Statement splitter (both `fdb-sql.rs` REPL buffering and `binder::parse_sql_statements`) has no awareness of `/* ... */` block comments, and any quote character inside one desyncs the quote-tracking state machine

**Location:** `src/bin/fdb-sql.rs:283-317` (`statement_buffer_complete`),
`src/sql/binder.rs:251-291` (`parse_sql_statements`)

**Code (identical shape in both functions, shown from `binder.rs`):**
```rust
while let Some(c) = chars.next() {
    if !in_single && !in_double && c == '-' && chars.peek() == Some(&'-') {
        chars.next();
        for nc in chars.by_ref() {
            if nc == '\n' { cur.push('\n'); break; }
        }
        continue;
    }
    if c == '\'' && !in_double {
        ...
        in_single = !in_single;
        ...
    }
    if c == '"' && !in_single {
        in_double = !in_double;
        ...
    }
    if c == ';' && !in_single && !in_double {
        ... // split here
    }
}
```
There is no `/*`/`*/` case anywhere in either function — only `--` line comments
are special-cased. `sqlparser`'s `PostgreSqlDialect` (the actual parser used
downstream) *does* support standard SQL block comments.

**Scenario:** Any statement containing a C-style block comment with a single or
double quote character inside it breaks statement splitting, because the
apostrophe/quote is interpreted literally by this hand-rolled scanner (it has no
notion of "currently inside a `/* */` comment" to suppress quote-toggling):
```sql
SELECT 1 /* don't split this */; SELECT 2;
```
Walking through `parse_sql_statements`: the `'` in `don't` is not preceded by
`-- ` or absorbed by any comment handling (there is none for `/* */`), so
`in_single` flips to `true` right there. Every character afterwards — including
the `*/`, the first `;`, the space, `SELECT 2`, and its own `;` — is now consumed
as "inside a string literal" (quote-toggle search continues) until *another*
single quote is found somewhere later in the buffer (or never, in which case the
whole rest of the session's input is silently swallowed as one unterminated
string and the REPL hangs waiting for a closing `'` that will never come, or the
one statement produced on EOF is malformed and fails to parse). Either way the
actual statement boundaries sqlparser would compute (which correctly treats
`/* ... */` as an opaque comment token) diverge from what this hand-rolled
splitter computes — the exact two statements the user intended are not what gets
submitted to `session.execute()`.

This affects both call sites identically and independently (`fdb-sql.rs`'s REPL
buffering decides *when* to flush to `run_sql_chunk`, which then calls the
same-shape logic in `binder::parse_sql_statements` to split for real), so a
block-commented statement with an embedded quote char breaks interactive REPL
usage, `-c` one-shot usage, and `execute_batch()` library usage identically.

**Why existing tests miss it:** `grep -n '/\*'` over `tests/sql_tests.rs` returns
no matches — the test suite never exercises `/* */` block comments at all, let
alone one containing a quote character, so this gap is entirely unexercised.

---

## Checked and ruled out (no bug found)

- **`.quit` / `.exit` transaction cleanup** (`src/bin/fdb-sql.rs:209`): the dot-command
  handler just `return`s `true` to break the REPL loop without explicitly calling
  rollback, but `OwnedTransaction` implements `Drop` (`src/db.rs:1339-1345`) which
  calls `abort_internal` whenever `!self.inner.finished`. Since `SqlSession.active_txn`
  is dropped when `main()`'s `session` goes out of scope, any open transaction is
  correctly aborted implicitly. This matches the documented behavior in `docs/SQL.md`
  §5 ("dropping `SqlSession` while in a transaction immediately undoes all
  uncommitted row versions"). No bug here.

- **`promote_numeric_type` (`UInt64`/`Int64` → `Int64`) precision loss**
  (`src/sql/types.rs:138`): promoting a `UInt64` value above `i64::MAX` (e.g. a
  `_row_id` in the upper half of the `u64` space) alongside an `Int64` does route
  through `coerce_value`'s `(Value::UInt64(x), DataType::Int64) => i64::try_from(x)...`,
  which correctly returns a `SqlExec` range error rather than silently wrapping or
  flipping sign. This is a real usability limitation for `RowId`s above
  `2^63 - 1` (comparisons/joins against such rows as `Int64` would hard-error
  instead of working), but it is not a *silent-wrong-result* bug — flagged here for
  awareness but not listed above as it does not corrupt data. Left to the
  planner/join/expr reviewers to assess whether any call site swallows this error
  or otherwise mishandles it.
