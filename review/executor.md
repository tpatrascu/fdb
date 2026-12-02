# Review: src/sql/executor.rs

Scope: synchronous physical-plan execution (transaction control, DML, HashAggregate,
Sort, LimitOffset). Checked against docs/SQL.md §3.4, §3.5, §5.

## [high] Mid-statement failures inside an explicit `BEGIN` block leave partial writes applied, with no way for the caller to know the transaction is poisoned

**Location:** src/sql/executor.rs:22-58, 259-282, 363-415, 458-498, 539-573; and src/sql/mod.rs:101-119

**Code:**
```rust
// executor.rs:259-282 — the ONLY place that aborts on error is the autocommit branch
PhysicalPlan::ValuesInsert { .. }
| PhysicalPlan::InsertSelect { .. }
| PhysicalPlan::PointUpdate { .. }
| PhysicalPlan::ScanUpdate { .. }
| PhysicalPlan::PointDelete { .. }
| PhysicalPlan::ScanDelete { .. } => {
    if let Some(txn) = active_txn.as_mut() {
        execute_write_plan(db, txn, plan, params)   // <-- no error handling at all
    } else {
        let mut txn = db.begin_owned_txn();
        let res = execute_write_plan(db, &mut txn, plan, params);
        match res {
            Ok(result) => { txn.commit()?; Ok(result) }
            Err(err) => { let _ = txn.abort(); Err(err) }   // <-- only reachable in autocommit
        }
    }
}
```
```rust
// executor.rs:370-393 — ValuesInsert applies each VALUES row to the txn as it goes
for expr_row in rows {
    let mut evaled = Vec::with_capacity(expr_row.len());
    for e in expr_row {
        evaled.push(eval_expr(e, &[], params)?);
    }
    let values = build_insert_row(schema, col_mapping, &evaled)?;  // can fail (NOT NULL, overflow, etc.)
    let row_id = txn.insert(*table_id, values.clone())?;           // already applied to `txn` for prior rows
    inserted += 1;
    ...
}
```
```rust
// mod.rs:101-119 — execute_prepared never catches/aborts on error either
pub fn execute_prepared(&mut self, stmt: &PreparedStatement, params: &[Value]) -> Result<SqlResult> {
    for &(tid, expected_ver) in &stmt.schema_stamps { ... }
    execute_plan(&self.db, &mut self.active_txn, &stmt.plan, params)
}
```

**Scenario:**
```sql
CREATE TABLE t (x INT NOT NULL);
BEGIN;
INSERT INTO t VALUES (1), (2), (NULL);   -- row 3 violates NOT NULL -> build_insert_row errors
```
Trace: the loop in `PhysicalPlan::ValuesInsert` calls `txn.insert(table_id, [1])` and
`txn.insert(table_id, [2])` successfully — both already mutate the shared, still-open
`active_txn` — before `build_insert_row` fails validating row 3 and returns `Err`. Because
`active_txn.as_mut()` branch (executor.rs:267) has no `match`/abort logic, the `Err` simply
propagates up through `execute_write_plan` → `execute_plan` → `SqlSession::execute_prepared`
to the caller, while `self.active_txn` in `SqlSession` is left `Some(txn)` **with rows `x=1`
and `x=2` already inserted**. Nothing marks the transaction "aborted" the way PostgreSQL does.
The user — unaware a statement failed-but-partially-applied — can simply keep issuing
statements and eventually:
```sql
COMMIT;
```
which durably persists the two rows that belong to a statement that was supposed to have
failed atomically. The docs explicitly promise statement-level atomicity for writes
("applies all mutations, and commits (or aborts automatically on any error, guaranteeing
statement-level atomicity)" — docs/SQL.md §5) but the code only implements the abort-on-error
half of that for the autocommit path; the explicit-transaction path has zero recovery, and the
session is not placed into any "poisoned, must ROLLBACK" state either. Even an attentive
caller who checks the `Err` and then explicitly issues `ROLLBACK` is fine, but any caller that
retries the same failed statement (e.g. with corrected row 3) or simply continues will silently
accumulate the invalid partial state into the final commit.

The identical pattern exists in `ScanUpdate` (executor.rs:458-497) and `ScanDelete`
(executor.rs:539-573): both loop calling `txn.update(...)` / `txn.delete(...)` row-by-row over
a pre-materialized row set, and any per-row failure (e.g. `eval_assignments` hitting a type
coercion or NOT NULL violation on row *k* of *n*, or a checked-arithmetic overflow in a `SET x
= x + 1` expression for one outlier row) leaves rows `1..k-1` already mutated in the open
`active_txn` with the same lack of cleanup. `InsertSelect` (executor.rs:394-415) has the same
issue for its insert loop.

**Why existing tests miss it:** `tests/sql_tests.rs::sql_mvcc_transactions_isolation_conflicts_and_halloween`
(lines ~479-560) is the only test exercising explicit `BEGIN`/error interplay, and it only
tests a *single-statement, single-row* failure (`UPDATE ... WHERE k = 'a'` returning
`Err(WriteConflict)` on `s2` — the failing statement here never partially mutates anything
because the conflict is detected before any row is touched). No test issues a *multi-row*
`INSERT`/`UPDATE`/`DELETE` inside an explicit `BEGIN` block where a row in the middle of the
batch fails validation/coercion after earlier rows in the same statement already succeeded,
so the partial-apply-without-abort path is never hit.

---

## [medium] `AVG` is computed via a separate, lower-precision `f64` accumulator instead of reusing the exact integer `SUM`, producing results inconsistent with `SUM(x)/COUNT(x)` for large integers

**Location:** src/sql/executor.rs:1015, 1064-1072, 1128-1134

**Code:**
```rust
AggKind::Avg => Self::Avg { sum: 0.0, count: 0 },
...
Self::Avg { sum, count } => {
    if !matches!(val, Value::Null) {
        let Value::Float64(x) = coerce_value(val, DataType::Float64)? else { unreachable!() };
        *sum += x;
        *count += 1;
    }
}
...
Self::Avg { sum, count } => {
    if count == 0 { Value::Null } else { Value::Float64(sum / (count as f64)) }
}
```
Compare with `SumI64`, which is accumulated exactly with `checked_add` on the native `i64`
(executor.rs:1033-1043) — `AVG` does not reuse that exact path; it independently re-coerces
every value to `f64` and accumulates in floating point.

**Scenario:**
```sql
CREATE TABLE t (x BIGINT NOT NULL);
INSERT INTO t VALUES (9223372036854775807), (1);  -- i64::MAX and 1
SELECT SUM(x), AVG(x), SUM(x)::DOUBLE / COUNT(x) FROM t;
```
Exact arithmetic: `SUM(x) = 9223372036854775808`, `AVG(x)` should round-trip to the same value
produced by `SUM(x)/COUNT(x)`. But `AVG`'s internal accumulator converts each operand to `f64`
*before* summing (`9223372036854775807` rounds to the nearest representable `f64`, losing its
low bits — `f64` has only a 52-bit mantissa, i.e. ~15-17 significant decimal digits, while this
value has 19 digits), so the computed `AVG` differs from `SUM(x)/COUNT(x)` by a measurable
amount, and differs from the value a client computes from the exact `SUM` this engine itself
reports. This is self-inconsistent: the same engine, on the same input, produces an exact
`SUM` and an inexact `AVG` that don't agree when divided.

**Why existing tests miss it:** grep shows no `AVG` test in `tests/sql_tests.rs` uses operands
anywhere near `i64::MAX`/`u64::MAX` magnitude (existing aggregate tests use small values like
salaries in the hundreds), so the precision loss never crosses a visible threshold in any
assertion.

---

## Areas checked with no serious finding

- **Halloween-problem protection** (`ScanUpdate`/`ScanDelete`, executor.rs:458-573): both fully
  materialize the matched `(row_id, ...)` set via `eval_query_node` *before* any
  `txn.update`/`txn.delete` call runs, so a row can't be re-scanned and re-mutated within the
  same statement. This is sound as implemented.
- **Empty-table aggregate special case** (executor.rs:1150-1186): the ungrouped
  `rows.is_empty() && group_by.is_empty()` branch produces exactly one synthetic row (matching
  `COUNT(*) = 0`, `SUM`/`MIN`/`MAX` → `NULL` via `saw_any`/`Option` tracking), and the grouped
  branch naturally produces zero rows when `rows` is empty, matching docs. `HAVING` is applied
  uniformly to both paths.
- **LIMIT/OFFSET** (executor.rs:953-975, 713-726): `LIMIT 0`, `OFFSET >= len`, and negative
  literals (rejected with `SqlExec` rather than silently misbehaving) are all handled correctly;
  `LimitOffset` is applied as a distinct node over whatever its child already produced, so when
  the child is a `Sort` node the ordering is respected before truncation.
- **Autocommit read path** (executor.rs:248-257): always calls `txn.finish_readonly()` via the
  `let _ = ...` *after* capturing the read result regardless of `Ok`/`Err`, so the read-only
  snapshot pin is never leaked, and no WAL path is invoked for reads.
- **`NULLS FIRST`/`LAST` comparator** (executor.rs:1211-1273): correctly keyed off
  `ob.nulls_first` per order-by key, independent of the `asc` flag, with proper multi-key
  tie-breaking and safe (non-panicking) handling of a `sql_compare` error mid-sort (the whole
  sort result is discarded via `Err` propagation, so a non-total-order comparator never leaks a
  wrong-but-plausible row order). Whether the *binder* sets `nulls_first` to the
  doc-documented default (`ASC → NULLS LAST`, `DESC → NULLS FIRST`) is outside this file's scope.
