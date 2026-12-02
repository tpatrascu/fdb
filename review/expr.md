# Review: src/sql/expr.rs

## [high] Predicate pushdown silently truncates fractional/out-of-range literals, producing wrong query results for `=`, `!=`, `<`, `>=` comparisons against integer/UInt64 columns

**Location:** `src/sql/expr.rs:1050-1103` (`try_to_column_predicate`), combined with `src/sql/types.rs:198-203` (`coerce_value` float→int paths).

**Code (expr.rs:1070-1076):**
```rust
if matches!(raw_val, Value::Null) {
    return None;
}
let target_ty = *batch_col_types.get(col_idx)?;
let coerced = coerce_value(raw_val, target_ty).ok()?;
```

**Code (types.rs:198-203):**
```rust
(Value::Float32(x), DataType::Int32) => Ok(Value::Int32(x as i32)),
(Value::Float32(x), DataType::Int64) => Ok(Value::Int64(x as i64)),
(Value::Float64(x), DataType::Float32) => Ok(Value::Float32(x as f32)),
(Value::Float64(x), DataType::Int32) => Ok(Value::Int32(x as i32)),
(Value::Float64(x), DataType::Int64) => Ok(Value::Int64(x as i64)),
(Value::Float64(x), DataType::UInt64) if x >= 0.0 => Ok(Value::UInt64(x as u64)),
```

**Scenario:**

Consider `CREATE TABLE t (n INT64 NOT NULL)` with one row `n = 3`, then:

```sql
SELECT * FROM t WHERE n = 3.5;
```

Per SQL semantics (and per this engine's own non-pushdown path, `sql_compare`, which promotes both sides to a *common* numeric type via `promote_numeric_type` before comparing — see `expr.rs:677-681`), `3 = 3.5` must be `false`: no integer column value ever equals a literal with a nonzero fractional part. The query should return **zero rows**.

What actually happens for a filtered table scan (`PaxScan` in `executor.rs`): the planner calls `try_to_column_predicate(filter, batch_col_types, params)` (see `executor.rs:763`). Inside it:
- `left` is `ColumnRef { index: 0 }` (type `Int64`), `right` is `Literal(Float64(3.5))`.
- `raw_val = Value::Float64(3.5)`.
- `target_ty = batch_col_types[0] = DataType::Int64` (**the column's type**, not the common comparison type).
- `coerce_value(Float64(3.5), Int64)` hits `types.rs:201`: `Ok(Value::Int64(x as i64))` = `Int64(3)` — a silent, non-erroring truncation.
- The function returns `Some(ColumnPredicate::Eq { col: 0, value: Int64(3) })`.

Crucially, in `executor.rs` this pushed predicate is used as the **exclusive** filter for the scan — there is no secondary/residual re-check of the original expression for any filter that successfully converts:

```rust
for f in filters {
    if let Some(cp) = try_to_column_predicate(f, batch_col_types, params) {
        pushed = Some(...);   // f is NOT added to `residuals`
    } else {
        residuals.push(f);
    }
}
...
let rb = match &pushed {
    Some(pred) => pax_batch.filter_with_predicate(pred)?,   // sole filter, no re-verification
    None => pax_batch.filter_visible()?,
};
```//executor.rs:759-782 (abridged)

So the row with `n = 3` matches `ColumnPredicate::Eq{col:0, value:Int64(3)}` and is returned for `WHERE n = 3.5` — the opposite of the correct (empty) result. The same mechanism also reaches `CREATE MATERIALIZED VIEW` filter compilation via `try_to_view_predicate` (`expr.rs:1110-1113`, used by `views.rs:227`), so a live materialized view's `WHERE` clause can be miscompiled the same way, silently returning wrong incremental results forever.

The direction of the error depends on operator and sign (truncation is round-toward-zero, not floor):
- `n = 3.5` → wrongly matches `n = 3` (should match nothing).
- `n != 3.5` → wrongly *excludes* `n = 3` (should match everything, since `3 != 3.5` is true).
- `n < 3.5` → compiles to `n < 3`, wrongly excluding `n = 3` (correct semantics: `n < 3.5` ⟺ `n <= 3`).
- `n >= 3.5` → compiles to `n >= 3`, wrongly including `n = 3` (correct semantics: `n >= 3.5` ⟺ `n >= 4`).
- (`n > 3.5` and `n <= 3.5` happen to coincide with floor behavior for positive literals, but flip again for negative fractional literals since `as i64` truncates toward zero, not down.)

The same lossy-but-non-erroring coercion exists for `Float64 -> UInt64` (`types.rs:203`), so the same bug applies to filters/joins against `_row_id`/`_weight`-typed or other `UInt64` columns compared with a float literal or parameter.

Note the asymmetry with the *other* kind of lossy coercion in the same function: integer narrowing (e.g. `Int64 -> Int32`, `Int64 -> UInt64` for negative values) goes through `try_from`, which **errors** on loss, and that error is swallowed by `.ok()?` → `None`, correctly falling back to the safe `residuals` path. Only the float→integer conversions are lossy *without* erroring, which is why this specific class slips through silently instead of being caught by the existing fallback mechanism.

**Why existing tests miss it:** `grep -n "WHERE.*\.[0-9]" tests/sql_tests.rs` (and manual inspection of every `WHERE`/filter clause in the file) turns up no test that compares an integer or `UInt64` column to a fractional float literal or parameter. All `WHERE` predicates in `tests/sql_tests.rs` compare like-typed literals/columns (int to int, string to string) or integer-valued literals (e.g. `WHERE salary >= 100`), so the lossy branch of `coerce_value` is never exercised through the pushdown path during the test run.

**Severity:** High. This is a silent wrong-results bug (no panic, no error) reachable via a very ordinary SQL pattern (any `WHERE`/`JOIN ON`/materialized-view predicate mixing an integer-family column with a float literal or a `$n` parameter bound to a float), and it also corrupts the live DBSP materialized view filter compiled once at `CREATE MATERIALIZED VIEW` time, so the wrong behavior persists for the view's entire lifetime.

---

## [medium] `SUBSTRING(str, start, length)` gives wrong results for non-positive `start` combined with an explicit `length`

**Location:** `src/sql/expr.rs:884-908`

**Code:**
```rust
let start_idx = (start.max(1) - 1) as usize;
let chars: Vec<char> = s.chars().collect();
if start_idx >= chars.len() {
    return Ok(Value::VarChar(String::new()));
}
let slice = if args.len() == 3 {
    let len = match eval_expr(&args[2], row, params)? {
        Value::Null => return Ok(Value::Null),
        v => match coerce_value(v, DataType::Int64)? {
            Value::Int64(n) => n.max(0) as usize,
            _ => unreachable!(),
        },
    };
    &chars[start_idx..(start_idx + len).min(chars.len())]
} else {
    &chars[start_idx..]
};
```

**Scenario:**

Standard SQL `SUBSTRING(s FROM start FOR length)` semantics (and PostgreSQL's, which this engine is explicitly modeled after via `PostgreSqlDialect` — see `docs/SQL.md` §1) define the result as the characters at 1-based positions `start, start+1, ..., start+length-1`, intersected with the string's valid range `[1, char_count]`. When `start < 1`, positions `< 1` are simply out of range and contribute nothing — which *shrinks* the effective window from the end, since the window's upper bound `start+length-1` is computed from the original (possibly negative) `start`, not from a clamped one.

Example: `SELECT SUBSTRING('hello', -1, 3)`.
- Correct (PostgreSQL) result: positions `-1, 0, 1` intersected with `[1,5]` → only position `1` → `'h'`.
- This code: `start_idx = (-1_i64.max(1) - 1) as usize = 0` (start is clamped to 1 **before** subtracting, discarding the fact that it was negative). `len = 3` is used unmodified. `slice = &chars[0..(0+3).min(5)] = &chars[0..3]` → `"hel"`.

So the function returns `"hel"` (3 characters) where the correct answer is `"h"` (1 character) — the clamp-first-then-apply-full-length logic silently grants extra characters equal to `1 - start` whenever `start <= 0` and a length is given explicitly.

A second, independent divergence: `len = n.max(0) as usize` clamps an explicit *negative* length to `0` (returning `""`) instead of raising an error. PostgreSQL raises `ERROR: negative substring length is not allowed` for e.g. `SUBSTRING('hello', 2, -1)`; this code instead returns an empty string with no error, which is a silent behavior change (from "operation is rejected" to "operation silently succeeds with a different, unflagged result") rather than a wrong-but-plausible value — lower severity than the start-clamping issue above but still a deviation that could mask an application bug (e.g., a miscomputed negative length parameter) instead of surfacing it.

**Why existing tests miss it:** `tests/sql_tests.rs:270` is the only `SUBSTRING` test in the suite: `SUBSTRING('database', 5, 4)` → `'base'`, asserted at line ~288. `start = 5` is positive and well within bounds, so the clamping branch (`start.max(1)`) is a no-op and the bug is never exercised. There is no test anywhere in the file with `start <= 0` and an explicit length argument, nor with a negative length argument.

**Severity:** Medium. Produces silently wrong (too-long) substrings for a plausible, if less common, input pattern (e.g., programmatically generated `start` offsets that can go non-positive, such as `SUBSTRING(col, pos - n, len)` where `pos - n` underflows below 1); no crash, no error — just wrong data in results.

---

### Areas checked and found correct
For completeness: 3-valued `AND`/`OR`/`NOT` truth tables (`eval_expr`'s `BinaryOp::And`/`Or` branches, `expr.rs:456-480`), `BETWEEN`/`IN`/`CASE` NULL propagation (`expr.rs:531-622`), `LIKE`/`ILIKE` wildcard+escape matching (`like_match`, `expr.rs:932-979`, traced by hand against several escape/star-backtracking cases), and the arithmetic overflow/divide-by-zero checks in `eval_arith` (`expr.rs:691-803`) were all traced through concrete examples and match the documented SQL 3-valued-logic / PostgreSQL-style semantics. No issues found there.
