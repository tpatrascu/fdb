# Review: src/sql/planner.rs and src/sql/join.rs

Scope: OLTP fast-path selection, RowId range pushdown, join-predicate
classification (planner.rs), and HashJoin/NestedLoopJoin execution
(join.rs). Methodology: manual trace against docs/SQL.md section 4,
cross-checked against tests/sql_tests.rs for coverage gaps.

Most of the pushdown/fast-path logic was carefully written and holds up:
`extract_row_id_point_lookup` only fires on a literal top-level `_row_id =
<const-expr>` AND-conjunct (verified it does *not* misfire on `_row_id = x
OR ...` since `split_conjuncts` only splits on top-level `AND`, never
`OR`); `RowIdBounds` inclusive/exclusive flip on operand-swap is correct;
the LEFT-JOIN-nullable-side pushdown guard (`is_nullable_side` in
`plan_from`, planner.rs:678-693) correctly blocks pushing a predicate on
the right-hand table of a LEFT JOIN into the pre-join scan (it checks
`from.joins[..rel_idx]` which always includes the join that introduces
`rel_idx`, so it never under-flags); `execute_hash_join`'s "matched but
rejected by residual_on still counts as unmatched" logic (join.rs:71-93)
correctly left-pads when the ON clause has a non-equi residual component.

One genuine, demonstrable correctness gap was found in HashJoin numeric
key promotion.

## [medium] HashJoin key-type promotion silently skipped when one join-key expression's static type is unknown, causing numerically-equal keys to compare unequal

**Location:** src/sql/join.rs:24-33, depends on src/sql/expr.rs:108-166 (`BoundExpr::inferred_type`)

**Code:**
```rust
// src/sql/join.rs:24-33
let key_targets: Vec<Option<DataType>> = left_keys
    .iter()
    .zip(right_keys.iter())
    .map(|(lk, rk)| match (lk.inferred_type(), rk.inferred_type()) {
        (Some(a), Some(b)) if a != b => promote_numeric_type(a, b),
        (Some(a), Some(_)) => Some(a),
        _ => None,
    })
    .collect();
```
```rust
// src/sql/join.rs:135-140
fn normalize_join_key(v: Value, target_ty: Option<DataType>) -> Result<Value> {
    match target_ty {
        Some(t) if value_data_type(&v) != Some(t) => coerce_value(v, t),
        _ => Ok(v),   // <-- target_ty == None: value passed through UNCHANGED
    }
}
```
```rust
// src/sql/expr.rs:108-111
pub fn inferred_type(&self) -> Option<DataType> {
    match self {
        BoundExpr::ColumnRef { data_type, .. } => Some(*data_type),
        BoundExpr::Param { .. } => None,
        ...
```

`key_targets` is computed once from the *static* type of each key
expression and is reused for both the build (right) and probe (left)
passes. When either side's `inferred_type()` returns `None`, the
`_ => None` catch-all fires, `normalize_join_key` becomes a no-op, and the
raw `Value` (whatever enum variant the expression evaluates to) is pushed
into / looked up in the `HashMap<Vec<OrdValue>, _>` with **no normalization
at all**. `OrdValue`/`Value` equality and hashing is by-variant (`Int64(5)
!= UInt64(5)` as Rust enum values), so if the two sides evaluate to
numerically-equal values of different `Value` variants, the hash lookup
silently misses even though the join predicate is mathematically true.

`inferred_type()` returns `None` for `BoundExpr::Param` and propagates
`None` through `Case`/`Coalesce`/`NullIf`/`Abs` when their sub-expressions
are themselves type-unknown (e.g. all-`Param` branches) — see
expr.rs:140-164. Critically, `collect_col_refs` on a `Case` expression
*does* walk the `WHEN` condition (expr.rs:200-210), so an expression like
`CASE WHEN t2.active THEN $1 ELSE $2 END` is accepted by the planner's
equi-join-key classifier in `plan_from` (planner.rs:739-774) as a
legitimate single-sided ("right") join key — the classifier only checks
that column refs are confined to one side, it never requires the key
expression to have a known static type.

**Scenario:**
```sql
CREATE TABLE u (id UINT64_LIKE_ROWID ...);   -- t1._row_id is UInt64
CREATE TABLE t2 (active BOOL NOT NULL);

-- prepared statement, $1/$2 bound as Int64 values at execute time
PREPARE: SELECT * FROM u INNER JOIN t2
         ON u._row_id = CASE WHEN t2.active THEN $1 ELSE $2 END
EXECUTE with $1 = 7, $2 = 7
```
Trace:
1. Planner (`plan_from`) finds the `ON` conjunct is `Eq(left=u._row_id,
   right=Case{...})`. `rrefs` (col refs of the `Case`) = `{t2.active}`,
   confined to the right relation ⇒ `r_in_right = true`. It becomes a
   HashJoin key pair: `left_keys = [u._row_id]`,
   `right_keys = [Case{...}]`.
2. `execute_hash_join` computes `key_targets[0]`:
   `lk.inferred_type() = Some(UInt64)` (ColumnRef), `rk.inferred_type() =
   None` (Case with two Param branches, both `None`, no `else`) ⇒ match
   falls to `_ => None`.
3. Build phase (right = t2): evaluates the `Case` to `Value::Int64(7)`
   (from `$1`/`$2`, both bound as `Int64`), pushes
   `OrdValue(Value::Int64(7))` into the hash table — unnormalized.
4. Probe phase (left = u): evaluates `u._row_id` to `Value::UInt64(7)`,
   looks up `OrdValue(Value::UInt64(7))` — a *different* hash-map key than
   `OrdValue(Value::Int64(7))`.
5. No match is found even though `7 = 7`. For an `INNER JOIN` the row is
   silently dropped from the result; for a `LEFT JOIN` the row is wrongly
   emitted with the right side NULL-padded instead of actually joined.

This is a real, if narrow, trigger: any equi-join key built from `Param`,
or from `CASE`/`COALESCE`/`NULLIF`/`ABS` wrapping only params/literals on
every branch while still referencing a column elsewhere in the
expression, bypasses promotion entirely. It is independent of
`PreparedStatement` caching — it reproduces on a single one-shot
`session.execute()` with a literal parameter equivalent too (same logic
path, since `inferred_type()` for `Param` is unconditionally `None`
regardless of the execution mode).

**Why existing tests miss it:** `tests/sql_tests.rs:574-663`
(`sql_joins_inner_left_cross_and_multiway`) only exercises *plain
column-to-column* promotion (`o.user_id = u._row_id`, INT64 vs UINT64),
where both sides are bare `ColumnRef`s and `inferred_type()` is always
`Some`. No test constructs a join key expression that contains a
`Param`, `CASE`, or `COALESCE`, so the `_ => None` branch of `key_targets`
is never exercised.

## Not flagged as a bug (checked but found safe)

- `promote_numeric_type(UInt64, Int64) => Int64` combined with
  `coerce_value`'s `i64::try_from(x)` (types.rs:187) means a join on a
  `_row_id` value `> i64::MAX` against an `Int64` column returns a hard
  `Error` rather than silently wrong rows. Not reachable in any realistic
  test (requires ~9.2 quintillion rows) and fails loudly rather than
  corrupting results, so this is a latent design wart, not a serious bug.
- Multiple `_row_id` range conjuncts on the same side (e.g. `_row_id < 5
  AND _row_id < 10`) can make `RowIdBounds` keep the *looser* bound
  depending on conjunct order (`extract_row_id_bound`, planner.rs:970-1007,
  simply overwrites on each call). This only affects a scan-pruning
  optimization hint — the same conjuncts are independently kept in the
  scan's `filters` list and re-evaluated as residual predicates
  (planner.rs:388-394, 883-888), so final row-set correctness is
  unaffected; only how much of the B+tree gets scanned changes.
