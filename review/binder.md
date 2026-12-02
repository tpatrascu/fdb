# Review: src/sql/binder.rs

Scope reviewed: sqlparser front-end, semicolon splitter, multi-table `Scope`
resolution, aggregate/HAVING/ORDER BY/RETURNING binding, system-column
handling, case-folding, type inference. Cross-checked against
`docs/SQL.md` §3.2–3.5 and `tests/sql_tests.rs`.

---

## [medium] `LEFT JOIN` does not widen nullability of the outer side's columns

**Location:** `src/sql/binder.rs:439-483` (`bind_relation`), `887-916` (join binding
builds `BoundJoin{kind, ...}` but `kind` is never consulted again), and every
site that copies `ScopeColumn.nullable` straight into `ColumnMeta`
(e.g. `992-1008`, `1033-1049`, wildcard expansion).

**Code:**
```rust
// bind_relation — nullable comes verbatim from the physical table schema,
// with no notion of "this relation sits on the nullable side of an outer join".
for c in &schema.columns {
    columns.push(ScopeColumn {
        name: c.name.clone(),
        data_type: c.data_type,
        nullable: c.nullable,   // <-- never widened
        is_system: false,
    });
}
```
```rust
// bind_query — JoinKind::Left is computed here...
ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) => {
    (JoinKind::Left, extract_join_on(c)?)
}
```
`JoinKind` is stored on `BoundJoin` but grep shows no later code path in
`binder.rs` reads `join.kind` to adjust the nullability of `join.right`'s
`ScopeColumn`s. The wildcard-expansion code (`for rel in from.relations() { ...
ColumnMeta::new(&c.name, c.data_type, c.nullable) ...}`, lines 990-1008) just
copies whatever `nullable` the base/joined relation reported.

**Scenario:**
```sql
CREATE TABLE users (name VARCHAR NOT NULL);
CREATE TABLE orders (user_id UINT64 NOT NULL, qty INT NOT NULL);

SELECT u.name, o.qty FROM users u LEFT JOIN orders o ON u._row_id = o.user_id;
```
`orders.qty` is declared `NOT NULL` in its own table. For users with no
matching order, the LEFT JOIN must NULL-pad `o.qty` in the result — the value
really is NULL at runtime (and `tests/sql_tests.rs:629-647` confirms the
engine does NULL-pad correctly for the aggregate case: carol's `order_cnt` is
`0`, proving no matching row exists for her, i.e. `o.qty` for her row is
NULL). But the **bound output metadata** for `o.qty` in a plain
(non-aggregated) `SELECT u.name, o.qty ...` still reports
`ColumnMeta{ nullable: false }`, because `ScopeColumn.nullable` for `orders`
was taken from the table's own schema (`qty INT NOT NULL`) and never widened
to account for sitting on the right side of a `LEFT JOIN`.

This is purely a binder defect — I verified the storage layer's actual NOT
NULL enforcement (`Value::validate_for_column` in `src/types.rs:337-347`) is
value-based against the **target** column of a write, not metadata-based, so
this specific bug does not corrupt stored data via `INSERT ... SELECT`.
Where it bites is anywhere that trusts the SQL layer's reported
`nullable` for a `LEFT JOIN` query's output schema — e.g. `EXPLAIN`'s column
type report, any future `CREATE TABLE ... AS SELECT`, or client code built
against `SqlResult`'s column metadata that uses `nullable=false` to skip a
NULL check and then panics/misbehaves on the actual NULL it receives.
`src/sql/views.rs:391` currently restricts `CREATE MATERIALIZED VIEW` joins to
`JoinKind::Inner` only, which is the one place this *would* have caused an
Arrow non-nullable array to receive a NULL and panic — that guard is what
currently saves this from being a crash bug; if that restriction is ever
loosened to allow `LEFT JOIN` views, this directly becomes one.

**Why existing tests miss it:** `tests/sql_tests.rs:629-647` is the only
`LEFT JOIN` test and it only checks returned *values* after a `GROUP
BY`/`COUNT`, never inspects `DESCRIBE`/column `nullable` metadata for a plain
LEFT JOIN projection. There is no test asserting `ColumnMeta.nullable` for any
join at all.

---

## [low] `ORDER BY` on a grouped aggregate not present in the `SELECT` list is wrongly rejected

**Location:** `src/sql/binder.rs:1138-1155`

**Code:**
```rust
if is_grouped {
    let post_expr =
        bind_post_agg_expr(&oe.expr, &scope, &group_by, &mut aggregates)?;
    // Match against post_agg_select if possible
    if let Some(pos) = post_agg_select.iter().position(|e| e == &post_expr) {
        BoundExpr::ColumnRef { index: pos, ... }
    } else {
        return Err(Error::SqlPlan(format!(
            "ORDER BY expression '{}' must appear in SELECT list for grouped/DISTINCT queries",
            oe.expr
        )));
    }
}
```
`bind_post_agg_expr` is perfectly capable of binding a brand-new aggregate
that was never referenced in `SELECT` (it mutates the shared `aggregates: &mut
Vec<BoundAggregate>` and appends — exactly what the `HAVING` binding path
above it, at `binder.rs:1089-1093`, relies on and gets right). But for
`ORDER BY` the code then insists the freshly-bound expression already be
present in `post_agg_select` — which only contains projected `SELECT` items —
so any `ORDER BY` on an aggregate that isn't also projected is rejected
outright.

**Scenario:**
```sql
SELECT dept FROM emp GROUP BY dept ORDER BY SUM(salary) DESC;
```
This is standard, valid PostgreSQL (ordering by an aggregate not in the
select list is explicitly allowed for simple grouped queries — only
`DISTINCT` queries must restrict `ORDER BY` to the `SELECT` list). `docs/SQL.md`
§3.5 advertises `ORDER BY` with "supporting output aliases and 1-based
ordinals" against a Postgres-flavored dialect but doesn't carve out this
restriction. Here, binding fails with `SqlPlan("ORDER BY expression 'SUM(salary)'
must appear in SELECT list for grouped/DISTINCT queries")` even though the
query is unambiguous and well-formed. Note the mutation of `aggregates` still
happens before the error is raised, but since the whole bind aborts via `?`,
it's harmless — the bug is the rejection itself, not a corrupted state.

**Why existing tests miss it:** `tests/sql_tests.rs` never exercises `ORDER BY`
on an aggregate absent from the `SELECT` list of a `GROUP BY` query; the
closest grouped-query/`ORDER BY` tests only order by columns or aggregates
that are already projected.

---

## Investigated and ruled out (for the record)

- **`parse_sql_statements` single-quote vs double-quote escaping
  (`binder.rs:260-297`):** single-quote doubling (`''`) gets an explicit
  look-ahead branch while double-quote doubling (`""`) is handled by naive
  toggling alone. This looks asymmetric at a glance, but toggling a boolean
  flag twice over two *immediately adjacent* `"` characters is behaviorally
  identical to not toggling at all (parity argument) — there is no character
  position between the two quotes where a stray `;` could be misread. Traced
  through `"ab""cd";` by hand: the splitter correctly treats `"ab""cd"` as one
  token and splits only at the trailing `;`. Not a real bug.
- **Block comments (`/* ... */`) are not recognized by the splitter** (only
  `--` line comments are, `binder.rs:263-272`): a literal `;` inside a block
  comment would cause the script to be split mid-comment. Confirmed gap, but
  the resulting fragments are not valid SQL on their own, so `sqlparser` would
  raise a parse error on the truncated statement rather than silently
  executing something wrong. Downgraded from a finding to a note since it
  fails loudly, not silently.
- **`Scope::resolve_qualified` allows referencing a table by its original
  name even after it has been given an explicit alias** (`binder.rs:564-586`,
  e.g. `FROM accounts AS a ... WHERE accounts.owner = ...`): more permissive
  than standard SQL/PostgreSQL (which would reject this), but every path I
  could construct that uses the un-aliased name either resolves to the
  correct single relation or is caught by the existing "ambiguous table
  qualifier" check when a real collision exists. No wrong-result case found.
- **GROUP BY validation of non-aggregated, non-grouped columns** (direct and
  nested inside scalar functions) is correctly enforced via the structural
  fallback in `bind_post_agg_expr` (`binder.rs:1304-1406`) — traced several
  cases (`SELECT dept, name FROM emp GROUP BY dept`, `SELECT dept,
  UPPER(name) ... GROUP BY dept`) and both are correctly rejected.
