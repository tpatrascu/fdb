# Filters run in the wrong order

**Status:** Both fixed on 2026-12-23. F-01 is fixed for all queries (`58c3c8e`). F-02 is fixed
for sessions with a user (`4df86bd`). Queries without a user keep the old behavior of F-02 on
purpose, as documented in `docs/SQL.md`. Found on 2026-12-22, line numbers refer to `b01b069`.

## Summary

The optimizer can run a condition that may fail, such as `10 / x > 1`, on rows that an
earlier condition or a view should already have removed. This has two effects:

| | Effect | When it matters |
| --- | --- | --- |
| **Wrong errors** | A correct query, materialized view or `INSERT` fails with an error such as "division by zero" | Today |
| **Leak** | The error reveals values in rows that a view hides | As soon as [users and permissions](../../specs/users_permissions.md) exist |

Nothing leaks today, because everybody who can query a view can also read its tables.
With permissions, an app may be allowed to read only the view. No wrong rows are ever
returned, only errors.

There are two separate causes:

| ID | Severity | Cause | Location |
| --- | --- | --- | --- |
| F-01 | Medium today, high with permissions | With more than 16 conditions, comparisons are moved ahead of other conditions | `compact_scan_filters`, `src/sql/opt/rewrite.rs:185` |
| F-02 | Low today, high with permissions | Conditions are moved below joins and groupings, even if they can fail | `pushdown_predicates`, `src/sql/opt/rewrite.rs:663` |

## What the leak looks like

```sql
CREATE TABLE members (space BIGINT, person VARCHAR, PRIMARY KEY (space, person));
CREATE TABLE tasks (space BIGINT, id BIGINT, title VARCHAR NOT NULL,
                    price BIGINT NOT NULL, PRIMARY KEY (space, id));
INSERT INTO members VALUES (1, 'ana'), (2, 'bob');
INSERT INTO tasks VALUES (1, 1, 'Paint', 50), (1, 2, 'Sweep', 10), (2, 3, 'Gift', 777);

-- Only the tasks in Ana's spaces. "Gift" is not among them.
CREATE VIEW anas AS SELECT space, id, title, price FROM tasks t
    WHERE EXISTS (SELECT 1 FROM members m WHERE m.space = t.space AND m.person = 'ana');

SELECT id FROM anas WHERE 1 / (price - 777) >= -1000;  -- Error: division by zero
SELECT id FROM anas WHERE 1 / (price - 778) >= -1000;  -- 1, 2
```

The view never returns "Gift". But the first query fails, and only because a hidden row
has the price 777. So somebody who may read only the view learns that such a row
exists. The same works for ranges and for text, so a value can be narrowed down in a few
queries.

The plan shows why. The condition runs while `tasks` is read, before the lookup in
`members` removes the row:

```text
PaxMorselSource [table=tasks, filters=[((1 / (price - 777)) >= -1000)]]
-> IndexNestedLoopJoin [Semi, table=members, probes=[space, 'ana']]
```

## F-01. More than 16 conditions change the order

`compact_scan_filters` keeps up to 16 conditions as they are and combines the rest into
one, which runs last. It prefers comparisons (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`,
`IN`, `IS NULL`), because they can use an index. But it does not check whether a
comparison can fail. `10 / x > 1` counts as a comparison, while `NOT empty`, `x <> 0`
and `LIKE` do not. So the condition that should protect the division runs after it.

This contradicts [`docs/SQL.md`](../../docs/SQL.md), which promises that conditions are
evaluated from left to right and gives `x != 0 AND 10 / x > 1` as the example.

```sql
CREATE TABLE n (id BIGINT PRIMARY KEY, x BIGINT NOT NULL, y BIGINT NOT NULL,
                empty BOOLEAN NOT NULL);
INSERT INTO n VALUES (1, 0, 1, TRUE), (2, 5, 1, FALSE);
SELECT id FROM n WHERE NOT empty AND 10 / x > 1
    AND y < 1001 AND y < 1002 /* ... up to */ AND y < 1015;
```

| Case | 14 more conditions | 15 more conditions |
| --- | --- | --- |
| The query above | 2 | division by zero |
| `CREATE MATERIALIZED VIEW ... WHERE x <> 0 AND 10 / x > 1 ...` | Works | division by zero |
| Query with these conditions on a view with `WHERE NOT archived` | Works | division by zero, also for hidden rows |

- **Writes are affected too.** If such a materialized view was created while no row had
  `x = 0`, a later `INSERT` of a row with `x = 0` into the *table* fails.
- **Views with a plain filter leak as well.** That matters most for permissions, whose
  row conditions are such filters.
- A normal query with `x <> 0` still worked with 15 more conditions. The scan probably
  runs simple comparisons with a constant first, which would hide the problem there.

**Fixed** by removing `compact_scan_filters`. Conditions on a table now keep their written
order, however many there are. The function was only there because the scan used to build
a deeply nested predicate from a long list. The scan has since learned to build a balanced
one itself.

This differs from the original proposal below, which would have kept two problems:

- A comparison with a parameter counts as one that can fail. With more than 16 conditions
  it could have lost its index.
- Inside the combined condition, a row whose protecting condition is `NULL` was still
  passed to the next one. With up to 16 conditions it is not.

It also fixes a slow plan: an index lookup such as `id = 7` after 16 other comparisons was
not found, and the whole table was read.

**Original proposal, not used.** Keep a comparison among the first conditions only if it
cannot fail, or if no other condition was set aside before it. `is_infallible_pred`
already answers the first question:

```rust
if kept.len() < MAX_FLAT_SCAN_FILTERS
    && is_access_path_candidate(&p)
    && (bulk.is_empty() || is_infallible_pred(&p, cols))
```

Both callers can supply `cols`. This does not affect queries with up to 16 conditions.

## F-02. Conditions move below joins and groupings

`pushdown_predicates` moves a condition as close to the table as possible, which is
normally what makes queries fast. It does so for all conditions, even if they can fail.
Only `ASOF` joins check that.

Tested with the two queries from above on different views:

| View on `tasks` | Leaks? |
| --- | --- |
| `EXISTS`, `IN (SELECT ...)`, `NOT EXISTS` | **Yes** |
| `JOIN`, `LEFT JOIN ... WHERE m.person IS NOT NULL` | **Yes** |
| `GROUP BY price HAVING MAX(space) = 1` | **Yes** |
| A view on one of these views | **Yes** |
| Plain filter such as `space = 1` or `NOT archived` | Only through F-01 |
| `GROUP BY` or `UNION ALL` over a plain filter | No |
| `(SELECT COUNT(*) ...) > 0` | No |
| Reading a stored materialized view | No, hidden rows are not in it |

From reading the code, `DISTINCT` and window functions move conditions in the same way.
Whether a hidden row can be reached through them was not tested.

Without a view, `WHERE EXISTS (...) AND 10 / x > 1` fails in the same way, also when
creating a materialized view.

**Fix.** Do not simply stop moving every condition that can fail. Integer arithmetic can
overflow, so this would include conditions such as `price * 2 > 100`, and many ordinary
queries would become slower.

Instead, treat a relation as a boundary only where rights apply, as UP-10 of the
[permissions specification](../../specs/users_permissions.md) describes. Conditions from
outside move in only if they cannot fail. Queries without a user keep their speed.

For ordinary queries, state in `docs/SQL.md` that the order is not guaranteed across
joins and subqueries, and that `CASE` should protect such expressions.

## Order of work

1. **F-01 now.** It is a small change and breaks correct queries today. *Done.*
2. **F-02 with milestone M1** of the permissions, before anything relies on a view or a
   row condition to hide data. *Done. U1 of the
   [plan](../../plans/user_permissions_plan.md) added boundaries, U3 turned them on for users.*

## Tests to add

- **F-01:** the three cases in its table with 0, 14, 15 and 40 more conditions, with the
  protecting condition as `NOT`, `<>` and `LIKE`. Also the `INSERT` described above.
  *Done* in `tests/sql_optimizer_tests.rs`:
  `scan_filters_keep_their_order_for_any_number_of_conditions` and
  `index_lookup_is_found_among_many_conditions`.
- **F-02:** every kind of view in its table, once with a value that exists only in a
  hidden row and once with one that does not exist. Both must give the same result.
  *Done* in `tests/sql_optimizer_tests.rs`, in the tests that start with `view_boundary_`.
- **Both:** the comparison of two databases from §12 of the permissions specification,
  including queries with more than 16 conditions. *Done* in
  `tests/permission_comparison_tests.rs`.

## How this was checked

With the release `fdb-sql` built on 2026-12-22 at 15:56, on throwaway databases that have
been deleted. `rewrite.rs` has not changed since `9af53f1`, so both causes are still in
`b01b069`.

The fixes were checked again on `4df86bd`, with the tests above and with the shell as a
restricted user: 11 kinds of views, including `DISTINCT` and window functions, and 3 row
conditions, each with 0, 15 and 40 more conditions. The prices 777 and 778 gave the same result
in all 294 cases.
