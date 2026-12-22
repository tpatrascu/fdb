# Implementation plan for updatable views and INSTEAD OF triggers

- **Specification** — [Updatable views and INSTEAD OF triggers](../specs/update_views.md), UV-1 through UV-26
- **Progress** — [Implementation results and remaining checks](update_views_results.md)
- **Starting point** — The [ordinary view implementation](non_materialized_views_plan.md) in the working tree based on `aa87325`

## 1. Scope and delivery order

Enable writes only on ordinary, non-materialized views. A simple view can
map a write to one permanent table. An `INSTEAD OF` trigger on the named
view can handle a particular event, including on a join or aggregate.
Durable and in-memory DBSP views remain read-only and cannot own triggers.
Their normal maintenance follows committed base changes.

| Phase | Spec milestone | Deliverable | Requirements | Depends on |
| --- | --- | --- | --- | --- |
| W0 | 1 | Preserve ordinary reads and target restrictions | UV-1–6, UV-25 | [NMV-1–18](../specs/non_materialized_views.md) |
| W1 | 2 | Classify mappings and bind write targets | UV-4–10, UV-18–19 | W0 |
| W2 | 2 | Execute automatic writes and return view rows | UV-9–11, UV-18–21, UV-24–25 | W1 |
| W3 | 2 | Persist and enforce check options | UV-2–3, UV-12–13, UV-22–23, UV-26 | W1, W2 |
| W4 | 3 | Parse trigger blocks and bind transition rows and actions | UV-1–6, UV-14–15, UV-18, UV-26 | W1, W3 |
| W5 | 3 | Publish and recover triggers and their dependencies | UV-1–5, UV-13, UV-22–26 | W3, W4 |
| W6 | 3 | Dispatch triggers, execute actions and validate prepared writes | UV-8–9, UV-13–21, UV-24–25 | W2, W5 |
| W7 | 4 | Verify both routes under failures, concurrency and recovery | UV-1–26, §8.1 | W2–W6 |

Deliver W1–W3 together and W4–W6 together. Keep the existing rejection paths
until each route can execute safely. Include tests and update the
[SQL reference](../docs/SQL.md) with each milestone. Change the
[V1 format reference](../docs/STORAGE_FORMAT.md) alongside each codec change.
Update V1 in place under the repository policy. Older databases may need recreation.

## 2. W0 — Establish the baseline

- Run the focused checks in [the results](update_views_results.md). Keep
  coverage of saved schemas, temporary shadowing, snapshots, DML sources,
  streaming, dependency protection and restart after schema changes.
- In [SQL tests](../tests/sql_tests.rs), isolate the assertions in
  `ordinary_views_protect_dependencies_and_keep_saved_names_private` that
  currently reject three writes and a check clause on a simple projection.
  Switch those expectations with W2 and W3. Keep the rejection cases on an
  ineligible join and add separate tests for both kinds of DBSP view.
- Preserve kind-specific drops, `SHOW TABLES`, `DESCRIBE` and the restrictions
  on stored query dependencies. A read of a view never dispatches an event.

## 3. W1 — Bind the target and classify its mapping

Work in [ordinary view binding](../src/sql/binder/ordinary.rs),
[scope resolution](../src/sql/binder/scope.rs), [DML](../src/sql/binder/dml.rs)
and [bound statement types](../src/sql/binder/hir.rs).

1. Resolve the caller's target with existing temporary-table precedence.
   Replace `reject_view_target` only for UV-9 forms. Keep the table-only target rules for
   `MERGE`, joined updates and deletes, maintenance and table DDL. Reject explicit
   defaults, `DEFAULT VALUES` and `ON CONFLICT` on either view route.
2. Preserve each named source and bare column reference during binding,
   before expansion into `BoundSource::Derived` or optimization loses that
   information. Classify each level using the UV-7 allowlist. Reject a
   user-written derived source, join, CTE, subquery, aggregation, window,
   set operation, distinctness, ordering or limit even if optimized away.
3. Build a chain with view IDs, saved column prefixes, projections, filters,
   base table ID and optional writable base ordinal per output. Propagate
   aliases. Mark every duplicate bare mapping read-only at that level.
   Computations and casts stay read-only and do not compete with bare
   references. Require at least one writable output at each level.
4. Bind the event, alias, predicates, assignments, caller parameters and
   `RETURNING` against the published view schema. The implicit insert list
   includes all columns. Validate names, arity, duplicates and writable
   ordinals before running the source, even for zero candidates. Keep the
   target binding for candidate selection. Count target and source together
   against 32 simultaneous levels and 256 expanded occurrences.

**Exit check.** Table-driven binder tests distinguish a named view from an
equivalent subquery, preserve lost writability through aliases and reject
invalid targets with empty inputs. Ordinary reads of all these shapes still work.

## 4. W2 — Execute automatic DML

Extend the [planner](../src/sql/planner.rs) and
[write executor](../src/sql/executor.rs) with a view target, a candidate
plan and a route. Reuse table mutation primitives and `finish_dml_result`.

1. Collect all insert inputs or qualifying old rows before any mutation.
   For updates and deletes retain private base `RowId` values and apply every
   defining filter and caller predicate, including on indexed paths. Require
   SQL true. Never locate a row by matching projected values.
2. Compute simultaneous assignments from the old image. Coerce values,
   fill omitted insert columns from current table rules and preserve
   unassigned update fields, including hidden or appended columns. Do not
   derive defaults from predicates. Pass complete new rows to W3 before
   mutation. Use ordinary constraints, index maintenance and conflict checks.
3. Count successful actions including unchanged updates. Project actual
   inserted or updated rows back through the chain without retesting filters.
   Use the old image on delete. Buffer `RETURNING` in view order, with a
   typed empty result for zero matches. Otherwise return the outer count.
4. Use one transaction and one explicit-transaction
   [`write_statement`](../src/db/txn.rs) boundary for all candidates, actions
   and result evaluation. Autocommit commits once or aborts on error. Reuse
   this boundary in W6. Preserve table, view, index and caller scope checks
   on prepared writes. Show the route and base target in both explain forms.

**Exit check.** Run spec §1.1 and compare base state, counts and results
with direct DML. Cover omitted required fields, appended defaults, duplicate
values without a key, assignment swaps, a row leaving the view, self-insert
and an indexed update that moves a key. Each original row is visited once.

## 5. W3 — Add WITH CHECK OPTION

- In [preprocessing](../src/sql/binder/preprocess.rs) and
  [DDL binding](../src/sql/binder/ddl.rs), extract one trailing top-level
  clause from ordinary view DDL. Keep CTEs, literals and comments intact.
  Reject repeated clauses, materialized targets and ineligible chains.
- Extend [`OrdinaryViewEntry`](../src/page/meta.rs) with a separate check
  mode. Encode none, local and cascaded, normalizing the bare form to
  cascaded. Validate on create and restore. Preserve existing identity,
  mode and triggers on a validated `IF NOT EXISTS` no-op.
- Walk from target to table, enabling cascading at the first cascaded level.
  Select all levels from there down and every independently local level.
  Evaluate selected filters from the table outward in their own source
  scopes after defaults and coercion. Fail on false or null with
  `Error::SqlExec` naming the first failing view and event. Skip deletes.
  Show required checks in the write plan.

**Exit check.** Run spec §4 with local, bare and cascaded modes. Test an
unchecked wrapper, several failing predicates, hidden columns, nulls and
deletes. Repeat after checkpoint and WAL replay. Test both directions of
the trigger restriction in W5.

## 6. W4 — Parse and bind trigger programs

1. Share token-aware boundaries between `parse_sql_statements` and
   `statement_buffer_complete`. Treat the entire trigger as one statement
   for execute, prepare, batches and [fdb-sql](../src/bin/fdb-sql.rs).
   Handle quoted semicolons, comments, identifiers and `CASE ... END`.
   An incomplete block must never expose an action as a separate statement.
2. Parse the exact create, drop and show forms in §2. Require one event,
   `FOR EACH ROW` and a nonempty ordered body. Bind optional boolean `WHEN`
   and every action at creation, including unreachable actions. Apply normal
   parser and expression limits. Use `SqlParse` for syntax and `SqlPlan`
   for invalid scopes, mappings and unsupported actions.
3. Add immutable, typed image slots in [expression binding](../src/sql/binder/expr.rs)
   separate from caller parameters. Require qualified transition fields.
   Limit `WHEN` and action values to available images and scalar expressions.
   Action updates and deletes also see their own target row. Reject alias
   collisions, caller captures, whole images and unavailable fields.
4. Allow only permanent-table `INSERT ... VALUES`, single-table updates
   and deletes. Enforce all UV-14 exclusions, including subqueries, volatile
   functions, parameters, view writes, nested blocks and inner `RETURNING`.
   Save the original condition and action text and resolved action bindings.

**Exit check.** Exercise valid and malformed blocks through all four entry
points. Include a following statement, a missing terminator, an invalid
action under `WHEN (FALSE)`, multi-row values and all image scope errors.

## 7. W5 — Publish and recover trigger metadata

- Store triggers inside the V1 owner entry. Save normalized nonempty name,
  event, condition, ordered action SQL and each action's table ID, schema
  version, visible width and target ordinals. Keep plans and images transient.
- Extend [ordinary DDL](../src/db/ordinary_views.rs) and
  [table dependencies](../src/db/catalog.rs). Reject explicit-transaction
  DDL, wrong kinds, duplicate owner-local names or events and temporary
  action targets. Reject insert or update triggers on or below a checked
  view and checked views above either trigger. Allow delete triggers.
- Recheck owner identity, dependencies, uniqueness and checked chains under
  the existing checkpoint read gate, commit/DDL write gate and catalog
  persistence lock, in that order. Preflight the full catalog page via
  [the catalog writer](../src/db/view_drop.rs). Publish through the existing
  WAL path. A rejected change or `PageFull` leaves the old route intact.
- Protect action-only tables against drop and rename until the last reference
  disappears. Drop owned triggers atomically with the owner. A blocked owner
  drop retains them. Implement UV-2 command tags and missing-object rules,
  and UV-25 sorted `SHOW TRIGGERS [ON view]` output.
- On open, restore ordinary definitions in dependency order, then validate
  every trigger and checked chain without executing them. Rebind positional
  inserts against saved ordinals and use current defaults for appended
  columns. Reject invalid records with a catalog or schema error and prevent opening
  the database.

**Exit check.** Exercise shared audit tables, shadowing, same names on
different owners, no-op and blocked drops, both checked-chain conflicts,
overflow and malformed records. Repeat positional inserts after `ADD COLUMN`,
clean reopen, checkpoint and WAL replay.

## 8. W6 — Route and run triggered writes

1. For each event use the named owner's matching trigger first. Otherwise
   require W1's mapping and reject a matching trigger lower in the chain,
   naming that view. No implicit delegation. Plan each action once per
   prepared statement. Show the trigger name and action plans in `EXPLAIN`
   and `EXPLAIN LOGICAL` without firing. Keep `EXPLAIN ANALYZE` query-only.
2. Extend [session validation](../src/sql/mod.rs) and `PreparedStamps` with
   a generation per view ID and event, advanced with successful publication.
   Stamp absence at each automatic level or the selected owner trigger and
   action table versions and indexes. Validate and pin the route before
   scanning. Stale writes fail with `prepared statement invalidated:` in
   `Error::SqlExec`. Other events, reads and streams remain valid.
3. Freeze every candidate occurrence, preserving duplicates. Permit assignments
   to any output. Insert supplies only `NEW`, with typed nulls for omissions.
   Update copies `OLD` to `NEW` and applies simultaneous assignments, retaining
   unassigned computed fields. Delete supplies only `OLD`.
4. Evaluate `WHEN` once per occurrence in serial scan order. False or null
   skips the row with no fallback. Otherwise run the bound actions in order
   on the same transaction, seeing earlier writes. Never reparse SQL or
   reenter the session. Count each completed invocation once regardless of
   inner counts. Return the proposed `NEW` or deleted `OLD` with conservative
   nullability. Never reread the view to reconstruct results.

**Exit check.** Run §§1.2 and 5.2. Cover duplicate occurrences affecting
one table row, zero and many action effects, no matches, skipped conditions,
a trigger overriding a simple mapping and restoration after drop. Run the
UV-8 dispatch matrix with prepared reads, updates and deletes, including
same-name recreation and installation followed by removal between executions.

## 9. W7 — Integration and release checks

| Suite | Required evidence |
| --- | --- |
| [SQL transactions](../tests/sql_transaction_tests.rs) | Fail before mutation, on later actions and rows, and in outer results. Autocommit rolls back. Recoverable pre-write failures leave explicit transactions usable. After mutation require rollback with `TxnNeedsAbort`. No partial output. |
| [Concurrency](../tests/concurrency_tests.rs) | Preserve `WriteConflict`. Race trigger DDL against execution. Each statement uses one pinned route or fails validation before side effects. |
| [SQL](../tests/sql_tests.rs) | Charge candidates, images, action work and buffered results to one budget. Spill where supported or fail cleanly. Verify cancellation, reservation and file cleanup, and combined expansion limits at and above both boundaries. |
| [CDC](../tests/cdc_tests.rs) and [in-memory views](../tests/in_memory_view_tests.rs) | Compare consolidated base deltas and sync/async DBSP results with equivalent direct DML. Verify rollback, unchanged subscriptions and no synthetic events. Reject direct writes and triggers on all DBSP targets. |
| [Recovery](../tests/view_recovery_tests.rs) | Crash after a committed multi-action trigger. Verify exactly one set of effects after replay, no refiring, and no effects from aborted work. Repeat checked and positional cases from §8.1. |

Update [SQL internals](../docs/SQL_INTERNALS.md) and record results against
one source revision. Run with test databases on a local disk outside NFS and
tmpfs. Use bounded parallelism appropriate to the host.

```sh
cargo fmt --all -- --check
cargo test --locked --test sql_tests --test sql_transaction_tests --test view_recovery_tests
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
cargo clippy --locked --all-targets
```
