# Implementation plan for non-materialized views

- **Specification** — [Non-materialized views](../specs/non_materialized_views.md), NMV-1 through NMV-18
- **Progress** — [Implementation results and remaining checks](non_materialized_views_results.md)
- **Baseline** — `aa87325` before the ordinary-view changes in the working tree

## 1. Scope and sequence

Implement ordinary views as durable named queries. A read expands the definition
in the caller's transaction. The database stores the query, its output schema
and its dependencies. The normal SQL engine computes the rows.

This plan covers the read-only milestone. Automatic writes, check options and
`INSTEAD OF` triggers belong to the [write proposal](../specs/update_views.md).
The plan describes the work from the baseline so that the implementation and
the remaining tests can be reviewed together.

| Phase | Deliverable | Requirements | Depends on |
| --- | --- | --- | --- |
| N1 | V1 catalog records and identity allocation | NMV-15, NMV-17 | Existing catalog writer |
| N2 | Definition binding and validation | NMV-2, NMV-3, NMV-6–9 | N1 |
| N3 | Atomic DDL, dependency protection and reopen | NMV-3, NMV-4, NMV-14–18 | N1, N2 |
| N4 | Query expansion, snapshot visibility and read-only enforcement | NMV-1, NMV-7, NMV-9–12, NMV-18 | N2, N3 |
| N5 | Prepared statements, streaming and inspection | NMV-5, NMV-10, NMV-13 | N4 |
| N6 | Acceptance tests and documentation | NMV-1–18 | N1–N5 |

N2 and N4 share the binder. Implement the single-table path first, then use the
same expansion routine for nested references during creation, querying and
recovery. Complete the recovery path before making DDL available to callers.

## 2. N1 — V1 catalog records

Work in [page metadata](../src/page/meta.rs), [database state](../src/db/mod.rs)
and the [catalog writer](../src/db/view_drop.rs).

1. Add `OrdinaryViewEntry` and an ordered `ordinary_views` collection to the
   persistent and live catalogs. Reuse the durable `ViewId` allocator and its
   WAL-logged high-water mark. Keep DBSP checkpoint records unchanged.
2. Encode the ordinary view count after the TTL entries. Encode each ID,
   normalized name, original query text, ordered output names, types and
   nullability, direct view IDs and direct table bindings. Reuse the encoding
   for dependency lists shared with materialized views.
3. Bound counts before allocation. Reject duplicate names or IDs, invalid
   nullability tags, in-memory IDs, IDs outside the high-water mark, unsorted
   dependencies and references to missing or later ordinary views. Requiring
   dependencies to predate their owners makes the ID order a recovery order.
4. Preserve ordinary entries in **every** catalog image, including images
   written for unrelated DDL, materialized view expiry, CDC settings and
   checkpoints. Allow a proposed replacement list for ordinary view DDL.
5. Update [the V1 format reference](../docs/STORAGE_FORMAT.md) in place.
   Previous catalog layouts require database recreation. No migration, new WAL
   record kind or change to the CDC frame format is planned.

**Exit check.** Round-trip an empty catalog and a mixed catalog. Remove the
highest-ID view, reopen and create another view. Its ID must be fresh. Include
malformed counts, duplicate names and cyclic dependencies in decoder tests.

## 3. N2 — Bind a definition without executing it

Work in [preprocessing](../src/sql/binder/preprocess.rs), [statement binding](../src/sql/binder/mod.rs),
[ordinary view binding](../src/sql/binder/ordinary.rs) and [HIR](../src/sql/binder/hir.rs).

1. Separate `CREATE VIEW` and `DROP VIEW` from their materialized counterparts.
   Extract the query using token spans in the original UTF-8 input. Keep
   quoted names, comments and embedded semicolons intact. Only the materialized
   form accepts refresh, storage or TTL options.
2. Bind one query with the normal parser and expression budgets. Record direct
   table and ordinary view references in `QueryBindings` before optimization,
   including unused CTEs. Reject temporary and materialized dependencies,
   parameters, `SELECT INTO` and unsupported DDL options.
3. Apply the optional alias list by position. Require an exact width match,
   at least one typed column and unique, nonempty, non-reserved names. Reject
   empty view names before generating a catalog image.
4. Inspect the unoptimized logical graph for volatility and uses of
   `_row_id`. Scans declare a row ID even for `SELECT *`. Reject an actual
   use in an expression, predicate, key or output while allowing ordinary stars.
5. Save the direct table IDs, schema versions and visible column counts.
   Preserve output aliases, types, nullability and order independently of the
   stored query text. Validate the stored form again before publication.

**Exit check.** A constant query, a join, an aggregate and a nested CTE bind
without a data scan. A bad definition leaves no entry. Exercise both SQL and
Rust materialized-view creation paths to ensure neither can store a dependency
on an ordinary view.

## 4. N3 — Publish DDL and recover definitions

Work in [ordinary view DDL](../src/db/ordinary_views.rs), [table DDL](../src/db/catalog.rs),
[materialized view creation](../src/db/views.rs) and [database open](../src/db/mod.rs).

1. Enforce one permanent relation namespace across table creation, CTAS,
   renames and all view creation paths. Reject permanent view DDL inside
   explicit transactions. Keep the existing identity on a valid
   `CREATE VIEW IF NOT EXISTS` no-op. A conditional drop still checks kind.
2. Acquire `checkpoint_gate` for reading, `commit_ddl_gate` for writing,
   then `catalog_persist_lock`. Under those gates recheck the name, source
   identities and schema versions. A concurrent drop and recreation must
   never redirect a previously bound definition.
3. Preflight the complete proposed catalog page. Log the page image, publish
   the corresponding list, install the page and flush through its LSN. A
   preflight failure leaves the prior entries usable. After WAL admission an
   I/O error has the existing uncertain DDL outcome. Recovery decides which
   image survived.
4. Block dropping a referenced view and dropping or renaming a referenced
   table. Identify the dependent view. Release a dependency when its owner
   drops. Permit append-only column additions and independent index changes.
5. After catalog recovery, rebind stored definitions in dependency order.
   Resolve original permanent identities, compare dependency lists and verify
   the saved output schema. Reject malformed or non-query text during open.
   Recovery must never execute a stored statement.
6. Keep ordinary definitions out of the DBSP registry, CDC capture policy,
   checkpoint directories, TTL sweeper and commit maintenance.

**Exit check.** Verify creation and removal after a clean reopen, a checkpoint
and recovery from a copy taken before checkpoint. Force a full catalog, then
reopen and use an earlier view. Repeat with an unrelated catalog mutation
between creation and restart.

## 5. N4 — Expand reads and enforce the target boundary

Work in [relation lookup](../src/sql/binder/catalog.rs), [query scope](../src/sql/binder/scope.rs),
[query binding](../src/sql/binder/query.rs), [DML](../src/sql/binder/dml.rs),
[MERGE](../src/sql/binder/merge.rs) and [IR lowering](../src/sql/ir/lower.rs).

1. Apply caller CTE, alias and temporary-table precedence at the reference.
   Expand the stored query in an isolated permanent scope. Use fresh CTE and
   column identities for each occurrence, including both sides of a self-join.
2. Resolve a table against its saved column prefix while keeping its current
   version for execution checks. Adding a column must neither widen a star
   nor make an existing unqualified reference ambiguous. A nested view sees
   the parent's published names.
3. Produce a `BoundSource::Derived` relation and use the standard optimizer.
   Preserve duplicate rows and operator boundaries. Allow base index selection
   and safe predicate pushdown. Retain the caller's transaction, snapshot,
   memory limits, spill management and cancellation token.
4. Bound expansion along a path to 32 view levels and across the statement
   to 256 occurrences. Share the total count across sibling references.
   Fail during binding, before a write source can produce mutations.
5. Accept ordinary views as query and DML sources. Reject every target form
   in NMV-1, even when the predicate would match no rows. A shadowing
   temporary table remains an ordinary table target.

**Exit check.** Compare each view with its equivalent derived query as a bag
of rows. Verify read-your-writes, rollback, concurrent commits, `LIMIT` followed
by an outer filter, repeated aliases, caller CTE collisions and both expansion
limits. Confirm that read-only failures preserve all base rows.

## 6. N5 — Prepared plans, streaming and inspection

Work in [the planner](../src/sql/planner.rs), [session validation](../src/sql/mod.rs),
[the executor](../src/sql/executor.rs), [fdb-sql](../src/bin/fdb-sql.rs) and
[pax-inspect](../src/bin/pax-inspect.rs).

1. Carry direct ordinary view identities into prepared statements before
   optimization can remove references. A parent's dependency checks protect
   its nested sources. Also retain expanded table versions and chosen indexes.
   Track directly named tables separately for temporary shadowing.
2. Validate before execution and before each additional pipeline batch.
   A changed identity or stale stamp reports `prepared statement invalidated:`.
   Changes to rows alone preserve the plan. Repreparing after `ADD COLUMN`
   keeps the published view schema.
3. Return `VIEW` in `SHOW TABLES` and saved metadata with null defaults in
   `DESCRIBE`. Show the expanded query through `EXPLAIN`. Reject unsupported
   DBSP plans. Update CLI help, quote names in `.schema` output queries and
   distinguish ordinary views in catalog inspection.

**Exit check.** Prepare a read and a dependent definition, introduce temporary
shadows, then drop and recreate a view under the same name. Check invalidation
for direct references and uninterrupted reads through a parent whose stored
sources were shadowed. Exercise DDL from another session while streaming.

## 7. N6 — Acceptance and handoff

| Test location | Coverage to maintain |
| --- | --- |
| [Catalog unit tests](../src/page/meta.rs) | Record encoding, bounds, dependency order, name and ID validation |
| [SQL integration tests](../tests/sql_tests.rs) | SQL surface, read-only targets, scope, snapshot visibility, expansion limits, prepared plans and streams |
| [View recovery tests](../tests/view_recovery_tests.rs) | WAL replay, checkpoint, catalog overflow, frozen bindings, mixed catalog changes and durable drops |
| [Concurrency tests](../tests/concurrency_tests.rs) | Catalog publication and namespace races alongside existing readers and writers |
| [SQL reference](../docs/SQL.md) and [internals](../docs/SQL_INTERNALS.md) | Syntax, query expansion, diagnostics and the changed meaning of `DROP VIEW` |

Run with `TMPDIR` on a local disk. Use small fixtures, bounded build parallelism
and the existing Rust test harness. Run focused checks before the full suite.

```sh
cargo test --locked --lib page::meta::tests
cargo test --locked --test sql_tests --test view_recovery_tests ordinary_
cargo test --locked --test sql_query_tests --test sql_transaction_tests --test docs_tests
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
```

Record the tested revision, commands, results, ignored tests and outstanding
coverage in [the results file](non_materialized_views_results.md). Close this
milestone when the five acceptance groups in the [specification](../specs/non_materialized_views.md)
have evidence and the full checks pass on the final source state.
