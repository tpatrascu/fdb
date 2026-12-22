# Specification for non-materialized views

**Scope** — V1 ordinary SQL views, created with `CREATE VIEW`. This is the
first milestone of [updatable views and INSTEAD OF triggers](update_views.md).
It covers read-only views independently of any future write support.

**Baseline** — At `aa87325`, fdb supports durable and in-memory DBSP
materialized views. The binder rejects ordinary views, and `DROP VIEW`
is an alias for `DROP MATERIALIZED VIEW`. This specification separates the
two kinds of object and changes the meaning of `DROP VIEW`.

## 1. Behavior

An ordinary view is a named query. Creating it saves the definition and its
output schema. Reading it evaluates the query in the caller's transaction.
Its rows change as the caller's view of the underlying tables changes.
Closing the database preserves the definition.

```sql
CREATE TABLE stock (
    sku INT PRIMARY KEY,
    warehouse VARCHAR NOT NULL,
    qty BIGINT NOT NULL
);
INSERT INTO stock VALUES (1, 'east', 5), (2, 'west', 0), (3, 'east', 7);

CREATE VIEW available (item, location, units) AS
    SELECT sku, warehouse, qty FROM stock WHERE qty > 0;

CREATE VIEW totals AS
    SELECT location, SUM(units) AS units
    FROM available GROUP BY location;

SELECT * FROM totals;                  -- ('east', 12)

BEGIN;
UPDATE stock SET qty = 9 WHERE sku = 1;
SELECT * FROM totals;                  -- ('east', 16)
ROLLBACK;

SELECT * FROM totals;                  -- ('east', 12)
DROP VIEW totals;
DROP VIEW available;
```

| Property | Ordinary view | Durable materialized view | In-memory materialized view |
| --- | --- | --- | --- |
| Creation | `CREATE VIEW` | `CREATE MATERIALIZED VIEW` | `CREATE MATERIALIZED VIEW ... IN MEMORY` |
| Reading | Expand the query against the caller's snapshot | Scan maintained DBSP output | Scan maintained DBSP output |
| Work on base-table commit | None added by the view | Existing sync or async maintenance | Existing sync or async maintenance |
| After reopen | Definition survives | Definition and maintained state recover | Object is gone |
| Removal | `DROP VIEW` | `DROP MATERIALIZED VIEW` | `DROP MATERIALIZED VIEW` |

**NMV-1. Read-only boundary.** Allow an ordinary view wherever a read relation
is valid, including joins, subqueries, CTEs, `CREATE TABLE AS`,
`INSERT ... SELECT`, `UPDATE ... FROM`, `DELETE ... USING` and the source of
`MERGE`. Reject it as the target of `INSERT`, `UPDATE`, `DELETE`, `MERGE`,
`TRUNCATE`, `ALTER TABLE`, `CREATE INDEX` and table maintenance. Even a simple
`SELECT * FROM t` view is read-only. A rejected write must change no rows.

**NMV-2. Exclusions.** This milestone has no automatic write mapping,
`WITH CHECK OPTION`, triggers, `CREATE OR REPLACE VIEW`, temporary views,
`ALTER VIEW`, `DROP ... CASCADE`, security barriers or privilege delegation.
A view does not restrict direct access to the underlying tables. Refresh
options, storage options, TTL, event-time floors and subscriptions belong
to materialized views.

## 2. SQL interface

```text
CREATE VIEW [IF NOT EXISTS] name [(column [, ...])] AS query
DROP VIEW [IF EXISTS] name

SHOW TABLES
{ DESCRIBE | DESC } name
EXPLAIN [LOGICAL | ANALYZE] query
```

**NMV-3. Namespace.** Permanent tables, ordinary views and both kinds of
materialized view share one relation namespace. Apply the same rule to SQL
and Rust creation paths, CTAS and table renames. Use existing
[identifier normalization](../docs/SQL.md#33-identifiers-case-folding--system-columns).
Reject empty names, including `""`. An unquoted `Available` and `available`
denote the same name. The quoted name `"Available"` is distinct.

**NMV-4. DDL.** Create and drop exactly one object per statement. Both
operations are permanent DDL and fail inside an explicit transaction. Return
the command tag `CREATE VIEW` or `DROP VIEW`, including for a successful no-op.

| Statement | Missing name | Existing ordinary view | Existing table or materialized view |
| --- | --- | --- | --- |
| `CREATE VIEW` | Create after validation | Error | Error |
| `CREATE VIEW IF NOT EXISTS` | Create after validation | Keep the current object and identity | Error |
| `DROP VIEW` | Error | Drop if unreferenced | Error |
| `DROP VIEW IF EXISTS` | Succeed without change | Drop if unreferenced | Error |

The binder still validates the supplied definition for `IF NOT EXISTS`.
Neither conditional form suppresses a dependency violation. Use
`DROP MATERIALIZED VIEW` for a DBSP view. It must reject an ordinary view,
including with `IF EXISTS`. No command may drop a different kind of object
to satisfy a name match.

**NMV-5. Introspection.** `SHOW TABLES` includes a row with the saved name
and type `VIEW`. `DESCRIBE` returns the saved columns in order using
`(column_name, data_type, nullable, default)`. Every default is SQL `NULL`.
The CLI's `.tables` and `.schema` must include ordinary views, including
quoted names. `EXPLAIN` and `EXPLAIN LOGICAL` show the expanded plan.
`EXPLAIN ANALYZE` follows the existing query-only rule.

## 3. Creating and binding a definition

**NMV-6. Accepted queries.** Bind one read-only query under the existing
[SQL query rules](../docs/SQL.md#53-queries). Support typed constants,
`VALUES`, projections, filters, joins, aggregates, windows, set operations,
subqueries, CTEs including recursion, ordering and limits wherever the
query binder supports them. Validate the query without scanning source
data or registering a DBSP circuit. The defining SQL must round-trip with
its quoting, comments, Unicode literals and embedded semicolons intact.

**NMV-7. Dependencies.** A stored query may name permanent base tables and
previously defined ordinary views. Capture direct references before rewriting
or pruning, including references in unused CTEs and branches producing no
rows. Reject self-reference and cycles between stored views. A recursive CTE
local to a definition uses normal CTE rules.

| Source | Ordinary definition | Materialized definition | Ad hoc query |
| --- | --- | --- | --- |
| Permanent table | Yes | Yes | Yes |
| Ordinary view | Yes | No | Yes |
| Materialized view | No | Existing DBSP dependency rules | Yes |
| Session temporary table | No | No | Yes |

Reject parameters anywhere in a stored query, including `LIMIT` and `OFFSET`,
as well as `SELECT INTO`, system-column reads and volatile functions such as
`random()` and `setseed()`. A caller may use parameters in its own query
against the view. Ordinary definitions need no incrementalizability check.
Reject `EXPLAIN DBSP` over an ordinary view under the same restriction as a
materialized definition.

**NMV-8. Output contract.** Require at least one typed output. An explicit
column list must match the query width exactly and replaces names by position.
Otherwise use the query's output names. Reject empty, duplicate or reserved
names (`_row_id`, `_weight`) after normalization and aliasing. Require an
explicit cast for an untyped null output. Preserve each column's data type,
nullability and ordinal. Neither `v.*` nor an explicit field reference
through `v` exposes the base table's virtual row identifier.

**NMV-9. Stable bindings.** Freeze stars and the column scopes used for name
resolution on creation. Record the identity, schema version and visible
column count of each directly referenced table. On expansion bind against
that leading column prefix, keeping the live table version for execution
checks. Store the identity of each directly referenced ordinary view. A
dependent view must see its parent's published columns, including aliases.

```sql
CREATE TABLE a (id INT, label VARCHAR);
CREATE TABLE b (id INT);
CREATE VIEW labels AS
    SELECT a.*, b.id AS other_id FROM a JOIN b ON a.id = b.id
    WHERE label IS NOT NULL;
ALTER TABLE a ADD COLUMN extra INT;
ALTER TABLE b ADD COLUMN label VARCHAR;
DESCRIBE labels;  -- id, label, other_id
```

The filter continues to refer to `a.label`. The new `b.label` cannot make it
ambiguous. The view omits `a.extra` both immediately and after reopening.

## 4. Query execution and isolation

**NMV-10. Scope.** Resolve caller CTEs and temporary tables before permanent
relations using the existing SQL precedence. Reject a definition that binds
a temporary table. Resolve each stored definition independently, without
inheriting the caller's CTEs, aliases, outer columns or temporary namespace.
Check stored permanent identities before accepting a binding.

```sql
CREATE TABLE readings (n INT);
INSERT INTO readings VALUES (7);
CREATE VIEW saved AS SELECT n FROM readings;
CREATE TEMP TABLE readings (n INT);
INSERT INTO readings VALUES (99);

SELECT * FROM readings;                  -- 99
SELECT * FROM saved;                     -- 7
WITH readings AS (SELECT 10 AS n)
SELECT * FROM saved;                     -- 7
```

A temporary table named `saved` would shadow the ordinary view itself.
`DROP VIEW saved` must then report the wrong object kind. Removing the
temporary table reveals the original view.

**NMV-11. Expansion.** Expand each reference as a derived relation with a
fresh scope and distinct column and CTE identities. Apply caller aliases
to the exposed columns. Preserve duplicate rows, nulls and query boundaries.
For example, an outer filter on the result of `ORDER BY ... LIMIT 5` must
filter the chosen five rows. It cannot change which five rows qualify.
Only the caller's `ORDER BY` guarantees the final presentation order.

Pass the expansion through the usual logical IR and optimizer. Permit
predicate pushdown, column pruning, join reordering and base-table index
selection whenever the same transformations are legal on the equivalent
derived query. No execution operator needs to fetch saved view rows.

**NMV-12. Snapshot and resources.** Evaluate all references in the caller's
transaction. Reads see prior writes in that transaction and retain its snapshot
across concurrent commits. Use ordinary query cancellation, memory accounting,
spill and stream lifetimes. Apply the existing SQL parser and expression
budgets to stored queries. Bound expansion to 32 simultaneous view levels
and 256 expanded view occurrences per statement. Count repeated references
separately. Reject excessive expansion during binding before executing any
part of the statement.

**NMV-13. Prepared statements.** Record direct ordinary view identities before
optimization, including for constant results. Track base schema versions and
chosen index identities through the expanded plan. Direct view stamps suffice
for nested views because a parent prevents dropping or replacing its sources.
Track temporary shadowing only for names resolved in the caller's scope.

Validate at execution and before each additional pipeline batch. If a
referenced view was dropped or recreated, the caller's name resolution
changed or a schema or index stamp is stale, return `Error::SqlExec` with
the `prepared statement invalidated:` prefix. Do not silently rebind.
Ordinary row changes preserve the plan. Repreparing after `ADD COLUMN`
must still produce the saved view schema.

## 5. Lifecycle and persistence

**NMV-14. Dependency enforcement.** Reject dropping a referenced view and
dropping or renaming a referenced table. Identify the dependent view in the
error. Drop dependents first. Permit `ADD COLUMN`, base-table DML, truncation,
index changes and vacuum subject to the existing table rules. Index selection
is a plan choice and creates no permanent view dependency. Dropping the last
dependent releases the restriction immediately.

**NMV-15. Catalog.** Extend the [V1 catalog page](../docs/STORAGE_FORMAT.md)
in place. Store ordinary definitions separately from DBSP entries. Share the
durable view ID allocator and its high-water mark. Never reuse a dropped ID,
including across WAL recovery. Older V1 databases require recreation.

| Saved field | Meaning |
| --- | --- |
| `view_id`, `name` | Stable durable identity and normalized relation name |
| `sql_definition` | Query text following `AS`, without the enclosing DDL |
| `columns` | Ordered output names, data types and nullability |
| `source_view_ids` | Sorted unique direct ordinary view dependencies |
| `table_bindings` | Sorted unique direct table IDs with schema versions and visible column counts |

**NMV-16. Publication.** Serialize DDL with other catalog writers. Recheck
names and bindings under the publication gates. Encode the entire prospective
catalog before exposing the new state. An oversized image fails with
`Error::PageFull` and leaves the prior definitions usable. Log the catalog
page image, publish the matching state, install the page and flush through
the logged LSN before reporting success. An I/O failure after WAL admission
has the existing uncertain DDL outcome. A concurrent operation cannot observe
a partially installed definition.

**NMV-17. Reopen.** Recover the catalog through the existing WAL and checkpoint
paths. Bound counts against the remaining payload before allocating. Validate
names, IDs, dependency order, table prefixes and output metadata. Rebind in
dependency order and require exactly one read-only query. Fail opening an
invalid catalog with an explicit error. Never execute stored SQL or silently
replace a missing dependency during recovery.

**NMV-18. DBSP and CDC.** An ordinary view allocates no data pages, persistent
spine, checkpoint directory, refresh worker, TTL entry, retention pin or CDC
object. Creating or dropping one does not change capture policy. Ordinary
reads produce no logical changes. Writes to its source tables follow their
existing logging and materialized-view maintenance paths.

## 6. Diagnostics and acceptance

| Condition | Required result |
| --- | --- |
| Malformed SQL or multiple statements at a single-statement entry point | `Error::SqlParse` |
| Invalid output, unsupported definition, expansion limit or view DML target | `Error::SqlPlan` |
| Missing source | Existing relation lookup error |
| Permanent DDL in an explicit transaction or a blocked dependency drop | `Error::SqlExec` |
| Stale prepared plan or active pipeline | `Error::SqlExec` with the invalidation prefix |
| Full catalog | `Error::PageFull` without publishing the change |
| Malformed persisted metadata | Catalog corruption or invalid schema error on open |

The implementation is complete when these tests pass on a local filesystem.

1. **SQL and metadata.** Run the examples above. Compare ordinary view results
   with the defining queries, preserving multiplicity. Cover repeated aliases,
   quoted names, constants, joins, aggregates, windows, recursive CTEs and
   parameters supplied only by the caller. Verify `SHOW TABLES`, `DESCRIBE`
   and CLI output.
2. **Read-only behavior.** Use a view as a DML source. Reject each target form
   in NMV-1 and confirm the underlying rows are unchanged. Test invalid
   definitions, duplicate names, wrong-kind drops and conditional DDL.
3. **Transactions and plans.** Exercise two sessions, rollback, nested views,
   temporary shadowing, repeated prepared execution and drop/recreate during
   a stream. Verify that indexed filters can use the base index and that
   filtering a limited result preserves the query boundary.
4. **Durability.** Verify creation and removal after clean reopen, checkpoint
   and WAL replay. Repeat after adding columns. Fail an oversized definition,
   then reopen and use an earlier view. Reject invalid dependency IDs, cycles,
   duplicate names and malformed counts.
5. **Isolation from maintenance.** Confirm ordinary views create no DBSP
   registration or CDC pin. Verify mixed reads with materialized views and
   reject stored dependencies in both directions. Check both expansion limits
   and cleanup after cancellation.

Use [SQL tests](../tests/sql_tests.rs), [recovery tests](../tests/view_recovery_tests.rs)
and [catalog unit tests](../src/page/meta.rs). Run the repository's
[standard checks](../AGENTS.md) and the release concurrency suite for changes
to catalog coordination.
