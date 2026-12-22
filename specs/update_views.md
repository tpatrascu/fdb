# Specification for updatable views and INSTEAD OF triggers

**Status** — Proposed V1 extension. The current [SQL interface](../docs/SQL.md)
supports read-only ordinary views. The write examples below describe proposed
behavior. See the [ordinary view plan](../plans/non_materialized_views_plan.md)
and [verification results](../plans/non_materialized_views_results.md) for
the implementation of milestone 1.

**Prerequisite** — The [non-materialized view specification](non_materialized_views.md)
defines the ordinary view contract. This extension lifts the NMV-1 and NMV-2
restrictions only for the target forms in UV-9, the check options in §4 and
the row triggers in §5. All other ordinary view rules continue to apply.
Durable and in-memory [materialized views](../docs/SQL.md#9-sql--live-dbsp-materialized-views)
remain read-only DBSP results.

## 1. User-visible behavior

An ordinary view exposes a query as a named relation. A simple projection and
filter can translate writes to one base table automatically. A view author can
supply an `INSTEAD OF` trigger for any one of `INSERT`, `UPDATE` or `DELETE` to
define exactly what that operation does. Decide independently for each event.

| Target | Matching trigger | No matching trigger |
| --- | --- | --- |
| Ordinary view with an automatic mapping for the event | Run the trigger only | Apply the mapping |
| Other ordinary view, including a join or aggregate | Run the trigger only | Reject the write at bind time |
| Durable or in-memory materialized view | Trigger creation is illegal | Reject the write |
| Permanent or temporary table | Trigger creation is illegal | Existing table DML |

A write through a view has one statement result, one transaction and the same
base-table constraints, index maintenance, conflict detection and durability as
the equivalent direct writes. A direct table write never fires a view trigger.

### 1.1 Automatic example

```sql
CREATE TABLE products (
    id BIGINT PRIMARY KEY,
    price BIGINT NOT NULL,
    listed BOOLEAN DEFAULT TRUE,
    warehouse VARCHAR NOT NULL DEFAULT 'main'
);

CREATE VIEW catalog (sku, price, listed, double_price) AS
    SELECT id, price, listed, price * 2 FROM products WHERE listed
    WITH CHECK OPTION;

INSERT INTO catalog (sku, price) VALUES (10, 25) RETURNING *;
-- (10, 25, true, 50). The base row also has warehouse = 'main'.

UPDATE catalog SET price = price + 5 WHERE sku = 10 RETURNING double_price;
-- (60)

UPDATE catalog SET listed = FALSE WHERE sku = 10;
-- Check option violation. The product stays listed.

UPDATE catalog SET double_price = 100 WHERE sku = 10;
-- Bind error. double_price is computed.

DELETE FROM catalog WHERE sku = 10 RETURNING sku, price;
-- (10, 30)
```

### 1.2 Join example

```sql
CREATE TABLE people (id BIGINT PRIMARY KEY, full_name VARCHAR NOT NULL);
CREATE TABLE phones (person_id BIGINT PRIMARY KEY, phone VARCHAR NOT NULL);

CREATE VIEW contacts AS
    SELECT p.id, p.full_name, t.phone
    FROM people AS p JOIN phones AS t ON p.id = t.person_id;

CREATE TRIGGER add_contact INSTEAD OF INSERT ON contacts
FOR EACH ROW
BEGIN
    INSERT INTO people (id, full_name) VALUES (NEW.id, NEW.full_name);
    INSERT INTO phones (person_id, phone) VALUES (NEW.id, NEW.phone);
END;

CREATE TRIGGER change_contact INSTEAD OF UPDATE ON contacts
FOR EACH ROW
BEGIN
    UPDATE people SET id = NEW.id, full_name = NEW.full_name WHERE id = OLD.id;
    UPDATE phones SET person_id = NEW.id, phone = NEW.phone WHERE person_id = OLD.id;
END;

CREATE TRIGGER remove_contact INSTEAD OF DELETE ON contacts
FOR EACH ROW
BEGIN
    DELETE FROM phones WHERE person_id = OLD.id;
    DELETE FROM people WHERE id = OLD.id;
END;

INSERT INTO contacts VALUES (7, 'Ada', '123');
-- One affected view row. Both base rows commit together.

UPDATE contacts SET phone = '456' WHERE id = 7 RETURNING *;
-- (7, 'Ada', '456')

DELETE FROM contacts WHERE id = 7 RETURNING phone;
-- ('456')

DROP TRIGGER change_contact ON contacts;
-- UPDATE is now rejected. INSERT and DELETE still work.
```

If the second insert fails, the first cannot commit. If a body deliberately
normalizes a phone number, `RETURNING` still reports the proposed view value.
A subsequent `SELECT` observes the stored value. Section 5 defines this distinction.

## 2. SQL surface and name resolution

```text
CREATE VIEW [IF NOT EXISTS] name [(column [, ...])]
    AS query [WITH [LOCAL | CASCADED] CHECK OPTION]

DROP VIEW [IF EXISTS] name
DROP MATERIALIZED VIEW [IF EXISTS] name

CREATE TRIGGER trigger_name
    INSTEAD OF { INSERT | UPDATE | DELETE } ON view_name
    FOR EACH ROW [WHEN (predicate)]
    BEGIN
        action ;
        [action ; ...]
    END

DROP TRIGGER [IF EXISTS] trigger_name ON view_name
SHOW TRIGGERS [ON view_name]
```

**UV-1. Objects.** Keep the permanent relation namespace and identifier rules
of NMV-3. Only an ordinary view may own a trigger. Trigger names are nonempty
and unique within their owning view after identifier normalization. Each view
has at most one trigger per event, even when the predicates differ. Reject
duplicate names, duplicate events and multiple events in one declaration.

**UV-2. DDL.** Apply NMV-4 to permanent view and trigger DDL. Reject creation
and removal inside an explicit transaction. Validate the supplied definition
for `CREATE VIEW IF NOT EXISTS`. On a successful no-op keep the existing
identity, check mode and triggers. `DROP TRIGGER IF EXISTS` suppresses a
missing trigger or owner. A wrong object kind always fails. Return the command
tag `CREATE TRIGGER` or `DROP TRIGGER`, including for a successful no-op.

`DROP VIEW` removes its owned triggers in the same catalog change. A dependent
view blocks the entire drop, leaving the triggers intact. Only
`DROP MATERIALIZED VIEW` removes a DBSP view.

**UV-3. Definitions.** Retain the read-only defining query and dependency
rules in NMV-6 and NMV-7. The optional check clause belongs to the view DDL.
Store the query text separately from the check mode so the existing query
binder can rebind the definition on reopen. A join or aggregate remains
legal as a definition even when it has no automatic write mapping.

**UV-4. Columns.** Use the saved names, types and ordinals in NMV-8 and
NMV-9 for caller targets, transition rows and `RETURNING`. A view exposes
neither system columns nor hidden base columns. An append to a base schema
cannot widen this interface or change the meaning of an existing assignment.

**UV-5. Scope.** Resolve the caller's target before choosing a write route.
A temporary table named `contacts` receives an unqualified `INSERT INTO contacts`.
Trigger DDL requiring an existing view rejects that shadowing table as the
wrong kind. Reject action targets that resolve to temporary objects at
creation. Once bound, a caller's CTE or temporary table named `people`
cannot redirect the example trigger or change the view's query.

**UV-6. Reads.** Keep NMV-10 through NMV-13 for read references, including
views used as DML sources. Only an explicit write target can fire a trigger.
For `INSERT INTO v SELECT * FROM v` the source reads the old result once
and only the target dispatches the insert event. Reads of the same view in
other statements remain ordinary snapshot reads.

## 3. Automatic writes

### 3.1 Eligibility

**UV-7.** Classify the bound definition before optimizer rewrites. A view has a
simple mapping when each level down to a single permanent table satisfies all
of the following conditions.

1. The query is one `SELECT` with exactly one named source, either the table or
   another view with a simple mapping. Table and column aliases are allowed.
2. It contains only a projection and an optional `WHERE`. Expressions may use
   source columns, literals and deterministic scalar operations. Exclude
   subqueries, CTEs, derived tables, joins, table functions, grouping,
   aggregates, `HAVING`, windows, `DISTINCT`, set operations, ordering, offsets
   and limits. A unique join or a limit optimized away remains ineligible.
3. At least one output is a bare reference that maps unambiguously to a
   writable base column. Follow aliases through every level. Casts, arithmetic,
   constants and other expressions are read-only. If several bare outputs at
   one level map to the same base column, mark all those outputs read-only.
   An expression using the same column does not compete with a bare reference.

The [read binder](../src/sql/binder/scope.rs) represents an expanded view
as `BoundSource::Derived`. Retain the identity of each named view during
binding so classification can distinguish it from a derived table written
in the defining SQL. Expand stars
against the saved column prefix. A bare reference through an outer alias
cannot restore writability lost at a lower level.

Retain the base table ID, each output's writable ordinal if any, the projections
and each level's filter. No declared key is required. Carry the base `RowId`
privately for updates and deletes. Two identical projected rows with distinct
identities each qualify independently. Never find a row to mutate by comparing
its projected values.

**UV-8. Dispatch.** For the requested event, first look for a trigger on the
named target. If present, use §5. Otherwise require a simple mapping and no
trigger for that event on any underlying view in the chain. Reject an attempt
to write automatically through such a trigger, naming the intervening view.
The caller can target that view directly or the author can define a trigger on
the outer view. Reading a view never fires a trigger. A trigger for a different
event has no effect on eligibility.

For example, let `outer_v` select all columns of a simple view `inner_v`.
The table shows how changing triggers affects writes to `outer_v`.

| Installed triggers | `UPDATE outer_v` | `DELETE FROM outer_v` |
| --- | --- | --- |
| None | Automatic | Automatic |
| Update on `inner_v` only | Bind error naming `inner_v` | Automatic |
| Update on both views | Run only the trigger on `outer_v` | Automatic |
| Update on `outer_v` only | Run only the trigger on `outer_v` | Automatic |

Reevaluate the route after a trigger is dropped. An outer trigger whose
`WHEN` is false skips that row even if an automatic mapping exists.

### 3.2 DML rules

**UV-9.** Support these forms for either route, with the existing expressions,
target aliases, positional parameters in caller SQL and `RETURNING` syntax.

```text
INSERT INTO view_name [AS alias] [(column [, ...])]
    { VALUES (expr [, ...]) [, ...] | query } [RETURNING ...]
UPDATE view_name [[AS] alias] SET column = expr [, ...]
    [WHERE predicate] [RETURNING ...]
DELETE FROM view_name [[AS] alias] [WHERE predicate] [RETURNING ...]
```

Reject duplicate targets, arity mismatches and unknown names before writes.
The implicit insert list is **all** view columns in declaration order. Use an
explicit list to omit computed columns on the automatic path. V1 excludes
`DEFAULT VALUES`, explicit `DEFAULT` expressions, `ON CONFLICT`, `UPDATE ... FROM`,
`DELETE ... USING` and `MERGE` with a view target. Views cannot be targets of
`TRUNCATE`, `ALTER TABLE`, `CREATE INDEX` or table maintenance commands.
These restrictions apply even when a matching trigger exists or no rows
would qualify. They do not restrict using a view as a source in table DML.

| Event | Automatic action | Image for `RETURNING` |
| --- | --- | --- |
| `INSERT` | Map the supplied columns to one base row. Apply base defaults and nullability to every omitted column, including hidden ones. | Project the complete inserted base row through the chain. |
| `UPDATE` | Select visible rows passing the caller's predicate. Evaluate all assignments against the same old view row. Preserve all unassigned base fields. | Project the actual updated base row through the chain. |
| `DELETE` | Delete each qualifying base row once by identity. | Use the old view row. |

**UV-10.** Bind caller expressions against the view interface only. Reject any
assignment to a read-only output on the automatic path, including assigning it
its current value. Coerce values using table DML rules. Do not infer values
from filters, such as filling in `listed = TRUE`. Preserve immediate base
constraints and index checks. For `UPDATE` and `DELETE`, every defining filter
and the caller predicate must evaluate to `TRUE` on the old row. Keep those
filters even when an index locates the candidate. A newly added base column
is omitted on insert and preserved on update. Apply its current default
or nullability rule even when the saved view used `SELECT *`.

**UV-11.** Count one row per successful automatic action, including a matched
no-op update. `RETURNING *` uses view order and excludes hidden fields.
Recompute derived outputs requested by `RETURNING` from the row image without
reapplying filters. An unchecked update can return a row that immediately
disappears from the view. Do not query the view again to obtain the result.

Both routes use the existing [SQL result types](../src/sql/mod.rs). Without
`RETURNING`, report the outer count in `SqlResult::Mutation`. With
`RETURNING`, return one `SqlResult::Query` with the projected columns and
one row per counted action or invocation. A zero-row result still has the
bound output schema.

## 4. WITH CHECK OPTION

**UV-12.** Only a view eligible for automatic inserts and updates can declare
a check option. Bare `WITH CHECK OPTION` means `CASCADED`. Apply checks to
the new row after coercion, defaults and assignment, before writing that row.
Evaluate each checked filter in its own source scope, projecting the candidate
from the table upward. Both `FALSE` and `NULL` fail. Report the first failing
view and event. Deletes have no new row to check.

For a chain, visit levels from the named target toward the table, starting
with `cascade = false`. At each level, enable `cascade` if its option is
`CASCADED`. Require that level's filter if `cascade` is enabled or the level
specifies `LOCAL`. Continue to the table even when the current level has no
option. This preserves checks explicitly declared below an unchecked view.
A missing filter is equivalent to `TRUE`. Determine the required checks
first, then evaluate them from the innermost required level outward. This
fixes which view is named if several filters would reject the same row.

The following example uses `products` from §1.1.

```sql
CREATE VIEW positive AS SELECT id, price FROM products WHERE price > 0;
CREATE VIEW cheap_local AS SELECT * FROM positive WHERE price < 100
    WITH LOCAL CHECK OPTION;
CREATE VIEW cheap_all AS SELECT * FROM positive WHERE price < 100
    WITH CASCADED CHECK OPTION;

INSERT INTO cheap_local VALUES (20, -1) RETURNING *;
-- Succeeds and returns (20, -1). Neither view can subsequently see it.

INSERT INTO cheap_all VALUES (21, -1);
-- Fails the positive filter. There is no product 21.
```

**UV-13.** Keep checked paths automatic. Reject an `INSERT` or `UPDATE`
trigger on a checked view or any lower view in its simple chain. Conversely,
reject creating a checked view above such a trigger. A `DELETE` trigger is
allowed. A trigger on a separate unchecked outer view writes its own base
targets directly. Checks on views it reads do not constrain those direct
writes. Check options enforce writes routed through a view, and provide no
access control over its tables.

## 5. INSTEAD OF triggers

### 5.1 Body and binding

**UV-14.** The inline SQL block in §2 is the complete trigger language.
Require at least one action. Each action is a single `INSERT ... VALUES`,
single-table `UPDATE` or single-table `DELETE` against a permanent base table.
Allow ordinary scalar expressions, multi-row values and optional update and
delete predicates. Apply the exclusions in UV-9. Also reject subqueries, DDL,
transaction control, parameters, volatile functions, `RETURNING`, procedure
calls, nested blocks and writes to any kind of view. There is no recursive firing,
procedure language, statement-level trigger, `UPDATE OF`, `BEFORE` or `AFTER`.

Bind every action and the optional boolean `WHEN` at creation, including actions
that a constant condition would skip. Save their dependencies. Reserve the
qualifiers `OLD` and `NEW` for immutable, typed transition rows. Require a
qualifier on every transition field. Reject conflicting table qualifiers,
unavailable images, unknown fields, whole-row references and assignment to
an image.

| Expression location | Available names |
| --- | --- |
| Trigger `WHEN` | Transition fields for the event |
| Action `INSERT ... VALUES` | Transition fields for the event, even though a normal table `VALUES` clause has no row scope |
| Action `UPDATE` expressions and `WHERE`, action `DELETE` predicate | The action's target row under normal table alias rules, plus qualified transition fields |
| Outer `WHERE`, `SET` and `RETURNING` | The named view's published columns under its target alias. Transition qualifiers are internal to the trigger. |

A body cannot refer to the caller's aliases, CTEs or parameters. In
`UPDATE people SET full_name = NEW.full_name WHERE id = OLD.id`, the bare
`id` belongs to `people`, and the two qualified fields belong to `contacts`.

| Event | `OLD` | `NEW` | Outer result image |
| --- | --- | --- | --- |
| `INSERT` | Unavailable | Supplied values coerced to view types, omitted fields set to typed `NULL` | `NEW` |
| `UPDATE` | Entire matched view row | Copy of `OLD` with simultaneous assignments applied | `NEW` |
| `DELETE` | Entire matched view row | Unavailable | `OLD` |

**UV-15.** A trigger accepts assignments to any output, including an aggregate
or expression. View nullability describes reads. A proposed field may be null
even when the query always returns a non-null value. Trigger insert images
inherit no base defaults. Defaults and constraints apply when an action writes
its own target. Unassigned computed fields on an update keep their old values.
Use conservative nullability when describing triggered `RETURNING` results.

### 5.2 Firing and results

**UV-16.** Freeze all candidate images before the first action (§6). For each
candidate evaluate `WHEN` once. Missing `WHEN` means true. False or unknown
skips the candidate entirely, including the automatic route, affected count
and `RETURNING`. On true, execute the actions in textual order. Complete one
candidate before starting the next. Zero matched view rows run zero actions.

**UV-17.** Each completed invocation counts as one affected view row and, if
requested, produces one `RETURNING` row from the image above. This holds even
when an action changes zero or many base rows. Discard internal counts. No
implicit write, retry, re-read or reconstruction of the view follows the body.
Errors propagate, including failures evaluating the outer `RETURNING`.

```sql
CREATE VIEW price_requests AS SELECT id, price FROM products;
CREATE TRIGGER increase_only INSTEAD OF UPDATE ON price_requests
FOR EACH ROW WHEN (NEW.price > OLD.price)
BEGIN
    UPDATE products SET price = NEW.price WHERE id = OLD.id;
END;
```

A price decrease through this view affects zero rows. Dropping the trigger
restores automatic updates. Inserting and deleting remain automatic throughout.

## 6. Planning, transactions and limits

**UV-18.** Replace the blanket [`reject_view_target`](../src/sql/binder/ordinary.rs)
check for supported [DML forms](../src/sql/binder/dml.rs) with event-specific
resolution. The shared [target binder](../src/sql/binder/scope.rs) also
serves `MERGE`, joined updates and joined deletes. Keep those targets
table-only. Validate the named event and supplied columns before executing
any source query. Carry the chosen event, target schema and mapping or bound
trigger through [planning](../src/sql/planner.rs). Expand ordinary reads
before optimization.
Plan body actions once per outer prepared statement, passing images in typed
slots separate from SQL parameters. No string interpolation, per-row SQL
parsing or recursive `SqlSession::execute`.

**UV-19.** In [the executor](../src/sql/executor.rs), collect insert inputs or
matching old rows, assignment results and required identities before applying
writes. This prevents a self-insert from feeding itself or an indexed update
from revisiting a moved row. Triggered writes process every occurrence in
the view result, including duplicates. Different occurrences may intentionally
modify the same base row. Later actions see earlier writes within the same
transaction. They cannot change the frozen candidate set or its images.

Use serial DML scan order for firing and results. Do not promise a particular
order among unordered query results. Charge candidates, images, action work
and buffered results to the statement budget. Reuse spill support where
available or fail with the existing resource error. Release reservations and
temporary files on every exit. Apply NMV-12's limits of 32 simultaneous
view levels and 256 expanded occurrences across the target and source
together. Count each SQL reference once, including repeated branches.
Reuse the target binding for write classification and candidate selection.
Apply normal parser and expression budgets to the condition and each action.

**UV-20.** Use one `OwnedTransaction` for the whole statement. In autocommit
commit once after success and abort on error. In an explicit transaction wrap
the complete write in one [`write_statement`](../src/db/txn.rs) call. A
recoverable error before mutation leaves it usable. An error after mutation
requires `ROLLBACK` and subsequent statements and commit report
`Error::TxnNeedsAbort`. Preserve storage failures and `Error::WriteConflict`.
Expose no partial result or independent action commit. Use the same snapshot
isolation and read-your-writes rules as direct DML.

**UV-21.** Feed actual base changes through normal WAL, index, CDC and DBSP
paths. Apply existing recording policy and delta consolidation. No synthetic
view or trigger row events, subscriptions, CDC configuration changes or extra
commits. A rollback publishes no changes. Recovery replays logged data and
catalog changes and never invokes triggers.

## 7. Catalog, lifetime and diagnostics

**UV-22. Catalog changes.** Extend the existing
[`OrdinaryViewEntry`](../src/page/meta.rs) in the V1 catalog. Keep its
durable `ViewId`, output schema and direct read dependencies. Add a check
mode of `None`, `Local` or `Cascaded` and at most one owned trigger per
event. Bare `WITH CHECK OPTION` persists as `Cascaded`.

| Persisted trigger data | Purpose |
| --- | --- |
| Owner `ViewId`, normalized name and event | Establish ownership and enforce both uniqueness rules. Containment in the owner entry may encode the owner ID. |
| Optional condition and ordered action SQL | Rebind the exact expressions and actions, preserving quoted identifiers and literals. |
| Per-action table ID, saved schema version, visible column count and target ordinals | Protect action-only dependencies and freeze positional inserts across `ADD COLUMN`. |

Reconstruct mappings, typed transition slots and action plans during binding.
Do not persist physical plans or row images. Use the existing
[catalog publication path](../src/db/ordinary_views.rs) and NMV-16 for view
and trigger DDL. Revalidate dependencies, conflicts with checked views and
uniqueness under the DDL gates. Publish the entire change atomically. An
oversized trigger must fail with `Error::PageFull` before publication,
leaving the previous route intact. Update [the V1 format reference](../docs/STORAGE_FORMAT.md)
with the implementation. Older V1 files may require recreation.

**UV-23. Lifetime and recovery.** Extend NMV-14 to every table used only by
a trigger. Block its drop or rename and identify the owning view and trigger.
Removing the trigger releases that dependency only if no remaining definition
or action needs it. Index choice is independent of stored bindings.

For a positional action insert, map the original values to the saved target
ordinals. On a later `ADD COLUMN`, use the current table's default and
nullability rules for the appended fields. Rebinding the old SQL against the
full current width would incorrectly change its arity.

On open, restore ordinary definitions in dependency order, then validate
trigger ownership, event uniqueness, transition scopes, action bindings and
the restrictions in UV-13. Invalid records must prevent the database from
opening and report a catalog or schema error. Recovery must never execute
conditions or actions.

**UV-24. Prepared statements.** Keep NMV-13's direct identity stamps for
ordinary reads. Trigger changes alone leave read plans and read streams
valid. A prepared write also records the event-specific decisions below.

| Route | Additional state to validate |
| --- | --- |
| Automatic | Identity of each view traversed and absence of a matching trigger at each level, including the target |
| Triggered | Target view identity, selected trigger identity, action table versions and chosen action indexes |

Use an event generation or equivalent stamp that changes on each successful
trigger creation or removal, including a drop and recreation under the same
name. A generation must also distinguish two periods of absence separated
by a trigger installation. The database handle can keep this generation
in memory because prepared statements cannot cross a reopen. Preserve ordinary table,
index and caller scope checks. A trigger for another event must not
invalidate the write.

Validate the route and retain a consistent set of definitions before reading
candidates or starting actions. Concurrent DDL must either precede validation
or leave this execution on its pinned route for all rows. A stale plan fails
with `Error::SqlExec` and the `prepared statement invalidated:` prefix before
side effects. Repreparing selects the current route.

**UV-25.** Report `VIEW` in `SHOW TABLES`. `DESCRIBE` uses the saved output
schema and null defaults. `SHOW TRIGGERS` returns `(view_name, trigger_name,
event, timing)` as strings ordered by owner and name, with timing `INSTEAD OF`.
`EXPLAIN` and `EXPLAIN LOGICAL` show expansion or the write route, base
target and checks or trigger name and action plans. They never fire actions.
Keep `EXPLAIN ANALYZE` query-only. Reject unsupported DBSP definitions.

**UV-26. Parsing and diagnostics.** Recognize a check clause only as the
trailing top-level clause of an ordinary `CREATE VIEW`. Preserve a leading
`WITH` query, its nested CTEs, strings and comments when extracting the query
text. Reject repeated check clauses and check clauses on materialized views.

Parse a complete trigger block as one statement in `execute`,
`prepare`, `execute_batch` and `fdb-sql`. Share token-aware boundaries between
[`parse_sql_statements` and `statement_buffer_complete`](../src/sql/binder/preprocess.rs).
Handle comments, quoted strings, quoted identifiers and `CASE ... END` inside
actions. An unterminated body must never leak an action into the outer script.
Use `Error::SqlParse` for syntax, `Error::SqlPlan` for unsupported mappings or
invalid images and `Error::SqlExec` for check failures and blocked drops.
Preserve specific storage, constraint and transaction errors.

## 8. Delivery and acceptance tests

Each milestone includes SQL reference updates and regression tests. Run
storage tests on a local filesystem. For persisted state, test clean reopen,
checkpoint and WAL recovery. Use the existing Rust test harness.

| Milestone | Required observations |
| --- | --- |
| 1. [Ordinary views](non_materialized_views.md) | Query aliases, joins, aggregates, nested stars, repeated references and streaming reads. Verify snapshot isolation, read-your-writes, temporary shadowing, namespace collisions, wrong-kind drops and dependency restrictions. Check prepared invalidation, catalog overflow and restart after `ADD COLUMN`. |
| 2. Automatic writes | Run §1.1 and §4. Compare base rows, counts and returned values with direct DML. Include hidden required/defaulted columns, duplicate projections, null filters, local versus cascaded checks, self-insert and indexed updates. Reject unsupported targets even with zero matches. |
| 3. Trigger DDL and execution | Run §1.2 and §5.2. Test all images, invalid references, false and unknown conditions, duplicate events, checked paths, dropped overrides, body-only dependencies, repeated candidate values, zero-row actions and multi-row effects. Exercise batch and CLI boundaries with embedded semicolons and `CASE`. |
| 4. Integration | Fail a later action and a later candidate under autocommit and explicit transactions. Verify rollback, conflict handling, prepared dispatch invalidation, concurrent DDL, bounded memory and cleanup. Compare committed CDC and sync/async materialized results with direct writes. After a crash confirm no second firing. |

### 8.1 Regression cases when enabling writes

- Keep the existing [ordinary view SQL tests](../tests/sql_tests.rs) for reads,
  shadowing and dependency protection. Move their blanket DML rejection cases
  to a join without triggers. Verify the same three writes now succeed on a
  simple projection. Keep every materialized view target read-only.
- Prepare an outer update, an outer delete and a read through the UV-8 chain.
  Add an update trigger to the inner view. The prepared update must fail
  before mutation. The delete and read remain valid. Repeat with a trigger
  added and removed between executions, and with a same-name recreation.
- Give a trigger a positional insert into an otherwise unrelated audit table.
  Append a defaulted column, reprepare, then verify the old values and new
  default before and after checkpoint and WAL recovery. Dropping the owner
  must release the audit table unless another trigger still uses it.
- Reuse the [ordinary view recovery suite](../tests/view_recovery_tests.rs)
  for a checked view whose predicate references a hidden column. Verify
  `FALSE` and `NULL` rejection after reopen. Confirm an oversized trigger or
  an invalid checked-chain change leaves the prior behavior intact.

Run `cargo test --locked --all-targets` and, for concurrency changes,
`cargo test --locked --release --test concurrency_tests`. Run formatting and
Clippy checks per [the repository guidelines](../AGENTS.md).
