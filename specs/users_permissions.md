# Specification for users and permissions

**Status** — Proposed V1 extension, based on `d5911a5` and on
[Z-set ingestion](zset_ingestion.md) as specified. Nothing is implemented.

**Scope** — Limit what each caller can read and change when several callers
share one database through a program that they do not control. That program, the
**host**, opens the database, knows who is asking, and passes SQL text and Z-sets
on to fdb. The first host is the store process of the
[FRT runtime](../../frt/specs/frt_design_v1.md#122-what-the-design-needs-from-users-and-permissions),
whose apps may be hostile. [Appendix A](#appendix-a-requirements-of-frt) maps its
requirements to this document.

## 1. Decisions

| # | Question | Decision | Origin |
| --- | --- | --- | --- |
| D1 | Where is the boundary? | Between the host and the callers whose SQL and Z-sets it runs. Code of the host is trusted: whoever holds an `Arc<Database>`, an `SqlSession` or the files can do everything. | FRT |
| D2 | Who says who is asking? | The host sets an **identity** on the session. There is no login or password, and SQL cannot change it. | FRT |
| D3 | Can one call act in several names? | Yes, a user and an app. Both must allow the action, so the second name can only take rights away. | FRT |
| D4 | Are users registered? | No. There is no `CREATE USER`. A name without rights can do nothing. Memberships and roles are rows of ordinary tables that a right can look into, so they change in ordinary transactions, which DDL cannot do. | Proposed |
| D5 | How are rows limited? | By a `WHERE` clause of `GRANT`. There is one right per name, relation and action, so no rule is needed for combining several. | Proposed |
| D6 | What does a caller see of hidden things? | Hidden relations and columns look as if they did not exist. | FRT |
| D7 | What happens to a write that is not allowed? | The statement fails. It never skips rows silently. | Proposed |
| D8 | With whose rights does a view run? | Those of its creator. Callers need only a right to the view. | FRT |
| D9 | When does a change of rights take effect? | At once. Materialized views that depend on it are dropped. | Proposed |
| D10 | Which statements can a caller use? | Those on a list (UP-9). Everything else is refused, also statements added later. | Proposed |

## 2. Overview

```mermaid
flowchart LR
    C1["Caller<br/>SQL text, Z-sets"] --> H
    C2["Caller"] --> H
    subgraph process["Trusted process"]
        H["Host<br/>knows who is asking"] -- "identity + call" --> S["SqlSession"]
        S --> R["Rights<br/>of user and app"]
        R --> E["Binder, optimizer,<br/>row writes"]
    end
```

A session without an identity is unrestricted, as every session is today. For a
session with an identity, each table and view behaves like an
[updatable view](update_views.md) that shows only the columns and rows this
identity may read. Most of the machinery for that exists: views are already
expanded while binding, and [ZI-10](zset_ingestion.md#35-views-as-targets) already
keeps the values of hidden columns.

### 2.1 Example

```sql
CREATE TABLE members (
    space   BIGINT,
    user_id VARCHAR,
    role    VARCHAR NOT NULL,
    PRIMARY KEY (space, user_id)
);
CREATE TABLE tasks (
    space    BIGINT,
    id       BIGINT,
    title    VARCHAR NOT NULL,
    price    BIGINT NOT NULL DEFAULT 0,
    done     BOOLEAN NOT NULL DEFAULT FALSE,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (space, id)
);
INSERT INTO members VALUES (1, 'ana', 'owner'), (1, 'bob', 'reader'), (2, 'bob', 'owner');
INSERT INTO tasks VALUES
    (1, 1, 'Paint', 50, FALSE, FALSE),
    (1, 2, 'Sweep', 10, TRUE, TRUE),
    (2, 3, 'Gift', 777, FALSE, FALSE);

-- Every user reads the spaces they are a member of, and changes them as writer or owner.
GRANT SELECT ON tasks TO USERS
    WHERE EXISTS (SELECT 1 FROM members m
                  WHERE m.space = tasks.space AND m.user_id = CURRENT_USER);
GRANT INSERT, UPDATE, DELETE ON tasks TO USERS
    WHERE EXISTS (SELECT 1 FROM members m
                  WHERE m.space = tasks.space AND m.user_id = CURRENT_USER
                    AND m.role IN ('writer', 'owner'));

-- One app sees some columns of the open tasks and can tick them off.
GRANT SELECT (space, id, title, done), UPDATE (done) ON tasks TO APP 'reports'
    WHERE NOT archived;
```

| Identity | Call | Result |
| --- | --- | --- |
| user `ana` | `SELECT * FROM tasks` | Tasks 1 and 2, all columns |
| user `ana`, app `reports` | `SELECT * FROM tasks` | `(1, 1, 'Paint', FALSE)` |
| user `ana`, app `reports` | `SELECT price FROM tasks` | Unknown column `price` |
| user `ana`, app `reports` | Z-set `-(1, 1, 'Paint', FALSE) +(1, 1, 'Paint', TRUE)` | Applied. `price` stays 50. |
| user `ana`, app `reports` | The same with another `title` | `AccessDenied`. The app may only change `done`. |
| user `bob`, app `reports` | The first Z-set | `AccessDenied`. Bob is a reader in space 1. |
| user `carol` | `SELECT * FROM tasks` | No rows |
| user `ana`, app `other` | `SELECT * FROM tasks` | Table not found. The app has no right to it. |
| none | Anything | Unrestricted |

## 3. Rights

### 3.1 SQL

```text
GRANT action [(column [, ...])] [, ...] ON relation TO grantee [WHERE condition]
GRANT { CREATE TABLE | CREATE VIEW } [, ...] ON DATABASE TO grantee
REVOKE { action [, ...] | ALL } ON relation FROM grantee
REVOKE { CREATE TABLE | CREATE VIEW } [, ...] ON DATABASE FROM grantee
REVOKE ALL FROM grantee
SHOW GRANTS [ON relation | TO grantee]

action:    SELECT | INSERT | UPDATE | DELETE
grantee:   USERS | USER 'name' | APP 'name'
```

**UP-1. Names.** User and app names are strings of 1 to 255 bytes, compared byte
by byte. They need not exist anywhere else. `USERS` stands for every user.

**UP-2. Relations and columns.** A relation is a permanent table, an ordinary view
or a materialized view. A column list is allowed for `SELECT`, `INSERT` and
`UPDATE`. Without a list, the right covers all columns, also those added later. A
materialized view accepts only `SELECT` in SQL, but `INSERT`, `UPDATE` and
`DELETE` can be granted for [Z-sets](zset_ingestion.md#35-views-as-targets).

**UP-3. One right per action.** A right belongs to a grantee, a relation and an
action. A later `GRANT` for the same three replaces it, with its columns and its
condition. A `REVOKE` of a right that does not exist succeeds.

**UP-4. Only the host changes rights.** `GRANT`, `REVOKE` and `SHOW GRANTS` need an
unrestricted session. `GRANT` and `REVOKE` run outside explicit transactions, like
DDL. To change several rights at once:

```rust
impl Database {
    /// Run GRANT and REVOKE statements as one change. If one fails, none applies.
    pub fn change_rights(&self, statements: &[&str]) -> Result<()>;
}
```

### 3.2 Conditions

**UP-5. Form.** A condition applies to every action in its `GRANT`. It is one or more
terms joined by `AND`. Only `TRUE` admits a row, as in `WHERE`. A term is one of these:

- **An expression** over the columns of the relation, literals and
  `CURRENT_USER`. It may use columns that the grantee cannot read. It must be
  deterministic and **must not be able to fail**: comparisons, `IN` lists,
  `LIKE`, `IS NULL` and Boolean operators over matching types, but no arithmetic
  or casts. Extend `is_infallible_pred` in
  [`rewrite.rs`](../src/sql/opt/rewrite.rs) by `IN` lists and use it for this.
- **A lookup** `EXISTS (SELECT 1 FROM t WHERE ...)` in a permanent table `t`. The
  `WHERE` clause compares every primary key column of `t` with a column of the
  relation, a literal or `CURRENT_USER`. Further terms over columns of `t` and
  literals may follow. A lookup therefore finds at most one row.

A lookup as a top-level term becomes a semi-join. fdb can maintain that in
materialized views, but not an `EXISTS` below `OR`, which is why it is not allowed.

**UP-6. Lookups.** A lookup ignores the rights of the caller. It reads the caller's
snapshot, including earlier changes of the same transaction, as it was when the
current call began. A call that changes both a membership and a task is therefore
checked against the old membership. `t` may be the relation itself.

A table that a condition looks into cannot be dropped or renamed while the right
exists. The error names the right.

**`CURRENT_USER`** is a new function of type `VARCHAR`. It returns the user of the
identity and `NULL` without one. It is constant within a call. Reject it in the
definitions of views and triggers, where it would be unclear who is meant.

### 3.3 Which rights apply

**UP-7. All names must allow it.** For each name in the identity, find its right to
the action:

1. If the name created the relation (UP-8), all columns and all rows.
2. Otherwise the right granted to this user or app.
3. For a user without such a right, the one granted to `USERS`.
4. Otherwise none.

If one name has no right, the action is not allowed. Otherwise the columns are
those in **all** of them, and a row must meet **all** conditions.

A right for a single user replaces the one for `USERS` and is not added to it. On a
device where one user owns all rows, `GRANT SELECT ON tasks TO USER 'ana'` spares
that user the lookup, while changes in other names are still checked.

**UP-8. Creators.** Each table and view stores the identity that created it.
Those created by an unrestricted session have none. Call this field `creator`. The
existing `owner` of [ZI-24](zset_ingestion.md#62-local-state) is something else and
marks replicated tables. The creator may also change the schema of the relation and
drop it, but not grant rights to it.

## 4. Identities

```rust
pub struct Identity { pub user: Option<String>, pub app: Option<String> }

impl SqlSession {
    /// Run all following calls in this name. `None` lifts every restriction.
    /// Allowed inside an open transaction.
    pub fn set_identity(&mut self, identity: Option<Identity>) -> Result<()>;
    pub fn identity(&self) -> Option<&Identity>;

    /// Resolve a relation as this identity sees it.
    pub fn ingest_target(&self, relation: &str) -> Result<IngestTarget>;
    /// `OwnedTransaction::apply_zset` in the current transaction, or in its own.
    pub fn apply_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>;
    /// Everything `apply_zset` checks, without writing (UP-17).
    pub fn check_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>;
}
```

An `Identity` with neither name is an error, so that a forgotten name does not
lift the restrictions. The identity belongs to the call and not to the transaction.
One transaction can therefore contain changes in several names:

```rust
session.execute("BEGIN")?;
session.set_identity(Some(bob))?;
session.apply_zset(&change_by_bob)?;      // Bob's rights
session.set_identity(None)?;
session.execute("INSERT INTO log ...")?;  // the host itself
session.execute("COMMIT")?;
```

Methods of `Database` and `OwnedTransaction` stay unrestricted. They are for the
host (D1).

**UP-9. Allowed statements.** With an identity, a session accepts:

| Statement | Needs |
| --- | --- |
| `SELECT` | `SELECT` on each relation and column it names |
| `INSERT`, `UPDATE`, `DELETE`, `MERGE` | See §6 |
| `CREATE TABLE`, also `AS` and `SELECT INTO` | The right `CREATE TABLE` |
| `CREATE VIEW`, `CREATE MATERIALIZED VIEW` | The right `CREATE VIEW`, and the query must be allowed |
| `ALTER TABLE ... ADD COLUMN` and `RENAME`, `DROP TABLE`, `DROP VIEW`, `CREATE INDEX`, `DROP INDEX`, `TRUNCATE` | All names of the identity must be creators of the relation |
| `BEGIN`, `COMMIT`, `ROLLBACK` | Nothing |
| `SHOW TABLES`, `SHOW INDEXES`, `DESCRIBE` | Nothing. They show only what the identity may read. |

Everything else fails with `AccessDenied`. This includes `EXPLAIN`, because plans
and row counts reveal hidden rows, `SET` and `RESET`, because a caller could raise
the limits that the host chose, temporary tables and triggers. Match the statement
types exhaustively, so that a new one does not compile until someone decides.

## 5. Reading

**UP-10. What a relation looks like.** Bind a relation as if it were
`SELECT <readable columns> FROM relation WHERE <conditions>`. `SELECT *` returns the
readable columns. A hidden column fails like a missing one, and so does a relation to
which the identity has no right at all. If it has other rights but not `SELECT`,
reading fails with `AccessDenied`. `_row_id` does not exist for an identity, because
its gaps show how many hidden rows there are.

**UP-11. Hidden rows have no effect.** Before the complete condition was `TRUE` for
a row, no other expression that can fail may be evaluated on it. fdb violates this
today. With the data from §2.1 and an ordinary view that contains the lookup for
`ana`:

```sql
CREATE VIEW anas AS SELECT space, id, price FROM tasks t
    WHERE EXISTS (SELECT 1 FROM members m WHERE m.space = t.space AND m.user_id = 'ana');

SELECT id FROM anas WHERE 1 / (price - 777) >= -1000;  -- division by zero
SELECT id FROM anas WHERE 1 / (price - 778) >= -1000;  -- 1, 2
```

The first query fails only because a row that `ana` cannot see contains 777. A
caller could find any hidden value by guessing. The cause is
`pushdown_predicates`, which moves every filter on the left input below a semi-join.
A plain filter does not have this problem, since filters are merged in order. Creating
a materialized view with such a query fails in the same way.

Mark the filters and semi-joins that come from rights. Only predicates that satisfy
`is_infallible_pred` may move below them, and no join may be ordered below them.

**UP-12. Errors.** What a session with an identity returns must not mention anything
the identity cannot read. Convert errors in one function with an exhaustive match:

| Error | For an identity |
| --- | --- |
| `UniqueViolation` | Names the index only if all its columns are readable |
| `NotNullViolation` on a hidden column | `AccessDenied` for `INSERT` |
| `WriteConflict` and others with a row ID | Without the row ID |
| `IngestConflict` | As in [ZI-14](zset_ingestion.md#36-conflicts): only what the relation shows |
| Dependent relations, for example on `DROP` | Names only relations that the identity can read |
| Storage, corruption and internal errors | A general message |

The session keeps the original in `SqlSession::last_original_error()` for the log of
the host. Values such as `last_exec_stats` are also meant for the host only.

## 6. Writing

**UP-13. Conditions per action.** For each written row, check the complete base rows:

| Action | Old row | New row | Columns |
| --- | --- | --- | --- |
| Insert | — | Meets the `INSERT` condition | Those without the right hold their defaults |
| Update | Meets `SELECT` and `UPDATE` | Meets `UPDATE` | Only those with the right differ |
| Delete | Meets `SELECT` and `DELETE` | — | — |

A new row must also meet the `SELECT` condition, so that nobody can write a row
that they then cannot see. The exception is an identity without any `SELECT` right
to the relation. It can still insert, like into a letter box.

A readable row that fails the condition of its action makes the whole statement fail
with `AccessDenied` (D7). Rows that the identity cannot read are not found and
therefore never touched.

**UP-14. Where to check.** Check in the row writes of `TxnState`, like ZI-24, so that
SQL, Z-sets and writes through views all pass the same place. Also check columns and
missing rights in the binder, to fail before anything is read. A lookup costs one
primary key read. Within a call, keep its result per key.

**UP-15. Z-sets.** A target resolved with an identity has only the readable columns.
[ZI-9 to ZI-12](zset_ingestion.md#35-views-as-targets) apply as if it were a view with
this projection and filter. It follows that the identity needs `SELECT`, and that the
readable columns must include the primary key, or a unique index over `NOT NULL`
columns, or all columns. In addition:

- An update needs the `UPDATE` right only for columns whose value differs.
- A changed key is a delete and an insert, needs both rights, and resets hidden
  columns to their defaults, as ZI-10 says.
- A target belongs to the identity it was resolved with. With another one, or after a
  change of rights, `apply_zset` fails with `IngestTargetInvalid`.

**UP-16. SQL.** Every column that a statement reads, also in `WHERE`, `SET` and
`RETURNING`, needs `SELECT`. `UPDATE` needs the right for all columns in `SET`, even
if the value stays the same. `INSERT` can only name columns with the `INSERT` right.
`ON CONFLICT DO UPDATE` and `MERGE` need the rights of all actions they contain. If a
hidden row causes the conflict, `ON CONFLICT` fails with `UniqueViolation`.

**UP-17. Checking only.** `check_zset` performs all steps of `apply_zset` up to the
first write and returns the same counts or errors. It also accepts tables that a
subscription owns. A host needs this if the change itself is made in another
database.

## 7. Views

**UP-18. Rights of the creator.** A view reads and writes its base relations with the
rights of its creator. If an unrestricted session created it, that means without
restrictions, as today. A caller needs a right to the view only. This is how one app
can publish data without giving access to its tables.

**Ordinary views** use the rights that the creator has at the time of the call. If
the creator has lost a column that the view needs, every use fails with
`RightsChanged`. Triggers can only be created by unrestricted sessions and run
without restrictions, so a host can use them to offer one precisely defined change.

**UP-19. Materialized views** store rows that the creator could read. Bind the
definition with the creator's rights and insert the user name as a literal.
Conditions become filters and lookups become semi-joins, so a change in `members`
updates the view like any other change of a source table. A caller who may read the
view sees all of it, unless their own right has a condition:

```sql
-- One view for all users, of which each can read only their own rows.
GRANT SELECT ON tasks_by_user TO USERS WHERE user_id = CURRENT_USER;
```

## 8. Changing rights

**UP-20. Storage.** Rights are rows of a hidden system table with a fixed ID, like
the [positions](../src/ingest/positions.rs) of ingest streams. The catalog must fit on
one page, which many rights with conditions would fill. Conditions are stored as SQL
text with the table IDs they refer to, and are bound again when the database opens. A
right follows a renamed relation, whose old name then acts as an alias in the condition.
Dropping the relation removes its rights, and a new one with the same name starts
without any.

fdb keeps all rights in memory in one immutable object with a version number.
**If a condition cannot be bound, the right grants nothing.** `SHOW GRANTS` reports
that.

**UP-21. Effect.** `GRANT`, `REVOKE` and `change_rights` proceed in this order:

1. Bind all conditions. Reject the whole change if one is invalid.
2. Write the rows in one transaction and sync the WAL.
3. Replace the rights in memory and increment the version.
4. Drop the materialized views that depend on the change (UP-22).

After step 3, every new call uses the new rights, also in a transaction that is
already open. Prepared statements of identities fail with `RightsChanged` and must be
prepared again. Streams check the version for each batch, next to the
[stamps](../src/sql/executor.rs) they check already. A write that is running
finishes. What a transaction has already written stays valid, and it can commit.

**UP-22. Materialized views.** Store with each view a hash of all rights of its
creator that it was built with. If the hash differs after a change, the stored rows
may contain too much. Then make the view unreadable, and drop it together with the
views that depend on it and their slots. Readers of its changes fail with
`RightsChanged`. Views created by unrestricted sessions never depend on rights.

A revocation is never refused because of a dependent view. The view is only a result
and can be created again. After a crash between steps 2 and 4, the comparison runs
again when the database opens, before it accepts calls.

## 9. Subscriptions

A [slot](../docs/CDC.md) has one fixed predicate, which cannot contain lookups. So a
scope is resolved once, and the subscription ends when it is no longer allowed.

```rust
impl Database {
    /// Add the rights of `identity` to `scope`, or refuse it.
    pub fn restrict_scope(
        self: &Arc<Self>, identity: &Identity, scope: &ReplicationScope,
    ) -> Result<RestrictedScope>;
}
impl RestrictedScope {
    /// The scope to create the slot with. Contains no lookups.
    pub fn scope(&self) -> &ReplicationScope;
    /// Fails with `RightsChanged` once the identity may no longer read all of it.
    pub fn check(&mut self) -> Result<()>;
}
```

`DatabaseSource::with_identity` uses both. A host with its own `ReplicationSource`
calls them itself: `check` once after the slot was created and then before it hands
out each event.

**UP-23. Resolving.** Combine the requested predicate with all conditions by `AND`.
Replace each lookup by the keys for which it is true now. For user `ana`, the lookup
in §2.1 becomes `space IN (1)`. Fail if there are more than 1,000 keys. The identity
needs `SELECT` without a column list, since a subscription copies whole rows and
follows `ADD COLUMN`. To leave out columns, subscribe to a view. `AllTables` is
refused, because it would include future tables.

**UP-24. Validity.** `check` compares the version of the rights and, if anything was
committed since the last time, reads the rows of the lookups again. It fails if a
condition has changed or a key is gone. New keys do not matter: the subscription
continues with the old ones. To get more rows, create a new subscription.

A subscription whose rows enter and leave with a membership is possible through a
materialized view that joins the table with `members`, such as `tasks_by_user` in §7.
Its predicate `user_id = 'ana'` never changes.

## 10. Errors

| Error | Meaning | Host |
| --- | --- | --- |
| `AccessDenied { action, relation }` | The identity has some right to the relation but not this one, or the statement is not on the list | Report it |
| `RightsChanged(name)` | A prepared statement, stream, view or subscription was made with other rights | Prepare or create it again. This may then be refused. |

Missing and hidden relations and columns use the existing errors for missing ones.
Invalid `GRANT` statements use `SqlParse` and `SqlPlan`.

## 11. Implementation notes

| Change | Place |
| --- | --- |
| Rights in memory, UP-7, conditions, error conversion | New `src/rights/` |
| System table | `TableId` in `src/types.rs`, next to `POSITIONS` |
| `creator` of tables and views | `TableCatalogEntry`, `ViewCatalogEntry` and `OrdinaryViewEntry` in `src/page/meta.rs` |
| `GRANT`, `REVOKE`, `SHOW GRANTS` | `src/sql/binder/preprocess.rs`, next to the trigger statements |
| Relations as an identity sees them | `bind_relation` in `src/sql/binder/scope.rs`, as the lowest level of a view chain in `view_dml.rs` |
| Marked filters and semi-joins | `src/sql/ir/`, `src/sql/opt/rewrite.rs`, `src/sql/opt/join_order.rs` |
| Checks of written rows | `src/db/txn.rs`, `src/ingest/` |
| Version of the rights | `PreparedStamps` in `src/sql/executor.rs` |
| `--user` and `--app` for trying it out | `src/bin/fdb-sql.rs` |

Catalog entries and the new table count as format V1, following the
[compatibility policy](../AGENTS.md). Existing databases must be recreated.
Update `docs/STORAGE_FORMAT.md`, `docs/SQL.md` and `docs/ERRORS.md`.

## 12. Delivery and acceptance tests

The main test is a **comparison of two databases**. Create random tables, rights and
an identity. Copy the database, then change values, rows and relations in the copy
that this identity cannot read. Every random statement must return the same result or
the same error in both. The only exceptions are those in §13. Run it on every
milestone with the statements that the milestone adds.

| Milestone | Required observations |
| --- | --- |
| **M1. Rights and reading** (§3–5, 8 without UP-22) | §2.1 for `SELECT`. The comparison with expressions that can fail, joins, subqueries, windows, set operations and recursion, with and without the optimizer. The two queries of UP-11 give the same kind of result. Every statement type is allowed or refused as in UP-9. Rights survive a crash at each step of UP-21. A condition that no longer binds grants nothing. |
| **M2. Z-sets** (UP-13 to 15, 17) | §2.1 for Z-sets. Several identities in one transaction, including a change of role between two calls. For random deltas, a model that checks each row by hand agrees. `check_zset` returns what `apply_zset` then returns and changes nothing. |
| **M3. Views** (§7, UP-22) | Published ordinary and materialized views, nested and with writes. Changes in `members` add and remove rows of a materialized view. Each kind of revocation makes the view unreadable before `REVOKE` returns, also with open streams, slots and dependent views, and after a crash. |
| **M4. SQL writes and own tables** (UP-16, UP-8) | §2.1 as SQL. `RETURNING`, `ON CONFLICT` and `MERGE` with hidden rows. DDL by creators and by others. The results of SQL and of the equivalent Z-set agree. |
| **M5. Subscriptions** (§9) | The copy equals what a `SELECT` of the identity returns at the same commit. Removing the member or the right ends it before the next event. A race between creating the slot and losing the right never delivers a row. |
| **M6. Cost** | Measure a primary key `SELECT`, a Z-set of one row, and a commit with one filter view: without an identity, with a condition and with a lookup. An unrestricted session must not become measurably slower. Report results before setting other targets. |

FRT needs M1 to M3 for its first step. Each milestone includes its documentation and
passes `cargo test --locked --all-targets`, Clippy and the formatting check. M1 to M3
also run the release concurrency suite. Run the tests on a local file system.

## 13. Limits and known risks

**Not in V1:** passwords, rights granted by callers, groups other than `USERS`,
temporary tables and triggers created by callers, masked column values, limits on
time, memory or storage, and subscriptions whose rows follow the rights. The host sets
the memory limit and threads of a session, and cancels queries that take too long.

**What a caller can still find out**

- **That a key exists.** Inserting a key that a hidden row has must fail. If keys
  carry meaning, start them with a column that the caller's condition fixes.
- **That a name is taken**, when creating a table or view.
- **How much work a query causes**, from its duration, memory errors or a commit
  that fails because of someone else's synchronous view. Secrets that a hostile caller
  must not learn belong in another database, run by another process.

**Known risks**

- **One line of defence.** A mistake in one path exposes hidden data. That is why UP-9
  is a list, checks are in few places, and M1 starts with the comparison test.
- **Concurrent changes of a role.** Under snapshot isolation, a transaction that began
  before a member was removed can still commit with the old role. This equals the order
  in which it ran first. A host that needs a strict order runs such changes one after
  the other.
- **Published views.** A view created by an app shows its rows to every caller with a
  right to it, whatever that caller may read in the tables. The host should show this
  when it grants the right.
- **Every change of rights** invalidates the prepared statements of all identities.
  That is simple and safe, but slow if rights change often. Memberships are not
  affected, because they are rows.

## Appendix A: requirements of FRT

| Requirement | Here |
| --- | --- |
| P1 One user and optionally an app | §4, UP-7 |
| P2 Rights for tables and columns | UP-2. Whether an app may send its own queries is decided by the host. |
| P3 Row conditions | UP-5, UP-13 |
| P4 Every way in is checked | UP-9, UP-14, UP-15, §9 |
| P5 Hidden data does not show | UP-10 to UP-12 |
| P6 Losing a right takes effect at once | UP-21, UP-22, UP-24 |
| P7 Conditions that look into another table | UP-6 |
| P8 The name belongs to the call | §4 |
| P9 Views contain what their creator may read | UP-18, UP-19 |
| P10 Tables have a creator who can change the schema | UP-8, UP-9 |
| P11 Subscriptions in the name of a user | §9 |
| P12 Subscriptions that follow the rights | Not in V1. A materialized view does the same (UP-24). |
| P13 Checking a change without making it | UP-17 |
