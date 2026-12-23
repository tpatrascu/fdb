# Specification for users and permissions

**Status** — Proposed V1 extension, based on `5865624` and on
[Z-set ingestion](zset_ingestion.md) as specified. Rights can be stored and
limit what a session or a subscription with a user reads and writes. The
[results](../plans/user_permissions_results.md) contain the measured costs.

**Scope** — Limit what each app can read and change when several apps share one
database. A **user** in fdb stands for a program, such as an app or a plugin,
**never for a person**. The program that opens the database is the **host**. It
creates the users, knows which app is calling, and passes the app's SQL text and
Z-sets on to fdb.

The first host is the store process of the
[FRT runtime](../../frt/specs/frt_design_v1.md#122-what-the-design-needs-from-users-and-permissions),
whose apps may be hostile. [Appendix A](#appendix-a-requirements-of-frt) maps its
requirements to this document.

## 1. Decisions

| # | Question | Decision | Origin |
| --- | --- | --- | --- |
| D1 | What is a user? | An app. fdb knows nothing about people. If a host has data of several people, what each of them may do is ordinary data and the task of the host (§2.2). | FRT |
| D2 | Where is the boundary? | Between the host and the apps whose SQL and Z-sets it runs. Code of the host is trusted: whoever holds an `Arc<Database>`, an `SqlSession` or the files can do everything. | FRT |
| D3 | Who says which user is calling? | The host sets it on the session. There is no login or password, and SQL cannot change it. | FRT |
| D4 | Are users registered? | Yes, with `CREATE USER` when an app is installed. A misspelled name is then an error, and an app installed later under the same name inherits nothing. | Proposed |
| D5 | How are rows limited? | By a `WHERE` clause of `GRANT` over the columns of the row. There is one right per user, relation and action, so no rule is needed for combining several. | Proposed |
| D6 | What does a user see of hidden things? | Hidden relations and columns look as if they did not exist. | FRT |
| D7 | What happens to a write that is not allowed? | The statement fails. It never skips rows silently. | Proposed |
| D8 | With whose rights does a view run? | Those of its creator. Others need only a right to the view. | FRT |
| D9 | When does a change of rights take effect? | At once. Materialized views that depend on it are dropped. | Proposed |
| D10 | Which statements can a user run? | Those on a list (UP-8). Everything else is refused, also statements added later. | Proposed |

## 2. Overview

```mermaid
flowchart LR
    C1["App 'tasks_app'<br/>SQL text, Z-sets"] --> H
    C2["App 'reports'"] --> H
    subgraph process["Trusted process"]
        H["Host<br/>knows which app is calling"] -- "user + call" --> S["SqlSession"]
        S --> R["Rights of the user"]
        R --> E["Binder, optimizer,<br/>row writes"]
    end
```

A session without a user is unrestricted, as every session is today. For a
session with a user, each table and view behaves like an
[updatable view](update_views.md) that shows only the columns and rows this user
may read. Most of the machinery for that exists: views are already expanded while
binding, and [ZI-10](zset_ingestion.md#35-views-as-targets) already keeps the
values of hidden columns.

### 2.1 Example

```sql
CREATE TABLE members (
    space  BIGINT,
    person VARCHAR,
    role   VARCHAR NOT NULL,
    PRIMARY KEY (space, person)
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

-- The main app may do everything with tasks.
CREATE USER tasks_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON tasks TO tasks_app;

-- A plugin sees some columns of the open tasks in space 1 and can tick them off.
CREATE USER reports;
GRANT SELECT (space, id, title, done), UPDATE (done) ON tasks TO reports
    WHERE space = 1 AND NOT archived;
```

| User | Call | Result |
| --- | --- | --- |
| `tasks_app` | `SELECT * FROM tasks` | All three tasks with all columns |
| `reports` | `SELECT * FROM tasks` | `(1, 1, 'Paint', FALSE)` |
| `reports` | `SELECT price FROM tasks` | Unknown column `price` |
| `reports` | `SELECT * FROM members` | Table not found |
| `reports` | Z-set `-(1, 1, 'Paint', FALSE) +(1, 1, 'Paint', TRUE)` | Applied. `price` stays 50. |
| `reports` | The same with another `title` | `AccessDenied`. It may only change `done`. |
| `reports` | Z-set `-(1, 1, 'Paint', FALSE)` | `AccessDenied`. It may not delete. |
| None | Anything | Unrestricted |

### 2.2 People

Ana and Bob in this example are not users of the database. They are rows in
`members`, and fdb gives `role` no meaning. A host that acts for people checks
their roles itself, before it passes on a change. Several people who use the same
app on their own devices each have their own database, with a user for that app in
each.

This keeps two different things apart. The rights of an app belong to one database
and change when apps are installed or removed. The roles of people are data, change
in ordinary transactions, and can be replicated.

## 3. Users and rights

### 3.1 SQL

```text
CREATE USER name
DROP USER name
GRANT action [(column [, ...])] [, ...] ON relation TO user [WHERE condition]
GRANT { CREATE TABLE | CREATE VIEW } [, ...] ON DATABASE TO user
REVOKE { action [, ...] | ALL } ON relation FROM user
REVOKE { CREATE TABLE | CREATE VIEW } [, ...] ON DATABASE FROM user
SHOW USERS
SHOW GRANTS [ON relation | FOR user]

action:  SELECT | INSERT | UPDATE | DELETE
```

**UP-1. Users.** Names follow the rules for table names, in a namespace of their
own. Each user has an ID that is never used again. Rights and creators refer to the
ID, so a new user with an old name starts with nothing. A new user has no rights.

**UP-2. Relations and columns.** A relation is a permanent table, an ordinary view
or a materialized view. A column list is allowed for `SELECT`, `INSERT` and
`UPDATE`. Without a list, the right covers all columns, also those added later. A
materialized view accepts only `SELECT` in SQL, but `INSERT`, `UPDATE` and
`DELETE` can be granted for [Z-sets](zset_ingestion.md#35-views-as-targets).

**UP-3. One right per action.** A right belongs to a user, a relation and an
action. A later `GRANT` for the same three replaces it, with its columns and its
condition. A `REVOKE` of a right that does not exist succeeds.

**UP-4. Only the host changes users and rights.** All statements of this section
need an unrestricted session. Except for `SHOW`, they run outside explicit
transactions, like DDL. Installing an app needs several of them at once:

```rust
impl Database {
    /// Run CREATE USER, DROP USER, GRANT and REVOKE statements as one change.
    /// If one fails, none applies.
    pub fn change_rights(&self, statements: &[&str]) -> Result<()>;
}
```

### 3.2 Conditions

**UP-5. Form.** A condition applies to every action in its `GRANT`. It is a Boolean
expression over the columns of the relation and literals. Only `TRUE` admits a row,
as in `WHERE`. It may use columns that the user cannot read.

It must be deterministic and **must not be able to fail**: comparisons, `IN` lists,
`LIKE`, `IS NULL` and Boolean operators over matching types, but no arithmetic or
casts. Extend `is_infallible_pred` in [`rewrite.rs`](../src/sql/opt/rewrite.rs) by
`IN` lists and use it for this.

Subqueries are not allowed. If the rows that a user may read depend on another
table, the host creates a view with that lookup and grants `SELECT` on the view
instead of the table.

### 3.3 Which rights apply

**UP-6. Rule.** The creator of a relation has all rights to all its columns and
rows. Every other user has what was granted, and nothing else.

**UP-7. Creators.** Each table and view stores the ID of the user that created it.
Those created by an unrestricted session have none and belong to the host. Call this
field `creator`. The existing `owner` of [ZI-24](zset_ingestion.md#62-local-state)
is something else and marks replicated tables. The creator may also change the
schema of the relation and drop it, but not grant rights to it.

## 4. Sessions

```rust
impl SqlSession {
    /// Run all following calls as this user. `None` lifts every restriction.
    /// Allowed inside an open transaction. Fails with `UserNotFound`.
    pub fn set_user(&mut self, user: Option<&str>) -> Result<()>;
    pub fn user(&self) -> Option<&str>;

    /// Resolve a relation as this user sees it.
    pub fn ingest_target(&self, relation: &str) -> Result<IngestTarget>;
    /// `OwnedTransaction::apply_zset` in the current transaction, or in its own.
    pub fn apply_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>;
    /// Everything `apply_zset` checks, without writing (UP-16).
    pub fn check_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>;
}
```

If `set_user` fails, the session keeps its user. If the user is dropped, every
further call of the session fails with `UserNotFound`. In no case does an error make
a session unrestricted.

A prepared statement belongs to the user it was prepared with, or to the host. Running it
as somebody else fails with `RightsChanged`. Temporary tables of the host do not exist for
users.

The user belongs to the call and not to the transaction. A host can therefore store
its own records together with the change of an app:

```rust
session.execute("BEGIN")?;
session.set_user(Some("reports"))?;
session.apply_zset(&change)?;                // checked
session.set_user(None)?;
session.execute("INSERT INTO outbox ...")?;  // the host itself
session.execute("COMMIT")?;
```

Methods of `Database` and `OwnedTransaction` stay unrestricted. They are for the
host (D2).

**UP-8. Allowed statements.** With a user, a session accepts:

| Statement | Needs |
| --- | --- |
| `SELECT` | `SELECT` on each relation and column it names |
| `INSERT`, `UPDATE`, `DELETE`, `MERGE` | See §6 |
| `CREATE TABLE`, also `AS` and `SELECT INTO` | The right `CREATE TABLE` |
| `CREATE VIEW`, `CREATE MATERIALIZED VIEW` | The right `CREATE VIEW`, and the query must be allowed |
| `ALTER TABLE ... ADD COLUMN` and `RENAME`, `DROP TABLE`, `DROP VIEW`, `CREATE INDEX`, `DROP INDEX`, `TRUNCATE` | The user must be the creator of the relation |
| `BEGIN`, `COMMIT`, `ROLLBACK` | Nothing |
| `SHOW TABLES`, `SHOW INDEXES`, `DESCRIBE` | Nothing. They show only what the user may read. |

Everything else fails with `AccessDenied`. This includes `EXPLAIN`, because plans
and row counts reveal hidden rows, `SET` and `RESET`, because an app could raise the
limits that the host chose, temporary tables and triggers. Match the statement types
exhaustively, so that a new one does not compile until someone decides.

## 5. Reading

**UP-9. What a relation looks like.** Bind a relation as if it were
`SELECT <readable columns> FROM relation WHERE <condition>`. `SELECT *` returns the
readable columns. A hidden column fails like a missing one, and so does a relation to
which the user has no right at all. If the user has other rights but not `SELECT`,
reading fails with `AccessDenied`. `_row_id` does not exist for users, because its
gaps show how many hidden rows there are.

**UP-10. Hidden rows have no effect.** Every relation that is bound with the rights
of a user is a **boundary**. A table ends with the condition of the right. A view ends
with its whole definition, followed by the condition. An expression from outside that
can fail may only be evaluated on rows that come out of the boundary.

fdb violates this today. With the data from §2.1, a host could offer the tasks of `ana`
like this:

```sql
CREATE VIEW anas AS SELECT space, id, price FROM tasks t
    WHERE EXISTS (SELECT 1 FROM members m WHERE m.space = t.space AND m.person = 'ana');

SELECT id FROM anas WHERE 1 / (price - 777) >= -1000;  -- division by zero
SELECT id FROM anas WHERE 1 / (price - 778) >= -1000;  -- 1, 2
```

The first query fails only because a row that the view leaves out contains 777. An app
could find any hidden value by guessing. There were two causes, described with all
affected kinds of views in a [bug report](../review/b01b069/FILTER_ORDER_BUG.md):

- `pushdown_predicates` moves conditions below joins and groupings, even if they can
  fail.
- `compact_scan_filters` changed the order if there were more than 16 conditions. This
  also affected plain filters, and therefore the conditions of rights. It is fixed.

Mark the boundaries in the plan. Only predicates that satisfy `is_infallible_pred`
may move into them, and no join from outside may be ordered inside them.

**UP-11. Errors.** What a session with a user returns must not mention anything the
user cannot read. Convert errors in one function with an exhaustive match:

| Error | For a user |
| --- | --- |
| `UniqueViolation` | Names the index only if all its columns are readable |
| `NotNullViolation` on a hidden column | `AccessDenied` for `INSERT` |
| `WriteConflict` and others with a row ID | Without the row ID |
| `IngestConflict` | As in [ZI-14](zset_ingestion.md#36-conflicts): only what the relation shows |
| Dependent relations, for example on `DROP` | Names only relations that the user can read |
| Storage, corruption and internal errors | A general message |

The session keeps the original in `SqlSession::last_original_error()` for the log of
the host. Values such as `last_exec_stats` are also meant for the host only.

## 6. Writing

**UP-12. Conditions per action.** For each written row, check the complete base rows:

| Action | Old row | New row | Columns |
| --- | --- | --- | --- |
| Insert | — | Meets the `INSERT` condition | Those without the right hold their defaults |
| Update | Meets `SELECT` and `UPDATE` | Meets `UPDATE` | Only those with the right differ |
| Delete | Meets `SELECT` and `DELETE` | — | — |

A new row must also meet the `SELECT` condition, so that no user can write a row that
it then cannot see. The exception is a user without any `SELECT` right to the
relation. It can still insert, like into a letter box.

**Views limit writes as well.** For a session with a user, a new row must also pass the
filters of every view it is written through, as if each had `WITH CASCADED CHECK
OPTION`. Otherwise a user with a right to a view of space 1 could insert a row into
space 2. [ZI-11](zset_ingestion.md#35-views-as-targets) already requires this for
Z-sets.

A readable row that fails the condition of its action makes the whole statement fail
with `AccessDenied` (D7). Rows that the user cannot read are not found and therefore
never touched.

**UP-13. Where to check.** Check in the row writes of `TxnState`, like ZI-24, so that
SQL, Z-sets and writes through views all pass the same place. Also check columns and
missing rights in the binder, to fail before anything is read.

**UP-14. Z-sets.** A target resolved with a user has only the readable columns.
[ZI-9 to ZI-12](zset_ingestion.md#35-views-as-targets) apply as if it were a view with
this projection and filter. It follows that the user needs `SELECT`, and that the
readable columns must include the primary key, or a unique index over `NOT NULL`
columns, or all columns. In addition:

- An update needs the `UPDATE` right only for columns whose value differs.
- A changed key is a delete and an insert, needs both rights, and resets hidden
  columns to their defaults, as ZI-10 says.
- A target belongs to the user it was resolved with. With another one, or after a
  change of rights, `apply_zset` fails with `IngestTargetInvalid`.

**UP-15. SQL.** Every column that a statement reads, also in `WHERE`, `SET` and
`RETURNING`, needs `SELECT`. `UPDATE` needs the right for all columns in `SET`, even
if the value stays the same. `INSERT` can only name columns with the `INSERT` right.
`ON CONFLICT DO UPDATE` and `MERGE` need the rights of all actions they contain. If a
hidden row causes the conflict, `ON CONFLICT` fails with `UniqueViolation`.

**UP-16. Checking only.** `check_zset` performs all steps of `apply_zset` up to the
first write and returns the same counts or errors. It also accepts tables that a
subscription owns. A host needs this if the change itself is made in another
database.

## 7. Views

**UP-17. Rights of the creator.** A view reads and writes its base relations with the
rights of its creator. If an unrestricted session created it, that means without
restrictions, as today. Other users need a right to the view only. This is how one app
can publish data without giving access to its tables.

**Ordinary views** use the rights that the creator has at the time of the call. If
the creator has lost a column that the view needs, every use fails with
`RightsChanged`. Triggers can only be created by unrestricted sessions and run
without restrictions, so a host can use them to offer one precisely defined change.

**UP-18. Materialized views** store rows that the creator could read when the view was
created. Bind the definition with the creator's rights, whose conditions become
filters. A user who may read the view sees all of it, unless their own right to the
view has a condition.

## 8. Changing rights

**UP-19. Storage.** Users and rights are rows of a hidden system table with a fixed
ID, like the [positions](../src/ingest/positions.rs) of ingest streams. The catalog
must fit on one page, which many rights with conditions would fill. Conditions are
stored as SQL text and are bound again when the database opens. A right follows a
renamed relation, whose old name then acts as an alias in the condition. Dropping the
relation removes its rights, and a new one with the same name starts without any.

fdb keeps all users and rights in memory in one immutable object with a version
number. **If a condition cannot be bound, the right grants nothing.** `SHOW GRANTS`
reports that.

**UP-20. Effect.** `change_rights` and the single statements proceed in this order:

1. Bind all conditions. Reject the whole change if one is invalid.
2. Write the rows in one transaction and sync the WAL.
3. Replace the rights in memory and increment the version.
4. Drop the materialized views that depend on the change (UP-21).

After step 3, every new call uses the new rights, also in a transaction that is
already open. Prepared statements of users fail with `RightsChanged` and must be
prepared again. Streams check the version for each batch, next to the
[stamps](../src/sql/executor.rs) they check already. A write that is running
finishes. What a transaction has already written stays valid, and it can commit.

**UP-21. Materialized views.** Store with each view a hash of all rights of its
creator that it was built with. If the hash differs after a change, the stored rows
may contain too much. Then make the view unreadable, and drop it together with the
views that depend on it and their slots. Readers of its changes fail with
`RightsChanged`. Views created by unrestricted sessions never depend on rights.

A revocation is never refused because of a dependent view. The view is only a result
and can be created again. After a crash between steps 2 and 4, the comparison runs
again when the database opens, before it accepts calls.

**UP-22. Dropping a user** removes its rights and the views it created. The views
cannot stay, because without a creator they would run unrestricted. If a view of
somebody else depends on one of them, `DROP USER` fails and names it. To shut out an
app without waiting for that, revoke its rights first. A view whose creator does not
exist is unreadable, and is dropped when the database opens after a crash.

Tables that the user created stay with their data and belong to the host from then on.

## 9. Subscriptions

A host can fill a second database with exactly what one app may read, for example for
heavy reports. A [slot](../docs/CDC.md) has one fixed predicate. So the rights are
added to it once, and the subscription ends when they change.

```rust
impl Database {
    /// Add the rights of `user` to `scope`, or refuse it.
    pub fn restrict_scope(
        self: &Arc<Self>, user: &str, scope: &ReplicationScope,
    ) -> Result<RestrictedScope>;
    /// The rights that a slot was created with. Fails with `RightsChanged` if the user has
    /// other rights now.
    pub fn slot_rights(self: &Arc<Self>, user: &str, slot: &CdcSlot) -> Result<SlotRights>;
}
impl RestrictedScope {
    /// The scope to create the slot with.
    pub fn scope(&self) -> &ReplicationScope;
    /// Fails with `RightsChanged` once the rights that were added have changed.
    pub fn check(&self) -> Result<()>;
}
impl SlotRights {
    /// The same for the relations that the slot really has.
    pub fn check(&self) -> Result<()>;
}
```

`DatabaseSource::with_user` uses them. A host with its own `ReplicationSource` calls them
itself: `slot_rights` after the slot was created and after a restart, and then
`SlotRights::check` for each event, between reading it and handing it out. A scope has
names, which can belong to other tables by the time the slot is created. The slot has IDs.

**UP-23. Rules.** Combine the requested predicate with the condition by `AND`. The user
needs `SELECT` without a column list, since a subscription copies whole rows and
follows `ADD COLUMN`. To leave out columns, subscribe to a view. `AllTables` is
refused, because it would include future tables. The predicate must not see hidden rows,
because it can fail (UP-10). Dropping a relation removes its rights, so it ends the
subscription too.

Subscriptions of the host itself are not restricted. A host that sends rows to other
devices chooses the predicate itself, such as `space = 1`, and decides who receives
them.

## 10. Errors

| Error | Meaning | Host |
| --- | --- | --- |
| `AccessDenied { action, relation }` | The user has some right to the relation but not this one, or the statement is not on the list | Report it |
| `RightsChanged(name)` | A prepared statement, stream, view or subscription was made with other rights | Prepare or create it again. This may then be refused. |
| `UserNotFound(name)` | The user does not exist or was dropped | Close the session |

Missing and hidden relations and columns use the existing errors for missing ones.
Invalid statements of §3.1 use `SqlParse` and `SqlPlan`.

## 11. Implementation notes

| Change | Place |
| --- | --- |
| Users and rights in memory, conditions, error conversion | New `src/rights/` |
| System table | `TableId` in `src/types.rs`, next to `POSITIONS` |
| `creator` of tables and views | `TableCatalogEntry`, `ViewCatalogEntry` and `OrdinaryViewEntry` in `src/page/meta.rs` |
| The statements of §3.1 | `src/sql/binder/preprocess.rs`, next to the trigger statements |
| Relations as a user sees them | `bind_relation` in `src/sql/binder/scope.rs`, as the lowest level of a view chain in `view_dml.rs` |
| Boundaries in the plan | `src/sql/ir/`, `src/sql/opt/rewrite.rs`, `src/sql/opt/join_order.rs` |
| Checks of written rows | `src/db/txn.rs`, `src/ingest/` |
| Version of the rights | `PreparedStamps` in `src/sql/executor.rs` |
| `--user` for trying it out | `src/bin/fdb-sql.rs` |

Catalog entries and the new table count as format V1, following the
[compatibility policy](../AGENTS.md). Existing databases must be recreated.
Update `docs/STORAGE_FORMAT.md`, `docs/SQL.md` and `docs/ERRORS.md`.

## 12. Delivery and acceptance tests

The main test is a **comparison of two databases**. Create random tables, views and
rights for a user. Copy the database, then change values, rows and relations in the
copy that this user cannot read. Every random statement must return the same result or
the same error in both. The only exceptions are those in §13. Run it on every
milestone with the statements that the milestone adds.

| Milestone | Required observations |
| --- | --- |
| **M1. Users, rights and reading** (§3–5, UP-19, 20 and 22) | §2.1 for `SELECT`. The comparison with expressions that can fail, joins, subqueries, windows, set operations and recursion, with and without the optimizer. It includes views of the host with lookups, joins and `HAVING`, and queries with more than 16 conditions. The two queries of UP-10 give the same kind of result. Every statement type is allowed or refused as in UP-8. A user created again under the same name has no rights. Rights survive a crash at each step of UP-20. A condition that no longer binds grants nothing. |
| **M2. Z-sets** (UP-12 to 14, 16) | §2.1 for Z-sets. Changes of an app and of the host in one transaction. For random deltas, a model that checks each row by hand agrees. `check_zset` returns what `apply_zset` then returns and changes nothing. |
| **M3. Views** (§7, UP-21) | Published ordinary and materialized views, nested and with writes. Each kind of revocation makes the view unreadable before `REVOKE` returns, also with open streams, slots and dependent views, and after a crash. `DROP USER` with own views, tables and views of others. |
| **M4. SQL writes and own tables** (UP-15, UP-7) | §2.1 as SQL. `RETURNING`, `ON CONFLICT` and `MERGE` with hidden rows. Writes through views without a check option that would leave the view fail. DDL by creators and by others. The results of SQL and of the equivalent Z-set agree. |
| **M5. Subscriptions** (§9) | The copy equals what a `SELECT` of the user returns at the same commit. Revoking the right ends it before the next event. A race between creating the slot and losing the right never delivers a row. |
| **M6. Cost** | Measure a primary key `SELECT`, a Z-set of one row, and a commit with one filter view: without a user, with a user, and with a condition. An unrestricted session must not become measurably slower. Report results before setting other targets. |

FRT needs M1 to M3 for its first step. Each milestone includes its documentation and
passes `cargo test --locked --all-targets`, Clippy and the formatting check. M1 to M3
also run the release concurrency suite. Run the tests on a local file system.

## 13. Limits and known risks

**Not in V1:** people, passwords, groups, rights granted by users, conditions that look
into other tables, temporary tables and triggers created by users, masked column
values, and limits on time, memory or storage. The host sets the memory limit and
threads of a session, and cancels queries that take too long.

**What an app can still find out**

- **That a key exists.** Inserting a key that a hidden row has must fail. If keys
  carry meaning, start them with a column that the condition of the right fixes.
- **That a name is taken**, when creating a table or view.
- **How much work a query causes**, from its duration, memory errors or a commit
  that fails because of someone else's synchronous view. Secrets that a hostile app
  must not learn belong in another database, run by another process.

**Known risks**

- **One line of defence.** A mistake in one path exposes hidden data. That is why UP-8
  is a list, checks are in few places, and M1 starts with the comparison test.
- **Published views.** A view created by an app shows its rows to every user with a
  right to it, whatever that user may read in the tables. The host should show this
  when it grants the right.
- **Writing can show more.** If an app may write a column that the filter of a view checks and
  may read the view, it can bring other rows into it. Every right alone is respected.
- **Synchronous views of an app** are part of the commits of everybody. If the expression of
  such a view fails for a new row, the commit fails. `CREATE VIEW` is only for apps that may
  do that.
- **Every change of rights** invalidates the prepared statements of all users. That is
  simple and safe, and rights change only when apps are installed, changed or removed.

## Appendix A: requirements of FRT

| Requirement | Here |
| --- | --- |
| P1 A user stands for an app, and the host sets it | §2.2, §4, UP-1 |
| P2 Rights for tables and columns | UP-2. Whether an app may send its own queries is decided by the host. |
| P3 Row conditions | UP-5, UP-12 |
| P4 Every way in is checked | UP-8, UP-13, UP-14, §9 |
| P5 Hidden data does not show | UP-9 to UP-11 |
| P6 Losing a right takes effect at once | UP-20, UP-21, §9 |
| P7 The user belongs to the call | §4 |
| P8 Views contain what their creator may read | UP-17, UP-18 |
| P9 Tables have a creator who can change the schema | UP-7, UP-8 |
| P10 Subscriptions with the rights of an app | §9 |
| P11 Checking a change without making it | UP-16 |
