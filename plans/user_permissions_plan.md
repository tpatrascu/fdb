# Implementation plan for users and permissions

- **Specification** — [Users and permissions](../specs/users_permissions.md), UP-1 through UP-23
- **Bug report** — [Filters run in the wrong order](../review/b01b069/FILTER_ORDER_BUG.md), F-01 and F-02
- **Starting point** — `dc7b1a1`. Begin after Z8 of the [Z-set plan](zset_ingestion_plan.md), which changes some of the same files.
- **Results** — Record them in `user_permissions_results.md` in this directory

## 1. Phases

| Phase | Spec milestone | Deliverable | Requirements | Depends on |
| --- | --- | --- | --- | --- |
| U1 | M1 | Conditions run in the right order | UP-10, F-01, F-02 | — |
| U2 | M1 | Users and rights can be stored and changed. All format changes | UP-1–5, 19, 20, part of 7 and 22 | — |
| U3 | M1 | Sessions with a user, reading | UP-6, 8, 9, 11 | U1, U2 |
| U4 | M2 | Checked Z-sets | UP-12–14, 16 | U3 |
| U5 | M3 | Views created by users, revocation, `DROP USER` | UP-17, 18, 21, 22 | U4 |
| U6 | M4 | SQL writes and own tables | UP-7, 15 | U5 |
| U7 | M5 | Subscriptions with the rights of a user | UP-23 | U5 |
| U8 | M6 | Costs, documentation and release checks | §12, §13 | U6, U7 |

[FRT](../../frt/specs/frt_design_v1.md) needs U1–U5 for its first step. U1 and U2 are
done, see the [results](user_permissions_results.md). Each phase leaves the full test suite
passing and can be one commit.

**A statement stays refused until the phase that checks it.** After U3, a session with a
user can only read. U4 adds Z-sets, U5 adds views, U6 adds the rest. No commit in between
has a gap that a later one closes.

The decision most worth checking early is what boundaries do to query plans (U1). If
joins between tables with rights become slow, the approach has to change before anything
builds on it.

## 2. What the code imposes

These facts were checked at `dc7b1a1` and shape the steps below.

| Fact | Consequence |
| --- | --- |
| The binder finds relations for reading through [`RelationCatalog`](../src/sql/binder/catalog.rs). DML targets, DDL, `SHOW` and `DESCRIBE` ask the `Database` directly. | Reading has one place for rights. The other places need a review one by one (U3, U6). |
| `PointGet` and point updates need `_row_id`, which users do not have. | These fast paths need no checks of their own. |
| [`TxnState::update` and `delete`](../src/db/txn.rs) return the old row only if CDC records the table. | They must always return it while a user is writing (U4). |
| [`act_as`](../src/db/subscriptions.rs) already marks a transaction for one kind of writer. | The checks for a user work the same way, but per call. |
| A prepared statement is tied to its database, but to its session only if it uses temporary tables. | It must also be tied to its user. Otherwise a statement of the host could run for an app. The specification was corrected while writing this plan. |
| A stream borrows its `SqlSession`. `set_user` takes `&mut self`. | The user cannot change while a stream is open. The compiler ensures it. |
| Definitions of materialized views are [bound again on open](../src/db/view_recovery.rs). | Rights must be loaded before `recover_views`, and compared before binding. |
| Checkpoints and durable slots compare the encoding of `ViewCatalogEntry`. | Creator and hash of a materialized view go into a map of their own, like `view_ttl`. |
| [`take_permanent_id`](../src/db/catalog.rs) stops at `TableId::POSITIONS`. | A second system table needs the next lower ID as the limit. |
| `bind_cdc_predicate` in [`preprocess.rs`](../src/sql/binder/preprocess.rs) already binds one Boolean expression over the columns of a table. | Conditions can share it. Only the check for errors is new. |
| Many optimizer passes ignore unknown nodes with `_ =>`. | The compiler does not find the passes that a new node affects. Review each one (U1). |
| [`is_temporary`](../src/ingest/retry.rs) lists all errors without a wildcard. | The same pattern fits UP-11. |

## 3. U1 — Conditions run in the right order

**Done.** Decisions, measurements and what U3 should know are in the
[results](user_permissions_results.md).

1. **F-01. Done.** `compact_scan_filters` is removed, so conditions on a table keep their
   written order, as described in the report.
2. Let `is_infallible_pred` accept `IN` lists of literals (UP-5).
3. **F-02.** Add `RelNode::Boundary { input }`. The binder marks a relation, the lowering
   to the plan emits the node. `pushdown_predicates` moves a condition into it only if it
   cannot fail. For all other passes, the content is closed: no join order, subquery or
   multiway join across it. Column pruning still works.
4. **Remove needless boundaries** before join ordering. If one contains only filters and
   projections of a single scan, the order within the scan is enough. This keeps index
   joins and join ordering for tables with rights, which is the normal case. *The scan must
   have taken over all filters first, see the results.*
5. Go through every `match` on `RelNode` in `src/sql/opt/`, `src/sql/ir/` and the
   [planner](../src/sql/planner.rs) and note the decision for each.
6. **Done.** State in [`docs/SQL.md`](../docs/SQL.md) that ordinary queries have no fixed order
   across joins and subqueries.

Until U3, only a test switch marks relations. It treats every ordinary view as a boundary.

**Exit check.** All tests that the bug report lists. With the switch on, run every kind of
view of the report with a value that exists only in a hidden row and with one that does
not exist: both give the same result. Repeat this for conditions in `WHERE`, `ON`,
`HAVING` and the select list, for each kind of physical join with the view on either side,
and with 0, 14, 15 and 40 more conditions. With the switch off, no plan in the optimizer
tests changes, except for F-01. Compare the times of a two-table index join over views
with plain filters with the switch on and off, and record them.

## 4. U2 — Users and rights

**Done.** Differences from these steps and what U3 should know are in the
[results](user_permissions_results.md).

Create `src/rights/` with `mod.rs` (rights in memory), `store.rs` (loading and changing)
and `condition.rs`.

1. Parse the statements of §3.1 of the specification in `try_parse_custom_statement`. They
   need a session without a user, and outside a transaction unless they are `SHOW`.
2. Add `TableId::RIGHTS`, directly below `POSITIONS`. Extend `is_system` and the limit in
   `take_permanent_id`, and review each use of `POSITIONS`. The existing exclusion from
   names, CDC and public methods then applies.
3. Store three kinds of rows: users, rights and **one counter for the next user ID**.
   Without the counter, the ID of a dropped user could be used again. A right stores its
   columns by position, since tables only grow at the end, and the name that the relation
   had when the condition was written.
4. Bind conditions with a function shared with `bind_cdc_predicate`. Lower them as the
   planner does and check them with `is_infallible_pred`, so that there is only one
   definition of an expression that cannot fail.
5. Make all format changes now, so that databases must be recreated only once:

   | Change | Place |
   | --- | --- |
   | `creator` of a table | `TableCatalogEntry`. Raise `MIN_ENCODED_TABLE_ENTRY_LEN`. Required argument of `TableHandle::new`, like the owner. |
   | `creator` of an ordinary view | `OrdinaryViewEntry` |
   | Creator and hash of a materialized view | New map in `CatalogData`, next to `view_ttl` |
   | The system table | Created on first use, like the positions |

6. Keep all rights in one `Arc<Rights>` with a version. Implement `change_rights` in the
   order of UP-20. Single statements call it with one element.
7. Load the rights in [`Database::open`](../src/db/mod.rs) after `validate_ordinary_views`
   and before `recover_views`. A condition that cannot be bound grants nothing. Remove
   rights to relations that no longer exist. This is safe, because IDs are not reused.
8. Remove the rights to a relation after it was dropped. A crash in between is covered by
   step 7.
9. Show users and rights in `pax-inspect`. Update
   [the format reference](../docs/STORAGE_FORMAT.md).

`DROP USER` can only delete rights so far, because users cannot create anything yet.

**Exit check.** New `tests/permission_tests.rs`. Every form of the statements, replacing
and revoking rights, 1,000 rights with long conditions, and all of UP-5: each kind of
expression that can fail is refused. Crash at every step of UP-20. After the restart,
either all or none of a `change_rights` call applies. Damage rows of the system table:
the database opens, and the right grants nothing. Rename a relation, drop it and create it
again. Drop the user with the highest ID, reopen, and create a new one: it has a new ID.
A CDC slot for `AllTables` sees nothing of all this.

## 5. U3 — Sessions and reading

**Done.** Differences from these steps and what U4 should know are in the
[results](user_permissions_results.md).

1. Add `set_user`, `user` and `last_original_error` to `SqlSession`. Put the user and the
   rights at the start of the call into `SessionCatalog`. Ignore temporary tables of the
   host while a user is set, also for names.
2. In `bind_relation`, bind a table or materialized view as a derived relation with the
   readable columns and the condition, marked as a boundary. An ordinary view gets the
   same on top of its definition. Report hidden relations as `TableNotFound`. Leave out
   `_row_id`.
3. Decide in one function with a `match` on `BoundStatement` without a wildcard. In this
   phase it accepts `SELECT`, `BEGIN`, `COMMIT`, `ROLLBACK`, `SHOW TABLES`,
   `SHOW INDEXES` and `DESCRIBE`. Everything else is `AccessDenied`.
4. Add the user and the version of the rights to `PreparedStamps`. This covers prepared
   statements, statements prepared by somebody else, and open streams.
5. Filter `SHOW` and `DESCRIBE`. Review every direct use of the `Database` in `src/sql`
   and record for each why it is safe.
6. Convert errors in one function, `src/rights/errors.rs`, without a wildcard. Every public
   method of the session and `SqlBatchStream::next_batch` must pass through it. Errors
   that carry names of other relations in free text need a typed variant first.
7. Add `--user` to `fdb-sql`.

**Build the comparison of two databases first** (§12 of the specification), before the
steps above. It creates random tables, views, rights and statements from a seed, changes
in a copy what the user cannot read, and compares results and errors. Later phases add
their statements to it. Without any rights code it must fail, which shows that it finds
leaks.

**Exit check.** All of M1. The comparison passes for 100,000 random statements with and
without the optimizer. A list in the test names every variant of `BoundStatement` and
`Error` with its expected treatment. Every public method of `SqlSession` was called with a
user. Revoke a right between preparing and executing, and between two batches of a stream.

## 6. U4 — Z-sets

**Done.** Differences from these steps and what U5 should know are in the
[results](user_permissions_results.md#11-u4--z-sets-of-a-user).

1. Add `src/rights/policy.rs`. A **write policy** says for one table which rows and columns
   a call may insert, update and delete, in terms of the table's own columns. It is built
   when the target is resolved.
2. Let a transaction carry the policies of the current call. While they are set,
   `TxnState::insert`, `update` and `delete` check every row, and **a table without a
   policy is refused**. Remove them at the end of the call, also after an error. Always
   return the old row while they are set.
3. Let [`ViewMapping`](../src/sql/binder/view_dml.rs) treat a right as one more level with a
   projection and a filter. Checking the effect (ZI-11), hidden columns (ZI-10) and
   conflicts that show only visible columns (ZI-14) then apply without new code.
4. Add `ingest_target`, `apply_zset` and `check_zset` to the session. Record the user and
   the version of the rights in the target.
5. Split `apply_checked` before the first write. `check_zset` stops there and calls the same
   policy functions for the planned rows. It skips only the check for replicated tables.

**Exit check.** All of M2. A simple model in the test decides for each row of a random delta
whether it is allowed. It must agree with `apply_zset` and `check_zset` in all cases, for
tables, ordinary views and materialized views. Mix calls by two users and the host in one
transaction, and let a call fail in the middle: the next call by the host is not
restricted, and the next by the user is. Remove the check in the binder in a separate copy
of the code: the check in `TxnState` must still refuse every forbidden write.

## 7. U5 — Views and revocation

**Done.** Differences from these steps and what U6 should know are in the
[results](user_permissions_results.md#14-u5--views-and-revocation).

1. Allow `CREATE VIEW`, `CREATE MATERIALIZED VIEW` and dropping them by their creator.
   Store the creator.
2. In `expand_view`, bind the definition with the current rights of its creator. Return
   `RightsChanged` if it no longer binds.
3. Bind the definition of a materialized view with the creator's rights, also in
   `SavedCatalog`. Store the hash. On open, compare it **before** binding and drop the view
   if it differs.
4. **Creation and revocation at the same time.** Compare the version of the rights when the
   view is registered, while the catalog is locked. `change_rights` replaces the rights
   before it takes this lock to look for views. So either it finds the view, or the
   creation fails.
5. Drop dependent views: first make them unreadable, then remove them with their slots and
   the views above them. Use the code that drops views after their TTL. Their readers get
   `RightsChanged`.
6. Build the policy for a write through a view from the right to the view and the creator's
   rights to the table. Apply the filters of all levels, with or without a check option
   (UP-12). Suspend the policy while an `INSTEAD OF` trigger runs, and set it again after.
7. Complete `DROP USER` as in UP-22. On open, drop views whose creator does not exist.

**Exit check.** All of M3. Revoke each kind of right while the view is being read, streamed,
followed by a slot, refreshed by an async worker, and created. In the release concurrency
suite, one thread grants and revokes while others create, read and write. No reader may see
a row after `REVOKE` has returned. Crash at every step of UP-20 with dependent views. Drop a
user whose view is used by another one: it fails and changes nothing.

At this point FRT can start.

## 8. U6 — SQL writes and own tables

**Done.** Differences from these steps and what U7 should know are in the
[results](user_permissions_results.md#17-u6--sql-writes-and-own-tables).

1. Route `INSERT`, `UPDATE` and `DELETE` on a table through the code for views, with the
   right as the only level. The policy of U4 applies.
2. `ON CONFLICT`, `MERGE`, `UPDATE ... FROM` and `DELETE ... USING` do not accept views.
   There, remove hidden columns from the scope, add the condition to the scan of the
   target, and let the policy check the rows.
3. Check the columns in `SET`, `WHERE`, `RETURNING` and the column list while binding.
4. If a hidden row causes the conflict of `ON CONFLICT`, fail with `UniqueViolation`.
5. Allow `CREATE TABLE`, also `AS`, and DDL on own tables. Store the creator. Report
   dependent relations only if the user can read them.
6. Allow these statements in the function of U3.

**Exit check.** All of M4. The comparison of two databases now includes writes, and also
compares the tables afterwards. For random changes, SQL and the equivalent Z-set give the
same rows or both fail. Try every DDL statement as creator, as another user and as the host.

## 9. U7 — Subscriptions

**Done.** Differences from these steps and what U8 should know are in the
[results](user_permissions_results.md#20-u7--subscriptions).

1. Implement `restrict_scope`. Combine both conditions as text in parentheses. Bind the
   result once more, because a condition may use an older name of its table.
2. Implement `check` by comparing the user's right to each relation with the one that was
   added. Other changes of rights must not end the subscription.
3. Add `DatabaseSource::with_user`. Check after creating the slot and before every event.

**Exit check.** All of M5. For random rights, the copy equals a `SELECT` of the user at every
source commit. Revoke between every two calls to the source: no further row arrives.

## 10. U8 — Costs and release checks

**Done.** Measurements, findings and the list of public methods are in the
[results](user_permissions_results.md#23-u8--costs-and-release-checks).

1. Measure the cases of M6 with a small benchmark in `src/bin/`, against `dc7b1a1` for
   sessions without a user. Also measure a live view with a condition, and 100 users with 20
   rights each.
2. Extend the comparison to one million statements in release mode, and record the seeds.
3. Search for ways around the checks: list every public method that takes SQL, a relation
   name or a table ID, and note who may call it. Run a security review of the whole change.
   Fix what it finds and add a regression test for each finding.
4. Update the SQL, Rust API, errors, architecture, operations and storage documentation. The
   Rust API needs a complete example of a host with two users.
5. Mark F-01 and F-02 in the bug report as fixed.

## 11. Checks for every phase

The repository is on NFS, so keep build output and test databases on local disk:

```sh
export CARGO_TARGET_DIR=/var/tmp/fdb-rights/target TMPDIR=/var/tmp/fdb-rights/tmp
mkdir -p "$TMPDIR"
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests   # U2 to U5, U7
```

Print the seed of every random test, so that a failure can be repeated. For each check that
protects data, remove it once in a separate copy of the code and see a test fail. Delete
`/var/tmp/fdb-rights` after the last phase.

## 12. Main risks

| Risk | Where it shows | Response |
| --- | --- | --- |
| A path to the data is not checked | U3, U4 | Statements are refused by default, tables without a policy too. The comparison test looks for what nobody thought of. |
| Boundaries make joins slow | U1 measurements | Remove needless ones (step 4). If that is not enough, change the approach before U3. |
| An optimizer pass moves an expression across a boundary | U1, or any later optimizer change | The comparison test stays part of the normal suite. |
| An error message mentions something hidden | U3 | One function without a wildcard. The comparison includes errors. |
| A view is created while its right is revoked | U5 | Both compare the version under the catalog lock. |
| Checking each written row is slow | U4, U8 | Conditions are plain expressions over the row. Compile them once per version of the rights. |
