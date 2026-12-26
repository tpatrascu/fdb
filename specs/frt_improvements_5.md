# Improvements for FRT, part 5: what is left

**Status:** proposed on 2026-12-26. Implemented so far: FI-20 and FI-21 ([results](../plans/frt_improvements_results.md#21-fi-20--what-could-not-be-logged-is-not-in-the-log)). The numbers continue those of [part 4](frt_improvements_4.md).
**Based on:** commit `9f8750c`, its code and documentation, and trials in a copy of it ([appendix A](#appendix-a-trials)).

FI-1 to FI-19 are implemented. This part collects what they left open, after checking it against the code. The results had listed three things as never examined: random SQL, a panic during a commit, and a full disk. I tried all three now, and **two of them found defects.** The first loses data.

## 1. Summary

| # | Improvement | For | Measured today | When |
| --- | --- | --- | --- | --- |
| [FI-20](#fi-20-a-record-that-could-not-be-logged-must-not-stay-in-the-log) | A record that could not be logged does not stay in the log | **Durability** | After a full disk, committed rows are missing when the database is opened again, in 2 of about 370 runs | **Now** |
| [FI-21](#fi-21-a-panic-in-a-view-ends-only-this-view) | A panic in a view ends only this view | Security | One panic, and every later commit to the table panics too | Before the store runs views of apps |
| [FI-22](#fi-22-random-sql-as-a-permanent-test) | Random SQL as a permanent test | Security | 105,000 statements, no panic. But only 2 % of them were valid | Before unknown apps are installed |
| [FI-23](#fi-23-forget-finished-transactions) | Finished transactions are forgotten | Performance | Opening takes 0.9 s longer for each million of past transactions | Before databases live for months |
| [FI-24](#fi-24-a-version-of-the-rights-for-each-user) | A version of the rights for each user | Both | A change for one app ends the statements and streams of all | Before apps are updated while others run |
| [FI-25](#fi-25-a-session-tells-its-version) | A session tells the version that it reads | Simplicity | The store finds it out with a loop | Any time, tiny change |
| [FI-26](#fi-26-skip-views-that-a-change-does-not-concern) | Views that a change does not concern cost nothing | Performance | 0.5 ms per commit with 100 views, 4 ms with 500 | Only if a table gets many views |

**Recommended order:** as in the table. FI-20 is a small change and the only one that loses data. FI-21 is what is missing from FI-1. FI-25 can go along with any other.

## 2. Durability

### FI-20: A record that could not be logged must not stay in the log

**Problem.** In a simulation of a full disk, fdb reported commits as successful, and their changes were gone after opening the database again. I traced one of the two runs:

1. The disk is full. An `INSERT` has to split a leaf and fails with `Io`, which is correct.
2. There is room again. Another `INSERT` succeeds and is durable.
3. The database is opened again, and the rows of number 2 are missing. Their records are in the log.

In the other run, two deleted rows were back.

**Cause.** `WalManager::append` ([manager.rs](../src/wal/manager.rs)) first adds the record to its buffer. If the buffer has become large, it then writes it to the file. If this write fails, `append` returns an error, **but the record stays in the buffer** and is written later. The comment at `append_buffered` even describes this.

For a leaf split ([btree/mod.rs](../src/btree/mod.rs)), this is fatal. The caller believes the error and does not split the leaf in memory. Later rows go to the old leaf. The log, however, contains the split. So recovery splits the leaf, and later changes to it do not end up where a query looks for them.

**Proposal.**

- **Write first, then add.** If the buffer is already too large, `append` writes it before it adds the record. If that fails, it returns the error and has added nothing. So an error always means "not in the log", and the buffer never holds more than its limit and one record.
- **The same for `append_batch`.** `buffer_batch_with_tail` for commits can stay as it is, because a commit that fails logs a `TxnAbort`.
- **Check the callers of `append_wal`,** about 20. Each must be able to fail without having changed anything. For the split, `allocations.publish()` has to come after the record was added, otherwise the new page is lost.

**Trial.** I let `append` ignore the failed write, since the record is queued and the next sync reports the problem. After that, both failing runs passed, and so did about 200 others. This shows the cause. It is not the proposal, because the buffer could then grow without limit while the disk is full.

**Done when**

- a test for each kind of record that `append_wal` writes lets the write fail at that moment, commits something afterwards, opens the database again and compares. The tests for the split and for `LeafCompaction` fail with the old code;
- **a permanent test with a full disk** runs random statements and switches the full disk on and off. After opening again, every state must be one that fdb had announced: `Ok` is there, an ordinary error is not, and only `CommitOutcomeUnknown` may be either. Indexes and durable views agree with the table. 1,000 runs pass;
- commits do not become slower.

## 3. Security

### FI-21: A panic in a view ends only this view

**Problem.** FI-1 gives up a view in memory if its query returns an error, and the commit goes on. This does not hold for a panic, that is, for a bug in fdb or in Arrow. I built one into the step of a view that can be switched on:

| View | Commits during the bug | Commits after it |
| --- | --- | --- |
| Filter | Panic | Succeed |
| `GROUP BY` | Panic | **Panic, every one** |

It is the same with views in memory and durable ones. For the second row, the reason is that the panic happens while `prepare_exact` ([view.rs](../src/dbsp/view.rs)) holds the lock of the circuit. Rust marks the lock as poisoned, and every later `lock().unwrap()` panics.

So a single app that finds such a bug can stop all writes to a shared table. **I do not know of such a bug.** But the store lets unknown apps write the queries, and fdb should not depend on having none.

**Proposal.**

- **Catch the panic around the calculation,** in `prepare_exact` and in `try_reserve_optimistic`, and make an error of its own out of it.
- **A view in memory is given up** with the reason `Failed`, and the commit succeeds. Its state must not be used anymore, not even to read from it.
- **With a durable view, the commit fails** with this error, as with other errors of its query. The lock must not stay poisoned, so the next commit can succeed.
- **The message for users says only that there was an internal error.** The text of a panic can contain values that a user must not see. The host gets the whole text.
- Work that the step gives to other threads must report a panic in the same way.

**Not part of this:** programs that are built with `panic = "abort"`, a stack overflow, and memory that the system refuses. These end the process.

**Done when**

- with a panic at every step of a view, on the fast and on the exact path, in memory and durable, the commit behaves as described above, and the next one without the bug succeeds;
- other views on the table have received all changes, and so have their readers;
- the memory of the view is back in the pool of the user;
- the text of the panic does not reach the user.

### FI-22: Random SQL as a permanent test

**Problem.** Apps can send any SQL to the store. So far there is no test that sends random text.

**Trial.** I took the 4,666 statements from the tests, changed up to four words in each, and ran them as a user with rights to some rows. Overflow checks were on. There were 105,000 statements in eight processes of 50 s each. **None of them made fdb panic,** and the slowest took 0.7 s, although it was cancelled after 0.1 s. That was the creation of a durable view.

This says less than it seems: **only 2 % of the statements succeeded.** I did not count why the others failed. Whatever fails in the parser or the binder never reaches the optimizer or the execution.

**Proposal.** A test in two parts, without a new dependency, with fixed seeds in the normal run and `FDB_SQL_SEED` and `FDB_SQL_STEPS` for long ones, as in the other random tests:

- **Broken text:** as in the trial, for the parser and the binder. Also with unusual characters, deep nesting and very long names.
- **Valid queries:** built from the tables that exist, with joins, `GROUP BY`, window functions, subqueries and extreme values. At least half of them should succeed. Each one runs with and without the optimizer, and as a view in memory if possible. All must give the same rows.

**Done when**

- ten million statements of each kind ran without a panic, a crash or a different result;
- each statement ends within 50 ms after it was cancelled, except for those that wait for the disk;
- the normal test run takes at most 10 s longer.

## 4. Performance

### FI-23: Forget finished transactions

**Problem.** fdb remembers every transaction that has ever written something: when it was committed, or that it was rolled back. This list is in memory, every checkpoint writes all of it to the log, and opening the database reads it again. It never becomes shorter. `VACUUM` does not change this.

A table with 1,000 rows, one row changed per transaction:

| Transactions so far | `wal.log` after a checkpoint | Checkpoint | Opening |
| --- | --- | --- | --- |
| 0 | 0.03 MiB | 50 ms | 33 ms |
| 100,000 | 1.6 MiB | 76 ms | 143 ms |
| 1,000,000 | 15 MiB | 103 ms | **0.98 s** |
| 3,000,000 | 46 MiB | 294 ms | **2.8 s** |

An app that saves something every ten seconds, all day long, reaches a million after four months. The list also counts toward `max_database_bytes`, and no user can make room by deleting something.

**Proposal.** Keep one number W instead of the old entries: **every transaction below W is committed and visible to everybody, unless it is on the list.**

- **W moves forward** at a checkpoint, up to the oldest transaction that is still running, was committed after the oldest open snapshot began, or has an unknown outcome.
- **Entries of committed transactions below W are removed.** Those that were rolled back stay on the list until none of their row versions is left. If a rollback has removed them all, they can go at once.
- **The checkpoint record contains W,** and recovery sets it.

**The largest risk:** today, a version whose transaction is not on the list counts as rolled back and is removed ([txn.rs](../src/mvcc/txn.rs)). With W, the same version counts as committed. **Every place that looks at `statuses` must change, and one that was forgotten deletes or hides committed rows.** So the lookup should be one function that nobody can go around, with a result of its own for "committed before W".

Some places also need the exact time of a commit, for example for `max_commit_ts` of a page. I have not checked whether "before W" is enough for each of them.

**Done when**

- after 3,000,000 transactions, the log, a checkpoint and opening are as after 1,000;
- random histories agree with a model, with W moving in between: open snapshots, rollbacks, crashes at any moment, `VACUUM`, index builds and unknown outcomes. The tests of FI-16 can be extended for this;
- [Operations](../docs/OPERATIONS.md) no longer asks to leave room for more transactions.

### FI-24: A version of the rights for each user

**Problem.** There is one version for the rights of all users ([rights/mod.rs](../src/rights/mod.rs)). Prepared statements, open streams and running queries of **every** user fail with `RightsChanged` when the rights of **any** user change. Readers of views, slots and subscriptions already compare only what concerns them.

Preparing again costs 0.07 to 0.32 ms. Worse is that a query in progress fails although nothing has changed for its user. The [store had to work around this](../../frt/plans/store_s1_results.md#mistakes-that-the-tests-found): a small query was interrupted between its only batch and its end. An app could also notice that something has changed for another one.

**Proposal.** `RightsStore::replace` compares the old and the new rights anyway. It gives a new version only to users for whom something has changed.

- **What a statement remembers:** the version of its user, and those of the creators of all views that it uses, also inside other views. If one of them has changed, it fails as today. This replaces both `rights` and `creators` of a prepared statement.
- **A dropped user counts as changed.** Versions are never used twice, also not after opening again.
- Statements of the host then only depend on the creators of the views they use.
- `ingest/view.rs` compares the version as well and has to be adapted.

**Risk:** a dependency that was forgotten shows rows that are not allowed anymore. So the check stays as strict as today wherever it is not clear on whom something depends.

**Done when**

- a stream of a user survives any change that concerns only others, and the prepared statements too;
- the [random comparison of two databases](../tests/permission_comparison_tests.rs) also changes rights while statements and streams are open. After `GRANT`, `REVOKE` or `DROP USER` has returned, nobody gets a row that is not allowed anymore, also through views of others and views on views;
- a test fails for each kind of dependency when it is left out.

### FI-25: A session tells its version

**Problem.** To combine a query with the changes of a view ([FI-19](frt_improvements_4.md#fi-19-a-view-without-contents)), the store has to know which commit its transaction reads. `SqlSession` does not tell. So the store calls `latest_commit_ts()` before and after `BEGIN` and starts again if something was committed in between.

**Proposal.** `SqlSession::read_ts() -> Option<u64>`, and `None` outside of a transaction. `Txn::read_ts` has the value already.

**Done when** a test with several writers finds that a query plus all changes after `read_ts()` equals a later query, and [the Rust API](../docs/RUST_API.md#follow-a-view-without-contents) shows this way.

### FI-26: Skip views that a change does not concern

**Problem.** Each view on a table calculates for every commit to this table, even if its `WHERE` excludes all changed rows. Views `WHERE list = 0`, `WHERE list = 1` and so on, and one changed row of a list without a view:

| Views | 1 row, median and p99 | 2,000 rows, median and p99 |
| --- | --- | --- |
| 0 | 0.01 and 0.04 ms | 0.3 and 0.4 ms |
| 10 | 0.07 and 0.15 ms | 3.9 and 4.5 ms |
| 100 | 0.56 and 0.91 ms | 4.5 and 5.9 ms |
| 500 | 3.8 and 6.2 ms | 8.6 and 12 ms |

That is 5 to 8 µs for each view. Views without contents take about as long, because the contents play no role here.

**Proposal.** For each table, keep a map from a column and a value to the views that only read rows with this value. `prepare_for_group_commit` and `affected_sync_views` ([view.rs](../src/dbsp/view.rs)) then collect the values of this column in the changed rows, and only call the views that they lead to.

- **Which views:** those in which every use of the table has a condition `column = constant`, connected by `AND`. Conditions of rights count too. All others are called as today.
- **The old and the new row count,** because a row can move from one list to another.
- **The comparison must be the one of the filter,** also for `NULL` and different types. If in doubt, the view is called.
- **If only one of several conditions qualifies,** that is enough. The view still checks the rest.

**When it is worth it.** The store plans [one view for many parameters](../../frt/specs/frt_store.md#42-one-view-for-many-parameters), so that a table gets few views. Then this improvement is not needed. It is worth it for views that cannot be shared, for example with totals or `LIMIT`, or because of different rights.

**Done when**

- 100 views that a change does not concern cost less than 0.05 ms together, and 500 not noticeably more than 100;
- commits to tables with few views, or whose views have no such condition, are not slower;
- random runs give the same changes as without the map, including rows that move, `NULL`, joins of a table with itself, and views that are created and dropped meanwhile.

## 5. Later, if a measurement shows the need

| Improvement | Measured today | Why it can wait |
| --- | --- | --- |
| **Go on after a full disk without opening again.** If a change of the tree cannot be finished, the table returns `RecoveryRequired` until the database is opened again | Over a third of the statements in the runs with a full disk, although there was room again | Nothing is lost, and a full disk is rare. But the store has to [notice it](#6-for-frt) |
| **Create views through an index.** The first contents always come from reading the whole table | A million rows: one list of 200 rows 93 ms instead of 0.9 ms for the query, its number of rows 40 instead of 0.7 ms | FI-19 solves it for lists |
| **`LIMIT` views that do not keep all rows** | `ORDER BY n LIMIT 20` over a million rows needs more than 64 MiB and fails after 1.5 s. The query takes 8 ms | It is a new kind of operator, which would have to read from the table again when rows are deleted. **Important if apps want `LIMIT` over large tables** |
| **Commits that do not wait for the disk during maintenance** (FI-11) | Usually less than 10 ms, but [up to 1.2 s](../plans/frt_improvements_results.md#slow-commits-during-maintenance) if the disk is slow | The kernel causes it. A thread of its own would have to do all writing. FRT runs maintenance while the user is idle |
| **Indexes whose keys are already in order** (FI-18) | 10 % slower than before with a million rows, the target was 5 % | The processor time is the same |
| **A limit for the readers of a user** | None | The store opens the readers and can count them |

## 6. For FRT

- **After a full disk, the store should open the database again,** also after `RecoveryRequired`. Today, `needs_reopening` in `own.rs` only considers a change with an unknown outcome and damaged CDC. Until FI-20 is there, it should do so after every `Io` error of a write, before the next change. This makes the defect less likely, but does not exclude it.
- **FI-25** replaces the loop in `start_reading`.
- **FI-24** should make it unnecessary for queries to be one batch ahead.

## Appendix A: Trials

Made on 2026-12-26 on a computer with 16 processors and a local disk with ext4, in a copy of `9f8750c`. Release build without LTO, no disk sync unless noted. Single runs. The programs are not part of the repository.

- **Full disk (FI-20):** a small library between fdb and the system lets each write fail that makes a file longer, sometimes after writing a part. Overwriting still works, as on a real disk. Each run has up to 250 random `INSERT`, `UPDATE`, `DELETE`, `CHECKPOINT` and `VACUUM` in one session, with disk sync, a buffer pool of 64 pages, one index, a view in memory, and in every third run a durable view. The disk becomes full or free again at every 20th step on average. After opening again, the table is compared with what fdb had reported. Two of about 370 runs failed, and each fails every time it is repeated. **A real full disk was not tried.**
- **Panic (FI-21):** a switch in `eval_stateless_batch` ([linear.rs](../crates/fdb-query/src/dbsp/circuit/linear.rs)), which filters use in all views. Whether opening again helps was not tried.
- **Transactions (FI-23):** with `CHECKPOINT` after every 100,000 transactions.
- **Views (FI-26):** 200,000 rows, 200 for each list, 2,500 commits with one row and 30 with 2,000. For 2,000 rows, only `COMMIT` is timed.
- **Creating views (section 5):** median of five times, with an index on `list` and a limit of 64 MiB.
- **From earlier results:** the times for preparing again, maintenance and ordered keys.
