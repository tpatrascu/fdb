# Improvements for FRT: performance and security

**Status:** FI-1 to FI-12 are implemented and were checked together on 2026-12-24 ([results](../plans/frt_improvements_results.md#15-f11--release-checks)). FI-11 does not reliably keep its target of 10 ms on a slow disk. FI-13 has a [specification of its own](crates.md) and is implemented since 2026-12-25 ([results](../plans/crates_results.md)). [FI-14](#fi-14-long-values-count-toward-the-memory-limit) was added and implemented on 2026-12-25 ([results](../plans/frt_improvements_results.md#17-fi-14--long-values-and-the-memory-limit)). The text about FI-1 to FI-13 describes the state before that, and notes in italics say where the result differs.
**Based on:** commit `7017bb2`, its code and documentation, and measurements ([appendix A](#appendix-a-measurements)).

The [FRT runtime](../../frt/specs/frt_design_v1.md) uses fdb inside a **store**: one process per database that runs the queries, live queries and changes of several apps. The apps may be hostile. A live query is a materialized view `REFRESH SYNC IN MEMORY`, which the store creates with the rights of the app.

## 1. Summary

fdb already keeps hidden data hidden. What is missing is protection against **one app slowing down or stopping the others**. For performance, the largest gains are in `LIMIT` views and in avoiding single commits that take very long.

| # | Improvement | For | Measured today | When |
| --- | --- | --- | --- | --- |
| [FI-1](#fi-1-a-failing-view-must-not-stop-commits) | A failing view is given up, and the commit goes on | Security | One division by zero blocks the commit | Before the store runs views of apps |
| [FI-2](#fi-2-a-time-limit-for-views) | A time limit for the work of a view in a commit | Security | A commit of 200 rows took 1.2 s, and the table was blocked | Before the store runs views of apps |
| [FI-3](#fi-3-every-statement-can-be-cancelled) | Every statement can be cancelled | Security | Creating one view took 132 s, with no way to stop it | Before the store runs views of apps |
| [FI-4](#fi-4-readers-of-view-changes-with-the-rights-of-a-user) | Readers of view changes with the rights of a user | Security | fdb goes on delivering after an app has lost its rights | Before two apps share a view |
| [FI-5](#fi-5-the-host-chooses-the-kinds-of-statements) | The host chooses which kinds of statements a session accepts | Security | `COMMIT` of an app ends the transaction of the host | Before the store runs SQL of apps |
| [FI-6](#fi-6-memory-for-views-per-user) | Memory for views per user | Both | Room for four views by default, however small they are | Before 100 live queries per app |
| [FI-7](#fi-7-a-size-limit-for-the-database) | A size limit for the database | Security | None | Before unknown apps are installed |
| [FI-8](#fi-8-files-only-for-their-owner) | Files that only their owner can read | Security | Mode `664` | Soon, small change |
| [FI-9](#fi-9-limit-views-read-only-what-they-need) | `LIMIT` views read only the rows they need | Performance | About 1.4 ms per commit, other views 0.1 ms | Soon, small change |
| [FI-10](#fi-10-do-not-rewrite-the-whole-view-for-a-few-changes) | A few changes do not cause the whole view to be rewritten | Performance | Single commits of up to 85 ms with 10 views | Soon, small change |
| [FI-11](#fi-11-maintenance-in-short-steps) | Checkpoint, `VACUUM` and `CREATE INDEX` in short steps | Performance | Writes wait 0.24 to 0.33 s at 300,000 rows | Before large databases |
| [FI-12](#fi-12-no-wakeups-while-idle) | No wakeups while idle | Energy | 10 per second and database | Soon, small change |
| [FI-13](#fi-13-dbsp-sql-and-execution-without-storage) | DBSP, SQL and execution as crates without storage | Both | One crate | FRT step 1 |
| [FI-14](#fi-14-long-values-count-toward-the-memory-limit) | Long values count toward the memory limit | Security | `SELECT id` used 801 MB with a limit of 16 MiB | Before the first step of the store is finished, small change |

**Recommended order:** FI-1, FI-8, FI-9, FI-10 and FI-12 first, because they are small. Then FI-2 to FI-5, which the store needs before it runs apps that nobody has checked.

## 2. Security

### FI-1: A failing view must not stop commits

**Problem.** `commit_deltas_with_publish` returns the error of a `SYNC` view to the commit. An app that may create views can therefore stop all writes to the rows it reads, on purpose or by mistake:

```sql
CREATE MATERIALIZED VIEW v REFRESH SYNC IN MEMORY AS SELECT id, 10 / (n - 5000) AS q FROM tasks;
INSERT INTO tasks VALUES (100, 1, 5000, FALSE, 't');   -- division by zero, the row is not stored
```

[Operations](../docs/OPERATIONS.md#run-the-sql-of-several-apps) advises to find the view and drop it. Until then, changes from other devices cannot be applied either.

**Proposal.** Treat it like a view that outgrows its memory. Decision D3 of [in-memory views](inmemory.md#2-decisions) already gives the reason: a cache must not be able to stop writes.

- If evaluating an expression of an **in-memory** view fails, the view is evicted. Views that read from it are evicted too, as today.
- **There are two paths, and both need the change.** The fast one, `prepare_for_group_commit`, must fall back to the exact one instead of returning the error. There, `prepare_or_evict` prepares the eviction.
- Only errors of expressions count. Errors of storage, the log or the commit itself still fail the commit. fdb uses `Error::SqlExec` with a text for many different problems, so expressions need an error of their own.
- `Error::ViewEvicted` gets a reason: out of memory, failed with this error, or too slow ([FI-2](#fi-2-a-time-limit-for-views)).
- **This reverses a decision.** [IMV-25](inmemory.md#61-handling-a-refused-step) says that only a lack of memory evicts a view and that other errors fail the commit. That was written before apps could create views. As with memory (IMV-27), the fast path never evicts.
- Durable views stay as they are, because somebody relies on their contents. A host should create only in-memory views for apps. *Since 2026-12-24, `exec.user_views_in_memory_only` keeps users from creating others.*

**Trial.** With a change on both paths, all commits succeeded. The failing view and the view that read from it were evicted, a second one later when it failed itself, and an unaffected view still equalled its query. With a change in `prepare_or_evict` alone, the commit still failed.

**Done when** a commit succeeds for each kind of expression error, the reader gets the reason, all other views equal their queries, and the same holds with two views on top of each other.

### FI-2: A time limit for views

**Problem.** The memory limit does not stop a view that computes much and stores little. This view compares every new row with 500,000 numbers:

```sql
CREATE MATERIALIZED VIEW v REFRESH SYNC IN MEMORY AS
    SELECT t.id FROM tasks t, generate_series(1, 500000) AS g(i) WHERE g.i + t.n = -1;
```

| Measured | Result |
| --- | --- |
| Commit of 200 rows | 1.2 s |
| Another commit to the same table, begun 0.1 s later | Waited 1.1 s |
| Another commit to a different table | Did not wait |
| `DROP MATERIALIZED VIEW` from another thread after 0.2 s | The commit ended at once and succeeded |

So a host can already free a stuck commit, but it has to guess which view is to blame.

**Proposal.** An option `limit_step_ms` next to `limit_bytes`. If a step of the view needs more, the view is evicted with the reason "too slow", and the commit goes on. Three details matter:

- **Count computing time, not elapsed time.** Otherwise a laptop that was suspended or is busy loses all its views.
- **The limit is per commit and view.** A large import may need more, so the host can raise it for one transaction.
- **`view_memory_stats` also reports the time** of the last and the slowest step. The store can then warn the developer of an app early.

**Done when** the commit above ends within the limit plus 10 ms, and no view is evicted while other processes use all processor cores.

*Added on 2026-12-24, because a hostile app could get around the limit:* a view of a user never gets more than the configured default, all views of a user can share a second limit (`exec.in_memory_view_user_limit_step_ms`), and the end of `CREATE MATERIALIZED VIEW`, for which commits wait, has the same limits.

### FI-3: Every statement can be cancelled

**Problem.** Only streams of reading statements take a `CancelToken`. `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE MATERIALIZED VIEW` and `CREATE INDEX` run to their end. FRT gives an app 2 s per query, but cannot enforce that here:

| View over all pairs of rows of one table | Time for `CREATE` |
| --- | --- |
| 1,000 rows | 4.6 to 5.2 s |
| 3,000 rows | 132 s |

`DROP MATERIALIZED VIEW` does not help. While `CREATE` runs, it says that the view does not exist.

**Proposal.** `SqlSession::set_cancel_token(Option<CancelToken>)`, which applies to every later call of the session, also to `prepare` and `apply_zset`. Creating a view already checks a token of its own between batches (`SpineFactory::cancellation`), so it only has to be connected.

- A cancelled statement fails with `Error::Cancelled` and has changed nothing. An open transaction continues as after any other failed statement.
- Once the commit record is being written, the token has no effect.

**Done when** each kind of statement ends within 50 ms after `cancel()`, and the database afterwards equals one in which the statement never ran.

### FI-4: Readers of view changes with the rights of a user

**Problem.** `open_view_cdc_reader` belongs to `Database` and knows no user. If two apps have equal rights, the store lets them share one view. When the **second** app loses its rights, fdb goes on delivering, because it only knows the creator. I tested this. One forgotten check in the store would then leak data.

**Proposal.** `SqlSession::open_view_cdc_reader_with_snapshot(name)` for sessions with a user:

- **Who may open it:** a user for whom the view would have the same contents. fdb can already tell. `Rights::view_creator` computes a hash of the rights to all sources, and the user is not part of it. So the hash of this user must equal the one stored with the view.
- **When it ends:** `change_rights` compares the hashes again, as it does for creators. A reader whose hash differs fails with `RightsChanged`, and nothing is delivered after `change_rights` has returned.
- **What it delivers:** batches copied with `ExecBatch::detached`, like all other results for a user.

**Done when** the test with two apps from the [store](../../frt/specs/frt_store.md#appendix-a-measurements-and-tests) ends the second reader and leaves the first one alone.

### FI-5: The host chooses the kinds of statements

**Problem.** Within its rights, a user can also run `COMMIT`, `ROLLBACK`, `SHOW TABLES` and `CREATE VIEW`. In my test, `COMMIT` from an app ended the transaction in which the store was about to record the change. The store would have to look at the SQL text itself, with a second parser that can disagree with fdb's.

**Proposal.** `SqlSession::set_allowed(kinds)` with a set of `Query`, `Write`, `Transaction`, `Show` and `Schema`. Without a call, everything is allowed as today. The check belongs next to `refused_for_users`, which already lists every kind of statement without a wildcard. `PreparedStatement::kind()` returns the same value.

**Done when** a test runs one statement of each kind against each set, and a new kind of statement does not compile until somebody has decided where it belongs.

### FI-6: Memory for views per user

**Problem.** Each in-memory view claims its whole limit, by default 64 MiB of a budget of 256 MiB. But most live queries are small:

| View with three columns | Memory in use |
| --- | --- |
| 200 rows | 22 KiB |
| 20,000 rows | 2 MiB |

The smallest limit is 1 MiB. With it, 100 views fit, but each is lost as soon as its list grows beyond that. All apps also share the budget, so one can use it up for the others.

**Proposal.** `exec.in_memory_view_user_budget_bytes`: all views that a user created share one pool of this size, and `limit_bytes` becomes an upper bound that claims nothing. If the pool is full, the view that needs more is evicted. An app then harms only itself. Views of the host work as today.

This also changes a decision, IMV-10 and IMV-11 of [in-memory views](inmemory.md#51-one-pool-per-view), which chose one pool per view so that a view is lost only because of its own size. For one app, a common pool is the better trade.

**Done when** 100 small views of one user fit into 64 MiB, and a user who fills the pool does not evict a view of another.

### FI-7: A size limit for the database

**Problem.** Nothing limits the size of a database, so an app can fill the disk. The store counts the bytes that each app adds, but cannot see indexes, old row versions and logs. The log `wal.log` also grows until a checkpoint finds no active transaction.

**Proposal.** `max_database_bytes` over all files. When it is reached, writes fail with `Error::DatabaseFull`. Deleting, `VACUUM` and checkpoints must still work, so a part is kept free for them. `Database::stats` reports the size per file type.

**Done when** a database that has reached its limit can be made usable again by deleting rows, also after a restart.

### FI-8: Files only for their owner

**Problem.** `data.pax`, `wal.log` and the files in `cdc/` are created with the default mode, here `664`, and directories with `775`. Whether other users of the computer can read them depends on the settings of the process. Temporary files already use `0600`.

**Proposal.** Create all files with `0600` and directories with `0700`. The modes of existing files stay.

### FI-14: Long values count toward the memory limit

**Problem.** With `statement_memory_limit_bytes` at 16 MiB, a query can use many times as much if the table has long values, which are those on overflow pages. Joins, sorts, groups and table scans are not the reason: once the query is planned, they needed 12 to 22 MB, and a scan ends its batches at 4 MB. There are two gaps:

1. **Planning reads long values for statistics.** `btree::sample_table_rows` reads all columns of every live row on up to 8 leaves, and nothing counts this memory. `column_stats_from_sample` then copies each value once more as a key. As a leaf holds only 16 bytes of a long value, it can have hundreds of such rows. It makes no difference which columns the query uses.
2. **An index scan reads up to 64 rows before it looks at their size.** `IndexScanSource::pull_batch` checks its budget only after each call of `next_owned_index_rows`. With long rows, the query can then even fail, although a table scan would return the same rows.

| Query, limit 16 MiB | Memory today | Trial |
| --- | --- | --- |
| `SELECT id`, 1,000 rows of 100 KB | 200 MB, 0.45 s | below 1 MB, 2 ms |
| `SELECT id`, 4,000 rows of 100 KB | 623 MB, 1.1 to 1.6 s | below 1 MB, 5 ms |
| `SELECT id`, 400 rows of 1 MB | 801 MB, 1.5 to 1.6 s | below 1 MB, 1 ms |
| `SELECT *`, 1,000 rows of 100 KB | 200 MB | 12 MB |
| `SELECT *`, 200 rows of 1 MB through the index | 132 MB, then `MemoryLimitExceeded` | 10 MB, all rows |

The first gap has no fixed upper bound, because it grows with the length of the values. An app that may write to a table can therefore use up the memory of the store, and with it stop all other apps. The statistics are cached, but only until the table has a new structure or another estimated number of rows. According to the code, the sample also holds `checkpoint_gate` and `smo_lock` for reading, so splits of leaves have to wait. I did not measure that.

**Proposal.**

1. **Never read overflow pages for statistics.** Each long value counts as a value of its own, for example by the number of its first page, which is in the leaf. Then the sample reads at most 8 leaves. The number of distinct values is too high for a column in which long values repeat. That only affects estimates, never results.
2. **Give `next_owned_index_rows` the remaining number of bytes.** It stops when they are used up, but returns at least one row. The cursor keeps the keys that it has not used yet.

**Trial.** In a temporary copy, the statistics used the length and the first four bytes of a long value instead of its contents. This saves the same memory, but values that begin alike count as equal, so the proposal is better. The index scan first read one row and then as many as fit on average. I did not run fdb's own tests with these changes, nor measure whether short rows get slower.

**Done when** none of the queries above needs more than 32 MB with a limit of 16 MiB, also right after opening and with values of 4 MB. An index scan returns the same rows as a table scan, and queries on short rows do not get slower.

*Implemented as proposed. All queries of the table stay below 13 MB, also with values of 4 MB. An index scan also looks at the length of a row before it reads it, so that it ends its batches where a table scan does. See the [results](../plans/frt_improvements_results.md#17-fi-14--long-values-and-the-memory-limit).*

## 3. Performance

### FI-9: `LIMIT` views read only what they need

**Problem.** Such a view costs about 1.3 to 1.7 ms per commit, **even if the changed row is far outside the limit**, and `LIMIT 10` costs nearly as much as `LIMIT 1000`. `SpineTopKOp` compares the window before and after the commit. Each of the two scans prepares a full batch, no matter how few rows are needed. In a profile, `MergeCursor` is at the top.

**Proposal.**

1. **Smaller batches:** `positive_range_iter` never asks for more than `offset + limit` rows at once.
2. **No scan if nothing can change:** remember the key of the last row in the window. If the window is full and all changed keys come after it, the result is empty.

**Trial.** I tried only the first part. Median per commit in two runs:

| | Today | Trial |
| --- | --- | --- |
| `LIMIT 10`, change outside the window | 1.32 to 1.46 ms | 0.16 ms |
| `LIMIT 100`, change outside the window | 1.36 to 1.46 ms | 0.21 to 0.22 ms |
| `LIMIT 1000`, change outside the window | 1.60 to 1.69 ms | 0.67 to 0.72 ms |

**Done when** a change outside the window costs less than 0.15 ms, and random changes always give the result of the query, also with `OFFSET`, equal sort values, and windows that are not full.

### FI-10: Do not rewrite the whole view for a few changes

**Problem.** `settle_ram_levels` merges whenever a level has four runs. The large run from creating the view is one of them. So a few changed rows cause 100,000 rows to be written again, after about 2, 14, 62, 254, 1,022 and 4,094 commits. All views on a table do this **in the same commit**:

| Views | Median | Slowest commit |
| --- | --- | --- |
| 1 with 100,000 rows | 0.10 ms | 8 to 9 ms |
| 10 with 100,000 rows | 0.23 ms | 81 to 85 ms |
| 50 with 20,000 rows | 0.7 ms | 65 to 93 ms |

A frame at 60 Hz lasts 16.7 ms. This happens rarely, but most often right after an app has started.

**Proposal.** Leave the largest run out of these merges if it is larger than all others together. The rule IMV-17 stays and merges everything once the other runs exceed half of its size. If many views have to merge at once, spread this over several commits.

**Trial.** I tried the first part. Slowest commit in two runs:

| Views | Today | Trial |
| --- | --- | --- |
| 1 with 100,000 rows | 8 to 9 ms | 4 ms, and only the very first commit |
| 10 with 100,000 rows | 82 to 85 ms | 4 ms |
| 50 with 20,000 rows | 90 to 93 ms | 16 to 18 ms, while small runs are merged in all views at once |

**Done when** no commit takes longer than 5 ms in the three cases above, and the memory of a view stays within the bound of [IMV-19](inmemory.md#53-compaction-in-ram).

### FI-11: Maintenance in short steps

**Problem.** Commits wait almost as long as the work takes. Table with 300,000 rows, all of them changed before:

| Work | Took | Longest wait of a commit |
| --- | --- | --- |
| `CHECKPOINT` | 328 ms | 328 ms |
| `VACUUM` | 460 ms | 236 ms |
| `CREATE INDEX` | 264 ms | 264 ms |
| Creating a view, for comparison | 495 ms | 11 ms |

FRT runs maintenance while the user is idle, but the user can return at any moment. `CREATE INDEX` also fails while any transaction is active.

**Proposal.**

- **Checkpoint:** write the changed pages first without blocking commits. Then take `checkpoint_gate`, write the few that have changed since, and finish.
- **`VACUUM`:** release `smo_lock` after a limited number of pages. `Database::vacuum_step(table, max_pages)` lets the host decide when to go on. Indexes are already cleaned in groups of 256 entries.
- **`CREATE INDEX`:** work like creating a view. Read a snapshot without blocking, apply what was committed meanwhile, and block only for the last part.

**Done when** no commit waits longer than 10 ms during any of the three with 1,000,000 rows, and the crash tests pass for a crash at every step.

### FI-12: No wakeups while idle

**Problem.** The hint sweeper wakes up every 100 ms, even if nothing has happened. I counted 10.1 wakeups per second with it and 0.1 without, for one open database. FRT has one process per database, so this adds up and costs battery. FRT turns the sweeper off, and then pages are marked only while they are read or by `VACUUM`.

**Proposal.** Sweep only after a commit. Once a full pass over the resident pages has found nothing to do, wait without a time limit until the next commit.

**Done when** an idle database with the sweeper on wakes up less than once per minute.

### FI-13: DBSP, SQL and execution without storage

FRT wants to run views inside an app, on data it already has, without a database ([design](../../frt/specs/frt_design_v1.md#94-where-dbsp-runs)). For that, DBSP, SQL and execution must become crates that do not depend on storage, transactions, indexes or CDC. At `7017bb2`, 10 of 21 files in `src/dbsp`, 18 of 90 in `src/exec` and 11 of 42 in `src/sql` name one of these directly. This also helps security: the app then needs none of the code that opens files.

It is the largest item here and has its own specification: [A crate for SQL, execution and views without storage](crates.md).

*Differs: the specification proposes one new crate instead of several. The code that opens files stays in it, but a view in an app never runs it.*

## 4. Later, if a measurement shows the need

| Improvement | Measured today | Why it can wait |
| --- | --- | --- |
| **Create views faster.** The first contents go through the same sorting and merging as later changes. For a filter or a `LIMIT`, reading in key order might avoid that | 100,000 rows: filter 244 ms (the query alone 16 ms), join 486 ms (117), `LIMIT` 267 ms (4), one list of 1,000 rows 14 ms (1.4) | Happens once per view, and commits hardly wait |
| **Skip views that a change does not concern,** for example with a table from `list` to the views that filter by it | 5 µs per view and commit, so 0.5 ms for 100 views | FRT uses [one view for many parameters](../../frt/specs/frt_store.md#42-one-view-for-many-parameters) |
| **A version of the rights per user,** so that a change for one app does not end the prepared statements of all | Preparing again takes 0.07 to 0.32 ms per query | Rights change only when apps are installed, updated or removed |

## 5. Checked, no change needed

- **A 128-bit type for IDs.** The FRT design first asked for one. A `BLOB` of 16 bytes is nearly as good as two `UBIGINT` columns: reading by key takes 0.010 ms with both, inserting 100,000 rows 0.59 instead of 0.52 s, and the file is 12 % larger. The numbers were inserted in order and the `BLOB`s at random, so the real difference is smaller still. As text with 36 characters, it is 73 % larger.
- **SQL made to overload the planner.** 100,000 nested parentheses and 10,000 conditions with `OR` are refused. A join of 40 tables is planned in 16 ms.
- **Traces of deleted data.** After `DELETE`, `VACUUM` and `CHECKPOINT`, the old text was gone from all files of the database. **Without `VACUUM`, all of it was still there,** also after `UPDATE`. A host that must really remove something has to run both. I tested one table without CDC slots. Copies made by the file system or the disk itself are beyond fdb.

**Not examined:** random input for the SQL parser with a tool such as `cargo fuzz` (there are no such targets yet), a panic during a commit, and a full disk.

## Appendix A: Measurements

Made on 2026-12-23 on a virtual machine with 8 cores and a local ext4 disk (i7-1165G7). Clean copy of `7017bb2`, release build with LTO off, fdb inside the test process, `sync_on_commit = false`, hint sweeper off except in FI-12. Single runs, so small differences mean nothing. Table `tasks` with a `BIGINT` key, two numbers, a flag and a short text. A commit changes one row unless stated otherwise.

**Views on one table with 20,000 rows,** 300 commits:

| Views | All rows match: median, p99 | 200 rows each: median, p99 | No row matches: median, p99 |
| --- | --- | --- | --- |
| 0 | 0.06, 0.11 ms | 0.06, 0.12 ms | 0.06, 0.15 ms |
| 1 | 0.13, 1.3 ms | 0.07, 0.15 ms | 0.07, 0.12 ms |
| 10 | 0.25, 17 ms | 0.12, 0.24 ms | 0.11, 0.21 ms |
| 100 | 1.45, 135 ms | 0.58, 1.2 ms | 0.58, 1.0 ms |

The high p99 in the first column is the effect described in [FI-10](#fi-10-do-not-rewrite-the-whole-view-for-a-few-changes).

**`LIMIT` views,** 20,000 rows, median per commit. Without a view it is 0.05 to 0.08 ms.

| | Change outside the window | Change inside |
| --- | --- | --- |
| `LIMIT 10` | 1.41 ms | 1.34 ms |
| `LIMIT 100` | 1.29 ms | 1.29 ms |
| `LIMIT 1000` | 1.57 ms | 1.52 ms |

**Long values ([FI-14](#fi-14-long-values-count-toward-the-memory-limit)),** measured on 2026-12-25 at `8366dba`. A program counted all bytes that were allocated while a query ran, from planning to the last batch. Default settings, database in memory-backed files, one worker thread, single runs. The tables have a `BIGINT` key, a number and one text. In the last row of the table, 200 long rows are among 60,000 short ones, and the statistics were cached before. With cached statistics, scan, filter, join, sort and grouping of 1,000 rows of 100 KB needed 12 to 22 MB.

**Trial patches of 2026-12-23.** They were made in a temporary copy, only to see whether the ideas work, and are not in this repository. With them, 240 comparisons of four views with their queries were equal during 3,000 random changes. I did not run fdb's own tests with them.
