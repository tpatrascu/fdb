# Implementation plan for the FRT improvements

- **Specification** — [Improvements for FRT](../specs/frt_improvements.md), FI-1 through FI-13
- **Starting point** — `7017bb2`
- **Results** — Record them in [`frt_improvements_results.md`](frt_improvements_results.md), see [section 16](#16-recording-progress)

## 1. Phases

| Phase | Deliverable | Items | Depends on |
| --- | --- | --- | --- |
| F1 | Benchmark, private files, no wakeups while idle | FI-8, FI-12 | — |
| F2 | A failing view is evicted and the commit goes on | FI-1 | — |
| F3 | Cheap `LIMIT` views, no rewriting for a few changes | FI-9, FI-10 | F1 |
| F4 | A time limit for the work of a view in a commit | FI-2 | F2 |
| F5 | Every statement can be cancelled | FI-3 | F4 |
| F6 | Kinds of statements, readers with the rights of a user | FI-5, FI-4 | F2 |
| F7 | Memory for views per user | FI-6 | F2, F3 |
| F8 | Checkpoint and `VACUUM` in short steps | FI-11 | F1 |
| F9 | `CREATE INDEX` without blocking | FI-11 | F5, F8 |
| F10 | A size limit for the database | FI-7 | F8 |
| F11 | Security review, documentation, release checks | all | F1–F10 |
| F12 | Specification for crates without storage, no code | FI-13 | — |

**The store can run views and SQL of unknown apps after F6.** F7 is needed before an app has
many live queries, and F10 before unknown apps are installed. F12 only writes a document, so
it can happen at any time. Moving the code should wait until F5, because F4 and F5 change the
same files.

Each phase leaves the full test suite passing and can be one commit. F1 and F3 are better as
one commit per item.

## 2. Decisions

The code differs from what the specification assumes in several places. The plan follows the
"Plan" column. **All six are determined and implemented.** The last column says where, and what
differs from the plan.

| # | Specification | Plan | Reason | State |
| --- | --- | --- | --- | --- |
| D1 | FI-1: expression errors need an error type of their own, and only they evict | Everything that `prepare_step` reports evicts, **except** a list of errors about storage and cancellation | `Error::SqlExec` is built in several hundred places, for many kinds of problems. Each one that is missed would let an app block commits again. A list of exceptions fails on the safe side. The reason keeps the original text | **Determined.** F2, `evicts` in [`dbsp/view.rs`](../src/dbsp/view.rs) |
| D2 | FI-2: `limit_step_ms` for a view | Only for `REFRESH SYNC`. The fast path, a retry and the exact path share one limit | Commits do not wait for an `ASYNC` view. Without a shared limit, a step could take three times as long | **Determined.** F4, [`dbsp/step.rs`](../src/dbsp/step.rs). An explicit limit on an `ASYNC` view is an error |
| D3 | FI-5: five kinds of statements | A sixth, `Admin`, for `SET`, `GRANT`, `VACUUM`, `CHECKPOINT` and similar. `EXPLAIN` has the kind of the statement that it explains | They fit none of the five, and `EXPLAIN ANALYZE` runs its statement | **Determined.** F6, [`sql/binder/kind.rs`](../src/sql/binder/kind.rs) |
| D4 | FI-7: deleting rows makes a full database usable again | `VACUUM` must first learn to free empty pages of user tables | Today it frees only overflow pages. New rows get higher `RowId`s, so [emptied leaves are never filled again](../docs/OPERATIONS.md) | **Determined.** F8, [`btree/mod.rs`](../src/btree/mod.rs). Since F10 also for empty leaves of indexes |
| D5 | FI-11: `CREATE INDEX` reads a snapshot and then applies what was committed meanwhile | Writers maintain the new index from the start, and the build reads **all** row versions | Index entries have no versions and inserting one twice does nothing. So nothing has to be recorded or replayed, and active transactions matter only for unique indexes | **Determined.** F9, [`db/index_build.rs`](../src/db/index_build.rs). Row versions that no snapshot can see get no entry |
| D6 | FI-12: the sweeper is what wakes up | Also the writer of durable view output (every 100 ms) and the checkpoint worker (every 250 ms) | Both poll if a database uses durable view slots or a maximum age for the CDC log | **Determined.** F1. The worker of `ASYNC` views polled as well and is changed too |

## 3. What the code imposes

These facts were checked at `7017bb2`.

| Fact | Consequence |
| --- | --- |
| The fast commit path evaluates views with [a cancellation flag that nobody can set](../src/dbsp/circuit/linear.rs) (`eval_streams`). | Neither a time limit nor `DROP` can stop it today. F4 has to pass a flag in. |
| `try_reserve_optimistic` returns errors of the evaluation directly, and `prepare_for_group_commit` passes them to the commit. | This is the second path of FI-1. For in-memory views it must return `NeedsExactFallback`. |
| Every spine, operator and merge of a view polls one shared flag, and `DROP` sets it for good. | A time limit or a cancelled statement must be able to **reset** it, but never after a `DROP` (F4). |
| DBSP steps run entirely on the committing thread. | The CPU time of that one thread is the time of the step. |
| The standard library cannot read CPU time. `libc` is already in `Cargo.lock`, through `getrandom` and `stacker`. | Declare `libc` as a direct dependency. No new code enters the build. |
| A failed `COMMIT` rolls back, since it consumes the transaction. A write that fails after changing rows leaves the transaction in [needs-abort](../docs/SQL.md). | Cancelling follows the same rules (F5). |
| The lock of a view, `checkpoint_gate` and `smo_lock` are standard library locks. | Waiting for them cannot be cancelled. F4, F8 and F9 bound how long it lasts. |
| [`is_temporary`](../src/ingest/retry.rs), [`for_user`](../src/rights/errors.rs) and `refused_for_users` have no wildcard. | New errors and statements do not compile until somebody decides. Keep it that way for all new lists. |
| `view_creator` hashes "owns the table" and "may read all of it" differently. | Two apps with equal contents could not share a view (F6). |
| `is_ram_merge_due` compares the size of a spine with the limit of its view. | With a shared pool, 100 views could each keep waste that is small compared to their limit (F7). |
| A checkpoint may truncate the log only because `CREATE INDEX` keeps it out. The log is how recovery finds the pages of an unfinished index. | While an index is being built, a checkpoint must not truncate the log (F9). |
| `reset_with_checkpoint` and the manifests replace files by renaming a new one over them. | New files must copy the mode of the file they replace. Otherwise `0600` would also reach existing databases (F1). |

## 4. F1 — Benchmark, FI-8 and FI-12

1. Add `src/bin/live-view-bench.rs`. It reproduces the cases of
   [appendix A](../specs/frt_improvements.md#appendix-a-measurements) and of FI-2, FI-3 and
   FI-9 to FI-12, each as its own subcommand, and prints median, p99 and slowest commit.
   Use the settings of the appendix. Record the numbers of `7017bb2` first.
2. **FI-8.** Add one module that creates files with `0600` and directories with `0700`, and use
   it everywhere: `Database::open` with `fdb.lock`, `storage/disk.rs`, `wal/manager.rs`,
   `cdc/log.rs`, `cdc/segment.rs`, `cdc/manifest.rs` and `cdc/view_log/`. A replacement copies
   the mode of the old file. A test searches `src/` for other uses of `File::create`,
   `create_dir_all` and `.create(true)`.
3. **FI-12, sweeper.** Wait without a time limit if the queue is empty and the last full pass
   over the resident pages found nothing to do. A page that was busy counts as something to do.
   Commits already wake the sweeper through the queue. A full queue drops pages, so it must also
   ask for a new pass.
4. **FI-12, others.** Wake the writer of view output and the checkpoint worker when something
   happens. For the maximum age of the log, sleep until the oldest segment expires. Then find what
   causes the remaining 0.1 wakeups per second that the specification counted without the sweeper.

**Exit check.** With `umask 0`, no file or directory of a new database is readable by others,
after using every kind of file: CDC, view slots, checkpoints, spilling and a truncated log. An
existing database keeps its modes, also after a checkpoint. An idle database wakes up less than
once per minute, counted from `/proc/<pid>/task/*/status`, with the sweeper on, with a durable
view slot and with a maximum age. All existing sweeper tests pass.

## 5. F2 — FI-1, failing views

1. Replace the memory fields of `Error::ViewEvicted` and `EvictionInfo` by a reason:

   ```rust
   pub enum EvictionReason {
       OutOfMemory { requested: usize, limit: usize },
       Failed(String),
       TooSlow { used: Duration, limit: Duration }, // F4
   }
   ```

   `full_view` becomes `cause`, the view where it started.
2. Add `evicts(&Error) -> bool` next to `ViewTerminalError`, without a wildcard (D1). It is
   `false` for I/O, corruption, full spill space, cancellation, and everything that a step cannot
   return, such as errors of the log.
3. `prepare_or_evict` evicts at once for these errors. Merging and trying again only helps if
   memory ran out.
4. `try_reserve_optimistic` returns `NeedsExactFallback` for them if the view is in memory.
   Durable views fail the commit as before.
5. An `ASYNC` in-memory view that fails reports `ViewEvicted` with the same reason.
6. Count evictions per reason in `InMemoryViewStats`. Mark IMV-25 as replaced in
   [the specification](../specs/inmemory.md#61-handling-a-refused-step).

**Exit check.** In `tests/in_memory_view_tests.rs`, one case per kind of error: division, overflow
of each number type, casts, invalid text, `SUM` and `COUNT` overflow, weight overflow, recursion
limit, duplicate recursive key and table functions. Each one runs on both commit paths, alone and
with a second view on top. The commit succeeds, both readers get the reason, and another view on
the same table equals its query. If the commit then fails for a different reason, the view stays
alive. An I/O error while reading the changes of a durable view still fails the commit.

## 6. F3 — FI-9 and FI-10

**`LIMIT` views**

1. `positive_range_iter` scans with batches of at most `offset + limit` rows.
2. `SpineTopKOp` remembers the key of the last row in the window, if the window is full. The step
   prepares the new key, and `apply_prepared` installs it. After a restart it is unknown until the
   first scan.
3. If the smallest changed key comes after it, skip both scans. An equal key does not count as
   after, because the window may contain only some copies of the last row.

**Merging**

4. `settle_ram_levels` leaves the largest run out if it is larger than all others together. IMV-17
   stays, so the memory bound does too.
5. Bring the levels in order at the end of creating a view. The first commit should not do that.
6. **Spread merges.** With 50 views, the trial still took 16 to 18 ms, because all views reach four
   small runs in the same commit. Give each commit a budget of bytes to merge, shared by all its
   views. A view over the budget keeps its runs and merges in a later commit. It merges anyway
   when it nears `RAM_MAX_RUNS` or IMV-17 requires it.

**Exit check.** The "Done when" numbers of both items with the benchmark. 100,000 random changes to
`LIMIT` views, with `OFFSET`, equal sort values, duplicate rows, windows that are not full and a
restart in between: after each commit, the view equals its query and the delivered changes add up
to it. Peak memory in `view-cdc-bench memory` does not grow.

**Known limit.** Once more than half of a view has changed, IMV-17 rewrites it in one commit, about
8 ms per 100,000 rows. The three cases of FI-10 do not reach this. Measure it and record it.

## 7. F4 — FI-2, a time limit

1. **`StepControl`.** Put the shared flag of a view behind a small type with a cause: dropped, too
   slow or statement cancelled. A lock protects changing it, so that ending a step can reset the
   flag unless the view was dropped. The flag itself stays an `AtomicBool`, so the more than 150
   places that poll it do not change.
2. Let the fast path poll the same flag (section 3, first row).
3. **A watcher thread per database**, started with the first view that has a limit. A step registers
   the CPU clock of its thread and removes it at the end. The watcher sleeps for the remaining time,
   reads the clock, and either sleeps again or sets the flag. CPU time never runs faster than real
   time, so it cannot fire too early. Without a registered step it waits without a time limit (FI-12).
4. A step that was stopped this way evicts the view with `TooSlow`. If the commit fails, the flag is
   reset and the view stays alive.
5. Pass the time already used from the fast path to the exact one, and to the second attempt after
   merging.
6. **Options.** `IN MEMORY (limit_bytes = N, limit_step_ms = N)`, a default in `ExecutionConfig`
   that is off, and `Transaction::set_view_step_limit` for one transaction. `view_memory_stats`
   reports the time of the last and the slowest step. `EXPLAIN DBSP` shows the limit.
7. Find loops that run for more than 10 ms without polling. Known: `first_positive_under_prefix`
   uses a flag of its own.

**Exit check.** The view of FI-2 with a limit of 50 ms: the commit ends within 60 ms on both paths.
The same for a join of all pairs, a recursion, a window, `STRING_AGG`, `MIN` with many deletions and
a table function. With twice as many busy processes as cores, no view is evicted. `DROP`, the limit
and a failing commit at the same moment, in the release concurrency suite. A commit without a limit
is not measurably slower.

## 8. F5 — FI-3, cancelling

1. Add `SqlSession::set_cancel_token`. The token applies to every later call, including `prepare`,
   `check_zset` and `apply_zset`. A token stays cancelled, so the host sets a new one.
2. Replace the private flags in [`executor.rs`](../src/sql/executor.rs) (three places) and in
   `src/ingest/` by the token. Poll it per batch when reading and per row when writing.
3. **Views in a commit.** A cancelled token sets the `StepControl` of every view that the commit is
   preparing. The commit then fails, and no view is evicted. From `execute_commit_stages` on, the
   token has no effect.
4. **`CREATE MATERIALIZED VIEW`.** Connect the token to the flag of the new circuit and disconnect it
   before the view is registered. Otherwise a later cancel would stop the finished view.
5. `CREATE TABLE AS`, `VACUUM` and `CHECKPOINT` poll it per page or batch. `CREATE INDEX` too, and
   gives its pages back.
6. Document that waiting for a lock is not cancelled, and what bounds it.

**Exit check.** A list of all statement kinds without a wildcard. Each is cancelled at random moments
and ends within 50 ms, also a view over all pairs of 3,000 rows. Afterwards the database equals a copy
in which the statement never ran, also after reopening it, and `pax-inspect verify` finds no lost page.
The same inside a transaction, which afterwards behaves as section 3 says.

## 9. F6 — FI-5 and FI-4

**Kinds of statements**

1. Add `StatementKind` and a `kind()` for `BoundStatement` without a wildcard, next to
   `refused_for_users` (D3).
2. `set_allowed` stores a set in the session. Check it after binding and before anything runs, for
   each statement of `execute_batch` and again when a prepared statement is executed. `apply_zset`
   and `check_zset` are `Write`. For a user, a refusal must not show whether a relation exists, so
   check the kind before looking up names, like `check_user_statement`.
3. `PreparedStatement::kind()` returns the same value.

**Readers**

4. Hash an unlimited right like ownership in `view_creator`, so that equal contents give equal hashes.
   This drops the materialized views of users at the next open, which the
   [compatibility policy](../AGENTS.md) allows.
5. Add `SqlSession::open_view_cdc_reader_with_snapshot`. It compares the hash of the session's user
   with the stored one. A view of the host has none, so a user cannot open it.
6. Store the user with the subscription. `revoke_views` compares the hashes of these users too and ends
   only their readers. Opening and revoking at the same time: compare the version of the rights while
   holding the lock that `change_rights` takes, as when creating a view.
7. Copy batches with `ExecBatch::detached`, and convert errors with `for_user`. The user learns that the
   view was evicted and why, but not the name of another view.

**Exit check.** One statement of each kind against all 64 sets, as text, prepared and in a batch. The
test with two apps from the store: after `REVOKE` for the second, its reader fails with `RightsChanged`,
nothing more arrives, and the first goes on. Revoke between every two calls, while opening, and in the
release concurrency suite. Add both features to the comparison of two databases from U3.

**After this phase, FRT can run apps that nobody has checked,** with the limits of F2 to F5 switched on.

## 10. F7 — FI-6, memory per user

1. Add `exec.in_memory_view_user_budget_bytes`, off by default. If it is set, the first view of a user
   claims this amount from the budget for a pool, and the last one returns it. Each view gets a child
   `MemoryManager` with `limit_bytes` as its upper bound.
2. If the pool is full, the view that needs more is evicted. Before that, merge its spines as today.
3. `is_ram_merge_due` compares with how full the pool is, not with the limit of the view.
4. `view_memory_stats` and `InMemoryViewStats` show the pool of a user.
5. Views of the host stay as they are. Update IMV-10 and IMV-11 in
   [the specification](../specs/inmemory.md#51-one-pool-per-view).

The budget still limits the number of **users**: 256 MiB have room for four pools of 64 MiB. The host
has to choose both numbers. Say so in the configuration documentation.

**Exit check.** 100 views of 200 rows each fit into 64 MiB, with random changes and open readers. A user
who fills the pool loses only own views. After dropping all views and closing all readers, nothing is
claimed anymore, also if creating a view failed.

## 11. F8 — FI-11, checkpoint and `VACUUM`

1. **Checkpoint.** Run `BufferPool::flush_all` once before taking `checkpoint_gate`. It is safe there,
   because evicting pages does the same. Repeat it while many pages are dirty, but at most three times.
   Sync the CDC log beforehand too. Under the gate, only what changed since is written.
2. **`VACUUM`.** Clean a limited number of pages, release `smo_lock`, and continue at a `RowId`, since
   pages can split in between. Determine the horizon again for each step.
3. Add `Database::vacuum_step(table, max_pages)`. It returns whether the table and its indexes are done.
   The position is kept in memory only. `VACUUM` calls it in a loop.
4. **Free empty leaves (D4, for F10).** Unlink an empty leaf from its parent and neighbour. A scan that
   has already collected its page ID may still read it, so it goes to the free list only after all scans
   that began earlier have ended. Do not free the leaf that takes new rows. One log record holds the
   changed pages and the freed one, as in `collapse_tree`.

**Exit check.** 1,000,000 changed rows: no commit waits longer than 10 ms during either. Crash after
every write and sync of both: the database opens, `pax-inspect verify` passes and all rows are there.
In the release concurrency suite, scans, inserts, deletes and `vacuum_step` run together.

**Risk.** A checkpoint syncs several files under the gate. On a slow disk, that alone can take more than
10 ms. Measure each sync separately. If needed, move all but the last ones out of the gate.

## 12. F9 — FI-11, `CREATE INDEX`

1. **Register, with a short block.** Reserve the ID, log the start, and add the index to the handles of
   the table in the state *building*. Writers maintain it from then on, but the planner, `SHOW` and the
   stored catalog do not know it.
2. **Fill, without blocking.** Read the table page by page and insert an entry for every row version,
   also of active transactions.
3. **Unique indexes.** After filling, writers start to check the index. Then go through it once, without
   blocking, and look for two live rows with the same key. Wait for transactions that wrote before the
   check began, without holding a lock.
4. **Publish, with a short block.** Log and install the catalog.
5. Active transactions no longer make it fail. `DROP TABLE`, `ALTER TABLE` and a second index with the
   same name are refused while an index is being built.
6. While an index is being built, a checkpoint does not truncate the log (section 3).
7. After an error or a cancel, remove the index from the handles first and then free its pages.

**Exit check.** The index equals one that was built while nothing else ran, under random writes, with
transactions open across every step and with `VACUUM` in between. A duplicate that appears at any step is
found, either by the build or by the writer. Crash and cancel at every step: no index and no lost pages.
With 1,000,000 rows, no commit waits longer than 10 ms. A `unique` index over existing duplicates fails as
before.

## 13. F10 — FI-7, a size limit

1. **Count.** Keep the real size per kind of file in memory: `data.pax`, `wal.log`, `cdc/`, `views/` and
   temporary files. Determine it when opening. `Database::stats` reports it, and also how much of
   `data.pax` is free.
2. Add `max_database_bytes`, off by default, and keep a part of it as a reserve:

   | Used | What still works |
   | --- | --- |
   | Up to the limit minus the reserve | Everything |
   | Up to half of the reserve | Files other than `wal.log` do not grow. Writes that find room in free pages work |
   | The rest | Only `DELETE`, `DROP`, `VACUUM`, checkpoints and undoing a transaction |

   Everything else fails with `Error::DatabaseFull`. Without room for the log in the reserve, freed
   pages would be of no use, because each write also needs the log.
3. Check before a statement and whenever a write needs a new page or more log, so that one large
   transaction cannot exceed the limit. Commits, recovery and catalog changes never fail because of it.
4. `UPDATE` counts as a write, because it adds a row version. A transaction that hits the limit can be
   rolled back.
5. Document the way out: delete, `VACUUM`, `CHECKPOINT`. The log only shrinks when no transaction is active
   and no index is being built.
6. How the error treats users. It must not show how much others store. **Determined:** a user gets
   `DatabaseFull` without the numbers, see [`for_user`](../src/rights/errors.rs).

`data.pax` never shrinks. After deleting, the database is as large as before but has free pages again.

**Exit check.** Fill a database to its limit with rows, indexes, long texts, CDC slots and many versions of
one row. In each case it becomes usable again as documented, also after a restart and after a crash at the
limit. The sum of all files never exceeds the limit. Test it with a small limit and never by filling the
disk.

## 14. F11 — Release checks

1. Run the benchmark against `7017bb2` and record both. Sessions, views and commits that use none of the new
   options must not be slower.
2. Do a security review of all changes. Write a hostile app as a test: it has a user, may create views and
   tries to stop another user for one minute with failing, slow, large and many views, long statements and
   rows. The other user's commits stay below 100 ms. Fix what it finds and add a regression test each.
3. Extend the comparison of two databases by the new functions and record the seeds.
4. Update the documentation: SQL, Rust API, errors, configuration, operations with
   [the advice for several apps](../docs/OPERATIONS.md#run-the-sql-of-several-apps), indexes, transactions,
   architecture, `AGENTS.md` for the new benchmark. Remove what FI-1 makes obsolete.
5. Set the status in the specification, and tell the
   [store specification](../../frt/specs/frt_store.md) what it no longer has to do itself.

The specification also lists what was not examined: random input for the parser, a panic during a commit and
a full disk. They are not part of this plan. Of these, the panic matters most, because an app might cause one.

## 15. F12 — FI-13, a specification

Write `specs/crates.md`. No code moves in this plan. A first look at `7017bb2`:

- **Most dependencies are about encoding.** In `src/dbsp`, 7 of the 10 files need only `cdc::codec` and
  `index::key`, that is, how keys are written as bytes. Moving these into a crate of their own probably
  solves most of it. The other three are `checkpoint.rs`, `circuit/mod.rs` (one type) and `view.rs`.
- **The rest is central:** commits, CDC and rights in `dbsp/view.rs`, table scans in `exec/mod.rs` and
  `exec/pipeline/scan.rs`, and in `src/sql` the executor, planner, temporary tables and rights.

The specification must say which crates exist, which trait provides tables to the planner and scans, how a view
runs without a database, what happens with spilling, and in which order the code moves. An example without
storage has to compile in the end: create a view, apply Z-sets, read changes.

## 16. Recording progress

[`frt_improvements_results.md`](frt_improvements_results.md) has a table with the state of each phase. Update it
when a phase begins, and when it ends add a section with:

- where each step is in the code
- differences from this plan and why
- measurements, with the numbers of `7017bb2` next to them
- checks that ran, with their results, also failed ones, and seeds
- which protection was removed to see a test fail
- what the next phase should know

## 17. Checks for every phase

The repository is on NFS, so keep build output and test databases on local disk:

```sh
export CARGO_TARGET_DIR=/var/tmp/fdb-frt/target TMPDIR=/var/tmp/fdb-frt/tmp
mkdir -p "$TMPDIR"
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests   # all but F1 and F12
```

Declaring `libc` in F4 changes `Cargo.lock` once. Print the seed of every random test. For each check that
protects something, remove it once in a separate copy and see a test fail. Tests with a time limit run alone
and in release mode, since they fail on a busy machine. Delete `/var/tmp/fdb-frt` after the last phase.

## 18. Main risks

| Risk | Where it shows | Response |
| --- | --- | --- |
| A step that was stopped or cancelled leaves the flag set, and the view never works again | F4, F5 | Only `StepControl` changes the flag. The concurrency test ends with a commit to every view |
| Resetting the flag loses a `DROP` | F4 | Both happen under one lock, and a dropped view is never reset |
| A loop does not poll, and a view exceeds its limit | F4 | Measure many kinds of views, not only the one of the specification |
| An error that should fail the commit evicts a view instead | F2 | Storage errors are listed, and tests inject them. Only in-memory views are affected, which hold no data of their own |
| Freeing a leaf while a scan still reads it | F8 | Delay freeing. If this gets too large, F10 can start with overflow pages, indexes and logs, and the limit then says so |
| Two transactions add the same unique key while the index is being built | F9 | Test every order of the steps with two writers |
| Delayed merges make views slow to read | F3 | `RAM_MAX_RUNS` still bounds it. Measure reads as well |
| A size check inside a commit breaks it halfway | F10 | Check only before the commit starts |
