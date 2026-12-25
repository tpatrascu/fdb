# Crate without storage — implementation results

- **Snapshot** — 2026-12-24, plan written at `5025b4a`
- **Specification** — [A crate for SQL, execution and views without storage](../specs/crates.md)
- **Plan** — [Phases Q1–Q10](crates_plan.md)

**Current status.** All phases are done: the files are in two crates, and an app can keep a view without a database, with parameters. All nine points of the specification are met. One target of the plan is not: in a sandbox, checking a join takes 0.12 to 0.16 ms instead of 0.1 ms ([Q10](#14-q10--release-checks)). C1 to C5 of the specification and P1 to P7 of the plan are determined.

## 1. Progress

| Phase | Step of the specification | State | Commit | Section |
| --- | --- | --- | --- | --- |
| Q1 — Baseline, layers, small things | 1 | Done, Q10 made the missing rounds of the baseline | `ca5c05c` | [5](#5-q1--baseline-layers-small-things) |
| Q2 — Queries and other statements | 2 | Done | `30292d8` | [6](#6-q2--queries-and-other-statements) |
| Q3 — Rights and ordinary views in the binder | 2 | Done | `b402629` | [7](#7-q3--rights-and-ordinary-views-in-the-binder) |
| Q4 — Planning | 3 | Done | `95cd50c` | [8](#8-q4--planning) |
| Q5 — Running | 4 | Done | `6419ffd` | [9](#9-q5--running) |
| Q6 — Spilling, helper threads, test hooks | 5 | Done | `cf0911f` | [10](#10-q6--spilling-helper-threads-test-hooks) |
| Q7 — Move the files | 6 | Done | `a8cb808` | [11](#11-q7--move-the-files) |
| Q8 — `LocalView` | 7 | Done | `256ed6a` | [12](#12-q8--localview) |
| Q9 — Parameters | 7 | Done | `e2eed3d` | [13](#13-q9--parameters) |
| Q10 — Release checks | 7 | Done | This commit | [14](#14-q10--release-checks) |

States: not started, in progress, done, or blocked with the reason.

## 2. Decisions

They are explained in [section 2 of the plan](crates_plan.md#2-decisions).

| # | Decision | State |
| --- | --- | --- |
| P1 | The probes of `profile.rs` move behind `test-hooks`, its tests stay | [Implemented in Q6](#10-q6--spilling-helper-threads-test-hooks) |
| P2 | Sources find the transaction through the context, `TableAccess: Any` | [Implemented in Q5](#9-q5--running) |
| P3 | Statements that are not queries get their own folder before the move | [Implemented in Q2](#6-q2--queries-and-other-statements) |
| P4 | Parameters keep their type until the circuit is checked | [Implemented in Q9](#13-q9--parameters) |
| P5 | `apply` merges and tries again before it refuses a change | [Implemented in Q8](#12-q8--localview) |
| P6 | Changes of a declared table that a view does not read are ignored | [Implemented in Q8](#12-q8--localview) |
| P7 | A small trait `ExecResources` keeps calls of `ExecContext::new` valid | [Implemented in Q5](#9-q5--running) |

## 3. Done when

The targets are from [section 9 of the specification](../specs/crates.md#9-done-when). "Before" is the state at `5025b4a`, or what the trial of the specification measured.

| # | Target | Before | After |
| --- | --- | --- | --- |
| 1 | The example runs, `cargo tree -p fdb-query` does not contain `fdb` | No such crate | [Yes since Q8](#12-q8--localview) |
| 2 | A view in the app equals the view in fdb and the query, after every step | Trial: 14 queries, at the end only | Yes, 31 queries after each of 240 random commits, [Q10](#14-q10--release-checks) |
| 3 | A value as `$1` gives the same as in fdb, for each type | Not tried | [Yes since Q9](#13-q9--parameters), with documented differences where fdb knows no type |
| 4 | Contents and next step are correct after a refusal at every point | Trial: a full pool and a division by zero | [Yes since Q8](#12-q8--localview) |
| 5 | Runs in a process that may not open files or start threads | Trial: with `bwrap` | Yes, as a test and with `bwrap`, [Q10](#14-q10--release-checks) |
| 6 | A wrong column is an error of `LocalQuery::new`, without rows | Trial: yes | [Yes since Q8](#12-q8--localview) |
| 7 | Step of one row on 10,000 rows below 1 ms | Trial: median 4 to 62 µs, slowest 0.7 ms | Median 3 to 54 µs, slowest 0.68 ms, [Q10](#14-q10--release-checks) |
| 7 | Creating a search on 10,000 rows below 5 ms | Trial: 1.5 to 1.7 ms | 1.1 to 1.4 ms, [Q10](#14-q10--release-checks) |
| 8 | `pax-bench`, `live-view-bench`, `rights-bench` within 3% or their variation | [Baseline](#baseline) | Within their variation, which is larger than 3%, [Q10](#14-q10--release-checks) |
| 9 | All tests still exist and pass | 1,759 passed, 10 ignored, [recorded in F12](frt_improvements_results.md#16-f12--specification-for-crates). 1,768 names in 60 programs | 1,822 passed, 10 ignored. 1,831 names, two of the old tests have a new name, [Q10](#14-q10--release-checks) |

Files that move and still name something that stays, as counted by `layer_tests.rs`:

| | Start | Q1 | Q2 | Q3 | Q4 | Q5 | Q6 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Files, without the probes of `profile.rs` | 53 | 16 | 12 | 10 | 9 | 5 | 0 |
| Names in these files | 168 | 101 | 58 | 53 | 19 | 10 | 0 |
| Files whose tests do | 15 | 10 | 10 | 10 | 10 | 9 | 0 |
| Files that use the probes, with tests | 38 | 38 | 38 | 38 | 38 | 37 | 0 |
| Files that stay with an `impl` that must not | 4 | 3 | 0 | 0 | 0 | 0 | 0 |

Since Q7 the compiler checks this. "Start" is the test of Q1 on the code of `5025b4a`. The plan says 36 files, because the script for it did not follow `use super::*` and `pub use`.

## 4. Findings while planning

Found by reading the code at `5025b4a` and with a script that resolves paths. Nothing was compiled, run or measured for the plan.

**Where the specification does not match the code:**

- **`profile.rs` cannot simply stay.** Only tests use it, but 34 files that move call it in test builds, and so does `page/pax_leaf.rs`, which stays. Its own tests open a database, and the specification does not list them among those that do.
- **A source cannot hold the transaction.** `BoxedSource` and `BoxedOp` must be `'static`. The specification does not say how a scan of fdb then reads pages. The trial had not examined it.
- **Ordinary views are not bound with `SavedCatalog`,** but with `OrdinaryCatalog`. The first one is for materialized views and refuses ordinary views inside a definition.
- **`grow` and `shrink` are not enough for `SpillAccounting`.** The same code writes checkpoints of views, which count as files of views and are reserved until they are written.
- **Expressions lose the type of a parameter twice.** The specification adds one while binding. The optimizer has expressions of its own, which infer types again.
- **`ExecutionConfig::validate` depends on `dbsp/step.rs`,** which stays. The specification does not mention it.
- **`ExecContext::new` cannot keep its signature,** although goal 4 promises that fdb does not change for its users, and a test calls it. With one more small trait, such calls still compile. The public methods `db()` and `txn()` of the context do go away. Nothing in the tests, the programs or FRT uses them.

**What the plan adds:**

- **A test that only looks for paths is not enough.** The files of the binder begin with `use super::*`. `preprocess.rs` uses `Database` and `SessionCatalog` that way, without a path that a test could find.
- **A `LocalView` would refuse changes that fdb accepts.** fdb merges the state and tries again before it gives a view up. That code is in `dbsp/view.rs`, which stays.
- **Which queries a view accepts is decided in `sql/views.rs`,** which stays as well. Without a common function, `LocalView` would need a copy, and both could drift apart.
- **Half of the files depend only on the codec.** Of the 36, 19 use it, and 18 of them nothing else that stays.
- **No other work is open.** All three local branches besides `main` are completely contained in it.

## 5. Q1 — Baseline, layers, small things

Nothing changes for a user of fdb. No stored byte changes.

### Where it is

| Step | Code |
| --- | --- |
| Test of the layers | [`tests/layer_tests.rs`](../tests/layer_tests.rs) |
| Columnar block, `EncodedKeys` | [`exec/block.rs`](../crates/fdb-query/src/exec/block.rs). CDC entries and frames stay in [`cdc/codec.rs`](../src/cdc/codec.rs) |
| `RowConflict`, `ConflictKind` | [`error.rs`](../crates/fdb-query/src/error.rs) |
| `StatementKind`, `RelationId`, `ViewRefreshMode`, `ViewTableBinding` | [`types.rs`](../crates/fdb-query/src/types.rs) |
| `RowIdBounds` | [`exec/pipeline/scan.rs`](../crates/fdb-query/src/exec/pipeline/scan.rs) |
| Encoding of `RelationId` | `encode_relation_id` and `decode_relation_id` in [`ingest/subscription.rs`](../src/ingest/subscription.rs) |
| Cursors over pages, `LeafFilter` | [`exec/cursor.rs`](../src/exec/cursor.rs) |
| Statistics of a database, `CatalogStats` | [`sql/stats.rs`](../src/sql/stats.rs) |
| `check_prefix` as a function | [`cdc/subscription.rs`](../src/cdc/subscription.rs) |
| Whether time limits are supported | `Database::open` in [`db/mod.rs`](../src/db/mod.rs) |

The old paths are still valid, for example `fdb::cdc::codec::BLOCK_MAGIC` and `fdb::ingest::RelationId`.

### Differences from the plan

- **The test resolves names instead of forbidding `use super::*`.** It follows `use`, globs and `pub use` like the compiler. So it reports what a file really uses from its parent, and the binder could be checked from the start. The rule in the plan would only have listed its ten files.
- **It also checks the tests in the files that move,** with a list of their own, since they have to compile in Q7 too.
- **`AbelianGroup` moved too,** from `dbsp/mod.rs` to `dbsp/zset.rs`. The plan did not mention it.
- **`ColumnPredicate`, `ArrowPaxBatch` and `PaxScanConfig` stay in `exec/mod.rs`.** Expressions and `ExecutionConfig` use them, and they do not depend on pages.
- **`binder/kind.rs` is on the list of what stays,** since only `StatementKind` had to move.
- **The benchmarks ran for two rounds instead of four.** They are not needed for a phase that only moves code, and the old version has to run again in Q5 anyway, in turns with the new one.

One thing is different for a caller: `ExecutionConfig::validate` no longer fails if the system cannot limit the time of a step. `Database::open` still does.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All 61 test programs, debug build | 1,764 passed, 0 failed, 10 ignored |
| Names of the tests against `5025b4a` | None of the 1,768 is lost. 10 moved with their code, from `cdc::codec` to `exec::block` and from `exec` to `exec::cursor`. 6 are new, all in `layer_tests.rs` |

- **The unit tests ran in two parts.** With two threads they were too slow, so the program was stopped after 609 tests and the other 396 ran with six threads. Together these are all 1,005.
- The release run of `concurrency_tests` is not part of Q1. The debug run passed.

- **Only moved.** Without `use` lines, the added and removed lines are the same except for changed paths, formatting, one helper that tests in both files need, and the three intended changes: `check_prefix`, the encoding of `RelationId` and the check in `Database::open`.
- **Stored data.** The programs of `5025b4a` and of Q1 each wrote a database with all kinds of columns, indexes, views, a user and a right. Each opened the database of the other. All answers are the same, and `pax-inspect verify` passes in both directions.

### Protections removed

The test of the layers failed for each of these in a copy of `src/`: a path to `Database` in `exec`, `Database` through `use super::*` in the binder, a name of `sql/mod.rs` in `sql/ir`, `DbConfig` in a test, an `impl ExecBatch` in `db`, an `impl Display` for `PlanGraph` in `db`, a new use of a probe, a new file in `dbsp`, and an exception that is no longer needed. The test contains small examples of each rule as well.

### Baseline

`5025b4a`, release profile, one benchmark at a time. Small programs ran next to round 2. All values are medians, except for `pax-bench`.

| Case | Round 1 | Round 2 |
| --- | --- | --- |
| `live-view-bench`: commit with 1 view, all rows match, ms | 0.018 | 0.018 |
| 100 views, all rows match, ms | 0.725 | 0.791 |
| 100 views, 200 rows each, ms | 0.300 | 0.305 |
| `LIMIT 1000`, change inside, ms | 0.707 | 0.737 |
| 10 views with 20,000 rows, all rewritten, ms | 0.080 | 0.078 |
| Reading one of 50 views, ms | 3.413 | 3.396 |
| `rights-bench`: `SELECT` by primary key, prepared, host, µs | 6.6 | 6.2 |
| The same as text, host / user with a condition, µs | 84.7 / 133.0 | 79.1 / 125.3 |
| Join of 100 rows, prepared, host, µs | 601 | 598 |
| `SUM` over 50,000 rows, prepared, host, µs | 467 | 456 |
| Z-set that updates one row, host, µs | 15.8 | 15.1 |
| `pax-bench`, 32 KB: 20,000 inserts, ms | 43.9 | 46.6 |
| 5,000 point reads, ms | 4.16 | 4.06 |
| Scan of 2 / 6 columns, ms | 0.63 / 1.98 | 0.67 / 2.09 |

**3% is less than the variation.** Two rounds of the same program differ by 5 to 8% in most cases of `rights-bench`, by up to 23% for a Z-set with a durable view, and by 6 to 22% in `pax-bench` with 16 and 32 KB pages. So Q5 and Q7 need both versions in turns and more rounds, or cannot show 3%.

**One result of the old code is unexplained.** In round 1, a `CHECKPOINT` during the maintenance part took 23.5 s and held up a commit for 4.4 s. In round 2 it took 0.3 s, with 18 ms for the slowest commit. It may be the disk, which had just written several GB of build output. This is not related to Q1, but it should be watched.

### For the next phases

- **Q2** can work through the lists `USES`, `JOINTS` and `IMPLS` of `sql/binder/`. A name disappears from them when its last use does, and the test then says that the exception is no longer needed.
- `layer_tests.rs` does not know types. If a method returns something of the storage, only the place that names the type is found. The compiler finds the others in the rehearsal of Q6.
- The unit tests are one program and take longest. Give them most of the threads, or split them by name.

## 6. Q2 — Queries and other statements

Only code moved. Nothing changes for a user of fdb, and `fdb::sql::binder` still has all its public names.

### Where it is

| Step | Code |
| --- | --- |
| Queries and their expressions | [`sql/binder/`](../crates/fdb-query/src/sql/binder/mod.rs) |
| All other statements, `bind_statement` | [`sql/statement/`](../src/sql/statement/mod.rs) |
| `BoundStatement` and the types for writing | [`statement/hir.rs`](../src/sql/statement/hir.rs) |
| Own commands, options, splitting scripts | [`statement/parse.rs`](../src/sql/statement/parse.rs) |
| `parse_single_statement`, extensions of CTEs | [`binder/preprocess.rs`](../crates/fdb-query/src/sql/binder/preprocess.rs) |
| `SavedCatalog`, `RelationCatalog` for the database and a session | [`statement/catalog.rs`](../src/sql/statement/catalog.rs) |
| `QueryBindings`, `ExpandedView` | [`binder/hir.rs`](../crates/fdb-query/src/sql/binder/hir.rs), next to `BoundQuery` |
| `is_plain_select`, `has_limit_all` | [`binder/query.rs`](../crates/fdb-query/src/sql/binder/query.rs) |
| `ViewExpansion` | [`binder/scope.rs`](../crates/fdb-query/src/sql/binder/scope.rs) |
| `reject_ordinary_sources` as a function | [`statement/ordinary.rs`](../src/sql/statement/ordinary.rs) |

### Differences from the plan

- **Conditions for CDC and rights** have a file of their own, [`statement/predicate.rs`](../src/sql/statement/predicate.rs). The plan did not say where they go. Only fdb needs them.
- **`expand_view` and `rights_changed` are exceptions too.** The plan names only `ordinary_database`, `registered_view` and `ReadAccess` for Q3, but `scope.rs` also calls these two. Q3 removes them with `view_error`.
- **`planner.rs` has more exceptions than before,** 34 names instead of 14, since `BoundStatement` and its types now count as staying. They were there before, but in a file that moves. Q4 separates them.

### Exceptions left

| File | Names |
| --- | --- |
| `binder/catalog.rs` | `Database`, `ReadAccess` |
| `binder/scope.rs` | `ReadAccess`, `expand_view`, `rights_changed` |

These are 5 names in 2 files, after 68 names in 6 files. No `impl` is left that another crate does not allow. The only connection between both parts is `pub use super::statement::*` in `binder/mod.rs`.

The binder makes 47 names available to `statement/`, in one list at the top of [`statement/mod.rs`](../src/sql/statement/mod.rs). In Q7 they have to be public in `fdb-query`.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All 61 test programs, debug build | 1,763 passed, 1 failed, 10 ignored |
| `concurrency_tests` again, while other programs ran | 35 passed, 1 failed, a different test |
| `concurrency_tests` again, alone | 36 passed |
| Names of the tests against `5025b4a` | None of the 1,768 is lost. One more moved with its code, from `binder::user` to `statement::user` |

- **First failure:** `no_reader_sees_a_row_after_its_right_was_revoked` had not read a single snapshot of a slot. Nobody saw a hidden row. Three runs each with the old and the new code, at the same time, passed.
- **Second failure:** `time_limits_race_drops_and_failing_commits` found wrong contents in a view. **This is a bug of fdb that is older than Q1,** see below. The code of `5025b4a` failed in the same way in 1 of 144 runs. Q2 does not touch this code.

- **Only moved.** A comparison of all added and removed lines, without order, finds only imports, visibility, module comments, the path `super::parse`, and `reject_ordinary_sources`.
- **Links in comments and documents** all lead somewhere, except for two in `GLOSSARY.md` and `SQL.md` that were wrong before. The documents name the files where things are now. Two of them named a function that no longer exists.

There are no measurements, because no code that runs has changed.

### A bug found: a new view in memory can lack commits

**A view with `limit_step_ms` can be created without some of the commits that came meanwhile. It stays wrong, without an error.** Q2 did not cause this. It was fixed after Q2, in a commit of its own.

- **Cause.** `replay_view_seed_tail` in [`db/views.rs`](../src/db/views.rs) first reads a burst of commits and then applies it. If the time limit ends while it reads, it returns `Cancelled` without setting the reader back. Since F11, `create` then tries again and goes on after the commits that it never applied. If applying them is what fails, the reader is set back, so that case is correct.
- **Proof.** A test that adds 200 commits right before the end of the creation fails in 20 of 20 runs. With `reader.rewind_to(start)` before that `return`, it passes in 20 of 20.
- **Who is affected.** Only views in memory with a limit for the time of a step, created while others write. Without a limit, nothing tries again after `Cancelled`.
- **Fix.** The reader is now set back after every error while it reads, and the test is part of the suite. See the [bug report](../review/ca5c05c/VIEW_SEED_TIMEOUT_LOSES_COMMITS_BUG.md).

### Protections removed

In copies of `src/`, the test of the layers failed for each of these: `BoundStatement` and `SessionCatalog` through `use super::*` in the binder, a path to a type of `rights/`, `SavedCatalog` in `binder/catalog.rs`, an `impl BoundQuery` in `statement/`, and an exception that is no longer needed. A type of the binder in `statement/` is allowed.

The first attempt found none of them. The test had been compiled for the original folder, whose path is fixed when it is compiled. Compile it again for each copy.

### For the next phases

- **`no_reader_sees_a_row_after_its_right_was_revoked` failed by chance. Corrected after Q2.** It needs at least one snapshot of a slot, but made a fixed 159 changes of rights. In 20 runs, ten at a time, it read as few as 2. Now it goes on until each case has occurred 11 times, for at most two minutes. What it checks is the same. Under load it needs 183 to 257 changes. 24 of 24 runs passed, twelve at a time.
- **`an_async_view_catches_up_after_there_is_room_again` failed by chance as well. Corrected after Q2.** It was the test, not fdb:
  - **Cause.** `data.pax` never shrinks, so only about 200 KB are left for all other files. While the view merges its state, it needs room for the old and the new files, and a write at that moment is refused. This is the documented behavior of a limit that all share. The same write worked 0.1 s later in all 13 failures of 100 runs.
  - **Correction.** After a refusal, the view has to catch up, and after a `CHECKPOINT` the same write has to work. 60 of 60 runs passed under the same load. A write was refused in 5 of them, and at least 60 KB were free afterwards.
  - **What did not help.** Emptying the table of the view after each round: 5 of 300 runs still failed.
- The tests ran in 13 minutes, next to other work on the computer, six programs at a time with the slowest first and the unit tests in four parts.

## 7. Q3 — Rights and ordinary views in the binder

The binder knows neither the database nor the rights anymore. Nothing changes for a user of fdb, and every error has the same text as before.

### Where it is

| Step | Code |
| --- | --- |
| `ReadAccess` as plain data: relation, columns, condition | [`binder/catalog.rs`](../crates/fdb-query/src/sql/binder/catalog.rs) |
| `ReadRight`, the right behind it, for `policy.rs` and lists | [`rights/mod.rs`](../src/rights/mod.rs) |
| `OrdinaryView`, `OrdinaryViews`, `ViewFailure`, `expand_definition` | [`binder/ordinary.rs`](../crates/fdb-query/src/sql/binder/ordinary.rs) |
| `OrdinaryViews` for the database, `OrdinaryCatalog`, `expand_view` | [`statement/ordinary.rs`](../src/sql/statement/ordinary.rs) |
| The texts of all errors | [`db/tests/view_errors.rs`](../src/db/tests/view_errors.rs) and [`view_errors.txt`](../src/db/tests/view_errors.txt) |

### Differences from the plan

- **The three methods for ordinary views are a trait of their own,** `OrdinaryViews`. `RelationCatalog::ordinary_views` returns it, or `None`. A catalog without ordinary views, such as `SavedCatalog` and later that of a `LocalView`, then has no methods that are never called.
- **`view()` returns an `OrdinaryView`, not an `Arc`.** The entry of the catalog is copied once, as before.
- **`OrdinaryView` has the ID of the creator.** The binder does not use it, but gives it back when it asks for the catalog. Looking the view up again could find another one.
- **`read_access` has no default either.** The plan says this only of `registered_view`. A catalog that forgot it would have shown all rows.

### Exceptions left

None in `sql/binder/`, after 5 names in 2 files. Its only connection to `sql/statement/` is still `pub use super::statement::*`. The binder makes 50 names available there.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| Files of `permission_*_tests.rs`, `db/tests/rights.rs`, tests in `rights/` | Not changed, all pass |
| Errors for the host and two users, 242 lines | The same with the code of `5025b4a` and with Q3 |
| All 61 test programs, debug build | 1,767 passed, 1 failed, 10 ignored |
| `concurrency_tests`, release build | 36 passed |
| Names of the tests against Q2 | None is lost. Two are new, both in `view_errors.rs` |

- **The failure is older than Q1.** `a_snapshot_and_large_commits_of_a_database_arrive_complete` in `ingest_frame_tests.rs` asks for the output of a view once, without waiting for the thread that writes it. With 32 at a time, 23 of 200 runs failed with the code of `5025b4a` and 22 of 200 with Q3. With `next_event_blocking` instead of `next_event`, 200 of 200 passed. It was corrected with [Q5](#9-q5--running).
- **Dropped and replaced views.** A catalog that wraps the real one runs statements at two points: after the rights were looked up, and after a view was found but before it is bound. So these cases need no luck.

### Protections removed

Each was switched off in a copy, and at least one test failed:

| Without | Failed |
| --- | --- |
| The check that a name meant the same twice | Only `view_errors.rs` |
| The condition | 9 in `permission_read_tests.rs`, 5 in `permission_view_tests.rs` |
| The list of columns | 6 and 3 there, and `view_errors.rs` |
| Hiding `_row_id` | Only `view_errors.rs` |
| `OrdinaryViews::error` | `view_errors.rs`, 1 in `permission_view_tests.rs` |
| Its part for the views of a user | The same |
| The rights of the creator of an ordinary view | `view_errors.rs`, 5 in `permission_view_tests.rs` |
| The rights of the creator of a materialized view | `view_errors.rs`, 9 in `permission_view_tests.rs` |

**No test noticed the first and the fourth before Q3.**

### Review

`/security-review` could not start, since the repository has no `origin/HEAD`. Instead, the author of the change read the whole difference once more and found nothing. The function that binds a definition is the same except for names, and the errors are converted in the same order. **Nobody else has reviewed it.** `git remote set-head origin main` would make the command work. It then compares everything since `origin/main`, not only Q3.

## 8. Q4 — Planning

The planner of queries knows no database anymore. Nothing changes for a user of fdb, and every plan is the same as before.

### Where it is

| Step | Code |
| --- | --- |
| From a bound query to a `PipelinePlan`: `plan_query`, `PlanCatalog`, `PlanStamps`, `PhysicalLowerer` | [`sql/planner.rs`](../crates/fdb-query/src/sql/planner.rs), 3,066 lines with tests |
| Statements, `PreparedStatement`, `PhysicalPlan`, `PointGet`, plans of `UPDATE` and `DELETE`, `EXPLAIN` | [`sql/statement_plan.rs`](../src/sql/statement_plan.rs), 2,076 lines |
| `PlanCatalog` for a session of fdb | [`sql/stats.rs`](../src/sql/stats.rs) |

The old paths are still valid, for example `fdb::sql::planner::PhysicalPlan`.

### Differences from the plan

- **All three methods of `PlanCatalog` are used, not two.** A scan of a materialized view asks for its columns. The plan had missed that.
- **`plan_query` has two halves,** `optimize_query` and `OptimizedQuery::plan`. A plain `SELECT` needs the graph in between, because reading one row by its key never becomes a pipeline. `EXPLAIN LOGICAL` needs only the first half. Everything else that contains a query calls `plan_query`: `INSERT ... SELECT`, `CREATE TABLE AS`, `MERGE`, `UPDATE` and `DELETE` with a join, and triggers. Before, each had its own copy of these steps.
- **`plan_query` also returns the tables and views that it depends on,** not only the indexes. They have to be collected before the optimizer removes a table, so the caller could not do it. `PlanStamps` replaces three lists that every function passed on.

### Exceptions left

None in `sql`, after 34 names in `planner.rs`. Its only connection to `statement_plan.rs` is `pub use`, for the old paths.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All 61 test programs, debug build | 1,771 passed, 0 failed, 10 ignored |
| Names of the tests against Q3 | None is lost. Three are new, all in `planner.rs` |
| Plans of 372 tests against `5025b4a`, about 64,000 | The same |
| Planning in `rights-bench` | Not measured, benchmarks were skipped for this phase |

- **How the plans were compared.** Copies of both versions wrote down every plan they made: the text of `EXPLAIN`, the tables, views and indexes that it depends on, and the names and types of the columns. Then 18 test programs ran with both, among them the three that the plan names.
- **What was not the same.** Registrations of views get other numbers in every run. Three tests in `size_limit.rs` repeat the same statements until the disk is full, so their number varies. Threads without a name choose random ranges.
- **The planner without a database.** The new tests plan queries with a catalog that has no database, statistics or indexes. They also check that a plan still depends on a table that the optimizer removed, and that a view that was created again is refused.

## 9. Q5 — Running

A running query knows no database anymore. It asks a `TableAccess` for its tables, and in fdb that is the transaction of the statement.

### Where it is

| Step | Code |
| --- | --- |
| `TableAccess` with `TableScan`, `IndexScan` and `IndexJoin`, and `ExecResources` | [`exec/pipeline/access.rs`](../crates/fdb-query/src/exec/pipeline/access.rs) |
| Their implementation for fdb, and the choice between index and table when a query starts | [`exec/storage/mod.rs`](../src/exec/storage/mod.rs) |
| `PaxMorselSource`, `IndexScanSource` and the bounds of index keys, with their tests | [`exec/storage/scan.rs`](../src/exec/storage/scan.rs) |
| `IndexNestedLoopJoinOp` | [`exec/storage/inlj.rs`](../src/exec/storage/inlj.rs) |
| Tables and views in memory, for tests | [`exec/pipeline/memory_tables.rs`](../crates/fdb-query/src/exec/pipeline/memory_tables.rs) |

`fdb::exec::pipeline` still exports the three types. Their longer paths, such as `fdb::exec::pipeline::scan::PaxMorselSource`, are gone, and so are `ExecContext::db()` and `txn()`. Nothing in the tests, the programs or FRT used them.

### Differences from the plan

- **The bounds of index keys moved too.** `index_key_bounds` and what it needs are only used by fdb. They are now next to the source that reads the index.
- **The tables in memory are also a catalog,** so that a test can bind, plan and run a query with them. For now they are only compiled for tests. Q6 puts them behind `test-hooks`, as it does with the other helpers.
- **The tests of `IndexNestedLoopJoinOp` are still in `join/tests.rs`.** They open a database and move in Q6 with the others that do.

### A gap in the layer test

`layer_tests.rs` did not follow an export that begins with the same module as the path that led to it. For example, `crate::exec::pipeline::X` was not found if `pipeline` contains `pub use crate::exec::storage::X`. This is fixed and has a test. It had not hidden another dependency.

### Exceptions left

`exec/pipeline` has only `Reserve` in `pool.rs`, the probes, and tests that open a database. The other nine names are in the spill layer. All are for Q6. `pub use` of the three types in `pipeline/mod.rs` stays until the files move.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All 61 test programs, debug build | 1,776 passed, 0 failed, 10 ignored |
| Names of the tests against Q4 | None is lost. Eight moved, one was renamed, five are new |
| `concurrency_tests`, release build, LTO off | 36 passed |
| `EXPLAIN ANALYZE` and results of 25 queries against `5025b4a` | The same plans, rows, scanned rows and spill files |
| Instructions per query against `5025b4a` | Within 3% |
| `pax-bench`, `live-view-bench` | Not run, see below |

- **The 25 queries** read tables with and without filters, by an index, by a join over an index, from a view, from temporary tables and in recursions. One prepared statement reads the index or the table, depending on its parameters.
- **Why not the two benchmarks.** The scans of `pax-bench` use the cursors directly, and what `live-view-bench` measures are mostly circuits of views. Neither runs much of what Q5 changed. A program of its own did instead, built from both versions with the release profile.
- **Time was not precise enough.** The same program differed by up to a factor of 2 between two runs. Over four alternating pairs, no case was clearly slower. So instructions were counted on one thread, which does not depend on the load:

| Query | Old | New |
| --- | --- | --- |
| Table with 5 rows | 32,687 | 32,656 |
| One row by an index | 40,439 | 41,394 |
| Join of 5 rows over an index | 669,158 | 676,233 |
| View with 5 rows | 15,044 | 15,038 |
| 5,000 rows with a filter | 875,936 | 876,960 |

The first two are averages of five runs, which differ by about 4%. The others were counted once.

### Two unreliable tests corrected

In the first full runs, one test failed in each build. Neither failure comes from Q5. Both tests are corrected in a commit of their own, and the runs in the table are from after that.

- **`clients_of_views_converge_while_others_write` stopped reading too early.** The clients without a durable slot finish their steps at about commit 700, the others much later. Meanwhile nobody read the feeds of the first ones. A feed holds 4,096 changes, and if the computer is so busy that more arrive, it expires with `CdcSlotExpired`, as it should. Clients that are done now keep reading until all are done.
- **Proof.** With room for only 300 changes, the test failed in 2 of 2 runs with the code of `5025b4a` and in 2 of 2 with Q5, always for the same feed. With the correction, all 4 such runs passed.
- **`a_snapshot_and_large_commits_of_a_database_arrive_complete`** did not wait for the thread that writes the output of a view, see [section 7](#7-q3--rights-and-ordinary-views-in-the-binder). It failed in 10 of 60 runs with the old code and in 15 of 60 with Q5. Now it waits, and 200 of 200 runs passed, 32 at a time.

## 10. Q6 — Spilling, helper threads, test hooks

Nothing that moves names something that stays anymore, also not in tests. A copy in which the files have moved compiles, and its unit tests pass.

### Where it is

| Step | Code |
| --- | --- |
| `SpillAccounting` | [`exec/spill/accounting.rs`](../crates/fdb-query/src/exec/spill/accounting.rs), implemented by `DiskUsage` in [`storage/usage.rs`](../src/storage/usage.rs) |
| What helpers take over from the thread that they help | `ExecThreadPool::passing_on` in [`exec/pipeline/pool.rs`](../crates/fdb-query/src/exec/pipeline/pool.rs), used by `Database::open` with `Reserve::pass_on` |
| Feature `test-hooks` | [`Cargo.toml`](../Cargo.toml). Nobody switches it on yet |
| Counting allocator | [`test_alloc.rs`](../crates/fdb-query/src/test_alloc.rs) |
| Tests of queries that need a database | [`exec/database_tests/`](../src/exec/database_tests/mod.rs), from `profile.rs`, `pipeline/recursive.rs` and `pipeline/read_sweep_tests.rs` |
| Tests of the index join | [`exec/storage/inlj_tests.rs`](../src/exec/storage/inlj_tests.rs) |
| Two tests of the statistics | [`sql/stats.rs`](../src/sql/stats.rs) |

### Differences from the plan

- **`grow_kept` takes `self: Arc<Self>`.** What it returns has to keep the counter alive.
- **There is one counting allocator, not one per crate.** `test_alloc.rs` moves and is behind `test-hooks`. After Q7, fdb uses it from `fdb-query` and only declares it as its own global allocator. With two copies, hooks of `fdb-query` would read counters that nobody increments while tests of fdb run.
- **`profile.rs` moves completely.** Three of its 11 tests need no database and stay with it. The other eight are in `database_tests/`.
- **Three tests of joins were split,** since only their last part was about the index join: nullable output, batches with weights, and invalid arguments. `join_operators_validate_key_and_inlj_invariants` is now called `join_operators_validate_key_invariants`.
- **`pipeline/scan.rs` had no test with a database left.** They moved in Q5.
- **The pool of `for_spill_eval` passes nothing on,** as planned. This changes nothing: only stages of pipelines start helpers, and those contexts never run one.

### Exceptions left

None. `USES`, `TEST_USES` and `IMPLS` are empty, and the list of files with probes is gone. `JOINTS` has the lines that hold both parts of a module together. They disappear in Q7.

### Rehearsal of Q7

A script makes a copy of the repository in which 159 files are in `crates/fdb-query`, writes the `mod.rs` files that both crates need, and compiles both.

| Check in the copy | Result |
| --- | --- |
| Both crates with all their tests | Compile. No dependency was missing, only hooks for tests |
| Unit tests | 568 in `fdb-query` and 451 in `fdb` passed, 1 ignored. Together the same names as in the repository |
| Names that must become `pub` | 377 of about 1,030 items with `pub(crate)`, in 71 files. 32 of them are fields |

- **Compiling was not enough.** `HashJoinState::recursive_build` was only set in `#[cfg(test)]`, but read behind `test-hooks`. That compiled, and a test of fdb then counted nothing. Only running the tests of the copy showed it.
- **How the names were counted.** Starting with the present visibility, a name became `pub` whenever an error of the compiler mentioned it, until none was left. Two items with the same name both count, so the number is slightly too high.
- **The integration tests** were compiled in the copy, but not run.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets` | Clean |
| All 61 test programs, debug build | 1,780 passed, 0 failed, 10 ignored |
| Names of the tests against Q5 | None is lost. 27 moved, one was renamed, four are new |
| `concurrency_tests`, release build, LTO off | 36 passed |
| Lines removed from `src/` that appear nowhere else in it | Only `use`, attributes, headings, and the code that was replaced |

`cargo clippy --features test-hooks` reports hooks that nobody uses, because they are `pub(crate)` and only tests call them. In Q7 they become `pub`.

### Protections removed

Without `passing_on` in `Database::open`, `helpers_may_use_as_much_of_the_reserve_as_the_thread_that_they_help` fails: the thread that starts the stage may write, its three helpers may not. No other test of the size limit noticed it. The same test checks that the helpers do not keep the permission.

### For the next phases

- **The scripts are in `/var/tmp/fdb-crates`:** `rehearse.py <repository> <copy>` moves the files, `minpub.py <copy> <repository>` finds the names that must become `pub`. The first one makes every `pub(crate)` public, which is only good enough for a rehearsal.
- **Run the unit tests of both crates after moving,** not only the compiler, for the reason above.
- **A new hook that tests of fdb use** needs `test-hooks` wherever it is set, called or read.

## 11. Q7 — Move the files

Types, SQL queries, execution and circuits are in [`crates/fdb-query`](../crates/fdb-query/src/lib.rs). The compiler now makes sure that they do not use storage. Nothing changes for users of `fdb`.

### Where it is

| Step | Code |
| --- | --- |
| Workspace with both crates as `default-members`, versions of Arrow and `sqlparser` in one place | [`Cargo.toml`](../Cargo.toml), [`crates/fdb-query/Cargo.toml`](../crates/fdb-query/Cargo.toml) |
| Modules with contents in both crates | [`src/exec/mod.rs`](../src/exec/mod.rs), [`src/sql/mod.rs`](../src/sql/mod.rs), [`src/dbsp/mod.rs`](../src/dbsp/mod.rs), [`src/index/mod.rs`](../src/index/mod.rs), [`src/lib.rs`](../src/lib.rs) |
| Which file belongs to which crate, allowed dependencies, who switches on `test-hooks` | [`tests/layer_tests.rs`](../tests/layer_tests.rs) |
| Search for code that creates files, in both crates | [`tests/file_mode_tests.rs`](../tests/file_mode_tests.rs) |
| Every relative link in the documents leads to a file | [`tests/docs_tests.rs`](../tests/docs_tests.rs) |

### What changed in the moved files

159 files moved. 134 of them are the same apart from visibility. The other 25 differ in this:

- paths of names that were at the root of `fdb`, such as `crate::RecursionLimitKind`
- the lines that held both parts of a module together, which are now in `fdb`
- lists of exports, split where only a part became public
- line breaks, where `pub` is shorter than `pub(crate)`

After that, links in comments that would lead from `fdb-query` to `fdb` became plain names. No function body changed.

**332 lines became `pub`,** in 53 files: 231 functions, 47 types, traits and constants, 30 fields, 15 exports, 7 modules and 2 thread locals. All have `#[doc(hidden)]`. The rehearsal counted 377, because it went by name. This time, the place that the error of the compiler points at decided. Eight of them are not named in `fdb`: they are types in the signatures of others.

### Differences from the plan

- **`layer_tests.rs` also checks the dependencies of `fdb-query`,** because an app gets each of them, and that only `dev-dependencies` switch on `test-hooks`.
- **`cargo clippy` runs a second time without `--all-targets`.** Cargo switches on `test-hooks` for the whole build as soon as tests are part of it. Only the build without them shows code that needs a hook by mistake. `AGENTS.md` and `CONTRIBUTING.md` say so.
- **Integration tests now run with the hooks compiled in,** for the same reason. Programs from `cargo build` and `cargo run` do not have them.
- **Git shows `exec/mod.rs` as a new file,** because `fdb` still has one at the old path. The other 158 are renames. `git log --follow` finds the history of all of them, and `git blame -C -C` that of the lines.
- **The scripts are not in this document.** They are `q7_*.py` and `q7_*.sh` in `/var/tmp/fdb-crates`.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked` with `-D warnings`: with `--all-targets`, without, and for `fdb-query` alone | Clean |
| All 62 test programs, debug build | 1,782 passed, 0 failed, 10 ignored |
| Names of the tests against `15f00cc` | Six are gone, all from `layer_tests.rs`: they tested the rules that the compiler has now. Five are new. 568 unit tests are in `fdb-query`, 452 in `fdb` |
| `concurrency_tests`, release build, LTO off | 36 passed |
| `cargo tree -p fdb-query` | Does not contain `fdb` |
| `test-hooks` without `dev-dependencies` | Off in both crates |
| FRT at `6cc6b18` with this state as its Git dependency | Compiles without a change. 170 passed, 3 ignored |
| Links and anchors in the documents | All lead somewhere |

### Protections removed

A file with `File::create` in `crates/fdb-query/src/exec/` makes `file_mode_tests.rs` and `layer_tests.rs` fail. So does a new file in `src/exec/` for `layer_tests.rs`, and a link to the old place of a file for `docs_tests.rs`.

### Speed

Both versions were built with the release profile, the old one from `15f00cc`. **Neither is slower.** Instructions in user mode:

| Case | Old | New |
| --- | --- | --- |
| Table with 5 rows, per query | 32,432 | 32,475 |
| One row by an index | 42,102 | 42,109 |
| Join of 5 rows over an index | 705,813 | 705,660 |
| View with 5 rows | 15,029 | 15,071 |
| 5,000 rows with a filter | 875,543 | 876,059 |
| `pax-bench`, main thread, median of 4 | 1,937 M | 1,936 M |
| `rights-bench`, one run | 213.6 G | 213.4 G |
| `live-view-bench views limit step`, one run | 454.5 G | 454.5 G |

- **Only the main thread of `pax-bench` counts.** It inserts, reads and scans a fixed amount. The other threads work for a fixed time, so their number depends on the load.
- **Time could not be compared.** Another project was being built on the computer, with a load of up to 24, and the same program varied by a factor of up to 3. Instructions do not show effects of caches or branch prediction. Q10 compares the times against `5025b4a`.
- **Programs are about 5% larger,** for example `pax-bench` with 22.7 instead of 21.6 MB.

### For the next phases

- **New code for queries belongs in `fdb-query`,** also if it compiles in `fdb`. A file at the wrong place needs an entry in `layer_tests.rs`, which is the moment to notice it.
- **Q8 has its catalog and tables for tests already:** [`memory_tables.rs`](../crates/fdb-query/src/exec/pipeline/memory_tables.rs), behind `test-hooks`.
- **`fdb-query` names `fdb_query::local` in its documentation once it exists.** Until then, `types`, `error` and `ExecBatch` are what others may use.

## 12. Q8 — `LocalView`

An app can keep the result of a query over its own rows up to date with [`fdb_query::local`](../crates/fdb-query/src/local.rs), without a database, files or threads. There are no parameters yet.

### Where it is

| Step | Code |
| --- | --- |
| 1. From a bound query to a circuit, for fdb and `LocalView` | [`dbsp/view_plan.rs`](../crates/fdb-query/src/dbsp/view_plan.rs). fdb uses it in [`sql/views.rs`](../src/sql/views.rs), [`db/views.rs`](../src/db/views.rs), [`db/view_recovery.rs`](../src/db/view_recovery.rs) and [`sql/stats.rs`](../src/sql/stats.rs) |
| 2. to 6. Tables, query, limits, view and changes | [`local.rs`](../crates/fdb-query/src/local.rs) |
| 4. Several batches of one table in a step | `DbspCircuit::prepare_step_from` in [`dbsp/circuit/mod.rs`](../crates/fdb-query/src/dbsp/circuit/mod.rs) |
| 5. Texts inside of arrays do not keep the buffers of the caller | `compact_list_texts` in [`exec/batch.rs`](../crates/fdb-query/src/exec/batch.rs) |
| 7. Stack, cancelling and its cost to the pool | `working` in [`local.rs`](../crates/fdb-query/src/local.rs) |
| 8. Example | [`examples/local_view.rs`](../crates/fdb-query/examples/local_view.rs) |
| Tests | [`local/tests.rs`](../crates/fdb-query/src/local/tests.rs) |

### Differences from the plan

- **An overflow of weights is found while the step is computed,** not before. That is still before anything is installed, and only there are the weights of equal rows known together.
- **The checks of `apply` also cover tables that the view does not read.** Otherwise it would depend on the view whether a wrong change is an error.
- **Reading has a memory limit of its own,** as large as that of the view. So a view whose memory is used up can still be shown, as with in-memory views of fdb.
- **`_row_id` and `_weight` are refused as names of columns,** as in fdb. The list moved to `types.rs`.
- **Names of columns in a batch do not matter,** only their number, order and types. The names in the result of one view need not be those that another view declares.
- **An ignored error of `add` still fails `create`.** Otherwise a view could exist that lacks rows.

### A mistake that was found

`take` copies rows, but texts inside of an array still pointed into the buffers of their source. A view with a column such as `VARCHAR[]` kept the whole batch of the caller in memory and did not count it. Views of fdb use the same code, so they kept such buffers too. Both now copy the texts.

### Measurements

Release build, 1,000 rows, a change of one row, best of 15 rounds with 500 steps each:

| View | Stack of 8 MiB, with / without a segment for the step | Stack of 256 KiB, with / without |
| --- | --- | --- |
| Filter | 9.2 / 8.2 µs | 21.2 / 23.0 µs |
| Sums | 36.2 / 37.4 µs | 47.9 / 111.0 µs |
| `LIMIT` | 42.2 / 43.5 µs | 49.8 / 72.6 µs |

**The segment stays.** With enough free stack nothing is mapped, and the differences in the first column go both ways. On a small stack it saves up to 57%. Without it, the test on threads with a small stack ends in a stack overflow.

**Creating a view needs about 3.4 times the memory of its state** if the view keeps the rows that it reads, with 20,000 and 100,000 rows. It is more for sums, whose state is tiny: 7.4 MB for 100,000 rows. The documentation of `LocalLimits` says so.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked` with `-D warnings`: with `--all-targets`, without, and for `fdb-query` alone | Clean |
| All test programs, debug build | 1,800 passed, 0 failed, 10 ignored |
| New tests | 17 unit tests in `fdb-query`, and the example. The tests of fdb are unchanged, except for the list of files in `layer_tests.rs` |
| `cargo tree -p fdb-query` | Does not contain `fdb` |
| `Cargo.lock` | Unchanged |

- **The complete run came before the last changes.** In it, 1,797 tests passed and one failed: `merging_makes_room_for_a_change`, because its merge needed more memory than its change. After it, only tests, comments and documents changed. All tests of `fdb-query`, the example, `docs_tests`, `layer_tests` and `file_mode_tests` then ran again and passed.
- **19 kinds of views** go through each of these: 60 random changes with a comparison to the ordinary query after each, no memory from any admission of a step on, a single refusal at each, cancelling at each, and buffers that belong to the caller. While a view is created, every third admission is tried. The random numbers have fixed seeds, which are in the tests.
- **`concurrency_tests` did not run in a release build,** because nothing changed about concurrency. They are part of the run above.

### Protections removed

In a copy of the code, one at a time. Each made at least one test fail:

| Removed | Test that fails |
| --- | --- |
| Second attempt after `MemoryLimitExceeded` | `a_step_is_tried_again_after_merging`, `merging_makes_room_for_a_change` |
| Merging before the second attempt | `merging_makes_room_for_a_change` |
| Checks of the columns and weights of a change | `a_failed_change_changes_nothing`, `a_view_ignores_tables_that_it_does_not_read` |
| Remembering an error of `add` | `rows_that_were_refused_are_an_error_even_if_the_caller_goes_on` |
| Error for negative weights | `a_removed_row_that_did_not_exist_is_found_when_reading` |
| Adding up several batches of a table | 7 tests |
| Copying texts inside of arrays | `a_view_does_not_keep_the_buffers_of_the_caller`, `a_few_rows_of_a_large_batch_need_little_memory`, `removed_rows_give_their_memory_back` |
| Cancelling inside of long loops | `deep_loops_of_a_step_see_that_it_was_cancelled`. No test noticed it at first, so this one is new |
| Stack segment | `a_view_works_on_a_thread_with_a_small_stack` |

### For the next phases

- **Q9:** `LocalQuery::new` binds through `bind_view_definition` and keeps only the graph. For `$1` it also has to keep the parsed query.
- **Q10 compares with views of fdb.** The tests of Q8 compare with the ordinary query after every step, over the same 19 kinds of views, which are in `KINDS`.
- **Merging a state with a column of arrays reserves as much as its whole input,** because the size of the output is not computed for them. Such a view is refused a little earlier than necessary. This was so before.

## 13. Q9 — Parameters

`LocalQuery::new` gets the types of `$1`, `$2` and so on, and `LocalView::create` their values. The example of the specification runs unchanged.

### Where it is

| Step | Code |
| --- | --- |
| 1. Optional type of a parameter | `Param` of `HirExpr` in [`binder/hir.rs`](../crates/fdb-query/src/sql/binder/hir.rs) and of `MirExpr` in [`ir/mod.rs`](../crates/fdb-query/src/sql/ir/mod.rs), `bind_parameter` in [`binder/expr.rs`](../crates/fdb-query/src/sql/binder/expr.rs) |
| 2. Values | `check_values` and `plan_with` in [`local.rs`](../crates/fdb-query/src/local.rs), `lower_query_with` in [`ir/lower.rs`](../crates/fdb-query/src/sql/ir/lower.rs) |
| 3. Checking without values | `check_parameterized_graph` in [`dbsp/view_plan.rs`](../crates/fdb-query/src/dbsp/view_plan.rs), `validate_parameterized_plan` in [`circuit/validate.rs`](../crates/fdb-query/src/dbsp/circuit/validate.rs) |
| 3. Types that cannot fit | [`ir/types_fit.rs`](../crates/fdb-query/src/sql/ir/types_fit.rs) |
| Differences to fdb | [SQL.md, section 3.2](../docs/SQL.md#32-literals--positional-parameters), and the documentation of [`local.rs`](../crates/fdb-query/src/local.rs) |
| Tests | [`local/tests/parameters.rs`](../crates/fdb-query/src/local/tests/parameters.rs), [`local/tests/types.rs`](../crates/fdb-query/src/local/tests/types.rs), [`local_view_tests.rs`](../tests/local_view_tests.rs) |

### Differences from the plan

- **The bound query is kept, not the parsed one,** and values are put in after binding, but before the optimizer. Binding is then the same for `new` and `create` by construction: a value cannot become the position of a column, and no value can change names, types or whether a column can be NULL. `create` still compares the columns.
- **Every value becomes a cast to its type,** not only `NULL`. The optimizer turns it into a constant.
- **`new` also finds types that cannot fit,** such as `name = $1` with a number. fdb finds most of them only when it compares the first row, so without more work, `new` would have accepted them. Each operator now runs once on values that stand for their types. This also covers columns, for example `LENGTH(id)`. Only `LocalQuery` does this, fdb accepts the same views as before.
- **Bounds of a window frame, `INTERVAL` and `CYCLE ... TO ... DEFAULT` refuse parameters,** because they need a constant while binding.

### Changes that fdb sees, too

- **`ORDER BY CAST(NULL AS BIGINT) RANGE 1 PRECEDING` works.** It was an error, because the type got lost. With a parameter, `NULL` would have failed where every other value works.
- **`NULLIF` with arrays works.** It ended in a panic, also in an ordinary query of fdb. The comparison for all types found it.
- **Expressions in `LIMIT`, `OFFSET` and in `ORDER BY` of a `UNION`** count towards the allowed depth of the query around them.

### Found, but not changed

A scan of fdb cannot compare arrays: `SELECT id FROM t WHERE x = ARRAY['a']` is an error, "predicate comparison unsupported", with and without parameters. A view and a `LocalView` can do it. The test avoids it with a CTE.

### Measurements

Nothing was measured in this phase. [Q10](#measurements-2) measures `new`, `create` and steps, also with parameters.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked --all-targets` | One warning, an unnecessary `.into()` in `binder/query.rs`. Removed in Q10 |
| All test programs, debug build, before the commit | 1,812 passed, 0 failed, 10 ignored |
| A clean copy of the commit | All targets compile. All 594 unit tests of `fdb-query` and 50 tests in 5 programs of `fdb` pass, and the example runs |

`concurrency_tests` did not run in a release build, because nothing changed about concurrency.

### Protections removed

Checked during Q10, in a copy of the code, one at a time:

| Removed | Test that fails |
| --- | --- |
| Comparing the number of values with the number of parameters | `wrong_values_are_errors_and_do_not_harm_the_query` |
| Cast of each value to the type of its parameter | `a_parameter_acts_like_its_value_at_every_place`, `creating_accepts_what_checking_accepted` |
| Finding types that cannot fit in `new` | `a_query_with_wrong_parameters_is_an_error_without_rows`, `types_that_cannot_fit_are_errors_without_rows` |
| Refusing parameters as bounds of a window frame | `a_query_with_wrong_parameters_is_an_error_without_rows` |

**No test notices three others:**

- **Comparing the type of a value.** The check after it, `validate_for_column`, refuses the same values. Only the message is clearer.
- **Comparing the columns in `create` with those of `new`.** They cannot differ, because the query is bound only once. The check is there for mistakes in later changes.
- **The stack segment for dropping a `LocalQuery`.** The limits of the parser and the binder already end earlier: 150 nested subqueries and 2,000 conditions with `AND` were dropped on a stack of 128 KiB without it. It costs almost nothing, so it stays.

### For the next phase

- **Q10 can use the random queries** in `local/tests/parameters.rs`. They have joins, sums, windows, set operations and subqueries, and take their random numbers from a seed.
- **`tests/local_view_tests.rs` compares with views of fdb after creating them,** not after changes. Changes are for Q10.

## 14. Q10 — Release checks

Only tests, a benchmark, documents and one line without effect changed in this phase.

### Where it is

| Step | Code |
| --- | --- |
| 1. Comparison with fdb | [`differential_matrix_tests.rs`](../tests/differential_matrix_tests.rs), with [`support/local_views.rs`](../tests/support/local_views.rs) |
| 2. Without files and threads | [`local_view_sandbox_tests.rs`](../tests/local_view_sandbox_tests.rs) |
| 3. Speed of a `LocalView` | [`examples/local_view_bench.rs`](../crates/fdb-query/examples/local_view_bench.rs) |
| 4. Speed of fdb | [Below](#speed-of-fdb) |
| 5. Documentation | [`RUST_API.md`](../docs/RUST_API.md#views-without-a-database-localrs), [`ERRORS.md`](../docs/ERRORS.md#views-without-a-database), [`DBSP_ZSETS.md`](../docs/DBSP_ZSETS.md#run-a-view-without-a-database), `ARCHITECTURE.md`, `CONTRIBUTING.md`, `README.md` |
| 6. Status | [Specification](../specs/crates.md), [FI-13](../specs/frt_improvements.md#fi-13-dbsp-sql-and-execution-without-storage), FRT's design |

### Done when

| # | Shown by |
| --- | --- |
| 1 | `cargo run -p fdb-query --example local_view` runs. `cargo tree -p fdb-query` does not contain `fdb` |
| 2 | `views_without_a_database_equal_views_and_queries_after_every_commit`, and the other tests of `differential_matrix_tests.rs`, which now have a `LocalView` too |
| 3 | `a_parameter_acts_like_its_value_at_every_place` and `tests/local_view_tests.rs`. The comparison of point 2 has parameters as well |
| 4 | `a_step_without_memory_changes_nothing`, `a_failed_change_changes_nothing`, `a_cancelled_step_changes_nothing` |
| 5 | `every_kind_of_view_works_without_files_and_threads` |
| 6 | `wrong_queries_tables_and_limits_are_errors`, `a_query_with_wrong_parameters_is_an_error_without_rows`, `types_that_cannot_fit_are_errors_without_rows` |
| 7 | `local_view_bench`, [below](#measurements-2). It is not a test, because times depend on the computer |
| 8 | [Below](#speed-of-fdb) |
| 9 | All test programs, [below](#checks-9) |

### Differences from the plan

- **A `LocalView` can give up a little before a view in fdb.** The plan wanted it never to be earlier with the same limit. Both need the same memory to the byte, until an optional merge fits into one and not into the other, because a view in fdb also keeps its last change. In 80 runs with joins, 45 ended at the same commit, the `LocalView` was earlier in 20 and later in 15, by up to 6 commits. Together it had room for 3,826 commits and fdb for 3,833. So the test allows 10%.
- **Each view of that test has a database of its own.** All views of a database share what one commit may merge, so with 31 of them, the comparison was unfair to fdb.
- **`new` misses 0.1 ms in a sandbox,** see below.

### Measurements

`local_view_bench`, 10,000 rows, three rounds each on an idle computer, release build. A step replaces one row. Medians in ms, with the range of the three rounds:

| View | `new` | `new` in `bwrap` | `create` | Step | Step in `bwrap` | Slowest step, both |
| --- | --- | --- | --- | --- | --- | --- |
| Search with `$1` | 0.042–0.057 | **0.090–0.136** | 1.06–1.35 | 0.003 | 0.017–0.021 | 0.32 |
| One list with `$1` | 0.031–0.049 | 0.074–0.081 | 0.37–0.45 | 0.004 | 0.016–0.018 | 0.28 |
| Copy | 0.017–0.020 | 0.047–0.051 | 4.3–5.3 | 0.014–0.016 | 0.028–0.036 | 0.30 |
| Sums | 0.037–0.040 | 0.072–0.086 | 5.2–5.7 | 0.043–0.046 | 0.070–0.077 | 0.22 |
| Join | **0.080–0.115** | **0.121–0.164** | 9.6–10.0 | 0.045–0.054 | 0.075–0.085 | 0.68 |
| `LIMIT 50` | 0.034–0.052 | 0.069–0.072 | 7.2–9.5 | 0.012–0.014 | 0.030–0.033 | 0.46 |

- **Steps and creating a search keep their targets,** 1 and 5 ms, also in the sandbox, where creating a search takes 1.2 to 1.9 ms.
- **`new` keeps 0.1 ms outside of a sandbox, except for one of three rounds of the join.** In `bwrap`, the join is always above it, and the search in two of three rounds. This is a target of the plan, not of the specification. FRT calls `new` once per query, not per letter in a search field.
- **A sandbox adds about 15 to 30 µs to each step and 30 to 70 µs to `new`.** Without `/proc`, the C library cannot tell where the stack of the main thread ends, so each call maps a new segment. On other threads it knows. A segment kept per thread would avoid this.
- **With 100,000 rows,** creating a view takes 4 to 18 ms for a search or a list and 68 to 135 ms for the others. Steps take about as long as with 10,000.

### Speed of fdb

`5025b4a` against this state, release builds in turns, four rounds, on an idle computer except for the first minutes of round 1. Medians of 144 values:

| Program | Median of all ratios, new / old | Instructions, old → new |
| --- | --- | --- |
| `pax-bench` | 0.988 | Part of it runs for a fixed time, so they cannot be compared |
| `rights-bench` | 0.994 | 214.4 → 214.9 G |
| `live-view-bench` | 1.000 | 849.8 → 862.4 G, +1.5% |

**Single values vary by much more than 3%,** also between runs of the same program. So a slowdown of less than about 10% in one case would not show in the times.

**`SUM` over 50,000 rows looked slower at first,** by 21 to 25% and in each of the four rounds. `UPDATE` by primary key was 9 to 13% slower. So the calls of `rights-bench` ran again, 12 times each in turns:

| Call | Old, median / fastest | New, median / fastest |
| --- | --- | --- |
| `SUM` over 50,000 rows, µs | 820 / 553 | 733 / 558 |
| `UPDATE` by primary key, µs | 25.4 / 22.1 | 23.4 / 21.9 |
| Z-set that updates one row, µs | 25.7 / 23.6 | 27.5 / 22.3 |

It did not happen again, and the new version needs 0.1% fewer instructions for these calls. The Z-set was 7% slower here, but 19% faster in another part of the four rounds. I found no slowdown that repeats.

The 1.5% more instructions of `live-view-bench` were not examined. Q7 compared three parts of it with `15f00cc` and found no difference, so they come from commits before or after that, or from the other parts.

### Checks

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked` with `-D warnings`: with `--all-targets`, without, and for `fdb-query` alone | Clean, after removing the `.into()` left from Q9 |
| All 72 parts of the test run, debug build | 1,822 passed, 0 failed, 10 ignored |
| `concurrency_tests`, release build | 36 passed |
| `local_view_sandbox_tests`, release build | Passed |
| Names of tests against the baseline | 1,768 before, 1,831 now. Two were renamed: `exec_context_for_test_guards_db_txn_and_clamps_config` in Q5 and `join_operators_validate_key_and_inlj_invariants` in Q6 |
| `cargo tree -p fdb-query` | Does not contain `fdb` |
| `Cargo.lock` | Unchanged |

- **Random commits** have the seeds `0xf00d`, `0xbeef`, `0xcafe` and `0x5eed`, 60 commits each. The comparison of limits has `0x11417`.
- **By hand with `bwrap`:** no `/proc`, no network, and nothing writable except an empty `/dev`. All 31 kinds of views gave the same 403 lines of rows and changes as outside, byte for byte. The example and the benchmark ran there too.
- **The only file that a `LocalView` opens** is `/proc/self/maps`, by the C library, as `strace` shows. It works without it.

### Protections removed

In a copy of the code, one at a time:

| Removed | Test that fails |
| --- | --- |
| Second attempt after `MemoryLimitExceeded` | `views_without_a_database_do_not_run_out_of_memory_much_earlier`, and 2 unit tests |
| Merging before the second attempt | The same, and `merging_makes_room_for_a_change` |
| Changes of a second table in one step | Both new tests of `differential_matrix_tests.rs`, and 7 unit tests |
| Opening no file: `create` opens `/dev/null` | `every_kind_of_view_works_without_files_and_threads` |
| Starting no thread: `create` starts one | The same |

### What is left

- **FRT can begin with step 1.** Its documents say so now.
- **Three findings of FRT's first step need changes in fdb:** FI-15 to FI-17, which have their own document.
- **A stack segment kept per thread** would make small steps in a sandbox faster, if FRT needs it.
- **Scans of fdb cannot compare arrays,** see [Q9](#found-but-not-changed).
