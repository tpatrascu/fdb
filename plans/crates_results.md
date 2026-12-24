# Crate without storage — implementation results

- **Snapshot** — 2026-12-24, plan written at `5025b4a`
- **Specification** — [A crate for SQL, execution and views without storage](../specs/crates.md)
- **Plan** — [Phases Q1–Q10](crates_plan.md)

**Current status.** Q1 is done. Q2 can begin. C1 to C5 of the specification and P1 to P7 of the plan are determined.

## 1. Progress

| Phase | Step of the specification | State | Commit | Section |
| --- | --- | --- | --- | --- |
| Q1 — Baseline, layers, small things | 1 | Done, two rounds of the baseline are missing | `implement plans/crates_plan.md Phase Q1` | [5](#5-q1--baseline-layers-small-things) |
| Q2 — Queries and other statements | 2 | Not started | | |
| Q3 — Rights and ordinary views in the binder | 2 | Not started | | |
| Q4 — Planning | 3 | Not started | | |
| Q5 — Running | 4 | Not started | | |
| Q6 — Spilling, helper threads, test hooks | 5 | Not started | | |
| Q7 — Move the files | 6 | Not started | | |
| Q8 — `LocalView` | 7 | Not started | | |
| Q9 — Parameters | 7 | Not started | | |
| Q10 — Release checks | 7 | Not started | | |

States: not started, in progress, done, or blocked with the reason.

## 2. Decisions

They are explained in [section 2 of the plan](crates_plan.md#2-decisions).

| # | Decision | State |
| --- | --- | --- |
| P1 | The probes of `profile.rs` move behind `test-hooks`, its tests stay | Determined, not implemented |
| P2 | Sources find the transaction through the context, `TableAccess: Any` | Determined, not implemented |
| P3 | Statements that are not queries get their own folder before the move | Determined, not implemented |
| P4 | Parameters keep their type until the circuit is checked | Determined, not implemented |
| P5 | `apply` merges and tries again before it refuses a change | Determined, not implemented |
| P6 | Changes of a declared table that a view does not read are ignored | Determined, not implemented |
| P7 | A small trait `ExecResources` keeps calls of `ExecContext::new` valid | Determined, not implemented |

## 3. Done when

The targets are from [section 9 of the specification](../specs/crates.md#9-done-when). "Before" is the state at `5025b4a`, or what the trial of the specification measured.

| # | Target | Before | After |
| --- | --- | --- | --- |
| 1 | The example runs, `cargo tree -p fdb-query` does not contain `fdb` | No such crate | |
| 2 | A view in the app equals the view in fdb and the query, after every step | Trial: 14 queries, at the end only | |
| 3 | A value as `$1` gives the same as in fdb, for each type | Not tried | |
| 4 | Contents and next step are correct after a refusal at every point | Trial: a full pool and a division by zero | |
| 5 | Runs in a process that may not open files or start threads | Trial: with `bwrap` | |
| 6 | A wrong column is an error of `LocalQuery::new`, without rows | Trial: yes | |
| 7 | Step of one row on 10,000 rows below 1 ms | Trial: median 4 to 62 µs, slowest 0.7 ms | |
| 7 | Creating a search on 10,000 rows below 5 ms | Trial: 1.5 to 1.7 ms | |
| 8 | `pax-bench`, `live-view-bench`, `rights-bench` within 3% or their variation | [Baseline](#baseline), two rounds so far | |
| 9 | All tests still exist and pass | 1,759 passed, 10 ignored, [recorded in F12](frt_improvements_results.md#16-f12--specification-for-crates). 1,768 names in 60 programs | |

Files that move and still name something that stays, as counted by `layer_tests.rs`:

| | Start | Q1 | Q2 | Q3 | Q4 | Q5 | Q6 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Files, without the probes of `profile.rs` | 53 | 16 | | | | | 0 |
| Names in these files | 168 | 101 | | | | | 0 |
| Files whose tests do | 15 | 10 | | | | | 0 |
| Files that use the probes, with tests | 38 | 38 | | | | | 0 |
| Files that stay with an `impl` that must not | 4 | 3 | | | | | 0 |

"Start" is the test of Q1 on the code of `5025b4a`. The plan says 36 files, because the script for it did not follow `use super::*` and `pub use`.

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
| Columnar block, `EncodedKeys` | [`exec/block.rs`](../src/exec/block.rs). CDC entries and frames stay in [`cdc/codec.rs`](../src/cdc/codec.rs) |
| `RowConflict`, `ConflictKind` | [`error.rs`](../src/error.rs) |
| `StatementKind`, `RelationId`, `ViewRefreshMode`, `ViewTableBinding` | [`types.rs`](../src/types.rs) |
| `RowIdBounds` | [`exec/pipeline/scan.rs`](../src/exec/pipeline/scan.rs) |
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
