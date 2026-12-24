# Crate without storage — implementation results

- **Snapshot** — 2026-12-24, plan written at `5025b4a`
- **Specification** — [A crate for SQL, execution and views without storage](../specs/crates.md)
- **Plan** — [Phases Q1–Q10](crates_plan.md)

**Current status.** Nothing is implemented yet. The plan is written. C1 to C5 of the specification and P1 to P7 of the plan are determined, so Q1 can begin.

## 1. Progress

| Phase | Step of the specification | State | Commit | Section |
| --- | --- | --- | --- | --- |
| Q1 — Baseline, layers, small things | 1 | Not started | | |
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
| 8 | `pax-bench`, `live-view-bench`, `rights-bench` within 3% or their variation | Q1 measures it | |
| 9 | All tests still exist and pass | 1,759 passed, 10 ignored, [recorded in F12](frt_improvements_results.md#16-f12--specification-for-crates). Q1 records their names | |

Files that move and still name something that stays, as counted by `layer_tests.rs`:

| | Start | Q1 | Q2 | Q3 | Q4 | Q5 | Q6 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Files, without the probes of `profile.rs` | 36, by script | | | | | | 0 |
| Files that use the probes | 34 | | | | | | 0 |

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
