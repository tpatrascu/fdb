# FRT improvements — implementation results

- **Snapshot** — 2026-12-23, plan written at `7017bb2`
- **Specification** — [Improvements for FRT](../specs/frt_improvements.md)
- **Plan** — [Phases F1–F12](frt_improvements_plan.md)

**Current status.** Nothing is implemented yet. The plan is written, and decisions D1 to D6 wait for confirmation.

## 1. Progress

| Phase | Items | State | Commit | Section |
| --- | --- | --- | --- | --- |
| F1 — Benchmark, private files, no wakeups | FI-8, FI-12 | Not started | | |
| F2 — Failing views | FI-1 | Not started | | |
| F3 — `LIMIT` views, merging | FI-9, FI-10 | Not started | | |
| F4 — Time limit for views | FI-2 | Not started | | |
| F5 — Cancelling statements | FI-3 | Not started | | |
| F6 — Kinds of statements, readers of a user | FI-5, FI-4 | Not started | | |
| F7 — Memory per user | FI-6 | Not started | | |
| F8 — Checkpoint and `VACUUM` in steps | FI-11 | Not started | | |
| F9 — `CREATE INDEX` without blocking | FI-11 | Not started | | |
| F10 — Size limit | FI-7 | Not started | | |
| F11 — Release checks | all | Not started | | |
| F12 — Specification for crates | FI-13 | Not started | | |

States: not started, in progress, done, or blocked with the reason.

## 2. Decisions

They are explained in [section 2 of the plan](frt_improvements_plan.md#2-decisions-to-confirm).

| # | Decision | State |
| --- | --- | --- |
| D1 | All errors of a step evict an in-memory view, except those on a list | Proposed |
| D2 | The time limit applies to `REFRESH SYNC` only, once for all attempts of a commit | Proposed |
| D3 | A sixth kind of statement, `Admin` | Proposed |
| D4 | `VACUUM` frees empty pages of user tables | Proposed |
| D5 | Writers maintain an index while it is being built | Proposed |
| D6 | The other two threads that poll are changed too | Proposed |

## 3. Done when

The targets are from the specification. "Before" is what it measured at `7017bb2`. F1 measures these cases again with the benchmark, so that both columns come from the same program.

| Item | Target | Before | After |
| --- | --- | --- | --- |
| FI-1 | The commit succeeds for each kind of expression error | Fails | |
| FI-2 | Commit of 200 rows ends within the limit plus 10 ms | 1.2 s, no limit | |
| FI-3 | Every statement ends within 50 ms after `cancel()` | Creating a view: 132 s | |
| FI-4 | Nothing is delivered to an app after its rights were revoked | Delivery goes on | |
| FI-5 | Each kind of statement is tested against each set | No such setting | |
| FI-6 | 100 small views of one user fit into 64 MiB | 4 views with default settings | |
| FI-7 | A full database is usable again after deleting rows | No limit | |
| FI-8 | Files `0600`, directories `0700` | `664`, `775` | |
| FI-9 | Change outside the window below 0.15 ms | 1.32 to 1.46 ms with `LIMIT 10` | |
| FI-10 | Slowest commit up to 5 ms, 1 view with 100,000 rows | 8 to 9 ms | |
| FI-10 | The same, 10 views with 100,000 rows | 81 to 85 ms | |
| FI-10 | The same, 50 views with 20,000 rows | 65 to 93 ms | |
| FI-11 | Longest wait up to 10 ms at 1,000,000 rows, `CHECKPOINT` | 328 ms at 300,000 rows | |
| FI-11 | The same, `VACUUM` | 236 ms at 300,000 rows | |
| FI-11 | The same, `CREATE INDEX` | 264 ms at 300,000 rows | |
| FI-12 | Less than one wakeup per minute | 10.1 per second | |
| FI-13 | A specification | None | |

## 4. Findings while planning

Found by reading the code at `7017bb2`. Nothing was run or measured for the plan.

- **`DROP` cannot stop a view on the fast commit path.** `eval_streams` in [`circuit/linear.rs`](../src/dbsp/circuit/linear.rs) uses a flag that nobody can set. In the measurement of FI-2, `DROP` did end the commit. The likely reason is that the step had grown too large for the fast path. F4 checks and fixes this.
- **Deleted rows do not give pages back.** `VACUUM` leaves empty pages in the tree of a user table, and new rows never use them. Without a change, FI-7 cannot reach its goal.
- **Two apps with equal contents can have different hashes.** `view_creator` distinguishes the owner of a table from a user who may read all of it. With FI-4 as written, these two could not share a view.
- **The sweeper is not the only thread that polls.** The writer of view output wakes up every 100 ms, and the checkpoint worker every 250 ms, if the database uses these features.
