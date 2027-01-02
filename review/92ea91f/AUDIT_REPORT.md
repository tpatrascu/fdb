# Audit report: `92ea91f`

**architecture_review_plan.md A5 implementation**

- **Target:** `92ea91faa575ede535e7102eccc15e617f5e81bb` (2026-12-18 08:21:23 +0200), range `92ea91f^..92ea91f`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, "Workstream A5: Expand vectorized execution and tune the runtime"
- **Method:** One auditor read the changes to storage, joins, views, planning and the thread pool, and the new key index. The rewritten aggregates were mostly checked by running them. Random queries, filters, and 4,224 reads, updates and deletes over indexed tables were compared with SQLite. The random view test, the change stream test, and instruction counts were compared with `c4676d3`, the code before this commit
- **Line numbers:** those of `92ea91f`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit makes many queries cheaper and no check found a wrong row. Two sets of grouped and joined queries need 16 and 26 percent fewer CPU instructions. A range over an index that matches half of the table now takes 28 ms instead of 1,282, because the planner compares the cost of the index with that of reading the table. The thread pool never lets a worker wait for a free thread, so it cannot block itself.

The condition concerns that same cost formula. It ignores `LIMIT`, so a query that needs five rows from an index now reads the table until it finds them.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:pool` | `src/exec/pipeline/{pool,scheduler}.rs`, `src/db.rs` | R-01 |
| `sub:exec` | `src/exec/group_index.rs`, `src/exec/keys.rs`, `src/exec/pipeline/{agg,join,sort,scan}.rs`, `src/exec/selection.rs`, `src/page/pax_leaf.rs` | R-02, R-03 |
| `sub:spill` | `src/exec/spill/{merge,spine,run_file}.rs`, `src/dbsp/ops/agg.rs` | R-04 |
| `sub:planner` | `src/sql/opt/*`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/index/*` | R-05, R-06 |
| `sub:gate` | `tests/*`, `a1_2_bench/`, `a5_kernel_bench/`, `architecture_review_plan_A5_results.md` | R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | One thread pool per database, safe after a panic, closed with the database | `sub:pool` | Met | read: a stage takes only threads that are free and runs with fewer otherwise. 8 and 16 sessions at once gave the right number of rows and did not hang | – |
| R-02 | Grouping, `DISTINCT` and joins on one integer column without byte keys; all other keys stored once | `sub:exec` | Met | read; 400 random queries agree with SQLite | – |
| R-03 | Filters, top-k and scans copy only the rows and columns they need | `sub:exec` | Met | 700 random filters give the same rows or the same error as before | – |
| R-04 | View state is written in order without a second sort, and blocks are reused between lookups | `sub:spill` | Met | random view tests find no difference | – |
| R-05 | The planner compares index and table cost, and falls back to fixed rules without statistics | `sub:planner` | Partial | good for full results, wrong with `LIMIT` | F-001 |
| R-06 | Updates and deletes read only the columns they need | `sub:planner` | Met | 4,224 statements with `RETURNING` over four indexes agree with SQLite, with much memory and with 3,000,000 bytes | – |
| R-07 | Measurements, and the test with 16 KiB texts and 2 MiB memory | `sub:gate` | Met | results document. It names one query that is now always refused with 128 KiB | – |

## 4. Canonical findings

### F-001: Queries with `LIMIT` read the table instead of the index

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance
- **Slice / Req ID:** `sub:planner` / R-05
- **Location:** `src/sql/opt/access_path.rs`, `AccessCost::new` and `pick_index`
- **Issue and failure scenario:** The index cost counts every row that matches the condition. With `LIMIT 5`, an index scan stops after five rows, and the plan already knows this (`limit_hint=5`). But the formula does not use it. If many rows match and they lie at the end of the table, the scan reads nearly the whole table first. This is the usual shape of "the newest rows after a date". The time grows with the table, where it was constant before.
- **Evidence:** 100,000 rows, an index on `c`, which grows with `id`. Optimized build, one thread, best of four runs:

  | Query | `c4676d3` | `92ea91f` | HEAD |
  | --- | --- | --- | --- |
  | `SELECT id, c FROM t WHERE c >= 90000 LIMIT 5` | 0.1 ms | 26.1 ms | 5.6 ms |
  | `SELECT id, c FROM t WHERE c >= 98000 LIMIT 1` | 0.1 ms | 27.0 ms | 5.7 ms |
  | `SELECT id, s FROM t WHERE c >= 50000 LIMIT 10` | 0.1 ms | 8.9 ms | 4.9 ms |

  `EXPLAIN` of the first query shows `limit_hint=5` next to `rejected_index=ic(rows~6759/100000, index_cost=170116, scan_cost=4467)`.
- **Fix and regression test:** if the limit applies directly to the scan, use the smaller of the limit and the estimated matches for the index cost. Test the chosen plan with and without `LIMIT`, for matches at the start and at the end of the table.
- **At HEAD:** open. HEAD is faster in general, but still chooses the table.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing that is still open at HEAD.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:planner`: Queries with `LIMIT` read the table instead of the index. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- For each plan choice, run the query both ways and fail if the chosen way reads many times more pages than the other.
- Random updates and deletes with `RETURNING` over indexed columns while other transactions change the same rows.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `92ea91f`, debug build | 905 passed, 0 failed, 1 ignored |
| 4,224 random reads, inserts, updates and deletes over a table with four indexes, compared with SQLite, with 3,000,000 and 1,000,000,000 bytes | no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 227, 15 and 0 (before: 234, 18 and 0) |
| 700 random filters, compared with `4260111` | no difference |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,822, 1,917, 5,606 and 1,401 comparisons, no difference |
| Change streams under concurrent writes | 7,134 snapshots, no difference |
| CPU instructions of two sets of five grouped, joined and window queries, optimized build, against `c4676d3` | 16 and 26 percent fewer |
| Five joins and 24 sorts, and changes under four views, the same way | up to 2 percent fewer |

Two older problems remain. Creating a view with a join over 40,000 rows still takes 8 seconds (F-002 of `review/0903f06`). With little memory, one asynchronous view stopped catching up (F-002 of `review/ff190ce`).

**Not verified**

- The query that the results document reports as refused with 128 KiB. With the same tables it ran in six of six tries here. The next step (`aa6dcce`) names it as its first task.
- The cost constants on another machine or with a table larger than the buffer pool.
- The rewritten aggregate code was not read line by line.
