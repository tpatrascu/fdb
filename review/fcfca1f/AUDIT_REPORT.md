# Audit report: `fcfca1f`

**Plan a prepared statement again when its table has changed (FI-52)**

- **Target:** `fcfca1fe02e900281c3d45c304e76e44b1f42d53` (2026-12-31 01:34:45 +0200), range `fcfca1f^..fcfca1f`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step B3, `specs/frt_improvements_9.md` FI-52
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Statements on one table follow its editions as specified, the edition is read before planning, and errors for other changes are unchanged. No wrong result was found. One condition remains: a transaction that is older than any unique index in the database can now plan a shared statement again at each execution, which the documentation rules out.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:replan-data` | `crates/fdb-query/src/sql/planner.rs` (+14/-0), `docs/ERRORS.md` (+1/-1), `docs/RUST_API.md` (+2/-2), `docs/SQL.md` (+1/-1), `docs/SQL_INTERNALS.md` (+5/-5), `plans/implementation_order.md` (+1/-1), `plans/statistics_plan.md` (+3/-3), `plans/statistics_results.md` (+29/-0), `specs/frt_improvements_9.md` (+1/-1), `specs/statistics.md` (+1/-1), `src/db/statistics.rs` (+27/-5), `src/sql/mod.rs` (+1/-1), `src/sql/prepared.rs` (+91/-32), `src/sql/statement_plan.rs` (+4/-1), `src/sql/stats.rs` (+16/-4), `src/sql/temp_store.rs` (+10/-8), `tests/prepared_statement_tests.rs` (+156/-1) | R-01, R-02, R-03, R-04, R-05, R-06, R-07, R-08, R-09 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A plan remembers the edition from before planning of each table whose size was asked for | `sub:replan-data` | Met | `src/sql/stats.rs:236-240`, `src/sql/prepared.rs:196-201` | - |
| R-02 | Not for joins and recursions; `INSERT ... VALUES` never; several queries only if all follow | `sub:replan-data` | Partial | `EXPLAIN LOGICAL` loses the flag | F-003 |
| R-03 | One thread plans, others use the old plan; failures are remembered, cancellation is returned | `sub:replan-data` | Met | `src/sql/prepared.rs:203-241` | - |
| R-04 | The first question records the basis; nothing is planned twice after opening | `sub:replan-data` | Met | `src/db/statistics.rs:171-193` | - |
| R-05 | Counters by reason | `sub:replan-data` | Partial | Count plans that nobody gets | F-004 |
| R-06 | Older transactions store nothing and do not plan at each execution because of data | `sub:replan-data` | Partial | Another session's plan defeats this | F-001, F-002 |
| R-07 | Temporary tables are checked by their session | `sub:replan-data` | Met | `src/sql/temp_store.rs:240-250` | F-005 |
| R-08 | At most one new plan for each doubling; same plan as a new statement | `sub:replan-data` | Met | One plan per edition | F-005 |
| R-09 | Errors for other changes stay the same | `sub:replan-data` | Met | `validate_prepared` runs first, `src/sql/prepared.rs:191` | - |

## 4. Canonical findings

### F-001: A new edition that another session has planned for makes older transactions plan at each execution

- **Severity:** Medium | **Confidence:** Confirmed (code trace) | **Category:** perf | **Slice:** `sub:replan-data` | **Req ID:** R-06
- **Location:** `src/sql/prepared.rs:192`
- **Issue and concrete failure scenario:** Sessions X and Y share a statement on table A. X runs `BEGIN`. Then somebody creates a unique index on another table B. A doubles, and Y executes the statement. Until X ends its transaction, each execution of the statement in X binds, optimizes and plans again. A plan costs 0.06 to 0.3 ms, and a read by key about 0.008 ms.
- **Evidence:** `IndexBuild::publish` stores one `Database::unique_from` (`src/db/index_build.rs:554`). Y plans because of the data, and `plan_statement` stamps the plan with that number (`src/sql/statement_plan.rs:603`), although it does not depend on B. Y stores the plan (`prepared.rs:244-247`). In X, `is_in_snapshot_before(planned.unique_from)` is now true at `:192`, and the result of `plan_again` is not kept. `docs/SQL_INTERNALS.md` says that a new edition alone does not make such a transaction plan again. Before this commit, growth of A never replaced the plan.
- **Recommended fix and test:** Take `unique_from` from the indexes of the tables in `reads` (`IndexHandle::unique_from`). Test the steps above, and check that executions in X do not plan.
- **At HEAD:** Present at `src/sql/prepared.rs:293` and `src/sql/statement_plan.rs:611`.

### F-002: The plan of an older transaction can be stored for everybody

- **Severity:** Low | **Confidence:** Confirmed (code trace), small window | **Category:** concurrency | **Slice:** `sub:replan-data` | **Req ID:** R-06
- **Location:** `src/sql/prepared.rs:226`
- **Issue and concrete failure scenario:** X is in a transaction and plans the statement again for a new edition. After `is_old` was found to be false, but before the binder lists the indexes, a unique index on the table is published. X plans as if the index were not unique, and stores that plan with the new `index_epoch`. All sessions then take it as current, for example with a `DISTINCT` that is not needed, until the next change. Results stay correct.
- **Evidence:** `:226` -> publish (`index_build.rs:553-565`) -> `def.unique &= h.unique_from() <= read_ts` with the new epoch (`src/db/catalog.rs:671-677`) -> `:244` stores. The parent commit evaluated the condition after planning.
- **Recommended fix and test:** Evaluate it again before storing. Test with a hook between the two.
- **At HEAD:** Present at `src/sql/prepared.rs:323` and `:346`.

### F-003: A prepared `EXPLAIN LOGICAL` of a join or a recursion follows the data

- **Severity:** Low | **Confidence:** Confirmed | **Category:** missing-req | **Slice:** `sub:replan-data` | **Req ID:** R-02
- **Location:** `src/sql/statement_plan.rs:996`
- **Issue and concrete failure scenario:** `EXPLAIN LOGICAL SELECT ... JOIN ...` is prepared, and a table doubles. The statement is planned again and counted, and shows another plan than the prepared join itself has.
- **Evidence:** `optimize_query(..)?.graph` discards `stamps.ignores_data`, and only `add_graph` is called (`:996-997`). `follows_data` is then true (`:615`).
- **Recommended fix and test:** Keep the flag of the returned stamps, and add the statement to the doubling test.
- **At HEAD:** Present at `src/sql/statement_plan.rs:1011`, now only for recursions, because joins follow the data since `94dbb8d`.

### F-004: The counter also rises for plans that are used only once

- **Severity:** Low | **Confidence:** Confirmed | **Category:** bug | **Slice:** `sub:replan-data` | **Req ID:** R-05
- **Location:** `src/sql/prepared.rs:243`
- **Issue and concrete failure scenario:** The snapshot of X is older than a unique index on another table, and an ordinary index is created on A. Each execution in X makes a plan for itself and raises `plans_renewed_for_indexes`, although the statement never gets a new plan. The plans made at `:192` are not counted at all. Statements on temporary tables count too, while the comment of `StatisticsStats` says that these do not.
- **Evidence:** `only_data` is false and `is_old` is true at `:223-227`; `:243` counts, `:244` skips the store. Comment at `src/db/statistics.rs:486`.
- **Recommended fix and test:** Count only stored plans, and correct the comment.
- **At HEAD:** Present at `src/sql/prepared.rs:345`.

### F-005: A statement on a temporary table can keep its early plan until `COMMIT`

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** perf | **Slice:** `sub:replan-data` | **Req ID:** R-07, R-08
- **Location:** `src/sql/prepared.rs:227-229`
- **Issue and concrete failure scenario:** A session runs `BEGIN`, another one creates a unique index anywhere, and the first fills a temporary table with 100,000 rows. Its statement that was prepared for the empty table keeps that plan until the end of the transaction. The comment "Others will plan again" cannot hold here, because no other session can use the statement. This is not slower than before the commit.
- **Evidence:** `temp_store.rs:240` reports `Other`, and `only_data && is_old` returns the old plan.
- **Recommended fix and test:** The fix of F-001 also solves this if `is_old` only looks at the tables of the statement.
- **At HEAD:** Present at `src/sql/prepared.rs:324-327`.

### F-006: The branches for old transactions and failed planning are not tested for a change of data alone

- **Severity:** Low | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:replan-data` | **Req ID:** R-03, R-06, R-09
- **Location:** `tests/prepared_statement_tests.rs:241`
- **Issue and concrete failure scenario:** No test reaches `only_data && is_old`, or a planning that fails or is cancelled because of an edition alone. The `refresh_statistics` that was added to `errors_for_other_changes_stay` cannot change the outcome, because `validate_prepared` returns the error before editions are compared.
- **Evidence:** Tests in `src/sql/prepared.rs` and `tests/prepared_statement_tests.rs` as of the commit; both unit tests use changes of an index.
- **Recommended fix and test:** See section 6.
- **At HEAD:** Still no test of an older transaction with a new edition.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | `unique_from` is one number for the whole database | F-001, F-005 | `dom:concurrency-perf` |
| 2 | `is_old` is decided before planning and not checked again | F-002 | `dom:concurrency-perf` |
| 3 | `explain_logical` drops the stamps of `optimize_query` | F-003 | `sub:replan-data` |
| 4 | Renewed plans are counted before it is known whether they are stored | F-004 | `sub:replan-data` |
| 5 | The new branches for data have no test of their own | F-006 | `dom:testing` |

## 6. High-leverage adversarial and differential tests to add

- X in an open transaction, a unique index on another table, A doubles, Y executes: 100 executions in X plan nothing.
- A hook publishes a unique index between the check of `is_old` and the binder: the shared plan still uses its uniqueness.
- A new edition with a cancelled token, then without: `Cancelled` and the same plan, then a new one.
- A new edition and a planning that fails: one attempt for each edition, and the old plan goes on.
- Property: random inserts, deletes, `TRUNCATE` and rollbacks on permanent and temporary tables. Plan and rows equal those of a new statement, in and out of transactions.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- `TRUNCATE` cannot make an old plan count as current: the new handle takes over the same numbers.
- A statement cannot see the new edition with the old sample: the sample is replaced first, and the number is raised with `Release`.
- `table_stats` does not borrow a `RefCell` twice: the edition is asked for before the borrow.

**Not verified**

- The goal that a read by key is at most 0.2 µs slower. The plan leaves it open too. By reading, the comparison costs one more atomic load.
