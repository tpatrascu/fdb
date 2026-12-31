# Audit report: `0ed7e3b`

**Plan a join again for values that are far more frequent or rare (ST-13)**

- **Target:** `0ed7e3b68590c82e71a4bbc3c43128ffb5d3508b` (2026-12-31 02:51:39 +0200), range `0ed7e3b^..0ed7e3b`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step C3, `specs/statistics.md` ST-13
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The core of ST-13 holds. Values only reach estimates and never the meaning of a plan, so a plan for one value gives the right rows for all others, and no more than four extra plans are kept. No wrong result was found, except in a race that needs a pause of a thread at one point. The main gap is the key under which an extra plan is found again. It only has the values that an index was asked about, but the plan was chosen with all of them.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:plan-variants` | `crates/fdb-query/src/sql/expr.rs` (+17/-0), `crates/fdb-query/src/sql/ir/mod.rs` (+45/-23), `crates/fdb-query/src/sql/opt/access_path.rs` (+2/-0), `crates/fdb-query/src/sql/opt/physical/join.rs` (+1/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+2/-0), `crates/fdb-query/src/sql/planner.rs` (+13/-6), `docs/SQL.md` (+2/-0), `docs/SQL_INTERNALS.md` (+8/-0), `plans/implementation_order.md` (+1/-1), `plans/statistics_plan.md` (+4/-4), `plans/statistics_results.md` (+49/-0), `specs/statistics.md` (+1/-1), `src/sql/mod.rs` (+23/-9), `src/sql/prepared.rs` (+145/-12), `src/sql/statement_plan.rs` (+11/-2), `src/sql/stats.rs` (+68/-24), `src/sql/temp_store.rs` (+1/-1), `tests/prepared_statement_tests.rs` (+239/-0) | R-01, R-02, R-03, R-04, R-05, R-06, R-07, R-08, R-09 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Only joins with a parameter in a key of an index that is not unique or not complete | `sub:plan-variants` | Met | `src/sql/statement_plan.rs:625-628`, `src/sql/stats.rs:256-258` | - |
| R-02 | The probes remember how many matches the usual plan assumed | `sub:plan-variants` | Met | `src/sql/prepared.rs:217-253` | - |
| R-03 | Factor 8, few rows count as 64, one plan for each combination of steps | `sub:plan-variants` | Partial | Steps right, but the plan also depends on other parameters | F-001 |
| R-04 | At most 4 other plans | `sub:plan-variants` | Met | `src/sql/prepared.rs:393`; a failure takes a place too | F-004 |
| R-05 | Values only reach estimates; rows right for all values | `sub:plan-variants` | Met | `src/sql/stats.rs:203-208,263-265`; binder, folding and unique keys never see them | - |
| R-06 | A new edition or index removes the other plans | `sub:plan-variants` | Met | They live in the plan that is replaced | F-003 |
| R-07 | `execute_params` uses the values at once and has no probes | `sub:plan-variants` | Met | `src/sql/mod.rs:279,316` | - |
| R-08 | A failure leaves a usable statement; cancellation is not remembered | `sub:plan-variants` | Met | `src/sql/prepared.rs:409-414`; not tested | F-002, F-004 |
| R-09 | Rights and shared clones of a statement | `sub:plan-variants` | Met | `validate_prepared`, `depends_on_same` | F-002 |

## 4. Canonical findings

### F-001: A plan for one value is reused although another parameter makes it wrong

- **Severity:** Medium | **Confidence:** Confirmed (missing part of the key); likely (other method) | **Category:** perf | **Slice:** `sub:plan-variants` | **Req ID:** R-03
- **Location:** `src/sql/prepared.rs:379`
- **Issue and concrete failure scenario:** `orders JOIN items ... WHERE o.customer = $1 AND o.status = $2`, with an index on `customer` and none on `status`. The first execution has a frequent customer and a rare status. The sample gives few rows, so a plan with lookups is kept. The next one has the same customer and the status `done`, finds the same steps, and runs 20,000 lookups with that plan. This is what ST-13 was meant to avoid, and it stays until the next edition. In the other order, the rare status runs a hash join over all items and is slower than before this commit.
- **Evidence:** `plan_again(.., Some(params))` (`:409`) puts all values into the filters that are tried on sampled rows (`src/sql/stats.rs:203-208`), and these estimates choose the method. The key is only `usual.probes` (`:378-389`). A column without an index is never a probe.
- **Recommended fix and test:** While planning such a plan, use only the values that are part of a probe, or add the share of the other filters to the key. Test both orders of a frequent customer with a rare and a common status, and compare the plans.
- **At HEAD:** Present at `src/sql/prepared.rs:379`.

### F-004: Failures, users and concurrent sessions are not tested with plans for values

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:plan-variants` | **Req ID:** R-04, R-08
- **Location:** `tests/prepared_statement_tests.rs:562-800`
- **Issue and concrete failure scenario:** Without lines 411 to 413, no test would fail: the only test that cancels uses statements on one table. There is no test with a restricted user, several sessions, a transaction older than a unique index, a temporary table, `UPDATE ... FROM`, or a second parameter without an index. The test of the limit of four plans drops the rows of its 40 executions, and never checks that a fifth group of values uses the usual plan.
- **Evidence:** Read all tests of this commit; `:738-743` ignores the result of `run`.
- **Recommended fix and test:** See section 6.
- **At HEAD:** Present.

### F-002: A revocation that is noticed while planning for values is dropped, and a write still runs

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** security | **Slice:** `sub:plan-variants` | **Req ID:** R-08, R-09
- **Location:** `src/sql/prepared.rs:413`
- **Issue and concrete failure scenario:** A user runs a prepared `UPDATE ... FROM` with a frequent value. While the plan for it is made, `REVOKE UPDATE` returns. `plan_again` notices it and returns `RightsChanged`, but `plan_for` goes on with the usual plan, which writes and commits. A write that began just before the revocation has this window anyway ("A write that is running finishes"), so the effect is small. But here the change was already noticed.
- **Evidence:** `plan_again` -> `validate_now` (`:443`) -> `Err(_) => None` (`:413`) -> `src/sql/mod.rs:640` executes. Rights are only compared again after queries (`mod.rs:691-694`). The comment "executing the usual plan shows it" is not true for writes. `current_plan` returns the same error.
- **Recommended fix and test:** Only drop `StatementInvalidated` and errors of planning, and call `validate_now` before the usual plan is used. Test with a hook that revokes while the plan is made.
- **At HEAD:** Present at `src/sql/prepared.rs:413`.

### F-003: An older transaction can use a plan that relies on a newer unique index

- **Severity:** Low | **Confidence:** Possible (needs a pause at one point) | **Category:** concurrency | **Slice:** `sub:plan-variants` | **Req ID:** R-06
- **Location:** `src/sql/prepared.rs:392`
- **Issue and concrete failure scenario:** Session A is in a transaction and passes the check at `:382`. Then a unique index is published, another session makes a plan that relies on it, and stores it in the same statement. If A was paused during all of that, it finds this plan at `:398` and runs it on a snapshot that still has duplicates, so rows could be wrong.
- **Evidence:** `is_current` compares indexes and editions, but not `unique_from`. `current_plan` does that for the usual plan (`:293`).
- **Recommended fix and test:** In `known`, use the usual plan if `is_in_snapshot_before(plan.unique_from)`. Test with a hook between `:382` and `:386`.
- **At HEAD:** Present at `src/sql/prepared.rs:392`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | A plan is chosen with all parameters, but kept under the probes alone | F-001 | `sub:plan-variants` |
| 2 | The risky branches of `plan_for` have no test | F-004 | `dom:testing` |
| 3 | All errors of planning for values are dropped | F-002 | `dom:security` |
| 4 | `unique_from` of a kept plan is not compared with the snapshot of the reader | F-003 | `dom:concurrency-perf` |

## 6. High-leverage adversarial and differential tests to add

- Two parameters, one without an index, in both orders (F-001). Compare the method and the rows with `prepare_unoptimized`.
- Cancel while planning for a frequent value: `Cancelled`, nothing is kept, and the next execution plans.
- Differential: one shared statement, values of six classes of frequency plus `NULL` and other types, over `SELECT`, `UPDATE ... FROM`, `DELETE ... USING` and `MERGE`.
- Eight threads share a statement while another one creates and drops a unique index, next to a transaction that is older than the index.
- A user with a row filter and a frequent value sees no hidden rows. `REVOKE` during planning makes a write fail.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- Nothing is planned while the lock of the plans is held, and others use the usual plan meanwhile (`try_lock`).
- Fields of `NEW` and `OLD`, and join keys, are not taken for parameters.
- Streams get the stamps of the plan that was chosen.

**Not verified**

- The measurements of step C3 in `plans/statistics_results.md` were not repeated.
- How often F-001 changes the method in practice.
