# Audit report: `8fbafdf`

**Check and sample tables in a thread (ST-7, ST-14)**

- **Target:** `8fbafdfaddddb355a265ca961686ee55c559c8b3` (2026-12-31 01:26:16 +0200), range `8fbafdf^..8fbafdf`, without uncommitted changes
- **Plan / spec:** `plans/statistics_plan.md` step A3, `specs/statistics.md` ST-2, ST-5, ST-7, ST-8 and ST-14
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The thread itself is built carefully: no lock cycle was found, it holds no reference to the `Database`, it stops between two pages, and it has no timer when idle. But moving the check from statements to the thread broke a stated requirement. One `UPDATE` of all rows, followed by silence, usually gives no new edition. The specification names this very case, and the new test runs the `UPDATE` twice, which hides it. Results of queries stay correct; prepared statements keep a plan that was made for the old values.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 2 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:statistics-thread` | `crates/fdb-query/src/sql/opt/stats.rs` (+4/-0), `docs/ARCHITECTURE.md` (+2/-0), `docs/GLOSSARY.md` (+5/-0), `docs/OPERATIONS.md` (+3/-2), `docs/RUST_API.md` (+4/-2), `docs/SQL_INTERNALS.md` (+2/-2), `plans/implementation_order.md` (+1/-1), `plans/statistics_plan.md` (+4/-4), `plans/statistics_results.md` (+39/-0), `specs/statistics.md` (+1/-1), `src/btree/mod.rs` (+4/-0), `src/db/catalog.rs` (+1/-0), `src/db/checkpoint.rs` (+1/-0), `src/db/mod.rs` (+16/-1), `src/db/statistics.rs` (+308/-10), `src/db/tests/statistics.rs` (+210/-3), `src/db/txn.rs` (+4/-1), `src/lib.rs` (+2/-2), `tests/concurrency_tests.rs` (+91/-0), `tests/idle_tests.rs` (+5/-5), `tests/sql_optimizer_tests.rs` (+2/-2) | R-01, R-02, R-03, R-04, R-05, R-06, R-07, R-08, R-09, R-10, R-11 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The write that reaches `check_at` wakes the thread once; each table is queued at most once | `sub:statistics-thread` | Partial | No lost wakeup on x86, but repeated wakeups in one state | F-002, F-004 |
| R-02 | Waits without a timer; a delayed edition is never forgotten and never a busy loop | `sub:statistics-thread` | Partial | `src/db/statistics.rs:651-675` | F-001, F-003 |
| R-03 | Holds pool, gate and catalog but no `Database`; looks up the handle for each page | `sub:statistics-thread` | Met | `src/db/statistics.rs:378-396` | - |
| R-04 | Lock order: gate and `smo_lock` per page, never another lock while holding the queue | `sub:statistics-thread` | Met | `control` is always the innermost lock | - |
| R-05 | Starts last in `open`, stops and joins in `Drop` before the pool goes | `sub:statistics-thread` | Met | `src/db/mod.rs:602,1226` | - |
| R-06 | A panic is caught for each table and counted; `check_at` moves after an error | `sub:statistics-thread` | Met | `src/db/statistics.rs:627-640`; not tested | F-005 |
| R-07 | Never reads temporary tables | `sub:statistics-thread` | Met | `src/db/txn.rs:453-456` | - |
| R-08 | `DatabaseStats::statistics` and `refresh_statistics` as in ST-7 | `sub:statistics-thread` | Partial | Refresh can leave no sample | F-004 |
| R-09 | Reading never wakes the thread | `sub:statistics-thread` | Met | Only `row_changes`, `VACUUM` and `TRUNCATE` call `wake_for` | - |
| R-10 | Statements only read the edition of permanent tables | `sub:statistics-thread` | Met | `src/db/statistics.rs:151` | - |
| R-11 | ST-5, third row: as many changed rows as the table had give a new edition | `sub:statistics-thread` | Broken | The check that would see it is due after more changes than there are rows | F-001 |

## 4. Canonical findings

### F-001: One `UPDATE` of all rows usually gives no new edition

- **Severity:** High | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:statistics-thread` | **Req ID:** R-11, R-02
- **Location:** `src/db/statistics.rs:214-228`
- **Issue and concrete failure scenario:** A table has 20,000 rows, and a statement was just prepared. `UPDATE t SET v = id` changes all of them, and then nothing is written. The edition stays the same, and so do the sample and all prepared plans, until later writes, a `VACUUM` or a refresh. The specification requires a new edition for exactly this ("all rows are updated within 10 seconds of an edition, and then nothing is written anymore"), and names 27 ms instead of 0.008 ms for a statement that misses it.
- **Evidence:** `first_edition` sets `check_at` to 5,000. Each check returns `Same` and sets `check_at = changes + rows / 4` (`:214-216`, `:228`). `changes` is read after the thread has woken up, so it is already past the threshold, for example 5,200, 10,400 and 15,600. The next check is then due at 20,600, but the `UPDATE` ends at 20,000. Only a thread without any delay would see `changes - basis.changes >= basis.rows` (`:226`). Before this commit, statements made the check themselves and read all changes. The new test hides it with `UPDATE t SET n = 5; UPDATE t SET n = 6` (`src/db/tests/statistics.rs:364` and `:434`).
- **Recommended fix and test:** After `Same`, use `check_at = min(next, basis.changes + basis.rows)`. Test one `UPDATE` with the running thread for 100, 1,001 and 20,000 rows.
- **At HEAD:** Present at `src/db/statistics.rs:218-232`. The effect is larger there, because prepared statements follow editions. `a_statement_follows_an_update_of_all_rows` calls `VACUUM` and `refresh_statistics` and hides it too.

### F-002: `VACUUM` while an edition is delayed makes nearly every write wake the thread

- **Severity:** Medium | **Confidence:** Confirmed (code trace) | **Category:** perf | **Slice:** `sub:statistics-thread` | **Req ID:** R-01
- **Location:** `src/db/statistics.rs:206-212`
- **Issue and concrete failure scenario:** A queue table was just emptied, so its edition has to wait for up to 10 seconds. `VACUUM` finishes. Until the time is over or a quarter of the rows has changed, each write that finds `queued` cleared locks the queue, wakes the thread and causes a check that does nothing. Tables that are filled, emptied and vacuumed by turns hit this again and again.
- **Evidence:** `check_soon` sets `check_at = changes` (`checkpoint.rs:150`, `statistics.rs:129`). The thread clears `queued` (`:204`) and returns `CheckAgain` at `:211` without moving `check_at`. The next write passes `wakes_thread` (`:160`).
- **Recommended fix and test:** Set `check_at` to `again.changes` before the early return. Test: a delayed edition, `VACUUM`, then 1,000 inserts; the number of wakeups may only rise by a few.
- **At HEAD:** Present at `src/db/statistics.rs:210-216`.

### F-005: The tests of the thread miss its failure paths and can pass without the interesting interleavings

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:statistics-thread` | **Req ID:** R-04, R-06
- **Location:** `tests/concurrency_tests.rs:5280-5305`
- **Issue and concrete failure scenario:** In the test with eight threads, `Err(_) if n == 7 && sql.contains(" c")` accepts every error of these statements, also corruption. `TRUNCATE a` runs next to three writers and may fail each time with `TransactionsActive`, and `done[2] > 5` holds through `VACUUM` alone. No test covers a panic in a check, `failures` and `last_error`, or a wakeup by `VACUUM` or `TRUNCATE`. The part "with a delayed edition" of `dropping_the_database_ends_the_thread` never checks that one is delayed.
- **Evidence:** `tests/concurrency_tests.rs:5280-5305`, `src/db/tests/statistics.rs:427-448`.
- **Recommended fix and test:** Accept only the expected errors, and count the successes of each statement.
- **At HEAD:** Present.

### F-003: A check that fails when a delayed edition is due is never repeated

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:statistics-thread` | **Req ID:** R-02, R-06
- **Location:** `src/db/statistics.rs:635-640`
- **Issue and concrete failure scenario:** The due check gets a passing error such as `BufferPoolFull`, or panics, and nothing is written any more. The edition does not come.
- **Evidence:** `next` removes the entry of `later` (`:660`), `check` clears `basis.again` (`:218`), and then `rows?` or `sample()` fails. `run` counts the failure and goes on. `check` had this gap before (`0839285`, F-002); the thread is the place that could close it.
- **Recommended fix and test:** After an error, put the table into `later` with a delay. Inject one read error into the due check.
- **At HEAD:** Present at `src/db/statistics.rs:706-718`.

### F-004: `refresh_statistics` can leave a table without a sample

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** missing-req | **Slice:** `sub:statistics-thread` | **Req ID:** R-08, R-01
- **Location:** `src/db/statistics.rs:242-252`
- **Issue and concrete failure scenario:** ST-7 says that the new sample is there when the method returns. If no statement has used the sample since the last edition, the method removes it instead. Two calls in a row therefore leave none, and the next statement pays for it. Its samples also count as `samples_by_statements`. And it clears `queued` while the table may still be in the queue, so the same table can be queued twice.
- **Evidence:** `force` only skips the comparison (`:221`); the branch at `:242-252` still depends on `sample_used`. `take_sample` counts by `stop` (`:411-414`), which only the thread sets.
- **Recommended fix and test:** Always take a sample with `force`, or say in ST-7 and in the documentation that it depends on use. Test two calls in a row.
- **At HEAD:** Present at `src/db/statistics.rs:246-256` and `:466-469`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | `check_at` ignores the point at which the third rule of ST-5 applies | F-001 | `sub:statistics-thread` |

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | An early return leaves `check_at` where it is | F-002 | `dom:concurrency-perf` |
| 2 | Assertions of the new tests are weaker than their names | F-005 | `dom:testing` |
| 3 | A failed check drops the state of a delayed edition | F-003 | `sub:statistics-thread` |
| 4 | `refresh_statistics` follows the rules of a normal check | F-004 | `sub:statistics-thread` |

## 6. High-leverage adversarial and differential tests to add

- With the running thread, one `UPDATE` of all rows, and the clock 10 seconds later: the edition rises, and the sample has the new values.
- A delayed edition, `VACUUM`, and 1,000 writes: fewer than ten wakeups.
- A read error and a panic, each injected into a due check: it is repeated, and `failures` is 1.
- Property: after random writes followed by rest, the thread comes to the same decision as one check at rest.
- Refreshes and writes in a loop while the thread is blocked: the queue never has the same table twice.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- No deadlock was found: `basis` -> gate -> catalog or `smo_lock`, `sample` -> catalog, and the queue is always innermost.
- `idle_tests` is not weaker: it still fails if a thread is missing.
- After a failed sync, the thread only gets an error that is counted.

**Not verified**

- F-001 and F-002 were traced in the code and not measured.
- `wakes_thread` uses relaxed loads against a `SeqCst` store. This cannot lose a wakeup on x86; on ARM it could in theory.
