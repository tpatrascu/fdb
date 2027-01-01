# Audit report: `138e42e`

**Give a new edition after one UPDATE of all rows**

- **Target:** `138e42e2c203426a99ef017b313de56543a95391` (2027-01-01 00:16:32 +0200), range `138e42e^..138e42e`, without uncommitted changes
- **Plan / spec:** finding F-001 (High) of `review/8fbafdf/AUDIT_REPORT.md`, `specs/statistics.md` ST-5
- **Method:** read-only audit by one reviewer for two small commits, with separate results. Every finding below was then checked again in the code by the orchestrator. F-001 and F-002 were confirmed by running tests in a copy outside the repository
- **Audited at:** `d20b9b8`. Line numbers are those of the target commit, and `src/db/statistics.rs` is the same at `d20b9b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The reported case is fixed: one `UPDATE` of all rows now gives a new edition, however late the thread is. But the new text promises that it **always** does, and that is not so. After a `DELETE` of more than half of the rows without `VACUUM`, updating all remaining rows still goes unnoticed. The new tests fail without the fix, but they stay green if any single one of its three parts is removed.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:edition-rule` | `docs/SQL_INTERNALS.md` (+2/-2), `specs/statistics.md` (+3/-2), `src/db/statistics.rs` (+12/-3), `src/db/tests/statistics.rs` (+56/-18) | R-01 to R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | One `UPDATE` of all rows gives a new edition without a later statement | `sub:edition-rule` | Partial | Yes if the estimate is at most twice the real number of rows (`src/db/statistics.rs:219-227,238`) | F-001 |
| R-02 | No check is lost, and there is not one for each change | `sub:edition-rule` | Met | `src/db/statistics.rs:206-273`: at most one more check for each edition | - |
| R-03 | Editions stay limited as the spec says | `sub:edition-rule` | Partial | At most one in 10 seconds (`:237-250`), but more while a table grows slowly than the spec says | F-003 |
| R-04 | `written_rows` is never below the real number of rows | `sub:edition-rule` | Met | `src/btree/mod.rs:150`, `src/db/mod.rs:944-957`, also after `TRUNCATE`, a rollback and opening again | - |
| R-05 | No overflow, and no race that loses an edition | `sub:edition-rule` | Met | `src/db/statistics.rs:163-167,206-209,732-763` | - |
| R-06 | The tests fail without the fix and show each part of it | `sub:edition-rule` | Partial | They fail without the whole fix, but not without one part of it | F-002 |
| R-07 | The documentation says what the code does | `sub:edition-rule` | Partial | One promise is wrong, and five older texts still have the old rule | F-001, F-003 |

## 4. Canonical findings

### F-001: An `UPDATE` of all rows still gives no edition after a large `DELETE` without `VACUUM`

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `d20b9b8` / bug
- **Slice / Req ID:** `sub:edition-rule` / R-01, R-07
- **Location:** `src/db/statistics.rs:218-227`, and the promise in `docs/SQL_INTERNALS.md:468`
- **Issue and failure scenario:** A table has 20,000 rows, and most of them are deleted. Nobody runs `VACUUM`, and `fdb` does not do it by itself. Later, one `UPDATE` changes all remaining rows, and then nothing is written. The sample and the plans of prepared joins stay as they were, until there are more writes, a `VACUUM` or a refresh. Results stay correct. The documentation says "an `UPDATE` of all rows always counts".
- **Evidence:** 
  1. The estimate is the number of leaves times an average (`src/btree/mod.rs:228-235`). A deleted row changes neither of them. The new limit `written_rows()` does not help, because it counts deleted rows too.
  2. So `many` is half of a number that is far too high, and the `UPDATE` does not reach it.
  3. **Reproduced** with 20,000 rows, the clock 10 seconds later, and then an `UPDATE` of all rows that are left:

  | Rows left | Estimated without `VACUUM` | New edition after the `UPDATE` | With `VACUUM` |
  | --- | --- | --- | --- |
  | 16,000 | 18,786 | Yes | Yes |
  | 10,000 | 18,786 | Yes | Yes |
  | 6,000 | 18,786 | **No**, a check runs and finds no reason | Yes |
  | 2,000 | 18,786 | **No**, not even a check | Yes |
- **Fix and regression test:** for the check, count the live rows of a few leaves instead of using the average. Otherwise state the limit in the comment, the spec and the docs. Test: the table above, in `a_change_of_all_rows_counts_however_late_the_checks_are`.

### F-002: Each part of the fix can be removed without a failing test

- **Severity / Confidence / Category:** Medium / Confirmed by running the tests with each part switched off / test-gap
- **Slice / Req ID:** `sub:edition-rule` / R-06
- **Location:** `src/db/tests/statistics.rs:358-416`
- **Issue and failure scenario:** The fix has three parts: half of the rows instead of all, the earlier check, and the limit by `written_rows()`. A later change can undo any one of them, and nobody notices.
- **Evidence:** Both new tests, with parts switched off:

  | Switched off | Result |
  | --- | --- |
  | Nothing | Pass |
  | Only half of the rows, only the earlier check, or only the limit | Pass |
  | The earlier check and the limit | Pass |
  | Half of the rows, together with one or both of the others | Fail |

  No case has an estimate above the real number of rows, which is what the first and the third part are for. The comment "Rows that are gone make the estimate of the others worse" is right, but with `VACUUM` the estimate gets too low, not too high.
- **Fix and regression test:** add cases in which the estimate is too high, and assert that it is: rows deleted without `VACUUM`, and a table just after a leaf was split.

### F-003: Slow growth by half now gives an edition too, and five texts still state the old rule

- **Severity / Confidence / Category:** Low / Confirmed / integration
- **Slice / Req ID:** `sub:edition-rule` / R-03, R-07
- **Location:** `src/db/statistics.rs:223,238`; `specs/statistics.md:147,343`, `specs/frt_improvements_9.md:114,119`, `docs/SQL.md:1196`
- **Issue and failure scenario:** Inserts count as changes. So a table that grows slowly gets an edition at 1.5 times its size, and not only when it has doubled. From 64 rows to 10 million, that can be about 30 editions instead of "at most 18". The cost is small, because there is still at most one in 10 seconds.
- **Evidence:** `row_changes` counts each written row (`src/db/txn.rs:454-457`). The five texts say "at most 18 editions", "for a doubling, and not before" or "as many rows have changed as there were".
- **Fix and regression test:** correct the texts, or count only changes beyond the growth. Test: growth by 60 % with the clock 10 seconds later, with the result that is wanted.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:edition-rule`
- F-002 (Medium), `sub:edition-rule`
- F-003 (Low), `sub:edition-rule`

## 6. High-leverage adversarial and differential tests to add

- After random inserts, deletes, updates and `VACUUM`, one `UPDATE` of all rows gives the same decision as with the exact number of rows (F-001).
- One row that is updated all the time in a table of 20,000 rows, for 60 simulated seconds: at most 7 editions and samples.
- An `UPDATE` in one transaction, twice, on a table that had deletes. Splits of leaves then raise the estimate.

## 7. Validation results and unverified areas

Checks at `d20b9b8`, which contains all four commits that were audited together (`eef2238`, `f9ba680`, `138e42e`, `d20b9b8`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,173 passed, 0 failed, 14 ignored |
| The new tests of the four commits, with the four fixes taken out | All of them fail, as they should |

- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- How much slower a real query gets in the case of F-001.
