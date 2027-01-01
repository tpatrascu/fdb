# Audit report: `4317143`

**Prepare materialized view deltas before durable commit**

- **Target:** `43171438c3d57715729cacdfe52423d7c81fb685` (2026-12-02 15:12:51 +0200), range `4317143^..4317143`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `4317143`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass`**

View deltas are now computed and checked before the commit record is written. So a bad view or value refuses the commit, and no longer breaks views after the data is saved. A failed commit is undone now. Views are checked when they are registered, transactions survive an added column, and predicates on timestamps and bytes work. The preparation now runs inside the commit lock, which costs concurrency.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:commit-views` | `src/db.rs` (+62/-12), `src/dbsp/view.rs` (+88/-41), `src/dbsp/zset.rs` (+8), `src/exec/mod.rs` (+18/-11), `tests/dbsp_tests.rs` (+50) | R-01 to R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Everything that can fail with an error comes before the commit record | `sub:commit-views` | Met | `src/db.rs` `commit`: `from_weighted_rows` and `prepare_commit_deltas` come first, `apply` returns nothing | - |
| R-02 | A failed commit leaves no active transaction behind | `sub:commit-views` | Met | `finished` is set after the commit, so `Drop` aborts. The locks are released before that, because parameters are dropped last | - |
| R-03 | A view with wrong columns or a predicate of the wrong type is refused at once | `sub:commit-views` | Met | `validate_view` also evaluates the predicate on an empty batch; tested | - |
| R-04 | A transaction that wrote before `ALTER TABLE ADD COLUMN` can commit | `sub:commit-views` | Met | missing values are filled with the default of the new column; tested. `ALTER` now takes `commit_order_lock` | - |
| R-05 | Predicates work for all column types | `sub:commit-views` | Met | `src/exec/mod.rs` `eval_cmp`: timestamps and bytes were errors before | - |
| R-06 | Commits hold the common lock only briefly | `sub:commit-views` | Partial | they now also build all batches while holding it | F-001 |

## 4. Canonical findings

### F-001: Building the deltas of a commit now blocks all other commits

- **Severity / Confidence / Category:** Low / Confirmed / perf
- **Slice / Req ID:** `sub:commit-views` / R-06
- **Location:** `src/db.rs` `commit`
- **Issue and failure scenario:** A transaction with a million changed rows converts all of them to Arrow, and again for each view, while it holds `commit_order_lock`. Small commits of other threads wait for it. Before, the conversion to Arrow came before the lock. It is done even if no view exists.
- **Evidence:** `_order` is taken in the third line of `commit`, before the loop over `pending_deltas`.
- **Fix and regression test:** build the batches before the lock, and build them again only if the version of the schema has changed since; skip them if no view reads the table. Test: measure small commits next to a large one.
- **At HEAD:** not applicable. Commits were rewritten as a pipeline (`6424f75`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `dom:concurrency-perf`: Building the deltas of a commit now blocks all other commits. At HEAD: not applicable

## 6. High-leverage adversarial and differential tests to add

- A commit that fails at each of its steps, followed by a new write to the same rows, which must not report a conflict.
- Random deltas through all three kinds of views while columns are added, compared with a full computation.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `4317143`, debug build | 26 passed, 0 failed, 0 ignored |

**Not verified**

- If the sync of the commit record fails, the commit reports an error and is undone in memory. After a crash, the record may be in the file all the same, and then the transaction counts as committed.
