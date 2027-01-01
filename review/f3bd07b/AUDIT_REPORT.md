# Audit report: `f3bd07b`

**Roll back transactions by row and transaction identity**

- **Target:** `f3bd07bc6ca39df34b3514ab258d1adf503e15f9` (2026-12-02 15:12:24 +0200), range `f3bd07b^..f3bd07b`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `f3bd07b`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Abort now finds the rows by their IDs, not by old slot numbers. So it no longer misses, or hits the wrong version, after a split or a compaction. Recovery does not undo by old slot numbers either: it only remembers which transactions did not commit, and their versions are invisible. That removes the danger of deleting a later row in the same slot. Aborting many rows became expensive.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:rollback` | `src/btree/mod.rs` (+41/-213), `src/db.rs` (+55/-69), `src/wal/recovery.rs` (+3/-143), `tests/mvcc_tests.rs`, `docs/ARCHITECTURE.md` | R-01 to R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Abort removes all versions and deletion marks of the transaction, wherever they are now | `sub:rollback` | Met | `src/btree/mod.rs` `undo_row` looks up the leaf and compares `xmin` and `xmax`; tested with a split | - |
| R-02 | Abort touches nothing of other transactions | `sub:rollback` | Met | if another one has taken over the deletion mark, `xmax` differs and the slot is left alone | - |
| R-03 | The rows are invisible from the moment of the abort, also if undoing fails halfway | `sub:rollback` | Met | `txn_mgr.abort` comes first; `is_visible_locked` and `is_dead_locked` treat them as aborted | - |
| R-04 | After a crash, unfinished transactions stay aborted, also after the next checkpoint | `sub:rollback` | Met | `src/wal/recovery.rs:109-116` records them, and `checkpoint_snapshot` writes them to the new log | - |
| R-05 | The cost of an abort is in proportion to its changes | `sub:rollback` | Broken | a whole page is logged for each row | F-001 |

## 4. Canonical findings

### F-001: Abort writes a whole page to the log for each changed row

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:rollback` / R-05
- **Location:** `src/btree/mod.rs` `undo_row`, called in `src/db.rs` `abort_internal`
- **Issue and failure scenario:** Aborting a transaction with 100,000 inserted rows writes 100,000 images of 32 KB, which is 3.2 GB of log, although only a few hundred leaves changed. Before, an undone insert was a record of a few bytes. The checkpoint gate is held for reading all the time, and nothing limits the size of the log.
- **Evidence:** `abort_internal` calls `undo_row` for every entry of `written_rows`. Each call copies the page twice, once for the change and once for `WalRecord::PageImage`, and takes the structure lock for writing.
- **Fix and regression test:** sort the rows and undo all rows of a leaf with one image. Test: compare the growth of the log for 1 and for 1,000 aborted rows in one leaf.
- **At HEAD:** fixed. `src/btree/mod.rs:1607-1656` (`undo_rows`) works leaf by leaf

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:concurrency-perf`: Abort writes a whole page to the log for each changed row. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Random transactions that insert, update, delete and abort in small pages, with vacuum and splits, compared with a simple model in memory.
- Crash, recover, reuse the slots of the lost transaction, crash again and recover. All committed rows must be there.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `f3bd07b`, debug build | 22 passed, 0 failed, 0 ignored |

**Not verified**

- Deletion marks of aborted transactions stay in the pages after a recovery. They only keep such pages from the fast path for visibility.
