# Audit report: `5469c37`

**Log each B+ tree split and root change in one WAL frame**

- **Target:** `5469c371a8868b198a473213492207a93502ba05` (2026-12-02 15:12:49 +0200), range `5469c37^..5469c37`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `5469c37`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass`**

A split is now one record in the log, with all pages that it changes and the new root. Before, a crash between the records left a tree whose new half nobody could reach, or a catalog with the old root. If installing the pages fails, the table refuses further work until the database is opened again, and no checkpoint can cut off the log. The findings are small.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:tree-split` | `src/btree/mod.rs` (+98/-141), `src/wal/record.rs` (+44), `src/wal/recovery.rs` (+60), `src/storage/buffer_pool.rs` (+20/-8), `src/db.rs` (+3), `src/error.rs` (+6), `tests/recovery_tests.rs` (+65), two documents | R-01 to R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A split is in the log completely or not at all | `sub:tree-split` | Met | `src/btree/mod.rs:479-504`: leaf halves, neighbour, parents and new root in one `TreeSplit` | - |
| R-02 | Nothing is changed in memory before the record is in the log | `sub:tree-split` | Met | `plan_parent_insert` works on copies | - |
| R-03 | Recovery finds the new root, also if the catalog was not saved after it | `sub:tree-split` | Met | `src/wal/recovery.rs`, `root_changes`; tested by cutting the log after the record | - |
| R-04 | After a partly installed split, no one sees the broken tree, and the log is kept | `sub:tree-split` | Met | `structure_failed`, checked in `descend_to_leaf` and in `checkpoint` | - |
| R-05 | A split needs no free frame in the buffer pool | `sub:tree-split` | Met | `replace_page` writes directly if no frame is free, after syncing the log | - |
| R-06 | Internal nodes that split are covered too | `sub:tree-split` | Partial | the code handles it, no test does | F-001 |

## 4. Canonical findings

### F-001: No test splits an internal node or fails while pages are installed

- **Severity / Confidence / Category:** Low / Confirmed / test-gap
- **Slice / Req ID:** `sub:tree-split` / R-04, R-06
- **Location:** `tests/recovery_tests.rs` `recovering_at_the_split_frame_restores_the_new_root_and_existing_rows`
- **Issue and failure scenario:** The test covers the first split, which creates a root over two leaves. The loop in `plan_parent_insert` that splits parents, and the state `structure_failed`, are never run. A mistake in the order of `left_child` and `right_child` at the second level would pass all tests.
- **Evidence:** 260 rows in pages of 8 KB give a tree of height 2. A node holds about 500 children, so a split of it needs about 100,000 rows.
- **Fix and regression test:** fill a tree until an internal node splits, cut the log after each `TreeSplit`, recover, and check fences, links and rows; and let `replace_page` fail for the second page.
- **At HEAD:** not checked in detail. `59c2519` added tests with file systems that fail

### F-002: The old record `LeafSplit` is no longer written but still decoded and replayed

- **Severity / Confidence / Category:** Low / Confirmed / architecture
- **Slice / Req ID:** `sub:tree-split` / R-01
- **Location:** `src/wal/record.rs:91-95, 348-366`, `src/wal/recovery.rs:209-245`
- **Issue and failure scenario:** The code for replaying it stays without any writer or test. The project keeps no compatibility between formats, so it only adds untested recovery code.
- **Evidence:** `grep -rn LeafSplit src` finds only the decoder, the encoder and the replay.
- **Fix and regression test:** delete the variant. No test is needed.
- **At HEAD:** fixed. `LeafSplit` is gone

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `dom:testing`: No test splits an internal node or fails while pages are installed. At HEAD: not checked in detail
- F-002 (Low), `sub:tree-split`: The old record `LeafSplit` is no longer written but still decoded and replayed. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Random inserts into small pages with a cut of the log after every record: each result must open, and hold exactly the committed rows.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `5469c37`, debug build | 24 passed, 0 failed, 0 ignored |

**Not verified**

- Pages that were allocated for a split that then fails are lost until the database is rebuilt. That was so before.
