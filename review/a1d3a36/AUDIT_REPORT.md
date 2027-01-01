# Audit report: `a1d3a36`

**Replace checkpoint WAL atomically with a durable meta backup**

- **Target:** `a1d3a36f766d664ca071993b7da59abdda65c99c` (2026-12-02 15:12:12 +0200), range `a1d3a36^..a1d3a36`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `a1d3a36`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The log is now replaced in one step with a rename, and it has a copy of the meta page. Before, a crash in the middle of a checkpoint could leave an empty log and an old meta page, and with them no transaction outcomes. The order of syncs is right. What remains is small: one sync for each freed long value, temporary files that stay behind, and a test that covers only one of the crash points.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:checkpoint-replace` | `src/wal/manager.rs` (+62/-14), `src/wal/recovery.rs` (+44/-11), `src/db.rs` (+49/-18), `src/storage/disk.rs` (+13/-6), `src/storage/buffer_pool.rs` (+1), `tests/recovery_tests.rs` (+48), two documents | R-01 to R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | At each crash point there is a complete log: the old or the new one | `sub:checkpoint-replace` | Met | `reset_with_checkpoint`: write, `sync_all`, `rename`, sync of the directory | - |
| R-02 | The meta page can be restored from the log if it is old or damaged | `sub:checkpoint-replace` | Met | `src/wal/recovery.rs:38-56`, and `stored_page_size` in `src/db.rs` | - |
| R-03 | The LSN of the meta page is that of its image in the log | `sub:checkpoint-replace` | Met | nothing can append between, because of the gate; `checkpoint_meta` checks it | - |
| R-04 | If the sync of the directory fails, later commits are not reported as saved before it succeeds | `sub:checkpoint-replace` | Met | `pending_dir_sync` is kept until it succeeds, and only then `durable_lsn` moves | - |
| R-05 | A page of the free list is used only if it is free | `sub:checkpoint-replace` | Met | `src/storage/disk.rs:148-165` checks range, checksum and type, because the list can be as old as the last checkpoint | - |
| R-06 | An overflow page is not freed before the log says that nothing needs it | `sub:checkpoint-replace` | Met | `free_overflow_chain` syncs the log first, at a price | F-001 |

## 4. Canonical findings

### F-001: Each freed long value costs a sync of the log

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:checkpoint-replace` / R-06
- **Location:** `src/storage/buffer_pool.rs:410`, callers in `src/btree/mod.rs` (`vacuum_table`, `insert_row_under_smo_write`)
- **Issue and failure scenario:** A vacuum after deleting 100,000 rows with long values syncs the log 100,000 times, one after the other, while it holds the structure lock of the table for writing. With 1 ms per sync that is at least 100 seconds without any access to the table. It also happens with `sync_on_commit = false`.
- **Evidence:** `free_overflow_chain` begins with `self.wal.flush_sync()`, which syncs even if nothing is pending. `vacuum_table` calls it once for each chain.
- **Fix and regression test:** sync once for each leaf with `sync_up_to(lsn)`, which returns at once if the log is already saved that far. Test: count the syncs of a vacuum.
- **At HEAD:** fixed. `src/storage/buffer_pool.rs:1433` no longer syncs for each chain

### F-002: A crash during a checkpoint leaves its temporary log behind

- **Severity / Confidence / Category:** Low / Confirmed / bug
- **Slice / Req ID:** `sub:checkpoint-replace` / R-01
- **Location:** `src/wal/manager.rs` `reset_with_checkpoint`
- **Issue and failure scenario:** If the process dies between creating `wal.checkpoint.<pid>.<n>` and the rename, the file stays forever. Each such crash adds one more.
- **Evidence:** Only the error path calls `remove_file`. `Database::open` does not look for such files.
- **Fix and regression test:** delete them in `Database::open` after taking the lock. Test: create one and reopen.
- **At HEAD:** fixed. `src/wal/manager.rs:963-968` removes them

### F-003: The test covers an old meta page, but not a damaged one

- **Severity / Confidence / Category:** Low / Confirmed / test-gap
- **Slice / Req ID:** `sub:checkpoint-replace` / R-02
- **Location:** `tests/recovery_tests.rs` `checkpoint_wal_can_restore_the_meta_page`
- **Issue and failure scenario:** A power failure while the meta page is written leaves a page with a wrong checksum. That takes another path, which also finds the page size in the log. No test runs it.
- **Evidence:** The test writes back a complete old page. `stored_page_size` then succeeds with the page on disk and never reads the log.
- **Fix and regression test:** overwrite half of the meta page, and another time its page size, and reopen.
- **At HEAD:** not checked

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:concurrency-perf`: Each freed long value costs a sync of the log. At HEAD: fixed
- F-002 (Low), `sub:checkpoint-replace`: A crash during a checkpoint leaves its temporary log behind. At HEAD: fixed
- F-003 (Low), `dom:testing`: The test covers an old meta page, but not a damaged one. At HEAD: not checked

## 6. High-leverage adversarial and differential tests to add

- Cut the run at each system call of a checkpoint (create, write, sync, rename, directory sync, meta write, data sync) and open the result.
- Free and reuse overflow pages after a checkpoint, then crash and open: no page may belong to two owners.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `a1d3a36`, debug build | 21 passed, 0 failed, 0 ignored |

**Not verified**

- Pages that were freed after the last checkpoint are not in the free list after a crash, so their space is lost. That was so before this commit.
