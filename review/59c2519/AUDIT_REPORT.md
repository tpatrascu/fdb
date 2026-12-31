# Audit report: `59c2519`

**Test with real file systems that fail, and keep new pages on a full disk (P7)**

- **Target:** `59c2519d3a668f083ec7690b576d1e417931d7b9` (2026-12-28 22:13:18 +0200), range `59c2519^..59c2519`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P7
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Most pages that were lost on a full disk are now given back, and the database goes on. But long values can still lose pages, which is the case that the results call fixed. The tests cannot see it, because the check tool does not look for lost pages of tables. No data is lost or wrong in any of these cases. The space stays unused.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:full-disk` | `device-tests/.gitignore` (+1/-0), `device-tests/Cargo.lock` (+731/-0), `device-tests/Cargo.toml` (+21/-0), `device-tests/run.sh` (+10/-0), `device-tests/src/device.rs` (+464/-0), `device-tests/src/errors.rs` (+69/-0), `device-tests/src/full.rs` (+168/-0), `device-tests/src/main.rs` (+167/-0), `device-tests/src/power.rs` (+181/-0), `docs/CONTRIBUTING.md` (+26/-1), `plans/frt_improvements_8_results.md` (+51/-1), `src/btree/mod.rs` (+4/-4), `src/db/checkpoint.rs` (+18/-0), `src/db/tests/failed_log_writes.rs` (+80/-0), `src/index/mod.rs` (+8/-6), `src/storage/buffer_pool.rs` (+7/-11), `src/storage/disk.rs` (+67/-6), `src/wal/record.rs` (+2/-0), `src/wal/recovery.rs` (+19/-2), `tests/failed_sync_tests.rs` (+5/-42), `tests/full_disk_tests.rs` (+22/-44), `tests/support/mod.rs` (+2/-16), `tests/support/statements.rs` (+69/-0) | R-01, R-02 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A write that fails on a full disk gives all its pages back | `sub:full-disk` | Partial | `src/storage/disk.rs:363,400-435`, `src/db/checkpoint.rs:463-486` | F-001, F-002, F-003 |
| R-02 | The tool `device-tests` only touches its own devices and files | `sub:full-disk` | Met | `device-tests/src/device.rs`: own prefix, full paths, clean-up | F-003 |

## 4. Canonical findings

### F-001: A long value that fails on a full disk still loses pages

- **Severity:** Medium | **Confidence:** Confirmed (code trace) | **Category:** missing-req | **Slice:** `sub:full-disk` | **Req ID:** R-01
- **Location:** `src/storage/buffer_pool.rs:1211-1240`
- **Issue and concrete failure scenario:** The disk is full, and an `INSERT` has a value of several MiB. The first pages of the chain were logged and installed when the next append or the eviction for the next page fails. The installed pages are no longer in the guard, and nothing refers to them. Up to about 1 MiB is lost each time, without a crash. And after a crash, the replay of the log makes a page that was logged and then given back into a valid page without an owner.
- **Evidence:** `publish_first` (`:1240`) takes each page out of the guard. `append_wal` (`:1231`) or `replace_page` (`:1239`) fails for a later one, and the guard gives back only the rest. The comment at `:1211` says so ("except for those that the pool has already"). The results name this chain as fixed. Before this commit all pages of the chain were lost, so this is an incomplete fix.
- **Recommended fix and test:** After an error, give back all pages of the chain, and log a `FreePages` record for those whose image is in the log. Test: let the n-th append or eviction fail, and require that `check_pages` finds no lost page, also after a crash.
- **At HEAD:** Present at `src/storage/buffer_pool.rs:1211-1240`.

### F-002: Two moments in a checkpoint lose the pages that were given back

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:full-disk` | **Req ID:** R-01
- **Location:** `src/db/checkpoint.rs:449-486`
- **Issue and concrete failure scenario:** (1) The new log is in place, but the record that names the unwritten pages is only synced later (`:481`). After a crash between the two, nothing knows these pages. They were never written, so `pax-inspect verify` fails for good. (2) `free_unwritten_pages` writes the pages as free, and the process ends before the new log is there. If the last checkpoint had no free pages, recovery ignores them.
- **Evidence:** (1) `:449` -> `:469` -> `:481`; `find_unwritten_pages` begins at the `next_page_id` of the checkpoint. (2) `:395` -> `src/storage/disk.rs:452` (`Ok(_) => {}`) -> `src/wal/recovery.rs:1179-1183` (empty if `free_list_head` is none).
- **Recommended fix and test:** Write the record into the new log before it replaces the old one, and let `find_unwritten_pages` also return free pages. Test with copies of the files at both moments.
- **At HEAD:** Present at `src/db/checkpoint.rs:401,455-490` and `src/storage/disk.rs:441-457`.

### F-003: The tests cannot see lost pages of tables and long values

- **Severity:** Low | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:full-disk` | **Req ID:** R-01, R-02
- **Location:** `tests/full_disk_tests.rs:239`
- **Issue and concrete failure scenario:** The test and `device-tests` rely on `pax-inspect verify`. It checks sums, the list of free pages and the pages of indexes, but not whether each page of a table or a long value can be reached. So the 100 runs on a full device that passed could not show F-001.
- **Evidence:** `src/bin/pax-inspect.rs:1001-1013` only reports pages of indexes.
- **Recommended fix and test:** Let `verify` count pages that are neither used nor free, as `check_pages` in `src/db/tests/maintenance.rs` does.
- **At HEAD:** Present.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Pages of a chain are published one by one, before anything refers to the chain | F-001 | `sub:full-disk` |
| 2 | The list of free pages is written after the log was replaced | F-002 | `sub:full-disk` |
| 3 | `verify` does not count lost pages of tables | F-003 | `dom:testing` |

## 6. High-leverage adversarial and differential tests to add

- Property: the disk is full at random appends, evictions and frees; after each step and each crash, no page is lost.
- A checkpoint with unwritten pages while a transaction is open, then a crash, then open.
- A crash at each write of a checkpoint that has unwritten pages.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- `src/wal/recovery.rs:1201`: the record of a checkpoint has table 0. If the log is kept and also has an older image of the page for a table, recovery might refuse to open with "retired page belongs to a different table". This needs a write that fails for lack of space while a larger one right after it succeeds. This was not shown to be possible.
- `device-tests` checks for 6 GiB once, but keeps the files of each run that failed. How much that can be was not measured.
