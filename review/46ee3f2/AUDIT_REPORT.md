# Audit report: `46ee3f2`

**fix review/0c0aaa4**

- **Target:** `46ee3f28ed1b865eb604a453d49ed2b7bcd6a1d6` (2026-12-04 14:30:15 +0200), range `46ee3f2^..46ee3f2`, without uncommitted changes
- **Plan / spec:** `review/0c0aaa4/REMEDIATION_PLAN.md` (17 findings of an earlier review of `0c0aaa4`)
- **Method:** read-only audit in three slices by the orchestrator, and probes at this commit, its parent and `main`. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `46ee3f2`. "At HEAD" says whether a finding still applies at `f0f6a3f`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit repairs the scans of `0c0aaa4`, and the repairs work. Scans of long values no longer fail when other sessions roll back or run `VACUUM`, `LIMIT 1` reads 150 pages instead of 6,033, and reads of an older state are protected against `VACUUM` while they run. No new defect was found.

Two defects of `0c0aaa4` are not in the plan and are still there: a checkpoint does not notice that a page could not be written (F-001 of that report, Critical, also in the current code), and `ROLLBACK` or `VACUUM` is refused while a page is being written out (F-003, Medium). They are counted there and not here.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:scan` | `src/exec/mod.rs`, `src/page/pax_leaf.rs`, `src/sql/executor.rs`, `src/storage/buffer_pool.rs`, `src/error.rs`, `tests/*.rs` | R-01, R-02, R-04, R-05 |
| `sub:tree` | `src/btree/mod.rs` | R-06 |
| `sub:history` | `src/mvcc/txn.rs`, `src/db.rs`, `docs/*.md`, `review/**` | R-03, R-07, R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Read long values only for selected rows (F-01) | `sub:scan` | Met | `to_arrow_record_batch_selected`; 836 scans against rollbacks and `VACUUM` without a read error, 52 errors before | - |
| R-02 | An early stop for `LIMIT` (F-02) | `sub:scan` | Met | single pages when the limit is smaller than a batch; 0.53 ms instead of 27.9 ms | - |
| R-03 | Protect an older state while it is read (F-03) | `sub:history` | Met | `retain_history`, taken under the structure lock. Versions that were removed before the read are missing without an error, and the document says so | - |
| R-04 | A cursor is final after an error (F-06), and has no fixed limit of pages (F-08) | `sub:scan` | Met | `ScanCursorFailed`; each page must start where the last one ended | - |
| R-05 | One rule for column types, chunk size of the configuration for differences (F-07, F-10) | `sub:scan` | Met | `validate_pax_projection_types`, `diff_zset_batches_with_chunk_size` | - |
| R-06 | A better row estimate (F-05, F-12) | `sub:tree` | Met | exact after a scan and after `VACUUM`; 20,001 instead of 10,001 after a restart, limited by the highest row number | - |
| R-07 | Plan ranges under the checkpoint lock, cursor for transactions (F-04, F-09) | `sub:history` | Met | the lock is taken before the table is looked up; the compiler refuses a commit while a cursor is open | - |
| R-08 | Documents follow the change (F-13 to F-16) | `sub:history` | Met | compared with the code | - |

## 4. Canonical findings

None.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- Let each single page write fail while a checkpoint runs, crash, and compare. This finds the remaining Critical defect.
- Free a page whose write is held, and expect the call to wait.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `46ee3f2`, debug build | 188 passed, 0 failed, 0 ignored |
| Documentation tests | 2 passed |
| Scans of long values with rollbacks and `VACUUM`, 2,000 and 64 pages | no read errors; 5 statements refused with 'pinned page' in two runs (`0c0aaa4` F-003) |
| `LIMIT` and `OFFSET` with conditions, and transaction cursors over random ranges, compared with full scans while another session writes | 906 queries and 604 cursor reads, all right |
| Sessions with own snapshots, 1,260 scans compared with a model, 80 simulated crashes | no errors |
| Random changes of indexed tables, 224 simulated crashes | no errors |
| Long values in three tables, 209 simulated crashes | no wrong data; 13 statements refused with 'pinned page' |
| One failed page write during a checkpoint, then a crash | 12 of 12 runs lost changes (`0c0aaa4` F-001) |
| Single-row reads and updates | as fast as before |
| Stress program with sessions, failing log writes, crashes and `ALTER TABLE` | 4 of 4 parts passed; errors of the older `ADD COLUMN` defect (`958d02c` F-001) appear in one part |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- The test for the ring of scans now accepts a hit rate of 90% instead of 100%. The reason in the plan, the first round of the clock, is plausible; the hit rate under load was not measured.
