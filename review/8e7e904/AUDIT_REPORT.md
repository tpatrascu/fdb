# Audit report: `8e7e904`

**Coordinate checkpoint flushing with transaction activity**

- **Target:** `8e7e9047b57f70eddfaf0142d76079b56fc68c95` (2026-12-02 15:12:10 +0200), range `8e7e904^..8e7e904`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `8e7e904`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Checkpoints no longer race with writers: before, a page could be changed between flushing and cutting off the log. Pages also wait for a synced log now, even if commits do not sync, and a page stays dirty if writing it fails. A checkpoint now stops everything else, and one rare double failure can damage the log.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:checkpoint-wal` | `src/db.rs` (+14), `src/storage/buffer_pool.rs` (+22/-17), `src/wal/manager.rs` (+44/-25), `tests/concurrency_tests.rs` (+48), `docs/ARCHITECTURE.md` (+1/-1) | R-01 to R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | No change can fall between the flush of the pages and the cut of the log | `sub:checkpoint-wal` | Met | `checkpoint` holds `checkpoint_gate.write()`; begin, all writes, commit, abort, vacuum and DDL hold it for reading | - |
| R-02 | A page reaches the disk only after its log records are synced | `sub:checkpoint-wal` | Met | `src/storage/buffer_pool.rs:183-193` and `flush_all` call `sync_up_to`, independent of `sync_on_commit` | - |
| R-03 | A failed write loses no dirty page | `sub:checkpoint-wal` | Met | `flush_victim` clears `dirty` after the write, and the page stays in the table of pages | - |
| R-04 | A failed write to the log leaves it usable | `sub:checkpoint-wal` | Partial | the part that was written is cut off again, but see the finding | F-002 |
| R-05 | Other work goes on during a checkpoint | `sub:checkpoint-wal` | Partial | everything but reads of running transactions waits | F-001 |

## 4. Canonical findings

### F-001: A checkpoint stops all transactions while it writes all dirty pages

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:checkpoint-wal` / R-05
- **Location:** `src/db.rs` `checkpoint`, `begin_txn`
- **Issue and failure scenario:** The gate is held from the start of the flush to the last sync. Until then no transaction can begin, not even one that only reads, and none can write or commit. The pause grows with the buffer pool: with a pool of 4 GB on a disk that writes 400 MB/s it is about 10 seconds.
- **Evidence:** `checkpoint` takes `checkpoint_gate.write()` in its first line, then calls `bp.flush_all()`; `begin_txn` takes `checkpoint_gate.read()`.
- **Fix and regression test:** write most dirty pages before taking the gate, and only the rest with it. Test: many dirty pages, and a limit for how long `begin_txn` waits.
- **At HEAD:** reduced. Pages are written before the gate since `3a92e3e`

### F-002: If cutting off a partial write fails too, later commits are lost after a restart

- **Severity / Confidence / Category:** Low / Confirmed / bug
- **Slice / Req ID:** `sub:checkpoint-wal` / R-04
- **Location:** `src/wal/manager.rs` `flush_locked`
- **Issue and failure scenario:** `write_all` fails halfway, for example on a full disk. Then `set_len(start)?` fails as well and returns early. The file keeps part of a frame, and its position is behind that. The next flush takes this position as its start and writes all pending records there. Commits are reported as saved, but recovery stops at the broken frame and drops everything after it.
- **Evidence:** `flush_locked` takes `start` from `stream_position()` each time and does not remember that the repair is still to be done.
- **Fix and regression test:** remember the offset and repair it before the next write, or refuse writes from then on. Test with a file that fails both calls.
- **At HEAD:** fixed. `src/wal/manager.rs:842-848` keeps `repair_offset`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:concurrency-perf`: A checkpoint stops all transactions while it writes all dirty pages. At HEAD: reduced
- F-002 (Low), `dom:concurrency-perf`: If cutting off a partial write fails too, later commits are lost after a restart. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Vacuum, DDL and aborts during checkpoints. The new test has one thread that commits.
- A crash at each step of a checkpoint, by copying the files at that moment and opening the copy.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `8e7e904`, debug build | 20 passed, 0 failed, 0 ignored |

**Not verified**

- A failed sync is now repeated by the next caller and can then seem to succeed. That was no better before this commit, and it is described in `review/66196af/BUG_REPORT.md`.
