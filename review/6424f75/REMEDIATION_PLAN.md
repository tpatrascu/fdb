# Group commit remediation plan

Scope is the 15 findings from [the audit](REPORT.md) and its ten test gaps. The original Group Commit WAL plan was read from the location in the audit. Earlier audit directories and root tracking entries record separate changes. The implementation and validation queue runs one issue at a time.

| ID | Severity | Requirement | Cause and affected files | Change and acceptance evidence | Dependency or risk |
| --- | --- | --- | --- | --- | --- |
| GC-01 | Medium | C7–C10, T3 | View unwind poisons Stage 3 and triggers transaction Drop after commit. `src/db.rs` | Complete the publish slot and preserve the committed outcome before resuming the panic. Inject a view panic and verify later commits, live reads and reopen. | Keep publication order and release outer guards before resuming unwind. |
| GC-02 | Medium | W13, W17 | A sole waiter always lingers. `src/wal/manager.rs` | Enter linger with evidence of a concurrent arrival. Verify lone and concurrent epochs. | Preserve coalescing for staggered arrivals. |
| GC-03 | Medium | W15–W16, W18 | Epoch-wide errors reach later LSNs and can be overwritten before a follower wakes. `src/wal/manager.rs` | Preserve the plan's epoch-wide policy, document it, count failed epochs and retain the error for affected waiters. Test a post-drain arrival and retry. | GC-04, GC-15. |
| GC-04 | Medium | W12, C8, C10, T1–T3 | Guard outcomes lack direct regressions. `src/wal/manager.rs`, `src/db.rs` | Inject Stage 1/2 failure and leader unwind with private hooks. Verify slot progress, views, follower outcomes and retry. | GC-01, GC-03, GC-15. |
| GC-05 | Low | C13–C18 | Runtime cursor is write-only. `src/mvcc/txn.rs` | Enforce ordered slot resolution at the manager boundary. Test an aborted hole. | GC-06. Commit hints must use the committed frontier. |
| GC-06 | Low | C19 | The live manager would bypass the database sequencer. `src/mvcc/txn.rs`, `src/db.rs` | Keep and serialize the standalone API. Reject direct commit on a database-owned manager before allocating a slot. Test both. | GC-05. Preserve duplicate-commit rejection. |
| GC-07 | Low | W4–W5, T4 | Buffer-only nonblocking guarantee also claimed for auto-spill. `src/wal/manager.rs` | Document the lock boundary. Force write-only spill and inspect frames and watermarks. | Preserve memory bounds. |
| GC-08 | Low | V1 | Zero-view path intentionally skips Arrow conversion. `src/db.rs`, `tests/group_commit_tests.rs` | Document eager row validation. Test viewless commit and later seeding. | ADD COLUMN extends deltas with defaults. |
| GC-09 | Low | W18, T7 | Replacement frames bypass byte and record counters. `src/wal/manager.rs` | Count replacement frames at install. Assert exact deltas and frame size. | GC-13 lifecycle. |
| GC-10 | Low | W2, W8 | An oversized drain loses the spare allocation. `src/wal/manager.rs` | Keep a capped spare and test a large drain and the next swap. | Allocate outside the append lock. |
| GC-11 | Low | Repository hygiene | Per-user Claude settings tracked at HEAD. `.gitignore` | Ignore and untrack the file while preserving the local copy. Verify with Git. | Keep user changes intact. |
| GC-12 | Low | W21, D4, V-2, T9 | Tests infer batching from scheduler timing. `src/wal/manager.rs`, `tests/group_commit_tests.rs` | Control WAL epoch arrivals and retain strict batching. Check integration durability and exact accounting. Run on one available CPU. | GC-02, GC-03, GC-04. |
| GC-13 | Low | W6, W10, W14, T7 | Checkpoint rename can leave a barrier pending behind the durable watermark. `src/wal/manager.rs` | Make file and directory durability state coherent and retry the barrier. Inject a failure and sync an older target. | Preserve successful replacement and legacy format. |
| GC-14 | Low | V7–V8, V12, D6 | Exact fallback excludes writers until validated state applies, and readers share that lock. `src/dbsp/view.rs`, `docs/ARCHITECTURE.md` | Document lock duration and ordering for fallback and serial mode. | Revalidation after durable commit can reject a now-durable transaction. |
| GC-15 | Low | C10, W16, T8 | A failed durable commit can leave a replayable commit marker before abort. `src/db.rs`, WAL and recovery tests | Resolve and document definite and indeterminate error outcomes. Verify record order and reopen. | GC-03, GC-04. A crash during failed sync can have an indeterminate outcome. |
| GC-T05 | Low | V4, V6–V7 | Missing lower SUM and weighted COUNT boundary checks. | Cover precommit overflow rejection and reopen. | GroupBy test harness. |
| GC-T06 | Low | W18 | Missing waiter telemetry coverage. | Assert fast path, piggyback and peak waiter counts under a scripted epoch. | GC-12. |
| GC-T07 | Low | C3, W14, D4 | Concurrent checkpoint coverage mostly uses the append branch. | Verify actual replacement between writer waves and subsequent replay. | GC-13. |
| GC-T10 | Low | ACID validation | Process reopen differs from a physical power cut. | Record the environment's capabilities and run available coverage. | Needs a power-cut VM or block-device fault harness. |
| GC-N01 | Low | C13–C16 | A trailing aborted recovered slot masquerades as a commit in `TxnManager::new`. | Derive the committed frontier from recovered outcomes and test reopen with an aborted tail. | GC-05. |
| GC-N02 | Medium | V2, V6 | Weighted DISTINCT uses unchecked addition in Stage 3, and join has similar arithmetic. | Trace supported weights and fix reachable overflow or reject it before WAL with boundary tests. | Preparation without locks can validate shape but has no stable view state for arithmetic. |

Start with GC-01, GC-05 and GC-06 for Stage 3 invariants. Resolve GC-13, GC-03 and GC-15 before completing GC-04. Verify each issue before moving on and rerun full checks and the benchmark after integration. T1–T4, T8 and T9 are tracked under their linked findings. T5–T7 and T10 have independent IDs.

## Findings discovered during implementation

| ID | Severity | Requirement | Cause, implementation, and acceptance | Dependency and risk |
| --- | --- | --- | --- | --- |
| GC-N03 | Medium | W9 | WAL could lose drained bytes if locating the file position failed, or retry from an incorrect offset after rollback failure. Capture the cursor before draining and repair it before retry. Verify ordered frames after I/O errors and unwinds. `src/wal/manager.rs` | GC-04. File position and pending state must advance together. |
| GC-N04 | Medium | V2 | Weighted JOIN could overflow inputs, products and cumulative output. Reserve absolute input weights for the parallel path, validate exactly before WAL on the boundary, and consolidate seed inputs across pages. Test oversized products, cancelling deltas and multi-page reopen. `src/dbsp/{view,operator,zset}.rs`, `src/db.rs`, group commit tests | GC-N02 and GC-14. Preserve published weight type and normal batching, and take reservation locks in a consistent order. |
| GC-N05 | Medium | W12, C8, C10 | Stage 1/2 unwind could poison outer locks and undo a row before cancellation was durable. Catch at the I/O boundary, complete cancellation, then unwind outside the guards. Verify both modes and later writes across reopen. `src/db.rs` | GC-04, GC-15. An unresolved cancellation leaves row versions for recovery. |

The GC-N02 implementation covers weighted DISTINCT. GC-N04 owns the separate JOIN boundary.
