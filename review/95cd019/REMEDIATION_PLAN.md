# Hint sweeper remediation plan

The supplied path names the supplemental audit file. This plan lives beside it, with
active work tracked in the existing local ledger and the shared review ledgers.
The canonical audit comprises F1–F9 in [REPORT.md](REPORT.md) and S1–S9 in
[SUPPLEMENTAL_NOTES.md](SUPPLEMENTAL_NOTES.md). Supplemental severities were not
individually assigned in the source. Earlier SQL, secondary-index and group-commit
audits retain their own dispositions and provide cross-module regression coverage.

Baseline: clean `main` at `627418e070d335c18df5b22ede2d1f1b489818a6` tracking
`origin/main`. All 160 debug tests passed. Clippy exited 0 with 10 existing
warning sites. Rustfmt exited 1 with 133 existing diff hunks.

| ID | Original severity | Requirement and current evidence | Batch / dependency |
| --- | --- | --- | --- |
| F1 | Critical | ADR-4, roadmap 1. Staged compaction prevents live mutation before image construction, with failure/reopen tests. Recheck spill and reclamation semantics under N1. | A |
| F2 | High | ADR-1, roadmap 1. Leaf-only pre-pin validation and direct/concurrent reclamation tests already present. | B with S5/S6 |
| F3 | High | Core snapshot isolation. Reservation rejects duplicate active commit and publication is ordered. Existing direct commit test checks the hinted old snapshot. | Final verification |
| F4 | Medium | ADR-2/4, roadmap 1. Split leaf latch covers snapshot through installation. Existing split-window reopen test. | Final verification |
| F5 | Medium | Roadmap 1. Resident sweeps follow elapsed time even under continuous candidate traffic. Existing busy/overflowed candidate test. | B |
| F6 | Medium | Roadmap 1. Resident sweeps cover rows migrated by another transaction's split. Existing cross-transaction migration test. | B, depends on F5 |
| F7 | Medium | Roadmap 1. Batch capacity bounded by pool and 4096; worker creation errors returned. Existing configuration and fault tests. | C |
| F8 | Medium | ADR-1/3, roadmap 1. PAX layout validation, unwind allocation restoration and runtime hint lengths are covered by existing tests. | B and final verification |
| F9 | Low | Roadmap 1 and ADR-6. Explicit metrics, tree readiness and historical/view locking addressed by current code and tests. | C |
| S1 | Unassigned | ADR-4, roadmap 1. Frame WAL dependency can be lowered by set_lsn. Retain the greater dependency while writing the redo LSN to the header. Check durable flush under a lagging header. | B |
| S2 | Unassigned | ADR-1, roadmap 1. The quiet path treats validation failure as no mutation, while the generic byte callback conservatively marks dirty. Move validation before mutation or use a success-only API with a documented no-write-on-error contract. Assert rejected updates leave clean bytes and successful stamps preserve WAL dependencies. | B, depends on F8 |
| S3 | Unassigned | ADR-3, roadmap 1. Vacuum disagrees with visibility on absent transaction statuses. Reclaim invisible creators and clear absent deletes consistently, with active/committed controls. Verify normal recovery reconstructs statuses before vacuum. | D |
| S4 | Unassigned | Roadmap 1. Queue poison can panic during shutdown. Keep the condition-variable handshake and ensure destructor joins on unwind. Test poisoned queue during a caught outer panic. | C |
| S5 | Unassigned | ADR-1, roadmap 1. Sweeper owns a regular pin and can exhaust the last evictable frame. Preserve demand-read capacity without making quiet stamps wait or imposing whole-pool scans on the fast path. Deterministically hold all but the last frame and attempt a miss. | B |
| S6 | Unassigned | ADR-1, roadmap 1. Resident sampling and stale candidates still exclusively latch non-leaves. Reject them before exclusive latching and preserve identity on reuse. Test non-leaf sampling and acquisition. | B, shares F2 |
| S7 | Unassigned | ADR-3, roadmap 1. Approximate plans advertise exact maxima, and a public helper lacks coverage. Represent exactness explicitly, update compaction consumers and cover helper semantics. Test stale upper bounds after slot removal. | D, depends on F8 |
| S8 | Unassigned | ADR-6, group-commit roadmap. Latest timestamp is already the published frontier. Re-run prefix and snapshot/diff tests. | Final verification, shares F3 |
| S9 | Unassigned | ADR-2, roadmap 1. Full-table sweep uses a synthetic half-open upper bound and configuration behavior is undocumented. Use a full sibling walk and document/test effective config and scan-only inline stamping. | C; integrate after A/D if touching the tree |
| N1 | New, High | ADR-4 and roadmap 1. Confirmed: an auto-spill error after buffering left the compacted image queued, so a later WAL sync published a leaf whose dropped overflow chains stayed allocated with nothing able to reclaim them. Leaf compaction now logs one `LeafCompaction` record carrying the image and the pages it retires, makes that record durable before replacing the live frame, and reclaims afterwards. | A |

Batch A owns compaction and recovery (`src/btree/mod.rs`, `src/db.rs`,
`src/wal/`, recovery tests, and buffer-pool reclamation if necessary). Its
acceptance gate is consistent live and reopened state at build failure, WAL
failure, and retry. Risks include LSN ordering, page reuse and compatibility.

Batch B owns buffer guards and quiet stamping (`src/storage/buffer_pool.rs`,
`src/mvcc/hint_sweeper.rs`), with separate isolated edits from A/C. It must
preserve zero CoW behavior, bounded work, correct frame identity during reuse,
and normal demand fetch and reclamation. Run pool, hint, recovery and release
concurrency checks.

Batch C owns queue shutdown, configuration and explicit traversal
(`src/mvcc/hint_sweeper.rs`, `src/btree/mod.rs`, hint tests). Keep documented
configuration defaults and point read latency. Test the endpoint, worker
shutdown, and existing explicit sweep readiness and metrics.

Batch D owns MVCC planning and PAX hint helpers (`src/mvcc/txn.rs`,
`src/page/pax_leaf.rs`, compaction call sites). Preserve conservative hints
when commit timestamps are unknown and snapshot/GC horizon rules. Run MVCC,
PAX, hint and recovery tests.

Integrate isolated patches one at a time, review each diff and rerun affected
checks. Final verification includes locked build, type check, all-target tests,
release concurrency, Clippy, rustfmt baseline comparison and diff hygiene.
