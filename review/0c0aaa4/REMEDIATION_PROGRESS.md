# Phase 1 remediation progress

Baseline `0c0aaa433bd40ca9166f7b0d840ca5cbcae34876` on `main` tracks `origin/main`. The user had modified `AGENTS.md`, and the current audit directory was untracked. Source audit checksums and baseline logs were captured in `/tmp/fdb-remediation-baseline/`.

| ID | Severity | Status | Owner | Dependencies | Files, change, evidence and concerns |
| --- | --- | --- | --- | --- | --- |
| F-01 | High | VERIFIED | Orchestrator | F-03 shared fix | `page/pax_leaf.rs`, `exec/mod.rs` selected-slot overflow projection. Detached Arrow and debug/release HTAP checks passed. |
| F-03 | Medium | VERIFIED | Orchestrator | F-01 shared fix | `exec/mod.rs`, `mvcc/txn.rs` shared traversal and scoped GC horizon. Signed-delete and live-view tests passed. |
| P1-NEW-01 | Medium | VERIFIED | Orchestrator | F-03 | `exec/mod.rs`, `mvcc/txn.rs`, `db.rs`. Historical timestamps contribute to the GC horizon while traversing. Scope stays limited to unvacuumed history. |
| GAP-01 | Coverage | VERIFIED | Orchestrator | F-01, F-03 | `tests/concurrency_tests.rs` covers overflow reads during mutation, aborts, and vacuum. |
| F-02 | High | VERIFIED | SQL agent | Stage 1 | `db.rs`, `exec/mod.rs`, `sql/executor.rs`, `sql_query_tests.rs`, `docs/SQL.md`. Prepared LIMIT 1 now reads at most 4 of 101 leaves. |
| F-04 | Medium | VERIFIED | Orchestrator | — | `db.rs`. Catalog resolution through tree reads is protected by shared checkpoint admission. The isolated lock-order regression and eight debug concurrency tests passed. |
| F-05 | Medium | VERIFIED | Orchestrator | F-12 shared fix | `btree/mod.rs`, `page/pax_leaf.rs`, `exec/mod.rs`, `db.rs`. Pre-split occupancy, full-scan accumulation, vacuum refresh and bounded reopen fallback. In-memory stats remain approximate for partial ranges and unsampled mutations. |
| F-12 | Low | VERIFIED | Orchestrator | F-05 shared fix | `exec/mod.rs` locally accumulates occupancy for complete scans. Partial or stopped scans publish no estimate. |
| F-06 | Medium | VERIFIED | Orchestrator | Stage 1 | `exec/mod.rs`, `error.rs`. Any failure terminates the cursor, preserves the first error, and releases leaf buffers and historical retention. |
| F-07 | Low | VERIFIED | Orchestrator | Stage 1 | `db.rs`, `exec/mod.rs`. Database diffs pass the configured leaf bound to the shared walker. Public low-level wrappers retain defaults. |
| F-08 | Low | VERIFIED | Orchestrator | Stage 1 | `exec/mod.rs`, `btree/mod.rs`, `page/pax_leaf.rs`. Fence validation replaces fixed limits in scan and structural walks while preserving terminal sentinel handling. |
| F-09 | Low | VERIFIED | Orchestrator | — | `btree/mod.rs`. The epoch atomic and mutator are private. Public code reads the epoch through its getter. |
| F-10 | Low | VERIFIED | Scan API agent | Stages 1, 5 | `db.rs`, `exec/mod.rs`, `vectorized_scan_tests.rs`. Both transaction types open a cursor with the active snapshot, captured projection schema, and database scan configuration. |
| F-11 | Low | VERIFIED | Orchestrator | Stage 1 | `exec/mod.rs` validates the supported PAX Arrow types before choosing a selection path. |
| GAP-02 | Low | ALREADY_RESOLVED | Orchestrator | F-10 | `PaxRangeCursor::next_batch` implements the coalescing named as an alternative in the original plan. External reachability was handled by F-10. |
| F-13 | Low | VERIFIED | Orchestrator | Stages 1–3, 6, 9 | `docs/ARCHITECTURE.md`, `docs/DBSP_ZSETS.md`, `docs/SQL.md` describe the actual structure lock, overflow lifetime, scan knobs, bounded SQL delivery and buffer I/O behavior. |
| F-15 | Low | VERIFIED | Orchestrator | — | `db.rs` documents how callers using exhaustive DbConfig literals adopt Phase 1 scan settings. |
| F-16 | Low | VERIFIED | Orchestrator | — | `btree/mod.rs` documents tree height zero for an empty range. Existing behavior and public type are preserved. |
| F-14 | Low | VERIFIED | Buffer pool agent | — | `storage/buffer_pool.rs`. Fixed the audited formatting signature. Repository-wide rustfmt still flags baseline hunks. |
| F-17 | Low | VERIFIED | Buffer pool agent | — | `storage/buffer_pool.rs` tests bounded steady-state ring reuse and measured OLTP retention. The exact height-2 root I/O assertion remains valid and is retained. |
| GAP-03 | Coverage | VERIFIED | Orchestrator | F-04, F-16 | `vectorized_scan_tests.rs`. Sweeps seven morsel targets across full, interior and one-row ranges and reconciles every scanned RowId. |
| GAP-04 | Coverage | VERIFIED | Buffer pool agent | — | `storage/buffer_pool.rs`. Test-only synchronization exercises a real waiter during failed disk I/O, then proves frame and page reuse. |
| GAP-05 | Coverage | VERIFIED | Orchestrator | F-02 | `sql_query_tests.rs`. Seven zero-column batches retain all 224 visible rows after MVCC deletes, and SQL COUNT returns the same total. |
| GAP-06 | Coverage | VERIFIED | Orchestrator | F-03, F-07 | `dbsp_tests.rs`. Signed deltas and historical snapshots agree on a fixed unvacuumed interval during later inserts, splits and vacuum. |
