# Remediation progress

Current delivery scope covers High findings and their integration prerequisites. The remaining Medium and Low work is deferred at the requested cutoff. Partial work from a High batch is recorded on the original finding row.

Baseline revision `8d8f96da1aaa72e08c84d40927f57ee19ab4bbd5` on a clean `main`. See [the plan](REMEDIATION_PLAN.md) for per-finding source evidence and acceptance gates, and [the log](REMEDIATION_LOG.md) for execution evidence.

| Finding | Severity | State | Execution and integration |
| --- | --- | --- | --- |
| F-001 | High | VERIFIED | GPT-6.2 Sol High `index_scan`. `index/mod.rs`, `db.rs`, `pipeline/scan.rs`. Bounded index reads and lock release passed incremental and milestone gates. |
| F-002 | High | VERIFIED | GPT-6.2 Sol High `pax_predicate`. `pipeline/scan.rs` reuses the balanced fold from `sql/expr.rs`. Regression verifies depth, leaf order and output for 24 predicates. Incremental gate passed on source/test SHA `523e8929`. |
| F-003 | High | VERIFIED | GPT-6.2 Sol High `index_scan`. Same cursor batch as F-001. Lazy source polling and sparse compaction passed incremental and milestone gates. The optional OFFSET hint remains in the later backlog. |
| F-004 | High | VERIFIED | GPT-6.2 Sol High `sparse_views`. Compact sparse payloads in `pipeline/{scan,spool}.rs` after row reduction. Three before-fix failures passed on the formatted integrated tree. |
| F-005 | High | VERIFIED | GPT-6.2 Sol High `zero_limit`. Scheduler, plan, LimitOffset, and optimizer changes skip unused source work and validate the active LIMIT/OFFSET clause. 93 targeted unit and integration test executions passed. |
| F-006 | High | VERIFIED | GPT-6.2 Sol High `rowid_bounds`. `pipeline/scan.rs` validates incompatible Row ID values. Two pre-fix failures became passing cases. Exact-tree gate passed 2 unit and 9 SQL numeric tests. |
| F-007 | Medium | DEFERRED | Owned cursor configuration. |
| F-008 | Medium | DEFERRED | Limit coercion and reservations. |
| F-009 | Medium | DEFERRED | DBSP view snapshot and streaming. |
| F-010 | Medium | DEFERRED | F-006 validates a supplied upper Row ID bound even when a sibling empties the range. Wider optimizer and index predicate error parity remain. |
| F-011 | Medium | DEFERRED | Pipeline batch schemas. |
| F-012 | Medium | DEFERRED | Runtime VALUES typing. |
| F-013 | Medium | DEFERRED | Spool lifecycle and cancellation. |
| F-014 | Medium | DEFERRED | Size arithmetic. |
| F-015 | Medium | DEFERRED | Cursor batch verified projection slot and output width checks on index scans. Public projected lookups, bound arity and ProjectOp remain. |
| F-016 | Medium | DEFERRED | Cursor batch reuses index/table handles and avoids a second projection vector when system columns are absent. Bound allocation and residual chunk policy remain. |
| F-017 | Medium | DEFERRED | PAX resource use and stats. |
| F-018 | Medium | DEFERRED | Cursor batch verified index-local terminal errors. View, Values and Concat remain. |
| F-019 | Medium | DEFERRED | Cursor batch adds actual MVCC recheck, split/pause/vacuum, compaction, cancellation, projection and error coverage. Reconcile residual and exclusive-upper tests alongside the rest of audit §7. |
| F-020 | Low | DEFERRED | Transaction and cancellation checks. |
| F-021 | Low | DEFERRED | Targeted planner cleanup. |
| F-022 | Low | DEFERRED | API, performance and docs. |
| F-023 | High (new) | VERIFIED | GPT-6.2 Sol High `index_scan`. Current and older snapshots passed exact physical key recheck without a redundant SQL filter. Same tested tree and milestone as F-001. |
