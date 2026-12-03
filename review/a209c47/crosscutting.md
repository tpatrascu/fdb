# Independent crosscutting and resource review

Target: `a209c47e445cc17341d217e07a3da15fa9447e10` in `/tmp/fdb-audit-a209c47`. The complete implementation plan was read. Application source was not modified; standalone probes and notes were written under this review directory and temporary files under `/tmp`.

## Confirmed finding CC-01 — Interrupted index builds permanently strand their allocated pages

- Severity: **Medium**. Confidence: **High, independently reproduced from a valid WAL prefix**.
- Relevant plan requirements: ADR-4 durable WAL recovery, ADR-8 index lifecycle, layer-4 page reclamation, layer-6 index creation/backfill, index recovery/drop verification; matrix R04/R18/R19/R21/R22/R28/R33.
- Source references at the target commit: `src/db.rs:516-577`, especially process-local failure cleanup at 559-564 and catalog publication after the whole backfill at 567-577; `src/wal/recovery.rs:260-284`, `300-310`, `531-552`.
- Description: CREATE INDEX emits root PageImage, IndexInsert, and IndexTreeSplit system WAL while the new index remains absent from the durable catalog. Its only cleanup runs when the original process catches an error. If execution stops before the final catalog image, recovery installs the allocated index pages but never associates them with a surviving index or reclaims them. Unmatched index root changes are silently ignored. VACUUM and DROP TABLE enumerate only cataloged indexes, so neither can return these pages to the free list. A checkpoint subsequently truncates the build WAL while leaving the orphan pages allocated.
- Concrete scenario: checkpoint a table with 500 ~806-byte keys on 8 KiB pages; begin building its secondary index; stop after valid build records but before the final catalog image. Reopen from the preceding checkpoint disk plus this valid WAL prefix. The table exists and no index exists, but allocation grows from 75 to 149 pages. VACUUM, dropping the only table, and checkpointing leave 74 IndexLeaf/IndexInternal pages (606,208 bytes) in a database whose table and index catalogs are empty.
- Supporting evidence: `interrupted_build_probe.rs` and `interrupted_build_probe.log`. The probe starts from real checkpointed bytes and truncates only on a real WAL frame boundary; it does not fabricate a malformed record or modify engine code. It enumerates the final on-disk page types after maintenance. Output: `pre-build allocated=75; recovered=149; published indexes=0` and `unreachable index pages=74 (606208 bytes)`. Running target pax-inspect verify on the resulting empty database reports Verification PASSED, 149 checksummed pages and 73 free pages; its structural checks do not detect the missing ownership accounting.
- Introduction: an old CREATE TABLE could similarly strand its single initial page if interrupted before catalog publication. This commit adds a new backfill operation capable of stranding an entire O(table-size) tree, and new index recovery never handles unpublished builds. Do not describe the general orphan-allocation pattern as wholly new; the new unbounded index-build instance is introduced here.
- Recommended fix: represent builds as recoverable DDL operations with durable build identity/ownership and publication/abort state, or reconcile index-page reachability against the final catalog during recovery and reclaim pages of abandoned builds. Coordinate ownership/generation rules with the independently reported ID-reuse fix. Advancing IndexId alone does not reclaim these pages.
- Suggested regression test: checkpoint a table, cut the index-build WAL at root initialization and after leaf/internal/root splits before catalog publication, reopen, assert no partial index is visible and all unpublished pages become reusable. Then build a new index and verify lookups and bounded high-water growth after repeated interrupted builds. Include checkpoint/reopen after reclamation and a real process termination test in addition to deterministic WAL-prefix tests.

## Positive end-to-end verification

`deep_index_probe.rs` and its log independently exercise the internal-split path beyond the repository test's short-key workload:

- 1,000 randomized unique ~806-byte string keys on 8 KiB pages and a 16-frame buffer pool.
- Checkpointed catalog root inspected through DiskManager and IndexInternalRef: **level 3**, asserting at least two internal levels.
- All 1,000 exact index candidate lookups matched the expected stable RowIds.
- Indexed SQL range count was 1,000.
- All 1,000 SQL exact lookups after reopen returned the expected payload.
- Indexed DELETE of half the rows, VACUUM, checkpoint and a second reopen left the correct indexed range count of 500.

The probe passed. This supplies independent evidence for parent insertion, repeated root growth, buffer eviction, and ordinary multilevel recovery; it does not prove every crash boundary or concurrency schedule.

## Architecture and maintainability observations

The new tree keeps base-row addressing clean: keys contain stable RowId, and base physical page/slot changes do not require index updates. Full-image split planning occurs before publication and the per-index SMO lock protects topology while pages are installed. The page split child-routing and root-level calculation were traced end to end and additionally exercised by the level-3 probe above.

There is substantial policy duplication between clustered and secondary tree SMO publication, error-state handling, root persistence and reclamation. Genericizing differently laid-out pages is not automatically beneficial, but shared explicit lifecycle invariants and focused helpers for ownership/publication would reduce drift. Current problems concentrate at lifecycle boundaries rather than ordinary binary search or leaf insertion.

Prepared-plan stamps were traced from planner to session execution: chosen index scans/joins and targeted upserts record index ID/table ownership; plain inserts discover the current index set at execution; targetless DO NOTHING discovers unique indexes dynamically. An index addition does not invalidate a previously prepared table scan, which remains semantically valid but may retain a slower plan. No additional prepared-plan correctness defect was confirmed.

## Performance and resource observations (not new measured defects)

- Each IndexScan holds its index SMO read lock for the entire candidate stream (`src/index/mod.rs:427-465`), including callback work. This protects stable topology but can delay splits/vacuum on long scans. Similar clustered scan locking predates this commit.
- SQL IndexScan performs a base point lookup and predicate evaluation for every distinct candidate, so a broad range or churn-heavy index can cost more than an Arrow table scan. Planner selection is rule based without cardinality costing; the plan explicitly chose a rule-based synchronous OLTP engine. No latency/throughput claim was independently benchmarked in this pass.
- Non-indexed-column UPDATE avoids physical secondary writes, but indexed tables still fetch the old row and encode each old/new index key; any unique index also takes the table-wide unique lock (`db.rs:1613-1642`). Thus “HOT-like skip” describes index-entry maintenance, not a free or independent write path. No throughput regression threshold was measured.
- Index vacuum deletes/compacts entries but does not merge or free empty tree pages. The plan does not require shrinking live indexes; retained sparse pages are a documented capacity concern rather than a separate confirmed functional defect.
- Transaction bookkeeping stores written key bytes in addition to pending row deltas. Large write transactions can use substantial memory. No configured memory budget is promised and no exhaustion was measured.

## Test quality and remaining uncertainty

The existing tests cover positive lifecycle cases well but normal success, synchronous backfill errors and full-WAL reopen do not exercise interrupted publication. Tests named “multi-level” do not assert root height. The added independent deep probe does assert height and passes; a permanent regression should retain this assertion. The interrupted-build probe demonstrates a resource gap that ordinary structural pax-inspect verification misses.

No new network identity or authorization boundary was found in the embedded API/local CLI changes. This pass did not attempt malicious-file mutation, disk-full/fdatasync fault injection, allocator failure, cross-platform behavior, long-duration scheduler fairness, or a full performance benchmark. Those remain uncertainties, not confirmed defects. Existing confirmed findings from the primary and other reviewers were not duplicated here.
