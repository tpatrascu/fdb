# Independent storage, recovery, and compatibility review

Target: `a209c47e445cc17341d217e07a3da15fa9447e10`, inspected in `/tmp/fdb-audit-a209c47`. All line numbers below refer to that commit, not the current descendant checkout. No application source changes made.

## Confirmed finding SR-1 — Reusing an index ID lets stale split WAL replace a later index's root

- Severity: **High**; confidence: **High (reproduced twice)**.
- Relevant requirement: ADR-4 durable/idempotent WAL recovery; ADR-8 secondary index lifecycle and correctness; verification-matrix index crash recovery and DROP TABLE reclamation.
- Primary references: `src/wal/recovery.rs:260-274`, `src/wal/recovery.rs:300-310`; additional source of reuse `src/db.rs:559-569` and recovery's `DropTable` handling `src/wal/recovery.rs:153-190` versus `DropIndex`'s ID advancement at line 210.
- Description: recovery collects root changes solely by `IndexId`, ignores the split record's `table_id`, and unconditionally applies the last recorded root to the final catalog. IDs are reusable after a failed index build because the allocation counter advances only after successful backfill. They are also reusable after DROP TABLE followed by reopen without checkpoint: recovery advances `next_index_id` from surviving indexes and DropIndex records, but not from indexes removed with their table. Old index split records remain in WAL and can therefore overwrite the newly created index's valid root with a freed or repurposed page.
- Concrete scenario A: on 8 KiB pages insert 50 rows with 805-byte string keys, with the final row duplicating the first. CREATE UNIQUE INDEX splits during backfill then reports UniqueViolation. Create a nonunique index on a small Int64 column: it reuses IndexId(1). The small index returns RowId(43) for key 42 before reopen. Reopen without checkpoint and its lookup errors: `CorruptPage { page_id: PageId(13), reason: "unexpected page type Free in secondary index descent" }`.
- Concrete scenario B: create an indexed table, insert 50 wide keys to force a split, DROP TABLE, reopen without checkpoint, create another table and small index, insert key 42, then reopen again. Both indexes receive IndexId(1); final lookup errors on freed PageId(7).
- Evidence: standalone public-API harnesses retained in `repro_storage/failed_index_build_id_reuse.rs` and `repro_storage/drop_table_id_reuse.rs`. Executed with a temporary Cargo package depending on the unmodified target worktree; both runs completed and reproduced the output above. Dependencies were resolved first, then subsequent reproduction runs used `cargo run --locked`; application library and dependency versions match the target's lockfile.
- Recommended fix: reserve index IDs before any index-build WAL can be emitted and never reuse them; reconstruct their high-water mark from every index WAL/catalog page image during recovery, including indexes dropped with tables and abandoned builds. Associate replayed root changes with the full owner and index generation, and reject/discard root records belonging to earlier objects rather than overriding later catalog roots.
- Suggested regression tests: both scenarios above, asserting all new index lookups before and after repeated reopen; include creating a new index whose root does not split, creating one on a different table, and a failed backfill due to key length as well as duplicate keys. Verify with pax-inspect after checkpoint.

## Confirmed finding SR-2 — Storage compatibility instructions contradict the new format

- Severity: **Medium**; confidence: **High (direct source proof)**.
- Relevant requirement: persisted catalog v2 / deployment compatibility; accurate storage format contract.
- References: `src/page/meta.rs:10`, `src/page/meta.rs:82-87`, `docs/STORAGE_FORMAT.md:216`; parent commit's `src/page/meta.rs` has FORMAT_VERSION=1 and the same exact-version rejection.
- Description: this commit bumps the file format from 1 to 2, and both readers reject any other version, but the storage guide still says the disk format is compatible with older readers and instructs users to checkpoint before opening with an older binary. Checkpoint writes a v2 MetaPage and cannot make v2 readable by a v1 binary. Likewise upgrading the binary cannot open an existing v1 database; no migration facility is present in the changed files or available binaries.
- Concrete failure: follow the documented downgrade sequence on a newly checkpointed v2 database with the immediately preceding binary; open fails with `unsupported format version 2`. Upgrade a v1 database and the new binary rejects `unsupported format version 1`.
- Supporting evidence: MetaPage writes FORMAT_VERSION into both common schema-version and format-version fields (`meta.rs:51-55`), and checkpoint serializes `MetaPageData` using this writer. Old/new read paths use strict equality, independent of whether WAL is empty or checkpointed.
- Recommended fix: explicitly document the breaking upgrade and downgrade boundary, remove checkpoint-as-downgrade instructions, and provide an export/import or tested migration path if preservation of existing databases is required. Do not silently relabel v1 metadata: catalog payload also changed.
- Suggested regression test: retain v1 fixture, assert intentional rejection with actionable compatibility error (or migrate and verify rows); assert an old reader rejects a v2 fixture and docs do not advertise checkpoint downgrade.
- Scope note: the format bump itself is an intentional design change (catalog v2), not evidence that backward compatibility was promised. The confirmed defect is the false operational compatibility guidance; missing migration is a deployment limitation.

## Coverage and compliance

| Requirement | Independent inspection | Assessment |
| --- | --- | --- |
| ADR-8 page types 6/7; variable slots and high key | Entire `src/page/index_page.rs` and callers | Implemented; leaf and internal split accounting includes high-key storage, and promoted keys retain correct child routing. |
| Max key `(page_size-128)/4` | Entire key codec and split builders; four page sizes in unit tests | Implemented; headroom calculation fits three max entries plus max high key. |
| Nine scalar types, NULLS LAST, row-id suffix | Entire key codec, SQL compare callsite | Implemented structurally; signed-zero canonicalization conflicts with existing SQL total_cmp semantics (reported to lead for SQL verification). |
| Compact insert/delete WAL; FPI split/drop | Entire index module, record codec, recovery changed paths | Present, but SR-1 breaks lifecycle/reopen correctness. |
| Durable index create/backfill/drop/catalog | DB lifecycle callers and persisted catalog | Present; failed-backfill identifier lifetime is incorrect. Catalog publication failure behavior assigned to separate reviewer. |
| Stable RowId across base split/compaction/schema add | Base index callers, existing storage invariants and integration tests | RowId addressing correctly decouples physical base slots; no separate defect found in this scoped inspection. |
| MVCC recheck | Callers inspected for storage dependency; complete classification assigned DB reviewer | No MVCC verdict from this scoped review. |
| Index vacuum and free-page reclamation | Entire prune, page snapshot, collect and underlying free-list implementation | Dead entry deletion/compaction present; page merging/rebalancing is absent but not required by ADR-8. Failed builds reclaim pages yet keep relevant WAL, leading to SR-1. |
| pax-inspect | Entire added statistics/tree/page/verify logic and existing common helpers | Structural check added. Does not independently verify every index entry against base-table data, which the plan does not explicitly require. |
| Old file and deployment compatibility | New and parent version constants/readers plus checkpoint serialization | Deliberate incompatible format; stale instructions confirmed SR-2. |
| Existing recovery tests | Read all new index tests plus relevant WAL/page units | Normal split/reopen and DropIndex are exercised; neither failed-build/reuse nor DROP TABLE/reopen/recreate/reopen case covered. |

## Security, robustness, performance, and architectural observations

There is no network listener, user identity, authentication, or authorization subsystem in this commit. No new authentication bypass is established. Treat the embedded storage API as the trust boundary.

Index page constructors follow the existing PaxLeaf/BTreeInternal convention of validating only the common header. Slot counts, heap offsets, and high-key slices are subsequently trusted; malformed checksummed index pages can panic on indexing. The added `verify_index_tree_node`, statistics walk, and runtime `descend_to_leaf` lack a visited-page set, so a checksummed internal-child cycle can recurse indefinitely/overflow in diagnostics or loop forever at runtime. These are **unverified robustness risks**, not promoted to confirmed normal-workload security defects; the same patterns preexist for clustered pages. CRC protects accidental random corruption but is not semantic validation or authentication.

Split planning builds complete page images before publication and uses an exclusive index SMO lock, preventing normal readers from seeing partially installed split topology. However, allocation failures before WAL append can leak allocated pages; no failure-injection experiment was run. Ordinary index insert/delete mutates its page before WAL append; append failures can leave dirty changes with their previous LSN. Existing clustered paths use similar patterns, and end-to-end failure semantics need explicit fault injection before claiming a separate introduced durability defect.

Each leaf scan allocates a temporary RowId vector; full physical candidate scans and base MVCC recheck can be expensive under churn, and vacuum does not merge empty index pages. No benchmark was run by this reviewer, and no specific throughput promise is validated. The global index SMO lock is a straightforward conservative concurrency choice, not a correctness defect on its own.

## Remaining uncertainties

No power-loss, disk-full, WAL append failure, allocator failure, adversarial file mutation, or cross-platform execution was simulated. Unit/integration suite execution and release concurrency verification are being performed by the primary reviewer, so this scoped report does not claim their outcomes. SQL numeric-bound, join, upsert, prepared-plan, and DBSP behavior are assigned to other reviewers.

Additional verification: retrying the failed build's same name (`bad`) on the Int64 column reproduces the identical pre-reopen success/post-reopen Free-page error. Saved as `repro_storage/failed_index_build_same_name_retry.rs`. Recovery does not compare index names, so same-name and different-name retries share SR-1.

Additional test gap: `secondary_index_multi_level_splits_composite_and_pax_inspect_verify` inserts 1,200 approximately 60-byte string keys on 8 KiB pages but does not assert index height. That workload does not necessarily fill a root internal node; the standalone internal-page unit verifies a single internal split without proving end-to-end parent insertion/root growth. Add a deliberately wide-key workload and assert root level >=2 before checking all keys after reopen. The key codec unit directly orders Float64, while Float32 only gets a signed-zero assertion; shared logic reduces risk but does not provide equivalent coverage.
