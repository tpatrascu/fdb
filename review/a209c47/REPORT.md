# Independent audit of secondary index implementation

Commit: `a209c47e445cc17341d217e07a3da15fa9447e10` (`add secondary indexes`)  
Compared with: `5b3fa67`  
Review date: 3 December 2026  
Scope: review only; application code was not modified.

## 1. Executive summary

**Do not approve this implementation for durable indexed workloads yet.** The feature is broadly wired through storage, transactions, SQL and diagnostics, and its normal paths work in substantial tests. Independent investigation nevertheless confirmed **six defects: two High and four Medium**.

The most serious failures are a concurrent vacuum race that permanently removes a live secondary entry and permits duplicate UNIQUE keys, and index identifier reuse that lets old WAL split records overwrite a newer index's root during recovery. Additional failures affect floating-point range results, failed DDL publication, interrupted-build space reclamation, and deployment instructions.

The exact commit builds; all **81** repository tests and all **5** release concurrency tests pass. Clippy passes with warnings. Formatting fails at both target and parent. Passing tests miss the reproduced failure histories. A separate level-3 tree probe passed 1,000 key lookups and repeated maintenance/reopen, providing evidence that ordinary deep splitting works.

The audit bundle includes the full [requirement coverage matrix](COVERAGE_MATRIX.md), [validation details](VALIDATION.md), the [plan at the reviewed commit](PLAN_AT_COMMIT.md), [file inventory](CHANGE_INVENTORY.txt), four specialist review notes, executable reproductions and retained probe outputs. Existing unrelated review files were preserved.

## 2. Overall implementation verdict

**Changes required.** The implementation satisfies much of the feature surface but fails essential secondary-index completeness, uniqueness, lifecycle and recovery contracts. The confirmed failures are reachable through public operations and valid transaction/crash histories. None requires a malformed input file.

The selected design is coherent: stable RowId addressing isolates secondary indexes from base page movement; base-row MVCC recheck safely tolerates extra stale candidates; full-image split records and an index structure lock protect normal topology changes. The implementation fails where those locally correct pieces must enforce a composite invariant across time. Recheck can discard an extra entry, but cannot recover an omitted candidate. Page-level redo can restore a tree, but cannot identify its correct object generation without reliable ownership/lifetime information.

The breaking v2 format is explicit in the plan and is not itself classified as an accidental defect. The false compatibility guidance is a defect; the absent migration facility is a deployment limitation. Future roadmap items are not counted as missing implementation. No authentication or authorization subsystem is promised by this embedded library/local CLI feature.

## 3. Requirement by requirement compliance matrix

The complete [COVERAGE_MATRIX.md](COVERAGE_MATRIX.md) contains **42 final dispositions**, with plan references, review ownership and evidence for each. Every section of the entire target plan is accounted for:

| Plan section | Coverage | Disposition |
| --- | --- | --- |
| Core requirements and ADRs 1–8 | R01–R14 | Existing invariants regression-tested; most index behavior present. F1–F3 break correctness/durability; quantitative performance claims remain unverified. |
| Seven-layer module blueprint | R15–R24 | Modules, types, records, public API and SQL wiring present. F2/F4/F6 break lifecycle guarantees; F5 contradicts deployment guidance. |
| Every verification-matrix suite and diagnostic | R25–R37 | All existing suites pass; important semantic, concurrency and crash boundaries are missing from them. |
| Historical performance assertions | R38, plus R01/R05 | Inspected implementation choices; no independent latency, throughput, clone-rate or scaling benchmark. |
| Future roadmap items 1–4 | R39–R42 | Explicitly out of scope at the target commit. Later hint-sweeper/group-commit commits were excluded. |

“Implemented” in the detailed matrix means inspected and supported by the specified evidence, not a proof over all possible executions. “Partial” identifies a concrete failing contract or a verification limit. No row remains in progress or silently omitted.

## 4. Findings ranked by severity

All references below use **the reviewed commit's line numbers**. Clickable source links point into the preserved detached checkout `/tmp/fdb-audit-a209c47`, not the later workspace HEAD.

| ID | Severity | Confidence | Finding |
| --- | --- | --- | --- |
| F1 | High | Confirmed, reproduced independently | Concurrent vacuum deletes a live key and enables UNIQUE duplicates |
| F2 | High | Confirmed, three reproduced histories | Reused index IDs let stale split WAL replace a later index root |
| F3 | Medium | Confirmed, differential probes | Signed-zero encoding causes indexed range false negatives |
| F4 | Medium | Confirmed, two independent probes | Failed catalog-full CREATE INDEX publishes a non-durable index |
| F5 | Medium | Confirmed with actual old/new readers | Checkpoint downgrade guidance contradicts incompatible format v2 |
| F6 | Medium | Confirmed, valid WAL-prefix reproduction | Interrupted index builds permanently strand their pages |

### F1 Concurrent vacuum deletes a live key and enables UNIQUE duplicates

**Severity:** High. **Confidence:** Confirmed by the primary reviewer and database reviewer.

**References:** [src/db.rs:1212](/tmp/fdb-audit-a209c47/src/db.rs:1212) through line 1223; [src/index/mod.rs:542](/tmp/fdb-audit-a209c47/src/index/mod.rs:542) through 559; [src/btree/mod.rs:329](/tmp/fdb-audit-a209c47/src/btree/mod.rs:329); idempotent insertion at [src/index/mod.rs:154](/tmp/fdb-audit-a209c47/src/index/mod.rs:154).

**Plan requirements:** R02/R03/R10/R11/R19/R28/R36; ADR-8 correct secondary mapping, strict snapshot behavior, safe dead-entry vacuum and concurrent UNIQUE enforcement.

**Description and concrete failure:** Vacuum checks whether each physical index key still has a base slot, releases the base locks, collects `dead_keys`, and later deletes those entries under only the index structure lock. An indexed writer can revive the same `(key, RowId)` between check and prune. Its insertion sees the stale entry and takes the idempotent no-op path; vacuum subsequently deletes the now-live entry.

A transaction inserts row 1 at key A, changes its own row in place to B, and changes it back to A while another thread vacuums. Vacuum can schedule `(A,1)` while the row is B, then delete it after the row is A again. After commit and checkpoint/reopen, direct row lookup returns A while index lookup returns no candidate. For a UNIQUE index, inserting a second A succeeds because uniqueness validation never discovers row 1.

**Supporting evidence:** The primary run of [vacuum_unique_race.rs](vacuum_unique_race.rs) reproduced at update iteration 622 / 1,033 vacuum passes. [Retained output](vacuum_unique_race.log) shows the live PAX row, empty index before and after reopen, and `duplicate unique key insert: Ok(RowId(2))`. A separate non-unique reproduction also persisted the omission. Iteration counts are scheduler dependent; the interleaving is established by the code.

**Introduction:** Secondary prune, its delayed candidate list and the new index mutation protocol were added by this commit. This is not a preexisting clustered-vacuum finding.

**Recommended fix:** Establish one synchronization protocol spanning indexed base mutation and secondary maintenance; exclude such mutation across vacuum's final liveness decision and deletion. Protect non-unique writers too, and document table/index lock order. Adding only the unique mutex, or rechecking without excluding base mutation, leaves a race.

**Suggested regression test:** Deterministically pause between the liveness check and prune, perform a same-transaction A → B → A update, then assert point/index equivalence, commit/checkpoint/reopen equivalence and duplicate rejection. Add concurrent indexed key updates and vacuum to the release concurrency suite.

### F2 Reused index IDs let stale split WAL replace a later index root

**Severity:** High. **Confidence:** Confirmed independently in three histories.

**References:** [src/wal/recovery.rs:260](/tmp/fdb-audit-a209c47/src/wal/recovery.rs:260) through 274 and [src/wal/recovery.rs:300](/tmp/fdb-audit-a209c47/src/wal/recovery.rs:300) through 310; failed-build ID lifetime at [src/db.rs:559](/tmp/fdb-audit-a209c47/src/db.rs:559) through 569; DROP TABLE analysis at [src/wal/recovery.rs:153](/tmp/fdb-audit-a209c47/src/wal/recovery.rs:153).

**Plan requirements:** R04/R16/R18/R21/R22/R28/R33; ADR-4 durable idempotent structural recovery and ADR-8 index lifecycle.

**Description:** Recovery collects new roots by bare `IndexId`, ignores the split record's table owner, and unconditionally applies the last recorded root to the final catalog entry with that ID. A failed build does not advance `next_index_id`. Recovery also derives the watermark from surviving indexes and DROP INDEX records but misses IDs removed with DROP TABLE. Old split records can therefore belong to a different index incarnation from the final catalog entry.

**Concrete failure scenarios:**

1. On 8 KiB pages, build a UNIQUE index over about 50 wide string keys whose last key duplicates the first. Backfill splits, then returns UniqueViolation and frees its pages. Build a small index on an integer column; it reuses ID 1. Lookup key 42 returns RowId 43. Reopen without checkpoint: recovery installs the abandoned build's root for the small index and lookup errors on a Free page.
2. Repeat the failed build using the same index name for the successful retry; the failure is identical.
3. Create and split an indexed table, DROP TABLE, reopen without checkpoint, create a new table and small index, insert key 42, then reopen again. Recovered ID reuse again lets the old split redirect the new index.

**Supporting evidence:** The primary reviewer compiled and ran all [storage reproductions](repro_storage/). [Failed-build output](repro_storage/failed_index_build_id_reuse.log) shows pre-reopen `Ok([RowId(43)])` followed by `CorruptPage` on Free page 13. [DROP TABLE output](repro_storage/drop_table_id_reuse.log) shows both indexes receiving ID 1 and the final lookup failing on Free page 7. These are normal public API operations; the programs do not fabricate WAL.

**Introduction:** Index IDs, index split replay and their watermark handling are new.

**Recommended fix:** Reserve IDs before emitting any build WAL and never reuse emitted identities. Recover the watermark from all relevant WAL and catalog images, including abandoned builds and table-dependent index drops. Associate root replay with complete object ownership/generation and prevent an older incarnation from overriding a newer catalog object. Fix both failure and drop/reopen paths.

**Suggested regression test:** Retain all three histories, reopen repeatedly, and check every new index lookup, uniqueness and ownership. Cover failed duplicate and oversized-key backfills, an unsplit replacement root and replacement indexes on both the same and different tables.

### F3 Signed-zero encoding causes indexed range false negatives

**Severity:** Medium. **Confidence:** Confirmed by before/after and scalar-versus-index differential tests.

**References:** [src/index/key.rs:55](/tmp/fdb-audit-a209c47/src/index/key.rs:55) through 75; exclusive-bound encoding at [src/index/key.rs:223](/tmp/fdb-audit-a209c47/src/index/key.rs:223); existing SQL ordering at [src/sql/expr.rs:660](/tmp/fdb-audit-a209c47/src/sql/expr.rs:660); bounds applied at [src/sql/executor.rs:1122](/tmp/fdb-audit-a209c47/src/sql/executor.rs:1122).

**Plan requirements:** R09/R12/R25/R29; ADR-8 order-preserving keys and SQL cross-numeric bounds.

**Description and concrete failure:** The new codec canonicalizes negative zero to positive zero. Existing scalar and pushed SQL comparisons use total ordering that distinguishes them. Consequently an exclusive index bound excludes both physical representations even when SQL says one should match. With rows `-0.0` and `+0.0`, `f < +0.0` must include negative zero under this engine's existing semantics; it does before index creation and omits it afterward. Likewise `f > -0.0` loses positive zero. Rechecking cannot restore excluded candidates. UPDATE/DELETE using the same scan can miss those rows too.

**Supporting evidence:** [numeric_probe.log](numeric_probe.log) reproduces the before/after discrepancy for REAL and DOUBLE. [numeric_matrix_probe.log](numeric_matrix_probe.log) compares **1,000** indexed predicates against scalar projections over all five numeric types, cross-type parameters, extreme integers, infinities, signed zeros, NaN payloads and NULL. **14** mismatches all involve these signed-zero exclusive ranges. [numeric_unique_probe.log](numeric_unique_probe.log) additionally shows scalar `-0 = +0` is false while the new UNIQUE index rejects the second zero as a duplicate.

**Introduction:** Existing total-order comparison predates the commit; the new key canonicalization and index selection introduce the inconsistent results. The plan's assertion that canonicalization matches SQL equality is contradicted by execution.

**Recommended fix:** Define and enforce one float equality/order contract across scalar SQL, Arrow pushdown, key encoding and constraints. Preserve candidate completeness at exclusive bounds. A codec change also needs a rebuild/version strategy for already persisted floating indexes; correcting only a comment or residual predicate is insufficient.

**Suggested regression test:** For both float widths, compare scalar, full scan and indexed results for all comparison operators and signed-zero bounds supplied in each numeric type. Include composite indexes, UNIQUE behavior, UPDATE/DELETE row counts and reopen.

### F4 Failed catalog-full CREATE INDEX publishes a non-durable index

**Severity:** Medium. **Confidence:** Confirmed by two independent reproductions and primary rerun.

**References:** [src/db.rs:567](/tmp/fdb-audit-a209c47/src/db.rs:567) through 577; related new table/index path [src/db.rs:419](/tmp/fdb-audit-a209c47/src/db.rs:419) through 438; capacity check [src/page/meta.rs:143](/tmp/fdb-audit-a209c47/src/page/meta.rs:143).

**Plan requirements:** R16/R21/R23/R29; consistent index lifecycle, catalog persistence and atomic table-with-index creation.

**Description and concrete failure:** Creation updates all live catalog maps before serializing/persisting the catalog page. Normal PageFull failure returns after publication. Backfill cleanup does not cover this stage. A caller sees failed DDL, yet planning and constraint enforcement use the new index. Reopening restores the old durable catalog, so the index disappears. A checkpoint in the affected process also cannot serialize the overfull catalog.

A 40,000-byte otherwise-valid index name on a default-page database deterministically exercises the same capacity limit reached by many ordinary indexes. CREATE INDEX returns PageFull for catalog page 1; `index_exists` is true and duplicate insertion is rejected before reopen. After reopen the index is absent and the same duplicate is accepted. A second probe uses a 9,000-byte name on 8 KiB pages.

**Supporting evidence:** [failed_ddl.rs](failed_ddl.rs) and [output](failed_ddl.log), plus [independent SQL probe](repro_catalog_publication.rs). The related table-with-index path has the same publication ordering by inspection; the retained runtime reproduction targets CREATE INDEX.

**Introduction:** The old `create_table` already had an analogous error pattern. This finding targets the newly added index API and newly added table-with-index path, rather than relabeling the inherited table-only behavior.

**Recommended fix:** Construct and capacity-validate the prospective serialized catalog before live publication, then use an explicit durable publication/error protocol. On determinate failure restore prior maps and reclaim staged pages; distinguish uncertain I/O outcomes from pre-publication capacity failure. Coordinate ID handling with F2.

**Suggested regression test:** Fill the catalog to a creation boundary; assert failed DDL leaves metadata, plans and constraints unchanged, permits checkpoint, and preserves behavior after reopen. Check page reuse and repeat for table-with-index creation.

### F5 Checkpoint downgrade guidance contradicts incompatible format v2

**Severity:** Medium. **Confidence:** Confirmed using both actual readers.

**References:** new format constant [src/page/meta.rs:10](/tmp/fdb-audit-a209c47/src/page/meta.rs:10), exact-version rejection [src/page/meta.rs:82](/tmp/fdb-audit-a209c47/src/page/meta.rs:82) through 87, and operational instructions [docs/STORAGE_FORMAT.md:216](/tmp/fdb-audit-a209c47/docs/STORAGE_FORMAT.md:216).

**Plan requirements:** R16/R18/R33 and storage/deployment compatibility review.

**Description and concrete failure:** The commit changes format 1 to 2 and changes the catalog payload, while the storage guide still says older readers can open the disk format after checkpointing with the new binary. Both versions use exact-version checks. Checkpoint writes v2 and cannot downgrade it. Following the documented rollback procedure causes an availability failure; replacing a v1 binary with this binary likewise cannot open the existing database.

**Supporting evidence:** [compatibility_probe.log](compatibility_probe.log) records a real parent-created checkpointed database rejected by the target with `unsupported format version 1`, and a target-created checkpointed database rejected by the parent with `unsupported format version 2`. The parent library was compiled from `5b3fa67` against the same dependency artifacts. No file-version bytes were forged.

**Introduction:** The compatibility wording predates this commit, but the new v2 format makes that retained operational instruction false. The intentional format break is separate from the documentation defect.

**Recommended fix:** Explicitly document the v1/v2 upgrade and downgrade boundary, remove checkpoint-as-downgrade instructions, and provide tested export/import or migration tooling if existing data must be retained. Do not relabel the old metadata without converting the catalog.

**Suggested regression test:** Keep v1/v2 fixtures; test intentional rejection with an actionable error or a supported migration that preserves rows and constraints. Validate the documented deployment/rollback procedure using actual binaries.

### F6 Interrupted index builds permanently strand their pages

**Severity:** Medium. **Confidence:** Confirmed by independent primary rerun of a valid crash-boundary fixture.

**References:** build before catalog publication [src/db.rs:516](/tmp/fdb-audit-a209c47/src/db.rs:516) through 577; process-local cleanup at [src/db.rs:559](/tmp/fdb-audit-a209c47/src/db.rs:559); recovery materialization [src/wal/recovery.rs:279](/tmp/fdb-audit-a209c47/src/wal/recovery.rs:279) through 284 and allocation accounting [src/wal/recovery.rs:530](/tmp/fdb-audit-a209c47/src/wal/recovery.rs:530) through 552.

**Plan requirements:** R04/R18/R19/R21/R22/R28/R33; recoverable index creation, page reclamation and resource management.

**Description and concrete failure:** CREATE INDEX writes system WAL for an entire backfilled tree before publishing the index in the durable catalog. Cleanup runs only when the original process receives an error. A crash before publication leaves recovery installing those pages without any catalog object that can own or reclaim them. Vacuum/drop enumerate only cataloged indexes. Checkpoint can discard the historical build WAL while leaving those pages allocated.

Checkpoint a 500-row table with wide keys on 8 KiB pages; interrupt its index build immediately before the final catalog image. Recovery sees no published index but grows allocation from 75 to 149 pages. Vacuum, dropping the only table and checkpoint leave **74 unreachable index pages, 606,208 bytes**, in a database with no tables or indexes. Repeated interrupted builds can strand space proportional to table size.

**Supporting evidence:** [interrupted_build_probe.rs](interrupted_build_probe.rs) and [primary output](interrupted_build_probe.log). The fixture combines the actual preceding checkpoint disk image with a real, complete-frame WAL prefix ending before index publication. It does not construct an invalid record. The specialist also observed structural `pax-inspect verify` passing this empty database; that tool does not check full ownership accounting.

**Introduction:** Interrupted table creation could already strand a single root page. This commit adds a new backfill operation capable of stranding an entire tree and does not add recovery for unpublished builds. The general orphan-allocation pattern is inherited; this unbounded index-build instance is introduced. This differs from F2's wrong-root failure and persists even if IDs stop being reused.

**Recommended fix:** Give builds durable ownership and publication/abort state, or reconcile index-page reachability against the final catalog and reclaim abandoned builds safely during recovery. Coordinate generations with F2; increasing the ID counter alone does not reclaim storage.

**Suggested regression test:** Cut valid build WAL before publication at root initialization and after leaf/internal/root splits. Reopen and require no partial index plus reuse of every unpublished page. Repeat interruptions, checkpoint and reopen, then successfully build and query a new index. Add a process-termination variant to supplement deterministic WAL-prefix tests.

## 5. Missing or incomplete functionality

The advertised basic feature set is present: primary/unique/non-unique indexes, backfill, SQL scans/joins, upsert, metadata, drop, vacuum, recovery records and prepared index stamps. Incompleteness is concentrated in the six contracts above rather than whole missing modules.

A v1-to-v2 migration/export path is absent. This is a material rollout limitation, not a promise inferred from the plan's explicit v2 design. Unpublished-build lifecycle/reclamation is absent (F6), and failed publication rollback is incomplete (F4).

Deferred PRIMARY/UNIQUE declarations are accepted while enforcing immediately: `DEFERRABLE INITIALLY DEFERRED` characteristics are discarded by the new binder paths (`src/sql/binder.rs:493–513`, `636–678`). CREATE INDEX USING HASH is also accepted as a B+ tree. These are confirmed syntax-boundary limitations; deferred semantics and hash indexes were not promised by the plan and were not supported correctly before this commit, so they are not counted as additional introduced regression findings. Unsupported options should be explicitly rejected.

The future hint sweeper, group commit, SQL extensions/wire protocol, general DBSP circuits and durable view checkpoints are explicitly future at this commit and are accounted for as such. Later implementations in the workspace are not evidence about this commit.

## 6. Regression risks

The confirmed regressions are durable missing candidates/UNIQUE violations (F1), unusable recovered replacement indexes (F2), predicate-dependent float read/write omissions (F3), process/restart disagreement after failed DDL (F4), failed documented rollback (F5) and permanent space growth after interrupted builds (F6).

Unverified risks are kept separate: long indexed scans retain the index structure read lock and may delay splits; broad index ranges with many stale entries may perform more base lookups than an Arrow scan; index vacuum buffers dead key bytes and does one base lookup per candidate; empty index pages are compacted but not merged away. No measured latency, memory-exhaustion or starvation defect is claimed from those observations.

Public fields added to structs and new enum variants can break external struct literals or exhaustive matches. The crate is v0.1 and this is an API expansion; no external consumers were available to compile. Cargo dependencies did not change.

## 7. Test coverage gaps

[VALIDATION.md](VALIDATION.md) records each build/test/static-analysis check separately and links retained logs. Specific gaps requiring permanent regression coverage:

1. The added indexed concurrency test (`tests/concurrency_tests.rs:228–346`) waits for concurrent work to finish before VACUUM/CHECKPOINT. The old maintenance stress has no secondary indexes. Neither exercises F1.
2. Index recovery tests do not combine failed backfill or DROP TABLE with ID reuse, replacement-index creation and another reopen (F2). They also omit interrupted pre-publication builds (F6).
3. Key-order units assert signed-zero canonicalization without comparing that policy to the actual SQL comparator. Ordinary numeric examples miss F3. Direct nonzero Float32 and VarChar ordering sequences are also weaker than the plan's all-nine-types wording.
4. No catalog-full index publication test exercises F4. Normal duplicate-backfill cleanup is not coverage of a later persistence failure.
5. The multilevel-named integration test uses relatively short keys and does not assert root height. The retained independent wide-key probe asserts level 3 and passes; that assertion belongs in a permanent test.
6. Prepared index invalidation is directly tested for IndexScan, with fewer explicit cases for indexed joins and targeted upserts. Shared stamp code was traced, but every consumer permutation was not executed.
7. Upsert coverage should expand to multiple conflicting UNIQUE constraints, nullable composite targets, primary-key-changing updates and stale-snapshot/concurrent conflict policy. No additional confirmed defect is inferred from these missing cases.
8. Structural diagnostics validate CRCs, ordering, sibling links and free-list shape, not semantic index completeness or every allocated page's ownership. A structural pass is not proof against F1/F6.
9. Actual v1/v2 fixtures, DDL crash-prefix tests, disk-full/fsync-error injection and sustained indexed-vacuum workloads are absent from current regressions.

Formatting is also not clean: target `cargo fmt --all -- --check` reports 130 diff sections versus 106 in the parent. This is partly inherited and partly in changed code; no formatting was applied during review.

## 8. Architectural concerns

The principal concern is ownership of cross-module invariants. Base-row mutation, secondary insertion and secondary pruning are separate operations protected by separate locks. Correctness requires a documented protocol across their entire sequence; local tree locking is insufficient (F1).

DDL similarly needs one recoverable lifecycle covering identity reservation, page allocation/backfill, catalog publication, failure cleanup and restart. Today those policies are spread between database methods, catalog serialization, split replay and free-list restoration, producing F2/F4/F6. Focused shared ownership/publication helpers and explicit states would help more than a generic rewrite of the differently laid-out B+ trees.

Numeric index coercion is shared with scans but resides in `sql/join.rs`; a neutral index-comparison module would clarify ownership. The float mismatch shows why codec ordering must be tested against the engine comparator rather than a separate assumed policy.

No new network listener, user identity or privilege boundary was found. New index names become catalog data, not filesystem paths. There is no confirmed authentication/authorization defect. Corrupt-page constructors and tree traversals follow existing trust assumptions: slot bounds/high-key offsets and cycle handling are not comprehensively validated at all entry points. Malformed-file panic/hang and I/O-error behavior remain robustness uncertainties; no memory-corruption or remote-exploit claim is made.

## 9. Prioritized remediation plan

| Priority | Work | Acceptance evidence |
| --- | --- | --- |
| 1 | Fix F1 base/index/prune synchronization | Deterministic revived-key race and indexed update/vacuum stress; point/index equality and UNIQUE rejection after reopen |
| 2 | Fix F2 identity generation and root replay | Failed-build retry and DROP TABLE/reopen/recreate/reopen histories, with ownership and all lookups verified |
| 3 | Complete recoverable DDL lifecycle for F4/F6 | Catalog-full rollback plus interrupted-build reclamation at multiple WAL boundaries; repeated failures do not strand pages or publish ghost indexes |
| 4 | Align float comparison/key semantics for F3 | Scalar/Arrow/index parity across signed zeros and NaNs; correct DML/UNIQUE behavior and persisted-index rebuild/version strategy |
| 5 | Correct F5 deployment contract | Actual old/new binary upgrade/rollback fixture checks; explicit migration or clear compatibility boundary |
| 6 | Retain deep-tree/differential probes and tighten unsupported-option validation | Root-height assertions, prepared-consumer tests, explicit rejection of unsupported deferred/index-method semantics, scoped rustfmt cleanup |

After fixes, run the locked all-target suite, release concurrency suite, clippy and scoped formatting checks, then rerun the retained reproductions as regression tests. Fixes are intentionally not included in this review.

## 10. Review coverage and remaining uncertainties

Discovery read the entire target implementation plan, repository instructions, architecture and storage/SQL contracts, enumerated all **27 changed files** (**22 modified, 5 added; none deleted or renamed**), and traced relevant existing consumers beyond the diff. The isolated target checkout avoided contamination by later hint-sweeper and group-commit changes.

Four specialist scopes completed: storage/pages/WAL/version compatibility; database/MVCC/concurrency/resources; SQL planning/execution/upsert/tests; and crosscutting architecture/resource recovery. Together with primary verification, these cover all eight requested investigation categories. Security/auth were assessed against the actual embedded trust boundary. Test quality and plan compliance were reviewed separately from passing results. All reviewers finished before consolidation. Primary verification inspected and reproduced every canonical finding, eliminated duplicate catalog-publication reports, and distinguished inherited patterns from introduced instances.

| Scope | Specialist evidence |
| --- | --- |
| Storage, key/page encoding, WAL, compatibility and diagnostics | [storage_recovery.md](storage_recovery.md) |
| Database lifecycle, MVCC, concurrent maintenance and DBSP integration | [db_concurrency.md](db_concurrency.md) |
| SQL DDL, scans, joins, upsert, prepared plans, test quality and plan compliance | [sql_correctness.md](sql_correctness.md) |
| Architecture, resource management, deep trees and interrupted builds | [crosscutting.md](crosscutting.md) |

The investigation accounts for every plan requirement but does **not** establish correctness under all possible executions. Explicitly unverified: historical throughput/latency/CoW percentages; real hardware power loss; fsync/WAL-append/allocator failure injection; exhaustive crash prefixes and thread schedules; sanitizer/Miri runs; malformed-file behavior at every parser; cross-platform execution; external Rust consumers; and exhaustive SQL AST/conformance permutations. The synthetic interrupted-build fixture verifies a valid WAL boundary, not a physical power-loss model.

The review artifacts are the only workspace additions. Both audit source worktrees remain unchanged. No fixes, commits, dependency changes or application-code edits were made.
