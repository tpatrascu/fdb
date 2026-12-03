# Remediation log

Chronological record of architectural decisions, discoveries, deviations, integration
decisions, newly discovered defects and validation results. Companion to
[REMEDIATION_PLAN.md](REMEDIATION_PLAN.md) and [REMEDIATION_PROGRESS.md](REMEDIATION_PROGRESS.md).

## Entry 0 — Scope, document placement and baseline

- The original audit bundle in `review/a209c47/` is untracked and is preserved byte for byte.
  Only the four tracking documents (`REMEDIATION_PLAN.md`, `REMEDIATION_PROGRESS.md`,
  `REMEDIATION_LOG.md`, `VERIFICATION_MATRIX.md`) and the final `REMEDIATION_REPORT.md` are
  added to it.
- `review/` already contains `REMEDIATION_PLAN.md`, `REMEDIATION_PROGRESS.md`,
  `REMEDIATION_LOG.md`, `VERIFICATION_MATRIX.md` and `REMEDIATION_REPORT.md` committed in
  `5b3fa67` for the **previous** audit cycle (the 13-finding SQL-engine audit of `281ef10`).
  The task text names both `review/a209c47/...` and `review/...` paths for the tracking
  documents. Writing to `review/` would destroy that earlier cycle's record, so every document
  for this cycle lives in `review/a209c47/` alongside the audit it remediates. The earlier
  files are left untouched.
- Baseline captured: `HEAD = 6424f754db9a473d7b8cf299d9e8ba6ec0c23f77`, working tree clean
  except the untracked audit directory. Baseline validation (build, 101 debug tests, 5 release
  concurrency tests, clippy warning set, 133 formatting diff sections) is recorded in
  REMEDIATION_PLAN.md. **No pre-existing test failures.** The formatting failure and clippy
  warnings are pre-existing; `AGENTS.md` requires formatting changes to stay scoped to the
  patch, so the inherited debt is not reformatted.
- All six canonical findings plus `SQL-01` were independently re-verified against the baseline
  (not the audited commit) before planning; F3 and SQL-01 were reproduced at the baseline with
  the `fdb-sql` binary. Evidence per finding is in REMEDIATION_PLAN.md
  ("Re-verification of every original finding against the baseline"). Nothing was invalid,
  outdated or already resolved.
- Implementation is performed sequentially by the orchestrator in the primary working tree: F2,
  F4 and F6 are one coherent lifecycle change, and F1/F3 touch the same files (`src/db.rs`),
  so parallel worktrees would conflict on shared contracts rather than save time. Phase 8
  reviewers are fresh agents that did not implement the fixes.

## Entry 1 — Batch A: one recoverable lifecycle for index DDL (F2, F4, F6)

**Architectural decision — index identity is reserved, not allocated on success.** The three
findings share one root cause: an index build had no durable identity and no publication/abort
state. Rather than three patches, Batch A gives a build one lifecycle:

1. **Reserve.** `create_index_with_kind` and `create_table_with_indexes` now advance
   `Catalog::next_index_id` under the catalog write lock *before* anything is allocated or
   logged, and never roll it back. A failed build therefore burns its identity by design.
2. **Record the reservation durably.** `next_index_id` lives only in the `MetaPage`, which is
   written at checkpoint, so an in-memory reservation is not enough across a crash. The new
   `WalRecord::IndexBuildBegin { table_id, index_id, root_page_id }` (type 18) is appended by
   `index::begin_index_build` *before* the root page image, so every page a build allocates is
   preceded in the log by a record naming its owner. `init_empty_index_root` was renamed to
   `begin_index_build` rather than left beside the new function, so no caller can create an
   index root without the reservation.
3. **Recover the watermark from all evidence.** Recovery now raises `next_index_id` from
   `IndexBuildBegin`, `IndexTreeSplit`, `IndexInsert`, `IndexDelete`, `DropIndex` and surviving
   catalog entries. This is what fixes the audit's `DROP TABLE` history: an index removed with
   its table leaves no catalog entry and no `DropIndex` record, but its build and split records
   remain, so its identity is still accounted for.
4. **Make root replay ownership-aware.** `index_root_changes` is keyed by `(TableId, IndexId)`,
   and a recorded root is installed only when the root page image itself names that table and
   index (`page::index_page::index_page_owner`). With never-reused identities this is defence in
   depth, but it is cheap and it converts "silently install the wrong root" into "ignore a stale
   record".
5. **Reclaim abandoned builds.** Recovery accumulates an `IndexBuildTrace` per identity (the
   pages it touched, with the last LSN that wrote each) and retires the pages of any identity
   that has no surviving catalog entry and no drop record, reusing the existing `retired_pages`
   free-list reconstruction. Attribution by per-page max LSN means a page that a later owner
   rewrote is skipped by the header checks already in `recover_free_list`; `entry().or_insert()`
   means a drop record's retirement wins over a build's.
6. **Publish only what the catalog can hold.** `prospective_catalog_page` serializes the catalog
   that *would* result from an addition. `create_index_with_kind` validates it twice — once
   before allocating or backfilling anything (so the common catalog-capacity failure costs no
   work at all) and once before publication — and the publication order became
   *validate -> log -> publish -> install*.

**Deviation from the suggested fix.** The audit asked to "distinguish uncertain I/O outcomes
from pre-publication capacity failure". The implemented protocol is explicit about where the
boundary is: serialization and `wal.append` are determinate (nothing durable happened, so the
live catalog is left untouched and staged pages are returned to the free list via
`abandon_staged_pages` / `abandon_index_build`), while a failure in `install_logged_catalog_image`
after a successful append is uncertain (the frame may still become durable, so the publication is
kept and the error is surfaced). Rolling the live maps back after a successful append would be
the actual bug: recovery would then install a catalog the process had disowned.

**Scope decision.** `create_table`'s inherited publication-before-persistence ordering was fixed
with the same helper. It is the same root cause, it is two lines, and leaving it would have left
`create_table_with_indexes`'s neighbour path inconsistent with itself. The orphaned *table* root
page of an interrupted `CREATE TABLE` is explicitly inherited behaviour per REPORT.md §F6 and was
not addressed; it is recorded as a limitation.

**Discovery — `pax-inspect verify` could not see the defect.** The audit noted that structural
verification passed a database with 74 unreachable index pages. `cmd_verify` gained a step that
reads every page on disk and requires each `IndexLeaf`/`IndexInternal` page to be reachable from
exactly one cataloged index's root, which is precisely the F6 signature. The same change threads a
visited-page set through `verify_index_tree_node`, so a checksummed-but-cyclic child pointer now
reports a corrupt tree instead of recursing until the stack overflows — the robustness risk
`storage_recovery.md` raised for the diagnostics walk. The parameter growth was absorbed by an
`IndexWalk` struct rather than a new `#[allow(clippy::too_many_arguments)]`.

**Validation.** Fail-before/pass-after was established for every new test by stashing `src/`
and rerunning. The baseline failures reproduce the audit's exact symptoms:
`CorruptPage { page_id: PageId(14), reason: "unexpected page type Free in secondary index descent" }`
for the failed-build history, `PageId(7)` for the `DROP TABLE` history,
`assertion failed: !db.index_exists(&huge)` for the catalog-full publication, and allocation
growing `[62, 92, 122]` pages across three interrupted builds. The first interrupted-build test
cannot compile against the baseline (it keys on the new record type), so the repeat-interruption
test is the fail-before evidence for F6. After Batch A: 106/106 debug tests, 5/5 release
concurrency tests, the baseline clippy warning set unchanged, and `cargo fmt --all -- --check`
back to the baseline's exactly 133 diff sections (five new sections introduced by the patch were
formatted away; the inherited debt was left alone per `AGENTS.md`).

**New defect N1.** A single `Database::open` in the new F2 test failed once during one full-suite
run that shared the machine with a concurrent clippy build; the error text was lost to `unwrap()`.
It did not reproduce in 20+ runs of the test, 15 runs of the whole test binary, or six full
`--all-targets` suites, and the temporary database left behind by the failing run reopens cleanly
under the fixed code. The test now panics with the error text so a recurrence is diagnosable. It
is tracked as DEFERRED rather than closed as environmental.

## Entry 2 — Batch B: one synchronization protocol for base and secondary mutation (F1)

**Architectural decision — a per-table index maintenance `RwLock`, not the `unique_lock`.** The
audit ruled out reusing `unique_lock` because non-unique writers never take it, and ruled out
"recheck without excluding base mutation" because the recheck cannot reconstruct a candidate that
was pruned. The defect is a missing *exclusion*, so the fix adds exactly one:
`TableHandle::index_maintenance_lock`. Indexed writers hold it **shared** across uniqueness
validation, the base write and the secondary insertions; `Database::vacuum` holds it
**exclusively** across the liveness decision and the prune that acts on it. Writers therefore
still run concurrently with each other — `unique_lock` keeps its existing role of serializing
uniqueness validation — while the revive-between-decision-and-prune interleaving becomes
unreachable.

**Lock order.** The audit asked for a documented order to avoid table/index SMO inversion. It is
now recorded in `src/btree/mod.rs`'s module docs and on the field itself:
`Database::checkpoint_gate -> TableHandle::index_maintenance_lock -> TableHandle::unique_lock ->
TableHandle::smo_lock -> IndexHandle::smo_lock -> page latches`. The new lock is always acquired
before any SMO lock or page latch, which is what makes it deadlock-free against vacuum: vacuum
holds it while taking the table SMO read lock (inside `row_has_live_key`) and the index SMO write
lock (inside `prune_index_entries`), and no writer ever waits for it while holding either.

**Scope decision — the base PAX vacuum stays outside the exclusion.** `vacuum_table_with_sweeper`
runs before the index phase and is not covered, so writers are only excluded for the index phase.
Extending the exclusion over the whole of `vacuum` would block indexed writers for the duration of
a full table compaction for no correctness gain: the finding is about the index entry decision, and
the liveness checks run after the base phase has already finished.

**Discovery — the window is not reachable deterministically from outside the crate.** The audit's
own reproductions needed 622 to 6,964 racing iterations and noted that "deterministic
orchestration is recommended for permanent regression tests". There is no public seam into
`vacuum`'s internals, so the authoritative regression test is a lib unit test in `src/db.rs`
driving a private one-shot `test_vacuum_prune_hook` — the same injection pattern already used by
`WalManager::test_write_hook` / `test_sync_hook`. The hook signals that vacuum is inside the
window and then waits up to 500 ms for a writer to revive the key; with the exclusion in place the
writer cannot even begin, so the wait runs to its deadline and the test asserts the writer did not
complete inside the window. Without the exclusion the same test also fails on the consequence:
`index_get` returns `[]` for a key the base row currently holds, exactly the
`PAX Some(Row { values: [Int64(0)] }) / index []` mismatch in `db_concurrency.md`.

**Honest limitation recorded in the test.** The concurrency-suite stress test fails reliably on an
unfixed *debug* build (3/3) but not on an unfixed *release* build, even at 20,000 rounds with the
narrowest key cycle: an optimized vacuum pass over a handful of entries is too short to be
interrupted. Rather than inflate the test until it occasionally catches the race, the comment in
`tests/concurrency_tests.rs` states which half of the coverage it provides and points at the
deterministic unit test.

**Validation.** 108/108 debug tests, 6/6 release concurrency tests, baseline clippy warning set
unchanged, `cargo fmt --all -- --check` back to the baseline's 133 diff sections.

## Entry 3 — Batches C, D, E: one float contract, explicit rejections, and the real deployment boundary

**F3 — fix the codec, not the comparator.** The engine has exactly one float comparator and it is
IEEE-754 total order: `sql::expr::sql_compare` uses `total_cmp`, `types::OrdValue` uses `total_cmp`
for sort order and DBSP keys, and the arrow-rs `cmp` kernels behind scan pushdown are themselves
specified on IEEE-754 `totalOrder`. That was confirmed empirically before changing anything: on the
baseline, `WHERE f < 0.0` over an unindexed table returns `{-0.0, -1.0}`, so the full-scan path
already orders `-0.0` below `+0.0`. The key codec was the single outlier, and its bit transform is
*already* the total-order transform — the only divergence was the `if *v == 0.0 { 0.0 }`
canonicalization in front of it. Removing those two lines makes index order and index equality
byte-for-byte identical to the comparator. Changing `sql_compare` instead would have rewritten
documented, tested behaviour across DBSP, `ORDER BY` and pushdown to fix an index bug.

**F3 — version strategy.** The audit required a "rebuild/version strategy for already persisted
floating indexes". `fdb` has no per-index format field and no migration facility, so the only
mechanism that fails closed is the file format version: `FORMAT_VERSION` 2 -> 3. A database holding
a float index built by the old codec is now rejected on open instead of silently answering range
and `UNIQUE` queries inconsistently with its own `=` operator. The alternative — leaving the version
at 2 and documenting "rebuild your float indexes" — fails open, which is the exact pattern the audit
identified as this commit's recurring weakness.

**T3 — the unit test asserted the defect.** `preserves_order_for_all_scalar_types_and_nulls_last`
contained `assert_eq!(enc(Float32(-0.0)), enc(Float32(0.0)))`, i.e. it pinned the broken policy in
place, which is why the suite passed over F3. It is replaced by a property test that cross-checks
405 key-byte comparisons against `OrdValue` over all nine types, so the codec can no longer have an
ordering policy of its own, plus explicit Float32 *and* Float64 total-order sequences (the audit
noted Float32 ordering was untested) including `-NaN`, both zeros and both infinities.

**SQL-01 — reject, don't reinterpret.** `ConstraintCharacteristics` and `index_type` live on the
same `PrimaryKeyConstraint` / `UniqueConstraint` structs for both inline column options and table
constraints, so two small helpers cover all four binding sites plus `CREATE INDEX ... USING`.
`NOT DEFERRABLE` and `INITIALLY IMMEDIATE` describe what the engine actually does and stay accepted;
`DEFERRABLE`, `INITIALLY DEFERRED`, `NOT ENFORCED` and any non-B+tree access method are now errors.
`Error::SqlPlan` was chosen over `Error::Unsupported` purely for consistency with the adjacent
`NULLS NOT DISTINCT` and partial-index rejections.

**F5 — the documentation was describing an impossible operation.** `docs/STORAGE_FORMAT.md` claimed
"the disk page format is compatible with older readers" and told operators to checkpoint before
opening with an older binary. A checkpoint rewrites page 0 with the *current* version, so the
procedure cannot work in either direction. The section is replaced by a §8 that states the exact
boundary, tabulates versions 1/2/3 with what changed in each, gives the only supported migration
(export with a matching build and reload) and an upgrade/rollback checklist whose rollback step is
"restore the copy you took", because that is the only mechanism that exists.

**New defect N2, found while writing F5's test.** `stored_page_size` falls back to the WAL's
checkpointed page-0 image when the disk meta page is unreadable — but when no such image exists it
discarded the original error and reported `CorruptPage { reason: "no valid checkpoint backup for the
meta page" }`. That is precisely the actionable diagnosis F5 needs, thrown away one frame below the
caller. Fixed so the fallback surfaces the real meta-page error (and still surfaces a torn
checkpoint image's own error when one is present). The F5 regression test asserts the variant and
the message text, so it covers N2 as well.

**Discovery — a checkpointed WAL overrides page 0 by design.** The first version-fixture attempt
patched only `data.pax` and the database opened happily: recovery prefers the checkpoint's page-0
image over an unreadable disk meta page, which is deliberate and is covered by the existing
`checkpoint_wal_can_restore_the_meta_page` test. The fixture therefore models a checkpointed
database whose WAL has been truncated away, which is the state where the version check alone
decides. This is also why the audit's own probe needed to *compile the parent library* to
demonstrate F5 rather than editing bytes.

**Validation after Batches C, D and E.** 112/112 debug tests, 6/6 release concurrency tests, clippy
at the baseline's 10 warnings, `cargo fmt --all -- --check` at the baseline's 133 diff sections.

## Entry 4 — Batch F: the coverage gaps that were not symptoms of a defect

**T5 — the "multi-level" test was not multi-level.** `deep_secondary_index_asserts_root_height_and_survives_maintenance`
reproduces the workload the audit's independent `deep_index_probe` used (1,000 wide keys, 8 KiB
pages, a 16-frame buffer pool so the build must evict and re-fetch) and asserts the tree height
through `pax-inspect summary`. The measured height is **4** — three internal levels, 35 internal
nodes, 186 leaves — so the `>= 3` assertion has margin and genuinely covers repeated root growth
and parent insertion, which the existing 60-byte-key test never forced. The audit asked for this
assertion to become permanent, so the probe's whole shape is kept: every exact lookup after reopen,
indexed deletes of half the rows, vacuum, checkpoint, structural verification and a second reopen.

**T6 and T7 found no defects, which is itself the result.** Prepared-plan stamps were already
correct for indexed joins and for targeted upserts, and the upsert permutations the audit listed
(two distinct UNIQUE constraints, nullable composite targets, a primary-key-moving `DO UPDATE`) all
behave correctly, including the important negative case: a collision on a *non-target* unique index
still raises `UniqueViolation` rather than being swallowed by `ON CONFLICT (other_col)`. Both tests
passed on first run. The audit predicted this ("No additional confirmed defect is inferred from
these missing cases"), and the gaps are now closed rather than argued about.

**T6 pins a documented asymmetry.** A targetless `ON CONFLICT DO NOTHING` resolves the unique index
set at execution time and carries no index stamp, so it is *not* invalidated by `DROP INDEX` — it
simply stops treating the key as a conflict. `sql_correctness.md` asked for that distinction to be
documented; it is now asserted in a test as well as described in `docs/SQL.md`.

**Discovery while writing T4's second half.** `catalog_full_create_table_with_indexes_publishes_nothing`
initially failed on its allocation assertion: `create_table_with_indexes` reclaimed its staged pages
correctly, but it had already allocated them before discovering the capacity failure, so the
high-water mark had moved. Rather than weaken the assertion, both table-creation paths now validate
the prospective catalog *before* allocating anything, matching what `create_index_with_kind` already
did. A determinate capacity failure now allocates nothing at all in all three creation paths, and
the staged-page reclamation remains for failures that can only be detected later.

**Scoped formatting.** `tests/sql_index_tests.rs` had zero formatting diff sections at the baseline,
so after appending the new tests the whole file was run through `rustfmt` — every resulting change
is inside the added code (`git diff --stat` reports insertions only). The repository's 133 inherited
diff sections elsewhere were left untouched, per `AGENTS.md`.

**Validation after Batch F.** 116/116 debug tests, 6/6 release concurrency tests, clippy at the
baseline's 10 warnings, `cargo fmt --all -- --check` at the baseline's 133 diff sections.

## Entry 5 — Phase 7: system-wide integration pass

The whole diff was re-read as one change, with specific attention to the contracts the audit
called out as spanning modules.

**Lock order and deadlock freedom.** The only new lock is `TableHandle::index_maintenance_lock`,
and every path acquires it before any SMO lock or page latch. Checked each holder:
`insert_weighted` and `update` take it shared under `checkpoint_gate.read()`; `vacuum` takes it
exclusively under `checkpoint_gate.read()`; `create_index`, `drop_index` and `drop_table` hold
`checkpoint_gate.write()` instead, which already excludes both vacuum and every transaction, so
index backfill does not need it; the hint sweeper never takes it, so it cannot form a cycle with a
page latch it holds. `prospective_catalog_page` takes `catalog.read()` while the caller holds
`catalog_persist_lock`, which is the same order every existing publication path uses
(`persist_lock -> catalog lock`), so the new serialization cannot invert against them.

**The abort path deliberately stays outside the exclusion.** `abort_internal` only *deletes* index
entries, and only for rows the aborting transaction inserted, so it cannot revive a key. Both
interleavings against vacuum were traced: if vacuum sees the base slot still present it does not
prune, and if the undo already removed it both operations delete the same entry idempotently.

**Granularity of the exclusion is per statement, not per transaction, and that is correct.** The
revive the finding depends on happens entirely inside one `update` call (base write plus
`index_insert`). An *uncommitted* update cannot make an entry prunable in the first place, because
`row_has_live_key` tests physical slot presence and the pre-update version is still on the page
until the base vacuum removes it below the GC horizon.

**Cross-contract interaction F2/F3.** The key codec change alters index key bytes, and recovery
replays `IndexInsert` keys verbatim from the log, so a log and its database always agree. Mixing is
prevented by the version bump, and `checkpoint_meta` now fails closed on a foreign-version page-0
image because `MetaPageData::read_from` rejects it.

**Diagnostics against legitimate states.** The new ownership accounting skips `Free` pages (so
pruned-but-unmerged index pages are fine), index keys never overflow (they are length-capped), and
an index page reachable from two indexes is reported rather than silently counted twice.

**New hardening N3.** `DiskManager::allocate_page` discards a free-list head that is at or above
`next_page_id`. The abandoned-build reclamation can retire a build's root page whose `PageImage`
frame was cut, and that page was not counted in `max_page_id_seen`, so recovery could in principle
publish a free-list head at the high-water mark and lose the list on the next allocation. `recover`
now raises `max_page_id_seen` past every `IndexBuildBegin.root_page_id`. **No reachable failure was
constructed**: the root is the build's first allocation, so if a free list existed it would have
supplied the root and the root would not be at the boundary; with the fix reverted the strengthened
fixture still passes. It is recorded as hardening, not as a fixed defect. The F6 fixture was
strengthened anyway to start with a non-empty free list and to assert that recovery preserves it,
since an interrupted build over a database with free pages is worth covering on its own.

**Also checked and found unaffected.** `DiskManager::read_page` maps a beyond-EOF read to
`CorruptPage`, which is the arm `recover_free_list` already handles, so retiring a page whose image
never reached disk cannot fail recovery. Checkpoint still persists `next_index_id` from the catalog,
so an identity reserved in memory becomes durable at the next checkpoint as well as through its
`IndexBuildBegin` frame. No migration, authentication or authorization surface exists to re-check.

**End-to-end behaviour.** A release-build `fdb-sql` session exercised primary key + unique + plain
secondary indexes, an `IndexScan` plan, `ON CONFLICT DO UPDATE ... RETURNING`, a live
`CREATE MATERIALIZED VIEW` group-by (deltas correct after update and delete), `VACUUM`,
`CHECKPOINT`, reopen, and `pax-inspect verify`/`summary`, which report
`Index page ownership verified (3 pages across 3 indexes, no orphans)`.

**Full validation at the end of Phase 7.**

| Check | Result |
| --- | --- |
| `cargo build --locked` | passes |
| `cargo test --locked --all-targets` | **116 passed, 0 failed** (baseline 101; 15 added) |
| `cargo test --locked --release --all-targets` | **116 passed, 0 failed** |
| `cargo test --locked --release --test concurrency_tests` | 6 passed, 0 failed |
| Repeat runs | 3x debug and 2x release full suites, no failures |
| `cargo clippy --locked --all-targets` | 10 warnings, byte-identical to the baseline set |
| `cargo fmt --all -- --check` | 133 diff sections, per-file counts identical to the baseline |
| `pax-inspect verify` | passes on every fixture the tests build, including the new ownership accounting |

## Entry 6 — Newly discovered High-severity defect N4 (inherited `ALTER TABLE` publication)

Found while the Phase 8 reviewers were running, by asking the F4 question of every *other*
publication path rather than only the ones the audit named.

`Database::alter_table_add_column` builds a candidate schema, assigns it into the live
`TableHandle` (`*schema = candidate`), and only then calls `persist_catalog_locked()`. That call
can fail with `PageFull` for exactly the reason F4 describes — the catalog is a single page. The
consequences are strictly worse than F4's phantom index:

1. the live handle reports a schema version that no durable catalog knows about;
2. every subsequent `checkpoint()` fails, because it has to serialize that same oversized catalog;
3. a committed write under the undurable schema lazily upgrades its PAX leaf to the new column
   count, and on reopen recovery rejects the page with
   `corrupt page 2: WAL record does not match the leaf layout` — **the database no longer opens**.

Confirmed with an out-of-tree probe linked against the working tree (no repository file was
touched), on 8 KiB pages with a 9,000-byte column name:

```text
alter result = Err("page 1 is full")
live schema columns after failed alter = 2
live schema version = 2
checkpoint after failed alter = Err("page 1 is full")
insert under undurable schema = Ok(())
commit = Ok(())
REOPEN FAILED: corrupt page 2: WAL record does not match the leaf layout
```

**Scope decision.** The audit deliberately scoped F4 to "the newly added index API and newly added
table-with-index path, rather than relabeling the inherited table-only behavior", and `ALTER` is an
inherited path. It is fixed anyway: it is the same root cause, the same protocol already built for
F4 applies to it, and leaving a known public-API route to a permanently unopenable database would
be the wrong call. It is reported as a newly discovered defect (`N4`), not as part of F4.

**Why the fix needs a small change to the shared helper.** Validating the candidate requires a
prospective catalog in which this table's entry is *replaced*, not added. Reusing
`excluding_table: Some(table_id)` would also exclude the table's indexes, and it would filter out
the candidate handle itself (it carries the same `TableId`). It would also self-deadlock:
`catalog_page_with` calls `schema_snapshot()` on every live table, including the one whose
`schema.write()` guard the caller holds, and `std::sync::RwLock` is not reentrant. So
`catalog_page_with` was given one explicit rule — **an entry in `extra_tables` / `extra_indexes`
replaces the live entry with the same id, and extras are always included** — which skips the
live handle before its schema lock is touched. The rule is a no-op for every existing caller:
the creation paths pass ids that are not yet in the catalog, and the drop paths pass no extras.

**Deferred until the reviewers finished.** The change was held back so that the three independent
reviewers read a stable tree; it was applied, tested and re-gated after their reports.

## Entry 7 — Phase 8: independent review and what it changed

Three fresh reviewers that did not implement the fixes were given the complete diff, the audit,
the plan and the tracking documents, with bounded scopes (storage/recovery; database/concurrency;
SQL/key codec). An earlier attempt to run them failed on a session limit before any produced
findings; they were relaunched and all three completed. **They found defects in the remediation
itself, including two I had to fix in my own changes.** Their verdicts:

| Scope | Reviewer verdict |
| --- | --- |
| F2 identity/root replay | Resolved — no history found that reuses an identity or redirects a live root |
| F6 interrupted builds | **Not fully resolved** — two reachable histories still stranded pages |
| F1 vacuum race | Resolved — reproduced the defect deterministically against the unfixed code |
| F4 catalog publication | Resolved for the determinate failure, with residual gaps |
| N2 error masking | Resolved |
| F3 float contract | Resolved — verified exhaustively over all 2^32 `f32` bit patterns, 0 mismatches |
| SQL-01 | **Partially resolved** — one `USING` spelling still slipped through |

### Reviewer findings and dispositions

| ID | Severity | Status | Disposition |
| --- | --- | --- | --- |
| R1 | Medium, CONFIRMED | **FIXED** | My F6 reclamation attributed a build's root page at the `IndexBuildBegin` LSN, but the root's `PageImage` is logged at the *next* LSN, so `recover_free_list`'s `header.lsn > drop_lsn` check refused to retire it. Every build that inserted nothing into its root (an empty table, `create_table_with_indexes`) therefore stranded its root **permanently**, and my own new `pax-inspect` check then reported the correctly recovered database as corrupt. Fixed by attributing every index `PageImage` to the owner stored in the image itself, which keeps each traced page's LSN at the latest write. The reviewer's boundary (cut one frame later than my test did) is now a permanent case, `root_after_image`; with the fix removed it fails with `pax-inspect verify` reporting the stranded page. |
| R2 | Low, CONFIRMED | **FIXED** | My `dropped_tables` / `dropped_indexes` skips dropped a whole abandoned build's trace, silently losing 59 already-free pages from the rebuilt free list. A drop record only retires the pages its catalog knew about, so the skips were wrong; only the `surviving_indexes` skip is needed, and per-page `or_insert` still lets a drop record's retirement win. |
| R3 | Low, CONFIRMED | **FIXED** | My new ownership accounting reported a *healthy* database as corrupt: after a clean exit with no checkpoint, an index leaf can be on disk while the catalog page is not. Ownership is only decidable when the disk catalog is authoritative, so the check now reads the WAL first and downgrades to a `[WARN]` naming the unreplayed frame count when any frame is newer than the checkpointed meta page. The error path still fires on a checkpointed orphan, which is the F6 signature. |
| R4 | Low, CONFIRMED | **FIXED** | `docs/STORAGE_FORMAT.md` §8 claimed `pax-inspect summary` reports the format version; it did not. `summary` now prints `Format Version : 3`, making the documented migration workflow true rather than deleting the claim. |
| R5 | Low, CONFIRMED | **FIXED** | The `IndexBuildBegin` doc comment claimed the record is logged before any page is *allocated*; it is logged before the root page *image*. Comment corrected, including the consequence of an append failure. |
| Storage debt | Low | **RECORDED** | `pax-inspect verify` reads every page twice; `index_builds` is keyed by `IndexId` while root replay is keyed by `(TableId, IndexId)`; a trace is accumulated for live indexes too; `plan_parent_insert` allocates before appending (inherited). None affect correctness; recorded rather than churned. |
| Concurrency 1 | Medium, PLAUSIBLE | **FIXED (documentation)** | The F1 fix rests on an invariant nothing stated: three writers that mutate base rows of an indexed table deliberately do *not* take the exclusion. The invariant — *a mutation outside the exclusion may only remove prefixes from a RowId, never add one* — is now stated on `row_has_live_key` and cross-referenced at `add_weight`, `delete` and transaction undo, so a future change that breaks it is visible. |
| Concurrency 2 | Low, CONFIRMED | **FIXED** | The documented lock order omitted `commit_ddl_gate`, `catalog_persist_lock`, the `catalog` RwLock and `TableHandle::schema` — exactly the ones at risk, since writers take `catalog_persist_lock` *inside* the exclusion while DDL takes it outside. Both chains and the `checkpoint_gate.write()` disjointness argument that makes them acyclic are now documented. |
| Concurrency 3 | Medium, CONFIRMED | **FIXED** | My F1 exclusion covered vacuum's whole survey, so one indexed `INSERT` stalled **601 ms** on a 200k-row table — a liveness regression I introduced (vacuum previously never blocked writers). The survey now runs with no exclusion and its answers are treated as hints; each bounded batch of 256 candidates is **re-checked and pruned under one acquisition**, which is what keeps the decision and the deletion atomic. Re-measured on the same fixture: **242 ms** worst case, identical to the 242 ms measured with the exclusion removed entirely, so the residual regression is noise. Vacuum cannot be starved in return, because writers hold the lock per statement, not per transaction. |
| Concurrency 4 | Low, CONFIRMED | **FIXED** | The test hook was not `#[cfg(test)]`-gated, unlike the `WalManager` precedent it cited, so release builds carried the field and took a mutex per index per vacuum. Now gated at all four sites. |
| Concurrency 5 | Medium, CONFIRMED | **FIXED — and it is the root cause of N1** | `Database::open`'s bare `try_lock` on `fdb.lock` fails with `WouldBlock` when the host process spawns subprocesses: `fork` duplicates the lock's open file description into the child, which holds it until `exec`. My remediation *aggravated* this by adding 13 `pax-inspect` spawns to the suites that reopen databases. Reproduced out-of-tree: **351 of 400 open/drop cycles failed** against a concurrent spawner; with a bounded retry, **0 of 400**. This is exactly the N1 failure I had deferred as unreproducible after 20+ attempts — the reviewer found it in 0.1 s. `acquire_directory_lock` now retries briefly; genuine contention still fails with the same error, which `writable_database_is_exclusive_until_the_handle_closes` still asserts. |
| F4 residual | Low | 2 FIXED, 1 RECORDED | `create_table`'s catalog-full path had the same fix but no test — added. An `install_logged_catalog_image` failure after a successful append still returns `Err` while the index is published, with no `incomplete_drop`-style poison for creations; recorded as a remaining risk rather than inventing a new recovery state late in the cycle. |
| SQL 1 | Low, CONFIRMED | **FIXED** | **SQL-01 was not actually closed.** `sqlparser` stores `USING` in *two* fields depending on whether it precedes or follows the column list, and I only ever read the first, so `CREATE INDEX i ON t (a) USING HASH`, `UNIQUE (a) USING HASH` and `PRIMARY KEY (a) USING GIN` were all still silently accepted as B+ trees. My log's claim that the helpers "cover all four binding sites" was false, and my test certified a fix that was not there. Both positions are now checked at all five sites; the test covers eight rejected spellings and three accepted ones, including lowercase. |
| SQL 2 | Low, CONFIRMED | **FIXED** | `INCLUDE` was rejected for `CREATE INDEX` but silently dropped on table-level `PRIMARY KEY`/`UNIQUE`. Now rejected there too. |
| SQL 3 | Low, CONFIRMED | **FIXED** | `CREATE INDEX CONCURRENTLY` was accepted while the engine takes the table's DDL lock — the same "accepted without matching semantics" category SQL-01 is about. Now rejected. `WITH (...)`/`COMMENT` are benign and still accepted. |
| SQL 4 | Low, CONFIRMED | **FIXED** | My F3 SQL test was weaker than its own doc comment: no NaN bound, no cross-type parameter, no composite index, no UNIQUE-at-signed-zero, no DELETE count, and a comment wrongly claiming `-0.0` literals fold. All added — NaN and `-NaN` bounds, every bound supplied at both float widths, a composite index with a trailing float key, a UNIQUE index accepting both zeros while still rejecting a true duplicate, and an indexed DELETE count. The reviewer confirmed my two hard-coded numbers were correct and that the codec parity test is not tautological. |
| SQL 5 | Low, CONFIRMED | **FIXED** | `encode_scan_bounds`/`prefix_successor` had no float unit coverage — the half of F3 that produced the false negatives. Added: the two zeros bound each other, and the maximum total-order NaN's successor is exactly the `NULLS LAST` boundary rather than rolling into NULL's range. |
| SQL 6 | Low, informational | **KEPT, documented** | `DEFERRABLE INITIALLY IMMEDIATE` is rejected although its default behaviour matches the engine. Kept: the clause advertises deferability the engine cannot provide (there is no `SET CONSTRAINTS`), and fail-closed is the policy this whole remediation applies. |
| SQL 7 | Low, CONFIRMED | **FIXED** | Now that `-NaN` is a distinct value, `format_value` printed it as `NaN`, hiding the distinction in query output and `CAST(... AS VARCHAR)`. Fixed for both float widths. |

### A mistake this process caught

While isolating the vacuum latency measurement I restored `src/db.rs` with a *relative* path from
inside a probe directory, so the restore silently went to the wrong file and the vacuum exclusion
was never put back. Two measurements and one "RESTORED" message were therefore taken against code
with no exclusion at all. The deterministic F1 unit test failed on the next run and exposed it —
which is the clearest argument for that test existing. The measurement was redone with the
exclusion verifiably in place (242 ms), and the earlier "245 ms" figure is void.

### Newly observed defect N5 — hint-sweeper accounting is flaky, and the remediation perturbs it

`tests/hint_sweeper_tests.rs::background_sweeper_warms_hints_so_first_scan_hits_fast_path` fails
intermittently. Measured on this machine, 14 consecutive runs each:

| Tree | Result |
| --- | --- |
| Remediation working tree | **12 pass / 2 fail** |
| Untouched baseline (`git stash push -- src/ tests/`) | **14 pass / 0 fail** |

The failure is `slots_hinted` reading **360 where 240 is expected** — an *over*-count, not a
timing shortfall, so the background sweeper is re-stamping and re-counting slots it already
stamped. The test asserts an exact cumulative counter on a background thread after a bounded wait,
which makes it sensitive to any timing change.

**Honest disposition: not diagnosed and not fixed.** The hint sweeper is not part of the audited
commit — it was added by a later commit and the audit explicitly excluded it (`R39`, future work) —
and the correct fix would change its accounting semantics. I could not attribute the failure to a
specific change in this diff; 2/14 versus 0/14 is suggestive but not conclusive, and the plausible
mechanism is that a latent double-count race in the sweeper becomes observable under slightly
different timing. It is recorded as `N5` and it **qualifies the validation claim**: the suite is
not reliably green on this machine, and any statement that it is must carry this exception.


## Entry 8 — Resumed review and final integration (2026-12-03)

The user requested completion of the interrupted work, all found fixes, and integration into
`main`. The checkout was already on `main` with the earlier changes uncommitted. Those changes
were preserved and inspected. No additional reviewer agents were launched in this continuation.

- **N5 diagnosed and fixed.** Splits staged a leaf image under a read latch, released that latch,
  then installed it later. The background sweeper does not take the table SMO lock, so it could
  stamp the original after the snapshot; installing the split then erased the new hints. Keep
  write latches on the source leaf and any next sibling through installation. The deterministic
  regression forces the exact window: without the fix it counts 401 stamps for 201 rows; with
  the fix it counts 201 and preserves the hints through checkpoint/reopen. No metrics were weakened.
- **N6 found in the prior negative-NaN display fix.** Promoting Float32 to Float64 before display
  changes ordinary SQL text (`0.1` to `0.10000000149011612`). Use generic Display on the original
  width. The new SQL CAST regression fails with the widening restored and passes with the fix.
- **N7 found by tracing the deferred fault-injection gap.** The earlier assertion that an append
  error is determinate was false: automatic spill restores the failed batch, including the new
  catalog image, to the pending WAL buffer. Reclaiming the index after that error lets a later
  flush persist a catalog pointing to freed storage. Catalog publication now uses a buffered
  append with no I/O/error path, publishes the object, then installs/flushes. An I/O error retains
  the publication and pages as an explicit uncertain outcome. The injected-spill regression
  fails against the old protocol at `index_exists`, and the fixed write and sync cases both
  preserve indexed lookup and uniqueness after a later commit and reopen.
- **T9 fault injection closed for the named operations.** Added test-only DiskManager write/sync
  hooks and reused WalManager hooks. A failed checkpoint page write or data sync still preserves
  committed indexed rows after reopen. These hooks are compiled out of normal builds and add no
  public runtime API. Real power loss and exhaustive partial-write prefixes remain untested.
- **SQL-01 follow-up.** The parser can retain multiple trailing USING clauses. Validate all of
  them, so an initial BTREE cannot conceal a later HASH. Extended the existing rejection test.

Earlier entries describing append errors as determinate, N1/N5 as deferred, and T9 as lacking a
fault-injection seam are historical and superseded by this entry and the final remediation report.


### Final build orchestration correction

The first full release build overlapped a separate release-concurrency Cargo invocation. The
builds collided over temporary thin-LTO objects for `fdb-sql`, producing a linker missing-file
error. The concurrency run itself passed 6/6. After all compiler jobs exited, the full release
suite was restarted alone with `--jobs 2`. The first attempt's output is preserved in
`final-validation/release-first-attempt.log`; final results are reported separately. No source
change was made to address this build-artifact collision.


### Final gates and integration

The serial full release suite passed 123/123. Cargo initially replayed the earlier linker error
from `target/release/.fingerprint/fdb-8e8d4e27a1d702fe/output-bin-fdb-sql`, despite successful
artifacts and command exit 0. Only that stale generated diagnostic was removed; the final command
then completed cleanly with exit 0 and 123/123 tests. The final source tree was unchanged.

Final results: build passes; debug 123/123; release 123/123; release concurrency 6/6;
background-hint regression 50/50; clippy's 10 diagnostic categories/counts match the original audit;
formatting has exactly the baseline's 133 sections with identical per-file counts. Source/docs/test
staged whitespace checks pass. Original audit log whitespace and Markdown hard breaks are retained
verbatim. CLI indexed reads, VACUUM, CHECKPOINT, reopen, ownership verification and summary pass.

N1, N2, N4, N5, N6, N7 and every original finding are resolved; N3 remains explicitly classified
as hardening. T9's named write/sync injection gap is closed. The preserved caveats about real
power loss, exhaustive malformed files, performance and inherited table-only root allocation
are scope limits, not pending canonical findings. All changes are integrated in the local main
commit containing these reports; no remote push was requested.
