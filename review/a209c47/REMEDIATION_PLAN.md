# Remediation plan for the secondary index audit (`a209c47`)

Canonical findings are **F1–F6** in [REPORT.md](REPORT.md). Reviewer-local IDs map as
recorded in [COVERAGE_MATRIX.md](COVERAGE_MATRIX.md): `DB-01 -> F1`, `SR-1 -> F2`,
`DB-02 -> F4`, `SR-2 -> F5`, `CC-01 -> F6`; F3 was discovered by the primary reviewer.
`SQL-01` in [sql_correctness.md](sql_correctness.md) had no canonical ID and keeps its
reviewer-local ID. Test-coverage gaps enumerated in REPORT.md §7 receive stable IDs
`T1`–`T9` in that section's order. Defects discovered during remediation receive `N1`,
`N2`, ... Documents in this directory other than the four `REMEDIATION_*` /
`VERIFICATION_MATRIX` files are original audit artifacts and are not modified.

## Baseline

| Item | Value |
| --- | --- |
| Audited commit | `a209c47e445cc17341d217e07a3da15fa9447e10` |
| Remediation baseline | `6424f754db9a473d7b8cf299d9e8ba6ec0c23f77` (`group commit`), three commits after the audited tree |
| Working tree at start | clean except untracked `review/a209c47/` |
| `cargo build --locked` | passes |
| `cargo test --locked --all-targets` | **101 passed, 0 failed** (audit measured 81 at `a209c47`; the hint-sweeper and group-commit commits added 14 tests, and the remaining delta is the lib unit target growing from 11 to 17) |
| `cargo test --locked --release --test concurrency_tests` | **5 passed, 0 failed** |
| `cargo clippy --locked --all-targets` | passes with 5 lib + 2 pax-inspect + 1 pax-bench + 2 test warnings (style/`is_multiple_of`/type-complexity) |
| `cargo fmt --all -- --check` | **fails, 133 diff sections** across 21 files (audit measured 130 at the target and 106 at the parent) |

**Pre-existing failures: none.** The formatting failure and the clippy warnings are
pre-existing and inherited; they are recorded here so that any new occurrence is
attributable. Per `AGENTS.md` ("keep formatting changes scoped to your patch") the
repository-wide formatting debt is *not* reformatted; remediation code must not add new
diff sections.

## Re-verification of every original finding against the baseline

Each finding was re-checked against the current tree, not the audited commit.

| ID | Still applicable? | Evidence gathered during re-verification |
| --- | --- | --- |
| F1 | **Yes** | `Database::vacuum` (`src/db.rs:1261`) still calls `row_has_live_key` per entry (which takes and releases `table.smo_lock.read()` internally, `src/btree/mod.rs:364`), accumulates `dead_keys`, and only then calls `prune_index_entries`, which takes `index.smo_lock.write()` (`src/index/mod.rs:534`). No lock is held across the decision and the prune, and `index_insert` still returns an idempotent no-op for an already present entry (`src/index/mod.rs:155`). Indexed writers (`src/db.rs:1694`, `src/db.rs:1807`) take only `unique_lock`, and only when a unique index exists. |
| F2 | **Yes** | `create_index_with_kind` reads `cat.next_index_id` and checks `checked_add` but never stores it before the build (`src/db.rs:558-566`); the counter advances only on success (`src/db.rs:631`). Recovery collects `index_root_changes: HashMap<IndexId, (PageId, Lsn)>` keyed by bare `IndexId` and applies the last one unconditionally (`src/wal/recovery.rs:130`, `252-266`, `300-307`). The watermark comes from `meta.next_index_id`, `DropIndex` records and surviving catalog entries only (`src/wal/recovery.rs:66`, `210`, `309-311`) — not from indexes removed by `DropTable` nor from abandoned builds. |
| F3 | **Yes, reproduced** | `encode_value` canonicalizes `-0.0 -> +0.0` for `Float32`/`Float64` (`src/index/key.rs:55-75`), while `sql_compare` (`src/sql/expr.rs:660`), `OrdValue` (`src/types.rs:584`) and the Arrow `cmp` kernels used by pushdown all order floats by IEEE-754 `total_cmp`. Observed on the baseline with `fdb-sql`: rows `-0.0, 0.0, 1.0, -1.0`; `WHERE f < 0.0` returns `{-0.0, -1.0}` with a `PaxScan` and `{-1.0}` with an `IndexScan`; `WHERE f > -0.0` returns `{0.0, 1.0}` then `{1.0}`. `CREATE TABLE u(f REAL UNIQUE)` rejects `-0.0` after `0.0` even though scalar `-0.0 = 0.0` is false. |
| F4 | **Yes** | `create_index_with_kind` inserts into `index_ids_by_name` / `indexes_by_id` / `table_indexes` and only afterwards calls `persist_catalog_locked` (`src/db.rs:629-638`); `CatalogData::write_to` returns `PageFull` for an oversized payload (`src/page/meta.rs:144`). `create_table_with_indexes` has the same ordering (`src/db.rs:480-501`), as does `create_table` (`src/db.rs:380-386`). The backfill cleanup at `src/db.rs:623-628` does not cover the publication stage. |
| F5 | **Yes** | `FORMAT_VERSION = 2` with exact-equality rejection (`src/page/meta.rs:10`, `82-87`), while `docs/STORAGE_FORMAT.md:216` still states "The disk page format is compatible with older readers" and "Run a checkpoint with the current binary while idle before opening an updated database with an older binary." |
| F6 | **Yes** | `create_index_with_kind` emits `PageImage` for the root (`src/index/mod.rs:87`) and `IndexInsert`/`IndexTreeSplit` for the whole backfilled tree before the catalog image at `src/db.rs:638`; cleanup is process-local (`src/db.rs:623`). Recovery installs those pages, raises `max_page_id_seen`, silently drops unmatched `index_root_changes`, and never reclaims pages with no catalog owner (`src/wal/recovery.rs:252-307`). `Database::vacuum` and `drop_table` enumerate cataloged indexes only (`src/db.rs:1266`, `table_index_handles` at `src/db.rs:900`). |
| SQL-01 | **Yes** | Observed on the baseline: `CREATE TABLE t(id INT UNIQUE DEFERRABLE INITIALLY DEFERRED)`, a table-level `PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED`, and `CREATE INDEX ix ON t2 USING HASH (b)` all succeed and produce ordinary immediate B+ tree indexes in `SHOW INDEXES`. |
| T1–T9 | **Yes** | The named tests exist unchanged in the baseline tree; no new coverage for the reproduced histories was added by the three later commits. |

No finding was invalid, outdated or already resolved. The three commits added after the
audited tree (`add secondary indexes` -> `fix diagram` -> `hint sweeper` -> `group commit`)
touch `src/db.rs`, `src/btree/mod.rs`, `src/mvcc/txn.rs` and `src/wal/manager.rs` but change
none of the index lifecycle, key codec or vacuum-prune paths the findings depend on.

## Deviations from the reviewer's suggested fixes

The audit's recommendations are directional; the following choices were made from the code.

1. **F1 — a per-table index maintenance `RwLock`, not the `unique_lock`.** The audit
   explicitly rules out reusing `unique_lock` (non-unique writers never take it). A new
   `TableHandle::index_maintenance_lock` taken *shared* by every indexed base mutation and
   *exclusively* by vacuum's index phase excludes revival across the decision/prune window
   while still allowing writers to run concurrently with each other.
2. **F2 — durable identity by WAL evidence, not by eagerly checkpointing the meta page.**
   `next_index_id` lives only in the `MetaPage`, which is written at checkpoint; the catalog
   page does not carry it. A new `IndexBuildBegin` WAL record makes the reservation durable
   at build time, and recovery raises the watermark from *every* index record it sees. Root
   replay additionally becomes ownership-aware (`(TableId, IndexId)` plus a check that the
   replayed root image really belongs to that index) as defence in depth.
3. **F3 — fix the codec, not the comparator.** `total_cmp` is the engine-wide contract
   (`sql_compare`, `OrdValue` for DBSP keys, sort ordering, and arrow-rs comparison kernels
   which are themselves specified on IEEE-754 `totalOrder`). The key codec's
   `-0.0 -> +0.0` canonicalization is the single outlier, and its bit transform is already
   exactly the `total_cmp` transform once the canonicalization is removed. Changing
   `sql_compare` instead would alter documented, tested behaviour across DBSP, sorting and
   pushdown — far beyond the finding.
4. **F3 — version strategy by format bump.** The engine has no per-index format field and no
   migration facility, and the audit requires a "rebuild/version strategy for already
   persisted floating indexes". A `FORMAT_VERSION` bump makes an affected database fail
   closed with the engine's existing actionable error instead of silently returning wrong
   rows; the boundary is documented together with F5.
5. **F4 — capacity-validate, buffer the catalog image, publish, then install and flush.** The audit
   asks to "distinguish uncertain I/O outcomes from pre-publication capacity failure". The
   final protocol treats serialization/capacity failure as determinate (nothing published,
   build pages reclaimed). Catalog append is buffered without I/O; after queuing, failures
   are uncertain (publication and pages retained, error returned, recovery resolves it).
   Ordinary append can fail after queuing a record; see the N7 correction in the log.
6. **Scope.** `create_table`'s inherited publication ordering is fixed by the same shared
   helper rather than left alone: it is the same root cause and leaving it would reintroduce
   the defect through `create_table_with_indexes`'s neighbour path. The orphaned *table* root
   page of an interrupted `CREATE TABLE` is explicitly inherited behaviour (REPORT.md §F6) and
   stays out of scope; it is recorded as a limitation.

## Canonical remediation backlog

### F1 — Concurrent vacuum deletes a live key and enables UNIQUE duplicates

- **Severity:** High. **Batch:** B. **Depends on:** none (independent of A; both edit `src/db.rs`, so they run sequentially).
- **Affected requirements:** R02, R03, R10, R11, R19, R28, R36; ADR-3, ADR-8.
- **Root cause:** base-row mutation, secondary insertion and secondary pruning are three
  operations under three different locks, and no lock spans vacuum's liveness decision and its
  deletion. A writer can revive `(key, RowId)` in that window; `index_insert` reports an
  idempotent no-op because the stale entry is still physically present, and vacuum then deletes
  a now-live entry. MVCC recheck can discard an extra candidate but cannot invent a missing one.
- **Affected components:** `btree::TableHandle`, `Database::vacuum`, `TxnState::insert_weighted`,
  `TxnState::update`, index prune.
- **Solution:** add `TableHandle::index_maintenance_lock: RwLock<()>`. Indexed writers acquire
  it shared before any base or index latch and hold it across base mutation plus index
  insertion; `Database::vacuum` acquires it exclusively around the whole index phase
  (liveness checks and prune for all of the table's indexes). Document the lock order
  `checkpoint_gate -> index_maintenance_lock -> unique_lock -> table smo -> index smo`.
- **Files:** `src/btree/mod.rs`, `src/db.rs`, `tests/concurrency_tests.rs`.
- **Acceptance criteria:** with a deterministic pause inside vacuum's exclusion window, a
  concurrent indexed `A -> B -> A` update cannot complete; after it does complete, point lookup
  and index lookup agree, the agreement survives commit + checkpoint + reopen, and a duplicate
  insert into a UNIQUE index is rejected. A sustained concurrent indexed-update + vacuum
  workload leaves index and base in agreement.
- **Regression tests:** deterministic test using a private `test_vacuum_prune_hook` (same
  pattern as `WalManager::test_write_hook`) asserting the writer is excluded and the final state
  is consistent; `tests/concurrency_tests.rs` stress test with concurrent indexed key updates,
  non-unique and unique indexes, and concurrent `VACUUM`.
- **Risks:** lock-order inversion or deadlock if the new lock is taken after an SMO lock, or if
  vacuum's base phase is accidentally included; long writer transactions could delay vacuum.
  Mitigated by acquiring the lock before any latch and scoping it to the index phase.

### F2 — Reused index IDs let stale split WAL replace a later index root

- **Severity:** High. **Batch:** A. **Depends on:** none. **Shares root cause with:** F4, F6.
- **Affected requirements:** R04, R16, R18, R21, R22, R28, R33; ADR-4, ADR-8.
- **Root cause:** index identity has no durable reservation (the counter advances only after a
  successful publication, and lives in the checkpoint-only `MetaPage`), and root replay is
  keyed by a bare `IndexId` with no owner or generation, so an older incarnation's split record
  can overwrite a newer catalog object's root.
- **Affected components:** `Database::create_index_with_kind`, `Database::create_table_with_indexes`,
  WAL record set, recovery analysis.
- **Solution:** (a) advance the in-memory `next_index_id` at reservation time, before any build
  WAL; (b) add `WalRecord::IndexBuildBegin { table_id, index_id, root_page_id }` (type 18)
  emitted before the root page is created, so the reservation is durable; (c) raise the recovery
  watermark from every index-bearing record (`IndexBuildBegin`, `IndexTreeSplit`, `IndexInsert`,
  `IndexDelete`, `DropIndex`) as well as surviving catalog entries; (d) key `index_root_changes`
  by `(TableId, IndexId)` and only install a root whose page image actually identifies that
  table and index.
- **Files:** `src/db.rs`, `src/wal/record.rs`, `src/wal/recovery.rs`, `docs/STORAGE_FORMAT.md`,
  `tests/index_tests.rs`, `tests/recovery_tests.rs`.
- **Acceptance criteria:** all three audit histories (failed duplicate backfill then retry,
  same-name retry, `DROP TABLE` + reopen + recreate + reopen) give the replacement index a
  distinct `IndexId`, and every lookup succeeds before and after repeated reopen.
- **Regression tests:** failed-backfill ID-reuse test, same-name retry, `DROP TABLE`/reopen/
  recreate/reopen, plus an oversized-key backfill failure and a replacement index on a
  different table.
- **Risks:** new WAL record type must round-trip and be rejected cleanly by older readers
  (already documented); an over-eager watermark could exhaust `u32` IDs under repeated failures
  (acceptable: `u32` with a checked add and an explicit error).

### F4 — Failed catalog-full CREATE INDEX publishes a non-durable index

- **Severity:** Medium. **Batch:** A. **Depends on:** F2 (shares the ID/cleanup protocol).
- **Affected requirements:** R16, R21, R23, R29.
- **Root cause:** live catalog publication precedes catalog serialization, so a deterministic
  capacity failure leaves a phantom index that changes planning and constraint enforcement,
  blocks checkpoint, and vanishes on reopen.
- **Affected components:** `Database::{create_table, create_table_with_indexes, create_index_with_kind}`,
  `Database::catalog_page`.
- **Solution:** build the prospective serialized catalog image from the live catalog *plus* the
  pending additions and validate its capacity before touching any live map; then publish; then
  WAL-append and install that exact image. On serialization or append failure, publish nothing,
  reclaim staged pages and return the error. After a successful append, keep the publication and
  surface any later I/O error as an uncertain outcome.
- **Files:** `src/db.rs`, `tests/sql_index_tests.rs`, `tests/index_tests.rs`.
- **Acceptance criteria:** a catalog-full `CREATE INDEX` leaves `index_exists` false, planning
  and constraint behaviour unchanged, allows a subsequent `checkpoint()`, reclaims the staged
  index pages, and behaves identically after reopen. Same for `create_table_with_indexes`.
- **Regression tests:** catalog-full `CREATE INDEX` and catalog-full `create_table_with_indexes`
  with before/after metadata, duplicate-acceptance, checkpoint and page-count assertions.
- **Risks:** double serialization cost on every DDL (bounded, one page); must not change the
  success-path LSN/install ordering.

### F6 — Interrupted index builds permanently strand their pages

- **Severity:** Medium. **Batch:** A. **Depends on:** F2 (uses the same durable build identity).
- **Affected requirements:** R04, R18, R19, R21, R22, R28, R33.
- **Root cause:** a build has no durable ownership or publication state, so after a crash before
  the catalog image, recovery installs an entire tree that no catalog object can own, and every
  reclamation path enumerates cataloged indexes only.
- **Affected components:** recovery analysis and free-list reconstruction, index build path.
- **Solution:** with `IndexBuildBegin` giving each build a durable identity, recovery collects
  every page attributed to each build (`IndexBuildBegin.root_page_id`, `IndexTreeSplit.pages`,
  `IndexInsert`/`IndexDelete.page_id`) and, for any build with no surviving catalog entry and no
  drop record, retires those pages through the existing `retired_pages` free-list machinery,
  which already skips pages a later owner rewrote.
- **Files:** `src/wal/recovery.rs`, `tests/recovery_tests.rs`, `src/bin/pax-inspect.rs`.
- **Acceptance criteria:** reopening from a build-truncated WAL prefix publishes no index and
  reclaims every unpublished page; repeated interruptions do not grow allocation without bound;
  a subsequent successful build and its queries work; `pax-inspect verify` reports no index page
  without a catalog owner.
- **Regression tests:** WAL prefixes cut at root initialization, after a leaf split and after a
  root split; repeat-interrupt + checkpoint + reopen + successful build; ownership accounting in
  `pax-inspect verify`.
- **Risks:** wrongly freeing a page that a later object owns (mitigated by per-page max-LSN
  attribution plus the existing header checks) or double-freeing a page a drop record already
  retired (mitigated by `entry().or_insert()` so drop retirements win).

### F3 — Signed-zero encoding causes indexed range false negatives

- **Severity:** Medium. **Batch:** C. **Depends on:** none (independent files).
- **Affected requirements:** R09, R12, R25, R29.
- **Root cause:** two float contracts. The key codec canonicalizes `-0.0` to `+0.0`; every other
  comparison in the engine uses `total_cmp`. An exclusive bound then excludes both
  representations, and UNIQUE treats values the scalar comparator says are distinct as duplicates.
- **Affected components:** `index::key::encode_value`, every index scan bound, UNIQUE validation,
  `MetaPage` format version, storage docs.
- **Solution:** drop the canonicalization so the codec's total-order bit transform is exactly
  `total_cmp`; bump `FORMAT_VERSION` so databases holding a float index built by the old codec
  fail closed; document the one contract in the codec's module docs and in `docs/`.
- **Files:** `src/index/key.rs`, `src/page/meta.rs`, `docs/STORAGE_FORMAT.md`, `docs/SQL.md`,
  `tests/sql_index_tests.rs`, `src/index/key.rs` unit tests.
- **Acceptance criteria:** for `REAL` and `DOUBLE`, scalar, full-scan and indexed results agree
  for `=`, `<>`, `<`, `<=`, `>`, `>=` over `-0.0`/`+0.0`/NaN/infinity bounds supplied as each
  numeric type; `UPDATE`/`DELETE` row counts agree; composite indexes agree; UNIQUE accepts
  `-0.0` and `+0.0` as distinct; results survive reopen.
- **Regression tests:** a property-style unit test asserting `encode_key_prefix` byte order
  equals `OrdValue`/`sql_compare` order over a float corpus (both widths) and over all nine
  types; an end-to-end differential test comparing indexed and unindexed results.
- **Risks:** the format bump makes existing v2 databases unopenable (intended, documented);
  key bytes for `-0.0` change, so any persisted float index must be rebuilt — which the bump
  enforces.

### F5 — Checkpoint downgrade guidance contradicts the incompatible format

- **Severity:** Medium. **Batch:** E. **Depends on:** F3 (which sets the final version number).
- **Affected requirements:** R16, R18, R33.
- **Root cause:** operational guidance predating the format break was retained verbatim.
- **Affected components:** `docs/STORAGE_FORMAT.md` (and any neighbouring compatibility claim).
- **Solution:** replace the false compatibility/downgrade text with the actual boundary: exact
  version equality in both directions, no in-place downgrade, checkpoint does not help, and the
  supported migration is export/reload. Document the format history.
- **Files:** `docs/STORAGE_FORMAT.md`, `docs/ARCHITECTURE.md`, `README.md` if it repeats the claim.
- **Acceptance criteria:** no document instructs a checkpoint-based downgrade; the version
  boundary and the supported migration are stated; a test asserts a foreign-version database is
  rejected with an actionable error naming the version.
- **Regression tests:** a fixture test that rewrites the meta page's `format_version` and
  asserts the actionable rejection, in both directions (older and newer than current).
- **Risks:** none beyond documentation accuracy.

### SQL-01 — Unsupported constraint/index options silently accepted

- **Severity:** Low. **Batch:** D. **Depends on:** none.
- **Affected requirements:** R23.
- **Root cause:** the new binder paths drop `ConstraintCharacteristics` and the index method
  from the AST instead of rejecting what the engine does not implement.
- **Affected components:** `sql::binder` inline and table-level PK/UNIQUE binding, `CREATE INDEX`.
- **Solution:** reject `DEFERRABLE` / `NOT DEFERRABLE` / `INITIALLY DEFERRED` / `INITIALLY
  IMMEDIATE` characteristics and any `USING <method>` other than the B+ tree with the same
  explicit "unsupported" error the new code already uses for `NULLS NOT DISTINCT` and partial
  indexes.
- **Files:** `src/sql/binder.rs`, `tests/sql_index_tests.rs`, `docs/SQL.md`.
- **Acceptance criteria:** inline and table-level `UNIQUE`/`PRIMARY KEY` with deferred
  characteristics and `CREATE INDEX ... USING HASH` fail at bind time with an explicit
  unsupported-feature error; `USING BTREE` keeps working; immediate enforcement is unchanged.
- **Regression tests:** one test covering inline, table-level and `ALTER`-equivalent forms plus
  the accepted `USING BTREE` spelling.
- **Risks:** rejecting SQL that previously "worked" — intended, and the audit records the
  prior acceptance as a limitation rather than a supported feature.

### T1–T9 — Test coverage gaps (Batch F)

| ID | Gap (REPORT.md §7) | Planned coverage |
| --- | --- | --- |
| T1 | Indexed concurrency test vacuums only after writers finish | Covered by F1's stress test (concurrent indexed updates + `VACUUM`/`CHECKPOINT`) |
| T2 | No failed-backfill/`DROP TABLE` ID reuse or interrupted pre-publication build tests | Covered by F2 and F6 regression tests |
| T3 | Key-order units assert canonicalization instead of comparing to the SQL comparator; thin `Float32`/`VarChar` ordering | Covered by F3's codec-vs-comparator property test over all nine types |
| T4 | No catalog-full index publication test | Covered by F4 regression tests |
| T5 | "Multi-level" test does not assert root height | Add a wide-key workload asserting root level >= 2 and verifying all keys after reopen |
| T6 | Prepared index invalidation tested only for `IndexScan` | Add dropped-index cases for `IndexNestedLoopJoin` and targeted `ON CONFLICT`, plus the documented targetless-upsert behaviour |
| T7 | Upsert coverage missing multi-constraint, nullable composite, PK-changing cases | Add those permutations |
| T8 | Diagnostics check structure, not index ownership | Add index page ownership accounting to `pax-inspect verify` |
| T9 | No version fixtures, DDL crash prefixes, fault injection, sustained indexed vacuum | Version fixture (F5) and DDL crash prefixes (F6) added; sustained indexed vacuum added; disk-full/fsync injection deferred with a recorded reason |

## Dependency-aware execution plan

```
Batch A  F2 -> F4 -> F6      recoverable index DDL lifecycle   (src/db.rs, wal/*)
   |
Batch B  F1                  maintenance synchronization       (btree, src/db.rs)
   |
Batch C  F3                  one float order/equality contract (index/key.rs, meta.rs)
   |
Batch D  SQL-01              reject unsupported DDL options    (sql/binder.rs)
   |
Batch E  F5                  deployment contract + docs        (docs/)
   |
Batch F  T5-T9               remaining coverage + diagnostics  (tests/, pax-inspect)
   |
Phase 7  system-wide integration pass
Phase 8  independent review by fresh reviewers
Phase 9  final report
```

Batches are ordered to put foundational contracts first (A establishes index identity and
publication, which F4/F6 both need), then the data-integrity concurrency protocol (B), then the
cross-module correctness contract (C), then input validation (D), then the deployment contract
(E, which must state C's final version number), then coverage (F). A, B and C each touch
`src/db.rs` or files that A touches, so they execute sequentially in one working tree rather
than in parallel worktrees; F2/F4/F6 are deliberately one coherent change rather than three
patches. F1's symptom (missing index entries) is not patched inside the scan or recheck paths,
because the defect is the missing exclusion, not the recheck.

## Verification gates per batch

Every batch runs, at minimum:

1. the targeted suite(s) for the changed area (`--test index_tests`, `recovery_tests`,
   `sql_index_tests`, `concurrency_tests`, lib units);
2. `cargo test --locked --all-targets`;
3. `cargo clippy --locked --all-targets` compared against the baseline warning set;
4. `cargo fmt --all -- --check` compared against the baseline's 133 diff sections (must not grow);
5. `git diff` inspection for unintended changes.

Milestones additionally run `cargo test --locked --release --test concurrency_tests` and
`pax-inspect verify` against a database built by the tests.
