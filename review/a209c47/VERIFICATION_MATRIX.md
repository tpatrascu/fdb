# Verification matrix

`Original requirement -> audit finding -> remediation -> regression test -> verification
evidence -> final status`. Requirement IDs are the audit's own (`R01`–`R42`, defined in
[COVERAGE_MATRIX.md](COVERAGE_MATRIX.md)); plan sections are those of
[PLAN_AT_COMMIT.md](PLAN_AT_COMMIT.md). Per-finding detail is in
[REMEDIATION_PROGRESS.md](REMEDIATION_PROGRESS.md); decisions and deviations are in
[REMEDIATION_LOG.md](REMEDIATION_LOG.md).

## Findings

| Requirement | Finding | Remediation | Regression test | Verification evidence | Status |
| --- | --- | --- | --- | --- | --- |
| R02, R03, R10, R11, R19, R28, R36 — ADR-3/ADR-8 secondary completeness, concurrent UNIQUE, safe dead-entry vacuum | F1 (High) | `TableHandle::index_maintenance_lock`: shared across an indexed writer's base write + secondary maintenance, exclusive across vacuum's liveness decision + prune. Documented lock order. | `db::tests::vacuum_cannot_prune_an_index_entry_a_writer_revived` (deterministic, internal hook); `concurrent_indexed_key_updates_and_vacuum_preserve_every_candidate` (stress, unique + non-unique) | Unfixed: writer completes inside the window and `index_get` returns `[]` for a key the base row holds (`left: []`, `right: [RowId(1)]`). Fixed: writer excluded; point/index/UNIQUE agree before and after checkpoint + reopen. Stress test fails 3/3 unfixed debug runs. | **VERIFIED** |
| R04, R16, R18, R21, R22, R28, R33 — ADR-4 idempotent structural recovery, ADR-8 index lifecycle | F2 (High) | Identity reserved before any build WAL and never reused; new `WalRecord::IndexBuildBegin` makes the reservation durable; recovery raises the watermark from every index-bearing record; root replay keyed by `(TableId, IndexId)` and gated on the root page naming that index. | `failed_index_build_keeps_its_identity_and_never_redirects_a_later_index` (both retry names); `index_dropped_with_its_table_keeps_its_identity_across_reopen` | Unfixed: the audit's exact symptoms — `CorruptPage { page_id: PageId(14), reason: "unexpected page type Free in secondary index descent" }` and `PageId(7)` for the DROP TABLE history. Fixed: all lookups succeed before and after repeated reopen; `pax-inspect verify` clean. | **VERIFIED** |
| R09, R12, R25, R29 — ADR-8 order-preserving keys, cross-numeric bounds | F3 (Medium) | Signed-zero canonicalization removed from the key codec so byte order *is* `total_cmp`, the engine's single float contract; `FORMAT_VERSION` 2 -> 3 so an older float index fails closed. | `sql_float_index_bounds_agree_with_unindexed_comparisons`; `index::key::tests::byte_order_matches_the_engine_comparator_for_every_type`; extended `preserves_order_for_all_scalar_types_and_nulls_last` | Unfixed: `indexed d < 0.0 disagrees with the unindexed answer (left [0,1,2], right [0,1,2,3])` and `Float32(-0.0) vs Float32(0.0) as Equal but the engine comparator says Less`. Fixed: `f < 0.0` and `f > -0.0` return identical rows with and without an index; `REAL UNIQUE` accepts both zeros and still rejects a true duplicate. | **VERIFIED** |
| R16, R21, R23, R29 — catalog v2 persistence, atomic index/table-with-index creation | F4 (Medium) | Prospective catalog serialized and capacity-checked before anything is allocated or published, in all three creation paths; publication order validate -> log -> publish -> install, with staged-page reclamation on determinate failure. | `catalog_full_create_index_publishes_nothing_and_leaves_the_database_usable`; `catalog_full_create_table_with_indexes_publishes_nothing` | Unfixed: `assertion failed: !db.index_exists(&huge)` — a failed DDL left a phantom index enforcing uniqueness until reopen. Fixed: metadata, `all_indexes`, allocation and duplicate behaviour unchanged; `checkpoint()` succeeds; identical after reopen. | **VERIFIED** |
| R16, R18, R33 — format compatibility and deployment contract | F5 (Medium) | False "compatible with older readers" / checkpoint-as-downgrade text replaced by `docs/STORAGE_FORMAT.md` §8: exact-version equality both ways, version history, export-and-reload migration, upgrade/rollback checklist. `Error::UnsupportedFormatVersion` names both versions and the absent migration. | `a_foreign_on_disk_format_version_is_rejected_with_an_actionable_error` | Both directions rejected on a *checkpointed* database; the error text names the migration path; the rejected open leaves the file byte-identical; the untouched original still opens and reads. | **VERIFIED** |
| R04, R18, R19, R21, R22, R28, R33 — recoverable index creation, page reclamation, resource management | F6 (Medium) | Recovery attributes every index page to its build identity and retires the pages of any build with no surviving catalog entry, through the existing free-list reconstruction. `pax-inspect verify` gained index page ownership accounting and a cycle guard. | `interrupted_index_build_publishes_nothing_and_reclaims_every_page` (3 WAL boundaries); `repeated_interrupted_index_builds_do_not_strand_storage` | Unfixed: allocation grows `[62, 92, 122]` pages across three interrupted builds; the new diagnostic reports `30 index page(s) are owned by no cataloged index` on a baseline-produced fixture. Fixed: allocation flat, no index page without a catalog owner, a subsequent build needs no more storage than an uninterrupted one. | **VERIFIED** |
| R23 — SQL DDL advertised scope | SQL-01 (Low) | `check_constraint_characteristics` / `check_index_type` reject deferred and `NOT ENFORCED` characteristics and non-B+tree access methods at all four PK/UNIQUE binding sites and on `CREATE INDEX ... USING`. | `sql_rejects_deferred_constraints_and_non_btree_index_methods` | Six rejected forms error at bind time with nothing reaching the catalog; `NOT DEFERRABLE` / `INITIALLY IMMEDIATE` / `USING BTREE` still accepted; immediate enforcement unchanged. | **VERIFIED** |

## Test-coverage gaps (REPORT.md §7)

| Requirement | Gap | Remediation | Regression test | Verification evidence | Status |
| --- | --- | --- | --- | --- | --- |
| R36 | T1 — indexed concurrency test vacuumed only after writers finished | Added a stress test that vacuums *during* indexed key churn | `concurrent_indexed_key_updates_and_vacuum_preserve_every_candidate` | Passes debug + release; fails 3/3 unfixed debug runs. Honest caveat recorded: does not fail unfixed in release. | **VERIFIED** |
| R33 | T2 — no failed-backfill / DROP TABLE reuse or interrupted-build tests | Five new tests across index and recovery suites | F2 and F6 tests above | Each fail-before/pass-after where it can compile against the baseline | **VERIFIED** |
| R25 | T3 — key-order unit asserted the defective policy; thin Float32/VarChar ordering | Replaced with 405 cross-checks against `OrdValue` over all nine types, plus explicit Float32 and Float64 total-order sequences | `byte_order_matches_the_engine_comparator_for_every_type` | The codec can no longer hold an ordering policy of its own | **VERIFIED** |
| R29 | T4 — no catalog-full index publication test | Catalog-full tests for both `CREATE INDEX` and `create_table_with_indexes` | `catalog_full_*` | Writing the second test showed both table paths still *allocated* before failing; both now validate first | **VERIFIED** |
| R27 | T5 — "multi_level" test never asserted root height | Wide-key workload asserting height via `pax-inspect summary`, plus lookups, deletes, vacuum and two reopens | `deep_secondary_index_asserts_root_height_and_survives_maintenance` | Measured height **4** (3 internal levels, 35 internal nodes, 186 leaves) against a `>= 3` assertion | **VERIFIED** |
| R24, R30 | T6 — prepared invalidation tested only for `IndexScan` | Dropped-index cases for `IndexNestedLoopJoin` and targeted `ON CONFLICT`, plus the targetless contrast | `prepared_plans_are_invalidated_for_every_index_consumer` | Passes; no defect found — the stamps were already correct for every consumer | **VERIFIED** |
| R30 | T7 — upsert permutations missing | Two distinct UNIQUE constraints, nullable composite target, primary-key-moving `DO UPDATE` | `sql_upsert_multiple_constraints_nullable_composites_and_key_changes` | Passes; no defect found, including the negative case that a non-target unique collision still raises `UniqueViolation` | **VERIFIED** |
| R37 | T8 — diagnostics checked structure, not index ownership | `pax-inspect verify` accounts for every index page's owner and rejects a cyclic index tree instead of recursing | Exercised by every index and recovery test via `run_pax_inspect_verify` | Reports `30 index page(s) are owned by no cataloged index` on a baseline orphan fixture; clean on all fixed fixtures | **VERIFIED** |
| R16, R33, R36 | T9 — version fixtures, DDL crash prefixes, fault injection, sustained indexed vacuum | Added version/crash/concurrency fixtures plus test-only DiskManager write/sync hooks and WAL write/sync injection | F5, F6, T1, `failed_checkpoint_io_preserves_committed_indexed_rows_on_reopen`, `failed_catalog_wal_write_keeps_its_published_index_pages` | Injected failures preserve indexed rows and uniqueness after reopen; no public runtime API change | **VERIFIED** |

## Requirements preserved rather than changed

`R01`, `R05`–`R08`, `R13`–`R15`, `R17`, `R20`, `R26`, `R31`, `R32`, `R34`, `R35` were dispositioned
by the audit as implemented or preserved and are not re-opened here. They are covered as regression
evidence: the full suite (123 tests (see final validation below), including all PAX page, MVCC, DBSP,
vectorized-scan, SQL, hint-sweeper and group-commit suites) passes, and the one requirement whose
*evidence* was defective rather than whose behaviour was wrong — `R25`'s signed-zero unit assertion
— is addressed under T3.

`R38` (historical performance claims) remains **unverified**: no latency, throughput or CoW
clone-rate benchmark was run, exactly as at the audited commit. `R39`–`R42` were future work at the
audited commit; two of them (hint sweeper, group commit) have since been implemented in the
baseline and their suites pass, but they are outside this remediation's scope.

## Final continuation findings

| Requirement | Finding | Remediation and regression | Status |
| --- | --- | --- | --- |
| R33, R36 | N1 — fork/exec transient directory contention | Bounded directory-lock retry; `reopen_survives_concurrent_subprocess_spawning_in_the_host` and genuine competing-handle rejection | VERIFIED |
| R16, R21, R33 | N4 — catalog-full ALTER corrupts schema durability | Validate replacement catalog first; `catalog_full_alter_table_add_column_leaves_the_database_openable` | VERIFIED |
| R36, R39 integration | N5 — hint stamps overwritten by staged leaf split | Keep source/sibling latches through installation; deterministic split-window regression and 50 consecutive background-hint test runs | VERIFIED |
| R12, R29 | N6 — Float32 display widened to Float64 | Preserve original Display width; `float_text_preserves_width_and_nan_sign` | VERIFIED |
| R16, R21, R33 | N7 — failed auto-spill leaves catalog referring to reclaimed pages | Buffered catalog append, retain publication/pages on uncertain I/O; injected write and sync failure/reopen regression | VERIFIED |
| R23 | SQL-01 repeated trailing USING | Check every option; existing rejection test includes BTREE followed by HASH | VERIFIED |

Final suite counts and integration status are recorded in [REMEDIATION_REPORT.md](REMEDIATION_REPORT.md).
Historical count/deferral statements in the decision log refer to earlier intermediate trees.
