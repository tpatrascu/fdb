# Remediation Report — audit `review/e82b170`

**Audited revision:** `e82b170` ("fix architecture implementation")
**Remediation baseline:** `ca96a4f` → `38bad2e` (B1–B11 committed) → working tree (B12–B17)
**Plan:** `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md`
**Companion documents:** `AUDIT_REPORT.md` (unmodified), `REMEDIATION_STATE.md` (per-batch log,
per-finding status, every gate's evidence)

---

## 1. Executive summary & production-readiness verdict

All **42** canonical audit findings are dispositioned **VERIFIED** with executed evidence on the
integrated tree. One *sub-issue* — F-023(a) — was independently judged **partially invalid** and
deliberately not acted on (it graded the crash matrix against a stricter requirement than the plan
itself states); F-023's other three sub-issues were fixed, which is why the finding as a whole is
verified. **Nothing is blocked.** Two defects discovered *during* remediation are recorded as
deferred with reasons (§6).

The audit's dominant systemic weakness was that **the CDC subsystem had no failure semantics**: an
I/O error, a panic, a torn file or an over-sized transaction could leave the logical Z-set stream
with a silent, permanent hole while the database reported success. That class is now closed by
construction rather than case by case:

- A CDC append failure **poisons** the log (`CdcDegradation` with a retryability class), refuses
  later appends while the lost frames are still re-projectable from `wal.log`, and reports
  `Error::CommittedWithDegradedCdc` — which states plainly that the transaction *is* committed and
  must not be retried (F-002, F-005, F-013, F-016).
- `checkpoint()` will not truncate `wal.log` while the degradation is retryable, so a transient
  fault can no longer be promoted into a permanent gap (F-001).
- A panic under the CDC mutex no longer aborts the process from `Database::drop`; it recovers the
  poison and **fails closed** (F-021, F-036).
- `Database::open` is now a repair path rather than a tombstone: a missing, zero-length or corrupt
  manifest or segment reconciles to a contiguous prefix and refills from the WAL tail instead of
  failing permanently or silently deleting history (F-006, F-026).
- An over-sized transaction fails **pre-commit**, with nothing in `wal.log` and nothing published
  (F-001 — the single Critical finding).
- Slot creation drains in-flight commits, so a consumer's `snapshot + tail` is gap-free by
  construction (F-004), and a consumer appearing mid-transaction fails that transaction closed
  rather than losing its deltas (F-015).

**Verdict: the Phase 4A CDC/WAL/recovery surface is ready for pre-release use**, with three
qualifications that are *deliberate* and documented, not oversights:

1. **This change set invalidates every existing database directory.** B1 bumped `FILE_MAGIC` to
   `PAXDB002` and `WAL_MAGIC` to `WAL2`, and B11 changed the `ColumnarBlock` wire format. There is
   no migration; see §5.
2. **One transaction's consolidated CDC frame cannot exceed 256 MiB** (`MAX_FRAME_PAYLOAD_LEN`).
   Breaching it is a clean pre-commit failure, never a corrupt log (§4.2).
3. **Two performance findings (F-017, F-018) were argued structurally, not measured** (§6.3).

Three code-health facts about the final tree worth stating plainly: `cargo build
--locked --all-targets` emits **zero warnings**; `cargo fmt --all -- --check` reports **fewer**
pre-existing diff locations than the baseline (115 vs 119) with **no new location in any file**;
and the remediation introduced **no** `TODO`/`FIXME`/`todo!()`/`unimplemented!()`, **no**
`#[ignore]`, and **no** new `#[allow(...)]` suppression anywhere.

---

## 2. Disposition counts

| Disposition | Count | Findings |
| :-- | --: | :-- |
| Original findings in the audit | 42 | F-001 … F-042 |
| **Fixed and VERIFIED** | **42** | F-001 … F-042 |
| — of which one *sub-issue* was judged partially INVALID and not acted on | 1 | F-023(a); F-023(b)(c)(d) fixed and verified |
| ALREADY_RESOLVED | 0 | — |
| BLOCKED | 0 | — |
| Newly discovered, DEFERRED | 2 | F-043, F-044 |

By severity, all were closed: **1 Critical** (F-001), **8 High** (F-002 … F-009), **20 Medium**,
**13 Low**.

Two corrections to the audit itself, both evidenced in `REMEDIATION_STATE.md`:

- **F-023(a)** — the audit claimed crash-matrix case C4 is "never simulated". The plan's own C4
  (`phase4a_plan.md:356`) is *post-checkpoint stream continuity across WAL truncation*, which the
  existing test already performed. The audit graded against a stricter C4 of its own invention.
  That coverage is preserved verbatim; no `checkpoint()`-abort hook was invented, because doing so
  would have silently changed the requirement.
- **F-010** — the audit's premise about the `ColumnarBlock` header was corrected during B11 (see
  `REMEDIATION_STATE.md` §6/B11); the 24-byte header with `payload_len` was **kept** because the
  decoder is a cursor over a multi-entry buffer and genuinely needs it. What was wrong was the CRC
  coverage, which is now widened to `header[4..] || payload`.
- **F-037(5)** and **F-025 (`DBSP_ZSETS.md`)** — the audit's *prescribed remedies* were
  unimplementable or unnecessary as written; see §4.3 and §6.2.

---

## 3. Requirement compliance matrix

`Req → Finding → Fix → Regression test → Evidence → Status`. Evidence column names the batch whose
gate recorded executed results; full command output per batch is in `REMEDIATION_STATE.md` §6.
Every row's final status is **Met** — the 21 requirements the audit graded *Partial* and the 4 it
graded *Met with findings* are all closed.

| Req | Finding(s) | Fix | Regression test | Evidence | Status |
| :-- | :-- | :-- | :-- | :-- | :-- |
| R1 | F-035, F-042 | `row_has_live_key`'s proof restored; PAX column extents validated against the schema, `try_*` accessors | `undersized_column_extents_report_corrupt_page_instead_of_panicking`, `overlapping_column_arrays_are_rejected_without_a_schema` | B15 gate | **Met** |
| R2 | F-003, F-019, F-011 | `PAXDB002`/`WAL2` identity checked **before** WAL truncation; catalog `schema_version` gated; untrusted counts bounded | `a_legacy_file_magic_fails_closed_and_leaves_the_wal_byte_identical`, `a_foreign_format_version_is_rejected_before_the_wal_is_touched`, `a_catalog_page_with_a_foreign_schema_version_is_rejected` | B1, B9 gates | **Met** |
| R3 | F-003, F-020 | `encode_wal_frame → Result`; all-or-nothing batch rollback of `next_lsn`/`pending`/`pending_commits` | `buffer_records_rolls_back_lsn_pending_and_commits_on_an_encode_failure`, `encode_wal_frame_rejects_oversized_payload_and_leaves_the_buffer_untouched` | B1, B2 gates | **Met** |
| R4 | F-010, F-011, F-039 | `ColumnarBlock` CRC widened over `header[4..] \|\| payload`; counts bounded before reserving; reserved `FLAG_HAS_KEYS` refused | codec unit tests (CRC coverage, 4 bounded-count paths, flag rejection) | B9, B11 gates | **Met** |
| R5 | F-028 | Zero-weight rejection mirrored into `encode_cdc_entry` | encode-side + decode-side paired test | B11 gate | **Met** |
| R7 | F-027 | `normalize_delta_to_schema(delta, recorded_schema, target_schema)`; name-and-type equality on the shared prefix | 4-case test (renamed prefix, narrower target, prefix type mismatch, non-nullable addition) | B11 gate | **Met** |
| R9 | F-034 | 16 ASCII digits enforced in `parse_segment_filename`; the three cosmetic plan deviations documented in code | `parse_segment_filename_accepts_only_sixteen_ascii_digits` (17 rejection cases) | B15 gate | **Met** |
| R11 | F-001, F-018, F-020 | Row **and byte** bounded delta chunking; per-txn frame ceiling enforced pre-commit; Stage 1 encodes **by reference** and spills outside the assign lock | `wal_chunk_byte_budget_bounds_every_logical_delta_chunk`, `oversized_transaction_fails_cleanly_pre_commit_and_the_database_reopens`, `multi_chunk_commit_buffers_by_reference_and_replays_identically` | B2, B13 gates | **Met** |
| R13 | F-002 | Degraded-log contract: refuse-when-degraded + degrade-on-any-failure | `stage3_cdc_append_failure_leaves_no_silent_mid_stream_gap` | B3 gate / M1 | **Met** |
| R14 | F-016 | A failed catalog install degrades CDC instead of dropping the event | `failed_ddl_catalog_install_degrades_cdc_instead_of_dropping_the_event` | B3 gate | **Met** |
| R16 | F-001, F-009 | `open()`'s projection is non-fatal and classified retryable/permanent; recovery buffers only the unprojected tail | `durably_committed_oversized_frame_no_longer_wedges_open`, `recovery_does_not_materialise_cdc_chunks_already_in_the_cdc_log` | B2, B6 gates | **Met** |
| R18 | F-017, F-018 | Sequencer scoped to `{arm; begin()}`; `prepare_append` pre-rotates off the sequencer; auto-spill moved after the assign guard | equivalence + rollback tests (no latency assertion — §6.3) | B13 gate | **Met** |
| R19 | F-005, F-023, F-026 | Writer poisoning with `set_len` rollback; crash matrix split into 5 per-case tests with a real aborted-txn case and a pinned tear point; missing/zero-length segment reconciles as a truncated tail | `a_failed_write_poisons_the_segment_writer_and_keeps_the_file_at_write_offset`, `cdc_crash_c1_*` ×2, `cdc_crash_c2_c3_c5_*`, `cdc_crash_c4_*`, `cdc_crash_c6_*`, `zero_length_active_segment_opens_as_a_truncated_tail`, `missing_active_segment_opens_as_a_truncated_tail` | B3, B4, B16 gates | **Met** |
| R22 | F-021 | `reserve_and_publish_system_commit_ts → Result` (checked, not `debug_assert`); `catch_unwind` over publish + CDC append; lock-order inversion fixed | `system_commit_ts_is_refused_while_a_user_commit_slot_is_in_flight`, `stage3_cdc_append_panic_resolves_the_slot_without_poisoning_the_sequencer` | B14 gate (debug **and** release) | **Met** |
| R24 | F-030, F-040 | `BatchOnly` no longer over-triggers (`_row_id` must be *consumed*) and is documented as advisory; `_weight` reserved again at every name-introduction site | `only_a_genuinely_consumed_row_id_marks_a_scan_batch_only`, `weight_is_a_reserved_column_name_but_not_a_virtual_column` | B15 gate | **Met** |
| R25 | F-031 | `pax-inspect summary` prints `next_view_id` and `cdc_flushed_commit_ts` | covered by the CLI verification test below | B17 gate | **Met** |
| R27 | F-029 | Direct ±1 weight assertions; `total_cmp` ±0.0 key distinctness; same-txn NaN folding to +2 | `same_transaction_nan_rows_fold_to_one_key_at_weight_two` + strengthened `pure_zset_semantics_*` | B16 gate | **Met** |
| R28 | F-005, F-032, F-034 | Writer poisoning; all three sealed-footer bounds `checked_*`; footer/filename deviations documented | footer-overflow tests (pre-fix: `attempt to add with overflow`) | B3, B9, B15 gates | **Met** |
| R29 | F-011, F-033 | Counts bounded; `CdcCorrupt` reports the **real** byte offset | `decode_reports_the_real_byte_offset_of_the_corruption` (6 crafted corruptions) | B9, B15 gates | **Met** |
| R30 | F-006, F-026 | Validate-before-sweep, `.tmp` adoption, segment-scan rebuild, restricted orphan sweep, truncated-tail rule | 9 tests incl. `missing_manifest_current_rebuilds_from_the_segments_instead_of_deleting_the_history`, `open_sweeps_dead_orphan_segments_but_never_one_holding_valid_frames` | B4 gate | **Met** |
| R31 | F-005, F-013 | `seal_and_sync(&mut self)`; every unsealed segment sanitized at open | `open_seals_every_unsealed_segment_but_the_last_and_unblocks_retention_gc` | B3 gate | **Met** |
| R34 | F-008, F-014, F-022, F-034 | GC is persist-then-commit via `GcPlan`; unpinned ⇒ eligible; GC counts only real unlinks; `min_available` floor documented | GC tests asserting the **filesystem**, not the counter | B8, B10 gates | **Met** |
| R35 | F-036 | `lock_inner()` recovers poison then fails closed, across 29 sites | `a_panic_poisoning_the_cdc_log_degrades_it_instead_of_wedging_the_database` | B14 gate | **Met** |
| R36 | F-012 | Both reader progress guards fail loud (`CdcCorrupt`) instead of `Ok(None)` | reader progress-guard tests | B7 gate | **Met** |
| R38 | F-022, F-038 | `min_pinned_commit_ts: Option<u64>` (honest reporting); `min_available_commit_ts` seeded from the first frame ever recorded | retention/expiry tests | B10 gate | **Met** |
| R39 | F-035 | All three stale doc references to deleted APIs removed | enforced by `tests/docs_tests.rs` for `docs/`; `src/` verified by grep | B15, B17 gates | **Met** |
| R40 | F-015 | Monotonic arming latch + fail-closed race reconciliation; `max_txn_delta_{rows,bytes}` caps | `a_durable_slot_arms_delta_recording_for_later_transactions`, `registering_a_view_arms_delta_recording_for_later_transactions`, `a_consumer_registered_mid_transaction_fails_the_commit_closed`, `per_transaction_delta_caps_fail_cleanly_pre_commit` | B12 gate | **Met** |
| R41 | F-004, F-038 | Slot creation takes `commit_ddl_gate.write()` so in-flight commits drain; `min_available` seeded | `slot_creation_drains_commits_that_already_decided_not_to_record_cdc`, `a_slot_below_the_first_recorded_commit_is_refused_not_silently_started_late` | B5, B10 gates | **Met** |
| R43 | F-020, F-041 | Atomic batch append; an **empty** batch is an error, not `Ok(Lsn::ZERO)` | `empty_batch_append_is_rejected_and_consumes_no_lsn` | B2, B15 gates | **Met** |
| R44 | F-009, F-033 | Recovery materialises only `commit_ts > cdc_projected_through`, with zero payload clones; real `CorruptWal` offsets | `recovery_does_not_materialise_cdc_chunks_already_in_the_cdc_log`, `recovery_still_materialises_the_cdc_frames_the_log_is_missing` | B6, B15 gates | **Met** |
| R45 | F-025 | 4 layout/field mismatches fixed; §8.2 manifest layout written in full; `ARCHITECTURE.md` corrected; `IMPLEMENTATION_PLAN.md` bannered historical | `tests/docs_tests.rs::docs_do_not_mention_identifiers_removed_from_src` | Final gate | **Met** |
| R46a | F-024 | All four lost coverages restored; **no defensive check deleted** | 11 tests incl. `distinct_view_last_delta_reports_per_step_membership_transitions`, `join_checked_delta_rejects_a_materialized_weight_outside_i64`, `avg_decimal_fallback_is_exact_for_representable_magnitudes`, `count_accumulator_rejects_totals_outside_i64` | B16 gate | **Met** |
| R46b | F-007, F-008, F-029, F-037 | Vacuous tests made real (15k rows asserted at the WAL record level; GC asserted on the filesystem); direct Z-set weight assertions; slot durability/error/`validate()` coverage; dead flag removed; lost wakeup now fails in 30 s | `a_durable_slot_and_its_ack_survive_a_reopen`, `missing_and_duplicate_cdc_slot_names_report_their_own_errors`, `cdc_config_validate_rejects_every_out_of_range_field` + the strengthened originals | B8 gate / M2, B16 gate | **Met** |
| R46c | F-023, F-031 | Crash matrix split per case with real C1-aborted and a pinned C2/C3 tear; `pax-inspect verify` gained a read-only `cdc/` step | the five `cdc_crash_*` tests + `pax_inspect_verify_rejects_a_cdc_segment_with_a_corrupt_frame` | B16, B17 gates | **Met** |

Requirements the audit graded **Met with no finding** (R1 partial aside, R6, R8, R10, R12, R15,
R17, R20, R21, R23, R26, R32, R33, R37, R42) were not re-opened; no remediation touched their
contracts except through the public-API changes listed in §4.4, which are enumerated there
precisely so a reviewer can re-check them.

---

## 4. Architectural changes, changed files, and API surface

### 4.1 The four up-front deviations from the audit's suggested fixes

Recorded in `REMEDIATION_STATE.md` §3 before any code was written, because each changes what
"fixed" means:

1. **F-003 — magic bump instead of a version bump.** The plan mandates `FORMAT_VERSION = 1`, so
   the version number could not change. `FILE_MAGIC → b"PAXDB002"` and `WAL_MAGIC → "WAL2"` is
   therefore the only way to fail closed against the historical v1 layout. `LEGACY_FILE_MAGICS`
   rejects `PAXDB001` with an actionable `Error::UnsupportedFileFormat`.
2. **F-009 — the buffering floor is the *live* CDC watermark, not the persisted
   `meta.cdc_flushed_commit_ts`.** Using the persisted value would be **unsafe after B4**:
   `CdcLog::open` reconciles a truncated tail *downwards* and deliberately ignores the persisted
   watermark precisely so the WAL-tail projection refills the hole. Filtering recovery on it would
   discard the only surviving copy of those frames and silently re-break F-026. The field is kept
   and documented as diagnostic-only — that documentation *is* the guard against reintroducing the
   regression.
3. **F-010 — the 24-byte header is kept; the CRC is widened.** See §2.
4. **F-015 — the audit's suggested fix would have reopened F-004.** Caching a `record_deltas: bool`
   at `begin` recreates the exact lost-commit hole B5 closed. What shipped instead: a **monotonic**
   `delta_recording_armed` latch armed *before* any consumer becomes visible, latched once per
   transaction, plus a fail-closed `Error::CdcConsumerRaced` for the residual race — so a commit is
   now either fully recorded or not a commit at all.

### 4.2 Accepted functional limits (deliberate, documented in code and in `docs/STORAGE_FORMAT.md`)

- **One transaction's CDC frame ≤ 256 MiB** (`MAX_FRAME_PAYLOAD_LEN`, tunable down via
  `cdc.max_txn_frame_bytes`). Emitting multiple `.clog` frames per transaction was rejected:
  `SegmentWriter::append_frame` requires strictly monotonic `commit_ts` per frame and `CdcReader`
  maps one frame to one `CdcBatch`, so it would break frame-to-transaction identity and need a
  `.clog` header format change. Failing cleanly pre-commit fully resolves the Critical defect.
- **Per-transaction delta caps** `max_txn_delta_rows` (8 Mi) and `max_txn_delta_bytes` (1 GiB),
  enforced at the mutation that breaches them (pre-commit, nothing durable). `0` = unlimited.
- **Slot creation now blocks** for the duration of in-flight commits (bounded by one commit's
  Stage 2 fsync) and briefly stalls new commits — exactly as `create_table` and view registration
  already do. It is an administrative operation; this is the intended trade-off for R41.
- **After a segment-scan manifest rebuild, durable slots are gone** (`CdcSlotNotFound` on a
  previously created slot) and `min_available_commit_ts` is seeded from the oldest surviving frame,
  so a read of pruned history returns `CdcSlotExpired` rather than an empty result. Slots are not
  derivable from segment files; the loss is reported through a non-retryable `CdcDegradation`
  instead of being silent.
- **`cargo fmt` is not clean repo-wide** (115 pre-existing locations). Per `AGENTS.md`
  ("keep formatting changes scoped to your patch") remediation never ran `cargo fmt --all`; the gate
  was "no *new* `Diff in` location", verified at every batch by correlating `cargo fmt --check`
  locations against `git diff -U0`'s added-line set.

### 4.3 Deviations decided during remediation

- **F-034** — the plan's "10-digit segment filenames", "32-byte footer" and
  `next_oldest.min_commit_ts` retention floor are **stale plan text**, not code defects (the plan's
  own footer field list sums to 36). The code and `docs/STORAGE_FORMAT.md` are self-consistent and
  authoritative; the deviations are documented in code. `plans/` was **not** rewritten (§6.5).
- **F-030** — `DbspCompat::BatchOnly` is left **advisory**. The gate that actually refuses an
  unmaintainable materialized view lives one level up in
  `sql::views::create_dbsp_materialized_view` and works on **HIR**, which never builds a
  `PlanGraph`. Wiring `BatchOnly` into registration would have added a redundant, untested
  rejection path in a subsystem the audit itself declares unaudited. `DbspCompat` and
  `PlanMeta::dbsp_compat` now carry doc comments stating they gate nothing and must not be used to
  justify relaxing an HIR check.
- **F-037(5)** — the audit asked for a bounded `next_batch_blocking(Some(30s))`. That is
  **impossible as specified**: a timeout expiry and a `Database`-drop close both return `Ok(None)`,
  so `assert!(result.is_some())` could never hold, and a timeout would *destroy* the drop-wakeup
  property under test. The unbounded wait stays inside the reader; the bound moved to the test's
  handshake (`mpsc::recv_timeout(30s)`), so a lost wakeup now fails in 30 s with a clear message
  instead of deadlocking CI. Demonstrated by simulating a lost wakeup.
- **F-025** — the audit listed `DBSP_ZSETS.md` as stale; it is **not** (zero removed identifiers,
  and its §2 already describes the current three-layer CDC architecture). Its live claims were
  spot-verified against the code instead. The requested **CI** grep gate shipped as an in-repo test
  because **this repository has no CI configuration**.
- **F-021 / F-036** — `Error::Unsupported` with a precise message was reused rather than adding
  public enum variants for latent-only internal precondition violations, to avoid widening the
  library's public API for conditions no caller branches on.

### 4.4 Public API and on-disk surface changes (release-note material)

**Errors (note: `Error` is not `#[non_exhaustive]`, so external exhaustive matches break):**
`UnsupportedFileFormat`, `CommittedWithDegradedCdc`, `CdcConsumerRaced`.

**Signature / type changes:** `encode_wal_frame → Result<()>`; `WalFrame` gains
`byte_offset: u64`; `PaxLeafMut::clear_slot → Result<()>` and `vacuum_dead_slots → Result<usize>`;
`SegmentWriter::sync_data(&self) → (&mut self)` and `seal_and_sync(mut self) → (&mut self)`;
`cdc::manifest::load_manifest` returns the new `ManifestLoad` enum; `wal::recover()` takes
`cdc_projected_through: u64`; `mvcc::reserve_and_publish_system_commit_ts → Result<u64>`;
`WalManager::append_batch` / `append_batch_buffered` **error on an empty slice**;
`CdcStats::min_pinned_commit_ts` is now `Option<u64>` (**behaviour/policy change** — honest
"nothing is pinned" reporting).

**New public items:** `CdcDegradation`, `CdcLog::{mark_degraded, mark_degraded_with_blocking,
degradation, is_degraded, prepare_append}`, `Database::cdc_degradation()`,
`SegmentWriter::is_poisoned()`, `cdc::segment::segment_has_no_valid_frame`,
`MAX_FRAME_PAYLOAD_LEN` (now `pub`), `DEFAULT_CDC_WAL_CHUNK_BYTES`, `MIN_CDC_WAL_CHUNK_BYTES`,
`PaxLeafRef::{col_value_extent, validate_for_schema, try_col_slice, try_bool_col_bitmap,
try_var_slots}`.

**Config / stats shape changes:** `CdcConfig` gains `wal_chunk_bytes`, `max_txn_frame_bytes`,
`max_txn_delta_rows`, `max_txn_delta_bytes` (exhaustive struct literals break); `CdcStats` gains
`degraded`, `degraded_retryable` (still `Copy`).

**SQL surface:** `_weight` is a **reserved column name** again — a `CREATE TABLE` or
`ALTER TABLE ADD COLUMN` that previously succeeded now fails. `SELECT _weight` remains an
unknown-column error (reserving the name does not resurrect the removed virtual column).

**CLI:** `pax-inspect summary` prints `Next View Id` and `CDC Flushed TS`; `pax-inspect verify`
gained a **read-only** step 6 verifying `cdc/` (manifest CRC, per-segment length, every frame's
CRC, `commit_ts` ordering, manifest invariants), with `[WARN]` for the five states a crash
legitimately leaves behind and hard failure for everything else.

### 4.5 Changed files (30)

`src/bin/pax-inspect.rs`, `src/btree/mod.rs`, `src/cdc/{codec,log,manifest,mod,segment}.rs`,
`src/db.rs`, `src/dbsp/{operator,view}.rs`, `src/error.rs`, `src/lib.rs`, `src/mvcc/txn.rs`,
`src/page/{meta,pax_leaf}.rs`, `src/sql/binder.rs`, `src/sql/ir/mod.rs`, `src/sql/opt/stats.rs`,
`src/wal/{manager,record,recovery}.rs`, `docs/{ARCHITECTURE,IMPLEMENTATION_PLAN,STORAGE_FORMAT}.md`,
`tests/{cdc_tests,dbsp_tests,pax_page_tests,recovery_tests,sql_tests}.rs`, and new
`tests/docs_tests.rs`. `git status` on the final tree shows **28 modified** tracked files plus
**2 untracked** (`tests/docs_tests.rs` and this report); `src/cdc/codec.rs` and
`src/page/meta.rs` are already committed in `38bad2e`, which is why they do not appear as
modified.

**Commit state:** B1–B11 are committed as `38bad2e`. B12–B17 are **uncommitted** in the working
tree, along with `REMEDIATION_STATE.md` and this report. Committing was not requested; nothing has
been pushed.

---

## 5. Deployment and migration notes

1. **Every existing database directory is invalidated — there is no migration.** B1's magic bump
   (`PAXDB001 → PAXDB002`, `WAL1 → WAL2`) is a deliberate fail-closed change, consistent with the
   plan's explicit "no backwards compatibility / no in-place migration" stance. A `PAXDB001`
   directory now reports `Error::UnsupportedFileFormat` **before** `wal.log` is read or truncated,
   so the old bytes are left byte-identical and an operator can still recover them with an old
   binary. Such directories must be recreated.
2. **The `ColumnarBlock` wire format changed** (F-010 widened the CRC to cover
   `header[4..] || payload`). Any `.clog` written by an `e82b170`-era build is unreadable. Phase 4A
   is pre-release, so this is safe now and would not be later.
3. **Behaviour change worth knowing before rollout:** a database whose page 0 carries a foreign
   `format_version` but whose WAL holds a checkpoint page-0 image previously opened *successfully*
   off that image. It now fails closed — identity/version mismatch is not recoverable corruption.
4. **New observable state to monitor:** `CdcStats::degraded` / `degraded_retryable` and
   `Database::cdc_degradation()`. A **retryably** degraded log stops `checkpoint()` from truncating
   `wal.log`, so `wal.log` grows until a reopen heals it — that growth is the designed trade-off
   (it is what keeps the frames recoverable), and it is observable through exactly those fields.
   Alert on it.
5. **New failure modes callers must handle:** `CommittedWithDegradedCdc` (the transaction **is**
   committed — do **not** retry; the CDC stream has a gap that a reopen will refill if the
   degradation is retryable) and `CdcConsumerRaced` (nothing committed; retry — the retry begins
   with the arming latch set).
6. **Exhaustive `CdcConfig` struct literals and exhaustive `Error` matches will not compile.**
   See §4.4.
7. **`pax-inspect verify` is safe to run on a crashed directory** — it is read-only by design and
   deliberately does *not* call `CdcLog::open` (which would recover and rewrite). A regression test
   pins that contract by asserting the segment bytes are byte-identical after a failing run.

---

## 6. Final validation, remaining risks, and limitations

### 6.1 Final validation commands and actual results (on the exact final tree)

Executed by a read-only verification agent; totals re-summed by the orchestrator from every
per-binary `test result:` line.

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS — **0 warnings** |
| `cargo clippy --locked --all-targets` | 0 | 11 locations in exactly the **6 accepted pre-existing** lint kinds (`manual_is_multiple_of` ×3, `type_complexity` ×2, `map_entry`, `needless_range_loop` ×2, `manual_range_contains`, `let_and_return`) — **no new kind, no new location** |
| `cargo test --locked --all-targets` | 0 | **557 passed / 0 failed**, 24 test binaries |
| `cargo test --locked --release --lib` | 0 | **335 / 0** |
| `cargo test --locked --release --test concurrency_tests` | 0 | **8 / 0** |
| `cargo test --locked --release --test cdc_tests` | 0 | **27 / 0** |
| `cargo test --locked --release --test recovery_tests` | 0 | **23 / 0** |
| `cargo test --locked --test docs_tests` | 0 | **1 / 0** |
| `cargo fmt --all -- --check` | 1 | **115** `Diff in` locations vs the **119** pre-existing baseline; **no new location in any file** |
| Crash-signal scan (`SIGABRT`, `panic in a destructor`, `non-unwinding panic`, `core dumped`, `leaked`, `timed out`) | — | **none anywhere**, debug or release |

Baseline at `ca96a4f` was **472** passing tests; the final tree has **557** — **85 net new
regression tests**. `cargo fmt` improved from 119 to 115 pre-existing locations.

The concurrency-sensitive suites were additionally run **twice in debug and once in release**
during B16 (`cdc_tests` 27/0 each time) specifically to catch flakes; none appeared.

### 6.2 Verification quality notes

Every batch's fix was required to be demonstrated **red pre-fix** by actually reverting the fix,
not by argument. Highlights, all recorded with observed output in `REMEDIATION_STATE.md`:
reverting B14's `lock_inner` produced the exact `SIGABRT` / "panic in a destructor" that F-036
described; reverting B9's bounds produced three process `SIGABRT`s; reverting B2's chunk ceiling
reproduced the wedged `open()`; reverting B16/F-024's assertions failed in 12 of 12 deliberate
perturbations. Where a "red pre-fix" claim could not be produced honestly (B13's
performance-only changes, B14's defense-in-depth clamp), that is stated rather than papered over.

### 6.3 Remaining risks and verification limitations

1. **F-017 / F-018 were argued structurally, not measured.** Both reduce lock hold times. No
   latency assertion was written — deliberately, to avoid a CI-flaky wall-clock test. Equivalence
   (identical observable behaviour, identical rollback contract) *is* asserted, and the
   pre-rotation path is instrumented (10 pre-rotations vs 7 inline in the gate run), but **no
   measurement proves the latency actually improved**. If that matters, benchmark it.
2. **B14 residual, carried deliberately:** if `publish_commit` *itself* panics,
   `resolve_commit_slot`'s hard `assert_eq!` fires before mutating, so `TxnManager::committing`
   retains the slot entry while `finish_ok` has already advanced the sequencer — leaving a stuck
   `committing` entry and an un-finalized transaction instead of the pre-fix **process abort**.
   Strictly better, and B14 Part 1 makes the only known trigger unreachable, but it is
   defense-in-depth with a corner.
3. **F-043 (DEFERRED, newly discovered in B6).** `WalManager::read_all_frames` does a
   `std::fs::read` of the whole `wal.log` before recovery decodes anything, so recovery peak RSS
   stays proportional to **total** WAL size no matter how tight the CDC buffering floor is. F-009's
   fix removed the *second* copy (it now moves payloads instead of cloning every chunk), but the
   architectural fix is streaming WAL decode, which is outside Phase 4A's scope.
4. **F-044 (DEFERRED, observed in B12, non-reproducing).** `tests/index_tests.rs` shells out to
   `CARGO_BIN_EXE_pax-inspect` while cargo may still be relinking that binary, so a full
   `--all-targets` run can fail spuriously (`ETXTBSY`). Did not reproduce in 3 isolated runs, 3
   subsequent `--all-targets` runs, or any later gate — including the final one. The fix is a
   harness change, outside the audit's scope.
5. **The `docs/` grep gate constrains future doc edits.** Because
   `tests/docs_tests.rs` scans *every* `docs/*.md`, even a **historical** mention of a removed
   identifier fails it. Historical references in `IMPLEMENTATION_PLAN.md` are therefore prose
   rather than greppable names. The trade-off is intentional — a greppable name reads as a live API
   to humans and tooling alike — but it must be understood before editing docs.
6. **Unaudited neighbours were not re-audited.** The audit states `src/exec/batch.rs`,
   `src/dbsp/operator.rs`, `src/sql/views.rs` and parts of `src/dbsp/view.rs` were read only as
   callers. B16/F-024 added direct tests inside `dbsp/operator.rs` and `dbsp/view.rs`, but **no
   systematic audit of those files was performed**, and F-030's resolution explicitly declines to
   add a new rejection path in `sql::views.rs` for that reason.
7. **`cargo fmt` is still not clean repo-wide** (115 pre-existing locations across 25 files). That
   is the pre-existing baseline, deliberately untouched per `AGENTS.md`. A repo-wide `cargo fmt`
   remains an open owner task — it will produce a large, purely mechanical diff.

### 6.4 Owner follow-ups (requirements documents, deliberately not rewritten)

> **Resolved by the owner on 2026-12-09, after this report was filed.** All three items below were
> applied to `specs/vectorized_optimizer_dbsp_spine_spec.md` and
> `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md`: the `PAXDB002` / `WAL2` identity (plus a
> new bullet in the spec's §3.5 MetaPage list stating why the version number alone cannot fail
> closed), the 16-digit segment filename, the 36-byte sealed footer, the
> `removed.max_commit_ts + 1` retention floor, the shipped 24-byte `ColumnarBlock` header with
> `payload_len` and the widened CRC (F-010), and an explicit statement of C4's verification
> obligation in both the crash matrix and the Component 6 test bullet (F-023(a)) — i.e. the owner
> **confirmed** both readings on which those two deviations rested. The items are kept below as the
> record of what was stale at `38bad2e`.

Remediation does not silently edit requirements. Three such items remained at the time of filing:

1. `specs/vectorized_optimizer_dbsp_spine_spec.md:114` still documents
   `file_magic = "PAXDB001"`. B1 changed it to `PAXDB002`.
2. `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md` has **three** stale statements (F-034):
   10-digit segment filenames (the code writes 16), a 32-byte sealed footer (it is 36 — the plan's
   own field list sums to 36), and `next_oldest.min_commit_ts` as the retention floor (the code
   uses the honest `removed.max_commit_ts + 1`).
3. The same plan's §8.1 text and C4 definition were the basis for two deviations (F-010, F-023(a));
   if the owner disagrees with either reading, those two items should be revisited first.

### 6.5 What would change this verdict

Nothing here is blocked, but three things would move the needle from "ready for pre-release" to
"ready for release": a benchmark backing F-017/F-018 (§6.3.1), a streaming WAL decode closing F-043
(§6.3.3), and a systematic audit of the `src/exec` / `src/sql/views` neighbours the original audit
left unexamined (§6.3.6).
