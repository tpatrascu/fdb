# Remediation State — audit `review/e82b170`

**Sole living source of truth for resuming this remediation in a new session.**
Do not edit `AUDIT_REPORT.md`.

## 1. Baseline

- **Baseline Git revision:** `ca96a4f13678ff70ed7333629b83a47f8a82e0dc` (`review/e82b170/`), branch `main`
- **Audited revision:** `e82b170` ("fix architecture implementation")
- **Uncommitted user changes at start:** none (`git status` clean)
- **Plan:** `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md`
- **Verification commands (per AGENTS.md + plan):**
  - `cargo build --locked --all-targets`
  - `cargo fmt --all -- --check`
  - `cargo clippy --locked --all-targets`
  - `cargo test --locked --all-targets`
  - `cargo test --locked --release --test concurrency_tests`

### Pre-existing failures (baseline, before any remediation)

Measured on `ca96a4f` with a clean tree:

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS |
| `cargo clippy --locked --all-targets` | 0 | PASS (10 pre-existing warning kinds, no `-D warnings`) |
| `cargo test --locked --all-targets` | 0 | PASS — **472 passed, 0 failed, 0 ignored** |
| `cargo fmt --all -- --check` | 1 | **FAIL (pre-existing)** — 119 `Diff in` locations across 30 files, repo-wide (`src/bin/pax-inspect.rs`, `src/page/pax_leaf.rs`, `src/db.rs`, `tests/*`, …) |

**Pre-existing `fmt` failure is the baseline.** Per `AGENTS.md` ("keep formatting
changes scoped to your patch") remediation must **not** run `cargo fmt --all`;
the gate for each batch is "no *new* `Diff in` locations introduced". The
baseline snapshot used for that comparison lives at
`<scratchpad>/fmt_baseline.txt` (regenerate with
`cargo fmt --all -- --check | grep '^Diff in' | sort -u`).

Pre-existing clippy warning kinds (not regressions, not in scope unless a batch
touches the line): `manual_is_multiple_of` ×3 (`src/page/mod.rs`),
`type_complexity` (`src/wal/manager.rs`), `contains_key`-then-`insert`
(`src/wal/recovery.rs`), `needless_range_loop` ×3 (`src/bin/*`),
`let_and_return` (`tests/mvcc_tests.rs`), `manual_range_contains`
(`tests/vectorized_scan_tests.rs`).

## 2. Finding verification (independent re-inspection at source)

All 42 findings were re-inspected against the current tree by the orchestrator
before planning. Dispositions that differ from the audit:

| ID | Audit claim | Independent verdict |
| :-- | :-- | :-- |
| F-023(a) | "Crash-matrix C4 (mid-`checkpoint()` before WAL truncation) is never simulated" | **PARTIALLY INVALID.** The plan's own C4 (phase4a_plan.md:356) is *"`checkpoint()` WAL truncation safety: commit txns → `checkpoint()` → commit more txns → reopen → verify full seamless CDC stream across the checkpoint boundary"* — exactly what the existing test does. The audit graded against a stricter C4 of its own invention. F-023(b)(c)(d) remain valid test-quality defects and will be fixed. |

Everything else in the report was confirmed at source (file/line evidence
re-checked). Confirmations worth recording because the fix depends on them:

- F-001/F-020: `prepare_commit_deltas` (`src/db.rs:2694,2716`) bounds only by
  `wal_chunk_rows`; `pack_frame_entries(&chunk_payloads)` at `:2740` makes one
  frame per transaction; `MAX_FRAME_PAYLOAD_LEN` check is in
  `segment.rs:251` (Stage 3); `open()` projection at `db.rs:270-282` uses `?`.
- F-002: no degraded/poison flag anywhere in `src/cdc/log.rs`; `cdc_result?` at
  `db.rs:1958` escapes after `*finished = true` (`:2037`) but **before** the
  caller's `pending_deltas.clear()` / hint-sweeper enqueue (`db.rs:2827-2833`).
- F-003: `FILE_MAGIC = b"PAXDB001"` (`meta.rs:12`) and `WAL_MAGIC = "WAL1"`
  (`record.rs:10`) unchanged while `FORMAT_VERSION` is `1`; `recover()`
  truncates at `recovery.rs:68` before `MetaPageData::read_from` at `:73`.
- F-009: plan line 174 explicitly requires the checkpoint-LSN /
  `cdc_flushed_commit_ts` buffering predicate; `recovery.rs:142-145` has none,
  and `RecoveryResult::cdc_flushed_commit_ts` has no reader in `src/`.
- F-030: `PlanMeta::dbsp_compat` is written in `src/sql/opt/stats.rs` and read
  nowhere in `src/` (only the field declaration at `src/sql/ir/mod.rs:1154`).
- F-040: only `_row_id` is reserved in `src/sql/binder.rs`; `_weight` is not.

## 3. Deviations from the audit's suggested fixes (decided up front)

1. **F-003 magic bump.** The plan mandates `FORMAT_VERSION = 1`
   (phase4a_plan.md:13), so the version number cannot be changed. Bumping
   `FILE_MAGIC` → `b"PAXDB002"` and `WAL_MAGIC` → `"WAL2"` is therefore the only
   way to fail closed against the historical v1 format. This invalidates any
   database written by `e82b170`-era builds — consistent with the plan's
   explicit "no backwards compatibility / no in-place migration" stance.
3. **F-009 buffering predicate (added during B6).** R44 asks for "frames after the
   latest checkpoint LSN **or** `commit_ts > cdc_flushed_commit_ts`". Only a tightened
   form of the second disjunct is implemented, using the **live** CDC watermark
   (`CdcLog::last_commit_ts()`, already computed at `db.rs:245` before `recover()` runs)
   rather than the persisted `meta.cdc_flushed_commit_ts`. Rationale:
   - Using `meta.cdc_flushed_commit_ts` would be **unsafe after B4**: `CdcLog::open`
     reconciles a truncated segment tail *downwards* and deliberately ignores the persisted
     `flushed_commit_ts` precisely so the WAL-tail projection refills the hole. Filtering
     recovery on the persisted value would discard the only surviving copy of those frames
     and silently re-break F-026.
   - The checkpoint-LSN disjunct is unnecessary: R44's "only for" is an *upper bound* on what
     may be buffered, and an OR admits strictly more. The live watermark is exactly the
     boundary `Database::open`'s projection loop already applies, so the set of materialised
     frames is unchanged — the fix is a pure memory reduction with **zero** behaviour change.
2. **F-010 header layout.** The 24-byte header with `payload_len` is kept (the
   decoder is a cursor over a multi-entry buffer and genuinely needs it); the
   plan text and `docs/STORAGE_FORMAT.md` §8.1 are corrected to match, and the
   CRC is widened to cover `header[4..] || payload`. This changes the
   `ColumnarBlock` wire format, so it must land before any `.clog` data is
   treated as stable (Phase 4A is pre-release).

## 4. Execution batches (dependency-ordered, strictly serial)

One batch is fully driven through Implement → Review & Integrate → Verify →
Checkpoint before the next begins.

| # | Task | Tier | Findings | Depends on |
| :-- | :-- | :-- | :-- | :-- |
| B1 | Format identity hardening | 1 (security/data integrity) | F-003, F-019 | — |
| B2 | Byte-bounded logical delta path | 1 (critical) | F-001, F-020 | — |
| B3 | CDC failure semantics / degraded log | 1 (high) | F-002, F-005, F-013, F-016 | B2 |
| B4 | CDC open-path resilience | 1 (high) | F-006, F-026 | — |
| B5 | Gap-free slot guarantee | 1 (high) | F-004 | — |
| B6 | Recovery chunk buffering predicate | 1 (missing req) | F-009 | — |
| B7 | Reader progress guards | 2 | F-012 | B3 |
| B8 | Vacuous test repair | 1 (must land with B2/B3) | F-007, F-008 | B2, B3 |
| B9 | Decoder allocation + arithmetic hardening | 2 | F-011, F-032 | — |
| B10 | GC correctness & retention policy | 2 | F-014, F-022, F-038 | B4 |
| B11 | Codec invariants | 2 | F-010, F-027, F-028, F-039 | — |
| B12 | `pending_deltas` gating and cap | 2 | F-015 | B5 |
| B13 | Commit lock hold times | 2 | F-017, F-018 | B3, B5 |
| B14 | Panic resilience | 2 | F-021, F-036 | B3 |
| B15 | Misc correctness/consistency | 2 | F-030, F-033, F-034, F-035, F-040, F-041, F-042 | — |
| B16 | Test coverage restoration | 2 | F-023, F-024, F-029, F-037 | B1–B14 |
| B17 | Docs and CLI verification | 2 | F-025, F-031 | B1, B11 |

### Milestone checkpoints

- **M1 — after B3** (foundational CDC failure/durability contracts changed):
  run full `cdc_tests`, `recovery_tests`, `group_commit_tests` suites.
- **M2 — after B8** (all Tier-1 must-fix landed): full `cargo test --locked
  --all-targets`.
- **M3 — Phase 4 final**: full suite + clippy + fmt + release concurrency tests.

## 5. Tracking table

Statuses: `PENDING | IN_PROGRESS | IMPLEMENTED | VERIFIED | ALREADY_RESOLVED | INVALID | BLOCKED | DEFERRED`
(`IMPLEMENTED` ≠ `VERIFIED` — `VERIFIED` requires executed evidence on the
current integrated tree.)

| ID | Sev | Req | Status | Deps | Files | Verification | Notes |
| :-- | :-- | :-- | :-- | :-- | :-- | :-- | :-- |
| F-001 | Critical | R11,R13,R16 | **VERIFIED** | B2 | `src/db.rs`, `src/cdc/{mod,log,segment}.rs`, `src/lib.rs`, `tests/cdc_tests.rs` | B2 gate: build 0, clippy 8 kinds, `--all-targets` 482/0, fmt 118 | oversized txn now fails pre-commit; `open()` projection non-fatal + degraded state |
| F-002 | High | R13 | **VERIFIED** | B3 | `src/cdc/log.rs`, `src/db.rs`, `src/error.rs` | B3 gate: build 0 warn, clippy 8, `--all-targets` 487/0, release `concurrency_tests` 8/0, fmt 118 | degraded log refuses later appends; `Error::CommittedWithDegradedCdc` |
| F-003 | High | R2,R3 | **VERIFIED** | B1 | `src/error.rs`, `src/page/meta.rs`, `src/wal/record.rs`, `src/wal/recovery.rs`, `docs/STORAGE_FORMAT.md`, `tests/recovery_tests.rs` | B1 gate: build 0, clippy 8 kinds (= baseline), `cargo test --all-targets` 475/0, fmt 119 | magic bump deviation §3.1. New `Error::UnsupportedFileFormat`; identity check moved ahead of `read_all_frames`/`truncate_to` |
| F-004 | High | R41 | **VERIFIED** | B5 | `src/db.rs` | B5 gate: build 0 warn, clippy 6 kinds, cdc 15/0, recovery 17/0, group_commit 9/0, lib 300/0, release `concurrency_tests` 8/0, fmt 118 | slot creation takes `commit_ddl_gate.write()` so in-flight commits drain |
| F-005 | High | R28,R31 | **VERIFIED** | B3 | `src/cdc/segment.rs`, `src/cdc/log.rs` | B3 gate (same run) | `SegmentWriter.poisoned` + `set_len(write_offset)` rollback |
| F-006 | High | R30 | **VERIFIED** | B4 | `src/cdc/log.rs`, `src/cdc/manifest.rs`, `src/cdc/segment.rs`, `tests/cdc_tests.rs` | B4 gate: build 0 warn, clippy 8, `--all-targets` 496/0, release `concurrency_tests` 8/0, fmt 118 | validate-before-sweep, `.tmp` fallback, segment-scan rebuild, restricted sweep |
| F-007 | High | R46b(b) | **VERIFIED** | B8 | `tests/cdc_tests.rs` | B8/M2 gate: build 0 warn, clippy 6 kinds, `--all-targets` **501/0**, release `concurrency_tests` 8/0, fmt 117 | 15k rows @ 4096 asserted at the WAL record level; recovery half made non-vacuous |
| F-008 | High | R46b(f),R34 | **VERIFIED** | B8 | `tests/cdc_tests.rs`, `src/cdc/log.rs`, `src/cdc/mod.rs` | B8/M2 gate (same run) | GC now counts only real unlinks; test asserts the filesystem, not the counter |
| F-009 | High | R44 | **VERIFIED** | B6 | `src/wal/recovery.rs`, `src/db.rs`, `tests/recovery_tests.rs` | B6 gate: build 0 warn, clippy 6 kinds, `--all-targets` **499/0** (23 binaries), release `concurrency_tests` 8/0, fmt 117 | floor is the live `cdc_last_ts`, *not* `meta.cdc_flushed_commit_ts` (see §3.3) |
| F-010 | Medium | R4 | **VERIFIED** | B11 | `src/cdc/codec.rs`, `docs/STORAGE_FORMAT.md` | B11 gate: build 0 warn, clippy 6 kinds, `--all-targets` **517/0**, release `concurrency_tests` 8/0, fmt 117 | layout kept (§3.2); CRC widened to `header[4..] \|\| payload`; **audit premise corrected — see log** |
| F-011 | Medium | R4,R29,R2 | **VERIFIED** | B9 | `src/cdc/codec.rs`, `src/cdc/manifest.rs`, `src/page/meta.rs` | B9 gate: build 0 warn, clippy 6 kinds, `--all-targets` **509/0**, release `concurrency_tests` 8/0, fmt 117 | every untrusted count bounded by `remaining / min_elem_bytes` before reserving; 3 of 4 pre-fix paths SIGABRT'd |
| F-012 | Medium | R36 | **VERIFIED** | B7 | `src/cdc/reader.rs`, `src/cdc/log.rs` | B7 gate: build 0 warn, clippy 6 kinds, `--all-targets` **501/0** (23 binaries), release `concurrency_tests` 8/0, fmt 117 | both progress guards fail loud (`CdcCorrupt`) rather than returning `Ok(None)` |
| F-013 | Medium | R31,R34 | **VERIFIED** | B3 | `src/cdc/log.rs`, `src/cdc/segment.rs` | B3 gate (same run) | `seal_and_sync(&mut self)`; every unsealed segment sanitized at open |
| F-014 | Medium | R34 | **VERIFIED** | B10 | `src/cdc/log.rs` | B10 gate: build 0 warn, clippy 6 kinds, `--all-targets` **512/0**, release `concurrency_tests` 8/0, fmt 117 | GC is now persist-then-commit via `GcPlan`; slot mutations staged too (§ scope extension) |
| F-015 | Medium | R40 | PENDING | B12 | `src/db.rs`, `src/cdc/mod.rs` | — | |
| F-016 | Medium | R14,R19 | **VERIFIED** | B3 | `src/db.rs`, `src/error.rs` | B3 gate (same run) | failed catalog install degrades CDC; DDL append reports committed-but-degraded |
| F-017 | Medium | R18 | PENDING | B13 | `src/db.rs`, `src/cdc/log.rs` | — | |
| F-018 | Medium | R11 | PENDING | B13 | `src/db.rs`, `src/wal/manager.rs` | — | |
| F-019 | Medium | R2 | **VERIFIED** | B1 | `src/page/meta.rs`, `tests/recovery_tests.rs` | B1 gate (same run) | `CatalogData::read_from` now gates `hdr.schema_version` |
| F-020 | Medium | R3,R43,R11 | **VERIFIED** | B2 | `src/wal/record.rs`, `src/wal/manager.rs`, `src/btree/mod.rs`, `src/db.rs` | B2 gate (same run) | `encode_wal_frame` → `Result`; atomic rollback of `next_lsn`/`pending`/`pending_commits` |
| F-021 | Medium | R22 | PENDING | B14 | `src/db.rs`, `src/mvcc/txn.rs` | — | |
| F-022 | Medium | R34,R38 | **VERIFIED** | B10 | `src/cdc/log.rs`, `src/cdc/mod.rs`, `tests/cdc_tests.rs` | B10 gate (same run) | unpinned ⇒ `min_pinned = flushed_commit_ts`; `min_pinned_commit_ts` is now `Option<u64>` — **policy change**, see log |
| F-023 | Medium | R46c | PENDING | B16 | `tests/recovery_tests.rs` | — | (a) invalid, see §2 |
| F-024 | Medium | R46a | PENDING | B16 | `tests/dbsp_tests.rs`, `tests/group_commit_tests.rs` | — | |
| F-025 | Medium | R45 | PENDING | B17 | `docs/*.md` | — | |
| F-026 | Medium | R19,R30 | **VERIFIED** | B4 | `src/cdc/log.rs`, `src/cdc/segment.rs`, `tests/cdc_tests.rs` | B4 gate (same run) | missing / zero-length referenced segment reconciles as a truncated tail |
| F-027 | Medium | R7 | **VERIFIED** | B11 | `src/cdc/codec.rs`, `tests/cdc_tests.rs` | B11 gate (same run) | plan's 3-arg signature implemented; name-and-type equality on the shared prefix |
| F-028 | Medium | R5 | **VERIFIED** | B11 | `src/cdc/codec.rs` | B11 gate (same run) | zero-weight check mirrored into `encode_cdc_entry`; decode check kept |
| F-029 | Medium | R46b | PENDING | B16 | `tests/cdc_tests.rs` | — | |
| F-030 | Low | R24 | PENDING | B15 | `src/sql/opt/stats.rs`, `src/sql/ir/*` | — | |
| F-031 | Low | R25,R46c | PENDING | B17 | `src/bin/pax-inspect.rs` | — | |
| F-032 | Low | R28 | **VERIFIED** | B9 | `src/cdc/segment.rs` | B9 gate (same run) | all three sealed-footer bounds now `checked_*`; pre-fix: `attempt to add with overflow` |
| F-033 | Low | R29,R44 | PENDING | B15 | `src/cdc/manifest.rs`, `src/wal/recovery.rs` | — | |
| F-034 | Low | R9,R28,R34 | PENDING | B15 | `src/cdc/segment.rs`, `src/cdc/log.rs` | — | |
| F-035 | Low | R39,R1 | PENDING | B15 | `src/db.rs`, `src/mvcc/txn.rs`, `src/btree/mod.rs` | — | |
| F-036 | Low | R35 | PENDING | B14 | `src/cdc/log.rs` | — | |
| F-037 | Low | R46b | PENDING | B16 | `tests/cdc_tests.rs` | — | |
| F-038 | Low | R41 | **VERIFIED** | B10 | `src/cdc/log.rs`, `src/cdc/mod.rs` | B10 gate (same run) | `min_available_commit_ts` seeded from the first frame ever recorded and at open |
| F-039 | Low | R4 | **VERIFIED** | B11 | `src/cdc/codec.rs` | B11 gate (same run) | reserved `FLAG_HAS_KEYS` refused instead of decoding as keyless |
| F-040 | Low | R24 | PENDING | B15 | `src/sql/binder.rs` | — | |
| F-041 | Low | R43 | PENDING | B15 | `src/wal/manager.rs` | — | |
| F-042 | Low | R1 | PENDING | B15 | `src/page/pax_leaf.rs` | — | |
| **F-043** | Low | R44 | **DEFERRED** | — | `src/wal/manager.rs` | code inspection | *Newly discovered during B6.* `WalManager::read_all_frames` does `std::fs::read` of the whole `wal.log` before recovery decodes anything, so recovery peak RSS remains proportional to total WAL size no matter what the CDC buffering floor does. Pre-existing and architectural (streaming WAL decode), outside Phase 4A's scope — see §6/B6 and the final report. |

## 6. Decision / integration log

- **2026-12-08** Fresh start. No prior `REMEDIATION_STATE.md`. Baseline captured
  at `ca96a4f`, working tree clean. All 42 findings re-inspected at source;
  F-023(a) downgraded to invalid against the plan's own C4 definition (§2).
  Two deviations from the audit's suggested fixes recorded in §3.

### B1 — Format identity hardening — **VERIFIED** (F-003, F-019)

- **Changed:** `src/error.rs` (new `UnsupportedFileFormat { found: [u8;8], expected: &'static [u8;8] }`
  + `Display`), `src/page/meta.rs` (`FILE_MAGIC = b"PAXDB002"`, new
  `LEGACY_FILE_MAGICS = [b"PAXDB001"]` rejected as `UnsupportedFileFormat`,
  `CatalogData::read_from` `schema_version` gate), `src/wal/record.rs`
  (`WAL_MAGIC = 0x5741_4C32` / "WAL2"), `src/wal/recovery.rs` (identity/version
  check hoisted ahead of `read_all_frames`/`truncate_to`, all other error paths
  byte-identical), `docs/STORAGE_FORMAT.md`, `tests/recovery_tests.rs`.
- **Regression tests added** (all three confirmed failing on pre-fix source by
  the implementer, who restored the tree afterwards):
  `a_legacy_file_magic_fails_closed_and_leaves_the_wal_byte_identical`,
  `a_foreign_format_version_is_rejected_before_the_wal_is_touched`,
  `a_catalog_page_with_a_foreign_schema_version_is_rejected`.
- **Integration defect found and fixed by the orchestrator:** the new `Display`
  arm introduced a `clippy::explicit_auto_deref` warning
  (`HexBytes(*expected)` → `HexBytes(expected)`), which would have been a new
  warning kind versus baseline. Re-verified after the fix.
- **Evidence on the integrated tree:** `cargo build --locked --all-targets` 0;
  `cargo clippy --locked --all-targets` 0 with exactly the 8 pre-existing
  warning kinds and no `auto-deref`; `cargo test --locked --all-targets`
  **475 passed / 0 failed** (472 baseline + 3 new, 23 test binaries);
  `cargo fmt --all -- --check` still exactly 119 `Diff in` locations (only
  line-number shifts inside the touched files — no new locations).
- **Behaviour change beyond pure reordering (intended):** a database whose page 0
  carries a foreign `format_version` but whose WAL holds a checkpoint page-0
  image previously opened *successfully* off that image; it now fails closed.
  That is the F-003 semantics (identity/version is not recoverable corruption).
- **Known stale artifact left untouched:** `specs/vectorized_optimizer_dbsp_spine_spec.md:114`
  still documents `file_magic = "PAXDB001"`. It is a requirements/spec document,
  so remediation deliberately did not silently rewrite it. Flagged here and in
  the final report; the owner should update that one line.
- **On-disk compatibility note for deployment:** this batch intentionally
  invalidates every database written by `e82b170`/`ca96a4f`-era builds. There is
  no migration; such directories must be recreated.

### B2 — Byte-bounded logical delta path — **VERIFIED** (F-001 Critical, F-020)

- **Changed:** `src/cdc/mod.rs`, `src/cdc/log.rs`, `src/cdc/segment.rs`, `src/db.rs`,
  `src/wal/record.rs`, `src/wal/manager.rs`, `src/btree/mod.rs`, `src/lib.rs`,
  `docs/STORAGE_FORMAT.md`, `tests/cdc_tests.rs`.
- **F-001 root-cause fix.** Chunking in `prepare_commit_deltas` now honours rows *and* bytes
  (encode a candidate slice, halve while it exceeds `cdc.wal_chunk_bytes` and `len > 1`,
  ratcheting `rows_per_chunk` down so a wide table halves once rather than per chunk). The
  packed per-transaction frame is checked against `cdc.max_txn_frame_bytes` (clamped by
  `MAX_FRAME_PAYLOAD_LEN`) **in `prepare_commit_deltas`, which runs before
  `execute_commit_stages`** — so an oversized transaction fails cleanly pre-commit with nothing
  in `wal.log`, nothing published, and `Drop` undoing its row versions. The identical ceiling is
  applied on the `Database::open` projection path, so a pre-commit rejection can never be
  rebuilt from the WAL.
- **F-001 escape hatch.** `Database::open`'s projection loop no longer propagates: `Error::Io`
  is classified *retryable* (stop projecting, frames stay in `wal.log`), anything else is a
  *permanent* per-frame defect (skip that frame, keep projecting later ones — their `commit_ts`
  are strictly larger so `append_committed` monotonicity still holds). First cause only is
  recorded. `open()` now returns `Ok` in all those cases.
- **New degraded-CDC state** (designed for B3 to extend to live append failures):
  `CdcDegradation { reason, at_commit_ts, retryable }`, `CdcLog::{mark_degraded, degradation,
  is_degraded}` (first degradation wins; a fresh `CdcLog::open` always starts `None`, so a
  successful reopen heals it), `CdcStats::{degraded, degraded_retryable}` (`CdcStats` stays
  `Copy`), and `Database::cdc_degradation()`.
- **Checkpoint protection.** `checkpoint()` takes the non-truncating branch while the CDC log is
  *retryably* degraded, so a transient failure cannot be turned into a permanent CDC gap by WAL
  truncation. A permanent degradation is an acknowledged gap and does not block truncation. The
  trade-off (WAL grows while retryably degraded, observable via `CdcStats`) is documented in
  code.
- **F-020 fix.** `encode_wal_frame` returns `Result<()>`: `u32::try_from` on the true payload
  length, `out.truncate(start)` on failure so no partial frame is left in the shared append
  buffer, error naming the record type and true length. `buffer_record`/`buffer_records` restore
  `next_lsn`, `pending` **and** `pending_commits` to their entry values on failure — the batch is
  all-or-nothing and consumes **no LSN**, so recovery sees no gap (R43 atomicity).
  `append_buffered`/`append_batch_buffered`/`log_catalog_image` became fallible; propagated at
  all call sites.
- **Regression tests added** (each confirmed red by the implementer with its specific fix
  reverted): `oversized_transaction_fails_cleanly_pre_commit_and_the_database_reopens`,
  `durably_committed_oversized_frame_no_longer_wedges_open` (the direct Critical regression),
  `wal_chunk_byte_budget_bounds_every_logical_delta_chunk` (asserts via
  `WalManager::inspect_file` that every chunk payload is within budget, `seq` contiguous from 0,
  `is_last` only on the final chunk), `checkpoint_does_not_truncate_the_wal_while_retryably_degraded`,
  plus unit tests `encode_wal_frame_rejects_oversized_payload_and_leaves_the_buffer_untouched`,
  `frame_payload_length_boundary_is_u32_max`,
  `buffer_records_rolls_back_lsn_pending_and_commits_on_an_encode_failure`.
- **Integration defects found and fixed by the orchestrator:** (1) the two new frame-limit
  helpers had been inserted between `acquire_directory_lock`'s doc comment and its signature,
  silently re-attaching that documentation to the wrong function — helpers moved above the doc
  comment; (2) a redundant `max_cdc_frame_payload_len()` accessor duplicating the now-public
  `MAX_FRAME_PAYLOAD_LEN` was removed from `cdc::segment`, `cdc`, and `lib.rs` re-exports;
  (3) the resulting `.min(..).max(1)` tripped a new `clippy::manual_clamp` warning and became
  `.clamp(1, MAX_FRAME_PAYLOAD_LEN)`.
- **Evidence on the integrated tree:** `cargo build --locked --all-targets` 0;
  `cargo clippy --locked --all-targets` 0 with exactly the 8 baseline warning kinds;
  `cargo test --locked --all-targets` **482 passed / 0 failed** (475 + 7 new);
  `cargo fmt --all -- --check` 118 `Diff in` locations — one *fewer* than baseline, and
  `comm` against the baseline file list confirms **no file gained a diff**: the lost location was
  a pre-existing mis-wrapped line inside the projection loop that had to be rewritten.
- **Plan deviations to record in the final report:**
  1. `CdcConfig` (R26 shape) gains `wal_chunk_bytes` and `max_txn_frame_bytes`; new public consts
     `DEFAULT_CDC_WAL_CHUNK_BYTES` (8 MiB) and `MIN_CDC_WAL_CHUNK_BYTES` (64 KiB);
     `MAX_FRAME_PAYLOAD_LEN` is now `pub`. Exhaustive `CdcConfig` literals are a breaking change
     (one pre-existing literal in `tests/cdc_tests.rs` updated with equivalent defaults).
  2. `CdcStats` (R38 shape) gains `degraded` / `degraded_retryable`; `CdcDegradation` is new
     public API.
  3. `pub fn encode_wal_frame` now returns `Result<()>` — public API change.
  4. New `#[cfg(test)]`-only thread-local frame-payload ceiling in `src/wal/record.rs`
     (`set_test_max_frame_payload_len`), following the existing `test_*_hook` idiom in
     `src/wal/manager.rs`. It is a `const` no-op in non-test builds and exists because the real
     `u32::MAX` ceiling is unreachable without a ~4 GiB allocation. It is what makes the
     `buffer_records` atomicity test a real test rather than a boundary-logic assertion.
  5. **Accepted functional limit:** one transaction's consolidated CDC frame cannot exceed
     `MAX_FRAME_PAYLOAD_LEN` (256 MiB). The audit's alternative — emitting multiple `.clog`
     frames per transaction — was rejected because `SegmentWriter::append_frame` requires
     strictly monotonic `commit_ts` per frame and `CdcReader` maps one frame to one `CdcBatch`,
     so it would break the frame-to-transaction identity and need a `.clog` frame-header format
     change. Failing cleanly pre-commit fully resolves the Critical defect; the limit is
     documented in `CdcConfig` and `docs/STORAGE_FORMAT.md`.

### B3 — CDC failure semantics / degraded log — **VERIFIED** (F-002, F-005, F-013, F-016)

Addresses the audit's dominant systemic weakness: *no poisoning or degradation path on CDC I/O
error*. Milestone **M1** reached.

- **Changed:** `src/cdc/log.rs`, `src/cdc/segment.rs`, `src/db.rs`, `src/error.rs`.
- **F-002 — degraded contract.** `append_committed` now refuses up front when the log is already
  degraded and degrades on *any* inner failure (`note_append_failure_locked`: `mark_degraded`
  with `retryable: matches!(err, Error::Io(_))`, plus `active_writer = None`). Those two rules
  together make the plan's recovery invariant true **by construction** — no `commit_ts` can land
  after a failed one, so the failed transaction always stays in the unprojected `wal.log` tail
  and the next reopen restores it in order. A new `pub(crate) append_recovered` is used by
  `Database::open`'s projection, bypassing the degraded gate (the projection loop owns the
  skip-vs-stop policy from B2 and records the authoritative reason itself).
- **F-002 — outcome and bookkeeping.** New `Error::CommittedWithDegradedCdc { txn_id, commit_ts,
  source }` states plainly that the transaction IS committed and must not be retried.
  `execute_commit_stages` returns `CommitStagesOk { commit_ts, view_outcome, cdc_outcome }`
  instead of `?`-dropping the CDC error, so `TxnState::commit` runs its existing
  `pending_deltas.clear()` + hint-sweeper enqueue before returning the error. The
  `resume_unwind(view_outcome)` position and the abort/cancellation paths are unchanged.
- **F-005 — writer poisoning.** `SegmentWriter` gains `poisoned` and `sealed`. A failed
  `write_all` calls `poison_and_discard_partial_write()` (`set_len(write_offset)` + `sync_data`,
  secondary errors ignored) and returns the **original** error, so `write_offset`, the file
  length and the manifest stay in agreement. `append_frame` refuses up front when poisoned or
  sealed; `sync_data` took `&mut self` and poisons on failure.
- **F-013 — seal without losing the writer.** `seal_and_sync` takes `&mut self` instead of
  consuming the writer, so a failed seal no longer drops it while the meta still says
  `sealed = false` (which previously pushed a second unsealed segment and permanently stalled
  `plan_gc_locked` phase 2). `CdcLog::open` now sanitizes **every** unsealed segment in order,
  chaining `prev_max_ts`, really sealing (index + footer) any unsealed non-last segment so
  `SegmentReader` can read it, and leaving only the final segment as the live writer.
- **F-016 — DDL install failure.** New `degrade_cdc_for_failed_ddl_install` helper marks the log
  degraded (reason naming the published DDL `commit_ts` and the install error) and returns the
  install error unchanged, at all four DDL sites. Deliberately **no** speculative frame append:
  `install_logged_catalog_image` is documented as an *uncertain* outcome, so appending a frame
  for a possibly-uninstalled DDL would be wrong. Fail-safe and healed by reopen.
- **Test hook widened:** `BeforeCdcAppendHook = Box<dyn FnOnce(u64) -> Result<bool> + Send>`.
  `Ok(false)` still skips without degrading (the existing C2 crash test depends on that);
  `Err(_)` drives the real failure path via `#[cfg(test)] CdcLog::record_append_failure`.
- **Regression tests added** (each confirmed red with its specific fix surgically reverted):
  `stage3_cdc_append_failure_leaves_no_silent_mid_stream_gap` (the audit's highest-value test —
  asserts `T` reports `CommittedWithDegradedCdc`, `T`'s row is visible, `T+1` is refused rather
  than appended past the hole, and a reopen delivers **both** `T` and `T+1` in order and heals),
  `committed_with_degraded_cdc_still_finishes_the_transaction`,
  `a_failed_write_poisons_the_segment_writer_and_keeps_the_file_at_write_offset`,
  `open_seals_every_unsealed_segment_but_the_last_and_unblocks_retention_gc`,
  `failed_ddl_catalog_install_degrades_cdc_instead_of_dropping_the_event`.
  These live in `src/db.rs`, `src/cdc/segment.rs` and a new `mod tests` in `src/cdc/log.rs`
  rather than `tests/cdc_tests.rs`, because `test_before_cdc_append_hook` and
  `wal.test_write_hook` are `#[cfg(test)]` private fields unreachable from an integration target.
- **Integration defects found and fixed by the orchestrator:**
  1. `rotate_active_segment_locked` sealed through `&mut` but left the now-**sealed** writer
     installed as `active_writer`; a failure in the following `SegmentWriter::create` /
     `sync_dir` / manifest write would then make the next append hit the "already sealed"
     refusal and degrade the log over a transient failure. The writer is now dropped
     immediately *after a successful seal*, restoring the consistent "no active writer + sealed
     meta" state that `open_new_active_segment_locked` recovers from — while still not losing
     the writer when the seal itself fails (F-013's point).
  2. The DDL sites still propagated a bare append error with `?` even though the catalog image
     was already installed and durable and `ddl_ts` already published — reproducing exactly the
     ambiguity F-002 condemns, one layer up. All four now go through a new
     `append_ddl_cdc_frame` helper reporting `CommittedWithDegradedCdc { txn_id: TxnId::NONE,
     commit_ts: ddl_ts, .. }`, and the error's `Display` names "the schema change" instead of a
     nonexistent "transaction 0" when `txn_id.is_none()`.
- **Evidence on the integrated tree:** build 0 with **no warnings**; clippy exactly the 8
  baseline kinds; `cargo test --locked --all-targets` **487 passed / 0 failed** (482 + 5 new);
  `cargo test --locked --release --test concurrency_tests` **8 passed / 0 failed** (required by
  `AGENTS.md` for concurrency changes); fmt 118.
- **Plan deviations to record:**
  1. `Error::CommittedWithDegradedCdc` is new public API (`Error` is not `#[non_exhaustive]`, so
     external exhaustive matches break).
  2. `pub mod cdc::segment` signature changes: `SegmentWriter::sync_data(&self)` → `(&mut self)`,
     `seal_and_sync(mut self)` → `(&mut self)`; new `SegmentWriter::is_poisoned()`; new
     `pub(crate) CdcLog::append_recovered`.
  3. `CdcLog::open` can now start **degraded** (B2's note said it always starts `None`) in exactly
     two fail-safe cases: a non-last segment whose seal still fails at open (retention GC stays
     stalled), and a mid-stream torn tail whose truncation provably dropped frames no reopen can
     refill. Both are surfaced rather than silent.

### B4 — CDC open-path resilience — **VERIFIED** (F-006, F-026)

- **Changed:** `src/cdc/manifest.rs`, `src/cdc/log.rs`, `src/cdc/segment.rs`,
  `src/db.rs` (orchestrator integration fix), `tests/cdc_tests.rs`.
- **F-006 — validate before sweeping.** `load_manifest` now reads and CRC-verifies
  `manifest.current` **first** and deletes leftover `manifest.*.tmp` only once a verified
  manifest is in hand. Pre-fix the sweep ran first, so a corrupt `manifest.current` had its only
  alternative copy destroyed before it was even decoded. On a missing/undecodable
  `manifest.current` the `manifest.<seq>.tmp` candidates are tried highest-`seq` first and the
  first that decodes is adopted and promoted via `write_manifest_atomic`. New return type
  `ManifestLoad::{Verified { manifest, adopted_tmp_seq, reason }, Unusable { reason }}` — an
  unusable manifest is no longer silently equivalent to empty history.
- **F-006 — rebuild instead of delete.** `Unusable` + at least one parseable `seg_*.clog` ⇒
  `rebuild_manifest_from_segments` scans segments in `seg_id` order, re-deriving bounds from the
  sealed footer or via `sanitize_active_segment`, setting `next_seg_id` past the highest id
  *present on disk* (so no id is reused and the sweep cannot mistake a live file for an orphan).
  Durable slots are not derivable from segment files, so their loss is reported through a
  non-retryable `CdcDegradation` instead of being silent.
- **F-006 — restricted orphan sweep.** An unreferenced `.clog` is unlinked only when
  `seg_id >= next_seg_id` (crash mid-rotation — `open_new_active_segment_locked` persists the
  manifest immediately after creating the file, so such a file can only hold its header) **or**
  when the new read-only probe `segment_has_no_valid_frame` proves it holds no valid first
  frame. The probe ignores the segment header's own validity and returns `false` on any read
  failure, so a torn header in front of intact frames never makes a file deletable.
- **F-026 — truncated-tail rule (exact).** Let `i` be the lowest index in `manifest.segments`
  whose file is absent or shorter than `SEGMENT_HEADER_LEN`; **every meta from `i` onwards is
  dropped**, not just `i`. Metas are in ascending `commit_ts` order, so `i` is a hole in a
  totally ordered stream that no consumer can read past without silently skipping it, and all
  later segments hold strictly larger `commit_ts` — dropping them keeps the manifest describing
  exactly a contiguous prefix. `last_commit_ts`/`flushed_commit_ts` are reconciled down to the
  surviving prefix (ignoring the persisted `flushed_commit_ts`) so B2's WAL-tail projection
  refills the hole rather than skipping it. The dropped segments' **files are never unlinked**:
  if `wal.log` was already checkpointed past them they are the only copy of their frames.
  `sanitize_active_segment`'s contract for a present, header-bearing file is untouched.
- **Remaining fatal paths out of `CdcLog::open`** (all documented on the function): invalid
  `CdcConfig`; `create_dir_all`/`read_dir` failure on `cdc/`; a non-`NotFound` read error on
  `manifest.current` or `stat` on a referenced segment (the directory itself is unreadable, so a
  segment scan would be no more trustworthy, and discarding slot state over a permission fault
  is worse than failing); `write_manifest_atomic` failure (recovery that cannot be made durable
  must not be reported as success); `sanitize_active_segment` failure on a *present,
  header-bearing* referenced segment (those bytes exist and every frame is independently CRC'd,
  so the file may hold recoverable data — discarding it would be the silent destruction F-006 is
  about, so an operator is asked to look); and `SegmentWriter::open_existing` on the final active
  segment, which immediately follows a successful sanitize of that same file.
- **Regression tests added** (each confirmed failing pre-fix in a throwaway copy of the tree with
  the three fix sites reverted): `missing_manifest_current_rebuilds_from_the_segments_instead_of_deleting_the_history`,
  `corrupt_manifest_current_adopts_the_verifying_tmp_copy_and_promotes_it`,
  `corrupt_manifest_current_without_a_tmp_opens_via_the_segment_rebuild`,
  `zero_length_active_segment_opens_as_a_truncated_tail`,
  `missing_active_segment_opens_as_a_truncated_tail` (all in `tests/cdc_tests.rs`);
  `open_sweeps_dead_orphan_segments_but_never_one_holding_valid_frames`,
  `open_drops_the_meta_tail_behind_a_missing_segment_instead_of_failing` (`src/cdc/log.rs`);
  `corrupt_manifest_current_adopts_the_newest_verifying_tmp_and_promotes_it`,
  `corrupt_manifest_current_without_any_tmp_is_unusable_not_empty` (`src/cdc/manifest.rs`).
  The existing `open_seals_every_unsealed_segment_but_the_last_and_unblocks_retention_gc` was
  strengthened to assert the GC'd segment is gone from `read_dir`.
- **Integration defect found and fixed by the orchestrator.** B4 introduced
  `CdcLogInner::appends_blocked` to separate "degraded" from "refuses appends", correctly
  reasoning that a *permanent* open-path gap must not wedge the database read-only. But
  `mark_degraded_locked` still set `appends_blocked = true` unconditionally, so B2's
  projection-failure path blocked appends even for a **permanently skipped** frame — after which
  every commit for the rest of the session would report `CommittedWithDegradedCdc` while
  protecting nothing (later frames were already appended past that gap). Replaced with an
  explicit `CdcLog::mark_degraded_with_blocking(d, block_appends)`; `mark_degraded` keeps the
  blocking default, and the projection loop passes `block_appends = retryable`. The invariant is
  now stated once, where it belongs: **block live appends exactly when the frames behind the gap
  are still in `wal.log` and a reopen is expected to re-project them** — true for every
  mid-session failure and for a retryable projection stop, false for an acknowledged
  unrecoverable gap.
- **Evidence on the integrated tree:** build 0 with no warnings; clippy exactly the 8 baseline
  kinds; `cargo test --locked --all-targets` **496 passed / 0 failed** (487 + 9 new);
  `cargo test --locked --release --test concurrency_tests` **8 passed / 0 failed**; fmt 118.
- **Plan deviations to record:** `load_manifest` returns `ManifestLoad` instead of
  `CdcManifest` (new public enum `cdc::manifest::ManifestLoad`); new public
  `cdc::segment::segment_has_no_valid_frame`; new public
  `CdcLog::mark_degraded_with_blocking`; `CdcLog::open` now returns `Ok` + a recorded
  degradation in cases that previously returned `Err`; after a segment-scan rebuild durable CDC
  slots are gone (`CdcSlotNotFound` on a previously created slot) and
  `min_available_commit_ts` is seeded from the oldest surviving frame, which can turn a read of
  pruned history into `CdcSlotExpired` rather than an empty result.

### B5 — Gap-free slot guarantee — **VERIFIED** (F-004 High)

- **Changed:** `src/db.rs` only.
- **Root cause (independently confirmed).** `record_cdc` is decided in `TxnState::commit`
  *before* Stage 1 and acted on in Stage 3, both under `commit_ddl_gate.read()`.
  `create_cdc_slot_with_snapshot` also took that gate for **read**, so it excluded nothing: a
  transaction that had already reserved `commit_ts` and decided "no CDC frame" (reachable only at
  `cdc.enabled = false`, where `should_record()` is not unconditionally true) could publish
  *after* the slot had been pinned at the lower `published_commit_ts` — absent from the
  consumer's snapshot and absent from its tail, i.e. permanently lost.
- **Fix.** `create_cdc_slot_with_snapshot` now takes `commit_ddl_gate.write()`, the repo's
  existing drain primitive (its doc comment already states it is "held by DDL and view
  registration/drop to drain in-flight commits cleanly" — this is the third such caller, and the
  reason DDL and view registration were never exposed to F-004). That makes the two cases
  exhaustive: a commit either publishes before the snapshot is taken (so the snapshot contains
  it) or decides `record_cdc` after the slot exists (so `should_record()` is true and it emits a
  frame). The audit's suggested "decide `record_cdc` inside Stage 1 under `commit_assign_lock`"
  was rejected as insufficient — the assign lock is released before Stage 2, so a transaction
  that had already reserved its `commit_ts` would still slip past slot creation; draining to the
  *publish* point is what the invariant actually needs, and `commit_ddl_gate` is already held
  across exactly that span.
- **Same root cause, also fixed:** `Database::create_cdc_slot` (explicit `from_commit_ts`) held
  no gates at all, so an in-flight non-recording commit could publish a `commit_ts` *after* the
  slot existed and emit no frame — an undetectable hole mid-stream. It now takes the same
  `checkpoint_gate.read()` + `commit_ddl_gate.write()` pair, so after it returns every
  not-yet-decided commit records. (Residual, inherent to `cdc.enabled = false` and documented in
  code: a slot created with a `from_commit_ts` *below* the watermark observed at creation cannot
  be served transactions that committed while recording was off; that is not a race.)
- **Lock ordering checked:** `checkpoint_gate` → `commit_ddl_gate` → `commit_assign_lock` →
  `commit_publish_state` is the order at all 20 acquisition sites in `src/db.rs`, and both new
  acquisitions follow it. The parked commit needs nothing the slot creator holds, so the
  write-lock request cannot deadlock. No internal caller of either slot API holds those gates
  (grep: only `src/db.rs` definitions plus `tests/cdc_tests.rs:646,717,774`).
- **New test scaffolding:** `Database::test_before_publish_hook`
  (`#[cfg(test)]`, `Box<dyn FnOnce(u64) + Send>`, one-shot), fired in `execute_commit_stages`
  once Stage 2's durable sync has succeeded and before `finish_ok` publishes anything. Follows
  the existing `test_before_cdc_append_hook` / `test_apply_views_hook` idiom and compiles out of
  non-test builds. It is what makes the F-004 window reachable deterministically: it parks a
  thread with a `commit_ts` reserved, durable, unpublished and `commit_ddl_gate.read()` held.
- **Regression test:** `slot_creation_drains_commits_that_already_decided_not_to_record_cdc`
  (`src/db.rs mod tests`; must live there because the hook is a private `#[cfg(test)]` field).
  Asserts the full R41 property — `snapshot {A,B} + slot tail {C} == final state {A,B,C}`, zero
  gaps and zero duplicates. Confirmed **red pre-fix** with only the `read()`/`write()` change
  reverted, failing on the data-loss assertion itself:
  `commit 2 recorded no CDC frame, so losing it from the snapshot (slot acked at 1) loses it
  from the consumer entirely`. Green post-fix.
  - **Test-design note:** a first draft asserted only that slot creation *blocks*. Removing that
    assertion showed the test then passed pre-fix as well — the consumer thread had not yet
    reached `txn_mgr.begin()` when the writer was released, so the window was racy rather than
    deterministic. The test was restructured to give slot creation a bounded 300 ms chance to
    finish while the writer is parked, release the writer only afterwards, and then assert the
    *data* property; the blocking assertion is kept as a secondary mechanism check. Both now
    fail pre-fix.
- **Integration defect found and fixed by the orchestrator:** the new test introduced one new
  `cargo fmt` `Diff in` location (`src/db.rs:5202`, a 92-column call chain exceeding rustfmt's
  default `fn_call_width`), which would have regressed the batch gate. Hand-wrapped to rustfmt's
  own output; the count is back at 118.
- **Evidence on the integrated tree:** `cargo build --locked --all-targets` 0 with no warnings;
  `cargo clippy --locked --all-targets` 0 with 6 distinct pre-existing lint kinds
  (`let_and_return`, `manual_is_multiple_of`, `manual_range_contains`, `map_entry`,
  `needless_range_loop`, `type_complexity`) and no new kind; `cargo test --locked --lib`
  **300 passed / 0 failed** (299 + 1 new); `--test cdc_tests` 15/0; `--test recovery_tests`
  17/0; `--test group_commit_tests` 9/0; `cargo test --locked --release --test
  concurrency_tests` **8 passed / 0 failed** (required by `AGENTS.md` for a locking change);
  `cargo fmt --all -- --check` 118 `Diff in` locations (no new location).
- **Plan deviation to record:** `Database::create_cdc_slot` and
  `create_cdc_slot_with_snapshot` now block for the duration of in-flight commits (bounded by
  one commit's Stage 2 fsync) and briefly stall new commits, exactly as `create_table` /
  view registration already do. Slot creation is an administrative operation, so this is the
  intended trade-off; it is documented on both functions.

### B6 — Recovery chunk buffering predicate — **VERIFIED** (F-009 High, missing req R44)

- **Changed:** `src/wal/recovery.rs`, `src/db.rs` (one call site), `tests/recovery_tests.rs`.
- **Root cause (confirmed).** The analysis pass `clone()`d **every** `LogicalDeltaChunk` payload
  in the whole log into `raw_delta_chunks` with no predicate at all; filtering happened only
  later, at projection time in `db.rs`. Since `checkpoint()` truncates `wal.log` only when no
  transaction is active, chunks accumulate across checkpoints, so recovery memory tracked total
  WAL size rather than the unprojected tail. `RecoveryResult::cdc_flushed_commit_ts` had no
  reader anywhere in `src/`.
- **Fix.** `recover()` takes a new `cdc_projected_through: u64`, passed the live
  `CdcLog::last_commit_ts()` (see the §3.3 deviation for why the persisted value would be
  unsafe). The analysis pass now records only chunk *locations* —
  `chunk_frames: HashMap<TxnId, Vec<(u32, bool, usize)>>` and `recovered_ddls: Vec<(u64, usize)>`
  — because a chunk's owning `commit_ts` is not known until the scan reaches its `TxnCommit`
  record. The assembly pass then **moves** (`std::mem::take`) a payload out of its WAL frame
  exactly when `commit_ts > cdc_projected_through`. Net effect: zero payload clones (previously
  every chunk was cloned), and the materialised set is byte-for-byte what the projection loop
  would have kept.
- **Two properties deliberately preserved while narrowing memory:**
  1. **Corruption detection is not narrowed.** Chunk-sequence contiguity and the
     "missing final chunk" check still run for *every* committed transaction, including
     already-projected ones — only the payload move is conditional. Both `CorruptWal` errors are
     byte-identical.
  2. **The hostile case is free.** Chunks belonging to a never-committed transaction are still
     discarded by the `RecoveredTxnStatus::Committed` guard, so no payload is ever materialised
     for them — 100k chunks for a phantom txn now cost 16 bytes each in `chunk_frames` instead
     of their full payloads.
- **Soundness of moving rather than cloning:** no later recovery pass reads
  `LogicalDeltaChunk` or `LogicalDdl` — the redo loops match neither variant (verified by
  grep: those variants appear only in the analysis/assembly section of `recovery.rs`).
- **Integration defect found and fixed by the orchestrator:** the move needed `&mut frames`, but
  `restore_meta` held a `&[u8]` borrowed from `frames` until the page-0 restore write ~500 lines
  below, so the borrow checker rejected it. `restore_meta` now owns the image
  (`Some(image.to_vec())`) — one page, and only on the checkpoint-restore path — which is a far
  better trade than cloning the whole logical tail.
- **`cdc_flushed_commit_ts` disposition** (the audit offered "consume it or document
  `cdc_last_ts` as the authority"): the field is **kept and documented** as diagnostic-only, with
  the reason it must never become a projection/buffering predicate spelled out on the field and
  on `recover()`. That documentation is the actual guard against someone re-introducing the
  F-026 regression; deleting the field would have removed the place to put it.
- **Regression tests added** (both confirmed red pre-fix by reverting only the predicate):
  1. `recovery_does_not_materialise_cdc_chunks_already_in_the_cdc_log`
     (`tests/recovery_tests.rs`) — asserts via `WalManager::inspect_file` that all 8 logical
     chunks are **still in `wal.log`**, then that `last_recovery().recovered_cdc_frames` is
     **empty**, then that the CDC stream still delivers all 9 frames. Pre-fix: `left: 9,
     right: 0`.
  2. `recovery_still_materialises_the_cdc_frames_the_log_is_missing` (`src/db.rs mod tests`,
     because it needs the private `test_before_cdc_append_hook`) — the **over-drop guard**, and
     the test that protects B2/B4's refill contract. A commit whose Stage 3 append is skipped
     (`Ok(false)`, i.e. a crash between the WAL fsync and the `.clog` append) must still be
     materialised, while the already-projected frame must not. Asserts the exact materialised
     `commit_ts` list. Pre-fix: `left: [1, 2, 3], right: [3]`.
- **Evidence on the integrated tree:** `cargo build --locked --all-targets` 0 with no warnings;
  `cargo clippy --locked --all-targets` 0 with the same 6 pre-existing lint kinds and no new
  kind; `cargo test --locked --all-targets` **499 passed / 0 failed** across 23 binaries
  (497 + 2 new — orchestrator re-summed this directly; the verification subagent's first
  report of "390 passed" was a mis-sum of the per-binary lines and was discarded);
  `cargo test --locked --release --test concurrency_tests` **8 passed / 0 failed**;
  `cargo fmt --all -- --check` **117** `Diff in` locations.
- **fmt accounting:** 117 is one *fewer* than the running 118. One new location introduced by
  the new integration test was hand-wrapped to rustfmt's own output, and one pre-existing
  mis-formatted location disappeared inside the assembly loop that had to be rewritten (the
  same effect B2 recorded). Verified the strict way rather than by arithmetic: every surviving
  location in all three touched files (`src/wal/recovery.rs:39,694`,
  `tests/recovery_tests.rs:62,86,103,110,151,158`, and `src/db.rs`'s unchanged 10) sits in
  pre-existing code outside this patch.
- **Plan deviations to record:** `pub fn recover` gains a third parameter (public API change;
  single caller in `src/db.rs`). `RecoveryResult::recovered_cdc_frames` is now documented as
  holding only frames above the floor, so a consumer that expected the full log's frames would
  see fewer — there is no such consumer in-tree.
- **Newly discovered, deferred:** **F-043** — `read_all_frames` reads the entire `wal.log` into
  memory via `std::fs::read` before decoding, so recovery peak RSS stays proportional to total
  WAL size regardless of this fix. The audit's suggested test ("asserting bounded peak RSS")
  therefore cannot pass without streaming WAL decode, which is an architectural change well
  outside this finding. F-009's stated defect — the *duplicate* buffering in
  `raw_delta_chunks` — is fully fixed; the residual is recorded honestly rather than papered
  over.

### B7 — Reader progress guards — **VERIFIED** (F-012)

- **Changed:** `src/cdc/reader.rs`, `src/cdc/log.rs` (two `#[cfg(test)]` helpers + 2 tests).
- **Key fact established before designing the fix** (it decides `Err` vs `Ok(None)`):
  `CdcLog::append_locked` updates the segment meta (`min`/`max_commit_ts`, `data_end_offset`,
  `byte_len`, `frame_count`) **and** `guard.last_commit_ts` under the *same* `inner` mutex,
  before `notify_all()`. There is therefore **no** legitimate transient window in which the
  watermark promises a frame the manifest does not yet describe, so any observed divergence is
  real corruption. Both guards return `Err(Error::CdcCorrupt)`; returning `Ok(None)` (the
  audit's other option) would present a stream gap to every caller as "caught up", which is the
  exact failure mode B2/B3/B4 exist to eliminate.
- **Guard A — `next_raw_frame` no longer re-opens one segment forever.** A `drained_seg_id:
  Option<u64>` records the segment this *call* already opened and drained without a frame; a
  re-selection returns `CdcCorrupt` naming the seg id, its claimed `max_commit_ts` and the target
  `commit_ts`. A single slot suffices (not a set) because with `next_commit_ts` fixed
  `segment_for_commit_ts` is a pure function of the manifest and keeps returning the same first
  match. It is set only on the *sealed*-segment exit path — deliberately **not** on the
  GC'd-segment path, where the meta is gone from the manifest and so cannot be re-selected.
  This was the worse of the two defects: it hung even the **non-blocking** `next_batch()`.
- **Guard B — `next_batch_blocking` no longer spins.** The watermark is sampled, compared after
  a `woke == true` wait, and `CdcCorrupt` returned when it has not moved *and* still promises a
  frame at or after the position `next_batch()` just failed to read. The existing `!woke` /
  `is_closed` / deadline branches are untouched, so every legitimate "caught up" / "timed out" /
  "log closed" path still returns `Ok(None)`.
- **Deviation from the orchestrator's own directive, raised by the implementer and accepted.**
  The directive said to sample the watermark *before the wait*; the implementation samples it
  **before `next_batch()`**. Sampling after the read opens a false-positive window: an append
  landing between `next_batch()` returning `None` and the sample would leave the watermark
  unchanged across the wait while the frame sits there readable, and the guard would report
  corruption on a perfectly normal interleaving. Sampling earlier turns that case into
  `watermark_after > watermark_before`, which simply loops and reads it. `next_commit_ts` is
  still compared *after* `next_batch()`, because it legitimately advances past frames the table
  filter excluded. Residual (accepted): under a continuous append stream a real divergence is
  not flagged on the spot, because the watermark keeps moving; Guard A catches the sealed-segment
  case directly, and Guard B fires as soon as appends pause.
- **New test scaffolding:** `#[cfg(test)] CdcLog::test_set_last_commit_ts` and
  `test_set_segment_max_commit_ts`, each documented as simulating the in-memory manifest/file
  divergence a failed `SegmentWriter` write (F-005) or a failed `seal_and_sync` (F-013) leaves
  behind — which is the faithful model, since F-012's exposure is in-memory, not on-disk.
  Plus a shared `open_log_with_one_sealed_segment` fixture that writes two unsealed segments and
  lets B3's `CdcLog::open` really seal the first (index + footer), rather than hand-faking one.
- **Regression tests** (`src/cdc/log.rs mod tests`, where the helpers are reachable):
  `a_segment_overstating_its_max_commit_ts_fails_instead_of_reopening_forever` and
  `an_overstated_watermark_fails_instead_of_spinning_until_the_timeout`. Because both defects
  **hang** rather than fail, each runs the call on a worker thread and asserts via
  `recv_timeout(5s)` that it *returns*, so a pre-fix run fails cleanly on the timeout assertion
  instead of wedging the suite. Confirmed red with each guard individually reverted:
  Guard A — `next_batch must return instead of re-opening segment 1 forever: Timeout` (hung the
  full 5 s); Guard B — `expected CdcCorrupt, got Ok(None)`, taking 0.21 s versus 0.00 s post-fix,
  which is the direct measurement that it had burned the entire 200 ms timeout spinning.
- **Evidence on the integrated tree:** `cargo build --locked --all-targets` 0 with no warnings;
  `cargo clippy --locked --all-targets` 0 with the same 6 pre-existing lint kinds and no new
  kind; `cargo test --locked --all-targets` **501 passed / 0 failed** across 23 binaries
  (499 + 2 new); `cargo test --locked --release --test concurrency_tests` **8 passed / 0
  failed**; `cargo fmt --all -- --check` **117** `Diff in` locations (one introduced by the new
  test was hand-wrapped to rustfmt's own output); `git status --short` shows only the expected
  files, with `src/cdc/reader.rs` newly modified.
- **Plan deviation to record:** `CdcReader::next_batch` and `next_batch_blocking` can now return
  `Error::CdcCorrupt` where they previously returned `Ok(None)` or hung. A consumer treating
  `Ok(None)` as the only non-fatal outcome now sees an error on a corrupt log — which is the
  point, but it is an observable API behaviour change.

### B8 — Vacuous test repair — **VERIFIED** (F-007, F-008) · milestone **M2** reached

Last Tier-1 batch. Both findings are test-quality defects where the existing assertions could
not fail for the reason the test existed; F-008 also had a real source defect behind it.

- **Changed:** `tests/cdc_tests.rs`, `src/cdc/log.rs`, `src/cdc/mod.rs`.
- **F-007 — chunking is now actually asserted.** `unpack_frame_entries` *coalesces* consecutive
  same-`(table_id, schema_version)` chunks, so `entries.len() == 1` + row count + weight sum hold
  identically for 1 chunk and for 11. The test now uses the plan's numbers
  (`TOTAL_ROWS = 15_000`, `wal_chunk_rows = 4096`) and asserts on the **WAL records** via
  `WalManager::inspect_file`: exactly 4 `LogicalDeltaChunk` frames, `seq` contiguous `0..4`,
  `is_last` set only on the last, and each chunk independently decoded with `decode_cdc_entry` to
  pin the exact row split `[4096, 4096, 4096, 2712]` with no trailing bytes. All the original
  coalescing assertions are kept — they are correct, just insufficient.
  - `wal_chunk_bytes` is pinned to `MAX_FRAME_PAYLOAD_LEN` in that test's config, with a comment,
    so B2's byte bound cannot bind first and make the chunk-count assertion hostage to an
    unrelated default.
- **F-007 — the "survives crash recovery" half was vacuous for a second reason, introduced by our
  own B6.** It did a clean `drop` + reopen; after B6 recovery materialises a frame only when its
  `commit_ts` exceeds the reopened `CdcLog`'s watermark, so a clean reopen materialises **zero**
  frames and the chunk-reassembly path in `recover()` never ran. The test now deletes `cdc/`
  before reopening, which is what forces the `wal.log` logical tail to be re-projected, and
  asserts `last_recovery().recovered_cdc_frames` holds a `Txn` frame with exactly 4 chunks, that
  the log is not degraded, and (original assertion kept) that the delivered delta still equals
  `snapshot_table_zset`. This is a batch-interaction catch: B6 silently hollowed out an existing
  test, and B8 restored its teeth.
- **F-008 — source defect fixed first.** Four identical loops in `src/cdc/log.rs` discarded the
  `remove_file` result and then incremented `segments_gc_deleted` unconditionally, so the counter
  claimed progress even when every unlink failed and the bytes were still on disk. All four now
  call one `unlink_gc_segments_locked` helper that increments `segments_gc_deleted` only when the
  file actually left the filesystem (`ErrorKind::NotFound` counts as success — absent from disk
  *is* the intended end state) and counts anything else in a new
  `CdcStats::segments_gc_unlink_failures`. The helper is deliberately infallible and documents
  why: the manifest is already persisted without those segments, so the log stays consistent and
  a failed unlink leaks bytes rather than corrupting anything — but it must be *visible*, because
  a non-zero value means retention is not being enforced on disk. The unrelated orphan-sweep
  `remove_file` in `CdcLog::open` (B4's) was correctly left alone.
- **F-008 — test now asserts the filesystem.** A new `on_disk_segments()` helper snapshots the
  `seg_*.clog` set from `read_dir`. The test asserts: the on-disk set matches
  `cdc_stats().segments` at four points; `ack_cdc_slot` really *unlinked* named files (and each
  is `!exists()`); `segments_gc_deleted` advances by exactly the number of files that left disk;
  `max_retention_bytes` eviction really unlinks too; and `segments_gc_unlink_failures == 0` at the
  end. The half-tested "GC is decoupled from VACUUM" claim is completed: immediately after
  `vacuum`, `cdc_stats().segments`, `segments_gc_deleted` **and** the on-disk set must all be
  unchanged — previously only the B+ tree side was checked.
- **Implementer self-correction accepted:** two first-draft assertions were wrong because
  `segments_gc_deleted` is cumulative and the retention cap already evicts ~3 segments during the
  40-commit write loop. They were changed to compare against the pre-vacuum counter value and to
  assert the counter *delta*, rather than absolute `0`. No pre-existing assertion was touched.
- **Orchestrator review fix:** a local named `txn_frame_rows` actually held chunk *counts*;
  renamed `txn_frame_chunk_counts`.
- **Vacuity proofs (the point of this batch) — both recorded:**
  - F-007: with row chunking neutered in `prepare_commit_deltas` (`chunk_rows = usize::MAX`), the
    new test fails `15000 rows at wal_chunk_rows=4096 must split into 4 LogicalDeltaChunk records
    — left: 1, right: 4`, while **the original assertions passed unchanged** (1 passed / 0 failed)
    against that same neutered source. The chunk-splitting loop could be deleted and the old test
    noticed nothing.
  - F-008: with the helper reverted to the unconditional increment and the unlink forced to fail,
    the new test fails `cdc_stats().segments must match the files on disk — left: 13, right: 10`,
    while the **original** assertions (`segments < before`, `segments_gc_deleted > 0`) passed and
    a probe showed `segments_gc_deleted=12 but 13 seg files remain on disk (manifest claims 1)` —
    twelve reported deletions, zero bytes reclaimed.
- **Evidence on the integrated tree (also milestone M2):** `cargo build --locked --all-targets` 0
  with no warnings; `cargo clippy --locked --all-targets` 0 with the same 6 pre-existing lint
  kinds; `cargo test --locked --all-targets` **501 passed / 0 failed** across 23 binaries
  (unchanged, because both findings strengthened *existing* tests rather than adding new ones);
  `cargo test --locked --release --test concurrency_tests` **8 passed / 0 failed**;
  `cargo fmt --all -- --check` **117**; `git status --short` shows only the expected 16 modified
  files plus this state document.
- **Plan deviation to record:** `CdcStats` gains a third public field
  (`segments_gc_unlink_failures`) on top of B2's two, so exhaustive `CdcStats` literals are a
  breaking change; the only in-tree construction site is `CdcLog::stats`.

### B9 — Decoder allocation + arithmetic hardening — **VERIFIED** (F-011, F-032)

First Tier-2 batch. Both findings are "the bound check must not depend on a checksum holding".

- **Changed:** `src/cdc/segment.rs` (F-032), `src/cdc/codec.rs`, `src/cdc/manifest.rs`,
  `src/page/meta.rs` (F-011).

**F-032 — checked sealed-footer arithmetic** (orchestrator, direct).
- Three unchecked `u64` additions on values read straight off disk, all now `checked_*`:
  `verify_sealed_trailer`'s `file_len < index_offset + 8 + FOOTER_LEN`, `SegmentReader::open`'s
  identical bound, and the sparse-index length `index_offset + 8 + count*16 + FOOTER_LEN`.
  Overflow panics in debug — where `CdcCorrupt` is the required outcome — and wraps in release.
  The audit noted `verify_sealed_trailer` already used `checked_add` for the *same* computation
  one line later, so this was an internal inconsistency.
- **Additional hazard found while fixing it (not in the audit):** a wrapped sparse-index sum could
  equal `file_len` and let a crafted `count` through to `vec![0u8; count * 16]` — a 64 GiB
  allocation, i.e. an F-011-class abort reachable *through* F-032. Fully checked arithmetic closes
  both. Recorded in a code comment at the site.
- **Regression test:** `a_sealed_footer_with_an_overflowing_index_offset_is_corrupt_not_a_panic`
  (`src/cdc/segment.rs mod tests`) writes a real sealed segment, rewrites the footer's
  `index_offset` to each of three overflow-triggering values **and re-stamps the footer CRC** so
  the crafted value actually reaches the arithmetic, then asserts `CdcCorrupt`. It also gives
  `sanitize_active_segment` its own copy of the file (it rewrites what it reads) and asserts the
  crafted trailer is not accepted as sealed. Confirmed red pre-fix: `panicked at
  src/cdc/segment.rs:697: attempt to add with overflow`.

**F-011 — untrusted counts bounded before allocating** (delegated).
- Every count is now rejected when `count > remaining / min_elem_bytes` *before* reserving,
  following the existing `src/wal/record.rs` idiom, using each decoder's own error type
  (`InvalidSchema` in `codec.rs`, `CdcCorrupt` in `manifest.rs`, `CorruptPage` /
  `InvalidSchema` in `meta.rs`). Per-element minimums, each derived from the encoder and
  documented at the constant: `col_count` 1 B (u8 type tag); weights `row_count` 8 B;
  `read_offsets` 4 B; frame entry count 6 B (`MIN_CDC_ENTRY_ENCODED_LEN`, the
  `Ddl(DropTable)` variant); `seg_count` 45 B (`ENCODED_SEGMENT_META_LEN`, a *fixed* size so the
  bound is exact, not merely a lower bound); `slot_count` 13 B; table-filter and view
  `src_count` 4 B; catalog `tables`/`indexes`/`views` 30/20/25 B.
- **Audit correction:** the report states 49 B per segment meta; the real encoder emits
  **45** B (5×u64 + u32 + u8). The implemented constant uses the real figure.
- **Scope judgement accepted:** the per-type `vals` vectors and the
  `StringViewBuilder`/`BinaryViewBuilder` calls were left unbounded because each is preceded by a
  `read_slice`/`read_offsets` that fails first — a check there would be dead code. Noted in a
  comment at the `col_count` bound rather than silently skipped. `row_count` has no single early
  bound because a zero-column batch imposes no per-row payload cost, so it is bounded at the one
  site that allocates before reading.
- **Regression tests (7 new):** one crafted-input test per decoder family plus a positive
  round-trip test per family proving the new bound does not reject legitimate data. Every crafted
  input carries a **correct checksum** (payload CRC for `ColumnarBlock`, body CRC for the
  manifest, re-stamped page checksum for the catalog page), so each reaches the allocation the
  way a real crafted file would rather than stopping at the CRC gate — which was the explicit
  requirement, since a test that stops at the checksum proves nothing.
- **Pre-fix failure modes (recorded because they are the severity evidence):** removing the bound
  individually, `unpack_frame_entries` → `memory allocation of 618475290480 bytes failed` →
  **SIGABRT**; `CdcManifest::decode` → 206 GB request → **SIGABRT**; `CatalogData::read_from` →
  309 GB request → **SIGABRT**. These confirm the audit's "aborts the process rather than
  returning an error". The `col_count` site did **not** abort — `DataType` is 1 byte, so the
  4 GiB request succeeded and decoding then failed with `unexpected EOF reading u8`; its test
  still goes red, on the wrong-error assertion. So the 1-byte-element site was the least
  dangerous of the set.

- **Orchestrator review note — the implementer corrected the orchestrator's own code.** The F-032
  fix as first written introduced a **new** clippy kind, `nonminimal_bool`
  (`!index_min_end.is_some_and(|end| end <= file_len)`), which would have failed this batch's
  "no new lint kind" gate. It was replaced with clippy's own mechanical suggestion,
  `index_min_end.is_none_or(|end| end > file_len)` — semantically identical, and short enough to
  fit one line, which also cleared a fmt location. Reviewed and accepted.
- **Evidence on the integrated tree:** `cargo build --locked --all-targets` 0 with no warnings;
  `cargo clippy --locked --all-targets` 0 with exactly the 6 pre-existing lint kinds and no new
  kind; `cargo test --locked --all-targets` **509 passed / 0 failed** across 23 binaries
  (501 + 1 F-032 + 7 F-011); `cargo test --locked --release --test concurrency_tests`
  **8 passed / 0 failed**; `cargo fmt --all -- --check` **117**; `git status --short` shows only
  expected files (`src/cdc/codec.rs` newly modified).
- **Plan deviations to record:** new private consts in three modules; `CdcManifest::decode`,
  `CatalogData::read_from`, `ViewCatalogEntry::decode`, `unpack_frame_entries` and
  `SegmentReader::open` now reject inputs they previously tried to allocate for — all of which
  were already unreachable without a crafted file or CRC collision.
- **Explicitly left for its own batch:** `CdcManifest::decode`'s `corrupt` closure still reports
  `offset: 0` for every error because it captures `cur` by copy — that is **F-033** (B15).

### B10 — GC correctness & retention policy — **VERIFIED** (F-014, F-022, F-038)

Shared root area: CDC segment GC. **Contains the one deliberate policy change in this
remediation** (F-022) — call it out in the final report.

- **Changed:** `src/cdc/log.rs`, `src/cdc/mod.rs`, `tests/cdc_tests.rs`.

**F-014 — GC is transactional (persist, then commit).**
- New `GcPlan { manifest, to_unlink }`. `plan_gc(candidate_manifest, view_watermarks)` mutates
  **nothing** live; `commit_gc_plan_locked` persists the candidate and only then assigns it to
  `guard.manifest` and unlinks. On failure `guard.manifest` is exactly what it was and nothing is
  unlinked, so the log keeps serving data that is still on disk. All four call sites collapsed to
  two uniform lines.
- **Deliberately not rolled back** (documented on `plan_gc`): `rotate_active_segment_locked` /
  `open_new_active_segment_locked` have already created a segment file and installed a writer by
  the time GC runs, so their manifest changes are carried *into* the candidate — a manifest
  restore cannot undo their filesystem side effects. Strictly scoped to GC's own mutations, as
  the finding specifies.
- **Scope extension by the implementer, reviewed and ACCEPTED:** `ack_slot`, `drop_slot` and
  `create_slot_acked` now stage their *slot* mutations on the candidate too. Same root cause
  (mutate-before-persist), no pre-write filesystem side effects, and it closes a real adjacent
  hole — an in-memory-only ack is lost on reopen and re-delivers already-acked batches, which
  violates the slot's zero-duplicates promise. **Checked against B5 (F-004):** the new slot still
  becomes visible in `guard.manifest.slots` (so `should_record()` flips true) before
  `create_cdc_slot_with_snapshot` releases `commit_ddl_gate.write()`, so the gap-free invariant
  holds; and `create_slot_acked` correctly runs **no** GC, since creating a slot only ever adds a
  pin. `ack_slot` computes GC against a candidate that already contains the new ack, so the
  eviction an ack authorises can never outlive the ack itself.
- **Fault injection:** `#[cfg(test)] test_fail_next_manifest_write(err)` behind a new
  `write_manifest_checked` wrapper, following the existing one-shot hook idiom.

**F-022 — POLICY CHANGE: unpinned sealed history is reclaimed eagerly.**
- Phase 1 is now unconditional: `pinned_commit_ts(..).unwrap_or(manifest.flushed_commit_ts)`.
  Previously `None` (no slots **and** no view watermarks) skipped phase 1 entirely, so with
  `CdcConfig::enabled` defaulting to `true` *every* database retained sealed segments up to the
  4 GiB `max_retention_bytes` cap even though nothing read them.
- **The trade-off, stated plainly** (documented at `pinned_commit_ts` and on
  `CdcConfig::enabled`): with CDC enabled and no durable slot and no subscribed view, sealed
  history is reclaimed as soon as it is flushed, so **a consumer that needs history must create a
  durable slot** — which is exactly what slots are for. An ad-hoc `CdcReader`
  (`open_cdc_reader`) pins nothing; that is pre-existing behaviour, since phase-2 retention
  eviction already ignored ad-hoc readers. Steady-state footprint is now ~one active segment
  rather than the cap, and `max_retention_bytes` is documented as a backstop against a lagging
  consumer rather than the expected footprint.
- Verified the active (unsealed) segment is still never evicted: phase 1 only removes `sealed`
  segments and phase 2's explicit guard is untouched.
- `CdcStats::min_pinned_commit_ts` is now `Option<u64>` (`None` = nothing pins the log) instead of
  a misleading `0`, which read as "pinned at commit 0". `CdcStats` stays `Copy`. The field had no
  readers outside its declaration and `stats()` (grepped `src/`, `tests/`, `src/bin/`).

**F-038 — `min_available_commit_ts` now means what it says.**
- `append_locked` sets it to `commit_ts` when it is still `0` (fires once; `commit_ts >= 1`), and
  `CdcLog::open` seeds it from the oldest frame-bearing segment when still `0`. A database whose
  earlier runs had CDC disabled therefore reports `CdcSlotExpired { min_available_ts: <first
  recorded ts> }` for `create_cdc_slot(name, 1, ..)` instead of handing out a silently incomplete
  stream.
- Complements rather than fights B4's `rebuild_manifest_from_segments`, which only sets the floor
  when it can *prove* pruning (`seg_id > 1`); noted in a comment.
- The existing `min_avail > 0 && target < min_avail` guards were left alone and still read
  correctly — `0` remains the "log serves nothing yet" sentinel, and a log whose history genuinely
  starts at 1 still accepts a reader/slot at 1 (`1 < 1` is false).

**Existing test modified (exactly one, justified by the specified policy change).**
`cdc_history_fixture` (`tests/cdc_tests.rs`) gained one line:
`db.create_cdc_slot("history_pin", 1, ..)` before its writes. The fixture's premise is "CDC
history that lives only in `cdc/`", and under F-022's policy retaining sealed history *requires* a
durable slot — without one the fixture's own `checkpoint()` now reclaims it and its three
F-006/F-026 tests failed with `CdcSlotExpired { min_available_ts: 10 }`. **No assertion was
changed or weakened** — verified independently by the orchestrator: the entire accumulated diff of
`tests/cdc_tests.rs` removes only 6 content lines, all from B8's F-007 rewrite (a config value, a
const, two comments) plus two import lines, and **zero** `assert`/`expect` lines anywhere.

- **Regression tests added (3)**, each confirmed red with only its own fix reverted:
  - F-014 — `a failed manifest write must not evict a segment in memory — left: 1, right: 2`.
  - F-022 — `an unpinned log must not accumulate: retained 14980 bytes in 40 segments`.
  - F-038 — `the first frame ever recorded is the floor — left: 0, right: 9`.
  The F-022 test also asserts `stats().min_pinned_commit_ts` is `None` with no consumers and
  `Some(acked)` once a slot exists.
- **Evidence on the integrated tree:** build 0 with no warnings; clippy exactly the 6 pre-existing
  kinds; `cargo test --locked --all-targets` **512 passed / 0 failed** across 23 binaries
  (509 + 3 new); release `concurrency_tests` **8/0**; `cargo fmt --all -- --check` **117** (7 new
  locations in the new code were hand-wrapped to rustfmt's own output); `git status` shows only
  the expected 17 modified files + this state doc.
- **Plan deviations to record:** `CdcStats::min_pinned_commit_ts` changes type from `u64` to
  `Option<u64>` (breaking); default GC behaviour changes for any database with CDC enabled and no
  consumer (F-022 policy); `create_cdc_slot(name, from_commit_ts, ..)` can now return
  `CdcSlotExpired` where it previously succeeded (F-038 — that *is* the fix).

### B11 — Codec invariants — **VERIFIED** (F-010, F-027, F-028, F-039)

- **Changed:** `src/cdc/codec.rs`, `tests/cdc_tests.rs`, `docs/STORAGE_FORMAT.md`.

**F-010 — CRC widened to cover the header; `.clog` wire-format change.**
- Per the pre-agreed §3.2 deviation the 24-byte layout **stays** (`payload_len` is genuinely
  needed — the decoder is a cursor over a multi-entry buffer) and the docs were corrected to the
  implementation instead. The security half is what was fixed: the CRC now covers
  `header[4..] || payload` via a shared `block_crc` helper + `BLOCK_CRC_HEADER_LEN`, so encoder
  and decoder cannot drift. The magic `[0..4]` is excluded deliberately (checked by direct
  comparison), commented at both sites.
- **Improvement beyond the finding:** the decoder now reads the 16 covered header bytes verbatim
  and verifies the CRC **before** interpreting any field. Previously `flags` was validated before
  the checksum had vouched for it. B9's allocation bounds still run, now after the CRC.
- `docs/STORAGE_FORMAT.md` §8.1 gained a `ColumnarBlock` subsection: the full 24-byte field
  table, the CRC coverage, why `payload_len` lives in the header, and a wire-format-change
  callout.

- **⚠ AUDIT PREMISE CORRECTED (record in the final report).** F-010 states that with a
  payload-only CRC "a flipped bit in `row_count`, `col_count`, `flags`, or `payload_len` passes
  validation undetected". **That is not true of this codec.** Every such flip is caught
  downstream anyway: a changed `row_count`/`col_count`/`payload_len` contradicts the payload
  geometry, and every `flags` bit is rejected as unknown or (post-F-039) reserved. The
  implementer probed for a surviving flip — including a zero-column block whose payload is empty
  regardless of `row_count` — and found none. So widening the CRC closes a **latent** gap, not an
  exploitable one; its real value is for the `.run`/`.spine` files this codec also serves, which
  have no outer frame CRC and whose future readers may not repeat those downstream checks. The
  bit-flip sweep test consequently passes both before and after the fix and is documented as a
  defence-in-depth guard against a future refactor removing one of the overlapping checks, not as
  a regression test.

- **⚠ ORCHESTRATOR CAUGHT A VACUOUS ASSERTION IN THE IMPLEMENTER'S OWN TEST.** The implementer
  reported `columnar_block_header_field_offsets_are_pinned` as the genuine red-pre-fix test.
  Independent verification (reverting `block_crc` to payload-only) showed **all 10 codec tests
  still passed** — because that test computed its expected CRC *through `block_crc` itself*, the
  very helper under test, so encoder and expectation moved together and the assertion said
  nothing about coverage. This is exactly the F-007/F-008 defect class this remediation exists to
  fix, appearing in a test written *during* the remediation. Fixed by computing the expectation
  from `crc32c` directly over `out[4..20] || payload`, plus an `assert_ne!` that the stored
  checksum is **not** the payload-only CRC. Re-verified: with `block_crc` reverted the test now
  fails with `assertion left == right failed: crc32c at [20..24] over the covered header ||
  payload`; source restored byte-identically (`diff -q`). **Lesson for the remaining batches:
  never route a test's expected value through the function under test.**

**F-027 — plan signature implemented.**
- `normalize_delta_to_schema(delta, recorded_schema, target_schema)` now matches
  `phase4a_plan.md:210` (comply with the plan rather than amend it). Validates delta arity
  against `recorded_schema`, then **name-and-type** equality on the shared prefix, then the
  delta's Arrow types against the recorded schema (so a mislabelled `schema_version` cannot slip
  past). O(1)-per-column default padding unchanged.
- Added an explicit error for a NOT NULL added column with no default and `row_count > 0`,
  instead of surfacing an opaque Arrow nullability error.
- Documented why there is deliberately **no** in-crate caller: the target schema is the
  consumer's choice and a `CdcReader` has no target. ("Never wired into the read path" is
  therefore intentional, not an oversight.)

**F-028 / F-039.**
- Zero-weight check mirrored into `encode_cdc_entry` (naming the offending row index) so a
  producer bug fails its own commit instead of writing a durable frame every reader rejects
  forever. The decode-side check is kept as defence in depth against a foreign producer.
- `FLAG_HAS_KEYS` is refused with a message distinct from the unknown-flag path; the constant and
  its reserved Phase 4B/5 purpose are documented.

**Existing tests/helpers modified (3, each justified, none weakened).**
1. `crafted_block` helper — updated to the new CRC coverage; without it B9's allocation-bound
   tests would stop at the checksum and no longer reach what they test.
2. `normalize_delta_pads_added_columns_with_defaults` — clones the v1 schema before mutating it
   to v2 so it can be passed as `recorded_schema`. Assertions unchanged.
3. `tests/cdc_tests.rs` `batches[0]` check — `assert!(matches!(..))` became a `match` that also
   binds the schema and asserts `schema.version == 1`. **Verified strictly stronger** by the
   orchestrator: the old form checked only `table_id`. It sources `recorded_schema` from the
   stream itself, which is the only option since the table has been dropped from the catalog.

- **Pre-fix failures observed:** F-010 — see the corrected account above; F-027 —
  `expected a renamed-prefix error, got Ok(..)` with the `id` column's data returned labelled
  `account`, exactly the silent relabelling the finding describes; F-028 — `expected encode to
  refuse a zero weight, got Ok(())`; F-039 — `expected the reserved flag to be refused, got
  Ok(ExecBatch { .. })`, i.e. decoded as keyless.
- **Evidence on the integrated tree:** build 0 with no warnings; clippy exactly the 6
  pre-existing kinds; `cargo test --locked --all-targets` **517 passed / 0 failed** across 23
  binaries (512 + 5 new); release `concurrency_tests` **8/0**; `cargo fmt --all -- --check`
  **117** with zero locations in `src/cdc/codec.rs`.
- **Plan deviations to record:** `normalize_delta_to_schema` is a breaking public signature
  change (3 args); `ColumnarBlock`'s CRC covers more bytes, so **any `.clog` written by an
  earlier build fails its checksum** — consistent with B1 already invalidating pre-existing
  databases, and Phase 4A is pre-release.
- **Owner follow-ups (documents remediation deliberately did not rewrite):**
  `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md` still documents the 20-byte
  `ColumnarBlock` header with the CRC at `[16..20]`, and the 3-arg
  `normalize_delta_to_schema` signature is now satisfied; `specs/vectorized_optimizer_dbsp_spine_spec.md:114`
  still documents `file_magic = "PAXDB001"` (from B1). Both are requirements documents, so they
  were not silently edited.

---

## 7. Progress marker — resume here

The tree is clean, fully verified, and every batch attempted is complete — there is no
half-finished item.

**Completed and VERIFIED:** B1 (F-003, F-019), B2 (F-001, F-020), B3 (F-002, F-005, F-013,
F-016), B4 (F-006, F-026), B5 (F-004), B6 (F-009), B7 (F-012), B8 (F-007, F-008) — **ALL of
Tier 1** — plus B9 (F-011, F-032), B10 (F-014, F-022, F-038) and B11 (F-010, F-027, F-028, F-039).
**24 of 42 findings** closed: the single Critical and all 9
High findings. Milestones **M1 and M2 both passed**.

**Still PENDING:** B12–B17 (18 findings, all Tier 2 / Medium-Low, plus newly discovered F-043
deferred). Next item is **B12 — F-015** (`pending_deltas` gating and cap; its B5 dependency is
VERIFIED). Remaining after that: B13 (F-017, F-018), B14 (F-021, F-036), B15 (F-030, F-033,
F-034, F-035, F-040, F-041, F-042), B16 (F-023, F-024, F-029, F-037), B17 (F-025, F-031). See §4
for the dependency-ordered batch list and §5 for per-finding status.

**Full-suite watermark:** `cargo test --locked --all-targets` **517 passed / 0 failed**
(baseline 472 + 45 new regression tests); `cargo fmt --all -- --check` **117** `Diff in`
locations versus the 119-location pre-existing baseline; `cargo clippy --locked --all-targets`
exactly the 6 pre-existing lint kinds; release `concurrency_tests` **8/0**.

### Session stop point (2026-12-09) — halted by the user after integrating B11

The tree is clean and fully verified; **no batch is half-finished**. Nothing is committed — all
work is in the working tree (17 modified files + this state document). **No
`REMEDIATION_REPORT.md` has been written**, because 18 findings remain unaddressed and no
production-readiness verdict could honestly be given yet.

**To resume:** re-read this document, confirm `git status`, and start Phase 3 at **B12**. Carry
every accumulated plan deviation recorded per batch above into `REMEDIATION_REPORT.md` when
Phase 5 is eventually reached, together with the two audit corrections (§2 F-023(a), and B11's
F-010 premise correction), the F-022 policy change, and the owner follow-ups for `plans/` and
`specs/`.

**Standing lesson for later batches (learned the hard way in B11):** never route a test's
expected value through the function under test — it produces an assertion that passes
pre-fix and proves nothing. Independently verify every "red pre-fix" claim by actually
reverting the fix.

**State of the tree at the stop point:** 15 modified files (no new files beyond this state
document), `cargo test --locked --all-targets` **496 passed / 0 failed** (baseline 472 + 24 new
regression tests), build warning-free, clippy at exactly the 8 pre-existing kinds, and
`cargo fmt --all -- --check` at 118 `Diff in` locations versus the 119-location pre-existing
baseline (one pre-existing mis-format disappeared inside code that had to be rewritten; no file
gained a diff). Nothing is committed — all work is in the working tree.

**To resume:** re-read this document, confirm `git status`, and start Phase 3 at B5. The
accumulated plan deviations recorded per batch above must be carried into
`REMEDIATION_REPORT.md` when Phase 5 is eventually reached; **no final report has been written**,
because the remaining 32 findings are unaddressed and no production-readiness verdict can
honestly be given yet.
