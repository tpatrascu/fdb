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
4. **F-015 conditional recording (decided in B12).** The audit's suggested fix — "cache a
   conservative `record_deltas: bool` on `TxnState` at `begin` and skip the push" — is **unsafe
   as written and was not implemented verbatim**: it would reintroduce the exact lost-commit hole
   that the already-VERIFIED F-004 fix (B5) closed. A transaction that began while nothing was
   recording, dropped its deltas, and then committed after a slot/view appeared would decide
   `record_cdc = true` at commit with *nothing to emit* — absent from the new consumer's snapshot
   (it publishes later) and absent from its tail. A *partial* buffer (re-reading the live
   predicate per push) would be worse still: a silently wrong Z-set. What was implemented instead:
   - A **monotonic** `Database::delta_recording_armed: AtomicBool`, armed *before* any consumer
     becomes visible (`create_cdc_slot`, `create_cdc_slot_with_snapshot`, all three
     `register_*_view_with_names`, and the `open`-time init from `cdc.should_record()`). Never
     cleared: dropping the last consumer only reverts to today's always-record behaviour.
   - Latched **once** per transaction at `begin`; the four push sites skip and set
     `dropped_deltas`.
   - `TxnState::commit` closes the residual race by **failing closed** with the new
     `Error::CdcConsumerRaced` when `dropped_deltas` is set and an un-gated live consumer check
     (`cdc.should_record()` or `views.has_views_for_any(written_rows)`) is true. This returns
     before `prepare_commit_deltas`/`execute_commit_stages`, so no `commit_ts` is consumed,
     nothing is durable and nothing is published — F-004's invariant is preserved exactly
     (a commit is now either fully recorded or not a commit at all). The window is narrow (a
     write txn already open when the *first* consumer is created on a CDC-disabled database),
     loud, and retryable — the retry begins with the latch armed.
   - `create_cdc_slot_with_snapshot`'s F-004 doc comment is **extended** (not rewritten) to keep
     that reasoning complete.
   The cap half of F-015 is implemented as specified: `CdcConfig::max_txn_delta_rows` (8 Mi) and
   `max_txn_delta_bytes` (1 GiB), both enforced at the mutation that breaches them (pre-commit,
   nothing durable), `0` documented as unlimited.

   **Latent break found and fixed during B12 (not a new finding — caused by this fix):**
   `OwnedTransaction::write_statement` used `pending_deltas` row counts to detect a partially
   applied SQL statement and set `abort_only`. With deltas skipped that detector would have
   silently stopped working, making partial statement effects committable. It now uses a new
   monotonic `TxnState::delta_rows` counter incremented whether or not the delta is buffered
   (also O(1) instead of O(tables)); that same counter is the row-cap accounting.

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
| F-015 | Medium | R40 | **VERIFIED** | B12 | `src/db.rs`, `src/cdc/mod.rs`, `src/error.rs`, `src/dbsp/view.rs`, `src/lib.rs`, `tests/cdc_tests.rs` | B12 gate: build 0 warn, clippy 6 kinds, `--all-targets` **522/0** (23 binaries), release `concurrency_tests` 8/0, fmt 117 | monotonic arming latch + fail-closed race reconciliation (**deviation §3.4**, the audit's own fix would regress F-004); new `max_txn_delta_{rows,bytes}` caps; new `Error::CdcConsumerRaced` |
| F-016 | Medium | R14,R19 | **VERIFIED** | B3 | `src/db.rs`, `src/error.rs` | B3 gate (same run) | failed catalog install degrades CDC; DDL append reports committed-but-degraded |
| F-017 | Medium | R18 | **VERIFIED** | B13 | `src/db.rs`, `src/cdc/log.rs` | B13 gate: build 0 warn, clippy accepted set only, `--lib` 320/0, cdc 23/0, group_commit 9/0, recovery 18/0, `--all-targets` **526/0** (23 binaries), release `concurrency_tests` 8/0, release `cdc_tests` 23/0, fmt 117 | Half A: sequencer scoped to `{arm; begin()}`, released before `create_slot_acked`'s 2 fsyncs. Half B **shipped**: new `CdcLog::prepare_append` pre-rotates off the sequencer; inline rotation kept as backstop (10 pre-rotations vs 7 inline, instrumented). Ordering-safe because the segment header's `first_commit_ts` is write-only |
| F-018 | Medium | R11 | **VERIFIED** | B13 | `src/db.rs`, `src/wal/manager.rs` | B13 gate: build 0 warn, clippy accepted set only, `--lib` 320/0, cdc 23/0, group_commit 9/0, recovery 18/0, `--all-targets` **526/0** (23 binaries), release `concurrency_tests` 8/0, release `cdc_tests` 23/0, fmt 117 | new `buffer_batch_with_tail` encodes chunks **by reference** (no deep clone) and is I/O-free by construction; auto-spill `write(2)` + `flush_up_to` moved after `assign_guard` is dropped. F-020's all-or-nothing rollback contract preserved and re-tested in both failure positions |
| F-019 | Medium | R2 | **VERIFIED** | B1 | `src/page/meta.rs`, `tests/recovery_tests.rs` | B1 gate (same run) | `CatalogData::read_from` now gates `hdr.schema_version` |
| F-020 | Medium | R3,R43,R11 | **VERIFIED** | B2 | `src/wal/record.rs`, `src/wal/manager.rs`, `src/btree/mod.rs`, `src/db.rs` | B2 gate (same run) | `encode_wal_frame` → `Result`; atomic rollback of `next_lsn`/`pending`/`pending_commits` |
| F-021 | Medium | R22 | **VERIFIED** | B14 | `src/db.rs`, `src/mvcc/txn.rs` | B14 gate: build 0 warn, clippy 11 accepted locations, `--lib` 323/0 (debug **and** release), cdc 23/0, recovery 18/0, group_commit 9/0, mvcc 5/0, `--all-targets` **529/0** (23 binaries), release `concurrency_tests` 8/0, release `cdc_tests` 23/0, **no SIGABRT / panic-in-destructor anywhere**, fmt 117 | 3 parts: `reserve_and_publish_system_commit_ts` → `Result` (checked, not `debug_assert`); poison-tolerant sequencer + condvar; `catch_unwind` extended over publish + CDC append. `debug_assert_eq!`s kept + **monotonic clamp** in release. Also fixed a latent **lock-order inversion** in `reserve_ddl_commit_ts_locked`. Residual corner — see log |
| F-022 | Medium | R34,R38 | **VERIFIED** | B10 | `src/cdc/log.rs`, `src/cdc/mod.rs`, `tests/cdc_tests.rs` | B10 gate (same run) | unpinned ⇒ `min_pinned = flushed_commit_ts`; `min_pinned_commit_ts` is now `Option<u64>` — **policy change**, see log |
| F-023 | Medium | R46c | **VERIFIED** | B16 | `tests/recovery_tests.rs` | B16/F-023 gate: build 0 warn, recovery 22/0, cdc 23/0, clippy none in the file, fmt 115 | (a) **invalid**, see §2 — not acted on. (b)(c)(d) fixed: 5 per-case tests, production-encoded C1 payload + aborted half, pre-reopen tear pin |
| F-024 | Medium | R46a | **VERIFIED** | B16 | `tests/dbsp_tests.rs`, `src/dbsp/view.rs`, `src/dbsp/operator.rs` | B16/F-024 gate: build 0 warn, `--lib` **335/0** (debug **and** release), dbsp 8/0, group_commit 9/0, hint_sweeper 11/0, `--all-targets` **555/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115, clippy clean in all touched files | 11 new tests; all four lost coverages restored, **no defensive check deleted**; 643 insertions / **0 deletions** |
| F-025 | Medium | R45 | **VERIFIED** | B17 | `docs/STORAGE_FORMAT.md`, `docs/ARCHITECTURE.md`, `docs/IMPLEMENTATION_PLAN.md`, `tests/docs_tests.rs` (new) | Final full gate: build 0 warn, `--all-targets` **557/0** (24 binaries), release `--lib` 335/0, release cdc 27/0, release recovery 23/0, release `concurrency_tests` 8/0, `docs_tests` 1/0, fmt 115, clippy 11 locations in the 6 accepted kinds | 4 layout/field mismatches fixed + full §8.2 manifest layout; `ARCHITECTURE.md` corrected (**6 extra wrong claims found**); `IMPLEMENTATION_PLAN.md` bannered historical; grep gate is an in-repo test (no CI exists) |
| F-026 | Medium | R19,R30 | **VERIFIED** | B4 | `src/cdc/log.rs`, `src/cdc/segment.rs`, `tests/cdc_tests.rs` | B4 gate (same run) | missing / zero-length referenced segment reconciles as a truncated tail |
| F-027 | Medium | R7 | **VERIFIED** | B11 | `src/cdc/codec.rs`, `tests/cdc_tests.rs` | B11 gate (same run) | plan's 3-arg signature implemented; name-and-type equality on the shared prefix |
| F-028 | Medium | R5 | **VERIFIED** | B11 | `src/cdc/codec.rs` | B11 gate (same run) | zero-weight check mirrored into `encode_cdc_entry`; decode check kept |
| F-029 | Medium | R46b | **VERIFIED** | B16 | `tests/cdc_tests.rs` | B16/F-029+F-037 gate: build 0 warn, cdc **27/0** (debug x2 + release), recovery 22/0, `--all-targets` **544/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115, clippy only the pre-existing `type_complexity` | direct +-1 weight assertions; `total_cmp` +-0.0 key distinctness; NaN folds to +2; two-entry ascending-`TableId` frame; sleep replaced by two barriers + non-vacuity assertions |
| F-030 | Low | R24 | **VERIFIED** | B15 | `src/sql/opt/stats.rs`, `src/sql/ir/mod.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | over-trigger fixed (`_row_id` must be *consumed*); write-only marker **documented, not wired** -- the real gate is HIR-level in `sql::views` (see log) |
| F-031 | Low | R25,R46c | **VERIFIED** | B17 | `src/bin/pax-inspect.rs`, `tests/recovery_tests.rs` | B17/F-031 gate: build 0 warn, recovery **23/0**, `--all-targets` **556/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 (pax-inspect still exactly 13), clippy only the 2 pre-existing `needless_range_loop` | summary prints `next_view_id` + `cdc_flushed_commit_ts`; new **read-only** `cdc/` verification step, proven to reject 3 corruption classes |
| F-032 | Low | R28 | **VERIFIED** | B9 | `src/cdc/segment.rs` | B9 gate (same run) | all three sealed-footer bounds now `checked_*`; pre-fix: `attempt to add with overflow` |
| F-033 | Low | R29,R44 | **VERIFIED** | B15 | `src/cdc/manifest.rs`, `src/wal/recovery.rs`, `src/wal/record.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | `corrupt(at, reason)` takes the slice live; new `WalFrame::byte_offset` carries the real WAL position |
| F-034 | Low | R9,R28,R34 | **VERIFIED** | B15 | `src/cdc/segment.rs`, `src/cdc/log.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | real defect (`seg_+000...1`) fixed; the three cosmetic plan deviations documented in code, plan text left to the owner |
| F-035 | Low | R39,R1 | **VERIFIED** | B15 | `src/db.rs`, `src/mvcc/txn.rs`, `src/btree/mod.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | all three stale references gone; the `row_has_live_key` proof now enumerates the three real no-exclusion paths |
| F-036 | Low | R35 | **VERIFIED** | B14 | `src/cdc/log.rs` | B14 gate: build 0 warn, clippy 11 accepted locations, `--lib` 323/0 (debug **and** release), cdc 23/0, recovery 18/0, group_commit 9/0, mvcc 5/0, `--all-targets` **529/0** (23 binaries), release `concurrency_tests` 8/0, release `cdc_tests` 23/0, **no SIGABRT / panic-in-destructor anywhere**, fmt 117 | new private `lock_inner()` routes **29** sites (not 31 — the other 2 `.lock().unwrap()` are on `test_manifest_write_hook`); recovers poison then **fails closed** via `mark_degraded_locked` + `active_writer = None`, `retryable: false`. Pre-fix revert = SIGABRT |
| F-037 | Low | R46b | **VERIFIED** | B16 | `tests/cdc_tests.rs` | B16/F-029+F-037 gate: build 0 warn, cdc **27/0** (debug x2 + release), recovery 22/0, `--all-targets` **544/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115, clippy only the pre-existing `type_complexity` | 3 new tests (slot reopen durability, slot-name errors, all 7 `validate()` branches); dead `writers_done` removed; lost wakeup now fails in 30 s instead of hanging (**deviation**, see log) |
| F-038 | Low | R41 | **VERIFIED** | B10 | `src/cdc/log.rs`, `src/cdc/mod.rs` | B10 gate (same run) | `min_available_commit_ts` seeded from the first frame ever recorded and at open |
| F-039 | Low | R4 | **VERIFIED** | B11 | `src/cdc/codec.rs` | B11 gate (same run) | reserved `FLAG_HAS_KEYS` refused instead of decoding as keyless |
| F-040 | Low | R24 | **VERIFIED** | B15 | `src/sql/binder.rs`, `tests/sql_tests.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | `RESERVED_COLUMN_NAMES`; reserved at *introduction* sites only, so `SELECT _weight` stays unknown-column |
| F-041 | Low | R43 | **VERIFIED** | B15 | `src/wal/manager.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | empty batch is `Error::Unsupported`; both call sites pass fixed 2-element arrays |
| F-042 | Low | R1 | **VERIFIED** | B15 | `src/page/pax_leaf.rs`, `src/btree/mod.rs`, `src/wal/recovery.rs`, `tests/pax_page_tests.rs` | B15 gate: build 0 warn, `--all-targets` **536/0** (23 binaries), release `concurrency_tests` 8/0, fmt 115 | new `validate_for_schema` + `try_*` accessors; `clear_slot`/`vacuum_dead_slots` became fallible |
| **F-043** | Low | R44 | **DEFERRED** | — | `src/wal/manager.rs` | code inspection | *Newly discovered during B6.* `WalManager::read_all_frames` does `std::fs::read` of the whole `wal.log` before recovery decodes anything, so recovery peak RSS remains proportional to total WAL size no matter what the CDC buffering floor does. Pre-existing and architectural (streaming WAL decode), outside Phase 4A's scope — see §6/B6 and the final report. |
| **F-044** | Low | — | **DEFERRED** | — | `tests/index_tests.rs` | observed, non-reproducing | *Newly recorded during B12.* Pre-existing test-harness race, not a product defect: `index_tests` shells out to `CARGO_BIN_EXE_pax-inspect` while cargo may still be relinking that binary, so a full `--all-targets` run can fail spuriously. Did not reproduce in 3 isolated runs, 3 subsequent `--all-targets` runs, or the B12 gate. Fix would be a harness change (depend on the binary explicitly / retry on ETXTBSY), outside the audit's scope. |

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
  **Owner-applied 2026-12-09:** that line now reads `file_magic = "PAXDB002"`,
  `wal_magic = "WAL2"`, and §3.5's MetaPage list gained a bullet stating why the
  version number alone cannot fail closed against the historical v1.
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
  **Owner-applied 2026-12-09:** both documents were updated — the plan now carries the 24-byte
  header with `payload_len` at `[16..20]` and `crc32c` at `[20..24]` over `[4..20] || payload`,
  and the spec's §8.2 block header matches; the spec's `file_magic` line is fixed too.

---

### B12 — `pending_deltas` gating and cap — **VERIFIED** (F-015)

**Finding re-verified at source before implementing.** All four push sites were unconditional
(`src/db.rs` insert / update-unindexed / update-indexed / delete), `prepare_commit_deltas`
discarded the whole buffer when `!record_cdc && !need_views`, and no cap existed at any
configuration. `max_txn_frame_bytes` (from B2) only fires at commit — after the OOM would
already have happened — so the pre-commit cap was genuinely missing.

**Deviation from the audit's suggested fix: see §3.4.** The orchestrator rejected the suggested
fix before delegating, because it would have regressed F-004.

**Changes**
- `src/db.rs` — `delta_recording_armed` latch + `arm_delta_recording()` / `records_deltas()`;
  `TxnState::{record_deltas, dropped_deltas, delta_rows, delta_bytes}`; one private
  `TxnState::push_delta` as the single accounting point for all four sites; private
  `estimate_delta_row_bytes`; commit-time fail-closed reconciliation; `write_statement` switched
  to `delta_rows`; 1 new unit test.
- `src/error.rs` — `Error::CdcConsumerRaced { txn: TxnId }` + `Display`.
- `src/cdc/mod.rs` — `max_txn_delta_rows` / `max_txn_delta_bytes` + `DEFAULT_CDC_MAX_TXN_DELTA_*`.
- `src/dbsp/view.rs` — `ViewRegistry::has_any_views()`.
- `src/lib.rs` — re-export the two new consts.
- `tests/cdc_tests.rs` — 4 new regression tests.

**Orchestrator review notes (checked at source, not taken on trust)**
- `written_rows` *is* populated for inserts: all four mutation paths go through
  `TxnState::write_row`, which inserts `(table_id, row_id)` before the write closure runs. The
  fail-closed view check over `written_rows` is therefore a conservative superset of the touched
  tables, which can only make it stricter — not a gap.
- Arming sites are exhaustive: `views.register_{distinct,group_by,join}` have exactly three
  callers (the three `register_*_view_with_names` bodies, all armed); `CdcLog::{create_slot,
  create_slot_acked}` have exactly two (both armed). `views_catalog` (`src/db.rs:478,1513`) is
  persisted SQL metadata only — it does **not** re-register live views at `open`, so there is no
  fourth path. `cdc.enabled` is immutable after `open`; persisted manifest slots are covered by
  the `open`-time `cdc.should_record()` init. `CdcLog::{update,remove}_view_watermark` are dead
  today (no caller in `src/` or `tests/`, and `Database::cdc` is private with no accessor) —
  noted in the latch's doc comment as a future fourth arming site rather than pre-emptively
  changed.
- The `open`-time `views.has_any_views()` disjunct is always `false` on a freshly constructed
  registry. Kept deliberately as a defensive invariant (documented as such) so the
  initialisation stays correct if views ever *are* re-registered during `open`.
- `committed_with_degraded_cdc_still_finishes_the_transaction` (the B3 test asserting
  `pending_deltas.is_empty()` after commit) stays **non-vacuous**: it runs on
  `DbConfig::default()`, so `cdc.enabled = true` and the buffer really is populated.
- Cap breach sets `abort_only`, which is required: an `UPDATE` pushes a retraction *and* an
  insertion, and `push_delta` runs *after* the row version is written, so a half-pushed pair must
  never reach `commit`.

**Red-pre-fix evidence (each hunk reverted in isolation, failure observed, then restored)**
1. `deltas_are_not_buffered_when_nothing_can_consume_them` — skip branch disabled → FAILED.
2. `a_durable_slot_arms_delta_recording_for_later_transactions` — arming removed from
   `create_cdc_slot` → FAILED.
3. `registering_a_view_arms_delta_recording_for_later_transactions` — arming removed from
   `register_distinct_view_with_names` → FAILED.
4. `a_consumer_registered_mid_transaction_fails_the_commit_closed` — reconciliation removed →
   FAILED (`expected Error::CdcConsumerRaced, got Ok(2)`).
5. `per_transaction_delta_caps_fail_cleanly_pre_commit` — both caps disabled → FAILED; byte cap
   alone disabled → FAILED at the byte assertion, so each half is independently load-bearing.
6. F-004's regression test `db::tests::slot_creation_drains_commits_that_already_decided_not_to_
   record_cdc` passes **unchanged and unedited**. It stays valid because its parked writer holds
   `commit_ddl_gate.read()`, so the racing slot cannot exist when that writer runs the new
   reconciliation, and its post-slot `t2` begins with the latch already armed.

**B12 verification gate (read-only `haiku` agent, integrated tree)**

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS, **0 warnings** |
| `cargo clippy --locked --all-targets` | 0 | PASS — exactly the 6 pre-existing kinds, no new locations |
| `cargo test --locked --test cdc_tests` | 0 | 20 passed / 0 failed (16 before) |
| `cargo test --locked --lib` | 0 | 319 passed / 0 failed (318 before) |
| `cargo test --locked --test recovery_tests` | 0 | 18 / 0 |
| `cargo test --locked --test group_commit_tests` | 0 | 9 / 0 |
| `cargo test --locked --test dbsp_tests` | 0 | 5 / 0 |
| `cargo test --locked --test sql_query_tests` | 0 | 11 / 0 |
| `cargo test --locked --all-targets` | 0 | **522 passed / 0 failed**, 23/23 binaries |
| `cargo fmt --all -- --check` | — | **117** `Diff in` = the pre-existing baseline exactly |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 / 0 |
| `git status --short` | 0 | exactly the 6 expected modified files, no strays |

**Note on a transient:** the remediation agent saw one `index_tests` failure during its revert
experiments that did not reproduce in 3 isolated runs or 3 subsequent `--all-targets` runs, and
did not appear in the gate run above. It is the known pre-existing harness race where
`index_tests` shells out to `CARGO_BIN_EXE_pax-inspect` while cargo is relinking it — unrelated
to this patch. **Newly recorded as F-044 (DEFERRED)** so it is not lost.

### B13 — Commit lock hold times — **VERIFIED** (F-017, F-018)

**Both findings re-verified at source before implementing.** F-018: Stage 1 really did
`records.extend_from_slice(wal_delta_chunks)` (a deep clone of every pre-encoded payload, since
`WalRecord: Clone`) and then `append_batch`, which performs its auto-spill `write(2)` inline —
all before `assign_guard` was dropped, so hold time scaled with transaction size against the
plan's "nanosecond range" requirement (phase4a_plan.md:49). F-017: `finish_ok` held
`commit_publish_state` across `append_committed` → `rotate_active_segment_locked` (3–4 fsyncs),
and `create_cdc_slot_with_snapshot` held it across `create_slot_acked`'s 2 fsyncs.

**Key enabling fact established by the orchestrator before delegating** (this is what made
Half B safe rather than reckless): a rotation stamps a timestamp into exactly one place, the
`.clog` segment header's `first_commit_ts`, and that field is **write-only** — both decoders
discard it (`src/cdc/segment.rs:432` `let (seg_id, _first_ts) = ...`, `:659`
`let (seg_id, _) = ...`), with no reader in `src/`, `tests/` or `src/bin/`. Real segment ordering
lives in `manifest.segments[].min_commit_ts`/`max_commit_ts`, which `append_locked` derives from
the frames the writer actually accepted (`src/cdc/log.rs:605-607`). A segment pre-rotated on
behalf of a later `commit_ts` that then receives an earlier one first is therefore still
described correctly, and readers skip `frame_count == 0` segments
(`CdcLog::segment_for_commit_ts`). **Had a real reader of the header ts existed, Half B would
have been reported BLOCKED instead of shipped.**

**Changes**
- `src/wal/manager.rs` — new `pub(crate) buffer_batch_with_tail(txn_id, &[WalRecord], tail)`:
  encodes `records.iter().chain(once(&tail))` under **one** `append_buf` acquisition, borrowing
  the payloads instead of cloning them, and is **I/O-free by construction** — it *returns* the
  auto-spill target rather than acting on it, which is precisely what lets the caller move the
  `write(2)` out of the guard. Rollback contract is a byte-for-byte mirror of `buffer_records`
  (restore `next_lsn`, truncate `pending`, restore `pending_commits`; `records_appended` bumped
  by `records.len() + 1` and only on success), preserving F-020. `flush_write_only` widened to
  `pub(crate)`. `append_batch`/`buffer_records` untouched, so `src/db.rs:1307` is unaffected.
- `src/db.rs` — Stage 1 buffers, drops `assign_guard` (same `!serialize_sync` placement, same
  `Option`/`take()` + `catch_unwind` shape), then does the auto-spill and `flush_up_to`. The
  `wal_delta_chunks.is_empty()` fast path folds into the same call with no allocation.
  `create_cdc_slot_with_snapshot`'s sequencer scoped to `{ arm_delta_recording(); txn_mgr.begin() }`.
  `prepare_append` called after `prepare_commit_deltas`, before `execute_commit_stages`.
- `src/cdc/log.rs` — new `pub(crate) prepare_append(frame_payload_len)`.
- `tests/cdc_tests.rs` — 3 new tests; `src/wal/manager.rs` — 1 new unit test. Append-only, no
  deletions.

**Design decisions**
- **`prepare_append` failure policy: deliberately silent** (`let _ = ...` at the call site, with
  the justification in both the call-site comment and the method's doc comment). It runs
  pre-commit, before a `commit_ts` exists and before anything of the transaction is durable, so
  there is nothing to degrade and no committed state to protect;
  `rotate_active_segment_locked` already leaves a partial failure in the consistent "no active
  writer + sealed meta" state that `append_locked` heals via `open_new_active_segment_locked`.
  Turning a failed *optimization* into a commit failure would reject work that would otherwise
  have succeeded. It also returns early when `appends_blocked` (a degraded log refuses the
  append anyway).
- **The inline rotation in `append_locked` is unchanged** and remains the correctness backstop —
  another committer may fill the segment in between. Pre-rotation makes it rare, not absent.
- `apply_views()` stays under the sequencer: the plan requires views applied in strict
  `commit_ts` order.
- `commit_ddl_gate.write()` in `create_cdc_slot_with_snapshot` is **untouched** — that is F-004's
  fix, and releasing the *sequencer* early does not widen its window because both the Stage 1
  `record_cdc` decision and the Stage 3 publish run under `commit_ddl_gate.read()`.

**Orchestrator review notes**
- The `frame_count() > 0` term in `prepare_append`'s predicate also prevents a **rotation storm**
  under concurrency: when several committers call it at once, the first rotates and the rest
  re-evaluate against a fresh zero-frame active writer and decline. Checked explicitly.
- When `serialize_sync` is true the guard is still held through Stage 2, so both the auto-spill
  and `flush_up_to` run under it exactly as before — semantics preserved, not just the fast path.
- `arm_delta_recording()` (B12) moved inside the new sequencer scope but still runs strictly
  before `create_slot_acked`, so B12's "arm before the consumer is visible" invariant holds.
- The new tests reach `load_manifest` / `ManifestLoad` / `CdcSegmentMeta` through visibility that
  **already existed** from B4/B10 — no API was widened for testing. `src/cdc/manifest.rs` is
  unmodified in this batch.
- No `sleep`/`Instant`/`elapsed`/`Duration` in any new test: all assertions are deterministic, as
  required. The rotation test asserts exact frame count, strict `commit_ts` ordering, a
  *contiguous* `commit_ts` run (gap-freedom), full Z-set reconstruction against the table
  snapshot, and non-overlapping ordered manifest ranges.

**Red-pre-fix evidence (reverted, failure observed, restored)**
1. Rollback contract — the three restore lines removed from `buffer_batch_with_tail` → the new
   unit test fails (`next_lsn` 4 vs 2, `pending` retains the partial frame).
2. Record ordering / accounting — swapped to `once(&tail).chain(records)` and counter to
   `records.len()` → unit test fails; the ordering mutation alone also fails
   `multi_chunk_commit_buffers_by_reference_and_replays_identically` ("every LogicalDeltaChunk
   must precede its TxnCommit"). **Note:** the agent's *first* version of that test did not catch
   the swap, so an explicit LSN-ordering assertion was added — a correct application of the B11
   standing lesson.
3. Half B manifest assertion has teeth — relaxing the `frame_count > 0` filter made the rotation
   test fail on the real empty pre-rotated segment, proving pre-rotation actually fires.
4. F-004 guard intact — weakening `commit_ddl_gate.write()` to `read()` fails
   `db::tests::slot_creation_drains_commits_that_already_decided_not_to_record_cdc`; it passes
   with Half A applied. (The gate is untouched in the shipped patch.)

**Honest limitation — performance-only, no red test is possible:** the two hold-time reductions
(auto-spill `write(2)` out of `commit_assign_lock`; rotation fsyncs off `commit_publish_state`)
produce *identical bytes*, so no test can be red pre-fix. This was reported plainly rather than
papered over with a manufactured assertion; the tests assert byte-and-ordering equivalence
instead, and a wall-clock latency assertion was deliberately **not** written (it would flake in
CI). The claimed latency improvement is therefore **argued structurally, not measured** — carry
this into the final report's verification-limitations section.

**B13 verification gate (read-only `haiku` agent, integrated tree)**

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS, **0 warnings** |
| `cargo clippy --locked --all-targets` | 0 | PASS — accepted pre-existing set only, no new locations |
| `cargo test --locked --lib` | 0 | 320 / 0 |
| `cargo test --locked --test cdc_tests` | 0 | 23 / 0 |
| `cargo test --locked --test group_commit_tests` | 0 | 9 / 0 |
| `cargo test --locked --test recovery_tests` | 0 | 18 / 0 |
| `cargo test --locked --test mvcc_tests` | 0 | 5 / 0 |
| `cargo test --locked --all-targets` | 0 | **526 passed / 0 failed**, 23/23 binaries |
| `cargo fmt --all -- --check` | — | **117** `Diff in` = baseline exactly |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 / 0 |
| `cargo test --locked --release --test cdc_tests` | 0 | 23 / 0 |
| `git status --short` | 0 | exactly the 9 expected modified files, no strays |

Release-mode `concurrency_tests` and `cdc_tests` both clean, no flakiness — the runs that matter
most for a change to the concurrent commit path.

### B14 — Panic resilience — **VERIFIED** (F-021, F-036)

**Both findings re-verified at source.** F-036's concrete harm confirmed: `CdcLog::close()`
(`src/cdc/log.rs:946`) does `inner.lock().unwrap()` and is called from `impl Drop for Database`,
so a poisoned mutex panics *inside* `Drop` — and during an unwind that is a double panic, i.e. a
process **abort**. F-021 confirmed: `reserve_and_publish_system_commit_ts` was guarded only by a
`debug_assert!` compiled out of release, and `finish_ok` ran `publish_commit` + the CDC append
under `commit_publish_state` with no `catch_unwind`.

**Audit count corrected:** the audit cited 31 `lock().unwrap()` sites in `src/cdc/log.rs`. There
are 31 total but only **29** are on `inner`; the other two are on `test_manifest_write_hook`, a
different mutex. 29 were routed through the new helper. (The orchestrator's own pre-delegation
grep made the same 31 error; the agent caught it.)

**Changes**
- `src/cdc/log.rs` — private `lock_inner() -> MutexGuard<'_, CdcLogInner>`: recovers poison via
  `poisoned.into_inner()`, then **fails closed** through the existing F-002/F-013 machinery —
  `mark_degraded_locked` with a panic reason, `at_commit_ts: last_commit_ts`, `retryable: false`
  (a panic is a permanent defect, matching `note_append_failure_locked`'s classification), plus
  `active_writer = None` so a healed reopen starts from a sanitized segment. Idempotent, which
  matters because poison is sticky: first-reason-only, `appends_blocked` is a latch, and the
  writer is already `None`. `close()` keeps `closed.store(..)` before the lock. No new public API
  (`mark_degraded` already existed), no new dependency.
- `src/mvcc/txn.rs` — `reserve_and_publish_system_commit_ts` → `Result<u64>`, checking
  `committing.is_empty()` **before mutating anything**; new `ensure_commit_slots_drained()` for
  the hoisted up-front checks; shared `check_commit_slots_drained`. The hard `assert_eq!` in
  `resolve_commit_slot` is **untouched** — it remains the last-resort invariant.
- `src/db.rs` — `lock_commit_publish_state()` + `wait_commit_publish()` (poison-tolerant
  sequencer *and* condvar) routed through all four sites; `reserve_ddl_commit_ts_locked` →
  `Result` and **reordered** to take the sequencer before reserving; Stage 3 CDC append extracted
  to `CommitSlotGuard::append_stage3_cdc_frame`; `catch_unwind` extended over
  publish → `*finished = true` → CDC append.

**Design decisions**
- **Error variant: reused `Error::Unsupported`** with a precise message rather than adding a
  public enum variant, because the condition is latent-only (all current DDL callers hold
  `commit_ddl_gate.write()`), non-retryable, and an internal precondition violation — not
  something a caller branches on. Avoids widening the library's public API.
- **Early-return safety at the two `reserve_ddl_commit_ts_locked` call sites** (the orchestrator
  flagged this as needing checking, not a mechanical `?` — and it did):
  - `db.rs:1638` `log_catalog_image_with_ddl` — safe for `create_table*` (only staged pages, WAL
    empty). **But** its third caller `alter_table_add_column` reaches it *after* `*schema =
    candidate` and `cdc.register_table_schema(..)` have mutated live in-memory state, so
    `ensure_commit_slots_drained()?` was **hoisted** to the top of that function.
  - `db.rs:1379` `drop_table` — **not safe**: the reserve runs inside `free_pages_with_wal`'s
    closure, after the catalog entry is removed and `incomplete_drop` set, with nothing yet in
    the WAL; an early return would leave the table inaccessible until a reopen. Check **hoisted**
    next to `drop_table`'s other preconditions. Both hoists are race-free because
    `commit_ddl_gate.write()` is held for the whole function.
- **Latent lock-order inversion fixed (beyond the audit's text, but required by the fix):**
  `reserve_ddl_commit_ts_locked` took `TxnManager::state` *before* `commit_publish_state`, the
  opposite of `finish_ok`'s `commit_publish_state → TxnManager::state`. Reordering removes the
  inversion *and* is what makes the new drained-slot check race-free, since `committing` is
  emptied by `resolve_commit_slot` under the sequencer.
- **The three `debug_assert_eq!(next_publish_ts, ..)`: kept, plus a monotonic clamp**
  (`next_publish_ts = next_publish_ts.max(ts + 1)`). The wait loops already establish `>=`, so
  the only release-mode corruption possible is a *backwards* move, which re-opens a slot another
  committer already resolved (double publication, or every waiter parked on the condvar). `max`
  makes that unreachable and — unlike a checked error — **adds no new way for a correct commit to
  fail**, which is mandatory at these points: in `finish_ok`/`finish_err` the transaction is
  already committed, durable and published, and in `reserve_ddl_commit_ts_locked` `ddl_ts` is
  already reserved and published. Part 1's checked predicate is the real promotion of the
  DDL-side assert; the two state the same invariant from opposite sides.
- **`catch_unwind` extent in Part 3:** `*finished = true` stays at *exactly* its old position
  (immediately after `publish_commit`, before the append), so a Stage 3 CDC failure still cannot
  let `Drop` undo already-published rows. A CDC *error* still returns via `cdc_outcome` to
  `TxnState::commit` as `CommittedWithDegradedCdc` (F-002/F-016 unchanged). `apply_views` keeps
  its own nested `catch_unwind` and now runs **iff `*finished`** — behaviourally identical to
  before (pre-fix, a publish panic unwound the whole function so views never ran either), but
  explicit: after a CDC panic the commit *is* published so views must still be applied; after a
  publish panic it is not, so applying would publish rows no snapshot can see.
- **Added beyond the brief, required by F-002:** a panic between publication and a *confirmed*
  append now degrades the log **while still holding the sequencer**, before `next_publish_ts`
  advances. Otherwise the next committer appends `commit_ts + 1` cleanly, `last_commit_ts` moves
  past the hole, and the reopen's projection (which only projects `commit_ts > cdc_last_ts`) can
  never refill it.

**Known residual limitation (recorded, not claimed fixed)**
If `publish_commit` *itself* panics, `resolve_commit_slot`'s hard `assert_eq!` fires **before**
mutating, so `TxnManager::committing` retains the slot entry — while `finish_ok` sets
`self.resolved = true` and advances the sequencer, so `Drop`/`finish_err` will not call
`abort_committing` (which would hit the same assert and re-panic). Net effect: a stuck
`committing` entry and a transaction left un-finalized, instead of the pre-fix **process abort**.
Strictly better, and Part 1 makes the only known trigger unreachable, but this is
defense-in-depth with a corner — **carry into the final report's remaining-risks section.**

**Tests added** (all three run in debug *and* release)
- `mvcc::txn::tests::system_commit_ts_is_refused_while_a_user_commit_slot_is_in_flight` — drives a
  genuine Stage 1 `reserve_commit_ts` slot, never a `debug_assert`; also proves the refusal
  mutated nothing (the later grant lands on `2`, so `next_commit_ts` was not consumed).
- `db::tests::stage3_cdc_append_panic_resolves_the_slot_without_poisoning_the_sequencer` — reuses
  the existing `test_before_cdc_append_hook` (its closure can simply panic), so **no new hook was
  needed**.
- `db::tests::a_panic_poisoning_the_cdc_log_degrades_it_instead_of_wedging_the_database` — needs
  one `#[cfg(test)] pub(crate) fn CdcLog::test_poison_inner() -> !`, documented in the same style
  as the existing `test_fail_next_manifest_write`.
Both DB tests assert the reopen heals and the rows survive.

**Red-pre-fix evidence (reverted, failure observed, restored) — strongest of any batch**
| Reverted hunk | Observed pre-fix |
| :-- | :-- |
| Part 1 check → `debug_assert!`, **release build** | `reserve_and_publish_system_commit_ts` returned **`Ok(2)`** silently and set `published_commit_ts = 2` with user slot 1 still in flight; the in-flight commit's `publish_commit` then panicked `commit slots must resolve in timestamp order`. New test failed in release with `expected a checked refusal, got Ok(2)` |
| `lock_inner` → `inner.lock().unwrap()` | F-036 test → **SIGABRT**: `panic in a destructor during cleanup / thread caused non-unwinding panic. aborting.` — `Database::drop` panicking while already unwinding, exactly F-036's described harm |
| Part 3 `catch_unwind` removed | Part 3 test → **SIGABRT**, same signature: the Stage 3 panic poisons the sequencer as `finish_ok` unwinds, then `CommitSlotGuard::drop` → `finish_err` panics on the poisoned lock inside `Drop` |

Not reverted, and **not** claimed as red: the Part 2 clamp and the condvar-wait poison tolerance
are defense-in-depth whose trigger Parts 1 and 3 make unreachable.

**Note on the clippy baseline:** `type_complexity` is ×2, not ×1 — the second is
`tests/cdc_tests.rs:1399`, confirmed unmodified from `HEAD` by `git diff`. A pre-existing
undercount in §1's baseline list, not a new warning. §1 is left as originally measured; the
accepted set used by the gates now includes it.

**B14 verification gate (read-only `haiku` agent, integrated tree)**

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS, **0 warnings** |
| `cargo clippy --locked --all-targets` | 0 | 11 locations, all accepted; **none** in the 3 touched files |
| `cargo test --locked --lib` | 0 | 323 / 0 |
| `cargo test --locked --release --lib` | 0 | **323 / 0** |
| `cargo test --locked --test cdc_tests` | 0 | 23 / 0 |
| `cargo test --locked --test recovery_tests` | 0 | 18 / 0 |
| `cargo test --locked --test group_commit_tests` | 0 | 9 / 0 |
| `cargo test --locked --test mvcc_tests` | 0 | 5 / 0 |
| `cargo test --locked --all-targets` | 0 | **529 passed / 0 failed**, 23/23 binaries |
| `cargo fmt --all -- --check` | — | **117** = baseline exactly |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 / 0 |
| `cargo test --locked --release --test cdc_tests` | 0 | 23 / 0 |
| 4 named panic/precondition tests × **both** profiles | 0 | 8/8 PASS |
| `git status --short` | 0 | exactly the 10 expected modified files, no strays |

**No SIGABRT, "panic in a destructor" or "non-unwinding panic" anywhere in the gate run** — the
specific signal that matters for this batch.

### B15 — Misc correctness/consistency — **VERIFIED** (F-030, F-033, F-034, F-035, F-040, F-041, F-042)

**Resume note.** This batch was found **already implemented in the working tree** at the start of
this session: a previous session had completed the implementation but was cut off before it could
checkpoint §5/§6 or run the gate. The orchestrator therefore re-reviewed the entire scoped diff
from scratch, found and fixed the integration defects below, and ran the gate itself.

- **Changed by the batch:** `src/sql/opt/stats.rs`, `src/sql/ir/mod.rs` (F-030);
  `src/cdc/manifest.rs`, `src/wal/recovery.rs`, `src/wal/record.rs` (F-033);
  `src/cdc/segment.rs`, `src/cdc/log.rs` (F-034); `src/db.rs`, `src/mvcc/txn.rs`,
  `src/btree/mod.rs` (F-035); `src/sql/binder.rs`, `tests/sql_tests.rs` (F-040);
  `src/wal/manager.rs` (F-041); `src/page/pax_leaf.rs`, `tests/pax_page_tests.rs` (F-042).

- **F-030 — over-trigger fixed, marker deliberately *not* wired.** `compute_meta` now computes a
  `consumed_cols` set (the graph's `output_cols`, the root's output schema, and every `ColId` any
  node mentions in an expression or structural key via the **pre-existing** `pub(crate)`
  `lower::collect_subtree_col_refs`) and marks a scan `BatchOnly` only when a `TableColRef::RowId`
  entry's `ColId` is actually in it. A `Scan`'s `cols` list merely *declares* readable columns,
  which is why `lower_relation`'s unconditional `_row_id` append used to mark **every** base scan
  `BatchOnly` with the optimizer off, after which `merge_compat` poisoned the whole tree.
  The audit's other half ("no code reads `dbsp_compat`") was answered by **documenting** rather
  than wiring: the gate that actually refuses an unmaintainable materialized view lives one level
  up in `sql::views::create_dbsp_materialized_view` and works on **HIR**, which never builds a
  `PlanGraph`. Wiring `BatchOnly` into view registration would have been a new, redundant,
  untested rejection path in a subsystem the audit itself flagged as unaudited (§7 of the report:
  `src/sql/views.rs` read only as a caller). `DbspCompat` and `PlanMeta::dbsp_compat` now carry
  doc comments stating they are advisory, have no reader, gate nothing, and must not be used to
  justify relaxing an HIR check.
- **F-033 — real offsets.** `CdcManifest::decode`'s `corrupt` closure takes the remaining slice as
  a **parameter** (`corrupt(at, reason)`) so `bytes.len() - at.len()` is evaluated live; the
  convention (pass `cur` after a failed read, pass a saved slice when validating an
  already-consumed field) is documented at the closure. Recovery's two `CorruptWal` sites needed a
  byte position that did not exist in the data model, so `WalFrame` gained a `byte_offset` field
  that `decode_wal_frame` already knew — a **public struct change**, and the reason `src/wal/record.rs`
  is in this batch.
- **F-034 — one real defect, three documented deviations.** `parse_segment_filename` now requires
  exactly 16 ASCII digits, so `seg_+000000000000001.clog` (which `u64::from_str` accepted) can no
  longer alias a `seg_id` the directory already owns and make the orphan sweep and GC disagree.
  The three cosmetic deviations are **documented where the code lives, and the plan text is left
  alone** (same precedent as B1's `specs/` decision — remediation does not silently rewrite a
  requirements document): the 16-digit filename and 36-byte footer are already correct and
  self-consistent in `src/cdc/segment.rs`'s module header and `docs/STORAGE_FORMAT.md` §8.1 (the
  plan's own footer field list sums to 36, so the plan is arithmetically wrong), and `plan_gc`
  gained a doc paragraph explaining why `min_available_commit_ts` advances to
  `removed.max_commit_ts + 1` rather than the plan's `next_oldest.min_commit_ts`: the two agree on
  contiguous history, but across a gap (e.g. after B4's truncated-tail reconciliation) the plan's
  form would claim the log can serve timestamps that are gone. **Owner follow-up: three lines of
  `phase4a_plan.md` are stale.** — **applied 2026-12-09:** the plan now documents the 16-digit
  filename, the 36-byte footer, and the `max(min_available_commit_ts, removed.max_commit_ts + 1)`
  floor (as a rule covering *both* GC phases, which the plan previously attached only to the
  `max_retention_bytes` phase).
- **F-035 — the proof obligation restored.** `row_has_live_key`'s safety argument no longer rests
  on the deleted `add_weight`; it now enumerates the three paths that really mutate leaf slots
  without `index_maintenance_lock` (`delete_row` → `mark_deleted`, `undo_row` →
  `clear_slot`/`clear_xmax`, `vacuum_table` and `insert`'s inline reclamation → the same two
  primitives) and states for each why it can only *remove* prefixes. `db.rs` now says
  "See `Self::insert`" and `txn.rs` "time-travel reads, view Z-set seeding and index backfill".
- **F-040 — reserved at introduction only.** `RESERVED_COLUMN_NAMES = ["_row_id", "_weight"]` is
  consulted by `bind_column_def` (so `CREATE TABLE` and `ALTER TABLE ADD COLUMN` both refuse).
  The sites that *resolve* an identifier against an existing schema (`CREATE INDEX`, `INSERT`
  target list, `UPDATE`/`ON CONFLICT DO UPDATE` targets) deliberately keep testing `_row_id`
  alone: `_weight` names nothing there, so they must keep falling through to "unknown column"
  rather than claiming it is a system column. The regression test asserts both halves — the DDL
  refusals **and** that `SELECT _weight` is still an unknown-column error (reserving the name must
  not resurrect the removed virtual column).
- **F-041 — no dishonest LSN.** `buffer_records` rejects an empty batch with `Error::Unsupported`
  instead of `Ok((Lsn::ZERO, None))`. `Lsn::ZERO` is a real, reachable LSN, so the old return made
  a caller's `flush_up_to` believe it had achieved durability for records never appended. Reused
  `Error::Unsupported` (B14's precedent) rather than widening the public enum: this is a caller
  bug, not a condition anything branches on. Both live call sites (`db.rs:1394`, `db.rs:1699`) pass
  fixed 2-element arrays, so nothing legitimate regresses.
- **F-042 — the schema-dependent half of page validation.** `PaxLeafRef::new` is schema-free, so
  the strongest extent statement it can make is "aligned, strictly ascending, at least one packed
  `Bool` array wide, ending at or before `heap_lower`" — which is why a crafted `value_offset`
  could leave an `Int64`/`Float64`/`VarSlot` column's `slot_capacity * {8,16}` bytes running past
  its extent and trip `aligned_slice`'s `assert!` **on the WAL redo path**, where `CorruptPage` is
  required. Added: `col_value_extent`, `checked_col_start`, `validate_for_schema`, and
  `try_col_slice` / `try_bool_col_bitmap` / `try_var_slots`. `read_value` uses the checked
  accessors throughout; `to_arrow_record_batch`, `build_compacted`, `split`, `insert_row_at_slot`,
  `update_in_place` and `clear_slot` call `validate_for_schema` once up front (they then fill
  pages through infallible accessors, and `Buffer::slice_with_length` panics too).
  `clear_slot` and `vacuum_dead_slots` therefore became fallible — propagated at all four callers
  in `src/btree/mod.rs` and the `ClearSlot` redo arm in `src/wal/recovery.rs`.

- **Integration defects found and fixed by the orchestrator:**
  1. **Four mangled message strings.** `src/page/pax_leaf.rs` (`checked_col_start`),
     `src/wal/recovery.rs` (**both** new `CorruptWal` reasons) and `tests/cdc_tests.rs:2265`
     (a B12-era assertion) each contained a long run of literal spaces where a `\` line
     continuation belonged — i.e. operator-facing corruption messages reading
     `"... column directory                  extent [..]"`. All four rewritten with proper
     continuations. (Incidentally removed 2 pre-existing `fmt` diff locations in `recovery.rs`.)
  2. **F-034's `plan_gc` deviation was undocumented** — the batch fixed the parse defect but left
     the `min_available_commit_ts` choice unexplained, which is the half of F-034 that is actually
     a *requirement* deviation. Doc paragraph added (above).
  3. **A 7-location `cargo fmt` regression.** The new `tests/pax_page_tests.rs` tests introduced
     7 new `Diff in` locations (122 vs the 117 baseline). Fixed by running `rustfmt` on a copy and
     applying **only** the hunks inside the newly added region (line >= 462), keeping formatting
     changes scoped to the patch per `AGENTS.md`. `git diff --stat` confirms the file is still
     **225 insertions / 0 deletions**, i.e. no pre-existing line was reformatted.

- **Regression tests added** (7; all pass, and each targets the specific defect):
  `sql::opt::stats::tests::only_a_genuinely_consumed_row_id_marks_a_scan_batch_only` (asserts the
  bug's premise — `_row_id` is still *declared* on the unpruned scan — then that 3 queries that
  do not consume it stay `Linear` and 4 that do (project / filter / group / order) are
  `BatchOnly` at both the scan **and** the root);
  `cdc::manifest::tests::decode_reports_the_real_byte_offset_of_the_corruption` (6 crafted
  corruptions, every expected offset derived by hand from the documented layout and pinned by a
  length assertion, including the two cases where `offset: 0` is *correct*);
  `cdc::segment::tests::parse_segment_filename_accepts_only_sixteen_ascii_digits` (3 signed forms,
  5 wrong lengths, 5 non-digit forms incl. `U+0661`, 4 wrong prefixes/suffixes);
  `wal::manager::tests::empty_batch_append_is_rejected_and_consumes_no_lsn` (both entry points;
  asserts `next_lsn`, `pending`, `pending_commits` and `records_appended` are all untouched and
  that the next real append takes the LSN the rejection did not consume);
  `tests/sql_tests.rs::weight_is_a_reserved_column_name_but_not_a_virtual_column`;
  `tests/pax_page_tests.rs::undersized_column_extents_report_corrupt_page_instead_of_panicking`
  (two crafted pages — an `f64` column shifted 16 bytes forward, and a varlen column pointed at
  `page_size - bitmap_stride` with an emptied heap — each driven through **all eight**
  schema-aware entry points and required to report `CorruptPage`, after asserting `PaxLeafRef::new`
  still *accepts* them, which is the whole point);
  `tests/pax_page_tests.rs::overlapping_column_arrays_are_rejected_without_a_schema` (pins the
  schema-free ascending-offset precondition the new `end - start` capacity arithmetic rests on).

- **Evidence on the integrated tree (read-only `haiku` gate, after the three orchestrator fixes):**

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS, **0 warnings** |
| `cargo clippy --locked --all-targets` | 0 | 20 warnings at 11 locations, **exactly** the accepted pre-existing set (`manual_is_multiple_of`, `type_complexity`, `map_entry`, `let_and_return`, `manual_range_contains`, `needless_range_loop`) |
| `cargo test --locked --lib` | 0 | 327 / 0 |
| `cargo test --locked --test pax_page_tests` | 0 | 8 / 0 |
| `cargo test --locked --test sql_tests` | 0 | 8 / 0 |
| `cargo test --locked --test recovery_tests` | 0 | 18 / 0 |
| `cargo test --locked --test cdc_tests` | 0 | 23 / 0 |
| `cargo test --locked --all-targets` | 0 | **536 passed / 0 failed**, 23/23 binaries (529 + 7 new) |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 / 0 |
| `cargo fmt --all -- --check` | — | **115** `Diff in` locations — *below* the 117 baseline, and no new location in any file |
| `git status --short` | — | exactly the 21 expected files, no strays |

- **Plan deviations to record in the final report:**
  1. `WalFrame` gains a public `byte_offset: u64` field (exhaustive external constructors break).
  2. `PaxLeafMut::clear_slot` → `Result<()>` and `vacuum_dead_slots` → `Result<usize>`; new public
     `PaxLeafRef::{col_value_extent, validate_for_schema, try_col_slice, try_bool_col_bitmap,
     try_var_slots}`.
  3. `WalManager::append_batch` / `append_batch_buffered` now **error** on an empty slice.
  4. `_weight` is a reserved column name again — a `CREATE TABLE` that previously succeeded now
     fails. Release-note surface.
  5. `DbspCompat::BatchOnly` remains advisory by design; the decision and its reasoning are
     documented in `src/sql/ir/mod.rs` so a future reader cannot mistake it for a gate.
  6. **Owner follow-up:** `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md` has three stale
     statements (10-digit segment filenames, 32-byte footer, `next_oldest.min_commit_ts`).

### B16 — Test coverage restoration — **VERIFIED** (F-023, F-024, F-029, F-037)

#### F-023 — crash-matrix test repair — **VERIFIED**

- **Changed:** `tests/recovery_tests.rs` only (320 insertions / 156 deletions).
- **(a) not acted on.** Re-confirmed INVALID per §2: the plan's own C4 (`phase4a_plan.md:356`) is
  post-checkpoint stream continuity, which the existing test already did. That coverage is
  preserved verbatim in the new `cdc_crash_c4_*` test. No `checkpoint()` abort hook was added —
  inventing a stricter C4 than the plan specifies would have been a silent requirement change.
- **(c) split.** The monolithic `cdc_crash_recovery_matrix_c1_through_c6` became five named
  `#[test]`s, each with a doc comment naming its crash case and the property it proves:
  `cdc_crash_c1_delta_chunk_without_commit_marker_is_discarded`,
  `cdc_crash_c1_aborted_delta_chunk_is_discarded_and_later_commit_survives`,
  `cdc_crash_c2_c3_c5_torn_clog_tail_and_manifest_tmp_are_repaired`,
  `cdc_crash_c4_checkpoint_keeps_the_stream_seamless_across_wal_truncation`,
  `cdc_crash_c6_ddl_stream_is_reconstructed_from_the_wal`. C2/C3/C5 stay in one test because they
  share one fixture (tearing the active segment is what *forces* the WAL re-projection C3 asserts,
  and the stray `.tmp` must be swept by that same `open`). The shared `DbConfig` is now
  `cdc_crash_matrix_config()`. **Every original assertion is carried over unchanged** —
  orchestrator verified this line by line against the pre-split body.
- **(b) C1 is no longer half a test.** Two defects fixed: (i) the planted payload was
  `vec![1, 2, 3, 4]`, so a projection attempt would have failed on *decode*, not on commit status —
  the test could not tell the two apart. New helper `production_delta_chunk_payload` lifts the real
  payload that `prepare_commit_deltas`/`encode_cdc_entry` wrote into `wal.log` (via
  `WalManager::inspect_file`) and **asserts it decodes as exactly one `CdcEntry::ZSetDelta`**
  before planting it. (ii) The explicitly-**aborted** half was missing: the new test plants a valid
  chunk for `TxnId(999)`, appends `WalRecord::TxnAbort`, reopens, then makes a *real* later commit,
  and asserts the exact sequence `[ts1, ts2]` plus that no surviving batch is attributed to
  `TxnId(999)`. The no-marker half is kept as its own test.
- **(d) the tear is now proven, not assumed.** Before `Database::open` runs, the C2/C3/C5 test
  asserts the file shrank by exactly 5 bytes, then walks the segment with
  `SegmentReader::open(.., torn_len)` and asserts `ts2` is **absent**, the last intact frame is
  `ts1`, and the following read returns `Err`. Two independent layers.
- **Meaningfulness checks (reverted after each):** replacing `TxnAbort` with a `TxnCommit` →
  `left: [2, 3, 4] / right: [2, 4]` (the smuggled frame is caught); forcing the payload back to
  `vec![1,2,3,4]` → both C1 tests fail inside the helper with
  `InvalidSchema("CDC frame entry count 1 exceeds the 4 bytes available")` (the decodability
  assertion bites); `set_len(orig_len)` instead of `orig_len - 5` → fails the byte pin, and with
  that pin also removed, still fails the frame-level pin
  (`ts2=3 must have been torn out of the segment, found [1, 2, 3]`).
- **Gate (read-only `haiku`):** `cargo build --locked --all-targets` 0 / **0 warnings**;
  `cargo test --locked --test recovery_tests` **22 / 0** (was 18 — one test became five);
  `cargo test --locked --test cdc_tests` **23 / 0**; clippy has **no** warning pointing into
  `tests/recovery_tests.rs`; `cargo fmt --all -- --check` **115** with the file's 6 locations all
  pre-existing (lines 62-158, far above the rewritten block at 1288+); `git status --short` exactly
  the 22 expected files, no strays.

#### F-029 + F-037 — CDC test-assertion strength — **VERIFIED**

Grouped: one shared root cause (the plan's R46b bullets were asserted indirectly or not at all) and
one file. **No `src/` change was needed** — the brief required the implementer to stop and report
rather than edit production code, and it did not have to.

- **Changed:** `tests/cdc_tests.rs` only.
- **F-029(a) — direct signs.** `pure_zset_semantics_...` previously leaned entirely on the global
  `recon == snapshot` identity, which cannot localise a sign error. Now every Txn-1 INSERT is
  asserted at exactly **+1** (all four `t1` rows and the `t2` row), the UPDATE is asserted as the
  old tuple at **-1** *and* the new tuple at **+1** in the **same** frame, and both DELETEs at
  exactly **-1**. Expected keys are built with the pre-existing public `types::values_to_tuple`,
  not by re-running the consolidation path under test.
- **F-029(b) — the real float semantics, asserted.** The implementer checked the code rather than
  the audit's assumption: `OrdValue` orders `Float64` by IEEE-754 `total_cmp` (`src/types.rs:595`),
  so `-0.0 < +0.0` and the two are **distinct** Z-set keys. That is now asserted explicitly (both
  at +1, `txn1_t1.len() == 4`, and the UPDATE's `-1` landing on the `-0.0` key while the `+0.0`
  row stays at 0) instead of being left ambiguous. New test
  `same_transaction_nan_rows_fold_to_one_key_at_weight_two` inserts a bit-identical NaN row twice
  in one transaction (plus a `+0.0` row so the row count cannot pass degenerately) and asserts the
  frame emits **2** rows, the NaN key folds to weight **+2**, and the delta equals the MVCC
  snapshot Z-set.
- **F-029(c) — the dependency made explicit.** Both multi-table frames now assert
  `entries.len() == 2` and `table_id`s exactly `[t1, t2]` plus `t1 < t2`, matching
  `prepare_commit_deltas`' `table_ids.sort_unstable()`. The pre-existing `entries[0] == t1`
  assertions silently rode on that order; they no longer do.
- **F-029(d) — deterministic and provably non-vacuous.** The 5 ms `sleep` is gone. Two
  `std::sync::Barrier`s: `pre_gate` releases the main thread only once **all four** writers have
  committed their first transaction (so the snapshot is genuinely mid-flight), and the writers then
  park on `post_gate` until the aligned slot exists, so each writer's remaining `STEPS - 1` commits
  must arrive through the **tail**. Writers block *between* transactions, so none is in flight
  across `create_cdc_slot_with_snapshot` (which would be a different property — F-004's, already
  covered by `slot_creation_under_live_commits_stays_gap_free_...`). Added
  `tailed_deltas >= WRITERS * (STEPS - 1)` (= 136; ~136 observed) and
  `assert_ne!(snapshot_only, final_state)`, so the gap-free identity can no longer pass when the
  tail contributed nothing.
- **F-037(1) — slot durability actually tested.** `a_durable_slot_and_its_ack_survive_a_reopen`:
  durable slot, 6 commits, ack at the 3rd, drop, reopen — asserts slot count, name,
  `acked_commit_ts` and `table_filter` all survive, that `open_cdc_slot` resumes at exactly
  `acked_commit_ts + 1` (both the `commit_ts` list and the Z-set), and that a *post-reopen* ack is
  itself durable across a **second** reopen. The misleading "verify persistence across reopen"
  comment in the GC test was corrected to say what that test really checks and to point here.
- **F-037(2) — the two slot-name errors.** `CdcSlotNotFound` asserted for `open_cdc_slot`,
  `ack_cdc_slot` and `drop_cdc_slot` on a missing name; `CdcSlotAlreadyExists` for
  `create_cdc_slot` (twice, including a different `from_commit_ts`) and
  `create_cdc_slot_with_snapshot`; plus that a rejected re-creation left the original slot's
  watermark and filter untouched, and that `drop_cdc_slot` frees the name and is **not** idempotent.
- **F-037(3) — every `validate()` branch.** All **7** `InvalidConfig` branches asserted by message
  (orchestrator independently confirmed `src/cdc/mod.rs`'s `validate()` has exactly 7), plus
  default-is-ok, exact boundaries accepted (no off-by-one), and `Database::open` enforcing it.
- **F-037(4) — dead code removed.** `writers_done` was written and never loaded; removed. The
  barrier gate carries the intent. (`AtomicBool`/`Ordering` imports stay — two other tests use them.)
- **F-037(5) — DEVIATION from the audit's prescribed fix, and it is the right call.** The audit asked
  for a bounded `next_batch_blocking(Some(30s))`. That is **impossible as specified**: timeout
  expiry and `Database`-drop close both return `Ok(None)` (`src/cdc/reader.rs:124-146`), so
  `assert!(result.is_some())` could never hold, and introducing a timeout would *destroy* the
  drop-wakeup property the test exists to prove. The unbounded wait therefore stays inside the
  reader — it **is** the property — and the bound moved to the test's side of the handshake: the
  result travels over an `mpsc` channel and the main thread does
  `recv_timeout(30s).expect("Database::drop must wake ...")`, keeping the original `is_none()`
  assertion. A lost wakeup now fails in 30 s with a clear message instead of deadlocking `join()`
  for the lifetime of the CI job, which is exactly the harm F-037(5) named.
- **Meaningfulness checks: 11 local mutations, each reverted.** 10 failed immediately as intended
  (insert `+1 -> -1`; delete `-1 -> +1`; `len() 4 -> 3` for `+-0.0` distinctness;
  `[t1,t2] -> [t2,t1]`; tail bound raised past the real count — which incidentally measured ~136
  genuine tailed deltas; `assert_ne! -> assert_eq!` on snapshot-vs-final; NaN weight `2 -> 1`;
  reopened `acked_commit_ts + 1`; `CdcSlotNotFound -> CdcSlotAlreadyExists`; a `validate` needle).
  The 11th (recv timeout `30s -> 1ns`) still passed because the wakeup had already been delivered,
  so the implementer re-checked it properly by **simulating a lost wakeup** in the tailer thread:
  the test then failed at 30.1 s with
  `Database::drop must wake the unbounded next_batch_blocking(None) tailer: Timeout` instead of
  hanging. That is the F-037(5) property, demonstrated.
- **Gate (read-only `haiku`):** build 0 / **0 warnings**; `cargo test --locked --test cdc_tests`
  **27 / 0** on two separate debug runs **and** in release (these tests are concurrent, so the
  repeat runs are the flake check); `recovery_tests` **22 / 0**; `cargo test --locked
  --all-targets` **544 passed / 0 failed** across 23 binaries (536 + 4 new cdc + 4 new recovery);
  `cargo test --locked --release --test concurrency_tests` **8 / 0**; `cargo fmt --all -- --check`
  **115** with **no** location in `tests/cdc_tests.rs`; clippy's only mention of the file is the
  pre-existing `type_complexity` on the untouched `cdc_history_fixture` helper (already recorded in
  §6/B14's clippy-baseline note); `git status --short` exactly the 22 expected files.

#### F-024 — the four coverages the cutover deleted — **VERIFIED**

- **Changed:** `tests/dbsp_tests.rs` (+394), `src/dbsp/operator.rs` (+167, a new `#[cfg(test)]
  mod tests`), `src/dbsp/view.rs` (+71, likewise). **643 insertions / 0 deletions** — orchestrator
  confirmed nothing existing was touched, and no production item was made `pub`/`pub(crate)` to
  enable a test: both new modules reach the state they need through same-module private access,
  following the inline-test idiom already used in `src/cdc/log.rs` and `src/wal/manager.rs`.
- **Coverage 1 — `last_delta` on all three view types** (`tests/dbsp_tests.rs`). The repo had
  **zero** references to `last_delta` anywhere; these were the deleted tests' only subject.
  Restored with plain `insert`/`delete`/`update` against a real `Database` + registered view, and
  asserted as **exact `ZSet` equality** at every step rather than membership:
  `distinct_view_last_delta_reports_per_step_membership_transitions` (only the 0<->non-0 crossing
  is published: `+1` on first insert, **empty** on 1->2 and 2->1, `-1` on 1->0, and
  `{old: -1, new: +1}` for a projection-key-changing update),
  `group_by_view_last_delta_retracts_superseded_aggregate_rows` (`(-1, old_aggs) + (+1, new_aggs)`
  per touched group; a bare `-1` when a group empties; old-group-retracted / new-group-added on a
  group-key update), `join_view_last_delta_retracts_joined_rows_per_step` (+-1 per joined product,
  every product of an updated left row retracted and the new ones added in one step, and the
  bilinear `dA |><| dB` term exercised via a two-table transaction).
- **Coverage 2 — both adjacent join overflow guards** (`src/dbsp/view.rs`). No branch was left
  uncovered and **nothing was deleted**. `join_checked_delta_rejects_a_step_weight_outside_i64`
  drives `i64::MAX x 2` into the `i64::try_from` guard (`"join output delta weight overflow"`);
  `join_checked_delta_rejects_a_materialized_weight_outside_i64` seeds a materialized weight at
  `i64::MAX` so a perfectly representable `+1` delta trips the `checked_add` guard
  (`"join output weight overflow"`). Each also asserts the **one-below-the-ceiling neighbour
  succeeds**, so neither guard can be blanket-failing.
- **Coverage 3 — the AVG `> i128` f64 fallback** (`src/dbsp/operator.rs`). Asserts the fallback
  produces the **right number**, not merely that it does not panic: exact `assert_eq!` for
  `2^130 / 2^10 == 2^120` and for a negative numerator with a float term folded in (`-2^129`);
  1e-15 relative tolerance for the non-power-of-two `3 * i128::MAX / 7`; and one case reached
  through `apply` (an `Int64` row at weight `i128::MAX`) asserting `avg == 4.0` exactly. Every case
  first asserts `int_sum.to_i128().is_none()` so the test cannot silently drift onto the in-range
  path, and `avg_in_i128_range_does_not_use_the_decimal_fallback` pins the other side.
- **Coverage 4 — `"COUNT overflow"`** (`src/dbsp/operator.rs`). All four overflow variants
  (`Count` / `CountNonNull`, both signs) return `Error::SqlExec("COUNT overflow")`, with both `i64`
  boundaries still representable (no off-by-one). Plus
  `group_by_rejects_a_count_step_that_would_overflow_i64`, which restores the **intent** of the
  deleted 2-case loop: `IncrementalGroupBy::try_step` rejects during `prepare_step` **without
  mutating published state** — the mechanism the pre-WAL rejection depends on — and a retraction
  back under the ceiling then applies cleanly.
- **Three places the code's real semantics differed from the brief's assumption** (found by
  probing the implementation first, and asserted as they actually are):
  1. `DistinctView::apply_prepared` **early-returns on an empty delta**, so a commit whose
     projected delta cancels to zero is not a step at all: `steps()` does not advance and the
     *previous* step's `last_delta` stays published. Asserted directly.
  2. `JoinView` *does* apply a step with an empty delta (unmatched insert, or a left update with no
     surviving match): `steps()` advances while `last_delta()` is empty. Also asserted.
  3. A `GroupByView` delete that leaves the group alive emits `{old: -1, new: +1}` — the retraction
     is of the superseded *aggregate row*, so the Z-set key is `(group_key, agg_values)`, not a key.
  Per-step (non-cumulative) semantics are pinned explicitly: untouched keys must have weight `0` in
  `last_delta()` while still being present in `snapshot()`, with `steps()` monotonicity checked at
  every point.
- **Meaningfulness checks: 12 perturbations in two rounds, all restored.** Round 1 flipped the
  retraction sign in each of the three integration tests, swapped the join expectation to its
  *adjacent sibling* error string, swapped `"COUNT overflow"` for `"SUM(INT64) overflow"`, and moved
  the AVG expectation `2^120 -> 2^121` — exactly the 6 intended tests failed. The join swap is the
  important one: it proves the two adjacent branches at `view.rs:490-500` are genuinely
  distinguished rather than collapsing onto one message. Round 2 perturbed the assertions round 1
  did not reach (the per-step "untouched key is 0" checks in all three integration tests, a
  `"COUNT  overflow"` typo, the AVG divisor `7.0 -> 7.5`, and a seeded group-by weight `1 -> -1`) —
  again exactly the 6 remaining tests failed. **Every new assertion is load-bearing.**
- **Gate (read-only `haiku`, plus the orchestrator's own fmt-scoping check):** build 0 /
  **0 warnings**; `cargo test --locked --lib` **335 / 0** in debug **and** release; `dbsp_tests`
  **8 / 0**; `group_commit_tests` **9 / 0**; `hint_sweeper_tests` **11 / 0**;
  `cargo test --locked --all-targets` **555 passed / 0 failed** across 23 binaries (544 + 11 new);
  release `concurrency_tests` **8 / 0**; clippy has **no** warning in `src/dbsp/view.rs`,
  `src/dbsp/operator.rs` or `tests/dbsp_tests.rs`; `cargo fmt --all -- --check` **115**, and the
  orchestrator independently confirmed by correlating every `Diff in` location against
  `git diff -U0`'s added-line set that **no** location falls in new code (`tests/dbsp_tests.rs`'s 8
  locations are all at lines 65-268, far above the new tests).

**B16 is complete: F-023, F-024, F-029 and F-037 are all VERIFIED.**

### B17 — Docs and CLI verification — **VERIFIED** (F-025, F-031)

#### F-031 — `pax-inspect` can now detect a CDC defect — **VERIFIED**

- **Changed:** `src/bin/pax-inspect.rs` (+318), `tests/recovery_tests.rs` (+78, one new test).
- **Half A (R25).** `cmd_summary` now prints `Next View Id` and `CDC Flushed TS`, in the existing
  17-column label style, between `Next Commit TS` and `Tables`. Both come from the `MetaPageData`
  the function already had; nothing else on disk reveals them, which is the point — an operator
  diagnosing a stalled view or CDC consumer had no other source.
- **Half B (R46c).** New step 6, `verify_cdc_log(db_dir)`. It decodes `cdc/manifest.current` with
  `std::fs::read` + `CdcManifest::decode` and **deliberately does not call `CdcLog::open` or
  `load_manifest`**: both of those *recover* (adopt a `manifest.<seq>.tmp`, truncate torn tails,
  rewrite the manifest), and an operator inspecting a directory after a crash must be handed a
  report, not a repair. Verified per segment: file length against `byte_len` (exact for sealed) /
  `>= data_end_offset` for the active one; then `SegmentReader` walks and CRC-verifies **every**
  frame, asserting strict `commit_ts` ascent, each frame inside `[min_commit_ts, max_commit_ts]`,
  `first == min`, `last == max`, and the frame tally equal to `frame_count`. Manifest-level:
  strictly ascending `seg_id`, non-overlapping ascending `commit_ts` ranges (frame-bearing segments
  only, matching `CdcLog::open`), `next_seg_id` above every present `seg_id`, and
  `min_available_commit_ts` not above the oldest retained frame.
- **The `[WARN]`-vs-fail split is the design decision worth recording.** Five states a crash
  legitimately leaves behind are warnings, matching how step 4 already treats a corrupt WAL tail:
  an unreferenced `.clog`, a *missing* referenced segment (B4 drops it and its successors as a
  truncated tail), bytes past an active segment's `data_end_offset` (appended but not yet
  manifested, or a seal interrupted before the manifest write), a `flushed_commit_ts` above the
  newest on-disk frame (B4 reconciles it down and refills from `wal.log`), and a slot whose history
  retention GC has already evicted. Everything else — a failed CRC32C, a file shorter than the
  manifest claims, a broken ordering invariant — is a defect no crash sequence produces, and fails.
  A missing or empty `cdc/` prints `[OK] No CDC log present (...), skipped.` so
  `run_pax_inspect_verify` keeps passing on fixtures that wiped it.
- **Private API, visibility left alone:** `cdc::segment::verify_sealed_trailer` is private. It was
  **not** made public. Its footer-vs-tally cross-check is reconstructed from the frame walk
  instead, and `SegmentReader::open(.., sealed = true, ..)` still covers footer magic, footer
  CRC32C, `index_offset` bounds and sparse-index magic/length — and because a sealed reader derives
  its data end from the footer's `index_offset`, a matching frame tally also proves footer and
  manifest agree on where frame data ends.
- **Detection proven manually** (temp dirs since removed): pristine copy `exit 0` with
  `[OK] CDC log verified (1/1 manifest segment(s) read, 4 frames, all CRC32C valid, 0 slot(s))`;
  one flipped payload byte → `exit 1`, `frame CRC32C mismatch (expected 0x2bf841ef, got
  0xd4f841ef)`; one flipped byte in `manifest.current` → `exit 1`, `manifest CRC32C mismatch`;
  a segment truncated 345 → 300 bytes → `exit 101`,
  `shorter than the manifest's data_end_offset 345: durably recorded frames are gone`. Also
  exercised: `cdc/` deleted and `cdc/` empty (both skip and PASS), and a stray
  `seg_0000000000000007.clog` (`[WARN]` only, still PASS).
- **Regression test:** `pax_inspect_verify_rejects_a_cdc_segment_with_a_corrupt_frame` — asserts the
  pristine fixture passes first (so the negative case proves something), flips the first payload
  byte (the case *only* a CRC can catch: length, manifest and every structural offset still agree),
  requires a non-zero exit naming `CRC32C mismatch`, and then asserts the segment bytes are
  **byte-identical afterwards**, pinning the read-only contract.
- **Gate (read-only `haiku`; test total re-counted by the orchestrator):** build 0 / **0 warnings**;
  `recovery_tests` **23 / 0**; `cargo test --locked --all-targets` **556 passed / 0 failed** across
  23 binaries (555 + 1 new); release `concurrency_tests` **8 / 0**; `cargo fmt --all -- --check`
  **115** with `src/bin/pax-inspect.rs` still at exactly its 13 pre-existing locations; clippy's
  only two hits in the file are the pre-existing `needless_range_loop` pair (verified by reading
  the lint kind, not just the line numbers).

#### F-025 — documentation brought back in line with the code — **VERIFIED**

- **Changed:** `docs/STORAGE_FORMAT.md` (+59/-6), `docs/ARCHITECTURE.md` (+13/-9),
  `docs/IMPLEMENTATION_PLAN.md` (+28/-8), new `tests/docs_tests.rs`. **No `src/` file touched**;
  `plans/` and `specs/` deliberately untouched (requirements documents).
- **Part 1 — the four mismatches, each re-verified at source:**
  1. `ViewCatalogEntry`: the doc said `definition_sql` / `checkpoint_commit_ts`; the code
     (`src/page/meta.rs:192-211`) has **`sql_definition`** / **`created_at_commit_ts`**, the latter
     being the view's *creation* `commit_ts`. Both corrected, with a note that view **progress**
     lives in `cdc/manifest.current`, not in the catalog — the misleading half of the old name.
  2. Same entry: the real field is **`source_table_ids`** and `encode` writes a `u32` **count
     prefix**; documented as `source_table_count: u32` + that many `table_id: u32`, plus the
     `name_len` / `sql_definition_len` prefixes `encode_str` actually writes.
  3. WAL record 6 `LeafCompaction`: the doc said `retired_count: u32` + overflow chain *heads*; the
     code (`src/wal/record.rs:294`) calls `encode_drop_page_list`, i.e. a `page_encoding: u8`
     discriminator over **whole** chains. Row 6 rewritten, row 8 normalised, and **one shared
     paragraph** added covering records 6/8/12 with the real encoding-selection rule
     (`4 * count <= bitmap_len`) and the decoder's three rejections (non-ascending list, empty
     bitmap, `PageId(0)`/`PageId(1)`).
  4. §8.2 had **no byte layout at all**, so the manifest was unparseable from the spec. Expanded in
     §8.1's table style: the 12-byte header with the CRC's true coverage (bytes `12..EOF` only),
     the body scalars, `segment_count`, the fixed **45-byte** `CdcSegmentMeta` field by field
     including `sealed: u8`, `slot_count`, and `CdcSlot`'s length-prefixed name +
     `acked_commit_ts` + `has_table_filter` tag + conditional count/ids — plus the count-bounding
     (B9/F-011) and trailing-byte rejection, and the manifest-before-sweep / `.tmp`-adoption
     ordering (B4/F-006). Orchestrator cross-checked every claim against `src/cdc/manifest.rs`;
     all consistent with the B4/B9/F-033 fixes.
- **Part 2 — the stale documents:**
  - `ARCHITECTURE.md` **corrected** (it describes the system as it is) at lines 8, 55, 88, 230, 249
    and 301, and a `src/cdc/` node with its two real inbound edges was added to the layered diagram
    — CDC was absent from it entirely.
  - `DBSP_ZSETS.md` **needed no change, and the brief's premise about it was wrong**: it contains
    zero removed identifiers and its §2 already describes the three-layer CDC architecture
    correctly. Its live claims were spot-verified against the code instead
    (`ArrowZSetBatch { batch, weights }`, `filter_by_predicate`/`project`, the three slot/reader
    entry points, `register_group_by_view`'s signature, the `AggSpec` variants, the 64 MiB / 4 GiB
    CDC defaults) — all match.
  - `IMPLEMENTATION_PLAN.md` **bannered as historical** rather than rewritten. The ADRs' value is
    the recorded *why*; rewriting them would destroy the record *and* misreport what was decided.
    The banner names the pre-Phase-4A design and what superseded it. On top of that, only what a
    reader would take as **current API** was corrected: ADR-6 gained a `Status: Superseded` bullet
    with its original decision preserved in substance, ADR-3 and ADR-4 gained inline superseded
    notes, and the layer-4 blueprint row plus three verification-matrix rows lost claims about
    tests that no longer exist.
- **Part 3 — the grep gate.** The audit asked for a **CI** grep gate; this repository has **no CI
  configuration** (verified: no `.github/`, no CI script), so the equivalent ships as an in-repo
  test, `tests/docs_tests.rs::docs_do_not_mention_identifiers_removed_from_src`. It walks
  `docs/*.md` and fails naming file, line and identifier, driven by an explicit
  `FORBIDDEN_IDENTIFIERS` list of 5 entries (`diff_zset`, `snapshot_zset`, `insert_weighted`,
  `add_weight`, `UpdateWeight`), **each with a one-sentence reason** and a header comment
  explaining how to extend it. `std`-only, no new dependency, located via
  `env!("CARGO_MANIFEST_DIR")`.
- **Known consequence of the gate's design, accepted deliberately:** because it scans *every*
  `docs/*.md`, even a **historical** mention of a removed name fails it. Historical references in
  `IMPLEMENTATION_PLAN.md` are therefore prose descriptions rather than greppable identifiers, and
  the test's header states that rule. The trade-off is intentional — a greppable name reads as a
  live API to humans and tooling alike — but it is a constraint on future doc edits and belongs in
  the final report.
- **Six wrong doc claims the audit did not list, found and fixed:** `ARCHITECTURE.md:33` named a
  `DiffSelection` type that exists nowhere in `src/`; `:88`'s ASCII leaf diagram still drew
  `weights [i64; N]` among the typed column arrays (the audit cited only the prose at `:8`);
  `:147` claimed historical snapshots register their read timestamp with the GC horizon, which
  `TxnManager::snapshot_at` does not do; `:149` described a per-leaf signed difference-scan API that
  does not exist (the real path is view seeding via `ArrowZSetBatch::from_unweighted`, all `+1`);
  `:230`'s WAL table omitted `LogicalDeltaChunk`/`LogicalDdl` entirely; and
  `IMPLEMENTATION_PLAN.md`'s ADR-4 named an `UpdateInPlace` record that shipped as `UpdateColumns`.
- **Also verified and deliberately left alone** (so the final report can say the spec was checked,
  not just patched): `STORAGE_FORMAT.md` §8.1 (32 B segment header, 28 B frame header with the CRC
  over `commit_ts || txn_id || payload_len || payload`, 36 B footer, `CIDX`), §1's
  CRC32C-with-bytes-`4..8`-zeroed rule, §2's meta-page offsets, and the 56-byte PAX leaf header.
- **Meaningfulness check:** two forbidden identifiers injected into `docs/SQL.md` (a file otherwise
  never touched) — the test failed with `2 documentation reference(s)...`, naming `docs/SQL.md:5`
  for each with its reason. `SQL.md` restored and confirmed byte-identical via `git diff`.
- **Gate:** the final full-suite run (below) is also F-025's gate.

**B17 is complete: F-025 and F-031 are both VERIFIED. All 42 audit findings are now dispositioned.**

## 7. Final status — remediation complete

**All 17 batches (B1-B17) are VERIFIED. All 42 audit findings are dispositioned**, plus 2 newly
discovered findings recorded as DEFERRED (F-043, F-044). No item is half-finished; no item is
BLOCKED. `review/e82b170/REMEDIATION_REPORT.md` carries the Phase 5 report.

**Disposition:** all **42** findings VERIFIED on the integrated tree (1 Critical, 8 High,
20 Medium, 13 Low); one *sub-issue*, F-023(a), was judged partially invalid and deliberately not
acted on (§2) while F-023's other three sub-issues were fixed; 0 blocked; 2 newly discovered and
deferred with reasons (§5).

### Final validation on the final tree (read-only `haiku` agent)

| Command | Exit | Result |
| :-- | :-- | :-- |
| `cargo build --locked --all-targets` | 0 | PASS, **0 warnings** |
| `cargo clippy --locked --all-targets` | 0 | 11 locations in exactly the **6 accepted pre-existing** lint kinds (`manual_is_multiple_of` x3, `type_complexity` x2, `map_entry`, `needless_range_loop` x2, `manual_range_contains`, `let_and_return`) |
| `cargo test --locked --all-targets` | 0 | **557 passed / 0 failed**, 24 test binaries |
| `cargo test --locked --release --lib` | 0 | 335 / 0 |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 / 0 |
| `cargo test --locked --release --test cdc_tests` | 0 | 27 / 0 |
| `cargo test --locked --release --test recovery_tests` | 0 | 23 / 0 |
| `cargo test --locked --test docs_tests` | 0 | 1 / 0 |
| `cargo fmt --all -- --check` | 1 | **115** `Diff in` locations vs the **119** pre-existing baseline; no new location in any file |
| `SIGABRT` / `panic in a destructor` / `non-unwinding panic` / `core dumped` / `leaked` / `timed out` | — | **none anywhere** in the debug or release runs |

Baseline for comparison was **472** passing tests at `ca96a4f`; the final tree has **557**, i.e.
**85 net new regression tests**. `cargo fmt` went *down* from 119 to 115 pre-existing locations.

### Orchestrator's own final integration checks (not delegated)

- `git diff` of `src/` + `tests/`: **no** `TODO`, `FIXME`, `XXX`, `HACK`, `todo!()` or
  `unimplemented!()` introduced anywhere.
- **No `#[ignore]`** on any test in the repository.
- **No new `#[allow(...)]`** suppression introduced by any batch.
- `git status --porcelain`: **28** modified tracked files + **2** untracked
  (`tests/docs_tests.rs`, intended and new in B17, and `review/e82b170/REMEDIATION_REPORT.md`) —
  no strays, no leftover scratch files.
- Test totals reconciled by hand at every gate (two `haiku` reports mis-parsed the per-binary
  `test result:` lines; the orchestrator re-summed them — the authoritative numbers are the ones
  above).

### Files changed (30 total)

`src/bin/pax-inspect.rs`, `src/btree/mod.rs`, `src/cdc/log.rs`, `src/cdc/manifest.rs`,
`src/cdc/mod.rs`, `src/cdc/segment.rs`, `src/cdc/codec.rs`*, `src/db.rs`, `src/dbsp/operator.rs`,
`src/dbsp/view.rs`, `src/error.rs`, `src/lib.rs`, `src/mvcc/txn.rs`, `src/page/meta.rs`*,
`src/page/pax_leaf.rs`, `src/sql/binder.rs`, `src/sql/ir/mod.rs`, `src/sql/opt/stats.rs`,
`src/wal/manager.rs`, `src/wal/record.rs`, `src/wal/recovery.rs`, `docs/ARCHITECTURE.md`,
`docs/IMPLEMENTATION_PLAN.md`, `docs/STORAGE_FORMAT.md`, `tests/cdc_tests.rs`,
`tests/dbsp_tests.rs`, `tests/docs_tests.rs` (new), `tests/pax_page_tests.rs`,
`tests/recovery_tests.rs`, `tests/sql_tests.rs`.
(*already committed in `38bad2e` as part of B1-B11.)

**Commit state:** B1-B11 are committed as `38bad2e`. B12-B17 are **uncommitted** in the working
tree, as is this document and `REMEDIATION_REPORT.md`. Committing was not requested and has not
been done; nothing has been pushed.

### Standing lessons (carried from the batch log)

1. *(B11)* Never route a test's expected value through the function under test. Independently
   verify every "red pre-fix" claim by actually reverting the fix.
2. *(B12)* Never apply an audit's suggested fix without checking it against findings already
   closed. F-015's suggested fix would have silently reopened F-004.
3. *(B13)* Before shipping a change that relaxes an ordering constraint, prove the field it depends
   on is genuinely unused — grep `src/`, `tests/` **and** `src/bin/`.
4. *(B13)* When a fix is performance-only, say so and assert equivalence. Never write wall-clock
   latency assertions — they flake.
5. *(B15)* A batch found already-implemented in the tree still needs the full orchestrator pass:
   three real defects were caught only by reading the diff line by line and correlating
   `cargo fmt --check` locations against `git diff -U0`'s added-line set.
6. *(B15)* "Wire or document" can correctly resolve to *document* — but only after finding where
   the real gate lives and saying so in the code.
7. *(B16/F-037, B17/F-025)* An audit's prescribed fix can be impossible or wrong on its own terms
   (a bounded `next_batch_blocking` cannot distinguish timeout from close; `DBSP_ZSETS.md` was not
   actually stale). Verify the remedy at source, not just the finding, and report the divergence
   instead of forcing the prescription.
