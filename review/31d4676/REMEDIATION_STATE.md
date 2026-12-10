# Phase 4B remediation state

Baseline: `5a3d0575270d3543590ba843cc2e8e3bf35ba9dc`, branch `main`, clean working tree at entry. The original audit is the sole file initially present under this directory. The baseline uses Rust/Cargo 1.95.0 and the repository lockfile. Baseline verification on Linux: `cargo build --locked`, `cargo check --locked --all-targets`, `cargo clippy --locked --all-targets`, and `cargo test --locked --all-targets` passed (576 tests across 25 binaries, including seven SQL spill tests). Clippy reported existing warnings. `cargo fmt --all -- --check` exited 1 with pre-existing formatting differences across the repository.

The host supplied the active orchestrator session. Available runtime tools expose no mechanism to select or independently verify the orchestrator's model or reasoning effort from inside this session. Remediation and verification use the configured `sol_remediator` (GPT-6.2 Sol, high) and `luna_verifier` (GPT-6 Luna, high) roles respectively.

## Execution order and checkpoints

1. Shared contracts: F-020, F-018/F-024, F-028.
2. Storage security: F-011/F-012, followed by F-027 so the format notes describe the final directory contract. Run a spill-core and SQL lifecycle milestone.
3. Scheduler and shared I/O: F-009, F-022, F-017, F-013, F-021, F-010. Run a scheduler, operator, and spill-suite milestone.
4. Join, sort and window semantics: F-001/F-002, F-003, F-004, F-019, F-008, F-007, F-014.
5. Aggregation and merge: F-023, F-015, F-005, F-006, F-016.
6. Coverage and integration: F-025, F-026. Run final full validation.

## Backlog

| ID | Sev | Req | Status | Deps | Files | Verification (tree + evidence) | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| F-020 | Medium | R01 | VERIFIED | — | `memory.rs` | HEAD + blob `40be9ca`; 5 debug + 5 release unit tests, 8 release concurrency tests, scoped check/clippy/rustfmt and diff check passed | Query charge is retired before manager capacity is released. Charged transfers check manager identity in all builds. |
| F-018 | High | R03, R04 | VERIFIED | — | `codec.rs`, `run_file.rs` | Diff `4c18b89`: 9 run-file unit tests and scoped check, clippy, rustfmt, diff checks passed | Validates packed offsets, sorted keys, index ranges, and decoded fences. |
| F-024 | Medium | R04 | VERIFIED | F-018 | `run_file.rs` | Diff `4c18b89`: same run-file gate, including standalone offset and append rejection | Standalone writes require an empty regular file at offset zero. Appends validate schema and reject invalid keys before writing. |
| F-027 | Low | R07, R22 | PENDING | F-018, F-011 | `spill/mod.rs`, `run_file.rs`, `STORAGE_FORMAT.md` | — | The spill-directory integration covers the configured-root documentation. Shared read-error mapping and descriptor integrity documentation remain open. |
| F-028 | Low | R07 | VERIFIED | — | `pipeline/mod.rs`, `sql/executor.rs`, `tests/spill_tests.rs` | Diff `cb512e3`: regression and 30 vectorized tests passed, check/clippy passed, scoped formatting matches baseline. Test-only diff `8a3c847` reproduced q_2 vs q_1 | Lazy polls reuse the eager breaker context's spill ID. Each prepared execution allocates a fresh ID. |
| F-011 | High | R02 | VERIFIED | — | `db.rs`, `manager.rs`, `exec/mod.rs`, `tests/spill_tests.rs` | Diff `6df70bc`: namespace lifecycle, manager, hygiene, debug and release concurrency, check, clippy, and scoped format passed | Configured roots have per-database namespaces. The namespace lock spans live manager and file ownership, including orphan sweeps. |
| F-012 | High | R02 | VERIFIED | F-011 | `manager.rs`, `tests/spill_tests.rs` | Diff `6df70bc`: two namespace regressions passed under umask `022`, including new Unix modes and legacy directory repair | Owner-only Unix creation modes. Legacy permission repair applies to database-managed namespace directories. |
| F-009 | High | R08, R18 | PENDING | — | `scheduler.rs` | — | Stop becomes a stage-wide Boolean before the downstream EOF loop. |
| F-022 | Medium | R01, R02, R08, R18 | PENDING | F-009 | `scheduler.rs`, `join.rs` | — | Pull termination retains executor locals and handles. The join mode retains root readers. |
| F-017 | High | R05 | PENDING | — | `merge.rs` | — | Exhaustion clears the only stored RAM source. |
| F-013 | High | R01, R04–R06, R09, R10, R15 | PENDING | F-018, F-020 | `merge.rs`, `hash_part.rs`, `run_file.rs`, `spool.rs` | — | Decode and scatter precede admission. Reader/writer state and merge overlap are undercounted. |
| F-021 | Medium | R01, R10–R12, R14, R15, R17 | PENDING | F-020, F-013 | `memory.rs`, `sort.rs`, `window.rs`, `agg.rs`, `join.rs` | — | Ratio clamp and equality disagree with the plan. Fixed local thresholds and join admission bypass global pressure. |
| F-010 | High | R01, R08, R18 | PENDING | F-009, F-022 | `scheduler.rs`, `join.rs` | — | One synchronous Grace flush can enumerate all matches before a pull returns. |
| F-001 | High | R19 | PENDING | F-010 | `join.rs` | — | Cross-family path sets matched before applying the residual and never records residual NULL. |
| F-002 | High | R17, R19 | PENDING | F-001 | `join.rs` | — | All-build fallback writer starts at the mixed-family suffix. Probe routing skips the per-row NULL gate. |
| F-003 | High | R18–R20 | PENDING | F-010 | `join.rs` | — | Spilled Single streams the first match before ruling out a second build-block match. |
| F-004 | High | R10, R11, R15 | PENDING | F-013 | `sort.rs`, `window.rs` | — | Dynamic encoding declines to create a run after prior runs already exist. |
| F-019 | Medium | R09, R15 | PENDING | F-018 | `spool.rs`, `window.rs` | — | Fixed run weight mode conflicts with mixed batches. Spool takes the transition batch schema. |
| F-008 | High | R16 | PENDING | F-004 | `window.rs` | — | FIRST_VALUE omitted from peer demand. Unordered rank and eager operand evaluation diverge. |
| F-007 | High | R16 | PENDING | F-008 | `window.rs` | — | Oversized evaluator rejects LEAD, bounded non-prefix frames, and LAG offsets over 4096. |
| F-014 | High | R01, R10, R11, R15–R18, R20 | PENDING | F-013, F-007, F-010 | `sort.rs`, `window.rs`, `join.rs` | — | Several paths retain state beyond reservation or ignore rejection. |
| F-023 | Medium | R01, R12–R14 | PENDING | — | `agg.rs` | — | Recursive tail copy loops do not poll cancellation. |
| F-015 | High | R01, R12–R14 | PENDING | F-013, F-020 | `agg.rs` | — | Replay only reacts to rejection when extra blocks/depth remain. Weight drain expands pieces in one allocation. |
| F-005 | High | R12, R13 | PENDING | F-015 | `agg.rs` | — | Spill reassociates float partials and reduces DISTINCT by hash order. |
| F-006 | High | R01, R13 | PENDING | F-015, F-005 | `agg.rs` | — | Ungrouped spill is restricted to one DISTINCT spec. Grouped replay cannot split one hot group's set. |
| F-016 | High | R01, R05 | PENDING | F-013, F-017 | `merge.rs` | — | Full key groups and canceled prefixes keep retired blocks and exceed batch limits. |
| F-025 | Medium | R23 | PENDING | Core and operator fixes | Spill and pipeline unit suites | — | Block-CRC fixture writes into the schema. Several contract branches lack assertions. |
| F-026 | Medium | R24–R28 | PENDING | Operator fixes | `tests/spill_tests.rs` | — | Existing SQL fixtures omit required sizes, shapes, branches, and live cancellation. |

## Decisions and integration log

- The audited implementation is `31d4676`. The current revision adds the audit and documentation and leaves its spill implementation in place.
- Verification gates use the current cumulative working tree. Source scope and command evidence are recorded with each completed batch.
- The runtime default inherited conversation context for the initial specialists. Later specialists start from isolated, finding-specific handoffs.
- The run file and codec batch passed 19 spill unit, 10 codec unit, seven SQL spill, and 27 CDC integration tests on diff `c1260d9`. A formatting-only correction to the append-mode test was reverified on `4c18b89`. The remaining codec formatting difference matches baseline.
- F-011/F-012 use a persistent advisory lock per namespace, held through the last manager or file handle. Unix permission repair applies to database-managed legacy directories. Legacy flat runs at configured roots are outside the namespace sweep. Advisory locking support and a trusted parent path remain deployment assumptions.
- The user requested an end-to-end integration checkpoint after the spill-directory batch. `docs/ARCHITECTURE.md`, `docs/SQL.md`, and `docs/STORAGE_FORMAT.md` describe the integrated layout. The cumulative gate is running on diff `fb3eedb`. The next remediation batch is F-027.
