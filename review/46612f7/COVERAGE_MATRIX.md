# Review coverage matrix — commit `46612f7` (Phase 3, Component 1)

Reviewed state: `git worktree` pinned at `46612f7` (verified `src/exec/batch.rs` is
byte-identical at `46612f7` and at `HEAD`/`f02c07b`, so the file reviewed *is* the
delivered Component 1 code). `src/exec/mod.rs`, `src/db.rs` and `src/lib.rs` received
further additions in components 3-6; those additions were read for cross-cutting impact
but are **out of scope** for this review.

## Code coverage of the review

| Area | Unit of code | Lines | How it was reviewed | Depth |
|------|--------------|-------|---------------------|-------|
| `ExecBatch` constructors & accessors | `batch.rs:34-123` | 90 | Line-by-line read + probes F05/F06 | Full |
| `ExecBatch::filter` | `batch.rs:126-165` | 40 | Read + mutation M5 + probe F03 (retention) | Full |
| `ExecBatch::take` | `batch.rs:170-199` | 30 | Read + probe F05 (3 shapes incl. panic) + traced its one HEAD caller (`pipeline/join.rs:826`) | Full |
| `ExecBatch::slice` | `batch.rs:118-123` | 6 | Read + OOB panic probe | Full |
| `ExecBatch::negate` | `batch.rs:202-220` | 19 | Read + `i64::MIN` overflow probe | Full |
| `ExecBatch::drop_zero_weights` | `batch.rs:223-235` | 13 | Read + mutation M8 + 0-column probe | Full |
| `ExecBatch::compact_views` | `batch.rs:239-245` | 7 | Read + mutation M2 + probe F03 | Full |
| `ExecBatch::concat` | `batch.rs:251-278` | 28 | Read + mutation M4 + probes F03/F06 | Full |
| `ExecBatchCoalescer` | `batch.rs:289-420` | 132 | Read + 300-trial randomized differential fuzz (F10) + 200-trial 0-column fuzz (F11) + mutation M6 + probes F01/F02/F04/F06/F07 | Full |
| `zero_col_record_batch` | `batch.rs:424-431` | 8 | Read + exercised by every 0-column probe | Full |
| `compact_byte_view_record_batch` | `batch.rs:434-463` | 30 | Read + probe F03; compared against pre-existing `detach_full_batch` / `compact_byte_view_columns` | Full |
| `arrow_schema_from_types` | `batch.rs:466-472` | 7 | Read + used by all probes | Full |
| `arrow_schema_from_metas` | `batch.rs:475-481` | 7 | Read only — **no test anywhere, no caller anywhere** | Read-only |
| `arrow_type_to_fdb` | `batch.rs:484-499` | 16 | Read + verified exact inverse of `DataType::to_arrow_type` (`src/types.rs:221-233`) + Date32 error probe F09 | Full |
| `value_to_array` | `batch.rs:502-541` | 40 | Read + scalar/NULL/lossy-coercion probes | Full |
| `rows_to_record_batch` | `batch.rs:546-708` | 163 | Read + round-trip probe, nullability probe, coercion probes, 0-row bypass probe F09 | Full |
| `extract_value_at` | `batch.rs:711-794` | 84 | Read + per-type round-trip + OOB + unsupported-type probes; compared against `ColumnReader` (`src/sql/types.rs:620-719`) | Full |
| `ExecutionConfig` + defaults | `exec/mod.rs:40-125` | 80 | Read + every default checked against plan §1 **and** spec §10.1 verbatim + validation probes F08 + mutations M1/M3 | Full |
| `ExecutionStats` / `AtomicExecutionStats` | `exec/mod.rs:127-198` | 80 | Read + memory-ordering analysis + counter-population audit at `HEAD` | Full |
| `compact_byte_view_columns` refactor | `exec/mod.rs:346-350` | 5 | Read + clone-cost analysis | Full |
| `DbConfig` cutover | `db.rs:60-101, 176, 1257, 1294, 2343, 2368, 2396, 2998, 3044` | 32 | Read every call site + repo-wide grep for stale `scan` refs + mutation M1 | Full |
| `src/lib.rs` re-exports | `lib.rs:29-34` | 4 | Read + verified each symbol resolves | Full |
| Component 1 unit tests | `batch.rs:796-1088`, `exec/mod.rs:1506-1556` | 345 | Read + 8 mutation probes to measure what they actually assert | Full |
| Test-site config migration | 5 `tests/*.rs` files | 15 | Read each diff hunk | Full |

**Not reviewed (out of scope):** `src/exec/vec_expr.rs`, `src/exec/pipeline/*`,
`src/sql/*` (components 2-6), `OwnedPaxCursor` (component 4). These were inspected only
far enough to determine which Component 1 APIs they consume (REPORT §6) and whether any
Component 1 contract is violated downstream (REPORT §7).

## Verification actions performed

| Action | Command | Result |
|--------|---------|--------|
| Debug build, all targets | `cargo build --locked --all-targets` | Clean, no warnings |
| Debug test suite | `cargo test --locked --all-targets` | 21 test binaries, 258 tests, 0 failures (`logs/`) |
| Release test suite | `cargo test --locked --release --all-targets` | 21 binaries, 0 failures (`logs/release_all_targets.log`) |
| Doctests (NOT covered by `--all-targets`) | `cargo test --locked --doc` | 2 passed (incl. the updated `DbConfig` doctest) |
| Lint | `cargo clippy --locked --all-targets` | 10 warnings, **0 in any file touched by this commit**; all 10 pre-exist in `src/page/mod.rs`, `src/wal/*`, `src/bin/*`, `tests/mvcc_tests.rs`, `tests/vectorized_scan_tests.rs:69` (line untouched by the diff) |
| Format | `cargo fmt --all -- --check` | **Fails.** 124 `Diff in` blocks; **2 are new** — `src/lib.rs:28` and `tests/dbsp_tests.rs:13` (C1-F19). Isolated against a second worktree at the parent `a1111ca` (122 blocks): `src/lib.rs` 0→1, `tests/dbsp_tests.rs` 15→16, every other file unchanged. `src/exec/batch.rs` is clean |
| Behavioural probes | `tests/comp1_findings_probe.rs` (11 tests) | 11/11 pass; 9 reproduce findings, 2 are correctness controls; `logs/probe_output.log` |
| Mutation probes | 8 mutations | 5 caught, 3 not caught; `probes/mutations.md` |
| Fmt baseline isolation | `cargo fmt --all -- --check` in a worktree at `a1111ca` | 122 blocks vs 124 at `46612f7`; worktree removed afterwards |

Both throwaway worktrees were removed and the main repository was verified clean
(`git status --short` empty) after all probes and mutations were reverted.
No application code was modified.
