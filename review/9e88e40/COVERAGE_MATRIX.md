# Review Coverage Matrix — Commit `9e88e40` (Phase 3 Plan Component 4)

## 1. Investigation Agents Executed (Serially)

| Order | Reviewer Role | Scope Covered |
| :---: | :--- | :--- |
| 1 | **Scan Sources & Helpers Reviewer** | `src/exec/pipeline/scan.rs` (all 6 sources + 5 helpers), `src/exec/mod.rs` (`OwnedPaxCursor`, `PaxCursorCore`), `src/db.rs` (`open_owned_pax_cursor`, `next_owned_pax_batch`), `src/sql/expr.rs`, `src/sql/types.rs`, `src/index/key.rs`, `src/sql/executor.rs` (`9e88e40` & `HEAD`). |
| 2 | **Spool & Streaming Ops Reviewer** | `src/exec/pipeline/spool.rs` (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`, `ResultBuffer`, `ResultSink`, `FilterOp`, `ProjectOp`, `NegateOp`, `LimitOffsetOp`) and interactions with `src/exec/batch.rs`, `src/exec/vec_expr.rs`, `src/exec/pipeline/scheduler.rs`, `src/exec/pipeline/plan.rs`, `src/exec/pipeline/agg.rs` (`9e88e40` & `HEAD`). |
| 3 | **Cross-Module Integration & Architecture Reviewer** | `src/exec/pipeline/plan.rs`, `src/sql/planner.rs`, `src/sql/opt/access_path.rs`, `src/sql/binder.rs`, `src/sql/executor.rs`, `src/exec/pipeline/join.rs`, `agg.rs`, `sort.rs`, `window.rs`, `src/lib.rs` (contracts, duplication, schema alignment, `PreparedStatement` reuse, DML). |
| 4 | **Security, Concurrency & Performance Reviewer** | Global lock graph & deadlock analysis (`src/btree/mod.rs`, `src/index/mod.rs`, `src/db.rs`, `src/dbsp/view.rs`), atomics & memory orderings, MVCC isolation, CoW/BufferPool interaction (`src/storage/buffer_pool.rs`), untrusted SQL DoS/OOM/stack-overflow/panic audit, `.unwrap()` audit. |
| 5 | **Test Quality & Coverage Reviewer** | All unit tests in `src/exec/pipeline/scan.rs`, `src/exec/pipeline/spool.rs`, `src/exec/mod.rs`; integration tests in `tests/vectorized_exec_tests.rs` and `tests/sql_*_tests.rs`; assertion strength & `9e88e40` vs `HEAD` test counts. |
| Lead | **Independent Verification & Cross-Cutting Review** | Independently inspected every reported file/line across `HEAD` (`50c29c6`) and `9e88e40`, eliminated one subagent inaccuracy (`IndexNestedLoopJoinOp` does release `index.smo_lock` before `get_projected`), traced cross-cutting interactions, and ran `cargo test --locked --all-targets`, `cargo clippy --locked --all-targets`, and `rustfmt --edition 2024 --check`. |

## 2. File & Requirement Coverage Matrix

| File / Subsystem | Requirements Mapped | Audited (`9e88e40` & `HEAD`) | Findings Linked |
| :--- | :--- | :---: | :--- |
| `src/exec/pipeline/scan.rs` (`row_id_comparison_pivot`, `eval_row_id_range`) | R02 | Yes | `F-006`, `F-010`, `F-019`, `F-021` |
| `src/exec/pipeline/scan.rs` (`eval_usize_limit`) | R02 | Yes | `F-008`, `F-019` |
| `src/exec/pipeline/scan.rs` (`coerce_index_eq_value`, `coerce_index_range_bound`) | R03 | Yes | `F-010`, `F-019` |
| `src/exec/pipeline/scan.rs` (`PaxMorselSource`) | R04 | Yes | `F-002`, `F-004`, `F-007`, `F-008`, `F-010`, `F-017`, `F-019` |
| `src/exec/pipeline/scan.rs` (`IndexScanSource`) | R05 | Yes | `F-001`, `F-003`, `F-010`, `F-015`, `F-016`, `F-018`, `F-019` |
| `src/exec/pipeline/scan.rs` (`ViewScanSource`) | R06 | Yes | `F-009`, `F-018`, `F-019`, `F-020`, `F-021` |
| `src/exec/pipeline/scan.rs` (`ValuesSource`, `EmptySource`) | R07 | Yes | `F-012`, `F-014`, `F-018`, `F-019` |
| `src/exec/pipeline/scan.rs` (`ConcatSource`) | R08 | Yes | `F-011`, `F-018`, `F-019` |
| `src/exec/pipeline/spool.rs` (`SpoolBuffer`, `CteSpoolSink`, `SpoolSource`) | R09 | Yes | `F-013`, `F-014`, `F-019`, `F-022` |
| `src/exec/pipeline/spool.rs` (`ResultBuffer`, `ResultSink`) | R10 | Yes | `F-019`, `F-022` |
| `src/exec/pipeline/spool.rs` (`FilterOp`, `ProjectOp`, `NegateOp`) | R11 | Yes | `F-004`, `F-015`, `F-019`, `F-022` |
| `src/exec/pipeline/spool.rs` (`LimitOffsetOp`) | R12 | Yes | `F-004`, `F-005`, `F-014`, `F-019` |
| `src/exec/mod.rs` (`OwnedPaxCursor`, `PaxCursorCore`, `ColumnPredicate`) | R01, R04 | Yes | `F-002`, `F-017`, `F-019` |
| `src/db.rs` (`open_owned_pax_cursor`, `next_owned_pax_batch`, `get_projected`) | R01, R05 | Yes | `F-007`, `F-015`, `F-020` |
| `src/exec/pipeline/mod.rs`, `src/lib.rs`, `progress/...` | R13 | Yes | `F-022` |
| `src/exec/pipeline/plan.rs`, `src/sql/planner.rs`, `src/sql/binder.rs`, `src/sql/executor.rs`, `src/exec/pipeline/agg.rs`, `join.rs` | Cross-cutting | Yes | `F-003`, `F-004`, `F-005`, `F-009`, `F-011`, `F-012`, `F-020`, `F-021` |
| `src/exec/pipeline/scan.rs` & `spool.rs` `mod tests`, `tests/vectorized_exec_tests.rs`, `tests/sql_*_tests.rs` | R14 | Yes | `F-019` |

## 3. Automated Verification Executed (Read-Only at `HEAD` `50c29c6`)

| Check | Result | Details |
| :--- | :---: | :--- |
| `cargo test --locked --all-targets` | **PASS** | 193 lib unit tests + 150 integration tests across 17 suites (343 total), 0 failures. |
| `cargo clippy --locked --all-targets` | **PASS (0 warnings in Comp 4)** | 0 warnings in `scan.rs`, `spool.rs`, `pipeline/mod.rs`, `exec/mod.rs`, `db.rs` (5 pre-existing lib warnings in `page/mod.rs`, `wal/manager.rs`, `wal/recovery.rs`). |
| `rustfmt --edition 2024 --check` (scoped) | **PASS on `pipeline/*`** | `scan.rs`, `spool.rs`, `pipeline/mod.rs` clean; pre-existing diffs in `src/exec/mod.rs` (unrelated `eval_cmp`) and `src/db.rs` (unrelated lines). |
| `cargo test --locked --release --all-targets` | **NOT RUN** | Skipped to avoid lengthy release rebuild during read-only audit; noted under remaining uncertainties. |
