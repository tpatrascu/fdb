# Component 1 requirements — decomposed and independently verified at `46612f7`

Sources: plan `progress/phase3_vectorized_push_pipelines.md` — checklist item "Component 1",
design decision §2 (and §4 for the `ExecBatch` shape), detailed breakdown §1, test strategy §7.1,
plus the "Verification" line. Cross-checked against spec
`specs/vectorized_optimizer_dbsp_spine_spec.md` §4.1, §10.1, §10.3.

Verdicts: **MET** / **PARTIAL** / **MISSING** / **DEVIATED** / **DEFERRED** (to a later component, per the plan).
Line numbers are as of `46612f7`.

## A. `ExecutionConfig` (plan §1, spec §10.1)

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| A1 | Type lives in `src/exec/mod.rs` | MET | `exec/mod.rs:57` |
| A2 | Re-exported from `src/lib.rs` | MET | `lib.rs:29-34` |
| A3 | Field `exec` on `DbConfig` | MET | `db.rs:88`; `Default` at `db.rs:100` |
| A4 | `memory_limit_bytes: usize`, default 512 MiB | MET | field `exec/mod.rs:59`; const `:47` = `512 * 1024 * 1024`; wired `:81` |
| A5 | `spill_trigger_ratio: f64`, default 0.75 | MET | field `:61`; const `:50`; wired `:82` |
| A6 | `spill_dir: Option<PathBuf>`, default `None` | MET (doc wrong) | field `:63`; wired `:83`. Doc at `:62` claims `<db_dir>/tmp_spill` → **C1-F09** |
| A7 | `worker_threads: usize`, default `available_parallelism().unwrap_or(1).max(1)` | MET | field `:65`; computed `:76-80` (`.map(usize::from).unwrap_or(1).max(1)`); wired `:84` |
| A8 | `target_batch_size: usize`, default 4096 | MET | field `:67`; const `:44`; wired `:85` |
| A9 | `cursor_chunk_leaves: usize`, default 64 | MET | field `:69`; const `:41`; wired `:86` |
| A10 | `spine_mem_budget_bytes: usize`, default 32 MiB | MET | field `:71`; const `:53`; wired `:87` |
| A11 | Field order / doc text matches spec §10.1 verbatim | MET | diffed against spec lines 522-537 — identical field order and doc wording |
| A12 | `DbConfig::scan: PaxScanConfig` removed | MET | absent at `46612f7`; `grep -rn "config\.scan"` over `src/` + `tests/` → 0 hits |
| A13 | `PaxScanConfig` retained for `PaxRangeCursor` | MET | `exec/mod.rs:203`; still re-exported `lib.rs:33` |
| A14 | `pax_scan_config(&self) -> PaxScanConfig` provided | MET | `exec/mod.rs:94-100`; 5 call sites (`db.rs:1294, 2343, 2368, 2396, 3044`) plus `exec.cursor_chunk_leaves.max(1)` at `db.rs:1257` |
| A15 | All `DbConfig` literals in `src/` updated | MET | `db.rs:2998` — the only non-default `DbConfig` literal in `src/` (a unit test); `src/bin/fdb-sql.rs:78`, `src/bin/pax-bench.rs:60,148`, `src/sql/opt/stats.rs:1110` use `..DbConfig::default()` and required no change (verified) |
| A16 | All `DbConfig` literals in `tests/` updated | MET | `tests/concurrency_tests.rs:649`, `dbsp_tests.rs:426`, `group_commit_tests.rs:151`, `sql_query_tests.rs:51`, `vectorized_scan_tests.rs:297` — 5 files, exactly the 5 the commit touches |
| A17 | Config validated when opening a database | **SCOPE ADDITION** — neither the plan nor spec §10.1 asks for validation | `db.rs:176` `config.exec.validate()?`, placed before `create_dir_all` (verified: a rejected config leaves no directory). Sound instinct; see A18 |
| A18 | `validate()` (scope addition) covers the config's invariants | **PARTIAL** | `exec/mod.rs:103-125` covers 3 of 7 fields; `worker_threads`/`target_batch_size`/`cursor_chunk_leaves` all accept 0 → **C1-F08** |
| A19 | Not required but delivered: `DbConfig` doctest updated to `exec` | MET | `db.rs:63-72`; `cargo test --doc` passes |

## B. `ExecutionStats` / `AtomicExecutionStats` (plan §1, spec §10.3)

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| B1 | `ExecutionStats` type exists | MET | `exec/mod.rs:129-137` |
| B2 | Counter `rows_scanned` | MET (written at HEAD) | `:130`; writers `pipeline/scan.rs:341,515,679`, `join.rs:1149` |
| B3 | Counter `batches_processed` | MET (written at HEAD) | `:131`; writers `scheduler.rs:93,219`, `plan.rs:312` |
| B4 | Counter `pipelines_executed` | MET (written at HEAD) | `:132`; writers `scheduler.rs:113,200`. Note: plan-only field; spec §10.3 lists 6 counters, not 7 |
| B5 | Counter `peak_memory_bytes` | MET as a field; **never written** | `:133`; `record_peak_memory` (`:168`) has 0 callers anywhere → **C1-F14** |
| B6 | Counter `bytes_spilled` | MET as a field; never written (Phase 4) | `:134` → **C1-F14** |
| B7 | Counter `spill_files_created` | MET as a field; never written (Phase 4) | `:135` → **C1-F14** |
| B8 | Counter `spine_compactions` | MET as a field; never written (Phase 5) | `:136` → **C1-F14** |
| B9 | Atomic accumulator type, snapshotted into `ExecutionStats` | MET | `AtomicExecutionStats` `:141-149`; mutators `:151-186`; `snapshot()` `:188-198` |
| B10 | Exposed on `SqlSession::last_exec_stats()` | DEFERRED to Component 6 (per plan checklist) | present at HEAD `sql/mod.rs:77` |
| B11 | Exposed on `SqlBatchStream::stats()` | DEFERRED to Component 6 | out of scope here |
| B12 | Spec §10.3 also asks for exposure on `DatabaseStats` | DEVIATED by the **plan**, not the implementation | plan §2 names only `SqlSession` / `SqlBatchStream`. Not a finding; recorded for traceability |
| B13 | Snapshot is a coherent point-in-time view | **PARTIAL** | 7 independent `Relaxed` loads → **C1-F15**. Ordering is otherwise correct (`fetch_add`/`fetch_max`; the post-`thread::scope`-join read is ordered by the join) |

## C. `ExecBatch` core (plan §1, spec §4.1)

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| C1 | `pub struct ExecBatch { pub batch: RecordBatch, pub weights: Option<Int64Array> }` | MET | `batch.rs:26-32` — field names, types, order and doc text match spec §4.1 verbatim |
| C2 | Invariant: `Some(w)` ⇒ `w.len() == batch.num_rows()` | MET, enforced | `batch.rs:48-54`; mutation M7 caught |
| C3 | Invariant: `Some(w)` ⇒ `w.null_count() == 0` | MET, enforced | `batch.rs:55-60`; mutation M7 caught |
| C4 | `None` means implicit `+1` per row | MET | documented `:29-30`; honoured by `concat` (`:270`) and `negate` (`:204`) |
| C5 | Arrow type mapping limited to the 9 `fdb` types | MET | `arrow_type_to_fdb` `:484-499`; verified the exact inverse of `DataType::to_arrow_type` (`src/types.rs:221-233`) |
| C6 | Spec §4.1: "rows with `w[i] == 0` are eliminated before entering stateful sinks" | **PARTIAL** — mechanism exists, no enforcement point | `drop_zero_weights` `:223` has 0 callers → **C1-F18**. Whether Component 5's sinks are nonetheless safe is **not verified** (out of scope) |

## D. `ExecBatch` operations (plan §1 "lockstep …")

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| D1 | `filter` keeps `weights` in lockstep | MET | `batch.rs:126-165`; mutation M5 caught; probe `f10` (300 trials) |
| D2 | `filter` treats mask NULLs as false | MET | `:134` uses `true_count()`; `:150` arrow `filter_record_batch`; unit test `:900-907` |
| D3 | `filter` supports 0-column batches | MET | `:147-148`; probe `f06`, 200-trial 0-column fuzz |
| D4 | `take` keeps `weights` in lockstep | MET for ≥1 column | `:190-197`; exercised at HEAD by `pipeline/join.rs:826` (Semi/Anti) |
| D5 | `take` rejects nullable indices on a weighted batch | MET | `:171-175`; unit test `:912-916` |
| D6 | `take` supports 0-column batches | **PARTIAL** | `:185-186` works but skips bounds checking; weighted 0-column panics → **C1-F05**. Sole caller at HEAD (`pipeline/join.rs:826`) is in-bounds, unweighted and ≥1 column, so the defect is not live |
| D7 | `slice` keeps `weights` in lockstep, zero-copy | MET | `:118-123` |
| D8 | `slice` supports 0-column batches | MET | `RecordBatch::slice` preserves `row_count`; probe `f06` |
| D9 | `concat` keeps `weights` in lockstep | MET | `:265-276` |
| D10 | `concat` promotes `None` weights to `+1` when any input is weighted | MET | `:255`, `:270`; mutation M4 caught (3 tests fail) |
| D11 | `concat` supports 0-column batches | MET | `:260-262` |
| D12 | `concat` validates the schema it is given | **MISSING** | `:256-257` single-input shortcut and `:260-262` empty-schema branch both ignore `schema` → **C1-F06** |
| D13 | `negate` flips Z-set weights | MET | `:202-220` |
| D14 | `negate` on an unweighted batch produces all `-1` | MET | `:204`; unit test `:924-927` |
| D15 | `negate` is overflow-checked | MET | `:208-210` `checked_neg`; unit test `:929-932` |
| D16 | `drop_zero_weights` removes net-zero rows | MET | `:223-235`; mutation M8 caught |
| D17 | `drop_zero_weights` is a no-op when unweighted | MET | `:224-226` |
| D18 | `compact_views` releases oversized view buffers | MET in isolation; **PARTIAL** in practice | `:239-245` works (probe `f03`: 114688 → 2456 bytes) but has 0 callers and a vacuous test → **C1-F16**, **C1-F18** |
| D19 | Supporting constructors/accessors (`new`, `with_weights`, `empty`, `new_zero_column`, `num_rows`, `num_columns`, `is_empty`, `schema`, `into_record_batch`, `weights_slice`, `append_rows`) | MET | `:34-123`, `:281-283` |

## E. `ExecBatchCoalescer` (plan §1)

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| E1 | Accumulates into chunks of `target_batch_size` rows | MET | `:356-383`; probe `f10` asserts every chunk ≤ target over 300 randomized trials |
| E2 | Preserves row order | MET | probe `f10` asserts exact value sequence |
| E3 | Preserves per-row weights exactly across the unweighted → weighted transition | MET | `:327-339`; probe `f10` asserts the exact weight sequence; unit test `:1003-1033` |
| E4 | Handles 0-column batches | MET | `:304-305` (no arrow coalescer when the schema has no fields); 200-trial 0-column fuzz preserves row counts |
| E5 | Handles weighted batches | MET functionally; **PARTIAL** on memory | `:349-353`; the general path never gc's views → **C1-F04** |
| E6 | `next_completed()` / `finish()` / `finish_and_drain()` API | MET | `:386-419` |
| E7 | `target_batch_size` clamped to ≥ 1 | MET | `:303`; untested (mutation-adjacent to M3) |
| E8 | `push` after `finish` behaves correctly | **MISSING** | `:392-396` guards `finish`; `:323` does not guard `push` → **C1-F01** (silent row loss) |
| E9 | Internal errors leave the coalescer in a sound state | **MISSING** | `:370-380` commits the drain and the counter before the fallible `concat` at `:379` → **C1-F02** (silent row loss, false success) |
| E10 | `push` validates the schema / returns `Err` rather than panicking | **MISSING** | `:342` panics on the fast path (**C1-F07**); the general path silently accepts (**C1-F06**) |

## F. Conversion helpers (plan §1 "Columnar conversion helpers")

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| F1 | `rows_to_record_batch` | MET | `batch.rs:546-708`; all 9 types + NULLs + long (>12 B) views round-trip (unit test `:815-869`) |
| F2 | `rows_to_record_batch` rejects a row-length mismatch | MET; **untested** | `:555-562` — branch never executed by any test |
| F3 | `rows_to_record_batch` validates column types | **PARTIAL** | `:566` validates, but `:549-554` returns early for 0 columns / 0 rows first → **C1-F10** |
| F4 | `record_batch_to_rows` | **DEVIATED** | no such name. Delivered as `ExecBatch::append_rows` (`:281-283`) delegating to the pre-existing `sql::types::append_record_batch_rows` (`sql/types.rs:724`). Functionally equivalent and the reuse is correct; recorded for traceability |
| F5 | `append_exec_batch_rows` | **DEVIATED** | same as F4 |
| F6 | `arrow_schema_from_metas` | MET; **no test, no caller** | `:475-481` → **C1-F18** |
| F7 | `value_to_array` | MET | `:502-541`; NULL → typed null array (`:503-505`), scalar broadcast for all 9 types; unit test `:1078-1087` |
| F8 | `extract_value_at` | MET; duplicates `ColumnReader` | `:711-794` → **C1-F12** |
| F9 | `extract_value_at` bounds-checks and rejects unsupported types | MET; **untested** | `:712-717`, `:788-792` — both branches unexecuted by any test |
| F10 | Scope additions: `arrow_schema_from_types`, `zero_col_record_batch`, `compact_byte_view_record_batch`, `arrow_type_to_fdb` | MET; justified (the first is called from 24 sites at HEAD across `vec_expr.rs`, `pipeline/*` and `index/key.rs`) | `:466`, `:424`, `:434`, `:484` |

## G. 0-column batch support (plan §1 "Full 0-column batch support")

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| G1 | Via `RecordBatchOptions::new().with_row_count(Some(n))` | MET | `zero_col_record_batch` `:424-431` |
| G2 | Across `filter` | MET | `:147-148` |
| G3 | Across `take` | **PARTIAL** (no bounds check; weighted variant panics) | `:185-186` → **C1-F05** |
| G4 | Across `slice` | MET | `:118-123` |
| G5 | Across `concat` | MET (but see D12) | `:260-262` |
| G6 | Across `ExecBatchCoalescer` | MET | `:304-305`; unit test `:1035-1048`; 200-trial fuzz |

## H. Unit tests (plan §7.1 "`src/exec/batch.rs`")

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| H1 | Lockstep `filter` test | MET | `:900-907`; mutation M5 caught |
| H2 | Lockstep `take` test | MET | `:909-916` |
| H3 | Lockstep `slice` test | MET | `:918-920` |
| H4 | Lockstep `concat` test | MET | `:934-937`; mutation M4 caught |
| H5 | `negate` test | MET | `:921-932` |
| H6 | `drop_zero_weights` test | MET | `:895-898`; mutation M8 caught |
| H7 | 0-column batch test | MET | `:940-965` |
| H8 | `ExecBatchCoalescer` test | **PARTIAL** | `:967-1049` covers happy-path chunking and the weight transition; no coverage of `push`-after-`finish`, concat failure, schema mismatch, or the general path's incremental `next_completed()` (mutation M6 escapes) |
| H9 | `StringViewArray` compaction test | **MISSING in substance** | `:1051-1075` exists but passes with `compact_views` replaced by a no-op (mutation M2) → **C1-F16** |
| H10 | `ExecutionConfig` validation test | **PARTIAL** | `exec/mod.rs:1506-1556` tests `validate()` in isolation; never through `Database::open` (mutation M1 escapes) and never the `pax_scan_config()` clamps (mutation M3 escapes) → **C1-F17** |

## I. Verification gates (plan "Verification" line)

| # | Requirement | Verdict | Evidence |
|---|---|---|---|
| I1 | `cargo test --locked --all-targets` green | MET | 21 binaries, 258 tests, 0 failures |
| I2 | `cargo test --locked --release --all-targets` green | MET | `logs/release_all_targets.log`, exit 0, 21/21 `ok` |
| I3 | `cargo clippy --locked --all-targets` — 0 warnings in touched files | MET | 10 warnings total, every one in a file this commit did not touch (`src/page/mod.rs`, `src/wal/*`, `src/bin/*`, `tests/mvcc_tests.rs`, and `tests/vectorized_scan_tests.rs:69` — a line the diff does not touch) |
| I4 | `cargo fmt --all -- --check`, scoped to modified/new files | **NOT MET** | 2 new violations in touched files: `src/lib.rs:28` (re-export ordering) and `tests/dbsp_tests.rs:13` (101-column `use` line). Isolated by comparing block counts: 122 at parent `a1111ca` → 124 at `46612f7`; `src/lib.rs` 0 → 1, `tests/dbsp_tests.rs` 15 → 16. `src/exec/batch.rs` is fmt-clean → **C1-F19** |
| I5 | Doctests (**not** covered by `--all-targets`) | MET | `cargo test --locked --doc` → 2 passed, including the rewritten `DbConfig` doctest |

## Summary

| Verdict | Count |
|---|---|
| MET | 78 |
| PARTIAL | 8 |
| MISSING | 5 |
| DEVIATED | 3 |
| NOT MET | 1 |
| SCOPE ADDITION | 1 |
| DEFERRED (per plan) | 2 |
| **Total** | **98** |

No Component 1 requirement is entirely absent. The five MISSING items (D12, E8, E9, E10,
H9) are behaviours the plan implies rather than spells out — schema validation and sound
error/reuse handling in `concat` and `ExecBatchCoalescer`, plus a compaction test that
does not actually test compaction — and every one of them sits in or around the single
struct that no later component calls. The three DEVIATED items are two naming differences
that resolve to correct reuse of existing code (F4, F5) and one spec item the plan itself
dropped (B12).
