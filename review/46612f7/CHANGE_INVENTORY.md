# Change inventory — commit `46612f7` (Phase 3, Component 1)

`git show 46612f7` / `git diff a1111ca 46612f7`

## Files

| File | +/- | Status | What changed |
|------|-----|--------|--------------|
| `src/exec/batch.rs` | +1088 / -0 | **ADDED** | `ExecBatch`, `ExecBatchCoalescer` (l.289), `zero_col_record_batch`, `compact_byte_view_record_batch`, `arrow_schema_from_types`, `arrow_schema_from_metas`, `arrow_type_to_fdb`, `value_to_array`, `rows_to_record_batch`, `extract_value_at` (`ExecBatch` at l.26) + 6 unit tests (`mod tests` at l.797) |
| `src/exec/mod.rs` | +221 / -28 | MODIFIED | `pub mod batch;` + re-exports (l.4, 25-31); new `ExecutionConfig` (l.57-125, `pax_scan_config` l.95, `validate` l.103), `ExecutionStats` (l.129), `AtomicExecutionStats` (l.141); `DEFAULT_MEMORY_LIMIT_BYTES` / `DEFAULT_SPILL_TRIGGER_RATIO` / `DEFAULT_SPINE_MEM_BUDGET_BYTES` (l.47-54); `compact_byte_view_columns` reduced to a delegating wrapper (l.346-350); 1 new unit test (`execution_config_validation_and_stats`, l.1506) |
| `src/db.rs` | +15 / -17 | MODIFIED | `DbConfig::scan: PaxScanConfig` → `DbConfig::exec: ExecutionConfig` (l.88, 100); `config.exec.validate()?` added to `Database::open` (l.176); 5 call sites switched to `pax_scan_config()` (l.1294, 2343, 2368, 2396, 3044) + 1 to `exec.cursor_chunk_leaves.max(1)` (l.1257); doctest updated |
| `src/lib.rs` | +3 / -1 | MODIFIED | Re-exports `ExecBatch`, `ExecBatchCoalescer`, `ExecutionConfig`, `ExecutionStats`, `AtomicExecutionStats`, 3 new `DEFAULT_*` constants |
| `progress/phase3_vectorized_push_pipelines.md` | +1 / -1 | MODIFIED | Checkbox for Component 1 ticked |
| `tests/concurrency_tests.rs` | +3 / -2 | MODIFIED | `scan:` → `exec:` literal (l.649) |
| `tests/dbsp_tests.rs` | +3 / -3 | MODIFIED | `scan:` → `exec:` literal (l.426) |
| `tests/group_commit_tests.rs` | +1 / -1 | MODIFIED | `scan:` → `exec:` literal (l.151) |
| `tests/sql_query_tests.rs` | +4 / -3 | MODIFIED | `scan:` → `exec:` literal (l.51) |
| `tests/vectorized_scan_tests.rs` | +4 / -3 | MODIFIED | `scan:` → `exec:` literal (l.297) |

No files deleted or renamed. Total: 1343 insertions, 59 deletions.

## Public API surface added (all re-exported from `src/lib.rs`)

`ExecBatch` (+ 18 methods), `ExecBatchCoalescer` (+ 6 methods), `ExecutionConfig` (7 fields,
`pax_scan_config()`, `validate()`), `ExecutionStats` (7 pub fields), `AtomicExecutionStats`
(7 mutators + `snapshot()`), `zero_col_record_batch`, `compact_byte_view_record_batch`,
`arrow_schema_from_types`, `arrow_schema_from_metas`, `arrow_type_to_fdb`, `value_to_array`,
`rows_to_record_batch`, `extract_value_at`, `DEFAULT_MEMORY_LIMIT_BYTES`,
`DEFAULT_SPILL_TRIGGER_RATIO`, `DEFAULT_SPINE_MEM_BUDGET_BYTES`.

## Breaking API change

`DbConfig::scan: PaxScanConfig` → `DbConfig::exec: ExecutionConfig`. `PaxScanConfig` itself
is retained (`src/exec/mod.rs:203`) and still re-exported, now reachable only via
`ExecutionConfig::pax_scan_config()`. Note `PaxScanConfig` is `Copy + PartialEq + Eq`
while `ExecutionConfig` is only `Clone` (it owns a `PathBuf`).

## Affected subsystems and consumers

- **Direct consumers of the renamed field (all updated):** `src/db.rs` (6 scan/cursor/diff
  call sites), 5 integration-test files. `src/bin/fdb-sql.rs` and `src/bin/pax-bench.rs`
  use `..DbConfig::default()` only and needed no change (verified).
- **Storage/scan path:** `PaxRangeCursor`, `scan_arrow_batches*`, `diff_zset_batches_with_chunk_size`
  now receive a freshly constructed `PaxScanConfig` per call instead of a `Copy` field read.
- **Downstream (later components 2-7, outside this commit):** `src/exec/vec_expr.rs`,
  `src/exec/pipeline/*`, `src/sql/executor.rs`, `src/sql/planner.rs`, `src/sql/mod.rs`,
  `src/index/key.rs` all consume `src/exec/batch.rs` helpers. See REPORT.md §6 for which
  parts of the Component 1 surface they do and do not use.
- **Documentation:** `docs/ARCHITECTURE.md` and `docs/DBSP_ZSETS.md` reference the removed
  `DbConfig::scan` and were not updated (finding C1-F11).
