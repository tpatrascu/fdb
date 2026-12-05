# Component 1 verification matrix

Requirement IDs refer to the audit's [decomposed requirements](REQUIREMENTS.md). All 19 original findings are tracked in the plan and below. Batches enter VERIFIED after their local verification gates pass.

| Original requirements | Finding | Remediation and regression evidence | Status |
|---|---|---|---|
| E8, H8 | C1-F01 | A, reject push after finish. `coalescer_finish_closes_input_and_can_only_drain_once` | VERIFIED |
| E9, H8 | C1-F02 | A, preserve accepted rows and surface terminal failures. `coalescer_stays_failed_and_preserves_pending_rows_on_assembly_error` and invalid-input recovery | VERIFIED |
| D18, H9 | C1-F03 | Sparse concat now bounds retained bytes for single and multiple inputs. `concat_compacts_independent_sparse_view_allocations` | VERIFIED |
| E5, H8 | C1-F04 | Compact output and retained remainders. `coalescer_bounds_view_retention_for_full_and_partial_chunks` | VERIFIED |
| D4, D6, G3, H2 | C1-F05 | A, check zero-column gathers and slice bounds. `take_checks_bounds_with_or_without_columns_or_weights` | VERIFIED |
| D12, E10, G5 | C1-F06 | A, reject mismatched schemas. `concat_requires_matching_schema_and_valid_weights_before_shortcuts` and invalid-input recovery | VERIFIED |
| E10, H8 | C1-F07 | A, return error from fast-path push. `coalescer_rejects_invalid_input_without_changing_buffered_rows` | VERIFIED |
| A18, H10 | C1-F08 | Reject zero execution sizes during open. `database_open_rejects_zero_execution_sizes_before_creating_directory` passed | VERIFIED |
| A6 | C1-F09 | Rustdoc specifies `None` and database-local fallback. `execution_config_validation_and_stats` pins the stored default | VERIFIED |
| F2–F3 | C1-F10 | Validate row widths and types for empty shapes. `row_conversion_checks_schema_and_width_for_empty_shapes` passed | VERIFIED |
| A12–A16 | C1-F11 | Architecture and DBSP guide use the current names. `rg -n 'DbConfig::scan' docs` returned no hits | VERIFIED |
| C5, F8–F9 | C1-F12 | Reuse a typed decoder and prepare it outside cast, grouped key, and window loops. `rows_roundtrip_all_types_and_nulls_and_long_views` and `scalar_extraction_handles_nulls_and_rejects_invalid_access` passed | VERIFIED |
| Scan ownership | C1-F13 | The fixed-width branch returns the original owned batch. Vectorized scan suite passed five tests | VERIFIED |
| B5–B8 | C1-F14 | Document current zero readings for memory, spilling and Spine. Counter accumulator validation passed | VERIFIED |
| B13 | C1-F15 | Document independently sampled live counters and stable post-join totals. Parallel scheduler and stats unit tests passed | VERIFIED |
| H9 | C1-F16 | Assert actual backing capacity, nulls and view equality. `compact_views_reduces_pinned_buffer_size` | VERIFIED |
| A17–A18, H10 | C1-F17 | Open-time filesystem side effects and standalone adapter clamp both covered. `database_open_rejects_zero_execution_sizes_before_creating_directory` and `execution_config_standalone_pax_adapter_clamps_zero_sizes` passed | VERIFIED |
| C6, D18, E1–E6, F6 | C1-F18 | PAX cursors use the shared coalescer. Stateful ingress filters zero weights and buffered paths compact sparse views. `scheduler_spools_only_nonzero_rows_and_releases_sparse_view_buffers` and `transaction_pax_cursors_keep_the_range_projection_and_snapshot` passed. Metadata helpers are covered by C1-G03 | VERIFIED |
| I4 | C1-F19 | Both audited rustfmt hunks removed. Baseline comparison shows 123 to 121 with only the two expected removals | VERIFIED |
| D7–D8, G4 | C1-N01 | A, reject overflowing slice ranges consistently. `slice_rejects_ranges_that_overflow_usize` | VERIFIED |
| H8 | C1-G01 | A, exact-threshold incremental flush and target clamp. `coalescer_clamps_zero_target_and_emits_full_general_chunks_immediately` | VERIFIED |
| F2–F3, F9 | C1-G02 | Row width, unsupported Arrow type, nullable case, and bounds verified by the F10 and F12 regressions | VERIFIED |
| D19, F6 | C1-G03 | `schema_metadata_and_weighted_batch_accessors` passed | VERIFIED |

## Repository integration gates

| Requirements | Executed verification | Status |
|---|---|---|
| I1 | `cargo test --locked --all-targets` passed 296 tests in 22 binaries | VERIFIED |
| I2 | `cargo test --locked --release --all-targets` passed 296 tests in 22 binaries. A dedicated release concurrency invocation passed eight tests | VERIFIED |
| I3 | `cargo clippy --locked --all-targets` passed with the same ten baseline warnings | VERIFIED |
| I4 | Global format comparison showed only the two targeted removals. The formatter exits 1 on the remaining 121 baseline blocks | VERIFIED (scoped) |
| I5 | `cargo test --locked --doc` passed both doctests | VERIFIED |
| Integration | All-target build and type-check passed. The patched CLI reopened a baseline database with matching rows, count and index lookup, followed by a clean `pax-inspect verify` | VERIFIED |
