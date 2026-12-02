# Remediation report

## Executive summary and verdict

The audited remediation scope is complete, with independent component review and the final verification gates completed.

The numeric, query and storage workstreams have been integrated into the main working tree, together with the transaction and prepared-view contracts they share. All 13 original audit findings and ten related defects have regression evidence. The 65-test debug suite includes the prepared-ALTER defect found during independent review. Changes remain uncommitted.

A separate integration agent compared the final worktrees and patches against the primary working tree. Every workstream change was present and the shared lock and registration contracts were retained. Fresh reviewers subsequently assessed storage/recovery, numeric expressions and optimization, SQL binding and transaction contracts, and live aggregate/view publication in sequence. They found one additional medium-severity defect, NEW-10. It was reproduced, fixed, regression-tested and independently inspected by its reviewer. The reviews found no other confirmed remaining defect in the remediation scope.

## Finding disposition

| Category | Count | Evidence |
|---|---|---|
| Original findings | 13 | Audit README IDs 1–13 |
| Original findings with verified fixes | 13 | Verification matrix and full debug suite |
| Invalid or already resolved originals | 0 | All originals had an applicable defect, with clarifications below |
| Blocked or deferred original fixes | 0 | All original IDs have regression evidence |
| Newly discovered defects with verified fixes | 10 | NEW-01 through NEW-10 in the plan and matrix |

Finding 7 reproduced on wildcard output metadata. Explicit expression output had previously used conservative nullable metadata, so part of the audit example was inaccurate. Finding 10 was reproduced using exact integer cancellation around the f64 precision boundary. Its original example overflowed the existing SUM return type. Both original defects were fixed and tested.

## Requirements and regression coverage

The [verification matrix](VERIFICATION_MATRIX.md) maps each original requirement to its audit ID, implementation, named regression, evidence and status. The [plan](REMEDIATION_PLAN.md) preserves dependencies and risks, and the [progress record](REMEDIATION_PROGRESS.md) records files and ownership.

| Requirement | Findings | Integrated outcome |
|---|---|---|
| Safe page lifetime, DROP admission and recovery | 1, 2, NEW-03 | Pins block reclamation, reader admission is excluded, catalog retirement is atomic in WAL, and recovery repairs can themselves be replayed |
| Correct SQL comparison and optimization semantics | 3, 8, 11, NEW-01, NEW-02 | Exact numeric identity, typed predicate boundaries, checked float casts, exact RowId lookup and Kleene Boolean kernels |
| Explicit transaction consistency | 4 | Failed partially applied DML requires rollback and cannot commit |
| Timestamp and substring validation | 5, 9 | Gregorian date and range checks, signed substring window, negative length errors |
| Prepared relation contracts | 6, NEW-05, NEW-09, NEW-10 | View identity and original shape preserved, replacement rejected, plans bound to their database handle, and ALTER target schema stamped |
| Query metadata and grouped sorting | 7, 13 | Outer join metadata widened and hidden aggregate ordering supported |
| Ordinary and live aggregate correctness | 10, NEW-04, NEW-07, NEW-08 | Exact integral AVG, nullable weighted COUNT and checked live SUM before base commit |
| Parser and CLI consistency | 12 | Shared PostgreSQL lexical boundaries for comments and delimiters |
| Live SQL join consistency | NEW-06 | SQL numeric keys, NULL exclusion, fixed source width and validated projection |

## Architectural changes

- DROP holds the exclusive checkpoint gate through pin preflight, catalog retirement and page reclamation. Standalone snapshot and diff reads participate in that gate.
- WAL record 13 records the dropped table, its retired pages and the catalog image atomically. Recovery preserves newer page owners and the table-ID watermark. Recovery writes page images before changing old checkpointed free-page links.
- Explicit SQL writes use the existing MVCC abort-only mechanism after a statement partially mutates rows. Errors before any mutation preserve the existing recoverable transaction behavior.
- Prepared scans carry view registration identity through binding and lookup. Registered views keep their original projections and aliases when source schemas append columns.
- Runtime numeric comparison identities agree across scalar filters, hash keys and SQL live joins. Arithmetic promotion and checked truncating casts retain their separate contracts.
- Live group updates validate affected scalar accumulators before base commit and keep the view guard through publication. Work remains incremental in the affected delta and groups.

## Regression tests

The test count increased from 33 to 65, including the final-review regression. New coverage includes direct pinned-page tests, transaction admission, durable and torn DROP prefixes, page reuse after checkpoint, interrupted recovery, and three SQL regression files.

### tests/sql_numeric_tests.rs

- `mixed_numeric_predicates_match_scalar_comparisons`
- `row_id_fast_paths_keep_comparison_semantics_for_reads_and_writes`
- `pushed_view_filters_preserve_fractional_comparisons_and_null_logic`
- `timestamp_coercion_checks_calendar_dates_and_epoch_range`
- `float_to_integer_conversion_checks_bounds_for_both_precisions`
- `prepared_hash_joins_match_runtime_numeric_keys_and_preserve_left_nulls`
- `substring_intersects_the_signed_window_and_checks_length`

### tests/sql_query_tests.rs

- `left_join_metadata_marks_null_padded_columns`
- `avg_accumulates_integer_values_before_converting_to_float`
- `incremental_avg_preserves_large_integer_weights_and_retractions`
- `incremental_avg_keeps_exact_weighted_sum_beyond_i128`
- `grouped_order_by_can_sort_on_unprojected_aggregates`
- `sql_scripts_split_comments_and_quoted_semicolons`
- `sql_cli_accepts_block_comments_around_statements_and_across_lines`
- `materialized_view_counts_only_non_null_argument_weights`
- `materialized_view_sum_overflow_aborts_the_table_write_before_commit`
- `materialized_view_sum_accepts_a_commit_with_cancelling_integer_weights`

### tests/sql_transaction_tests.rs

- `failed_dml_with_mutations_requires_rollback_and_never_commits`
- `dml_error_before_mutation_preserves_previous_explicit_writes`
- `prepared_view_queries_pin_the_binding_across_commits_but_reject_replacement`
- `materialized_view_shape_and_retractions_survive_alter_table`
- `prepared_statements_can_share_a_database_handle`
- `sql_materialized_equi_join_preserves_numeric_and_null_semantics`
- `prepared_alter_rejects_changed_or_dropped_table`

## Validation

| Command | Actual result |
|---|---|
| `cargo test --locked --all-targets` | Passed all 65 tests, zero failures or ignored tests, zero failures or ignored tests |
| `cargo build --locked` | Passed |
| `cargo check --locked --all-targets` | Passed |
| `cargo clippy --locked --all-targets` | Completed with baseline warnings |
| `cargo test --locked --release --test concurrency_tests` | Passed all 4 tests |
| `cargo fmt --all -- --check` | Failed on pre-existing formatting differences also captured before implementation |
| Scoped rustfmt on SQL modules, SQL CLI and new SQL test files | Passed |
| `git diff --check` | Passed |
| Original audit SHA-256 checks | All seven documents matched |

Command output is retained under `/tmp/fdb-remediation.RqmmiEhj/reviewed-*.log` (final gate), with the earlier integration run in `final-*.log`. The persistent records above contain the command results and named regression evidence needed to resume without those temporary logs.

## Compatibility and deployment

The persisted page layout is unchanged. Updated binaries read the previous WAL records. Older binaries cannot read the new DropTable discriminator 13. An idle checkpoint using the updated binary replaces the WAL with the existing checkpoint representation before an older binary can consume it. This WAL extension was an implementation decision needed for atomic retirement and crash recovery.

The public native DBSP aggregate specification gains `CountNonNull`, which can require downstream exhaustive matches to add a case. Checked live group updates provide `try_step` for callers that need a fallible operator API. Existing supported native matching behavior is preserved.

Prepared plans created through SqlSession require the originating database handle, and can be shared across sessions using that handle. View output columns stay fixed at registration across append-only source schema changes.

## Independent final review

| Reviewer | Scope | Result |
|---|---|---|
| final_storage | 1, 2 and NEW-03 | No confirmed remaining defect; pin, lock, replay, reuse and repair evidence inspected |
| final_numeric | 3, 5, 8, 9, 11 and NEW-01/02 | No confirmed remaining defect; scalar/optimized ordering and expression evidence inspected |
| final_contracts | 4, 6, 7, 12, 13 and NEW-05/09 | Found NEW-10; after its fix, confirmed stamp propagation and regression coverage |
| final_live_views | 10 and NEW-04/06/07/08 | No confirmed remaining defect; arithmetic, deltas and precommit publication inspected |

Reviewers did not implement the changes they assessed. The primary agent fixed NEW-10 after its independent reproduction. Its reviewer then inspected the fix separately.

## Remaining risks and production assessment

The final automated correctness gates passed as recorded above, including all 65 debug tests and all four release concurrency tests. The existing formatting debt and Clippy warnings remain. The independent component reviews inspected the original audit findings, relevant requirements and regression evidence. The benchmark harness and exhaustive scheduling or I/O failure injection were not run. Production readiness beyond the tested contracts requires those remaining assessments. The seven original audit documents retain their baseline contents.

## Changed files and components

- `docs/SQL.md`
- `docs/STORAGE_FORMAT.md`
- `src/bin/fdb-sql.rs`
- `src/btree/mod.rs`
- `src/db.rs`
- `src/dbsp/operator.rs`
- `src/dbsp/view.rs`
- `src/dbsp/zset.rs`
- `src/error.rs`
- `src/exec/mod.rs`
- `src/sql/binder.rs`
- `src/sql/executor.rs`
- `src/sql/expr.rs`
- `src/sql/join.rs`
- `src/sql/mod.rs`
- `src/sql/planner.rs`
- `src/sql/types.rs`
- `src/sql/views.rs`
- `src/storage/buffer_pool.rs`
- `src/storage/disk.rs`
- `src/wal/record.rs`
- `src/wal/recovery.rs`
- `tests/concurrency_tests.rs`
- `tests/recovery_tests.rs`
- `tests/sql_numeric_tests.rs`
- `tests/sql_query_tests.rs`
- `tests/sql_transaction_tests.rs`
