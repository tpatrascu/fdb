# Verification matrix

| Original requirement | Finding | Remediation | Regression test | Evidence | Status |
|---|---|---|---|---|---|
| ADR-1/4 and SQL §3.3 safe persistent page reuse | 1 | Pin-safe reclamation | `reclamation_preserves_pinned_pages_and_reuses_them_after_release`, `pinned_root_rejects_drop_before_logging_or_changing_catalog` | Full 64-test debug suite passed | VERIFIED |
| ADR-3/4 and SQL §3.3/5 DROP admission | 2 | Exclusive admission through reclamation | `drop_excludes_transaction_admission_until_catalog_removal`, `active_reader_blocks_drop_and_retained_batch_survives_page_reuse` | Full 64-test debug suite passed | VERIFIED |
| ADR-7 and SQL §3.5/4/6 correct PAX and view filtering | 3 | Exact typed boundary and scalar fallback | `mixed_numeric_predicates_match_scalar_comparisons`, `pushed_view_filters_preserve_fractional_comparisons_and_null_logic` | Integrated SQL gate passed | VERIFIED |
| SQL §3.4/5 atomic writes, snapshots, rollback | 4 | Abort-only after partial DML | `failed_dml_with_mutations_requires_rollback_and_never_commits`, `dml_error_before_mutation_preserves_previous_explicit_writes` | Integrated SQL gate passed | VERIFIED |
| SQL §3.1 ISO calendar validation | 5 | Gregorian date and epoch validation | `timestamp_coercion_checks_calendar_dates_and_epoch_range` | Integrated SQL gate passed | VERIFIED |
| ADR-7 and SQL §4/6 prepared binding of queryable relations | 6 | Registration identity check at execution and scan | `prepared_view_queries_pin_the_binding_across_commits_but_reject_replacement` | Integrated SQL gate passed | VERIFIED |
| SQL §3.2/3.5 LEFT JOIN output shape | 7 | Widen padded scope columns | `left_join_metadata_marks_null_padded_columns` | Integrated SQL gate passed | VERIFIED |
| SQL §4 numeric equi-joins | 8 | Runtime keys coherent with SQL equality | `prepared_hash_joins_match_runtime_numeric_keys_and_preserve_left_nulls` | Integrated SQL gate passed | VERIFIED |
| SQL §3.5 SUBSTRING | 9 | Signed window and checked length | `substring_intersects_the_signed_window_and_checks_length` | Integrated SQL gate passed | VERIFIED |
| SQL §3.5 AVG | 10 | Exact integral accumulation | `avg_accumulates_integer_values_before_converting_to_float` | Integrated SQL gate passed | VERIFIED |
| SQL §3.1/3.5 checked typed conversion | 11 | Finite checked float casts | `float_to_integer_conversion_checks_bounds_for_both_precisions` | Integrated SQL gate passed | VERIFIED |
| ADR-7 and SQL §8 parser/CLI consistency | 12 | Shared PostgreSQL lexer | `sql_scripts_split_comments_and_quoted_semicolons`, `sql_cli_accepts_block_comments_around_statements_and_across_lines` | Integrated SQL gate passed | VERIFIED |
| SQL §3.5 grouped ORDER BY | 13 | Hidden grouped sort expressions | `grouped_order_by_can_sort_on_unprojected_aggregates` | Integrated SQL gate passed | VERIFIED |
| SQL §4 RowId optimizations preserve semantics | NEW-01 | Exact point and range boundaries | `row_id_fast_paths_keep_comparison_semantics_for_reads_and_writes` | Integrated SQL gate passed | VERIFIED |
| SQL §3.5/6 SQL 3-valued Boolean logic | NEW-02 | Kleene composition | `pushed_view_filters_preserve_fractional_comparisons_and_null_logic` | Integrated SQL gate passed | VERIFIED |
| ADR-4 and SQL §3.3 durable DROP | NEW-03 | Atomic drop record and durable free-list repairs | `crash_after_durable_drop_recovers_catalog_before_pages_are_reclaimed`, `recovery_preserves_checkpointed_free_pages_after_head_reuse`, `interrupted_free_list_relink_replays_from_wal` | Full 64-test debug suite passed | VERIFIED |
| SQL §6 live AVG | NEW-04 | Exact weighted integer sum | `incremental_avg_preserves_large_integer_weights_and_retractions`, `incremental_avg_keeps_exact_weighted_sum_beyond_i128` | Integrated SQL gate passed | VERIFIED |
| SQL §3.3/4/6 view shape across source schema evolution | NEW-05 | Fixed view projections and registration metadata | `materialized_view_shape_and_retractions_survive_alter_table` | Integrated SQL gate passed | VERIFIED |
| SQL §3.5/6 live equi-join semantics | NEW-06 | SQL-aware join keys and shape validation | `sql_materialized_equi_join_preserves_numeric_and_null_semantics` | Integrated SQL gate passed | VERIFIED |
| SQL §3.5/6 count non-NULL input | NEW-07 | CountNonNull aggregate | `materialized_view_counts_only_non_null_argument_weights` | Full 64-test debug suite passed | VERIFIED |
| ADR-4 and SQL §6 transactional aggregate safety | NEW-08 | Precommit validation of affected groups | `materialized_view_sum_overflow_aborts_the_table_write_before_commit`, `materialized_view_sum_accepts_a_commit_with_cancelling_integer_weights` | Full 64-test debug suite passed | VERIFIED |
| ADR-7 and SQL §4 prepared plan identity | NEW-09 | Originating database handle binding | `prepared_statements_can_share_a_database_handle` | Integrated SQL gate passed | VERIFIED |
| SQL §4 prepared relation invalidation | NEW-10 | Stamp bound ALTER target version | `prepared_alter_rejects_changed_or_dropped_table` | Baseline failed invalidation assertion; 24 targeted SQL tests, check and Clippy passed; independent fix inspection passed | VERIFIED |
