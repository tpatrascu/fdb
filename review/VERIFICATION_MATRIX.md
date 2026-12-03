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

## Group commit audit

The original [coverage matrix](6424f75/COVERAGE_MATRIX.md) maps W1–W21, C1–C19, V1–V12, D1–D6 and V-1–V-7.

| Requirement | Finding | Remediation and regression | Evidence | Status |
| --- | --- | --- | --- | --- |
| C7–C10 | GC-01 | `view_apply_unwind_preserves_committed_rows_and_releases_publish_slot` | Both commit modes, live and reopened rows; group commit 6/6 | VERIFIED |
| C13–C18 | GC-05 | `publication_rejects_an_unresolved_predecessor`, `aborted_slot_resolves_without_advancing_visibility` | MVCC unit 7/7, group commit 6/6 | VERIFIED |
| C19 | GC-06 | `database_manager_rejects_direct_commit_without_consuming_a_slot` | Routing guard, unchanged watermarks, subsequent commit; standalone MVCC suite 7/7 | VERIFIED |
| C13–C16 | GC-N01 | `reopen_keeps_an_aborted_tail_slot_out_of_the_commit_frontier` | Reopen with commit/abort pair, next slot 3, recovery 13/13 | VERIFIED |
| W6, W10, W14 | GC-13 | `sync_of_old_lsn_retries_a_failed_checkpoint_directory_barrier` | Both sync modes recover after injected directory failures; recovery 13/13 | VERIFIED |
| W15–W16, W18 | GC-03 | `failed_epoch_reaches_post_drain_waiters_and_survives_retry` | Scripted concurrent arrival and failed epoch telemetry; WAL unit 6/6 | VERIFIED |
| C10, W16 | GC-15 | `failed_commit_is_canceled_durably_or_reports_an_unknown_outcome` | Actual commit/abort sequence, cancellation watermark and reopen; recovery 13/13 | VERIFIED |
| W12, C8, C10 | GC-04 | `stage_one_and_two_failures_release_view_reservations_and_publish_slots`, `leader_unwind_notifies_followers_and_preserves_wal_for_retry` | Fault injection, next writer, WAL unit 7/7 and group commit 6/6 | VERIFIED |
| W13, W17 | GC-02 | `lone_sync_skips_a_configured_linger_window`, `group_commit_linger_window_coalesces_staggered_arrivals_with_early_exit` | Lone bypass and exactly four coalesced waiters; WAL unit 8/8, integration 6/6 | VERIFIED |
| W9 | GC-N03 | Cursor repair before the next drain; write error and unwind path tests | WAL byte order revalidated after recovery from the fault | VERIFIED |
| W21, D4, V-2 | GC-12 | `group_commit_batches_concurrent_syncs_and_keeps_lsns_intact`; integration synced-commit checks | Single-CPU WAL 8/8 and integration 6/6 | VERIFIED |
| W18 | GC-T06 | `group_commit_batches_concurrent_syncs_and_keeps_lsns_intact` | Exact counters for piggybacks, fast path and peak waiters | VERIFIED |
| W18 | GC-09 | Replacement counter assertions in `sync_of_old_lsn_retries_a_failed_checkpoint_directory_barrier` | Exact frame and byte deltas in both modes | VERIFIED |
| W4–W5 | GC-07 | `auto_spill_writes_an_ordered_suffix_without_syncing_it` | Concurrent buffering, file-lock wait, ordered write-only spill and later sync | VERIFIED |
| W2, W8 | GC-10 | `oversized_drain_leaves_a_bounded_spare_for_the_next_swap` | Exact capped capacity survives both drains; WAL unit 10/10 | VERIFIED |
| Repository hygiene | GC-11 | Ignore and untrack local settings | `test -f`, `git check-ignore -v`, staged diff check | VERIFIED |
| V1 | GC-08 | `viewless_writes_validate_rows_and_seed_a_later_view` | Eager type rejection and exact late seed | VERIFIED |
| V7–V8, V12, D6 | GC-14 | `exact_group_by_commit_allows_view_reads_while_wal_syncs` | Read during blocked exact-path sync and correct apply, group commit 7/7 | VERIFIED |
| V4, V6–V7 | GC-T05 | `weighted_count_and_negative_sum_overflow_are_rejected_before_commit_wal` | Both boundaries, audit of WAL marker and replay | VERIFIED |
| C3, W14, D4 | GC-T07 | `checkpoint_replaces_wal_between_concurrent_commit_waves_and_replays_both` | Two replacement frames and post-checkpoint replay; group commit 9/9 | VERIFIED |
| V2 | GC-N02 | `weighted_distinct_tracks_membership_above_i64_max_and_retracts_exactly` | Exact sign changes across commits and reopen; DBSP 6/6 | VERIFIED |
| V2 | GC-N04 | `weighted_join_validates_final_weights_before_wal_and_allows_cancellation`, `weighted_join_seed_consolidates_opposing_weights_across_pages` | Independent review and exact edge/readback; group commit 12/12, DBSP and SQL 20/20 | VERIFIED |
| W12, C8, C10 | GC-N05 | `wal_sync_unwind_cancels_the_commit_and_preserves_later_view_updates` | Both commit modes, view reservation and slot release, reopen | VERIFIED |
| Device-level durability | GC-T10 | Physical power-cut harness | `dmsetup version` failed with permission denied; no QEMU or virsh runner installed | BLOCKED |

### Integrated requirement coverage

| Original requirement | Final evidence |
| --- | --- |
| W1–W21, WAL ordering, durability, configuration and instrumentation | WAL unit tests, physical frame inspection, concurrent spill, injected errors, checkpoint, and audit probes. |
| C1–C19, staged commits, DDL, MVCC visibility and snapshot hints | Commit failure and unwind tests, concurrent writers and DDL, MVCC prefix equality, and full hint and SQL suites. |
| V1–V12, view compatibility, reservation and exact fallback | No-view and live-view tests, both aggregate boundaries, signed DISTINCT and JOIN weights, exact-path reader progress, and lock graph probe. |
| D1–D6, public API, integration tests, benchmark and architecture docs | Library and binaries compile. Configuration, telemetry and API contracts are covered by the tests above. Performance and final build evidence are in the remediation report. |
| V-1–V-7, original verification commands | Results are recorded in the remediation report. Repository-wide formatting matches the pre-existing baseline. |

## Hint sweeper supplemental audit

The [plan and canonical backlog](95cd019/REMEDIATION_PLAN.md) map the original
plan clauses to F1–F9, S1–S9 and the new compaction follow-up. The
[progress ledger](95cd019/REMEDIATION_PROGRESS.md) records execution status.
