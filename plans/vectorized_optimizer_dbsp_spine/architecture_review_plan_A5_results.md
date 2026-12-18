# A5 implementation and verification

[Workstream A5](architecture_review_plan.md) · [A4 results](architecture_review_plan_A4_results.md)

**Status: implemented and verified.** Nothing is committed. Four candidates from the plan were measured and left out; see [Measured and rejected](#measured-and-rejected).

## Entry gate

Started from `c4676d3` (A4) on 2026-12-18. "Before A1" below is `8386ae1`.

`pax-bench` could not finish on either baseline: every run ended with `Io(WouldBlock)` at the reopen step, because the bench still held its materialized view and the view keeps the spill directory lock alive. `src/bin/pax-bench.rs` now drops the view before the database. The baseline copies carry the same one-line fix, so all versions run identical bench code.

## Implementation

### Worker pool

- `ExecThreadPool` (`src/exec/pipeline/pool.rs`) belongs to `Database`. It spawns threads on the first parallel stage, parks them on a `Condvar`, returns panics to the caller and joins every thread when the database drops.
- It never queues a helper behind another one. Every worker of a stage funds its sink before any reads input, and a worker refused memory waits for its siblings, so a queued helper could stall a stage or deadlock two queries. A stage runs with the threads that are free. The calling thread is always one of its workers.

### Typed keys and kernels

- **`GroupIndex`** (`src/exec/group_index.rs`) serves grouped aggregates, aggregate DISTINCT, `SELECT DISTINCT` and `EXCEPT`. A single Int32, Int64 or UInt64 column keeps native values. Other keys are stored once, in an admitted arena with checked offsets.
- **Joins** use typed keys for the same three types. Grace repartitioning routes fixed-width keys from the payload. A build that stays in memory never encodes keys for a possible spill.
- **Ungrouped aggregates**: `COUNT(col)` reads validity, `MIN`/`MAX` use Arrow kernels, a filtered `COUNT` reads the selection bitmap and gathers nothing. Integer `SUM` uses a vectorizable exact 128-bit sum (`agg/wide_sum.rs`), because Arrow's sums wrap or fail at 64 bits.
- **TopK** gathers the surviving rows with `interleave`.
- **Merge** copies contiguous winner ranges as blocks.
- **PAX views**: overflow in one column no longer makes the other columns rebuild their views.

### Batch sizing

`BatchRowSizer::next_chunk` sizes blocks of 64 rows and falls back to single rows only in the block that crosses the limit. It cuts at the same rows as before.

### DBSP and spines

- Spine runs encode a slice directly, without a compacted throwaway copy. The temporary sort spine of `SpineGroupByOp` has no Bloom filter, and `state_delta` is written in key order.
- **Found by the gate's view-commit benchmark:** a grouped view reads the old state of each changed group with sorted prefix lookups. `MergeCursor` dropped a run's decoded block after every lookup, so a 50-group commit read, checksummed and decoded the same blocks dozens of times. A block now stays loaded while lookups leave or skip its run. Kept blocks use at most about a quarter of the free memory, and a refused read releases them before it fails. Synchronous view commits are 14 times faster than A4. The defect is older than A1.

### Memory while draining

- Growth reservations stay exact. A grow and shrink costs 33 ns, about 0.5 µs with four threads competing, once or twice per batch.
- **Found by the spill benchmark:** a spilling aggregate returned its dropped key index to the manager before it asked for conversion memory. Competing workers took it, and the drain then wrote up to 33,000 tiny blocks, or could fail. The freed memory now pays for the conversion first, and the rest is lent to the gather and the radix writer.
- `DISTINCT` admitted and spilled 64 rows at a time. It now uses up to 4,096 rows, within the same byte limits. A 400,000-key query writes about 190 blocks instead of 7,925.

### Scan selection and DML

- `access_path.rs` compares the cost of an index scan with a projected PAX scan. Matches are counted in the index itself, so skew and table growth need no stored statistics. `EXPLAIN` shows a losing index as `rejected_index=`. Without statistics the best-ranked index is used, as before.
- `UPDATE` and `DELETE` scans read only the mapped columns they need, plus `_row_id`. The mutation path still reads complete old and new rows for indexes, constraints, `RETURNING` and CDC.

### Copies that remain

| Copy | Reason |
|---|---|
| Coalescer detachment of scan rows | Output must not pin a mutable page |
| One decode per run or CDC block | The packed layout is unaligned. Readers share the decoded buffers. |
| `detach_rows_direct` for a single merge range | `concat` of one array returns a slice that would keep the decoded block alive after its charge is gone |

## PAX metadata decision

Format v1 is unchanged. The criteria are in the [vectorization plan](vectorization_drift_plan.md#pax-metadata-decision-before-format-freeze).

- **Per-column overflow: no stored bitset or count.** With the checked per-column scan, a 270-row page costs 2.02 µs when another column overflows (3.72 µs before) and 1.94 µs with no overflow. Stored metadata could save at most about 0.08 µs per page, and a wrong bit could expose an overflow reference as an Arrow view.
- **Zone maps: not added.** No prototype was built, so write cost and footprint are unmeasured. By estimate, they would help only columns that follow insertion order. For a scattered column with about 150 rows per leaf, a 1% range still touches about 78% of the leaves. This should be its own workstream, because the bounds must cover every visible version.

## Measured and rejected

| Candidate | Result | Decision |
|---|---|---|
| Direct append of selected rows into coalesced output | 1 column .429 vs .418 ms, 6 columns 1.029 vs 1.004, 6 columns half selected 1.223 vs 1.133 (with vs without) | Removed: no gain |
| Direct index for dense group keys | Kernel 4 to 6 times faster than hashing, but 8 to 10% end to end, below the noise of about 20% between binaries | Removed |
| Masked aggregates over unselected rows, fused leaf partial | Gathering wins below about 50% selected (1%: .145 vs .944 ns/row). Masking wins above (90%: .96 vs 1.77) | Not added: selective filters would lose, and the copy it saves showed no gain above |
| Other batch targets | 1,024 to 16,384 rows and 0.25 to 16 MiB are within noise on ten narrow and wide queries | Defaults stay at 4,096 rows and 4 MiB |

The kernel comparisons are in `a5_kernel_bench/`. The query cells are in `a1_2_bench/` (`FDB_BENCH_ONLY=a5`).

## Benchmarks

8 CPUs. Medians, with versions interleaved. Memory limit 1 GiB (memory) or 8 MiB (spill), four workers, local ext4.

### View commits under concurrent load

Four writers commit 400 transactions of 50 rows while one reader repeats a grouped query. Three views are maintained: grouped, join and filter. 3 runs.

| Views | Before A1 | A4 | A5 |
|---|---:|---:|---:|
| None, 1 GiB | 165 ms | 169 ms | 205 ms |
| Sync, 1 GiB | 13,726 ms | 27,716 ms | **2,025 ms** |
| Sync, 1 GiB, median commit | 133 ms | 199 ms | **18 ms** |
| Sync, 8 MiB | 12,842 ms | 26,074 ms | **1,865 ms** |
| Async, 1 GiB | 212 ms | 206 ms | 239 ms |
| Async, 8 MiB | 2 of 3 runs out of memory | 234 ms | 224 ms |

The rows without views and with async views vary by 20% or more between runs (A5 without views: best 160 ms). The time async views need to catch up after the last commit is noisy: 0.6 to 3.0 s in A4 and 0.1 to 2.4 s in A5.

### Queries in memory (9 runs)

| Query | A4 ms | A5 ms | Speedup |
|---|---:|---:|---:|
| `GROUP BY` Int64, 1,000 groups | 63.1 | 45.0 | 1.40 |
| `GROUP BY` Int64, 400,000 groups | 197.8 | 88.4 | 2.24 |
| `GROUP BY` text, 100,000 groups | 175.6 | 101.4 | 1.73 |
| `DISTINCT` Int64, 400,000 keys | 390.4 | 103.0 | 3.79 |
| `DISTINCT` text, 100,000 keys | 233.5 | 125.1 | 1.87 |
| Hash join, Int32 / UInt64 | 63.7 / 64.0 | 48.8 / 50.8 | 1.31 / 1.26 |
| Hash join, 400,000 build rows | 122.9 | 109.6 | 1.12 |
| `COUNT(text)` with a filter | 55.8 | 45.0 | 1.24 |
| Multi-stage (group, count distinct, join, sort) | 912.5 | 665.8 | 1.37 |
| Indexed column, 1% range | 293.0 | 44.4 | 6.60 |
| Indexed column, 90% range | 26,856 | 48.0 | 560 |
| Dense or 25% `SUM`, wide sort, wide TopK | 45 to 82 | 46 to 81 | 0.98 to 1.01 |

The group table for 400,000 Int64 keys peaks at 20 MiB instead of 64. Range queries gain because A4 always used the index. `UPDATE` and `DELETE` cells are equal within noise.

### Spilled queries (9 runs)

| Query | A4 ms | A5 ms | Speedup | Spilled MiB, A4 / A5 |
|---|---:|---:|---:|---:|
| `GROUP BY` Int64, 400,000 groups | 337.2 | 124.9 | 2.70 | 3.1 / 3.1 |
| `GROUP BY` text | 503.1 | 398.1 | 1.26 | 32.3 / 30.7 |
| `DISTINCT` Int64 | 1,060.2 | 267.8 | 3.96 | 16.0 / 9.5 |
| `DISTINCT` text | 1,000.0 | 478.0 | 2.09 | 32.4 / 32.3 |
| TopK, 2 KB rows | 455.3 | 241.3 | 1.89 | 96.1 / 46.1 |
| Large join | 353.5 | 336.7 | 1.05 | 6.1 / 6.1 |
| Wide sort | 638.0 | 623.5 | 1.02 | 116.9 / 116.9 |
| Multi-stage | 1,923.4 | 1,805.0 | 1.07 | 139.3 / 139.3 |
| Presorted sort | 210.5 | 225.3 | 0.93 | 17.2 / 17.2 |

Before A1, the Int64 `DISTINCT` already ran out of memory at this limit.

Block copies of contiguous merge winners target the presorted sort, and they show no clear gain there: 1.12 in memory, 0.93 spilled. They stay because the plan asks for them and they are tested, but they are the first thing to remove if simplicity matters more.

### `pax-bench`, 32 KiB pages (18 runs)

| Measure | Before A1 | A4 | A5 |
|---|---:|---:|---:|
| Insert 20,000 rows, ms | 94.7 | 98.0 | 98.2 |
| 5,000 point reads, ms | 4.58 | 4.85 | 4.52 |
| 2,000 updates, ms | 7.65 | 7.83 | 7.94 |
| 2-column scan, ms | .67 | .73 | .74 |
| 6-column scan, ms | 1.98 | 2.47 | 2.33 |
| View step, 10 groups, ms | .236 | .175 | .161 |
| HTAP commits / scans in 200 ms | 715 / 280 | 823 / 273 | 858 / 288 |
| WAL recovery, ms | 7.10 | 8.13 | 8.11 |

The 6-column scan is still about 18% slower than before A1.

## Verification

### Tests for the gate

| Gate item | Test |
|---|---|
| Pool reuse, panic safety, concurrent queries | `pool::tests` (4) |
| Threads return to baseline after drop | `exec_pool_tests::database_drop_joins_every_pipeline_worker` |
| Typed and encoded keys, exact admission, collisions | `group_index::tests` (5) |
| Kernels against the generic path: nullable, extreme values | `ungrouped_kernels_match_the_grouped_loop`, `wide_sums_match_scalar_addition`, `count_of_not_null_columns_still_skips_padded_nulls` |
| Chunk boundaries unchanged | `next_chunk_cuts_where_single_rows_would` |
| TopK and merge copies | `topk_gather_copies_only_the_surviving_rows`, `contiguous_winners_match_interleaved_rows` |
| Page views and buffer sharing | `overflow_in_another_column_keeps_views_in_the_page`, `a_decoded_block_is_independent_of_its_input_and_shared_by_its_readers` |
| Scan choice: selectivity, skew, stale estimates | `access_path_follows_selectivity_skew_and_table_growth` |
| DML `RETURNING`, CDC reconstruction | `mapped_dml_scans_keep_complete_row_images`, `dml_scan_plans_emit_mapped_columns_then_row_id` |
| Drains under memory pressure | `spill_drains_write_large_blocks_while_competitors_hold_memory` |
| View state lookups | `sorted_lookups_keep_the_blocks_of_skipped_runs`, `refused_lookup_releases_kept_blocks_but_no_in_memory_run` |
| 4,096 rows of 16 KiB under 2 MiB: scan, join, aggregate, window, view | `spill_tests::sixteen_kib_rows_under_two_mib_cap_match_reference_across_operators`, `materialized_view_sixteen_kib_rows_under_two_mib_cap_match_reference` |

The drain test fails when any of its three fixes is removed, and the refused-lookup test fails without its guard for in-memory runs. `refused_old_state_lookup_releases_buffered_transitions_and_retries` now uses 256 groups: its 64 groups fit one block, and it only saw several reads because of the repeated decoding.

### Commands

Run with `--offline`, separate target directories and debug info off.

| Command | Result |
|---|---|
| `cargo build --locked` | Succeeded |
| `cargo clippy --locked --all-targets` | No new warnings |
| `cargo test --locked --all-targets` | Run as separate suites in parallel. All passed: lib 638, CDC 29, concurrency 10, DBSP circuit 17, DBSP 8, docs 1, pool 1, group commit 9, hint sweeper 12, index 11, MVCC 5, PAX page 9, recovery 24, spill 18 (1 ignored by design), SQL index 12, SQL numeric 9, SQL optimizer 21, SQL query 12, SQL 8, SQL transaction 7, vectorized exec 30, vectorized scan 5, IR probe 2, recursion 7 |
| `cargo test --locked --release --test concurrency_tests` × 5 | 10 passed each time |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --test spill_tests -- --ignored` (seeded DISTINCT and EXCEPT stress, 24 seeds, 256 KiB) | 1 passed |
| `pax-bench --keep-sample`, then `pax-inspect /tmp/fdb_bench_32768 verify` | Verification passed |
| `cargo fmt --check` | Touched files are clean except `tests/pax_page_tests.rs`, whose 12 differences predate A5 |

## Remaining risks

- **Very small limits.** At 128 KiB, `SELECT a.id FROM a WHERE a.k IN (SELECT b.k FROM b WHERE b.tag <= 3 AND (b.pad > '' OR a.id < 0))` ends with `MemoryLimitExceeded`. A4 failed 4 of 8 runs and A5 fails 8 of 8: the smaller typed build now stays in memory, and nothing can make a finished join table spill.
- **Software CRC32C.** `src/checksum.rs` handles one byte at a time. It took 78% of the CPU in the view profile before the lookup fix. It also covers pages and the WAL, so a faster version with identical output is a good follow-up. Not changed here.
- **Spill files on network storage.** Each appended block reopens its file, so spilling on NFS stays slow even with large blocks.
- **Index costs assume resident pages.** The cost constants come from this machine. A prepared open range such as `k > $1` is assumed to match a third of the table and usually scans.
- **Documentation mismatch, older than A5.** `docs/SQL.md` lists `UBIGINT`, but the parser rejects it. `BIGINT UNSIGNED` works.
