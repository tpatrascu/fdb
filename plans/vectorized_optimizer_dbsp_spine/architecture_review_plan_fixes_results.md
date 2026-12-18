# Architecture review fixes — results

Completed on 2026-12-18 for [the plan](architecture_review_plan_fixes.md), then extended the same day to close the gaps the first pass left open. All gates passed on one unchanged final candidate. Some measurement and evidence items remain open, listed under [Remaining gaps](#remaining-gaps). A6 cleanup was not started, and nothing is committed.

- **Base:** `2e3c584`, whose source is identical to A5 (`92ea91f`).
- **Final candidate:** SHA-256 `71443fc163d9f120f2e486446f78b904f83d29ee2d7c93fc31264b0598307797` over every file in `src` and `tests` plus `Cargo.toml` and `Cargo.lock`, including the untracked `src/exec/pipeline/read_sweep_tests.rs` and `tests/differential_tests.rs`. The command is `find src tests Cargo.toml Cargo.lock -type f | LC_ALL=C sort | xargs sha256sum | sha256sum`.
- **Superseded candidates:** `4433f456…` (first pass) had the view creation stall described below. `090c1cd2…` failed a paired round on a refused commit. Neither should be used.
- **Unchanged:** V1 formats, memory limits, test fixtures and the default spine budget.
- **Machine:** Intel i7-1165G7, 8 logical CPUs, 15 GiB RAM, Rust 1.100.1. Databases ran on local ext4 because the checkout is NFS and `/tmp` is tmpfs. Tests and benchmarks were built from a byte-identical local copy of the checkout.
- **Logs:** `/var/tmp/fdb-fixes.izkX3s2m`, in `v2` (suite), `g2` (repeat gates), `b2` (benchmarks) and `lat*.txt` (writer latency).

## Changes since the handover

The handover candidate passed its own all-targets run, but a failure-rate probe showed it refusing tight-memory sorts that A5 completed. The fixes:

| Area | Change |
|---|---|
| Run fences (F4) | Each run could keep 16 KiB of index fences at any limit, so about 15 retained runs starved the next flush. The budget is still `limit / 64`, but its floor is now 4 KiB (`run_index.rs`). |
| Live run reduction (F4) | Merging runs during ingestion is now optional. A refusal keeps every original run and retries later. Only past four times the threshold does it fail the sort. The flush workspace now covers the run descriptor, and the handover's smaller sort blocks and merge output went back to A5 sizing. |
| Sorted merge as a join probe (F1) | The read size was reported as unknown, which always forced Grace. The merge now reports its bound and takes its share of the join's handoff. A probe that reads only such merges asks for one worker's grant. Works under `UNION ALL`. |

Share of runs completed under tight memory, 1,500 rows sorted with two workers unless noted, 24 runs per budget:

| Batch rows, key bytes | Budgets (KiB) | A5 | Candidate |
|---|---|---:|---:|
| 4096, 1000 | 256, 288, 320, 352 | 22, 4, 13, 23 | 24, 24, 24, 24 |
| 4096, 1000, one worker | 256, 288, 320, 352 | 0, 24, 24, 24 | 24, 24, 24, 24 |
| 4096, 400 | 256, 288, 320, 352 | 18, 24, 24, 24 | 24, 23, 24, 24 |
| 512, 1000 | 256, 288, 320, 352 | 23, 24, 24, 24 | 24, 24, 24, 24 |
| 64, 1000 | 256, 288, 320, 352 | 20, 13, 24, 24 | 24, 24, 24, 24 |
| **Sort, total** | | **400/480** | **479/480** |
| **Sort joined to a 20-row table**, five shapes | 256, 320 | **209/240** | **238/240** |

The remaining refusals are clean errors that depend on how two workers interleave. At these budgets neither tree guarantees completion with two workers.

New tests:

- `every_refused_seed_admission_is_exact_or_clean` refuses each of the 126 admissions of a chained view seed in turn. Six runs refused cleanly and 120 registered the exact view. No pin, charge or registration leaked.
- `read_sweep_tests.rs` refuses retained reads at the first, second, middle and last occurrence in SQL plans: Grace partitions and repartitions, skew fallback, `Single` joins, nested loops, windows and spools. It also covers opening a merge probe.
- `a_published_ram_join_probes_without_any_free_memory` gives a competitor every free byte at one admission after the handoff. A one-off run over all 1,308 positions returned exact rows each time. The permanent test samples them.
- `a_sorted_merge_probe_keeps_a_small_build_in_ram`, `wide_key_sorts_fit_a_small_budget`, `a_refused_live_reduction_keeps_every_run_and_retries_later`, `a_split_share_is_never_free_and_leaves_earlier_loans_intact`, `disk_location_reopen_rejects_resealed_entries_and_removes_its_file` and `failed_index_and_location_writes_leave_nothing_behind`.

## Second pass: closing the gaps

Two defects turned up that the first pass had missed.

**View creation could stall writers for seconds.** The first pass allowed eight catch-up rounds and then rescanned the whole table under the write gate. Writers that committed in every gap always forced that scan. The seed now keeps catching up off the gate for as long as each round shrinks the lag by a quarter. It finishes a short or non-shrinking tail under the gate in bounded bursts. Four writers, a 400,000-row table, worst single commit and view creation time over three runs:

| Cell | A5 | First pass | Final |
|---|---:|---:|---:|
| Worst commit, grouped view, no fsync | 90 ms | 21,789 ms | 81 ms |
| Worst commit, filter view, no fsync | 75 ms | 6,308 ms | 81 ms |
| Worst commit, grouped view, fsync | 21 ms | 863 ms | 19 ms |
| Slowest creation, grouped view, no fsync | 3.3 s | 34.2 s | 3.5 s |

The longest single hold of the write gate in the final runs was 8.8 ms. `ViewSeedStats` now reports `max_gate_time`, `max_lag_bytes` and `gated_tail_replays`, and `CdcStats` reports `total_bytes_appended`.

**A commit could fail because an async view held memory.** `f006_memory_admission_…` failed in one paired round. Under eight-way load it failed 2/60 on A5, 7/60 on the first pass and 4/60 on the second candidate, so it predates this work. A commit refused memory while preparing a synchronous view now pauses the async workers for up to one second and prepares once more. The test then passed 300/300 under the same load.

| ID | Closed in this pass |
|---|---|
| F1 | Joins that feed a stage queue (`UNION ALL` branch or streamed final stage) fund the queue from their handoff. Both probe without any free memory. |
| F2 | `unordered_topk_replay_reads_are_exact_or_refused_cleanly` covers `topk_run_read`. |
| F4 | A run file takes its handle permit before it is opened, and sealing and reopening lease a handle per operation. A test counts real handles in `/proc/self/fd` with four threads and pools of one and two. Unmanaged location files now sit beside their run, where the startup sweep removes them. |
| F5 | Cancellation at each of 113 seed admissions, with and without a competitor holding all memory. DDL queued behind a seed crossed with a refusal at every admission. Heap peaks measured by the test allocator stay within the tracked peak. |
| F6 | Fan-in over three upstreams with one idle, a recreated upstream, `IF NOT EXISTS` races, and sustained narrow and wide writers. Latency and lag above. |
| F7 | Sustained optimistic stream against two flushers, one failing on purpose: no reservation overtook a queued ticket. Racing drops and replacements, and shutdown during flushes, reads and waits. |
| F8 | `tests/differential_tests.rs` runs 75 random transactions over three seeds. After each one it compares ample-memory SQL, spilling SQL, a Sync view, an Async view and plain Rust over tables rebuilt from CDC, for eight queries. All agreed. |
| F9 | Merge range copies removed, see below. Grouped-text growth, pre-A1 scans and latency measured. |

## Verification

| Check | Result |
|---|---|
| `cargo build --locked` | Passed |
| `cargo clippy --locked --all-targets` | Passed, no warnings beyond the handover candidate's, which matched A5 |
| `cargo fmt --all -- --check` | **Fails** on 54 existing hunks in seven untouched files. Touched files are clean. |
| All-targets tests | 954 passed, 0 failed, 1 ignored (the stress test below), 28 binaries. Includes the docs test and the focused integration suites. |
| Release concurrency, `stage3_`, `dbsp::retire` | 10/10, 5/5, 2/2 |

Repeat gates on the final candidate, with no failures:

| Gate | Result | Seconds per run |
|---|---|---|
| Paired rounds | 5/5 each for spill (19 tests), DBSP (17) and release concurrency (10) | spill 87–112, DBSP 16–24 |
| Seeded stress, 3 passes of 10 ranges × 24 seeds | 30/30, each confirmed to run exactly one test | 72–147, median 108.5 |
| Loaded spill, `--test-threads=8` | 30/30 | 113–167, median 132.5 |

Two differences from the plan's commands. The built test binaries were run directly instead of through `cargo test`. The plan also says to serialize long suites: the paired rounds were serial, but stress ranges ran three at a time and loaded rounds two at a time. Limits are per database, so sharing the machine adds contention without adding budget.

## Benchmarks

Release builds of the same harness and lockfile, run one at a time in alternating order. Main cells have nine samples per tree and A5 cells six. Times are medians in ms.

| Workload | A5 | Candidate | Ratio |
|---|---:|---:|---:|
| Scan filter, 1 GiB | 28.9 | 6.3 | 0.22 |
| Join aggregate, 1 GiB | 37.2 | 14.0 | 0.38 |
| Full sort, 1 GiB | 280.0 | 244.0 | 0.87, ranges overlap |
| Many groups, 1 GiB | 45.8 | 24.6 | 0.54, ranges overlap |
| Three-view commits, 1 GiB | 2,342.9 | 1,641.0 | 0.70 |
| Full sort, 8 MiB | 1,272.1 | 498.8 | 0.39 |
| Window, 8 MiB | 399.1 | 246.8 | 0.62 |
| Many groups, 8 MiB | 185.5 | 122.3 | 0.66 |
| Three-view commits, 8 MiB | 17,761.6 | 4,019.4 | 0.23 |
| Large join, 8 MiB | 333.2 | 144.6 | 0.43 |
| Multi-stage, 1 GiB | 706.6 | 607.0 | 0.86, ranges overlap |

Every median improved. Samples overlapped for the 1 GiB full sort, window, many groups, 400,000-value DISTINCT and multi-stage cells, and for the 0.1 ms index points.

**The speedup comes from hardware CRC32C (F9), not from the memory changes.** A third build of the first candidate, identical except that it forces the portable CRC, ran in rotation with the other two (six samples each). It took 0.90–1.06× A5's time across the 20 main cells. Two cells separated from A5 without overlap: spilled join aggregate at 0.93× and spilled view commits at 1.02×. Hardware CRC took 0.19–0.93× of the portable build's time. CPUs without SSE4.2, and non-x86-64 targets, should expect roughly A5 speed. These fixtures verify many pages from storage, so fully cached workloads should gain less. That case was not measured.

**Memory costs.** The join handoff raises small-join peaks from 0.1–0.2 to 0.6–1.6 MiB, and join aggregate from 1.1 to 2.3 MiB. Spill volumes rose by at most 0.1 MiB, and wide top-k at 8 MiB fell from 21.9 to 16.4 MiB.

**Grouped-text growth is scheduling, not a regression.** Peaks for 100,000 text groups were identical to A5 to the KiB with one worker (13,259) and two (26,518). With four and eight workers the medians were within 10% of A5 in either direction. How many workers build a full private table depends on timing. The benchmark cell itself measured 35.6 MiB on A5 and 44.6 MiB now, at eight workers. Process high-water memory with eight workers was 178–186 MiB against 173–174 MiB.

**Other measurements.** These ran on interim revisions of this pass, not the final fingerprint.

- **Merge range copies** gave 0.95–1.12× the plain path's time over three runs of eight shapes, with no repeatable gain, so the specialization was removed as the plan requires.
- **Pre-A1 scans** (`8386ae1`), 12 rotated `pax-bench` runs, cached 20,000-row table. The 32 KiB six-column scan took 1.92 ms before A1, 2.16 ms in A5 and 2.23 ms now, so a 16% gap to pre-A1 remains. Small cached scans measured 1–10% slower than A5 with overlapping quartiles, which is inconclusive. Inserts took about half of A5's time, and checkpoint plus recovery about 20% less.
- **Commit p95** with a linear view and four writers: 9.1 ms with fsync (A5 8.7 ms) and 0.39 ms without (A5 0.50 ms), medians of three runs.
- **Spill file opens**, traced: creating took 37 µs median and 87 µs p95, reopening 12 µs and 33 µs.
- **Index or scan choice**, 300,000 rows. With the table cached the planner's pick was within 1.28× of the faster path. It can be wrong elsewhere: up to 5.7× slower after a cold start with scattered matches, 6.1× cold with clustered matches, and 7.2× (3.5 ms) when the pool holds a third of the table. The cost model does not know what is resident or how clustered an index is. Counting only resident pages would fix the first case and worsen clustered ones, so the constants were left alone.
- **Tight-memory joins** scored 237 and 239 of 240 on the first pass, and 238 and 240 now. The sort half of that table was not rerun.

`pax-inspect verify` passed on the kept benchmark sample.

## Remaining gaps

| ID | Still open |
|---|---|
| F1 | Tile and scratch sizes are estimates. A5's original failure never reproduced here. A `UNION ALL` branch without a join can still be refused cleanly when no memory is free. |
| F2 | Merge refills use protected bytes, so the injection cannot refuse them. Read positions are sampled, with one worker. |
| F3 | The historical worker sizes and writer debt were never recorded and cannot be recovered. |
| F6 | Lost CDC history, a degraded log or repeated refusal still falls back to a full scan under the write gate. |
| F7 | If an async step runs longer than the one-second pause, the commit can still be refused. |
| F8 | The evidence matrix is not mapped row by row to tests. |
| F9 | The 16% six-column gap to pre-A1 is not explained. The breakdown of cached blocks, workspace and state at 8 MiB was not done. |
| F10 | Better cold and clustered estimates need residency and clustering statistics. |

## Earlier evidence

- CRC microbenchmark, seven alternating rounds over 32 MiB: portable and hardware medians were 66,867 and 3,857 µs at 64 B, and 67,652 and 3,119 µs at 32 KiB. Checksums agreed.
- Before the F5 patch, a 192 KiB commit at a 128 KiB limit registered a view incorrectly. It now refuses and releases its pins.
- The handover candidate passed its all-targets run in 374 s. Those results are not counted above.
