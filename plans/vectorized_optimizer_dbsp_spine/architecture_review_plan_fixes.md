# Architecture review follow-up fixes

**Proposed plan against `92ea91f` (A5).** Prioritize two memory issues. A5 reports that a correlated IN query fails at 128 KiB. Synchronous view creation can allocate replay data outside the memory manager. Fix these before the [A6 module splits](architecture_review_plan.md#workstream-a6-monolith-decomposition-baseline-hygiene--adversarial-verification-harness). Keep behavioral changes, tests and measurements traceable across those moves.

## Scope and order

The six reports describe successive trees. Use the latest evidence for each finding. Keep the historical reports intact. F1 through F10 identify proposed fixes in this plan. Hyphenated IDs such as F-010 refer to the original audit findings.

| Report | What later work covers | Follow-up |
|---|---|---|
| [A1.1 probes and open issues](architecture_review_plan_A1.1_results.md) | A1.2 funded drains, fixed wide fences and reproduced the DISTINCT failure class. A1.3 covered the MAX and prefix denial probes. A5 repeated the 16 KiB row cases. | F2–F4, F8 for remaining pressure, ownership and measurement gaps |
| [A1.2 deferrals and risks](architecture_review_plan_A1.2_results.md#deferred-items) | A1.3 replaced timed waits, funded top-k, join, radix, fan-in, sets and DBSP transitions. A3 exercised async pressure. | F2 for relief safety, F4 for location and descriptor bounds, F8 for missing evidence |
| [A1.3 closure](architecture_review_plan_A1.3_results.md#closure) | All six outstanding cells completed. Source reads from the spool and stage overflow now request relief. The last run stopped after 3/5 paired rounds, before the stress and loaded gates. | F1–F3 for other reads and pressure, F9 for peak growth and the final verification section for repeat runs |
| [A3](architecture_review_plan_A3_results.md) | Worker startup, writer loans, aggregate drain credit and spilled set emission were fixed. A4 moved ordinary seeding off the DDL gate. | F3 for the exact interleaving, F5–F6 for seeding, F8–F9 for the semantic audit and costly joins |
| [A4](architecture_review_plan_A4_results.md#remaining-risks) | The three-phase seed, flush exclusion and cancellation protocols exist. | F5–F7 for their remaining memory, availability and lifecycle risks |
| [A5](architecture_review_plan_A5_results.md) | Typed keys, large drain blocks, grouped lookup reuse and the benchmark reopen fix are the baseline. | F1 for the failing join, F4 for writer opens, F9–F10 for performance, index choices and SQL types |

**Delivery sequence**

1. **P0** — execution owns F1 and views own F5. Give each a failing regression and an independent patch. Start the low-cost F10 SQL correction and F8 evidence inventory alongside them.
2. **P1** — execution owns F2–F3, spill owns F4, and views own F6–F7. Use F1's probe contract in F2. Recheck F1–F2 after F4 changes read costs. Land F5 before extending off-gate replay in F6. Establish the DROP invariant in F7 before adding new cancellation paths.
3. **P2** — complete F8 and use its counters in F9–F10. Ship measured wins independently. Carry permanent tests into A6. Keep the A6 formatting, warning cleanup and mechanical moves in separate changes.

Across all fixes, retain the hard limits, default spine budget and original fixtures. Reserve mandatory bytes before retaining or mutating state. Refuse an intrinsically oversized unit cleanly. Avoid polling sleeps, uncharged fallback buffers and unconditional reductions in staging budgets. Keep formats at V1. No persistent format change is proposed.

## F1. Guarantee a first probe after a RAM hash build

[A5 reported](architecture_review_plan_A5_results.md#remaining-risks) 8/8 failures on A5 and 4/8 on A4. Add this exact case to `grace_join_fixture_matches_in_memory` in `tests/spill_tests.rs`. The current `narrow_in` case omits the correlated disjunction and must stay as a separate control.

```sql
SELECT a.id FROM a
WHERE a.k IN (
    SELECT b.k FROM b
    WHERE b.tag <= 3 AND (b.pad > '' OR a.id < 0)
)
```

1. Record the optimized plan, build modes, worker count, live table and spool charges, and first refused label. Check for additional simultaneously live builds introduced by decorrelation. Reproduce in the fixture's query order and in isolation. Distinguish probe input, residual, output and downstream refusals.
2. In `src/exec/pipeline/join.rs`, `HashJoinBuildSink::finalize` can still spill untouched staged rows until it publishes `HashJoinMode::InMemory`. After publication the table is shared and the mode is fixed. Before that decision, include the minimum concurrent probe working set in admission. Derive it from actual probe requirements, including one bounded source unit, key and residual scratch, one output tile and mandatory downstream space. Account for each active worker or reduce probe parallelism to the funded count.
3. Hold the reservation across the handoff and lend it only to mandatory probe operations. Recheck against actual table growth while the staged input and drain remain available. When the minimum cannot be secured, discard the tentative table and take the existing Grace path. Use that path up front when a safe bound cannot be established under pressure. Never restart a probe after emitting rows.
4. Force a competitor between finalize and first pull. Test exact funding and one byte short, Grace fallback, cancellation and early stream drop. Assert the intended join mode with a counter or hook, since unrelated spills can satisfy a query-wide spill check.

**Pass** when the two-worker fixture completes eight consecutive runs at each of 128 and 256 KiB with the exact high-budget multiset, including NULLs and duplicates. Also cover one and four workers, trigger ratios 0.75 and 1.0, generic and typed keys, skew, chained joins and `Single` cardinality errors. The narrow control should still use RAM when funded. No retained files or charges may survive query teardown.

## F2. Audit retained block reads and the relief hook

The [A1.3 source-read fix](architecture_review_plan_A1.3_results.md#stress-range-6-source-block-reads-had-no-relief) is safe because a failed read has consumed nothing. Verify that property per caller before extending it.

| Production sites under `src/exec/pipeline/` | Decision and test |
|---|---|
| `join.rs` Grace build, probe, recursive repartition, fallback, nested loop and spilled `Single` | Inventory every `read_batch_retained` call, including retries. Mark who holds the table, writer, block and cursor. Exercise refusal on the first and later blocks and across a partition change. |
| `sort.rs` at `topk_run_read` and `window.rs` at `window_run_read` | Pause during replay with a charged candidate set or partition and a retained prior output. Check OFFSET, ties, peers, signed weights and block boundaries. |
| `spool.rs` and `scheduler.rs` | Keep `spilled_source_block_reads_ask_a_sibling_for_relief` as a positive control for both source paths. |

- For each site record the reservation label, retry boundary, held locks, eligible releaser and terminal condition. For independent sources use `pressure::read_block_with_relief` or the same protocol with the correct decoded read bound. For operator-owned state, drain or release local buffers first, or fund a refill before retention. Preserve existing workspace retries. Never call back into the same borrowed sink or wait for a sibling behind a held gate. A single worker still needs a progress argument.
- Test a releasable sibling, a foreign query holding all spare bytes, cancellation during a request, and injected I/O failure. Require exact output once after relief, or a traced, prompt failure when no legal release exists. Check cursor position, unsealed partial output, loan repayment and cleanup. Document justified direct reads in `docs/EXECUTION.md`.
- In `pressure.rs`, prefer a borrowed callback passed through the active worker scope where feasible. If the thread-local lifetime erasure remains, keep it private and document both installation and dereference invariants. Extend nesting, recursive entry and unwind tests through A5 pool reuse. Run a second query on the same helper after panic and cancellation and prove the prior hook and registry cannot be reached.

## F3. Pin the DISTINCT interleaving with a deterministic test

The A3 test proves a loan occurred. Seed `0x62ecd04b6` passed by itself 30 times, so a lone seed cannot establish the failure mechanism.

- Replay the full ninth range of the [A3 sweep](architecture_review_plan_A3_results.md#entry-gate) with preceding queries on the same database. Record the two workers' table sizes, radix staging debt and remaining credit before the first `hash_agg_distinct_drain` chunk. Use the historical 452-byte refusal as a diagnostic, not a fixed allocator-dependent assertion.
- In `src/exec/pipeline/agg.rs`, use barriers and a competitor reservation to recreate that state after initialization. Exercise a refused update, spill trigger, credit replenishment and explicit relief. Force the ordinary drain path to need the loan. A test-only control withholding it must expose the failed admission or fallback, even if a row-at-a-time path still completes.
- Compare grouped COUNT/SUM/AVG DISTINCT, mixed aggregates, SELECT DISTINCT and signed EXCEPT with the 512 MiB oracle. Preserve the A3 startup countdown, wider first row, previous writer loan, global credit transfer and first partition gather tests. Require exact contributions, no outstanding debt and zero leaks. Keep the full seeded gate separate from this test.

## F4. Bound run metadata and reuse writer handles

[A1.2](architecture_review_plan_A1.2_results.md#wide-rows) solved full fence retention. `PagedWriterIndex::locs` and the sealed paged reader still scale by 24 bytes per block. Many small runs also consume descriptors even with a bounded reader FD cache. Address these separately in `src/exec/spill/{run_index,run_file,manager,merge}.rs`.

1. **Locations.** Keep small directories resident. Once the charged capacity would exceed the budget, stream fixed-width locations to temporary storage. Use arithmetic page addressing and a bounded, charged cache shared across readers. Cover sorted and unsorted runs, transition scratch, anchors, the previous maximum, optional Bloom storage and one mandatory lookup. Retain maximum read bounds for fan-in planning. Make newly fallible lookups such as `block_location` propagate I/O errors through all callers, distinct from an absent block.
2. **Seal and reopen.** Stream the existing V1 index and CRC. Rebuild temporary locations from the sealed run on managed and standalone open. Check CRC before trusting entries, then check counts, checked offset arithmetic, extents, row totals, fence lengths and ordering, descriptor and footer consistency. Test internally inconsistent entries with recomputed CRCs. Keep exact binary seeks without anchors.
3. **Live runs.** Charge descriptor and collection capacity. Trigger funded consolidation before creating another run would consume the last merge workspace. Apply backpressure before accepting input if consolidation cannot start. Verify bounded live descriptors with many tiny runs across concurrent readers.
4. **Open files.** `write_encoded_block` reopens by path when the writer has no file. Extend the existing `RunFdPool` or its budget to cover writable leases, temporary index handles and in-use handles after eviction. Keep access modes separate, verify file identity on reopen, use positional writes, and release leases on seal, failure and cancellation. Avoid holding a pool lock across I/O or waiting for a second lease while exhausting the pool. Measure opens per block and actual peak handles under eviction.

**Pass** with a deliberately small test budget forcing several directory pages, later-block transition, repeated eviction and reopen after removing all temporary files. Compare every seek to a full reference scan for descending encodings, repeated fences, embedded zero bytes, wide keys, empty anchors and Bloom on/off. Inject create, append, copy, read and seal failures and cancellation. Require no orphan run, index or location file. Repeat the 1/4/16 KiB view cases at 2 MiB. Use local disk and injected open latency to quantify the network-storage concern without placing databases on NFS.

## F5. Charge synchronous seed replay in both phases

`Database::replay_view_seed_tail` in `src/db.rs` calls `next_batch` and `concat_table_deltas`. The 256-frame and 16 × target-row thresholds limit a step only after a frame arrives. Neither accounts for its byte width or concatenation peak.

1. Share the log-backed `CdcReader::next_batch_admitted` protocol in `src/cdc/reader.rs` and the burst sizing and `build_burst_table_deltas` logic in `src/dbsp/view.rs`. Keep the async subscriber rules separate. Charge decode, retained frames, lookahead, table bookkeeping, weights, concatenation scratch and output through `prepare_step`. Keep frame and row limits as extra bounds.
2. Track the last applied position separately from reader lookahead. On temporary pressure, apply a funded prefix of complete commits, then retry the untouched frame. Retain its charge or rewind to the unapplied boundary. Preserve schema checks, commit ordering and a single logical snapshot bootstrap. For an oversized frame return a precise error before registration. Never advance the seed watermark past unapplied data.
3. Bound each Phase B round by a sampled frontier or work budget so writers cannot extend it indefinitely. In Phase C, release the gates before waiting or retrying under pressure, then repeat name, stamp and continuity checks. Bound retries and fail cleanly if no progress is possible. Release the private circuit and `ViewSeedPin` on all exits.

**Pass** with pressure at first frame, lookahead, concat and prepare in B and C, including one very wide frame, multiple tables in one commit, empty commits, schema change, cancellation and retry. Compare per-commit replay and final SQL results. Observe peak live memory independently, verify pins and active transactions return to baseline, and prove a failed seed publishes no view. Repeat async pressure and subscriber tests to catch shared-helper regressions.

## F6. Reduce OLTP stalls and define concurrent DDL behavior

Keep A4's gated seed as the correctness fallback until the replacement proves continuity. Instrument gate hold time, Phase B work, replay lag in bytes and commits, fallback reason and writer latency separately.

- **Sync over Sync.** In Phase A capture upstream snapshots and enroll bounded, charged delta readers at the same commit cut as the base snapshot. Reuse snapshot-plus-subscription enrollment. In B merge base and upstream deltas by commit timestamp, applying all parts of one transaction together. Require a publication frontier for each input, including commits with no matching delta. An empty queue alone proves nothing. Validate registration IDs, schema stamps and dependencies again in C. Preserve direct dependencies and the prohibition on Sync over Async.
- **Lost history or a long tail.** On eviction, a gap, or degraded recording, discard the private seed and release all pins. Try a fresh off-gate snapshot once when recording is healthy. If continuity still cannot be proved, retain the locked reseed and count it. For sustained writes, return to B when the C tail exceeds its byte or frame allowance, with a bounded fallback. Preserve `CdcConsumerRaced` for transactions predating arming. Document the remaining exceptional stall in `docs/DBSP_ZSETS.md`.
- **DDL during a scan.** Today `drop_table`, `create_index` and `drop_index` see the internal snapshot as an active transaction. Track internal seed pins separately for admission decisions while keeping MVCC and reclamation protection. When only seed pins block DDL, release both gates, wait for the observed pins to finish, reacquire in order and recheck all conditions. Prevent new seeds from starving queued DDL. Keep the existing refusal for active user transactions. Document this proposed return to waiting in `docs/TRANSACTIONS.md`.

**Pass** when a barrier proves commits complete during a chained view scan and a mixed base/upstream commit appears once. Extend `off_gate_view_seeding_under_concurrent_oltp_matches_sql_oracle` with fan-in, an idle upstream, a lagging reader, lost frames, DROP/recreate, `IF NOT EXISTS`, failed enrollment and each DDL operation. Compare to SQL at the registration frontier. Verify the healthy case avoids gated reseeding, the degraded case remains exact and no waiter, transaction, subscription or watermark leaks.

## F7. Guarantee flush progress and restrict commit skipping

These are preventive changes in `src/dbsp/view.rs` and `src/db.rs`. Checkpoint already excludes concurrent commits and async workspace release currently runs on async views. The public flush path should also be safe under continuous Sync writers.

1. Publish a pending flush request under the reservation mutex **before** waiting for `in_flight` to drain. Stop new optimistic reservations from overtaking it. Order flushes and exact writers fairly, accounting for an optimistic writer falling back to exact. Use a guard to clear the request and wake waiters on success, error or cancellation. Never block publication of already admitted work.
2. Separate irreversible registry removal intent from the circuit cancellation token. Have `begin_drop` bind the intent to the exact registration under the registry lock after checking dependents. Carry that identity through removal. Permit commit collection and `prepare_exact` to skip only that registration. Propagate other cancellations before WAL and preserve the post-WAL publication contract. Reject new dependents while dropping.
3. Extend the paused Tier-2 flush test with a sustained optimistic stream, queued exact writer, two flushes and injected failure. Assert bounded overtaking by event order, refreshed snapshots, released old runs after readers drop, correct weight bounds and successful subsequent writes. Race two drops, replacement by name, rejected dependent drops, shutdown and cancellation without DROP. No surviving view may miss a committed delta. Repeat the Stage-3 allocation and retirement probes in release mode and assert zero slot overflows.

## F8. Complete the evidence matrix

Start from [A1.1 §6A](architecture_review_plan_A1.1_leftovers.md), [A1.2 §4.2](architecture_review_plan_A1.2_results.md#42-evidence) and the [A3 verification gate](architecture_review_plan.md#verification-gate-a3). Map each row to a current test, the path it actually exercises, its oracle and its result on the candidate revision. Reuse existing coverage, adding tests only for missing assertions or paths. Label sampled fault injection accurately.

| Area | Evidence required |
|---|---|
| Accounting | Extend the independent backing-allocation and allocator probes in `src/exec/batch.rs` and `test_alloc`. Separate deduplicated live capacity, scratch and unused protected bytes. Reconcile global, per-kind and query charges across transfers and loans. Record RSS separately. Collect worker-local copy, key and reservation counts per query across pool reuse. Verify a deliberate copy or post-denial allocation trips the probe. |
| Ownership | Chain slice/filter/take/mixed project/negate/empty slice over fixed, Boolean, inline and long text/binary views, nulls and weights. Include pinned and charged zero-column and NullArray inputs. Check eager-copy equality and exact last-owner release. Exercise foreign managers through staging, DISTINCT and radix, multiple spool readers in varied drop orders, and retained spilled `Single` output after dropping build, tile and reader. |
| Copies and keys | Exercise real PAX ORDER BY, oversized direct flush and a spilled `SpoolSource` into sort, top-k, full window sink, hash and nested-loop builds, CTE spool and DISTINCT separately. Require zero staging detaches on eligible inputs and report each 1.25× peak check with its batch denominator and workspace bytes. Feed each RAM compaction result into the next for five rounds and assert one run footprint after each. Drop both spine iterators and payloads while retaining sliced keys and check only key capacity remains. Verify payload-only scans build zero keys and short wide-block fan-in excludes obsolete wrapper costs. |
| Pressure | Cross missing ownership and trigger-ratio cases with cancellation and write faults. Pause raw gather, aggregate conversion and a failed wide BinaryView spine retry. Test wide-first and narrow-first skew, weighted coalescing, a 4 KiB widening projection over 4,096 rows, UNION ALL fan-out and slow/dropped streaming consumers. Preserve the 16,383/16,384 target boundary and 4,096 × 16 KiB tests at 2 MiB. Check unchanged snapshot and watermark after hard denial and exact retry. |
| A3 semantics | Audit the four `a3_*` cases in `tests/dbsp_circuit_tests.rs`, the operator contracts in `src/dbsp/circuit.rs` and window replay tests. Cover F-010 snapshot arithmetic, F-012/013 NULL and timestamp ordering, mixed CASE, guarded and cancelled pairs, F-015 delayed/suffix/peer frames and typed sums, F-021 arity/nullability/key layout, F-027/028/029/032 dependencies, headers, zero limit, 200 shallow scans and RANGE diagnostics. Repeat selected/dense, alias, typed/generic and forced-spill comparisons. |
| Async | Extend `async_view_recovers_from_first_frame_lookahead_and_concat_pressure` and the subscriber eviction tests where needed. Check single-commit replay against ordered deltas, source and unrelated schema changes, enrollment during pressure, first-event and full-ring eviction, cancellation, applied timestamp and CDC pin after each retry. |

Feed these cases into A6's differential harness. Compare high-budget SQL, forced spill, Sync, Async after a barrier, and independent snapshot-plus-signed-CDC reconstruction after each transaction where supported. Assert rows, weights, error classes and dispatch counters. Use an independent expected value for shared arithmetic and predicate code.

## F9. Resolve performance questions by measurement

Use [A5's tables](architecture_review_plan_A5_results.md#benchmarks) as observations. Compare interleaved release builds on the same local disk with identical data, settings and benchmark code. Use `92ea91f` as the immediate baseline and `8386ae1` for pre-A1 PAX comparisons when available. Apply the same view-before-database drop order to older harnesses. Record samples, median, quartiles, p95 commit latency, spill volume, copied bytes, reservation operations, live peaks and headroom. Rerun suspected regressions in isolation. For each optimization, require a repeatable gain over run-to-run variation on its target workload and no unexplained regression on the controls. If a candidate fails, retain the baseline and record the result.

| Question | Experiment and decision |
|---|---|
| Why is the 32 KiB six-column scan still ~18% slower than pre-A1? | Split page validation, overflow checks, view construction, selection, coalescing and detachment. Compare two/six columns, sparse/dense selection and overflow in projected versus unrelated columns at 16/32/64 KiB. Optimize only measured costs. Preserve page release, mutable-page detachment and alias tests. |
| Do contiguous merge copies earn their complexity? | Toggle only the range-copy path. A5 reported 1.12× in RAM and 0.93× spilled for presorted data. Compare presorted, interleaved, wide, signed and single-range outputs. Remove the specialization if it has no repeatable end-to-end benefit. Preserve detachment where a slice would outlive its block charge. |
| How much does CRC32C cost now? | Reprofile after A5 lookup reuse. The 78% sample predates that fix. Benchmark runtime-dispatched hardware acceleration with the portable `src/checksum.rs` implementation as oracle and fallback. Require identical whole and incremental checksums for empty, unaligned, random and split inputs, the standard vector, corrupted runs, CDC, pages and WAL recovery after reopen. Ship only a measured improvement. |
| Where is memory tight? | Repeat `a1_2_bench` top-k, scan aggregate, many groups and the 40 × 2,500-row three-view workload at 8 MiB and 1 GiB. A1.3 reported higher top-k and DBSP read peaks and only 30 bytes spare on one spill run. Break down cached blocks, workspace, state and output. Force pressure and verify cache release, exact retry and large drain blocks. Retain the A1.3 top-k gain and A5 grouped lookup and DISTINCT gains. |
| Are other slowdowns reproducible? | Repeat no-view, Sync and Async commits and catch-up under concurrent scans, point operations and recovery. Vary heterogeneous join candidate counts and measure comparisons. Narrow candidate prefixes only when SQL equality, NULL handling and error order are provably preserved. Report noisy results as inconclusive. |

Keep A5's rejected direct append, dense group index, masked/fused aggregates and batch-target changes closed unless a new workload changes the evidence. Keep the required decode and detachment copies. Leave overflow metadata out of V1. Treat zone maps as a separate experiment requiring measured write cost, footprint and visibility-safe pruning across versions.

## F10. Improve index estimates and honor the SQL type table

- **Index access.** `src/sql/opt/stats.rs` estimates `cached_share` from pool capacity and estimated leaves. `access_path.rs` already applies miss costs. Measure actual warm, cold and competing-table behavior against this proxy. Calibrate scan and fetch costs on held-out workloads. For prepared ranges such as `k > $1`, re-evaluate eligible scan choices at binding/execution using concrete bounds and existing range estimates. Keep the one-third heuristic for genuinely unknown open bounds and fixed ranking when statistics are unavailable. Preserve schema invalidation and residual checks. Extend `access_path_follows_selectivity_skew_and_table_growth` with repeated selective and broad bindings, skew, cold pages and growth. Compare results with a full scan and record chosen and rejected costs in EXPLAIN or test diagnostics.
- **SQL type.** Keep the documented `UBIGINT` spelling in `docs/SQL.md`. The locked sqlparser emits `ast::DataType::UBigInt`, while `sql_data_type_to_fdb` in `src/sql/types.rs` recognizes that spelling only as a custom name. Map the dedicated variant to `UInt64`. Test CREATE, CAST, round-trip values above `i64::MAX`, negative and overflow rejection, and the other documented aliases against `BIGINT UNSIGNED` in `tests/sql_numeric_tests.rs`.

## Verification and closeout

Run focused tests with each patch. For sign-off record the commit and any working-tree fingerprint, toolchain, machine, limits, seeds, timings and failures. Run database files on verified local disk, setting `TMPDIR` and benchmark `WORK` accordingly. Check free space and memory first, serialize long suites and clean only run-owned artifacts. `pax-bench` replaces fixed paths under `/tmp`. Give the harness an isolated local scratch root before use if those paths are occupied or on tmpfs. Verify the preserved 32 KiB sample with `pax-inspect`.

```sh
cargo fmt --all -- --check
cargo build --locked
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --test docs_tests
cargo test --locked --test dbsp_circuit_tests --test cdc_tests --test recovery_tests \
  --test group_commit_tests --test sql_query_tests --test vectorized_exec_tests
cargo test --locked --release --test concurrency_tests
cargo test --locked --release --lib stage3_
cargo test --locked --release --lib dbsp::retire
```

For changes affecting progress or concurrency, run the following on **one final candidate**. Preserve the [A1.3 decision](architecture_review_plan_A1.3_results.md#closure) to use 30 loaded rounds. These are new verification runs. Earlier partial runs remain historical evidence.

```sh
set -e
for i in $(seq 1 5); do
    cargo test --locked --test spill_tests -- --test-threads=8
    cargo test --locked --test dbsp_circuit_tests -- --test-threads=8
    cargo test --locked --release --test concurrency_tests
done
for pass in 1 2 3; do
    for i in $(seq 1 10); do
        FDB_DISTINCT_SEEDS=24 FDB_DISTINCT_SEED0=$((0xA12D15 + i*7919)) \
            cargo test --locked --test spill_tests \
            distinct_and_except_seeded_stress_under_256_kib_with_two_workers \
            -- --ignored --exact
    done
done
for i in $(seq 1 30); do
    cargo test --locked --test spill_tests -- --test-threads=8
done
```

Confirm the ignored filter actually ran one test per set. Save the first failure's seed range, query order and admission trace. After a fix restart affected gates on the new revision. Record completed counts and interrupted checks separately.

Close each ID with the changed files, regression test or measurement, outcome and remaining risk. Update execution, transaction, configuration, SQL and storage documentation as applicable. Add removed public names to `tests/docs_tests.rs`. Track existing formatting drift, Clippy warnings and `fetch_update` deprecations against the baseline. Require clean touched code now and repo-wide formatting and Clippy with `-D warnings` at A6.
