# Phase 7 results

Implemented [phase7_plan.md](phase7_plan.md) against `af0862c`. See [verification](#verification-commands) and [scope and limits](#scope-and-limits) for the tested configurations and remaining constraints.

## Status

| Step | Deliverable | Status | Notes |
| --- | --- | --- | --- |
| P7.1 | Checked duration expressions in scalar and Arrow evaluation | Done | `vec_expr` (40 passed), `sql_numeric_tests` (11 passed) |
| P7.2 | Bounded ordered seeks across RAM and disk runs | Done | `exec::keys` + `exec::spill` (111 passed), `spill_tests` (19 passed) |
| P7.3 | Recursive binding and acyclic logical graph | Done | `sql::` (48 passed), `sql_optimizer_tests` (22 passed) |
| P7.4 | Semi-naive batch recursion | Done | `sql_optimizer_tests` (22 passed; 1w/2w, RAM/256 KiB spill, limits, isolation, cancel) |
| P7.5 | Nested incremental DBSP fixed points | Done | `dbsp::` (35 passed), `dbsp_circuit_tests` (19 passed), `view_recovery_tests` (30 passed) |
| P7.6 | Band and ASOF binding, optimization and batch execution | Implemented | Optimizer parity, extreme timestamp and spilled prepared-stream tests passed |
| P7.7 | Incremental band and ASOF operators | Implemented | SYNC and ASYNC signed-update fixture passed |
| P7.8 | Bounded RANGE frames in batch and incremental execution | Implemented | Peer and inverse replay fixtures passed |
| P7.9 | Opt-in event-time watermarks and trace reclamation | Implemented | Checkpoint ordering and plateau fixtures passed |
| P7.10 | Cross-feature recovery, performance, documentation and release gates | Verified | All-target, strict Clippy, release concurrency, stack safety and adversarial runs passed |

## Step log

### P7.1 — Bind fixed durations and implement checked timestamp arithmetic

- Implemented shared `parse_interval_micros` helper in `src/sql/binder/expr.rs` supporting singular/plural fixed units (microseconds through days), single-field qualifiers, signed decimals with exact checked `i128` scaling, and bind-time rejection of fractional microseconds, calendar units, compound qualifiers/precisions, dynamic interval text, and `i64` overflow.
- Preserved duration identity via `ExprType::Duration`, `HirExpr::Duration(i64)`, `MirExpr::Duration(i64)`, and dedicated `BinaryOp::{TsAdd, TsSub, TsDiff}` across binder (ordinary + post-agg), HIR/MIR lowering, optimizer constant folding (`rewrite.rs`), and DBSP layout encoding (`checkpoint.rs`).
- Implemented scalar reference `eval_ts_arith_scalar` (subtracting directly so `i64::MIN` needs no negation) and zero-copy Arrow buffer-reusing `eval_binary_ts_arith` in `VecExpr`, marked fallible with active-row/pairwise-NULL guarding.
- Gate verified: `cargo test --locked --lib vec_expr` (40 passed, including 9×9×11 differential matrix + `timestamp_duration_arithmetic_buffer_reuse_offsets_and_short_circuit`) and `cargo test --locked --test sql_numeric_tests` (11 passed, including `interval_literals_and_checked_timestamp_arithmetic_gate` covering literals, limits, pre-epoch, typed NULLs, short-circuit overflow, point/prepared/DML/vector/CDC predicate/SYNC & ASYNC MV parity, and pre-commit sync view abort).

### P7.2 — Add bounded range and predecessor seeks

- Sealed compact sorted disk runs into `RunIndex::Paged { locs, anchors }` (`src/exec/spill/run_file/writer.rs`) so every sorted run has exact O(log B) fences (`FullFences` or `Paged`). Added `anchor_rev_seek_range`, `seek_last_block_lt`, `block_max_key_lt`, `may_overlap_range`, and bounds-checked `run_index::fence_span` rejecting length overflow or spans past index bounds.
- Added shared temporal key encoders and range helpers in `src/exec/keys.rs` (`EncodedKeyRange`, `encode_temporal_bounds`, `encode_temporal_null_range`, `encode_temporal_predecessor_bounds`, `decode_ordered_timestamp_at`, `encode_temporal_join_keys`) handling ASC/DESC, inclusive/exclusive/unbounded endpoints, `i64::MIN`/`MAX`, empty and `0x00`/`0xFF` binary prefixes, and non-NULL domain capping.
- Added pre-positioned `MergeCursor::new_for_range`, `seek_range`, `seek_range_with_bloom` (transactional `bound_reservation.resize`, pending state reset, error cleanup, block parking), and new `ReverseMergeCursor` (`src/exec/spill/merge/reverse.rs`) with max-heap reverse merge, checked `i128` consolidation across split pieces/blocks/runs, zero-gather cancelled-key skipping, raw duplicate preservation, and cancellation polling.
- Exposed `SpineSnapshot::{seek_range_iter, seek_range_iter_with_bloom, seek_le, seek_le_keyed, reusable_range_cursor, reusable_predecessor_cursor, next_live_timestamp}` and `ColumnarSpine` forwarding convenience methods.
- Gate verified: `cargo test --locked --lib -- exec::keys exec::spill` (111 passed, including `temporal_key_bounds_cover_directions_extremes_nulls_and_binary_prefixes`, `p7_2_range_and_predecessor_oracle_mixed_levels_bloom_compaction_and_reopen`, `p7_2_narrow_lookup_blocks_decoded_paged_fences_fd_eviction_and_raw_reverse` proving `<= 3` decoded blocks out of 64 under 1-FD eviction, and `p7_2_failed_reseeks_corrupt_fences_and_cancellation_release_cleanly` verifying OOM/corrupt-fence/cancellation release to `0` bytes) and `cargo test --locked --test spill_tests` (19 passed, 1 ignored).

### P7.3 — Bind recursion and keep the logical graph acyclic

- Replaced the `with.recursive` rejection in `src/sql/binder/query.rs` and extended `CteEntry` in `src/sql/binder/scope.rs` with `Defined` / `SelfRef` / `Reserved` entries. All CTE names in `WITH RECURSIVE` are pre-reserved so self/forward references never accidentally bind catalog tables or outer CTEs, while ordinary non-recursive CTEs (including top-level `UNION` with widening, `GROUP BY`, `LIMIT`) retain full ordinary semantics until a self-reference actually binds.
- Enforced frozen anchor column types, lossless step coercion, explicit-CAST requirements for untyped `NULL`/parameters or incompatible widening, conservative nullability on feedback, and linear positive feedback-path validation (rejecting self-in-anchor, mutual recursion, multiple self-refs, correlated feedback, outer/semi/anti joins, `IN`/`EXISTS`/scalar subqueries on feedback path, `DISTINCT`, `UNION`, aggregation, windows, `ORDER BY`/`LIMIT`).
- Added `BoundSource::RecursiveSelf`, `BoundSetExpr::Recursive`, `RelNode::RecursiveCte`, `RelNode::RecursiveSelfRef`, `PlanGraph::cte_names`, and shared `PlanGraph::split_recursive_step` / `all_recursive_dependent_nodes`. Extended `inline_single_view_scan` to remap recursive `CteId`s, extended `validate` with active-owner memoization, type/arity matching, path linearity, and escaped-leaf/shared-dependent-subtree detection, and treated recursion as an optimizer boundary (preserving all feedback columns in `prune_columns`, folding empty steps to correctly typed possibly-distinct anchors in `eliminate_redundant`, conservative `compute_meta` with full-row uniqueness only under `UNION` and stateful DBSP compat).
- Gate verified: `sql::ir::validate` (`validator_rejects_malformed_recursive_ir_shapes`: escaped leaves, self-in-base, type mismatch, non-linear shared subtrees, illegal ops, cycles, and colliding view inlining) and `sql_optimizer_tests` (exact `1,2,3`, 15 distinct invalid definitions, repeated CTE, nested shadowing, strict subset projection, opt-vs-unopt parity).

### P7.4 — Execute semi-naive batch recursion

- Added `Error::RecursionLimitExceeded { cte, rounds, limit }`, `DEFAULT_MAX_RECURSION_ROUNDS = 10_000`, and thread-local test override `with_max_recursion_rounds`.
- Implemented `src/exec/pipeline/recursive.rs` (`RecursiveDriverDesc`, `SchemaAlignOp`, `BagFrontierSink`, `execute_recursive_stage`), wired into `SinkDesc::RecursiveCte`, `PipelinePlan::validate_with_external_spools`, `RuntimeState::{new_nested, execute_nested_with_sink, run_upstream_stage}`, `RequiredProducers`, physical `EXPLAIN`, and `PhysicalLowerer` (`src/sql/planner.rs`).
- Shared `ColumnarSpine::set_query_account` and `SpineSnapshot::weight_probe_with_account` charge `seen` spine allocations to the query's `Olap` memory account. Independent captured inputs materialize once into read-only spools; each round runs in a fresh isolated `RuntimeState`, deduplicating via `DistinctSink` and sorted-batch `SpineWeightProbe` anti-probing under `UNION` (flushing `seen` under pressure) or expanding positive weights under `UNION ALL`.
- Gate verified: `cargo test --locked --test sql_optimizer_tests` (22 passed, including empty anchor, 1 round, 250-deep chain off stack, diamonds, cycles/self-loops, NULLs, exact round-limit boundary & `RecursionLimitExceeded`, `LIMIT 0` skip, repeated prepared params, concurrent writer snapshot isolation, cancellation, and 1w/2w × RAM/256 KiB spill with 0 leaked bytes).

### P7.5 — Maintain a nested DBSP fixed point

- Implemented `FixedPointOp`, `InnerStepOp`, `InnerJoinSpec`, `PreparedFixedPointStep` in `src/dbsp/ops/fixed_point.rs` using a fixed set of spillable spines independent of iteration depth: `candidates` (`SlotRole::FixedPointCandidates`, `(__fdb_round, <rec_cols>)` with `FullRow` key), `discovered` (`SlotRole::FixedPointDiscovered`, `UNION` only, `(<rec_cols>, __fdb_round)` with `SortPrefix` Bloom filter on `rec_cols`), and per-inner-join `side_spine` (`SlotRole::FixedPointSide`) + `self_round_spine` (`SlotRole::FixedPointJoinInput`, keyed by `round || join_prefix || full_row`).
- Maintained exact incremental `UNION` (tracking suppressed candidates at round `k + 1`, revisiting `keys(ΔC_i) ∪ keys(excl_spine)` across depth movements and bridge retractions, O(1) `excl_live_count` zero-delta collapse, and suffix-skipping only when `ΔC_i = ∅`, `excl = ∅`, and all `ΔE = ∅`) and `UNION ALL` (direct signed propagation with checked wide `DeltaConsolidator`), enforcing `DEFAULT_MAX_RECURSION_ROUNDS` / `with_max_recursion_rounds` on the new fixed point and preserving `RecursionLimitExceeded` in `ViewTerminalErrorKind`.
- Wired `CircuitOp::FixedPoint` into `validate_dbsp_plan`, `lower_plan_graph_to_circuit`, `for_each_op_input_stream`, `prepare_inputs`, `apply_prepared`, `spine_stats`, `flush_all_spines_to_disk`, `explain_dbsp`, and adapted `DbspCircuit::describe_layout` with explicit `LogicalOpLocation` mapping and deterministic CTE owner ordinals.
- Gate verified: `cargo test --locked --lib dbsp::` (35 passed, including `p7_5_fixed_point_cancellation_and_budget_leave_live_state_untouched`), `cargo test --locked --test dbsp_circuit_tests` (19 passed, including `p7_5_recursive_materialized_views_reachability_diamond_cdc_spill_and_inlining` covering acceptance reachability & diamond fixtures, SYNC/ASYNC, zero-delta `Progress` and exact signed deltas on durable view CDC slots, simultaneous anchor+side changes, self-joins, rollback, two independently inlined recursive views, recursion-limit atomic abort, and forced 16 KiB spill), and `cargo test --locked --test view_recovery_tests` (30 passed, including `p7_5_recursive_view_checkpoint_reopen_cyclic_retraction_and_cdc_slot` proving 0 seed scans on covered suffix and complete post-reopen cyclic retraction with no stale counts).

### P7.6 — Recognize temporal joins and execute sorted probes

- Shared planner lowering of normalized band bounds and ASOF tie slots. The temporal build and probe stages use sorted spines. Fixed nullable padding for non-nullable right payloads and passed cancellation through range seeks.
- `cargo test --locked --test sql_optimizer_tests temporal_band` passed. Covers hidden tie fields, duplicate presence, reversed inequality, global and null-safe timelines, NULL times, and both band syntaxes against unoptimized SQL.
- `cargo test --locked --test sql_optimizer_tests temporal_prepared_streams` passed. A two-worker stream with a 512 KiB cap and 8 KiB spine budget exercises composite nullable and mixed-width numeric keys, 512-byte values, both join modes and parameter rebinding. It checks nonzero spill and zero retained memory after exhaustion and after an early drop.

### P7.7 — Signed temporal maintenance

- Both traces use external ordered keys and the existing two-slot join publication and checkpoint path. Forward and inverse band probes retain ordered rechecks after consolidating transient pairs.
- ASOF applies the left delta against old winners and the winner difference against the new left relation. Ordered changed timestamps split the union of old and new timelines at the earlier next live timestamp. This streams disjoint spans without storing a separate set of affected rows. Deferred cross-family ASOF comparisons remain a planning error for views.
- `cargo test --locked --test dbsp_circuit_tests temporal_views` first exposed eager subtraction at the empty lower edge of a reverse memory run. Changed the predecessor index to lazy evaluation and reran successfully. Covered both modes, self-join, duplicate count changes, simultaneous edits, deletion to empty, and comparison with fresh SQL at each commit.

### P7.8 — Rolling RANGE

- Implemented typed order validation and widened peer endpoints, shared per frame. RAM uses a monotone deque for extrema. Spill uses a disjoint suffix sweep and a growing prefix. Finite DBSP groups merge spans in order and seek context separately, including NULL peers and both directions.
- `cargo test --locked --lib exec::pipeline::window` passed 19 tests. `cargo test --locked --test dbsp_circuit_tests rolling_range` passed the timestamp power-of-two fixture in both directions and both modes, plus numeric DESC with NULL peers.

### P7.9 — Event-time floor and trace replacement

- Extended the v1 catalog image after CDC configuration. Rebinding verifies direct timestamp lineage and the commit cut. The commit check runs after consolidation, before selecting synchronous inputs. DROP removes the catalog binding and keeps enforcement through sync.
- Prepared replacements use the existing exclusive flush admission path and circuit lock outside the database gates. This is serialized maintenance, so a large rewrite can delay a step on that view. Matching prefix fences can prove expiration for both entire runs and individual blocks. The forward merge evaluates resident fences in place and charges scratch before reading paged fences. Mixed blocks need filtering. ASOF always consolidates to select the frozen predecessor. No separate block time summaries are persisted.
- `cargo test --locked --test view_recovery_tests event_time_cuts` passed all four SYNC/ASYNC × checkpoint-before/after combinations. Each reopens four views with durable slots and no reseed, checks results before and after new retractions and verifies late writes, a pending transaction, floor regression, unsafe advancement and DROP/recreate.
- `cargo test --locked --test view_recovery_tests repeated_event_time -- --nocapture` passed. Six successive 16 µs advances across two keys, each adding 32 rows, retained 16 trace rows after each flush and checkpoint. The measured series of (trace payload RAM, trace file bytes, all spine file bytes) was (0, 1457, 2203) for all six samples. The query projects a bounded count result. RAM excludes disk metadata and checkpoint or reader leases.
- The paged-fence test now retains timestamps at or above 2540 in two 64-block runs. It decodes two blocks total, preserves four rows and leaves a pinned snapshot of all 512 rows readable. The memory manager returns to zero after release.
- The WAL sync fault test covers a failed advance, writer rejection, same-floor retry, empty replacement, consolidated self-cancellation below the floor, equality, reopen and failed DROP. The recovered durable slot test now verifies each signed suffix batch against an independent before/after query difference at the original commit.
- `cargo test --locked --lib lagging_async_view_reclaims` passed. A paused async worker crossed two floors with a dependent window result still pending. Before release the original trace remained in place, the latest writer constraint applied, and the reclaimed floor was absent. After release it emitted the correct result and reclaimed at the newer cut.

### P7.10 — Cross-feature verification

- Builds and tests use local ext4 under `/var/tmp/fdb-phase7`, with debug information disabled and two test threads. The release build uses an independent target directory with two build jobs. Updated SQL, execution, view, catalog, API, operations and error documentation.

- Added a recursive result feeding ASOF and rolling windows across cascaded views, both refresh modes, rollback and an unrelated unwatched source. Added independent all-pairs band and winner calculations and per-center window sums to the live edit tests. All passed.
- A checked subtraction of relatively shifted timestamps can overflow at a smaller *unshifted* distance than 2⁶³. Such ranges stay on the ordinary path. The optimized and unoptimized prepared-statement test covers empty inputs, an earlier false guard, active addition and difference overflow, crossed bounds and both forms of shifted differences.
- Spilled RANGE keeps up to four admitted blocks for its moving frame endpoints, with eviction on pressure. Different frames may reread blocks. RAM extrema use a monotone deque. Spilled extrema use disjoint suffix and growing prefix summaries, avoiding an unbounded in-memory queue.

#### Scoped profile

`cargo test --locked --lib temporal_edits -- --nocapture` uses one worker, batches of 16, an 8 KiB spine budget, one quote every four trades with a 512-byte payload and disk-flushed traces. The trade at 97 follows the quote edit at 97. Its window has two microseconds preceding and one following.

| Trades | Full ASOF seeks | Arrow reuse count | Full ASOF spill bytes | Quote spans / affected rows | Quote edit blocks | Window rows / cursor advances | Trade edit blocks |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 128 | 35 | 37,370 | 1 / 3 | 7 | 15 / 21 | 5 |
| 256 | 256 | 69 | 74,248 | 1 / 3 | 7 | 15 / 21 | 5 |

Only the single-edit counts are expected to stay constant for this input. The full read performed 8 and 16 output gathers, respectively. Neither edit spilled. The trade edit includes ASOF maintenance as well as window replay. The first debug all-target run passed before the additional fault, block-skip and overflow checks. The release integration build also began before those last changes. The later library and SQL suite runs include the async lag, baseline profile and prepared stream tests added during the second all-target run. The all-target command covered the plan’s vectorized, differential, spill, DBSP, CDC and recovery suite groups together.

| Scoped counts or bytes | 128 trades | 256 trades |
| --- | ---: | ---: |
| Ordinary CTE reused buffers | 16 | 32 |
| Equijoin typed probes / output gathers | 8 / 16 | 16 / 32 |
| Peer-only RANGE reused buffers | 16 | 32 |
| Recursive anti-probe rows / accepted rows after the anchor | 127 / 127 | 255 / 255 |
| Recursive Arrow arithmetic / comparisons | 127 / 128 | 255 / 256 |
| Full ASOF profiled peak bytes | 73,090 | 681,628 |
| Unsubscribed quote edit peak bytes | 562,572 | 568,868 |
| Unsubscribed trade edit peak bytes | 103,291 | 109,587 |
| Rolling trace file bytes released from the live run list | 8,283 | 16,331 |
| Expired disk blocks skipped / decoded | 7 / 1 | 15 / 1 |

The ordinary CTE, typed equijoin and peer-only RANGE ran without predecessor or offset-cursor work. The recursive sequence starts at one. Its distinct anchor bypasses the anti-probe, which accounts for the one-row difference. Advancing the window floor to the final trade retained four rows using 2,374 RAM bytes and zero trace file bytes at both sizes. File bytes here refer to live spine metadata, so leases can delay physical unlinking.

#### Verification commands

The local target and temporary data directories are under `/var/tmp/fdb-phase7` on ext4. The build used `CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2` and disabled core dumps. Both release commands use `CARGO_BUILD_JOBS=2` with `CARGO_TARGET_DIR=/var/tmp/fdb-phase7/release-target`.

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `git diff --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` | Passed |
| `cargo test --locked --test sql_query_tests --test sql_numeric_tests --test sql_optimizer_tests` | 13 query, 11 numeric and 25 optimizer tests passed |
| `cargo test --locked --release --test concurrency_tests --test zz_recursion` | 17 concurrency and 13 stack-safety tests passed |
| `cargo test --locked --release --lib db::tests::adversarial` | 4 passed, including publication at the memory cap and failed write retry across reopen |
| `cargo test --locked --lib` | 777 passed |
| `cargo test --locked --all-targets --no-fail-fast` | 1,133 passed, 5 ignored, 0 failed |

The second all-target run includes 776 library tests, 30 vectorized execution, 6 differential matrix, 19 spill, 22 DBSP circuit, 44 CDC, 32 view recovery and 32 base recovery tests. The standalone library run includes the additional paused-worker test. The five ignored cases are three timing samples, one opt-in seeded spill stress case and the child entry point of a crash test. The crash parent passed.

#### Scope and limits

- Maintenance uses the serialized preparation path. Cancellation or an admission failure leaves the prior trace installed. Large rewrites can delay work for the same view. The whole operation still visits the fence index and rewrites retained rows. Frozen ASOF selection must consolidate the signed history.
- The batch engine can recheck deferred cross-family ASOF equality. The view planner requires indexable equality. Numeric, ordinary nullable and null-safe typed prefixes are covered. Relative shifts within a timestamp difference fall back to ordinary comparison. Finite window groups combine multiple frames conservatively, which can read extra context.
- Watermark eligibility is intentionally conservative. Recursive inputs, derived timestamps, nullable sources, nonlocal frames and unsafe overflow regions cannot be certified. Reclamation changes the v1 catalog image and checkpoint identities. There is no migration or compatibility reader. The shared block codecs and WAL record kinds are unchanged.
- Counts apply to the stated fixtures. They do not establish a bound on output history, detached readers, CDC storage, or all possible memory and skew combinations. The tests sample the fault and configuration matrix. They do not inject every failure at every possible commit or replay location.
