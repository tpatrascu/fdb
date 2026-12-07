# Independent Audit Report: Commit `c11bb47` (Phase 3 Component 6 — Planner, Executor & Session Cutover)

- **Spec / Plan:** `progress/phase3_vectorized_push_pipelines.md` — Component 6 (§6) plus Design Decisions §1 (full cutover / delete legacy row engine), §2 (`ExecutionStats` exposure), §5 (immutable `PipelinePlan` blueprint), §6 (streaming `SqlBatchStream` + RAII `ReadOnlyGuard`); `specs/vectorized_optimizer_dbsp_spine_spec.md` §4, §7, §10.1, §10.3.
- **Target Commit:** `c11bb47d18ad04da00e778a709c2563a0b6d1ad5` — "vectorized_optimizer_dbsp_spine phase 3 plan comp 6 impl", +1,900 / −2,514 across 9 files.
- **Audit Mode:** Static read-only audit against an exact `c11bb47` worktree snapshot. No build, test, lint, or format command was executed. Code outside the change set was read only to trace callers, callees, types, and invariants.

---

## 1. Executive Summary & Verdict

**Verdict: `Needs Remediation`**

The cutover is **structurally complete**. Every Component 6 requirement is implemented in some form: `QueryNode` and the row-oriented query engine are genuinely gone (`src/sql/join.rs` deleted, no legacy symbol survives under a new name), `PlanGraph` lowers directly into `PipelinePlan` for all `SELECT`/CTE/subquery/set-op/join/aggregate/window/sort/TopK shapes and for the scan inputs of `InsertSelect`/`ScanUpdate`/`ScanDelete`, `EXPLAIN` retains all 13 mandated tags, `ReadOnlyGuard`/`SqlBatchStream`/`execute_stream*`/`last_exec_stats` exist and are re-exported, and `PipelinePlan` is a genuinely immutable blueprint with all interior mutability confined to per-execution `RuntimeState`. R13's central guarantee — that every `SqlBatchStream` exit path releases the autocommit transaction — holds on every path I traced.

Remediation is required for two High findings and seven Medium ones:

- **Observable behavior regression with zero test coverage (`F-001`).** The deleted row engine scanned PAX strictly sequentially; the replacement runs the same scan through the parallel morsel scheduler with a `ResultSink` that defaults to `supports_parallel() == true`. Row order for unordered `SELECT`, for `UPDATE`/`DELETE … RETURNING`, and — most consequentially — the `RowId` assignment order of `INSERT INTO … SELECT` is now race-dependent on any table with more than one morsel. `ORDER BY` is correctly protected; nothing else is.
- **The entire 1,900-line cutover ships with no tests (`F-002`).** `src/exec/pipeline/plan.rs`, `src/sql/planner.rs`, and `src/sql/executor.rs` contain zero `#[cfg(test)]` modules, and no integration test references `execute_stream`, `SqlBatchStream`, `ReadOnlyGuard`, `last_exec_stats`, or `oldest_active_read_ts`. Six of the 13 R7-mandated `EXPLAIN` tags (`PaxMorselSource`, `HashAggregate`, `TopK`, `Sort`, `Window`, `CteSpool`) are asserted nowhere, and the R14 prepared-plan-reuse guarantee is never exercised with two different parameter sets. Component 6 is marked `[x]` in the progress file on that basis.
- **The new public streaming API has a broken schema contract (`F-003`)** — `SqlBatchStream::schema()` disagrees with the batches it yields, in nullability for bare scans and in field *names* across `UNION ALL` branches — **stale telemetry (`F-004`)**, an **effectively unusable `cancel()` (`F-005`)**, **double materialization of shared breaker nodes (`F-006`)**, **simultaneous retention of every breaker's state (`F-007`)**, **unbounded fan-out buffering in `StageAsSource` (`F-008`)**, and a **value-coercion divergence between `execute()` and `execute_stream()` on the `PointGet` path (`F-009`)**.

No Critical finding survived verification. I found no confirmed data corruption, no authorization or trust-boundary defect, no Z-set weight loss, no MVCC snapshot inconsistency, and no reachable panic from valid SQL in the changed code.

---

## 2. Subsystem Slice Map

Every file changed in `c11bb47` is assigned to exactly one slice (zero overlap between reviewers).

| Slice | Changed files (in `c11bb47`) | Changed lines | Requirements | Auditor |
| :--- | :--- | :---: | :--- | :--- |
| **1: `PipelinePlan` runtime & descriptors** | `src/exec/pipeline/plan.rs` (new), `src/exec/pipeline/mod.rs` (+5), `src/exec/pipeline/spool.rs` (+16/−1) | +984 / −1 | R2, R4, R6, R7, R12, R14, R15 | read-only subagent |
| **2: Planner `PlanGraph → PipelinePlan` lowering & EXPLAIN** | `src/sql/planner.rs` | +529 / −703 | R1, R2, R3, R4, R5, R6, R7, R10, R11, R14 | read-only subagent |
| **3: Executor, session cutover & legacy deletion** | `src/sql/executor.rs` (+330/−1197), `src/sql/join.rs` (deleted, −595), `src/sql/mod.rs` (+55/−16), `src/lib.rs` (+1/−1) | +386 / −1,809 | R8, R9, R10, R11, R12, R13, R15 | read-only subagent |
| **Glue & cross-slice seams** | `progress/phase3_vectorized_push_pipelines.md` (+1/−1) | +1 / −1 | R7 tag contract, stage-ordering contract, spool-id/join-id contract, `ordered` propagation, stats plumbing, DML row-layout contract | coordinator |

Low-risk / mechanical: `src/lib.rs` (two re-exports), `src/exec/pipeline/mod.rs` (`pub mod plan;` + re-export list), and the progress-file checkbox flip. All three were reviewed inline, not given a reviewer.

---

## 3. Requirement Compliance Matrix

Requirements extracted from the plan: §6 bullets (R1–R9), Design Decision §1 (R10, R11), §6 (R12, R13), §5 (R14), §2 (R15).

| Req ID | Requirement | Slice | Status | Finding IDs |
| :--- | :--- | :---: | :---: | :--- |
| **R1** | Replace `QueryNode` lowering with direct `PlanGraph → PipelinePlan` lowering | 2 | **Pass** | — |
| **R2** | Shared DAG nodes (`ref_count > 1`) → `CteSpoolSink` upstream pipelines feeding `SpoolSource`s | 1, 2 | **Pass with Conditions** | `F-006`, `F-012` |
| **R3** | Joins → right build pipeline + `HashJoinBuildSink` / left probe `HashJoinProbeOp`; `IndexNestedLoopJoinOp` for selective indexed right; `NestedLoopJoinProbeOp` when `eq_keys.is_empty()` | 2 | **Pass with Conditions** | `F-023`, `F-024`, `F-029` |
| **R4** | `Aggregate`/`Distinct`/`Window`/`Sort`/`TopK` terminate input pipeline in a breaker sink; downstream pipeline reads its output source | 1, 2 | **Pass with Conditions** | `F-008`, `F-021` |
| **R5** | `TopK(order_by+limit)` → `TopKSink`; `order_by` alone → `SortSink`; `limit`/`offset` alone → `LimitOffsetOp` + `limit_hint` pushdown | 2 | **Pass** (pushdown verified safe) | `F-012`, `F-019` |
| **R6** | `UnionAll` → `ConcatSource` (streaming) or multi-input sink → `DistinctSink` | 1, 2 | **Pass** | `F-003`, `F-020` |
| **R7** | `PhysicalPlan::explain()` prints pipeline stages, retaining all 13 tags | 1, 2 | **Pass with Conditions** | `F-018`, `F-002` |
| **R8** | Delete `src/sql/join.rs` and all row-oriented query execution from `executor.rs` | 3 | **Pass** | — |
| **R9** | Add `ReadOnlyGuard`, `SqlBatchStream<'a>`, `execute_stream*`, `last_exec_stats` + `lib.rs` re-exports | 3 | **Pass with Conditions** | `F-014` |
| **R10** | All queries + `InsertSelect`/`ScanUpdate`/`ScanDelete` scan inputs lower to `PipelinePlan` and execute over `ExecBatch` | 2, 3 | **Pass with Conditions** | `F-001`, `F-015`, `F-016`, `F-025`, `F-030`, `F-032` |
| **R11** | Scalar `eval_expr` retained only for 1-row OLTP fast paths | 2, 3 | **Pass with Conditions** | `F-026`, `F-027` |
| **R12** | `execute_stream*` → `SqlBatchStream: Iterator<Item = Result<ExecBatch>>`; breakers up front, final pipeline lazy | 1, 3 | **Pass with Conditions** | `F-003`, `F-007`, `F-009`, `F-013` |
| **R13** | `ReadOnlyGuard` owns the autocommit txn, `finish_readonly()` on `Drop`; no `oldest_active_read_ts()` leak | 3 | **Pass with Conditions** | `F-005`, `F-017`, `F-028` |
| **R14** | `PipelinePlan` immutable blueprint in `PreparedStatement`; fresh per-invocation runtime state | 1, 2 | **Pass** | `F-022`, `F-002` |
| **R15** | `ExecutionStats` on `SqlSession::last_exec_stats()` and `SqlBatchStream::stats()` | 1, 3 | **Partial** | `F-004`, `F-010`, `F-011` |

---

## 4. Canonical Findings

Paths are repo-relative; line numbers are as of `c11bb47`.

### High

---

**ID:** `F-001`
**Severity:** High · **Confidence:** Confirmed · **Category:** integration · **Req:** R10

**Location:** `src/sql/executor.rs:667` (`run_pipeline_to_rows`), `:831` (`InsertSelect`), `:905` (`ScanUpdate`), `:985` (`ScanDelete`); `src/exec/pipeline/spool.rs:193-220` (`ResultSink`); `src/exec/pipeline/scheduler.rs:35-45`, `:124-139`; `src/exec/pipeline/scan.rs:377-383`

**Issue & concrete failure scenario.** Routing every non-OLTP read and every DML scan through `execute_pipeline_plan` makes result row order race-dependent. `ResultSink` does not override `PipelineSink::supports_parallel` (default `true`, `src/exec/pipeline/mod.rs:191`), and `PaxMorselSource::max_parallelism` returns `morsels.len()` whenever no `limit_hint` is set, so `effective_workers == min(worker_threads, morsel_count)`. Workers claim morsels by racing `AtomicUsize::fetch_add` (`scan.rs:321`), so which morsel lands in which worker's local `Vec<ExecBatch>` varies per run; `combine` is called in worker-index order, so the concatenation order is a permutation determined by the race.

Concretely, on a table with ≥ 2 leaves and default `worker_threads` (= `available_parallelism()`):

1. `DELETE FROM t WHERE k > 10 RETURNING k` returns a different permutation on each run.
2. `UPDATE t SET v = v + 1 WHERE … RETURNING *` — same.
3. `INSERT INTO t2 SELECT * FROM t1` inserts rows in the race-determined order, so **`RowId` assignment becomes nondeterministic** (`executor.rs:836` iterates `src_rows` and calls `execute_insert_or_upsert_row` in order). Every later `SELECT * FROM t2` without `ORDER BY` — which scans in `RowId` order — then returns a different row order, and `_row_id` values differ run to run.
4. `SELECT * FROM t` without `ORDER BY` returns a different order per run.

The deleted engine was strictly sequential: `git show c11bb47~1:src/sql/executor.rs` contains no `thread::scope`, no `spawn`, and no `split_table_morsels` — `QueryNode::PaxScan` drove a single `txn.scan_arrow_streaming_with_limit` callback (`c11bb47~1:src/sql/executor.rs:1063`). This is therefore a behavior change introduced by this change set, not pre-existing.

**Evidence.**
```rust
// spool.rs:193-220 — ResultSink: no supports_parallel override → default true
fn combine(&self, local: Self::LocalState, _ctx: &ExecContext<'_>) -> Result<()> {
    if !local.is_empty() { self.buffer.batches.lock().unwrap().extend(local); }
    Ok(())
}
// scheduler.rs:37-44
if configured <= 1 || !self.sink.supports_parallel_dyn()
    || self.ops.iter().any(|op| !op.supports_parallel_dyn()) { return 1; }
configured.min(self.source.max_parallelism_dyn(ctx).max(1))
// scan.rs:377-383
fn max_parallelism(&self, _ctx) -> usize {
    if self.limit_hint.is_some() { 1 } else { self.morsels.len().max(1) }
}
```
`ORDER BY` is correctly immune: `SpoolSource::max_parallelism` returns `1` when `ordered` (`spool.rs:146-152`) and the planner sets `ordered: true` for sort/TopK spools (`planner.rs:1170`, `:1186`). `LIMIT`/`OFFSET` queries are also immune, because `LimitOffsetOp::supports_parallel() == false` (`spool.rs:418-420`) serializes the whole pipeline. Nothing else is.

**Why no test catches it.** The largest insert loop across `tests/sql_*.rs` is `for i in 0..2`, so every test table fits in one morsel and takes the `workers <= 1` inline fast path. The suite is green by accident, not by coverage.

**Recommended fix.** Decide and encode the contract rather than leaving it implicit:
- For DML, force determinism — have `build_full_table_scan_for_dml` (`planner.rs:1831`) emit a plan the scheduler must run with one worker (e.g. a `serial: true` flag on `SourceDesc::PaxScan`, or a non-parallel marker op), restoring `RowId`-ordered `RETURNING` and deterministic `INSERT … SELECT` `RowId` assignment.
- For reads, either accept the change and document it in the plan, or tag each emitted batch with its morsel index in `ResultSink::consume` and sort in `finalize` (cheap: one `sort_by_key` over batch count, not rows).

**Adversarial / regression test.** `returning_and_insert_select_order_is_stable_under_parallelism`: build a ≥ 5,000-row multi-leaf table; for `worker_threads ∈ {1, 4}` run `DELETE … RETURNING k`, `UPDATE … RETURNING *`, `INSERT INTO t2 SELECT * FROM t1`, and `SELECT * FROM t2` 20 times each; assert every run equals the `worker_threads = 1` reference exactly (not just as a multiset).

---

**ID:** `F-002`
**Severity:** High · **Confidence:** Confirmed · **Category:** test-gap · **Req:** R1–R15

**Location:** `src/exec/pipeline/plan.rs` (963 new lines, no `#[cfg(test)]`), `src/sql/planner.rs` (1,232 changed lines, no `#[cfg(test)]`), `src/sql/executor.rs` (1,527 changed lines, no `#[cfg(test)]`), `tests/`; `progress/phase3_vectorized_push_pipelines.md:41`

**Issue & concrete failure scenario.** `grep -c '#\[test\]'` over all three changed source files returns `0`. No file in `tests/` references `execute_stream`, `SqlBatchStream`, `ReadOnlyGuard`, `last_exec_stats`, or `oldest_active_read_ts`. The only pre-existing test in `src/exec/pipeline/spool.rs:435` does not exercise either thing this commit added there (`SpoolSource::new_ordered` and the `ordered` gate). Specific consequences:

1. **R13's central guarantee is unproven.** Every MVCC-horizon exit path (early drop, drop before first batch, mid-stream error, cancel-then-next, release-then-drop, panic unwind) is verified only by hand in this audit.
2. **R7 is half-covered.** `tests/` asserts only `IndexScan`, `IndexNestedLoopJoin`, `HashJoin`, `PointGet`, `PointUpdate`, `PointDelete`, `ValuesInsert` (`tests/sql_index_tests.rs:179,189,197,218,254,266,276,344,385,407,699,992`; `tests/sql_tests.rs:163,172,178,184`). The mandated `PaxMorselSource`, `HashAggregate`, `TopK`, `Sort`, `Window`, and `CteSpool` tags are asserted nowhere. The `TopK` hits in `tests/sql_optimizer_tests.rs:1211,1228` are `EXPLAIN LOGICAL` (PlanGraph) assertions, not physical ones. The pre-cutover physical tags `PaxScan`, `UnionAll`, `ZSetDistinct`, `SpoolRef` were renamed and no test noticed.
3. **R14 is untested.** `assert_opt_equiv` (`tests/sql_optimizer_tests.rs:51-77`) always executes with `&[]`. No test re-executes one prepared non-OLTP plan (join / aggregate / sort / distinct / CTE spool) with two different parameter sets, which is precisely the "immutable blueprint, reusable across calls with different `params`" claim.
4. **No test inspects a `PipelinePlan`'s shape at all** — stage count, stage order, spool ids, `ordered` flags, `combined_schema` width, `out_cols` per `JoinKind`.

The plan sequences tests into Component 7, but Component 6 is already checked `[x]` at `progress/phase3_vectorized_push_pipelines.md:41`, asserting completion that the repository cannot currently demonstrate.

**Recommended fix.** Land the Component 7 suite before treating Component 6 as done; see §6 for the specific high-leverage tests.

---

### Medium

---

**ID:** `F-003`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** bug (API contract) · **Req:** R12, R6

**Location:** `src/sql/planner.rs:671-681` (`schema_for_cols`), `:625-648` (root realignment + `output_schema`), `:963-987` (`UnionAll` branch alignment); `src/exec/pipeline/plan.rs:709-718`; `src/sql/executor.rs:589` (`schema: Arc::clone(&pipe_plan.output_schema)`)

**Issue & concrete failure scenario.** `SqlBatchStream::schema()` publishes `plan.output_schema`, but nothing normalizes the batches the final stage actually emits to that schema. Two reachable divergences:

**(a) Nullability.** `schema_for_cols` hard-codes `nullable: true` for every field (`planner.rs:676`), while a bare `PaxMorselSource` emits the storage schema built from the table's real flags (`TableSchema::to_arrow_schema` → `ColumnDef::to_arrow_field`, `src/types.rs:325-352`, `:260-262`). A realigning `Project` is appended only when `root_cols != graph.output_cols` (`planner.rs:625`), and the optimizer removes identity Projects (`src/sql/opt/rewrite.rs:1385-1392`). So for `SELECT id FROM t` where `id` is a `PRIMARY KEY` (non-nullable), `schema()` claims `nullable = true` while every yielded batch says `false`.

**(b) `UNION ALL` field names.** A branch is re-projected only when its ColId order differs from its *own* computed schema (`expected = &self.schemas[ch.0 as usize]`, `planner.rs:966-968`) — never onto the union's `output_cols`, which are freshly minted ColIds carrying the unified SQL names (`src/sql/ir/lower.rs:150-153`). For `SELECT a FROM t1 UNION ALL SELECT b FROM t2` the `UnionAll` is the root, so `root_cols == graph.output_cols` and no realigning Project is added: batch 1 carries field `"a"`, batch 2 carries field `"b"`, and `schema()` claims `"a"`.

Failure scenario: `let s = sess.execute_stream("SELECT a FROM t1 UNION ALL SELECT b FROM t2")?; let mut w = StreamWriter::try_new(sink, &s.schema())?; for b in s { w.write(&b?.batch)?; }` → the writer rejects the second batch. Same for `concat_batches(&s.schema(), …)` by an external consumer, and for any Parquet writer.

**Evidence.** The materialized path hides both, because `run_pipeline_to_rows` discards schemas and reads `Value`s positionally (`executor.rs:676-682`). Internally both are benign: arrow 60.2's `concat_batches` never compares the input batches' schemas — it concatenates column-wise and rebuilds with the supplied schema (`arrow-select-60.2.0/src/concat.rs:680-708`) — and `schema_for_cols`'s all-nullable fields are strictly more permissive than the arrays, so `RecordBatch::try_new` validation passes. The defect is confined to the new public streaming API's self-description.

**Recommended fix.** In `lower_graph_to_pipeline_plan`, append a normalizing `OpDesc::Project` with `output_schema = plan.output_schema` whenever the final stage's emitted schema is not provably equal to it, and project each `UnionAll` branch onto `self.schema_for_cols(output_cols)` rather than onto the branch's own schema.

**Adversarial / regression test.** `stream_schema_matches_every_batch`: for a matrix of plan shapes (bare scan over a `NOT NULL` column, `UNION ALL` with differently named branches, `GROUP BY`, `ORDER BY`, `DISTINCT`, 0-column `SELECT`), assert `stream.schema() == batch.batch.schema()` for every yielded batch, and round-trip each stream through `StreamWriter::try_new(.., &stream.schema())`.

---

**ID:** `F-004`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** bug, missing-req · **Req:** R15

**Location:** `src/sql/mod.rs:77-79`, `:193-200`; `src/sql/executor.rs:187`

**Issue & concrete failure scenario.** `execute_prepared_stream` takes `&self` and never touches `self.last_exec_stats`, while `execute_plan` resets it unconditionally (`executor.rs:187 *last_stats = ExecutionStats::default();`). So:

```rust
session.execute("SELECT * FROM big")?;               // last_exec_stats.rows_scanned = 100_000
let s = session.execute_stream("SELECT * FROM tiny")?; // &self — no reset, no update
drop(s);
session.last_exec_stats();                            // still 100_000, attributed to the wrong statement
```

There is no way for a caller to distinguish stale from fresh. Design Decision §2 requires `ExecutionStats` "exposed on `SqlSession::last_exec_stats()` **and** `SqlBatchStream::stats()`"; `stats()` exists, but `last_exec_stats()` becomes misleading rather than empty after any streaming call.

**Recommended fix.** Make the field `Cell<ExecutionStats>` (or `AtomicExecutionStats`) so the `&self` path can at minimum reset it to default at stream open, pointing the caller at `stream.stats()`. Changing the getter to `Option<ExecutionStats>` is the more explicit alternative.

**Adversarial / regression test.** `last_exec_stats_not_stale_after_stream`: run a large `execute`, then `execute_stream`, assert `last_exec_stats()` is not the large statement's value.

---

**ID:** `F-005`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** concurrency · **Req:** R13

**Location:** `src/sql/executor.rs:100-170` (`SqlBatchStream`, `cancel`, `next_batch`), `:552-592` (`execute_plan_stream` Query arm); `src/exec/pipeline/plan.rs:677-686`, `:709-718`

**Issue & concrete failure scenario.** `cancel(&self)` is unusable by anyone except the thread that already owns the stream, between batches: `next_batch` takes `&mut self`, so a `&SqlBatchStream` cannot coexist with iteration, and nothing hands out a detached handle. The flag is therefore dead weight for the only case that matters — stopping a long query from elsewhere.

The uncancellable window is also larger than it appears. `execute_plan_stream` runs **all** upstream breaker pipelines to completion synchronously before the stream exists (`:582 open_pipeline_plan_stream` → `plan.rs:684 execute_pipelines`), so `execute_stream("SELECT … ORDER BY x")` over a huge table blocks for the full sort while holding the autocommit transaction, with the `cancelled` flag not yet reachable by any caller. In practice the `cancelled` flag is never set anywhere in this commit, so cancellation support is nominal.

Meanwhile a live-but-idle stream pins the GC horizon for as long as it is held: the autocommit `OwnedTransaction` stays in `txn_mgr.active`, so `oldest_active_read_ts()` stays pinned and `DROP TABLE`/`DROP INDEX` from any session fails with `"cannot drop table … while transactions are active"` (`src/db.rs:945-955`, `:763-767`). That is correct behavior for an open read transaction, but it is new surface: before this commit no API let a caller hold a read snapshot open across arbitrary user code.

**Recommended fix.** Expose a cloneable `CancelToken(Arc<AtomicBool>)` from `SqlBatchStream` — and accept one in `execute_stream_params` so it covers the eager breaker phase too. Document the horizon-pinning contract on `execute_stream` alongside the existing `ReadOnlyGuard` doc comment.

**Adversarial / regression test.** `cancel_from_another_thread_stops_stream` (will not compile today — that is the finding) and `idle_stream_blocks_drop_table_then_releases`: assert `db.drop_table("t")` is `Err` while a half-consumed stream is alive and `Ok` after it drops.

---

**ID:** `F-006`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** bug (resource) · **Req:** R2, R15

**Location:** `src/sql/planner.rs:606-620`

**Issue & concrete failure scenario.** The `ref_count > 1` pre-pass unconditionally allocates a new spool and pushes a `CteSpool` stage, even when `lower_node_uncached` already returned a bare `SpoolSource` over a breaker's own spool. `Aggregate` (`planner.rs:1043-1061`), `Distinct` (`:989-1005`), `Window` (`:1103-1123`), `Sort`/`TopK` (`:1154-1195`) all return exactly that shape. So a shared breaker gets two `SpoolBuffer`s holding the same data plus an extra full copying pass.

`WITH g AS (SELECT k, count(*) c FROM t GROUP BY k) SELECT * FROM g x JOIN g y ON x.k = y.c` lowers to `hash_agg_0 → cte_spool_1 (pure copy) → hash_join_build_0`, with spools 0 and 1 both retaining the complete aggregate result for the whole of `run_upstream` (compounding `F-007`). `pipelines_executed` also over-reports by one per shared breaker.

**Evidence.**
```rust
// planner.rs:609-618
let (stage, cols) = lowerer.lower_node_uncached(id, None)?;   // Aggregate → pushes hash_agg_0, returns Spool{0}
let ordered = matches!(stage.source, SourceDesc::Spool { ordered: true, .. }) && stage.ops.is_empty();
let spool_id = lowerer.alloc_spool();                          // == 1
lowerer.stages.push(PipelineStageDesc { name: format!("cte_spool_{spool_id}"), stage, sink: SinkDesc::CteSpool { spool_id } });
```

**Recommended fix.** Short-circuit: when `stage.ops.is_empty()` and `stage.source` is `SourceDesc::Spool { spool_id, ordered }`, record `spool_ids.insert(id, (spool_id, cols, ordered))` and push no stage. This also fixes `F-012` for the no-ops case.

**Adversarial / regression test.** Lower the SQL above and assert `plan.num_spools == 1` and that no `cte_spool_*` stage has a `SourceDesc::Spool` source; end-to-end, assert `stats.pipelines_executed == 2`.

---

**ID:** `F-007`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** concurrency (resource) · **Req:** R12, R14

**Location:** `src/exec/pipeline/plan.rs:677-686`

**Issue & concrete failure scenario.** `run_upstream` constructs every stage's `Pipeline` (source + ops + sink) before executing any of them, and drops none until `execute_pipelines` returns. Peak memory is therefore the **sum** of all breakers' state rather than the max. Several breaker sinks do not release their input in `finalize`: `DistinctSink::finalize` only reads `self.global` (`agg.rs:1191-1221`), so `global.kept_batches` (every distinct input row) and `global.map` (all encoded keys) stay resident; `HashAggregateSink::finalize` likewise does not drain `self.global` (`agg.rs:1017-1050`). Each such breaker therefore holds roughly 2× its result — its own state plus the materialized output spool — for the remainder of `run_upstream`. (`SortSink`/`TopKSink` `mem::take` their staging at `sort.rs:212`, `:474-477` and are fine.)

`WITH a AS (SELECT DISTINCT x FROM t1), b AS (SELECT DISTINCT y FROM t2), c AS (SELECT DISTINCT z FROM t3) SELECT … FROM a, b, c` holds all three distinct hash tables, all three `kept_batches`, and all three output spools alive simultaneously, though each is dead the moment its stage completes. This directly undermines the Phase 4 `memory_limit_bytes` / `spill_trigger_ratio` design.

**Evidence.**
```rust
// plan.rs:678-685
let mut pipelines = Vec::with_capacity(plan.stages.len());
for st in &plan.stages { … pipelines.push(Pipeline::new(st.name.clone(), source, ops, sink)); }
execute_pipelines(&pipelines, ctx)
```

**Recommended fix.** Build, execute, and drop one stage at a time inside `run_upstream`, keeping only the long-lived `Arc<SpoolBuffer>` / `Arc<HashJoinState>` in `RuntimeState`; and have `DistinctSink::finalize` / `HashAggregateSink::finalize` clear their per-sink state after publishing.

**Adversarial / regression test.** A 3-breaker plan with a `Drop`-counting instrumented sink asserting stage *k*'s sink is dropped before stage *k+1* begins.

---

**ID:** `F-008`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** bug (resource) · **Req:** R4, R6

**Location:** `src/exec/pipeline/plan.rs:296-330`, specifically `:313-319`

**Issue & concrete failure scenario.** The push→pull adapter drains `push_stage_ops` into `local.buffered` with a sink closure that unconditionally returns `Ok(true)`, so it never applies back-pressure:

```rust
// plan.rs:313-319
let keep = push_stage_ops(batch, &self.ops, &mut local.op_locals, 0, ctx, &mut |out| {
    if !out.is_empty() { local.buffered.push_back(out); }
    Ok(true)                       // no bound on buffered
})?;
```

`build_source` wraps any `Concat` branch with non-empty ops in `StageAsSource` (`plan.rs:490-495`), and branch ops may include `HashJoinProbe` / `NestedLoopJoinProbe` / `IndexNestedLoopJoin` (`plan.rs:529-594`). Those emit `target_batch_size`-sized chunks of the entire join output for one left morsel. `SELECT t.a FROM t JOIN u ON t.k = u.k UNION ALL SELECT a FROM v` with ~2,000 right rows per key buffers ~16 M rows from a single 8,192-row left morsel before the first batch is handed up.

**Recommended fix.** Cap `local.buffered` by rows or bytes (return `Ok(false)` from the closure once the budget is hit, resuming from the partially consumed op state), or route fan-out branches through a spool breaker instead of `StageAsSource`.

**Note.** `PipelineBatchIter` (`scheduler.rs:190-235`, Component 3) has the identical unbounded pattern, so this is not unique to the new code — but `StageAsSource` is new here and is the path that multiplies under nested `Concat`s.

**Adversarial / regression test.** A `Concat` branch with a synthetic 1000× fan-out op; assert `buffered.len()` stays under a fixed bound across a full drain.

---

**ID:** `F-009`
**Severity:** Medium · **Confidence:** Confirmed · **Category:** bug · **Req:** R12

**Location:** `src/sql/executor.rs:594-621` (`execute_plan_stream` `PointGet` arm), `:659-665` (`nullable_schema_from_metas`); `src/exec/batch.rs:546-600` (`rows_to_record_batch`); `src/sql/types.rs:414`; `src/sql/binder.rs:3366`

**Issue & concrete failure scenario.** The streaming `PointGet` path routes rows through an Arrow batch built from `nullable_schema_from_metas(&columns)`, and `rows_to_record_batch` coerces each value to the declared column type via `coerce_value` (`batch.rs:567-592`, one arm per type). `execute()` returns the raw `Value`. An untyped output expression gets `ColumnMeta` type `VarChar` (`binder.rs:3366 bound.inferred_type().unwrap_or(DataType::VarChar)`), and `coerce_value` ends in `(v, DataType::VarChar) => Ok(Value::VarChar(format_value(&v)))` (`types.rs:414`), so the same SQL answers differently:

```
session.execute("SELECT $1 FROM t WHERE _row_id = 1", [Int64(5)])             -> Value::Int64(5)
session.execute_stream_params(same, [Int64(5)])                              -> Utf8View "5"
```

Where the declared type is *narrower* than the runtime value the stream **errors** (`"integer … out of range for INT32"`) on SQL that `execute()` answers fine. The general `Query` streaming path is unaffected — there batches come from `ProjectOp`'s `output_types`, derived from `graph.cols`, not from `ColumnMeta`.

**Recommended fix.** Derive the `PointGet` stream schema from the same type rules `ProjectOp` uses, or coerce in `execute_read_plan` so both entry points agree.

**Adversarial / regression test.** `point_get_execute_and_stream_agree_on_types`: for a matrix of output expressions (untyped param, mixed-type `CASE`, `u64::MAX`, `NULL`), assert `execute()` rows equal the stream's decoded rows.

---

### Low

---

**ID:** `F-010` · Low · Confirmed · bug · R15
**Location:** `src/sql/executor.rs:600-621`
`execute_read_plan` fills a local `stats_val` (setting `rows_scanned = 1` at `:739`), which is then discarded; the stream is built with `stats: AtomicExecutionStats::default()` (`:619`). `execute_stream("SELECT a FROM t WHERE _row_id = 1")?.stats()` reports `rows_scanned: 0` after returning the row, while `execute()` + `last_exec_stats()` correctly reports 1. **Fix:** seed the accumulator from `stats_val` (add `AtomicExecutionStats::from(ExecutionStats)`).

**ID:** `F-011` · Low · Confirmed · bug · R15
**Location:** `src/exec/pipeline/plan.rs:312`; `src/exec/pipeline/scheduler.rs:93`, `:200`
Two counter defects. (a) `StageAsSource::next_batch` increments `batches_processed` for every batch pulled from its inner source, and the enclosing `run_worker`/`PipelineBatchIter` increments again for every batch `ConcatSource` hands up — and only when `br.ops` is non-empty, since `build_source` returns the raw source otherwise (`plan.rs:490-495`). Two structurally equivalent plans therefore report different counts, and adding a no-op `Project` to a branch changes the number. (b) `PipelineBatchIter` increments `pipelines_executed` lazily inside `next_batch`'s `!initialized` block, so a stream opened and dropped without polling reports `stages` while `execute_pipeline_plan` always reports `stages + 1`. **Fix:** drop the `add_batches_processed` at `plan.rs:312`; increment `pipelines_executed` in `open_pipeline_plan_stream` instead of lazily.

**ID:** `F-012` · Low · Confirmed · bug · R2, R5
**Location:** `src/sql/planner.rs:610-611` (consumed at `src/exec/pipeline/plan.rs:415-422`)
`ordered` is derived as `source is Spool{ordered:true} && ops.is_empty()`. `ORDER BY … OFFSET n` inside a shared CTE produces `Spool{ordered:true}` **plus** an `OpDesc::LimitOffset` (`planner.rs:1188-1193`), collapsing `ordered` to `false`. `CteSpoolSink` still writes the buffer in sorted order (its source is ordered, hence single-worker), but consumers are then built as `SpoolSource::new` whose `max_parallelism() == batches().len()` (`spool.rs:146-152`), so N workers interleave and the sorted order is scrambled. Scenario: `WITH c AS (SELECT a FROM t ORDER BY a OFFSET 1) SELECT * FROM c UNION ALL SELECT * FROM c` at `worker_threads > 1`. Mitigating: SQL does not guarantee order through a derived table, and the graph root is excluded from spooling, so top-level `ORDER BY` is unaffected. **Fix:** propagate orderedness through order-preserving ops (`Project`/`Filter`/`LimitOffset`/`Negate`) rather than requiring `ops.is_empty()`.

**ID:** `F-013` · Low · Confirmed code path, **unreachable today** · bug · R12
**Location:** `src/exec/pipeline/plan.rs:677-686`, `:691-705`, `:709-718`; `src/exec/pipeline/scheduler.rs:154-162`
`execute_pipelines` breaks silently on cancellation (`if ctx.is_cancelled() { break; }`) and returns `Ok(())`, so `run_upstream` succeeds and both entry points proceed against spools that were never sealed and `HashJoinState`s whose `OnceLock` was never set — where `HashJoinState::table()` would hit `.expect("HashJoinBuildSink::finalize must run before HashJoinProbeOp")` (`join.rs:343-348`). A stage cancelled mid-run still has `combine`+`finalize` called (`scheduler.rs:118-121`), so its spool is sealed with partial data. Unreachable in this commit: the only `cancelled` flag reachable from outside is `SqlBatchStream`'s, which does not exist until after `run_upstream` has returned, and `run_pipeline_to_rows` creates a flag it never sets (`executor.rs:674`). Note also that `Error::Cancelled` — named in the plan for Component 3 — does not exist anywhere in `src/error.rs`. **Fix:** have `execute_pipelines` return an error on cancellation and check `ctx.is_cancelled()` after `run_upstream` in both entry points.

**ID:** `F-014` · Low · Confirmed · bug · R9
**Location:** `src/sql/executor.rs:41-60`, re-exported at `src/lib.rs:41`
`release(&mut self)` and `txn(&self)` are both `pub`, and `txn()` uses `.expect("ReadOnlyGuard accessed after finish/release")`. `let mut g = ReadOnlyGuard::new(db.begin_owned_txn()); g.release(); g.txn();` panics from safe public API. Internally the invariant holds (every `release_if_owned()` is paired with `inner = StreamInner::Done`, and the `Static` arm never calls `as_txn()`). **Fix:** make `release` `pub(crate)`, or have `txn()` return `Option<&OwnedTransaction>`.

**ID:** `F-015` · Low · Confirmed · bug · R10
**Location:** `src/sql/executor.rs:910-917`, `:991-998`
`full_row[n_user]` / `full_row[n_user + 1]` index unchecked, and a non-`UInt64` row_id hits `unreachable!()` (panic) while the weight arm silently defaults (`_ => 1`). The contract holds today — `build_full_table_scan_for_dml` (`planner.rs:1831-1936`) always appends `_row_id`,`_weight` last with both `include_*` flags set — but a panic is the failure mode if that drifts. **Fix:** one up-front `full_row.len() >= n_user + 2` check returning `Error::SqlExec`, and the same for the variant mismatch.

**ID:** `F-016` · Low · Confirmed · bug (resource) · R10
**Location:** `src/sql/executor.rs:676-682`
`let batches = execute_pipeline_plan(…)?;` then `for eb in &batches` keeps every Arrow buffer alive until the full `Vec<Vec<Value>>` is built, roughly doubling peak memory on the path used by **every** non-streaming `SELECT` and by all three DML scan inputs. **Fix:** `for eb in batches.drain(..)`.

**ID:** `F-017` · Low · Confirmed · concurrency · R13
**Location:** `src/sql/executor.rs:100-109`
Field declaration order (= drop order) is `db, txn, params, columns, schema, stats, cancelled, inner`, so on a plain drop the `ReadOnlyGuard` runs `finish_readonly()` — removing the txn from `txn_mgr.active` — **before** `inner` (the `PipelineBatchIter` holding `OwnedPaxCursor`s and buffered leaf `Buffer`s) is dropped. Memory-safe today (`Buffer` is independently refcounted; `Database`/`BufferPool` have no `Drop`), and the explicit paths order it correctly (`:141`, `:146` set `inner = Done` *then* release. **Fix:** move `inner` first, or add an explicit `impl Drop for SqlBatchStream`.

**ID:** `F-018` · Low · Confirmed · missing-req · R7
**Location:** `src/exec/pipeline/plan.rs:765-767`, `:768-812`, `:848`, `:866`, `:942`
All 13 mandated tags are present and correctly labeled, and all 7 `SourceDesc` / 7 `OpDesc` / 8 `SinkDesc` variants are printed — but the discriminating fields are omitted, which makes R7 untestable. `SourceDesc::Spool` drops `ordered`, the exact flag that keeps `ORDER BY` deterministic (`F-012`); `PaxScan` drops `row_id_bounds` and `include_weight`, so `_row_id` range pushdown cannot be asserted at all; `IndexScan` prints only `eq_prefix=<count>` and `range=(bool,bool)` and drops `filters` entirely (unlike `PaxScan`, which prints them). Formatting is also inconsistent — `OpDesc::LimitOffset` uses `{limit:?}`/`{offset:?}` Debug while `SinkDesc::TopK` uses Display for `limit` and Debug for `offset`, and `NestedLoopJoinProbe` prints `on={on:?}` — making golden assertions brittle. **Fix:** print `ordered=`, `row_id_bounds`, `include_weight`, and the `IndexScan` bound expressions/filters; use Display uniformly.

**ID:** `F-019` · Low · Confirmed · concurrency (throughput) · R5
**Location:** `src/sql/planner.rs:1196-1213`; `src/exec/pipeline/spool.rs:418-420`; `src/exec/pipeline/scheduler.rs:37-42`; `src/exec/pipeline/scan.rs:275`
`LimitOffsetOp::supports_parallel() == false` and `effective_workers` returns 1 if *any* op is non-parallel, so `SELECT * FROM huge WHERE … LIMIT 5000000` runs the entire scan + filter + joins on one thread. `can_push_limit_hint` additionally forces `morsels = vec![r]` and `max_parallelism() == 1` with no size threshold. **Correctness is verified safe** — both sources apply `limit_hint` *after* all pushed and residual filters (`scan.rs:343-372`, `:517-535`), and the authoritative `LimitOffsetOp` is always still emitted, so there is no under-delivery. **Fix:** make `LimitOffsetOp` parallel-safe via a shared `AtomicUsize` when `offset == 0`, or gate `limit_hint` pushdown on a row threshold.

**ID:** `F-020` · Low · Confirmed · missing-req · R6
**Location:** `src/sql/planner.rs:984-987`; `src/exec/pipeline/mod.rs:141-143`
The plan offers "`ConcatSource` (streaming) **or** multi-input sink feeding directly into `DistinctSink`"; only `ConcatSource` is implemented, which satisfies the "or". But `ConcatSource` does not override `max_parallelism` (default 1), so `UNION`, `UNION ALL`, and `EXCEPT` always build single-threaded regardless of `worker_threads`. Semantics are correct: `EXCEPT` lowers to `ConcatSource{[Distinct(A), Distinct(B)+NegateOp]} → DistinctSink` with signed-weight summing (`agg.rs:1114-1121`), and `INTERSECT` to a `null_safe` `Semi` join + `Distinct`. **Fix:** lower each branch as its own `PipelineStageDesc` feeding the shared sink, or give `ConcatSource` the sum of its branches' parallelism.

**ID:** `F-021` · Low · Confirmed · bug (maintainability) · R4
**Location:** `src/exec/pipeline/plan.rs:333-357` vs `src/exec/pipeline/scheduler.rs:50-74`
`push_stage_ops` is a character-for-character duplicate of `push_through_ops` apart from its name. The recursion is subtle (early-stop latching via `keep_going`, `split_first_mut` alignment of `op_locals` with `ops[op_idx..]`); two copies will diverge. **Fix:** make the scheduler's `push_through_ops` `pub(crate)` and delete the copy.

**ID:** `F-022` · Low · Unverified (not reachable from valid SQL today) · bug · R14
**Location:** `src/exec/pipeline/plan.rs:416`, `:538`, `:553`, `:604`, `:607`, `:610`, `:623`, `:627`, `:636`, `:656`, `:672`
`RuntimeState::new` populates `hash_joins`/`nljs` only from sinks found in `plan.stages` (`:377-400`), and every consumer then does `self.hash_joins[*join_id].as_ref().unwrap()` / `self.spools[*spool_id]`. Any mismatch between `num_spools`/`num_hash_joins`/`num_nljs` and the ids embedded in descriptors is a panic inside a user query. The invariant currently holds — `alloc_hash_join`/`alloc_nlj` are called immediately before the matching build stage is pushed (`planner.rs:1384-1394`, `:1415-1423`) and `alloc_spool` immediately before each breaker stage — but nothing enforces it. **Fix:** a `PipelinePlan::validate()` called once at construction (ids in range; every referenced `join_id`/`nlj_id` has exactly one build sink; every `Spool{spool_id}` read has exactly one writer; writers precede readers in `stages`) returning `Error::SqlPlan`.

**ID:** `F-023` · Low · Confirmed · bug · R3, R14
**Location:** `src/sql/planner.rs:1280-1324`, `:1566`
The flipped-INLJ attempt lowers `right` via `lower_node(right, None)` (`:1284`), which calls `push_index_stamp` if `right` is a scan with an `index_hint` (`:797`). If attempt 1 fails and attempt 2 succeeds, the lowered `r_stage` is discarded but the index stamp remains in `self.index_stamps`, so a `DROP INDEX` on an index the final plan never uses invalidates the prepared statement. Reachable when `left` is an unfiltered indexed scan, `right` is a filtered scan with an `index_hint`, and `left` has no usable index for the flipped probe. Not a stage-orphaning bug: attempt 2 requires `right_is_scan`, and scan lowering pushes no stages — but that invariant is accidental and undocumented. **Fix:** snapshot `index_stamps.len()` before attempt 1 and truncate on discard; add a comment recording why the discarded `r_stage` can never have pushed stages.

**ID:** `F-024` · Low · Confirmed · bug (robustness) · R3
**Location:** `src/sql/planner.rs:1436-1455`, `:1613-1616`; also the `Scan` arm at `:794-857`
`try_build_inlj` destructures the inner `RelNode::Scan` but reads only `cols` and `pushed_filters`, dropping `row_id_range` and `index_hint`; the `Scan` arm likewise drops `row_id_bounds` whenever `index_hint` is present. This is **not** a wrong-results bug today, because `opt::access_path::extract_access_paths` only *adds* `row_id_range`/`index_hint` and never removes the originating conjunct from `pushed_filters` (`src/sql/opt/access_path.rs:14-80`, the sole writer of `row_id_range`), so `filters`/`right_filters` still enforce the predicate. One pass that strips `pushed_filters` after extraction would turn this into a silent "returns too many rows" bug. `try_build_inlj` also relies on callers for `ref_counts[inner] == 1` and `kind ∈ {Inner,Left,Semi,Anti}` without asserting either. **Fix:** `debug_assert!` both invariants and document `pushed_filters` as the authoritative predicate set.

**ID:** `F-025` · Low · Confirmed (pre-existing semantics carried over) · bug · R10
**Location:** `src/sql/planner.rs:866-893`
When `db.get_view(..)` / `view_columns(..)` fails at plan time, `full_width` falls back to `cols.len()` — but the `v_idx` values in `cols` index into the view's **full** width. Consequences: `is_full_identity` becomes trivially true for any prefix selection, dropping the projection; otherwise the emitted `VecExpr::Column { index: v_idx }` can exceed the source width, yielding an obscure `"column index N out of bounds"` (`src/exec/vec_expr.rs:999-1005`) instead of "view not found". Scenario: view `v(a,b,c,d,e)`, `SELECT e FROM v` racing `DROP MATERIALIZED VIEW v` between bind and plan. The `map_or(cols.len(), …)` fallback is unchanged from `c11bb47~1`; only the surrounding lowering was rewritten. **Fix:** return `Err(Error::SqlPlan("materialized view … is no longer available"))`.

**ID:** `F-026` · Low · Confirmed · missing-req · R11
**Location:** `src/sql/planner.rs:726-744` → `src/exec/pipeline/scan.rs:739-748`
`RelNode::Values` lowers to `SourceDesc::Values { rows: Vec<Vec<BoundExpr>> }` and `ValuesSource::next_batch` calls scalar `eval_expr` once per cell — the only remaining multi-row scalar-eval path inside a query pipeline. R11 exempts "constant/bound evaluation" and `Values` rows can only hold literals/params/folds, so this is arguably compliant; but `INSERT INTO t SELECT … FROM (VALUES …)` with tens of thousands of rows runs fully row-oriented and is not covered by the `VecExpr` differential-parity guarantee. **Fix:** build column arrays directly from the constant-folded `Value`s.

**ID:** `F-027` · Low · Confirmed (unchanged code; plan-scoping ambiguity) · missing-req · R11
**Location:** `src/sql/executor.rs:909-924` → `eval_assignments` `:1165-1180`
`ScanUpdate` evaluates `SET` assignments with scalar `eval_expr` once per matched row, so `UPDATE t SET v = v * 2 + 1 WHERE k > 10` over 1M rows runs the arithmetic through the scalar interpreter 1M times — and it is the one place where scalar and `VecExpr` semantics (checked overflow, `-0.0`, cross-numeric promotion) could diverge without a differential test. Design Decision §1 scopes Component 6 to "the **scan/query inputs** of `InsertSelect`, `ScanUpdate`, `ScanDelete`", and the write logic is byte-for-byte unchanged from `c11bb47~1`, so this is a plan-scoping question rather than a regression. Every other `eval_expr` site in the file is R11-compliant (`:748`, `:757` PointGet; `:802` ValuesInsert; `:880` PointUpdate; `:959` PointDelete; `:1103`/`:1108` ON CONFLICT; `:1193` RETURNING; `:1199` constant row_id). **Fix:** either lower assignments to `VecExpr`s over the matched `ExecBatch`, or amend the plan to list `ScanUpdate` assignments as an accepted scalar site.

**ID:** `F-028` · Low · Likely · security, concurrency · R13
**Location:** `src/sql/mod.rs:131-173` (`validate_prepared`), `:198`; `src/db.rs:865-868` (`alter_table_add_column`), `:1013-1016` (`drop_view`)
`execute_prepared_stream` validates schema stamps once, then the stream lives arbitrarily long with no re-validation point. `drop_table`/`drop_index` are safe (they refuse while transactions are active), but `alter_table_add_column` only takes `commit_ddl_gate.write()` and bumps `schema.version` in place, and `drop_view` is ungated. A concurrent session can therefore invalidate a live stream's stamps mid-iteration while the stream keeps emitting batches shaped by its captured projection. Whether a lazily upgraded leaf can actually mis-decode against the cursor's cloned pre-`ALTER` `TableSchema` (`src/exec/mod.rs:766`) needs a storage-level race test — that is what separates Low from High here. **Fix:** re-check `stmt.schema_stamps` per batch inside `next_batch`, or gate `alter_table_add_column` on `has_active_txns()` for consistency with `drop_table`.

**ID:** `F-029` · Low · Confirmed · bug (plan quality) · R3
**Location:** `src/sql/planner.rs:1233-1250`, `:1281-1283` vs `:1311`
Two inconsistent selectivity notions drive INLJ side selection: the flipped branch uses graph-level `node_is_filtered_or_selective` (which returns `false` for `Aggregate`, `Join`, `UnionAll`, `Negate`, `ViewScan` via the `_ =>` arm at `:1248`), while the normal branch uses descriptor-level `StreamingStageDesc::is_selective()` (which returns `false` for any `SourceDesc::Spool` with no ops, i.e. every breaker output — `plan.rs:103`). So `SELECT … FROM (SELECT k FROM a GROUP BY k) g JOIN big b ON g.k = b.k` never gets an INLJ on `b` unless `b`'s index is exactly unique, despite a tiny outer side. **Fix:** use one predicate, ideally driven by the cost model's `est_rows` from `stats::compute_meta`, and treat `Aggregate`/`Distinct`/`Semi`/`Anti` outputs as selective.

**ID:** `F-030` · Low · Likely · concurrency (stack safety) · R10
**Location:** `src/sql/planner.rs:716-1220` (`lower_node_uncached`), `:1222-1231`, `:1233-1250`
`lower_node_uncached`, `can_push_limit_hint`, and `node_is_filtered_or_selective` all recurse with depth equal to the plan's relational nesting depth. The binder budgets only *expression* depth (`MAX_EXPR_DEPTH = 128`, `src/sql/binder.rs:4918`); there is no relation-nesting budget, so a deeply left-nested `UNION ALL` chain or nested derived tables abort on stack overflow rather than returning an error. `PlanGraph::topological_order` (`src/sql/ir/mod.rs:1224-1252`) and `lower::lower_query` recurse the same way and likely overflow first, which is why this is Low. **Fix:** add a `MAX_PLAN_DEPTH` check (depth is computable during the existing topological traversal) returning `Error::SqlPlan`; `tests/zz_recursion.rs` already parameterizes a harness for this.

**ID:** `F-031` · Low · Confirmed · polish (bundle)
- `row_id_comparison_pivot` is duplicated byte-identically in `src/sql/executor.rs:1208-1225` and `src/exec/pipeline/scan.rs:28-45`, including the `unreachable!("UInt64 comparison pivot has UInt64 type")` message. Hoist to `sql::types`.
- `execute_plan_stream`'s metadata arm fabricates a null guard — `StreamTxn::Owned(Box::new(ReadOnlyGuard(None)))` (`executor.rs:629-644`) — and calls `execute_plan(db, &mut no_txn, …)` with a fresh `None`. Behavior is identical today (no `Explain`/`ExplainText`/`ShowTables`/`DescribeTable`/`ShowIndexes` arm consults `active_txn`), but the pattern silently bypasses the session transaction if that arm ever grows a variant that does. Prefer a `StreamTxn::None` variant.
- `ReadOnlyGuard::release` swallows `finish_readonly()`'s error (`let _ =`, `:57-59`). Unavoidable in `Drop`, but `next_batch`'s `Ok(None)` path also discards it silently.
- Plan/code naming drift: the plan names `execute_pipeline_plan_collect` / `open_pipeline_stream`; the code has `execute_pipeline_plan` / `open_pipeline_plan_stream`.

**ID:** `F-032` · Low · **Unverified** · integration · R10, R14
**Location:** `src/sql/planner.rs:425`, `:641-648`
`PhysicalPlan::Query::output_columns` is the bind-time `Vec<ColumnMeta>`, while `PipelinePlan::output_schema` is derived from post-optimizer `graph.cols`. The optimizer inserts coercing `Cast`s (`src/sql/ir/lower.rs:222-258 coerce_branch`) and constant-folds, so a column's graph type can diverge from its declared `ColumnMeta::data_type` — e.g. `SELECT NULL AS x UNION SELECT CAST(1 AS INT) UNION SELECT 2` (exercised at `tests/sql_optimizer_tests.rs:489`). I could not construct a case where the divergence is observable, because `append_record_batch_rows` reads actual array types rather than `ColumnMeta`. **Fix:** add a `debug_assert_eq!` in `plan_query_top` reconciling the two (preferring the graph type and updating `output_columns`).

---

## 5. Prioritized Remediation Plan

### Tier 1 — Must-Fix (Critical / High / Missing Req)

**Group A — Determinism of the parallel cutover** (root cause: `ResultSink` inherits `supports_parallel() == true`, and no plan-level ordering contract exists)
1. `F-001` — Decide and encode the ordering contract. Minimum: force single-worker execution for the three DML scan plans so `RETURNING` order and `INSERT … SELECT` `RowId` assignment are deterministic again. For reads, either document the change or tag-and-sort batches by morsel index in `ResultSink`.
2. `F-012` — Propagate orderedness through order-preserving ops instead of requiring `ops.is_empty()`. Same root cause (an ordering property that is inferred ad hoc instead of carried); fixing `F-006` removes the no-ops half of it for free.

**Group B — Test coverage for the whole cutover** (root cause: Component 6 marked `[x]` with Component 7 unlanded)
3. `F-002` — Land the Component 7 suite, or un-check Component 6. The six tests in §6 are the minimum that makes the other Tier 1 fixes verifiable; `F-001`, `F-003`, `F-004`, and `F-012` are each untestable until streaming and multi-morsel test fixtures exist.

**Group C — New public-API contracts** (root cause: `schema_for_cols`'s all-nullable/branch-local schema is published as the stream's self-description without normalizing the data path)
4. `F-003` — Append a normalizing `Project` to the final stage and project `UnionAll` branches onto the union's output schema.
5. `F-009` — Make the `PointGet` stream schema agree with the `Query` path's type rules so `execute()` and `execute_stream()` never answer the same SQL differently.
6. `F-004` — Reset (or `Option`-ify) `last_exec_stats` at stream open so it cannot silently misattribute a prior statement's telemetry.
7. `F-005` — Expose a cloneable cancel token covering the eager breaker phase, and document the GC-horizon pinning contract on `execute_stream`.

**Group D — Resource retention in the new runtime** (root cause: `run_upstream` constructs the whole stage graph before executing any of it)
8. `F-007` — Build/execute/drop one stage at a time; clear `DistinctSink` / `HashAggregateSink` state in `finalize`.
9. `F-006` — Skip the redundant `CteSpool` wrapper when the lowered stage is already a bare `Spool` (also fixes the inflated `num_spools` / `pipelines_executed`).
10. `F-008` — Bound `StageAsSource::buffered`.

### Tier 2 — Optional / Polish (Medium / Low)

**Group E — Telemetry exactness:** `F-010`, `F-011` (one patch: seed the `PointGet` accumulator, remove the inner `add_batches_processed`, move `pipelines_executed` out of the lazy init).
**Group F — Robustness invariants made explicit:** `F-022` (`PipelinePlan::validate()`), `F-015` (replace `unreachable!()` with an error), `F-014` (`ReadOnlyGuard` API), `F-024` (`debug_assert!` the INLJ caller invariants), `F-025` (fail loudly on a missing view), `F-013` (error on cancellation + add `Error::Cancelled`).
**Group G — EXPLAIN testability:** `F-018` (print `ordered`, row-id bounds, index-scan filters/exprs; unify Display) — a prerequisite for the golden-tag test in §6.
**Group H — Throughput:** `F-019` (parallel-safe `LimitOffsetOp` when `offset == 0`), `F-020` (parallelize `Concat` branches), `F-029` (unify the two selectivity notions), `F-026` (columnar `VALUES`), `F-016` (`drain` the batch vector).
**Group I — Hygiene:** `F-021` (delete the duplicated recursion), `F-017` (drop order), `F-031` (bundle), `F-027` (resolve the plan-scoping question for `ScanUpdate` assignments), `F-030` (plan-depth budget), `F-028` (re-validate stamps per batch), `F-032` (reconcile declared vs graph types).

---

## 6. High-Leverage Adversarial / Differential Tests to Add

Ordered by expected yield. Each is designed to fail on a specific finding above.

1. **Parallel-vs-single exact-order equivalence over multi-morsel tables** (`F-001`, `F-012`). Build a ≥ 5,000-row table spanning several leaves. For `worker_threads ∈ {1, 2, 4}` × 20 repetitions, compare *exact* row sequences (not multisets) for: `SELECT *` without `ORDER BY`; `DELETE … RETURNING`; `UPDATE … RETURNING`; `INSERT INTO t2 SELECT * FROM t1` followed by `SELECT _row_id, * FROM t2`; `WITH c AS (SELECT a FROM t ORDER BY a OFFSET 1) SELECT * FROM c UNION ALL SELECT * FROM c`. This is the single highest-value test in the set — it is the only one that can catch a race.
2. **MVCC horizon exit-path matrix** (`F-002`, R13). One test per exit path: stream dropped after 1 batch; dropped before any batch; error mid-stream (`SELECT 1/(v-3) FROM t` across ≥ 2 batches, asserting `Ok` → `Err` → `None` and no panic on the call after the error); `cancel()` then `next()`; stream opened inside `BEGIN`, exhausted, dropped, then `COMMIT` must still succeed. After each, assert `db.drop_table("t")` succeeds — currently the only observable proof the transaction closed.
3. **Stream schema contract** (`F-003`, `F-009`). For every plan shape (bare scan on a `NOT NULL` column, `UNION ALL` with differently named branches, `GROUP BY`, `ORDER BY`, `DISTINCT`, `LIMIT 0`, 0-column `SELECT`), assert `stream.schema() == batch.batch.schema()` for every yielded batch and that an arrow `StreamWriter` built from `stream.schema()` accepts all of them. Separately, assert `execute()` rows equal the stream's decoded rows for untyped-param, mixed-`CASE`, and `u64::MAX` `PointGet` projections.
4. **Prepared-plan reuse with different parameters** (`F-002`, R14). `prepare("SELECT k, count(*) FROM t WHERE v > $1 GROUP BY k ORDER BY k LIMIT $2")`; execute with `(0, 2)`, `(5, 100)`, `(0, 2)`; assert runs 1 and 3 are identical and run 2 differs. Then execute the same `&PreparedStatement` from 8 threads concurrently and assert every result matches the single-threaded reference. This is the only test that would catch a cached `Arc<SpoolBuffer>` or an `AtomicUsize` accidentally moved into a descriptor.
5. **`EXPLAIN` physical-tag coverage matrix** (`F-002`, `F-018`). Thirteen statements, one per R7 tag, each asserting its tag appears in `prep.plan.explain()` — including the six currently uncovered (`PaxMorselSource`, `HashAggregate`, `TopK`, `Sort`, `Window`, `CteSpool`). Extend to golden assertions on `SpoolSource [spool=#0, ordered=true]` after `F-018` lands.
6. **Breaker-state lifetime** (`F-007`, `F-006`). A 3-breaker plan (`WITH a AS (SELECT DISTINCT …), b AS (…), c AS (…)`) with a `Drop`-counting instrumented sink, asserting stage *k*'s sink is dropped before stage *k+1* starts; plus `assert_eq!(plan.num_spools, 1)` for a shared aggregate CTE.
7. **Streaming laziness & stats exactness** (`F-011`, R12/R15). Open a stream over a large table, pull one batch, assert `stats().rows_scanned` is a small fraction of the table and `batches_processed == 1`; assert `pipelines_executed` is identical between `execute_pipeline_plan` and `open_pipeline_plan_stream` for the same plan; assert `batches_processed` is invariant under adding a no-op `Project` to one `Concat` branch.
8. **`PipelinePlan` malformed-input tests** (`F-022`). Hand-construct a probe with no build sink, a `Spool{spool_id: 5}` with `num_spools: 1`, and a reader stage preceding its writer; assert `Err`, not panic.
9. **Fan-out buffering bound** (`F-008`). A `Concat` branch with a synthetic 1000× fan-out op; assert buffered depth stays under a fixed bound across a full drain.
10. **DML scan-layout property test** (`F-015`). For a 1-column table and a 0-user-column table, assert `build_full_table_scan_for_dml` produces output columns `[user…, _row_id, _weight]` and that `ScanUpdate`/`ScanDelete` return a clean error (never a panic) on a deliberately truncated row.

---

## 7. Unverified Areas & Remaining Uncertainties

- **No command was executed.** No build, test, clippy, or fmt run backs any statement here; the plan's own `Verification` line is taken on trust, not confirmed.
- **`F-028` severity is unresolved.** Whether a concurrent `ALTER TABLE ADD COLUMN` plus a writer that lazily upgrades a leaf can make an in-flight `OwnedPaxCursor` (holding a cloned pre-`ALTER` `TableSchema`, `src/exec/mod.rs:766`) mis-decode that leaf requires a storage-level race test. If it can, `F-028` is High, not Low.
- **`F-032` is unverified.** I could not construct an observable divergence between `PhysicalPlan::Query::output_columns`' declared types and `PipelinePlan::output_schema`, because row conversion reads actual array types.
- **`SqlBatchStream: Send` is unasserted.** It would require `OwnedTransaction: Sync` plus `Send` on `BoxedSource`/`BoxedOp`/`LocalStateBox`. Nothing in the repo pins this down, and `F-005`'s cancellation fix depends on the answer. A `fn assert_send<T: Send>()` helper would settle it.
- **`F-030`'s actual overflow depth is unmeasured.** Whether `sqlparser`, the binder, `lower_query`, or `lower_node_uncached` overflows first would need the `tests/zz_recursion.rs` harness run, which is outside a read-only pass.
- **Phase 4/5 `ExecutionStats` fields** (`peak_memory_bytes`, `bytes_spilled`, `spill_files_created`, `spine_compactions`) appear unwritten in this commit, so `stats()` reports zeros for them. The plan defers spilling to Phase 4, so this is presumed intended, but no comment or test states it.
- **`Error::Cancelled` does not exist** in `src/error.rs`, despite being named in the plan's Component 3 description. That is a Component 3 gap outside this change set, but it blocks `F-013`'s recommended fix.
- **Pre-existing code excluded by scope.** `AggAcc` in `src/dbsp/operator.rs`, the recursive `PlanGraph::topological_order`, `scheduler.rs`'s cancellation `break`, `PipelineBatchIter`'s unbounded buffering, and the autocommit write path's error-masking `txn.abort()?` were all confirmed identical in `c11bb47~1` and are reported only where this change set's code depends on them.
- **Component 5 findings not re-audited.** `review/1ae5d85/` reports 2 Critical and 10 High defects in the breaker operators that Component 6 now wires into every query path. Whether those were remediated in `4f70cf0` was not in scope here; if any remain, Component 6's cutover makes them reachable from ordinary SQL.
