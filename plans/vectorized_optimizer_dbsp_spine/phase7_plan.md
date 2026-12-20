# Phase 7 implementation plan for recursive SQL, temporal joins and rolling windows

**Status** — Proposed against `685dc23`. Implements [the specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) §§12–13 under the execution, spill and publication contracts of §§4–8 and 10–11. [Phase 6D](phase6d_plan.md) landed in `b50b70b`. Its selective capture, durable catalog configuration and per-object retention are the baseline despite the older status in the spec.

**Goal** — Run the same queries as ad hoc SQL, synchronous materialized views and asynchronous materialized views. At every observed commit, the view must equal a fresh evaluation over that snapshot, including multiplicities. Replaying a checkpoint suffix must produce the same signed output as live maintenance. A watermark may reduce the state needed to compute future changes. It must leave the SQL result intact.

**Design choices to review** — §13 leaves several SQL and operational details open. This plan proposes fixed-duration literals exposed as microseconds, linear recursion with a finite round limit, left-preserving ASOF with deterministic ties, integral and timestamp RANGE offsets, and an opt-in watermark that rejects late writes. The last choice adds a v1 catalog field and a write constraint for participating tables. P7.9 spells out the durability and enforcement requirements.

## Acceptance examples

Use these as executable fixtures throughout implementation. Run each statement separately as a query and as the body of `CREATE MATERIALIZED VIEW` in both refresh modes (`SYNC` and `ASYNC`). Define the tables without `PRIMARY KEY` or `UNIQUE` constraints (so identical rows exercise Z-set multiplicities `> 1`) and mark event times `NOT NULL` so temporal views qualify for P7.9 watermark certification (nullable-timestamp tests remain in the P7.6 and P7.8 gates):

- `roots(v BIGINT)` and `edges(src BIGINT, dst BIGINT)`
- `trades(id BIGINT, symbol VARCHAR, ts TIMESTAMP NOT NULL, qty BIGINT)`
- `quotes(id BIGINT, symbol VARCHAR, ts TIMESTAMP NOT NULL)`

```sql
WITH RECURSIVE reach(v) AS (
    SELECT v FROM roots
    UNION
    SELECT e.dst FROM reach r JOIN edges e ON e.src = r.v
)
SELECT v FROM reach;
```

With `roots = {1}` and `edges = {1→2, 2→3, 3→2}`, expect `{1,2,3}`. In two separate commits, add `1→3` and then delete `1→2`, expecting zero net output change on each commit (`CdcReadEvent::Progress` on a durable view CDC slot; the second commit tests admitting suppressed candidate `2` at round 2 whose own count is unchanged when `2` leaves round 1). Delete `1→3` and expect signed delta `{2: −1, 3: −1}`, leaving `{1}`; the surviving `2↔3` cycle has no root support. Reconnect with `1→2` (expect `{2: +1, 3: +1}`) and delete root `1` (expect `{1: −1, 2: −1, 3: −1}`, leaving `{}`). Separately, with `UNION ALL`, `roots = {1}`, and the acyclic diamond `edges = {1→2, 1→3, 2→4, 3→4}`, expect multiset `{1: 1, 2: 1, 3: 1, 4: 2}`, then `{1: 1, 2: 1, 3: 1, 4: 1}` (delta `{4: −1}`) after deleting `2→4`.

```sql
-- Asymmetric two-sided band (exercises eager BETWEEN bounds and signed age_us; P7.9 declines GC).
SELECT l.id, r.id AS rid, l.ts - r.ts AS age_us
FROM trades l JOIN quotes r
  ON l.symbol = r.symbol
 AND r.ts BETWEEN l.ts - INTERVAL '2 minutes' AND l.ts + INTERVAL '1 minute';

-- Trailing band (P7.9 watermark-reclaimable counterpart).
SELECT l.id, r.id AS rid, l.ts - r.ts AS age_us
FROM trades l JOIN quotes r
  ON l.symbol = r.symbol
 AND r.ts >= l.ts - INTERVAL '2 minutes' AND r.ts <= l.ts;

SELECT l.id, r.id AS rid
FROM trades l ASOF JOIN quotes r
  MATCH_CONDITION (l.ts >= r.ts) ON l.symbol = r.symbol;

SELECT id, SUM(qty) OVER (
    PARTITION BY symbol ORDER BY ts
    RANGE BETWEEN INTERVAL '2 minutes' PRECEDING AND INTERVAL '1 minute' FOLLOWING
) AS rolling_qty
FROM trades;
```

- **Band and ASOF fixture.** Relative to one fixed epoch (minutes `m`), load symbol `'A'` with `quotes` `(108, 8m)`, `(110, 10m)`, two identical copies of `(111, 10m)` (testing same-timestamp tie-breaking and right-side duplicate collapse), and `(113, 13m)`, plus an unmatched quote symbol `'QONLY'` at `10m`. Load `trades` for `'A'` at `(7, 7m)` (predating all `'A'` quotes), `(9, 9m)`, `(10, 10m)`, two identical copies of `(12, 12m)` (left multiplicity `2`), and `(13, 13m)`, plus an unmatched trade symbol `'TONLY'` at `(99, 10m)`. Verify that trade `10` matches `108` (`age_us = +120_000_000`), `110` (`0`) and both copies of `111` (`0`) in both bands, and a single copy of `111` under ASOF; trades `7` and `99` emit `(id, NULL)` under ASOF (while trade `7` matches `108` with `age_us = −60_000_000` in the two-sided band and nothing in the trailing band), and `'QONLY'` emits nothing. Inserting quote `(112, 'A', 11m)` changes the ASOF winner for both copies of trade `12` alone (`−2 × (12, 111)`, `+2 × (12, 112)`), and in the two-sided band adds `(10, 112, −60_000_000)` at the exact `+1m` bound, `+2 × (12, 112, +60_000_000)` and `(13, 112, +120_000_000)` at the exact `−2m` bound (leaving trades `7` and `9` unchanged; the trailing band adds only trades `12` and `13`); deleting `112` emits the exact inverse and restores `111`. Deleting one copy of `111` produces zero ASOF change; deleting the second switches trades `10` and `12` (`×2`) from `111` to `110`. Deleting `108` transitions trade `9` from `(9, 108)` to `(9, NULL)` under ASOF, and re-inserting `108` restores `(9, 108)`.
- **Rolling window fixture.** Populate `trades` for symbol `'A'` with distinct power-of-two `qty` values so every subset sum is unique: `8m − 1µs` (`1`), two peers at `8m` (`2, 4`), `10m − 1µs` (`8`), two peers at `10m` (`16, 32`), `12m` (`64`), two peers at `13m` (`128, 256`), `13m + 1µs` (`512`), `14m` (`1024`) and `14m + 1µs` (`2048`), plus a second symbol `'B'` for partition isolation. Inserting a trade for `'A'` at `11m` (`qty = 4096`) must change only existing centers in `[10m, 13m]` (leaving `10m − 1µs`, `13m + 1µs` and `'B'` untouched): both `10m` peers change `62 → 4158` (requiring both `8m` peers and excluding `8m − 1µs`), the new `11m` row emits `4216`, `12m` changes `496 → 4592`, and both `13m` peers change `1984 → 6080` (requiring `14m` and excluding `14m + 1µs`).
- **Recovery and temporal reclamation.** For every statement (in both `SYNC` and `ASYNC` modes), checkpoint, enroll and disconnect a Phase 6C durable view CDC slot (`create_view_cdc_slot_with_snapshot` / `open_cdc_slot`), commit changes to each input table (`roots` and `edges`, `trades` and `quotes`, or `trades`), vacuum and reopen without a second checkpoint. Verify the restored result (after `wait_for_view_commit_ts` for `ASYNC`), the per-commit tail (including `CdcReadEvent::Progress` on zero-change commits) and zero base seed scans with covered history. For watermark-eligible temporal views (trailing band, ASOF and rolling window), repeat across both orderings: (a) advance floor `F = 12m`, physically reclaim expired state, then checkpoint, disconnect, commit post-floor writes (`ts >= 12m`), vacuum and reopen; and (b) checkpoint first, disconnect, advance `F = 12m` and reclaim without a second checkpoint, commit changes on both sides of the floor's cut `H`, vacuum and reopen. Verify writes with `ts < 12m` are rejected while `ts = 12m` succeeds, expired trace rows are reclaimed (`108` in trailing band/ASOF; trades `< 9m` in the window) and required historical rows survive (ASOF's frozen predecessor at `10m`, trailing band's right rows `>= 10m`, window context `>= 9m`). Verify separately that P7.9 declines an unsafe advance on the eager two-sided `BETWEEN` band and on recursive views.

## Landing order and boundaries

| Step | Deliverable | Depends on |
| --- | --- | --- |
| P7.1 | Checked duration expressions in scalar and Arrow evaluation | 6D |
| P7.2 | Bounded ordered seeks across RAM and disk runs | 6D |
| P7.3–4 | Recursive binding, validated DAG and semi-naive batch execution | 6D, existing full-row spines |
| P7.5 | Nested incremental fixed points, including deletions | P7.3–4 |
| P7.6 | Band and ASOF binding, optimization and batch execution | P7.1–2 |
| P7.7 | Incremental band and ASOF operators | P7.6 |
| P7.8 | Bounded RANGE frames in batch and incremental execution | P7.1–2 |
| P7.9 | Opt-in event-time watermarks and trace reclamation | P7.7–8 |
| P7.10 | Cross-feature recovery, performance, documentation and release gates | All steps |

Land the checkpoint, validation, EXPLAIN and test changes with each operator. Keep unfinished targets behind explicit planning errors. Do not enable view creation for a new shape until seed, update, snapshot, checkpoint, replay and DROP all work.

- **Representation.** Keep the acyclic `PlanGraph`, synchronous pipeline traits, Arrow 60, sqlparser 0.64 and Format v1. Preserve PAX data types and the shared `FDBB` and `FDBR` codecs, including `.run`, `.spine`, `.clog` and `.vclog`. New circuit tags and proposed watermark metadata use the existing v1 structures described below. No migration paths, runtime dependency or §14 tuning project.
- **Execution.** Carry selections in a borrowed `BatchView` only within one synchronous call. Reuse buffers, scalar operands, validity and weights. Apply Arrow kernels first. Admit dense `ExecBatch`es before retaining or sharing them across iterations, workers, probes, state, replay or publication. Preserve nonzero signed weights and logical lengths, including zero-column batches. Count payload copies by reason and test each custom typed kernel against a reference.
- **Bounds.** Share the caller's `MemoryManager`, query account, spill namespace and cancellation token. Reserve key bytes, masks, scratch, run heads, retained Arrow backing and merge/output workspace before allocation. Size chunks by rows, bytes and available reservation. Protect drain workspace, split or spill on pressure and return `MemoryLimitExceeded` on an unfundable singleton. Keep the original state usable on refusal. Release reservations and temporary files on error, early stop, stream drop and shutdown.
- **Publication.** Route stateful additions through `CircuitCommitMode::ExactFallback`. Stage all reads, consolidation, checked arithmetic, spill, compaction, output and retirement capacity before WAL submission. `DbspCircuit::apply_prepared` installs the entire prepared step once. Stage 3 performs no fallible work, allocation or file I/O for the view. Retire old resources outside publication locks. Publish only the consolidated outer change to downstream views and readers.

## P7.1 — Bind fixed durations and implement checked timestamp arithmetic

**Files** — `src/sql/binder/{expr,aggregate,hir,budget}.rs`, `src/sql/{types,expr}.rs`, `src/sql/ir/{mod,lower}.rs`, `src/exec/vec_expr/{mod,binary,scalar}.rs` and `src/dbsp/circuit/checkpoint.rs`.

1. Parse `ast::Expr::Interval` in one shared helper for ordinary expressions, grouped expressions and frame offsets. Proposed literal grammar accepts a signed decimal quantity and a singular or plural fixed unit from microseconds through days, including milliseconds, seconds, minutes and hours. Support the parser's equivalent single-field qualifier. Scale exactly in checked integer arithmetic, with a final checked `i64` conversion. Reject fractional microseconds, calendar months/years, ambiguous fields, dynamic interval text and overflow at bind time. A day is exactly 86,400 seconds.
2. Keep duration identity through binder-level expression typing and operator selection. For example, bind dedicated `BinaryOp` variants for timestamp addition, timestamp minus duration and timestamp difference, while tracking whether an expression is a duration rather than an ordinary `BIGINT`. Support unary `-INTERVAL ...` (which `sqlparser` parses as `UnaryOp::Minus(Expr::Interval)`), `duration ± duration`, `ts ± duration` / `duration + ts` → `Timestamp`, `ts1 - ts2` → duration, duration comparisons (against durations or `BIGINT` microseconds once exposed) and `CASE`/`COALESCE` unifying durations with `NULL` (or `BIGINT` once exposed). Lower duration values to `Int64` microseconds at the execution boundary and expose standalone output columns (including across CTE/subquery/view boundaries) as plain `BIGINT` microseconds. Preserve existing numeric rules, reject arbitrary `Timestamp + BIGINT` and `Timestamp + Timestamp`, keep existing eager `BETWEEN` evaluation semantics intact (which P7.6 and P7.9 account for) and leave `INTERVAL` unavailable as a PAX column type.
3. Update inference, branch coercion, bound/MIR conversions, literal folding, expression walks, formatting, runtime properties, parameter checks and canonical layout encoding. Preserve the distinction between a duration literal and an ordinary integer through folding until temporal predicate recognition. Retain the checked operation for execution on active lanes. Bind ambiguous parameters through explicit casts.
4. Implement one scalar reference with checked add/subtract and matching `SqlExec` overflow errors. Subtract directly so `i64::MIN` never needs unary negation. In `VecExpr`, reuse Arrow timestamp buffers as microsecond operands, preserve offsets and nulls, and use checked Arrow arithmetic where equivalent. Mark the operations fallible. Guard inactive rows and pairwise NULLs before any fallible conversion. Verify scalar/array permutations and the dynamic fallback.

**Gate** — Cover the three §13.1 literals, negative and fractional values, both integer limits, pre-epoch values, typed NULLs and selected-out overflow in `AND`, `OR`, `CASE` and `COALESCE`. Compare point, prepared, DML, vector, CDC predicate and materialized view results. Check that the selected Arrow path runs and unchanged payload buffers survive. A failed synchronous view expression must abort before commit.

## P7.2 — Add bounded range and predecessor seeks

**Files** — [merge](../../src/exec/spill/merge/mod.rs) and `merge/{cursor,consolidate}.rs`, `run_file/{index,reader,writer}.rs`, `spine/{mod,snapshot,probe,run}.rs`, [key encoding](../../src/index/key.rs) and `src/exec/keys.rs`.

1. Add `seek_range(lo, hi)` to `MergeCursor` with inclusive low and optional exclusive high. Add a pre-positioned constructor using `new_bounded`, plus `SpineSnapshot` iterators and `ColumnarSpine` convenience methods. Existing `positive_range_iter` selects by multiplicity position. Keep that API separate. Initialize at the lower fence without reading block zero first. Replace the charged upper bound transactionally and clear pending merge groups, split pieces and heap state on repositioning.
2. Filter runs by intersection, binary search in-memory keys and use `RunFileReader::seek_block` for the first candidate disk block. Require `FullFences` or `Paged` for temporal runs. `CompactSampled` can lack exact fences, so select paged locations at seal or rebuild them from the verified index before relying on logarithmic seeks. Stop before decoding a block whose minimum reaches `hi`. Check row bounds on slices as well as refill. Apply a Bloom filter only for an exact, descriptor-compatible prefix. A missing lower endpoint cannot rule out the interval.
3. Define a shared encoder for `prefix || ordered_time || full_row_tie`. Keep join equality normalization and window partition ordering separate. Use `JoinLayout` or `OrderedPrefix` and existing sort encoders. Given the prefix through timestamp `x`, use that prefix for `>= x` and `< x` fences, and its `prefix_successor` for `> x` and `<= x` fences. Cap at the partition/non-NULL domain end. Handle no successor, extreme timestamps, empty prefixes and reversed sort direction explicitly. Encode each bound once per probe range, outside run and block loops.
4. Implement `seek_le` as a predecessor within a specified prefix, inclusive of all ties at the target timestamp. Internally find the last full key below the exclusive upper fence. Binary search block minima for the last possible block, then keys within it. Merge candidates in reverse key order with a bounded head per run. Sum all pieces of the same full key across blocks and levels in checked wide arithmetic before testing presence. Skip cancelled keys and stop at the prefix floor. For integrated relations select the greatest surviving positive key. Raw sorted inputs preserve duplicates. Provide a forward helper for the next **distinct live timestamp**.
5. Keep the single-memory-run slice path for unsplit runs, and the existing consolidated path for signed ranges. Support keyed and payload-only consumers. Charge reverse reads, paged index scratch, retained winners and parked blocks. Poll cancellation during long runs of cancelled keys. Target `O(log B)` positioning per indexed run, plus merge, matching blocks and any cancelled candidates actually traversed.

**Gate** — Compare with a full consolidated scan sliced by an independent comparator. Exercise empty and disjoint intervals, all endpoint combinations, duplicate timestamp groups spanning blocks, split weights, cancelled nearest predecessor, adjacent prefixes, binary keys containing zero and `0xff`, Bloom on/off, mixed RAM/disk levels, compaction and checkpoint restore. Force paged fences and FD eviction. Use `blocks_decoded()` to prove that a narrow lookup skips distant blocks. Test failed reseeks, corrupt fences and cancellation for clean release.

## P7.3 — Bind recursion and keep the logical graph acyclic

**Files** — `src/sql/binder/{query,scope,hir,budget,aggregate}.rs`, `src/sql/ir/{mod,lower,lower/work,inline,validate}.rs`, `src/sql/opt/` and `src/sql/views.rs`.

1. Replace the unconditional `with.recursive` error in `bind_query_ctx_inner`. Keep ordinary definitions in a recursive WITH list working. Resolve through `BinderCtx` scopes and normalized identifiers, respecting shadowing and aliases. Reserve names so a self or forward reference cannot accidentally bind a catalog table. Distinguish references by `CteId`. Never infer recursion by searching SQL text.
2. For a recursive definition require a top-level `anchor UNION [ALL] step`. Because an ordinary non-recursive CTE inside `WITH RECURSIVE` can itself contain a top-level `UNION` (for example with `GROUP BY`, `LIMIT`, or branch widening), do not apply recursive-only type freezing or feedback-path restrictions until the step actually binds a self reference to that CTE. When recursive, bind the anchor without self visibility, validate any column list, then expose its schema through a temporary self binding only while binding the step. Freeze column types from the anchor, allow lossless coercion of the step to that schema and require explicit casts for ambiguous or widening anchors. Use conservative nullability for feedback. Validate arity and names, restore scope on errors and register the completed CTE for subsequent consumers.
3. Proposed recursive subset supports one positive self reference in the step, with projections, filters and inner/cross joins against independent relations. Ordinary nonrecursive subplans retain their supported operators. Reject mutual recursion, self in the anchor, multiple self references, correlated feedback, negation, outer/semi/anti joins (including decorrelated `IN`/`EXISTS` subqueries on the feedback path), `DISTINCT`, `UNION [ALL]`, aggregation, windows, ordering and limits on the feedback path. The semi-naive recurrence below depends on a step linear in its frontier. Give a specific `SqlPlan` error for an invalid shape and `ViewNotIncremental` for a valid batch plan outside the view contract.
4. Represent recursive definitions and self sources explicitly in HIR. Split recursive handling from the ordinary set-operation rewrite in `lower_set_expr`. Schedule anchor, step and recursive combine in `lower/work.rs`. Mint fresh columns for the self leaf and result, coerce both branches and use the existing alias projection for each use of the result.

```rust
// New RelNode variants. Keep the owner ID explicit for validation and cloning.
RecursiveCte {
    cte_id: CteId,
    base: NodeId,
    step: NodeId,
    distinct: bool,
    output_cols: Vec<ColId>,
},
RecursiveSelfRef { cte_id: CteId, cols: Vec<ColId> },
```

5. The owner's only children are `base` and `step`. The leaf has none. Extend child replacement, compaction, schema/ref-count walks, expression collection, cloning and `EXPLAIN LOGICAL`. Remap owner IDs as well as node/column IDs when inlining another view. Validate that each self leaf belongs to exactly one matching step and cannot be reached through its anchor or an outside consumer. Include the active owner in scope-walk memoization. Retain the existing SSA, disjoint join schema, acyclicity and post-decorrelation checks.
6. Treat recursion as an optimizer boundary. Optimize independent subplans and legal operations inside the step. Preserve all feedback columns, including unprojected columns used for set identity or termination. Keep predicates, limit hints, join reordering and CTE sharing within valid scopes. Preserve a legal empty step after simplification by replacing the owner with its correctly typed, possibly distinct anchor. Give `compute_meta` conservative finite estimates, full-row uniqueness only under `UNION`, and stateful DBSP classification with child restrictions propagated.
7. Mark which step nodes depend on self. The maximal independent children are inputs captured from the outer plan. Use this same split in both lowerers so the self-dependent region never executes as ordinary outer nodes. Keep table, view, schema and index stamps from both branches, even for references a later optimization removes where dependency tracking requires them.

**Gate** — Replace the temporary rejection in [sql_optimizer_tests.rs](../../tests/sql_optimizer_tests.rs) with the exact rows `1,2,3` and distinct invalid definitions. Add malformed-IR tests for escaped self leaves, mismatched types, shared dependent subtrees and actual cycles. Compare optimized and `decorrelate_only` results, including repeated use of one CTE, nested shadowing, two independently inlined recursive views and projection onto a strict subset of the recursive key.

## P7.4 — Execute semi-naive batch recursion

**Files** — [planner](../../src/sql/planner.rs), `src/exec/pipeline/{plan,spool,scheduler/mod}.rs`, new `src/exec/pipeline/recursive.rs`, `src/exec/spill/spine/` and `src/error.rs`.

1. Lower to an iteration driver with an anchor plan, a reusable step template and an execution-local frontier source. Schedule the driver as a breaker on the coordinator through `RuntimeState::run_upstream_stage`. The driver invokes ordinary pipelines using the current `ExecContext`. Keep nested work inline when needed to avoid waiting on the same worker pool from within a worker. Never open a new SQL session, transaction or worker pool per round.
2. Materialize independent shared inputs once for the statement. Pass sealed spools into the step as read-only inputs. Create fresh local readers, joins, sinks and spools for the current frontier. Update `PipelinePlan::validate`, producer counts, `StageConsumes`, `RequiredProducers`, lazy limit discovery and physical EXPLAIN. Validate outer and nested namespaces separately. Each ordinary producer has exactly one writer.
3. Use this round contract, with `B` the anchor, `E` the captured side inputs and `T` the compiled step. A round ends only after all workers and spill merges have finished.

```text
candidates = B
seen = empty FullRow spine for UNION only
while true
    if UNION
        frontier = distinct(candidates) minus keys present in seen
    else
        frontier = candidates with all multiplicities
    if frontier is logically empty
        finish
    enforce the round budget
    if UNION
        insert frontier once into seen
    append frontier to the result
    candidates = T(frontier, E)
```

4. Deduplicate the anchor and duplicates within a round before probing the immutable previous `seen` snapshot. Use full-row equality with NULLs equal, canonical float bits and all original columns. Use batched anti-probes or a sorted merge when appropriate. For bags, keep every copy and skip the seen index. At ordinary OLAP boundaries preserve logical multiplicity, expanding any internal weights in bounded chunks. Reuse the final seen relation or an already admitted result spool when possible. Share one completed result for repeated references.
5. Keep data depth off the Rust call stack. Proposed safety policy is a common limit of 10,000 nonempty frontiers per evaluation, including the anchor, with a test override. Permit the final empty check at the limit. On excess return a named recursion-limit error with the CTE and count. Never truncate a result or depend on an outer `LIMIT` for termination. An unused branch or `LIMIT 0` can skip the driver. Poll cancellation before each round and during probe, spill and drain. Drop spent frontiers promptly and release the original snapshot through existing stream guards.

**Gate** — Test empty anchors, one round, long chains, diamonds, self loops, cycles, duplicate/NULL rows, bounded bag recursion, a nonterminating bag with a small test limit and a distinct query generating endlessly new values. Compare single/multi-worker, RAM/spill, repeated prepared executions and stream cancellation. Verify a concurrent writer cannot change the side inputs between rounds.

## P7.5 — Maintain a nested DBSP fixed point

**Files** — New `src/dbsp/ops/fixed_point.rs`, `src/dbsp/ops/mod.rs`, `src/dbsp/circuit/{validate,lower,mod,checkpoint}.rs`, `src/dbsp/{checkpoint,retire,view}.rs` and `src/db/{views,view_recovery}.rs`.

1. Add `CircuitOp::FixedPoint`, `FixedPointOp` and its prepared step. Lower the self-dependent region into an incremental inner circuit. Anchor and independent side inputs arrive as ordinary outer streams, including once-only `Values` during bootstrap. Register all inputs in `for_each_op_input_stream` and keep shared snapshots through the final consumer. Preserve one projected seed scan per table, even when it feeds several roles.
2. Distinguish outer commit `t` from inner round `i`. At each cut, define `C₀ = B`, `Cᵢ₊₁ = T(Fᵢ, E)`. For sets, `Fᵢ` contains one copy of each positive candidate absent from `F₀ … Fᵢ₋₁`. For bags, `Fᵢ = Cᵢ`. The visible result is the sum of all frontiers. Store integrated side inputs, round candidates with their support counts, frontiers and the inner join inputs needed to compute signed changes. Use a fixed set of spillable spines keyed by `(round, key, full_row)` where appropriate. Store round as an internal existing integer column. Avoid one permanent operator, file or manifest slot per iteration.
3. Begin with the consolidated anchor and side changes. Stage new side snapshots once per outer step. For each round update the old candidate relation with the inner delta. Under `UNION ALL` propagate its signed change directly. Under `UNION` threshold the new counts and exclude earlier **new** frontiers. A changed exclusion can admit a previously suppressed candidate even if its own count is unchanged. Revisit such keys. Retain suppressed counts or rederive them from that round's exact inputs. A moved first discovery retracts at its old depth and inserts at its new depth.
4. Feed `ΔFᵢ = Fᵢ(new) − Fᵢ(old)` to the next inner step. For a join against a changing side `E`, compute `ΔFᵢ ⋈ E_old + Fᵢ_old ⋈ ΔE + ΔFᵢ ⋈ ΔE`, then apply the remaining operators with their corresponding old state. This includes new edges out of unchanged reachable vertices. Track side changes once per affected round without integrating them repeatedly. Consolidate cancelling rows before fallible work.
5. Stop when the new frontier is empty and the old suffix has been retracted, including its inner state. Under `UNION`, the last nonempty frontier `F_k` produces suppressed candidates at round `k + 1` (where `F_{k+1} = ∅` but `C_{k+1}` is nonempty); track the maximum stored candidate/inner-state round (`k + 1`) so shrinkage does not stop early when `F_{k+1}(old)` and `F_{k+1}(new)` are both empty and leave stale suppressed counts behind. During shrinkage a vanished frontier can invalidate many subsequent old rounds. During growth keep going beyond the old last round. An empty round **delta** alone never proves convergence. Skip a remaining suffix only with proof that its frontier, exclusions and external inputs are unchanged. Apply the same budget as batch recursion to the new fixed point. An unanchored cycle cannot justify itself because every derivation starts at round zero.
6. Accumulate `Σᵢ ΔFᵢ` with `DeltaConsolidator` using checked wide intermediates. Expose one consolidated output snapshot per outer step. A change in discovery depth alone produces zero net output. Stage all inner state and checked retirement counts together. Discard everything on failure. Persist canonical integrated traces only, including enough information to resume at the next outer commit after restore.
7. Adapt `describe_layout`, which currently indexes `self.ops[i]` for every logical node. Record an explicit logical-to-outer-or-inner operator mapping. Encode owner ordinals, anchor/step wiring, captured inputs, set/bag mode, round layout and nested state roles deterministically. Assign stable `SlotRole` tags and use a checked ordinal per static inner trace. Extend `StateSlots`, slot decoding, restore validation, statistics, flush and EXPLAIN. Keep process-local IDs, costs, provisional rounds and temporary runs out of the layout.

**Gate** — Differentially check every commit against an independent reachability or path-count model and full SQL. Vary insertion order, duplicate supports, removal of a bridge into a cycle, movement between depths, simultaneous anchor/side changes, self joins, rollback and reconnection. Check signed output as well as the result, including zero-change progress. Force spill and cancel mid-round. After restore, delete the only live support for a previously cyclic component. Fail the gate if the result survives through stale counts or replay needs a seed scan on a covered suffix.

## P7.6 — Recognize temporal joins and execute sorted probes

**Files** — `src/sql/binder/{query,hir}.rs`, `src/sql/ir/`, `src/sql/opt/{mod,rewrite,decorrelate,join_order,stats,access_path}.rs`, `src/sql/planner.rs`, `src/exec/{keys,join_core}.rs`, `src/exec/pipeline/plan.rs` and new `src/exec/pipeline/join/temporal.rs`.

### SQL and logical contract

1. Use sqlparser's `JoinOperator::AsOf { match_condition, constraint }`, which parses `ASOF JOIN … MATCH_CONDITION (l.ts >= r.ts) ON …`. Bind the match condition separately from the equi-keys in the combined scope. Accept the equivalent reversed inequality. Allow an empty key prefix for a global timeline (both omitted `ON`, which `sqlparser` parses as `JoinConstraint::None`, and `ON TRUE`). Reject ambiguous sides, forward/nearest matches, subqueries and arbitrary additional ASOF filters until their winner semantics are specified.
2. **Proposed ASOF semantics.** Preserve each left occurrence. Choose one right row with the greatest non-NULL timestamp at or before the left time under the same equality prefix. Break ties by greatest canonical full right row in bound column order. Identical positive copies count as one choice. With no candidate, including a NULL left time, emit a NULL-padded right side. Mark right columns nullable in the binder and IR. Preserve ordinary versus null-safe key comparison. Keep all tie columns through pruning and across restore, excluding implicit system columns. A projection change must never select a different winner.
3. Extend the existing shared `JoinKind` with `Asof` and `RelNode::Join` with `range_pred: Option<RangeJoinPred>`. Store the two time expressions, a band or predecessor mode, signed lower and upper offsets and endpoint inclusivity for bands. Keep `JoinEqKey::null_safe`, `mark_col` and ordered residuals. Specify normalized bands as `l.ts + a ≤ r.ts ≤ l.ts + b` with individual strictness flags. A reverse probe searches `r.ts − b ≤ l.ts ≤ r.ts − a` with swapped flags. Use wide arithmetic for inverse bounds, including the extreme negative offset.
4. Bind ASOF directly. For ordinary inner joins, recognize a positive `BETWEEN` or a compatible pair of inequalities over opposite-side timestamps and constant offsets, including flipped operands, zero offsets, asymmetric bounds and optional equi-keys. Retain the original predicate as a recheck until equivalence is proven. Preserve unsupported ranges, dynamic offsets, arbitrary expressions and other existing join kinds on their ordinary plans. Do not assign predecessor semantics to a plain inequality join.
5. Extract bands before join reordering can split the predicate, including safe conjuncts moved into the join by pushdown. Preserve source expression order. Prevent reordering through ASOF and recognized bands, right-side filter pushdown through winner selection, outer-to-inner simplification of ASOF and accidental INLJ selection. Extend all constructors, scope walks, remapping, demand propagation, metadata, explainers and layout encoding. Estimate one output per left occurrence for ASOF. Keep estimates conservative for bands. Leave ordinary band joins unextracted in the reference plan.

### Error preservation and batch execution

- Range pruning must be a superset of every pair that could match **or raise an observable error**. Use widened math only to compute search fences. When a left offset could overflow, route that row to the original ordered predicate against the applicable equality group. Reverse probes must include those exceptional left-time slices as well. Deduplicate overlapping ranges. Never eagerly evaluate a bound on an empty join or bypass an earlier guard. If safety cannot be established, retain the original join path. An always-empty mathematical range still needs this check.
- Before hash/NLJ selection in `PhysicalLowerer::lower_join`, lower the temporal path to a sorted right build and a probing stage. Add descriptors, execution-local state, producer validation, required-stage discovery and queue/workspace sizing to `PipelinePlan`. Build admitted sorted Arrow runs with shared key encoding and spill through `SpillManager`. Keep OLAP bag multiplicities, including exact duplicates. Use bounded fan-in and the P7.2 cursors across RAM and disk.
- Evaluate keys on active rows, group compatible probe bounds, and reuse cursor positions within a batch. For bands, stream all matches, recheck SQL predicates on bounded tiles and gather only demanded rows and columns. For ASOF, use `seek_le` with the equality and non-NULL time lower fence. Emit one choice per left occurrence or null-pad it. Respect serial DML ordering, cancellation, lazy streaming, downstream limits and the existing output queue. No per-pair row materialization.
- Expose the chosen build/probe direction, key prefix, normalized bound flags, rechecks, tie rule and fallback reason in the appropriate logical and physical EXPLAIN output.

**Gate** — Compare bands with ordinary hash/residual or nested-loop evaluation and ASOF with an independent all-pairs winner selection. Include same-time ties with different unprojected columns, composite and null-safe keys, no keys, NULLs, extreme timestamps, false guards, empty inputs, mixed numeric keys, duplicate rows and wide payloads. Repeat in RAM, forced spill, prepared and streaming modes. Prove a one-row seek in a large timeline avoids a full prefix scan.

## P7.7 — Apply signed temporal join changes

**Files** — [DBSP joins](../../src/dbsp/ops/join.rs), new `src/dbsp/ops/temporal.rs`, `src/dbsp/ops/mod.rs`, `src/dbsp/circuit/{validate,lower,mod,checkpoint}.rs`.

1. Reuse `JoinKeySpec` resolution, tile admission, Arrow gathers and wide consolidation. Give each side a `ColumnarSpine` with `SpineKeySpec::External` and the P7.2 full key, even with no equality prefix. Stage both deltas and hold immutable old and prepared-new snapshots for the whole step. Include the temporal layout and tie policy in checkpoint identity. Wire the operators into preparation, retirement, stats, flush, cancellation and EXPLAIN.
2. **Band.** Extend the existing `emit_bilinear` decomposition. Range-probe `ΔL` into `R_old` and `ΔR` into `L_new` using the inverse bounds. Together they compute `ΔL ⋈ R_old + L_old ⋈ ΔR + ΔL ⋈ ΔR` exactly once. Restore logical left/right column order and multiply signed weights in checked wide arithmetic. When both sides change, consolidate complete candidate pairs before fallible residuals and lossy projection. Recheck and emit only qualifying net changes.
3. **ASOF.** Winner selection is nonlinear. Ignore `ΔR` rows with `r.ts IS NULL` or a `NULL` non-null-safe equality key before computing spans (they can never win `l.ts >= r.ts` and must not seek into `TAG_NULL`). For each remaining changed right `(key, s)` compare the old and new winner at that time. A change can affect left times starting at `s` up to the next surviving right timestamp. For a batch of mutations, cover the union of the old and new half-open spans `[s, next_s)`, ending at the prefix limit if needed. Include inserts, deletions, winner replacement at one time, timestamp moves and key moves. Sort and merge spans in bounded storage.
4. Add left rows touched by `ΔL` to the affected rows from those spans in both snapshots. Deduplicate by full left identity while preserving separate old and new multiplicities. For each affected row `l`, emit `−w_old(l) × (l, winner_old)` and `+w_new(l) × (l, winner_new)` with the appropriate NULL padding. Skip absent and unchanged contributions. Multiplicity of the winning right row only controls presence. Resolve each side against its own snapshot and consolidate once, including simultaneous updates on both sides.
5. Keep temporary spans and affected rows spillable. A new latest quote may change an arbitrarily large suffix. Stream the suffix and its output through bounded batches. Do not allocate a row vector for an entire key or rescan unrelated partitions.

**Gate** — Test intermediate and newest quote insertion/removal, last-match deletion, ties becoming visible, duplicate count crossing zero, left weight changes, both inputs changing in one transaction, overlapping spans and a self join. Check cancellation of transient erroring pairs and the exact signed delta before and after projection. Use counters to assert that a one-quote edit bounded by two unchanged quotes touches only the appropriate left span. Repeat after compaction and reopen.

## P7.8 — Evaluate rolling RANGE frames and replay only affected outputs

**Files** — [window binder](../../src/sql/binder/window.rs), `src/sql/binder/hir.rs`, `src/sql/ir/{mod,lower,validate}.rs`, `src/exec/pipeline/window/{mod,sink,partition,ram_eval,stream_eval,frame}.rs`, [SpineWindowOp](../../src/dbsp/ops/window.rs) and `src/dbsp/circuit/{validate,lower,checkpoint}.rs`.

1. Extend `WindowFrameSpec` on each `MirWindowExpr`, the existing equivalent of §13.3's window frame. Use a typed offset for integral distance or duration in microseconds. Require one ordered expression for offset RANGE. Support timestamp keys with constant interval offsets and integral keys with nonnegative integral distances. Reject negative, NULL, nonconstant and mismatched offsets, multiple order keys and unsupported key types. Bind both ordinary and post-aggregate forms. Keep ROWS, default RANGE and unbounded peer behavior intact.
2. Replace the blanket errors in `bind_window_frame`, `validate_window_funcs` and `validate_dbsp_plan` with the same checks. Remove the special string-based error translation for supported forms. Thread order types through validation, frame display and checkpoint tags. Ensure no bounded frame reaches the current wildcard cases in RAM evaluation that substitute partition endpoints.
3. Normalize offsets in sort order. For an ascending frame with `P` preceding and `Q` following, each center `c` covers `[c − P, c + Q]`. Reverse the value direction for DESC. Use `i128`-widened bounds (covering `Int32`, `Int64`, `UInt64` and `Timestamp`) and intersect with the key domain. Include complete peer groups at both ends. A NULL center with finite bounds sees its NULL peers only. Respect NULL placement, legal always-empty frames (such as `2 PRECEDING AND 5 PRECEDING`) and unbounded endpoints. Never include full-row tie bytes in peer equality.
4. Implement one advancing low/high cursor pair per distinct bounded frame over the sorted partition. Advance by peer group and share endpoints among functions. In RAM use typed arrays. In spill replay use independent forward readers over `WindowPartition` runs, preserving peers across block boundaries. Add entering and retract leaving rows once. Use wide integer and exact retractable float accumulators for COUNT/SUM/AVG, monotone queues of positions with spillable pages for MIN/MAX and endpoint reads for FIRST/LAST. Use a deterministic full-row tie order for order-sensitive rolling functions in both engines — adding the full-row tiebreaker to OLAP RAM (`ram_eval.rs`) and spill (`stream_eval.rs`) window sorts where needed, while checking parity with existing non-rolling window tests. Rank and offset functions retain their existing frame-independent semantics. Bound work to `O(N)` per frame after sorting, including large peers and windows wider than RAM.
5. For incremental replay derive the **inverse** interval. A change at `t` affects output centers in `[t − Q, t + P]`. Scan both old and new inputs for those centers. To evaluate an affected interval `[lo, hi]` fetch context `[lo − P, hi + Q]` but finalize and diff only centers in `[lo, hi]`. Use the same signed-offset algebra for other legal bounds and DESC, handling always-empty frames without constructing inverted `[lo, hi]` ranges. Always include the changed center itself, even when the frame excludes the current row. Merge overlapping affected intervals per partition before emitting, and include deleted centers, inserted peers, changed weights and both sides of moves. Consolidate `new − old` in bounded storage.
6. `lower.rs` groups functions by partition and ordering, so one node may contain different frames. Union affected centers and include enough context for every function. Use existing whole-partition replay for groups with unbounded influence, ranking or other nonlocal dependencies. Preserve bounded replay for eligible groups. Avoid evaluating fallible outputs on context-only rows. Reuse the shared evaluator, with charged positive multiplicity expansion when required.

**Gate** — Replace the numeric-range rejection fixtures in [window unit tests](../../src/exec/pipeline/window/tests.rs) and [DBSP tests](../../tests/dbsp_circuit_tests.rs) with successes plus genuine invalid bounds. Compare to a brute-force per-center evaluator in both directions. Include zero-width and asymmetric windows, sparse dates, NULLs, repeated timestamps straddling spill blocks, multiple frames, huge peers, long byte views, signed zeros, NaNs, cancellation and exact retractions. Count cursor advances and bounded replay rows to detect per-row rescans and accidental whole-partition replay.

## P7.9 — Reclaim temporal state behind a durable event-time guarantee

**Files** — `src/exec/spill/spine/{mod,run,compact,snapshot,checkpoint}.rs`, `src/dbsp/ops/`, `src/dbsp/view.rs`, `src/db/{mod,catalog,txn,views,view_checkpoint,view_recovery}.rs`, `src/page/meta.rs` and `src/bin/pax-inspect.rs`. Review [storage layouts](../../docs/STORAGE_FORMAT.md) and [CDC](../../docs/CDC.md) before the persistence work.

### Establish a safe frontier

The spec defines `retain_since(min_ts)` but leaves the source of the watermark open. A timestamp observed in one row gives no guarantee about the next commit. Neither a CDC acknowledgement, the 6D retention clock, MVCC visibility nor the view's applied commit number supplies that guarantee.

**Proposed policy.** Leave reclamation disabled unless the caller explicitly advances a monotone event-time floor `F` in microseconds via `Database::advance_view_event_time(name, F)`. Expose the active floor, effective commit cut and reclamation progress for inspection. Advancing the floor promises that future commits cannot insert, change or remove source rows with event time below `F`. Enforce that promise at the database boundary. This opt-in affects all writers to the bound source columns while the view exists. Document that consequence before exposing the API.

1. Certify the lineage of each prunable trace back to direct, non-nullable base timestamp columns through deterministic, row-local operations. Start with one common floor for both sides of a temporal join or one window input. Require proof that discarded rows cannot cause a future error, including checked offsets. For example, certify a trailing band `r.ts >= l.ts - P AND r.ts <= l.ts` with `F >= i64::MIN + P` and exceptional old left rows (`l.ts < i64::MIN + P`) retained, while declining an eager two-sided `BETWEEN` with `+ Q` (where a future `l.ts = i64::MAX` could overflow `l.ts + Q` against a discarded right row). Decline unsafe advances explicitly. Unknown lineage, nonlocal frames, recursive inputs and changes from an unbounded upstream join retain full state. The queries remain usable without GC.
2. Persist a sorted map by immutable `ViewId` in `CatalogData`, separate from `CdcConfig` and the view definition used for output fingerprints. Each entry contains `F`, the effective published head `H` and the validated source table/column bindings. Extend all v1 catalog image builders, decoding, validation, preflight size checks, DROP cleanup and inspection. Reject malformed IDs, wrong types, duplicates, regressing floors and impossible cuts. Use the existing catalog page WAL image. Keep the WAL record set and log/block encodings unchanged.
3. Serialize the advance with `checkpoint_gate.read() → commit_ddl_gate.write() → catalog_persist_lock`. Revalidate identity and dependencies, drain earlier commits and capture `H`. Preflight before logging. Once the image is queued, enforce the new floor even on an ambiguous install/sync failure. Allow reclamation only after the floor is durable. Release the gates before expensive work. Remove the entry in the same logged image as view DROP and preserve conservative enforcement until the drop is durable. Never transfer it to a recreated name.
4. Under the existing commit gate in [TxnState](../../src/db/txn.rs), validate watched inputs against all applicable live floors before preparing views or submitting `TxnCommit`. Run the check on the consolidated per-table delta in `prepare_commit_deltas` before the `has_sync_views_for` (`view_deltas`) filter so `Async`-only watermarked views enforce floors identically to `Sync` views (checking post-consolidation lets self-cancelling writes and no-op updates within one transaction pass cleanly). Check both signs, including DELETE and the old and new sides of UPDATE, for SQL and Rust writers. Reject late writes atomically with a specific error. Equality at `F` is allowed. A transaction that skipped recording before enrollment still goes through `CdcConsumerRaced`. Reuse 6D's already captured inputs. Leave unwatched DELETE, buffering and WAL projection untouched.
5. Apply the new reclamation rule only to a circuit complete through `H`. Lagging async workers, private replay and output repair continue processing earlier commits against their original state. A newer durable floor may supersede a pending one. Wait for its own cut before using it. On reseed compute the full result first, then prune the internal traces. Reclaiming state emits no view delta and advances no commit, reader, checkpoint or retention position.

### Derive a separate cutoff for each trace

Use widened time arithmetic, retain equality conservatively and intersect with the representable domain. For a common floor `F` and ascending order, the earliest **retained** times are as follows.

| Operator | Left or window input | Right input | Reason |
| --- | --- | --- | --- |
| Band `r ∈ [l − P, l + Q]` | `F − Q` | `F − P` | A future change on either side can still match older rows on the other. |
| ASOF `r ≤ l` | `F` | `F` plus the last live winner strictly before `F` per equality key | A new left row may predate the first retained right row. A deletion at `F` may reveal the predecessor. |
| Rolling `[c − P, c + Q]` | `F − Q − P` | — | A change at `F` can affect a center as early as `F − Q`, which needs its preceding context. |

These formulas assume nonnegative `P` and `Q`. Always clamp every trace cutoff to `≤ F` (`min(F, ...)`) so shifted bands or frames (such as `r ∈ [l + 1m, l + 3m]`) never prune legally inserted `ts = F` rows whose subsequent deletion would leave negative spine weights. For multiple frames derive the earliest center affected by any frame or a change to the row itself, then retain all frames' context for that center. For example, with several preceding/following frames the safe cutoff is `F − max(Q) − max(P)`, even when the two maxima come from different frames. Normalize DESC to event-time bounds before applying a cutoff. Retain the ASOF predecessor across future compactions until superseded by a later frozen winner (including the `NULL` equality group under `IS NOT DISTINCT FROM`). Never prune the canonical result spine, historical base rows, CDC logs or another operator's required state by this rule.

### Prepare and publish reclamation

1. Implement `ColumnarSpine::retain_since` as a prepared replacement over temporal state. A last key ordered by `(symbol, ts, row)` cannot prove a global time maximum. A block ending at `(B, 1)` can contain `(A, 100)`. Use the last time fence only within a proven single prefix in ascending order, or use a separately tracked conservative maximum event time. Derive and charge run/block summaries while writing or compacting. Treat unknown bounds on restored files as live until verified, without changing `FDBR` or scanning all data on open.
2. Meet the §13.3 constant-time fast path **per proven expired unit**. Compare its certified bound and skip the entire run/block without decoding payload. Track eligible units in time order where possible. Mixed blocks need filtering and immutable files need a bounded rewrite to release their physical bytes. Account for discovery, rewriting, detached readers and unlinking separately. A whole multi-key spine cannot be physically reclaimed in constant time from its final lexicographic key alone.
3. For each expired identity remove all signed contributions consistently across runs. Consolidate before choosing frozen ASOF winners. Avoid exposing a stale positive row by dropping only its cancellation. Build replacement runs off the commit path from a pinned cut, then recheck view identity, input generation and floor under circuit serialization. Discard or retry stale work. Use bounded maintenance batches and retry under continuous writes, with a serialized preparation path if optimistic installs starve.
4. Swap immutable run lists, bump the changed spine's `content_version` so the next checkpoint exports the pruned state, and honor all reader and manifest leases. Keep old files available through durable manifest replacement. Schedule maintenance on advance, async catch-up and idle checkpoint passes so reclaim does not require more input. A failed rewrite leaves the old trace valid for retry.

**Gate** — Advance floors repeatedly with several keys, out-of-order permitted arrivals, corrections exactly at the floor, attempted older inserts/deletes/updates and an in-flight writer. Compare to an unpruned reference at every step. Test mixed-key fences, cancellations across runs, frozen ASOF predecessors, window context, async lag, DROP/recreate, held readers, failed WAL/manifest operations and crashes on both sides of a floor advance. With fixed rates and key count, demonstrate a plateau in live **operator trace** RAM and disk after repeated advances, compaction, checkpoint and lease release. Include a bounded-output query to measure total view bytes separately. A history-preserving result can itself grow indefinitely.

## P7.10 — Verify recovery, composition and resource bounds

### Shared integration work

- **6D capture.** [BoundViewPlan::bind](../../src/sql/views.rs) collects dependencies before simplification. Include recursive step-only tables, both temporal inputs and inlined dependencies. Preserve `retain_dependencies`, registration stamps, schema prefixes after ADD COLUMN, seed pins and coverage floors. Verify automatic enrollment and disabling under `Auto`, shared consumers, failed seed cleanup and `pending_disable`. Unrelated high-churn tables must still generate zero logical deltas.
- **6B recovery.** Include every new operator in `StateSlots`, prepared retirement counts, capture, flush, restore and layout validation. Rebinding the same stored SQL must generate stable slot ordering and layout bytes across statistics, memory budgets and worker counts. Allocate tags explicitly. Reject missing or duplicate slots, malformed ordinals, mismatched key specs, corrupted runs and wrong definitions before installing state. Checkpoint only completed outer commits. Preserve sync dependency publication order and async applied cuts.
- **6C replication.** Keep one step per commit during enrollment and active durable subscriptions, including disconnected readers. Preserve `checkpoint_ts ≤ output_durable_ts` for active epochs. Repair from the checkpoint and complete base history at original commit identities. Verify zero-change progress, output predicates on both signs, a spilled output larger than RAM, no duplicate durable history and expiry before reseed when a missing suffix cannot be reconstructed. Keep inner rounds and physical GC out of output events.
- **Observability.** Extend logical, physical and DBSP EXPLAIN with recursion ownership and mode, temporal bounds and direction, frame units, trace roles and eligibility for bounded replay. Report applied versus pending floors separately from CDC retention. Extend [scoped test profiles](../../src/exec/profile.rs) with frontier sizes, anti-probes, rederived rows, seeks, decoded/skipped blocks, affected spans, window cursor movement, replayed rows and reclaimed bytes. Record dispatches, reused backing, payload gathers by reason, peak admitted bytes and spill volume. Keep per-row synchronization out of production.

### Test matrix

| Suite | Required evidence |
| --- | --- |
| [SQL query](../../tests/sql_query_tests.rs), [numeric](../../tests/sql_numeric_tests.rs), [optimizer](../../tests/sql_optimizer_tests.rs), [IR probes](../../tests/zz_ir_probe.rs) | Accepted SQL, negative diagnostics, prepared parameter rebinding, plan shape and optimized/reference equivalence. |
| [Vectorized execution](../../tests/vectorized_exec_tests.rs), [differential matrix](../../tests/differential_matrix_tests.rs), [spill](../../tests/spill_tests.rs) and module tests | Independent oracles, sparse selections, buffer identity through the last consumer, one-row batches, skew, paged indexes, forced spill, contention, cleanup and cancellation. |
| [DBSP](../../tests/dbsp_circuit_tests.rs) and [CDC](../../tests/cdc_tests.rs) | Seed plus every signed delta equals the fresh multiset. Include a recursive result joined to a temporal relation, a rolling aggregate over a join, cascaded views, both refresh modes, rollback and a watched table alongside an unwatched one. |
| [View recovery](../../tests/view_recovery_tests.rs), [recovery](../../tests/recovery_tests.rs) and [database hooks](../../src/db/tests.rs) | Crash before and after checkpoint publication, WAL projection, missing output repair, floor durability, repeated reopen, corruption, per-table history loss and isolation of unrelated slots. Apply another retraction after restore to exercise hidden state. |
| [Concurrency](../../tests/concurrency_tests.rs), [pool](../../tests/exec_pool_tests.rs) and [stack safety](../../tests/zz_recursion.rs) | Concurrent commits, query cancellation, watermark changes, async catch-up, checkpoint, DROP and shutdown. Test long data-driven iteration independently of syntactic nesting. No leaked snapshot, worker, grant, spill file or retired reader. |

Use deterministic seeds. Compare unordered results as multisets with exact type, NULL, float-bit and weight equality, ordered results by the declared order. Capture a small reproduction on mismatch. Exercise the same cases with ample memory and tight local budgets, varying batch width, worker count and run boundaries. For complexity checks double the input at fixed selectivity, distinguish sort from replay, and measure blocks visited and rows processed alongside elapsed time. Include a baseline for ordinary CTE, hash join, peer-only RANGE and unsubscribed view workloads.

### Documentation and commands

Update [SQL](../../docs/SQL.md), [SQL internals](../../docs/SQL_INTERNALS.md), [execution](../../docs/EXECUTION.md), [DBSP](../../docs/DBSP_ZSETS.md), [CDC](../../docs/CDC.md), [configuration](../../docs/CONFIGURATION.md), [storage format](../../docs/STORAGE_FORMAT.md), [Rust API](../../docs/RUST_API.md), [errors](../../docs/ERRORS.md) and [operations](../../docs/OPERATIONS.md). Refresh the support matrix, examples and phase status in the spec and README once implemented. Add any removed public names to the [identifier gate](../../tests/docs_tests.rs). Record results, measured limits and deviations in a phase results file.

Run the following during implementation from the repository root. Check disk type and free space first. Substitute another local disk if `/var/tmp` is NFS or tmpfs. Keep fixtures and builds within available resources. Retain the [A6 verification baseline](architecture_review_plan_A6_results.md).

```sh
findmnt -T /var/tmp -o TARGET,FSTYPE,AVAIL
work_dir="$(mktemp -d /var/tmp/fdb-phase7.XXXXXX)"
export TMPDIR="$work_dir" CARGO_TARGET_DIR="$work_dir/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2
ulimit -c 0

cargo test --locked --lib
cargo test --locked --test sql_query_tests --test sql_numeric_tests --test sql_optimizer_tests
cargo test --locked --test vectorized_exec_tests --test differential_matrix_tests --test spill_tests
cargo test --locked --test dbsp_circuit_tests --test cdc_tests --test view_recovery_tests --test recovery_tests
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests --test zz_recursion
cargo test --locked --release --lib db::tests::adversarial
git diff --check
```

**Exit criterion** — All §13 features pass their individual gates and the combined acceptance examples. Supply the actual commands and results, evidence of Arrow reuse and bounded work, verified recovery cuts and a trace-size series across watermark advances. Document any residual limits before marking Phase 7 complete.
