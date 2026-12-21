# Phase G4 part 1 remediation · recursive CTE groups

## Verdict

All six findings of the [audit](AUDIT_REPORT.md) were verified against `5bd8f2b` and fixed in the working tree. The audit itself is unchanged. Each fix has a regression test that fails without it. The patch is ready for review. Nothing was committed or pushed.

| Original | Verified | Invalid | Already resolved | Blocked | Deferred | Newly discovered |
| --- | --- | --- | --- | --- | --- | --- |
| 6 (2 medium, 4 low) | 6 | 0 | 0 | 0 | 0 | 0 |

**Correction to F-01.** The audit says a CTE with several recursive terms (`anchor UNION ALL step1 UNION ALL step2`) was also accepted before this commit. It was not. Built at `e25a016`, `fdb-sql` creates the multi-anchor view and returns its 9 rows. The two-step view fails with `unsupported operator on recursive feedback path: UnionAll`, because the merged step put a `UnionAll` on the feedback path. Only several anchors regressed. Several recursive terms stay batch-only, which matches `DBSP-4` in phase G7 of the [graph plan](../../plans/graph/graph_plan.md). The planner and the circuit now give the same reason for refusing them.

## Requirement compliance

Requirements refer to the [graph plan](../../plans/graph/graph_plan.md). "Fails without fix" means the test was run with only that fix reverted and failed as the finding predicts.

| Requirement | Finding | Fix | Regression evidence | Status |
| --- | --- | --- | --- | --- |
| `REC-1`, `DBSP-4` | F-01 Medium | `PlanGraph::merge_recursive_anchors` gives each member with several anchors one positional `UnionAll` anchor. `BoundViewPlan::bind` calls it, so creation, `EXPLAIN DBSP`, recovery and replication all see the merged graph. `check_single_branch_member` replaces the three copies of the branch check. `compute_meta` marks a member with several recursive terms `BatchOnly`, with the circuit's message. | `multi_anchor_recursive_views_stay_incremental_across_a_checkpoint_and_reopen` creates sync and async views with two `UNION` anchors and one with two `UNION ALL` anchors. It checks them against batch evaluation after changes to every input, checkpoints, changes more, reopens without a reseed and changes again. It expects a two-step view to be refused with the new message. Fails without fix: `recursive CTE reached the circuit with 2 anchors`. | VERIFIED |
| `REC-7`, `REC-5` | F-02 Medium | `tarjan_scc` keeps its own call stack. `find_node_path` is an iterative depth-first search with a visited set, so it walks each node once. | `a_long_with_recursive_reference_chain_binds_on_two_mib` binds 50,000 chained CTEs on a 2 MiB thread. Unit tests run Tarjan over a 200,000-long chain and the path search over a 200,000-deep plan, both on 256 KiB, and the path search over a plan with 2^64 paths through 64 shared nodes. Fails without fix: the three stack tests abort with `stack overflow`, and the shared-node test was still running when killed after 60 s. | VERIFIED |
| `DBSP-6`, view checkpoints | F-03 Low | `node_tag` gives the opening byte of every node's layout in one exhaustive match. `RecursiveOutput` now uses 16. | `every_plan_node_kind_has_its_own_layout_tag` builds one node of every kind and checks that the tags are distinct. Fails without fix: `two plan node kinds share a layout tag`. | VERIFIED |
| `ENG-5` | F-04 Low | `SpoolBuffer::concat` joins sealed spools without copying rows: it shares the batches when all parts are in memory and hold at most one target batch, and otherwise builds a `Chain` that `SpoolSource` reads part by part. The driver builds `R_new` and the next `R_old` with it. Under memory pressure, once `R_old` holds an eighth of the spill trigger in memory, `spill_in_memory_parts` writes those parts to one spilled part. | `growing_r_old_is_not_copied_every_round` runs a 300-round non-linear recursion that scans `R_old` and `R_new` without an index, with 2 KB rows. It wrote 301 spool rows, and 581 under a 1 MiB limit, where the spill path runs. Fails without fix: 45,451 spool rows. | VERIFIED |
| `ENG-5` | F-05 Low | `KeyedLookup` collects the matches of a probe batch and joins them as one right-hand batch per chunk (target batch size or the join byte budget). It gathers rows with Arrow `interleave`, evaluates pushed-down filters once per chunk and charges the bookkeeping. | `many_matches_of_one_key_join_in_chunks` runs the non-linear closure of a 64-node path (2,016 pairs) through `KeyedStateLookupJoin` and expects at most one output batch per probe batch. It saw 123 output batches for 125 probe batches. Fails without fix: 41,664 output batches for 3,907 probe batches. | VERIFIED |
| `ENG-5`, `ENG-4` | F-06 Low | `StepRunner::new` binds only `CapturedOuter` spools, the only ones a hoisted stage can read, and drops its frontier, `R_old` and `R_new` parameters. `StepRunner::run` is the one place that binds per-round spools. | Covered by the existing recursive suites (`graph_sql_tests`, `sql_query_tests`, the recursive unit tests), which exercise hoisted, adaptive and keyed variants. No dedicated test. | FIXED |

## Changes

- `src/sql/ir/mod.rs`: `PlanGraph::merge_recursive_anchors`. `src/sql/views.rs`: calls it after optimization. `src/dbsp/circuit/{validate,lower,checkpoint}.rs`: `check_single_branch_member`. `src/sql/opt/stats.rs`: the classifier rule (F-01).
- `src/sql/binder/query.rs`: iterative `tarjan_scc` and its tests. `src/sql/ir/lower/work.rs`: iterative `find_node_path` and its tests (F-02).
- `src/dbsp/circuit/checkpoint.rs`: `node_tag` and its test (F-03).
- `src/exec/pipeline/spool.rs`: `SealedSpool::Chain`, `SpoolBuffer::{concat, spill_in_memory_parts, in_memory_bytes}`, chain reads in `SpoolSource`. `src/exec/pipeline/recursive.rs`: driver and tests (F-04).
- `src/exec/pipeline/join/keyed.rs`: `GatheredHits` and `GatherJoin` (F-05).
- `src/exec/pipeline/plan.rs`: `StepRunner::new` and `run` (F-06).
- Test-only profile counters: `spool_rows_written`, `keyed_lookup_probe_batches`, `keyed_lookup_output_batches`, `recursive_r_old_spills`.
- Tests: `tests/view_recovery_tests.rs`, `tests/zz_recursion.rs`, and the unit tests above.
- Docs: `DBSP_ZSETS.md` (several anchors are incremental, several recursive terms are not) and `EXECUTION.md` (the `Chain` spool, `R_old` and the lookup).

**Format change.** The layout description that a view checkpoint is compared against changes in place, as v1, following AGENTS.md. `RecursiveOutput` is tagged 16 instead of 15, so a recursive view checkpointed by `5bd8f2b` no longer matches. Opening such a database fails with `Error::ViewCheckpointCorrupt`. Recreate it, or drop and recreate its recursive views before upgrading. Views whose recursive CTE has several anchors now contain a `UnionAll` node, but no such view could be created at `5bd8f2b`. Pages, the WAL and the CDC log are unchanged. There are no configuration or public API changes. `StepRunner::new`, which is crate-private, takes three fewer arguments.

## Verification

All database files were on local ext4 (`TMPDIR=/var/tmp/fdb-test`, `CARGO_TARGET_DIR=/var/tmp/fdb-target`). `/tmp` is tmpfs and the checkout is on NFS.

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Fails on the same 8 files as at `5bd8f2b`, with no difference in changed code (see below) |
| `git diff --check` | PASS |
| `cargo clippy --locked --all-targets` | 1 warning, `large_enum_variant` on `BoundCte` in `src/sql/binder/hir.rs`, also present at `5bd8f2b` |
| `cargo test --locked --all-targets` | PASS, 1,201 passed, 6 ignored (802 library tests) |
| `cargo test --locked --release --test concurrency_tests` | PASS, 18 passed |
| `fdb-sql` built at `e25a016`, on both F-01 view shapes | Multi-anchor view created with 9 rows. Two-step view refused. |
| Each new test, with only its fix reverted | Fails as listed above |

## Decisions and limitations

- **Pre-existing formatting and lint.** `cargo fmt --check` already fails at `5bd8f2b` in `src/dbsp/circuit/lower.rs`, `src/sql/binder/{hir,preprocess,query}.rs`, `src/sql/ir/{inline,lower}.rs`, `src/sql/ir/lower/work.rs` and `src/sql/opt/stats.rs`. The new code is formatted, and those pre-existing hunks were left alone so that the patch only changes what it fixes. The `BoundCte` clippy warning was also left alone. Both should be fixed in a separate change.
- **F-01 merges anchors only for views.** Batch queries keep separate anchors, which the batch driver runs as separate pipelines. The merge is positional and relies on lowering having coerced every anchor to the member's types. It refuses anchors that differ in type or width with an internal error instead of guessing.
- **F-04 still does work per round that grows with the number of rounds.** A `Chain` copies its list of part handles each round, so a recursion of `r` rounds copies about `r²/2` handles in total, which is at most 5·10^7 at the default limit of 10,000 rounds. No row is copied. Small all-in-memory spools are shared as one `InMemory` spool so the thin-round inline path still applies to them.
- **F-04 keeps the earlier frontiers.** `R_old` holds the frontier spools of earlier rounds rather than one copy. Disk use is about one copy of `R_old` instead of up to two while a copy was written. Frontiers that the frontier buffer spilled stay as separate run files, one per such round, until the recursion ends. The run reader's descriptor pool bounds the open files, and `max_spill_bytes` bounds the bytes. In-memory parts move to disk only under pressure and in parts of at least an eighth of the spill trigger.
- **F-05 holds the matched stored batches until a flush.** A flush happens at the target batch size or the join byte budget, whichever comes first, so the held batches stay within the join's chunk budget.
- **F-06 has no dedicated test.** It changes no behaviour: hoisted stages could only read captured spools before, and the classification that ensures this is unchanged.
