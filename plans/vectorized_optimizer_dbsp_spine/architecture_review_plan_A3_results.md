# A3 implementation and verification

[Workstream A3](architecture_review_plan.md#workstream-a3-shared-sql-olap-spill-and-dbsp-semantics) · [V entry gate](vectorization_drift_results.md#1d-pre-existing-nondeterministic-distinct-progress-refusal-not-fixed-here)

## Entry gate

Started from `0fe9f08` on 2026-12-17. V had an unresolved two-worker DISTINCT workspace refusal. In the scheduler each worker could previously consume input while its sibling was still initializing. A startup countdown protects the sink minimum before the first source read. Unstarted workers, init errors and panic unwinds release their tickets. The parallel scheduler test checks all four sink initializations before the source barrier.

I applied the startup change to an isolated archive of `cb99a76` and the V tree. The baseline passed 29 of 30 sets. The failure on pass 3, set 3, seed `0x945e1abb9` occurred during `consume`, after startup. The radix writer retained a loan from an earlier drain. Only 2,534 bytes remained protected for a 2,561-byte singleton admission. The second fix drains writer staging before refusing a new batch or singleton with a depleted credit.

For each comparison the ignored `distinct_and_except_seeded_stress_under_256_kib_with_two_workers` test uses 24 seeds per set, `FDB_DISTINCT_SEED0=$((0xA12D15 + i*7919))`, i from 1 to 10, three passes per tree. Builds use `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_OPT_LEVEL=2` and three Cargo jobs. Each query compares with the 512 MiB reference and checks resource cleanup.

The second comparison exposed an additional failure on the reference tree. Pass 3, set 2, seed `0x76b3b1f9f` reached the first EXCEPT batch with a two-column row requiring 4,880 bytes. Startup had protected 4,096 bytes and only 75 unreserved bytes remained. The set sink now protects the schema's fixed framing and 256 bytes of total byte-view payload at startup, within the same hard limit. Larger rows use the actual measured width and the query's existing relief protocol. A test with a 168-byte string and an integer gives all remaining bytes to a competitor before either signed input. It exposed a further 64-byte shortfall when a previous drain still held part of the startup allowance. Only the current row's requirement is mandatory. The workspace keeps its high-water target for opportunistic replenishment.

The third comparison (`baseline4` against `vector3`, both with the fixes above) passed 30 of 30 sets on the reference and 29 of 30 on V. The V failure was pass 2, set 9, seed `0x62ecd04b6`, in `SELECT grp, COUNT(DISTINCT tag), SUM(DISTINCT tag), AVG(DISTINCT tag) … GROUP BY grp`. The error, 262,176 requested, equals event #3434: a 452-byte `hash_agg_distinct_drain` refusal on worker 1 with no active loan. The hash aggregate funded a DISTINCT progress credit but lent it only to singleton inserts. The drains after a refused update, after `should_spill`, in `fund_distinct_progress` and in relief ran without it. At the hard limit their first key chunk could not borrow. `drain_distinct_local` now always runs on the worker credit, as `DistinctSink::drain_local` already did. Replaying the seed alone passed 30 of 30. The failure needs the memory state built up by the earlier queries in the set.

The full suite on the draft also failed `set_operator_refusal_at_each_admission_applies_every_contribution_once`. The set-sink startup change shifted the admission sequence, and the sampled refusals then included the first `distinct_gather` admission of a replayed partition's emit. In spilled mode, finalize emitted partitions without any credit, so that refusal ended the query. The same gap exists at `HEAD`. Workers now hand their progress credit to the global table on every combine route. Finalize keeps the largest credit through the global spill and every partition emit, as the in-memory route already did.

Regression tests:

- `spilled_set_finalize_emits_each_partition_on_a_retained_worker_credit` refuses the first partition gather during a spilled finalize. It fails when the retained credit is dropped.
- `distinct_aggregate_relief_at_the_hard_limit_drains_on_the_worker_credit` relieves a `COUNT(DISTINCT)` worker after a sibling takes every free byte. It checks that the drain borrows the credit and that the results and cleanup are correct. Without the fix, relief still finishes through per-row radix fallbacks, so this test checks the funding contract rather than reproducing the stress failure.

## Implementation

### Expression evaluation and aggregate arithmetic

- HIR, MIR, bound expressions and vector analysis use the SQL type helpers. CASE and COALESCE unify all known arms losslessly. A conflict stays dynamic, even with a later matching arm. Negating UINT64 produces checked INT64. Runtime types determine whether evaluating an inactive argument could fail.
- Kept the existing V active selections and Arrow kernels. Stateless circuit filters, projections and snapshot evaluation use those paths. The differential tests retain the independent scalar comparison oracle.
- The spine uses `arrow_buffer::i256` for integer state. Both incremental aggregate implementations use retractable float sums. RAM and spilled window sums and averages share the exact accumulator. The RAM evaluator moves both frame endpoints monotonically. SUM partial schemas support 32-bit inputs.

### Keys, joins and operators

- RAM retains the typed single-INT64 inner join when the whole pipeline qualifies. Generic hash and Grace joins use the same canonical numeric identity and per-component NULL policy. Partition routing uses the existing seeded hasher on both sides. Typed slots and generic buckets retain equality checks on collisions.
- DBSP uses typed sort prefixes for grouping and partitioning, followed directly by the required ordering, state or row bytes. Group state, DISTINCT and extrema borrow the staged prefix while its owner is alive. Window merge reads the admitted partition prefix when compatible. The dynamic comparison path retains its ordering validator. Full-row DISTINCT and index ordering keep their own encodings.
- The shared join core handles canonical numbers, tagged values, cross-family comparisons, NULL gates and ordered conjunctions. Both sides exclude a non-null-safe NULL before timestamp parsing. A heterogeneous key that can need SQL comparison uses a common candidate prefix and compares the original expressions only on real candidate pairs. This path can examine many pairs. Dynamic numeric keys can use tagged equality directly.
- Simultaneous bilinear terms consolidate complete candidate rows before residual evaluation. Exact weights cancel before narrowing. A candidate rejected by the predicate has no output weight to narrow. Outer joins allow NULLs on the right, group construction rejects mismatched key arity, DISTINCT normalizes incoming order, and zero-limit TopK skips key evaluation and staging.

### Window replay

Delayed prefixes use a positional cursor into admitted spill blocks instead of retaining N rows. This bounds memory even for very large offsets. Suffix counts, sums and averages reduce the first active suffix and retract outgoing rows. MIN and MAX reverse-scan and retain a winner position per block and local positions for one block. FIRST_VALUE and LAST_VALUE read the selected endpoint directly. Peer-only RANGE reduces each peer group once across blocks and runs. State, scratch, variable-width values, block reads and output use reservations. Genuine memory refusals still propagate.

### Creation, dependencies and replay

- Circuit lowering is structural. A successful `bootstrap_from_snapshot` is required once before live deltas. Each base table is scanned once with a union projection. Per-scan maps preserve order and zero-column multiplicities. Full-width live and CDC deltas use original slots. Snapshot inputs enter spillable consolidators and all consumers finalize at the same logical boundary. A real empty ungrouped aggregate still returns the SQL empty result.
- Binding records table schema versions and upstream view registrations before optimization and rechecks them under the DDL gate. This preserves dependencies through LIMIT 0 and prevents sync-over-async bypasses. Async inlining memoizes shared roots and checks the longest dependency path. SQL slicing uses original character locations, honors column lists, and stops at statement boundaries. Numeric RANGE offsets report `ViewNotIncremental` for DBSP.
- The deterministic async test pauses at first-frame, lookahead and concat pressure. It checks the applied timestamp, CDC pin and publication sequence through retries, subscriber eviction and an unrelated schema change. A reservation could vanish between capacity and ownership checks. The worker now rechecks available capacity before reporting a permanent refusal.
- No persistent page, WAL or CDC format change. The ephemeral spine key layout and Rust circuit and operator APIs changed in place. Snapshot seeding still runs under the existing gate. Moving that work off the gate belongs to A4.

## Verification

All commands below ran on the final draft revision on 2026-12-18. Its `src/`, `tests/` and `docs/` were then copied into the repository working tree on `0fe9f08` and compared byte for byte. `Cargo.toml` and `Cargo.lock` are unchanged. `AGENTS.md` keeps the working tree's backwards-compatibility section. The tracked diff covers 32 files, +2,590/−1,970. New files: `src/exec/join_core.rs` and `src/exec/pipeline/window/`. Debug builds used `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_OPT_LEVEL=0`, two Cargo jobs and `RUST_TEST_THREADS=4`.

| Command | Result |
|---|---|
| `cargo build --locked` | Succeeded |
| `cargo clippy --locked --all-targets` | Succeeded. 36 warnings, all at the same sites as before the two fixes, including the two `fetch_update` deprecations. |
| `cargo test --locked --all-targets --no-fail-fast` | All targets passed: lib 594, CDC 28, concurrency (debug) 9, DBSP circuit 17, DBSP 8, docs 1, group commit 9, hint sweeper 12, index 11, MVCC 5, PAX page 8, recovery 23, spill 18 (+1 ignored stress), SQL index 11, SQL numeric 9, SQL optimizer 21, SQL query 11, SQL 8, SQL transaction 7, vectorized exec 30, vectorized scan 5, `zz_ir_probe` 2, `zz_recursion` 7. |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --test dbsp_circuit_tests --test cdc_tests --test recovery_tests --test group_commit_tests --test sql_query_tests --test vectorized_exec_tests` | All passed |
| `cargo test --locked --release --test concurrency_tests` | 9 passed |
| `cargo fmt --all -- --check` | Lists the same seven existing files as the `0fe9f08` tree. The changed code is formatted. |
| `git diff --check` | Clean |

**Seeded DISTINCT sweep** (entry gate). Both trees use the same method as above, with `CARGO_PROFILE_TEST_OPT_LEVEL=2` and three sets in parallel. There are 30 sets per tree, ten seed sets of 24 seeds each, run three times.

| Tree | Failed sets |
|---|---:|
| A3 draft, final revision (`a3f`) | 0 / 30 |
| V tree with the entry-gate fixes (`vector4`) | 0 / 30 |

Earlier comparisons, kept for the record: `cb99a76` reference 1/30, 1/30, then 0/30 with the fixes. V tree 0/30, 0/30, then 1/30 (`vector3`, the hash-aggregate drain failure fixed above). One clean sweep of 30 sets per tree does not prove the failure rate is zero. Each fix also has a deterministic unit test that does not depend on the sweep.

### Remaining risks

- The hash-aggregate drain regression test checks that the drain borrows the credit. It does not reproduce the exact stress failure, which needs the memory state of earlier queries in the same set.
- The final tables cover the commands above. This session did not re-audit each item of the [A3 verification gate](architecture_review_plan.md#verification-gate-a3) against the implementation notes earlier in this file.
- Snapshot seeding still runs under the DDL gate. Moving it off the gate belongs to A4.
