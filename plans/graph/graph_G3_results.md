# Phase G3 Results: Bounded-Depth Arrays, Table Functions, `LATERAL` & Deterministic Hashing

Tracking implementation of [graph_plan.md](graph_plan.md) Phase **G3** (specification [specs/graph_reqs.md](../../specs/graph_reqs.md)) against base commit `7a508be`.

## Status

| Step | Deliverable | Requirements | Status | Verification Summary |
| --- | --- | --- | --- | --- |
| G3.1 | Bounded-depth `DataType::List`, `Value::List`, key codecs, `ColumnarBlock`, recursive memory/spill accounting | `TYP-1`, `ENG-7` | Done | `ScalarType` + `DataType::List { elem, depth: 1..=4 }` (`Copy`), 1B/2B wire tags migrated across all catalog/WAL/CDC/`.run`/`.spine` sites (`DataType::from_u8` removed and added to `FORBIDDEN_IDENTIFIERS`), `Value::List` + `MAX_ARRAY_ELEMENTS = 1 << 24`, `sql_compare`/`OrdValue`, recursive order-preserving & canonical join key codecs, `ColumnarBlock` + `.run`/`.spine` + recursive `List` memory/ownership/detach/sizer accounting, `GroupKeyCol`/`ExtremeCol`/`Window`/`Sort` support |
| G3.2 | Array literals/casts, operators, functions, `ANY`/`ALL`, vectorized kernels & differential tests | `TYP-1`, `TYP-2`, `QRY-5` (array), `ENG-7` | Done | 15 `ScalarFunc` array ops/functions/quantifiers, `ARRAY[...]` + `ARRAY[]::T[]` + PG `{...}` literal & `List->List` casts, `||` overloading, 1-based subscript/chain/slice, `@>`/`<@`/`&&`, `e op ANY\|ALL (a)` 3VL, vectorized [`src/exec/vec_expr/array.rs`](../../src/exec/vec_expr/array.rs) (with 1-D `Int64[]` fast lanes); scalar-vs-vectorized differential tests + end-to-end SQL tests (depths 1..=4, depth-5 rejection, tight-memory spill with `used_bytes() == 0`, `active_file_count() == 0`) passing |
| G3.3 | Table functions (`generate_series`, `unnest [WITH ORDINALITY]`) & `LATERAL` + `ApplyKind::Inner` | `TYP-3`, `QRY-1`, `REC-2` | Done | `TableFuncKind::{GenerateSeries, Unnest}`, `BoundSource::TableFunc`, `BoundJoin::is_lateral`, `ApplyKind::Inner`, `RelNode::TableFunc`, decorrelation pushdown + bare-`TableFunc` zero-join streaming fast path, [`src/exec/pipeline/table_func.rs`](../../src/exec/pipeline/table_func.rs) (`TableFuncSource` + `TableFuncOp` with `can_amplify = true` & Arrow `take`), Mode F recursive `LATERAL` support, DBSP-1 `Error::ViewNotIncremental` guard |
| G3.4 | `ARRAY_AGG`, `STRING_AGG` (`DISTINCT`, `ORDER BY`, out-of-core spill) & `ARRAY(SELECT ...)` | `AGG-3`, `TYP-1` | Done | `AggKind::{ArrayAgg, StringAgg}`, aggregate `ORDER BY` across binder/IR/optimizer/planner/`VecAggSpec`, ENG-11 deterministic value tie-breaker, `ARRAY(SELECT ...)` binder lowering (`COALESCE` + order preservation), `BinaryViewArray` partial bags with exact O(1) 12-byte `[count, payload_bytes]` header and exact single-block `with_fixed_block_size` for parallel combine & Grace spill, DBSP-1 `Error::ViewNotIncremental` |
| G3.5 | Pure-Rust XXH3-64 `hash64`, `random()`, `setseed()` & DBSP-1 / CDC / DEFAULT non-determinism guards | `FN-3`, `DBSP-1` | Done | Zero-dependency spec-exact XXH3-64 ([`src/exec/xxh3.rs`](../../src/exec/xxh3.rs), verified bit-for-bit against all 19 official `libxxhash 0.8.3` test vectors 0..=4096 bytes), lock-free `StatementExecState` + RAII `StatementExecGuard` propagated across serial & parallel pipeline workers, `ScalarFunc::{Hash64, Random, SetSeed}`, vectorized `hash64` integer fast lanes matching canonical `SqlNumber` encoding, non-determinism guards in optimizer, DBSP-1 (`Error::ViewNotIncremental` for `random`/`setseed`; `hash64` allowed in MVs), CDC slot predicates, and column `DEFAULT`s |
| G3.6 | Acceptance suite (`W10`, `W13`, `W14`), lockstep docs & exit quality gates | Verification & Docs | Done | Added `W10` (simple paths + `max_recursion_rows`), `W13` (verbatim Adamic–Adar top-10 + Jaccard top-5 `LATERAL`), and `W14` (verbatim 100×20 uniform + 40×12 weighted Efraimidis–Spirakis random walks) across all 8 graph topologies × 3 execution modes in [`tests/graph_sql_tests.rs`](../../tests/graph_sql_tests.rs); updated [`docs/SQL.md`](../../docs/SQL.md), [`docs/SQL_INTERNALS.md`](../../docs/SQL_INTERNALS.md), [`docs/EXECUTION.md`](../../docs/EXECUTION.md), [`docs/STORAGE_FORMAT.md`](../../docs/STORAGE_FORMAT.md), and [`tests/docs_tests.rs`](../../tests/docs_tests.rs); all exit gates green |

## Build & Test Environment

- Builds and database tests run on local ext4 (`/var/tmp/fdb-g3-target` and `TMPDIR=/var/tmp/fdb-g3`) to avoid NFS and tmpfs bottlenecks.
- Cargo uses `CARGO_BUILD_JOBS=4` and `CARGO_PROFILE_DEV_DEBUG=0` to bound memory use.
- Zero new external dependencies added (`Cargo.toml` and `Cargo.lock` untouched).

## Verification & Exit Quality Gates

| Gate | Command | Result |
| --- | --- | --- |
| Formatting | `cargo fmt --all -- --check` | Pass (0 diffs) |
| Whitespace / patch hygiene | `git diff --check` | Pass (0 issues) |
| Lints (all targets) | `cargo clippy --locked --all-targets -- -D warnings` | Pass (0 warnings) |
| Docs identifier gate | `cargo test --locked --test docs_tests` | Pass (1/1, including `DataType::from_u8` guard) |
| Graph acceptance suite | `cargo test --locked --test graph_sql_tests` | Pass (12/12; 1 pre-existing ignored release latency gate) |
| Full test suite | `cargo test --locked --all-targets -- --test-threads=4` | Pass (**1,164 passed, 0 failed**: 784 lib unit tests + 380 integration tests across all 27 test binaries; 6 pre-existing ignored timing/child tests) |

## Key Bugs Caught & Fixed During Verification

1. **Lateral derived table pre-scheduling ([`src/sql/ir/lower/work.rs`](../../src/sql/ir/lower/work.rs)):** `work.rs` eagerly pre-lowered all `BoundSource::Derived` entries in `from.relations()` before `Task::From` without lateral `left_cols` in scope, causing `outer depth 1 out of bounds`. Fixed by skipping `j.is_lateral` derived tables during pre-scheduling so `lower_from` lowers them with `[outer_scopes..., &left_cols]`.
2. **Vectorized `hash64` cross-numeric encoding parity ([`src/exec/vec_expr/scalar.rs`](../../src/exec/vec_expr/scalar.rs)):** Integer fast lanes initially wrote `i128` LE bytes instead of `SqlNumber::canonical_value()`'s `0x10` + `i64` BE / `0x11` + `u64` BE format used by `encode_join_key_value`. Caught immediately by `hash64(a) = hash64(b)` SQL test and fixed; covered by `hash64_scalar_vector_parity_across_numeric_string_list_and_null_types`.
3. **Partial aggregate spill `BinaryViewBuilder` block sizing ([`src/exec/pipeline/agg/acc.rs`](../../src/exec/pipeline/agg/acc.rs)):** Under W14 tight-memory spill (`256 KiB` cap, `spill_trigger_ratio = 0.025`), default 8 KiB `BinaryViewBuilder` blocks in `ArrayAggState::partial_array_range` exceeded `partial_materialization_bytes` and tripped `debug_assert!(live <= res.reserved())`. Fixed by pre-encoding spans and sizing `BinaryViewBuilder` / `StringViewBuilder` with exact `.with_fixed_block_size(non_inline_bytes.clamp(1, 64 * 1024 * 1024))`.
4. **Non-determinism guards in CDC slot predicates & column `DEFAULT` ([`src/sql/binder/preprocess.rs`](../../src/sql/binder/preprocess.rs), [`src/sql/binder/ddl.rs`](../../src/sql/binder/ddl.rs)):** Introducing `random()` allowed `random() = 0` past unknown-function binding in `cdc_tests::scoped_slots_reject_invalid_bindings_and_stale_generations`. Added explicit `func.is_non_deterministic()` rejection in `bind_cdc_predicate` and column `DEFAULT` binding.
5. **Array NULL-masking parity ([`src/exec/vec_expr/array.rs`](../../src/exec/vec_expr/array.rs)):** Fixed NULL-masking in `eval_array_append_prepend` and `columnar_to_i64_indices` to match scalar evaluator semantics on NULL rows.
