# Change Inventory — commit `1cbbb70`

`vectorized_optimizer_dbsp_spine phase 3 plan comp 2 impl`
Author date: 2026-12-04 22:15:35 +0200 · Parent: `46612f7` (Component 1)

## Files changed

| Status | Path | +/- | Notes |
|---|---|---|---|
| A | `src/exec/vec_expr.rs` | +4886 / -0 | Entire component: `ColumnarValue`, `ConstInSet`, `CompiledLike`, `VecExpr`, kernels, 4 unit tests |
| M | `src/exec/mod.rs` | +2 / -0 | `pub mod vec_expr;` + `pub use vec_expr::{ColumnarValue, VecExpr};` |
| M | `src/lib.rs` | +5 / -4 | Re-export `ColumnarValue`, `VecExpr` from crate root (import list re-wrapped) |
| M | `src/sql/types.rs` | +32 / -5 | Added `SqlNumber::{from_i32,from_i64,from_u64,from_f32,from_f64}`; `from_value` refactored to use them; `float_to_integer` visibility `fn` -> `pub(crate) fn` |
| M | `progress/phase3_vectorized_push_pipelines.md` | +1 / -1 | Component 2 checkbox flipped to `[x]` |

No files deleted or renamed. No test files added under `tests/`.

## Structure of `src/exec/vec_expr.rs` (1cbbb70)

| Lines | Item |
|---|---|
| 1–40 | Module doc + imports |
| 42–191 | `ColumnarValue` (`data_type`, `value_at`, `into_array`, `into_array_inferred`, `into_bool_3vl`, `into_bool_mask`), `bool_3vl_to_mask` |
| 193–291 | `ConstInSet` + `try_compile` |
| 293–429 | `CompiledLike` + `compile`/`matches`, `like_match_precompiled` |
| 431–488 | `enum VecExpr` (16 variants incl. `AndChain`/`OrChain`) |
| 490–640 | `VecExpr::from_mir` |
| 642–750 | `VecExpr::from_bound` |
| 752–822 | `VecExpr::inferred_type` |
| 824–946 | `VecExpr::is_fallible` |
| 948–1116 | `eval` / `eval_array` / `eval_bool_mask` / `eval_bool_3vl` / `eval_non_empty` |
| 1118–1223 | `impl Display for VecExpr` |
| 1225–1257 | helpers `is_numeric`, `is_numeric_opt`, `comparable_types_infallible`, `take_sub_batch` |
| 1263–1409 | unary kernels |
| 1415–1530 | `eval_and_chain` / `eval_or_chain` |
| 1536–1903 | arithmetic (`eval_binary_arith`, `map_arith_err`, `eval_arith_arrays`, `eval_arith_scalar`) |
| 1909–2460 | comparisons (`eval_binary_cmp`, scalar/dynamic/typed dispatch, Arrow same-type, `total_cmp` f32/f64, `NumSlice` cross-numeric, timestamp-vs-varchar) |
| 2466–2651 | `IS [NOT] NULL`, `IN` (+ const-set fast path) |
| 2653–2826 | `LIKE`/`ILIKE`, `||` concat |
| 2832–3122 | `CASE` (active-row), `lossless_common_type`, `assemble_segments`, `scatter_typed_segments` |
| 3128–3611 | `CAST` (`eval_cast`, `dynamic_values_to_array`, `cast_array`) |
| 3617–4176 | scalar functions (`Coalesce`, `NullIf`, `Lower/Upper/Trim`, `Length`, `Concat`, `Substring`, `Abs`) + `replace_null_buffer` |
| 4178–4886 | `#[cfg(test)] mod tests` — 4 differential tests |

## Affected subsystems / consumers

* **Reference semantics (the oracle):** `src/sql/expr.rs` — `eval_expr`, `sql_compare`, `eval_arith`, `eval_scalar_func`, `like_match`.
* **Shared type machinery:** `src/sql/types.rs` — `coerce_value`, `float_to_integer`, `promote_numeric_type`, `SqlNumber`, `parse_timestamp_micros`, `format_value`, `value_data_type`.
* **Component 1 primitives:** `src/exec/batch.rs` — `arrow_type_to_fdb`, `extract_value_at`, `value_to_array`, `zero_col_record_batch`, `rows_to_record_batch`, `arrow_schema_from_types`.
* **IR input:** `src/sql/ir/mod.rs` — `MirExpr`, `ColId`, `ColInfo`, `collect_mir_chain`.
* **Downstream consumers (did not exist at `1cbbb70`):** every `src/exec/pipeline/*` operator added by Components 3–5, and the planner/executor cutover in Component 6. At `1cbbb70` `VecExpr` has **zero non-test callers** inside the crate; it is reachable only through the public crate re-export.

## Behaviour of `1cbbb70` as committed

* `cargo build --locked` — OK.
* `cargo clippy --locked --all-targets` — 0 warnings in `src/exec/vec_expr.rs` and `src/sql/types.rs` (pre-existing warnings remain in `src/bin/*` and `tests/vectorized_scan_tests.rs`).
* `cargo fmt --all -- --check` — fails; see F-012 (one of the failing hunks is inside the `src/lib.rs` region this commit rewrote).
