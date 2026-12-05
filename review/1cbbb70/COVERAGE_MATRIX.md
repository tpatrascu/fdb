# Review Coverage Matrix — `1cbbb70`

Scope: Component 2 of `progress/phase3_vectorized_push_pipelines.md`.

## Code coverage of the review

| Area | File / lines | Reviewed by | Depth | Evidence produced |
|---|---|---|---|---|
| `ColumnarValue` conversions | `src/exec/vec_expr.rs:42–191` | lead (line-by-line) + R2 | full | probe `probe_dynamic_u64_precision_and_projection` |
| `ConstInSet` compile + lookup | `:193–291`, `:2588–2651` | lead + R2 | full | `probe_sliced_batch_and_zero_columns` (IN over sliced batch) |
| `CompiledLike` compile + match | `:293–429` | lead + R2/R3 | full | `probe_ilike_unicode` (5 confirmed divergences) |
| `VecExpr` enum + `from_mir` | `:431–640` | lead + R1 | full | lowering reviewed; only 1 upstream test exercises `from_mir` |
| `from_bound` | `:642–750` | lead + R1 | full | used by every probe |
| `inferred_type` | `:752–822` | lead | full | diffed against `BoundExpr::inferred_type` |
| `is_fallible` | `:824–946` | lead + R1/R2 | full | exhaustive reasoning per variant + `probe_in_list_timestamp_varchar_leak` |
| `eval*` entry points | `:948–1116` | lead | full | `probe_bool_3vl_surface` (incl. empty batch) |
| `Display` | `:1118–1223` | lead | skim | diffed against `BoundExpr::Display` |
| Unary kernels | `:1263–1409` | lead + R2 | full | `probe_all_null_batches` |
| `and`/`or` chains | `:1415–1530` | lead + R2 | full | `probe_and_chain_leak`, upstream short-circuit tests |
| Arithmetic | `:1536–1903` | lead + R2 | full | `probe_categorise_binop_diffs` (81 type pairs x 14 ops x NULL combos), `probe_u64_arith_null_other_side` |
| Comparisons | `:1909–2460` | lead + R2 | full | `probe_categorise_binop_diffs` — **0 divergences** |
| `IS NULL` / `IN` | `:2466–2651` | lead + R2 | full | `probe_inlist_and_shortcircuit`, `probe_in_list_timestamp_varchar_leak` |
| `LIKE` / `||` | `:2653–2826` | lead + R3 | full | `probe_ilike_unicode` |
| `CASE` + segment assembly | `:2832–3122` | lead + R3 | full | `probe_case_coalesce_matrix`, `probe_case_operand_timestamp_leak` |
| `CAST` | `:3128–3611` | lead + R3 | full | `probe_cast_matrix` — exhaustive 9x9 matrix, **0 non-NULL divergences** |
| Scalar functions | `:3617–4176` | lead + R3 | full | `probe_scalar_func_matrix`, `probe_all_null_batches` |
| In-file tests | `:4178–4886` | lead + R5 | full | oracle-strength analysis of `assert_scalar_vec_equiv` |
| `src/exec/mod.rs`, `src/lib.rs` | 2 + 5 lines | lead | full | fmt check |
| `src/sql/types.rs` delta | `:158–195`, `:424` | lead + R1 | full | behaviour-preservation proof |

## Verification actions run

| Action | Where | Result |
|---|---|---|
| `cargo build --locked` | worktree @ `1cbbb70` | pass |
| `cargo test --locked --all-targets` | worktree @ `1cbbb70` | pass — 118 lib + 145 integration tests, 0 failures |
| `cargo test --locked --release --all-targets` | worktree @ `1cbbb70` | pass (see REPORT §Verification) |
| `cargo clippy --locked --all-targets` | worktree @ `1cbbb70` | 0 warnings in `src/exec/vec_expr.rs` / `src/sql/types.rs`; 5 pre-existing warnings elsewhere |
| `cargo fmt --all -- --check` | worktree @ `1cbbb70` | **fails** — 124 hunks / 22 files; 1 hunk inside a region rewritten by this commit (`src/lib.rs:28`) |
| Exhaustive 9x9 CAST differential | probe | 0 real divergences |
| Exhaustive 9x9 x 14-op binary differential | probe | divergences only in the two confirmed arithmetic classes |
| 9-type scalar-function differential | probe | divergences only in the confirmed NULL-leniency class |
| Sliced-`RecordBatch` offset correctness | probe | correct |
| 0-column-batch support | probe | correct |
| ILIKE Unicode differential | probe | 5 confirmed divergences |

Probe sources are archived under `review/1cbbb70/probes/`.
