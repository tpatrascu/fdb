# Component 2 — Requirement Decomposition

Source: `progress/phase3_vectorized_push_pipelines.md`
* checklist line "**Component 2:** Vectorized Expression Evaluator"
* section "### 2. Vectorized Expression Evaluator (`src/exec/vec_expr.rs`)"
* "Design Decisions" item **3. Exact `fdb` Semantics in `VecExpr` (Zero Semantic Regressions)" (constrains Component 2)
* "### 7. Tests & Verification Strategy" item 1 (the `src/exec/vec_expr.rs` bullet) and the final "Verification" checklist line

The oracle for every semantic requirement is the scalar evaluator kept for 1-row OLTP paths:
`src/sql/expr.rs::{eval_expr, eval_predicate, sql_compare, eval_arith, eval_scalar_func, like_match}`
plus `src/sql/types.rs::{coerce_value, float_to_integer, promote_numeric_type, SqlNumber, parse_timestamp_micros, format_value}`.

| ID | Requirement (plan wording condensed) | Kind |
|---|---|---|
| R01 | `VecExpr` compiled directly from `MirExpr` with a `ColId -> usize` slot map | API |
| R02 | `VecExpr` compiled from `BoundExpr` (positional) | API |
| R03 | `ColumnarValue::{Array(ArrayRef), Scalar(Value), Dynamic(Vec<Value>)}` | API |
| R04 | Common path stays 100% in Arrow `ArrayRef` + `Scalar` using `arrow_arith`, `arrow_ord`, `arrow_select` kernels | Design |
| R05 | Static `is_fallible(&self) -> bool` is *tracked* | API/Perf |
| R06 | Infallible `AND`/`OR`/`CASE`/`COALESCE`/`IN` run at full SIMD width **without** active-index slicing | Perf |
| R07 | Fallible subexpressions (division, modulo, checked integer arithmetic, `Cast`, `Substring`, `Param`) run strictly on active rows | Semantics |
| R08 | `eval(&self, batch, params) -> Result<ColumnarValue>` | API |
| R09 | `eval_array(&self, batch, params, target_type) -> Result<ArrayRef>` | API |
| R10 | `eval_bool_mask(...) -> Result<BooleanArray>`, non-null mask, SQL `NULL -> false` | API |
| R11 | `eval_bool_3vl(...) -> Result<BooleanArray>`, nullable 3-valued (for `Mark { is_in: true }`) | API |
| R12 | `Unary::Not` via `arrow_arith::boolean::not` | Impl |
| R13 | `Unary::Pos` | Semantics |
| R14 | Checked `Unary::Neg`: `Int32`/`Int64`/`UInt64 -> Int64`, float `-x` | Semantics |
| R15 | Iterative `And`/`Or` chains via `and_kleene`/`or_kleene`, active-row short-circuiting when fallible | Semantics |
| R16 | Checked integer arithmetic (`add_checked`/`sub_checked`/`mul_checked`) | Semantics |
| R17 | Checked `div`/`rem` **skipping null lanes** | Semantics |
| R18 | Float `Div`/`Mod` explicitly reject `0.0` **and** `-0.0` with `Error::SqlExec("division by zero")` | Semantics |
| R19 | Same-type non-float comparisons via `arrow_ord::cmp` | Impl |
| R20 | `Float32`/`Float64` comparisons use typed `total_cmp` slice loops (`-0.0 < +0.0`, `-0.0 = +0.0` is false, NaN by bit pattern) | Semantics |
| R21 | Cross-numeric comparisons use exact `SqlNumber::cmp` typed slice loops (no precision loss on `i64`/`u64`) | Semantics |
| R22 | `Timestamp` vs `VarChar` comparison via `parse_timestamp_micros` | Semantics |
| R23 | `IsDistinctFrom` / `IsNotDistinctFrom` NULL-safe equality with `total_cmp` float parity | Semantics |
| R24 | `Concat` (`||`) builds a `StringViewArray` with NULL propagation | Semantics |
| R25 | `IsNull`/`IsNotNull` via `NullBuffer` bitmap operations | Impl |
| R26 | `Between`: single evaluation of `expr` + `and_kleene` | Semantics/Perf |
| R27 | `InList`: pre-hashed fast path for constant same-type non-null lists | Perf |
| R28 | `InList`: 3-valued Kleene fallback | Semantics |
| R29 | `Like`/`ILike` operate directly on `StringViewArray` `&str` slices | Impl |
| R30 | `Like`/`ILike` constant-pattern fast paths: exact, prefix, suffix, contains | Perf |
| R31 | `Like`/`ILike` general path uses `like_match` semantics | Semantics |
| R32 | `Case`: active-row masked evaluation; untaken branches never evaluated | Semantics |
| R33 | `Case`: searched **and** operand forms | Semantics |
| R34 | `Case`: lossless type promotion, else `Dynamic` fallback | Semantics |
| R35 | `Cast`: vectorized kernels matching `coerce_value` range/format rules **1-for-1** | Semantics |
| R36 | `ScalarFunc`: `Lower`, `Upper`, `Trim`, `Length`, `Substring`, `Concat`, `Coalesce`, `NullIf`, `Abs` — all vectorized | Semantics |
| R37 | `Dynamic` handles heterogeneous runtime expressions without precision loss on `u64::MAX` | Semantics |
| R38 | `Dynamic` coerces cleanly when projected into a typed `RecordBatch` | Semantics |
| R39 | `AND`, `OR`, `CASE WHEN`, `COALESCE`, `IN` never error on untaken branches (`CASE WHEN y != 0 THEN x/y ELSE 0 END`, `FALSE AND (1/0 = 1)`) | Semantics |
| R40 | Linear-time `LIKE`/`ILIKE` (checklist wording) | Perf |
| R41 | Lives in `src/exec/vec_expr.rs`; `ColumnarValue`/`VecExpr` re-exported (`src/exec/mod.rs`, `src/lib.rs`) | Structure |
| R42 | Differential scalar-vs-vectorized tests across **all** operators, types, NULL combinations, `-0.0`/`+0.0`, `NaN`/`-NaN`/payload NaNs, `i32`/`i64`/`u64` MIN/MAX, checked overflow errors, int & float div/mod by zero, short-circuiting, cross-numeric comparisons, `LIKE`/`ILIKE` over inline (<=12B) and overflow (>12B) `Utf8View`, `SUBSTRING` edge cases, `Dynamic` mixed-type `CASE` | Tests |
| R43 | `cargo test --locked --all-targets` green | Verification |
| R44 | `cargo test --locked --release --all-targets` green | Verification |
| R45 | `cargo clippy --locked --all-targets` — 0 warnings in touched files | Verification |
| R46 | `cargo fmt --all -- --check` (scoped to modified/new files) clean | Verification |
| R47 | "Zero semantic regressions" versus the scalar evaluator (design-decision 3 headline) | Semantics |
