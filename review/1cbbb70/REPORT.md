# Independent Audit — `1cbbb70` "phase 3 plan comp 2 impl"

**Target:** commit `1cbbb70691dbf531aff09b0b073120dfe43de3ce`
**Plan:** `progress/phase3_vectorized_push_pipelines.md`, **Component 2 — Vectorized Expression Evaluator** (plus Design Decision 3, which constrains it)
**Reviewer:** independent audit, read-only against application code
**Date:** 2026-12-05

> **Review status: INCOMPLETE — stopped on request.**
> Phase 1 (discovery), Phase 3 (verification of everything I report), and a substantial part of
> Phase 2 were completed by the lead reviewer directly. The planned fan-out of five specialized
> subagents did **not** happen: one (plan-compliance) was launched and killed before producing
> output; the other four were never started. §10 lists exactly what that leaves unverified.
> Every finding below was independently verified by me, by code inspection **and** by an
> executable differential probe, except where its confidence is explicitly marked lower.

---

## 1. Executive summary

Component 2 adds a 4 886-line column-at-a-time Arrow 60 expression evaluator (`src/exec/vec_expr.rs`)
that must reproduce the existing scalar evaluator (`src/sql/expr.rs`) exactly — the plan's own
headline is "Zero Semantic Regressions". At `1cbbb70` the evaluator has **no in-crate callers**
other than its own four unit tests; it becomes live in Component 6.

The implementation is substantially complete and, in the areas I could exhaust, remarkably accurate:

* **Comparisons are exact.** An exhaustive differential sweep over all 9 × 9 `DataType` pairs ×
  14 operators × every NULL combination × `-0.0`/`+0.0`/`NaN`/`-NaN`/`i64::MIN`/`i64::MAX`/`u64::MAX`
  found **zero** divergences from `sql_compare`, including the `total_cmp` and cross-numeric
  `SqlNumber` paths.
* **`CAST` is 1-for-1 with `coerce_value`.** An exhaustive 9 × 9 cast matrix over boundary values
  found **zero** divergences on non-NULL rows, including error text.
* **`Dynamic` works as designed** — `u64::MAX` survives a mixed-type `CASE` without precision loss
  and projects cleanly into `UInt64`/`Float64`/`VarChar`.
* Sliced `RecordBatch` offsets, 0-column batches, parameter/column out-of-bounds errors, and the
  short-circuiting guarantees for `AND`/`OR`/`CASE`/`COALESCE` all behave correctly.

Against that, I confirmed **4 behavioural divergences** from the scalar oracle (1 High, 3 Medium),
**3 deviations from explicit plan wording** (`is_fallible` is not "tracked"; `fmt` verification is
not clean; the "zero-allocation / linear-time `LIKE`" claim is inaccurate), **2 avoidable
per-batch performance regressions**, a **significant duplication of the semantic oracle** into the
new file, and a **test harness that is structurally incapable of catching the divergence class that
actually occurs**.

None of the confirmed divergences can corrupt data or crash the process; all of them turn a query
that the row engine answers with `NULL` into a query that fails with an error, or (for ILIKE) flip
a predicate result on non-ASCII text.

---

## 2. Overall verdict

**CONDITIONALLY APPROVED — do not treat Component 2 as "done" until F-001…F-004 and F-012 are addressed.**

* The core numeric/comparison/cast machinery is correct and well tested where it is tested.
* The checkbox flip to `[x]` **overstates** delivery on three counts: `is_fallible` is not *tracked*
  (R05), the `cargo fmt --all -- --check` verification line is false (R46), and the differential
  test suite does not cover the operator/type surface the plan enumerates (R42).
* The four confirmed divergences all violate the component's headline requirement
  ("Zero Semantic Regressions", R47). They are latent today and become user-visible at Component 6.
* Because the evaluator is unreferenced at this commit, the full test suite passing (118 lib +
  145 integration tests, 0 failures) is **not evidence** about the new code beyond its own 4 tests.

---

## 3. Requirement-by-requirement compliance matrix

Requirement IDs are defined in [`REQUIREMENTS.md`](REQUIREMENTS.md). All `file:line` references are
against `src/exec/vec_expr.rs` at `1cbbb70` unless stated otherwise.

| ID | Requirement | Verdict | Evidence |
|---|---|---|---|
| R01 | `from_mir` with `ColId -> slot` map | **MET** | `:492–640`; 1 test (`:4882`) |
| R02 | `from_bound` | **MET** | `:643–750`; exercised by every test and probe |
| R03 | `ColumnarValue::{Array,Scalar,Dynamic}` | **MET** | `:44–53` |
| R04 | Common path in Arrow `ArrayRef` + `Scalar` using `arrow_arith`/`arrow_ord`/`arrow_select` | **MET** | `:15–26` imports; `:1603`, `:1073`, `:2113–2120`, `:1256` |
| R05 | Static `is_fallible` is *tracked* | **PARTIAL** | Function exists `:828`, but is **recomputed per batch** inside the eval loops — **F-006** |
| R06 | Infallible chains run full-width, no slicing | **MET** | `:1437–1441`, `:1493–1497` |
| R07 | Fallible subexpressions run strictly on active rows | **PARTIAL** | Holds for `AND`/`OR`/`CASE`/`COALESCE`/`SUBSTRING`; leaks for `IN` — **F-004** |
| R08 | `eval` | **MET** | `:952` |
| R09 | `eval_array` | **MET** | `:964`; 1 test use |
| R10 | `eval_bool_mask` (`NULL -> false`) | **MET (untested)** | `:979`; **no caller, no test** — F-011; probe-verified correct |
| R11 | `eval_bool_3vl` (nullable 3VL) | **MET (untested)** | `:988`; **no caller, no test** — F-011; probe-verified correct |
| R12 | `Not` via `arrow_arith::boolean::not` | **MET** | `:1280` |
| R13 | `Pos` | **MET**, with NULL-leniency gap | `:1282–1292`; **F-002** |
| R14 | Checked `Neg` (`UInt64 -> Int64`, float `-x`) | **MET**, with NULL-leniency gap | `:1293–1371`; **F-002** |
| R15 | Iterative `And`/`Or` chains via `and_kleene`/`or_kleene` + active-row short-circuit | **MET** | `:1415–1530`; probe `probe_and_chain_leak` |
| R16 | Checked integer `+`/`-`/`*` | **MET** | `:1603–1605` — `arrow_arith::numeric::{add,sub,mul}` **are** the checked kernels (`arrow-arith-60.2.0/src/numeric.rs:26–52`); `map_arith_err` `:1582` maps `ArithmeticOverflow` to the exact scalar message (probe-verified identical) |
| R17 | Checked `div`/`rem` skipping null lanes | **MET** | `:1606–1637` etc.; hand-rolled deliberately so `Mod` keeps the scalar message "modulo by zero" (arrow's `rem` would say "division by zero") |
| R18 | Float `Div`/`Mod` reject `0.0` **and** `-0.0` | **MET** | `:1743`, `:1775` (`y == 0.0` is true for `-0.0`); upstream test `:4400–4416` |
| R19 | Same-type non-float comparisons via `arrow_ord::cmp` | **MET** | `:2111–2175` |
| R20 | Float comparisons via typed `total_cmp` slice loops | **MET** | `:2177–2327`; exhaustive probe: 0 divergences |
| R21 | Cross-numeric exact `SqlNumber::cmp` slice loops | **MET** | `:2329–2426`; exhaustive probe: 0 divergences |
| R22 | `Timestamp` vs `VarChar` via `parse_timestamp_micros` | **MET** | `:2428–2460` |
| R23 | `IsDistinctFrom`/`IsNotDistinctFrom` NULL-safe + float parity | **MET** | `:1928`, `:2183`, `:2259`, `:2401`; exhaustive probe: 0 divergences |
| R24 | `Concat` builds `StringViewArray` with NULL propagation | **MET** (perf gap) | `:2771–2826`; **F-008** |
| R25 | `IsNull`/`IsNotNull` via `NullBuffer` bitmaps | **MET** | `:2466–2490` |
| R26 | `Between`: single `expr` eval + `and_kleene` | **MET** | `:1068–1075` |
| R27 | `InList` pre-hashed constant fast path | **MET** | `:206–291`, `:2588–2651`; floats deliberately excluded `:286–288` |
| R28 | `InList` 3VL Kleene fallback | **MET** | `:2527–2585` |
| R29 | `LIKE`/`ILIKE` on `StringViewArray` `&str` slices | **MET** | `:2670–2733` |
| R30 | Constant-pattern fast paths exact/prefix/suffix/contains | **MET but INCORRECT for ILIKE** | `:310–390`; **F-003** |
| R31 | General path uses `like_match` semantics | **PARTIAL** | Array-vs-array path calls `like_match` `:2725`; constant/scalar paths use a **re-implementation** `:392–429` — **F-003**, **F-010** |
| R32 | `Case` active-row masking, untaken branches never evaluated | **MET** | `:2853–2945`; probe `probe_case_operand_timestamp_leak` |
| R33 | `Case` searched **and** operand forms | **MET** | `:2876–2895`; upstream test `:4798–4816` |
| R34 | `Case` lossless promotion else `Dynamic` | **MET** | `:2950–3026`; `lossless_common_type` correctly excludes `Int64<->Float64` and all `UInt64` mixes |
| R35 | `Cast` 1-for-1 with `coerce_value` | **MET** | `:3200–3611`; **exhaustive 9x9 probe: 0 non-NULL divergences**, including error text |
| R36 | All 9 `ScalarFunc`s vectorized | **MET** | `:3617–3653` |
| R37 | `Dynamic` no precision loss on `u64::MAX` | **MET** | probe `probe_dynamic_u64_precision_and_projection` |
| R38 | `Dynamic` coerces cleanly into a typed `RecordBatch` | **MET** | `:3149–3198`; same probe |
| R39 | Untaken branches never error | **MET** for `AND`/`OR`/`CASE`/`COALESCE`; **NOT MET** for `IN` | **F-004** |
| R40 | Linear-time `LIKE`/`ILIKE` | **NOT MET** (as worded) | `:392–429` is backtracking `O(n·m)`; `:373` uses `windows()` — **F-009** |
| R41 | Module placement + re-exports | **MET** | `src/exec/mod.rs:5,32`; `src/lib.rs:29–36` |
| R42 | Differential tests across **all** operators/types/edge cases | **NOT MET** | 4 tests, `:4236–4885`; **F-012** |
| R43 | `cargo test --locked --all-targets` | **MET** | 118 lib + 145 integration tests, 0 failures |
| R44 | `cargo test --locked --release --all-targets` | **NOT VERIFIED** | run was in progress when the review stopped |
| R45 | `cargo clippy` 0 warnings in touched files | **MET** | 0 warnings in `vec_expr.rs`/`types.rs`; 5 pre-existing warnings in `src/bin/*` and `tests/vectorized_scan_tests.rs` |
| R46 | `cargo fmt --all -- --check` clean (scoped) | **NOT MET** | **F-005** |
| R47 | Zero semantic regressions vs the scalar evaluator | **NOT MET** | F-001, F-002, F-003, F-004 |

**`src/sql/types.rs` delta (behaviour preservation):** verified. The five new `SqlNumber::from_*`
constructors (`types.rs:161–184`) are extracted verbatim from the old `from_value` arms, and
`from_value` (`:186–195`) now delegates to them with identical bodies. `float_to_integer`'s
visibility change (`:424`) is a visibility widening only. **No behaviour change.**

---

## 4. Findings, ranked by severity

### F-001 — Arithmetic eagerly casts whole operand columns, producing a spurious range error where the scalar engine returns `NULL`
* **Severity:** High · **Confidence:** High (CONFIRMED by probe)
* **Location:** `src/exec/vec_expr.rs:1576–1577` (`eval_binary_arith`)
* **Requirement:** R47 / Design Decision 3 ("Zero Semantic Regressions"), R16/R17
* **Description:** `eval_binary_arith` resolves the promoted common type and then converts **both
  entire operands** with `into_array(len, common)` before any NULL masking. `promote_numeric_type`
  maps `(UInt64, Int64)` and `(UInt64, Int32)` to `Int64` (`src/sql/types.rs:140`), so the
  conversion is a narrowing `UInt64 -> Int64` (`:3314–3328`) that raises
  `"integer <v> out of range for INT64"` for any value above `i64::MAX`. The scalar oracle
  (`src/sql/expr.rs:823–826`) returns `NULL` **before** coercing whenever either side of that row
  is `NULL`, so it never sees the out-of-range value.
* **Failure scenario:**
  ```sql
  CREATE TABLE t (u UINT64, i BIGINT);
  INSERT INTO t VALUES (18446744073709551615, NULL);
  SELECT u + i FROM t;
  ```
  Row engine: `NULL`. Vectorized evaluator: `SQL execution error: integer 18446744073709551615 out
  of range for INT64`. The failure is batch-wide: valid rows in the same batch also fail.
* **Evidence:** probe `probe_u64_arith_null_other_side` — 10/10 combinations (`+ - * / %` ×
  `Int64`/`Int32` RHS) diverge:
  `scalar=Ok(["Null"]) vec=Err("SQL execution error: integer 18446744073709551615 out of range for INT64")`.
* **Recommended fix:** compute the row-validity mask (`NullBuffer::union` of both operands) **first**
  and either (a) convert only valid lanes, or (b) pre-zero invalid lanes before the narrowing cast,
  mirroring the null-lane skipping that `:1606–1637` already does for `div`/`rem`. A targeted fix is
  to have `eval_binary_arith` take the union null buffer and pass it into the cast so
  `cast_array`'s `u64::try_from` is only applied to valid rows.
* **Regression test:** differential test asserting `uint64_col OP int64_col` returns `NULL` (not an
  error) when the UInt64 value exceeds `i64::MAX` and the other operand is `NULL`, for all five
  arithmetic operators, and that it still errors when the other operand is non-NULL.

### F-002 — Type errors are raised from the static column type even when every input row is `NULL`
* **Severity:** Medium · **Confidence:** High (CONFIRMED by probe, 87 cases)
* **Locations:**
  * `eval_string_transform` `:3838–3843` (LOWER/UPPER/TRIM)
  * `eval_length` `:3912–3917`
  * `eval_abs` `:4147–4152`
  * `eval_unary` — `Pos` `:1287–1291`, `Neg` `:1365–1370`, `Not` via `into_bool_3vl` `:135–140`
  * `eval_binary_arith` — `promote_numeric_type` failure `:1568–1574`
  * `eval_substring` `:4042–4047`
* **Requirement:** R47, R13, R14, R36
* **Description:** The scalar evaluator is *value-driven*: `eval_expr` matches `Value::Null` first and
  returns `NULL` without ever inspecting the declared type (e.g. `src/sql/expr.rs:475`, `:963`,
  `:1047`, `:824`). The vectorized evaluator is *type-driven*: it dispatches on
  `arr.data_type()` and errors on a mismatch regardless of the null bitmap. The same file gets this
  **right** in two places — `cast_array:3599–3609` returns a null array when
  `arr.null_count() == len`, and `eval_cmp_typed:2075–2107` only errors if a non-NULL pair exists —
  so this is an internal inconsistency, not a deliberate policy.
* **Failure scenario:**
  ```sql
  CREATE TABLE t (a INT);
  INSERT INTO t VALUES (NULL), (NULL);
  SELECT LOWER(a), -a, ABS(a), LENGTH(a), a + 1 FROM t;
  ```
  Row engine: five `NULL` columns. Vectorized evaluator:
  `SQL execution error: LOWER expects VARCHAR, got INT32`.
  Under Component 3's morsel scheduler this additionally becomes **batch-dependent**: whether the
  query fails depends on how rows are partitioned into morsels and which morsel is processed first.
* **Evidence:** probe `probe_all_null_batches` — 87 divergences, all of the form
  `scalar=Ok(["Null","Null"]) vec=Err(...)`, across all 9 types. Probe
  `probe_categorise_binop_diffs` shows the arithmetic sub-case accounts for **all 290** binary-op
  divergence categories (58 distinct messages × 5 arithmetic operators); comparisons and `||`
  contribute **zero**.
* **Recommended fix:** add the `arr.null_count() == len` early return (returning
  `new_null_array` of the expected output type) to each listed site, exactly as `cast_array:3600`
  already does. For `eval_binary_arith`, apply it before the `promote_numeric_type` error.
* **Regression test:** for each of the 9 `DataType`s and each of LOWER/UPPER/TRIM/LENGTH/ABS/
  SUBSTRING/`NOT`/unary `+`/unary `-`/`+`, assert scalar-vs-vectorized equality on an **all-NULL**
  two-row batch.

### F-003 — `ILIKE` ASCII fast paths miss matches on non-ASCII text that Unicode-lowercases to ASCII
* **Severity:** Medium · **Confidence:** High (CONFIRMED by probe, 5 cases)
* **Location:** `src/exec/vec_expr.rs:326–334` (`CompiledLike::compile`), `:355–365`
  (`ExactAsciiCi`, `PrefixAsciiCi`, `SuffixAsciiCi`)
* **Requirement:** R30, R31, R47
* **Description:** When the pattern core is ASCII, `compile` selects a byte-wise
  `eq_ignore_ascii_case` matcher. The scalar oracle `like_match` (`src/sql/expr.rs:1069–1078`)
  instead applies full Unicode `to_lowercase()` to the **text**. Characters whose Unicode lowercase
  is ASCII but whose own bytes are not — U+212A KELVIN SIGN (lowercases to `k`), U+0130
  LATIN CAPITAL I WITH DOT ABOVE (lowercases to `i` + U+0307) — therefore match in the scalar path
  and fail in the vectorized path. `ContainsAsciiCi` `:366–377` is **correct** only because it falls
  back to `text.to_lowercase()` for non-ASCII input; the other three variants have no such fallback.
  The error is one-directional (false negatives only): a byte-wise ASCII-case match implies the
  text bytes are ASCII, whose Unicode lowercase equals their ASCII lowercase.
* **Failure scenario:** `SELECT * FROM t WHERE name ILIKE 'k%'` silently omits rows whose `name`
  begins with U+212A ("KELVIN SIGN"), while the row engine returns them. Silent wrong answers, no error.
* **Evidence:** probe `probe_ilike_unicode`:
  | text | pattern | scalar | vectorized |
  |---|---|---|---|
  | `"\u{212A}"` | `'k'` | `true` | `false` |
  | `"\u{212A}"` | `'k%'` | `true` | `false` |
  | `"\u{212A}"` | `'%k'` | `true` | `false` |
  | `"\u{212A}elvin"` | `'k%'` | `true` | `false` |
  | `"\u{130}x"` | `'i%'` | `true` | `false` |
  (`'%k%'` agrees — the `ContainsAsciiCi` fallback.)
* **Recommended fix:** gate the three ASCII-CI variants on the **text** being ASCII, not just the
  pattern — i.e. give `ExactAsciiCi`/`PrefixAsciiCi`/`SuffixAsciiCi` the same
  `if text.is_ascii() { … } else { text.to_lowercase() … }` fallback that `ContainsAsciiCi` has.
* **Regression test:** differential `LIKE`/`ILIKE` test over a text corpus containing U+212A,
  U+0130, U+017F, U+00DF and U+1E9E against exact/prefix/suffix/contains ASCII patterns.

### F-004 — `IN` list active-row restriction ignores comparison fallibility, so a matched row's error is still raised
* **Severity:** Medium · **Confidence:** High (CONFIRMED by probe)
* **Location:** `src/exec/vec_expr.rs:2546` (`eval_in_list`)
* **Requirement:** R07, R39, R47
* **Description:** `eval_in_list` correctly narrows `active` to rows that are neither `NULL` nor
  already matched, but then decides whether to use that narrowed batch purely from
  `item.is_fallible()`. `is_fallible` describes the *item expression*, not the *comparison of the
  LHS against it*. A `VecExpr::Column` is infallible (`:830`), yet comparing a `Timestamp` LHS with a
  `VarChar` column calls `parse_timestamp_micros` per row (`:2452`) and can fail. The full-width
  branch is taken and the parse error from an **already-matched** row propagates.
* **Failure scenario:**
  ```sql
  CREATE TABLE t (ts TIMESTAMP, s VARCHAR);
  INSERT INTO t VALUES ('1970-01-01 00:00:01', 'garbage'),
                       ('1970-01-01 00:00:00', '1970-01-01 00:00:00');
  SELECT ts IN (TIMESTAMP '1970-01-01 00:00:01', s) FROM t;
  ```
  Row engine: `true, true` (row 1 matches the literal, so `s` is never parsed).
  Vectorized evaluator: `SQL execution error: invalid TIMESTAMP literal 'garbage'`.
* **Evidence:** probe `probe_in_list_timestamp_varchar_leak`:
  `scalar=Ok(["Bool(true)","Bool(true)"])`,
  `vec=Err("SQL execution error: invalid TIMESTAMP literal 'garbage'")`,
  `item.is_fallible() = false`.
  Control probes confirm the analogous paths are **not** affected: `probe_case_operand_timestamp_leak`
  and `probe_and_chain_leak` both agree with the scalar engine, because `eval_case` always restricts
  to `remaining` and `is_fallible` correctly flags a `Timestamp`-vs-`VarChar` `Eq` as fallible (`:866–870`).
* **Recommended fix:** at `:2546` replace `!item.is_fallible()` with a predicate that also requires
  the comparison itself to be infallible — reuse the existing
  `comparable_types_infallible(expr.inferred_type(), item.inferred_type())` helper (`:1243`), i.e.
  `if (!item.is_fallible() && comparable_types_infallible(..)) || active.len() == len`.
* **Regression test:** the `ts IN (ts_literal, varchar_col)` case above, plus the symmetric
  `varchar_col IN (ts_col, …)` ordering.

### F-005 — `cargo fmt --all -- --check` fails, including inside a region this commit rewrote
* **Severity:** Low · **Confidence:** High (CONFIRMED)
* **Location:** `src/lib.rs:28–36` (the `pub use exec::{…}` block rewritten by this commit)
* **Requirement:** R46 — the plan's "Verification" line claims `cargo fmt --all -- --check` scoped to
  modified/new files was run.
* **Description:** `cargo fmt --all -- --check` (rustfmt 1.9.0) reports 124 hunks across 22 files.
  `src/exec/vec_expr.rs` and `src/sql/types.rs` are **clean**, but `src/lib.rs:28` is not:
  `DEFAULT_SPINE_MEM_BUDGET_BYTES` precedes `DEFAULT_SPILL_TRIGGER_RATIO`, which is not rustfmt's
  sort order (`SPIL` < `SPIN`). The commit re-wrapped this exact list, so the verification claim is
  false for a touched file. (Root cause originates in Component 1; this commit propagated it.)
* **Failure scenario:** a CI `fmt --check` gate fails on a commit whose checklist asserts it passes.
* **Recommended fix:** run `cargo fmt` on `src/lib.rs`; separately decide whether the 21 other
  pre-existing files are in scope for a repo-wide reformat.
* **Regression test:** a CI job running `cargo fmt --all -- --check`.

### F-006 — `is_fallible()` is recomputed on every batch instead of being tracked
* **Severity:** Medium · **Confidence:** High (code-confirmed; cost not measured)
* **Locations:** `src/exec/vec_expr.rs:1437` (`eval_and_chain`), `:1493` (`eval_or_chain`), `:2546`
  (`eval_in_list`)
* **Requirement:** R05 — the plan states `VecExpr` "**Tracks** static `is_fallible(&self) -> bool`".
* **Description:** `is_fallible` is a recursive tree walk that itself calls the recursive
  `inferred_type()` (e.g. `:834`, `:843`, `:866`, `:882`, `:905`, `:922`, `:926`). It is invoked from
  inside the per-term / per-item evaluation loops, so for an `N`-term `AND` chain the full
  fallibility analysis is re-derived for every term on **every batch**, giving
  `O(tree_size × depth)` of pure re-analysis per batch. Nothing is memoised: there is no cached
  field on the `VecExpr` variants and no precomputation at lowering time, which is what "tracks"
  implies and what a blueprint-compiled-once/executed-many design requires.
* **Failure scenario:** a `WHERE` clause with many conjuncts over a large table pays this cost once
  per 4 096-row batch for the lifetime of the scan. It is pure overhead — the answer cannot change
  between batches because `VecExpr` is immutable.
* **Evidence:** the three call sites are inside `for term in &terms[1..]` / `for item in list` loops;
  `is_fallible` has no caching. I started a quantification probe but it was not completed, so I
  report this as a confirmed **design deviation** with **unmeasured** magnitude.
* **Recommended fix:** compute fallibility once in `from_mir`/`from_bound` and store it — either a
  `fallible: bool` field on the composite variants, or wrap the tree in a
  `struct CompiledExpr { expr: VecExpr, fallible: Vec<bool> }` keyed by chain position.
* **Regression test:** not a behavioural test; add a benchmark or an assertion that lowering
  populates the cached flag.

### F-007 — Scalar operands in arithmetic are materialised into full-length arrays although Arrow accepts `Datum`
* **Severity:** Medium · **Confidence:** High (code-confirmed; cost not measured)
* **Location:** `src/exec/vec_expr.rs:1576–1577` (`eval_binary_arith`), vs the correct treatment at
  `:2149–2175` (`eval_cmp_array_scalar_arrow`)
* **Requirement:** R04 ("common path stays 100% in Arrow `ArrayRef` + `Scalar`")
* **Description:** `eval_binary_arith` calls `into_array(len, common)` on both operands, so a
  `ColumnarValue::Scalar` becomes an `n`-element array of identical values via
  `value_to_array` (`src/exec/batch.rs:502–541`, which does `vec![v; len]`, and for `VarChar`
  appends `len` string views in a loop). This happens per batch. It is avoidable:
  `arrow_arith::numeric::{add,sub,mul,div,rem}` all take `&dyn Datum`
  (`arrow-arith-60.2.0/src/numeric.rs:27,37,47,60,70`), and the comparison path in this very file
  already uses `Int32Array::new_scalar(..)` for exactly this reason.
* **Failure scenario:** `SELECT price * 2 FROM big_table` allocates and fills a 4 096-element
  `Int64` buffer of `2`s for every batch, defeating the "`Scalar` stays scalar" design goal.
* **Recommended fix:** add an array-vs-scalar path to `eval_binary_arith` that builds a Datum scalar
  (`PrimitiveArray::new_scalar`) for `+`/`-`/`*`, and specialises the hand-rolled `div`/`rem` loops
  on a scalar divisor (which also lets the zero check be hoisted out of the loop).
* **Regression test:** none behavioural; a benchmark asserting `col * 2` does not scale allocations
  with batch size.

### F-008 — `||` has no array-vs-scalar fast path, so `col || 'literal'` allocates ~3 strings per row
* **Severity:** Low · **Confidence:** High (code-confirmed)
* **Location:** `src/exec/vec_expr.rs:2789–2809` (fast path requires **both** sides to be
  `Array(Utf8View)`), falling through to `:2811–2825`
* **Requirement:** R24, R04
* **Description:** The generic loop calls `lhs.value_at(i)` / `rhs.value_at(i)`, which for an
  Arrow column goes through `extract_value_at` and allocates a `Value::VarChar(String)` per row,
  then `format_value` allocates a second `String`, before the result is copied into the builder.
  `eval_fn_concat` (`:3964–3980`) **does** special-case `Array(Utf8View)` and
  `Scalar(Value::VarChar)` — so `CONCAT(s, ':')` is fast while the semantically identical
  `s || ':'` is not.
* **Failure scenario:** `SELECT first_name || ' ' || last_name FROM people` — the most common
  string expression in SQL — takes the slow allocating path on both `||` nodes.
* **Recommended fix:** reuse `eval_fn_concat`'s per-operand dispatch in `eval_binary_concat`, or
  route `BinaryOp::Concat` through `eval_fn_concat` with NULL-propagation semantics layered on top.
* **Regression test:** none behavioural; benchmark.

### F-009 — Documented "zero-allocation" and "linear-time" `LIKE`/`ILIKE` claims are inaccurate
* **Severity:** Low · **Confidence:** High (code-confirmed)
* **Locations:** module doc `src/exec/vec_expr.rs:8`; `like_match_precompiled:392–393`;
  `CompiledLike::matches:383`, `:373`
* **Requirement:** R40 (checklist: "linear-time `LIKE`/`ILIKE`"), module doc claim
* **Description:** Three separate inaccuracies:
  1. `like_match_precompiled:393` does `text.chars().collect::<Vec<char>>()` — one heap allocation
     **per row**.
  2. `matches:383` does `text.to_lowercase()` for the case-insensitive General path — a second
     allocation per row.
  3. The matcher is the same `%`-backtracking algorithm as the scalar `like_match`, which is
     `O(n·m)` worst case, not linear; `ContainsAsciiCi:373` uses `windows(..).any(..)`, also `O(n·m)`.
  The genuinely allocation-free, linear paths are only `Exact`/`Prefix`/`Suffix`/`Contains`
  (case-sensitive) and the ASCII-CI variants.
* **Recommended fix:** correct the module doc and the plan wording, or implement a byte-oriented
  matcher that avoids the per-row `Vec<char>`/`to_lowercase` (e.g. pre-compile the pattern into
  literal segments and scan with `memchr`/`str::find`).
* **Regression test:** n/a (documentation).

### F-010 — The semantic oracle is duplicated into the new file rather than shared
* **Severity:** Medium · **Confidence:** High (CONFIRMED by diff)
* **Locations:**
  | new code | duplicate of | measured |
  |---|---|---|
  | `eval_arith_scalar:1793–1903` | `sql::expr::eval_arith` (`src/sql/expr.rs:823–935`) | 111 lines, **12 diff lines**, all cosmetic (name + 2 refactored returns) |
  | `like_match_precompiled:392–429` | `sql::expr::like_match` (`expr.rs:1068–1115`) | 38 lines, 14 diff lines |
  | `eval_unary_scalar:1377–1409` | the `Unary` arm of `eval_expr` (`expr.rs:472–505`) | ~33 lines |
  | `eval_abs_scalar:4157–4176` | the `Abs` arm of `eval_scalar_func` (`expr.rs:1046–1063`) | ~18 lines |
  | `VecExpr::inferred_type:753–822` | `BoundExpr::inferred_type` (`expr.rs:113–173`) | ~70 lines, one intentional difference (`Neg` of `UInt64 -> Int64`, `:765`) |
  | `VecExpr::Display:1119–1222` | `BoundExpr::Display` (`expr.rs:356–457`) | ~100 lines |
  | `from_mir:492–640` vs `from_bound:643–750` | each other | two parallel ~150-line lowerings |
* **Requirement:** Design Decision 3 / R47 — "Zero Semantic Regressions" is the component's contract,
  and the only thing enforcing it is the test suite flagged as insufficient in F-012.
* **Description:** Roughly 400 lines re-implement logic that already exists in the module designated
  as the oracle. Any future edit to `sql::expr`'s arithmetic, `LIKE`, unary, `ABS` or type-inference
  rules will silently diverge from `vec_expr`. F-003 is exactly this failure mode already realised:
  the `LIKE` re-implementation drifted from `like_match`.
* **Failure scenario:** a bug fix to `eval_arith` (say, a change to float `%` semantics) lands in the
  OLTP path only; the OLAP path keeps the old behaviour and the differential tests pass because the
  edge case is not in their fixed sample set.
* **Recommended fix:** make `sql::expr::{eval_arith, like_match}` and the unary/ABS scalar arms
  `pub(crate)` and call them from `vec_expr`'s scalar/`Dynamic` fallbacks; factor the shared
  `inferred_type`/`Display` logic; collapse `from_mir`/`from_bound` onto one internal builder
  parameterised by the column resolver.
* **Regression test:** a test asserting `eval_arith_scalar` and `sql::expr::eval_arith` agree on a
  shared fixture table (and ideally deleting one of them).

### F-011 — Dead and untested public API surface
* **Severity:** Low · **Confidence:** High (CONFIRMED)
* **Locations:** `ColumnarValue::into_array_inferred:99–124`; `VecExpr::eval_bool_3vl:988`;
  `VecExpr::eval_bool_mask:979`; `pub enum ConstInSet:195`; `pub enum CompiledLike:295`;
  `pub fn bool_3vl_to_mask:183`
* **Requirement:** R10, R11
* **Description:** `into_array_inferred` has **zero** references anywhere in the crate, including
  tests (verified: the only occurrence of the identifier is its own definition). `eval_bool_3vl` and
  `eval_bool_mask` likewise have no callers and no test coverage, even though R10/R11 name them as
  deliverables and the plan earmarks `eval_bool_3vl` for Component 5's `Mark { is_in: true }`.
  Because everything is `pub` inside a `pub mod`, `dead_code` lint cannot flag any of it.
  `ConstInSet`, `CompiledLike` and `bool_3vl_to_mask` are internal mechanisms exposed as crate
  public API (`fdb::exec::vec_expr::*`) without being re-exported or needed by callers.
* **Failure scenario:** `into_array_inferred` ships unexercised; its `Dynamic` type-promotion branch
  (`:107–122`) has never been executed, and it is the only place that uses
  `promote_numeric_type` to unify a `Dynamic` column — a plausible Component 5/6 call site.
* **Recommended fix:** add direct unit tests for all three methods (I verified `eval_bool_3vl`/
  `eval_bool_mask` behave correctly via probe `probe_bool_3vl_surface`, including on an empty batch;
  `into_array_inferred` remains unexercised), and narrow `ConstInSet`/`CompiledLike`/
  `bool_3vl_to_mask` to `pub(crate)`.
* **Regression test:** per-method unit tests, including `into_array_inferred` over `Dynamic` with
  mixed `Int32`/`Float64` values and over an all-NULL `Dynamic`.

### F-012 — The differential test harness cannot detect the divergence class that actually occurs
* **Severity:** Medium · **Confidence:** High (CONFIRMED)
* **Location:** `src/exec/vec_expr.rs:4187–4226` (`assert_scalar_vec_equiv`), tests `:4236`, `:4338`,
  `:4517`, `:4685`, `:4706`
* **Requirement:** R42
* **Description:** Two structural blind spots:
  1. `(Err(_), Err(_)) => {}` (`:4218`) passes without comparing error kind or message. Error-text
     parity — which the `CAST` 1-for-1 requirement (R35) and the `"division by zero"` /
     `"modulo by zero"` distinction depend on — is never asserted.
  2. The oracle is "scalar row-by-row result" vs "vectorized batch result", so whenever a fixture
     batch contains **any** row that errors in both engines, the whole comparison collapses to
     `(Err, Err)` and every other row in that batch goes unchecked. This is precisely why
     F-001/F-002 went undetected: they only show up on batches where *no* row errors scalar-side.
  Coverage gaps versus the explicit R42 list:
  * No all-NULL batch cases (→ F-002 invisible).
  * No `UInt64` × `Int64`/`Int32` arithmetic cases at all (→ F-001 invisible). `u64::MAX` appears
    only in comparisons (`:4267`, `:4281`) and in unary `Neg` (`:4507`).
  * No non-ASCII `ILIKE` corpus (→ F-003 invisible). The only ILIKE fixtures are `%HÉLLO%` and
    `%ALICE\_100\%%`, both of which land on the `General` path, never on the ASCII-CI fast paths.
  * No `Timestamp`-vs-`VarChar` item inside an `IN` list (→ F-004 invisible).
  * `-NaN`/payload NaNs are covered for `Float64` only (`:4238–4240`); `Float32` uses plain
    `f32::NAN` (`:4265`), so the `widen_float` NaN-payload transform (`types.rs:232–243`) is
    never differentially exercised.
  * `Float32` arithmetic is never tested (the arithmetic fixture schema `:4339–4344` has no
    `Float32` column); `i32::MIN`/`i32::MAX` arithmetic overflow is never tested (only `Int64`).
  * `IsDistinctFrom`/`IsNotDistinctFrom` against an untyped `NULL` literal (`:1944–1978`) untested.
  * `eval_bool_mask`, `eval_bool_3vl`, `into_array_inferred` untested (F-011).
  * No sliced-`RecordBatch` test and no 0-column-batch test (both correct — I verified by probe —
    but unprotected against regression).
* **Recommended fix:** make `assert_scalar_vec_equiv` compare `Err` **messages**; add a second
  helper that asserts "scalar succeeded on every row ⟹ vectorized succeeds with the same values",
  and drive both from a generated matrix over all 9 `DataType`s × all operators × NULL patterns
  rather than hand-written fixtures. The probes in `review/1cbbb70/probes/` are a working starting
  point — they are structured exactly this way and found all four confirmed divergences.
* **Regression test:** this finding *is* the test work.

### F-013 — `VecExpr::Binary{And|Or}` deep-clones both subtrees on every batch
* **Severity:** Low · **Confidence:** High (code-confirmed)
* **Location:** `src/exec/vec_expr.rs:1019–1029`
* **Description:** `eval_non_empty` handles `VecExpr::Binary { op: And }` by building a temporary
  slice `&[left.as_ref().clone(), right.as_ref().clone()]` — a full recursive clone of both operand
  trees, per batch. This branch is unreachable through the supported constructors (`from_mir:517–540`
  and `from_bound:660–675` always collapse `And`/`Or` into `AndChain`/`OrChain`), so it is dead code
  that nonetheless carries an unbounded per-batch cost if anyone ever constructs a `VecExpr` by hand
  — which the `pub enum` invites.
* **Recommended fix:** either make the chain collapsing an enforced invariant (remove `And`/`Or`
  from the `Binary` variant's legal ops, or normalise in a constructor) or rewrite the branch to
  borrow instead of clone.
* **Regression test:** `assert!(matches!(VecExpr::from_bound(&and_expr), VecExpr::AndChain(_)))` —
  partially present at `:4701`.

### F-014 — `from_mir` mixes `Err` and panic for the two ways a column can be unresolvable
* **Severity:** Low · **Confidence:** High (code-confirmed)
* **Location:** `src/exec/vec_expr.rs:499–509`
* **Description:** A `ColId` absent from `col_slots` yields a clean
  `Error::SqlPlan("internal error: unresolved ColId …")` (`:499–503`), but the very next line
  indexes `cols[c.0 as usize]` unchecked (`:504`), so a `cols` slice shorter than the `ColId` panics.
  This matches the repo's existing idiom (`src/sql/ir/mod.rs:1208`, `src/sql/opt/rewrite.rs:308`),
  so it is consistent with convention — but inconsistent *within the same expression*, and the
  function already has a `Result` to use.
* **Recommended fix:** `cols.get(c.0 as usize).ok_or_else(|| Error::SqlPlan(..))?`.
* **Regression test:** `from_mir` with a slot map referencing a `ColId` beyond `cols.len()` returns
  `Err`, not a panic.

---

## 5. Missing or incomplete functionality

1. **R05 — `is_fallible` is not *tracked*.** Implemented as an on-demand recursive analysis; see F-006.
2. **R42 — the differential test suite does not cover the enumerated surface.** Eight specific gaps
   listed in F-012.
3. **R46 — the `fmt` verification claim is false** for a file this commit rewrote; see F-005.
4. **R10/R11 deliverables are unexercised** — `eval_bool_mask`/`eval_bool_3vl` have no caller and no
   test; `into_array_inferred` has neither; see F-011.
5. **R40 — "linear-time `LIKE`/`ILIKE`" is not achieved** by the General path; see F-009.
6. Nothing else in the Component 2 breakdown was found to be *absent*. All 16 `VecExpr` variants,
   all 4 `eval*` entry points, all 9 `ScalarFunc`s, both lowering paths, and the complete
   `coerce_value` cast matrix are implemented.

---

## 6. Regression risks

| Risk | Mechanism | Trigger point |
|---|---|---|
| **Queries that returned `NULL` start failing** | F-001, F-002 — the vectorized path errors where the row engine returned `NULL` | Component 6 cutover makes every `SELECT` go through `VecExpr` |
| **Non-deterministic query failure** | F-002 is evaluated per batch from the static type, so whether a query fails depends on how rows are partitioned into morsels and which morsel errors first | Component 3's parallel morsel scheduler |
| **Silent wrong answers on `ILIKE`** | F-003 returns `false` instead of `true`; no error is raised | Any `ILIKE` with a constant ASCII pattern over non-ASCII data |
| **Whole-batch error amplification** | Every hand-rolled kernel aborts the batch on the first offending row. This matches row semantics for a full projection, but **not** when a downstream `LIMIT` would have stopped before that row | `LIMIT`/`TopK` pushdown in Components 4–6; worth an explicit test there |
| **Oracle drift** | F-010 — ~400 duplicated lines of `sql::expr` logic with no cross-check | Any future edit to `sql::expr` arithmetic/`LIKE`/unary/`ABS` |
| **Per-batch overhead** | F-006, F-007, F-008 | Measurable only once Components 3–6 drive real scans |
| **`src/sql/types.rs` blast radius** | The `SqlNumber::from_*` refactor touches a type used by hash joins and the index key encoder | Verified behaviour-preserving; **no** risk identified |

---

## 7. Test coverage gaps

Covered in detail in F-012. Summary of what is **not** tested at `1cbbb70`:

* all-NULL batches (any operator, any type)
* `UInt64` arithmetic against `Int64`/`Int32`
* non-ASCII `ILIKE` against constant ASCII patterns
* `Timestamp`-vs-`VarChar` comparison nested inside an `IN` list
* `Float32` arithmetic; `Int32` overflow; `Float32` NaN payloads
* `IsDistinctFrom`/`IsNotDistinctFrom` vs untyped `NULL` literals
* `eval_bool_mask`, `eval_bool_3vl`, `into_array_inferred`
* sliced `RecordBatch` inputs; 0-column batches (both verified correct by probe, but unprotected)
* error-message parity anywhere (the harness discards it)
* `from_mir` beyond one trivial `(x > 5)` lowering — in particular its `AndChain`/`OrChain`,
  `InList` const-set, and `Like` const-pattern lowering branches

The plan assigns the formal test deliverable to **Component 7**, so these are gaps against R42's
Component-2 wording, not against a missing Component-7 obligation. They are nevertheless the reason
four real defects shipped undetected.

---

## 8. Architectural concerns

1. **Oracle duplication (F-010)** is the dominant concern: the component's contract is behavioural
   equivalence with `sql::expr`, and it chose to copy rather than call. F-003 is that risk already
   materialised.
2. **Two parallel lowering paths** (`from_mir`, `from_bound`) must stay in sync forever. They are
   structurally identical today; only `from_mir` returns `Result`.
3. **Two parallel `inferred_type` implementations** with one intentional divergence (`Neg` of
   `UInt64`) and no test pinning that divergence.
4. **Value-driven vs type-driven NULL handling is inconsistent inside the file.** `cast_array` and
   `eval_cmp_typed` implement the lenient semantics; the unary, scalar-function and arithmetic
   kernels do not (F-002). There is no single documented rule.
5. **Mechanical duplication inside the file.** `eval_arith_arrays:1592–1791` is five near-identical
   ~45-line blocks; `eval_cmp_f32_total`/`eval_cmp_f64_total` (`:2177–2327`) are two near-identical
   ~75-line blocks; `eval_unary`'s `Neg` has five. The file already uses macros for exactly this
   (`scatter_prim!:3029`, `build_prim!:3154`), so the inconsistency is a choice, and each copy is an
   independent place for a NULL-lane or `total_cmp` bug to hide.
6. **Public API surface is too wide** (F-011): `ConstInSet`, `CompiledLike` and `bool_3vl_to_mask`
   are implementation details exposed as `fdb::exec::vec_expr::*`, which also defeats `dead_code`
   detection.
7. **`unreachable!()` used as a type-system substitute** at `:2249`, `:2325`, `:1789`, `:2350`,
   `:2456`, `:3806`, `:2745`, `:2748`. Every one is sound today (I traced each dispatch), but they
   convert a future dispatch refactor from a compile error into a panic in a query path.
8. **No `Send`/`Sync` assertion.** Component 3 will share `&VecExpr` across `std::thread::scope`
   workers. `VecExpr` contains only owned data so it is `Send + Sync` by derivation, but nothing
   pins that (a `static_assertions`-style check would).

---

## 9. Prioritized remediation plan

| # | Action | Addresses | Why this order |
|---|---|---|---|
| 1 | Mask invalid lanes before the promoted-type cast in `eval_binary_arith` | **F-001** | Highest severity; turns valid queries into errors |
| 2 | Add the `null_count() == len` lenient early-return to the 7 type-dispatch sites | **F-002** | Largest confirmed divergence surface (87 cases); also removes a morsel-order nondeterminism before Component 3 lands |
| 3 | Give `ExactAsciiCi`/`PrefixAsciiCi`/`SuffixAsciiCi` the non-ASCII fallback | **F-003** | Only finding that returns *wrong answers* silently |
| 4 | Gate `eval_in_list`'s full-width branch on `comparable_types_infallible` too | **F-004** | Small, local, one-line-ish fix |
| 5 | Rework `assert_scalar_vec_equiv`: compare error messages; add a "scalar all-rows-OK ⟹ vec OK" mode; drive from a generated type × operator × NULL matrix | **F-012** | Must land **with** 1–4 or the same class recurs; probes in `review/1cbbb70/probes/` are reusable |
| 6 | `cargo fmt` `src/lib.rs`; add a `fmt --check` CI gate | **F-005** | Trivial; restores trust in the verification checklist |
| 7 | Precompute/cache `is_fallible` at lowering time | **F-006** | Plan conformance + removes per-batch re-analysis before the scheduler amplifies it |
| 8 | Add Datum-scalar fast paths to arithmetic; share `eval_fn_concat`'s dispatch with `||` | **F-007, F-008** | Pure performance; do before Component 3 benchmarking sets a baseline |
| 9 | Make `sql::expr::{eval_arith, like_match, …}` `pub(crate)` and delete the copies; unify `from_mir`/`from_bound` and the two `inferred_type`s | **F-010** | Largest long-term payoff; safest once 5 is in place |
| 10 | Add unit tests for `eval_bool_mask`/`eval_bool_3vl`/`into_array_inferred`; narrow `ConstInSet`/`CompiledLike`/`bool_3vl_to_mask` to `pub(crate)` | **F-011** | Cheap |
| 11 | Normalise away the `Binary{And\|Or}` branch; make `from_mir`'s `cols` lookup checked; macro-ise the five duplicated arithmetic/comparison blocks | **F-013, F-014, §8.5** | Cleanup |
| 12 | Correct the module doc and plan wording on `LIKE` allocation/complexity | **F-009** | Documentation honesty |

---

## 10. Review coverage and remaining uncertainties

### What I verified myself, and how
See [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md) for the per-region table. All executable evidence
came from differential probe modules appended to a throwaway worktree at `1cbbb70`
(`cargo test --lib`); the sources are archived in [`probes/`](probes/). The application code in
`/home/gigid/dev/fdb` was never modified.

Exhaustive sweeps that found **no** divergence (strong positive results):
* 9 × 9 `DataType` × 14 operators × 4 NULL patterns × boundary-value samples, batch-level
  comparison — divergences only in the F-001/F-002 arithmetic classes; **comparisons and `||` clean**.
* 9 × 9 `CAST` matrix including error text — **0 non-NULL divergences**.
* Sliced `RecordBatch` (offset 3, len 4) across comparison / arithmetic / cross-numeric / `IN`
  const-set paths — correct.
* 0-column batches with short-circuited fallible branches and parameters — correct.
* `Dynamic` `u64::MAX` round-trip and projection into `UInt64`/`Float64`/`VarChar` — correct.
* `eval_bool_3vl` / `eval_bool_mask` 3VL semantics incl. empty batch — correct.
* Parameter and column out-of-bounds error text — identical to scalar.

### False positives I eliminated (do not re-report these)
* **Integer overflow error mapping.** I suspected `arrow_arith::numeric::add` returned
  `ComputeError`, which `map_arith_err:1582` would not translate. It returns `ArithmeticOverflow`
  (`arrow-arith-60.2.0/src/numeric.rs:743`) and the probe confirmed byte-identical messages
  (`"INT64 arithmetic overflow"`) for `+`, `-`, `*`.
* **`arrow_arith::numeric::{add,sub,mul}` are not the checked kernels.** They are
  (`numeric.rs:26`); `*_wrapping` are the unchecked ones. R16 is met despite the plan naming
  `add_checked`.
* **`x IN (10, 'abc')` type-mixing.** Diverges per row but **not** at batch level: the scalar engine
  errors on any non-NULL unmatched row, which is exactly the condition under which the vectorized
  engine errors. Probe `probe_inlist_and_shortcircuit`: 0 divergences. (The *real* `IN` defect is
  F-004, which needed a `Timestamp`/`VarChar` item to expose.)
* **`CASE` operand-form and `AND`-chain analogues of F-004.** Both correctly restricted; probes
  `probe_case_operand_timestamp_leak` and `probe_and_chain_leak` agree with the scalar engine.
* **`CASE WHEN <non-bool>` under `FALSE AND …`.** `eval_and_chain`'s `any_unresolved` check
  (`:1428–1435`) short-circuits before the term is touched; outcomes match exactly.
* **`CASE`/`COALESCE` literal widening** (`Int32(3)` → `Int64(3)` / `Float64(3.0)`). This is the
  plan's own "lossless type promotion" (R34); `lossless_common_type:2950` correctly refuses the lossy
  unifications, and the executor coerces to the declared column type regardless.
* **`cast_array`'s `else if let Value::Int32(n) = float_to_integer(..)?` pattern** (`:3394`,
  `:3405`, `:3416`) looks like it could silently skip a push and desynchronise buffer length from the
  null buffer. It cannot: `float_to_integer` (`types.rs:424–441`) returns either the exactly-matching
  variant or `Err`. No length mismatch is reachable.
* **`from_mir`'s `cols[c.0]` indexing** is the established repo idiom, not a new hazard (downgraded
  to F-014, Low).

### Not verified — explicitly open
1. **R44 — `cargo test --locked --release --all-targets`.** Still unverified. The run was in flight
   when the review stopped and was aborted by the scratch worktree being torn down; its output is
   only `could not write output to .../target/release/deps/...: No such file or directory` for 9
   targets — filesystem errors from the removed directory, **not** compile or test failures in the
   code. `R43` (debug, same worktree, same code) passed with 118 lib + 145 integration tests and 0
   failures, so a release failure is unlikely but has not been demonstrated.
2. **The planned specialized subagent fan-out did not run.** One of five (plan compliance) was
   launched and killed before output; the other four — functional correctness #2, architecture /
   duplication, cross-module integration, test quality, performance / concurrency — were never
   started. Everything in this report is single-reviewer work, so there is **no independent
   corroboration** of my findings or of the areas I declared clean.
3. **Security, authentication, authorization.** Not reviewed. My assessment is that this component
   has no security surface — it is a pure function of `(&RecordBatch, &[Value])` with no I/O, no
   `unsafe` other than the two documented `*_unchecked` view reconstructions at `:3786` and `:3798`
   (whose stated invariant — only adding nulls, never altering views — holds), and no
   attacker-controlled allocation sizing beyond batch width. **This is an inspection-level opinion,
   not a completed security review.**
4. **Concurrency.** No shared mutable state exists at `1cbbb70`, and `VecExpr` is immutable, so there
   is nothing to race. I did **not** assert `VecExpr: Send + Sync` or review how Component 3 will
   share it.
5. **Performance magnitude for F-006, F-007, F-008.** Code-confirmed and backed by the Arrow API
   signatures, but **unmeasured** — the quantification probe was interrupted. Do not quote a
   percentage.
6. **Fuzz-scale differential testing.** My sweeps are exhaustive over *type pairs and operators* but
   use fixed value samples (boundaries, zeros, NaNs, long/short string views). A randomised
   generator over expression *trees* (nested `CASE`/`COALESCE`/`IN`/chains of depth > 2) was not run,
   and that is where the remaining `is_fallible` leaks of the F-004 shape would live. **I consider
   this the highest-value unfinished verification work.**
7. **`src/exec/batch.rs` (Component 1) dependencies** — `value_to_array`, `extract_value_at`,
   `rows_to_record_batch`, `zero_col_record_batch`, `arrow_type_to_fdb` — were read where
   `vec_expr` relies on them but **not independently audited**; they were reviewed under `46612f7`.
8. **`docs/`** was not updated by this commit. The plan does not require it for Component 2, and I
   did not assess whether `docs/ARCHITECTURE.md` / `docs/SQL.md` now understate the engine.
9. **Pre-existing repo hygiene, out of scope but noted:** `tests/zz_ir_probe.rs` and
   `tests/zz_recursion.rs` are committed review-probe artifacts (added in `b21b820`, "review/5035d3c"),
   not Component 2's doing.

### Environment
Rust toolchain with `rustfmt 1.9.0`; `arrow-* 60.2.0` (`arrow-arith-60.2.0` inspected directly for
kernel semantics). Review worktrees were created under the session scratchpad at `1cbbb70` and the
user's working tree was left untouched.
