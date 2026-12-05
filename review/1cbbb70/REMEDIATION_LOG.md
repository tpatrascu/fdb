# Component 2 remediation log

## Baseline and scope

- The audit snapshot predates the SQL vectorized cutover. The current planner directly constructs `VecExpr` for filters and joins in addition to lowering MIR, and the scan, spool and join paths already use the public predicate APIs. Remediation must cover both construction paths and live consumers.
- Started independent baseline validation with the runtime's `luna_verifier` role, GPT-6 Luna High as defined by the role. The local orchestrator configuration requests GPT-6.2 Sol High. The active parent session exposes no host model or reasoning-effort attestation, and it cannot change its own model from the task prompt.
- Assigned F-015 for incomplete fallibility classification and unconditional sub-batch selection in `CASE` and `COALESCE`. Its increment is coupled to F-004/F-006. A cast or comparison can fail even when each child expression evaluates successfully.
- The original report and coverage matrix disagree about the release test outcome. Use the report's detailed interrupted-run record for historical evidence, and run release validation on current source.
- All audit inputs and original plan are read-only for this remediation. Baseline-wide formatting drift will be distinguished from R46 formatting of changed regions.

## Independent baseline results

The Luna verifier ran the following commands against clean tracked revision `5281c7c665b9832a62594b646f3bade69e11e40f`. The three untracked user configuration files were present before and after the checks. Raw evidence is in `/tmp/fdb-baseline-xOvZ4W`.

| Command | Exit | Evidence |
|---|---|---|
| `cargo fmt --all -- --check` | 1 | 121 hunks across 20 files. No diff for `src/lib.rs` or `src/exec/vec_expr.rs`. F-005 is already resolved in the audited region. |
| `cargo build --locked` | 0 | Build passed. |
| `cargo test --locked --all-targets` | 0 | 296 passed, zero failed or ignored. |
| `cargo clippy --locked --all-targets` | 0 | Ten diagnostics across `src/page/mod.rs`, `src/wal/manager.rs`, `src/wal/recovery.rs`, `src/bin/pax-inspect.rs`, `src/bin/pax-bench.rs`, `tests/vectorized_scan_tests.rs`, and `tests/mvcc_tests.rs`. |
| `cargo test --locked --release --all-targets` | 0 | 296 passed, zero failed or ignored. |

Commit `35ca13c7859e91c752c6db96e879569563cbba8f` corrected the crate-root export order reported by F-005. The current baseline confirms the scope-specific resolution.

## Batch 1 before implementation

Luna ran three regression tests on the baseline implementation plus test-only blob `1c5d4b149447ddfa52c48e68862a8c8d3fff2965` in `src/exec/vec_expr.rs`. `cargo test --locked --lib` with each of `exec::vec_expr::tests::in_comparison_uses_only_unmatched_rows`, `exec::vec_expr::tests::boolean_short_circuit_masks_runtime_case_conversion`, and `exec::vec_expr::tests::and_short_circuit_masks_nested_case_comparison` compiled and failed as expected, exit 101 in each case. The first and third tests reported an invalid timestamp on an inactive row. The second reported predicate conversion of an inactive `INT64` value. Logs are at `/tmp/fdb-prefx-gate-9qWChw`. An initial check stopped before execution because it compared the provided Git object ID with SHA-256. The actual run verified the intended Git object ID.

## Additional scope confirmed by inspection

- F-016 records that the unused public `into_array_inferred` can produce an all-NULL array from heterogeneous non-NULL data. In addition, `promote_numeric_type` is an arithmetic rule and can select a target that loses an integer's precision. Preserve explicit projection and check inferred conversion with F-011.
- F-017 records loss of row-specific checked arithmetic when `assemble_segments` promotes a mixture of `Int32` and `Int64` before an enclosing operator evaluates it. The fix needs to preserve nested semantics and the original requirement for lossless output materialization.

## Batch 1 integration review

The change is integrated in place in `src/exec/vec_expr.rs` and `src/sql/planner.rs`. Lowering computes properties bottom-up and stores them in immutable shared nodes. The current planner's four manually assembled conjunctions and index-join equality predicates compile their composite roots. Boolean conversion and comparison use runtime type guarantees in addition to the child evaluator's fallibility. `CASE` and `COALESCE` may evaluate safe mixed-row branches at full batch width and gather their chosen results. Branches with batch-dependent types or fallible operations still receive selected input rows. Manual binary boolean variants borrow their children and retain the same SQL 3VL merge behavior.

`VecExpr::Compiled` is a new enum variant returned for lowered composites. Existing constructors and normal evaluation methods remain available. Callers that exhaustively pattern-match the public enum need to handle the variant. The new compile-time `Send + Sync` assertion covers shared pipeline use. Fixed-arity malformed direct scalar calls produce `SqlExec` when reached. The scoped formatter ran on the evaluator before the integrated independent gate.

Luna High verified gate 1 against evaluator blob `cdec20d577f14dcc86a83970cc402344ad76c93b` and planner blob `2e986988a94afe069625c9a9e75fcbf7327a8ce1`. All six checks exited 0. `cargo test --locked --lib exec::vec_expr::tests` passed 12 tests, `cargo test --locked --all-targets` passed 303 tests, `cargo build --locked` succeeded, `cargo clippy --locked --all-targets` reproduced the ten baseline diagnostics outside the modified sources, `rustfmt --edition 2024 --check src/exec/vec_expr.rs src/sql/planner.rs` passed, and `git diff --check` passed. Logs are at `/tmp/fdb-batch1-gate-n7GNky`. Accepted cumulative source and diff were saved at `/tmp/fdb-remediation-batch1.NBYfzl`. F-004, F-006, F-013 and F-015 are accepted. Batch 2 and the following milestone will re-run related tests.

## Batch 2 before implementation

Luna High ran `cargo test --locked --lib exec::vec_expr::tests:: -- --nocapture` against the accepted batch 1 product and tests-only evaluator blob `881dcc37e2ee9da40c88ec51adee7296f334cafe`. Twelve prior tests passed and four new tests failed as expected, exit 101. The failures were `arithmetic_narrowing_uses_only_non_null_pairs` (range error on an inactive `UInt64` lane), `unsupported_arithmetic_requires_a_non_null_pair` (rejected unsupported types with no non-NULL pair), `typed_nulls_propagate_before_unary_and_function_dispatch` (unary positive rejected all-NULL `BOOL`), and `substring_checks_non_null_input_before_start_and_length` (NULL start suppressed the input type error). Raw evidence is at `/tmp/fdb-batch2-prefx-o5ccFL/targeted-nocapture.log`.

## Batch 2 integration review

The arithmetic dispatcher tests pair validity where unsupported promotion or unsigned narrowing can fail. The same checked cast handles direct conversion and arithmetic's combined validity mask. Arrow `Datum` retains one value for scalar operands. Division and remainder use typed Arrow native checked operations through null-aware unary and binary application. This preserves signed-zero errors and the scalar integer modulo-by-zero message. Unary and function type errors require a non-NULL input, and `SUBSTRING` validates a present string input before working on later arguments. The batch intentionally keeps existing error reporting order when distinct rows both fail, because parallel SQL pipelines do not guarantee a query-wide first-error row. Single active failures and their messages have direct coverage.

Batch 2 touches only `src/exec/vec_expr.rs`. It re-runs the gate 1 evaluator tests as part of the next integrated gate. The relevant integration suites are vectorized execution, SQL, and SQL numeric behavior.

Gate 2 accepted evaluator Git blob `b3a8a2a99d0b726b771b894564515a458063a7fb`, with the same planner as gate 1. `cargo test --locked --lib exec::vec_expr::tests:: -- --nocapture` passed 18 tests, including all four pre-fix failures and added coverage for scalar operand order and active-lane arithmetic errors. The Luna turn stopped after writing the successful test log to `/tmp/fdb-batch2-integrated-fvuUon/targeted.log` because the runtime reported a usage limit. A fresh Luna specialist completed the remaining checks after the limit reset. `cargo test --locked --test vectorized_exec_tests --test sql_tests --test sql_numeric_tests` passed 19 tests. `cargo clippy --locked --all-targets` reproduced the ten baseline diagnostics at the same locations. `rustfmt --edition 2024 --check src/exec/vec_expr.rs src/sql/planner.rs` and `git diff --check` passed. The second set of logs uses `/tmp/fdb-batch2-integrated-*_20261205.log`. The arithmetic Sol specialist also encountered the usage limit after handing off the frozen code. No model substitution was required. The accepted source and cumulative diff are in `/tmp/fdb-remediation-batch2.mo1dgx`.

## Batch 2b before implementation

Luna High independently reproduced F-017 on tests-only evaluator blob `3c2c95101daf35f3b2951189df2e8aac5cec5497`. `cargo test --locked --lib exec::vec_expr::tests::mixed_integer_branches_preserve_checked_arithmetic -- --exact` and `cargo test --locked --lib exec::vec_expr::tests::nested_float_branches_keep_row_precision_until_projection -- --exact` each exited 101 with one failing test. The mixed batch suppressed `INT32` overflow in both integer branch forms. Nested float evaluation returned `Float64(16777217.0)` where the scalar returned `Float32(16777216.0)`. Logs are `/tmp/fdb-f017-mixed-integer-pre-fix_20261205.log` and `/tmp/fdb-f017-nested-float-pre-fix_20261205.log`.

## Batch 2b integration review

`CASE` and `COALESCE` preserve exact branch types during internal evaluation. Homogeneous branch results still scatter into typed Arrow arrays. Heterogeneous results keep per-row values for enclosing operations. When a branch expression itself is the requested result, `eval` may promote losslessly, including a losslessly unifiable Dynamic result returned by another branch expression. `eval_array` keeps explicit target coercion at the projection boundary. The root and nested paths share segment assembly. Regression tests cover `INT32` overflow at mixed and singleton widths, `FLOAT32` rounding before typed projection, root promotion through nested branches, and exact mixed `UINT64` values.

## Milestone 1 accepted

Luna High verified the cumulative gate at evaluator blob `8875528fb4932953ccdf7fb17ca51b748efd362b` and planner blob `2e986988a94afe069625c9a9e75fcbf7327a8ce1`. All six checks exited 0. `cargo test --locked --lib exec::vec_expr::tests` passed 20, including both F-017 regressions. `cargo test --locked --all-targets` passed 311. `cargo build --locked`, `cargo clippy --locked --all-targets`, `rustfmt --edition 2024 --check src/exec/vec_expr.rs src/sql/planner.rs`, and `git diff --check` passed. Clippy had the ten baseline diagnostics outside modified sources. Logs match `/tmp/fdb-f017-integrated-*_20261205.log`. The cumulative diff and source snapshot are under `/tmp/fdb-remediation-milestone1.0yKjgx`.

Projection continues to use `eval_array` and declared target types. Existing aggregate, sort, window, and join evaluation handles exact Dynamic values. In particular, sort and window use their Dynamic comparison paths and TopK uses its full-sort fallback on mixed runtime keys. That fallback occurs for more mixed nested arithmetic outputs, and its throughput was not benchmarked. Predicate and planner integration from gate 1 remains covered by the cumulative test suite.

## Batch 3 before implementation

Luna High ran `cargo test --locked --lib exec::vec_expr::tests::ilike_unicode_across_pattern_sources_and_string_views -- --exact` on evaluator blob `216931081aa2058b6e7bcea613aaba71e3ece84a`, with the milestone 1 product implementation. The test compiled and exited 101. For `text ILIKE 'k'` the vector evaluator returned false on the Kelvin sign `K`. The fixed expected result and the scalar evaluator both returned true. The raw log is `/tmp/fdb-f003-ilike-unicode-pre-fix_20261205.log`.

## Batch 3 integration review

Both SQL paths use `src/sql/expr/like.rs`. Prepared literal patterns use borrowed comparison windows or literal search. General patterns are split into fixed-width segments around `%`. Segment anchors use KMP and match validation respects UTF-8 code points, escapes, and Unicode lowercase. Vector pattern columns reuse preparation buffers. Arithmetic, unary and ABS value fallbacks now call the scalar operations. Both lowering entry points share expression construction and compile their properties directly. Shared inference and display helpers retain the intentional vectorized `UINT64` negation inference and expression spelling.

The audit's unqualified complexity and zero-allocation comments were corrected in the implementation. Literal-only matching has a linear bound in text plus pattern length. General patterns containing `_` can still require `O(n * m)` work. Case-sensitive matching and ASCII `ILIKE` borrow row text. Non-ASCII `ILIKE` may allocate during full-string lowercase, including context-sensitive final sigma. The original R40 wording remains in scope and its unconditional guarantee is open. Published exact matching with arbitrary single-character wildcards also uses a different, more complex algorithm with an `O(n log m)` bound. [Clifford and Clifford, Simple deterministic wildcard matching](https://ora.ox.ac.uk/objects/uuid%3A52d9d11c-60ca-499a-bdaf-8324fd03b8a1)

The compatibility re-export keeps `fdb::exec::vec_expr::CompiledLike` and its previous construction variants. The new prepared variant carries opaque state, which means downstream exhaustive matches on the enum need a matching arm.

Luna High verified gate 3 at evaluator `6bec267103e8184cea8d7170b6cecc9b9314ffcf`, scalar expression `105bc4301b5c5d7d362294230ac5f7d9afeb1434`, matcher `273ce3c6405bdf5e32e2aa4ef1cd1c34d6eba242` and unchanged planner `2e986988a94afe069625c9a9e75fcbf7327a8ce1`. `cargo test --locked --lib` passed 165 tests and `cargo test --locked --all-targets` passed 314. The new named tests cover Unicode across constant, parameter and column patterns, a fixed small-pattern reference matcher, and preserved inference and spelling on shared lowering. `cargo build --locked`, `cargo clippy --locked --all-targets`, and `git diff --check` exited 0. Clippy had the ten baseline diagnostics at the same locations. `cargo fmt --all -- --check` exited 1 with output byte-for-byte identical to the baseline. Logs match `/tmp/fdb-batch3-integrated-*_20261205.log`. The cumulative source snapshot and tracked diff are in `/tmp/fdb-remediation-batch3.U5CqK6`.

F-003 and F-010 are accepted. F-009's documented optimizations and semantic correctness passed the gate. The stronger unconditional time and allocation requirement is deferred. Its remaining work has no dependency on the concatenation, API, MIR error handling, or differential suite batches.

## Gate 4 accepted

For `||`, string views and broadcast string literals now feed the same builder loop with borrowed operands in both orders. The output uses a reusable scratch buffer and preserves NULL propagation. SQL `CONCAT` still ignores NULL arguments. `binary_concat_broadcasts_strings_over_sliced_views` checks both operand orders, offsets, NULL and empty values, and inline and overflow UTF-8. Allocation removal was confirmed by inspection of the path. Throughput was not benchmarked.

Luna High verified evaluator blob `e9cc56390618a18396268be62ceb0dc27653949c`, with other sources at gate 3 identities. `cargo test --locked --lib exec::vec_expr::tests` passed 23 tests and `cargo test --locked --test vectorized_exec_tests --test sql_tests` passed 11. `cargo clippy --locked --all-targets` reproduced the ten baseline diagnostics outside modified code. `rustfmt --edition 2024 --check src/exec/vec_expr.rs` and `git diff --check` passed. All five commands exited 0. Logs match `/tmp/fdb-f008-integrated-*_20261205.log`. The cumulative source snapshot and tracked diff are in `/tmp/fdb-remediation-batch4.Th6x98`.

## Batch 5 before implementation

Luna High ran `cargo test --locked --lib exec::vec_expr::tests::inferred_array_rejects` on tests-only evaluator blob `d2573f0dc6f7303746716cec1da733636fe38871`. Both new tests compiled and failed as expected, exit 101. `into_array_inferred` returned successful output on incompatible values and on a numeric mixture that rounded a large `UINT64`. The explicit typed cast succeeded as intended. The raw log is `/tmp/fdb-f016-inferred-array-pre-fix_20261205.log`.

## Batch 5 integration review

`into_array_inferred` now distinguishes empty or all-NULL data from incompatible types and checks the exact numeric value before implicit promotion to `FLOAT64`. This retains exact mixed numeric conversions and treats integer range errors as checked conversions. Explicit projection continues to use the declared target and its usual cast rules. The two predicate entry points have direct coverage for NULL, true, false and empty inputs, including typed and scalar results. The legacy `CompiledLike` and `ConstInSet` types stay public for direct construction of the enum variants that contain them. The lower-level `bool_3vl_to_mask` helper became module-private. External callers can use `ColumnarValue::into_bool_mask` for conversion or `VecExpr::eval_bool_mask` for predicate evaluation.

Luna High verified gate 5 at evaluator blob `4c9d8c2e0e71bbd5180a70bed9cc47ee5440c789`. `cargo test --locked --lib exec::vec_expr::tests` passed 29, including all six batch 5 tests and both pre-fix failures. `cargo test --locked --test vectorized_exec_tests --test sql_optimizer_tests` passed 25, covering affected scans, filters and mark joins. `cargo clippy --locked --all-targets` reproduced ten baseline diagnostics, `rustfmt --edition 2024 --check src/exec/vec_expr.rs` passed and `git diff --check` passed. All five commands exited 0. Logs match `/tmp/fdb-batch5-integrated-*_20261205.log`. The cumulative evaluator and tracked diff are in `/tmp/fdb-remediation-batch5.RISq0M`.

## Batch 6 integration review

Inspection independently confirmed that `VecExpr::from_mir` checked the slot map and then indexed the metadata vector without a bounds check. The implementation uses a checked lookup and reports missing metadata as `Error::SqlPlan`, retaining the separate unresolved-slot error. The defensive regression checks both errors against the patched implementation. Verification uses code inspection and the safe post-fix unit test for this finding.

## Milestone 2 accepted

Luna High verified gate 6 at evaluator `76ef473d495a4eb52fb40b1c31b1206ca6dbec80`, planner `2e986988a94afe069625c9a9e75fcbf7327a8ce1`, scalar expression `105bc4301b5c5d7d362294230ac5f7d9afeb1434` and matcher `273ce3c6405bdf5e32e2aa4ef1cd1c34d6eba242`. `cargo test --locked --lib exec::vec_expr::tests` passed 30, including `from_mir_reports_missing_column_metadata_and_unresolved_slot`. `cargo test --locked --all-targets` passed 322. `cargo build --locked`, `cargo clippy --locked --all-targets`, `rustfmt --edition 2024 --check src/exec/vec_expr.rs src/sql/expr.rs src/sql/expr/like.rs src/sql/planner.rs` and `git diff --check` all exited 0. Clippy had only the ten baseline diagnostics. Logs match `/tmp/fdb-milestone2-integrated-*_20261205.log`. The cumulative source snapshot and tracked diff are in `/tmp/fdb-remediation-milestone2.naPjwT`.

The shared scalar helpers affect row-oriented point and constant evaluation as well as vector fallbacks. Existing SQL, optimizer, index and vectorized pipeline tests passed against the common lowering and display helpers. The two MIR error forms remain distinct and the static plan resolves columns before evaluating Arrow batches. The matcher uses local preparation scratch for row-dependent patterns and immutable prepared state for shared plans. F-014 is accepted and milestone 2 has no pending dependent gate. The R40 limitation remains open independently of these contracts.

## Gate 7 accepted

The differential harness checks error variants and exact messages. For a batch with multiple per-row errors it requires the batch error to match one of those signatures, checks each failing row alone and then compares the successful rows together. This keeps detection of mixed-row errors while reflecting that the evaluator can encounter failures in a different order than row-by-row execution. Existing focused tests also assert intended root promotion and Arrow representation directly.

Nine new tests exercise the 16 binary operators over all 81 type pairs with NULL combinations, all 81 cast pairs with boundary values, unary operators and scalar functions, signed and signaling `FLOAT32` NaN ordering across widths, untyped NULL distinctness, Unicode `SUBSTRING` on sliced views, MIR boolean chains and cached pattern or membership nodes, zero-column batches, and nested `CASE`/`COALESCE` error masking. Gate 7 added test code only.

Luna High verified evaluator blob `96b0f9765cd4d57f2965d6995832b80fc1ec934a` and differential module `57be62d50beed4ccfeefb5f370603b86eb8c19dd`, with other code at milestone 2 identities. `cargo test --locked --lib exec::vec_expr::tests::` passed all 39 tests. `cargo clippy --locked --all-targets` reproduced ten baseline diagnostics, `rustfmt --edition 2024 --config skip_children=true --check src/exec/vec_expr.rs src/exec/vec_expr/tests/differential.rs` passed and `git diff --check` passed. All four commands exited 0. Logs match `/tmp/fdb-f012-integrated-*_20261205.log`.

## Final integration inspection

- The execution path still constructs expressions through MIR or bound lowering before shared plan use. Compiled properties and constant patterns are immutable. Parameter values and matcher scratch are local to evaluation, and prepared execution retains schema-version, view-registration and index checks before using slot and type metadata.
- Scan and join filters consume the predicate mask contract. Nullable marks still use the 3VL result. Projection applies the declared target type after nested values complete. Aggregate, sort and window code can consume Dynamic values, with the established full-sort fallback for mixed TopK keys.
- Evaluator errors propagate through the pipeline. `SqlBatchStream` releases its owned read transaction on completion and error, and dropping its guard releases the same resource. Query cancellation, transaction state, WAL and recovery entry points, authorization scope, and persisted schemas and configuration receive no implementation changes from this patch.
- Resource review found no new unsafe blocks or dependencies. Scalar numeric and text operands avoid full-batch representation or owned row copies on their typed paths. The general wildcard matcher and non-ASCII normalization retain the documented R40 limitations. Mixed-type nested results can take the existing Dynamic paths. Throughput impact was reviewed structurally and was not benchmarked.
- The audit and original plan files match the baseline revision. The user-supplied untracked `.codex` configuration and specialist definitions remain present. Final verification used the same five source blobs accepted at gate 7.

## Final gate accepted

Luna High reported matching identities before and after the full command sequence. The Git revision is `5281c7c665b9832a62594b646f3bade69e11e40f`. The tested source blobs are `96b0f9765cd4d57f2965d6995832b80fc1ec934a` (evaluator), `57be62d50beed4ccfeefb5f370603b86eb8c19dd` (differential tests), `2e986988a94afe069625c9a9e75fcbf7327a8ce1` (planner), `105bc4301b5c5d7d362294230ac5f7d9afeb1434` (scalar expressions) and `273ce3c6405bdf5e32e2aa4ef1cd1c34d6eba242` (matcher).

`cargo build --locked`, `cargo check --locked --all-targets`, `cargo test --locked --all-targets`, `cargo clippy --locked --all-targets`, `rustfmt --edition 2024 --config skip_children=true --check src/exec/vec_expr.rs src/exec/vec_expr/tests/differential.rs src/sql/expr.rs src/sql/expr/like.rs src/sql/planner.rs`, `git diff --check`, `cargo test --locked --doc`, and `cargo test --locked --release --all-targets` all exited 0. Both all-targets suites passed 331 tests with zero failed or ignored, including eight concurrency tests each. Both doctests passed. Clippy reproduced ten baseline diagnostics outside the changed files. `cargo fmt --all -- --check` exited 1 with 121 entries, and its complete log was byte-for-byte identical to the baseline.

The independent logs are in `/tmp/fdb-final-luna-c3EMSv`. The orchestrator inspected the logs, reconciled all 47 requirements, and confirmed accepted regression evidence on the final source. R40 stays deferred in part and the production-readiness assessment records that scope. See [the final report](REMEDIATION_REPORT.md).
