# Component 2 remediation report

## Executive summary and verdict

The vectorized SQL expression evaluator now applies NULL and short-circuit rules before operations that can fail, shares scalar semantic helpers with the row evaluator, and preserves each row’s numeric type until the enclosing expression finishes. These changes apply to the current SQL push-pipeline implementation as well as direct evaluator calls. All incremental gates and both architectural milestones passed. The final debug and release suites passed 331 tests each on the same source.

The remediation is **conditionally conformant**. The audited query correctness issues are resolved. R40’s unconditional time and text-allocation guarantee for general `LIKE` and `ILIKE` remains open. The original implementation plan and audit evidence retain their baseline contents.

## Finding dispositions

The audit recorded **14 original findings**. Twelve have verified fixes and one was already resolved at the starting revision. One has a verified partial fix and a deferred remainder. Three additional findings were confirmed during this remediation and all three passed their gates. The total is **15 verified resolutions**, one already resolved, one partially deferred, zero invalid and zero blocked.

| Finding | Severity | Disposition | Result |
|---|---|---|---|
| F-001 | High | VERIFIED | Arithmetic casts respect the validity of both operands. |
| F-002 | Medium | VERIFIED | Typed NULL rows follow value-driven unary and function semantics, including `SUBSTRING` argument ordering. |
| F-003 | Medium | VERIFIED | Constant, parameter and row-sourced `ILIKE` patterns share full Unicode behavior. |
| F-004 | Medium | VERIFIED | `IN` runs fallible comparisons only on unmatched non-NULL rows. |
| F-005 | Low | ALREADY_RESOLVED | Commit `35ca13c` corrected the audited export block. The checkout baseline and final scoped formatter confirm the resolution. |
| F-006 | Medium | VERIFIED | Lowering caches operation-aware properties for repeated batch evaluation. |
| F-007 | Medium | VERIFIED | Typed arithmetic keeps one value for scalar operands. |
| F-008 | Low | VERIFIED | `||` borrows string-view and scalar operands in either order. |
| F-009 | Low | DEFERRED IN PART | Literal search and common allocation paths improved. General mixed-wildcard runtime and full Unicode lowercase allocations still exceed the unconditional R40 target. |
| F-010 | Medium | VERIFIED | Scalar semantics, operator inference and display, and MIR/bound construction use shared logic. |
| F-011 | Low | VERIFIED | Public boolean methods have direct and integration coverage. The lower-level conversion became module-private. Direct construction payload types retain their public paths. |
| F-012 | Medium | VERIFIED | Differential tests compare error signatures and separately check successful and failing rows. |
| F-013 | Low | VERIFIED | Manual binary boolean evaluation borrows its terms. |
| F-014 | Low | VERIFIED | MIR lowering reports missing column metadata and unresolved slots as distinct planning errors. |
| F-015 | Medium | VERIFIED | Nested `CASE` conversions and comparisons are classified accurately. Type-stable infallible branches can use full-width input. |
| F-016 | Medium | VERIFIED | Inferred Dynamic materialization rejects incompatible types and checks exact numeric conversion. |
| F-017 | High | VERIFIED | Checked integer overflow and `FLOAT32` rounding remain row-specific through nested branches. |

## Requirements, architecture and deployment

The [verification matrix](VERIFICATION_MATRIX.md) maps all 47 original requirements to the implementation, tests and evidence. The [remediation plan](REMEDIATION_PLAN.md), [progress register](REMEDIATION_PROGRESS.md) and [execution log](REMEDIATION_LOG.md) retain dependency ordering, sources, commands and tested Git identities.

- MIR and bound lowering compile static type and fallibility metadata bottom-up. The planner compiles its manually assembled predicates, and runtime decisions include conversion and comparison errors as well as child evaluation. Safe full-width operations still produce Arrow output. [Evaluator](../../src/exec/vec_expr.rs), [planner](../../src/sql/planner.rs)
- Arithmetic preserves checked errors and scalar operands. Nested branches keep per-row types, root branch expressions can promote losslessly, and typed projection applies the requested coercion at the boundary. Dynamic values retain wide integers until an explicit cast or an exact inferred conversion. [Evaluator](../../src/exec/vec_expr.rs)
- Scalar point and constant evaluation and vector fallbacks share scalar arithmetic, unary, ABS, and pattern operations. The canonical matcher compiles literals and wildcard segments and reuses runtime preparation storage for row-dependent patterns. [Scalar expressions](../../src/sql/expr.rs), [matcher](../../src/sql/expr/like.rs)
- Prepared execution retains schema-version, view and index validation before using its cached plan. Compile-time `Send + Sync` coverage and multi-worker SQL tests exercise shared-plan use. Projection, filtering, mark joins, and Dynamic sort and aggregate paths use the existing execution contracts. [SQL session](../../src/sql/mod.rs), [vectorized integration tests](../../tests/vectorized_exec_tests.rs)
- Existing database files, WAL, catalog and configuration remain compatible. Deployment is a rebuild of the same Rust package using its existing lockfile. Downstream exhaustive matches on `VecExpr` and `CompiledLike` must cover the new opaque `Compiled` and `Prepared` variants. Callers of the former standalone `bool_3vl_to_mask` can use `ColumnarValue::into_bool_mask` or `VecExpr::eval_bool_mask`. Heterogeneous nested results can now surface as the existing `ColumnarValue::Dynamic` variant.

## Regression tests

The patch adds **35 tests** to the 296-test baseline. The regression and differential suites include the following coverage.

| Area | Coverage |
|---|---|
| Active rows and compilation | Both comparison orientations for `IN`, nested boolean and `CASE` conversion, direct binary booleans, `COALESCE`, compiled metadata sharing, function arity and `Send + Sync`. |
| Arithmetic and NULL handling | Both operand orders, mixed `UINT64` and signed types, sliced inactive lanes, active range errors, integer overflow and modulo errors, signed zero, all nine typed NULL families and `SUBSTRING` argument ordering. |
| Nested types | Mixed and singleton overflow, `FLOAT32` rounding, root lossless materialization, declared projection and exact large mixed `UINT64` values. |
| Patterns and text | Fixed Unicode results, small independent pattern reference, constant, parameter and column patterns, escapes, uppercase overlaps, and borrowed concatenation of sliced inline and overflow text. |
| APIs and MIR | Direct nullable and nonnullable predicate methods, empty input, lossy and incompatible inferred casts, exact numeric mixtures, and missing metadata versus missing slots. |
| Differential matrix | All 16 binary operators across all 81 data-type pairs and NULL combinations, all 81 cast pairs, payload NaNs, untyped NULL distinctness, scalar functions, sliced Unicode, MIR lowering, zero-column row counts and nested short circuits. [Differential tests](../../src/exec/vec_expr/tests/differential.rs) |

Independent pre-fix checks matched the expected audit divergences for branch fallibility, arithmetic and typed NULL behavior, Unicode `ILIKE`, inferred conversion, and nested branch types. F-014 was confirmed by inspection and tested defensively after the checked lookup was in place. The log records the failing and passing commands and raw output locations.

## Validation and integration

The starting revision was `5281c7c665b9832a62594b646f3bade69e11e40f`. The tracked tree and index were clean, with three pre-existing untracked `.codex` configuration files. Rust and Cargo were both `1.95.0` on `x86_64-unknown-linux-gnu`. The baseline passed 296 tests in each profile, emitted ten existing Clippy diagnostics, and reported 121 global rustfmt hunks in 20 files. The audit’s historical release outcome conflicted across its documents, so the baseline and final release gates use current repeatable commands.

| Integration gate | Outcome |
|---|---|
| Gate 1 | 12 evaluator and 303 debug tests passed, with build, lint and scoped format verified. |
| Gate 2 | 18 evaluator and 19 related SQL and vectorized tests passed. |
| Gate 2b and milestone 1 | 20 evaluator and 311 debug tests passed. Root projection, worker sharing and nested type semantics were checked together. |
| Gate 3 | 165 library and 314 debug tests passed. Both SQL execution paths and the shared matcher passed the integrated gate. |
| Gate 4 | 23 evaluator and 11 related SQL and vectorized tests passed. |
| Gate 5 | 29 evaluator and 25 optimizer and vectorized tests passed. |
| Gate 6 and milestone 2 | 30 evaluator and 322 debug tests passed. Common lowering, scan, join and projection consumers were revalidated. |
| Gate 7 | All 39 evaluator tests passed, including the nine new differential cases. |
| Final system-wide | Build, type check, debug, release, doctests, Clippy, scoped formatting and whitespace checks passed. Global rustfmt reproduced the baseline drift. |

| Final command | Result |
|---|---|
| `cargo build --locked` | Passed. |
| `cargo check --locked --all-targets` | Passed. |
| `cargo test --locked --all-targets` | 331 passed, zero failed or ignored. |
| `cargo clippy --locked --all-targets` | Passed with ten baseline diagnostics outside the changed files. |
| `cargo fmt --all -- --check` | Exit 1. Its output is byte-for-byte identical to the baseline. |
| `rustfmt --edition 2024 --config skip_children=true --check src/exec/vec_expr.rs src/exec/vec_expr/tests/differential.rs src/sql/expr.rs src/sql/expr/like.rs src/sql/planner.rs` | Passed. |
| `git diff --check` | Passed. |
| `cargo test --locked --doc` | Two passed, including one compile-fail test. |
| `cargo test --locked --release --all-targets` | 331 passed, zero failed or ignored. The optimized build took 17m 27s. |

Final raw output is in `/tmp/fdb-final-luna-c3EMSv`. The final review traced static plans, predicates, nullable mark joins, Dynamic consumers and error propagation through streamed query cleanup. The patch stays within SQL expression evaluation, predicate lowering and their tests. Both profiles passed existing parallel, streaming, transaction and recovery tests, including all eight concurrency tests.

## Remaining risks and production readiness

- Literal-only pattern matching is linear in text plus pattern length. General segments containing `_` can take `O(n * m)` work. Case-sensitive matching and ASCII `ILIKE` borrow input text. Non-ASCII `ILIKE` may allocate during exact Unicode normalization. These limitations keep R40 partially open and can increase CPU or memory use for complex valid patterns.
- Mixed nested arithmetic can now produce exact Dynamic values. Downstream TopK can use its existing full-sort fallback on mixed runtime keys. The performance impact and the size of the arithmetic and concatenation improvements were not benchmarked.
- SQL execution can report any applicable error when different rows fail in the same execution. Individual failed rows preserve the tested scalar error variant and message, and the differential suite checks successful rows independently.
- The audited correctness changes passed incremental and final validation in both profiles. The final tree is suitable for the verified correctness and compatibility scope. Full production sign-off against the original plan remains conditional on R40’s general matcher guarantee.

## Changed files and model routing

- [src/exec/vec_expr.rs](../../src/exec/vec_expr.rs) and [src/exec/vec_expr/tests/differential.rs](../../src/exec/vec_expr/tests/differential.rs) contain evaluator changes and differential coverage.
- [src/sql/expr.rs](../../src/sql/expr.rs) and [src/sql/expr/like.rs](../../src/sql/expr/like.rs) contain shared operators and Unicode matching.
- [src/sql/planner.rs](../../src/sql/planner.rs) compiles the planner’s directly assembled predicates for repeated execution.
- The five `review/1cbbb70` remediation documents contain the plan, progress, log, matrix and report. Original audit artifacts and existing `.codex` files were preserved.

Runtime specialist roles used GPT-6.2 Sol High for implementation and GPT-6 Luna High for routine verification. The local orchestrator configuration requests GPT-6.2 Sol High. The parent runtime did not expose a model or effort attestation. One Luna turn and one Sol handoff encountered a usage limit after the batch 2 targeted log was written. A fresh Luna specialist completed the remaining checks after the limit reset, with the original code snapshot and requested role. The report distinguishes successful checks, expected pre-fix failures, baseline drift and the partial R40 result.
