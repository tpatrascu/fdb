# Component 2 verification matrix

Original IDs and wording are available in [REQUIREMENTS.md](REQUIREMENTS.md). `PENDING` denotes a current-tree obligation. Audit evidence establishes the starting point for the final integration review.

| Requirements | Findings | Remediation or retained behavior | Regression and current evidence | Status |
|---|---|---|---|---|
| R01–R03 | F-010, F-014 | MIR and bound lowering, three columnar representations | Milestone 2 passed valid and checked-error MIR lowering, shared bound inference, and the Dynamic projection regressions. | VERIFIED |
| R04 | F-007, F-008 | Arrow scalars and borrowed UTF-8 views | Gates 2 and 4 passed scalar arithmetic and concatenation with borrowed input views. Allocation paths reviewed. | VERIFIED |
| R05–R08, R12, R15, R32, R39 | F-004, F-006, F-013, F-015 | Operation-aware fallibility and branch selection | Gate 1 passed 12 evaluator tests and 303 debug tests. Includes mixed masks, nested short-circuiting, metadata sharing, and direct/lowered boolean construction. | VERIFIED |
| R09–R11 | F-011, F-016 | Typed projection and two predicate conversion APIs | Gate 5 passed direct boolean and inferred conversion tests and 25 related vectorized/optimizer tests. | VERIFIED |
| R13–R14, R16–R18 | F-001, F-002, F-007, F-010 | Checked numeric evaluation and NULL-first dispatch | Gate 2 passed 18 evaluator and 19 SQL, SQL numeric and vectorized tests. Later scalar sharing re-runs these checks. | VERIFIED |
| R19–R23, R25–R26, R35 | F-012 | Arrow comparisons, exact numeric comparisons, NULL distinctions, bitmap tests, BETWEEN and checked casts | Gate 7 passed type-pair, signed and payload NaN, untyped NULL, and 81 cast-pair coverage. Existing BETWEEN fixtures still pass. | VERIFIED |
| R24 | F-008 | `||` borrowed string concatenation with NULL propagation | Gate 4 passed `binary_concat_broadcasts_strings_over_sliced_views` and the existing SQL `CONCAT` regression. | VERIFIED |
| R27–R28 | F-004, F-006, F-012 | Prehashed `IN` and Kleene fallback | Gates 1 and 7 passed active-row comparison, nullable list fallback, and cached MIR set coverage. | VERIFIED |
| R29–R31 | F-003, F-009, F-010 | Shared LIKE literals and wildcard semantics | Gate 3 passed fixed Unicode results and independent small-pattern reference parity. | VERIFIED |
| R40 | F-009 | Literal-only linear matching, precomputed wildcard anchoring, and borrowed case-sensitive and ASCII text | Complexity review confirms a higher worst-case bound for mixed `_` patterns and full Unicode lowercase allocation. | DEFERRED |
| R33–R34, R36–R38 | F-002, F-010, F-012, F-015–F-017 | CASE promotion, all scalar functions, and exact Dynamic projection | Milestone 1 passed nested overflow, rounding, root promotion, and large UINT64 coverage. Gates 5 and 7 passed inferred conversion, scalar function and nested branch coverage. | VERIFIED |
| R41 | F-011 | Re-exports and intentional module visibility | Gate 5 retains VecExpr and ColumnarValue exports and direct-construction payloads. Low-level mask helper is private. | VERIFIED |
| R42 | F-012 and all behavior findings | Success and error differential checks | Gate 7 passed 39 evaluator tests, including the nine new differential cases, in addition to the matcher reference tests from gate 3. | VERIFIED |
| R43 | — | Debug all-targets suite | Final `cargo test --locked --all-targets` passed 331 tests, including eight concurrency cases. | VERIFIED |
| R44 | — | Release all-targets suite | Final `cargo test --locked --release --all-targets` passed 331 tests, including eight concurrency cases. | VERIFIED |
| R45 | — | Changed-file lint and type checking | Final `cargo clippy --locked --all-targets` reproduced ten baseline diagnostics outside changed files. `cargo check --locked --all-targets` passed. | VERIFIED |
| R46 | F-005 | Scoped formatting | Scoped rustfmt passed all five source files. Full `cargo fmt --all -- --check` reported the same 121 baseline diffs. The audited crate-root export block was fixed before remediation. | VERIFIED |
| R47 | F-001–F-004, F-010, F-012, F-015–F-017 | Exact scalar semantics within tested expression contracts | Gates 1–7 passed the regression and differential suites. Batch order among distinct row errors remains an implementation detail. | VERIFIED |
