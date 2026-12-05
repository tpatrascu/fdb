# Component 2 remediation progress

Baseline revision `5281c7c665b9832a62594b646f3bade69e11e40f` on `main`, tracking `origin/main`. The tracked tree and index were clean. Existing untracked files were `.codex/config.toml`, `.codex/agents/sol_remediator.toml` and `.codex/agents/luna_verifier.toml`. Preserve all three files. The audit inputs match their tracked baseline blobs.

The workspace Cargo and rustc report version `1.95.0`, target `x86_64-unknown-linux-gnu`. Independent Luna High baseline validation passed build, debug tests, release tests and Clippy. Both test profiles passed 296 tests with zero failures or ignores. Clippy emitted 10 existing diagnostics. Global formatting failed with 121 hunks across 20 files, including zero crate-root hunks. The raw logs are under `/tmp/fdb-baseline-xOvZ4W`. No product files have changed.

| Finding | Severity | Status | Batch/dependencies | Scope and evidence |
|---|---|---|---|---|
| F-001 | High | VERIFIED | 2, after expression contracts | Sol remediation specialist, GPT-6.2 Sol High by role. Arithmetic NULL masking and mixed-type casts. Gate 2 passed. |
| F-002 | Medium | VERIFIED | 2, with F-001 | Sol remediation specialist, GPT-6.2 Sol High by role. NULL-first dispatch and SUBSTRING precedence. Gate 2 passed. |
| F-003 | Medium | VERIFIED | 3, with shared LIKE | Sol remediation specialist, GPT-6.2 Sol High by role. Unicode lowercase on ASCII pattern fast paths. Gate 3 passed. |
| F-004 | Medium | VERIFIED | 1 | Sol remediation specialist, GPT-6.2 Sol High by role. IN comparison fallibility. Gate 1 passed. |
| F-005 | Low | ALREADY_RESOLVED | Final format review | Baseline rustfmt produced no `src/lib.rs` hunks. Scoped audit finding resolved before remediation. |
| F-006 | Medium | VERIFIED | 1, with F-004 | Sol remediation specialist, GPT-6.2 Sol High by role. Immutable compile-time properties in the evaluator and compiled planner call sites. Gate 1 passed. |
| F-007 | Medium | VERIFIED | 2, with F-001 | Sol remediation specialist, GPT-6.2 Sol High by role. Scalar numeric operands stay scalar. Gate 2 passed. |
| F-008 | Low | VERIFIED | 4 | Sol remediation specialist, GPT-6.2 Sol High by role. Borrowed scalar and UTF-8 view concatenation. Gate 4 passed. |
| F-009 | Low | DEFERRED | 3, with F-003 | Sol remediation specialist, GPT-6.2 Sol High by role. Gate 3 verified matcher correctness and the literal path. Universal R40 time and allocation guarantees remain unmet. |
| F-010 | Medium | VERIFIED | 3, with F-003 | Sol remediation specialist, GPT-6.2 Sol High by role. Shared scalar semantics and lowering contracts. Gate 3 passed. |
| F-011 | Low | VERIFIED | 5, after metadata and scalar contracts | Sol remediation specialist, GPT-6.2 Sol High by role. Direct predicate API coverage and internal helper visibility. Gate 5 passed. |
| F-012 | Medium | VERIFIED | 7, after behavior fixes | Sol remediation specialist, GPT-6.2 Sol High by role. Stronger differential oracle and nine new matrix tests. Gate 7 passed. |
| F-013 | Low | VERIFIED | 1, with boolean evaluation | Sol remediation specialist, GPT-6.2 Sol High by role. Direct boolean nodes use borrowed operands. Gate 1 passed. |
| F-014 | Low | VERIFIED | 6, after common lowering changes | Sol remediation specialist, GPT-6.2 Sol High by role. Checked metadata access. Milestone 2 passed. |
| F-015 | Medium | VERIFIED | 1, with F-004/F-006 | Sol remediation specialist, GPT-6.2 Sol High by role. Nested CASE fallibility and full-width safe CASE/COALESCE branches. Gate 1 passed. |
| F-016 | Medium | VERIFIED | 5, with F-011 | Sol remediation specialist, GPT-6.2 Sol High by role. Inferred Dynamic conversion rejects incompatible and lossy mixtures. Gate 5 passed. |
| F-017 | High | VERIFIED | 2b, after arithmetic | Sol remediation specialist, GPT-6.2 Sol High by role. Nested branches retain exact per-row types and root output still promotes losslessly. Milestone 1 passed. |

Gate 1 changed `src/exec/vec_expr.rs` and `src/sql/planner.rs`. Gates 2 and 2b changed only the evaluator and repeated the previous unit regressions. Milestone 1 passed after batch 2b. Milestone 2 passed after batch 6, covering the scalar sharing, concatenation, API and MIR changes. Gate 7 passed the strengthened differential suite. The final system-wide gate passed 331 tests in each profile and two doctests, with build, type check, lint and scoped formatting verified. Repository-wide formatting reproduced the baseline drift. F-009’s full R40 guarantee is the remaining partial disposition. The accepted source blobs, tests and checks are recorded in [the log](REMEDIATION_LOG.md) and [the final report](REMEDIATION_REPORT.md).
