# Audit report: `df94f14`

**Split database, binder, pipeline, spill and circuit modules and move unit tests**

- **Target:** `df94f1490d3b396e54c82f04513542a50298a9f9` (2026-12-18 16:20:12 +0200), range `df94f14^..df94f14`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, step A6, part 1 ("Decompose the 6 Largest Monoliths")
- **Method:** A script split the Rust code before and after this commit into statements and compared both sets. It ignored comments, `use` lines, visibility and module paths. Each remaining difference was read. Queries and CPU instructions were compared with `aa6dcce`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit only moves code. All 117,856 statements exist after it as before. The differences are 63 new module lines and `impl` headers, longer paths, and line breaks that the formatter chose. No public name disappeared. The same 956 tests exist and pass.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:split` | `src/db/`, `src/dbsp/circuit/`, `src/exec/pipeline/{agg,join,window,scheduler,sort}/`, `src/exec/spill/`, `src/sql/binder/`, `src/sql/ir/inline.rs` and others | R-01, R-02 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The six largest files become modules, each file without tests has at most 1,500 lines | `sub:split` | Met | the longest is `src/exec/spill/run_file/writer.rs` with 1,472 lines | – |
| R-02 | No change in behavior | `sub:split` | Met | same statements, same results | – |

Shared code for the two kinds of transactions (`TxnOps`), which the same part of the plan asks for, comes with the next commit (`833d573`).

## 4. Canonical findings

None.

## 5. Prioritized remediation plan

Nothing to do.

## 6. High-leverage adversarial and differential tests to add

None. For later commits that only move code, a check like the one above is stronger than reading the diff.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `df94f14`, debug build, programs started four at a time | 954 passed, 0 failed, 1 ignored, as at `aa6dcce` |
| 400 random queries with 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 91 and 0 (before: 90 and 0) |
| CPU instructions of five sets of queries, optimized build, against `aa6dcce` | the same within 2 percent |

The two open findings of `review/aa6dcce` are unchanged.

**Not verified**

- Comments, which the script ignores.
