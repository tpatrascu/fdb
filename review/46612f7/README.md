# Review of `46612f7` — Phase 3, Component 1

Independent audit of `ExecutionConfig`, `ExecutionStats` and `ExecBatch`
(`src/exec/batch.rs`, `src/exec/mod.rs`, `src/db.rs`, `src/lib.rs`).

**Verdict: ACCEPT WITH REQUIRED REMEDIATION.** 19 confirmed findings — 0 Critical,
4 High, 8 Medium, 7 Low. No fixes were applied; no application code was modified.

| Document | Contents |
|---|---|
| [`REPORT.md`](REPORT.md) | The audit: executive summary, verdict, all 18 findings with evidence and fixes, regression risks, test gaps, architectural concerns, prioritized remediation plan, and what could not be verified |
| [`REQUIREMENTS.md`](REQUIREMENTS.md) | 98 decomposed Component 1 requirements, each with a verdict and `file:line` evidence |
| [`CHANGE_INVENTORY.md`](CHANGE_INVENTORY.md) | Every changed file, the public API added, the breaking change, and affected consumers |
| [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md) | What this review covered, to what depth, and every verification command run |
| [`probes/`](probes/) | Executable reproductions of all findings + the mutation-testing results |
| [`logs/`](logs/) | Raw captured output: debug tests, release tests, doctests, clippy, fmt, probes |

## The short version

The live surface is correct. The `DbConfig::scan` → `DbConfig::exec` cutover is complete
in `src/` and `tests/`, all seven config fields carry the spec's exact defaults, and
`ExecBatch`'s weight-lockstep contract survives a 300-trial randomized differential fuzz
(plus a 200-trial 0-column pass) and five mutation probes. Debug and release suites, clippy and fmt are all clean at this
commit, with zero clippy warnings in any touched file.

Four High findings all sit in `ExecBatchCoalescer`, the one delivered piece that no later
component ended up calling:

- **C1-F01** `push()` after `finish()` silently discards rows and returns `Ok`.
- **C1-F02** a failed `concat` destroys buffered rows, then `finish()` reports success.
- **C1-F03** `concat` retains N× the source view buffers; `filter`/`slice` retain all of it.
- **C1-F04** the weighted/Z-set coalescer path retains 56× what the unweighted path does.

Plus three verification findings worth fixing in the same pass: the only view-compaction
test passes when `compact_views()` is replaced by a no-op (**C1-F16**), the
`Database::open` config-validation call can be deleted outright with the whole suite still
green (**C1-F17**), and the commit adds two new `rustfmt` violations in files it touched,
hidden by the repo's pre-existing 122-block backlog (**C1-F19**).

Start at [`REPORT.md` §9](REPORT.md#9-prioritized-remediation-plan).
