# Audit report: `4cfdfe6`

**fix review/c11bb47**

- **Target:** `4cfdfe6f70dc1cd1d14309a830866f112ffc58fb` (2026-12-08 04:33:19 +0200), range `4cfdfe6^..4cfdfe6`, without uncommitted changes
- **Plan / spec:** `review/c11bb47/AUDIT_REPORT.md` (the findings that `1b6cc71` left open: F-019, F-020, F-026 to F-028, F-030), `review/c11bb47/REMEDIATION_STATE.md`
- **Method:** One auditor read all changes and ran nested queries of every depth in child processes. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `4cfdfe6`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit finishes the fixes for the review of `c11bb47`. `VALUES` is evaluated once, a stream notices when its table changes, and a long `UNION ALL` returns an error instead of ending the process.

The protection against deep queries has a hole that the notes rule out: 20 nested subqueries still end a debug build, because the parser overflows before the limit is checked (F-001). The limits also refuse queries that worked before (F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:query-depth` | `src/sql/binder.rs`, `tests/zz_recursion.rs` | R-01 |
| `sub:sources-and-limit` | `src/exec/pipeline/{scan,spool,plan,scheduler,mod}.rs` | R-02, R-03 |
| `sub:stream-stamps` | `src/sql/{executor,mod}.rs`, `src/db.rs`, tests and notes | R-04, R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Deep or long queries return an error instead of overflowing the stack | `sub:query-depth` | Partial | right for `UNION ALL` and for most depths | F-001, F-002 |
| R-02 | `VALUES` evaluates each cell once and returns batches of the configured size | `sub:sources-and-limit` | Met | `src/exec/pipeline/scan.rs:774` | – |
| R-03 | Tests for `LIMIT` and `UNION ALL` with several threads | `sub:sources-and-limit` | Met | `src/exec/pipeline/spool.rs:938`. My own 189 queries: 0 wrong | – |
| R-04 | A stream stops with an error if its table, view or index changes | `sub:stream-stamps` | Met | `src/sql/executor.rs:196`. After `ADD COLUMN`, a stream ends with an error after 641 of 30,000 rows | – |
| R-05 | The notes show the state of each finding | `sub:stream-stamps` | Partial | right except for N-001 | F-001 |

## 4. Canonical findings

### F-001: Some nested queries still end the process in a debug build

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:query-depth` / R-01
- **Location:** `src/sql/binder.rs:4987` (`check_ast_query_budget`), `:2571`, `review/c11bb47/REMEDIATION_STATE.md` (N-001)
- **Issue and failure scenario:** The notes describe a stack overflow at exactly 20 nested levels and call it unreachable, because only 16 levels are allowed. But the limit is checked after the text has been parsed, and it is the parser that overflows: the crash also happens if the query has a syntax error. Two more forms are not counted by the limit: nested `IN (SELECT …)` and long chains of CTEs. One such statement stops the process with all its sessions. The old code had the same crashes.
- **Evidence:** On a thread with 2 MiB of stack, debug build: 20 nested subqueries around a `UNION ALL`, 23 levels of `IN (SELECT …)` and 150 chained CTEs each end the process. With 19 and 21 levels the first form returns an error. An optimized build survives the first two. CTEs were only tested in the debug build.
- **Fix and regression test:** limit the recursion of the parser, or parse on a stack that grows, and count `IN` and CTEs as well. Test every depth from 10 to 30 in a child process, not only those up to the limit.
- **At HEAD:** not there any more. `main` (`c7646b8`) grows its stack, and passes all depths from 10 to 110 in both builds

### F-002: Valid queries that worked before are refused

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:query-depth` / R-01
- **Location:** `src/sql/binder.rs:4944`, `:4959`
- **Issue and failure scenario:** More than 32 branches of `UNION ALL` or 16 nested subqueries now give an error, whatever the size of the stack. Generated queries, for example one branch per day of a month and a half, stop working. `docs/SQL.md` doesn't mention the limits.
- **Evidence:** 33 branches and 17 levels are refused, also on a stack of 8 MiB. At `1b6cc71`, the same stack handled 150 branches and 23 levels.
- **Fix and regression test:** bind a chain of branches in a loop instead of by recursion, and describe the limits in `docs/SQL.md`.
- **At HEAD:** higher limits: 65 branches and 64 levels, described in `docs/SQL_INTERNALS.md` but not in `docs/SQL.md`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:query-depth`: Some nested queries still end the process in a debug build. At HEAD: not there any more
- F-002 (Medium), `sub:query-depth`: Valid queries that worked before are refused. At HEAD: higher limits: 65 branches and 64 levels, described in `docs/SQL_INTERNALS

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run each depth from 10 to 110 in a child process with 2 MiB of stack, with and without a syntax error.
- **F-002:** run 33, 65 and 150 branches of `UNION ALL` on a stack of 8 MiB.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `4cfdfe6`, debug build | 465 passed, 0 failed, 0 ignored |
| Every depth from 10 to 40, and every fifth up to 110, for five forms of nested queries | see F-001 |
| `LIMIT` and `OFFSET` with 4 threads and small batches | 189 queries, 63 of them with the limit shared by several threads, 0 wrong |
| `ALTER TABLE` and `CREATE INDEX` during a stream | `ADD COLUMN` ends the stream with an error, as the comment on `next_batch` says. At `1b6cc71` the stream still returned all rows, which was also right. `CREATE INDEX` is refused while a stream is open |
| 21,454 random SQL queries, compared with `1b6cc71` and with SQLite | the same results as before. The 397 refused queries and 2 wrong results are those already described in `3952179` |

**Not verified**

- Why the parser needs so much more stack at exactly 20 levels than at 21.
