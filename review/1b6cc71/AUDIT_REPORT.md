# Audit report: `1b6cc71`

**fix wip review/c11bb47**

- **Target:** `1b6cc712ebe5cec037bf7045478098e43bcfd207` (2026-12-07 23:34:13 +0200), range `1b6cc71^..1b6cc71`, without uncommitted changes
- **Plan / spec:** `review/c11bb47/AUDIT_REPORT.md` (32 findings), `review/c11bb47/REMEDIATION_STATE.md`. The commit is marked as unfinished
- **Method:** One auditor read all changes and tested `LIMIT`, long queries and changes of the schema during a stream. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `1b6cc71`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The fixes that the commit contains work. A plan now runs one stage after the other and frees each result as soon as it isn't needed, damaged plans are refused, and a large `LIMIT` uses several threads without returning a wrong number of rows.

Four findings of the review are still open. The one that matters most is that a long `UNION ALL` ends the process (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 2 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:pipeline-plan` | `src/exec/pipeline/plan.rs`, `src/exec/pipeline/scheduler.rs` | R-01, R-02 |
| `sub:parallel-limit` | `src/exec/pipeline/spool.rs`, `src/exec/pipeline/scan.rs`, `src/exec/pipeline/mod.rs` | R-03, R-04, R-08 |
| `sub:stream-and-planner` | `src/sql/{executor,mod,planner,types}.rs`, `docs/SQL.md`, tests | R-05, R-06, R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Each stage is built, run and freed before the next one | `sub:pipeline-plan` | Met | 21,454 random queries return the same results as before | – |
| R-02 | A damaged plan returns an error instead of a panic or wrong rows | `sub:pipeline-plan` | Met | `src/exec/pipeline/plan.rs:320`, 13 tests | – |
| R-03 | `LIMIT` with several threads returns exactly the requested number of rows | `sub:parallel-limit` | Met | `src/exec/pipeline/spool.rs:363`. 189 queries, 63 of them with several threads, 0 wrong | – |
| R-04 | `UNION ALL` runs with the number of threads that all branches allow | `sub:parallel-limit` | Met | `src/exec/pipeline/scan.rs`, minimum over the branches | – |
| R-05 | A stream can be cancelled from another thread | `sub:stream-and-planner` | Partial | it stops, but the reader can't tell | F-002 |
| R-06 | `execute` and a stream return the same types for a search by key | `sub:stream-and-planner` | Met | values are converted to the declared types in both | – |
| R-07 | All findings of the review are fixed | `sub:stream-and-planner` | Partial | F-026, F-027, F-028 and F-030 are open | F-001 |
| R-08 | The notes show the state of each finding | `sub:parallel-limit` | Partial | two are wrong | F-003 |

## 4. Canonical findings

### F-001: A long `UNION ALL` still ends the process

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:stream-and-planner` / R-07
- **Location:** `src/sql/planner.rs`, `review/c11bb47/REMEDIATION_STATE.md` (F-030)
- **Issue and failure scenario:** F-030 of the review asks for a limit on the depth of a plan. The commit is marked as unfinished and leaves it open, together with F-026, F-027 and F-028. Until then, one SQL statement can overflow the stack, and that stops the whole process with all its sessions. The commit doesn't introduce this.
- **Evidence:** On a thread with 2 MiB of stack, which is the default of Rust, 40 branches of `UNION ALL` end the process, and so do 150 chained CTEs. On 8 MiB, 300 branches do. Debug build.
- **Fix and regression test:** check the depth before the query is planned. The next commit, `4cfdfe6`, does this.
- **At HEAD:** not there any more. `main` (`c7646b8`) returns the error "set operation chain too long" for 100 branches, and runs 300 CTEs

### F-002: A cancelled stream ends like a complete one

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:stream-and-planner` / R-05
- **Location:** `src/sql/executor.rs:181` (`next_batch`)
- **Issue and failure scenario:** The new `CancelToken` lets another thread cancel a stream. The reader then gets `None`, as at the normal end, so a reader that doesn't ask the token takes a part of the rows for the whole result. The comment on `next_batch` says so, but `execute` returns the error `Cancelled` in the same case.
- **Evidence:** 50,000 rows, cancelled from another thread after 2 batches: the stream returned 3,230 rows and then a normal end.
- **Fix and regression test:** return `Error::Cancelled` once if the token was cancelled before the last row. Or say in the description of `CancelToken` that the reader must ask it at the end.
- **At HEAD:** the same (3,224 rows), and described as intended in `docs/EXECUTION.md`. The cancel token of a session does return an error

### F-003: The notes list two finished fixes as open

- **Severity / Confidence / Category:** Low / Confirmed (read) / test-gap
- **Slice / Req ID:** `sub:parallel-limit` / R-08
- **Location:** `review/c11bb47/REMEDIATION_STATE.md` (F-019, F-020)
- **Issue and failure scenario:** The `LIMIT` for several threads (`src/exec/pipeline/spool.rs:363`) and the number of threads for `UNION ALL` are in the commit, but the notes say "PENDING" and name no test for them.
- **Evidence:** Compared the notes with the code. The next commit adds the tests and corrects the notes.
- **Fix and regression test:** commit the code together with its notes.
- **At HEAD:** only the notes are concerned

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Medium), `sub:stream-and-planner`: A long `UNION ALL` still ends the process. At HEAD: not there any more

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Low), `sub:stream-and-planner`: A cancelled stream ends like a complete one. At HEAD: the same (3,224 rows), and described as intended in `docs/EXECUTION
- F-003 (Low), `sub:parallel-limit`: The notes list two finished fixes as open. At HEAD: only the notes are concerned

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run `UNION ALL` with 33, 40, 100 and 300 branches on a thread with 2 MiB of stack, in a child process.
- **F-002:** cancel a stream after its second batch and compare the number of rows with the whole result.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `1b6cc71`, debug build | 443 passed, 0 failed, 0 ignored |
| `LIMIT` and `OFFSET` with 4 threads and small batches | 189 queries, 63 of them with the limit shared by several threads, 0 wrong. No row twice |
| `UNION ALL`, nested subqueries, CTEs and joins of growing length, in child processes | see F-001. Exactly 20 nested subqueries around a `UNION ALL`, or 23 levels of `IN (SELECT …)`, end a debug build as well, which the report on `4cfdfe6` describes |
| `ALTER TABLE` and `CREATE INDEX` during a stream | the stream returns all 30,000 rows of its snapshot |
| 21,454 random SQL queries, compared with `4f70cf0` and with SQLite | the same results as before. The 397 refused queries and 2 wrong results are those already described in `3952179` |

**Not verified**

- How much memory the early release of finished stages saves was not measured.
