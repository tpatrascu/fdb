# Audit report: `5a3d057`

**date README.md and docs with new architecture**

- **Target:** `5a3d0575270d3543590ba843cc2e8e3bf35ba9dc` (2026-12-10 11:43:07 +0200), range `5a3d057^..5a3d057`, without uncommitted changes
- **Plan / spec:** None. The commit message says that the README and the documents are brought up to date
- **Method:** One auditor read all changed documents, compared them with the code and ran their statements. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `5a3d057`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The documents now describe the vectorized execution, spilling and the change log (CDC). I checked names, default values and limits against the code, and ran 24 statements from `docs/SQL.md`. All but one behave as described.

The main problem is not a wrong detail: the documents describe spilling as finished, while a review in the same tree lists 28 open findings about it (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 4 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sql-docs` | `docs/SQL.md` | R-01 |
| `sub:cdc-docs` | `docs/CDC.md`, `docs/STORAGE_FORMAT.md`, `docs/DBSP_ZSETS.md` | R-02 |
| `sub:execution-docs` | `README.md`, `docs/ARCHITECTURE.md`, `docs/IMPLEMENTATION_PLAN.md`, `AGENTS.md`, `src/lib.rs`, `tests/docs_tests.rs` | R-03, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `docs/SQL.md` describes what the SQL layer accepts | `sub:sql-docs` | Partial | 23 of 24 statements behave as described | F-002 |
| R-02 | The documents describe the change log as it is | `sub:cdc-docs` | Partial | methods, settings and default values are right | F-003, F-004, F-005 |
| R-03 | The documents describe execution and spilling as they are | `sub:execution-docs` | Partial | settings and default values are right | F-001 |
| R-04 | The test for the documents also checks `README.md` and `AGENTS.md` | `sub:execution-docs` | Met | `tests/docs_tests.rs`, passes | – |

## 4. Canonical findings

### F-001: The documents describe spilling to disk as finished, although a review in the same tree says otherwise

- **Severity / Confidence / Category:** Medium / Confirmed (read) / integration
- **Slice / Req ID:** `sub:execution-docs` / R-03
- **Location:** `README.md:17`, `docs/SQL.md:203`, `docs/ARCHITECTURE.md:360`
- **Issue and failure scenario:** README, `docs/SQL.md` and `docs/ARCHITECTURE.md` say that every operator can spill, that a query never uses more than the memory limit, and that a large join returns its rows step by step. The review `review/31d4676/AUDIT_REPORT.md`, which is part of the same commit tree, lists 28 open findings that contradict this, among them wrong rows in joins (F-001 to F-004), a join that collects all its rows first (F-010), and memory that isn't counted (F-014). Somebody who sets a small limit because of these sentences gets more memory use, or other results, than described.
- **Evidence:** The sentences and the open findings are in the same tree. Random queries don't show the wrong rows: 6,174 with limits of 24,000, 60,000 and 200,000 bytes gave no wrong result, and 13, 3 and 2 of them exceeded the memory limit. Joins between a timestamp and a text do show them: at `d6986c5`, a later commit before the fix, a `LEFT JOIN` that spills returns 557 instead of 778 rows.
- **Fix and regression test:** name the known limits next to the claims until the findings are fixed.
- **At HEAD:** the findings of that review were fixed in the ten commits after this one. Those reports follow

### F-002: `MINUS` is documented, but refused

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:sql-docs` / R-01
- **Location:** `docs/SQL.md:149`
- **Issue and failure scenario:** `docs/SQL.md` calls `MINUS` another word for `EXCEPT`. But in `SELECT … FROM t MINUS SELECT …`, the parser takes `MINUS` for an alias of the table and returns a syntax error.
- **Evidence:** `SELECT k FROM t MINUS SELECT k FROM u` fails with "Expected: end of statement, found: SELECT". `EXCEPT` works.
- **Fix and regression test:** describe that both parts need parentheses, or reserve the word. Test the statement in `tests/docs_tests.rs`.
- **At HEAD:** **still there** (`c7646b8`). With parentheses around both parts it works. `docs/SQL.md:693` lists `MINUS` without saying so

### F-003: The example for reading the change log stops after a pause of 250 ms

- **Severity / Confidence / Category:** Low / Confirmed (read) / bug
- **Slice / Req ID:** `sub:cdc-docs` / R-02
- **Location:** `docs/CDC.md:128`
- **Issue and failure scenario:** The example says that it follows the log. But `next_batch_blocking` returns `None` if nothing arrives within the given time, and the `while let` loop ends there. A program that copies the example stops reading at the first quiet moment.
- **Evidence:** Read in the example and in the description of `next_batch_blocking` in the same file.
- **Fix and regression test:** use an endless loop that waits again after `None`.
- **At HEAD:** not checked

### F-004: The documents promise a repair that doesn't always happen

- **Severity / Confidence / Category:** Low / Confirmed (read) / integration
- **Slice / Req ID:** `sub:cdc-docs` / R-02
- **Location:** `docs/CDC.md:197`, `docs/ARCHITECTURE.md:280`
- **Issue and failure scenario:** `docs/CDC.md` says that opening the database again repairs the change log after a failed write. After a failed sync, or a failed switch to a new file, this isn't true once a checkpoint has run: the changes are gone. The reports on `38bad2e` and `ce36b6e` describe the bug itself.
- **Evidence:** The tests in those two reports. The code of both is unchanged here.
- **Fix and regression test:** fix the bug. Until then, describe the exception.
- **At HEAD:** not checked. `main` handles both failures differently

### F-005: The folder `cdc/` also exists when the change log is off

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / integration
- **Slice / Req ID:** `sub:cdc-docs` / R-02
- **Location:** `docs/STORAGE_FORMAT.md:20`
- **Issue and failure scenario:** `docs/STORAGE_FORMAT.md` says that the folder is there if `cdc.enabled` is set. The database always creates it.
- **Evidence:** A database opened with `cdc.enabled = false` contains `cdc`, `data.pax`, `fdb.lock` and `wal.log`.
- **Fix and regression test:** say that the folder is always created.
- **At HEAD:** not checked

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:execution-docs`: The documents describe spilling to disk as finished, although a review in the same tree says otherwise. At HEAD: the findings of that review were fixed in the ten commits after this one
- F-002 (Low), `sub:sql-docs`: `MINUS` is documented, but refused. At HEAD: still there (`c7646b8`)
- F-003 (Low), `sub:cdc-docs`: The example for reading the change log stops after a pause of 250 ms. At HEAD: not checked
- F-004 (Low), `sub:cdc-docs`: The documents promise a repair that doesn't always happen. At HEAD: not checked
- F-005 (Low), `sub:cdc-docs`: The folder `cdc/` also exists when the change log is off. At HEAD: not checked

## 6. High-leverage adversarial and differential tests to add

- **F-002:** run every statement form that `docs/SQL.md` lists.
- **F-003:** run the example, wait one second, commit, and check that the change arrives.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `5a3d057`, debug build | 576 passed, 0 failed, 0 ignored |
| 24 statements from `docs/SQL.md`, with the result or error that the text describes | 23 as described, see F-002 |
| Files in the folder of a database with the change log on and off | see F-005 |
| Random queries with little memory, compared with SQLite: 3,094 with 24,000 and 200,000 bytes, 3,080 with 60,000 and 100,000,000 bytes | no wrong result. 13, 2, 3 and 0 queries exceeded the memory limit. Another 67 or 68 per set failed with a plan error that doesn't depend on memory |
| Names of methods, fields, default values and limits | they match the code |

**Not verified**

- Statements about speed in the documents were not measured.
