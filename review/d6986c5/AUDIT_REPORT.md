# Audit report: `d6986c5`

**cdc log disabled by default**

- **Target:** `d6986c58ede5c68777b1b83b13e203e170f08fa4` (2026-12-11 02:05:45 +0200), range `d6986c5^..d6986c5`, without uncommitted changes
- **Plan / spec:** None. The commit message says that the change log is off by default
- **Method:** One auditor read all changes and tested slots that start before or during a pause of the recording. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `d6986c5`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The change log (CDC) is now off by default, so a database without consumers writes less. Creating a slot still turns recording on, and the documents were adjusted everywhere.

The new default makes an old gap more likely: after a pause in the recording, a reader skips the missing changes without an error (F-001).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:cdc-default` | `src/cdc/{mod,log}.rs`, `src/db.rs` | R-01, R-02 |
| `sub:docs-and-tests` | `README.md`, `docs/`, tests | R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Without a consumer, nothing is written to the change log | `sub:cdc-default` | Met | with default settings, the log is empty after 9 commits | – |
| R-02 | A slot or reader returns all changes from its start on, or an error | `sub:cdc-default` | Broken | not after a pause, and the error comes late for an empty log | F-001, F-002 |
| R-03 | Documents and tests describe the new default | `sub:docs-and-tests` | Met | README, CDC, CONFIGURATION, GETTING_STARTED, GLOSSARY, OPERATIONS, RUST_API and STORAGE_FORMAT | – |

## 4. Canonical findings

### F-001: A reader skips changes that were made while recording was off

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:cdc-default` / R-02
- **Location:** `src/cdc/log.rs:847`, `:727`, `src/db.rs:583` (`create_cdc_slot`)
- **Issue and failure scenario:** The change log remembers only the oldest commit that it holds, not a pause in between. If recording was on, then off, then on again, a slot or a reader that starts before the pause continues behind it without an error, and a copy of the data built from it is wrong. This was possible before, but only for somebody who turned recording off. Now a database that was written with the old default and is opened with the new one is in this state as soon as recording is turned on again.
- **Evidence:** Five commits with recording on, four with it off, then on again. A slot from commit 1 is accepted and returns the commits 1 to 5, 10 and 11. `cdc_stats()` reports no damage.
- **Fix and regression test:** when recording starts again after commits without it, raise the oldest available commit to the first new one.
- **At HEAD:** **partly still there** (`c7646b8`). Creating the slot fails with `CdcSlotExpired`. But a reader from `open_cdc_reader` still returns 1 to 5, 10 and 11 without an error

### F-002: With the default settings, a slot from an old commit is accepted but can never be read

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:cdc-default` / R-02
- **Location:** `src/cdc/log.rs:847`
- **Issue and failure scenario:** With recording off, the change log is empty and its oldest commit is 0, which the check takes for "everything is there". So a slot from commit 1 is created although nothing was recorded. Reading it fails after the next commit, with an error that says the changes were evicted. `docs/RUST_API.md` promises the error when the slot is created.
- **Evidence:** New database with default settings, 9 commits, `create_cdc_slot("s", 1, None)`: accepted. After two more commits, `open_cdc_slot` returns "requested commit_ts 1, which was evicted (min available: 9)".
- **Fix and regression test:** if the change log is empty, compare the start with the last commit of the database.
- **At HEAD:** not there any more. `main` (`c7646b8`) refuses to create the slot

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:cdc-default`: A reader skips changes that were made while recording was off. At HEAD: partly still there (`c7646b8`)
- F-002 (Low), `sub:cdc-default`: With the default settings, a slot from an old commit is accepted but can never be read. At HEAD: not there any more

## 6. High-leverage adversarial and differential tests to add

- **F-001:** record five commits, turn recording off for four, turn it on again, and check that a slot and a reader from commit 1 return an error.
- **F-002:** create a slot from commit 1 in a database that has never recorded changes.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `d6986c5`, debug build | 609 passed, 0 failed, 0 ignored |
| Slots and readers from commit 1 with the default settings, after turning recording on, and after a pause | see F-001 and F-002. If recording was off at first, the slot is refused as documented |
| The same at `c0dfbc7`, the commit before | the pause gives the same gap there. With its default settings, a slot from commit 1 returned all changes |

**Not verified**

- How much faster commits are without the change log was not measured.
