# Audit report: `0519f7b`

**Lock database directories for exclusive writable access**

- **Target:** `0519f7be8cefbf83d189c6d3274935a98d487e35` (2026-12-02 15:12:09 +0200), range `0519f7b^..0519f7b`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `0519f7b`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass`**

A second open of the same directory now fails at once, before any file is read or changed, and the lock lasts until all other parts of the handle are gone.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:directory-lock` | `src/db.rs` (+11/-1), `tests/recovery_tests.rs` (+25) | R-01 to R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Only one writable handle per directory, also across processes | `sub:directory-lock` | Met | `src/db.rs:101-107`: `File::try_lock` on `fdb.lock`, an advisory lock of the operating system | - |
| R-02 | The lock is taken before recovery touches a file | `sub:directory-lock` | Met | it comes directly after `create_dir_all` | - |
| R-03 | The lock is released last, and also if the process dies | `sub:directory-lock` | Met | `_directory_lock` is the last field of `Database`; the operating system releases it at exit | - |
| R-04 | A failed open does not harm the handle that is open | `sub:directory-lock` | Met | tested: the first handle still writes and the data is there after reopening | - |

## 4. Canonical findings

None.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

Nothing.

## 6. High-leverage adversarial and differential tests to add

- A second open from another process. The test opens twice in one process, which this kind of lock also refuses, so it does not show the other case.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `0519f7b`, debug build | 19 passed, 0 failed, 0 ignored |

**Not verified**

- File systems over a network, where such locks depend on the server.
- `pax-inspect` takes no lock, so it can report errors for a database that is being written.
