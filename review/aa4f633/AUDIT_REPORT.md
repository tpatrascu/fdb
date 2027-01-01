# Audit report: `aa4f633`

**Keep leaf snapshots consistent across tree splits**

- **Target:** `aa4f6336eb109df74b509efcadbbe92aee24a796` (2026-12-02 15:12:08 +0200), range `aa4f633^..aa4f633`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `aa4f633`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The lost rows are fixed. Before, a scan collected the list of leaves, released the lock, and then read them, so that a split in between moved rows out of its sight. Now the structure lock is held until the results are copied. The price is that a long scan stops all work on its table as soon as one leaf needs a split.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:scan-structure-lock` | `src/btree/mod.rs` (+9), `src/exec/mod.rs` (+5/-3), `tests/concurrency_tests.rs` (+51), `docs/ARCHITECTURE.md` (+1) | R-01 to R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A scan sees each row of its snapshot exactly once during splits | `sub:scan-structure-lock` | Met | `src/exec/mod.rs` `scan_arrow_batches` takes `smo_lock.read()` before `collect_leaves_locked` and holds it to the end | - |
| R-02 | `diff_zset` has the same guarantee | `sub:scan-structure-lock` | Met | `diff_zset_batches`, same pattern | - |
| R-03 | The lock is not taken twice by one thread, which could deadlock with a waiting writer | `sub:scan-structure-lock` | Met | both callers use `collect_leaves_locked`; reading overflow pages takes no structure lock | - |
| R-04 | Writers and readers go on during a scan | `sub:scan-structure-lock` | Partial | only until a leaf needs a split or a compaction | F-001 |

## 4. Canonical findings

### F-001: A long scan stops all reads and writes of its table once a leaf is full

- **Severity / Confidence / Category:** Medium / Confirmed / perf
- **Slice / Req ID:** `sub:scan-structure-lock` / R-04
- **Location:** `src/exec/mod.rs` `scan_arrow_batches`, `src/btree/mod.rs:249, 276`
- **Issue and failure scenario:** A scan of a large table holds `smo_lock.read()` until every leaf is read and copied. An insert that needs a split waits for `smo_lock.write()`. While it waits, `std::sync::RwLock` lets no new reader in, so point reads and all other writes of the table wait as well, until the scan has finished. With a table that is read from disk, that can be many seconds.
- **Evidence:** `scan_arrow_batches` returns a `Vec` of all batches and keeps `_structure` to its end. `point_get` and `insert_row` begin with `smo_lock.read()`, the slow path of `insert_row` with `smo_lock.write()`.
- **Fix and regression test:** take the lock for a few leaves at a time and continue from the last row ID. Test: a slow scan, an insert that splits, and a point read that must finish before the scan does.
- **At HEAD:** fixed. `src/exec/cursor.rs:238-283` holds the lock only while it takes the next few leaves

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `dom:concurrency-perf`: A long scan stops all reads and writes of its table once a leaf is full. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Scans by range and `diff_zset` during splits. The new test covers only full scans.
- Scans of rows with overflow values while a vacuum frees such chains.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `aa4f633`, debug build | 18 passed, 0 failed, 0 ignored |

**Not verified**

- Nothing known.
