# Audit report: `685ad5a`

**Validate variable-length Arrow views during page projection**

- **Target:** `685ad5aa01dcf200b3b2fca9830a945ee893938d` (2026-12-02 15:04:54 +0200), range `685ad5a^..685ad5a`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `685ad5a`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The unchecked construction of string and binary views from page bytes is gone. Arrow now checks every view, its bounds and its UTF-8, so damaged or wrong page contents give an error and no undefined behaviour. The caller's buffer and projection are checked in release builds too. Only tests are missing.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:page-projection` | `src/page/pax_leaf.rs` (+12/-6) | R-01 to R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Views from page bytes are validated before use | `sub:page-projection` | Met | `src/page/pax_leaf.rs:713-717`: `try_new` in place of `new_unchecked`, for both the zero-copy and the overflow path | - |
| R-02 | A buffer other than the one of the leaf is refused | `sub:page-projection` | Met | `pax_leaf.rs:596-600` compares address and length, was a `debug_assert` | - |
| R-03 | A projection outside the schema is an error | `sub:page-projection` | Met | `pax_leaf.rs:601-603` | - |
| R-04 | Valid pages are still accepted: NULL, cleared and unused slots hold a valid view | `sub:page-projection` | Met | `update_in_place`, `clear_slot` and the compaction copy write `VarSlot::EMPTY` | - |

## 4. Canonical findings

### F-001: No test covers the new checks

- **Severity / Confidence / Category:** Low / Confirmed / test-gap
- **Slice / Req ID:** `sub:page-projection` / R-01, R-03
- **Location:** `src/page/pax_leaf.rs:596-603, 713-717`
- **Issue and failure scenario:** The commit changes no test, and the suite has 16 tests before and after it. If somebody restores `new_unchecked` for speed, nothing fails.
- **Evidence:** `git show --stat 685ad5a` lists only `src/page/pax_leaf.rs`.
- **Fix and regression test:** write a leaf with a valid checksum whose view points past the page, and one with invalid UTF-8, and expect `Err` from `to_arrow_record_batch`; the same for a projection past the last column.
- **At HEAD:** not checked in detail. Decoders are fuzzed since `d44e98d`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `dom:testing`: No test covers the new checks. At HEAD: not checked in detail

## 6. High-leverage adversarial and differential tests to add

- A property test that changes one random byte of a leaf, writes a new checksum, and projects all columns: always `Ok` or `Err`, never a panic.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `685ad5a`, debug build | 16 passed, 0 failed, 0 ignored |

**Not verified**

- The cost: each projection now checks the UTF-8 of all long strings of a page, also of rows that the scan does not return. It was not measured.
