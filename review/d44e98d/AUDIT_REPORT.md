# Audit report: `d44e98d`

**Fuzz all decoders and refuse damaged trees and counters (P5)**

- **Target:** `d44e98d9415e89b3d22e50f78ed95e0ac7d94efd` (2026-12-28 22:13:18 +0200), range `d44e98d^..d44e98d`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P5
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The fuzz targets and the fixes for their findings are sound, and the inputs that were found are kept as tests. One of the counters that a damaged file can hold is still accepted without a check.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:fuzz-hardening` | `Cargo.toml` (+3/-0), `docs/CONTRIBUTING.md` (+28/-0), `fuzz/.gitignore` (+3/-0), `fuzz/Cargo.lock` (+759/-0), `fuzz/Cargo.toml` (+17/-0), `fuzz/run.sh` (+36/-0), `fuzz/src/bin/catalog.rs` (+5/-0), `fuzz/src/bin/cdc.rs` (+5/-0), `fuzz/src/bin/frame.rs` (+5/-0), `fuzz/src/bin/leaf.rs` (+5/-0), `fuzz/src/bin/open.rs` (+5/-0), `fuzz/src/bin/sql.rs` (+5/-0), `fuzz/src/bin/view.rs` (+5/-0), `fuzz/src/bin/wal.rs` (+5/-0), `fuzz/src/lib.rs` (+46/-0), `fuzz/src/seeds.rs` (+184/-0), `fuzz/src/targets.rs` (+495/-0), `plans/frt_improvements_8_results.md` (+38/-0), `src/btree/mod.rs` (+15/-6), `src/db/mod.rs` (+28/-9), `src/db/tests/maintenance.rs` (+36/-0), `src/fuzz.rs` (+101/-0), `src/index/mod.rs` (+5/-1), `src/lib.rs` (+3/-0), `src/page/index_page.rs` (+49/-0), `src/page/mod.rs` (+21/-0), `src/page/pax_leaf.rs` (+6/-0), `src/storage/disk.rs` (+3/-2), `src/wal/recovery.rs` (+28/-8), `tests/data/fuzz/leaf-empty-key-outside` (+-/--), `tests/data/fuzz/open-build-without-progress` (+-/--), `tests/data/fuzz/open-lsn-near-the-maximum` (+-/--), `tests/fuzz_findings_tests.rs` (+35/-0), `tests/layer_tests.rs` (+1/-0) | R-01, R-02, R-03 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Fuzz targets in a workspace of their own | `sub:fuzz-hardening` | Met | `fuzz/Cargo.toml`, `src/lib.rs:17`; `open` changes the database instead of running `verify`, as the results say | - |
| R-02 | Numbers that nothing reaches are refused | `sub:fuzz-hardening` | Partial | `src/wal/recovery.rs:273-287` checks all but `committed_head` | F-001 |
| R-03 | The inputs that were found are regression tests | `sub:fuzz-hardening` | Met | `tests/fuzz_findings_tests.rs`, 3 files in `tests/data/fuzz` | - |

## 4. Canonical findings

### F-001: A `committed_head` near the maximum is accepted

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** missing-req | **Slice:** `sub:fuzz-hardening` | **Req ID:** R-02
- **Location:** `src/wal/recovery.rs:273-287`
- **Issue and concrete failure scenario:** A page or a record with a valid checksum has `committed_head = u64::MAX`. The database opens. A transaction that begins before the first new commit reads as of `u64::MAX`, so it sees all commits that come after it, which breaks snapshot isolation. Files with a valid checksum and such a number come from a bug or on purpose, not from a broken disk.
- **Evidence:** `:210` and `:373` take the value over, and the loop at `:273` checks LSN, transaction and commit timestamps only. `TxnManager` uses it as `published_commit_ts` (`src/mvcc/txn.rs:245`), and `begin` as `read_ts` (`:280`).
- **Recommended fix and test:** Refuse a value above `MAX_COUNTER`, and one that is not below `next_commit_ts`. Extend `numbers_that_nothing_reaches_are_refused_on_opening` to all counters.
- **At HEAD:** Present; `src/wal` has not changed since `59c2519`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | One counter is left out of the check | F-001 | `sub:fuzz-hardening` |

## 6. High-leverage adversarial and differential tests to add

- Each 64-bit counter of the first page and of `Checkpoint` with the maximum, one less, half, and half plus one.
- Seeds for the target `open` that change bytes 64 to 112 of the first page.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- The new checks of fences run under `smo_lock`, so a split at the same time does not look like damage.
- `validate_tree_page` accepts all layouts that the writers produce.
- Cursors follow fences and not links, so they cannot loop.

**Not verified**

- Five targets did not run for the planned hour, and `open` was not run again after its fix, as the results say.
