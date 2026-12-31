# Audit report: `5357501`

**Track unfinished indexes in V1 checkpoints and reclaim leaves in durable batches**

- **Target:** `5357501990f06b172206298534c33019dce3de28` (2026-12-28 15:27:05 +0200), range `5357501^..5357501`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` phase P3
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Builds of indexes that were cut off now have an entry in the catalog, and their pages are freed in batches. The engine handles each state after a crash. The check tool does not: it calls a healthy database corrupt if such an index is partly freed.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 1 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:unfinished-indexes` | `plans/frt_improvements_8_results.md` (+11/-0), `src/db/catalog.rs` (+2/-1), `src/db/checkpoint.rs` (+9/-5), `src/db/index_build.rs` (+67/-26), `src/db/mod.rs` (+3/-4), `src/db/tests/index_build.rs` (+53/-3), `src/db/view_drop.rs` (+21/-0), `src/index/mod.rs` (+54/-7), `src/page/meta.rs` (+2/-2), `src/wal/record.rs` (+9/-3), `src/wal/recovery.rs` (+24/-7), `tests/recovery_tests.rs` (+2/-2) | R-01, R-02, R-03, R-04, R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Entries of unfinished indexes in the catalog | `sub:unfinished-indexes` | Met | `src/db/view_drop.rs:142-160` | - |
| R-02 | Recovery finds their roots | `sub:unfinished-indexes` | Met | `src/wal/recovery.rs:742-774` | - |
| R-03 | The log can be replaced during a build | `sub:unfinished-indexes` | Met | `src/db/checkpoint.rs:519-539` | - |
| R-04 | Pages are freed in batches, also after a crash between two batches | `sub:unfinished-indexes` | Partial | Right in the engine (`src/db/index_build.rs:178-245`) | F-001, F-002 |
| R-05 | A full page of the catalog | `sub:unfinished-indexes` | Met | `src/db/index_build.rs:316-319` | - |

## 4. Canonical findings

### F-001: `pax-inspect verify` reports corruption for an index that is partly freed

- **Severity:** Medium | **Confidence:** Confirmed (code trace) | **Category:** integration | **Slice:** `sub:unfinished-indexes` | **Req ID:** R-04
- **Location:** `src/bin/pax-inspect.rs:906-926`
- **Issue and concrete failure scenario:** An index with more than 64 leaves is being built, a checkpoint writes its root to the catalog, and the build is cancelled. The next checkpoint frees some batches of leaves and is then cancelled or killed. `pax-inspect verify` now fails with `CorruptPage`, although the database is healthy and opens. An operator would restore a backup without need.
- **Evidence:** `free_abandoned` frees batches first and removes the entry of the catalog last (`src/db/index_build.rs:190-233`). `verify` walks each pending drop with `verify_index_tree_node`, which does not accept a leaf that is free or has another owner. The engine skips such leaves in `build_pages`.
- **Recommended fix and test:** For pending drops of indexes, skip leaves that are free or belong to somebody else, as the engine does. Test `verify` on a copy that was taken at `BuildStep::BatchFreed`.
- **At HEAD:** Present at `src/bin/pax-inspect.rs:906-926`.

### F-002: A disk that is full for a moment loses the clean-up until the database is opened again

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:unfinished-indexes` | **Req ID:** R-04
- **Location:** `src/db/index_build.rs:163-174`
- **Issue and concrete failure scenario:** `free_abandoned` needs room in the log. If it gets `DatabaseFull` or the disk is full, its entry was already taken from the list and is not put back. Later checkpoints do not try again, also after there is room. The pages stay unused until the next open. No error is reported either.
- **Evidence:** `:165` takes the entry, `:169` only handles `Error::Cancelled`, and the loop goes on.
- **Recommended fix and test:** Put the entry back for these two errors, and end the loop. Test with a log that is full once.
- **At HEAD:** Present at `src/db/index_build.rs:164-175`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | The check tool does not know the new state on disk | F-001 | `sub:unfinished-indexes` |
| 2 | Only a cancelled clean-up is tried again | F-002 | `sub:unfinished-indexes` |

## 6. High-leverage adversarial and differential tests to add

- `verify` on a copy after each `BatchFreed`.
- A full disk during the clean-up, then room again, then a checkpoint: no page is lost.
- Crashes at random steps of two builds with checkpoints. `19b8c37` added this later.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- F-001 was traced in the code and not run.
