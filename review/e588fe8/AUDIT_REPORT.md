# Audit report: `e588fe8`

**Open and drop in-memory views without writing the CDC manifest**

- **Target:** `e588fe8cfbbe8430ca961526c17ef1486d6a95d1` (2026-12-28 05:32:27 +0200), range `e588fe8^..e588fe8`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_7_plan.md` phase P2
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

What in-memory views need from the log is now only kept in memory, and no longer written to the manifest at each change. Recovery and the clean-up use the right source. In one order of steps a floor becomes later than it has to be, which refuses a slot that could be served.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:volatile-cdc-floors` | `docs/CDC.md` (+1/-0), `plans/frt_improvements_7_results.md` (+21/-1), `src/cdc/log.rs` (+150/-44), `src/cdc/manifest.rs` (+6/-1), `src/db/tests/in_memory_views.rs` (+443/-0), `src/db/view_drop.rs` (+6/-2), `src/db/views.rs` (+3/-2) | R-01, R-02, R-03, R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Views in memory change no file | `sub:volatile-cdc-floors` | Met | `src/cdc/log.rs:107,123`; the manifest is only written if it changes | - |
| R-02 | The floor of a table counts both kinds when it becomes stored | `sub:volatile-cdc-floors` | Partial | Not when recording goes from all tables to some | F-001 |
| R-03 | Recovery only uses what is stored | `sub:volatile-cdc-floors` | Met | A floor is only taken over for frames that are in the log | - |
| R-04 | Clean-up uses what is recorded, and comparisons what is stored | `sub:volatile-cdc-floors` | Met | Same file | - |

## 4. Canonical findings

### F-001: An older floor in memory is ignored when recording goes from all tables to some

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** bug | **Slice:** `sub:volatile-cdc-floors` | **Req ID:** R-02
- **Location:** `src/cdc/log.rs:943`
- **Issue and concrete failure scenario:** A view in memory needs table T from commit F on. Later a slot for all tables starts at A, after F. It is dropped while a stored consumer of T exists. T now gets the floor A, although all commits from F on are in the log. `create_cdc_slot` with a start between F and A is refused with `CdcSlotExpired`. Before this commit the manifest kept F.
- **Evidence:** `:940-945` sets the floor to `prev_all`. The next loop, which would use `in_memory_from_of` (`:949`), skips tables that already have a floor.
- **Recommended fix and test:** Use the smaller one of `in_memory_from_of(tid)` and `prev_all` in the first loop. Test these steps.
- **At HEAD:** Present at `src/cdc/log.rs:943`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | One branch does not ask for the floor in memory | F-001 | `sub:volatile-cdc-floors` |

## 6. High-leverage adversarial and differential tests to add

- The steps of F-001, then open again, and read from F.
- The existing tests that copy the files, but with unsynced bytes of the log removed: each floor of the manifest is right.
- Writing the manifest fails while a table changes from memory to stored.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Not verified**

- Nothing beyond what section 7 lists.
