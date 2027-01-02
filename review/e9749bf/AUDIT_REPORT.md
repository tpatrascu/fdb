# Audit report: `e9749bf`

**architecture_review_plan.md A2 implementation**

- **Target:** `e9749bfaba4c604d291d2cb162a2cce525ccedc5` (2026-12-15 01:20:22 +0200), range `e9749bf^..e9749bf`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, section "Workstream A2", with its "Verification Gate (A2)"
- **Method:** One auditor read the changes outside tests. The random view test, the change stream test and the SQLite comparison of earlier audits ran again. Two new programs: large changes with long texts for seven kinds of views, and a view with very high row multiplicities. All were compared with the last code state before (`b5b2afc`)
- **Line numbers:** those of `e9749bf`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit gives sorted run files one common index, a shared pool of open files, atomic writing of durable files, and exact 128-bit weights for intermediate results. Views got faster in most cases: changes with `MIN` and `MAX` that don't touch the smallest or largest value need under 1 ms instead of 11 ms, and changes on the left side of a `LEFT JOIN` are up to 8 times faster.

The random tests found no wrong row. Two things got worse. A view with long texts and very high row multiplicities makes an insert panic, and after that no write works until the database is opened again (F-001). Deleting the smallest values of a group rewrites the whole stored order of all groups each time, so these deletes became 5 to 15 times slower, growing with the table (F-002).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:run-file` | `src/exec/spill/{run_file,manager,hash_part,memory,mod}.rs`, `docs/STORAGE_FORMAT.md` | R-01 to R-04 |
| `sub:merge` | `src/exec/spill/merge.rs` | R-05, R-06 |
| `sub:spine` | `src/exec/spill/spine.rs`, `src/index/key.rs` | R-03, R-06, R-07 |
| `sub:operators` | `src/dbsp/ops/*`, `src/dbsp/circuit.rs` | R-05, R-08, R-09 |
| `sub:stats` | `src/db.rs`, `src/dbsp/view.rs`, `src/exec/mod.rs`, `src/sql/{executor,views}.rs`, `docs/EXECUTION.md` | R-10 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-017: one bounded pool of open files for all runs | `sub:run-file` | Met | read. The gate test opens 128 runs with 16 files | – |
| R-02 | F-025: durable files are written under a temporary name, renamed at the end and removed on errors, and a failed writer refuses more data | `sub:run-file` | Met | read, and covered by the gate test | – |
| R-03 | F-019: compact runs keep sampled keys, so that a search for a prefix reads few blocks | `sub:run-file`, `sub:spine` | Partial | works with short keys. With long keys, the first and last key are dropped, and a search panics | F-001 |
| R-04 | Weight bounds and the number of prefixes are stored in the file, and files opened again are charged | `sub:run-file` | Met | read, and covered by the gate test | – |
| R-05 | F-014: large join weights don't multiply rows | `sub:merge`, `sub:operators` | Met | a view with a multiplicity of 2.56 × 10^18 per row takes one row each | – |
| R-06 | F-018, F-020: repeated searches don't add charges, and weights become 64-bit only at the end | `sub:merge`, `sub:spine` | Met | read, and covered by the gate tests | – |
| R-07 | F-021: sort keys that don't identify a row are refused | `sub:spine` | Met | `SpineKeySpec::validate` runs when a spine is created | – |
| R-08 | F-022: `LEFT`, semi and anti joins look up a stored count instead of reading all matching rows | `sub:operators` | Met | 200 deletes on the left side: 28.9 ms before, 3.5 ms here | – |
| R-09 | F-022: `MIN` and `MAX` of large groups stay fast | `sub:operators` | Partial | true for values in the middle, but not for deleting the smallest or largest values | F-002 |
| R-10 | F-026: compactions are counted per statement and per database | `sub:stats` | Met | read, and covered by a test through SQL | – |

## 4. Canonical findings

### F-001: An insert panics if compact runs hold long keys, and later writes fail too

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / correctness
- **Slice / Req ID:** `sub:run-file`, `sub:spine` / R-03
- **Location:** `src/exec/spill/run_file.rs:3395` and `:3414`, `compact_sorted_index` at `:2301`, reached from `validate_final_i64_weights` in `src/exec/spill/spine.rs:2245`
- **Issue and failure scenario:** A compact run keeps its first, last and some sampled keys only while they fit into a budget of 2 to 16 KiB. With keys of several KiB, the first or last one is dropped. `may_contain_key` and `may_contain_prefix` still expect both and call `unwrap`. Through SQL, this needs two things: a view with long texts whose output was moved to disk, and row multiplicities that could add up to more than `i64::MAX` over the runs. Only then does a change look up keys in the output of the view. This is rare, but the result is bad: the panic happens while a lock of the commit is held, so every later write panics as well until the database is opened again. Reads still work, and the insert itself is not applied.
- **Evidence:** a view that joins a table with 10,000-byte texts to eight copies of a table of 200 rows, limit 64,000,000 bytes, 40 rows per insert. The fifth insert panics with `called Option::unwrap() on a None value`, and the next insert and delete panic with `PoisonError` in `src/db.rs:3913`. The state before (`b5b2afc`) runs all statements. With texts of 20 bytes, this commit does too.
- **Fix and regression test:** treat a missing first or last key as "may contain". Write a compact run with keys of 20 KiB, and call both functions.
- **At HEAD:** fixed, since `5cb33ab`. The same statements run without an error at 32, 48 and 64 million bytes

### F-002: Deleting the smallest values of a group rewrites the stored order of all groups

- **Severity / Confidence / Category:** Medium / Confirmed (measured) / performance
- **Slice / Req ID:** `sub:operators` / R-09
- **Location:** `EXTREMUM_TOMBSTONE_COMPACT_THRESHOLD` in `src/dbsp/ops/agg.rs:42`, used at `:1413` and `:1711`, `compact_prepared_update` in `src/exec/spill/spine.rs:2179`
- **Issue and failure scenario:** If the search for a new `MIN` or `MAX` skips 64 or more deleted keys, the commit merges all runs of this aggregate into one. That covers all groups, not only the one searched. A table used as a queue, where each commit deletes the 100 oldest rows, reaches the threshold in every commit. Each commit then costs time in proportion to the whole table. The plan asked for a cleanup that is "prefix-local".
- **Evidence:** view `SELECT k, MIN(id) FROM t GROUP BY k` with two groups, deletes of the 200 smallest ids, optimized build, median of 20 deletes:

  | Rows in the table | `b5b2afc` | `e9749bf` | HEAD |
  | --- | --- | --- | --- |
  | 50,000 | 4.3 ms | 21.5 ms | 14.3 ms |
  | 100,000 | 5.9 ms | 40.5 ms | 24.5 ms |
  | 200,000 | 5.9 ms | 88.2 ms | 46.7 ms |

  Deletes of 20 rows stay below the threshold and got faster (11.0 to 0.6 ms).
- **Fix and regression test:** compare the skipped keys with the size of the runs, for example compact only if a fixed share of all keys is deleted, or only merge the small runs. Count the rows written by compactions while a queue of 100,000 rows is emptied in steps of 100, and expect a small multiple of the deleted rows.
- **At HEAD:** open. The threshold is still 64 (`crates/fdb-query/src/dbsp/ops/agg.rs:44` and `:1805`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing at HEAD. At this commit, F-001 should be fixed first, because it stops all writes.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:run-file`: An insert panics if compact runs hold long keys, and later writes fail too. At HEAD: fixed
- F-002 (Medium), `sub:operators`: Deleting the smallest values of a group rewrites the stored order of all groups. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- **F-001:** run the gate test for compact readers (`f019_...`) a second time with keys of 20 KiB and a limit of 1 MiB. The existing test only uses 64-bit integers, so all sampled keys fit.
- **F-002:** empty a large table from the front under views with `MIN`, and from the end under views with `MAX`, and check the number of rows written per commit.
- The gate test for `MIN` and `MAX` measures only the blocks read after the cleanup. It should also measure the commit that does the cleanup.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `e9749bf`, debug build | 747 passed, 0 failed, 0 ignored |
| Random changes, 30 kinds of views, compared with their queries: much memory, and long texts with 1,000,000 to 3,000,000 bytes | 27,685 comparisons, no difference |
| The same with 120,000 and 400,000 bytes, two writing threads | 3,011 and 3,919 comparisons, no difference |
| Change streams under concurrent writes | 5,747 snapshots, no difference |
| One insert of 400 rows with texts of 4,000 to 13,000 bytes under seven kinds of views, 1 to 8 million bytes | right row counts wherever the insert was accepted. At 4,000,000 bytes, `LEFT JOIN` is refused here but not before, and `MIN` with `MAX` is accepted here but not before |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 196, 16 and 0 |
| Sorts of 6,000 rows with four workers, 262,144 and 524,288 bytes | no wrong result. Refused: 8 and 0 |
| 60 aggregate queries with 24,000 and 200,000 bytes | no wrong result. Refused: 51 and 0 |
| Times of 15 queries, optimized build, against `b5b2afc` | the same within about 12 percent |
| Creating views over 200,000 rows, against `b5b2afc` | `MIN` 1,179 to 389 ms, `LEFT JOIN` 5,859 to 3,206 ms, plain filter 328 to 110 ms |

**Not verified**

- The random view test at 400,000 bytes was stopped by my time limit for `b5b2afc`, so the numbers of refused changes were not compared at that limit.
- Crashes of the machine while a durable file is renamed were only checked by reading.
- The limit on open files was not measured from outside the process. The commit's own test covers it.
