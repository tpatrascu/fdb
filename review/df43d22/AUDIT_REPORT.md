# Audit report: `df43d22`

**fix part 8 wip review/31d4676/**

- **Target:** `df43d22e2d4f3ce12ca2545bfabd0511317d2881` (2026-12-12 21:27:42 +0200), range `df43d22^..df43d22`, without uncommitted changes
- **Plan / spec:** `review/31d4676/AUDIT_REPORT.md`, findings F-023, F-015 and F-005. F-006 is marked as in progress
- **Method:** One auditor read all changes, compared aggregates and random queries with SQLite at several memory limits, compared sums of floats with exact sums, and measured the time of aggregates
- **Line numbers:** those of `df43d22`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The eighth part of the fixes for the review of spilling changes how aggregates work with little memory. Sums and averages of floats are now computed exactly and rounded once, so they no longer depend on the order of the rows or on spilling. Replaying spilled groups reserves its memory first and splits a partition that doesn't fit. Canceling now works in the middle of a partition. These three findings are fixed, and no query returned a wrong row.

Aggregates with `DISTINCT` got a new implementation that isn't finished. With little memory, many of these queries are refused, and one of the repository's tests fails (F-001). The notes say so. Not mentioned is that they are also two to eight times slower if everything fits in memory (F-002), which is still so at HEAD.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:aggregate` | `src/exec/pipeline/agg.rs`, `src/exec/pipeline/agg/{distinct_keys,exact_float_sum}.rs` | R-01 to R-04 |
| `sub:spill-core` | `src/exec/spill/{hash_part,memory,run_file}.rs` | R-02 |
| `sub:docs-and-notes` | `docs/{EXECUTION,SQL}.md`, `REMEDIATION_STATE.md` | R-05 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F-023: canceling stops the replay of a partition before the next read or write | `sub:aggregate` | Met | `src/exec/pipeline/agg.rs:955`, `:962`, `:973`. Two tests cancel before a read and before a write | – |
| R-02 | F-015: replay reserves memory before it changes a table, splits a rejected last block, and ends at the depth limit | `sub:aggregate`, `sub:spill-core` | Met | `src/exec/pipeline/agg.rs:1066`, `:1103`, `:1131`. A key is isolated at the depth limit, and a single key that doesn't fit gives a memory error | – |
| R-03 | F-005: sums and averages of floats are the same in memory and from disk | `sub:aggregate` | Met | `src/exec/pipeline/agg/exact_float_sum.rs:38`, `:99`. 91 of 91 results equal the exact sum bit by bit (30 of 91 in the commit before) | – |
| R-04 | F-006 (in progress): `DISTINCT` aggregates spill for all shapes of queries | `sub:aggregate` | Partial | mixed and hot groups spill, but many queries that fitted before are refused | F-001, F-002 |
| R-05 | Documents and notes describe the new state | `sub:docs-and-notes` | Met | the rounding rules in `docs/SQL.md` agree with the code. The notes name the failing test | – |

## 4. Canonical findings

### F-001: Aggregates with `DISTINCT` are refused much more often with little memory

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:aggregate` / R-04
- **Location:** `src/exec/pipeline/agg.rs:2281` (`write_ordinary_partials`), `:2599` (`reduce_spilled_distinct_keys`)
- **Issue and failure scenario:** Each worker now keeps one key for each group, aggregate and value, and writes these keys to disk if memory gets short. Reading them back builds a second table, whose rows must be turned into a batch before they can be written. That needs more memory than is left while the keys, the blocks for both writers and their indexes are still there. So `SELECT g, COUNT(DISTINCT x) ... GROUP BY g` fails with a memory error, although it ran with the same limit before.
- **Evidence:** 60 aggregates with `DISTINCT` over 4,000 rows. With 60,000 bytes, 50 are refused instead of 12, with 150,000 bytes 9 instead of 6, and with 400,000 bytes none. The repository's own test `partitioned_hash_aggregate_distinct_and_except_match_in_memory` (262,144 bytes) failed in both runs, also on its own. It passed in the commit before.
- **Fix and regression test:** reserve the memory for writing the reduced table before it takes its first group, and write it earlier. The test above is the regression test.
- **At HEAD:** mostly gone. The test passes, and no query is refused with 150,000 bytes. With 60,000 bytes, 17 are refused, still a little more than the 12 before this commit

### F-002: Aggregates with `DISTINCT` are two to eight times slower in memory

- **Severity / Confidence / Category:** Medium / Confirmed (measured) / perf
- **Slice / Req ID:** `sub:aggregate` / R-04
- **Location:** `src/exec/pipeline/agg.rs:2407` (`consume_distinct_batch`), `src/exec/pipeline/agg/distinct_keys.rs:47` (`insert_key`)
- **Issue and failure scenario:** Sets of plain numbers were replaced by one set of byte strings. For each value that isn't `NULL`, the operator now allocates a key with the group, the number of the aggregate and the value, and changes the shared memory counter several times. It also handles 64 rows at a time. In the end it decodes every key again. All this also happens if the query needs no disk at all, so every `COUNT(DISTINCT x)` pays for it.
- **Evidence:** 100,000 rows, two workers, 500 MB, optimized build, best of 4, in the commit before and here: `COUNT(DISTINCT x)` in 10 groups 13 and 50 ms, in 20,000 groups 33 and 79 ms, without groups 6 and 34 ms. `SUM(DISTINCT x), COUNT(DISTINCT g)` 7 and 65 ms.
- **Fix and regression test:** keep typed sets for numbers as long as the query fits in memory, and build byte keys only when it spills. Look for the key with a reused buffer, and allocate only for new values. Add `COUNT(DISTINCT)` to a benchmark.
- **At HEAD:** still there. The same four queries take 44, 53, 29 and 60 ms, while the other aggregates have become faster than they were here

### F-003: Code for tracing was left in the library

- **Severity / Confidence / Category:** Low / Confirmed (read) / architecture
- **Slice / Req ID:** `sub:spill-core` / R-04
- **Location:** `src/exec/spill/memory.rs:278` (`try_grow`), `src/exec/pipeline/agg.rs:2372`, `:2395`
- **Issue and failure scenario:** If the environment variable `FDB_F006_TRACE` is set, the library prints every refused reservation to the error output of the program that uses it. Refused reservations are normal while spilling, and each one now reads the environment.
- **Evidence:** the three places above. The notes describe the trace as temporary.
- **Fix and regression test:** remove it.
- **At HEAD:** fixed. The next commit, `1cd4b60`, removes it

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `dom:concurrency-perf`: Aggregates with `DISTINCT` are two to eight times slower in memory. At HEAD: still there
- F-001 (Medium), `sub:aggregate`: Aggregates with `DISTINCT` are refused much more often with little memory. At HEAD: mostly gone
- F-003 (Low), `sub:spill-core`: Code for tracing was left in the library. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- **F-001:** the 60 aggregates with limits from 60,000 to 400,000 bytes, in which a fifth of the groups has only `NULL` values. Compare with the results in memory.
- **F-002:** a benchmark of `COUNT(DISTINCT x)` with no, few and many groups that fails if it gets more than 1.5 times slower than `COUNT(*)` over `SELECT DISTINCT`.
- Sums of numbers from 2^-1074 to 2^1000 that mostly cancel each other, compared with `math.fsum` of Python, in memory and from disk.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `df43d22`, debug build | 665 passed, 1 failed, 0 ignored (failed twice: `partitioned_hash_aggregate_distinct_and_except_match_in_memory`) |
| Sums and averages of 3,000 floats in 30 groups from 2^-1074 to 2^1000, compared with `math.fsum` | 91 of 91 bit-exact in memory. With 30,000 bytes the 31 results that were returned are bit-exact too, and 2 of 4 queries were refused |
| 60 aggregates with `DISTINCT`, mixed with others, with a large group and groups of only `NULL`, compared with SQLite, with 60,000, 150,000 and 400,000 bytes | no wrong result. Refused: 50, 9 and 0 (12, 6 and 0 in the commit before) |
| 400 random queries, two workers, compared with SQLite, with 24,000, 60,000, 200,000 and 100,000,000 bytes | no wrong result. Refused: 209, 91, 15 and 0 (199, 73, 13 and 0 before) |
| 400 other random queries, one worker, with 24,000 and 200,000 bytes | no wrong result. Refused: 187 and 16 (171 and 13 before) |
| `DISTINCT` over `CASE` with integers and floats, `-0.0`, `NULL` and large unsigned numbers | the same as in the commit before. `1` and `1.0` count as two values, which HEAD has changed |
| Time in memory of `SUM(float)` in 20,000 groups, and of `SELECT DISTINCT` | 10 and 17 ms (HEAD: 8 ms). `SELECT DISTINCT` didn't change |

**Not verified**

- An exact sum needs 280 bytes for each group. That this is counted was read, not measured.
