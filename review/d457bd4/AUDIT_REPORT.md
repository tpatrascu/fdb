# Audit report: `d457bd4`

**Add udf-bench, hot-path optimizations, M5 measurements, and docs (N9/M5)**

- **Target:** `d457bd48a4278b059c147ed9a41337dde8150950` (2026-12-28 08:39:26 +0200), range `d457bd4^..d457bd4`, without uncommitted changes
- **Plan / spec:** `plans/native_udfs_plan.md` section 11 (N9), `specs/native_udfs.md`
- **Method:** read-only audit by one reviewer per slice, and a second one that did not know the first report. Both results are merged here. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `72bf819`, and again at `d20b9b8`, where the code of the findings is the same. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The fast paths for calls with one part and for dense numbers give the same results as the general ones, and output of the worker is still checked on private copies. Commits stay correct if a function fails, times out or is cancelled. Neither review found a way for a worker to give an earlier answer to a later call or to another user, a lost wake-up, or output that is used without a check. What needs work is the early wake-up of workers, which often has no effect, costs commits that no function concerns and can keep workers from ending, and the evidence for the goals of M5, which is weaker than the summary says. All findings still apply at `72bf819`: the files of the worker, the pool, the conversion, the benchmark and the results have not changed since, and the code in `view.rs` and `txn.rs` has only moved.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 5 | 5 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:udf-hot-path` | `AGENTS.md` (+3/-2), `Cargo.toml` (+4/-0), `README.md` (+5/-0), `crates/fdb-udf-worker/README.md` (+4/-4), `crates/fdb-udf-worker/src/linux/memory.rs` (+77/-15), `crates/fdb-udf-worker/src/linux/mod.rs` (+93/-18), `crates/fdb-udf-worker/src/linux/tests.rs` (+1/-1), `crates/fdb-udf/README.md` (+5/-3), `docs/ARCHITECTURE.md` (+8/-5), `docs/CDC.md` (+5/-0), `docs/CONFIGURATION.md` (+24/-1), `docs/CONTRIBUTING.md` (+11/-0), `docs/DBSP_ZSETS.md` (+10/-0), `docs/ERRORS.md` (+14/-1), `docs/EXECUTION.md` (+4/-0), `docs/OPERATIONS.md` (+14/-0), `docs/RUST_API.md` (+33/-0), `docs/SQL.md` (+30/-3), `docs/SQL_INTERNALS.md` (+2/-0), `docs/STORAGE_FORMAT.md` (+10/-8), `plans/native_udfs_plan.md` (+4/-3), `plans/native_udfs_results.md` (+130/-1), `specs/graph_reqs.md` (+1/-1), `src/bin/udf-bench.rs` (+1127/-0), `src/db/txn.rs` (+10/-0), `src/dbsp/view.rs` (+56/-1), `src/udf/convert.rs` (+241/-33), `src/udf/mod.rs` (+4/-0), `src/udf/pool.rs` (+130/-57), `tests/bench_tmp_tests.rs` (+2/-1) | R-01 to R-09 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | The fast conversion gives the same results, and output of a worker is validated and copied before use | `sub:udf-hot-path` | Met | `src/udf/convert.rs:207,307-312,857-912`, `crates/fdb-udf-worker/src/linux/memory.rs:178-246` | - |
| R-02 | Shared memory keeps its bounds checks, permissions and confinement; `unsafe` is justified | `sub:udf-hot-path` | Met | `linux/memory.rs:117-148`, `linux/mod.rs:379-446`: at most 2 tickets in 4 slots | F-007 |
| R-03 | The pool keeps wake-ups, limits, accounting, retirement and the identity of workers right | `sub:udf-hot-path` | Partial | `src/udf/pool.rs:690-748,1041-1080`. Wake-ups, limits and identity are right, but workers may never end | F-001, F-002, F-006, F-008 |
| R-04 | Commits stay correct if a function fails, and views without functions pay nothing | `sub:udf-hot-path` | Partial | Correctness unchanged; the wake-up is only an attempt, before anything is durable (`src/db/txn.rs:1185`) | F-001, F-002 |
| R-05 | Disabled, or without definitions: no process, thread, timer, pool or reservation | `sub:udf-hot-path` | Met | `src/db/txn.rs:1185`, `src/udf/pool.rs:696`, `tests/udf_isolation_tests.rs` | - |
| R-06 | `udf-bench` uses `local_tmp`, is listed, covers M5, and measures what it says | `sub:udf-hot-path` | Partial | `src/bin/udf-bench.rs:42`, `tests/bench_tmp_tests.rs:13` | F-004, F-009 |
| R-07 | The results for M5 are recorded, with missed goals | `sub:udf-hot-path` | Partial | The tables of all runs are complete, the summary is not | F-003 |
| R-08 | The documentation agrees with the code | `sub:udf-hot-path` | Partial | Opt-in and `IMMUTABLE` are documented (`docs/SQL.md:486`, `docs/DBSP_ZSETS.md:464`) | F-007, F-010 |
| R-09 | Tests cover the new fast paths | `sub:udf-hot-path` | Partial | Success is covered by `tests/udf_catalog_tests.rs` and `crates/fdb-udf-worker/tests/channel.rs` | F-005 |

## 4. Canonical findings

### F-001: The early wake-up makes all later ones do nothing, also in the next commit

- **Severity / Confidence / Category:** Medium / Confirmed by code trace / perf
- **Slice / Req ID:** `sub:udf-hot-path` / R-03, R-04
- **Location:** `src/dbsp/view.rs:4536-4539`, `src/db/txn.rs:1185-1191`, `crates/fdb-udf-worker/src/linux/mod.rs:244-255`
- **Issue and failure scenario:** A commit now wakes the workers of its views before it prepares its changes. A worker answers that at once, polls for up to 10 µs and sleeps again. If the preparation or an earlier view takes longer, the worker sleeps when it is needed, and the later wake-up does nothing. The same happens in the next commit if the first one skipped the view or was aborted. So the first call pays for a whole wake-up, 21 to 52 µs in the recorded results, which this change was meant to hide.
- **Evidence:** `Worker::pre_wake` only publishes a ticket if `wake_pending` is false. Only a real call clears that (`mod.rs:384,465`), not the answer to the ticket.
- **Fix and regression test:** if the answer to the pending ticket is there, check and retire it, then publish a new one. Test with a fake peer: wake, answer, wake again, and expect a second ticket; then make a call, also when the ticket numbers wrap around. At HEAD: `src/dbsp/view.rs:4586`, `src/db/txn.rs:1189`.

### F-002: With functions enabled, a commit looks at all views, wakes workers of views that it does not concern, and keeps them from ending

- **Severity / Confidence / Category:** Medium / Confirmed by code trace / perf
- **Slice / Req ID:** `sub:udf-hot-path` / R-04
- **Location:** `src/dbsp/view.rs:4465-4490`
- **Issue and failure scenario:** 5,000 views `WHERE list = k` read one table, and `udf.enabled` is on. Each commit to that table now walks through all views of the database under the lock of the registry, also if no function exists. If the views call a function, it also tries about 5,000 wake-ups, with two locks of the pool each, although the commit concerns at most one of the views. `docs/SQL.md:1322` says that such views cost a commit next to nothing.
  - **Workers do not end.** A worker should end after a minute without a call (`specs/native_udfs.md:123`). Each early wake-up starts that minute again, also if it sends nothing. With one commit a minute that concerns none of the views with the function, the worker and its memory stay for as long as that goes on.
  - The recorded comparison without functions cannot show the cost, because its table has a single view.
- **Evidence:** The function only tests `table_readers.contains_key` and then filters `views_by_id.values()`. The real path uses `reading_rows_of` and `reached_by` (`:5023`), which leave out views by the value of the key. `UdfRuntime::pre_wake` puts the worker back with `idle_since: Instant::now()` (`src/udf/pool.rs:730`), and `reaper_loop` counts from there (`:1610`). Before this commit, only views that the commit concerns got a wake-up, so a call followed.
- **Fix and regression test:** keep the views with functions for each table, and wake each function once, after `reading_rows_of`. Keep the old `idle_since` when a worker is only woken. Test: views with a key and a function, a short idle time, and commits of rows that none wants. No wake-up is sent, and the worker ends. At HEAD: `src/dbsp/view.rs:4491-4540`.

### F-003: The summary for M5 leaves out results that missed their goal

- **Severity / Confidence / Category:** Medium / Confirmed / missing-req
- **Slice / Req ID:** `sub:udf-hot-path` / R-07
- **Location:** `plans/native_udfs_results.md:833`, `plans/native_udfs_plan.md:5`
- **Issue and failure scenario:** The goal for commits, at most 50 µs more, is listed as met with 8.7 to 37.0 µs. The table above it also has 50.89 µs with fixed processors, and 50.17 and 79.35 µs after a pause. The summary does not mention them. It gives 2.78 to 2.94 ns per row for the channel, but the table has 2.94, 3.32 and 3.15, and 2.78 nowhere. 3.01 to 3.02 ns per row in fdb misses the goal of 3 ns, and 0.48 to 0.56 µs per call the goal of 0.3 µs. Both are "open notes", not missed goals. The plan says that M1 to M5 are "implemented and verified".
- **Evidence:** Compared the summary with the tables in the same file.
- **Fix and regression test:** say for each goal whether it was met, missed or both, with all runs, and correct the status of the plan. No test is needed.

### F-004: The benchmark compares two different spans of time for commits after a pause

- **Severity / Confidence / Category:** Medium / Confirmed / bug
- **Slice / Req ID:** `sub:udf-hot-path` / R-06, R-07
- **Location:** `src/bin/udf-bench.rs:721-731` and `:786-801`
- **Issue and failure scenario:** The baseline measures `begin_txn`, `insert` and `commit` in a loop without a pause. The case after a pause only measures `commit`, and subtracts that baseline. So the added time is too small by the time of `begin_txn` and `insert`. On the other hand, the baseline has no pause, which makes the added time too large. The results are 47.05 and 50.17 µs for a goal of 50 µs, so they show neither that it was met nor that it was missed.
- **Evidence:** `t0` is set before `begin_txn` in the baseline and after `insert` in the other case.
- **Fix and regression test:** measure the same span in both with one helper, add a baseline with the pause of 2 ms, and measure again.

### F-005: Nothing tests a failure while a wake-up is pending, which is the normal path of a commit with functions

- **Severity / Confidence / Category:** Medium / Confirmed by reading the tests / test-gap
- **Slice / Req ID:** `sub:udf-hot-path` / R-09
- **Location:** `crates/fdb-udf-worker/src/linux/mod.rs:379-446`, `crates/fdb-udf-worker/src/linux/tests.rs:150-190,318-331`
- **Issue and failure scenario:** The commit changes one argument in the tests of the channel and adds none. Wrong results, crashes and time limits of calls with one part are covered (`crates/fdb-udf-worker/tests/channel.rs:217`, `tests/udf_isolation_tests.rs`), and so is a wake-up before a call that succeeds. Not covered are:
  - a failed row, a crash or no answer while a wake-up is pending, and using the worker again after the failed row;
  - a wrong answer to the wake-up itself (`mod.rs:429-436`);
  - cancelling a call with one part. The tests for that use four parts, which take the old path;
  - an invalid byte for NULL within a block of 8 (`memory.rs:151-176`);
  - `pre_wake_sync_views`, and the skipped check of F-008.

  A mistake in the numbers of the tickets there would give a call the answer of another one, and no test would fail.
- **Evidence:** Compared the sizes of the calls in the tests with the condition for the fast path, `rows <= MAX_ROWS` and no other deadline.
- **Fix and regression test:** the first and the fifth test in section 6.

### F-006: The host polls twice, so for up to 20 instead of 10 µs

- **Severity / Confidence / Category:** Low / Confirmed by code trace / perf
- **Slice / Req ID:** `sub:udf-hot-path` / R-03
- **Location:** `crates/fdb-udf-worker/src/linux/mod.rs:417-428` and `:266-268`
- **Issue and failure scenario:** A call with one part whose answer takes longer than the time for polling, for example after a pause. The fast path polls, then `receive` polls again for the same time before it sleeps. NU-5 allows 10 µs.
- **Evidence:** Both use `poll(.., self.pauses)`. Before this commit there was only the one in `receive`.
- **Fix and regression test:** tell `receive` that polling is over. Test: count the rounds with a peer that never answers.

### F-007: The result of a dense batch of numbers is no longer reserved in the memory manager

- **Severity / Confidence / Category:** Low / Confirmed by code trace / integration
- **Slice / Req ID:** `sub:udf-hot-path` / R-02, R-08
- **Location:** `src/udf/convert.rs:857-860`, `docs/CONFIGURATION.md:216`
- **Issue and failure scenario:** The fast path only compares `used_bytes` plus its own bytes with the limit. Several threads close to the limit can all pass and exceed it together. The documentation says that output buffers are reserved.
- **Evidence:** No `reserve` before the early returns. The slow path starts with `reserve_with_kind`.
- **Fix and regression test:** reserve the bytes for the conversion, or correct the document. Test: conversions in several threads just below the limit.

### F-008: A worker that dies within 10 ms of its last answer makes the next query fail

- **Severity / Confidence / Category:** Low / Confirmed by code trace / bug
- **Slice / Req ID:** `sub:udf-hot-path` / R-03
- **Location:** `src/udf/pool.rs:1055-1056`, `:718`
- **Issue and failure scenario:** A worker answers and is then killed, for example because the machine has no memory left. A query that reuses it within 10 ms gets `UdfFailed`. Before this commit, `acquire_worker` noticed that and started another one. For a view, it uses up the only second attempt.
- **Evidence:** `is_alive` is skipped for 10 ms, and a call outside of views has `max_attempts = 1` (`:829-833`).
- **Fix and regression test:** after a crash of a reused worker whose check was skipped, try once more in a new one, but only if the function cannot have run yet. Otherwise go back to the check. Test: a worker that ends right after its answer, and a call at once.

### F-009: "p99" is the largest of 21 averages, the time of the host counts one thread, and the throughput includes starting workers

- **Severity / Confidence / Category:** Low / Confirmed / bug
- **Slice / Req ID:** `sub:udf-hot-path` / R-06
- **Location:** `src/bin/udf-bench.rs:355-365,500-522`, `:217-222` and `:983-1002`
- **Issue and failure scenario:** The plan wants the tail latency, but a single slow call disappears in the average of 500 to 10,000 calls. `/proc/<pid>/schedstat` only has the main thread, so the threads of the pool and the database are missing in the "combined" time. The calls run on the main thread, so the recorded 2.6 to 3.6 % is probably close. With several threads, the clock starts before threads and workers do, which counts for runs of only 11 to 20 ms.
- **Evidence:** `summarize_us` gets one average for each round.
- **Fix and regression test:** measure single calls, or name the number after what it is. Add up `/proc/<pid>/task/*/schedstat`. Start the workers before the clock.

### F-010: `docs/RUST_API.md` gives a wrong return type for `create_function`

- **Severity / Confidence / Category:** Low / Confirmed / integration
- **Slice / Req ID:** `sub:udf-hot-path` / R-08
- **Location:** `docs/RUST_API.md:199`
- **Issue and failure scenario:** It says `Result<FunctionInfo>`. Code that follows the documentation does not compile.
- **Evidence:** `src/udf/store.rs:535` returns `Result<()>`. This commit added the line.
- **Fix and regression test:** correct the type. An example that is compiled would find such mistakes. At HEAD: `docs/RUST_API.md:202`.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:udf-hot-path`
- F-002 (Medium), `sub:udf-hot-path`
- F-003 (Medium), `sub:udf-hot-path`
- F-004 (Medium), `sub:udf-hot-path`
- F-005 (Medium), `sub:udf-hot-path`
- F-006 (Low), `sub:udf-hot-path`
- F-007 (Low), `sub:udf-hot-path`
- F-008 (Low), `sub:udf-hot-path`
- F-009 (Low), `sub:udf-hot-path`
- F-010 (Low), `sub:udf-hot-path`

## 6. High-leverage adversarial and differential tests to add

- A wake-up and a call with one part against a fake peer: a failed row (the worker stays usable), a wrong status of the wake-up, a crash, no answer, cancelling. Repeat while the ticket numbers wrap around.
- The same inputs with a far deadline (general path) and without one (fast path) give the same output or error, for all types and 1, 511, 512 and 513 rows.
- A second wake-up after the first was answered publishes a new ticket (F-001).
- Views with a key and a function: a commit of a row that none wants wakes nobody (F-002).
- A worker that is killed right after its answer, and a call within 10 ms (F-008).
- An invalid byte for NULL at each position, for 1 to 512 rows, compared with a check byte by byte.

## 7. Validation results and unverified areas

Checks at `72bf819`, in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,167 passed, 0 failed, 14 ignored |

- The unit tests of `fdb` ran in two parts, because the first run ended at a time limit of the audit (25 minutes) after 350 tests. The other 211 ran after it.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The numbers of M5 were not measured again.
- How often preparing a commit takes longer than the polling of a worker (F-001), and what each view costs in F-002.
- The text of the documentation about storage, CDC and recovery was only compared with the changed code.
- The build for ARM64, and the comparison with `2cdef81`.
- The order of memory accesses was only checked by reasoning, not with a tool.
