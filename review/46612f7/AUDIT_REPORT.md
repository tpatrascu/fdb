# Audit report: `46612f7`

**vectorized_optimizer_dbsp_spine phase 3 plan comp 1 impl**

- **Target:** `46612f7fe71d902dd3ea9634078a9d675eeeeb86` (2026-12-04 22:02:21 +0200), range `46612f7^..46612f7`, without uncommitted changes
- **Plan / spec:** `progress/phase3_vectorized_push_pipelines.md` (Component 1, design decisions 2 and 4), `specs/vectorized_optimizer_dbsp_spine_spec.md` §4.1, §10.1, §10.3
- **Method:** One auditor read all changes and tested them with programs against a simple model. The earlier review was read afterwards. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `46612f7`. "At HEAD" says whether a finding still applies at `c7646b8`

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

The commit adds the unit of data for the new query engine, a batch of columns with optional weights, and replaces the scan settings with settings for the whole engine. The batch operations are right: 7,956 random operations and 3,000 random streams agree with a simple model. The settings reach the scans as before.

The weak part is the coalescer, which joins small batches. It loses rows after `finish` (F-001) or with a wrong schema (F-003), and with weights it keeps far too much memory (F-002). Nothing calls it yet, so queries are not affected. All three are fixed in the current code.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 3 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:batch` | `src/exec/batch.rs` | R-02, R-03 |
| `sub:config` | `src/exec/mod.rs`, `src/db.rs`, `src/lib.rs`, tests, `progress/phase3_vectorized_push_pipelines.md` | R-01 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | `DbConfig::scan` becomes `DbConfig::exec: ExecutionConfig` with seven settings and their defaults, and `ExecutionStats` has seven counters | `sub:config` | Partial | `src/exec/mod.rs:74`. All defaults are as planned. Checks and documents are incomplete | F-004, F-006 |
| R-02 | `ExecBatch` keeps rows and weights together in `filter`, `take`, `slice`, `concat`, `negate` and `drop_zero_weights`, also without columns. `ExecBatchCoalescer` joins small batches | `sub:batch` | Partial | the random test agrees, also without columns. The coalescer has three defects | F-001, F-002, F-003 |
| R-03 | Converters between rows and columns for all types | `sub:batch` | Met | `src/exec/batch.rs:546`, `:711`. NULL in a column without NULL gives an error | F-005 |

## 4. Canonical findings

### F-001: Rows that are added after `finish` disappear without an error

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:batch` / R-02
- **Location:** `src/exec/batch.rs:323`, `:392`
- **Issue and failure scenario:** `finish` marks the coalescer as finished, and every later `finish` returns at once. But `push` does not check the mark. It accepts more rows, which nothing returns any more. An operator that empties the coalescer at a boundary and then goes on loses rows silently. Nothing calls the coalescer yet.
- **Evidence:** after the first `finish_and_drain`, a second `push` of 2 rows returns `Ok`, and the next `finish_and_drain` returns 0 rows.
- **Fix and regression test:** return an error from `push` after `finish`. Test: the steps above.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-002: Joined batches with weights keep the memory of all their source batches

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:batch` / R-02
- **Location:** `src/exec/batch.rs:379`, `:251`
- **Issue and failure scenario:** Batches without weights go through the coalescer of Arrow, which copies text into new buffers. Batches with weights, as the views will use them, are joined with `concat`, which only refers to the old buffers. So a few filtered rows keep all the text that they were filtered from. `compact_views` was written for this, but nothing calls it.
- **Evidence:** 40 batches of 1,000 texts, 2 rows kept of each: 80 KB of text keep 188 KB alive without weights, and 41 MB with weights.
- **Fix and regression test:** call `compact_views` on each finished batch if it refers to much more memory than it uses. Test: measure the buffers as above.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-003: Batches with other columns lose rows, lose columns or panic

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:batch` / R-02
- **Location:** `src/exec/batch.rs:370`, `:263`
- **Issue and failure scenario:** Neither `push` nor `concat` compares the schema. With weights, a wrong batch is accepted first. The error comes when a chunk is built, but by then the rows are already out of the buffer, so `finish` returns success with nothing. Without weights, `push` panics. `concat` with a schema that has fewer columns drops the others. The earlier review found this (C1-F02, C1-F06, C1-F07), and it was missed here at first.
- **Evidence:** two batches with text in a coalescer for `BIGINT`: with weights `Ok`, then an error, then `finish` with 0 batches. Without weights both panic. Two columns joined with a schema of one: 2 rows with 1 column.
- **Fix and regression test:** compare the schema first in `push` and `concat`, and keep the rows until the chunk is built. Test: the cases above.
- **At HEAD:** not there any more. `main` (`c7646b8`) passes the same test

### F-004: Some new settings are not checked, and the memory settings have no effect

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / missing-req
- **Slice / Req ID:** `sub:config` / R-01
- **Location:** `src/exec/mod.rs:103`
- **Issue and failure scenario:** `validate` checks three of seven settings. `worker_threads`, `target_batch_size` and `cursor_chunk_leaves` accept 0, which is silently read as 1. A very large batch size ends the first query with a panic. The limits for memory and spilling are public now but are not used until later parts of the plan, which their description does not say.
- **Evidence:** `Database::open` accepts 0 for all three and 1,000,000 threads. With `target_batch_size = usize::MAX`, a `SELECT` panics with 'capacity overflow'. With `memory_limit_bytes = 1`, a query with `GROUP BY` runs as usual.
- **Fix and regression test:** check all settings, with upper limits, and describe which have no effect yet. Test: one case for each setting.
- **At HEAD:** mostly fixed. `main` (`c7646b8`) checks the number of threads and refuses 0 everywhere, and the memory limit works. But `target_batch_size = usize::MAX` still panics

### F-005: One long constant is copied for every row

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:batch` / R-03
- **Location:** `src/exec/batch.rs:502-536`
- **Issue and failure scenario:** `value_to_array` repeats one value for a whole batch. For text, it appends the same bytes for each row, although the array type can refer to one copy many times.
- **Evidence:** a text of 100,000 bytes for 4,096 rows takes 430 MB and 190 to 260 ms.
- **Fix and regression test:** append the text once and repeat only the reference. Test: measure the buffers.
- **At HEAD:** the function still does this (430 MB). In SQL it was not seen: a query that returns such a text beside 40,000 rows with `LIMIT 10` used at most 100 MB in `main` (`c7646b8`)

### F-006: Two documents still name the setting that was removed

- **Severity / Confidence / Category:** Low / Confirmed (read) / missing-req
- **Slice / Req ID:** `sub:config` / R-01
- **Location:** `docs/ARCHITECTURE.md:149`, `docs/DBSP_ZSETS.md:56`
- **Issue and failure scenario:** The commit replaces `DbConfig::scan` with `DbConfig::exec`, but two documents still tell users to set `DbConfig::scan`.
- **Evidence:** both lines name `DbConfig::scan`, which no longer exists.
- **Fix and regression test:** name `DbConfig::exec`.
- **At HEAD:** fixed. `main` no longer names it, and `tests/docs_tests.rs` looks for deleted names

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-004 (Low), `sub:config`: Some new settings are not checked, and the memory settings have no effect. At HEAD: mostly fixed
- F-006 (Low), `dom:api`: Two documents still name the setting that was removed. At HEAD: fixed

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:batch`: Rows that are added after `finish` disappear without an error. At HEAD: not there any more
- F-002 (Medium), `dom:concurrency-perf`: Joined batches with weights keep the memory of all their source batches. At HEAD: not there any more
- F-003 (Medium), `sub:batch`: Batches with other columns lose rows, lose columns or panic. At HEAD: not there any more
- F-005 (Low), `dom:concurrency-perf`: One long constant is copied for every row. At HEAD: the function still does this (430 MB)

## 6. High-leverage adversarial and differential tests to add

- **F-001, F-003:** random sequences of `push`, `next_completed` and `finish`, some with wrong schemas. Each row must come out once, or an error must be returned.
- **F-002:** filter 1 of 500 rows from batches with long text, with and without weights, and compare the size of the buffers.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `46612f7`, debug build | 258 passed, 0 failed, 0 ignored |
| Random operations on batches of 0 to 3 columns, with and without weights, compared with a model made of rows | 7,956 operations and 3,000 streams of the coalescer agree |
| A database opened with 8 unusual settings, then a query with `GROUP BY` | F-004 |
| Memory of joined batches, and of a repeated long text | F-002, F-005 |

**Not verified**

- The counters in `ExecutionStats` are not written anywhere yet, so they could not be tested in queries.
