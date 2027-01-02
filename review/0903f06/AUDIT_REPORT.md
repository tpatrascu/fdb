# Audit report: `0903f06`

**architecture_review_plan.md A3 implementation**

- **Target:** `0903f06f6b3aeb92e3edb843998cbad84d21d425` (2026-12-18 00:54:16 +0200), range `0903f06^..0903f06`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, "Workstream A3: Shared SQL, OLAP, spill and DBSP semantics"
- **Method:** One auditor read the changes outside tests. Random queries, filters, joins and windows were compared with SQLite and with `4260111`, the code before this commit. The random view test, the change stream test, a test that creates views during writes, and timing sets ran on both
- **Line numbers:** those of `0903f06`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit makes queries and views share their rules for types, join keys, float sums and window frames. Views are now filled in one step, so a view such as `10 / COUNT(*)` no longer fails on an empty start. The random tests found no wrong rows in views or streams, and ordinary queries cost the same CPU work as before.

Three things got worse. `CASE` and `COALESCE` over an integer and a float now return text, so `MAX` and comparisons give wrong results or fail. This follows the plan, which overlooked that a column without a type becomes `VARCHAR`. Creating a view with a join or a window over more than about 16,000 rows takes 12 to 29 times as long, and blocks all writes meanwhile. A view that joins `TIMESTAMP` with `VARCHAR` now compares every pair of rows.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 2 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:types` | `src/sql/{types,expr,binder}.rs`, `src/sql/ir/mod.rs`, `src/exec/vec_expr.rs` | R-01 |
| `sub:keys` | `src/exec/{keys,join_core}.rs`, `src/exec/pipeline/join.rs`, `src/dbsp/ops/join.rs`, `src/dbsp/circuit.rs` | R-02, R-03 |
| `sub:window` | `src/exec/pipeline/window.rs`, `src/exec/pipeline/window/frame.rs` | R-04 |
| `sub:views` | `src/db.rs`, `src/dbsp/{circuit,view,operator}.rs`, `src/dbsp/ops/*`, `src/sql/views.rs`, `src/exec/spill/spine.rs` | R-05, R-06 |
| `sub:gate` | `src/exec/pipeline/{scheduler,agg}.rs`, `tests/*`, `architecture_review_plan_A3_results.md` | R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | One set of type rules for `CASE`, `COALESCE`, unary and binary operators | `sub:types` | Partial | implemented as the plan says, but the result is wrong for integer and float branches | F-001 |
| R-02 | Shared key encoding, without encoding group keys twice | `sub:keys` | Met | read; the random view test finds no difference | – |
| R-03 | Views use the join rules of queries: `NULL` check before parsing, mixed types, conditions in order | `sub:keys` | Partial | results are right; joins of mixed types read all pairs | F-003 |
| R-04 | Exact float sums in all windows, and every frame with little memory | `sub:window` | Met | random windows agree with SQLite. Float sums in windows take up to twice as long in memory (26 ms before, 55 ms now, for 60,000 rows) | – |
| R-05 | Views are filled in one step, with one scan per table | `sub:views` | Partial | results are right; filling is much slower for joins and windows | F-002 |
| R-06 | Definitions of views are cut out correctly, and their dependencies survive `LIMIT 0` | `sub:views` | Met | read, and the new tests cover it | – |
| R-07 | The `DISTINCT` test that failed before passes, as does the whole suite | `sub:gate` | Met | 854 tests pass; the document reports 0 failures in 30 runs | – |

## 4. Canonical findings

### F-001: `CASE` and `COALESCE` over integers and floats return text

- **Severity / Confidence / Category:** High / Confirmed by running / correctness
- **Slice / Req ID:** `sub:types` / R-01
- **Location:** `src/sql/types.rs:62` (`lossless_common_type`) and `:84` (`unify_branch_types`); the fallback `unwrap_or(DataType::VarChar)` in `src/sql/binder.rs:2725`, `:3497`, `:4718` and `src/sql/ir/lower.rs:352`
- **Issue and failure scenario:** For an `INT64` and a `FLOAT64` branch the new rule returns no type. Columns without a type become `VARCHAR`. With rows `(b, f)` = (9, 1.5), (10, 2.5), (100, 3.5), (NULL, 20.5):
  - `SELECT MAX(COALESCE(b, f)) FROM t` returns the text `9`. The right answer is 100.
  - `SELECT SUM(x) FROM (SELECT COALESCE(b, f) AS x FROM t) q` fails with "cannot cast '20.5' to INT64".
  - `SELECT COALESCE(AVG(f), 0) FROM t` returns text. It returned a float before. A view with this column cannot be compared with a number: "cannot compare VARCHAR and INT64".
  - `INSERT INTO d SELECT id, COALESCE(b, f) FROM t` into a `BIGINT` column fails. It worked before.

  Before this commit the first branch decided the type. That was wrong too when the integer came first, because `0.5` became `0`. But the common forms `COALESCE(AVG(f), 0)` and `CASE WHEN … THEN SUM(f) / COUNT(b) ELSE 0 END` were right, and now are not.
- **Evidence:** 12 of 21 queries over such columns return other values or fail, compared with `4260111`. Views store the text. The new test `branch_lattice_preserves_conflicts_and_lossless_promotions` expects "no type" for this pair, so it protects the error.
- **Fix and regression test:** give this pair the type `FLOAT64`, as PostgreSQL does. Test values and types of `MAX`, `SUM`, `ORDER BY`, comparisons and views over such columns.
- **At HEAD:** fixed (`de6a7e8`, 2027-01-02). Every version between the two has the error.

### F-002: Creating a view with a join or a window takes 12 to 29 times as long above about 16,000 rows

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance
- **Slice / Req ID:** `sub:views` / R-05
- **Location:** `src/dbsp/circuit.rs:1564` (`bootstrap_from_snapshot`), `src/exec/spill/spine.rs:2175` (`mem_runs.len() >= LEVEL_FANOUT`), `src/exec/spill/merge.rs:389` (`exhaust_disk`)
- **Issue and failure scenario:** All rows of a table now form one input. As soon as it has four batches, it is written to a temporary file, even if memory is free. The join then looks up each key in that file. After every lookup the decoded block is dropped, and the next key, which is usually in the same block, reads and decodes the whole block again. Until the view is filled, `commit_ddl_gate` is held, so no other transaction can commit.
- **Evidence:** optimized build, 1 GB memory, batches of 4,096 rows, times in milliseconds. In a profile, 70 percent of the time is spent in `decode_exec_batch_inner`. With 80,000 rows, the `LEFT JOIN` view took 1.6 seconds before and 45 seconds now.

  | View | 10,000 rows, before / now | 20,000 rows, before / now | 40,000 rows, before / now |
  | --- | --- | --- | --- |
  | `JOIN` | 176 / 128 | 195 / 4,121 | 643 / 9,740 |
  | `LEFT JOIN` | 796 / 198 | 757 / 9,117 | 1,845 / 26,716 |
  | `ROW_NUMBER()` | 107 / 79 | 138 / 1,994 | 377 / 5,271 |

- **Fix and regression test:** keep the decoded block while lookups arrive in key order, and write to disk only when memory is short. Test that creating a view over 20,000 rows decodes each block a small, fixed number of times.
- **At HEAD:** mostly fixed. The same views over 40,000 rows take 322, 1,043 and 1,107 ms.

### F-003: A view that joins `TIMESTAMP` with `VARCHAR` compares every pair of rows

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance
- **Slice / Req ID:** `sub:keys` / R-03
- **Location:** `src/exec/join_core.rs:179` (`Comparison::Deferred`), `src/dbsp/circuit.rs:2160`
- **Issue and failure scenario:** For such a pair of types, and for others that cannot be compared by their bytes, all rows that are not `NULL` now share one key. Each row on one side is compared with each row on the other. The results document says that this path "can examine many pairs", but gives no numbers and no limit. Twice the rows take four times as long, and no other transaction can commit while the view is created.
- **Evidence:** creating a view `a JOIN b ON a.ts = b.s`, optimized build:

  | Rows on each side | `4260111` | `0903f06` | HEAD |
  | --- | --- | --- | --- |
  | 500 | 22 ms | 1,391 ms | 1,021 ms |
  | 1,000 | 43 ms | 6,001 ms | 4,962 ms |
  | 2,000 | 95 ms | 30,435 ms | 20,537 ms |

- **Fix and regression test:** use the parsed timestamp as the key for texts that can be parsed, and put only the others into the shared bucket, so that their error still appears when it must. Test that the number of compared pairs stays close to the number of matches.
- **At HEAD:** open (`crates/fdb-query/src/exec/join_core.rs:311`)

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:types`: `CASE` and `COALESCE` over integers and floats return text. At HEAD: fixed

**Tier 2: optional or polish (Medium, Low)**

- F-003 (Medium), `sub:keys`: A view that joins `TIMESTAMP` with `VARCHAR` compares every pair of rows. At HEAD: open
- F-002 (Medium), `sub:views`: Creating a view with a join or a window takes 12 to 29 times as long above about 16,000 rows. At HEAD: mostly fixed

## 6. High-leverage adversarial and differential tests to add

- Random expressions over columns of all number types, with the type and the value compared with PostgreSQL's rules, in queries and in views.
- Creating each kind of view over 1, 4 and 20 batches, with the number of decoded blocks checked.
- Joins over each pair of key types, with the number of compared pairs checked.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `0903f06`, debug build | 854 passed, 0 failed, 1 ignored |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 234, 18 and 0 (before: 229, 19 and 0) |
| 700 random filters, compared with `4260111` | no difference |
| 21 queries and five views over `CASE` and `COALESCE` with integers and floats | 12 queries and four views differ: F-001 |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,818, 1,952, 5,606 and 1,402 comparisons, no difference |
| Views created and dropped while two threads write, with much memory and with 1,000,000 bytes | 142 comparisons each, no difference |
| Change streams under concurrent writes | 7,063 snapshots, no difference |
| CPU instructions of 15 queries, five joins and 24 sorts, optimized build, against `4260111` | up to 1.5 percent fewer |

With little memory, two asynchronous views stopped catching up. This is F-002 of `review/ff190ce`, which this commit does not change.

**Not verified**

- The random `DISTINCT` test with 256 KiB was not repeated. The numbers are those of the results document.
- F-002 was measured with one batch size. With smaller batches the limit of four batches is reached with fewer rows.
