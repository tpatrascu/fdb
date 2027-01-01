# Audit report: `d9b9078`

**Let filters and depth limits enter a recursion (PL-15)**

- **Target:** `d9b9078de44d08017e919a41a2c1b34b6976dd28` (2027-01-01 01:19:47 +0200), range `d9b9078^..d9b9078`, without uncommitted changes
- **Plan / spec:** `plans/planner_next_plan.md` phase 8 (N9 to N12), `specs/planner.md` PL-15
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator. Where it says so, it was reproduced in a copy outside the repository, with `fdb-sql` built at `718c51b`, and the same statements were run with the version before the change (`d20b9b8`)
- **Audited at:** `718c51b`, which is the newest commit and has the same code for all findings. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Pass with Conditions`**

Filters and depth limits outside a recursion now also apply within it. The limits are exact, different types, `NULL` and overflow are handled, and no case with wrong rows was found. One kind of query that worked now fails: a step with an aggregate without `GROUP BY`. The random test cannot notice that, because it accepts it if only one of two plans fails.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 2 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:recursion-filters` | `crates/fdb-query/src/sql/opt/derive.rs` (+2/-1), `crates/fdb-query/src/sql/opt/mod.rs` (+15/-2), `crates/fdb-query/src/sql/opt/recursion.rs` (+694/-0), `crates/fdb-query/src/sql/opt/stats.rs` (+4/-1), `docs/SQL.md` (+2/-0), `docs/SQL_INTERNALS.md` (+3/-0), `plans/planner_next_plan.md` (+2/-0), `plans/planner_next_results.md` (+15/-0), `tests/random_sql_tests.rs` (+256/-0), `tests/sql_optimizer_tests.rs` (+90/-0) | R-01 to R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | A filter only enters if every step passes the column on | `sub:recursion-filters` | Met | `crates/fdb-query/src/sql/opt/recursion.rs:278-315,348-440,507-530` | - |
| R-02 | A depth limit ends the recursion exactly where it has to | `sub:recursion-filters` | Met | `UpperLimit::of` and `before_step` in `recursion.rs`. If a value is unknown or would overflow, there is one round more | - |
| R-03 | Different first depths are only allowed without `USING KEY` (N10) | `sub:recursion-filters` | Met | The reason in N10 is right: each row follows from one row of the round before | - |
| R-04 | With `USING KEY`, every step has to exclude known keys | `sub:recursion-filters` | Met | `excludes_known_keys` and `is_round` in `recursion.rs` | - |
| R-05 | No query fails that worked before, and what changes is documented | `sub:recursion-filters` | Broken | `recursion.rs:318-331,377-391` | F-001, F-003 |
| R-06 | The filters above the recursion stay | `sub:recursion-filters` | Met | `Change::apply` only adds filters | - |
| R-07 | Hidden rows get no new influence, and views do not use the rule | `sub:recursion-filters` | Met | `recursion.rs:46`, `crates/fdb-query/src/sql/opt/mod.rs:155`, `crates/fdb-query/src/dbsp/view_plan.rs:218` | - |
| R-08 | The tests find a wrong limit | `sub:recursion-filters` | Partial | `tests/random_sql_tests.rs:1962-2024` compares the rows, but not the errors | F-002 |

## 4. Canonical findings

### F-001: A depth limit makes a recursion with `USING KEY` fail if its step has an aggregate without `GROUP BY`

- **Severity / Confidence / Category:** Medium / Confirmed, reproduced at `718c51b` / bug
- **Slice / Req ID:** `sub:recursion-filters` / R-05
- **Location:** `crates/fdb-query/src/sql/opt/recursion.rs:377-391`, used at `:318-331`
- **Issue and failure scenario:** ```sql
  WITH RECURSIVE r(k, d, v) USING KEY (k) AS (
    SELECT 1, 0, 100
    UNION
    SELECT s.k, s.d, s.v
    FROM (SELECT MAX(r.k) % 5 + 1 AS k, MIN(r.d) + 1 AS d, 100 / COUNT(*) AS v FROM r) AS s
    WHERE NOT EXISTS (SELECT 1 FROM recurring.r q WHERE q.k IS NOT DISTINCT FROM s.k))
  SELECT * FROM r WHERE d <= 2;
  ```
- **Evidence:** 
  1. The depth passes through `MIN(r.d)`, which `follow` allows with `USING KEY`, so the limit enters the step.
  2. After the last allowed round there are still new rows, so the step runs again. The limit then removes all of them.
  3. An aggregate without `GROUP BY` returns a row for no input, here with `COUNT(*) = 0`.

  **Reproduced:** `division by zero`. The version before returns 3 rows, and both return all 5 rows without the `WHERE`. Wrong rows are not possible, because such a row has no depth, and the filter outside removes it.
- **Fix and regression test:** do not let a limit enter a step with an aggregate without `GROUP BY`. Test: the query above, compared with the rule switched off.

### F-002: The random test does not notice if the rule makes a query fail

- **Severity / Confidence / Category:** Medium / Confirmed by reading the test / test-gap
- **Slice / Req ID:** `sub:recursion-filters` / R-05, R-08
- **Location:** `tests/random_sql_tests.rs:1963,2017-2024`
- **Issue and failure scenario:** F-001 passes the tests. `reads_alike` says: "If only one of them fails, that is allowed".
- **Evidence:** Rows are only compared if both plans succeed. Such a failure only counts as an error, and the test passes with 60 % of successful queries. Also, no recursion has an aggregate without `GROUP BY`, a step that reads the recursion twice, a depth of type `INT`, or a first depth that is `NULL`.
- **Fix and regression test:** report a failure if the query succeeds without the rule and fails with it. Add these shapes.

### F-003: The documentation does not say that a filter can decide whether a recursion ends

- **Severity / Confidence / Category:** Low / Confirmed, reproduced at `718c51b` / missing-req
- **Slice / Req ID:** `sub:recursion-filters` / R-05
- **Location:** `docs/SQL.md:962`
- **Issue and failure scenario:** A recursion over several roots that never ends for root 2 now succeeds with `WHERE root = 1`. The text only says that less is computed.
- **Evidence:** **Reproduced** with `SELECT g, g FROM s UNION ALL SELECT r.root, r.n FROM r WHERE r.root = 2`: 1 row now, and `exceeded max_recursion_rounds` before.
- **Fix and regression test:** add one sentence.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:recursion-filters`
- F-002 (Medium), `sub:recursion-filters`
- F-003 (Low), `sub:recursion-filters`

## 6. High-leverage adversarial and differential tests to add

- Steps with an aggregate without `GROUP BY`, one and two of them, and compare errors as well as rows (F-001).
- The same recursion with depths of type `INT` and `BIGINT`, a first depth of `NULL`, and the smallest and largest limits, as literals and parameters.
- Steps that read the recursion twice, mutual recursions and recursions in `LATERAL` with a filter outside.

## 7. Validation results and unverified areas

Checks at `718c51b`, which contains all eight commits that were audited together (`dab1f4c` to `01d67cf`), in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 91 test programs, debug build | 2,206 passed, 0 failed, 14 ignored |

- So none of the findings of these reports makes an existing test fail.
- The unit tests of `fdb` ran in six parts at the same time.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The measured times.
- Whether estimates count a filter twice, inside and outside.
