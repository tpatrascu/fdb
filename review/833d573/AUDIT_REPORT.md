# Audit report: `833d573`

**architecture_review_plan.md A6 implementation**

- **Target:** `833d573156fddd8af28533b5c56f35820cd25c1e` (2026-12-18 17:04:35 +0200), range `833d573^..833d573`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md`, step A6, parts 1 to 3, except for the module split of `df94f14`
- **Method:** One auditor read the changes to the SQL binder, the lowering, the optimizer and the transactions. 41 shapes of nested statements were run at up to seven depths, each in its own process with a stack of 2 MiB. 1,800 random queries with subqueries in every clause were compared with SQLite. The usual random tests were compared with `df94f14`, the code before this commit
- **Line numbers:** those of `833d573`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit replaces recursion in the SQL planner by work lists and lets the rest continue on extra stack. It does what it promises: none of about 850 nested statements crashed the optimized build or 330 the debug build. At the same stack size, the version before aborted the whole process for 400 chained `LEFT JOIN`s and for nested joins. All random subqueries return the same rows as SQLite. Deeply nested queries that the parser refused before now run.

One new weakness: a chain of nested `EXISTS` that the parser refused before can now keep the planner busy for a very long time.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sql` | `src/sql/ir/{lower,mod,validate}.rs`, `src/sql/ir/lower/work.rs`, `src/sql/opt/{decorrelate,join_order}.rs`, `src/sql/binder/*`, `src/stack.rs` | R-01 |
| `sub:txn` | `src/db/txn.rs` | R-02 |
| `sub:hygiene` | `docs/*`, `src/bin/fdb-sql.rs`, constructors in `src/dbsp/ops/`, lint changes | R-03 |
| `sub:tests` | `tests/differential_matrix_tests.rs`, `src/db/tests/adversarial.rs`, `tests/zz_recursion.rs` | R-04 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Deep statements return rows or an error on a stack of 2 MiB, and never abort | `sub:sql` | Met | no crash; 1,800 subqueries agree with SQLite | F-001 |
| R-02 | One implementation for both kinds of transactions | `sub:txn` | Met | read: `TxnOps` holds the same calls that both types had | – |
| R-03 | Formatting, lints, correct help text and documents, fewer public constructors | `sub:hygiene` | Met | read | – |
| R-04 | Compare five ways to compute a result after every change; tests for full memory, write errors and order of commits | `sub:tests` | Met | the new tests pass | – |

## 4. Canonical findings

### F-001: Planning a chain of nested `EXISTS` takes many seconds

- **Severity / Confidence / Category:** Low / Confirmed by running / performance
- **Slice / Req ID:** `sub:sql` / R-01
- **Location:** `src/sql/opt/decorrelate.rs:470`, `push_dependent_join`
- **Issue and failure scenario:** In the chain, each `EXISTS` refers to the table of the `EXISTS` around it. Each level is joined again with the levels above it, so planning time grows much faster than the depth. Before this commit the parser refused 16 levels. Now 64 levels are allowed. A statement of a few kilobytes can keep a thread busy for more than 20 seconds, even as `EXPLAIN`.
- **Evidence:** `EXPLAIN` of `… EXISTS (SELECT 1 FROM t AS x2 WHERE x2.id = x1.id AND EXISTS (…))`, optimized build, three rows in the table:

  | Levels | `df94f14` | `833d573` | HEAD |
  | --- | --- | --- | --- |
  | 12 | 10 ms | 11 ms | 25 ms |
  | 20 | refused | 129 ms | 225 ms |
  | 40 | refused | 3,981 ms | 7,083 ms |
  | 64 | refused | more than 20 s | more than 25 s |

  If all levels refer to the outermost table, 64 levels take 23 ms.
- **Fix and regression test:** limit the size of the plan during decorrelation and return an error beyond it, or check for cancellation there. Test that 64 levels return within a fixed time.
- **At HEAD:** open.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:sql`: Planning a chain of nested `EXISTS` takes many seconds. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- Random correlated subqueries in `SELECT`, `WHERE`, `HAVING`, `JOIN ON` and `ORDER BY`, compared with another database.
- A time limit for planning in the test of nested statements.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `833d573`, debug build, programs started four at a time | 967 passed, 0 failed, 1 ignored |
| Nested statements with a 2 MiB stack: 850 in the optimized build, 330 in the debug build | no crash. 18 in the optimized build took more than 20 s: the chains of F-001, 5,000 joins, and 30,000 chained CTEs |
| 1,800 random queries with subqueries in every clause, compared with SQLite | no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 266, 91 and 0, as before |
| Random changes, 30 kinds of views, compared with their queries, four memory settings | 1,823, 1,934, 5,606 and 1,401 comparisons, no wrong rows |
| Change streams under concurrent writes | 4,341 snapshots, no difference |
| CPU instructions of a short `SELECT` by key, optimized build | 13 percent more than before. Longer statements and updates: up to 2 percent more |

In two of the view tests an asynchronous view did not catch up in time. The same happens before this commit (F-002 of `review/ff190ce`).

Planning 800 joins takes more than 25 seconds, before this commit and at HEAD.

The random queries also showed an older difference from the SQL standard. `(SELECT SUM(o.a) FROM v)`, where `o` is the table of the outer query, should make the outer query an aggregate, as in SQLite. This engine computes the sum inside. It did so before this commit.

**Not verified**

- The documents were not checked line by line.
- The lint check, as this machine has a newer version of the tool with other rules.
