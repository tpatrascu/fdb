# Audit report: `ac497c7`

**Choose the method of a join by cost (ST-9, PL-19)**

- **Target:** `ac497c781c0568f74ae9a1c0562978c3068d284e` (2026-12-30 22:43:32 +0200), range `ac497c7^..ac497c7`, without uncommitted changes
- **Plan / spec:** `plans/planner_plan.md` step B4, `specs/statistics.md` ST-9, `specs/planner.md` PL-19
- **Method:** read-only audit by one reviewer per slice. Every finding below was then checked again in the code by the orchestrator
- **Audited at:** `6b7bcbc`. Line numbers are those of the target commit. *At HEAD* says whether a finding still applies

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The three methods of a join are compared by cost as specified, and which ones are allowed was not changed, so rows stay right. But the new estimate for the first round of a recursion reads outside of an array, and an ordinary query with two recursive tables that use each other ends in a panic. The share that a `LIMIT` needs is also passed on through parts of a plan that read everything anyway, which can favour a method that is many times slower.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 3 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:join-cost` | `crates/fdb-query/src/exec/pipeline/plan.rs` (+22/-4), `crates/fdb-query/src/sql/ir/mod.rs` (+20/-2), `crates/fdb-query/src/sql/ir/validate.rs` (+7/-4), `crates/fdb-query/src/sql/opt/access_path.rs` (+1/-1), `crates/fdb-query/src/sql/opt/join_order.rs` (+95/-9), `crates/fdb-query/src/sql/opt/physical/cost.rs` (+130/-0), `crates/fdb-query/src/sql/opt/physical/join.rs` (+248/-59), `crates/fdb-query/src/sql/opt/physical/mod.rs` (+85/-14), `crates/fdb-query/src/sql/opt/stats.rs` (+2/-2), `crates/fdb-query/src/sql/opt/wcoj.rs` (+2/-0), `crates/fdb-query/src/sql/planner.rs` (+10/-3), `docs/INDEXES.md` (+3/-4), `docs/SQL_INTERNALS.md` (+52/-42), `plans/planner_results.md` (+43/-0), `tests/derived_filter_tests.rs` (+7/-1), `tests/sql_index_tests.rs` (+3/-2), `tests/sql_optimizer_tests.rs` (+142/-2), `tests/sql_query_tests.rs` (+3/-1) | R-01, R-02, R-03, R-04, R-05, R-06, R-07, R-08, R-09 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Hash join and lookups on either side, the cheapest wins | `sub:join-cost` | Partial | `opt/physical/join.rs:144-163`; a hash join always builds the right side | F-004 |
| R-02 | Cost of a lookup | `sub:join-cost` | Met | `opt/physical/cost.rs:81-87`, matches from `join.rs:172-201` | - |
| R-03 | Cost of reading a side | `sub:join-cost` | Met | `opt/physical/cost.rs:99-130` | - |
| R-04 | A `LIMIT` counts only the part that is needed | `sub:join-cost` | Partial | Stops at aggregates and sorts (`opt/physical/mod.rs:109-115`), but not at shared parts, filters and anti joins | F-002, F-003, F-005 |
| R-05 | Only allowed methods, and the same rows | `sub:join-cost` | Met | `join.rs:44-56`, `ir/validate.rs:381-425`, filters checked again in `planner.rs:2631-2667` | - |
| R-06 | PL-19: the first round of a recursion counts in the order of joins | `sub:join-cost` | Broken | Formula right (`opt/join_order.rs:608-620`), but it panics for some recursions | F-001 |
| R-07 | The former rule without statistics | `sub:join-cost` | Met | `join.rs:57-61,204-238` | - |
| R-08 | Costs in `EXPLAIN`; circuits of views do not change | `sub:join-cost` | Met | Circuits have no `table_rows` (`opt/join_order.rs:298-305`) | - |
| R-09 | Ties, NaN and infinite costs | `sub:join-cost` | Met | Fall back to the hash join; ties by `score()` (`join.rs:120-158`) | - |

## 4. Canonical findings

### F-001: The planner panics for two recursive tables that use each other

- **Severity:** Critical | **Confidence:** Confirmed (reproduced at HEAD) | **Category:** bug | **Slice:** `sub:join-cost` | **Req ID:** R-06
- **Location:** `crates/fdb-query/src/sql/opt/join_order.rs:311`
- **Issue and concrete failure scenario:** Any session that may run a `SELECT` can end the calling thread, and the whole process if the host does not catch panics. Tables `a(x)`, `b(y)` and `e(src, dst)`, all `BIGINT NOT NULL`, an index on `e(src)`, and some rows. Then `WITH RECURSIVE r1(v,w) AS (SELECT e.dst, r2.w FROM r2 JOIN e ON e.src = r2.v), r2(v,w) AS (SELECT a.x, b.y FROM a JOIN b ON a.x = b.y UNION SELECT v, w FROM r1) SELECT COUNT(*) FROM r1`.
- **Evidence:** Reordering the join `a JOIN b` creates a new node and puts its number into the anchors of the group (`:128-151`). For the next join in the same group, `StepLookups::new` (`:116`) calls `group_anchor_rows(members, &meta.stats)` (`:311`), and `opt/stats.rs:1012` reads `stats[a.0]`. `meta.stats` has the length from before the reordering. Run at HEAD: `index out of bounds: the len is 12 but the index is 12`, exit code 101. The parent of this commit plans the same query and runs it (it then reaches the limit of 10,000 rounds, as this data makes it do). No `catch_unwind` around planning was found.
- **Recommended fix and test:** Work out the rows of the anchors of each group before the loop, from the plan that the statistics belong to. Test this query, also with both members swapped, against `prepare_unoptimized`.
- **At HEAD:** Present at `crates/fdb-query/src/sql/opt/join_order.rs:311`; the panic is at `opt/stats.rs:1133`.

### F-002: A `LIMIT` above a materialized subquery favours lookups for all of its rows

- **Severity:** Medium | **Confidence:** Confirmed (code trace) | **Category:** perf | **Slice:** `sub:join-cost` | **Req ID:** R-04
- **Location:** `crates/fdb-query/src/sql/opt/physical/mod.rs:40-44`
- **Issue and concrete failure scenario:** `WITH c AS MATERIALIZED (SELECT ... FROM customers c LEFT JOIN orders o ON o.customer = c.id) SELECT * FROM c LIMIT 10`, with 1M customers and 5M orders that are in memory. The lookups are counted for 8,192 rows, about 170 ms, and win against the hash join with about 400 ms. But the subquery is computed completely, so 1M lookups run, which is about 20 s by the constants of the cost model. The former rule took the hash join. The same goes for a subquery that is used twice.
- **Evidence:** `shares` (`:40-44`) and `child_share` (`:90-94`) do not look at `ref_counts`. The planner puts such a node into a `CteSpool`, whose sink never stops early. At HEAD, a table with 100,000 customers shows the cost of the lookups fall from 1,005,332 to 127,012 because of `LIMIT 10`, while the hash join still wins at that size.
- **Recommended fix and test:** Use the share 1 if a node is shared or `MATERIALIZED`. Test that the costs in `EXPLAIN` are the same with and without `LIMIT`.
- **At HEAD:** Present at the same lines.

### F-003: A `LIMIT` above an anti join or a filter favours lookups although no row may pass

- **Severity:** Medium | **Confidence:** Confirmed (code trace) | **Category:** perf | **Slice:** `sub:join-cost` | **Req ID:** R-04
- **Location:** `crates/fdb-query/src/sql/opt/physical/mod.rs:90-94`
- **Issue and concrete failure scenario:** `SELECT * FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id) LIMIT 10`, and every customer has orders. An anti join is guessed to keep half of its rows, so the first rows seem to be enough. In fact no row passes, and all 1M customers are looked up, 10 to 20 s by the cost model instead of about 400 ms. `LEFT JOIN ... WHERE o.id IS NULL LIMIT 10` has the same problem, because `IS NULL` is guessed as 5 %.
- **Evidence:** `opt/stats.rs:627-632` (0.5) -> `physical/mod.rs:88` -> `physical/cost.rs:90-95` -> `physical/join.rs:141-157`. The effect on the cost was seen at HEAD as for F-002, at a size at which the hash join still wins.
- **Recommended fix and test:** Use the share 1 below a filter, and for the outer side of semi and anti joins. Or limit the loss by comparing the costs without the `LIMIT` as well. Test both queries with data for which no row passes.
- **At HEAD:** Present at the same lines.

### F-005: Neither F-001 nor F-002 and F-003 can be noticed by the tests

- **Severity:** Medium | **Confidence:** Confirmed | **Category:** test-gap | **Slice:** `sub:join-cost` | **Req ID:** R-04, R-06
- **Location:** `tests/sql_optimizer_tests.rs:4525`
- **Issue and concrete failure scenario:** The case with the comment "Only the first orders are needed" has no `LIMIT`. The other checks of a `LIMIT` compare printed costs for one plain `LEFT JOIN` and one sorted query. No test has two recursive tables that use each other with a join as the first part.
- **Evidence:** `the_method_of_a_join_follows_its_cost` (`:4525`, `:4547-4550`).
- **Recommended fix and test:** Add the tests of section 6.
- **At HEAD:** Present.

### F-004: A hash join builds the larger side although the phase knows better

- **Severity:** Low | **Confidence:** Confirmed (code trace) | **Category:** missing-req | **Slice:** `sub:join-cost` | **Req ID:** R-01
- **Location:** `crates/fdb-query/src/sql/opt/physical/join.rs:144-150`
- **Issue and concrete failure scenario:** `events` has 5M rows, and an index says that `kind = 3` matches 10. `users` has 200,000 rows. The order of joins assumed 500,000 events and put `users` on the right. The phase now knows about 10 rows, but still builds a hash table of 200,000.
- **Evidence:** `opt/join_order.rs:598-600` decides the sides, `join.rs:83-91` corrects the rows, and `hash_join(left, right)` has no swapped variant.
- **Recommended fix and test:** For inner joins, also compare the swapped hash join.
- **At HEAD:** The phase still has no such variant, but since `aef006d` the matches of the index are known before the order is chosen, so this case is gone.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | Statistics from before the reordering are used with node numbers from after it | F-001 | `sub:join-cost` |

**Tier 2: optional or polish (Medium, Low)**

| Order | Root cause | Findings | Specialty |
| --- | --- | --- | --- |
| 1 | The share of a `LIMIT` reaches parts of the plan that are always read completely | F-002 | `sub:join-cost` |
| 2 | The share of a `LIMIT` trusts guessed numbers of rows | F-003 | `sub:join-cost` |
| 3 | No test looks at the method that a `LIMIT` leads to | F-005 | `dom:testing` |
| 4 | The sides of a hash join are fixed before the best estimates are known | F-004 | `sub:join-cost` |

## 6. High-leverage adversarial and differential tests to add

- Two and three recursive tables that use each other, each beginning with a join, with an index on the joined table, in all orders, against `prepare_unoptimized`.
- Random plans with a `LIMIT` above a materialized part, a filter, a semi or an anti join: no node that runs completely has a share below 1.
- `NOT EXISTS ... LIMIT` and `LEFT JOIN ... IS NULL LIMIT` where no row passes: check the method and a limit for `rows_scanned`.
- Add such recursions, and `LIMIT` without `ORDER BY`, to `random_sql_tests`.
- A provider that answers NaN, infinite, 0 or nothing: no panic, and always the same method.

## 7. Validation results and unverified areas

Checks at HEAD: pending.

**Checked and refuted**

- The changed expectations of existing tests hide no wrong rows. The order of `RETURNING` of `UPDATE ... FROM` now depends on the method, and `docs/SQL.md:652` does not promise one.

**Not verified**

- The times in F-002 and F-003 are calculated from the constants of the cost model. They need tables that fit into the buffer pool; otherwise the hash join wins.
- The numbers of the benchmarks, and the claim that 747 of 749 circuits are equal, were not repeated.
