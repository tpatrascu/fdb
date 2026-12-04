# Component 1 Audit — HIR / Binder Layer (`src/sql/binder.rs`, `src/sql/expr.rs`, `src/sql/views.rs`)

Commit under review: `5035d3c` ("vectorized_optimizer_dbsp_spine phase 2")
Baseline: `46ee3f2`
Plan sections: `progress/phase2_plan_graph_optimizer.md` §"1. HIR Extensions", `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md` §"1. HIR & Expression Extensions"

## Method

All behavioural claims below were verified by **executing real SQL** through the shipped binary
(`target/debug/fdb-sql <dbdir> -c "<sql>"`, debug profile so overflow/`unwrap` panics abort loudly),
not by reading comments or trusting the plan's checkboxes.

Fixtures used throughout (`t` has a NULL in `a` and in `c`; `u` has a NULL key; `f` carries `-0.0`/`+0.0`):

```sql
CREATE TABLE t(a INT, b INT, c TEXT);
INSERT INTO t VALUES (1,10,'x'),(2,20,'y'),(3,30,'z'),(1,40,NULL),(NULL,50,'x');
CREATE TABLE u(a INT, d TEXT);
INSERT INTO u VALUES (1,'p'),(2,'q'),(NULL,'r');
CREATE TABLE f(x DOUBLE);
INSERT INTO f VALUES (0.0),(-0.0),(1.5);
```

Additionally:
* A **differential oracle** was built against Python's bundled SQLite 3.53.3 (same DDL/DML, result
  multisets compared after normalisation). 95 queries run across three batteries; all genuine
  mismatches are reported below (boolean rendering `true` vs `1` and SQLite's `NULLS FIRST` default
  were triaged as non-defects — fdb matches PostgreSQL there).
* A **baseline binary was built from `46ee3f2`** (`git archive 46ee3f2 | tar -x` into a scratch dir,
  separate `CARGO_TARGET_DIR`) so every finding could be classified as regression vs pre-existing.
  A 33-query core-SQL sweep comparing new vs baseline output byte-for-byte found **zero regressions**
  on pre-Phase-2 functionality.
* `cargo test --locked --test sql_optimizer_tests` → **6 passed, 0 failed**. All confirmed defects
  below are therefore genuine test-coverage gaps.

---

## (a) Requirement-by-requirement compliance

| # | Requirement | Status | Evidence | Notes |
|---|---|---|---|---|
| 1a | `EXPLAIN LOGICAL <stmt>` token-prefix parsing → `BoundStatement::Explain { mode: ExplainMode::Logical, .. }` | **Implemented** | `binder.rs:873-911` (prefix match `binder.rs:873-876`, `BoundStatement::Explain { mode: ExplainMode::Logical }` at `binder.rs:905-909`). Probe: `EXPLAIN LOGICAL SELECT a FROM t WHERE b > 10` → `n1: Project … / n0: Scan [table=t, …, filters=[(c1(b) > 10)]]` | Case-insensitive, whitespace/comment tolerant (`EXPLAIN /*c*/ LOGICAL SELECT a FROM t` works). `logical_pos.unwrap()` at `binder.rs:890` is provably `Some` (guarded by `significant.len() >= 2`). |
| 1b | `EXPLAIN` (physical) still works | **Implemented** | `binder.rs:1046-1052`. Probe: `EXPLAIN SELECT a FROM t WHERE b > 10` → `Project / PaxScan [table=t, projection=[0, 1], …]` | `EXPLAIN LOGICAL` with nothing after → clean `Error::SqlParse("EXPLAIN LOGICAL requires a SQL statement")`. See **B-10** for `EXPLAIN LOGICAL EXPLAIN …` and `EXPLAIN ANALYZE`. |
| 2 | `WITH RECURSIVE` rejected cleanly with `Error::SqlPlan` | **Implemented** | `binder.rs:2325-2329` (checked before any scope is pushed). Probe: `WITH RECURSIVE r AS (SELECT 1 AS n) SELECT * FROM r` → `Error: SQL plan error: WITH RECURSIVE is not yet supported (scheduled for Phase 7)` | No panic. Also correct under `EXPLAIN LOGICAL`. |
| 3a | CTE lexical scope stack | **Implemented** | `BinderCtx.cte_scopes` `binder.rs:1475-1504`; push/pop `binder.rs:2330` / `2378-2380`. Probes: shadowing a real table (`WITH t AS (SELECT 99 AS a) SELECT * FROM t` → `99`); nested shadowing (`WITH c AS (SELECT 1 AS x) SELECT * FROM (WITH c AS (SELECT 2 AS x) SELECT * FROM c) s` → `2`); scope does **not** leak outward (`SELECT * FROM (WITH d AS (…) …) s, d` → `table 'd' not found`) | CTE lookup precedes catalog lookup (`binder.rs:1634`), so shadowing is correct. |
| 3b | Sequential dependencies | **Implemented** | `binder.rs:2331-2364` (the `cte_scopes` entry is inserted at `2355-2358`, i.e. only *after* its own query is bound at `2333`). Probe: `WITH a AS (SELECT a,b FROM t), b AS (SELECT * FROM a WHERE b > 20) SELECT * FROM b` → 3 rows. Forward reference correctly fails: `WITH a AS (SELECT * FROM b), b AS (…)` → `table 'b' not found` | Self-reference is structurally impossible, so no infinite recursion. |
| 3c | Column alias lists `WITH c(x,y) AS (...)` | **Implemented** | `binder.rs:2334-2349`. Probe: `WITH c(x,y) AS (SELECT a,b FROM t) SELECT x,y FROM c` → ok; arity errors both directions (`c(x)` → "specifies 1 column aliases, but query returns 2 columns"; `c(x,y,z)` → symmetric) | Matches PostgreSQL (which also errors in both directions for CTEs). |
| 3d | Unique `CteId(u32)` | **Implemented** | `alloc_cte_id` `binder.rs:1490-1494` (monotonic per `BinderCtx`), used at `binder.rs:2350`; exactly one `BinderCtx::new` per statement (`binder.rs:2314`, reached from `binder.rs:990`, `1022`, `1947`). `EXPLAIN LOGICAL WITH c AS (…) SELECT c1.b, c2.b FROM c c1 JOIN c c2 ON c1.a=c2.a` shows one shared `n0 … refs=2` plus `SharedRef(n0)` and two renaming `Project`s — exactly the design in plan decision #3 | Duplicate names inside one `WITH` get distinct ids and last-wins (see **B-09**, minor). |
| 4 | `BoundSource::{Table, View, Cte, Derived}` with optional table **and** column aliases | **Partial** | `binder.rs:102-108`; `bind_table_factor_query` `binder.rs:1626-1716` (CTE arm `1632-1660`, base-table/view arm `1663-1666`, `Derived` arm `1667-1716`). Probes: `AS sub(p,q)` works; derived-over-view, CTE-over-view, view in JOIN/UNION/`IN`-subquery all work (verified in one session so DBSP registrations are live) | Too-many aliases rejected (`derived table specifies 2 column aliases, but relation has only 1 columns`); fewer aliases allowed (PG-compatible). **`LATERAL` rejected cleanly.** Deductions: **B-05** (table modifiers silently dropped), **B-11** (un-aliased derived table allowed and named `__subquery`). |
| 5a | `BoundSetExpr::{Select, SetOperation{op,all,left,right}, Values, Query}` | **Implemented** | `binder.rs:696-711`; built at `2504-2645`. All four variants reachable (`Query` via parenthesised branches, probe `(SELECT a FROM t) UNION (SELECT a FROM u)`) | |
| 5b | Common-type promotion across branches | **Implemented** | `unify_column_types` `binder.rs:2674-2704`, untyped-NULL tracking `set_expr_untyped_nulls` `binder.rs:2651-2673`. Probes: `SELECT a FROM t UNION ALL SELECT x FROM f` → promotes INT→DOUBLE (`-0, 0, 1, 1, 1.5, 2, 3, NULL`); `SELECT NULL UNION ALL SELECT 1` → typed from the non-NULL side; `SELECT a FROM t UNION ALL SELECT c FROM t` → `UNION column 1 has incompatible types INT32 and VARCHAR` | |
| 5c | Arity mismatch rejection | **Implemented** | `binder.rs:2547-2553`. Probe: `SELECT a, b FROM t UNION SELECT a FROM u` → `UNION branches must have the same number of columns (2 vs 1)` | |
| 5d | Top-level `ORDER BY` / `LIMIT` / `OFFSET` on set ops | **Implemented (one defect)** | `bind_output_only_order_by` `binder.rs:2444-2502`, limit/offset `binder.rs:2416-2430` in `bind_query_body_and_tail`. Probes: `… UNION ALL … ORDER BY 1 LIMIT 3 OFFSET 1` → 3 rows; ORDER BY output alias works; ORDER BY a non-output column correctly fails (`unknown column 'b'`) | Defect **B-04**: out-of-range ordinals (`ORDER BY 2` on a 1-column union) are silently reinterpreted as a constant. `INTERSECT ALL` / `EXCEPT ALL` rejected with a clear message (documented gap). |
| 6a | `HirExpr::{ScopeRef{depth,index,..}, ScalarSubquery, Exists, InSubquery, WindowFunc}` | **Implemented (renamed)** | `binder.rs:259-324`: outer refs are `HirExpr::ColumnRef { depth, index, name, data_type }` (`260-266`), `ScalarSubquery(311)`, `Exists(312-315)`, `InSubquery(316-320)`, `Window(321)` | The plan's `ScopeRef` / `WindowFunc` names became `ColumnRef{depth,..}` / `Window`. Naming only — see Minor list. |
| 6b | Multi-level lexical `outer_scopes` chain resolving outer refs in WHERE / HAVING / SELECT / ON / nested subqueries | **Broken in a common case** | Chain plumbing is correct (`child_outers.push(scope)` at `binder.rs:4461-4462`, `4487-4488`, `4504-4505`; `resolve_*_chain` walk `outers.iter().rev()` giving `depth = i+1`, `binder.rs:1812-1866`). Verified working in WHERE, HAVING, SELECT, ON, and at nesting depths 2 and 3 (18/18 correlated queries matched SQLite when relations are explicitly aliased). **But `resolve_qualified` (`binder.rs:1787-1808`, condition at `binder.rs:1790`) also matches a relation by its *base table name* even when an explicit alias was given**, so `FROM t t2 … = t.b` silently resolves `t.b` to the inner `t2`. See **B-01 (Critical)**. | Also **B-02 (High)**: projecting an outer (`depth ≥ 1`) column in a subquery's SELECT list leaks an internal `PlanGraph validation failed` error. |
| 6c | Outer refs treated as group-invariant inside inner `GROUP BY`/aggregates | **Partial** | `remap_post_agg_subquery_depth1` / `remap_post_agg_hir_expr` `binder.rs:3091-3249`, invoked at `binder.rs:3489`, `3503`, `3519`. Verified: `… GROUP BY a HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a)`, `… GROUP BY u.a HAVING SUM(u.a) > t.a`, `… GROUP BY u.a, t.a`, correlated scalar in grouped SELECT — all match SQLite. Non-group-key correlation correctly rejected: `GROUP BY b HAVING EXISTS (… u.a = t.a)` → `correlated column 'a' in subquery must appear in GROUP BY` | **B-06 (Low)**: only *plain column* group keys are recognised, so `GROUP BY a+1 … (… = t.a + 1)` is falsely rejected even though `a` is functionally determined by the key. |
| 7a | Bind `ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, FIRST_VALUE, LAST_VALUE` + aggregate-as-window (`COUNT/SUM/AVG/MIN/MAX`) | **Implemented** | `resolve_window_kind_and_type` `binder.rs:4038-4144`; `WindowFuncKind` `193-208`. All 12 kinds exercised; 6 window queries matched SQLite exactly (incl. `LAG(b,1,-1)`, `FIRST_VALUE … DESC`, `LAST_VALUE … UNBOUNDED/UNBOUNDED`) | Non-constant `LAG` offsets work and match PG (`LAG(b, a) OVER (ORDER BY b)` verified per-row). Unsupported kinds (`NTILE`, `PERCENT_RANK`, `NTH_VALUE`), `DISTINCT`, `FILTER`, `IGNORE NULLS`, named `WINDOW` all rejected with `Error::SqlPlan`. |
| 7b | `PARTITION BY`, `ORDER BY`, `ROWS`/`RANGE` frames | **Implemented** | `bind_window_function` `binder.rs:4205-4256`, `bind_window_frame` `binder.rs:3930-4036` | `RANGE` with numeric offsets explicitly deferred to Phase 7 with a clear error. |
| 7c | Default frame = `RANGE UNBOUNDED PRECEDING..CURRENT ROW` when ordered, full partition when unordered | **Implemented** | `binder.rs:3934-3948`. Probe: `SUM(b) OVER (ORDER BY a)` returns peer-inclusive sums `50,50,70,100,150` (true RANGE peer semantics, not ROWS); `SUM(b) OVER ()` → `150` on every row | Unordered default is `ROWS UNBOUNDED PRECEDING..UNBOUNDED FOLLOWING`, semantically the full partition. |
| 7d | Frame-bound validation | **Implemented** | `binder.rs:4010-4035`. `UNBOUNDED FOLLOWING` start, `UNBOUNDED PRECEDING` end, `CURRENT ROW..n PRECEDING`, `n FOLLOWING..{PRECEDING,CURRENT ROW}` all rejected. `GROUPS` rejected. Negative/overflowing offsets rejected | Matches PostgreSQL's rule set exactly, including deliberately *accepting* empty frames like `1 PRECEDING AND 2 PRECEDING`. |
| 7e | Windows over grouped queries | **Implemented** | `bind_window_function_post_agg` `binder.rs:4257-4321`. Probe: `SELECT a, SUM(b) sb, ROW_NUMBER() OVER (ORDER BY SUM(b) DESC) FROM t GROUP BY a` → correct ranks over group aggregates (matches PG NULLS-LAST tiebreak) | |
| 7f | Windows in compound `SELECT` / `ORDER BY` expressions | **Implemented** | `binder.rs:2954-2996` (ORDER BY branch), `bind_select_expr_item` `binder.rs:3034-3077`. Probes: `ROW_NUMBER() OVER (ORDER BY b) * 10 + 1`; `ORDER BY ROW_NUMBER() OVER (ORDER BY b DESC)` | |
| 7g | Windows **rejected** in WHERE / GROUP BY / HAVING; nested windows rejected | **Implemented** | `ExprFlags` `binder.rs:2293-2311` (`FILTER` = `allow_windows: false`), rejection at `binder.rs:4607-4613`; HAVING-specific message `binder.rs:3264-3269`. Probes: WHERE → `window functions are only allowed in SELECT and ORDER BY`; GROUP BY → same; HAVING → `window functions are not allowed in HAVING or nested inside another window function`; `ROW_NUMBER() OVER (PARTITION BY ROW_NUMBER() OVER ())` → rejected; `SUM(ROW_NUMBER() OVER (…)) OVER ()` → rejected | |
| 8 | `BinaryOp::IsDistinctFrom` / `IsNotDistinctFrom` wired into `eval_expr`, `Display`, `inferred_type`, `remap_columns`, `collect_col_refs`, `sql_compare`-consistent NULL + `total_cmp` floats | **Implemented** | `expr.rs:35-36` (enum), `126-130` (`inferred_type` → `Bool`), `361-362` (`Display`), `507-520` (`eval_expr`). `remap_columns` (`expr.rs:249`) and `collect_col_refs` (`expr.rs:~186`) match `Binary` generically, so both ops are covered. AST wiring: `binder.rs:4412-4421` (scalar/HIR), `binder.rs:3367-3400` (post-agg), `binder.rs:3696-3697`/`3754-3755`/`3801-3802` (traversal helpers). `try_to_column_predicate` correctly falls into `_ => return None` (`expr.rs:1084`, `1151`) so these ops are never mis-pushed as a `ColumnPredicate` | **NULL/float semantics verified against the real `sql_compare` (`expr.rs:671-704`, `total_cmp` at 680-681):** `NULL IS NOT DISTINCT FROM NULL` → `true`; `1 IS NOT DISTINCT FROM NULL` → `false`; `-0.0 IS NOT DISTINCT FROM 0.0` → **`false`** (and `-0.0 = 0.0` → `false`, consistent); `NaN IS NOT DISTINCT FROM NaN` → **`true`**. `total_cmp` is applied uniformly across `UNION`/`DISTINCT`/`GROUP BY`/null-safe join (`SELECT x FROM f INTERSECT SELECT -0.0` → returns `-0`, not `0`). |
| 9 | `views.rs` reads the new HIR and **rejects** CTEs / derived tables / set ops / subqueries / windows | **Implemented** | `views.rs:173-412` (`create_dbsp_materialized_view`). Every rejection probed on a live DBSP session: CTE → `views.rs:193-201`; `ORDER BY`/`LIMIT`/`OFFSET` → same; set op / `VALUES` → `views.rs:203-207` (`currently requires a single SELECT query`); derived table / CTE source → `views.rs:234-238` (`requires a base table source`); view source → `views.rs:229-233`; `HAVING` → `views.rs:209-213`; WHERE subquery → `to_bound_expr` `binder.rs:613-618` (`subqueries are not allowed in this expression context`); SELECT-list subquery → `views.rs:386-390`; window in `SELECT DISTINCT` → `views.rs:386-390`; window in grouped SELECT → `views.rs:350-355`; `register_join_mv` guards `filter/group/distinct/non-Inner/non-base-table/multi-conjunct ON` (`views.rs:426-470`) | **No silent mis-handling found.** The three supported shapes (DistinctView / GroupByView / JoinView) were built and queried successfully; MV-over-MV correctly rejected. I additionally hand-checked the one real hazard — `views.rs:266-372` indexes `sel.select_exprs` as *grouped slots* (`[group_by…, aggregates…]`) while `group_cols` holds *FROM-scope* indices — and confirmed the two index spaces are never conflated (`SELECT c, COUNT(*) … GROUP BY c`, `SELECT b, a, COUNT(*) … GROUP BY b, a`, `SELECT b, a, … GROUP BY a, b`, `SELECT a, a, … GROUP BY a` all behave correctly or are rejected). `aggregates[agg_idx]` at `views.rs:310` and `binder.rs:3056` cannot go out of bounds because the only producer of those indices is `push_or_find_agg` (`binder.rs:3079-3089`). |

---

## (b) Findings

### B-01 — Aliased relation still resolvable by its base table name → **silently wrong results** for correlated self-reference

* **Severity:** Critical
* **Confidence:** Confirmed-by-execution (differential vs SQLite, plus `EXPLAIN LOGICAL`)
* **Location:** `src/sql/binder.rs:1787-1808`, condition at **`src/sql/binder.rs:1790`**
  (`if rel.alias == qualifier || rel.name == qualifier`); same pattern at `binder.rs:2882` for `<qualifier>.*`
* **Plan requirement:** §6b "Multi-level lexical scope chain (`outer_scopes`) for resolving outer
  column references inside `WHERE`, `HAVING`, `SELECT`, `ON`, and nested subqueries"; also plan
  decision #3's promise that `WITH c AS (...) SELECT * FROM c c1 JOIN c c2` works.
* **Description:** When a `FROM` item carries an explicit alias, `BoundRelation.alias` becomes the
  alias while `BoundRelation.name` keeps the base table / CTE name. `resolve_qualified` accepts
  **either**. In SQL, an explicit alias *hides* the original name. Because the inner scope is always
  searched before the `outer_scopes` chain (`resolve_qualified_chain`, `binder.rs:1836-1866`), an
  outer reference written as `<tablename>.<col>` is captured by the *inner* relation whenever the
  inner relation is a differently-aliased instance of the same table. The correlation silently
  degenerates into a tautology (`x = x`) and the query returns wrong rows — no error, no warning.
  The mirror case produces a spurious error: two same-table relations in one scope collide on
  `rel.name` and raise `ambiguous table qualifier`.
* **Failure scenario 1 (wrong answer — correlated scalar subquery):**
  ```sql
  SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t;
  ```
  Expected (SQLite/PostgreSQL): `(10,40) (20,20) (30,30) (40,40) (50,NULL)`
  Actual:
  ```
  +----+-----------------------------------------------+
  | b  | (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) |
  +----+-----------------------------------------------+
  | 10 | 40                                            |
  | 20 | 40                                            |
  | 30 | 40                                            |
  | 40 | 40                                            |
  | 50 | 40                                            |
  +----+-----------------------------------------------+
  ```
  Differential harness output:
  ```
  MISMATCH  | SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t
       fdb : [('10','40'), ('20','40'), ('30','40'), ('40','40'), ('50','40')]
       lite: [('10','40'), ('20','20'), ('30','30'), ('40','40'), ('50','NULL')]
  ```
* **Failure scenario 2 (wrong answer — nested `EXISTS`):**
  ```sql
  SELECT b FROM t
  WHERE EXISTS (SELECT 1 FROM u
                WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.a = u.a AND t2.b = t.b));
  ```
  Expected `10, 20, 40`; actual `10, 20, 30, 40, 50`.
* **Root-cause proof (`EXPLAIN LOGICAL`):** the correlation vanishes into a self-comparison on the
  *inner* column `c6`:
  ```
  EXPLAIN LOGICAL SELECT b FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.b = t.b)
  | Output: [c1(b)]
  | n3: Join [kind=Semi, est_rows=2.5]
  |   n0: Scan [table=t, cols=[u1->c1(b)], est_rows=5.0]
  |   n2: Project [exprs=[], est_rows=1.0]
  |     n1: Scan [table=t, cols=[u1->c6(b)], filters=[(c6(b) = c6(b))], est_rows=1.0]
  ```
  (`t.b` bound to `c6`, the *inner* `t2.b`, instead of the outer `c1`.)
* **Failure scenario 3 (spurious error, explicitly promised by the plan):**
  ```sql
  WITH x AS (SELECT a, b FROM t) SELECT x.a, y.b FROM x JOIN x y ON x.a = y.a;
  -- Error: SQL plan error: ambiguous table qualifier 'x'
  SELECT t.b FROM t JOIN t t2 ON t.a = t2.a;
  -- Error: SQL plan error: ambiguous table qualifier 't'
  ```
  Both are legal in PostgreSQL/SQLite.
* **Regression status:** the `rel.alias == qualifier || rel.name == qualifier` line is unchanged from
  baseline (`46ee3f2` `binder.rs:1036`), but the baseline had **no subqueries at all**
  (`$ fdb-sql@46ee3f2 -c "SELECT b, (SELECT MAX(t2.b) …) FROM t"` → `unsupported SQL expression`).
  Phase 2 is what makes the bug produce **silently wrong answers**, so the user-visible defect is new.
* **Recommended fix:** add `has_explicit_alias: bool` to `BoundRelation` (set in `bind_relation`
  `binder.rs:1530-1560` and the CTE/derived arms of `bind_table_factor_query`) and change
  `binder.rs:1790` to `if rel.alias == qualifier || (!rel.has_explicit_alias && rel.name == qualifier)`.
  Cheaper equivalent: `rel.alias == qualifier || (rel.alias == rel.name && rel.name == qualifier)`.
  Apply the same change to the qualified-wildcard lookup at `binder.rs:2882`.
* **Suggested regression tests:**
  1. `SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t ORDER BY b` — assert
     `40,20,30,40,NULL`.
  2. `SELECT t.b FROM t JOIN t t2 ON t.a = t2.a` must succeed (not "ambiguous").
  3. `WITH x AS (...) SELECT x.a, y.b FROM x JOIN x y ON x.a = y.a` must succeed.
  4. Negative: `SELECT t2.b FROM t t2 WHERE t.b = 1` must still error (base name hidden by alias).

### B-02 — Any subquery that projects an outer column crashes with an internal `PlanGraph validation failed`

* **Severity:** High
* **Confidence:** Confirmed-by-execution
* **Location:** HIR produced at `src/sql/binder.rs:4495-4514` (`ScalarSubquery`), `binder.rs:4451-4474`
  (`InSubquery`), `binder.rs:4478-4494` (`Exists`) — a `depth ≥ 1` `HirExpr::ColumnRef` reaches the subquery's
  `select_exprs`. Lowering fails to mint a fresh `ColId` for it (`src/sql/ir/lower.rs`, reported by
  `src/sql/ir/validate.rs`).
* **Plan requirement:** §6b (outer refs resolvable in `SELECT`), §2 SSA `ColId` uniqueness.
* **Description:** The binder legitimately resolves an outer column inside a subquery's projection
  list. The lowerer then reuses the *outer* `ColId` as the subquery `Project`'s defining id,
  violating SSA single-definition, and `validate()` aborts the whole statement with an internal
  diagnostic surfaced to the end user.
* **Failure scenario:**
  ```sql
  SELECT a, (SELECT t.c FROM u LIMIT 1) FROM t;
  -- expected: 5 rows, second column = t.c (x, y, z, NULL, x)
  -- actual:
  Error: SQL plan error: PlanGraph validation failed: ColId c2 defined by multiple nodes (n0 and n2)
  ```
  All subquery flavours are affected (the un-`LIMIT`ed scalar form should report
  `scalar subquery produced more than one row`, but never reaches execution):
  ```
  SELECT a FROM t WHERE c LIKE (SELECT c FROM u LIMIT 1)          -> ColId c2 defined by multiple nodes
  SELECT a FROM t WHERE c = (SELECT t.c FROM u)                   -> ColId c2 defined by multiple nodes
  SELECT a FROM t WHERE EXISTS (SELECT t.c FROM u LIMIT 1)        -> ColId c2 defined by multiple nodes
  SELECT a FROM t WHERE b IN (SELECT t.b FROM u LIMIT 1)          -> ColId c1 defined by multiple nodes
  SELECT a FROM t WHERE b = (SELECT b FROM u LIMIT 1)             -> ColId c1 defined by multiple nodes
  ```
  Note the last one needs no explicit qualifier: `u` has no column `b`, so `b` resolves to the outer
  `t.b` through the normal outer-scope chain. This is reachable by accident, e.g. from a typo'd
  column name in a subquery.
* **Recommended fix:** in `ir/lower.rs`, when a subquery projection is a `ColumnRef{depth ≥ 1}`
  (equivalently: any `MirExpr` whose output column resolves to an outer `ColId`), allocate a fresh
  `ColId` for the projection slot instead of aliasing the outer one.
* **Suggested regression test:** `SELECT a, (SELECT t.c FROM u LIMIT 1) FROM t ORDER BY 1` and
  `SELECT a FROM t WHERE b = (SELECT b FROM u LIMIT 1) ORDER BY 1` — assert correct rows, and assert
  no error string contains `PlanGraph validation failed`.

### B-03 — `UNION ALL` whose output columns are all unused fails with an internal validator error

* **Severity:** High
* **Confidence:** Confirmed-by-execution
* **Location:** dead-column pruning in `src/sql/opt/rewrite.rs` vs. the `UnionAll` arity invariant in
  `src/sql/ir/validate.rs`. Binder/HIR side is correct (`BoundSetExpr::SetOperation`,
  `binder.rs:2516-2580`).
* **Plan requirement:** §5a/§5 set operations end-to-end; §3 "Top-down `ColId` liveness &
  dead-column pruning".
* **Description:** When a consumer needs no columns from a `UNION ALL` (e.g. `COUNT(*)` or
  `SELECT 1`), pruning reduces one child to arity 0 while the `UnionAll` node keeps arity 1, and
  `validate()` aborts.
* **Failure scenario:**
  ```sql
  SELECT COUNT(*) FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z;
  -- expected: 8
  -- actual:
  Error: SQL plan error: PlanGraph validation failed: UnionAll node n4 child n1 arity 0 != output arity 1
  ```
  Same error for:
  ```
  SELECT 1 FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z
  WITH z AS (SELECT a FROM t UNION ALL SELECT a FROM u) SELECT COUNT(*) FROM z
  SELECT COUNT(*) FROM (SELECT a, b FROM t UNION ALL SELECT a, 1 FROM u) z
      -> UnionAll node n5 child n2 arity 0 != output arity 2
  EXPLAIN LOGICAL SELECT COUNT(*) FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z   (also fails)
  ```
  `UNION` / `INTERSECT` / `EXCEPT` (distinct variants) and plain derived tables are unaffected —
  only `UNION ALL`.
* **Recommended fix:** in the pruning pass, never reduce a `UnionAll` child below the parent's
  output arity; when liveness is empty, keep one placeholder column (or rewrite the whole subtree to
  a zero-width `UnionAll` consistently across node and all children).
* **Suggested regression test:** `SELECT COUNT(*) FROM (SELECT a FROM t UNION ALL SELECT a FROM u) z`
  → `8`; plus `EXPLAIN LOGICAL` golden for the same query.

### B-04 — Out-of-range / non-integer `ORDER BY` ordinals are silently reinterpreted as constants

* **Severity:** Medium
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:3637-3647` (`try_order_by_ordinal`, guard `n >= 1 && n <= n_cols`),
  consumed at `binder.rs:2958-2959` (`bind_select`) and `binder.rs:2473-2474`
  (`bind_output_only_order_by`).
* **Plan requirement:** §5d top-level `ORDER BY` on set ops; `docs/SQL.md:121` advertises
  "1-based ordinals".
* **Description:** When the integer is out of range (or not an integer), `try_order_by_ordinal`
  returns `None` and the expression falls through to generic expression binding, where the numeric
  literal binds as a **constant**. The sort key is therefore constant and the `ORDER BY` is silently
  a no-op. PostgreSQL raises `ORDER BY position N is not in select list` /
  `non-integer constant in ORDER BY`.
* **Failure scenario:**
  ```sql
  SELECT a, b FROM t ORDER BY 7;    -- expected: error. actual: 5 rows in scan order (unsorted)
  SELECT a, b FROM t ORDER BY 0;    -- expected: error. actual: unsorted
  SELECT a, b FROM t ORDER BY 1.5;  -- expected: error. actual: unsorted
  SELECT a FROM t UNION SELECT a FROM u ORDER BY 2;  -- expected: error. actual: 4 rows, accepted
  ```
  Observed (`ORDER BY 7`):
  ```
  +------+----+
  | a    | b  |
  +------+----+
  | 1    | 10 |
  | 2    | 20 |
  | 3    | 30 |
  | 1    | 40 |
  | NULL | 50 |
  +------+----+
  ```
  (identical to no `ORDER BY`; cf. `ORDER BY 1` which sorts.)
* **Regression status:** pre-existing (baseline `46ee3f2` behaves identically), but the set-op path
  (`bind_output_only_order_by`) is new code that reproduces the bug.
* **Recommended fix:** detect "the `ORDER BY` item is a bare numeric literal" *before* the range
  check and return `Err(Error::SqlPlan("ORDER BY position N is not in select list"))` for out-of-range
  or non-integer values, in both `bind_select` and `bind_output_only_order_by`.
* **Suggested regression test:** assert `SELECT a, b FROM t ORDER BY 7`,
  `… ORDER BY 0`, `… ORDER BY 1.5`, and `SELECT a FROM t UNION SELECT a FROM u ORDER BY 2` all return
  `Err`.

### B-05 — `FROM`-item modifiers (`TABLESAMPLE`, table-function args, `WITH ORDINALITY`, `ONLY`, versions, hints, partitions) are silently discarded

* **Severity:** Medium
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:1616` (`bind_table_factor_dml`), `src/sql/binder.rs:1632`
  (`bind_table_factor_query`, `Table` arm), `src/sql/binder.rs:1667-1672`
  (`bind_table_factor_query`, `Derived` arm — drops `sample`)
* **Plan requirement:** §4 `BoundSource::{Table, View, Cte, Derived}`.
* **Description:** All three sites destructure `ast::TableFactor::Table { name, alias, .. }` /
  `Derived { lateral, subquery, alias, .. }`. In sqlparser 0.64 that `..` swallows `args`,
  `with_hints`, `version`, `with_ordinality`, `partitions`, `json_path`, `sample`,
  `index_directives`, and `inheritance` (`sqlparser-0.64.0/src/ast/query.rs:1503-1547`). These
  clauses parse successfully and are then ignored, so the engine returns results for a query it did
  not actually execute.
* **Failure scenario:**
  ```
  SELECT * FROM t TABLESAMPLE BERNOULLI (50)       => (5 row(s))    -- sampling ignored
  SELECT * FROM t TABLESAMPLE SYSTEM (1)           => (5 row(s))
  SELECT COUNT(*) FROM t TABLESAMPLE (1 ROWS)      => (1 row(s))    -- returns 5
  SELECT * FROM t WITH ORDINALITY                  => (5 row(s))    -- no ordinality column
  SELECT * FROM ONLY t                             => (5 row(s))
  SELECT * FROM t(1)                               => (5 row(s))    -- table-function args ignored
  SELECT * FROM (SELECT a FROM t) s TABLESAMPLE (1)=> (5 row(s))
  DELETE FROM t TABLESAMPLE (1)                    => 5 row(s) affected   -- deletes everything
  ```
  The `DELETE … TABLESAMPLE (1)` case is the worst: it silently deleted all 5 rows during probing.
* **Regression status:** pre-existing for base tables (baseline behaves identically); the new
  `bind_table_factor_query` and the `Derived` arm extend the same pattern to CTE/derived items.
* **Recommended fix:** replace `..` with explicit field bindings and return
  `Error::SqlPlan("… is not supported")` for every non-default value (`sample.is_some()`,
  `args.is_some()`, `!with_hints.is_empty()`, `version.is_some()`, `with_ordinality`,
  `!partitions.is_empty()`, `json_path.is_some()`, `!index_directives.is_empty()`,
  `inheritance.is_some()`).
* **Suggested regression test:** `SELECT * FROM t TABLESAMPLE BERNOULLI (50)` and
  `DELETE FROM t TABLESAMPLE (1)` must both be `Err`.

### B-06 — Correlated outer refs are rejected when the enclosing `GROUP BY` key is an expression

* **Severity:** Low
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:3160-3171` (`remap_post_agg_hir_expr`; the `position(...)` match
  only accepts `HirExpr::ColumnRef { depth: 0, index: gi, .. }` group keys)
* **Plan requirement:** §6c "Outer column refs are treated as group-invariant inside inner
  `GROUP BY` / aggregates".
* **Description:** The remapper can only map a depth-1 reference onto a group-key slot when that
  group key is a *plain column*. If the key is an expression that functionally determines the
  referenced column, a valid query is rejected.
* **Failure scenario:**
  ```sql
  SELECT a+1, COUNT(*) FROM t GROUP BY a+1
  HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a + 1);
  -- expected (PostgreSQL): one row (2 | 2)
  -- actual:
  Error: SQL plan error: correlated column 'a' in subquery must appear in GROUP BY
  ```
  (The plain-key variant works: `… GROUP BY a HAVING EXISTS (SELECT 1 FROM u WHERE u.a = t.a + 1)`
  correctly returns `1 | 2`.)
* **Recommended fix:** before erroring, try to match the *whole correlated sub-expression* against
  each `group_by` entry; or carry per-group-key column provenance so columns functionally determined
  by a group-by expression are accepted.
* **Suggested regression test:** the query above → one row `(2, 2)`.

### B-07 — Unbounded recursion: a long flat `AND`/`OR` chain aborts the process with a stack overflow (regression in threshold)

* **Severity:** Medium
* **Confidence:** Confirmed-by-execution
* **Location:** recursive descent over `HirExpr`/`BoundExpr`/`MirExpr`. Binder contributors:
  `bind_hir_expr_inner` `src/sql/binder.rs:4344` (`AstExpr::BinaryOp` arm `4411-4415`),
  `HirExpr::to_bound_expr` `binder.rs:508`, `bind_post_agg_expr` `binder.rs:3251`; plus the new
  `ir/lower.rs` / `opt/rewrite.rs` passes.
* **Plan requirement:** general robustness (no requirement explicitly covers it).
* **Description:** A flat `b=0 OR b=1 OR …` chain parses into a left-deep binary tree (sqlparser's
  recursion limit does not apply to precedence-climbing binary operators). Every subsequent pass
  recurses once per node, and the process aborts — not a catchable `Err`, a hard
  `fatal runtime error: stack overflow`.
* **Failure scenario** (debug profile; input via stdin because it exceeds `ARG_MAX`):
  ```
  $ python3 -c "print('SELECT b FROM t WHERE ' + ' OR '.join('b=%d'%i for i in range(300)))" \
      | target/debug/fdb-sql <dbdir>
  thread 'main' (214252) has overflowed its stack
  fatal runtime error: stack overflow, aborting
  ```
  Thresholds measured (same input, same machine):

  | terms | `5035d3c` `SELECT` | `46ee3f2` `SELECT` | `5035d3c` `DELETE` |
  |---|---|---|---|
  | 280 | ok | ok | ok |
  | 300 | **overflow** | ok | ok |
  | 400 | overflow | ok | **overflow** |
  | 600 | overflow | overflow | overflow |

  So the baseline tolerated roughly 1.5–2× deeper expressions on the `SELECT` path; the extra
  `lower` + `rewrite` recursion in Phase 2 lowered the ceiling. The `DELETE`/`UPDATE` fast paths
  (binder only, no `PlanGraph`) still survive 300, which localises the *new* consumption to the
  Phase 2 pipeline rather than the binder itself.
* **Recommended fix:** add an explicit expression-depth/node-count budget at the binder entry point
  (returning `Error::SqlPlan`) so no downstream pass can be handed a tree deeper than it can walk;
  longer term, convert `split_conjuncts`-style traversals in `lower.rs`/`rewrite.rs` to an explicit
  work stack.
* **Suggested regression test:** a test that binds a 5 000-term `OR` chain and asserts
  `Err(Error::SqlPlan(_))` rather than aborting.

### B-08 — `decode_hex_bytes` panics on a non-ASCII hex literal

* **Severity:** Medium
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:4687` — `let pair_str = std::str::from_utf8(pair).unwrap();`
  inside `decode_hex_bytes` (`binder.rs:4675-4694`), reached from `binder.rs:4642` and `3493`
* **Plan requirement:** general robustness.
* **Description:** `s.as_bytes().chunks_exact(2)` slices raw UTF-8 bytes. A hex literal containing a
  3-byte codepoint produces a chunk that straddles a codepoint boundary, so `from_utf8` returns
  `Err` and `unwrap()` panics. The length parity check at `binder.rs:4680` only rejects odd byte
  counts, which does not cover this.
* **Failure scenario:**
  ```
  $ fdb-sql <dbdir> -c "SELECT X'日本'"
  called `Result::unwrap()` on an `Err` value: Utf8Error { valid_up_to: 0, error_len: None }
  note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
  ```
  Also `SELECT X'€€'`, `SELECT X'€é€'`. Expected: `Error::SqlParse("invalid hex literal …")`
  (which is exactly what two-byte cases such as `X'éé'` already produce).
* **Regression status:** pre-existing — baseline `46ee3f2` panics identically. Reported because the
  task scope is this file and the panic is reachable from a single malformed literal.
* **Recommended fix:** reject non-ASCII up front, e.g.
  `if !s.is_ascii() { return Err(Error::SqlParse(format!("invalid hex literal '{hex}'"))); }`
  before chunking, and replace the `unwrap()` with `?`/`ok_or_else`.
* **Suggested regression test:** `parse_and_bind(db, "SELECT X'日本'")` → `Err`, no panic.

### B-09 — Duplicate CTE names inside one `WITH` are silently accepted (last definition wins)

* **Severity:** Low
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:2355-2358` (`HashMap::insert` overwrites without checking)
* **Plan requirement:** §3 CTE scope stack / shadowing.
* **Description:** PostgreSQL rejects `WITH query name "c" specified more than once`. Here the second
  definition silently replaces the first, and the dead first CTE is still pushed into
  `BoundQuery.ctes` (`binder.rs:2359-2363`) and lowered.
* **Failure scenario:**
  ```sql
  WITH c AS (SELECT 1 AS x), c AS (SELECT 2 AS x) SELECT * FROM c;
  -- expected: error.  actual: returns 2
  ```
* **Recommended fix:** error if `ctx.cte_scopes.last_mut().unwrap().insert(...)` returns `Some(_)`.
* **Suggested regression test:** the query above → `Err`.

### B-10 — `EXPLAIN LOGICAL EXPLAIN …` prints the physical plan; `EXPLAIN ANALYZE` is silently downgraded

* **Severity:** Low
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:905-909` (nested `Explain` is bound as the inner statement, so the
  outer `Logical` mode never reaches it); `src/sql/binder.rs:1046-1052`
  (`AstStmt::Explain { statement, .. }` discards `analyze`/`verbose`/`format`)
* **Plan requirement:** §1a/§1b.
* **Failure scenario:**
  ```
  EXPLAIN LOGICAL EXPLAIN SELECT a FROM t
  | Explain
  |   PaxScan [table=t, projection=[0], row_id=false]     <- physical, not logical
  EXPLAIN ANALYZE SELECT a FROM t
  | PaxScan [table=t, projection=[0], row_id=false]       <- ANALYZE silently ignored
  ```
  `EXPLAIN ANALYZE` discarding `analyze` is pre-existing (baseline identical); the nested-`Explain`
  mode confusion is new.
* **Recommended fix:** reject nested `EXPLAIN` inside `EXPLAIN LOGICAL`, and reject
  `analyze`/`verbose`/`format` with `Error::SqlPlan` instead of ignoring them.
* **Suggested regression test:** `EXPLAIN ANALYZE SELECT 1` → `Err`.

### B-11 — Derived tables without an alias are accepted and silently named `__subquery`

* **Severity:** Low
* **Confidence:** Confirmed-by-execution
* **Location:** `src/sql/binder.rs:1680-1683`
  (`.unwrap_or_else(|| "__subquery".to_string())`)
* **Plan requirement:** §4 "optional table & column aliases".
* **Description:** PostgreSQL requires `subquery in FROM must have an alias`. Here the synthetic name
  becomes a real, user-addressable qualifier, and two un-aliased derived tables in one `FROM` share it.
* **Failure scenario:**
  ```sql
  SELECT __subquery.p FROM (SELECT 1 AS p);               -- accepted, returns 1
  SELECT * FROM (SELECT 1 AS p), (SELECT 2 AS q);         -- accepted; both qualifiers are __subquery
  ```
  (Unqualified access still works, so this is a hygiene issue rather than a wrong answer; combined
  with **B-01** it would also produce a false `ambiguous table qualifier '__subquery'`.)
* **Recommended fix:** either require an alias, or use a per-relation unique synthetic name that is
  not a legal identifier for user qualification.

### B-12 — Binder accepts subqueries in `JOIN ON` / `VALUES`; the lowerer rejects them

* **Severity:** Low
* **Confidence:** Confirmed-by-execution
* **Location:** binder admits them via `ExprFlags::FILTER` (`src/sql/binder.rs:2302-2305`, used for
  `ON` at `binder.rs:2756-2759` and for `VALUES` at `binder.rs:2609`); rejected later at
  `src/sql/ir/lower.rs:1370`
* **Plan requirement:** §6b lists `ON` among the clauses that must support outer references.
  *Outer column references* in `ON` **do** work (verified:
  `EXISTS (SELECT 1 FROM u u1 JOIN u u2 ON u1.a = u2.a AND u1.a = t.a)` → correct `10,20,40`).
  Only *subqueries* in `ON`/`VALUES` are unsupported.
* **Failure scenario:**
  ```sql
  SELECT o1.b FROM t o1 JOIN u o2 ON o2.a = o1.a AND EXISTS (SELECT 1 FROM u o3 WHERE o3.a = o1.a);
  -- Error: SQL plan error: subqueries are not supported in JOIN ON / VALUES expressions
  VALUES ((SELECT 1));
  -- Error: SQL plan error: subqueries are not supported in JOIN ON / VALUES expressions
  ```
* **Recommended fix:** either implement lowering, or add a dedicated `ExprFlags` variant so the
  binder produces the error at the right layer with a clause-specific message.

---

## (c) Could not verify

* **`cargo clippy --locked --all-targets` with 0 warnings** and the scoped `rustfmt --check` claim in
  `progress/phase2_plan_graph_optimizer.md` — not run (out of scope for a behavioural audit of this
  component).
* **Release-profile stack-overflow thresholds for B-07** — only the debug profile was measured.
  The absolute numbers will be larger in release; the *relative* regression vs baseline was measured
  with both binaries built in the same profile, so the comparison holds.
* **Whether B-02 and B-03 originate in `ir/lower.rs` or `opt/rewrite.rs`** — both were localised by
  the validator's own message and by `EXPLAIN LOGICAL`, but the exact offending pass was not pinned
  down; those files belong to Components 2/3. The HIR the binder emits for B-02 (a `depth ≥ 1`
  `ColumnRef` in `select_exprs`) is, as far as I can tell, correct.
* **`BoundExpr::remap_columns` / `collect_col_refs` coverage of the two new ops** — confirmed by
  inspection only (both match `BoundExpr::Binary` generically at `expr.rs:249` and `expr.rs:~186`,
  so no per-op arm is required); I found no SQL that exercises `remap_columns` on an
  `IS [NOT] DISTINCT FROM` node observably.
* **DBSP view *incremental maintenance* under the new HIR** — I verified `create_dbsp_materialized_view`
  compiles/rejects correctly and that views return correct rows after the initial build, but did not
  re-validate delta propagation after subsequent DML (that belongs to the views/DBSP component).
* **Concurrent / multi-statement `CteId` collisions** — I reasoned that only one `BinderCtx` exists
  per `BoundStatement` (single `BinderCtx::new` at `binder.rs:2314`, reached from `binder.rs:990`,
  `1022`, `1947`, which are mutually exclusive per statement) but did not construct a statement that
  would prove the invariant empirically.
* **`unreachable!()` at `binder.rs:3919` and `binder.rs:4169`** — believed unreachable by inspection
  (both are guarded by an enclosing `matches!`/`is_some()` check) but I could not construct SQL to
  test them.

---

## Minor / stylistic

1. **Naming drift from the plan:** the plan specifies `HirExpr::ScopeRef { depth, index, .. }` and
   `HirExpr::WindowFunc`; the code ships `HirExpr::ColumnRef { depth, index, .. }`
   (`binder.rs:260-266`) and `HirExpr::Window` (`binder.rs:321`). Functionally equivalent; update the
   plan or the code so the two agree.
2. **`CteId(u32::MAX)` used as a sentinel** for the synthetic set-op `ORDER BY` relation
   (`binder.rs:2452`). It never escapes `bind_output_only_order_by`, but it would collide with a real
   id if `alloc_cte_id` (`binder.rs:1490`, unchecked `+= 1`) ever reached `u32::MAX`. A dedicated
   `BoundSource::Synthetic` or an `Option` would be clearer.
3. **Alias-arity error message uses the table name, not the alias:** `SELECT * FROM t AS x(a,b,c,d)`
   → `t specifies 4 column aliases, …` (`apply_column_aliases` context argument; call sites `binder.rs:1650`, `1665`, `1695`). Should say `x`.
4. **Leaked CTE scope on the error path:** `binder.rs:2330` pushes a scope and `2331-2364` can
   `return Err(..)` (at `2333` or `2336`) before the pop at `binder.rs:2378-2380`. Harmless today (the `BinderCtx` is dropped with the
   error) but fragile; a guard or `scopeguard`-style pop would be safer.
5. **Pre-existing post-aggregate expression gaps** (identical in baseline `46ee3f2`, so *not* a
   Phase 2 regression): `bind_post_agg_expr` (`binder.rs:3251-3625`, structural arms at `3304-3624`) has no arms for `Like`, `ILike`,
   `Substring`, or `Trim`, and `expr_contains_aggregate` / `expr_contains_window` /
   `expr_contains_subquery` (`binder.rs:3657-3840`) do not traverse those nodes either. Result —
   clean but spurious errors:
   ```
   SELECT SUBSTRING(c,1,1) FROM t GROUP BY c        -> 'SUBSTRING(c, 1, 1)' must appear in GROUP BY
   SELECT c LIKE 'x%' FROM t GROUP BY c             -> 'c LIKE 'x%'' must appear in GROUP BY
   SELECT TRIM(c) FROM t GROUP BY c                 -> 'TRIM(c)' must appear in GROUP BY
   SELECT a FROM t GROUP BY a HAVING MAX(c) LIKE 'x'-> 'MAX(c) LIKE 'x'' must appear in GROUP BY
   SELECT c FROM t GROUP BY c HAVING c LIKE 'x'     -> 'c LIKE 'x'' must appear in GROUP BY
   SELECT c LIKE MAX(c) FROM t                      -> unknown SQL function 'max'  (misleading)
   ```
   (`LOWER(c)` works because `AstExpr::Function` *is* an arm.)
6. **`GROUP BY <ordinal>` and `GROUP BY <output alias>` unsupported** (not plan requirements):
   `SELECT a FROM t GROUP BY 1` → `'a' must appear in GROUP BY …`;
   `SELECT 1 AS x FROM t GROUP BY x` → `unknown column 'x'`. Both legal in PostgreSQL. Same in
   baseline.
7. **Ambiguous `ORDER BY` alias resolves to the first match** instead of erroring
   (`try_order_by_alias`, `binder.rs:3649-3655`): `SELECT a AS z, b AS z FROM t ORDER BY z` sorts by
   `a`; PostgreSQL raises `ORDER BY "z" is ambiguous`.
8. **`SELECT` with an empty projection accepted:** `SELECT b FROM t WHERE EXISTS (SELECT)` returns 5
   rows; PostgreSQL rejects the bare `SELECT`.
9. **`IS [NOT] DISTINCT FROM` can raise a comparison error.** `SELECT 1 IS NOT DISTINCT FROM 'x'` →
   `SQL execution error: cannot compare INT64 and VARCHAR` (propagated from `sql_compare`,
   `expr.rs:697-701`, via `expr.rs:513`). Defensible (PostgreSQL also has no such operator for mixed
   types) but note that this operator is used internally for null-safe join keys
   (`ir/lower.rs:1563`, `opt/join_order.rs:595`), where a runtime error on a type mismatch is a
   sharper edge than the rest of the predicate machinery.
10. **Bind-time checks reported as `SqlExec` rather than `SqlPlan`:** window frame / `LAG` offset
    validation surfaces as `SQL execution error` (e.g. `LAG(b, -1) OVER (ORDER BY b)` →
    `SQL execution error: LAG/LEAD offset must be non-negative, got -1`, from
    `coerce_value`/`eval_expr` inside `bind_window_frame` and `resolve_window_kind_and_type`). These
    are static errors and would be clearer as `Error::SqlPlan`.
11. **Subquery ASTs are deep-cloned during binding** (`(**sub).clone()` at `binder.rs:3482`, `3502`, `3512`,
    `4463`, `4489`, `4506`). Correctness is fine; it is avoidable allocation on every
    subquery.
12. **DML does not accept subqueries at all** (`UPDATE t SET b = (SELECT …)`,
    `DELETE FROM t WHERE a IN (SELECT …)`, `INSERT … VALUES ((SELECT 1))` → clean
    `… is not allowed in this clause`). Not a Phase 2 requirement; noting the asymmetry with
    `INSERT … SELECT`, which fully supports CTEs and subqueries.
