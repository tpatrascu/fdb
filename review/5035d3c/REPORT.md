# Independent Audit — `5035d3c` "vectorized_optimizer_dbsp_spine phase 2"

| | |
| :--- | :--- |
| **Commit under review** | `5035d3c` |
| **Parent (differential baseline)** | `46ee3f2` "fix review/0c0aaa4" — built in a separate worktree and used for every regression claim |
| **Plans** | `progress/phase2_plan_graph_optimizer.md`, `plans/vectorized_optimizer_dbsp_spine/phase2_plan.md` |
| **Spec** | `specs/vectorized_optimizer_dbsp_spine_spec.md` §5, §6, §10.3, §11 Phase 2 |
| **Diff** | 20 files, +14 577 / −1 564 (17 code/test files, 3 docs) |
| **Application code modified by this review** | None |
| **Reviewer stance** | Nothing accepted on the basis of checkboxes, comments, docs, or passing tests |
| **Review status** | **Partial — see §10.** Component 1 fully reviewed; Component 2 reviewer still in flight; Components 3–5 covered by lead verification only (behavioural + targeted code reading), not by their dedicated reviewers |

---

## 1. Executive summary

Phase 2 is a large, genuinely ambitious piece of work and most of it is right.
The HIR is real: CTE scoping, column alias lists, shadowing, set-operation type
promotion, all twelve window-function kinds with PostgreSQL-identical default
frames and frame-bound validation, `IS [NOT] DISTINCT FROM` with uniform
`total_cmp` semantics, and clean rejection of everything deferred to later
phases. The IR is real: a shared-`NodeId` CTE DAG with per-consumer renaming
projections, correct Z-set lowerings for all four set operations, `Single`/`Mark`
joins with correct 1-row-assertion and 3-valued `IN` semantics, `NOT IN`
lowering that drops its null-guards exactly when both sides are statically
non-nullable. The optimizer is real: predicate pushdown that correctly refuses
to enter `ref_count > 1` nodes, dead-column pruning that differs per CTE
consumer, `Distinct` removal via `unique_keys`, `Empty` propagation that
preserves ungrouped `Aggregate(Empty)`, join ordering that is input-order
independent and respects `Left` barriers, and index access paths that produce
correct answers on every one of twenty composite/range/`IS NULL` probes. The
OLTP and DML fast paths survived the cutover: every plan shape I compared is
equal to or better than the parent's, and prepared-statement invalidation stamps
fire correctly through the new CTE-spool, set-operation, index and
materialized-view paths. `src/sql/views.rs` rejects every HIR construct it
cannot incrementally maintain — I looked specifically for silent mis-handling
there and found none.

The problem is that the whole suite is green, and the suite cannot see the
defects. The headline one is a **reachable panic on ordinary SQL**: any
`JOIN … ON <equality> AND <anything else>` combined with any pushable `WHERE`
conjunct crashes the optimizer with `index out of bounds` at
`src/sql/opt/rewrite.rs:473`, in debug *and* release. So does any correlated
non-equi `EXISTS` with a second `WHERE` conjunct, and any
`NOT IN (subquery WHERE …) AND <pred>`. The cause is a one-line lifetime
mistake — `schemas` is snapshotted once at the top of `pushdown_predicates`
and then indexed by `NodeId` after the same pass has appended nine different
kinds of new node. The parent commit answers all of these queries correctly, so
this is a regression, and across roughly 400 fuzz-generated queries *every*
instance of those shapes crashed. No test in the repository uses a multi-conjunct
`ON` clause, and none combines a correlated `EXISTS` with a top-level `AND`
conjunct; that is why it shipped.

Two silent-wrong-answer defects are worse than the crash, because nothing
surfaces. First, `resolve_qualified` still matches a relation by its base table
name after an explicit alias has been given, so the single most common
correlated-subquery idiom in SQL —
`SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t` — binds `t.a`
to the *inner* relation, lowers to the tautology `c4(a) = c4(a)`, and returns an
uncorrelated maximum for every row. Second, correlated references at nesting
depth ≥ 2 are mishandled: seven of the seven shapes I constructed return
silently wrong results (usually zero rows, or a correlation dropped entirely),
while the one depth-2 shape the test suite covers is genuinely correct — I
verified its hard-coded expectation against an external oracle. A test that
passes for the one shape the author tried is exactly the failure mode this
review exists to catch.

The deeper structural finding is that **the verification strategy cannot
falsify the implementation**. `tests/sql_optimizer_tests.rs` compares fdb's
decorrelate-only plan against fdb's fully-optimized plan. Both paths share the
binder, the lowerer and the decorrelator, so every defect above is invisible to
it by construction: three of the four most severe findings live in exactly those
three layers. The "`EXPLAIN LOGICAL` golden tests" are `contains()` substring
assertions that never check a single `ColId`, a single `est_rows` value, or a
join order. And thirteen unit tests across roughly 8 000 lines of new optimizer
code is not "comprehensive unit tests per rewrite pass" — `src/sql/opt/stats.rs`
has none at all. I built an external oracle (the same SQL run against SQLite)
and a parent-commit binary; between them they found every confirmed defect in
this report within the first hour.

A final cross-cutting hazard: `OptimizeConfig::validate_each_pass` is
`cfg!(any(debug_assertions, test))`, so **the same SQL is accepted in release
and rejected in debug**. `SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z`
errors in every debug and test build and answers `2` in release. That is not a
cosmetic difference: it means release builds silently execute plans the
project's own invariants declare malformed.

## 2. Overall verdict

**Not ready to merge as-is.** The architecture is sound and the great majority
of the functionality is correct, but three defects are release-blocking on their
own merits:

- a deterministic panic on a textbook join shape (regression vs. the parent),
- silently wrong results for the most common correlated-subquery idiom in SQL,
- silently wrong results for depth-≥2 correlated subqueries.

None of the three is architectural; all are local and cheaply fixable. What
needs real work is the test strategy, which currently cannot detect any of them.
Recommend: fix F-01/F-02/F-03, replace the self-referential differential oracle
with an external one (or with hard-coded expectations derived independently of
the implementation), then re-review.

## 3. Requirement-by-requirement compliance

See `COVERAGE_MATRIX.md` for the full table (R1.1–R5.5, 40 requirements) with
per-requirement evidence and verification method. Summary:

| Component | Implemented | Partial | Broken | Not independently verified |
| :--- | :-: | :-: | :-: | :-: |
| 1. HIR & expressions (R1.1–R1.9) | 6 | 2 | 1 | 0 |
| 2. Logical IR (R2.1–R2.9) | 6 | 2 | 0 | 1 |
| 3. Optimizer (R3.1–R3.9) | 4 | 2 | 2 | 1 |
| 4. Physical & executor (R4.1–R4.7) | 7 | 0 | 0 | 0 |
| 5. Tests & verification (R5.1–R5.5) | 0 | 5 | 0 | 0 |

The single **Broken** requirement in Component 1 is R1.6 (multi-level outer-scope
resolution); the two in Component 3 are R3.2 (decorrelation, depth ≥ 2) and R3.3
(predicate pushdown, which panics).

## 4. Findings by severity

Confirmed = reproduced by me from a command line or a test run.
Every "regression" claim was checked against a binary built from `46ee3f2`.

### F-01 — `pushdown_predicates` panics on `JOIN … ON <eq> AND <extra>` plus any pushable `WHERE`

- **Severity:** Critical · **Confidence:** Confirmed-by-execution · **Regression:** yes
- **Location:** `src/sql/opt/rewrite.rs:473` (and `:474`); snapshot taken at `src/sql/opt/rewrite.rs:456`
- **Plan requirement:** R3.3 (CNF predicate pushdown past `Join`)
- **Description:** `pushdown_predicates` computes `let schemas = graph.compute_output_schemas()?;`
  once, then indexes it by `NodeId` for the duration of the pass. The same pass appends new
  nodes at `:521`, `:529`, `:629`, `:722`, `:730`, `:764`, `:799`, `:839`, `:869`. Once a
  predicate has been pushed into a `Join`'s child, that child's `NodeId` is `>= schemas.len()`,
  and the next `Join` visit indexes out of bounds.
- **Failure scenario:**
  ```
  SELECT a1.k FROM a1 JOIN b1 ON a1.g = b1.g AND b1.v > 100 WHERE a1.k < 5
  -> thread 'main' panicked at src/sql/opt/rewrite.rs:473:49:
     index out of bounds: the len is 5 but the index is 5
  46ee3f2 on the same data: 2 rows (k=3, k=4)
  ```
  Also panics for `LEFT JOIN … ON … AND …  WHERE …`;
  `WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.v > a1.v) AND a1.k < 5`;
  `WHERE a1.g NOT IN (SELECT g FROM b1 WHERE b1.k < 4) AND a1.v > 15`;
  `WITH c AS (…) SELECT … FROM c c1 JOIN c c2 ON c1.g=c2.g AND c2.v>10 WHERE c1.k<5`;
  and the grouped/aggregated variants of all of these.
- **Evidence:** `review/5035d3c/logs/probe01_rewrite_panic.log`. Across 5 fuzz seeds
  (~400 queries, `review/5035d3c/probes/gen*.py`) every query of these shapes panicked and
  no query of these shapes succeeded.
- **Blast radius (measured):** the panic unwinds cleanly out of `SqlSession::execute`; no
  poisoned locks, the open transaction stays usable, `ROLLBACK` correctly discards uncommitted
  work, subsequent DML succeeds (`review/5035d3c/probes/panic_state_probe.rs`). So:
  availability/correctness, not corruption. Under `fdb-sql` or any `panic = "abort"` profile it
  is a process abort.
- **Recommended fix:** do not cache `schemas` across mutations. Either recompute
  `graph.compute_output_schemas()?` at the top of each loop iteration, or (better) have the pass
  build its new nodes into a pending list and apply them after the sweep, or extend `schemas`
  as nodes are added. Then audit the other five stale-snapshot reads (F-07).
- **Regression test:** `SELECT a.k FROM a JOIN b ON a.g = b.g AND b.v > 100 WHERE a.k < 5`
  must return rows, plus the `EXISTS … AND …` and `NOT IN … AND …` variants.

### F-02 — An aliased relation stays resolvable by its base table name → silently wrong correlated subqueries

- **Severity:** Critical · **Confidence:** Confirmed-by-execution
- **Location:** `src/sql/binder.rs:1790` (`resolve_qualified`, condition `rel.alias == qualifier || rel.name == qualifier`); same pattern for `<q>.*` at `src/sql/binder.rs:2882`
- **Plan requirement:** R1.6
- **Description:** The inner scope is searched before the outer-scope chain, and an aliased
  relation still answers to its base table name. A correlated reference written as
  `<tablename>.<col>` is therefore captured by the inner relation instead of the outer one.
- **Failure scenario:**
  ```sql
  SELECT b, (SELECT MAX(t2.b) FROM t t2 WHERE t2.a = t.a) FROM t;
  -- t = (1,40),(2,20),(3,30),(1,40),(4,NULL)
  -- expected (SQLite and PostgreSQL): 40, 20, 30, 40, NULL
  -- actual:                           40, 40, 40, 40, 40
  ```
  `EXPLAIN LOGICAL` proves the capture — the inner filter is
  `filters=[(c4(a) = c4(a))]`, a tautology, and the plan is an uncorrelated
  `Join [kind=Single]` over an ungrouped `Max`. Writing the outer alias explicitly
  (`FROM t tt … WHERE t2.a = tt.a`) gives the correct `40,20,30,40,NULL`.
  The mirror case raises a spurious error:
  `WITH x AS (…) SELECT x.a, y.b FROM x JOIN x y ON x.a = y.a` → `ambiguous table qualifier 'x'`.
- **Recommended fix:** record whether a relation had an explicit alias and stop matching
  `rel.name` when it did (both at `:1790` and `:2882`).
- **Regression test:** the query above must return `40,20,30,40,NULL`.

### F-03 — Depth-≥2 correlated references produce silently wrong results

- **Severity:** Critical · **Confidence:** Confirmed-by-execution
- **Location:** root cause not yet pinned. A contributing factor is
  `src/sql/ir/lower.rs:561` and `:627`, where `correlated_cols` is computed as
  `collect_outer_refs(inner_node, cur_cols)` — intersected against only the immediately
  enclosing scope, so a grandparent-scope reference is never recorded on the inner `Apply`.
  `validate()` cannot catch the resulting out-of-scope reference because `validate_scope_rec`
  propagates the *outer* `Apply`'s `correlated_cols` into the entire inner subtree.
  That is not the whole mechanism (see below).
- **Plan requirement:** R1.6, R3.2
- **Failure scenarios** (SQLite as oracle; `review/5035d3c/logs/probe02_depth2_correlation.log`):
  ```
  SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE
        EXISTS (SELECT 1 FROM a1 a2 WHERE a2.k <> a1.k))
    fdb: 0 rows        sqlite: all 8 rows
  SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND
        EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.v > a1.v))
    fdb: 0 rows        sqlite: 1
  SELECT a1.k, (SELECT count(*) FROM b1 WHERE b1.g IN
        (SELECT g FROM a1 a2 WHERE a2.k = a1.k)) FROM a1
    fdb: 4 for every row (= |b1|, correlation dropped)
    sqlite: 1,1,2,2,1,0,1,1
  ```
  7 of 7 constructed shapes are wrong.
- **Important nuance:** the suite's own depth-2 test
  (`tests/sql_optimizer_tests.rs:534-545`) **passes legitimately** — I verified its hard-coded
  expectation `[1, 2]` independently against SQLite. Equality vs. non-equality on the
  grandparent reference, and whether the middle level is itself correlated, do *not* separate
  the working shape from the broken ones. So the defect is shape-dependent and the mechanism
  needs to be traced through `decorrelate::push_dependent_join` before fixing.
- **Recommended fix:** compute `correlated_cols` against the whole `outer_scopes` chain (or
  assert in `validate()` that every `Apply`'s inner subtree references no `ColId` outside
  `outer ∪ correlated_cols ∪ enclosing-correlated`), then re-run the shapes above. Add the
  missing validator invariant first — it converts this class of bug from silent to loud.
- **Regression test:** all seven shapes above, with expectations derived from an external
  reference rather than from fdb.

### F-04 — Any subquery that projects an outer column fails with an internal SSA error

- **Severity:** High · **Confidence:** Confirmed-by-execution
- **Location:** lowering (binder HIR verified correct by the Component 1 reviewer); the duplicate
  definition is raised by `src/sql/ir/validate.rs:52-57`
- **Plan requirement:** R1.6, R2.7
- **Failure scenario:**
  ```
  SELECT a, (SELECT t.a FROM u LIMIT 1) FROM t
    -> Error: PlanGraph validation failed: ColId c0 defined by multiple nodes (n0 and n2)
  SELECT a FROM t WHERE b = (SELECT b FROM u LIMIT 1)     -- u has no column b
    -> Error: PlanGraph validation failed: ColId c1 defined by multiple nodes (n0 and n2)
  ```
  The second form is reachable by accident (a typo'd column name in a subquery) and leaks an
  internal invariant message to the user instead of a SQL error.
- **Recommended fix:** mint a fresh `ColId` when a subquery's projection output is an outer
  column; map it back at the `Apply`.

### F-05 — `UnionAll` arity inconsistency after column pruning: debug rejects, release accepts

- **Severity:** High · **Confidence:** Confirmed-by-execution
- **Location:** `src/sql/opt/rewrite.rs:1147` (guard `keep.len() != output_cols.len() && !keep.is_empty()`),
  liveness propagation `src/sql/opt/rewrite.rs:934-950`, invariant `src/sql/ir/validate.rs:85-98`
- **Plan requirement:** R3.4, R2.7
- **Description:** When nothing above a `UnionAll` is live, liveness pushes an **empty** live set
  into every branch, the branches prune to zero columns, and the `!keep.is_empty()` guard then
  refuses to shrink `output_cols` — leaving arity 1 over 0-column children.
- **Failure scenario:**
  ```
  debug  : SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z
           -> Error: UnionAll node n4 child n1 arity 0 != output arity 1
  release: same query -> 2
  ```
  Also `SELECT count(*) FROM (SELECT a FROM r UNION ALL SELECT c FROM s) z`,
  `SELECT 1 FROM (… UNION ALL …) z`,
  `SELECT count(*) FROM t WHERE EXISTS (SELECT 1 FROM u UNION ALL SELECT 1 FROM u)`.
  `UNION` / `INTERSECT` / `EXCEPT` are unaffected (their `Distinct` keeps the columns live).
- **Evidence:** `review/5035d3c/logs/probe03_unionall_arity.log`
- **Recommended fix:** drop the `!keep.is_empty()` special case and allow a zero-column
  `UnionAll` (zero-column `Scan` is already supported and executes correctly), or keep one
  arbitrary column alive. Either way debug and release must agree.

### F-06 — Query acceptance is build-profile-dependent

- **Severity:** High · **Confidence:** Confirmed-by-execution
- **Location:** `src/sql/opt/mod.rs:27` — `validate_each_pass: cfg!(any(debug_assertions, test))`
- **Plan requirement:** R3.9, R5.4
- **Description:** Validation — the project's own statement of what a well-formed `PlanGraph`
  is — runs only in debug/test builds. F-05 is the proof that this is observable: identical SQL
  errors in debug and answers in release. The converse is the real risk: in release, a malformed
  plan produces a *wrong answer* where debug would have produced an error, and no test can see
  it because `cargo test` always has validation on.
- **Recommended fix:** make validation unconditional (it is O(nodes) and planning is already
  far more expensive), or gate it on a `DbConfig` flag that defaults to on, so debug and release
  accept exactly the same SQL.

### F-07 — Five more stale-snapshot reads of the same class, plus stale `ref_counts`

- **Severity:** High (latent) · **Confidence:** Confirmed-by-inspection
- **Location:** `src/sql/opt/rewrite.rs:652`, `:653`, `:861` (same pass as F-01);
  `src/sql/opt/rewrite.rs:945`, `:1157` in `prune_columns`, which itself adds nodes at `:1165`;
  stale `ref_counts` read at `src/sql/opt/rewrite.rs:567`, `:1151`
- **Description:** Same mistake as F-01 at five more sites. The `ref_counts` cases are worse
  than a panic: `ref_counts.get(..).unwrap_or(1)` treats every node created during the pass as
  **unshared**, which is precisely the condition that licenses pushing a predicate into a node.
  If a newly created node can ever be shared, a filter can be pushed into a shared subtree and
  silently change another consumer's results. I did not manage to construct such a query, so
  this is a risk, not a confirmed defect — but fixing F-01 should fix the whole class.
- **Recommended fix:** recompute or incrementally maintain both `schemas` and `ref_counts`;
  never index them with a `NodeId` minted after the snapshot.

### F-08 — Stack-overflow abort on long flat conjunction chains (regression in threshold)

- **Severity:** Medium · **Confidence:** Confirmed-by-execution · **Regression:** yes
- **Location:** recursive descent across `HirExpr` → `MirExpr` → `BoundExpr`; binder
  contributors `src/sql/binder.rs:4344`, `:4411-4415`, `:508`, `:3251`, plus the new
  `src/sql/ir/lower.rs` and `src/sql/opt/rewrite.rs` passes
- **Failure scenario:** `SELECT k FROM a1 WHERE k > 0 AND k > 1 AND … ` (300 conjuncts)
  → `fatal runtime error: stack overflow, aborting`. `46ee3f2` answers 400 conjuncts fine.
  Threshold is between 200 and 300 at HEAD. Flat 300-term `OR` chains behave the same.
- **Evidence:** `review/5035d3c/logs/probe04_stack_overflow.log`
- **Note:** a *separate*, pre-existing overflow on ~2000-term arithmetic expressions reproduces
  on `46ee3f2` too and is out of scope for this commit.
- **Recommended fix:** add an explicit depth counter to expression binding/lowering and return
  `Error::SqlPlan("expression nesting too deep")`, as sqlparser already does for parenthesised
  depth.

### F-09 — R3.5 "dead inner `ORDER BY` removal" almost never fires

- **Severity:** Medium (performance) · **Confidence:** Confirmed-by-execution
- **Location:** `src/sql/opt/rewrite.rs:1403-1430`
- **Description:** The rule only inspects *direct* children of non-order-preserving operators
  (`Filter`, `Aggregate`, `Distinct`, `TopK`, `Join`, `UnionAll`). But lowering always inserts an
  output `Project` above the `TopK` whenever the `ORDER BY` key is not in the select list
  (R2.6, "stripping hidden sort keys") — so the normal shape has a `Project` in between and the
  rule misses it.
- **Failure scenario:**
  ```
  EXPLAIN LOGICAL SELECT count(*) FROM (SELECT k FROM big ORDER BY g) z
    n4: Aggregate … / n3: Project [exprs=[]] / n2: TopK [order=[c4(__sort_1) ASC]] / n1: Project / n0: Scan
    -> a full 3 000-row sort that cannot affect the result
  EXPLAIN LOGICAL SELECT count(*) FROM (SELECT k FROM big ORDER BY k) z
    -> TopK correctly dropped (no intervening Project, because the key is in the select list)
  ```
- **Recommended fix:** treat an order-preserving `Project` as transparent when walking up for a
  non-order-preserving ancestor, or run this rule after `Project` fusion.

### F-10 — Subqueries in `JOIN … ON` are rejected although the plan lists `ON` as supported

- **Severity:** Medium · **Confidence:** Confirmed-by-execution
- **Location:** `src/sql/ir/lower.rs:1368-1371` (`"subqueries are not supported in JOIN ON / VALUES expressions"`); the binder accepts them
- **Plan requirement:** R1.6 explicitly lists `ON` among the sites where outer column references
  must resolve
- **Failure scenario:** `SELECT a1.k FROM a1 JOIN b1 ON a1.g = b1.g AND EXISTS (SELECT 1 FROM b1 b2 WHERE b2.g = a1.g)`
  → `Error: SQL plan error: subqueries are not supported in JOIN ON / VALUES expressions`.
  Clean error, so this is a scope gap rather than a correctness bug — but it is a gap the plan
  claims is closed, and the binder/lowerer disagree about it (the binder builds HIR the lowerer
  then refuses).

### F-11 — Correlated reference inside a derived table nested in a subquery fails to resolve

- **Severity:** Medium · **Confidence:** Confirmed-by-execution
- **Failure scenario:**
  ```
  SELECT a1.k, (SELECT count(*) FROM
      (SELECT g FROM b1 WHERE b1.g = a1.g UNION ALL SELECT g FROM b1 WHERE b1.g = a1.g) y) FROM a1
    -> Error: SQL plan error: unknown table qualifier 'a1'
    sqlite: 2,2,4,4,2,0,2,2
  ```
- **Plan requirement:** R1.6 ("nested subqueries"), R1.4 (derived tables)

### F-12 — Out-of-range / non-integer `ORDER BY` ordinals are silently reinterpreted as constants

- **Severity:** Medium · **Confidence:** Confirmed-by-execution · **Regression:** partly
- **Location:** `src/sql/binder.rs` `bind_select` ordinal path and the new set-operation path
  `bind_output_only_order_by` (`src/sql/binder.rs:2444-2502`)
- **Failure scenario:** `SELECT i FROM ti ORDER BY 2` (one output column) returns rows in
  arbitrary order instead of erroring; so do `ORDER BY 0` and `ORDER BY -1`. PostgreSQL errors.
  Pre-existing for plain `SELECT` (identical on `46ee3f2`); the new set-operation `ORDER BY`
  path reproduces the same behaviour rather than fixing it.

### F-13 — Join cardinality model is `min(|L|,|R|)`, and the printed `est_rows` is untested

- **Severity:** Medium · **Confidence:** Confirmed-by-execution
- **Location:** `src/sql/opt/stats.rs:470-485`
- **Description:** With no NDV statistics available, a non-unique equi-join is estimated as
  `(|L|·|R|)/max(|L|,|R|)` = `min(|L|,|R|)`. That is the textbook containment heuristic and
  defensible for key/FK joins, but it is badly wrong for many-to-many joins, and join ordering
  therefore cannot distinguish a selective join from a non-selective one.
- **Measured:** `big(3000) ⋈ mid(300)` on a 50-group key → `est_rows=300`, actual 18 000.
  Three-way `big ⋈ mid ⋈ sml` → `est_rows=10`, actual 3 600.
- **Note:** the `EXPLAIN LOGICAL` golden test asserts no numeric `est_rows` at all, so neither
  the model nor its propagation is covered by any test.

### F-14 — The verification strategy cannot falsify the implementation

- **Severity:** Medium (process) · **Confidence:** Confirmed-by-inspection
- **Plan requirement:** R5.1, R5.2, R5.3
- **Description:**
  1. `assert_opt_equiv` (`tests/sql_optimizer_tests.rs:52-78`) compares
     `prepare_unoptimized` (decorrelate-only) against `prepare` (fully optimized). Both share
     the binder, `ir::lower` and `opt::decorrelate`. F-02, F-03 and F-04 all live in those three
     layers and are invisible to it by construction.
  2. The "`EXPLAIN LOGICAL` golden tests" (`tests/sql_optimizer_tests.rs:80-141`) are
     `assert!(plan.contains("…"))` substring checks. The plan claims they verify "`ColId`s,
     `ref_counts`, estimated rows, pushed filters, pruned columns, decorrelation, and join
     ordering"; in fact no `ColId` is asserted, no `est_rows` value is asserted, and no join
     order is asserted. Dead-column pruning is checked as
     `!plan1.contains("dept") && !plan1.contains("age")`.
  3. Unit-test counts per new file: `validate.rs` 4, `rewrite.rs` 4, `decorrelate.rs` 2,
     `join_order.rs` 2, `access_path.rs` 1, **`stats.rs` 0**, `lower.rs` 0, `ir/mod.rs` 0 —
     13 tests for ~8 000 new lines, against a plan that enumerates roughly 30 specific cases
     for `decorrelate.rs` alone.
  4. Concrete gaps proven by grep: no test anywhere uses a multi-conjunct `JOIN … ON`
     (→ F-01); none combines a correlated `EXISTS` with a top-level `AND` conjunct (→ F-01);
     none does `count(*)` over a `UNION ALL` (→ F-05); only one depth-2 correlation shape
     exists, and it happens to be a working one (→ F-03).
- **Recommended fix:** add an external oracle. `review/5035d3c/probes/difftest.py` is a working
  one (SQLite via Python's stdlib, no new dependency, normalises booleans and tolerates fdb's
  PostgreSQL-style NULLS-LAST ordering); it found every confirmed defect in this report.

### Low severity

| ID | Finding | Location |
| :-- | :--- | :--- |
| F-15 | Correlated outer refs rejected when the enclosing `GROUP BY` key is an expression (`GROUP BY a+1 … HAVING EXISTS (… u.a = t.a + 1)` → "must appear in GROUP BY"); only plain-column group keys are recognised | `src/sql/binder.rs:3160-3171` |
| F-16 | Duplicate CTE names inside one `WITH` are silently accepted, last definition wins (SQL standard requires an error) | `src/sql/binder.rs:2330-2364` |
| F-17 | Derived table without an alias is accepted and silently named `__subquery` (PostgreSQL requires an alias) | `src/sql/binder.rs:1667-1716` |
| F-18 | `EXPLAIN LOGICAL EXPLAIN …` prints the physical plan; `EXPLAIN ANALYZE` is silently downgraded to `EXPLAIN` (the latter is pre-existing) | `src/sql/binder.rs:873-911` |
| F-19 | `prepare_unoptimized` is a test-only hook on the public `SqlSession` API, neither documented as such nor `#[doc(hidden)]` | `src/sql/mod.rs:105` |
| F-20 | `FROM`-item modifiers silently discarded by `..` patterns — `TABLESAMPLE`, table-function args, `WITH ORDINALITY`, `ONLY`, versions, hints, partitions. `DELETE FROM t TABLESAMPLE (1)` deleted all 5 rows in probing. **Pre-existing** (identical on `46ee3f2`) but this commit extends the same `..` pattern to the new CTE/derived arms | `src/sql/binder.rs:1616`, `:1632`, `:1667-1672` |
| F-21 | Plan verification claims are slightly overstated: `cargo fmt --all -- --check` fails repo-wide (1 682 diff lines across 19 files). The narrower claim does hold — both fmt diffs inside a Phase-2 file (`src/sql/executor.rs:828`, `:1183`) are in lines this commit did not touch. Also "14 integration test suites" is now 15 | `progress/phase2_plan_graph_optimizer.md:31` |

### Documented, cleanly-rejected scope gaps (informational, not defects)

`INTERSECT ALL` / `EXCEPT ALL`; `WITH RECURSIVE` (Phase 7); `GROUPS` window frames;
`RANGE` with numeric offsets (Phase 7); `NTILE` / `PERCENT_RANK` / `NTH_VALUE`;
window `DISTINCT` / `FILTER` / `IGNORE NULLS`; named `WINDOW` clauses;
`> ALL` / `> ANY` quantified comparisons; `LATERAL`; subqueries in DML `WHERE`/`SET`;
materialized views outside the three supported shapes. All produce a clear `Error::SqlPlan`.

### Pre-existing issues, confirmed present on `46ee3f2` (out of scope)

`X'日本'` panics at `src/sql/binder.rs:4687` (`from_utf8(..).unwrap()`);
`-0.0 = 0.0` is `false` under the repo-wide `total_cmp` comparison design;
`SELECT t.k FROM t JOIN t t2 …` → "ambiguous table qualifier" even though the second relation is
aliased; stack overflow on ~2000-term arithmetic expressions;
`LIMIT n OFFSET m` does not set `limit_hint` (missed optimization, identical to parent).

## 5. Missing or incomplete functionality

- **R3.2 depth-≥2 decorrelation** — present but wrong for most shapes (F-03).
- **R3.3 predicate pushdown past `Join`** — present but crashes on the common shape (F-01).
- **R3.5 dead inner `ORDER BY` removal** — present but effectively unreachable (F-09).
- **R1.6 outer references in `JOIN … ON`** — claimed, not implemented (F-10); and not resolvable
  through a derived table nested in a subquery (F-11).
- **R5.1 per-pass unit tests** — 13 of roughly 30 enumerated cases; `stats.rs` untested (F-14).
- **R5.2 `EXPLAIN LOGICAL` golden tests** — substring assertions, not golden comparisons (F-14).
- **R5.3 differential equivalence** — self-referential oracle (F-14).

## 6. Regression risks

Confirmed regressions vs `46ee3f2`: **F-01** (panic on queries the parent answered correctly)
and **F-08** (stack-overflow threshold). Everything else I compared is equal or better:

- OLTP plan shapes — `PointGet` on `_row_id`, PK `IndexScan`, secondary `IndexScan` (eq and
  range), `IndexNestedLoopJoin`, aggregate-over-`IndexScan` — identical to the parent, with
  redundant `Project` layers removed.
- `PaxScan` + `limit_hint` preserved exactly, including the parent's own limitation of not
  setting the hint when `OFFSET` is present. The previous review's `LIMIT` early-stop regression
  has **not** reappeared.
- DML, `ON CONFLICT … DO UPDATE … RETURNING`, `INSERT … SELECT`, `ALTER TABLE`,
  `BEGIN`/`COMMIT`/`ROLLBACK` all behave as on the parent.
- Prepared-statement invalidation (`schema_stamps`, `view_stamps`, `index_stamps`) fires through
  every new node type I tested: CTE spools, set operations, index plans after `DROP INDEX`,
  materialized views after `DROP`.
- `src/sql/views.rs` / DBSP materialized views: incremental `GROUP BY` maintenance correct
  across `INSERT` and `DELETE`; every unsupported construct rejected.

Residual risk: **F-07**'s stale `ref_counts` could allow a predicate to be pushed into a shared
CTE subtree and silently change another consumer's results. I could not construct such a query;
treat it as unverified until F-01's fix removes the whole class.

## 7. Test-coverage gaps

Proven by grep and by reproducing the corresponding defect:

1. No multi-conjunct `JOIN … ON` anywhere in `tests/` → F-01.
2. No correlated `EXISTS` combined with a top-level `AND` conjunct → F-01.
3. No `NOT IN (subquery WHERE …)` combined with another conjunct → F-01.
4. No `count(*)` / zero-live-column query over a `UNION ALL` → F-05.
5. One depth-2 correlation shape only, and it is a working one → F-03.
6. No test writes a correlated reference using the base table name while an alias is in scope
   → F-02.
7. No test projects an outer column from inside a subquery → F-04.
8. `src/sql/opt/stats.rs` has zero tests; no test asserts any `est_rows` value → F-13.
9. No test asserts a join order or a `ColId` in `EXPLAIN LOGICAL` → F-14.
10. No expression-depth / wide-predicate stress test → F-08.
11. No release-profile test run in the plan's verification list, so F-06's debug/release
    divergence could not have been noticed.

## 8. Architectural concerns

1. **Snapshot-then-mutate is used as a pattern, not an accident** (F-01, F-07). `rewrite.rs`
   contains 29 raw `[node.0 as usize]` indexings and `ir/mod.rs` 26. The arena design is fine;
   what is missing is an accessor that cannot be stale — e.g. `graph.schema_of(node)` computed
   on demand, or a `PlanMeta` that is invalidated on mutation. As written, every future pass
   that adds a node inherits the same trap.
2. **Validation is a debug-only safety net** (F-06). An invariant that only holds in one build
   profile is not an invariant. It also means the validator's own false positive (F-05) ships as
   a debug-only outage.
3. **The validator is missing the one invariant that matters most for this phase**: that an
   `Apply`'s inner subtree references no `ColId` outside `outer ∪ correlated_cols`. Adding it
   would have turned F-03 from a silent wrong answer into a loud error, and would likely have
   caught F-04 at the point of construction.
4. **Three parallel expression trees** (`HirExpr`, `MirExpr`, `BoundExpr`), each with its own
   `collect_cols` / `remap` / `inferred_type`, plus two conversion functions
   (`HirExpr::to_bound_expr` at `src/sql/binder.rs:508`, `MirExpr::to_bound_expr` at
   `src/sql/ir/mod.rs:404`, `MirExpr::from_bound_expr_no_cols` at `:518`). This is the plan's
   deliberate design (decision #2) and the separation is justified, but it triples the surface
   on which an expression kind can be silently dropped in translation, and it is a major
   contributor to the recursion depth behind F-08.
5. **`prepare_unoptimized` on the public API** (F-19) — a test hook in the shipped surface.

## 9. Prioritized remediation plan

**P0 — before this lands**
1. F-01: stop caching `schemas` across mutation in `pushdown_predicates`; add the three
   regression queries. Then sweep F-07's five sibling sites and both `ref_counts` reads.
2. F-02: track explicit aliases in `resolve_qualified` (`src/sql/binder.rs:1790`, `:2882`).
3. F-03: add the missing `Apply` scope invariant to `validate()` first so the bug becomes loud,
   then trace and fix `correlated_cols` construction plus `push_dependent_join`; verify all
   seven shapes against an external reference.
4. F-05: let `UnionAll` carry zero columns (or keep one column live) so debug and release agree.
5. F-06: make `validate_each_pass` unconditional, or config-gated defaulting to on. Add
   `cargo test --locked --release --all-targets` to the verification list.

**P1 — same cycle**
6. F-14: adopt an external oracle for the differential tests, and make the `EXPLAIN LOGICAL`
   tests real golden comparisons that include `ColId`s, `refs=`, `est_rows` and join order.
7. F-04: mint fresh `ColId`s for outer columns projected inside subqueries.
8. F-08: expression-depth limit with a clean `Error::SqlPlan`.
9. F-10 / F-11: either implement subqueries in `ON` and correlated refs through nested derived
   tables, or correct the plan to state them as deferred.

**P2 — follow-up**
10. F-09 dead-`ORDER BY` removal through `Project`; F-13 join cardinality (needs NDV stats —
    reasonable to defer, but stop printing misleading `est_rows` without a caveat);
    F-12, F-15..F-19; and a decision on F-20 (pre-existing data-loss-shaped behaviour that is
    worth fixing regardless of phase).

## 10. Review coverage and remaining uncertainties

### What was reviewed, and how

| Area | Depth | Method |
| :--- | :--- | :--- |
| `src/sql/binder.rs`, `expr.rs`, `views.rs` | **Full** | Dedicated reviewer (`agents/01_binder_hir.md`, 564 lines) — 95-query SQLite differential, parent-commit baseline, line-level reading. Its two Critical/High findings (F-02, F-04) and its five Medium findings I reproduced myself. |
| `src/sql/opt/mod.rs` | Full | Lead, read in full |
| `src/sql/opt/rewrite.rs` | Partial code + heavy behavioural | Lead: pushdown entry + `Join` arm, liveness, `UnionAll` pruning, dead-`TopK` rule, all `schemas`/`ref_counts`/`add_node` sites enumerated |
| `src/sql/ir/validate.rs` | Full | Lead, read in full |
| `src/sql/ir/mod.rs`, `ir/lower.rs` | Partial | Lead: types, `RelNode`, `resolve_col`, WHERE-subquery lowering, `compact`. Dedicated reviewer **still in flight at time of writing** |
| `src/sql/opt/decorrelate.rs` | Shallow code + heavy behavioural | Lead: driver + `unnest_apply` entry only |
| `src/sql/opt/stats.rs` | Targeted | Lead: cardinality + selectivity functions |
| `src/sql/opt/join_order.rs`, `access_path.rs` | Behavioural only | Lead: plan-shape and result verification |
| `src/sql/planner.rs`, `join.rs`, `executor.rs` | Behavioural only | Lead: ~300 queries end to end, plan-shape diffs vs parent, Rust-level stamp/panic probes |
| `tests/sql_optimizer_tests.rs` | Full | Lead: read helpers, golden tests, per-file unit-test census, grep-proven gaps |

Roughly 700 distinct SQL statements were executed against HEAD, of which ~400 were
machine-generated and compared against SQLite, plus ~40 plan-shape comparisons against a binary
built from `46ee3f2`, plus three Rust-level probes run through `cargo test`.

### Explicitly NOT verified

- **`src/sql/opt/decorrelate.rs` internals.** `push_dependent_join` (`:429-934`), the
  Neumann & Kemper pushdown through `Aggregate`/`Distinct`/`Join`/`UnionAll`/`Window`/`TopK`, the
  `LeftJoin(D, agg)` + `COALESCE(count,0)` empty-group construction, and `clone_domain_ref`'s
  SSA freshness were **not** read line by line. Depth-1 behaviour is correct across ~400 fuzzed
  queries including empty-group `COUNT(*)=0`, `HAVING`, NULL correlation keys, correlated `TopK`
  and multi-row `Single` errors — but F-03's mechanism lives in here and is unresolved.
- **DPccp specifics (R3.7).** I verified join ordering is input-order-independent, respects
  `Left`/`Semi`/`Anti` barriers, and puts the smaller estimated input on the right. I did **not**
  verify exact optimality for 3/4/10 relations, the `u16` bitmask bound, the ≤10 → >10 switch to
  greedy, or behaviour at 11+ relations.
- **R3.6 "zero leaf I/O at height ≥ 2"** — the `split_table_morsels`-based row-count estimate
  was not instrumented for page reads.
- **`src/sql/planner.rs` / `join.rs` / `executor.rs` line-level correctness.** All seven new
  `QueryNode` variants and all extended join kinds were exercised end to end and produce correct
  results, but the code was not read. Spill-free memory behaviour (hash joins, `ZSetDistinct`,
  CTE spools all fully materialize) is expected pre-Phase-4 and was not stress-tested.
- **F-07's `ref_counts` staleness** — inspected, not reproduced.
- **F-03's root cause** — evidence is conclusive, mechanism is not.
- **`cargo test --locked --release --all-targets`** — launched, still compiling when this report
  was written; results will land in `review/5035d3c/logs/cargo_test_release.log`.
- **Concurrency.** This commit changes no locking or storage code; the release concurrency suite
  was not re-run separately beyond the (incomplete) full release run.

### Baseline checks

| Check | Result |
| :--- | :--- |
| `cargo test --locked --all-targets` (debug) | **226 passed, 0 failed** (80 lib + 146 across 15 suites) — `logs/cargo_test_all_targets.log` |
| `cargo clippy --locked --all-targets` | 18 warnings, **none in any file this commit touches** — `logs/clippy.log` |
| `cargo fmt --all -- --check` | **Fails** repo-wide (pre-existing); 0 diffs in this commit's changed hunks — `logs/fmt.log` |
