# Lead reviewer — independent behavioural probing (not delegated)

Tooling built for this review (kept in `review/5035d3c/probes/`):

- `difftest.py` — differential oracle. Runs the *same* SQL against `fdb-sql` and
  against Python's bundled **SQLite 3.53.3**, normalises booleans and tolerates
  `fdb`'s PostgreSQL-style NULLS-LAST ordering, then compares results as
  multisets. This is an **external** oracle, unlike the repo's own
  `assert_opt_equiv`, which only compares `fdb`'s decorrelate-only plan against
  `fdb`'s fully-optimized plan (both share binder + lowering + decorrelation,
  so any bug in those three layers is invisible to it).
- `gen.py` / `gen2.py` — randomized query generators over a fixed 2-table schema
  (`schema2.sql`), ~80 queries per seed, 5 seeds run.
- `stamp_probes.rs` — Rust probe (temporarily copied into `tests/`, then removed)
  for prepared-statement invalidation stamps and `Single`/`Mark` join semantics.

Baseline for regression claims: parent commit `46ee3f2`, built in a separate
git worktree (`cargo build --locked --bin fdb-sql`).

## Confirmed by execution

| ID | Severity | Summary |
| :-- | :-- | :-- |
| L-01 | **Critical** | `pushdown_predicates` panics (index out of bounds) on `JOIN … ON <eq> AND <extra>` + any pushable `WHERE`, and on correlated non-equi `EXISTS` + any `WHERE` conjunct. Debug **and** release. Regression vs `46ee3f2`. |
| L-02 | **Critical** | Depth-≥2 correlated references are silently dropped / silently yield empty results (wrong answers, no error). |
| L-03 | High | `count(*)`-style queries over `UNION ALL` fail `validate()` in every debug/test build (`UnionAll … arity 0 != output arity 1`); they succeed in release, i.e. the validator and the pruner disagree. |
| L-04 | Medium | Stack overflow (process abort) on ~300 `AND` conjuncts; `46ee3f2` handled 400. Regression. |
| L-05 | Medium | Subqueries in `JOIN … ON` rejected although the plan lists `ON` as a supported correlated-reference site. |
| L-06 | Medium | Correlated outer reference inside a derived table nested in a subquery fails with `unknown table qualifier`. |

### L-01 — reachable panic in `pushdown_predicates`

`src/sql/opt/rewrite.rs:473-474`

```rust
let l_set: BTreeSet<ColId> = schemas[left.0 as usize].iter().copied().collect();
let r_set: BTreeSet<ColId> = schemas[right.0 as usize].iter().copied().collect();
```

`schemas` is computed **once** at `src/sql/opt/rewrite.rs:456`
(`graph.compute_output_schemas()?`) and then indexed by `NodeId` for the whole
pass — but the same pass *adds* nodes (`graph.add_node(RelNode::Filter …)` at
lines 521, 529, 629, 722, 730, 764, 799, 839, 869). As soon as a predicate is
pushed into a `Join`'s child, that child's `NodeId` is a node created *after*
`schemas` was snapshotted, and the next `Join` visit indexes `schemas`
out of bounds.

Minimal repro (both profiles):

```
SELECT a1.k FROM a1 JOIN b1 ON a1.g = b1.g AND b1.v > 100 WHERE a1.k < 5
-> thread 'main' panicked at src/sql/opt/rewrite.rs:473:49:
   index out of bounds: the len is 5 but the index is 5
```

Same panic for, among many others:

```
SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.v > a1.v) AND a1.k < 5
SELECT a1.k FROM a1 LEFT JOIN b1 ON a1.g = b1.g AND b1.v > 100 WHERE a1.k < 5
WITH c AS (SELECT k,g,v FROM a1) SELECT c1.k FROM c c1 JOIN c c2 ON c1.g=c2.g AND c2.v>10 WHERE c1.k<5
SELECT a1.g, max(a1.v) FROM a1 JOIN b1 ON a1.g=b1.g AND b1.v>100 WHERE a1.g=2 GROUP BY a1.g HAVING count(*)>1
```

Across 5 fuzz seeds (~400 generated queries) **every** `ON <eq> AND <extra>`
shape and **every** correlated non-equi `EXISTS` + `WHERE` shape panicked.
`46ee3f2` answers all of them correctly (`review/5035d3c/logs/probe01_rewrite_panic.log`).

Same stale-`schemas` pattern also at `rewrite.rs:652-653`, `:861`, and in
`prune_columns` at `:945`, `:1157` — latent instances of the same defect class.

### L-02 — depth-≥2 correlation silently wrong

Suspected contributing cause (NOT yet proven to be the whole mechanism — the
decorrelation and lowering reviewers own the final root cause): `src/sql/ir/lower.rs:561`
and `:627` compute `let corr = self.collect_outer_refs(inner_node, cur_cols);`, i.e.
`correlated_cols` is intersected against **only the immediately enclosing scope**
(`cur_cols`), so a grandparent-scope reference is never recorded on the inner
`Apply`. `validate()` does not catch the resulting out-of-scope reference because
`validate_scope_rec` propagates the *outer* `Apply`'s `correlated_cols` into the
whole inner subtree.

That alone does not explain everything: the repo's own
`tests/sql_optimizer_tests.rs:534-545` ("Nested 2-level correlated subquery")
*is* a depth-2 query, asserts a hard-coded result, and **passes** — I independently
confirmed its expected value `[1, 2]` against SQLite, so that shape is genuinely
correct. The defect therefore depends on shape, not merely on depth. Shapes
measured as wrong (all five of the variants I tried around that one tested shape,
plus the two originally found by fuzzing):

Wrong answers (SQLite is the oracle; `review/5035d3c/logs/probe02_depth2_correlation.log`):

```
SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE EXISTS (SELECT 1 FROM a1 a2 WHERE a2.k <> a1.k))
  fdb   : (0 rows)
  sqlite: 1,2,3,4,5,6,7,8

SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g
                                  AND EXISTS (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.v > a1.v))
  fdb   : (0 rows)
  sqlite: 1

SELECT a1.k, (SELECT count(*) FROM b1 WHERE b1.g IN (SELECT g FROM a1 a2 WHERE a2.k = a1.k)) FROM a1
  fdb   : every row -> 4        (correlation dropped: 4 == |b1|)
  sqlite: 1,1,2,2,1,0,1,1

SELECT a1.k, (SELECT count(*) FROM b1 WHERE EXISTS (SELECT 1 FROM a1 a2 WHERE a2.k = a1.k AND a2.g = b1.g)) FROM a1
  fdb   : every row -> 4
  sqlite: 1,1,2,2,1,0,1,1

SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE EXISTS
         (SELECT 1 FROM a1 a2 WHERE a2.k <> a1.k AND a2.g = b1.g))
  fdb: 0 rows / sqlite: all 8      (grandparent ref AND parent ref both present)

SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND EXISTS
         (SELECT 1 FROM a1 a2 WHERE a2.g = b1.g AND a2.v > a1.v))
  fdb: 0 rows / sqlite: 1

SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g AND EXISTS
         (SELECT 1 FROM a1 a2 WHERE a2.v > a1.v))
  fdb: 0 rows / sqlite: 1,2,4,5,8

SELECT a1.k, (SELECT count(*) FROM b1 WHERE b1.g IN
         (SELECT g FROM a1 a2 WHERE a2.k = a1.k AND a2.g = b1.g)) FROM a1
  fdb: every row -> 4 / sqlite: 1,1,2,2,1,0,1,1
```

7 of 7 depth-2 shapes I constructed are wrong; the 1 shape the suite tests is
right. Equality vs non-equality on the grandparent reference, and whether the
middle level is itself correlated, do **not** separate the working case from the
broken ones, so the mechanism is not simply "grandparent refs are dropped".

Depth-1 correlation (including non-equi, `IS NOT DISTINCT FROM`, scalar
aggregates, `COUNT(*)=0` empty groups, correlated `TopK`) is correct — ~400
fuzzed depth-1 queries matched the oracle.

### L-03 — `UnionAll` arity inconsistency after column pruning

`src/sql/opt/rewrite.rs:1147` guards `if keep.len() != output_cols.len() && !keep.is_empty()`.
When *nothing* is live above a `UnionAll` (the `count(*)` case), liveness
propagation at `:934-950` pushes an **empty** live set into every branch, the
branches prune to 0 columns, and the `!keep.is_empty()` guard then refuses to
shrink `output_cols` — leaving `output_cols.len() == 1` over 0-column children.
`validate()` (`src/sql/ir/validate.rs:85-98`) rejects it.

```
debug  : SELECT count(*) FROM (SELECT 1 UNION ALL SELECT 2) z
         -> Error: PlanGraph validation failed: UnionAll node n4 child n1 arity 0 != output arity 1
release: same query -> 2
```

Every debug/test build therefore rejects a basic SQL shape; release accepts an
internally inconsistent plan. Evidence: `review/5035d3c/logs/probe03_unionall_arity.log`.

### L-04 — stack overflow regression on long conjunction chains

```
n=300 ANDed conjuncts: HEAD -> fatal runtime error: stack overflow, aborting
                       46ee3f2 -> 0 rows
```
`review/5035d3c/logs/probe04_stack_overflow.log`. A separate, **pre-existing**
overflow (2000-term arithmetic expression) reproduces on `46ee3f2` too and is
out of scope for this commit.

## Verified-correct by probing (no finding)

- Prepared-statement invalidation stamps fire for CTE-spool plans, set-operation
  plans, index plans (`DROP INDEX`) and materialized views (`DROP`) — R4.4.
- `Single` join cardinality: correlated and uncorrelated scalar subqueries with
  >1 row both raise `scalar subquery produced more than one row`.
- `Mark` join 3-valued `IN` in `SELECT`/`CASE`/`NOT`; `EXISTS` in `SELECT`.
- `INTERSECT`/`EXCEPT` NULL semantics; `UNION` dedup incl. NULL;
  `INTERSECT ALL`/`EXCEPT ALL` cleanly rejected.
- Window frames: default `RANGE UNBOUNDED PRECEDING..CURRENT ROW` peer
  semantics, `ROWS n PRECEDING`, `PARTITION BY`, `LAG`/`LEAD`/`FIRST_VALUE`/
  `LAST_VALUE`/`RANK`/`DENSE_RANK`/`ROW_NUMBER`, aggregate-as-window.
- Safe constant folding: `WHERE 1/0 = 1 AND FALSE`, `CASE WHEN TRUE THEN 1 ELSE 1/0 END`,
  `SELECT a/0 FROM r WHERE FALSE` all avoid the division error.
- OLTP plan shapes are equal or better than `46ee3f2` for `PointGet`
  (`_row_id =`), PK `IndexScan`, secondary `IndexScan` (eq + range),
  `IndexNestedLoopJoin`, aggregate-over-`IndexScan` (redundant `Project` layers
  removed).
- DML, `ON CONFLICT … RETURNING`, `INSERT … SELECT`, `ALTER TABLE`,
  `BEGIN`/`ROLLBACK`/`COMMIT` all behave as on the parent.
- `src/sql/views.rs` rejects every unsupported HIR construct (CTE, set op,
  derived table, subquery, window, `HAVING`, `ORDER BY`/`LIMIT`) with a clear
  `Error::SqlPlan`; incremental `GROUP BY` view maintenance is correct across
  `INSERT`/`DELETE`.
- Set-op type promotion: `BIGINT ∪ DOUBLE` promotes; `BIGINT ∪ VARCHAR` and
  arity mismatch are rejected with clear messages.

## Pre-existing (present on `46ee3f2`; not introduced here)

- `SELECT a1.k FROM a1 JOIN a1 a2 …` → `ambiguous table qualifier 'a1'`.
- `ORDER BY <out-of-range ordinal>` silently ignored instead of erroring.
- Stack overflow on ~2000-term arithmetic expressions.
- DML `WHERE`/`SET` clauses reject subqueries (`UPDATE … SET v = v + (SELECT …)`).

## L-01 blast radius (measured)

`review/5035d3c/probes/panic_state_probe.rs` (run via a temporary `tests/` copy):
the panic unwinds out of `SqlSession::execute` cleanly — no poisoned locks, the
open transaction stays usable, `ROLLBACK` works and correctly discards the
uncommitted insert, and subsequent DML succeeds:

```
PROBE-H planning call outcome: PANICKED (unwound)
PROBE-I post-panic SELECT: Ok("[[Int64(4)]]")
PROBE-J post-panic ROLLBACK: true
PROBE-K post-rollback count: Ok("[[Int64(3)]]")
PROBE-L post-panic INSERT: true
```

So L-01 is an availability/correctness defect, not a corruption defect: an
embedder that does not `catch_unwind` loses the query (and `fdb-sql`, or any
`panic = "abort"` profile, loses the process). No data integrity impact observed.

## Additional confirmed findings from lead probing

| ID | Severity | Summary |
| :-- | :-- | :-- |
| L-07 | Medium | R3.5 "dead inner `ORDER BY` removal" almost never fires: the rule at `rewrite.rs:1403-1430` only looks at *direct* children of non-order-preserving operators, but lowering always inserts an output `Project` above the `TopK` whenever the `ORDER BY` key is not in the select list. `SELECT count(*) FROM (SELECT k FROM big ORDER BY g) z` keeps a full 3000-row `TopK` sort; `… ORDER BY k` (key in select list, no intervening `Project`) correctly drops it. |
| L-08 | Medium | Query acceptance is **profile-dependent**: `OptimizeConfig::validate_each_pass = cfg!(any(debug_assertions, test))` (`opt/mod.rs:27`). The same SQL errors in a debug build and answers in release (see L-03). Release builds also lose every validator safety net, so a malformed plan produces a wrong answer instead of an error. |
| L-09 | Low | Join cardinality model is `min(|L|,|R|)` for non-unique equi-keys (`opt/stats.rs:479-483`, no NDV statistics available). Measured: `big ⋈ mid` on a 50-group key estimates 300 rows, actual 18 000; the 3-way join estimates 10, actual 3 600. Join ordering therefore cannot distinguish selective from non-selective joins, and the `est_rows` printed by `EXPLAIN LOGICAL` is misleading. The `EXPLAIN LOGICAL` golden test asserts no numeric `est_rows` value, so this is untested. |
| L-10 | Low | `prepare_unoptimized` is a test-only hook on the public `SqlSession` surface (`src/sql/mod.rs:105`), undocumented as such and not `#[doc(hidden)]`. |

## Additional verified-correct areas (lead probing)

- `Empty` propagation: `WHERE FALSE` → `Empty`; unused CTEs eliminated entirely;
  ungrouped `Aggregate(Empty)` preserved (`count(*)` still returns `0`).
- `Distinct` elimination via `unique_keys`: `SELECT DISTINCT k FROM big` (PK) and
  `SELECT DISTINCT g FROM (SELECT g FROM big GROUP BY g)` both drop the `Distinct`.
- Join ordering is input-order-independent and respects the `Left` barrier
  (`big LEFT JOIN mid` stays `Left`, the `Inner` is reordered above it);
  build side is the smaller estimated input in every case observed.
- Non-equi / nested-loop join paths (`Semi`, `Anti`, `Single`, `Mark`, `Left`,
  `Inner` with `<>` residual) all match the SQLite oracle (10/10 queries).
- Window frames with multi-key `ORDER BY`, `DESC` keys, multi-column
  `PARTITION BY`, and `RANGE` peer groups all match the oracle under fdb's
  NULLS-LAST convention; `GROUPS` frames are cleanly rejected.
- Secondary/composite index access paths (`i_ab(a,b)` eq-prefix, range, `IS NULL`,
  `_row_id` point and range, `IN` list) produce correct results: 20/20 queries.
- `cargo clippy --locked --all-targets`: 18 warnings, **none** in any file touched
  by this commit (all in `src/page/`, `src/wal/`, `src/bin/`, two older tests).
- `cargo fmt --all -- --check` fails repo-wide, but both diffs inside a Phase-2
  file (`src/sql/executor.rs:828`, `:1183`) are in lines this commit did not
  touch, so the plan's "0 diffs in changed hunks" claim holds.
