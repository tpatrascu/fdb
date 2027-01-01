# Specification: SQL Language & Engine Requirements for Graph-Algorithm Workloads

**Status:** Implemented in phases G1–G7, except DBSP-7 (research). The text describes the implemented behavior. The [plan](../plans/graph/graph_plan.md) links the results of each phase.
**Target crate:** `fdb` (Rust 2024, `sqlparser 0.64` `PostgreSqlDialect`, `arrow-* 60`, no async runtime)
**Related documents:** [SQL.md](../docs/SQL.md), [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), [EXECUTION.md](../docs/EXECUTION.md), [DBSP_ZSETS.md](../docs/DBSP_ZSETS.md), [STORAGE_FORMAT.md](../docs/STORAGE_FORMAT.md), [ERRORS.md](../docs/ERRORS.md)

---

## 1. Purpose, Scope and Non-Goals

### 1.1 Purpose

`fdb` should run the relational queries that implement common and complex graph algorithms, such as traversal, shortest paths, connectivity, centrality, community detection, cohesion and similarity. Those queries should run correctly, deterministically, within bounded memory, and at a cost close to the algorithm's asymptotic work. This document specifies:

1. the **SQL language features** those queries need (§4–§7), and
2. the **engine features** (optimizer, executor, storage and DBSP) that make them efficient and safe (§8–§9).

Graphs are ordinary tables. A typical schema is:

```sql
CREATE TABLE nodes (id BIGINT PRIMARY KEY, label VARCHAR);
CREATE TABLE edges (src BIGINT NOT NULL, dst BIGINT NOT NULL, w DOUBLE NOT NULL DEFAULT 1.0);
CREATE INDEX edges_src ON edges (src, dst);
CREATE INDEX edges_dst ON edges (dst, src);
```

An undirected graph is a CTE such as `ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges)`.

### 1.2 Non-Goals

The following are explicitly **out of scope**:

| Out of scope | Notes |
| :--- | :--- |
| Graph data model | No `CREATE PROPERTY GRAPH`, vertex/edge tables as catalog objects, labels or property-graph metadata. |
| Graph query languages | No SQL/PGQ (`GRAPH_TABLE`, `MATCH`), GQL, Cypher, Gremlin or SPARQL, and no path-pattern syntax (`ANY SHORTEST`, `->`, quantified path patterns). |
| Graph-specific user-visible storage | No CSR/adjacency-list catalog objects or graph indexes. Engine-internal, transient structures such as hash tables, tries or sorted runs are in scope (§8). |
| Procedural languages | No PL/pgSQL, `DO` blocks, stored procedures, or loops in SQL text. Iteration is expressed with recursive CTEs (§4) or client-driven statement loops (§7). Compiled out-of-process native scalar functions (`LANGUAGE native`) are specified separately in [native_udfs.md](native_udfs.md). |
| Built-in graph algorithm functions | No `pagerank()`, `shortest_path()` or similar black-box table functions. Every algorithm is plain SQL. |
| Distributed execution | Single-process only. |

### 1.3 Compatibility Stance

- Syntax follows PostgreSQL wherever PostgreSQL has the feature. Keyed iterative recursion follows DuckDB's `USING KEY` (§4.4), with the deviations listed there.
- Per the repository policy, there is no backward compatibility for on-disk, memory or API formats. Any persisted change (array columns, §5.4; temporary-table catalog, §7.2) updates the **V1** definitions in place, and [STORAGE_FORMAT.md](../docs/STORAGE_FORMAT.md) must be updated in the same patch.
- When a public name is removed (for example the thread-local test hook `with_max_recursion_rounds`, replaced by settings in §7.1), add it to `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs`.

---

## 2. Baseline and Gaps Before This Work

This section records the state of the engine before phase G1. These features already existed and are the foundation of this spec:

| Area | Existing capability | Source |
| :--- | :--- | :--- |
| Recursive CTEs | One anchor and one linear, positive step. `UNION` (set, semi-naive with a spillable full-row `seen` spine) and `UNION ALL` (bag). Round limit of 10,000 (`DEFAULT_MAX_RECURSION_ROUNDS`). | [query.rs](../src/sql/binder/query.rs) `bind_recursive_cte`, [recursive.rs](../src/exec/pipeline/recursive.rs) |
| Recursive planning | `RelNode::RecursiveCte` / `RecursiveSelfRef`. Independent step inputs are captured once into spools (`captured_outer_spools`). | [planner.rs](../src/sql/planner.rs) `RelNode::RecursiveCte` lowering |
| Incremental recursion | `FixedPointOp` maintains linear `UNION` / `UNION ALL` recursive views. | [fixed_point.rs](../src/dbsp/ops/fixed_point.rs) |
| Relational core | Inner/left/semi/anti/mark joins, decorrelation (including correlated `LIMIT` turned into `ROW_NUMBER`), hash aggregation with exact float sums, windows, spilling for every pipeline breaker. | [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md), [EXECUTION.md](../docs/EXECUTION.md) |

Gaps that blocked or crippled graph algorithms:

| Gap | Effect on graph workloads |
| :--- | :--- |
| The step is re-planned as a **fresh nested pipeline every round**. Hash-join builds over captured inputs such as `edges` are rebuilt every round, and base-table indexes are unreachable from the step. | BFS/SSSP cost is `O(rounds × |E|)` instead of `O(|V| + |E|)`. A high-diameter graph is quadratic. |
| No aggregation, windows, outer joins, `DISTINCT`, subqueries or second self-reference on the feedback path. | No shortest-path relaxation, label propagation, PageRank, k-core, Brandes or convergence tests. |
| `UNION` dedups **full rows**, so `(v, level)` and `(v, dist)` are distinct per value. | BFS levels and distances enumerate `O(|V| × depth)` rows, or never terminate on cycles with weights. |
| No mutual or non-linear recursion. | No logarithmic-round transitive closure, no odd/even reachability, no multi-relation fixpoints. |
| No arrays, no `LATERAL`, no table functions, no `FULL JOIN`. | No paths, cycle detection, top-k neighbors per node, random walks or rank-diff convergence checks. |
| Minimal scalar library (`ABS` only for math). No `FILTER`, `ARG_MIN`/`ARG_MAX`, `BOOL_*`, `BIT_*`, `ARRAY_AGG`. | No damping, logarithms (Adamic–Adar), `SQRT` normalization (HITS), parent pointers or deterministic tie-breaks. |
| No temporary tables, `CREATE TABLE AS`, `TRUNCATE`, `UPDATE ... FROM`, `DELETE ... USING` or `SET`. | Client-driven iterative algorithms must write WAL-logged permanent tables and cannot update from joins. |
| Cyclic joins run as binary join trees only. | Triangle and 4-cycle queries blow up on skewed (power-law) graphs. |

---

## 3. Requirement Conventions

- Each requirement has an ID (`REC-n`, `TYP-n`, `FN-n`, `AGG-n`, `QRY-n`, `SES-n`, `ENG-n`, `DBSP-n`) and a priority:
  - **P0**: required to run the core workload (§10.1) at all or at acceptable asymptotic cost.
  - **P1**: required for the extended workload or for production robustness.
  - **P2**: desirable; implement when it is cheap or when a workload demands it.
- "Rejected" means a bind-time `Error::SqlPlan` naming the construct, unless stated otherwise.
- Every requirement must keep the existing invariants: 3-valued logic, `total_cmp` float order, exact `SqlNumber` comparisons, checked integer arithmetic, bounded memory with spilling, cancellation via `CancelToken`, and identical results from the scalar and vectorized evaluators.

---

## 4. Recursion and Iteration (Language)

Two recursion modes are specified. They differ in semantics, legality rules and execution strategy:

| | **Fixpoint mode (Mode F)** | **Iterative keyed mode (Mode I)** |
| :--- | :--- | :--- |
| Syntax | `WITH RECURSIVE r(cols) AS (...)` | `WITH RECURSIVE r(cols) USING KEY (kcols) AS (...)` |
| Semantics | Least fixpoint of a monotone (positive) program; set (`UNION`) or bag (`UNION ALL`) | Operational: repeated keyed upsert of the step result into a state table until the step yields no changed row |
| Step may contain | Positive relational algebra over the recursive relation(s) (§4.3) | Any query (aggregates, windows, outer joins, negation, subqueries, `LIMIT`, multiple self-references) |
| Evaluation | Semi-naive over deltas | Round-by-round over working table and state |
| Use for | Reachability, transitive closure, path enumeration, mutual recursion | Shortest paths, components, PageRank, k-core, label propagation, Brandes |
| Incremental views | Yes (`FixedPointOp`, §9) | Rejected with `Error::ViewNotIncremental` (P0) |

### 4.1 REC-1 (P0): Multi-Branch Recursive Bodies

A Mode F recursive CTE body is a chain of two or more branches joined by one set quantifier:

```sql
WITH RECURSIVE r(c1, ..., cn) AS (
    branch_1 UNION [ALL] branch_2 [UNION [ALL] branch_3 ...]
)
```

- A branch that references no member of its recursive group (§4.7) is an **anchor**. A branch that does is a **step**. At least one anchor and one step are required.
- Mixing `UNION` and `UNION ALL` in one body is rejected.
- The anchors fix the column types, using the existing anchor-type freezing and lossless step coercion rules (`is_lossless_recursive_coercion`). When anchors disagree, they unify with `unify_column_types`.
- Example: undirected reachability without a separate `ue` CTE:

```sql
WITH RECURSIVE reach(v) AS (
    SELECT CAST($1 AS BIGINT)
    UNION
    SELECT e.dst FROM reach r JOIN edges e ON e.src = r.v
    UNION
    SELECT e.src FROM reach r JOIN edges e ON e.dst = r.v
)
SELECT COUNT(*) FROM reach;
```

### 4.2 REC-2 (P0): Lift Feedback-Path Restrictions in Mode F

The current binder rejects many constructs that are monotone, or that do not touch the recursive relation. These rules replace the checks in `validate_recursive_step_*` ([query.rs](../src/sql/binder/query.rs)):

| Construct in a step | New rule |
| :--- | :--- |
| `[NOT] EXISTS`, `[NOT] IN`, scalar subqueries whose body references **no** recursive-group member | Allowed anywhere in the step, including on the feedback path. They are lower-stratum relations. |
| Same subqueries referencing a group member | Rejected in Mode F (non-monotone or non-linear). Allowed in Mode I. |
| `LEFT JOIN` with the self-reference on the **preserved** side | Allowed. Unmatched-ness depends only on the non-recursive side, so the step stays linear. |
| `LEFT JOIN` with the self-reference on the null-supplying side, `RIGHT`/`FULL` joins touching self | Rejected in Mode F. |
| `LATERAL` derived table whose outer input contains the self-reference and whose body does not reference it | Allowed (per-row function of the recursive row, so linear). This includes `LATERAL (... ORDER BY ... LIMIT k)`. The linearity check runs on HIR before decorrelation turns the `LIMIT` into a window. |
| `SELECT DISTINCT` on the feedback path | Allowed under `UNION` (no-op on set semantics). Rejected under `UNION ALL`. |
| Aggregation, `GROUP BY`, windows over the self-reference | Rejected in Mode F. The error message suggests `USING KEY`. |
| Correlated outer references from the CTE body to an enclosing query | Allowed in both modes (REC-8). |
| A nested recursive CTE | Allowed if it does not read a member of the enclosing group. Reading the enclosing recursion needs Mode I (REC-8). |

### 4.3 Mode F Semantics (Normative)

For a recursive group `G = {R_1..R_m}` with anchor branches `A_j` and step branches `S_k`:

- **`UNION` (set):** `R^0 = dedup(⋃ A)`. Each round evaluates every step with the semi-naive delta rule (§8.5) and adds the new tuples not yet present. The group terminates when every member's delta is empty.
- **`UNION ALL` (bag):** Each round's output is the step applied to the previous round's output (current behavior). Only linear steps are allowed under `UNION ALL`. Non-linear bag recursion is rejected because multiplicities are not well defined under the delta rule.
- The result is independent of `worker_threads`, spill decisions and batch boundaries (row order is unspecified without `ORDER BY`).

### 4.4 REC-3 (P0): Keyed Iterative Recursion (`USING KEY`, Mode I)

#### Syntax

```sql
WITH RECURSIVE name (c1, ..., cn) USING KEY (k1 [, ...]) AS (
    anchor_query
    UNION [ALL]
    step_query
)
```

- `USING KEY (...) KEEP UNCHANGED` is an opt-in for DuckDB's propagation rule: `W_{i+1} := R_i`, and iteration stops when `R_i` is empty. The state is still upserted with `C_i` only.
- `USING KEY` names one or more output columns. `UNION` and `UNION ALL` are accepted and are equivalent in Mode I.
- Inside `step_query`, the bare name `name` refers to the **working table** `W_i`. The qualified name `recurring.name` refers to the **state table** `S_i`. `recurring.name` is rejected outside the step of `name`.
- `sqlparser 0.64` has no `USING KEY` in `Cte` (see `ast::Cte` in the crate). The binder's token pre-pass (the mechanism already used for `EXPLAIN LOGICAL` and `CHECKPOINT` in `parse_and_bind`) strips `USING KEY (...)` between the CTE column list and `AS`, records it by CTE position, and parses the remainder. `recurring.name` parses as a two-part table name and is resolved by the binder.

#### Semantics (normative)

```text
A        := evaluate(anchor_query)                          -- must have unique keys
S_0      := A keyed by K
W_0      := A
for i = 0, 1, 2, ...:
    R_i  := evaluate(step_query) with name := W_i, recurring.name := S_i   -- consistent snapshot
    if R_i has two rows with equal keys: error (DuplicateRecursiveKey)
    C_i  := { r ∈ R_i | S_i has no row with key(r), or that row IS DISTINCT FROM r }
    if C_i is empty: stop
    S_{i+1} := S_i upserted with C_i                         -- replace by key, insert new keys
    W_{i+1} := C_i
result(name) := S_final
```

- Keys compare with `IS NOT DISTINCT FROM` semantics. `NULL` keys are allowed and form one key.
- **Deviation from DuckDB:** rows identical to the stored row are dropped from the working table (`C_i`, not `R_i`). Value-stabilizing algorithms then terminate naturally without an explicit change filter. `KEEP UNCHANGED` restores DuckDB's behavior.
- **Duplicate keys** in the anchor or in one round's step result fail with a new error variant `Error::DuplicateRecursiveKey { cte, round }` instead of picking an arbitrary winner. Users aggregate with `GROUP BY` on the key.
- Rows are never deleted from `S`. Algorithms that remove vertices carry a state column (for example `alive BOOLEAN`, see the k-core example in §10.1).
- The step may reference `name` and `recurring.name` any number of times, including inside subqueries, `LATERAL`, and both sides of joins. It must reference at least one of them.
- The step may use every query feature: aggregates, windows, `DISTINCT`, outer joins, set operations, subqueries, `ORDER BY ... LIMIT`.
- The output type and nullability rules match Mode F (anchor freezing). Key columns are `NOT NULL` in the output only if they are non-nullable in both anchor and step.
- A Mode I CTE cannot be part of a mutual recursion group (REC-7). It may reference earlier CTEs, including other completed Mode I CTEs (lower strata).

#### Example (single-source shortest paths, Bellman–Ford with early stop)

```sql
WITH RECURSIVE dist(v, d, parent) USING KEY (v) AS (
    SELECT CAST($1 AS BIGINT), CAST(0.0 AS DOUBLE), CAST(NULL AS BIGINT)
    UNION
    SELECT c.v, c.d, c.parent
    FROM (
        SELECT e.dst AS v,
               MIN(f.d + e.w)              AS d,
               ARG_MIN(f.v, f.d + e.w)     AS parent
        FROM dist f JOIN edges e ON e.src = f.v
        GROUP BY e.dst
    ) c
    LEFT JOIN recurring.dist r ON r.v = c.v
    WHERE r.v IS NULL OR c.d < r.d
)
SELECT v, d, parent FROM dist;
```

The working table holds only vertices whose distance improved, so each round relaxes only the edges leaving the improved set.

### 4.5 REC-4 (P0): Recursion Limits and Settings

- Replace the thread-local `TEST_MAX_RECURSION_ROUNDS` with session settings (SES-1) and `ExecutionConfig` defaults:

| Setting | Default | Meaning |
| :--- | :--- | :--- |
| `max_recursion_rounds` | `10000` | Maximum non-empty rounds per recursive evaluation (Mode F and I). `0` is rejected. |
| `max_recursion_rows` | `0` (unlimited) | Maximum cumulative rows produced by steps in one evaluation. This guards `UNION ALL` path explosion. |

- Exceeding the rows limit raises `Error::RecursionLimitExceeded` extended with a `kind: RecursionLimitKind { Rounds, Rows }` field. Update ERRORS.md and the DBSP terminal error mapping in [view.rs](../src/dbsp/view.rs).
- Limits are read at **execution** time, so prepared statements honor the session's current values.

### 4.6 REC-5: `CYCLE` (P1) and `SEARCH` (P2) Clauses

Standard SQL:1999 / PostgreSQL 14 syntax after the CTE body (intercepted by the token pre-pass, since `sqlparser 0.64` does not parse it):

```sql
WITH RECURSIVE p(v, depth) AS (
    SELECT CAST($1 AS BIGINT), 0
    UNION ALL
    SELECT e.dst, p.depth + 1 FROM p JOIN edges e ON e.src = p.v
) CYCLE v SET is_cycle USING path
SELECT path FROM p WHERE is_cycle;
```

- `CYCLE c SET flag [TO v DEFAULT d] USING path` appends `flag BOOLEAN` (or the type of `v`/`d`) and `path c_type[]`. Rows whose `c` already occurs in `path` are emitted with `flag = TRUE` and are not expanded further.
- `CYCLE a, b SET ...` (P2) compares the columns together. Its `path` is `VARCHAR[]` and holds the text of each row, such as `(1,2)`, because there is no array of rows (TYP-5).
- `SEARCH DEPTH FIRST BY c SET ord` appends `ord c_type[]` (the path). Several columns need a common type. `SEARCH BREADTH FIRST BY c SET ord` appends `ord BIGINT` (the depth, starting at 0). **Documented deviation:** PostgreSQL uses a ROW value for breadth-first order, which also orders the rows of one level by `c`. Here the query adds `c` to its `ORDER BY`.
- `SEARCH` goes before `CYCLE` when both are given.
- Both clauses are Mode F only and are rejected with `USING KEY`, mutual recursion and non-linear recursion.

### 4.7 REC-6 (P1): Non-Linear Recursion

- A Mode F step under `UNION` may reference group members **more than once**. Example: transitive closure by path doubling, which needs `O(log diameter)` rounds:

```sql
WITH RECURSIVE tc(a, b) AS (
    SELECT src, dst FROM edges
    UNION
    SELECT x.a, y.b FROM tc x JOIN tc y ON x.b = y.a
)
SELECT COUNT(*) FROM tc;
```

- Evaluation uses the semi-naive product rule (ENG-5). Non-linear `UNION ALL` is rejected (§4.3).

### 4.8 REC-7 (P1): Mutual Recursion

- Within one `WITH RECURSIVE` list, CTEs may reference CTEs defined **later** in the list. The binder builds the CTE dependency graph and computes its strongly connected components. Each component with a cycle (or a self-loop) is a **recursive group** and is evaluated as one simultaneous fixpoint (ENG-5).
- Every member of a group uses the same quantifier (`UNION` or `UNION ALL`). The group needs at least one anchor branch overall. A member body may consist only of steps.
- **Stratification:** a member may reference a CTE from a lower group under negation, aggregation or subqueries. Any such reference **to its own group** is rejected in Mode F.
- Example: odd/even reachability (bipartiteness test):

```sql
WITH RECURSIVE
    ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
    even(v) AS (
        SELECT CAST($1 AS BIGINT)
        UNION
        SELECT u.b FROM odd o JOIN ue u ON u.a = o.v
    ),
    odd(v) AS (
        SELECT u.b FROM even x JOIN ue u ON u.a = x.v
    )
SELECT EXISTS (SELECT 1 FROM even JOIN odd ON even.v = odd.v) AS not_bipartite;
```

### 4.9 REC-8 (P2): Nested and Correlated Recursion

- A `WITH RECURSIVE` (Mode F or I) **inside** a Mode I step may read the outer working table and `recurring` table. It is re-evaluated to completion in each outer round. This enables Borůvka MST (per-round component merge) and coloring-based SCC (per-round backward BFS). A Mode F step may contain only a nested recursion that does not read the outer one.
- `LATERAL` and other subqueries may contain recursive CTEs of either mode that are correlated to an outer row, such as per-source BFS. Decorrelation prepends the correlation domain to every anchor, step, self-reference and `USING KEY` key, so the recursions of all distinct outer rows run as one. The recursion limits (REC-4) apply to that combined recursion.

### 4.10 REC-9 (P2): Early Termination Under an Outer `LIMIT`

For `SELECT ... FROM r LIMIT n [OFFSET m]` without `ORDER BY`, where `r` is a Mode F `UNION ALL` CTE used once, the driver stops after `m + n` result rows have been produced ("find any path / k paths"). Only column expressions may stand between `r` and the `LIMIT`. A `WHERE`, join or aggregate there prevents the early stop. `EXPLAIN` shows `stop_after`.

The [planner](planner.md) has extended this since: `UNION` and `USING KEY` can end early as well, and a `WHERE` may be in between. [SQL.md](../docs/SQL.md) describes what holds now.

---

## 5. Types and Expressions

### 5.1 TYP-1 (P0): Arrays (Query-Time)

- **Type:** `T[]` / `ARRAY` of any scalar `DataType` element, nested up to `MAX_LIST_DEPTH = 4` levels (`T[][]`). Representation: Arrow `List` with nullable elements.
- **Type-system impact:** `DataType` is `Copy` ([types.rs](../src/types.rs)). The list variant `DataType::List { elem: ScalarType, depth: NonZeroU8 }` keeps it so. The persisted encoding is a two-byte tag (list tag with the depth, then the element tag), described in STORAGE_FORMAT.md.
- **Literals and constructors:** `ARRAY[e1, ...]`, `ARRAY[]::BIGINT[]`, `'{1,2,3}'::BIGINT[]`, `CAST(x AS T[])`, and `ARRAY(SELECT ...)` (P1).
- **Semantics:**
  - Element type unification follows `unify_column_types`. Comparing arrays with different element types requires a cast to a common element type.
  - Ordering is lexicographic. Elements compare with `sql_compare` and `total_cmp`, `NULL` elements sort after non-`NULL` elements, and a strict prefix is smaller.
  - For `GROUP BY`, `DISTINCT`, `UNION`, hash joins and spine keys, element-wise equality uses `IS NOT DISTINCT FROM`. Hashing agrees with `SqlNumber` for numeric elements.
  - `=` and `<>` on arrays containing `NULL` elements follow PostgreSQL (arrays are compared element-wise with `NULL` treated as equal for ordering). Document any edge cases.
  - A per-value cap of `MAX_ARRAY_ELEMENTS = 1 << 24`, counted over all nesting levels, raises `Error::SqlExec`. All array memory is charged to the query memory account.
- Array columns cannot be index keys (rejected in `CREATE INDEX`).

### 5.2 TYP-2 (P0): Array Operators and Functions

| Construct | Semantics |
| :--- | :--- |
| `a || b`, `a || e`, `e || a` | Concatenate, append, prepend. `NULL` array yields `NULL`. Overloads the existing string `||` by type. |
| `array_append(a, e)`, `array_prepend(e, a)`, `array_cat(a, b)` | Function forms. |
| `a[i]` | 1-based subscript. Out of range yields `NULL`. |
| `a[i:j]` | Slice (P1). |
| `cardinality(a)`, `array_length(a, 1)` | Element count. `array_length` of an empty array is `NULL` (PostgreSQL). |
| `e = ANY (a)`, `e <> ALL (a)`, and other comparison operators with `ANY`/`ALL` | 3VL as in PostgreSQL. Vectorized kernel over `List` offsets. |
| `array_position(a, e)`, `array_contains(a, e)` | Search. `array_contains` is a convenience alias. |
| `a @> b`, `a <@ b`, `a && b` | Containment and overlap (P1). |
| `array_distinct(a)`, `array_sort(a)` | P2. Remove duplicates by `IS NOT DISTINCT FROM`, or sort in SQL total order with `NULL` last. |

### 5.3 TYP-3 (P0): Table Functions in `FROM`

The binder currently rejects table-valued functions in `reject_unsupported_table_modifiers`. Add:

| Function | Output | Notes |
| :--- | :--- | :--- |
| `generate_series(start, stop [, step])` | One column of the promoted integer type, or `TIMESTAMP` with an interval step | Inclusive bounds. A zero step is an error. Lowered to a new `RelNode::Series`, or to `Values` when it is constant and small. |
| `unnest(a1 [, a2 ...]) [WITH ORDINALITY]` | One column per array, zip-padded with `NULL`, plus an optional `ordinality BIGINT` | Usually used as `CROSS JOIN LATERAL unnest(p.path) WITH ORDINALITY AS u(v, pos)`. |

Both functions may take correlated arguments under `LATERAL` (QRY-1). Lowering to `Apply` + decorrelation must handle them like correlated `VALUES`.

### 5.4 TYP-4 (P1): Persisted Array Columns

- Array columns in `CREATE TABLE`, temporary tables (SES-2), `CREATE TABLE AS` and materialized views.
- PAX storage: a variable-length payload in a `ByteView` slot with overflow pages, holding an element-count header, a validity bitmap and the packed element values. The layout is described in STORAGE_FORMAT.md (V1 updated in place).
- WAL, CDC (`.clog`, `.vclog`), spill `.run` and spine codecs support `List` payloads. Spine **key** encoding of arrays must preserve order (element keys with the existing key encoding, an escaped separator and a terminator), because Mode F `UNION` over path rows uses a `FullRow` spine key (ENG-7).

### 5.5 TYP-5 (P2): ROW / Composite Values

`ROW(a, b)` and `(a, b)` are syntax for comparing several columns at once, not values of their own:

- **Allowed:** `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `IS [NOT] NULL`, `BETWEEN`, `[NOT] IN` over lists and subqueries, `op ANY|ALL` over subqueries, and as the key of `ARG_MIN` / `ARG_MAX`. `ARG_MIN` and `ARG_MAX` skip rows with a `NULL` in any key column.
- **Semantics:** 3VL as in PostgreSQL. The first pair of fields that is not equal decides an ordering comparison. The rows need the same number of fields.
- **Evaluation:** the binder expands comparisons into comparisons of the fields, and turns `ARG_*` keys into one order-preserving binary value.
- **Rejected:** any other use, such as `SELECT ROW(a, b)`, `ARRAY_AGG(ROW(a, b))`, `COUNT(DISTINCT ROW(a, b))` or a stored column. There is no composite `DataType` and no Arrow `StructArray` form. No workload in §10 needs one. Record values would need field access and `unnest` of records to be useful, and are left to a separate specification.

### 5.6 FN-1 (P0): Math Functions

`POWER`/`POW`, `SQRT`, `CBRT`, `EXP`, `LN`, `LOG(x)` (base 10), `LOG(b, x)`, `LOG10`, `LOG2`, `FLOOR`, `CEIL`/`CEILING`, `ROUND(x [, n])`, `TRUNC(x [, n])`, `SIGN`, `MOD(a, b)`, `PI()`, `DEGREES`, `RADIANS`.

- Float domain errors (such as `LN(0)`, `SQRT(-1)`) raise `Error::SqlExec`, consistent with the existing division-by-zero rule. Overflow follows IEEE-754.
- Integer arguments promote to `FLOAT64`, except `FLOOR`/`CEIL`/`ROUND`/`TRUNC`/`SIGN`/`MOD`, which preserve integer types.
- Scalar ([expr.rs](../src/sql/expr.rs)) and vectorized ([vec_expr](../src/exec/vec_expr/mod.rs)) implementations must match bit-for-bit. Use Rust `f64` methods, not platform `libm` variants, and document that `LN`/`EXP`/`POWER` results come from Rust `std`.

### 5.7 FN-2 (P0): `GREATEST` and `LEAST`

Variadic functions that use `CASE`/`COALESCE` type unification. Following PostgreSQL, `NULL` arguments are ignored, and the result is `NULL` only if all arguments are `NULL`.

### 5.8 FN-3 (P1): Deterministic Hashing and Randomness

| Function | Semantics |
| :--- | :--- |
| `hash64(e1 [, ...])` | Stable `UINT64` hash of the SQL values, identical across platforms, releases of this V1 format and evaluators. Numeric arguments hash through `SqlNumber`, so `hash64(3) = hash64(3.0)`. The algorithm is XXH3-64 with seed 0 and is part of the V1 contract. |
| `random()` | `FLOAT64` in `[0, 1)`. Non-deterministic unless seeded. |
| `setseed(x)` / setting `random_seed` | Seeds `random()` per statement. With a seed, the values depend only on `(seed, statement, row position in a deterministic plan)`. Because parallel plans are not row-position-deterministic, the docs must recommend `hash64(seed, key...)` for reproducible sampling. |

`random()` and `setseed` are rejected in materialized views (`ViewNotIncremental`). `hash64` is allowed.

### 5.9 FN-4 (P1): Bitwise Operators

Integer operators `&`, `|`, `#` (XOR, PostgreSQL), `~`, `<<`, `>>`, plus `bit_count(x)`. Shifts outside `[0, bit_width)` raise `Error::SqlExec`. `UINT64` is the natural bitset type for multi-source BFS (64 sources per word).

---

## 6. Aggregates, Windows and Query Features

### 6.1 AGG-1 (P0): Aggregate `FILTER (WHERE ...)`

`agg(...) FILTER (WHERE p)` for every aggregate, in grouped, ungrouped and window aggregates (window `FILTER` is P1). Only rows where `p` is `TRUE` contribute.

### 6.2 AGG-2 (P0): `ARG_MIN` / `ARG_MAX`

- `ARG_MIN(arg, key)` / `ARG_MAX(arg, key)`, with aliases `MIN_BY` / `MAX_BY`. The result is the `arg` of the row with the minimal (maximal) `key`.
- Rows with `NULL` `key` are ignored. If no row qualifies, the result is `NULL`.
- **Deterministic ties:** among rows with equal `key`, return the smallest `arg` in SQL total order, with `NULL` `arg` last. This makes parent pointers, MST edge choice and label propagation reproducible under any parallelism.
- Spill and partial aggregation: the partial state is `(best_key, best_arg)` with the same tie rule, so the merge is associative and commutative.

### 6.3 AGG-3: `ARRAY_AGG` (P0) and `STRING_AGG` (P1)

- `ARRAY_AGG([DISTINCT] e [ORDER BY ...])` returns `T[]`. An empty group yields `NULL`.
- `STRING_AGG(e, sep [ORDER BY ...])`. Rows with a `NULL` `e` or `sep` are ignored.
- Without `ORDER BY`, element order is unspecified. With `ORDER BY`, it is deterministic, and ties fall back to the value order of `e`, then of `sep`.

### 6.4 AGG-4 (P1): Boolean and Bitwise Aggregates

`BOOL_AND` / `EVERY`, `BOOL_OR`, `BIT_AND`, `BIT_OR`, `BIT_XOR`.

### 6.5 AGG-5 (P2): Statistical and Ordered-Set Aggregates

- `VAR_POP`, `VAR_SAMP` / `VARIANCE`, `STDDEV_POP` and `STDDEV_SAMP` / `STDDEV` keep exact sums of `x` and `x²`. A running mean (Welford, Chan) would depend on the order of merges and break the determinism contract (ENG-11). The sample forms return `NULL` for a single value.
- `MODE() WITHIN GROUP (ORDER BY e)` returns the most frequent value. Ties take the value that sorts first.
- The variances also work in views. `MODE` is batch-only (§9).

### 6.6 QRY-1 (P0): `LATERAL`

- `[CROSS] JOIN LATERAL (subquery) alias`, `LEFT JOIN LATERAL (...) ON TRUE`, and implicit lateral table functions (`unnest(t.arr)`).
- Lowering: `Apply(Inner | Left, outer, inner)`, decorrelated by [decorrelate.rs](../src/sql/opt/decorrelate.rs). The existing correlated `ORDER BY ... LIMIT` → `ROW_NUMBER() OVER (PARTITION BY D ...)` rewrite gives "top-k neighbors per vertex" for free.
- Remove the `LATERAL derived tables are not yet supported` rejection.

### 6.7 QRY-2 (P0): `FULL OUTER JOIN` and `RIGHT OUTER JOIN`

- `RIGHT` is normalized to `LEFT` by swapping inputs at bind time.
- `FULL` gets a new `JoinKind::Full`: hash join with a build-side matched bitmap and a final unmatched emission pass, spill-safe in Grace mode. `NestedLoopJoin` handles non-equi `FULL` joins.
- Rewrite rules: `Filter(Full)` becomes `Left`/`Right`/`Inner` when predicates reject nulls on one or both sides (extend `is_null_rejecting`).

### 6.8 QRY-3 (P1): `DISTINCT ON (...)`

`SELECT DISTINCT ON (k...) ... ORDER BY k..., tie...` lowers to `ROW_NUMBER() OVER (PARTITION BY k ORDER BY ...) = 1`. Requires the leading `ORDER BY` keys to match the `DISTINCT ON` keys in any order, as in PostgreSQL.

### 6.9 QRY-4 (P2): Convenience Join Syntax

`JOIN ... USING (cols)` and `NATURAL JOIN`, with PostgreSQL output-column merging rules. The merged column comes first in `SELECT *`. It is the left column, the right one for `RIGHT JOIN`, or `COALESCE(l.c, r.c)` for `FULL JOIN`.

### 6.10 QRY-5: Quantified Comparisons

- `e op ANY|ALL (array)`: P0 (part of TYP-2).
- `e op ANY|ALL (subquery)`: P2. Lowered to semi/anti/mark joins with 3VL. `e` may be a row (TYP-5).

### 6.11 QRY-6 (P2): Windows and Set Operations

- `NTILE`, `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE` and named windows (`WINDOW w AS (...)`, `OVER w`, `OVER (w ...)`).
- `INTERSECT ALL` and `EXCEPT ALL` return a row that occurs `m` times on the left and `n` times on the right `min(m, n)` or `max(m - n, 0)` times.

### 6.12 QRY-7 (P2): CTE Materialization Hints

Honor `AS [NOT] MATERIALIZED`, which `sqlparser` already parses into `Cte::materialized`. `NOT MATERIALIZED` copies a non-recursive CTE into each reference so predicates push into it, which helps parameterized neighborhood queries. A CTE with a volatile function still runs once. `MATERIALIZED` spools a CTE even if it has one reference and keeps outer predicates out of it.

---

## 7. Session, DDL and DML Support for Iterative Algorithms

Some algorithms are clearer or cheaper as a client-driven loop of statements over scratch tables: Louvain phases, multi-phase SCC, and convergence loops that decide in application code. These statements make such loops cheap and safe.

### 7.1 SES-1 (P0): Session Settings

- `SET [SESSION | LOCAL] name {= | TO} value`, `RESET name`, `RESET ALL`, `SHOW name`, `SHOW ALL`. `LOCAL` lasts until the end of the current explicit transaction.
- Rust API: `SqlSession::set_setting(&str, Value)`, `SqlSession::setting(&str)`.
- Settings: `max_recursion_rounds`, `max_recursion_rows` (REC-4), `recursive_lazy_build_threshold` (ENG-4), `multiway_join` (ENG-8), `random_seed` (FN-3), `worker_threads` (≤ `ExecutionConfig::worker_threads`), `statement_memory_limit_bytes` (≤ the database `memory_limit_bytes`).
- Unknown names and out-of-range values are rejected. Settings are not persisted and are allowed inside explicit transactions.
- Settings that affect planning (`multiway_join`) are recorded in `PreparedStatement` stamps. Execution-time settings are read at `execute_prepared`.

### 7.2 SES-2 (P0): Temporary Tables

```sql
CREATE {TEMP | TEMPORARY} TABLE [IF NOT EXISTS] name (column_defs)
    [ON COMMIT {PRESERVE ROWS | DELETE ROWS | DROP}];
CREATE {TEMP | TEMPORARY} TABLE [IF NOT EXISTS] name AS query [WITH [NO] DATA];
DROP TABLE [IF EXISTS] name;   -- resolves temp first
```

- **Visibility:** private to the creating `SqlSession`. A temp table shadows a permanent table or view with the same name for that session (PostgreSQL `pg_temp` first). `SHOW TABLES` lists it with `type = 'TEMPORARY TABLE'`.
- **Durability:** temp tables write no WAL and no CDC, are excluded from checkpoints and recovery, and are dropped when the session is dropped. Files live under the database's private spill directory. Leftovers from a crash are removed at `Database::open`.
- **Transactions:** DML on temp tables follows statement atomicity and `ROLLBACK` undo, like permanent tables. Temp DDL (`CREATE`/`DROP`/`TRUNCATE` of temp tables) is **allowed inside explicit transactions**, unlike permanent DDL. A temp table created inside a rolled-back transaction disappears.
- **Features:** `PRIMARY KEY`, `UNIQUE`, `CREATE INDEX`, `ON CONFLICT`, `RETURNING`, statistics for the optimizer, and arrays (TYP-4).
- **Restrictions:** temp tables cannot be referenced by materialized views (rejected), by CDC configuration or by replication slots.
- **Storage design:** a session-owned ephemeral PAX B+ tree file with its own buffer-pool budget charged to `memory_limit_bytes`, reusing the existing page, index and MVCC code with logging disabled. See ARCHITECTURE.md.

### 7.3 SES-3 (P0): `CREATE TABLE ... AS` (CTAS)

- `CREATE [TEMP] TABLE [IF NOT EXISTS] name [(col_aliases)] AS query [WITH [NO] DATA]`. Column types come from the query. Columns are nullable and have no constraints.
- Permanent CTAS is one WAL-logged bulk-insert transaction. It is still rejected inside explicit transactions, like other permanent DDL.
- `SELECT ... INTO [TEMP] name FROM ...` (P2) behaves like CTAS. It is allowed only in a top-level `SELECT`.

### 7.4 SES-4: `TRUNCATE` (P0 for temp tables, P1 for permanent tables)

`TRUNCATE [TABLE] name [, ...]`. On permanent tables with CDC capture or dependent views, `TRUNCATE` emits a full retraction delta, exactly like `DELETE FROM t`. Otherwise it reclaims pages without per-row work.

### 7.5 SES-5 (P0): `UPDATE ... FROM` and `DELETE ... USING`

```sql
UPDATE t [AS a] SET col = expr [, ...] FROM from_list [WHERE p] [RETURNING ...];
DELETE FROM t [AS a] USING from_list [WHERE p] [RETURNING ...];
```

- **Determinism:** if a target row matches more than one source row, `UPDATE ... FROM` raises `Error::SqlExec("UPDATE ... FROM matched a target row more than once")`. This deviates from PostgreSQL's arbitrary choice and matches SQL `MERGE`. `DELETE ... USING` deletes each matched row once.
- Halloween protection uses the existing collect-then-apply approach. Index maintenance, CDC and views behave as for plain `UPDATE`/`DELETE`.

### 7.6 SES-6 (P1): `ALTER TABLE ... RENAME TO`

Rename permanent and temp tables, to double-buffer rank vectors between iterations. Dependent materialized views block the rename. Prepared statements referencing the old name are invalidated.

### 7.7 SES-7 (P2): `MERGE`

```sql
MERGE INTO t [AS a] USING src ON cond
{ WHEN MATCHED [AND p] THEN { UPDATE SET ... | DELETE | DO NOTHING }
| WHEN NOT MATCHED [BY TARGET] [AND p] THEN { INSERT [(cols)] VALUES (...) | DO NOTHING }
| WHEN NOT MATCHED BY SOURCE [AND p] THEN { UPDATE SET ... | DELETE | DO NOTHING } } [...]
[RETURNING ...];
```

- Each joined row takes the first clause that applies to it. All rows are read before the first write.
- **Cardinality violation:** if two source rows would update or delete the same target row, the statement raises `Error::SqlExec` and changes nothing.
- **Restrictions:** conditions and values cannot contain subqueries (put them into `src`), and there is no `merge_action()`.

---

## 8. Engine Requirements (Optimizer and Executor)

### 8.1 ENG-1 (P0): Loop-Invariant Hoisting Across Recursion Rounds

**Problem.** [recursive.rs](../src/exec/pipeline/recursive.rs) runs `RuntimeState::new_nested(&desc.step_plan, ...)` every round. Every hash-join build, NLJ buffer, aggregate and sort over captured inputs is rebuilt per round, even though captured spools are immutable for the whole evaluation.

**Requirement.**

1. The planner classifies every step-plan pipeline breaker as **invariant** (its transitive inputs are only captured spools or constants) or **variant** (it depends on local spool 0, the working table or the state).
2. Invariant breakers are built **once per recursive evaluation**, in the outer runtime, before round 1. Examples are hash-join build sides, aggregates over invariant inputs such as `outdeg`, and sorted runs. They are shared read-only (`Arc`) by every round.
3. Join orientation in the step prefers **frontier = probe, invariant side = build**. The optimizer must not flip a join whose build side would become variant, unless the invariant side is estimated larger than `rounds_estimate × frontier_estimate`.
4. Spilled invariant hash tables keep their Grace partitions on disk across rounds. Each round partitions only the probe (frontier) side.
5. **Acceptance:** a test-only profile counter `recursive_invariant_builds` equals the number of invariant breakers (not × rounds). A BFS over a 100,000-vertex path graph performs `O(|V| + |E|)` total build and probe row operations, asserted with profile counters.

### 8.2 ENG-2 (P0): Keyed State Store and Keyed Lookup Join (Mode I)

- The state table `S` is a spillable **keyed store** with: bulk upsert of `C_i` with change detection (computing `C_i` from `R_i` in one probe pass), batch point lookup by full key, full scan, and `O(|C_i|)` per-round cost that is independent of `|S|`.
- In memory it is a hash table keyed by the encoded key. Under pressure it tiers into a `ColumnarSpine` with `SpineKeySpec` on the key columns, and Bloom filters for negative lookups.
- The planner recognizes equi-joins on the **full key** against `recurring.name` (inner, left, semi, anti, and `NOT EXISTS` / `IN` forms after decorrelation). It lowers them to a new `KeyedStateLookupJoin` that probes the store directly instead of building a hash table over `S` every round. Other uses of `recurring.name` scan a per-round snapshot. `EXPLAIN` flags such scans as `O(|S|)` per round.
- The working table is a spool (as today), so the step may scan it several times.
- Round boundaries are a consistency point. `S_i` is immutable while round `i` runs, and the upsert happens after the step finishes (double buffering or MVCC-style versioning in the store).

### 8.3 ENG-3 (P0): Low Per-Round Overhead

High-diameter graphs (road networks, chains) need thousands of rounds with tiny frontiers.

- Instantiate the step pipeline template once and **reset** it per round instead of rebuilding operator state, spools and runtime structures.
- When the frontier holds at most `target_batch_size` rows, run the round on the calling thread. Skip thread-pool fan-out and partitioned sinks.
- Fold the `UNION` anti-probe against `seen` (`anti_probe_frontier`) into the step's sink, so a round does not re-read the round spool.
- **Initial target** (calibrate in the first implementation phase, then enforce as a non-regression benchmark): the mean per-round overhead for a 1-row frontier is ≤ 20 µs with `worker_threads = 1`, and a 100,000-round path-graph BFS completes in under 5 s on the development machine.

### 8.4 ENG-4 (P1): Adaptive Frontier Expansion via Indexes

- Captured inputs that are base-table scans with a usable secondary index on the join key (for example `edges_src`) stay **table references bound to the statement's MVCC snapshot** instead of always being spooled.
- Per round, the step chooses between:
  - **index probe** (`IndexNestedLoopJoin` from the frontier), with cost proportional to `|frontier| × log |E| + matches`, and
  - **hoisted hash table** (ENG-1), with a one-time `O(|E|)` build plus cheap probes.
- The hash table is built **lazily**, the first time the rows that the index probes are expected to fetch exceed `θ × |E|` (default `θ = 0.05`, the setting `recursive_lazy_build_threshold`). The expected rows are the cumulative frontier times the average fanout `|E| / NDV(key)` (ENG-6), or the frontier alone without statistics. This is the relational analogue of direction-optimizing BFS: small or early frontiers use the index, and large frontiers use the hash table.
- The choice is driven by the **exact** frontier cardinality, which is known at each round boundary.

### 8.5 ENG-5 (P1): Semi-Naive Evaluation for Non-Linear and Mutual Recursion

- For a step with `k` references to group members, the planner generates `k` delta variants. Variant `j` uses `Δ` for reference `j`, `R_new` (including this round's delta) for references `< j`, and `R_old` for references `> j`. This is the standard product rule. Each variant is a separate step template that shares the invariant breakers (ENG-1).
- Each group member keeps `R_old` (a spillable spine, which doubles as the `UNION` `seen` structure, keyed by full row) and `Δ`. References to `R_old`/`R_new` inside a step are lowered to spine scans or to probes when they are equi-join keyed, using the same `KeyedStateLookupJoin` mechanism as ENG-2 but keyed by the join key.
- For mutual recursion, all members' delta steps run in the same round against a consistent snapshot of all members. Termination is when all deltas are empty.
- Logical IR: generalize `RelNode::RecursiveCte { base, step }` into a group node, `RecursiveGroup { members: Vec<RecMember> }`, where each member has its CTE ID, anchors, steps and mode (`Fixpoint` or `Keyed`). `RecursiveSelfRef` gains a `role: Working | State | Old | New | Delta` field. Update `validate.rs` (acyclicity is preserved because feedback edges are implicit), `split_recursive_group`, and `EXPLAIN LOGICAL`.

### 8.6 ENG-6 (P1): Cardinality Estimation for Recursive Relations

- Replace the "non-selective" treatment of `RecursiveCte` in the planner's estimates with:
  - **Mode F `UNION`:** `min(domain bound, anchor × Σ_{i ≤ d} fanout^i)`. The domain bound is the product of the NDVs of the source columns that feed each output column, using `opt/stats.rs`. `fanout` is the step's estimated output-per-input ratio, and `d` defaults to 8.
  - **Mode I:** the number of distinct keys, bounded by the NDV of the key source columns.
- Add **heavy-hitter / max-frequency statistics** for join keys, so skewed (power-law) degree distributions are visible to join ordering, the WCOJ decision (ENG-8) and the lazy-build heuristic (ENG-4).

### 8.7 ENG-7 (P0, with TYP-1): Vectorized and Out-of-Core Array Support

- Vectorized kernels over Arrow `List` for every TYP-2 operator and for `ARRAY_AGG`, using `arrow-*` compute kernels where they exist. Custom kernels need a justification and a test, as required by the existing vectorization rules.
- Order-preserving key encoding for arrays (§5.4), used by `ORDER BY`, `DISTINCT`, `GROUP BY`, the recursive `seen` spine and DBSP spines.
- Spill `.run` blocks, `SpoolBuffer` and Grace partitions carry `List` columns. Byte accounting (`logical_record_batch_bytes`) includes child arrays.

### 8.8 ENG-8 (P1): Worst-Case Optimal Multiway Join for Cyclic Queries

- **Detection:** during join ordering ([join_order.rs](../src/sql/opt/join_order.rs)), find cyclic equi-join cores, which are triangles, 4-cycles, cliques and other cyclic hypergraphs of three or more relations over shared variables.
- **Operator:** a vectorized `MultiwayJoin` implementing Generic Join over lazily built hash tries (a Free Join-style design). Attribute order comes from the cost model. Per-attribute intersections start from the smallest candidate set. Residual and ordering predicates (for example `a < b < c` on oriented edges) are pushed into the attribute loops.
- **Out of core:** when the inputs exceed the memory budget, HyperCube partitioning on up to three attributes splits them into disjoint cells. Partitioning on the first attribute alone would broadcast a whole input into every triangle partition.
- **Cost model:** choose WCOJ when the AGM bound (from NDVs and heavy-hitter statistics) multiplied by a constant is below the best binary plan's estimated intermediate size.
- **Acceptance:** the triangle-count query (§10.1, W9) on an RMAT graph uses `MultiwayJoin` in `EXPLAIN`, and its peak intermediate row count is ≤ 2 × the output plus the input sizes.

### 8.9 ENG-9 (P2): Sideways Information Passing

Build a Bloom filter (or a min/max range) over each round's frontier join keys and push it into the scan of the large invariant side when that side is not hoisted (for example in the first round, or under ENG-4 lazy build). Reuse the existing spine Bloom machinery.

### 8.10 ENG-10 (P1): Observability

- `EXPLAIN` shows the recursion mode, group members, delta variants, invariant breakers marked `[hoisted]`, `KeyedStateLookupJoin` nodes and `recurring` scans.
- `EXPLAIN ANALYZE` executes a query and annotates each pipeline with actual rows, time, spill bytes and memory peak. It rejects DML and DDL. Recursive nodes also report per-round frontier sizes (first, last, max, and a histogram summary), the number of rounds, the termination reason, and invariant build counts.
- `SqlBatchStream` exposes progress (rounds completed, current frontier rows) for long-running recursive queries.

### 8.11 ENG-11 (P0): Determinism Contract

For every query in the acceptance suite (§10), the result multiset is identical for `worker_threads ∈ {1, N}`, for any `target_batch_size`, and with or without forced spilling. This is guaranteed by:

- exact float `SUM`/`AVG` (existing), deterministic `ARG_MIN`/`ARG_MAX` ties (AGG-2), and ordered `ARRAY_AGG` when `ORDER BY` is given,
- Mode I duplicate-key errors (REC-3) and `UPDATE ... FROM` multi-match errors (SES-5),
- round-boundary snapshot consistency for `recurring` (ENG-2) and for mutual recursion (ENG-5).

Order-dependent constructs without total ordering (`LIMIT` without `ORDER BY`, `random()` without a seed) are exempt and documented.

### 8.12 ENG-12 (P0): Resource Governance

- All recursion state is spillable and charged to the statement's memory account: `seen` and `R_old` spines, the Mode I state store, per-round spools, hoisted invariant structures and delta variants.
- Spill disk usage is bounded by `ExecutionConfig::max_spill_bytes` (P1), which defaults to unlimited. Exceeding it raises `Error::SpillLimitExceeded` instead of filling the disk.
- Cancellation is checked at least once per batch and per round (existing). Recursive evaluations must release per-round memory before the next round starts (existing behavior, keep it).

---

## 9. Incremental View (DBSP) Requirements

| ID | Priority | Requirement |
| :--- | :--- | :--- |
| DBSP-1 | P0 | Mode I (`USING KEY`) recursive CTEs, temp tables, `random()` and `setseed` in a view definition are rejected with `Error::ViewNotIncremental`, with a specific message. |
| DBSP-2 | P1 | New deterministic scalar functions (FN-1, FN-2, FN-4, `hash64`), array operators (TYP-2), `FILTER`, `BOOL_AND`/`BOOL_OR`, `BIT_*` (count-based retraction for `BIT_OR`/`BIT_AND` per bit) and `GREATEST`/`LEAST` are supported in views. The variances and standard deviations (AGG-5) keep retractable exact sums and return the same bits as their queries. `MODE` is rejected with `Error::ViewNotIncremental`. |
| DBSP-3 | P1 | `ARG_MIN`/`ARG_MAX`, `ARRAY_AGG ... ORDER BY` and `STRING_AGG ... ORDER BY` in views: per-group ordered multiset state in a spine keyed by `(group, key, arg)` for exact retraction. |
| DBSP-4 | P1 | `FixedPointOp` supports multi-branch bodies (REC-1) and the lifted Mode F rules (REC-2): lower-stratum subqueries, preserved-side `LEFT JOIN` and self-outer `LATERAL`. |
| DBSP-5 | P1 | `FULL`/`RIGHT` joins and `LATERAL` in views, including table functions and correlated Mode F recursion (REC-8). |
| DBSP-6 | P2 | Non-linear and mutual recursion in `FixedPointOp`, extending the per-round candidate/discovered spine design to `k` delta variants and group members. |
| DBSP-7 | P2 (research) | Incremental maintenance of lattice recursion (`MIN`/`MAX`, for example SSSP and WCC as views) through a declarative form, with deletion handled by re-derivation of affected keys (DRed-style). Until then, such views are rejected (DBSP-1). |

---

## 10. Workloads and Acceptance

### 10.1 Core Workload (P0 Features Only)

Each workload is a SQL query file in the test suite. Its results are compared with a straightforward Rust reference implementation in test code (no new dependencies), on generated graphs: path, cycle, star, 2-D grid, complete graph `K_n`, disconnected union, Erdős–Rényi `G(n, p)`, and RMAT (power-law, with self-loops and duplicate edges).

| ID | Algorithm | Key features |
| :--- | :--- | :--- |
| W1 | BFS levels from a source / k-hop neighborhood | REC-3, ENG-1, ENG-2, ENG-3 |
| W2 | Reachability / single-source transitive closure (directed and undirected) | REC-1, Mode F, ENG-1 |
| W3 | SSSP with parent pointers (non-negative weights) | REC-3, AGG-2, ENG-2 |
| W4 | Weakly connected components (min-label propagation) | REC-3, ENG-1, ENG-2 |
| W5 | PageRank, fixed iteration cap plus L1 convergence, dangling mass | REC-3 (multiple self-references), FULL/LEFT joins, ENG-1 |
| W6 | Personalized PageRank / HITS | REC-3, FN-1 (`SQRT`) |
| W7 | k-core membership (peeling) | REC-3 (`recurring`, `alive` state), ENG-2 |
| W8 | DAG longest path / topological levels | REC-3 (`MAX` relaxation) |
| W9 | Triangle count and local clustering coefficient | Joins, FN-1 (`ENG-8` for performance, P1) |
| W10 | Simple paths with cycle avoidance between two vertices | TYP-1/2 (`<> ALL`, `||`), Mode F `UNION ALL`, REC-4 rows limit |
| W11 | Label propagation communities (fixed iterations) | REC-3, AGG-2 (`ARG_MAX` ties) |
| W12 | Brandes betweenness (single and multi-source) | REC-3 (two Mode I CTEs, lower strata), FN-1 |
| W13 | Jaccard and Adamic–Adar similarity, top-k per vertex | QRY-1 (`LATERAL ... LIMIT`), FN-1 (`LN`), AGG-1 |
| W14 | Random walks (uniform and weighted) | QRY-1, TYP-3 (`generate_series`), FN-3 (`hash64`), FN-1 (`LN` for Efraimidis–Spirakis) |
| W15 | Degree distribution, in/out degree in one pass | AGG-1 (`FILTER`), QRY-2 |
| W16 | Client-driven PageRank loop over temp tables | SES-1..5 |

Reference SQL for the less obvious workloads follows.

**W1: BFS levels.** Every frontier row has the same level, so `MIN(b.lvl) + 1` is exact.

```sql
WITH RECURSIVE bfs(v, lvl) USING KEY (v) AS (
    SELECT CAST($1 AS BIGINT), 0
    UNION
    SELECT e.dst, MIN(b.lvl) + 1
    FROM bfs b JOIN edges e ON e.src = b.v
    WHERE NOT EXISTS (SELECT 1 FROM recurring.bfs s WHERE s.v = e.dst)
    GROUP BY e.dst
)
SELECT v, lvl FROM bfs;
```

**W4: Weakly connected components.**

```sql
WITH RECURSIVE
    ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
    cc(v, label) USING KEY (v) AS (
        SELECT id, id FROM nodes
        UNION
        SELECT c.v, c.label
        FROM (SELECT u.b AS v, MIN(f.label) AS label
              FROM cc f JOIN ue u ON u.a = f.v
              GROUP BY u.b) c
        JOIN recurring.cc r ON r.v = c.v
        WHERE c.label < r.label
    )
SELECT label AS component, COUNT(*) AS size FROM cc GROUP BY label;
```

**W5: PageRank** (damping 0.85, at most 50 iterations, stop when the L1 change is ≤ 1e-9). Every row changes each round because `iter` changes, so the working table is the full rank vector.

```sql
WITH RECURSIVE
    params AS (SELECT CAST(COUNT(*) AS DOUBLE) AS n FROM nodes),
    outdeg AS (SELECT src AS v, COUNT(*) AS deg FROM edges GROUP BY src),
    pr(v, rank, delta, iter) USING KEY (v) AS (
        SELECT id, 1.0 / p.n, 1.0, 0 FROM nodes CROSS JOIN params p
        UNION
        SELECT s.v, s.new_rank, ABS(s.new_rank - s.old_rank), s.iter + 1
        FROM (
            SELECT cur.v, cur.rank AS old_rank, cur.iter,
                   (1 - 0.85) / p.n
                     + 0.85 * COALESCE(inc.s, 0.0)
                     + 0.85 * dang.mass / p.n AS new_rank
            FROM pr cur
            CROSS JOIN params p
            CROSS JOIN (SELECT COALESCE(SUM(x.rank), 0.0) AS mass
                        FROM pr x LEFT JOIN outdeg o ON o.v = x.v
                        WHERE o.v IS NULL) dang
            LEFT JOIN (SELECT e.dst AS v, SUM(x.rank / o.deg) AS s
                       FROM pr x
                       JOIN edges e ON e.src = x.v
                       JOIN outdeg o ON o.v = x.v
                       GROUP BY e.dst) inc ON inc.v = cur.v
            WHERE cur.iter < 50
              AND (SELECT SUM(delta) FROM pr) > 1e-9
        ) s
    )
SELECT v, rank FROM pr ORDER BY rank DESC, v LIMIT 20;
```

ENG-1 must hoist `params`, `outdeg` and the `edges ⋈ outdeg` build. The three references to `pr` scan the same working-table spool.

**W7: k-core membership.** Removed vertices notify their neighbors exactly once.

```sql
WITH RECURSIVE
    ue(a, b) AS (SELECT src, dst FROM edges WHERE src <> dst
                 UNION SELECT dst, src FROM edges WHERE src <> dst),
    deg AS (SELECT a AS v, COUNT(*) AS d FROM ue GROUP BY a),
    core(v, d, alive) USING KEY (v) AS (
        SELECT v, d, d >= $1 FROM deg
        UNION
        SELECT r.v, r.d - x.lost, r.d - x.lost >= $1
        FROM (SELECT u.b AS v, COUNT(*) AS lost
              FROM core w JOIN ue u ON u.a = w.v
              WHERE NOT w.alive
              GROUP BY u.b) x
        JOIN recurring.core r ON r.v = x.v
        WHERE r.alive
    )
SELECT v FROM core WHERE alive;
```

**W10: Simple paths** (cycle avoidance with arrays). It is bounded by a length parameter and by `max_recursion_rows`.

```sql
WITH RECURSIVE paths(last, path) AS (
    SELECT CAST($1 AS BIGINT), ARRAY[CAST($1 AS BIGINT)]
    UNION ALL
    SELECT e.dst, p.path || e.dst
    FROM paths p JOIN edges e ON e.src = p.last
    WHERE e.dst <> ALL (p.path) AND cardinality(p.path) <= $3
)
SELECT path FROM paths WHERE last = $2;
```

**W12: Brandes betweenness** from a single source `$1`, unweighted. The forward pass counts shortest paths, and the backward pass accumulates dependencies level by level.

```sql
WITH RECURSIVE
    sp(v, dist, sigma) USING KEY (v) AS (
        SELECT CAST($1 AS BIGINT), 0, CAST(1.0 AS DOUBLE)
        UNION
        SELECT e.dst, MIN(f.dist) + 1, SUM(f.sigma)
        FROM sp f JOIN edges e ON e.src = f.v
        WHERE NOT EXISTS (SELECT 1 FROM recurring.sp r WHERE r.v = e.dst)
        GROUP BY e.dst
    ),
    dep(v, delta, lvl) USING KEY (v) AS (
        SELECT v, CAST(0.0 AS DOUBLE), dist FROM sp
        WHERE dist = (SELECT MAX(dist) FROM sp)
        UNION
        SELECT a.v, COALESCE(c.s, 0.0), a.dist
        FROM sp a
        CROSS JOIN (SELECT MIN(lvl) AS lvl FROM dep) cur
        LEFT JOIN (SELECT pa.v, SUM(pa.sigma / pb.sigma * (1 + d.delta)) AS s
                   FROM dep d
                   JOIN sp pb ON pb.v = d.v
                   JOIN edges e ON e.dst = d.v
                   JOIN sp pa ON pa.v = e.src AND pa.dist = pb.dist - 1
                   GROUP BY pa.v) c ON c.v = a.v
        WHERE cur.lvl > 0 AND a.dist = cur.lvl - 1
    )
SELECT v, delta AS dependency FROM dep WHERE v <> $1;
```

The multi-source variant adds the source `s` to both keys and sums `delta` per `v` at the end.

**W13: Top-k Adamic–Adar neighbors per vertex.**

```sql
WITH ue(a, b) AS (SELECT src, dst FROM edges UNION SELECT dst, src FROM edges),
     deg AS (SELECT a AS v, COUNT(*) AS d FROM ue GROUP BY a)
SELECT n.id, t.v, t.score
FROM nodes n
CROSS JOIN LATERAL (
    SELECT y.a AS v, SUM(1.0 / LN(dz.d)) AS score
    FROM ue x
    JOIN ue y ON y.b = x.b AND y.a <> n.id
    JOIN deg dz ON dz.v = x.b AND dz.d > 1
    WHERE x.a = n.id
    GROUP BY y.a
    ORDER BY score DESC, y.a
    LIMIT 10
) t;
```

**W14: Reproducible uniform random walks** (100 walks of 20 steps from `$1`, seed `$2`).

```sql
WITH RECURSIVE walk(walk_id, step, v) AS (
    SELECT w, 0, CAST($1 AS BIGINT) FROM generate_series(1, 100) AS g(w)
    UNION ALL
    SELECT k.walk_id, k.step + 1, nxt.dst
    FROM walk k
    CROSS JOIN LATERAL (
        SELECT e.dst FROM edges e
        WHERE e.src = k.v
        ORDER BY hash64($2, k.walk_id, k.step, e.dst), e.dst
        LIMIT 1
    ) nxt
    WHERE k.step < 20
)
SELECT walk_id, ARRAY_AGG(v ORDER BY step) AS walk FROM walk GROUP BY walk_id;
```

**W16: Client-driven loop** (each statement prepared once, and the loop is driven by the application):

```sql
CREATE TEMP TABLE rank_cur AS SELECT id AS v, 1.0 / (SELECT COUNT(*) FROM nodes) AS r FROM nodes;
CREATE TEMP TABLE rank_next (v BIGINT PRIMARY KEY, r DOUBLE);
-- loop body:
TRUNCATE rank_next;
INSERT INTO rank_next SELECT ...;                       -- one PageRank step from rank_cur
SELECT SUM(ABS(n.r - c.r)) FROM rank_next n FULL JOIN rank_cur c ON c.v = n.v;  -- convergence
UPDATE rank_cur SET r = n.r FROM rank_next n WHERE n.v = rank_cur.v;
```

### 10.2 Extended Workload (P1/P2 Features)

| ID | Algorithm | Key features |
| :--- | :--- | :--- |
| X1 | All-pairs transitive closure by path doubling | REC-6, ENG-5 |
| X2 | Bipartiteness via odd/even mutual recursion | REC-7, ENG-5 |
| X3 | Cycle detection with `CYCLE` clause | REC-5, TYP-1 |
| X4 | SCC via forward/backward reachability (pairs, small graphs), and via coloring (nested recursion) | REC-6, REC-8 |
| X5 | Borůvka minimum spanning forest | REC-8, AGG-2 |
| X6 | Multi-source BFS with `UINT64` bitsets | FN-4, AGG-4 |
| X7 | 4-cycle and 4-clique counts | ENG-8 |
| X8 | Per-source BFS via `LATERAL` over a recursive CTE | REC-8, QRY-1 |
| X9 | Incremental reachability and degree views | DBSP-2, DBSP-4 |

### 10.3 Test Requirements

- **New suite** `tests/graph_sql_tests.rs`: W1–W16 and X1–X9 as they become available. Each case runs with `worker_threads ∈ {1, 4}`, a default memory limit, and a small `memory_limit_bytes` that forces spilling. Results must equal the reference implementation exactly (floats: equality for exact-sum aggregates, otherwise a documented tolerance for iterative float algorithms such as PageRank).
- **Feature suites:** each language feature gets binder, lowering and execution tests in the matching existing suite (for example `sql_optimizer_tests.rs` for decorrelation and recursion IR, and DBSP suites for DBSP-n). Every rejected construct gets a test that asserts the error message.
- **Scalar vs vectorized parity:** every new function is tested in both evaluators with `NULL`, boundary and NaN inputs.
- **Durability:** CTAS and persisted array columns survive reopen (verify after reopening the database). Temp tables are absent after a session drop, after reopen, and after a simulated crash, and their files are cleaned up.
- **Concurrency:** temp-table isolation across concurrent sessions, and a recursive query running concurrently with writers (snapshot consistency). Run `cargo test --locked --release --test concurrency_tests`.
- **Resource safety:** `max_recursion_rounds`, `max_recursion_rows`, `max_spill_bytes` and cancellation mid-round each have a test. Test graphs stay small (≤ 10⁵ edges) and use local-disk temp directories, not tmpfs or NFS.

### 10.4 Benchmark

A new `graph-bench` binary (`src/bin/graph-bench.rs`) generates RMAT and grid graphs under `TMPDIR` (default scale: 2¹⁶ vertices, 2²⁰ edges, configurable). It runs W1, W3, W4, W5, W7, W9 and W12 and reports wall time, rounds, rows per round, invariant builds, spill bytes and peak memory. It cleans up its directory and refuses scales whose estimated footprint exceeds half of the free memory or disk. Benchmark results are non-regression gates for ENG-1, ENG-3 and ENG-4.

---

## 11. Implementation Phases

| Phase | Contents | Exit criteria |
| :--- | :--- | :--- |
| **G1: Language basics** | FN-1, FN-2, AGG-1, AGG-2, QRY-2, SES-1, SES-3 (permanent), SES-4 (permanent), SES-5 | W9, W15 pass. Parity tests pass. Docs updated. |
| **G2: Iteration core** | REC-1, REC-2, REC-3, REC-4, ENG-1, ENG-2, ENG-3, ENG-11, ENG-12, DBSP-1 | W1–W8, W11, W12 pass. ENG-1 counters hold. Per-round overhead target met. |
| **G3: Arrays and lateral** | TYP-1, TYP-2, TYP-3, ENG-7, QRY-1, AGG-3 (`ARRAY_AGG`), FN-3 | W10, W13, W14 pass. |
| **G4: Session tables** | SES-2 (full), SES-3 (temp), SES-4 (temp), SES-6, TYP-4 | W16 passes. Durability and crash cleanup tests pass. |
| **G5: Advanced recursion** | REC-5 (`CYCLE`), REC-6, REC-7, ENG-4, ENG-5, ENG-6, ENG-10 | X1–X3 pass. `EXPLAIN ANALYZE` shows per-round statistics. Lazy-build heuristic is benchmarked. |
| **G6: Cyclic joins and bitsets** | ENG-8, FN-4, AGG-4, ENG-9 | W9 and X7 use `MultiwayJoin`. X6 passes. |
| **G7: Incremental and P2** | DBSP-2..6, REC-5 (`SEARCH`, multi-column `CYCLE`), REC-8, REC-9, TYP-2 (P2), TYP-5, AGG-5, QRY-3..7, SES-3 (`SELECT INTO`), SES-7 | X4, X5, X8, X9 pass. |

Every phase updates [SQL.md](../docs/SQL.md) (syntax, semantics, the §10 "Not Supported" table), [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md) (IR, rewrites, decorrelation), [EXECUTION.md](../docs/EXECUTION.md) (operators, recursion driver), [ERRORS.md](../docs/ERRORS.md) (new variants), [CONFIGURATION.md](../docs/CONFIGURATION.md) (settings), [DBSP_ZSETS.md](../docs/DBSP_ZSETS.md) where relevant, and [STORAGE_FORMAT.md](../docs/STORAGE_FORMAT.md) for persisted changes. Each phase must keep `cargo test --locked --all-targets`, `cargo clippy --locked --all-targets` and `cargo fmt --all -- --check` clean.

---

## 12. Resolved Questions

The [plan](../plans/graph/graph_plan.md#2-resolved-design-decisions-spec-12-open-questions) gives the reasons.

1. **Mode I working table.** Unchanged rows are dropped by default. `USING KEY (...) KEEP UNCHANGED` keeps them, as DuckDB does (REC-3).
2. **Duplicate keys in a Mode I round.** They raise an error. A declared merge rule, such as `USING KEY (v) MERGE MIN(d)`, remains an idea for DBSP-7.
3. **Temporary table storage.** Each session owns an ephemeral PAX file (SES-2).
4. **Array scope.** Arrays nest up to four levels (TYP-1).
5. **`hash64` algorithm.** XXH3-64 with seed 0 (FN-3).
6. **WCOJ trie source.** Lazily built hash tries only (ENG-8).
