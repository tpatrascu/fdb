# Implementation Plan: SQL Language & Engine Support for Graph-Algorithm Workloads

**Specification:** [specs/graph_reqs.md](../../specs/graph_reqs.md)  
**Status:** Implemented, except `DBSP-7` (research). Results: [G1](graph_G1_results.md), [G2](graph_G2_results.md), [G3](graph_G3_results.md), [G4](graph_G4_results.md), [G5](graph_G5_results.md), [G6](graph_G6_results.md), [G7](graph_G7_results.md)  
**Target crate:** `fdb` (Rust 2024, `sqlparser 0.64` `PostgreSqlDialect`, `arrow-* 60`, synchronous / no async runtime)  
**Scope:** Full end-to-end delivery of all 56 requirements (`REC-1..9`, `TYP-1..5`, `FN-1..4`, `AGG-1..5`, `QRY-1..7`, `SES-1..7`, `ENG-1..12`, `DBSP-1..7`), acceptance suite (`tests/graph_sql_tests.rs`, W1–W16 & X1–X9), benchmark binary (`src/bin/graph-bench.rs`), and lockstep documentation updates across seven phases (**G1–G7**).

---

## 1. Engineering Policy & Global Invariants

### 1.1 Backward Compatibility Policy
Per [AGENTS.md](../../AGENTS.md), `fdb` is in R&D and does **not** preserve backward compatibility for on-disk formats, in-memory formats, ABIs, or Rust/SQL APIs across iterations:
- All persisted layout changes (2-byte `DataType::List` tags in PAX/catalog/WAL/CDC/`.run`/`.spine`/DBSP checkpoints, packed `List` PAX payloads, `CdcDdlEvent::RenameTable`) update **V1** in place without format-version bumps, fallback decoders, or migration paths.
- Update [docs/STORAGE_FORMAT.md](../../docs/STORAGE_FORMAT.md) in the same commit as any persisted layout change.
- Whenever a public identifier is removed (e.g., `with_max_recursion_rounds`, `current_max_recursion_rounds`, `TEST_MAX_RECURSION_ROUNDS`), add it to `FORBIDDEN_IDENTIFIERS` in [tests/docs_tests.rs](../../tests/docs_tests.rs) and update every affected doc in the same patch.

### 1.2 Execution, Semantics & Resource Invariants
Every workstream across G1–G7 must uphold:
1. **Vectorized Arrow-first execution:** Use `arrow-* 60` compute kernels and zero-copy buffer sharing by default; use `Utf8View`/`BinaryView` (never `Utf8`/`Binary`). Any custom vectorized kernel requires an explicit justification and differential scalar-vs-vectorized tests (including `NULL`, boundary, and `NaN` inputs).
2. **Exact SQL semantics:** 3-valued logic, IEEE-754 `total_cmp` ordering, canonical `SqlNumber` cross-numeric equality/hashing, checked integer arithmetic (overflow raises `Error::SqlExec`), and exact float summation (`ExactFloatSum` / `RetractableFloatSum`).
3. **Bounded memory & spill discipline:** Every operator, state store, spine, hoisted hash table, session temp `BufferPool`, and nested `List` child array is charged to `MemoryManager` / `QueryMemoryAccount` and spills cleanly under pressure. No uncharged buffers or silent drops on sliced `ListArray`s.
4. **Cancellation & determinism (ENG-11):** Poll `CancelToken` at least once per batch and per recursion round; release per-round memory before starting the next round; guarantee identical result multisets across `worker_threads ∈ {1, N}`, any `target_batch_size`, and with or without forced spilling.
5. **Repo quality gates:** Every phase must leave `cargo test --locked --all-targets`, `cargo clippy --locked --all-targets`, `cargo fmt --all -- --check`, and `tests/docs_tests.rs` clean. Concurrency-touching phases also run `cargo test --locked --release --test concurrency_tests`.

---

## 2. Resolved Design Decisions (Spec §12 Open Questions)

All six open questions from [specs/graph_reqs.md §12](../../specs/graph_reqs.md#12-resolved-questions) are resolved and frozen for this plan:

| # | Question | Frozen Decision | Normative Consequences for Implementation |
| :--- | :--- | :--- | :--- |
| **D1** | Mode I (`USING KEY`) working table | **Drop unchanged rows by default (`W_{i+1} = C_i`), plus opt-in `USING KEY (...) KEEP UNCHANGED`** | Default: `C_i = { r ∈ R_i \| S_i has no key(r) or S_i[key(r)] IS DISTINCT FROM r }`, `W_{i+1} = C_i`, stop when `C_i` is empty. With `KEEP UNCHANGED`: `S_{i+1}` still upserts `C_i` (avoiding redundant writes), `W_{i+1} = R_i` (all produced rows, DuckDB-style), and termination occurs when `R_i` is empty. Document both modes and the default deviation from DuckDB in `docs/SQL.md`. |
| **D2** | Duplicate keys in a Mode I round | **Raise `Error::DuplicateRecursiveKey { cte, round }` only; defer `MERGE` lattice syntax to P2 / DBSP-7** | Anchor (`round = 0`) and each step round (`round >= 1`) fail immediately if two rows share the same key under `IS NOT DISTINCT FROM`. Keeps G2 deterministic and handles coupled payload columns (e.g., `(d, parent)` via `GROUP BY` + `ARG_MIN`). Declarative `MERGE` remains a future research hook for DBSP-7. |
| **D3** | Temporary table storage (`SES-2`) | **Session-owned ephemeral PAX B+ tree file (WAL disabled, lazily initialized)** | Lazily allocated on a session's first `CREATE TEMP TABLE` as `t_<session_id>_<seq>.pax` under `SpillManager`'s locked spill directory, backed by `BufferPool::new_ephemeral` (`wal: Option<Arc<WalManager>> = None`) with frame budget charged to `Database::memory_manager()`. Reuses `btree/`, `index/`, `page/` (including TYP-4 arrays), `mvcc/` undo, `INLJ`, and optimizer stats directly. |
| **D4** | Array scope (`TYP-1` / `TYP-4`) | **Bounded-depth nested arrays (`MAX_LIST_DEPTH = 4`), keeping `DataType: Copy`** | `DataType::List { elem: ScalarType, depth: NonZeroU8 }` (`1..=4`, `Copy`, `name()` remains `const fn -> &'static str` across 36 combinations). Persisted tag: 2 bytes (`10..=13` for depth `1..=4` + 1B `ScalarType`), keeping scalars 1 byte (`1..=9`). `Value::List { elem: ScalarType, depth: NonZeroU8, values: Vec<Value> }` is self-describing even when empty. `MAX_ARRAY_ELEMENTS = 1 << 24` bounds total nested elements across all depths per cell to prevent exponential blowup. |
| **D5** | `hash64` algorithm (`FN-3`) | **Pure-Rust XXH3-64 (seed `0`, zero new Cargo dependencies)** | Implement spec-exact XXH3-64 (xxHash v0.8.2) in a dedicated `src/exec/xxh3.rs` module (~220 LOC), verified against the official XXH3-64 reference test vectors. Inputs are canonical `SqlNumber`-normalized key bytes with argument-count & element framing so `hash64(3) = hash64(3.0)` and multi-arg tuples are domain-separated. Frozen in V1 contract. |
| **D6** | WCOJ (`MultiwayJoin`, `ENG-8`) trie source | **Lazily built hash tries only (Free Join-style)** | Built exclusively over MVCC-filtered vectorized Arrow inputs (works uniformly for base tables, filtered scans, and CTEs such as undirected `ue`; avoids secondary-index MVCC visibility mismatches). Out-of-core spilling uses HyperCube partitioning on up to three variables, because partitioning on the first one alone would broadcast a whole input into every triangle partition. |

---

## 3. Verified Codebase Landmines & Cross-Cutting Architecture Notes

Direct inspection of `src/` surfaced ten concrete constraints that shape the implementation across phases:

1. **`sqlparser 0.64` (`PostgreSqlDialect`) AST gaps requiring token preprocessing (`src/sql/binder/preprocess.rs`):**
   - `USING KEY (k1, ...) [KEEP UNCHANGED]` on CTEs (not in `ast::Cte`).
   - `CYCLE ... SET ... [TO ... DEFAULT ...] USING ...` and `SEARCH {DEPTH|BREADTH} FIRST BY ... SET ...` after CTE closing `)`.
   - **CTAS with untyped column aliases** (`CREATE [TEMP] TABLE t (c1, c2) AS SELECT ...`): `sqlparser`'s PostgreSQL `parse_create_table` requires a data type after every column name inside `(...)`. Strip untyped `(c1, c2)` before `[ON COMMIT ...] AS` in `preprocess.rs` and pass them into `bind_create_table`.
   - `bind_view_definition` (`src/sql/binder/catalog.rs:104-119`) currently calls `parse_single_statement` directly, bypassing `preprocess.rs`; route CTE preprocessing through a shared helper so view definitions containing `CYCLE`/`SEARCH` parse cleanly and `USING KEY` fails with `Error::ViewNotIncremental` rather than a syntax error.
2. **`sqlparser 0.64` non-obvious native AST variants:**
   - `FLOOR(x)` and `CEIL(x)` parse as `AstExpr::Floor` / `AstExpr::Ceil`, **not** `AstExpr::Function`.
   - Table functions parse into **three** distinct `ast::TableFactor` variants: `Table { args: Some(..) }` (`generate_series`), `UNNEST { .. }` (`UNNEST(...)`), and `Function { lateral: true, .. }` (`LATERAL unnest(...)` / `LATERAL generate_series(...)`).
   - Aggregate `ORDER BY` is stored in `FunctionArgumentList::clauses` (`FunctionArgumentClause::OrderBy`), `WITHIN GROUP` in `Function::within_group`, and `FILTER` in `Function::filter`.
3. **`recurring.name` qualifier stripping (`src/sql/types.rs:162-171`):** `normalize_object_name` currently discards schema qualifiers and returns only `name.0.last()`. `bind_table_factor_query` (`src/sql/binder/scope.rs:291`) MUST inspect `name.0.len() == 2` for `recurring.<cte>` *before* calling `normalize_object_name`.
4. **Catalog resolution bypass in DML/DDL (`src/sql/binder/`):** `RelationCatalog` (`src/sql/binder/catalog.rs:18`) is currently only threaded through `bind_query` / `BinderCtx`. Outer binders (`parse_and_bind`, `bind_statement`, `bind_insert`, `bind_update`, `bind_delete`, `bind_create_index`, `bind_alter_table`, `try_parse_custom_statement`) take `&Database` directly. Introducing a `SessionCatalog` wrapper in G1/G4 ensures `pg_temp`-first shadowing everywhere while letting `CREATE MATERIALIZED VIEW` and CDC DDL reject temp tables explicitly.
5. **7 exact `DataType as u8` / `from_u8` serialization sites:** Migrating `DataType` to a variable-width 1B (scalar) / 2B (`List`) wire encoding touches exactly: (1) `src/types.rs:285,298` (`ColumnDef`), (2) `src/cdc/codec.rs:375,482,739,1260` (including `decoded_columnar_block_bound`), (3) `src/exec/spill/run_file/descriptor.rs:116,143,161,204,251,280` + `bloom.rs:31-39`, (4) `src/exec/join_core.rs:78`, (5) `src/dbsp/ops/join.rs:132`, (6) `src/exec/keys.rs:221`, and (7) `src/dbsp/circuit/checkpoint.rs:245`.
6. **`List` recursive memory accounting gap (`src/exec/spill/memory.rs` & `run_file/`):** `add_array_memory_dedup` (`:1227`), `logical_array_bytes` (`:1576`), `retain_shared_batch_reservation` (`run_file/reader.rs:77`), and `spool_max_row_bytes` / `spill_gather_row_bytes` / `decoded_block_bound` do **not** currently recurse into `data.child_data()`. All must recurse through nested `List` children so memory admission cannot under-charge array payloads.
7. **`FULL OUTER JOIN` in Grace mode (`src/exec/pipeline/join/`):** `join/build.rs:328` drops NULL build keys (`part_ids[r] = u16::MAX`), and `join/grace.rs:727,977` skips `(Some(build), None)` build-only partitions. Both must be handled for `JoinKind::Full`, and `decorrelate.rs:838-997` must always push dependent domain `D` into **both** sides of a `Full` join (never `Side::Left` alone).
8. **Reusable Grace hash builds already exist (`src/exec/pipeline/join/build.rs:16-54`):** `GraceBuildReaderStorage::Reusable` (activated by `planned_probes = None`) already preserves spilled Grace build partitions on disk across arbitrary probe passes — directly unlocking ENG-1 spilled hoisting!
9. **`SpillManager` orphan allowlist & active disk accounting (`src/exec/spill/manager.rs:458-476`):** `is_spill_file_name` is an allowlist; temp PAX files must be registered as `t_<session_id>_<seq>.pax` there for crash cleanup. For `max_spill_bytes` (ENG-12), `SpillManager` currently tracks only a monotonic `total_bytes_spilled` counter and misses `IndexSpool` (`run_index.rs`); it needs a live `active_spill_bytes: AtomicU64` gauge decremented in `SpillFile::drop`.
10. **Phase reconciliation (`SES-4` & `REC-2`↔`QRY-1`):**
    - [specs/graph_reqs.md §11](../../specs/graph_reqs.md#11-implementation-phases) originally placed `SES-4 (temp)` in G1 and `SES-4 (permanent)` in G4 while `SES-2` (temp tables) is in G4. To avoid untestable dead code in G1, **G1** delivers `TRUNCATE` parsing/binding/planning + **permanent** `TRUNCATE` (unwatched atomic page-reclaim & watched transactional retraction), and **G4** wires the **temp** `TRUNCATE` branch alongside `SES-2`.
    - **G2** adds the `REC-2` feedback-path legality rules (including the HIR linearity hook for `LATERAL`), and **G3** enables `LATERAL` binding/decorrelation (`QRY-1`) and verifies `LATERAL` inside Mode F steps (W14).

---

## 4. Master Phase Roadmap & Dependency Graph

```mermaid
flowchart LR
    G1["G1: Language Basics,\nSettings & Multi-Table DML"] --> G2["G2: Recursion Core,\nMode I & Hoisting"]
    G1 --> G3["G3: Nested Arrays,\nTable Funcs, LATERAL, XXH3"]
    G2 --> G3
    G3 --> G4["G4: Ephemeral PAX Temp Tables,\nRename & Persisted Arrays"]
    G2 --> G5["G5: Advanced Recursion,\nAdaptive INLJ, Stats & EXPLAIN ANALYZE"]
    G3 --> G5
    G4 --> G5
    G5 --> G6["G6: WCOJ (Free Join),\nBitsets & SIP"]
    G4 --> G7["G7: DBSP Views\n& P2 Completeness"]
    G5 --> G7
    G6 --> G7
```

| Phase | Requirements | Primary Deliverables | Workloads Unlocked | Exit Gate |
| :--- | :--- | :--- | :--- | :--- |
| **G1** | `FN-1`, `FN-2`, `AGG-1`, `AGG-2`, `QRY-2`, `SES-1`, `SES-3` (perm), `SES-4` (perm + plumbing), `SES-5` | Math library, `GREATEST`/`LEAST`, `FILTER`, `ARG_MIN`/`ARG_MAX`, `RIGHT`/`FULL OUTER JOIN`, `SET`/`SHOW`/`RESET`, permanent CTAS & `TRUNCATE`, `UPDATE ... FROM`, `DELETE ... USING` | **W9** (binary plan), **W15** | Scalar/vec parity, `FULL` RAM+Grace+NLJ spill tests, W9/W15 pass, docs updated |
| **G2** | `REC-1`, `REC-2`, `REC-3` (incl. `KEEP UNCHANGED`), `REC-4`, `ENG-1`, `ENG-2`, `ENG-3`, `ENG-11`, `ENG-12` (P0 mem/cancel), `DBSP-1` | Multi-branch Mode F, lifted Mode F rules, Mode I (`USING KEY`, `recurring.name`, keyed spillable state store + `KeyedStateLookupJoin`), hoisted invariant breakers, low-overhead template reset + thin-frontier fast path, recursion settings, DBSP-1 rejections | **W1–W8**, **W11**, **W12** | W1–W8, W11, W12 exact oracle parity (`worker_threads ∈ {1,4}`, forced spill); `recursive_invariant_builds` gate; ≤ 20 µs/round & 100k-path BFS < 5 s; `with_max_recursion_rounds` removed + forbidden in `docs_tests.rs` |
| **G3** | `TYP-1` (depth ≤ 4), `TYP-2` (P0 + P1), `TYP-3`, `ENG-7`, `QRY-1`, `QRY-5` (array), `AGG-3` (`ARRAY_AGG` + `STRING_AGG`), `FN-3` (XXH3-64, `random`, `setseed`) | Bounded-depth `DataType::List(ScalarType, NonZeroU8)`, full array operators/kernels/key-codec/spill accounting, `generate_series` & `unnest`, `LATERAL` + `ApplyKind::Inner`, `ARRAY_AGG`/`STRING_AGG`, pure-Rust XXH3-64 `hash64` | **W10**, **W13**, **W14** | W10, W13, W14 pass; XXH3-64 reference vectors; recursive `List` memory/spill leak tests; depth-4 nesting & `MAX_ARRAY_ELEMENTS` cap tests |
| **G4** | `SES-2`, `SES-3` (temp), `SES-4` (temp), `SES-6`, `TYP-4`, `ENG-12` (`max_spill_bytes`) | WAL-disabled `BufferPool`, session ephemeral PAX file + `SessionCatalog` shadowing + `TempTxnJournal` (DML + DDL rollback + `ON COMMIT`), `ALTER TABLE RENAME TO`, PAX/WAL/CDC persisted nested arrays, live `max_spill_bytes` governance | **W16** | W16 passes; reopen durability for CTAS & persisted nested arrays; crash/drop cleanup of `t_*.pax`; `concurrency_tests` release pass; `SpillLimitExceeded` tests |
| **G5** | `REC-5` (`CYCLE`), `REC-6`, `REC-7`, `ENG-4`, `ENG-5`, `ENG-6`, `ENG-10`, `graph-bench` | `CYCLE` clause, `RelNode::RecursiveGroup` + semi-naive product rule (non-linear & mutual recursion), adaptive INLJ vs lazy-hoisted hash table, recursive cardinality + heavy-hitter/NDV stats, `EXPLAIN ANALYZE` + `SqlBatchStream` progress, `src/bin/graph-bench.rs` | **X1**, **X2**, **X3** | X1–X3 pass; `EXPLAIN ANALYZE` per-round telemetry; ENG-4 lazy-build heuristic benchmarked; `graph-bench` baseline recorded |
| **G6** | `ENG-8` (Free Join), `FN-4`, `AGG-4`, `ENG-9` | Cyclic core detection + vectorized out-of-core `MultiwayJoin` (lazily built hash tries), bitwise operators & `bit_count`, `BOOL_*` & `BIT_*` aggregates, frontier Bloom/min-max SIP | **X6**, **X7**, **W9** (WCOJ) | W9 & X7 plan `MultiwayJoin` with peak intermediate rows ≤ 2×(|out| + |in|); X6 passes; SIP counter verified |
| **G7** | `DBSP-2..6`, `DBSP-7` (research boundary), `REC-5` (`SEARCH`, multi-col `CYCLE`), `REC-8`, `REC-9`, `TYP-2` (P2), `TYP-5`, `AGG-5`, `QRY-3..7`, `SES-3` (`SELECT INTO`), `SES-7` (`MERGE`) | Incremental view support for new scalars/arrays/aggs/`FULL`/`LATERAL`/multi-branch/non-linear/mutual `FixedPointOp`; `ROW` in comparisons and `ARG_*` keys; nested & correlated recursion; `UNION ALL` early `LIMIT` stop; `DISTINCT ON`, `USING`/`NATURAL`, subquery `ANY`/`ALL`, `NTILE`/`PERCENT_RANK`/`CUME_DIST`/`NTH_VALUE`/named `WINDOW`/`INTERSECT|EXCEPT ALL`, `[NOT] MATERIALIZED`, `STDDEV`/`VAR`/`MODE`, `MERGE` | **X4**, **X5**, **X8**, **X9** | X4, X5, X8, X9 pass; view checkpoint/recovery tests pass; full regression & benchmark pass |

---

## 5. Detailed Phase Plans

---

### Phase G1: Language Basics, Session Settings & Multi-Table DML

**Requirements:** `FN-1`, `FN-2`, `AGG-1`, `AGG-2`, `QRY-2`, `SES-1`, `SES-3` (permanent), `SES-4` (permanent + statement plumbing), `SES-5`  
**Workloads Unlocked:** **W9** (binary join plan), **W15**

#### G1.1 Math Functions (`FN-1`) & `GREATEST` / `LEAST` (`FN-2`)
- **Files:** `src/sql/expr.rs`, `src/sql/binder/expr.rs`, `src/sql/binder/aggregate.rs`, `src/sql/binder/budget.rs`, `src/sql/types.rs`, `src/sql/opt/rewrite.rs`, `src/exec/vec_expr/{mod.rs, scalar.rs, tests/differential.rs}`
- **Design:**
  1. Extend `ScalarFunc` (`src/sql/expr.rs:91`) with: `Power`, `Sqrt`, `Cbrt`, `Exp`, `Ln`, `Log10`, `Log2`, `LogBase` (`LOG(b, x)`), `Floor`, `Ceil`, `Round` (1- or 2-arg), `Trunc` (1- or 2-arg), `Sign`, `Mod`, `Pi`, `Degrees`, `Radians`, `Greatest`, `Least`.
  2. **AST binding catches:**
     - Bind `AstExpr::Floor { expr, field }` and `AstExpr::Ceil { expr, field }` in BOTH `bind_hir_expr_node` (`binder/expr.rs:44`) and `bind_post_agg_expr_node` (`binder/aggregate.rs:442`), rejecting non-`None` `field` (date/time scale) cleanly. Also accept `CEILING(x)` via `AstExpr::Function`.
     - Map `POW`/`POWER` -> `Power`; `LOG(x)` (1 arg) -> `Log10`, `LOG(b, x)` (2 args) -> `LogBase`.
     - Update `check_ast_expr_budget` (`budget.rs:353`) and `push_ast_expr_children` (`query.rs:1661`) for `Floor`/`Ceil`.
  3. **Numeric typing & domain errors:**
     - Integer arguments promote to `Float64` for transcendental/root/angle functions (`Power`, `Sqrt`, `Cbrt`, `Exp`, `Ln`, `Log*`, `Degrees`, `Radians`).
     - `Floor`, `Ceil`, `Round`, `Trunc`, `Sign`, `Mod` preserve integer types (`Int32`, `Int64`, `UInt64`) when given integer inputs (for `Round(i, n)`/`Trunc(i, n)` with negative `n`, use checked power-of-10 integer rounding/truncation; for `Sign` on `UInt64`, return `0` or `1` as `UInt64`; for `Mod`, check div-by-zero and `i64::MIN % -1` -> `0`).
     - Float domain errors (`SQRT(x < 0)`, `LN(x <= 0)`, `LOG*(x <= 0)`, `LOG(b <= 0 | b == 1, x <= 0)`, `POW(neg, non_int_finite)`, `POW(0, neg)`) raise `Error::SqlExec` identically in scalar and vectorized evaluators; `NaN` propagates per IEEE-754 unless domain-invalid. Use Rust `std` `f64` methods directly so scalar and vectorized match bit-for-bit.
  4. **`GREATEST` / `LEAST` (`FN-2`):**
     - Require ≥ 1 argument; infer output type with `unify_branch_types` (`src/sql/types.rs:125`, same lossless rule as `CASE`/`COALESCE`).
     - Ignore `NULL` arguments; return `NULL` only when all arguments are `NULL`. Compare via `sql_compare` (`total_cmp` for floats, `SqlNumber` for cross-numeric).
     - In `opt/rewrite.rs:530` (`expr_is_null_when_all_null`), ensure `Greatest`/`Least` return `true` **only** when every argument satisfies `expr_is_null_when_all_null` (unlike strict unary/binary math functions where any single NULL makes the result NULL).
  5. **Vectorized kernels (`exec/vec_expr/scalar.rs`):**
     - Implement per-function vectorized evaluation over Arrow primitive arrays, validating domain conditions only on non-null active rows (`active_operands`) so filtered-out rows never trigger spurious domain errors.

#### G1.2 Aggregate `FILTER (WHERE ...)` (`AGG-1`) & `ARG_MIN` / `ARG_MAX` (`AGG-2`)
- **Files:** `src/sql/binder/{hir.rs, aggregate.rs, query.rs, window.rs}`, `src/sql/ir/{mod.rs, lower.rs, validate.rs}`, `src/sql/opt/{rewrite.rs, decorrelate.rs}`, `src/sql/planner.rs`, `src/exec/pipeline/agg/{mod.rs, acc.rs, partials.rs, hash_table.rs, sink.rs, spill.rs}`
- **Design:**
  1. **Centralize aggregate recognition:** Factor out `is_aggregate_func_name(name: &str) -> bool` shared by `try_bind_aggregate` (`aggregate.rs:862`) and `expr_contains_aggregate` (`query.rs:1752`), and ensure `expr_contains_aggregate` also inspects `f.filter`, `f.within_group`, and `list.clauses`.
  2. **Generalize aggregate IR:**
     - Add `AggKind::ArgMin` and `AggKind::ArgMax` (aliases `MIN_BY` / `MAX_BY`).
     - Extend `HirAggregate`, `BoundAggregate`, `MirAggExpr`, and `VecAggSpec` from `arg: Option<Expr>` to `args: Vec<Expr>` (0 args for `CountStar`, 1 arg for unary aggs, 2 args `[arg, key]` for `ArgMin`/`ArgMax`) plus `filter: Option<Expr>`.
     - Bind `f.filter` in `try_bind_aggregate` (must be boolean or castable/checked boolean; disallow nested aggregates and window functions inside `FILTER`).
     - Reject `FILTER` on windows cleanly until G7 (or support P1 window `FILTER` in `exec/pipeline/window/` right away if small — mark P1 window `FILTER` in G5/G7 if deferred, or wire in G1/G5).
     - **Optimizer guard:** In `opt/rewrite.rs:23-36` (`simplify_count`), skip `COUNT(non_null) -> COUNT(*)` when `filter.is_some()` OR preserve `filter` on `CountStar`! (Preserving `filter` on `CountStar` is actually valid and faster — `COUNT(*) FILTER (WHERE p)` counts rows where `p IS TRUE` without evaluating the non-null column.) In `opt/decorrelate.rs:700-801`, ensure `COUNT(*) FILTER (WHERE ...)` still wraps empty groups in `COALESCE(..., 0)`.
  3. **Executor (`exec/pipeline/agg/`):**
     - **`FILTER`:** Evaluate each agg's `filter` expression to a boolean mask (`into_bool_mask`: `TRUE` -> true, `FALSE`/`NULL` -> false) before updating that accumulator in both `consume_ordinary_chunk` (grouped & ungrouped) and `consume_distinct_batch`. Ungrouped query with 0 surviving rows returns `0` for `COUNT(*) FILTER` / `COUNT(x) FILTER` and `NULL` for others.
     - **`ARG_MIN(arg, key)` / `ARG_MAX(arg, key)`:**
       - `ColAggAcc::ArgMin { key: ExtremeCol, arg: ArgValueCol }` / `ArgMax { .. }`.
       - Skip rows where `key` is `NULL`.
       - Update condition: no current winner, OR `key < best_key` (`>` for `ArgMax`), OR (`key == best_key` under SQL total order AND `arg_tie_beats(new_arg, best_arg)` where non-`NULL` beats `NULL`, and non-`NULL` compares smallest-first via `sql_compare`/`total_cmp`).
       - Partial spill & parallel combine (`agg/partials.rs`): emit two partial columns `(best_key, best_arg)` (using a sentinel or key-nullability to distinguish empty groups from `NULL` winning `arg` when `key` is non-null!). Because the comparator is a strict total order on `(key, arg_null_last)`, merge is associative and commutative. Track variable-width `VarChar`/`VarBytes` `best_arg` bytes in `HashAggTable::payload_bytes`.

#### G1.3 `RIGHT OUTER JOIN` & `FULL OUTER JOIN` (`QRY-2`)
- **Files:** `src/sql/binder/{hir.rs, query.rs}`, `src/sql/ir/{mod.rs, lower.rs, validate.rs, inline.rs}`, `src/sql/opt/{decorrelate.rs, rewrite.rs, stats.rs, join_order.rs}`, `src/sql/planner.rs`, `src/exec/pipeline/join/{mod.rs, build.rs, probe.rs, grace.rs, nlj.rs}`
- **Design:**
  1. **`RIGHT [OUTER] JOIN`:** Normalize at bind time (`binder/query.rs:1020`) to `JoinKind::Left` by swapping left/right inputs while keeping `BoundRelation` column offsets & `SELECT *` output column order identical to SQL written order (or swap during `ir/lower.rs` so `SELECT *` stays left-to-right automatically with zero alias/offset bugs — **lowering-time swap in `ir/lower.rs:lower_from` + column-order projection** is strictly cleaner and preserves `SELECT *` column order!).
  2. **`FULL [OUTER] JOIN` (`JoinKind::Full`):**
     - **Binder & IR:** Mark both prior left relations and the right relation nullable in `binder/query.rs:1065` and `ir/lower.rs:358`. Add `JoinKind::Full` to `hir.rs`, `ir/mod.rs`, `validate.rs`, `inline.rs`. Mark `JoinKind::Full` as `DbspCompat::BatchOnly` in `opt/stats.rs:479` until DBSP-5 (G7).
     - **Optimizer:**
       - `opt/decorrelate.rs:838-997`: For `JoinKind::Full`, **always** push correlated domain `D` into BOTH sides (equating `dl IS NOT DISTINCT FROM dr`) — never `Side::Left` only.
       - `opt/rewrite.rs`: In `pushdown_predicates`, convert `Filter(Full(L, R))` to `Inner` if predicates reject nulls on both sides, to `Left(L, R)` if predicates reject nulls on `R` only, or to `Left(R, L)` (+ reordered `Project`) if predicates reject nulls on `L` only. Never push non-null-rejecting `WHERE` predicates or `ON` predicates into either child of `Full`.
       - In `eliminate_redundant`: `Full(Empty, R)` reduces to `Project(NULL_L, R)` and `Full(L, Empty)` reduces to `Project(L, NULL_R)` (never `Empty`!).
     - **Executor (`HashJoin` & `NestedLoopJoin`):**
       - Add `build_null_padded_right` in `join/mod.rs` (symmetric to `build_null_padded_left`).
       - **In-memory `HashJoinProbeOp`:** For `JoinKind::Full`, return `supports_parallel() == false` (serial probe avoids a cross-worker barrier before unmatched emission), keep a `matched_right: Vec<u64>` bitset sized to `right_row_count.div_ceil(64)` charged to memory, set bits on every matching `(left, right)` pair passing `residual_on`, and stream unmatched right rows (with NULL left columns) in byte-bounded chunks inside `flush_next()`.
       - **Grace spilled `HashJoin`:**
         - In `join/build.rs:328`, for `JoinKind::Full`, do **not** discard build rows with NULL join keys (`part_ids[r] == u16::MAX`); route them to a dedicated `unmatched_build_nulls` spill run (or partition-0-adjacent unmatched run) and emit them with NULL left columns during `flush_next`.
         - In `join/grace.rs:727,977`, handle `(Some(build_reader), None)` partitions by streaming every row of `build_reader` with NULL left columns.
         - In `InMemoryBuild`, `ChunkedSkew`, and `CrossFamilyFallback` Grace partition tasks, maintain a per-partition/per-chunk `matched_right` bitset and emit unmatched right rows at partition EOF.
       - **`NestedLoopJoinProbeOp` (`join/nlj.rs`):** For `JoinKind::Full`, force `supports_parallel() == false`, track `matched_right` across all probe batches (both `InMemory` and `Spilled`), and stream unmatched right rows in `flush_next()`.

#### G1.4 Session Settings (`SES-1`)
- **Files:** `src/sql/settings.rs` (new), `src/sql/mod.rs`, `src/sql/binder/{mod.rs, hir.rs}`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/exec/pipeline/mod.rs`
- **Design:**
  1. Create `SessionSettings` (`src/sql/settings.rs`) storing effective values plus a `local_overrides: Option<HashMap<SettingKey, SettingValue>>` stack active only inside explicit transactions (cleared automatically on `COMMIT` and `ROLLBACK`, including abort-on-error).
  2. Initial settings table (all validated for range against `Database` `ExecutionConfig`):
     - `max_recursion_rounds`: `usize` (default `10_000`, `0` rejected).
     - `max_recursion_rows`: `u64` (default `0` = unlimited).
     - `random_seed`: `Option<f64>` (default `None`, range `[-1.0, 1.0]` for PostgreSQL `setseed` compatibility, or arbitrary finite float/int — specify exact `[-1.0, 1.0]` + `RESET` -> `None`).
     - `worker_threads`: `usize` (default `db.exec_config().worker_threads`, must satisfy `1..=db.exec_config().worker_threads`).
     - `statement_memory_limit_bytes`: `usize` (default `db.exec_config().memory_limit_bytes`, must satisfy `MIN_STATEMENT_MEM..=db.exec_config().memory_limit_bytes`).
  3. Rust API on `SqlSession`: `set_setting(&mut self, name: &str, value: Value) -> Result<()>`, `setting(&self, name: &str) -> Result<Value>`.
  4. SQL binding (`binder/mod.rs`): Bind `AstStmt::Set(SingleAssignment)`, `AstStmt::Reset`, `AstStmt::ShowVariable` (`SHOW <name>` -> 1 row `(name, value)`, `SHOW ALL` -> sorted table `(name, value, description)`). Allowed inside explicit transactions (do NOT call `ensure_no_open_txn`). `SET LOCAL` outside an explicit transaction is a no-op (matching PostgreSQL, or warn/apply for statement only).
  5. Thread effective `SessionSettings` into `ExecContext` at `execute_prepared` / `execute_prepared_stream` time so prepared statements dynamically honor execution-time settings; add `plan_settings_stamp` field to `PreparedStatement` for future planner-affecting settings (e.g., ENG-4 `recursive_lazy_build_threshold`).

#### G1.5 Permanent `CREATE TABLE ... AS` (`SES-3`), Permanent `TRUNCATE` (`SES-4`), `UPDATE ... FROM` & `DELETE ... USING` (`SES-5`)
- **Files:** `src/sql/binder/{preprocess.rs, ddl.rs, dml.rs, hir.rs, mod.rs}`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/db/{catalog.rs, mod.rs}`, `src/wal/record.rs`
- **Design:**
  1. **CTAS (`SES-3`, permanent in G1; temp wired in G4):**
     - In `preprocess.rs`: detect `CREATE [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] <name> (col1, col2, ...) [ON COMMIT ...] AS <query>` where the paren list contains bare identifiers without types; strip the alias list and attach it to the parsed statement metadata.
     - In `binder/ddl.rs`: bind `ct.query` via `bind_query`, apply optional column aliases (arity & duplicate-name validation), derive nullable `ColumnDef`s without constraints (reject untyped `NULL`/param expressions lacking `CAST`), honor `with_data` (`WITH NO DATA` creates empty table). Reject `temporary == true` cleanly until G4 (`"temporary tables are not yet implemented"` -> replaced in G4).
     - Execution (`executor.rs` + `db/catalog.rs`): reject inside explicit transaction (permanent DDL). Materialize query rows first (or stream in batches under `MemoryManager`), then create table + bulk-insert rows in one WAL-logged transaction; on error before commit, roll back cleanly so no partial table remains. Honor `IF NOT EXISTS` (no-op without executing query if table already exists).
  2. **`TRUNCATE` (`SES-4`, permanent in G1; temp wired in G4):**
     - Bind `AstStmt::Truncate` (supporting comma-separated table list `TRUNCATE [TABLE] t1, t2`). Reject `RESTART IDENTITY`/`CASCADE` modifiers cleanly if unsupported.
     - Permanent execution (`db/catalog.rs`):
       - If watched (`self.cdc.recording_policy().includes(tid) || self.views.has_views_for_table(tid)`): run transactional full retraction (scan visible rows, delete all through normal commit path so CDC `.clog`, views, and event-time floors see exact `-1` deltas).
       - If unwatched: acquire `ddl_after_seeds()` + `catalog_persist_lock`, require `!self.txn_mgr.has_active_txns()`, collect old table & index pages, initialize fresh empty table & index roots, log atomically + reclaim old pages via `bp.free_pages_with_wal`, swap roots, reset `next_row_id = RowId(1)`, persist catalog.
  3. **`UPDATE ... FROM` & `DELETE ... USING` (`SES-5`):**
     - In `binder/dml.rs`:
       - Remove the `upd.from.is_some()` and `del.using.is_some()` rejections.
       - Lower `UPDATE t [AS a] SET ... FROM from_list [WHERE p] [RETURNING ...]` and `DELETE FROM t [AS a] USING from_list [WHERE p] [RETURNING ...]` by building a `BoundQuery` joining target `t` (carrying `_row_id` + all target columns) with `from_list` under `WHERE p`, projecting `(_row_id, target_cols..., new_assigned_exprs..., returning_exprs...)` (for `UPDATE`) or `(_row_id, target_cols..., returning_exprs...)` (for `DELETE`).
       - Lower that query through the full optimizer + `PipelinePlan` (so `FROM`/`USING` get hash joins, index scans, subqueries, CTEs, and spilling!).
     - In `executor.rs`:
       - Collect-then-apply Halloween protection (existing `ScanUpdate` / `ScanDelete` pattern).
       - **`UPDATE ... FROM` determinism (ENG-11):** track `seen_rids: HashSet<RowId>`; if the same target `_row_id` appears more than once in the collected join stream, abort the statement and raise `Error::SqlExec("UPDATE ... FROM matched a target row more than once")`.
       - **`DELETE ... USING`:** deduplicate matched `_row_id`s so each target row is deleted (and returned by `RETURNING`) exactly once.

#### G1 Verification & Doc Gates
- **Tests:**
  - Scalar-vs-vectorized parity suite in `src/exec/vec_expr/tests/differential.rs` covering every FN-1 math function & `GREATEST`/`LEAST` with `NULL`, negative/zero domain errors, `NaN`, `-0.0`, `i64::MIN`, `u64::MAX`.
  - `tests/sql_query_tests.rs` & `tests/sql_optimizer_tests.rs`: `FILTER`, `ARG_MIN`/`ARG_MAX` tie-breaking (parallel + spill), `RIGHT`/`FULL` join (RAM + Grace spill + NULL keys + build-only partitions + NLJ + decorrelation + filter-to-Left/Inner conversion), `SET`/`SHOW`/`RESET` (session + `LOCAL` rollback), permanent CTAS (including reopen durability), permanent `TRUNCATE` (watched CDC/view retraction + unwatched page reclaim + reopen), `UPDATE ... FROM` multi-match error + `DELETE ... USING` dedup + Halloween self-join.
  - Initialize `tests/graph_sql_tests.rs` with graph generators + Rust reference oracles + **W9** (binary plan) and **W15**.
- **Docs:** Update `docs/SQL.md` (§5, §6, §10 Not Supported), `docs/SQL_INTERNALS.md`, `docs/EXECUTION.md`, `docs/CONFIGURATION.md`, `docs/ERRORS.md`, `docs/RUST_API.md`.

---

### Phase G2: Recursion Core, Keyed Iteration & Loop-Invariant Execution

**Requirements:** `REC-1`, `REC-2`, `REC-3` (with `KEEP UNCHANGED`), `REC-4`, `ENG-1`, `ENG-2`, `ENG-3`, `ENG-11`, `ENG-12` (P0), `DBSP-1`  
**Workloads Unlocked:** **W1–W8**, **W11**, **W12**

#### G2.1 Token Pre-Pass & Binding for Mode F (`REC-1`, `REC-2`) and Mode I (`REC-3`)
- **Files:** `src/sql/binder/{preprocess.rs, query.rs, scope.rs, hir.rs}`, `src/error.rs`, `src/dbsp/view.rs`
- **Design:**
  1. **Token pre-pass (`preprocess.rs`):**
     - Implement a recursive-descent token scanner `preprocess_cte_extensions(tokens)` handling arbitrary nested `WITH [RECURSIVE]` blocks (tracking paren depth and CTE ordinal per `WITH` block).
     - Between a CTE's optional column alias list `(c1, ..., cn)` and `AS`, match `USING KEY (k1 [, ...]) [KEEP UNCHANGED]`, strip those tokens before handing to `sqlparser`, and record `CteKeySpec { key_cols: Vec<String>, keep_unchanged: bool }` keyed by `(with_id, cte_ordinal)`.
     - Call this pre-pass from both `parse_and_bind_tokens` and `bind_view_definition`.
  2. **Multi-branch Mode F (`REC-1`):**
     - Flatten a left-deep `UNION` / `UNION ALL` chain inside a recursive CTE body into `Vec<ast::SetExpr>`, rejecting mixed `UNION` and `UNION ALL`.
     - Partition branches into **anchor branches** (no reference to `cte_name`) and **step branches** (at least one reference). Require ≥ 1 anchor and ≥ 1 step.
     - Bind all anchors first; unify anchor column types with `unify_column_types`, freeze output types, check untyped NULLs/params, then bind each step branch checking lossless coercion (`is_lossless_recursive_coercion`).
  3. **Lifted Mode F legality (`REC-2`):**
     - Replace the overly strict checks in `validate_recursive_step_*` (`binder/query.rs:487-657`) and `ir/validate.rs:209-214`:
       - Allow `[NOT] EXISTS`, `[NOT] IN`, and scalar subqueries anywhere in a step whenever their body references **no** recursive member.
       - Allow `LEFT JOIN` when the self-reference is strictly on the **preserved (left)** side (reject right-side `LEFT JOIN` and `FULL` joins touching self).
       - Allow `LATERAL` derived tables whose outer input contains self and whose inner body does not reference self (checked on HIR *before* decorrelation rewrites `LIMIT` into a `Window` — fully exercised once QRY-1 lands in G3).
       - Allow `SELECT DISTINCT` on the feedback path under `UNION` (strip as no-op under set semantics); reject under `UNION ALL`.
       - Reject aggregation, `GROUP BY`, and windows over self in Mode F with an actionable error message suggesting `USING KEY`.
  4. **Mode I (`USING KEY`, `REC-3`):**
     - Validate `key_cols` exist in CTE output columns and are unique; reject `USING KEY` on non-recursive CTEs.
     - Support multi-branch bodies (`anchor_branches` + `step_branches`), treating `UNION` and `UNION ALL` identically.
     - **Expose `recurring.<name>`:** In `scope.rs:291`, inspect `name.0.len() == 2` with unquoted/case-insensitive `"recurring"` *before* `normalize_object_name`. Resolve `recurring.<name>` to `BoundSource::RecursiveState(cte_id)` (rejecting `recurring.<other>` outside the step of `<name>`). Bare `<name>` resolves to `BoundSource::RecursiveSelf(cte_id)` (the working table `W_i`).
     - Step may reference `<name>` and `recurring.<name>` any number of times (requiring ≥ 1 reference to either) and may use arbitrary SQL constructs (aggregates, windows, outer joins, subqueries, `DISTINCT`, `ORDER BY ... LIMIT`, set operations).
     - Key columns are `NOT NULL` in output only if non-nullable in both anchor and step.
  5. **Errors & Limits (`REC-4`):**
     - Add `Error::DuplicateRecursiveKey { cte: String, round: usize }` and `RecursionLimitKind { Rounds, Rows }` to `Error::RecursionLimitExceeded { cte, kind, count, limit }` (`src/error.rs`).
     - Update `ViewTerminalErrorKind::RecursionLimitExceeded` in `src/dbsp/view.rs:89-183`.
     - Remove `TEST_MAX_RECURSION_ROUNDS`, `current_max_recursion_rounds`, and `with_max_recursion_rounds` from `src/exec/pipeline/recursive.rs`, migrate all callers/tests to `SessionSettings` (`max_recursion_rounds`, `max_recursion_rows`) / `ExecutionConfig` defaults, and add `with_max_recursion_rounds` and `current_max_recursion_rounds` to `FORBIDDEN_IDENTIFIERS` in `tests/docs_tests.rs`.

#### G2.2 IR, Optimizer & DBSP-1 Updates
- **Files:** `src/sql/ir/{mod.rs, lower.rs, lower/work.rs, validate.rs, inline.rs}`, `src/sql/opt/{join_order.rs, rewrite.rs, stats.rs}`, `src/dbsp/circuit/validate.rs`
- **Design:**
  1. **IR extensions (`ir/mod.rs`):**
     - Add `RecursiveSelfRole { Working, State, Old, New, Delta }` to `RelNode::RecursiveSelfRef { cte_id, role, cols }` (G2 uses `Working` and `State`; G5 uses `Old`, `New`, `Delta`).
     - Extend `RelNode::RecursiveCte` with `mode: RecursiveMode` (`Fixpoint { distinct: bool }` | `Keyed { key_col_indices: Vec<usize>, keep_unchanged: bool }`). (G5 generalizes `RecursiveCte` into `RecursiveGroup` for mutual recursion.)
     - Generalize `PlanGraph::split_recursive_step` (`ir/mod.rs:1912-1985`, replaced by `split_recursive_group` in G5) so `self_leaves: Vec<(NodeId, RecursiveSelfRole)>` handles multiple self-references and both `Working` and `State` roles, while classifying every maximal non-self-dependent subtree into `captured_inputs`.
  2. **Invariance-aware join ordering (`opt/join_order.rs`, ENG-1.3):**
     - Compute `recursive_variant_nodes: HashSet<NodeId>` before `reorder_joins`.
     - Inside a recursive step's join hypergraph, annotate each DP subset with `is_variant: bool`.
     - In `combine_dp_entries`: when joining a variant subset `V` with an invariant subset `I`, orient **`V` as probe (left) and `I` as build (right)** and discount `I`'s build cost by `1.0 / rounds_estimate` (default `rounds_estimate = 16.0`), refusing to flip `I` to probe unless `I.est_rows > rounds_estimate * V.est_rows`. Also prefer grouping invariant relations together (`edges ⋈ outdeg` in W5!) into a single hoistable invariant build subtree.
  3. **DBSP-1 rejections:**
     - Mark `RecursiveMode::Keyed` as `DbspCompat::BatchOnly` in `opt/stats.rs` and reject with an explicit `Error::ViewNotIncremental` message in `dbsp/circuit/validate.rs`. (Temp table and `random()`/`setseed()` rejections hook into the same paths in G3/G4.)

#### G2.3 Loop-Invariant Breaker Hoisting (`ENG-1`)
- **Files:** `src/sql/planner.rs`, `src/exec/pipeline/{plan.rs, recursive.rs, join/build.rs}`
- **Design:**
  1. **Classification in `PhysicalLowerer` (`planner.rs:1440-1589`):**
     - Lower `step` into an isolated `step_plan`, then run a dependency pass over `step_plan.stages`: a stage is **invariant** iff its source and every referenced upstream spool/join/nlj/temporal producer transitively depend ONLY on `captured_outer_spools` (`1..=k`) or constants (`Values`/`Empty`) — never on local spool `0` (`Working`), the keyed state store (`State`), or another variant stage.
     - Partition `step_plan.stages` into `hoisted_stages` (topologically ordered invariant stages) and `round_stages` (variant stages).
     - Force `planned_probes = None` (`GraceBuildReaderStorage::Reusable`, already implemented in `join/build.rs:16-54`!) on every hoisted `HashJoinBuild`, so even spilled Grace partitions stay on disk across all recursion rounds.
     - Store `hoisted_plan: PipelinePlan` (run **once** in `execute_recursive_stage` before round 1 into a `HoistedState` holding `Arc<SpoolBuffer>`, `Arc<HashJoinState>`, `Arc<NestedLoopJoinState>`, `Arc<TemporalJoinState>`) and pass those handles read-only into each round's `RuntimeState`.
  2. **Instrumentation:** Increment `#[cfg(test)] crate::exec::profile::count("recursive_invariant_builds", 1)` once per hoisted breaker built before round 1 (plus `recursive_probe_rows` / `recursive_build_rows` counters so the 100k-vertex path-graph test verifies `O(|V| + |E|)` build + probe operations!).
  3. **`EXPLAIN` annotation:** Mark hoisted stages with `[hoisted]` in `PipelinePlan::fmt_explain`.

#### G2.4 Keyed State Store & `KeyedStateLookupJoin` (`ENG-2`)
- **Files:** `src/exec/pipeline/keyed_state.rs` (new), `src/exec/pipeline/{plan.rs, recursive.rs}`, `src/sql/planner.rs`, `src/exec/spill/spine/{probe.rs, snapshot.rs}`
- **Design:**
  1. **`KeyedStateStore` (`src/exec/pipeline/keyed_state.rs`):**
     - Stores full rows of schema `S` keyed by `key_cols: Vec<usize>` (`IS NOT DISTINCT FROM` equality using `OrderedPrefix` canonical key bytes, allowing `NULL` keys).
     - **Two-tier spillable architecture:**
       - **Hot RAM tier:** Open-addressed hash table mapping `encoded_key -> (batch_idx, row_idx)` over arena `ExecBatch`es (with `O(1)` in-place row replacement on update and `MemoryReservation` charged to `QueryMemoryAccount`).
       - **Spilled spine tier:** When RAM hits its budget share (`spill_trigger_bytes / 4` or global memory pressure), flush the hash table into an ephemeral `ColumnarSpine` with `SpineKeySpec::SortPrefix { prefix_cols: key_cols, append_row_tiebreaker: true }` and `BloomKeyExtractor::SortPrefix` (charged to `QueryMemoryAccount`). Subsequent upserts run a sorted-key batch probe (`reusable_prefix_cursor_with_account` — adding `query_account` support to `SpineSnapshot::reusable_prefix_cursor`!), emitting `(-1, old_row)` + `(+1, new_row)` only for genuinely changed rows `C_i`.
     - **Bulk upsert API (`upsert_round_with_diff`):**
       1. Deduplicate/check incoming `R_i` for duplicate keys within the batch/round -> on collision, return `Error::DuplicateRecursiveKey { cte, round }`.
       2. Probe `S_i` for every key in `R_i`:
          - Missing key -> include in `C_i` (insert).
          - Present key where `stored_row IS DISTINCT FROM incoming_row` -> include in `C_i` (replace).
          - Identical row -> omit from `C_i`.
       3. Apply `C_i` to produce `S_{i+1}` only **after** the entire step round finishes (guaranteeing `S_i` is an immutable, consistent snapshot throughout round `i`).
       4. Return `(C_i_spool, next_working_spool)` where `next_working_spool = C_i` by default, or `R_i` when `keep_unchanged == true`.
     - **Snapshot read APIs:**
       - `lookup_batch(encoded_keys) -> matched rows` (`O(|probe|)` in RAM; Bloom-filtered sorted-prefix batch lookup in spilled spine).
       - `scan_all() -> ExecBatch iterator` (for general `recurring.name` scans; `EXPLAIN` tags these `[recurring scan O(|S|)/round]`).
  2. **`KeyedStateLookupJoin` (`OpDesc::KeyedStateLookupJoin`):**
     - In `PhysicalLowerer::lower_join` (`planner.rs`): detect `Inner`, `Left`, `Semi`, or `Anti` equi-joins (including decorrelated `[NOT] EXISTS` / `IN`!) where one side is `RelNode::RecursiveSelfRef { role: State }` and the equi-join keys cover the **full** `USING KEY` column set (null-safe or non-null-safe with NULL rejection).
     - Lower directly to `OpDesc::KeyedStateLookupJoin` probing `KeyedStateStore` in `O(|probe|)` instead of scanning `S_i` and building a hash table every round! (Unlocks O(|frontier|) per round for W1 BFS, W3 SSSP, W4 WCC, W7 k-core, W12 Brandes!)

#### G2.5 Low Per-Round Overhead (`ENG-3`) & Resource Governance (`ENG-12` P0)
- **Files:** `src/exec/pipeline/{recursive.rs, plan.rs, scheduler/mod.rs, spool.rs}`
- **Design:**
  1. **Reusable step template (`StepRunner`):** Instantiate operator descriptors, compiled `VecExpr`s, and reusable `LocalState` scratch buffers **once** per recursive evaluation and `reset()` them per round instead of reconstructing `RuntimeState::new_nested` + `HashJoinState` vectors every round.
  2. **Reusable in-memory frontier buffer:** Introduce a lightweight `FrontierBuf` (in-memory `Vec<ExecBatch>` with `clear()`/`swap()` and zero `OnceLock`/`Mutex` overhead when unspilled, automatically promoting to `SpoolBuffer` if batches exceed memory threshold).
  3. **Fused Mode F `UNION` anti-probe sink (`FusedSeenFrontierSink`):** For Mode F `UNION`, fold deduplication + anti-probe against `seen` (`anti_probe_frontier`) directly into the step's sink, eliminating the double spooling (`round_spool` -> `anti_probe_frontier` -> `frontier_spool`) and adding an in-memory fast-path `HashSet` tier in front of the `seen` `ColumnarSpine` (spilling to `ColumnarSpine` only when `seen` exceeds RAM budget — massive win for 1-row frontiers on 100k-round path graphs!).
  4. **Thin-frontier inline execution:** When `frontier_rows <= ctx.target_batch_size()`, force `serial = true` on the calling thread, bypassing `ExecThreadPool::scope`, `StartupTicket` condvar barriers, and partitioned sink combines.
  5. **Cumulative row cap (`max_recursion_rows`) & memory release:** Track `cumulative_step_rows: u64`; raise `Error::RecursionLimitExceeded { kind: Rows, .. }` immediately when exceeded. Release per-round variant state before starting round `i + 1`. Poll `ctx.is_cancelled()` every batch and round.

#### G2 Verification & Doc Gates
- **Tests (`tests/graph_sql_tests.rs`, `tests/zz_recursion.rs`, `tests/dbsp_circuit_tests.rs`):**
  - **W1–W8, W11, W12** against Rust reference oracles across all 8 generated graph topologies (`path`, `cycle`, `star`, `2D grid`, `K_n`, disconnected union, `G(n,p)`, RMAT w/ self-loops & duplicates), under `worker_threads ∈ {1, 4}` and forced low `memory_limit_bytes`.
  - Mode I `KEEP UNCHANGED` tests (verifying `W_{i+1} = R_i` and empty-`R_i` stop vs default `C_i` stop) and `Error::DuplicateRecursiveKey` tests (anchor & step round).
  - ENG-1 profile gate: assert `recursive_invariant_builds == expected_breakers` (not × rounds) and 100k-vertex path-graph BFS total build+probe rows = `O(|V| + |E|)`.
  - ENG-3 latency gate: mean per-round overhead ≤ 20 µs for 1-row frontier (`worker_threads = 1`), and 100,000-round path-graph BFS < 5 s.
  - `max_recursion_rounds`, `max_recursion_rows`, mid-round cancellation, and DBSP-1 `ViewNotIncremental` tests.
- **Docs:** Update `docs/SQL.md` (Mode F/I, `KEEP UNCHANGED`, DuckDB deviation), `docs/SQL_INTERNALS.md`, `docs/EXECUTION.md`, `docs/ERRORS.md`, `docs/CONFIGURATION.md`, `docs/DBSP_ZSETS.md`, and `tests/docs_tests.rs` (`FORBIDDEN_IDENTIFIERS`).

---

### Phase G3: Bounded-Depth Arrays, Table Functions, `LATERAL` & Deterministic Hashing

**Requirements:** `TYP-1` (depth ≤ 4), `TYP-2` (P0 + P1), `TYP-3`, `ENG-7`, `QRY-1`, `QRY-5` (array), `AGG-3` (`ARRAY_AGG` & `STRING_AGG`), `FN-3`  
**Workloads Unlocked:** **W10**, **W13**, **W14**

#### G3.1 Bounded-Depth Array Type System (`TYP-1`, Decision D4)
- **Files:** `src/types.rs`, `src/sql/types.rs`, `src/sql/expr.rs`, `src/index/key.rs`, `src/exec/join_core.rs`, `src/exec/keys.rs`, `src/exec/spill/{memory.rs, run_file/mod.rs, run_file/descriptor.rs, run_file/bloom.rs, run_file/reader.rs}`, `src/cdc/codec.rs`, `src/dbsp/ops/join.rs`, `src/dbsp/circuit/checkpoint.rs`
- **Design:**
  1. **`DataType` & `ScalarType` (`src/types.rs`):**
     - Introduce `#[repr(u8)] #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)] pub enum ScalarType { Bool = 1, Int32 = 2, Int64 = 3, UInt64 = 4, Float32 = 5, Float64 = 6, Timestamp = 7, VarChar = 8, VarBytes = 9 }`.
     - Define `pub const MAX_LIST_DEPTH: u8 = 4;` and `pub const MAX_ARRAY_ELEMENTS: usize = 1 << 24;`.
     - Replace `#[repr(u8)]` on `DataType` with:
       ```rust
       #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
       pub enum DataType {
           Bool, Int32, Int64, UInt64, Float32, Float64, Timestamp, VarChar, VarBytes,
           List { elem: ScalarType, depth: NonZeroU8 }, // invariant: 1 <= depth <= MAX_LIST_DEPTH
       }
       ```
     - Provide helpers: `DataType::list_of(inner: DataType) -> Result<DataType>` (rejects depth > 4 with `Error::SqlPlan`), `element_type(self) -> Option<DataType>`, `is_list(self) -> bool`, `is_varlen(self) == true` for `List`, `array_byte_len(n) == n * 16` for `List`, `const fn name(self) -> &'static str` (matching all 36 `ScalarType × 1..=4` combinations).
     - **Wire tag (`DataType::encode` / `decode`):** Scalars encode as 1 byte (`1..=9`). `List { elem, depth }` encodes as 2 bytes: `[9 + depth.get(), elem as u8]` (tags `10..=13` for depths `1..=4`). Migrate all **7** `as u8` / `from_u8` sites listed in §3.5.
     - **`Value::List`:** `Value::List { elem: ScalarType, depth: NonZeroU8, values: Vec<Value> }`. Self-describing even when empty; validate total nested element count ≤ `MAX_ARRAY_ELEMENTS`.
     - **Index rejection (`IndexDef::validate`, `src/types.rs:83`):** Reject any `DataType::List` column in PK, `UNIQUE`, or `CREATE INDEX`.
     - **Arrow mapping:** `to_arrow_type()` builds nested `ArrowDataType::List(Arc::new(Field::new("item", inner, true)))` `depth` times; `from_arrow_type()` rejects nesting > 4.
  2. **Comparison, Order-Preserving Keys & Canonical Join Keys (`ENG-7`):**
     - `sql_compare` on `List`: element-wise lexicographic, prefix-smaller, element `NULL` sorts **after** non-`NULL` and compares equal to `NULL` (`ARRAY[1, NULL] = ARRAY[1, NULL]` is `TRUE`), while top-level `NULL = ARRAY[1]` is `NULL`.
     - Order-preserving key codec (`src/index/key.rs`): non-null list payload = for each element `0x01 || encode_value(elem)` (ascending `NULLS LAST`), terminated by `0x00`; works recursively up to depth 4 and inverts cleanly for `DESC`. Update all 6 vectorized encoders in `src/index/key.rs` and `scan_ordered_payload` in `run_file/bloom.rs:137`.
     - Canonical join/hash codec (`src/exec/join_core.rs`): tag `0x21` + depth byte + recursive canonical element encoding (`0x00` NULL, `0x10..=0x12` `SqlNumber`, `0x20` non-numeric, `0x21` nested list) terminated by `0x00`, so `ARRAY[3::INT]` and `ARRAY[3.0::DOUBLE]` hash and join identically when unified.
  3. **Spill, `.run` Blocks & Recursive Memory Accounting (`ENG-7`):**
     - Update `src/cdc/codec.rs` (`ColumnarBlock` encode/decode/bound) to recursively encode `ListArray` null bitmap + `[u32 LE; len + 1]` offsets (validated monotonic & in-bounds) + child column.
     - Fix all recursive child accounting gaps: `add_array_memory_dedup` (`memory.rs:1227`), `logical_array_bytes` (`memory.rs:1576`, slicing child array to `[offsets[0]..offsets[len]]`!), `retain_shared_batch_reservation` (`run_file/reader.rs:77`), and `spool_max_row_bytes` / `spill_gather_row_bytes` / `decoded_block_bound`.
     - Support `List` in `GroupKeyCol` and `ExtremeCol` (`exec/pipeline/agg/acc.rs`), `DistinctSink`, `Sort`, and `Window` partitioning/ordering.

#### G3.2 Array Literals, Operators & Vectorized Kernels (`TYP-1`, `TYP-2`, `QRY-5` array, `ENG-7`)
- **Files:** `src/sql/binder/{expr.rs, aggregate.rs, budget.rs, hir.rs}`, `src/sql/expr.rs`, `src/sql/ir/{mod.rs, lower.rs}`, `src/exec/vec_expr/{mod.rs, scalar.rs, binary.rs, predicates.rs}`
- **Design:**
  1. **Constructors & Casts:**
     - `ARRAY[e1, e2, ...]` (unifies element types via `unify_column_types`; supports nested `ARRAY[ARRAY[1,2], ARRAY[3]]` up to depth 4; empty `ARRAY[]` requires an explicit cast `ARRAY[]::BIGINT[]` or target-type inference).
     - PostgreSQL array string literal cast `'{1,2,3}'::BIGINT[]` & `'{{1,2},{3,NULL}}'::BIGINT[][]` inside `CAST(VarChar AS List)`.
     - `CAST(List<A, d> AS List<B, d>)` element-wise cast (same depth required).
     - `ARRAY(SELECT ...)` (P1): single-column subquery lowered to scalar subquery producing `ARRAY_AGG(col)` (coalesced to empty typed array `ARRAY[]::T[]` when subquery returns 0 rows!).
  2. **Operators & Functions (`TYP-2`):**
     - Overload `||` (`BinaryOp::Concat`) at bind time by operand types: `List(T, d) || List(T, d)` -> `ArrayCat`, `List(T, d) || elem(T, d-1)` -> `ArrayAppend`, `elem(T, d-1) || List(T, d)` -> `ArrayPrepend`, else string concat. `NULL` array operand yields `NULL` (note: appending `NULL` element to non-null array appends a `NULL` element!).
     - Function forms: `array_append(a, e)`, `array_prepend(e, a)`, `array_cat(a, b)`.
     - Subscript `a[i]` (1-based; out-of-range or ≤ 0 yields `NULL`; chainable `a[i][j]` for nested arrays!) and slice `a[i:j]` (P1; 1-based inclusive clamped bounds, empty array if `i > j`).
     - `cardinality(a)` (total elements at top level or `0` for empty; `NULL` for `NULL` array; clarify 1-D vs nested: match PostgreSQL `cardinality` = total leaf count or top-level length, and `array_length(a, dim)` returning `NULL` for empty array or out-of-range dim).
     - `e op ANY (a)` / `e op ALL (a)` (`QRY-5` P0): full PostgreSQL 3VL (`e <> ALL (ARRAY[])` is `TRUE`; `e = ANY (ARRAY[])` is `FALSE`; `NULL` element makes `<> ALL` `NULL` if no element falsifies it, and `= ANY` `NULL` if no element matches). Vectorized kernel iterating directly over Arrow `ListArray` offsets without per-row `Value` allocation!
     - `array_position(a, e)`, `array_contains(a, e)`.
     - Containment & overlap (P1): `a @> b`, `a <@ b`, `a && b` (using canonical element hash/compare).
  3. **Memory & Cap Enforcement:** Check `total_elements <= MAX_ARRAY_ELEMENTS` in `ArrayCat`/`ArrayAppend`/`ArrayPrepend`/`ARRAY_AGG` and charge output `ListArray` allocations to `ExecContext`.

#### G3.3 Table Functions (`TYP-3`) & `LATERAL` (`QRY-1`)
- **Files:** `src/sql/binder/{scope.rs, query.rs, hir.rs}`, `src/sql/ir/{mod.rs, lower.rs, validate.rs, inline.rs}`, `src/sql/opt/{decorrelate.rs, rewrite.rs, stats.rs}`, `src/sql/planner.rs`, `src/exec/pipeline/{plan.rs, table_func.rs (new)}`
- **Design:**
  1. **Binding (`scope.rs`, `query.rs`):**
     - Handle all three `sqlparser` `TableFactor` variants: `Table { args: Some(..) }`, `UNNEST { .. }`, and `Function { lateral, .. }`.
     - **`generate_series(start, stop [, step])`:** Integer promotion (`Int32`/`Int64`/`UInt64`) or `(Timestamp, Timestamp, Duration)`. Zero step raises `Error::SqlExec`.
     - **`unnest(a1 [, a2 ...]) [WITH ORDINALITY]`:** One output column per array (its `element_type()`, nullable), zip-padded with `NULL` to the max length among arguments, plus optional `ordinality BIGINT NOT NULL` (1-based). Unnest of a depth-`d` nested array peels **one** outer dimension to depth `d - 1` (preserving nested array semantics).
     - **`LATERAL` (`QRY-1`):** Remove `"LATERAL derived tables are not yet supported"` (`scope.rs:403`). Allow `[CROSS] JOIN LATERAL (subquery) alias`, `LEFT JOIN LATERAL (...) ON TRUE`, and implicit lateral table functions (`FROM paths p, unnest(p.path) WITH ORDINALITY AS u(v, pos)`). Thread prior `FROM` relations into lateral scope while binding the RHS; emit `HirJoin` with `is_lateral = true`.
  2. **IR & Decorrelation (`ir/mod.rs`, `opt/decorrelate.rs`):**
     - Add `ApplyKind::Inner` alongside `ApplyKind::Left`.
     - Add `RelNode::TableFunc { kind: TableFuncKind::{GenerateSeries, Unnest { with_ordinality }}, args: Vec<MirExpr>, output_cols: Vec<ColId> }` (with optional `input: Option<NodeId>` after decorrelation, or standalone `RelNode::Series` / `RelNode::Unnest` — making `RelNode::TableFunc { input: Option<NodeId>, ... }` handles BOTH uncorrelated `FROM generate_series(1, 100)` (`input: None`) AND correlated `CROSS/LEFT JOIN LATERAL unnest(p.path)` (`input: Some(outer_or_D)`) cleanly!).
     - In `opt/decorrelate.rs`:
       - Uncorrelated `ApplyKind::Inner` -> `JoinKind::Inner` (`JoinKind::Cross` when no predicate).
       - Correlated `Apply(Inner | Left, outer, inner)`: standard Neumann & Kemper domain `D` pushdown (`TopK` with `ORDER BY ... LIMIT k` ALREADY rewrites to `ROW_NUMBER() OVER (PARTITION BY D ...)` at `decorrelate.rs:1027` — immediately powering W13 top-k Adamic–Adar and W14 `LIMIT 1` random walks!).
       - Add `push_dependent_join` rule for `RelNode::TableFunc`: attach `cur_d` directly as the flat-map input (`input: Some(cur_d)`), avoiding an extra join!
     - Re-verify `REC-2` Mode F check: `LATERAL` with self on outer and non-self inner (W14!) passes HIR linearity check before decorrelation rewrites `LIMIT 1` into `Window`.
  3. **Execution (`exec/pipeline/table_func.rs`):**
     - `SeriesSource` (for uncorrelated `generate_series`, chunked in `target_batch_size` batches, checking `CancelToken` and integer overflow).
     - `TableFuncOp` (`VectorizedOp`, `can_amplify = true` so `StageStepperState` starts with `INITIAL_AMPLIFYING_CHUNK_ROWS = 16`!) streaming flat-mapped output batches in byte-bounded chunks for correlated `generate_series` and `unnest`.

#### G3.4 `ARRAY_AGG` & `STRING_AGG` (`AGG-3`)
- **Files:** `src/sql/binder/{hir.rs, aggregate.rs}`, `src/sql/ir/{mod.rs, lower.rs}`, `src/exec/pipeline/agg/{mod.rs, acc.rs, partials.rs, hash_table.rs, sink.rs}`
- **Design:**
  1. Add `AggKind::ArrayAgg` and `AggKind::StringAgg` (plus `order_by: Vec<OrderBySpec>` on `HirAggregate`/`MirAggExpr`/`VecAggSpec`). Parse `FunctionArgumentClause::OrderBy` from `list.clauses`.
  2. `ARRAY_AGG([DISTINCT] e [ORDER BY k...])`: returns `DataType::list_of(e.type)` (supports nesting up to `MAX_LIST_DEPTH = 4`! Rejects depth > 4 at bind time). Empty group yields `NULL`. Preserves `NULL` elements inside the array. When `ORDER BY` is present, ties break deterministically by value order of `e` (ENG-11). Enforce `MAX_ARRAY_ELEMENTS`.
  3. `STRING_AGG([DISTINCT] e, sep [ORDER BY k...])`: ignores `NULL` `e` (and `NULL` `sep` per PostgreSQL), joins non-null strings with `sep`.
  4. **Out-of-core spill (`agg/partials.rs`):** Store accumulated items per group in a spill-tracked buffer (reporting exact bytes to `HashAggTable::payload_bytes`); partial state serializes as a `ListArray` of `(order_keys..., value)` (or unsorted `ListArray` when unordered) so parallel workers and Grace partitions merge cleanly before final sorting/concatenation.

#### G3.5 Deterministic Hashing & Randomness (`FN-3`, Decision D5)
- **Files:** `src/exec/xxh3.rs` (new), `src/sql/expr.rs`, `src/sql/binder/expr.rs`, `src/sql/opt/{rewrite.rs, stats.rs}`, `src/dbsp/circuit/validate.rs`, `src/exec/vec_expr/scalar.rs`, `src/sql/executor.rs`
- **Design:**
  1. **Pure-Rust XXH3-64 (`src/exec/xxh3.rs`):**
     - Implement spec-exact XXH3-64 (default secret, seed `0`, all 4 length regimes: `0`, `1..=3`, `4..=8`, `9..=16`, `17..=128`, `129..=240`, `> 240`), zero new dependencies.
     - Unit-test against official `xxHash` v0.8.2 sanity vectors across all length boundaries (0, 1, 3, 4, 8, 9, 16, 17, 128, 129, 240, 241, 1024, 4096 bytes).
  2. **`hash64(e1 [, ...])`:**
     - Returns `UInt64 NOT NULL`.
     - Canonical input buffer: write `arity as u32 LE`, then for each arg `i`, encode via canonical join-key encoding (`0x00` NULL, `0x10..=0x12` `SqlNumber` so `hash64(3) == hash64(3.0)`, `0x20` non-numeric, `0x21` canonical list), then return `xxh3_64(&buf)`.
     - Identical in scalar and vectorized evaluators. Allowed in materialized views (`DBSP-2`).
  3. **`random()` & `setseed(x)`:**
     - `random()` returns `Float64` in `[0.0, 1.0)`. Driven by a per-statement PRNG (`splitmix64` / `xoshiro256++` seeded from `SessionSettings::random_seed` if set, else OS entropy) stored in `ExecContext`.
     - `setseed(x)` validates `x` in `[-1.0, 1.0]`, updates session's `random_seed`, returns `NULL` (or void/null matching PostgreSQL).
     - **Optimizer & DBSP guards:** Mark `Random` / `SetSeed` as `non_deterministic = true` so `opt/rewrite.rs` never constant-folds them, `opt/stats.rs` marks them `DbspCompat::BatchOnly`, and `dbsp/circuit/validate.rs` rejects them with `Error::ViewNotIncremental` (`DBSP-1`).

#### G3 Verification & Doc Gates
- **Tests:**
  - `tests/graph_sql_tests.rs`: **W10**, **W13**, **W14** (reproducible with `hash64` across `worker_threads ∈ {1, 4}` & forced spill!).
  - `src/exec/xxh3.rs`: official XXH3-64 test vectors; cross-numeric parity (`hash64(3) == hash64(3.0)`).
  - Array unit & integration tests: nested arrays depth 1–4, depth-5 rejection, `MAX_ARRAY_ELEMENTS` cap, `ARRAY[1, NULL] = ARRAY[1, NULL]`, `<> ALL` / `= ANY` 3VL truth tables, `ARRAY(SELECT ...)`, `unnest ... WITH ORDINALITY`, `generate_series` (int + timestamp + zero-step error), `ARRAY_AGG(ORDER BY)` + `STRING_AGG` under forced spill, recursive `List` memory leak check (`memory_manager.used_bytes() == 0` after every query!).
  - DBSP-1 rejection tests for `random()` / `setseed()`.
- **Docs:** Update `docs/SQL.md` (arrays, nested depth 4, XXH3-64 specification, `LATERAL`, table functions, `ARRAY_AGG`/`STRING_AGG`, `random_seed` parallelism caveat), `docs/SQL_INTERNALS.md`, `docs/EXECUTION.md`, `docs/STORAGE_FORMAT.md` (2-byte `DataType::List` tag in `.run`/`.spine` & `ColumnarBlock`).

---

### Phase G4: Session Temporary Tables, Rename, Persisted Arrays & Spill Cap

**Requirements:** `SES-2`, `SES-3` (temp), `SES-4` (temp), `SES-6`, `TYP-4`, `ENG-12` (`max_spill_bytes`)  
**Workloads Unlocked:** **W16**

#### G4.1 Zero-Overhead WAL-Disabled `BufferPool` (`SES-2`, Decision D3)
- **Files:** `src/storage/buffer_pool.rs`, `src/btree/mod.rs`, `src/index/mod.rs`, `src/mvcc/txn.rs`
- **Design:**
  1. Change `BufferPool::wal` (`buffer_pool.rs:96`) to `Option<Arc<WalManager>>` and add `BufferPool::new_ephemeral(capacity_pages, disk, reservation: MemoryReservation) -> Self` (holding the `MemoryReservation` charging `capacity_pages * page_size` to `Database::memory_manager()`, releasing automatically on drop).
  2. Add lazy WAL append helpers on `BufferPool`:
     - `pub(crate) fn append_wal(&self, txn_id: TxnId, make: impl FnOnce() -> WalRecord) -> Result<Lsn>`
     - `pub(crate) fn append_wal_buffered(&self, txn_id: TxnId, make: impl FnOnce() -> WalRecord) -> Result<Lsn>`
     - `pub(crate) fn sync_wal_up_to(&self, lsn: Lsn) -> Result<()>`
     When `self.wal.is_none()`, these return `Ok(Lsn::ZERO)` / `Ok(())` immediately without evaluating `make` (zero 32 KiB page-image copies, zero lock contention, zero disk syncs!).
  3. Migrate all 24 WAL call sites across `buffer_pool.rs` (6), `btree/mod.rs` (9), and `index/mod.rs` (9) to these helpers. Skip `self.disk.sync()` in `flush_all` when `self.wal.is_none()`.
  4. Add `TxnManager::commit_local(txn_id)` and `TxnManager::abort_local(txn_id)` (`src/mvcc/txn.rs:366,391`) that transition transaction status without touching `WalManager`.

#### G4.2 Session-Owned Ephemeral PAX Store & Transactional Temp DDL/DML (`SES-2`, `SES-3` temp, `SES-4` temp)
- **Files:** `src/sql/temp_store.rs` (new), `src/sql/mod.rs`, `src/sql/binder/{catalog.rs, mod.rs, ddl.rs, dml.rs, preprocess.rs}`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/exec/spill/manager.rs`, `src/db/views.rs`, `src/dbsp/circuit/validate.rs`
- **Design:**
  1. **Crash-safe file lifecycle (`SpillManager`):**
     - Add `SpillManager::create_temp_pax_file(session_id: u64) -> Result<Arc<SpillFile>>` creating `t_<session_id>_<seq>.pax` (`0o600`, unlinked on `Drop`).
     - Add `t_<n>_<n>.pax` to `is_spill_file_name` (`src/exec/spill/manager.rs:458-476`) so crashed sessions' orphaned temp files are swept automatically at `Database::open`.
  2. **`SessionTempStore` (`src/sql/temp_store.rs`, lazily allocated in `SqlSession`):**
     - Owns: `session_id: u64`, `pax_file: Arc<SpillFile>`, `bp: Arc<BufferPool>` (ephemeral, charged to `db.memory_manager()`), `txn_mgr: TxnManager`, `tables: HashMap<TableId, Arc<TableHandle>>`, `table_ids_by_name: HashMap<String, TableId>`, `indexes: HashMap<IndexId, Arc<IndexHandle>>`, `on_commit: HashMap<TableId, OnCommitAction>`, `next_table_id` / `next_index_id` (tagged with high bit `TEMP_ID_BIT = 1 << 31` so temp IDs are disjoint from permanent IDs!).
     - Implements `TableStatsProvider` (reusing `split_table_morsels`, `estimate_range_entries`, `estimate_prefix_ndv`!) so the optimizer gets real statistics and index access paths on temp tables.
  3. **`SessionCatalog` & `pg_temp`-first shadowing:**
     - Introduce `SessionCatalog<'a> { db: &'a Database, temp: Option<&'a SessionTempStore> }` implementing `RelationCatalog` (checks `temp` first, then permanent tables, then views).
     - Route `parse_and_bind`, `bind_statement`, DML (`INSERT`/`UPDATE`/`DELETE`), DDL (`DROP TABLE`, `TRUNCATE`, `CREATE INDEX`, `ALTER TABLE`), `DESCRIBE`, and `SHOW TABLES` (listing temp tables with `type = 'TEMPORARY TABLE'`) through `SessionCatalog`.
     - Explicitly reject temp tables in `CREATE MATERIALIZED VIEW` (`Error::ViewNotIncremental`, DBSP-1), `ALTER TABLE ... CDC`, and CDC slot configuration.
     - Stamp `PreparedStatement` with `session_id: Option<u64>` + `temp_schema_stamps` when any temp table is referenced, rejecting execution on a different session or after temp schema changes.
  4. **Transactions, `ROLLBACK` & `ON COMMIT`:**
     - Allow `CREATE TEMP TABLE`, `CREATE TEMP TABLE ... AS`, `DROP TABLE` (temp), `TRUNCATE` (temp), `CREATE INDEX` (temp), `ALTER TABLE RENAME` (temp) **inside explicit transactions**.
     - `TempTxnJournal` on `SqlSession`:
       - Tracks temp DML (`written_rows`, `inserted_rows`, `written_index_entries`) -> undone on statement error or `ROLLBACK` via `btree::undo_row` + `index_delete` (no WAL).
       - Tracks temp DDL undo entries (`CreateTempTable`, `DropTempTable`, `TruncateTempTable`, `CreateTempIndex`, `RenameTempTable`): on `DROP`/`TRUNCATE`, old pages are queued in `deferred_frees` and only freed on `COMMIT`; on `ROLLBACK`, undo entries replay in reverse order (restoring dropped/truncated tables and freeing newly created pages).
     - On `COMMIT` (or autocommit statement completion): apply `ON COMMIT DELETE ROWS` (fast page-reclaim truncate) and `ON COMMIT DROP` (drop & reclaim pages).
  5. **Pipeline execution of temp tables:**
     - Extend `ExecContext` with `temp_store: Option<&'a SessionTempStore>` and `temp_txn: Option<&'a TempTxnHandle>`. `PaxScan`, `IndexScan`, and `IndexNestedLoopJoin` check `table_id.is_temp()` to dispatch seamlessly to `temp_store`'s `BufferPool` & snapshot!

#### G4.3 `ALTER TABLE ... RENAME TO` (`SES-6`)
- **Files:** `src/sql/binder/{ddl.rs, hir.rs}`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/db/catalog.rs`, `src/cdc/codec.rs`
- **Design:**
  1. Bind `AlterTableOperation::RenameTable` for both permanent and temp tables (temp shadows permanent).
  2. Permanent rename (`db/catalog.rs`): metadata-only lock chain (`checkpoint_gate.read()` -> `commit_ddl_gate.write()` -> `catalog_persist_lock`), reject if target name exists as table or view, reject if `self.views.has_views_for_table(table_id)` (since views persist SQL by table name), update `schema.name`, **bump `schema.version += 1`** (so `validate_stamps` invalidates prepared statements referencing the old name!), update `table_ids_by_name`, persist catalog, emit `CdcDdlEvent::RenameTable` if CDC-watched.
  3. Temp rename (`temp_store.rs`): update temp catalog + bump temp schema version + push `TempDdlUndo::RenameTempTable` (works inside explicit transactions!).

#### G4.4 Persisted Nested Array Columns (`TYP-4`)
- **Files:** `src/page/{pax_leaf.rs, varlen.rs}`, `src/btree/mod.rs`, `src/types.rs`, `src/wal/record.rs`, `src/db/cdc.rs`, `src/cdc/codec.rs`
- **Design:**
  1. **PAX `VarSlot` payload format (V1 in-place, documented in `STORAGE_FORMAT.md`):**
     - `DataType::List { elem, depth }` uses the existing 16-byte `VarSlot` (`Inline` ≤ 12B, `Heap` ≤ `page_size/8`, `Overflow` > `page_size/8`).
     - Payload layout (`encode_pax_list` / `decode_pax_list`, recursive for `depth > 1`):
       - `len: u32 LE` (element count)
       - `flags: u8` (`bit 0 = has_nulls`)
       - If `has_nulls`: validity bitmap (`ceil(len / 8)` bytes, LSB-first)
       - Packed elements: fixed-width scalars packed tightly (`Bool` 1-bit packed, `Int32`/`Float32` 4B, `Int64`/`UInt64`/`Float64`/`Timestamp` 8B); `VarChar`/`VarBytes` as `[u32 LE byte_len][bytes]` per non-null element; nested lists (`depth > 1`) recursively encoded with `[u32 LE payload_len][nested_payload]` per non-null element.
  2. **PAX leaf integration (`src/page/pax_leaf.rs`):**
     - Update `required_heap_bytes`, `update_in_place`, `write_column_value`, `read_value`, `chunk_selection_by_bytes`, `build_constant_arrow_array` (`ALTER TABLE ADD COLUMN` defaults), and `btree::row_has_overflow` (`src/btree/mod.rs:734`).
     - In `to_arrow_record_batch_selected` (`:832-1000`): decode `List` slots **only for selected rows** (pushing empty/null placeholders for unselected rows so overflow chains of filtered-out rows are never read!), building an Arrow `ListArray` (nested `depth` times).
  3. **WAL & CDC:**
     - `Value::encode`/`decode` handles `Value::List { elem, depth, values }` (checking `MAX_LIST_DEPTH` and `MAX_ARRAY_ELEMENTS` on decode for crash/corruption hardening).
     - `src/db/cdc.rs:585` (`estimate_delta_row_bytes`) recursively accounts for `Value::List`.
     - `src/cdc/codec.rs` (`ColumnarBlock`, updated in G3) carries `List` across `.clog`, `.vclog`, `.run`, and `.spine`.

#### G4.5 Spill Disk Limit (`ENG-12` P1)
- **Files:** `src/exec/mod.rs`, `src/exec/spill/{manager.rs, run_file/writer.rs, run_index.rs}`, `src/error.rs`, `src/dbsp/view.rs`
- **Design:**
  1. Add `ExecutionConfig::max_spill_bytes: Option<u64>` (default `None` = unlimited; configurable in `DbConfig`).
  2. Add `Error::SpillLimitExceeded { requested: u64, active: u64, limit: u64 }` and mirror it in `ViewTerminalErrorKind` (`src/dbsp/view.rs`).
  3. Track live `active_spill_bytes: AtomicU64` on `SpillManager` and per-`SpillFile` `tracked_bytes: AtomicU64` (decremented from `active_spill_bytes` in `SpillFile::drop`). Add pre-write admission `try_reserve_spill_bytes(file, delta)` called by `RunFileWriter`, `IndexSpool` (`run_index.rs`), and temp PAX `DiskManager::allocate_page`!

#### G4 Verification & Doc Gates
- **Tests:**
  - `tests/graph_sql_tests.rs`: **W16** (client-driven PageRank loop over temp tables with prepared statements, `TRUNCATE`, `FULL JOIN`, `UPDATE ... FROM`, `ALTER TABLE RENAME TO`).
  - `tests/recovery_tests.rs`: persisted 1-D and nested (`depth = 2..4`, inline + heap + overflow) array columns survive `COMMIT`, `CHECKPOINT`, and `Database::open` reopen; temp tables vanish on session drop, on reopen, and simulated crash leaves zero orphaned `t_*.pax` files after `Database::open`.
  - `tests/sql_transaction_tests.rs`: temp DML & temp DDL (`CREATE`, `DROP`, `TRUNCATE`, `RENAME`, `CREATE INDEX`) inside `BEGIN`/`ROLLBACK` and `ON COMMIT {PRESERVE ROWS | DELETE ROWS | DROP}`.
  - `tests/concurrency_tests.rs` (run with `--release`): two concurrent sessions creating/modifying same-named temp tables simultaneously + recursive query concurrent with writers.
  - `tests/spill_tests.rs`: `max_spill_bytes` -> `Error::SpillLimitExceeded` on `.run`, `IndexSpool`, and temp PAX files, followed by full reclamation on drop.
- **Docs:** Update `docs/STORAGE_FORMAT.md` (PAX `List` payload layout, 2-byte `DataType` catalog/WAL/CDC tags, `t_*.pax` spill layout), `docs/ARCHITECTURE.md` (ephemeral PAX temp table decision), `docs/SQL.md`, `docs/CONFIGURATION.md`, `docs/ERRORS.md`, `docs/TRANSACTIONS.md`.

---

### Phase G5: Advanced Recursion, Adaptive Indexes, Stats & Observability

**Requirements:** `REC-5` (`CYCLE`), `REC-6`, `REC-7`, `ENG-4`, `ENG-5`, `ENG-6`, `ENG-10`, Benchmark binary `src/bin/graph-bench.rs`  
**Workloads Unlocked:** **X1**, **X2**, **X3**

#### G5.1 `CYCLE` Clause (`REC-5` P1)
- **Files:** `src/sql/binder/{preprocess.rs, query.rs, hir.rs}`, `src/sql/ir/lower.rs`
- **Design:**
  1. Intercept `CYCLE <col> SET <flag> [TO <mark_val> DEFAULT <default_val>] USING <path_col>` after a CTE's closing `)` in `preprocess.rs` (reject on non-recursive CTEs or Mode I `USING KEY`). Single column in G5 (multi-column in G7).
  2. Desugar cleanly in binder/HIR lowering (standard SQL:1999 rewrite using G3 arrays!):
     - Append `<flag>` (default `BOOL`: `TRUE`/`FALSE`, or typed `mark_val`/`default_val`) and `<path_col>` (`DataType::list_of(col.type)`).
     - Anchor branches append `(<default_val>, ARRAY[<col>])`.
     - Step branches wrap each recursive reference with `WHERE <flag> = <default_val>` (so cyclic rows are emitted once and never expanded further) and project `(<col> = ANY (prev.<path_col>) ? <mark_val> : <default_val>, prev.<path_col> || <col>)`.

#### G5.2 Non-Linear (`REC-6`), Mutual Recursion (`REC-7`) & Semi-Naive Group Engine (`ENG-5`)
- **Files:** `src/sql/binder/{query.rs, scope.rs, hir.rs}`, `src/sql/ir/{mod.rs, lower.rs, validate.rs, inline.rs}`, `src/sql/planner.rs`, `src/exec/pipeline/{plan.rs, recursive.rs}`
- **Design:**
  1. **SCC & Stratification (`binder/query.rs`):**
     - Inside `WITH RECURSIVE`, scan all CTE ASTs to build the intra-`WITH` reference graph and compute Tarjan's SCCs in topological order.
     - Single non-self-referencing CTE -> normal non-recursive CTE.
     - SCC with a self-loop or `|SCC| > 1` -> **recursive group** (`Mode F`, or single-member `Mode I`; reject `USING KEY` inside any `|SCC| > 1` mutual group).
     - Enforce uniform quantifier (`UNION` or `UNION ALL`) across all members of a Mode F group, ≥ 1 anchor branch across the group overall (individual members may have 0 anchors, e.g., `odd(v)` in X2!), and stratification (negation/aggregation/subqueries permitted only against **lower** SCCs, rejected against own SCC in Mode F).
     - Reject non-linear steps (`> 1` group-member references in one step branch) under `UNION ALL` (§4.3).
  2. **Logical IR (`RelNode::RecursiveGroup`):**
     - Generalize `RelNode::RecursiveCte` -> `RelNode::RecursiveGroup { members: Vec<RecMember { cte_id, anchors, steps, mode, output_cols }> }` (removing the old single-member variant per our no-shim V1 policy!).
     - Update `validate.rs`, `split_recursive_group`, `inline.rs`, `stats.rs`, and `EXPLAIN LOGICAL`.
  3. **Semi-Naive Product Rule Planner & Driver (`ENG-5`):**
     - For a Mode F `UNION` step branch with `k` group-member references `[ref_0, ..., ref_{k-1}]`, generate `k` **delta variant** step templates: in variant `j`, `ref_j` reads `Delta`, `ref_m` (`m < j`) reads `New` (`R_old ∪ Δ`), and `ref_m` (`m > j`) reads `Old` (`R_old`). All `k` variants share the same hoisted invariant breakers (`ENG-1`)!
     - Each member maintains `R_old` (RAM hash set tiering to `ColumnarSpine`, doubling as `seen`) and `Δ`. Equi-joins against `R_old` / `R_new` on a join key lower to an indexed lookup over a key-indexed state/spine (`KeyedStateLookupJoin` generalized to multi-row values per join key) rather than full-relation scans every round.
     - Mutual recursion round boundary: evaluate all members' delta variants against the round's consistent snapshot of all members, then simultaneously commit every member's new tuples into `R_old` and promote next `Δ`s. Terminate when all members' `Δ`s are empty.

#### G5.3 Adaptive Frontier Expansion via Indexes (`ENG-4`)
- **Files:** `src/sql/planner.rs`, `src/sql/settings.rs`, `src/exec/pipeline/{plan.rs, recursive.rs, join/inlj.rs}`
- **Design:**
  1. In `PhysicalLowerer` (`planner.rs:1455`), do **not** unconditionally materialize a captured `RelNode::Scan` into a `CteSpool` when it is joined to the recursive frontier on a leading prefix of an existing secondary index (e.g., `edges_src(src, dst)` or `edges_dst(dst, src)`). Instead, emit an `AdaptiveJoinSpec` binding both:
     - the base table + `IndexHandle` (under the statement's MVCC snapshot) for `IndexNestedLoopJoinOp`, and
     - a **lazy** hoisted `HashJoinBuild` descriptor.
  2. Add session setting `recursive_lazy_build_threshold` (default `θ = 0.05`, `0.0..=1.0`, `0.0` = always eager hash build, `1.0` = always INLJ).
  3. At each round boundary, estimate the rows fetched by index probes, `cumulative_frontier_rows` (exact!) times the average fanout `|E| / NDV(key)`, vs the base table cardinality `|E|`. Without statistics the fanout is 1. The G5 benchmark showed that the frontier alone switches too late on graphs with a high degree:
     - While `cumulative_frontier_rows * fanout <= θ * |E|` and the hash table has not been built, execute the step join via `IndexNestedLoopJoinOp` (`O(|frontier| log |E| + matches)`).
     - The first round where it exceeds `θ * |E|`, lazily build and hoist the `HashJoinTable` once, and switch all subsequent rounds to hash probe!
     - Record switch-round & mode counts in `EXPLAIN ANALYZE` and profile counters (`recursive_inlj_rounds`, `recursive_hash_rounds`).

#### G5.4 Recursive Cardinality & Skew / Heavy-Hitter Stats (`ENG-6`)
- **Files:** `src/index/mod.rs`, `src/sql/opt/stats.rs`, `src/db/mod.rs`, `src/sql/temp_store.rs`
- **Design:**
  1. **Per-column NDV & Heavy-Hitter / Max-Frequency stats:**
     - Extend `TableStats` (`opt/stats.rs:19`) with `col_stats: Vec<ColumnStats>` (`ndv: Option<f64>`, `max_freq: Option<f64>`, `null_frac: f64`).
     - Populate from lightweight leaf sampling (sampling up to `NDV_SAMPLE_LEAVES = 8` PAX leaves + secondary index `estimate_prefix_ndv`), cached per `(table_id, schema_version, smo_epoch)` so repeated plans pay O(1).
  2. **Recursive cardinality estimation (`opt/stats.rs:577-610`):**
     - **Mode F `UNION`:** `min(domain_bound, anchor_rows * Σ_{i=0..=d} fanout^i)` where `d = 8` (default), `domain_bound` is the product of source-column NDVs feeding the recursive output columns, and `fanout` is the estimated step-to-input expansion ratio.
     - **Mode I (`USING KEY`):** distinct keys bounded by `min(domain_bound_of_key_cols, estimated_reachable)`.
     - Use heavy-hitter `max_freq` in `estimate_join_rows` and the ENG-8 AGM/binary join cost comparison. ENG-4 uses the average fanout, because `max_freq` would make every frontier pay for the hub.

#### G5.5 Observability (`ENG-10`) & Benchmark Binary (`src/bin/graph-bench.rs`)
- **Files:** `src/sql/binder/{mod.rs, hir.rs, preprocess.rs}`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/exec/pipeline/{plan.rs, recursive.rs, scheduler/mod.rs}`, `src/bin/graph-bench.rs` (new), `Cargo.toml`
- **Design:**
  1. **`EXPLAIN` & `EXPLAIN ANALYZE` (`ENG-10`):**
     - Remove the `EXPLAIN ANALYZE` rejection (`binder/mod.rs:92`). Support `EXPLAIN ANALYZE <stmt>` and `EXPLAIN (ANALYZE) <stmt>` for queries (reject `EXPLAIN ANALYZE` on DML and DDL).
     - Instrument `PipelineStageDesc` / operators with an opt-in `Arc<AnalyzeTelemetry>` (zero overhead when `None`!) recording per pipeline stage: `actual_rows`, `wall_time_ns`, `spill_bytes`, `peak_memory_bytes`.
     - For `RecursiveGroup` stages, record `RecursiveTelemetry`: mode, group members, delta variants, `rounds`, `termination_reason` (`Fixpoint` | `EmptyFrontier` | `RowLimit`), `invariant_builds`, `inlj_rounds` / `hash_rounds`, `first_frontier`, `last_frontier`, `max_frontier`, and a log2 frontier-size histogram (`[1, 2..8, 9..64, 65..512, 513..4096, >4096]`).
     - Render annotated plan lines in `PipelinePlan::fmt_explain_with_telemetry`.
  2. **`SqlBatchStream` progress API (`ENG-10`):**
     - Add `pub struct RecursionProgress { pub cte_name: String, pub rounds_completed: usize, pub current_frontier_rows: u64, pub cumulative_rows: u64 }` updated via atomics on a shared `Arc<ExecutionProgress>` accessible via `SqlBatchStream::progress()` (and `SqlSession::last_exec_stats()`).
  3. **`src/bin/graph-bench.rs` (§10.4):**
     - Register `[[bin]] name = "graph-bench"` in `Cargo.toml`.
     - CLI flags: `--scale <log2_v>` (default 16 -> 2¹⁶ vertices, 2²⁰ edges), `--topology rmat|grid|path`, `--queries w1,w3,w4,w5,w7,w9,w12`, `--threads`, `--mem-mb`.
     - Pre-flight resource guardrail: inspect `/proc/meminfo` (or `sysconf`) and `statvfs` on `TMPDIR`, refusing scales whose estimated footprint exceeds half of free RAM or free disk (per AGENTS.md & §10.4).
     - Clean up temp DB directory on exit (including via drop guard), and emit structured wall time, rounds, rows/round, invariant builds, spill bytes, and peak memory.

#### G5 Verification & Doc Gates
- **Tests:**
  - `tests/graph_sql_tests.rs`: **X1** (path-doubling TC), **X2** (odd/even mutual recursion bipartiteness), **X3** (`CYCLE` detection), plus `EXPLAIN ANALYZE` telemetry assertions, `SqlBatchStream` progress checks, ENG-4 INLJ→Hash transition tests (asserting `recursive_inlj_rounds > 0` on small/low-diameter traversals and hash switch on large frontiers), and ENG-6 cardinality/skew unit tests in `tests/sql_optimizer_tests.rs`.
  - Run `cargo run --release --bin graph-bench -- --scale 12` to establish non-regression baselines for ENG-1, ENG-3, and ENG-4.
- **Docs:** Update `docs/SQL.md`, `docs/SQL_INTERNALS.md`, `docs/EXECUTION.md`, `docs/CONFIGURATION.md`, `docs/RUST_API.md`.

---

### Phase G6: Worst-Case Optimal Cyclic Joins, Bitsets & Sideways Information Passing

**Requirements:** `ENG-8` (Free Join hash tries, Decision D6), `FN-4`, `AGG-4`, `ENG-9`  
**Workloads Unlocked:** **X6**, **X7**, **W9** (WCOJ-accelerated)

#### G6.1 Bitwise Operators (`FN-4`) & Boolean / Bitwise Aggregates (`AGG-4`)
- **Files:** `src/sql/expr.rs`, `src/sql/binder/{expr.rs, aggregate.rs, budget.rs, hir.rs}`, `src/exec/vec_expr/{binary.rs, scalar.rs}`, `src/exec/pipeline/agg/{mod.rs, acc.rs, partials.rs, sink.rs}`
- **Design:**
  1. **Bitwise operators (`FN-4`):**
     - Add `UnaryOp::BitwiseNot` (`~`) and `BinaryOp::{BitwiseAnd (&), BitwiseOr (|), BitwiseXor (#), ShiftLeft (<<), ShiftRight (>>)}` + `ScalarFunc::BitCount` (`bit_count(x)` returning `Int64` count of set bits via `count_ones()`).
     - Valid for `Int32`, `Int64`, `UInt64`. Shift amounts outside `0..bit_width` (negative or ≥ 32 / 64) raise `Error::SqlExec` in both scalar and vectorized evaluators. Right shift is arithmetic for signed (`Int32`/`Int64`) and logical for `UInt64`.
     - Add precedence entries in `budget.rs` and vectorized kernels in `vec_expr/binary.rs` (using Arrow bitwise kernels where available + checked shift loop).
  2. **Boolean & Bitwise Aggregates (`AGG-4`):**
     - Add `AggKind::{BoolAnd, BoolOr, BitAnd, BitOr, BitXor}` (alias `EVERY` -> `BoolAnd`).
     - SoA accumulators in `agg/acc.rs`: `BoolAnd`/`BoolOr` (`Vec<u8>` state: empty / false / true), `BitAnd`/`BitOr`/`BitXor` (`Option<i32|i64|u64>`). All 5 are associative & commutative single-column partials in `agg/partials.rs`. Ignore `NULL` inputs; empty group yields `NULL`.

#### G6.2 Worst-Case Optimal Multiway Join — Free Join over Lazily Built Hash Tries (`ENG-8`, Decision D6)
- **Files:** `src/sql/ir/{mod.rs, validate.rs, inline.rs}`, `src/sql/opt/{join_order.rs, rewrite.rs, stats.rs}`, `src/sql/planner.rs`, `src/exec/pipeline/{plan.rs, multiway_join.rs (new)}`
- **Design:**
  1. **Cyclic Core Detection & AGM Costing (`opt/join_order.rs`):**
     - Inside `reorder_joins`, inspect the collected `Inner`/`Cross` join hypergraph (`leaves`, `IndexedPred`).
     - Group equi-join predicates into **equivalence classes (join variables)** `V = {v_1, ..., v_m}` and map each leaf relation `R_i` to its variable set `vars(R_i)`.
     - Detect cyclic cores (`|R_core| >= 3` where removing leaves of degree 1 leaves a non-empty 2-core, e.g., triangles `R(a,b), S(b,c), T(a,c)`, 4-cycles, 4-cliques).
     - **AGM bound & cost comparison:** Compute fractional edge cover / AGM upper bound over the core using relation sizes, column NDVs, and heavy-hitter `max_freq` stats (`ENG-6`). Compare `C_wcoj * (Σ |R_i| + AGM_bound)` against the best binary `DpEntry` intermediate cost; choose `RelNode::MultiwayJoin` when WCOJ wins (strictly winning on RMAT skewed graphs!).
     - Push ordering/inequality residual predicates on shared variables (e.g., `a < b AND b < c` in oriented triangle/4-clique queries!) into `MultiwayJoin::var_predicates` so they prune directly inside attribute loops.
  2. **Variable Order Selection:**
     - Order variables `[v_1, ..., v_m]` minimizing estimated prefix AGM intermediates (breaking ties by placing variables covered by more relations and constrained by ordering predicates earlier).
  3. **Vectorized `MultiwayJoin` Operator (`src/exec/pipeline/multiway_join.rs`):**
     - **Input staging:** Each participating relation `R_i` is materialized into a pipeline breaker (`SinkDesc::MultiwayBuild { mwj_id, rel_idx }`) with its join-variable keys encoded canonically (fast-pathing `Int32`/`Int64`/`UInt64` keys as raw `u64` just like `JoinKeys::Fixed`!).
     - **Free Join lazy hash tries:**
       - Each relation's rows are sorted by the variable order, and a trie node is a row range.
       - Nodes are searched with binary search. Nodes with at least 64 rows get a child hash map **lazily**, per worker, on first access, charged to `QueryMemoryAccount`.
       - **Vectorized intersection:** At each attribute level `v_k`, pick the participating relation with the **smallest** candidate list for the current prefix, iterate its candidates in vectorized blocks, probe the other participating relations' hash tries, apply any pushed `var_predicates` on `(v_1..=v_k)`, and recurse/advance to `v_{k+1}`. Emit output batches of `target_batch_size` rows by gathering payload columns from the participating relations' stored batches.
     - **Out-of-core spilling:** If combined build inputs exceed the operator's memory budget, partition them with HyperCube on up to three grid variables that cover the inputs, using `RadixPartitionWriter` (`hash_part.rs`). Inputs outside the cover load once and are shared. The in-memory Free Join runs independently per cell, and a skewed cell is retried with finer hash buckets.
     - **Parallelism:** Partition `v_1` buckets across worker threads via atomic bucket cursor (each worker holds thread-local scratch & output builder, sharing read-only Level-0 tries and lock-free/per-worker lazy sub-tries).

#### G6.3 Sideways Information Passing (`ENG-9`)
- **Files:** `src/sql/planner.rs`, `src/exec/pipeline/{recursive.rs, plan.rs, scan.rs}`, `src/exec/spill/run_file/bloom.rs`
- **Design:**
  - When a recursive step probes a non-hoisted large invariant side (e.g., round 1 before lazy build, or a non-indexed scan under ENG-4), build a compact `BlockedBloomFilter` + `(min_key, max_key)` range over the round's frontier join keys and attach it as a runtime `ScanPushdownFilter` on the invariant scan source (`PaxScan` / `SpoolSource`), skipping non-matching PAX leaves/rows before join probe!
  - Reuse `BlockedBloomFilter` (`src/exec/spill/run_file/bloom.rs:199`) and track skipped rows via `profile::count("sip_rows_skipped", n)`.

#### G6 Verification & Doc Gates
- **Tests:**
  - `tests/graph_sql_tests.rs`: **W9** (assert `EXPLAIN` contains `MultiwayJoin` on RMAT graph and peak intermediate rows ≤ `2 × (|output| + Σ|inputs|)`), **X7** (4-cycle & 4-clique counts vs Rust oracle, both RAM and forced hash-partitioned spill, `worker_threads ∈ {1, 4}`), **X6** (multi-source BFS with `UINT64` bitsets using `&`, `|`, `<<`, `bit_count`, `BIT_OR`).
  - Parity tests for all FN-4 bitwise ops (shift out-of-range errors, `i32`/`i64`/`u64` signed vs unsigned shifts, `NULL`) and AGG-4 aggregates (`BOOL_AND`/`BOOL_OR`/`BIT_AND`/`BIT_OR`/`BIT_XOR`).
  - SIP unit test verifying `sip_rows_skipped > 0` and exact result equivalence.
- **Docs:** Update `docs/SQL.md`, `docs/SQL_INTERNALS.md`, `docs/EXECUTION.md`.

---

### Phase G7: Incremental Views (DBSP) & P2 Language Completeness

**Requirements:** `DBSP-2`, `DBSP-3`, `DBSP-4`, `DBSP-5`, `DBSP-6`, `DBSP-7` (research boundary), `REC-5` (`SEARCH`, multi-col `CYCLE`), `REC-8`, `REC-9`, `TYP-2` (P2), `TYP-5`, `AGG-5`, `QRY-3`, `QRY-4`, `QRY-5` (subquery), `QRY-6`, `QRY-7`, `SES-3` (`SELECT INTO`), `SES-7` (`MERGE`)  
**Workloads Unlocked:** **X4**, **X5**, **X8**, **X9**

#### G7.1 Incremental View (DBSP) Extensions (`DBSP-2..6`, `DBSP-7` boundary)
- **Files:** `src/dbsp/ops/{mod.rs, agg.rs, join.rs, fixed_point.rs}`, `src/dbsp/circuit/{lower.rs, validate.rs, checkpoint.rs, linear.rs}`, `src/sql/opt/stats.rs`
- **Design:**
  1. **`DBSP-2` (Deterministics, Arrays, `FILTER`, `BOOL_*`, `BIT_*`):**
     - Enable FN-1, FN-2, FN-4, `hash64`, and TYP-2 array ops in DBSP linear evaluation (they use `VecExpr` directly once `validate_dbsp_plan` permits them).
     - In `SpineGroupByOp` (`dbsp/ops/agg.rs`):
       - Add per-agg `filter: Option<VecExpr>` evaluated in both spine-staging and group-update passes (`CountStar` with filter tracks its own `matched_count: i128`, independent of `GroupState::total_weight`).
       - Add `AggAccState::BoolAgg { true_count: i128, false_count: i128 }`, `BitCount { non_null: i128, bit_counts: [i128; 64] }` (exact per-bit retraction for `BIT_AND`/`BIT_OR`), and `BitXor { non_null: i128, acc: u64 }` (XOR when `weight & 1 != 0`).
  2. **`DBSP-3` (`ARG_MIN`/`ARG_MAX`, `ARRAY_AGG ORDER BY`):**
     - Add `SlotRole::ArgExtremum` spine keyed by `(group_key, key ASC|DESC [NULL key omitted], arg ASC [NULLS LAST])` with cached `(best_key, best_arg, weight)` fast path matching AGG-2 deterministic ties.
     - Add `SlotRole::ArrayAgg` spine keyed by `(group_key, order_keys..., elem ASC [NULLS LAST])` (retaining `NULL` elements); scan group prefix on touched groups to emit updated `Value::List` (update `GroupState` & `value_heap_bytes` for `Value::List`).
     - `STRING_AGG` works the same way with `SlotRole::StringAgg`, whose key and payload also hold the separator.
  3. **`DBSP-4` & `DBSP-6` (`FixedPointOp` multi-branch, lifted Mode F, non-linear & mutual):**
     - Extend `FixedPointOp` (`dbsp/ops/fixed_point.rs`) from single `inner_chain` to `members: Vec<RecMemberState>` (each with `candidates` + `discovered` spines) and `step_branches: Vec<Vec<InnerStepOp>>`.
     - Extend `InnerJoinState` to support preserved-side `Left` (`self_is_left == true`), `Semi`, and `Anti` joins via per-join `side_count_spine` match-transition tracking (supporting lifted Mode F subqueries & self-outer `LATERAL`, REC-2). Strip `DISTINCT` on feedback path under `UNION`.
     - Generalize per-round evaluation to `k` delta variants (product rule) across mutual group members (`DBSP-6`), extending `SlotRole` & `LayoutEncoder` (`dbsp/circuit/checkpoint.rs`).
  4. **`DBSP-5` (`FULL`/`RIGHT` join & non-recursive `LATERAL` in views):**
     - `RIGHT JOIN` already normalizes to `LEFT JOIN`.
     - Extend `SpineOuterJoinOp` (`dbsp/ops/join.rs`) for `JoinKind::Full`: retain `JOIN_NULL_SENTINEL` on both `left_spine` and `right_spine`, guard `prepare_right_count_update` against `JOIN_NULL_SENTINEL`, add symmetric `left_count_spine` (`SlotRole::JoinLeftCount`, `RETIRED_SPINE_COUNT = 4`), add `build_right_null_padded_batch`, and run the symmetric right-unmatched transition pass. Enable `JoinKind::Full` in `stats.rs`, `validate.rs`, `lower.rs`, `checkpoint.rs`.
     - Add stateless flat-map `CircuitOp::TableFunc` (preserving input Z-set weights) so decorrelated non-recursive `LATERAL` + `unnest`/`generate_series` work in views. Correlated Mode F recursion (`REC-8`) works in views as well.
     - `MODE` stays batch-only and is rejected with `Error::ViewNotIncremental`.
  5. **`DBSP-7` (Research boundary):** Keep Mode I (`USING KEY`) views rejected with `Error::ViewNotIncremental` until a future declarative lattice (`MERGE`) + DRed deletion design is specified.

#### G7.2 P2 Recursion & Type Features (`TYP-5`, `TYP-2` P2, `REC-5` P2, `REC-8`, `REC-9`)
- **Files:** `src/sql/binder/{row,preprocess,query,aggregate}.rs`, `src/sql/ir/{mod,validate,lower}.rs`, `src/sql/opt/decorrelate.rs`, `src/sql/planner.rs`, `src/exec/pipeline/recursive.rs`, `src/sql/expr.rs`, `src/exec/vec_expr/`
- **Design (as implemented):**
  1. **`ROW(a, b)` in comparisons (`TYP-5`):** `binder/row.rs` expands `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `IS [NOT] NULL`, `BETWEEN` and `IN` lists into comparisons of the fields. Subqueries with `IN`, `ANY` and `ALL` compare several columns. A row key of `ARG_MIN` / `ARG_MAX` becomes one order-preserving binary value (`ScalarFunc::RowKey`). Any other use is rejected at bind time.
     - **Out of scope:** run-time `ROW` values, that is a composite `DataType` with Arrow `StructArray` support. No workload needs them, and they would touch expression evaluation, sorting, hashing, spilling and result output. Without field access and `unnest` of records, `SELECT ROW(a, b)` would be of little use. Records in arrays (for example the edges of a path) need their own specification.
  2. **`array_distinct(a)` & `array_sort(a)` (`TYP-2` P2):** Scalar and vectorized evaluation with SQL total order (`NULL` last) and `IS NOT DISTINCT FROM` dedup.
  3. **`SEARCH DEPTH|BREADTH FIRST BY c SET ord` & multi-column `CYCLE` (`REC-5` P2):** Intercepted in `preprocess.rs`. `DEPTH FIRST` keeps a path array, for which several columns need a common type. `BREADTH FIRST` keeps the `BIGINT` depth only. Multi-column `CYCLE` keeps a `VARCHAR[]` path with the text of each row (`ScalarFunc::RowText`). Both clauses are rejected with `USING KEY`, mutual recursion and non-linear recursion.
  4. **Nested & Correlated Recursion (`REC-8`):**
     - **Nested recursion in Mode I:** `split_recursive_group` finds the self-references open at each node. A nested group that reads the outer recursion belongs to the outer step and runs to completion in every outer round. For the nested group itself, the outer `working` and `state` tables are captured inputs. `ir/validate.rs` tracks the set of enclosing recursions. A Mode F step may contain only a nested recursion that does not read the outer one.
     - **Correlated recursion (X8):** `push_dependent_join` copies the `RecursiveGroup` with the correlation domain `D` in front of every anchor, step, self-reference and `USING KEY` key. A keyed step with an ungrouped aggregate returns a row even for an empty frontier. Such a step is semi-joined to the domain of the frontier, so each outer row stops when it would have stopped alone. The recursion limits apply to the combined recursion.
  5. **Early Termination Under Outer `LIMIT` (`REC-9`):** `row_stop_group` in `planner.rs` recognizes a `LIMIT n [OFFSET m]` without `ORDER BY` over a single-reference Mode F `UNION ALL` group with only projections in between. The driver gets a `row_stop_limit` and ends after `m + n` returned rows. A filter, join or aggregate in between prevents the early stop. `EXPLAIN` shows `stop_after`, and `EXPLAIN ANALYZE` shows `termination=row limit`.

#### G7.3 P2 Query, Aggregate & DML Completeness (`AGG-5`, `QRY-3..7`, `SES-3` `SELECT INTO`, `SES-7` `MERGE`)
- **Files:** `src/sql/binder/*` (new `merge.rs`, `row.rs`), `src/sql/ir/*`, `src/sql/opt/*`, `src/sql/planner.rs`, `src/sql/executor.rs`, `src/exec/pipeline/{agg/ (new stat.rs), window/}`
- **Design (as implemented):**
  1. **`AGG-5`:** `VAR_*` and `STDDEV_*` keep exact sums of `x` and `x²` in `ExactFloatSum`. This replaces the planned Chan's algorithm: merging running means depends on the merge order, which breaks the determinism contract (ENG-11). The cost is a larger state per group. `MODE() WITHIN GROUP (ORDER BY e)` keeps a frequency map per group, whose partial maps merge by adding counts. Ties take the value that sorts first. Variances also work in views: `RetractableMoments` keeps the same sums in `RetractableFloatSum` and shares the final step, so a view returns the same bits as its query. `MODE` is batch-only.
  2. **`QRY-3` (`DISTINCT ON`):** Lowers to `Filter(ROW_NUMBER() OVER (PARTITION BY k... ORDER BY ...) = 1)`. The leading `ORDER BY` expressions must be the keys, in any order. In a view, the `ORDER BY` only picks the rows and does not count as a sort of the result.
  3. **`QRY-4` (`USING` / `NATURAL` joins):** The binder emits the equi-join predicates and merges the columns: the left one, the right one for `RIGHT`, or `COALESCE(l.c, r.c)` for `FULL`.
  4. **`QRY-5` (subquery `ANY`/`ALL`):** `x op ANY (q)` generalizes `x IN (q)` to any comparison operator and uses the same semi, anti and mark joins. `x op ALL (q)` is `NOT (x inverse-op ANY (q))`, which gives the 3VL result for `NULL`s and empty subqueries.
  5. **`QRY-6` (Windows & Set Ops):** `NTILE`, `PERCENT_RANK` and `CUME_DIST` are expressions over existing window functions. `NTH_VALUE` is a new window function. Named windows and window `FILTER` are resolved in `binder/window.rs`. `INTERSECT ALL` and `EXCEPT ALL` count each row per side with the ordinary aggregate and repeat it with `generate_series`, so they spill and work in views without a new operator.
  6. **`QRY-7` (`AS [NOT] MATERIALIZED`):** `NOT MATERIALIZED` copies a non-recursive CTE into each reference, unless it has a volatile function. `MATERIALIZED` forces a `CteSpool` even for a single reference and keeps outer predicates out of the CTE.
  7. **`SES-3` (`SELECT ... INTO [TEMP] name`) & `SES-7` (`MERGE`):**
     - `SELECT ... INTO` binds as CTAS (`temp` or permanent), at the top level only.
     - `MERGE` joins source and target through the optimizer, carrying the target's `_row_id`. The executor reads the whole join before it writes, takes the first clause that applies to each row, and raises `Error::SqlExec` if two source rows would change the same target row.
     - Beyond the original plan: `WHEN NOT MATCHED BY SOURCE`, `DO NOTHING` and `RETURNING`. Not supported: subqueries in conditions and values, and `merge_action()`.

#### G7 Verification & Doc Gates
- **Tests:**
  - `tests/graph_sql_tests.rs`: **X4** (SCC pairs & coloring), **X5** (Borůvka MST), **X8** (per-source BFS via `LATERAL` recursive CTE), **X9** (incremental reachability & degree views with live insert/delete/update deltas & checkpoint/reopen recovery).
  - `tests/dbsp_circuit_tests.rs` & `tests/view_recovery_tests.rs`: full retraction/checkpoint/reopen tests for DBSP-2..6 (`FILTER`, `BOOL_*`, `BIT_*`, `ARG_MIN`/`ARG_MAX`, `ARRAY_AGG ORDER BY`, `FULL JOIN`, `LATERAL`, multi-branch/non-linear/mutual `FixedPointOp`).
  - Feature suites (`sql_query_tests.rs`, `sql_optimizer_tests.rs`, `sql_tests.rs`) for `DISTINCT ON`, `USING`/`NATURAL`, `ANY`/`ALL` subquery, `NTILE`/`PERCENT_RANK`/`CUME_DIST`/`NTH_VALUE`/named `WINDOW`, `INTERSECT|EXCEPT ALL`, `[NOT] MATERIALIZED`, `STDDEV`/`VAR`/`MODE`, `ROW`, `SEARCH`, early `LIMIT` stop, `SELECT INTO`, and `MERGE`.
- **Docs:** Update all affected `docs/*.md`, removing newly supported items from `docs/SQL.md §10` ("Not Supported").

---

## 6. Complete Requirement Traceability Matrix (All 56 Requirements)

| ID | Priority | Phase | Summary | Primary Code Touchpoints | Primary Verification |
| :--- | :---: | :---: | :--- | :--- | :--- |
| **REC-1** | P0 | G2 | Multi-branch Mode F recursive bodies | `binder/query.rs`, `ir/lower.rs`, `exec/pipeline/recursive.rs` | W2, `zz_recursion.rs` |
| **REC-2** | P0 | G2 (+G3) | Lift Mode F feedback restrictions (subqueries, preserved `LEFT`, `LATERAL`, `DISTINCT`) | `binder/query.rs`, `ir/validate.rs` | W2, W14, `zz_recursion.rs` |
| **REC-3** | P0 | G2 | Mode I `USING KEY` (+ `KEEP UNCHANGED` opt-in, `recurring.name`, `DuplicateRecursiveKey`) | `binder/{preprocess,query,scope}.rs`, `ir/mod.rs`, `exec/pipeline/{recursive,keyed_state}.rs` | W1, W3–W8, W11, W12 |
| **REC-4** | P0 | G2 | `max_recursion_rounds` & `max_recursion_rows`; remove thread-local test hook | `sql/settings.rs`, `error.rs`, `dbsp/view.rs`, `exec/pipeline/recursive.rs`, `tests/docs_tests.rs` | Limit tests, W10, `docs_tests.rs` |
| **REC-5** | P1 / P2 | G5 / G7 | `CYCLE` (1-col G5; multi-col G7) & `SEARCH` (G7) | `binder/{preprocess,query}.rs`, `ir/lower.rs` | X3, `zz_recursion.rs` |
| **REC-6** | P1 | G5 | Non-linear Mode F `UNION` recursion | `binder/query.rs`, `ir/{mod,validate}.rs`, `exec/pipeline/recursive.rs` | X1, X4 |
| **REC-7** | P1 | G5 | Mutual recursion (SCC groups + stratification) | `binder/query.rs`, `ir/mod.rs`, `exec/pipeline/recursive.rs` | X2 |
| **REC-8** | P2 | G7 | Nested recursion in Mode I & correlated `LATERAL` recursion | `ir/validate.rs`, `opt/decorrelate.rs`, `sql/planner.rs` | X4 (coloring), X5, X8 |
| **REC-9** | P2 | G7 | Early termination of `UNION ALL` under outer `LIMIT` | `sql/planner.rs`, `exec/pipeline/recursive.rs` | Path early-stop test |
| **TYP-1** | P0 | G3 | Bounded-depth nested arrays (`DataType::List { elem, depth: 1..=4 }`, `Copy`), literals/casts, `ARRAY(SELECT)` | `types.rs`, `sql/{types,expr}.rs`, `binder/expr.rs`, `index/key.rs`, `exec/join_core.rs` | W10, depth 1–4 & cap tests |
| **TYP-2** | P0 / P1 / P2 | G3 / G7 | `\|\|`, `array_*`, `a[i]`, `a[i:j]`, `cardinality`, `ANY`/`ALL`, `@>`/`<@`/`&&`, `array_distinct`/`sort` | `binder/expr.rs`, `sql/expr.rs`, `exec/vec_expr/{scalar,binary,predicates}.rs` | W10, differential parity |
| **TYP-3** | P0 | G3 | `generate_series` & `unnest ... WITH ORDINALITY` | `binder/scope.rs`, `ir/mod.rs`, `opt/decorrelate.rs`, `exec/pipeline/table_func.rs` | W14, `sql_query_tests.rs` |
| **TYP-4** | P1 | G4 | Persisted nested array columns (PAX `VarSlot`, WAL, CDC, `.run`, `.spine`) | `page/{pax_leaf,varlen}.rs`, `btree/mod.rs`, `wal/record.rs`, `cdc/codec.rs` | `recovery_tests.rs` |
| **TYP-5** | P2 | G7 | `ROW(a, b)` in comparisons and as `ARG_MIN`/`ARG_MAX` key (no run-time values) | `binder/{row,expr,aggregate}.rs`, `sql/expr.rs`, `exec/vec_expr/` | `sql_query_tests::g7_row_values_compare_like_postgres` |
| **FN-1** | P0 | G1 | Math functions (`POW`, `SQRT`, `LN`, `LOG*`, `ROUND`, `TRUNC`, `FLOOR`, `CEIL`, `SIGN`, `MOD`, `PI`, ...) | `sql/expr.rs`, `binder/{expr,aggregate}.rs`, `exec/vec_expr/scalar.rs` | W6, W9, W12, W13, W14, parity |
| **FN-2** | P0 | G1 | `GREATEST` / `LEAST` (ignore `NULL`, lossless branch unification) | `sql/{expr,types}.rs`, `opt/rewrite.rs`, `exec/vec_expr/scalar.rs` | Parity & null-rejection tests |
| **FN-3** | P1 | G3 | Pure-Rust XXH3-64 `hash64`, `random()`, `setseed()` | `exec/xxh3.rs`, `sql/{expr,settings}.rs`, `opt/rewrite.rs`, `dbsp/circuit/validate.rs` | W14, XXH3 official vectors |
| **FN-4** | P1 | G6 | Bitwise ops `&`, `\|`, `#`, `~`, `<<`, `>>`, `bit_count` | `sql/expr.rs`, `binder/{expr,budget}.rs`, `exec/vec_expr/{binary,scalar}.rs` | X6, parity tests |
| **AGG-1** | P0 | G1 (+G7 win) | Aggregate `FILTER (WHERE ...)` | `binder/{aggregate,hir}.rs`, `opt/rewrite.rs`, `exec/pipeline/agg/` | W13, W15 |
| **AGG-2** | P0 | G1 | `ARG_MIN` / `ARG_MAX` (`MIN_BY`/`MAX_BY`) with deterministic ties | `binder/aggregate.rs`, `exec/pipeline/agg/{acc,partials,sink}.rs` | W3, W11, X5 |
| **AGG-3** | P0 / P1 | G3 | `ARRAY_AGG([DISTINCT] ... [ORDER BY])` & `STRING_AGG` | `binder/aggregate.rs`, `exec/pipeline/agg/{acc,partials,sink}.rs` | W14, spill & order tests |
| **AGG-4** | P1 | G6 | `BOOL_AND`/`EVERY`, `BOOL_OR`, `BIT_AND`, `BIT_OR`, `BIT_XOR` | `binder/aggregate.rs`, `exec/pipeline/agg/{acc,partials,sink}.rs` | X6, spill tests |
| **AGG-5** | P2 | G7 | `STDDEV_*`, `VAR_*`, `MODE() WITHIN GROUP` | `binder/aggregate.rs`, `exec/pipeline/agg/stat.rs` | `sql_query_tests::g7_variance_and_mode_are_exact_across_threads_and_spills`, `view_recovery_tests::variance_views_forget_special_values_and_survive_overflow` |
| **QRY-1** | P0 | G3 | `LATERAL` derived tables & implicit lateral table functions | `binder/{scope,query}.rs`, `ir/mod.rs`, `opt/decorrelate.rs` | W13, W14, X8 |
| **QRY-2** | P0 | G1 | `RIGHT OUTER JOIN` & `FULL OUTER JOIN` | `binder/query.rs`, `opt/{decorrelate,rewrite}.rs`, `exec/pipeline/join/{build,probe,grace,nlj}.rs` | W5, W15, W16, Grace spill |
| **QRY-3** | P1 | G7 | `DISTINCT ON (...)` | `binder/query.rs`, `ir/lower.rs` | `sql_query_tests.rs` |
| **QRY-4** | P2 | G7 | `JOIN ... USING (...)` & `NATURAL JOIN` | `binder/query.rs` | `sql_query_tests.rs` |
| **QRY-5** | P0 / P2 | G3 / G7 | Quantified `ANY`/`ALL` (array G3, subquery G7) | `binder/{row,expr}.rs`, `ir/lower.rs`, `exec/vec_expr/predicates.rs` | W10, 3VL tests |
| **QRY-6** | P2 | G7 | `NTILE`, `PERCENT_RANK`, `CUME_DIST`, `NTH_VALUE`, named `WINDOW`, `INTERSECT/EXCEPT ALL` | `binder/{window,query}.rs`, `ir/lower.rs`, `exec/pipeline/window/` | Window & set-op tests |
| **QRY-7** | P2 | G7 | `AS [NOT] MATERIALIZED` CTE hints | `binder/{hir,query}.rs`, `ir/lower.rs`, `sql/planner.rs` | `sql_query_tests::g7_bag_set_operations_and_materialized_ctes` |
| **SES-1** | P0 | G1 | `SET`/`RESET`/`SHOW` session & `LOCAL` settings + Rust API | `sql/settings.rs`, `sql/mod.rs`, `binder/mod.rs`, `sql/executor.rs` | W16, `sql_transaction_tests.rs` |
| **SES-2** | P0 | G4 | Session-private ephemeral PAX temp tables (WAL-disabled, transactional DDL/DML, `ON COMMIT`) | `storage/buffer_pool.rs`, `btree/mod.rs`, `index/mod.rs`, `sql/temp_store.rs`, `exec/spill/manager.rs` | W16, crash cleanup, `concurrency_tests` |
| **SES-3** | P0 / P2 | G1 / G4 / G7 | `CREATE [TEMP] TABLE AS` (perm G1, temp G4), `SELECT INTO` (G7) | `binder/{preprocess,ddl}.rs`, `sql/executor.rs`, `db/catalog.rs`, `sql/temp_store.rs` | W16, `recovery_tests.rs` |
| **SES-4** | P0 / P1 | G1 / G4 | `TRUNCATE` (perm + plumbing G1; temp G4) | `binder/mod.rs`, `db/catalog.rs`, `sql/temp_store.rs` | W16, CDC/view retraction |
| **SES-5** | P0 | G1 | `UPDATE ... FROM` (multi-match error) & `DELETE ... USING` | `binder/dml.rs`, `sql/{planner,executor}.rs` | W16, Halloween & determinism |
| **SES-6** | P1 | G4 | `ALTER TABLE ... RENAME TO` (perm + temp, view guard, stamp invalidation) | `binder/ddl.rs`, `db/catalog.rs`, `sql/temp_store.rs`, `cdc/codec.rs` | W16, stamp invalidation |
| **SES-7** | P2 | G7 | `MERGE INTO ...` | `binder/merge.rs`, `sql/{planner,executor}.rs` | `sql_query_tests::g7_merge_applies_the_first_matching_clause` |
| **ENG-1** | P0 | G2 | Loop-invariant breaker hoisting & join orientation in steps | `opt/join_order.rs`, `sql/planner.rs`, `exec/pipeline/{plan,recursive,join/build}.rs` | `recursive_invariant_builds`, 100k path |
| **ENG-2** | P0 | G2 | Spillable `KeyedStateStore` & `KeyedStateLookupJoin` | `exec/pipeline/keyed_state.rs`, `exec/spill/spine/{probe,snapshot}.rs`, `sql/planner.rs` | W1, W3, W4, W7, W12, spill |
| **ENG-3** | P0 | G2 | Reusable step template, `FrontierBuf`, fused anti-probe, thin-frontier inline fast path | `exec/pipeline/{recursive,plan,spool}.rs` | ≤ 20 µs/round, 100k BFS < 5 s |
| **ENG-4** | P1 | G5 | Adaptive INLJ vs lazy-hoisted hash table via exact frontier size | `sql/planner.rs`, `exec/pipeline/{recursive,join/inlj}.rs`, `sql/settings.rs` | `graph-bench`, mode-switch tests |
| **ENG-5** | P1 | G5 | Semi-naive product rule for non-linear & mutual `RecursiveGroup` | `ir/mod.rs`, `sql/planner.rs`, `exec/pipeline/recursive.rs` | X1, X2 |
| **ENG-6** | P1 | G5 | Recursive cardinality + column NDV & heavy-hitter/max-frequency stats | `sql/opt/stats.rs`, `index/mod.rs`, `db/mod.rs`, `sql/temp_store.rs` | `sql_optimizer_tests.rs` |
| **ENG-7** | P0 | G3 | Vectorized `List` kernels, order/canonical keys, spill `.run` & recursive byte accounting | `exec/vec_expr/`, `index/key.rs`, `exec/spill/{memory,run_file/}`, `cdc/codec.rs` | W10, W14, `spill_tests.rs` |
| **ENG-8** | P1 | G6 | WCOJ (`MultiwayJoin`, Free Join over lazily built hash tries, HyperCube-partitioned spill) | `opt/join_order.rs`, `ir/mod.rs`, `exec/pipeline/multiway_join.rs` | W9, X7 (peak rows ≤ 2×(|out|+|in|)) |
| **ENG-9** | P2 | G6 | Frontier Bloom / min-max Sideways Information Passing | `exec/pipeline/{recursive,scan}.rs`, `exec/spill/run_file/bloom.rs` | `sip_rows_skipped` test |
| **ENG-10** | P1 | G5 | `EXPLAIN` recursion annotations, `EXPLAIN ANALYZE`, `SqlBatchStream` progress | `binder/mod.rs`, `sql/{planner,executor}.rs`, `exec/pipeline/{plan,recursive}.rs` | Telemetry & progress tests |
| **ENG-11** | P0 | G2 (+all) | Determinism contract across threads, batch sizes & spilling | `agg/acc.rs`, `exec/pipeline/{recursive,keyed_state}.rs`, `sql/executor.rs` | Full W1–W16 & X1–X9 matrix |
| **ENG-12** | P0 / P1 | G2 / G4 | Full memory governance + cancellation (G2) & `max_spill_bytes` (G4) | `exec/spill/{manager,memory,run_index}.rs`, `error.rs`, `dbsp/view.rs` | Limit & cancellation tests |
| **DBSP-1** | P0 | G2–G4 | Reject Mode I, temp tables, `random()`/`setseed()` in views | `opt/stats.rs`, `sql/views.rs`, `dbsp/circuit/validate.rs` | `dbsp_circuit_tests.rs` |
| **DBSP-2** | P1 | G7 | Deterministic scalars, arrays, `FILTER`, `BOOL_*`, `BIT_*` in views | `dbsp/ops/agg.rs`, `dbsp/circuit/{validate,lower}.rs` | X9, `dbsp_circuit_tests.rs` |
| **DBSP-3** | P1 | G7 | Retractable `ARG_MIN`/`ARG_MAX` & `ARRAY_AGG ORDER BY` spines | `dbsp/ops/agg.rs`, `dbsp/ops/mod.rs`, `dbsp/circuit/checkpoint.rs` | `dbsp_circuit_tests.rs`, `view_recovery_tests.rs` |
| **DBSP-4** | P1 | G7 | Multi-branch & lifted Mode F (`LEFT`/`Semi`/`Anti`) in `FixedPointOp` | `dbsp/ops/fixed_point.rs`, `dbsp/circuit/{lower,validate}.rs` | X9, `dbsp_circuit_tests.rs` |
| **DBSP-5** | P1 | G7 | `FULL`/`RIGHT` join & non-recursive `LATERAL` in views | `dbsp/ops/join.rs`, `dbsp/circuit/{lower,validate,checkpoint}.rs` | `dbsp_circuit_tests.rs` |
| **DBSP-6** | P2 | G7 | Non-linear & mutual recursion in `FixedPointOp` | `dbsp/ops/fixed_point.rs`, `dbsp/circuit/checkpoint.rs` | Incremental X1/X2 tests |
| **DBSP-7** | P2 (res.) | Post-G7 | Research boundary: Mode I lattice views remain rejected via DBSP-1 until declarative `MERGE` + DRed spec | `dbsp/circuit/validate.rs` | Rejection test preserved |

---

## 7. Acceptance Test Suite (`tests/graph_sql_tests.rs`) & Benchmark (`src/bin/graph-bench.rs`)

### 7.1 `tests/graph_sql_tests.rs` Architecture
- **Deterministic in-test graph generators** (zero external crates, seeded with `splitmix64`, capped at ≤ 10⁵ edges on local-disk temp dirs):
  1. `path(n)` (high diameter, stresses ENG-1 & ENG-3)
  2. `cycle(n)` (cycles & non-termination guards)
  3. `star(n)` (extreme hub skew, stresses ENG-8 & Grace skew)
  4. `grid_2d(r, c)` (multiple equal-length shortest paths, stresses Brandes W12 & `ARG_MIN` deterministic ties)
  5. `complete(n)` (`K_n`, dense triangles/4-cliques)
  6. `disconnected_union(...)` (multiple components, unreachable nodes, dangling PageRank mass)
  7. `erdos_renyi(n, p, seed)`
  8. `rmat(log2_n, edge_factor, seed)` (power-law degree skew, intentionally retaining self-loops & duplicate edges)
- **Reference Rust oracles:** Plain textbook BFS, Dijkstra/Bellman–Ford (with smallest-parent tie-break), Union-Find WCC, iterative PageRank/HITS, k-core peeling, DAG longest path, triangle/4-cycle/4-clique counters, DFS simple paths, deterministic label propagation, Brandes betweenness, Jaccard/Adamic–Adar top-k, XXH3-64 random walks, transitive closure, bipartite 2-coloring, Kosaraju SCC, and Borůvka MSF.
- **Matrix execution harness:** Every workload runs under `(worker_threads = 1, normal mem)`, `(worker_threads = 4, normal mem)`, and `(worker_threads = 2, tight mem forcing spill)` asserting exact multiset equality (or documented `1e-9` tolerance for iterative float relaxation like W5/W6), `db.memory_manager().used_bytes() == 0`, and `db.spill_manager().active_file_count() == 0` after every query.

### 7.2 `src/bin/graph-bench.rs` Non-Regression Gates
- Built in Phase G5 and extended with W9/X7 WCOJ verification in Phase G6.
- Default scale: `2^16` vertices, `2^20` edges (RMAT & grid), run under `TMPDIR` (local disk).
- Enforces the resource-safety check (`estimated_footprint <= min(free_ram, free_disk) / 2`) before creating files.
- Non-regression checks:
  - **ENG-1:** `invariant_builds` constant independent of round count; path-graph BFS scales linearly with `|V| + |E|`.
  - **ENG-3:** 1-row frontier mean round time ≤ 20 µs (`worker_threads = 1`); 100k-round path-graph BFS < 5 s.
  - **ENG-4:** Local/short-hop BFS on large indexed `edges` avoids full `|E|` hash build (`inlj_rounds == rounds`, `invariant_builds == 0`), while full-graph BFS transitions automatically to hash build once the expected index fetches exceed `θ * |E|`.
  - **ENG-8:** W9 triangle count on RMAT selects `MultiwayJoin` with peak intermediate rows ≤ `2 × (|output| + |edges|)`.

---

## 8. Key Risks & Mitigations

| Risk | Affected Phases | Mitigation Built Into Plan |
| :--- | :---: | :--- |
| **`DataType` wire-tag drift across codecs** (7 independent `as u8` sites) | G3, G4 | Centralize `DataType::encode`/`decode` in `src/types.rs` and grep-verify zero remaining `as u8` / `from_u8` casts on `DataType` in G3 before proceeding. |
| **Unaccounted memory in nested `ListArray` slices** | G3, G4 | Fix `add_array_memory_dedup`, `logical_array_bytes`, `retain_shared_batch_reservation`, and `RunFile` row-bound estimators recursively in G3; gate with tight-memory spill tests asserting `used_bytes() == 0`. |
| **Exponential nested-array blowup (`depth = 4`)** | G3, G4 | Enforce `MAX_LIST_DEPTH = 4` at bind/decode time and count **total nested elements** across all levels against `MAX_ARRAY_ELEMENTS = 1 << 24` in constructors, `||`, `ARRAY_AGG`, and `Value::decode`. |
| **`FULL OUTER JOIN` silent drops in Grace mode / decorrelation** | G1, G7 | Explicitly preserve NULL build keys and `(Some(build), None)` partitions in Grace mode; force `D` pushdown into BOTH sides of `Full` in `decorrelate.rs`; differential-test `FULL JOIN` against NLJ oracle in RAM + forced Grace spill. |
| **Mode I snapshot violation or stale `recurring` reads under spill** | G2 | Strictly separate round `i` read snapshot (`S_i`) from post-round upsert (`S_i -> S_{i+1}`); validate with W5 (PageRank), W7 (k-core), and W12 (Brandes) under forced low `memory_limit_bytes`. |
| **Temp table crashes / cross-session leakage / view contamination** | G4 | Tag temp `TableId`/`IndexId` with `TEMP_ID_BIT`, stamp `PreparedStatement` with `session_id`, reject temp tables in views/CDC, register `t_*.pax` in `is_spill_file_name`, and verify with crash-simulation + `--release` concurrency tests. |
| **Free Join trie memory explosion on skewed RMAT graphs** | G6 | Charge lazy sub-tries to `QueryMemoryAccount`, spill via HyperCube partitioning when build inputs exceed budget, and assert peak intermediate rows ≤ `2 × (|output| + |inputs|)` on RMAT W9/X7. |
