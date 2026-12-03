# Independent SQL review of a209c47

Reviewed exact detached commit at `/tmp/fdb-audit-a209c47`. No application code was changed.

## Scope and method

Read the entire target `docs/IMPLEMENTATION_PLAN.md`; reviewed changes in `src/sql/{binder,planner,executor,join,mod}.rs` and `src/bin/fdb-sql.rs`, plus existing scalar expression/numeric coercion, transaction write-statement behavior, database uniqueness calls, and all four new SQL integration tests. Traced bind -> prepare stamps -> transaction admission -> query/DML execution -> storage calls and RETURNING.

Covered new primary/unique DDL; CREATE/DROP/SHOW INDEX; leftmost equality/range selection; minimal projection remapping and system-column slots; deduplication and MVCC predicate recheck; full-width UPDATE/DELETE staging; INNER/LEFT/multiway index join offsets; constant and correlated probes, right-local predicates and complete ON recheck; targeted and targetless conflict inference; EXCLUDED binding; WHERE; RETURNING; within-statement cardinality; explicit write failure handling; prepared index invalidation and CLI wiring.

## Independently exercised behavior

- CLI three-way `a JOIN b ON a.k=b.id JOIN c ON b.k=c.id` with two unique right indexes: correct projected outputs and SHOW INDEXES.
- 128 differential query pairs comparing an indexable join (`a.k=b.id` or `a.k=b.k`) with equivalent expression-key join (`...=b.id+0` or `...=b.k+0`, preventing the index probe). Both INNER and LEFT, unique/nonunique keys, NULLs, residual ON expressions, outer and right WHERE predicates, COUNT, projected arithmetic, `_row_id`, `_weight`, deterministic order. All pairs matched. The target CLI binary and ephemeral `/tmp/fdb-sql-review-differential` database were used; no source changes.
- Confirmed deferred UNIQUE declarations are accepted but enforcement remains immediate (detail below).

## Confirmed boundary defect for parent triage

### SQL-01 — Deferred constraint characteristics silently discarded

Severity: Low (unsupported syntax/semantics boundary). Confidence: High.

References: target `src/sql/binder.rs:502-513` and `636-678` (new UNIQUE binding); primary branches likewise discard `characteristics`. The sqlparser AST exposes `characteristics`, including `deferrable` and `initially`; the new bound index specification stores only name/columns/unique/primary. DDL therefore reports success for deferred uniqueness while the resulting database uses an immediate unique index.

Concrete scenario:

```sql
CREATE TABLE t(id INT UNIQUE DEFERRABLE INITIALLY DEFERRED);
INSERT INTO t VALUES (1),(2);
BEGIN;
UPDATE t SET id=2 WHERE id=1;
-- Intended later: UPDATE t SET id=1 WHERE _row_id=2; COMMIT;
```

Observed: CREATE TABLE succeeds, but first UPDATE returns UniqueViolation, preventing a valid temporary duplicate during a deferred transaction. A complete deferred implementation is outside the stated index plan; the appropriate minimal fix is to reject unsupported deferred characteristics at bind time (as the new code already does for NULLS NOT DISTINCT and partial indexes). Suggested test: inline and table-level UNIQUE/PRIMARY declarations with DEFERRABLE INITIALLY DEFERRED must either fail at DDL with an explicit unsupported error or support transaction-end validation. Parent should decide whether to promote this limited syntax acceptance to a final finding; the earlier version ignored UNIQUE entirely, so this is not evidence that previously supported deferral regressed.

Also observed CREATE INDEX ... USING HASH accepted and stored as a B+ tree; this is a related unsupported-option validation concern, not a result correctness finding.

## Plan compliance and test quality

| Requirement | Assessment |
| --- | --- |
| ADR-7: synchronous SQL and existing OLTP fast paths | Preserved by inspection; no async dependency added; exact RowId fast paths precede index selection. |
| ADR-8: leftmost-prefix IndexScan with MVCC recheck | Implemented; predicates retained and compact projections include their columns. Numeric/signed-zero family delegated to parent for independent probing. |
| ADR-8: IndexNestedLoopJoin | Implemented; right index chosen by leading equi-keys, complete ON retained for recheck, unmatched LEFT rows padded. 128 differential pairs passed. |
| ADR-8: ON CONFLICT with DBSP consistency | Executor wiring implemented, target index stamps and proposed/existing row layouts consistent; database delta dispatch inspected via existing transaction paths. New test compares a live group-by view with recomputation. |
| Verification matrix: PK/UNIQUE, backfill, drop | New lifecycle test exercises ordinary PK/null/distinct-NULL semantics, duplicate backfill failure, reopen and metadata. No broad deferred/options validation. |
| Verification matrix: cross-numeric scans | Ordinary int/fractional/out-of-range examples exist; no comprehensive float-bit matrix. Parent covers this independently. |
| Verification matrix: prepared invalidation | IndexScan drop case tested; no corresponding dropped INLJ/upsert target cases, despite shared stamp code. |
| Verification matrix: upsert | Positive EXCLUDED/WHERE/RETURNING, targetless DO NOTHING, cardinality rollback, explicit rollback, INSERT SELECT and live group-by comparison. Missing conflicts on multiple distinct UNIQUE keys, stale snapshot/concurrent conflict policy, nullable composite targets, primary-key-changing upsert and indexed-key updates after rollback. |

## Architecture, security and remaining uncertainty

- No authentication/authorization boundary or network endpoint exists in these SQL changes; this is an in-process embedded database API and local CLI. SQL index creation uses catalog IDs, not user-provided filenames. No new authentication bypass was identified.
- `coerce_index_eq_value` and range coercion sit in `sql/join.rs` although also consumed by scans; a neutral shared SQL index helper module would make ownership clearer. This is maintainability advice, not a functional defect.
- New tests are four large scenario tests, which combine unrelated failures and leave edge-case permutations sparsely covered. Ordinary positive EXPLAIN assertions alone do not prove semantic equivalence; the differential probes supplement them.
- Concurrent ON CONFLICT probe/insert atomicity and concurrent vacuum/index deletion were handed to the DB/concurrency reviewer; no independent SQL uniqueness-corruption claim is made here.
- Exhaustive SQL AST combinations, fault injection, external SQL conformance and load/latency benchmarking were not completed by this reviewer. Existing unsupported SQL forms in unchanged code were not treated as introduced findings.

## Second bounded pass: requirement/test/API audit

The second pass used the parent's R01-R42 matrix and independently read all five index integration tests, the added concurrent contention test, key/page/WAL unit tests, new public facade methods and types, and unchanged statement-failure and numeric-comparison paths.

### Confirmed catalog-publication defect (duplicate of DB-02)

Independent reproduction found that CREATE INDEX inserts its handle into the live catalog at `src/db.rs:568-574` before `persist_catalog_locked()` at `577`; serialization failure leaves the failed index installed. With an 8 KiB page and a 9,000-character index name, `create_index(..., unique=true)` returns `PageFull(PageId(1))`, but `index_exists` is true and duplicate keys are rejected in the live handle. Reopen loses the unpersisted index and accepts duplicate keys. Exact output from the standalone target-library reproduction:

```text
create result=Err(PageFull { page_id: PageId(1) })
index_exists after error=true
first insert=Ok(RowId(1))
duplicate before reopen rejected=true
index_exists after reopen=false
duplicate after reopen accepted=true
```

Reproduction source: `repro_catalog_publication.rs` alongside this report. This is independently confirmed and merged into parent DB-02, not an additional distinct defect. The analogous new `create_table_with_indexes` code publishes the table and indexes at `420-435` then persists at `438`. Backfill errors have explicit cleanup at `559-564`; catalog publication errors do not. R21 therefore fails failure atomicity. Recommended direction: serialize a candidate catalog before publishing; publish only after durable installation, and clean up allocations on any prepublication failure, with clear recovery-only behavior for uncertain I/O failures. Regression should force catalog PageFull without disk-fault machinery, assert no failed table/index exists, assert ordinary later catalog operations still work, and reopen to verify identical metadata.

### Requirement status recommendations

| Parent ID | Independent disposition |
| --- | --- |
| R07 | Implemented and inspected: synchronous pipeline retained, RowId point paths still chosen before secondary-index planning. |
| R10 | Implemented on SQL paths: IndexScan deduplicates candidate IDs and rechecks every local predicate; INLJ deduplicates per outer row, fetches visible base row and rechecks full ON plus right filters. Database maintenance defect is separate. |
| R12 | Implemented for advertised leading equality/range/ BETWEEN forms. Parent's signed-zero counterexample makes numeric correctness partial. |
| R13 | Ordinary semantics independently verified by 128 differential pairs plus a three-way join. Numeric comparator inconsistency remains the parent's cross-cutting finding. |
| R14 | Advertised ordinary upsert forms wired and covered; constraint drift/failure atomicity depends on database lifecycle. Deferred constraint syntax not advertised and should remain a limitation, not completion-blocking planned functionality. |
| R15 | IndexId/IndexDef/typed errors and encoding added. IndexDef validation checks columns, uniqueness/primary flags and nullability; no new API-level authentication requirement. |
| R21 | Failed: confirmed DB-02 catalog publication after serialization failure. Ordinary duplicate-key backfill failure cleanup is tested, but not catalog PageFull/publication. |
| R23 | Advertised DDL implemented; unsupported DEFERRABLE/USING clauses accepted without matching semantics, identified separately as limitations. |
| R24 | Explicit target index IDs are stamped for scans, joins and targeted upserts; table/schema stamps retained. Targetless ON CONFLICT resolves current unique indexes at execution time and carries no fixed index stamps; document this distinction. |
| R25 | Unit coverage is partial evidence, not proof: Float32 nonzero order is not explicitly tested and the VarChar branch is not directly ordered in the all-scalar unit test; shared encoding reduces but does not eliminate the gap. Float signed-zero test asserts canonical equality without consulting SQL comparator, allowing the actual contract mismatch to pass. |
| R27 | Test named multi_level inserts 1,200 roughly 60-byte keys at 8 KiB and never asserts height. It does not force an internal-node split; storage reviewer agreed. Internal splits are checked only as isolated page-unit operations, so root growth/propagation/WAL integration beyond root+leaves is not guaranteed by tests. |
| R28 | Tests exercise old snapshot recheck and vacuum sequentially, not the concurrent key-liveness/delete race found by database review. |
| R29 | Ordinary DDL/numeric/EXPLAIN/invalidation cases exist. Missing signed-zero/cross-type full matrix and catalog capacity failure. |
| R30 | Positive joins and upserts are well represented; independent join differential cases broaden coverage. Missing INLJ/upsert drop invalidation, multiple conflicting UNIQUE constraints, nullable composite targets, primary-key-changing upsert and concurrent upsert policy. |
| R33 | Index recovery test reopens without explicit checkpoint and checks several sample keys, dropped metadata and verifier. It uses object drop, not process kill/power-loss injection, and does not check every recovered key; existing recovery suite remains relevant but has no explicit new index assertions. |
| R35 | Existing SQL suite remains regression evidence, not a guarantee of query-plan equivalence after adding indexes. Differential indexed/unindexed tests should cover all comparison types, joins and DML. |
| R36 | New contention test races inserts and indexed reads, then runs VACUUM and CHECKPOINT after writers/readers finish. Existing HTAP maintenance concurrency is unindexed. These separate tests do not exercise indexed maintenance/write interactions concurrently. |
| R38 | Correctness tests contain no throughput or latency acceptance thresholds. No substantiation of historical quantitative OLTP figures or new-index cost claims was performed. |
| R39-R42 | Explicit future work at target commit; not missing implementation of this commit. Current workspace's later hint-sweeper/group-commit changes must not be used to satisfy target requirements. |

### Public API and deployment compatibility observations

`IndexId`/`IndexDef` and the public `index` module are additive. Public struct `PreparedStatement` gains `index_stamps`; public BoundStatement/PhysicalPlan/QueryNode variants gain fields and new variants. External Rust consumers constructing these structs or exhaustively matching those enums require source updates. This is an intentional API expansion at crate version 0.1.0, not evidence of an unnoticed runtime bug. On-disk format v2/legacy handling is owned by storage review.

`index_get`/`index_scan_range` explicitly return raw candidates and require caller MVCC/predicate recheck; tests correctly demonstrate stale entries, but names can encourage treating them as visible row APIs. The raw byte encoding helpers and low-level index handles are public. Keep this contract visible in owned as well as borrowed facade rustdoc and user examples. No caller-supplied SQL identifier becomes a filesystem path; no secret, network endpoint, or user identity surface was introduced. Identifiers and unsupported options are input-validation/API consistency concerns, not a new authorization boundary.

### Maintainability and remaining verification gaps

Inline and table-level primary/unique binding duplicate nullability, naming, index specification and unsupported-option validation logic. New indexed table creation duplicates ordinary table construction and uses the same publication-before-persistence pattern; shared candidate-catalog construction would reduce divergent cleanup behavior. Statement-level upsert execution has 11 arguments and mixes candidate probing, conflict policy, existing/proposed row shaping and RETURNING; refactoring can clarify these contracts after correctness repairs.

No new finding is inferred solely from missing coverage. The confirmed catalog defect, signed-zero mismatch and maintenance findings require targeted regressions. Independent SQL investigation did not reproduce additional ordinary-result defects. Unverified areas remain exhaustive AST options, external SQL conformance, process/power-loss fault matrices, all failure-injection points, performance scaling, and rare concurrent interleavings beyond the reviewed races.
