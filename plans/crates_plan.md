# Implementation plan for the crate without storage

- **Specification** — [A crate for SQL, execution and views without storage](../specs/crates.md), steps 1 to 7 and decisions C1 to C5
- **Starting point** — `5025b4a`. The code is the same as at `0958c5a`, on which the specification is based
- **Results** — Record them in [`crates_results.md`](crates_results.md), see [section 14](#14-recording-progress)

## 1. Phases

| Phase | Deliverable | Step of the specification | Depends on |
| --- | --- | --- | --- |
| Q1 | Baseline, test of the layers, small things moved down | 1 | — |
| Q2 | Queries separated from other statements in the binder | 2, first half | Q1 |
| Q3 | Rights and ordinary views without the database in the binder | 2, second half | Q2 |
| Q4 | Planner split, `PlanCatalog` | 3 | Q2 |
| Q5 | `TableAccess`, storage operators separated | 4 | Q4 |
| Q6 | Spilling, helper threads, test hooks. No exceptions are left | 5 | Q3, Q5 |
| Q7 | The files move to `crates/fdb-query` | 6 | Q6 |
| Q8 | `LocalView` without parameters | 7 | Q7 |
| Q9 | Parameters, checking SQL without rows | 7 | Q8 |
| Q10 | Comparison with fdb, sandbox, benchmarks, documentation | 7 and [section 9](../specs/crates.md#9-done-when) | Q9 |

**Q1 to Q6 change nothing that a user of fdb can see.** Each phase leaves the full test suite passing and
is one commit, Q1 better one per moved thing. Q3 is a phase of its own because it is the only one in
which a mistake could show hidden rows, and it gets its own review.

**Q7 needs a moment without other open work.** The branches `frt-f8`, `frt-f9` and
`fix/n1-compaction-overflow-retirement` contain nothing that `main` does not have, so today nothing is
in the way.

If FRT wants to begin earlier, Q8 and Q9 can come before Q7, inside `fdb`. The plan does not assume it.

## 2. Decisions

C1 to C5 are determined in the specification. The code raises seven more questions that it leaves open or
answers differently. The plan follows the "Plan" column. **All seven are determined, as proposed,** since
2026-12-24. [The results](crates_results.md#2-decisions) say which are implemented.

| # | Specification | Plan | Reason |
| --- | --- | --- | --- |
| P1 | `profile.rs` stays in fdb, since only tests use it | Its probes move behind `test-hooks`. Its 11 tests stay | 34 files that move call the probes in test builds. Without them, they would not compile |
| P2 | `TableAccess` returns a `BoxedSource` | The same, and a source finds the transaction again through the context: `TableAccess: Any`, implemented by `OwnedTransaction` itself | A `BoxedSource` must be `'static`, so it cannot borrow the transaction. A stream also lives longer than one context, which is rebuilt for every batch |
| P3 | Parts of `hir`, `preprocess` and `mod` in `binder/` move | The other statements get a folder of their own, `src/sql/statement/`, already in Q2 | All ten files of queries begin with `use super::*`. As long as both kinds share one parent, no test can see what a file uses |
| P4 | A bound parameter gets an optional type | The type is kept in `HirExpr` **and** `MirExpr`, and the check of a circuit accepts typed parameters if it is asked to | Types are inferred again after binding. Checking with `NULL` or an example value instead would let the optimizer remove what should be checked |
| P5 | An `apply` that needs too much memory is refused | First merge the state and try once more, as fdb does | Otherwise a `LocalView` refuses changes for which the same view in fdb still has room |
| P6 | Changes are passed by the name of a table | A declared table that the view does not read is ignored. A name that was not declared is an error | The specification wants the same changes applied to all views of a frame |
| P7 | Five traits, and `fdb` does not change for its users | A sixth, small one, `ExecResources`, for the memory, spill manager and pool of an `ExecContext` | `ExecContext::new(&db, &txn, …)` is public, and `vectorized_exec_tests.rs` calls it. With this trait, such calls still compile |

## 3. What the code imposes

Checked at `5025b4a`, by reading and with a script that resolves `crate::`, `super::` and nested `use`.

| Fact | Consequence |
| --- | --- |
| 36 files that move name something that stays, not counting the probes. For 18 of them, it is only the codec of `cdc/`. | Moving `EncodedKeys` and the columnar block solves half at once (Q1). |
| `preprocess.rs` uses `Database` and `SessionCatalog` without naming their modules, through `use super::*`. | A test that only looks for paths would pass although the dependency is there. See P3 and the rules in Q1. |
| Ordinary views are bound with `OrdinaryCatalog`, not with `SavedCatalog` as the specification says. The latter is for materialized views and allows no ordinary views inside. | Q3 returns `OrdinaryCatalog`. |
| The limits for nested views are checked before the rights of the creator are looked up. | The catalog returns the definition first, and the catalog to bind it with only on request. |
| [`scope.rs`](../src/sql/binder/scope.rs) turns the errors of a nested view into others in three cases, one of which asks the database again, and `expand_view` has done so before. | They become one method of the catalog. Which case applies depends on `exceeded`, which the binder knows and passes on. |
| `BoundQuery` contains `ViewTableBinding`, `ViewId` and whether a view is plain. | These small types move too. |
| `SourceDesc::IndexScan` decides again when it runs whether to read the table instead. It needs an estimate from the index. | The whole decision belongs into `index_scan` of fdb (Q5). |
| `ExecContext::new` takes `&Database` and `&OwnedTransaction`. It is public, but `fdb-query` cannot name either type. Its methods `db()` and `txn()` are public too. | The constructor takes traits instead (P7). `db()` and `txn()` go away. Nothing in `tests/`, `src/bin/` or FRT calls them on a context. |
| `ExecutionConfig::validate` calls `dbsp/step.rs`, which stays because it reads the CPU clock. | fdb does this check itself when it opens a database (Q1). |
| `BoundViewPlan::bind` rejects and rewrites queries before a circuit is built: `USING KEY`, `ORDER BY` for `DISTINCT ON`, options of the optimizer, names, anchors of recursions. | A `LocalView` needs exactly the same. This part becomes one function in `fdb-query` that both use (Q8). |
| RAM-only state exists already: `with_ram_only_state`, `seal_ram_only` and `SpillManager::refusing`. | A `LocalView` uses the refusing manager for everything from the start. No new code. |
| `CommitMergeBudget` spreads merging over commits. `prepare_or_evict` merges and tries again. Both are used only from `dbsp/view.rs`. | `apply` needs both. Otherwise a `LocalView` has slower single steps than fdb and refuses earlier. |
| `stack.rs` asks `stacker` for the free stack. Without `/proc/self/maps`, the main thread gets no answer, and each check that is not nested maps 2 MiB. | Enter one segment at the start of `create` and `apply` (Q8). |
| FRT uses fdb as a Git dependency on `main`, among others `fdb::exec::batch::rows_to_record_batch` and `fdb::index::key::encode_scan_bounds`. | Cargo finds a second package in the same repository. FRT's build is a check of the old paths (Q7). |

## 4. Q1 — Baseline, layers, small things

1. **Baseline.** Record the number of tests per binary, and `pax-bench`, `live-view-bench` and
   `rights-bench`, four rounds each with the release profile. The last comparison ran with LTO off and
   differed by up to 16% between versions, so the variation of each case is needed as well.
2. **`tests/layer_tests.rs`** with a list of the files that will move. For each it resolves `crate::`,
   `super::`, `self::`, nested `use` and names exported at the root, and fails if one leads to a module
   that stays. Three more rules, because the paths alone do not show everything:
   - `use super::*` is only allowed if the parent moves as well.
   - No file that stays has an inherent `impl` for a type that moves.
   - Every file in the folders of `exec`, `dbsp`, `sql`, `index` and `cdc` is on one of two lists, so that a
     new file needs a decision.

   Exceptions are listed by file and name. **An exception that is no longer needed fails the test,** so
   the list can only shrink. A second list has the lines that connect both parts of a module, such as
   `mod cursor;`. They disappear in Q7.
3. **Move down:** `EncodedKeys`, the columnar block and its encoding from `cdc/codec.rs` to
   `exec/block.rs`. `RowConflict` and `ConflictKind` to `error.rs`. `StatementKind`, `RelationId`,
   `ViewRefreshMode` and `ViewTableBinding` to `types.rs`. `RowIdBounds` to `exec/pipeline/scan.rs`.
   The encoding of `RelationId` for subscriptions becomes functions in `ingest/`.
4. **Split** `exec/mod.rs`: cursors over pages go to `exec/cursor.rs`, which stays. In
   `sql/opt/stats.rs`, the implementations for `Database` and `SessionCatalog` and `CatalogStats` go to
   `sql/stats.rs`, which stays.
5. The method of `TableSchema` in `cdc/subscription.rs` becomes a function. `Database::open` checks
   whether time limits are supported.

Old paths stay valid through `pub use`. No stored bytes change.

**Exit check.** The test of the layers passes, and its exceptions are only in `binder`, `planner.rs`,
`pipeline` and `spill`, plus the probes. For each rule, a small wrong file in the test itself is found. A
database written at `5025b4a` opens and verifies.

## 5. Q2 — Queries and other statements

Only moves code. No behaviour changes.

1. Create `src/sql/statement/` for everything that is not a query: `ddl`, `dml`, `merge`, `trigger`,
   `user`, `user_dml`, `view_dml`, `rights`, `kind`, `ordinary`, and `bind_statement` from `mod.rs`.
2. Split `hir.rs`: `BoundStatement` and all types for writing go there, with the ones that name rights and
   triggers. Relations, expressions and `BoundQuery` stay in `binder/`.
3. Split `preprocess.rs`: `parse_single_statement`, the extensions of CTEs and the budget stay in
   `binder/`. Own commands, options and splitting scripts go to `statement/`.
4. Split `catalog.rs`: the trait stays, `SavedCatalog` and the implementations go.
5. `is_plain_select`, `has_limit_all`, `QueryBindings` and `ExpandedView` belong to queries.
6. `reject_ordinary_sources` becomes a function.

`fdb::sql::binder` exports both parts.

**Exit check.** The only exceptions left in `binder/` are the ones for Q3: `ordinary_database`,
`registered_view` and `ReadAccess`. `git diff --color-moved` shows no changed function bodies except for
paths. All tests pass unchanged.

## 6. Q3 — Rights and ordinary views in the binder

1. **`ReadAccess` as plain data** in `binder/catalog.rs`: the `RelationId`, the visible columns (or all)
   and the condition. `rights/` creates it. `rights/policy.rs` keeps using the right itself, since it
   needs more than that. A right with a condition that was not bound stays an error and never becomes
   "no condition".
2. **Ordinary views.** Replace `ordinary_database()`:

   ```rust
   /// The definition of an ordinary view. The binder checks its limits before using it.
   fn ordinary_view(&self, name: &str) -> Option<Arc<OrdinaryView>> { None }
   /// What to bind it with: the tables as they were, and the rights of its creator.
   fn view_catalog(&self, view: &OrdinaryView) -> Result<Box<dyn RelationCatalog + '_>>;
   /// What the statement gets to see if binding the view failed.
   fn view_error(&self, view: &OrdinaryView, failure: ViewFailure) -> Error;
   ```

   `ViewFailure` has the error, whether a limit was exceeded and whether the statement itself is
   restricted. The conversions of `expand_view` and of `scope.rs` both go there, in the same order.
3. **`registered_view`** gets no default anymore. Each catalog answers it.
4. `read_access` is still called before anything else, so that a hidden relation fails like a missing one.
5. The stamps for prepared statements do not change. They come from the caller, not from `ReadAccess`.

**Exit check.** `permission_*_tests.rs`, `src/db/tests/rights.rs` and `src/rights/` pass **without any
change to their files**. A new test records the text of every error for hidden, denied, revoked, too
deeply nested, dropped and replaced views, for the host and for a user, on a copy of `5025b4a` and on Q3.
Both lists are equal. Remove each of these once and see a test fail: the check that a name was looked up
twice, the condition, the list of columns, hiding `_row_id`, `view_error`. Then a review of this commit
alone, with `/security-review`.

## 7. Q4 — Planning

1. `sql/planner.rs` keeps the way from a `PlanGraph` to a `PipelinePlan`: `PhysicalLowerer` and its
   helpers. Statements, `PreparedStatement`, `PhysicalPlan`, stamps, `PointGet` and `explain_dbsp_query` go to
   `sql/statement_plan.rs`.
2. Add `PlanCatalog` as specified. The part that moves calls only two methods of its
   catalog, `list_indexes` and `table_schema`, and passes it on to the steps of recursions.
3. `lower_graph_to_pipeline_plan` takes `&dyn PlanCatalog` and returns the index stamps, so that fdb
   checks them.
4. `optimize`, planning and `reconcile_output_columns` become one function, `plan_query`. fdb uses it, and
   later the tests in `fdb-query` do.

**Exit check.** No exceptions in `sql`. `EXPLAIN` of every query in `sql_optimizer_tests.rs`,
`sql_query_tests.rs` and `graph_sql_tests.rs` has the same text as at `5025b4a`. Planning in `rights-bench`
(statements as text) is not slower.

## 8. Q5 — Running

1. Add `TableAccess` with `TableScan`, `IndexScan` and `IndexJoin` as specified, and `Any` as a supertrait
   (P2). `OwnedTransaction` implements it. Its statistics are those of `txn.catalog()`, so that temporary
   tables are included.
2. In `ExecContext`, `Option<&dyn TableAccess>` replaces the database and the transaction. `tables()` replaces
   `db()` and `txn()`. `new` takes `&impl ExecResources` and `&dyn TableAccess` in the places of the two
   (P7). `Database` implements `ExecResources`, and so does an `Arc` of anything that does, because callers
   pass `&Arc<Database>`.
3. `PaxMorselSource`, `IndexScanSource` and `join/inlj.rs` go to `src/exec/storage/`, which stays. A
   function there finds the `OwnedTransaction` in the context, once per batch. If it is not one, that is an
   error and not a panic.
4. `build_source` and `build_ops` in `plan.rs` call the trait. `project_output` becomes the `true` that
   `scan` returns. The choice between index and table at run time moves into `index_scan`.
5. `SpineScanSource` stays with the operators and calls `view()`. In fdb that is `prepared_view`, with its
   check for revoked rights.
6. `estimate_inner` in `recursive.rs` asks `table_stats` of the context.
7. For tests without storage, a `TableAccess` over rows in memory, in `fdb-query` behind `test-hooks`.

**Exit check.** No exceptions in `exec/pipeline` except `pool.rs` and the probes. `EXPLAIN ANALYZE` counts the
same rows as before. The tests of temporary tables, of streams that outlive a statement and of revoking
rights during a scan pass, and `vectorized_exec_tests.rs` is unchanged. `pax-bench` and `live-view-bench` are within 3% of the baseline, or within its
variation. `cargo test --locked --release --test concurrency_tests` passes.

## 9. Q6 — Spilling, helper threads, test hooks

1. **`SpillAccounting`** in `exec/spill/`:

   ```rust
   pub trait SpillAccounting: Send + Sync + Debug {
       fn is_limited(&self) -> bool;
       fn grow_temporary(&self, bytes: u64) -> Result<()>;
       fn shrink_temporary(&self, bytes: u64);
       /// For a file that stays. The result is held until its bytes are written.
       fn grow_kept(&self, bytes: u64) -> Result<Box<dyn Any + Send>>;
   }
   ```

   The last one is not in the specification. Checkpoints of views write runs that count as files of
   views, not as temporary ones, and `Growth` has to live until they are written.
2. **Helper threads.** `ExecThreadPool` gets an optional function that is called on the thread that
   starts a stage and returns what each helper enters. fdb uses it for `Reserve`. The pool of
   `for_spill_eval` has none, as it has no database.
3. **`test-hooks`** (P1). `#[cfg(test)]` becomes `#[cfg(any(test, feature = "test-hooks"))]` for what fdb's
   tests use: the probes, `refuse_nth_admission` and its relatives, `TestOpHooks`, `files_refused`,
   `SpillManager::ephemeral`, the counters for keys. Everything else stays `#[cfg(test)]`. In Q6 the feature
   belongs to `fdb` and nobody switches it on.
4. The counting allocator goes to a file of its own that both crates can include. Each declares it as its
   global allocator for unit tests.
5. **Tests that open a database** go to files that stay. They are in `exec/profile.rs`,
   `pipeline/scan.rs`, `pipeline/recursive.rs`, `pipeline/read_sweep_tests.rs`, `join/tests.rs` and
   `opt/stats.rs`. The specification does not name the first. Tests in the same files that need no database
   stay with their code.
6. **A rehearsal of Q7** in a copy under `/var/tmp`: move the files with the script, count the names that
   must become `pub`, and compile. Fix in the repository what fails for another reason than visibility.

**Exit check.** The list of exceptions is empty. The copy compiles, also its tests. `size_limit.rs`,
`spill_tests`, `view_recovery_tests` and `file_mode_tests` pass. A parallel stage under `Reserve::Release` may
still use the reserve on every helper: remove the function and see that test fail.

## 10. Q7 — Move the files

One commit, made by a script that is kept in the results until it is no longer needed. It contains only moved
files, `use` lines, visibility, `Cargo.toml` and paths in documents.

1. `Cargo.toml`: a workspace with both members **and both as `default-members`**. `fdb-query` depends on
   Arrow, `sqlparser`, `stacker` and `getrandom`. `fdb` keeps `libc` and switches on `test-hooks` only in
   `dev-dependencies`. Profiles stay at the root.
2. `git mv`, so that the history of each file stays visible.
3. Names that fdb needs become `pub` with `#[doc(hidden)]`. Fields and methods count as well, not only
   items. The documentation of the crate says what is meant for others.
4. In `fdb`, each module with contents in both crates exports the other part, as specified. `lib.rs` keeps
   its list of names.
5. **Tests that read the source:** `file_mode_tests.rs` and `layer_tests.rs` search both folders and fail if one
   is missing or empty. `layer_tests.rs` now only checks that every file is in the right crate and that
   `fdb-query` does not depend on `fdb`, since the compiler does the rest.
6. About 1,000 paths in `docs/`, `README.md` and `AGENTS.md`, by script. A check that every relative link leads to
   a file. Old plans, results, reviews and specifications stay as they are.
7. `AGENTS.md`: the structure, and that `cargo test` covers both crates.

**Exit check.** The same names of tests as in the baseline, plus the ones added since, compared as lists and not
only by number. `cargo tree -p fdb-query` does not contain `fdb`, `cargo tree -p fdb-query -e features` without tests
does not contain `test-hooks`. FRT compiles and its tests pass against a local clone of this commit. Benchmarks as in
Q5, with the release profile. Clippy is clean for both.

**If something is wrong afterwards,** revert the commit. It has no change of behaviour to lose.

## 11. Q8 — `LocalView`

1. **The common path.** Take what is needed out of `BoundViewPlan::bind` and `lower_view_circuit` into
   `fdb-query`: from a `BoundQuery` to a checked graph, and from there to a circuit. fdb uses the same
   functions, with its own checks for temporary tables, `ASYNC` and durable views around them.
2. **`LocalTable`, `LocalQuery`, `LocalView`, `LocalLimits`, `LocalChanges`** in `src/local.rs`, without
   parameters at first. A catalog over the declared tables implements `RelationCatalog`, `TableStatsProvider` and
   `CircuitCatalog`. Statistics are fixed, as `CatalogStats` has them for views in fdb, so that the same query always gives
   the same circuit. Two tables with the same name, or a table without columns, are errors.
3. **`create`.** Its own pool with `memory_bytes`, `SpillManager::refusing`, one worker, and the caller's flag to cancel.
   Load with `bootstrap_from_snapshot`. The caller passes whole rows, so the needed columns are selected here.
4. **`apply`.** Check all changes before the first one is used: declared table (P6), number and types of the columns,
   `NULL` in columns that do not allow it, weights without overflow. Several entries for one table are added up. Then
   prepare, on `MemoryLimitExceeded` merge and prepare again (P5), and install.
5. **What stays in memory is counted.** The state must not hold on to the caller's Arrow buffers, which can be much larger
   than the rows in it or be shared memory that the caller unmaps.
6. **`rows()`** returns an error for a negative weight. Its signature in the specification has no `Result`, while the example
   calls `to_vec()?`. So the error comes when the contents are read.
7. **Stack.** `create` and `apply` run in one segment that is large enough, see section 3. Measure the step with it, since
   mapping a segment could cost more than a step of 4 µs. If so, map it only where the free stack is unknown.
8. `examples/local_view.rs` with the example of the specification, but without its parameter until Q9.

**Exit check.** `LocalView: Send`, checked at compile time. A view over the changes of a view works. After `apply` returns, the
caller's buffers have no other owner. For each kind of view and **every point where memory can be refused**
(`record_admission_sites`, then `refuse_nth_admission`), and also for cancelling, division by zero, overflow and changes of
the wrong type: the contents are the same as before, and the next step gives the same as in a view that never failed.
`files_refused` is 0 with enough memory. All tests of views in fdb pass unchanged.

## 12. Q9 — Parameters

1. **A parameter has an optional type** in `HirExpr` and `MirExpr` (P4). Without one, everything is as today. Each place
   where the type of an expression is inferred uses it.
2. **`create` puts in values.** The binder gets them and makes literals. A `NULL` becomes a cast to the declared type, because
   a bare `NULL` has none and views refuse such columns. Values must have the declared type. Too few or too many are errors.
3. **`new` checks as far as possible:** bind with typed parameters, optimize, check the plan with parameters allowed.
   `LIMIT` and `OFFSET` with a parameter of an integer type pass, others fail.
4. The parsed query is kept, so `create` does not parse again. A test shows that `ORDER BY $1` and `GROUP BY $1` never become
   the position of a column, although a literal there does.
5. **What `new` accepts, `create` accepts,** except for errors that depend on the value, such as `LIMIT -1` or a division by
   zero. The columns must be the same as those of `new`. `create` compares them.

**Exit check.** The example of the specification runs unchanged. For every type and for `NULL`: the value as `$1` in a
`LocalView`, the value written into the query of a view in fdb, and `$1` in an ordinary query of fdb have the same rows and
types. Where `$1` without a type behaves differently in fdb, for example in a `UNION`, the documentation says so. A wrong
column, a wrong type, a function that views cannot use and a missing table are errors of `new`. For 1,000 random queries, `new`
and `create` agree.

## 13. Q10 — Release checks

1. **Comparison.** Extend `differential_matrix_tests.rs`: after each random change, a `LocalView` that got the same changes,
   the view in fdb and the ordinary query have the same rows, and the changes add up to them. Cover the list in
   [section 9](../specs/crates.md#9-done-when) of the specification. Compare refusals too: with the same limit, a `LocalView` must
   not give up before an in-memory view of fdb does. While creating it may, because fdb uses other memory for that.
2. **Without files and threads.** A test starts itself again with `RLIMIT_NOFILE` at the number of files that are open and
   `RLIMIT_NPROC` at 0, on the main thread. Then no file can be opened, also not `/proc/self/maps`, and no thread can
   start. It runs a `LocalView` of each kind. `RLIMIT_NPROC` does not stop root, so the test fails with a message if it
   runs as root. Also run it once by hand with `bwrap`, as in the trial.
3. **Speed.** A benchmark for the views of appendix A, `crates/fdb-query/examples/local_view_bench.rs`. A step of one row on 10,000 rows
   below 1 ms, creating a search below 5 ms, `new` below 0.1 ms. In the sandbox as well.
4. `pax-bench`, `live-view-bench` and `rights-bench` against the baseline, both versions in turns, four rounds.
5. **Documentation:** `ARCHITECTURE.md` with the two crates and the traits between them, `RUST_API.md` with `local`, `ExecContext` and
   what is hidden, `CONTRIBUTING.md`, `DBSP_ZSETS.md`, `ERRORS.md`, `README.md`. Add removed names to `docs_tests.rs`.
6. Set the status in the [specification](../specs/crates.md) and correct what section 2 and 3 of this plan found. Tell FRT's
   [design](../../frt/specs/frt_design_v1.md) that step 1 can begin.

**Exit check.** All nine points of section 9 of the specification, each with the test that shows it.

## 14. Recording progress

[`crates_results.md`](crates_results.md) has a table with the state of each phase. Update it when a phase begins, and when it
ends add a section with:

- where each step is in the code
- differences from this plan and why
- the number of exceptions in `layer_tests.rs` that are left
- measurements, with the baseline next to them
- checks that ran, with their results, also failed ones, and seeds
- which protection was removed to see a test fail
- what the next phase should know

## 15. Checks for every phase

The repository is on NFS, so keep build output and test databases on local disk:

```sh
export CARGO_TARGET_DIR=/var/tmp/fdb-crates/target TMPDIR=/var/tmp/fdb-crates/tmp
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
mkdir -p "$TMPDIR"
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests   # Q3, Q5, Q6, Q7, Q10
```

`Cargo.lock` changes in Q7 only. Copies for comparisons get their own `CARGO_TARGET_DIR`, or cargo runs the wrong test
binaries. Build and test with at most 8 jobs in total. Benchmarks run on an idle computer, and never while something else is
being built. Delete `/var/tmp/fdb-crates` after the last phase.

## 16. Main risks

| Risk | Where it shows | Response |
| --- | --- | --- |
| A user sees rows or columns without a right to them, or an error names something hidden | Q3 | Permission suites unchanged, errors compared with the old version, protections removed one by one, own review |
| The test of the layers misses a dependency, and Q7 becomes large | Q7 | The rule for `use super::*`, and the rehearsal in Q6 |
| Tests are lost while files move, and nobody notices | Q6, Q7 | Compare the names of all tests, not their number |
| Tests that search `src/` pass because they find nothing | Q7 | They fail if a folder is missing or empty |
| fdb becomes slower because calls cross a crate | Q5, Q7 | Measure both separately. If needed, `#[inline]` for the few functions that a profile shows |
| `test-hooks` is switched on in a normal build | Q7 | Check with `cargo tree -e features`. Integration tests do run with it, unlike today |
| The path of a `LocalView` drifts away from that of fdb | Q8, later | Both call the same functions, and the comparison in Q10 stays in the suite |
| `new` accepts a query that `create` refuses, so an app compiles but does not run | Q9 | The random comparison of both |
| Internal names of `fdb-query` are used by others | after Q7 | They are hidden in the documentation, and nothing about them is promised. Accepted with C4 |
