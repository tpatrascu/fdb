# Contributing to `fdb`

This guide covers setting up a development environment, navigating the codebase and test suites, adding regression, durability, and concurrency tests, maintaining the documentation gate, running benchmarks, and making safe on-disk format changes.

---

## Development environment

`fdb` is a synchronous Rust 2024 storage engine (`edition = "2024"` in [Cargo.toml](../Cargo.toml)) of two crates, `fdb` and [`fdb-query`](../crates/fdb-query/Cargo.toml), requiring Rust 1.88 or newer). There is no `rust-toolchain.toml`, no custom `rustfmt.toml`, no `clippy.toml`, and no external CI workflow configuration: all checks run locally through Cargo, including the documentation gate in [docs_tests.rs](../tests/docs_tests.rs).

Direct runtime dependencies are intentionally small. `fdb-query` is part of apps, and `layer_tests.rs` refuses a new one there:

- Apache Arrow 60 (`arrow-array`, `arrow-arith`, `arrow-buffer`, `arrow-data`, `arrow-ord`, `arrow-schema`, `arrow-select`)
- `sqlparser = "0.64"`
- `getrandom = "0.4"`, used by [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs) for the IDs of databases
- `libc = "0.2"`, on Unix only, used by [src/dbsp/step.rs](../src/dbsp/step.rs) to read the CPU time of another thread
- `stacker = "0.1"`, used by [crates/fdb-query/src/stack.rs](../crates/fdb-query/src/stack.rs) to continue deep statement recursion on a temporary stack segment
- No async runtime (`tokio`, `async-std`, etc.) anywhere in the engine; concurrency uses `std::thread`, the database-owned `ExecThreadPool` for pipeline stages, and `std::sync` primitives.

### Repository map

| Path | Responsibility | Related docs |
| --- | --- | --- |
| [src/lib.rs](../src/lib.rs) | Crate root and public library re-exports | [RUST_API.md](RUST_API.md) |
| [src/db/mod.rs](../src/db/mod.rs) | `Database`, `DbConfig`, catalog lifecycle, `Transaction`, `OwnedTransaction`, commit/checkpoint coordination | [ARCHITECTURE.md](ARCHITECTURE.md), [CONFIGURATION.md](CONFIGURATION.md), [TRANSACTIONS.md](TRANSACTIONS.md) |
| [crates/fdb-query/src/types.rs](../crates/fdb-query/src/types.rs), [crates/fdb-query/src/error.rs](../crates/fdb-query/src/error.rs), [crates/fdb-query/src/checksum.rs](../crates/fdb-query/src/checksum.rs) | Core IDs (`PageId`, `Lsn`, `TxnId`, `RowId`, `TableId`, `IndexId`, `ViewId`), `Value`/`OrdValue`, `Error`, CRC32C | [ERRORS.md](ERRORS.md), [GLOSSARY.md](GLOSSARY.md) |
| [src/page/](../src/page/) | 64B-aligned `PageBuf`, `MetaPage`, `CatalogPage`, `PaxLeafRef`/`PaxLeafMut`, `BTreeInternal`, `IndexLeaf`/`IndexInternal`, 16B `VarSlot` (`ByteView`), `OverflowPage` | [STORAGE_FORMAT.md](STORAGE_FORMAT.md) |
| [src/storage/](../src/storage/) | `DiskManager` positional I/O + free-page list, Arrow CoW `BufferPool` with clock-sweep + bulk reuse ring | [ARCHITECTURE.md](ARCHITECTURE.md), [CONFIGURATION.md](CONFIGURATION.md) |
| [src/btree/](../src/btree/) | `RowId`-clustered B+ tree, optimistic latch coupling, splits, compaction, `VACUUM`, `TableMorselPlan` | [ARCHITECTURE.md](ARCHITECTURE.md), [OPERATIONS.md](OPERATIONS.md) |
| [src/index/](../src/index/), [crates/fdb-query/src/index/key.rs](../crates/fdb-query/src/index/key.rs) | Order-preserving secondary B+ tree indexes (`(indexed_cols \|\| RowId)`), unique checks, own SMO protocol | [INDEXES.md](INDEXES.md) |
| [src/mvcc/](../src/mvcc/) | `TxnManager`, `Snapshot`, `VisibilityMask`, First-Updater-Wins conflict checks, background & quiet-read `HintSweeper` | [TRANSACTIONS.md](TRANSACTIONS.md) |
| [src/wal/](../src/wal/) | `WalManager` group-commit `fdatasync`, `WalRecord` framing, ARIES-inspired Analysis/Redo/Undo recovery | [STORAGE_FORMAT.md](STORAGE_FORMAT.md), [TRANSACTIONS.md](TRANSACTIONS.md) |
| [src/cdc/](../src/cdc/) | Layer 2 logical Z-set CDC log (`.clog` segments, `manifest.current`, durable `CdcSlot`s, `CdcReader`, `ColumnarBlock` codec) | [CDC.md](CDC.md), [STORAGE_FORMAT.md](STORAGE_FORMAT.md) |
| [src/ingest/](../src/ingest/) | `OwnedTransaction::apply_zset`: folds signed deltas, locates retracted rows by contents, reports conflicts and writes through `TxnState`. `IngestStream` applies numbered deltas once, with positions stored by `positions.rs`. `view.rs` translates rows of a view into rows of its table. `frame.rs` encodes deltas, snapshots and commits for other processes. `source.rs` is what a subscription needs from another database, `subscriber.rs` copies its tables, `follow.rs` applies its later commits, `ddl.rs` those that change the schema, `retry.rs` decides which failures are tried again, and `subscription.rs` is the catalog entry | [RUST_API.md](RUST_API.md#applying-z-set-deltas-ingestmodrs) |
| [src/rights/](../src/rights/) | Users and their rights. `mod.rs` has the immutable `Rights` in memory, `store.rs` loads and changes them, `condition.rs` refuses conditions that could fail, `policy.rs` checks rows that a user writes, `creator.rs` has the rights of the creators of views and tables, `scope.rs` adds the rights of a user to a subscription, and `errors.rs` decides which errors a user sees. | [SQL.md](SQL.md#users-and-rights) |
| [crates/fdb-query/src/dbsp/](../crates/fdb-query/src/dbsp/), [src/dbsp/](../src/dbsp/) for the views of a database | `AbelianGroup`, `ZSet`, `IndexedZSet`, `ArrowZSetBatch`, out-of-core spine operators (`ops/`), `DbspCircuit`, unified `MaterializedView` (`Sync` / `Async`), `ViewRegistry` | [DBSP_ZSETS.md](DBSP_ZSETS.md) |
| [crates/fdb-query/src/local.rs](../crates/fdb-query/src/local.rs) | `LocalView`: the result of a query over rows of an app, without a database | [Its documentation](../crates/fdb-query/src/local.rs), [example](../crates/fdb-query/examples/local_view.rs) |
| [crates/fdb-query/src/exec/](../crates/fdb-query/src/exec/), [src/exec/](../src/exec/) for what reads pages | `ExecBatch`, `ArrowPaxBatch`, `PaxRangeCursor`, `VecExpr`, morsel-driven push pipelines (`pipeline/`), bounded-memory spill layer (`spill/`) | [EXECUTION.md](EXECUTION.md), [CONFIGURATION.md](CONFIGURATION.md) |
| [crates/fdb-query/src/sql/](../crates/fdb-query/src/sql/) for queries, [src/sql/](../src/sql/) for sessions and all other statements | Queries and HIR (`binder/`), other statements (`statement/`), `PlanGraph` logical IR (`ir/`), 4-phase stratified optimizer (`opt/`), physical planner, `SqlSession`, `SqlBatchStream`, SQL views | [SQL.md](SQL.md), [SQL_INTERNALS.md](SQL_INTERNALS.md) |
| [src/bin/](../src/bin/) | `fdb-sql` REPL/script CLI, `pax-inspect` on-disk verifier/inspector, `pax-bench` benchmark suite, `view-cdc-bench` for durable view subscriptions, `ingest-bench` for Z-set ingestion and replication, `rights-bench` for users and rights, `live-view-bench` for commits with in-memory views and during maintenance | [SQL.md](SQL.md), [OPERATIONS.md](OPERATIONS.md) |
| [fuzz/](../fuzz/) | Fuzz targets, in a workspace of their own | [Fuzzing](#fuzzing) |
| [device-tests/](../device-tests/) | Databases on real file systems that lose power, are full or fail. Needs root | [Tests with real file systems](#tests-with-real-file-systems) |
| [tests/](../tests/) | End-to-end integration, recovery, concurrency, optimizer, spill, CDC, and docs-gate test suites | See [Integration test suites](#integration-test-suites) |

---

## Build, test, lint, and format commands

Always pass `--locked` so Cargo builds against the pinned [Cargo.lock](../Cargo.lock).

| Task | Command | Notes |
| --- | --- | --- |
| Build library and all binaries | `cargo build --locked` | Builds `fdb`, `fdb-sql`, `pax-inspect`, `pax-bench`, `view-cdc-bench`, `ingest-bench`, `rights-bench`, and `live-view-bench`. |
| Run all unit and integration tests | `cargo test --locked --all-targets` | Runs the unit tests of both crates and every integration suite under `tests/`. |
| Run unit tests only | `cargo test --locked --lib` | Add a path filter such as `cargo test --locked --lib wal::manager` to scope to one module, and `-p fdb-query` or `-p fdb` for one crate. |
| Run one integration suite | `cargo test --locked --test recovery_tests` | Replace `recovery_tests` with any file stem under `tests/`. |
| Run concurrency stress in release mode | `cargo test --locked --release --test concurrency_tests` | Required for concurrency, latch, buffer-pool, or MVCC changes. |
| Run the documentation identifier gate | `cargo test --locked --test docs_tests` | Checks `docs/*.md`, `README.md`, and `AGENTS.md` against removed identifiers and links that lead nowhere. |
| Lint everything with Clippy | `cargo clippy --locked --all-targets -- -D warnings` | Lints both libraries, all binaries, and every test target. Any warning fails the check. |
| Lint what users of the library get | `cargo clippy --locked -- -D warnings` | The only build in which `test-hooks` is off. It finds code that needs a hook without being a test. |
| Check formatting | `cargo fmt --all -- --check` | Standard `rustfmt` (4-space indentation); the whole repository is formatted, so any diff comes from your patch. |
| Open interactive SQL REPL or run SQL | `cargo run --locked --bin fdb-sql -- /path/to/db` | Supports `--page-size <8192\|16384\|32768\|65536>` and `-c "<sql>"`. |
| Verify on-disk database integrity | `cargo run --bin pax-inspect -- /path/to/db verify` | Subcommands: `summary`, `verify`, `tree <table>`, `page <id>`, `wal`. |
| Run the benchmark suite | `TMPDIR=/var/tmp cargo run --release --bin pax-bench` | Compares 16, 32, and 64 KiB pages plus group commit. Replaces `fdb_bench_*` in `TMPDIR`. |

### Coding style and `unsafe` invariants

- Follow standard `rustfmt` formatting with four-space indentation, and keep formatting edits strictly scoped to lines touched by your change.
- Use `snake_case` for modules and functions, `UpperCamelCase` for types and traits, and `SCREAMING_SNAKE_CASE` for constants.
- Every `unsafe` block or `unsafe impl` must carry an explicit `// SAFETY:` comment explaining the invariants that make it sound (see `unsafe impl Pod` and `aligned_slice` in [src/page/mod.rs](../src/page/mod.rs), `Buffer::from_custom_allocation` in [crates/fdb-query/src/exec/spill/run_file/mod.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs), and `GenericByteViewArray::new_unchecked` in [crates/fdb-query/src/exec/mod.rs](../crates/fdb-query/src/exec/mod.rs)).

---

## Integration test suites

Every file in [tests/](../tests/) compiles as its own Cargo integration test target. Put end-to-end tests in the suite that matches the subsystem you changed and name each `#[test]` function for the exact behavior it verifies.

| Suite | What it covers |
| --- | --- |
| [bench_tmp_tests.rs](../tests/bench_tmp_tests.rs) | No benchmark starts in memory, or with arguments that need more than half of the free memory or disk space. |
| [cdc_tests.rs](../tests/cdc_tests.rs) | Layer 2 logical Z-set CDC semantics (folding, self-cancellation, `total_cmp` floats, `NULL`s, overflow varlen), WAL chunk byte/row budgets, DDL stream ordering, schema-evolution normalization, blocking tailers, gap-free `create_cdc_slot_with_snapshot`, segment rotation, sparse index seek, retention GC, `CdcSlotExpired`, manifest recovery/rebuild, retryable degradation, and config validation. |
| [concurrency_tests.rs](../tests/concurrency_tests.rs) | Multi-threaded HTAP stress: 4 OLTP writers + 2 wait-free Arrow OLAP scanners + periodic vacuum/checkpoint + DBSP view equivalence; snapshot stability across leaf splits; concurrent unique-index contention; checkpoint + concurrent commits surviving reopen; active reader blocking `DROP TABLE`; concurrent indexed updates + vacuum; chunked/morsel scans under splits; bulk-scan buffer-pool hit-rate preservation. |
| [dbsp_circuit_tests.rs](../tests/dbsp_circuit_tests.rs) | Incremental view circuits against SQL recomputation: linear operators, joins, set operations, aggregates, windows, `TopK`, CTEs and cascades; overflow rejection before commit; out-of-core spines; async views, barriers and error propagation; live view CDC; `EXPLAIN DBSP` and the non-incremental matrix. |
| [dbsp_tests.rs](../tests/dbsp_tests.rs) | `AbelianGroup` laws and zero-weight elimination for `ZSet`, `IndexedZSet`, and `ArrowZSetBatch`; `Delay`/`Integrate`/`Differentiate` inverses; `IncrementalDistinct` multiplicity transitions; live `MaterializedView` equivalence against full recomputation across retractions and `ALTER TABLE ADD COLUMN`; `last_delta()` step outputs. |
| [differential_matrix_tests.rs](../tests/differential_matrix_tests.rs) | Six surfaces compared after every mutation: unoptimized RAM SQL, SQL spilling at 256 KiB, a `REFRESH SYNC` view, a `REFRESH ASYNC` view behind a causal barrier, state rebuilt independently from view CDC snapshots and signed deltas, and a `LocalView` that gets the changes of the tables. Covers 20,001 fact rows, three-way joins, window frames, float and mixed keys, cancellation, and overflow error class. Also 31 kinds of queries, some with parameters, over random commits, and whether a `LocalView` has room for as many commits as an in-memory view with the same limit. |
| [differential_tests.rs](../tests/differential_tests.rs) | Seeded random transactions, checked after every commit in SQL with ample memory, SQL that must spill, sync and async views, and plain Rust over tables rebuilt from the signed change log. |
| [docs_tests.rs](../tests/docs_tests.rs) | Documentation gate checking `docs/*.md`, `README.md`, and `AGENTS.md` against `FORBIDDEN_IDENTIFIERS`. See [Maintaining the documentation gate](#maintaining-the-documentation-gate). |
| [exec_pool_tests.rs](../tests/exec_pool_tests.rs) | Dropping a `Database` joins every pipeline worker. Counts the threads of the whole process, so this binary holds one test. |
| [file_mode_tests.rs](../tests/file_mode_tests.rs) | Files `0600` and directories `0700` for every kind of file with a umask of 0, an existing database that keeps its modes, and a search of both crates for code that creates files without `private_fs`. |
| [group_commit_tests.rs](../tests/group_commit_tests.rs) | Concurrent durable `Transaction::commit()` surviving reopen without checkpoint; serial (`group_commit.enabled = false`) vs grouped syncs; prefix-consistent MVCC snapshots under group commit; live DBSP views and pre-commit `SUM` overflow rejection; checkpoint WAL replacement between commit waves; DDL + view registration + checkpoint concurrency; durable concurrent `SqlSession`s. |
| [hint_sweeper_tests.rs](../tests/hint_sweeper_tests.rs) | Background and quiet-read MVCC hint-bit stamping and `TxnManager::build_visibility` $O(N/64)$ all-visible fast path: zero-CoW quiet stamping, `all_visible_ts` under concurrent writers, deletes disabling and vacuum restoring the fast path, hint persistence across checkpoint/reopen, `DROP TABLE` during active background sweeping, aborted `xmax` cleanup, explicit vs background stats, and view-seeding isolation. |
| [idle_tests.rs](../tests/idle_tests.rs) | Threads of an idle database do not wake up, and each notices what it is there for: commits with and without output, rollbacks, busy pages, enough new changes for a checkpoint, and changes that get too old. Counts the wakeups of its own process, so its tests take turns. |
| [limit_view_tests.rs](../tests/limit_view_tests.rs) | `ORDER BY ... LIMIT` views, durable and in memory, against a model after every one of many seeded random commits: offsets, equal sort values, duplicate rows, windows that are not full, reopening. `FDB_LIMIT_CHANGES` and `FDB_LIMIT_SEED` select the length and the seed. |
| [view_step_limit_tests.rs](../tests/view_step_limit_tests.rs) | Time limits of in-memory views: about 30 kinds of slow views on both commit paths, failing commits, `DROP`, limits of one transaction and of a user, a busy computer. How closely a limit is kept is measured by an ignored test, in release mode on an idle computer. `LIMITS=5,20` and `ONLY=<name>` select its cases. |
| [view_without_contents_tests.rs](../tests/view_without_contents_tests.rs) | Views with `contents = none`: accepted queries, every way to read rows that they do not have, rights, evictions, slow readers and memory. Random transactions of several writers give the same changes as an ordinary view, and a query plus the changes after it equals every later query. `FDB_CONTENTS_SEED` and `FDB_CONTENTS_STEPS` select the seed and the transactions per writer. |
| [skipped_views.rs](../src/db/tests/skipped_views.rs) | Which views a commit has to compute: a table of conditions and changes, and random transactions while views come and go. Each view has a twin whose condition cannot be looked up. Both have to deliver the same changes. `FDB_SKIPPED_SEED` and `FDB_SKIPPED_ROUNDS` select the run. |
| [hostile_app_tests.rs](../tests/hostile_app_tests.rs) | An app that uses all of its rights to stop another one: failing, slow, large and many views, unread readers, long statements and many rows. The other app must go on, and its view and reader stay complete. An ignored test runs it for a minute and allows no commit to take 100 ms, in release mode on an idle computer. `FDB_SEED` and `FDB_SECS` select the seed and the time. |
| [cancel_tests.rs](../tests/cancel_tests.rs) | Every kind of statement, in a list that does not compile without a new one: cancelled at random moments, inside and outside of a transaction, then compared with the state before it, also after reopening, and checked with `pax-inspect verify`. Tokens of sessions and streams, also cancelled during a batch: no stream or temporary table may lack rows without an error. How soon a statement ends is measured by an ignored test, in release mode on an idle computer. `FDB_CANCEL_SEED` and `FDB_CANCEL_ONLY=<text>` repeat and select its cases. |
| [full_disk_tests.rs](../tests/full_disk_tests.rs) | Random statements while the disk is full now and then. When the database is opened again, every commit that it reported is there and nothing else. The test replaces the functions of the C library that make a file longer or fill a hole in it, so it covers all files. At the end, `pax-inspect verify` checks the pages. `FDB_FULL_DISK_SEED` and `FDB_FULL_DISK_RUNS` make longer runs. The unit tests in [failed_log_writes.rs](../src/db/tests/failed_log_writes.rs) let each single write of the log fail. |
| [failed_sync_tests.rs](../tests/failed_sync_tests.rs) | Failed syncs of the log, its directory, `data.pax` and CDC segments during commits, checkpoints, `VACUUM`, DDL and opening, followed by power failures. No commit that was reported as saved may be missing. The test replaces the functions that write and sync, and forgets unwritten pages like Linux. `FDB_FAILED_SYNC_RUNS` and `FDB_FAILED_SYNC_SEED` make longer runs. |
| [torn_page_tests.rs](../tests/torn_page_tests.rs) | Leaves with blocks from before a checkpoint, from the checkpoint and from an interrupted recovery, for single changes, only new hints in blocks of 512 bytes, freed leaves and random ones (`FDB_TORN_PAGE_SEED`, `FDB_TORN_PAGE_RUNS`). Also checks that recovery changes the same bytes as the changes themselves, and that other damage is still found |
| [index_tests.rs](../tests/index_tests.rs) | Secondary B+ tree indexes: multi-level splits, composite keys, `pax-inspect verify`, immunity to PAX compaction/splits/`ALTER TABLE`, MVCC snapshot recheck/abort/vacuum, crash recovery without checkpoint, drop page reclamation, unique `NULL`s and cross-txn conflicts, failed/dropped index identity retention, and full-catalog atomic failure handling. |
| [layer_tests.rs](../tests/layer_tests.rs) | Every file is in the crate where it belongs, `fdb` or [`fdb-query`](../specs/crates.md), `fdb-query` has no new dependency, and only tests switch on `test-hooks`. |
| [ingest_tests.rs](../tests/ingest_tests.rs) | `apply_zset` on tables: seeded random deltas against a `ZSet` model and the CDC feed on every access path, conflict kinds, swapped unique values, limits, stale targets, a race with `ADD COLUMN`. Ingest streams: numbers, rejected batches, fencing, retries, `SHOW INGEST STREAMS`. Their crash tests are in [src/db/tests/ingest_streams.rs](../src/db/tests/ingest_streams.rs), which also has an ignored test that times 100,000 pushes |
| [long_value_tests.rs](../tests/long_value_tests.rs) | Values on overflow pages: memory of whole queries with a limit of 16 MiB, right after opening, measured by an allocator that counts. Index scans against table scans, with old entries and long defaults |
| [ingest_frame_tests.rs](../tests/ingest_frame_tests.rs) | `FDBZ` frames: round trips, every truncation and bit flip with and without corrected checksums, extreme counts, the size of allocations, order of commit parts, memory reservations. A snapshot and commits of a real database through frames. |
| [ingest_view_tests.rs](../tests/ingest_view_tests.rs) | `apply_zset` on ordinary, sync, async and in-memory views and on chains of two: hidden columns, conflicts, rejected rows, refused views, stale targets, seeded random deltas against a model and the view's feed. Several reference clients ([tests/support/view_client.rs](../tests/support/view_client.rs)) edit one view until all copies are equal. |
| [subscription_tests.rs](../tests/subscription_tests.rs) | Copies of another database through frames ([tests/support/source.rs](../tests/support/source.rs)): a crash of the copy, the source or both at every step, every refused write and DDL, reads while loading, a full catalog page, views with and without a key, wrong snapshots, cycles, keeping and dropping the copies, readers and writers during the copy. A crash between two dropped tables is in [src/db/tests/subscriptions.rs](../src/db/tests/subscriptions.rs). |
| [follow_tests.rs](../tests/follow_tests.rs) | Subscriptions after the initial copy: seeded random commits compared at every commit of the source for tables, row predicates and views, a crash at every call to the source, commits that arrive again, lost commits on either side, chains, workers, status, wrong changes, two databases that follow each other. The test with writers, readers and maintenance is in [concurrency_tests.rs](../tests/concurrency_tests.rs). |
| [replicated_ddl_tests.rs](../tests/replicated_ddl_tests.rs) | Subscriptions whose source changes its schema: every event, seeded random changes compared at every commit through a chain of two copies, a crash around every event, wrong events, a ring of databases. Which failures are tried again and which halt, and that both continue once the cause is gone. |
| [local_view_tests.rs](../tests/local_view_tests.rs) | `$1` in a `LocalView` against the same value written into a view of `fdb` and against `$1` of an ordinary query, for every type and `NULL`, and the documented differences |
| [local_view_sandbox_tests.rs](../tests/local_view_sandbox_tests.rs) | 31 kinds of `LocalView` in a process that can neither open a file nor start a thread give the same rows and changes as in an ordinary one. It has its own `main` (`harness = false` in [Cargo.toml](../Cargo.toml)), because the usual one starts threads. Fails as root, for whom the limit on threads does not count |
| [mvcc_tests.rs](../tests/mvcc_tests.rs) | Append-only in-page MVCC: Snapshot Isolation, dirty-read and non-repeatable-read prevention, First-Updater-Wins `WriteConflict`, same-txn in-place updates, abort cleanup across leaf splits, failed version append safety, and GC horizon vacuuming including missing txn statuses. |
| [permission_tests.rs](../tests/permission_tests.rs) | Users and rights as SQL and `Database::change_rights`: `GRANT`, `REVOKE`, refused conditions, `SHOW GRANTS`, renamed and dropped relations, reopening. Crashes are in [src/db/tests/rights.rs](../src/db/tests/rights.rs). |
| [permission_read_tests.rs](../tests/permission_read_tests.rs) | What a session with a user reads, which statements it may run, metadata, prepared statements and streams after a change of rights, every method of `SqlSession`. |
| [permission_zset_tests.rs](../tests/permission_zset_tests.rs) | Z-sets of a user: the example of the specification, targets, stale targets, errors, calls of users and the host in one transaction, copies of a subscription, seeded random deltas against a model that decides about each row (`FDB_PERMISSION_ZSETS`, `FDB_PERMISSION_SEED`). |
| [permission_view_tests.rs](../tests/permission_view_tests.rs) | Views of users: creating and dropping them, reading and writing with the rights of the creator, every kind of revocation under open readers, streams and slots, `DROP USER`. Crashes and views that are being created are in [src/db/tests/rights.rs](../src/db/tests/rights.rs), a race of all of them in [concurrency_tests.rs](../tests/concurrency_tests.rs). |
| [permission_write_tests.rs](../tests/permission_write_tests.rs) | SQL writes of users: columns, hidden rows, `RETURNING`, `ON CONFLICT`, `MERGE`, views, triggers, errors. Tables of users, with every DDL statement as the creator, as other users and as the host. |
| [permission_subscription_tests.rs](../tests/permission_subscription_tests.rs) | Subscriptions with the rights of a user: refused scopes and predicates, every change of a right, a revocation between every two calls to the source, slots that a host creates itself, seeded random rights with a copy that is compared with a `SELECT` of the user at every commit (`FDB_PERMISSION_COPIES`, `FDB_PERMISSION_SEED`). A race of all of them is in [concurrency_tests.rs](../tests/concurrency_tests.rs). |
| [permission_reader_tests.rs](../tests/permission_reader_tests.rs) | Readers of a view with the rights of a user: who may open one, two apps of which one loses its right, a revocation between every two calls, buffers, evicted views and slow readers. Revocations while a reader is opened are in [src/db/tests/rights.rs](../src/db/tests/rights.rs) and `concurrency_tests.rs`. |
| [statement_kind_tests.rs](../tests/statement_kind_tests.rs) | `SqlSession::set_allowed`: the kind of every statement, and one of each kind with all 64 sets as text, prepared, in a batch and as a stream. |
| [permission_comparison_tests.rs](../tests/permission_comparison_tests.rs) | Seeded random queries, writes, views and Z-sets of a user in two databases that differ only in what it cannot read. Both must give the same result and have the same changes. Another test compares SQL with the Z-set that says the same. The last one changes rights while statements and streams over views of several users are open (`FDB_PERMISSION_STATEMENTS`, `FDB_PERMISSION_WRITES`, `FDB_PERMISSION_DELTAS`, `FDB_PERMISSION_CHANGES`, `FDB_PERMISSION_SEED`). |
| [pax_page_tests.rs](../tests/pax_page_tests.rs) | Arrow-native `PaxLeaf` layout, 16B alignment, 1-bit `Bool`, Arrow validity bitmaps, 3-tier 16B `ByteView` `VarSlot`s, zero-copy `RecordBatch` projection, CoW `PageBuf` in-place vs clone behavior, overflow values, compaction, leaf splits, and structural corruption validation (overlapping columns, undersized extents, malformed headers). |
| [random_sql_tests.rs](../tests/random_sql_tests.rs) | Random SQL: statements of the other tests with words changed, deep nesting and unusual characters, of which none may panic; and random valid queries, which must give the same rows with the optimizer, without it, and as a view in memory after some commits. Also the defects that it has found. `FDB_SQL_STEPS`, `FDB_SQL_SEED` and `FDB_SQL_THREADS` select the size of a run, and `FDB_SQL_LAST` a directory for the last statements and for scripts that repeat a wrong view. |
| [recovery_tests.rs](../tests/recovery_tests.rs) | ARIES-style crash recovery and checkpointing: redo committed / undo uncommitted (via `std::mem::forget`) across splits, torn WAL tail truncation, exclusive directory locking (`fdb.lock`), MetaPage restoration from checkpoint WAL, split/free-list/drop/index-build crash points, foreign format version & legacy magic fail-closed checks (leaving `wal.log` untouched), `pax-inspect verify` CDC corruption detection, and CDC crash scenarios C1–C6. |
| [spill_tests.rs](../tests/spill_tests.rs) | Out-of-core spill differential & low-memory stress (`256 KiB`–`2 MiB` limits vs `512 MiB` in-memory parity): external merge sort & large `TopK`, Grace hash join across all join kinds and extreme single-key skew, partitioned `HashAggregate`/`Distinct`/`EXCEPT`, external window & spilled multi-consumer CTEs, 50 MiB dataset under 2 MiB budget, early-drop/cancel/orphan sweep hygiene, and isolated spill namespaces. |
| [sql_index_tests.rs](../tests/sql_index_tests.rs) | SQL `PRIMARY KEY`, `UNIQUE`, `CREATE INDEX`/`DROP INDEX`, `IndexScan` planning & `EXPLAIN`, cross-numeric index bounds, float index agreement with unindexed scans, `IndexNestedLoopJoin` (INLJ) selection & residual predicates, `INSERT ... ON CONFLICT DO NOTHING / DO UPDATE` with DBSP views and composite nullable keys, unsupported constraint/method rejection, and prepared-plan index invalidation. |
| [sql_numeric_tests.rs](../tests/sql_numeric_tests.rs) | Float text formatting (`f32`/`f64`, `-NaN`), mixed numeric predicate semantics, `_row_id` fast-path and incompatible-bound checks, fractional/NULL view filter pushdown, timestamp calendar/epoch validation, float-to-int range checks, prepared hash join numeric key matching, and `SUBSTRING` signed bounds. |
| [sql_optimizer_tests.rs](../tests/sql_optimizer_tests.rs) | Golden `EXPLAIN LOGICAL` plans; differential equivalence (`optimize` vs `decorrelate_only` and oracle checks) for CTEs, derived tables, set operations (`UNION`/`INTERSECT`/`EXCEPT` with `NULL`s and `total_cmp` floats), subquery decorrelation (depth 2–3, correlated CTEs/derived tables/GROUP BY), window functions, multiway join reordering, predicate pushdown, column pruning, dead `ORDER BY` elimination, and stack-safe long `AND`/`OR` chains. |
| [sql_query_tests.rs](../tests/sql_query_tests.rs) | Zero-column `COUNT(*)` batches, small `LIMIT` early stop on PAX scans, `LEFT JOIN` nullability metadata, integer-accumulated `AVG` and incremental `AVG` retractions, `ORDER BY` on unprojected aggregates, SQL script splitting across comments and quoted semicolons, and materialized view `COUNT(col)` / `SUM` overflow & cancellation checks. |
| [sql_tests.rs](../tests/sql_tests.rs) | Broad SQL end-to-end coverage: DDL for all data types + `ALTER TABLE` + `DROP TABLE` + reopen, OLTP fast paths and prepared statements, expressions and three-valued `NULL` logic, aggregates/`GROUP BY`/`HAVING`/`DISTINCT`/`ORDER BY`/`LIMIT`, SQL MVCC transactions and Halloween protection, inner/left/cross/multiway joins, live DBSP `CREATE MATERIALIZED VIEW`, and reserved `_weight` column handling. |
| [sql_transaction_tests.rs](../tests/sql_transaction_tests.rs) | Explicit SQL transaction error handling (`TxnNeedsAbort` after mutating DML failure vs clean preservation on pre-mutation error), prepared view query pinning and replacement invalidation, materialized view survival across `ALTER TABLE`, cross-session prepared statements, materialized equi-join numeric/NULL semantics, and prepared `ALTER TABLE` validation. |
| [udf_catalog_tests.rs](../tests/udf_catalog_tests.rs) | Durable `fdb_functions` catalog, SQL/Rust parity, overflow storage up to 4 MiB, validation/rollback/reopen, M2 differential equivalence across all 9 scalar types, lengths, and selection patterns (plus ignored exhaustive 184,365-case release sweep), cancellation, and concurrent DDL races. |
| [udf_isolation_tests.rs](../tests/udf_isolation_tests.rs) | M1 worker confinement and pool lifecycle: syscall/futex seccomp sweep, hostile memory/clock/stack/AVX-512/timeout fixtures, seeded ELF fuzzing, racing result decoder safety, host `SIGKILL` orphan prevention, worker eviction, crash throttling, cancellation, fake launcher, and NU-28 zero-activity checks. |
| [udf_rights_tests.rs](../tests/udf_rights_tests.rs) | M3 `EXECUTE ON FUNCTION` grants/revocations, `SHOW FUNCTIONS` filtering, hidden vs nonexistent equivalence, stateful worker isolation across users and ordinary-view callers, UP-17 creator revocation, UP-11 error masking, forbidden contexts, and concurrent view/drop races. |
| [udf_views_tests.rs](../tests/udf_views_tests.rs) | M4 materialized views with native scalar functions across all NU-20 operators and view kinds, creator principal preservation across async inlining and parameterized views, single batch-boundary retry, normal failure outcomes, `enabled -> disabled -> enabled` reopen, fault isolation (`ViewBlocked`) with dependency-ordered host drop, and fatal corruption checks. |
| [vectorized_exec_tests.rs](../tests/vectorized_exec_tests.rs) | Vectorized push-pipeline runtime: 4-worker parallel vs 1-worker equivalence across all SQL operators, `LIMIT 0` short-circuiting and `OFFSET` validation, lazy `SqlBatchStream` early drop / error / `CancelToken` (stream & eager breaker phase) / `ReadOnlyGuard` snapshot release, `PipelinePlan` ID invariants, multi-CTE sequential breaker execution and shared spool reuse, `EXPLAIN` pipeline tags, concurrent DDL/view drop stream invalidation, and `last_exec_stats` semantics. |
| [vectorized_scan_tests.rs](../tests/vectorized_scan_tests.rs) | Low-level Arrow scan layer: `scan_all_arrow` / `scan_arrow` projection, `NULL`s, `ColumnPredicate`s, `aggregate_i64_batches`/`aggregate_f64_batches`, `ALTER TABLE ADD COLUMN` mixed-version PAX reads, selective row materialization, `PaxRangeCursor` chunked streaming, and `TableMorselPlan` range partitioning. |
| [view_recovery_tests.rs](../tests/view_recovery_tests.rs) | Materialized views across restarts: every stateful operator restored and then retracted from, replay after vacuum without base scans, chains and diamonds at unequal checkpoints, eviction and missing or damaged checkpoints, slots next to views, and a child process killed at arbitrary points. Two ignored tests print restart and commit timings. |
| [zz_ir_probe.rs](../tests/zz_ir_probe.rs) | Manual IR/optimizer inspection probe (see below). |
| [zz_recursion.rs](../tests/zz_recursion.rs) | Stack-depth probe driven by environment variables, plus regression tests for the nesting, set-operation, expression and token budgets on 2 MiB threads (see below). |

### Understanding `zz_ir_probe.rs` and `zz_recursion.rs`

Two integration test files carry the `zz_` prefix so they sort last in directory listings and `cargo test` output:

- **[tests/zz_ir_probe.rs](../tests/zz_ir_probe.rs)** is a lightweight diagnostic probe for inspecting raw lowered `PlanGraph` IR and optimizer output on tricky SQL shapes (`UNION`/`UNION ALL`/`INTERSECT`/`EXCEPT` and correlated scalar/`IN` subqueries). `raw_lowered_plans` prints `PlanGraph::explain_logical(None)` and `validate(&g, true)` results; `release_mode_no_validate` runs `optimize_with_config` with `validate_each_pass: false` and prints the resulting logical plan. Neither test asserts on validation or optimization errors—run it with stdout visible when debugging IR lowering or optimizer passes:

  ```bash
  cargo test --locked --test zz_ir_probe -- --nocapture
  ```

- **[tests/zz_recursion.rs](../tests/zz_recursion.rs)** combines a configurable one-shot recursion probe with stack-overflow regression tests:
  - `stage_recursion_one_shot` builds a synthetic query and runs it on a spawned thread with a configurable stack size. Override defaults with environment variables: `STAGE=bind|lower|validate|optimize|execute` (default `lower`), `N=<terms>` (default `100`), `OP=AND|OR|PLUS|UNION|MIXED|SUBQ|DERIVED` (default `AND`), `STACK=<bytes>` (default `1 MiB`), and for `OP=MIXED`, `LEVELS` and `BRANCHES`.
  - The regression tests run on 2 MiB threads. They nest subqueries to the limit in every position that can hold one (derived tables, CTEs, `WHERE`, `SELECT`, `HAVING`, `ORDER BY` and `JOIN ON`), build expressions 120 levels deep, and combine 64 nested tables with 65 set-operation branches. Input over a budget must return an error. An overflow aborts the whole test binary instead of failing one test.
  - `parser_recursion_fits_its_reserved_stack_at_every_depth` parses the syntax that needs the most stack per level at every depth from 1 to 59. `stack_segments_are_charged_to_the_memory_limit` checks that a deep statement fails with `MemoryLimitExceeded` under a 1 MiB limit while a long flat one still runs.
  - `lowered_subqueries_resolve_every_enclosing_scope` checks the rows of correlated subqueries that read several enclosing scopes.

---

## Unit test locations

Small unit test modules sit in an inline `#[cfg(test)] mod tests` block at the bottom of their file. Large ones live in a sibling `tests.rs`, so production modules stay readable. [src/db/tests/adversarial.rs](../src/db/tests/adversarial.rs) holds the failure cases that need internal hooks: publication at a full memory limit, a failed spine write before the WAL, vacuum ahead of a lagging async view, and commits reordered during an active spill. [src/db/tests/size_limit.rs](../src/db/tests/size_limit.rs) fills databases with a small `max_database_bytes`, and adds up the real sizes of their files at every write.

`#[cfg(test)]` fault-injection hooks live in [src/storage/disk.rs](../src/storage/disk.rs), [src/storage/buffer_pool.rs](../src/storage/buffer_pool.rs), [src/wal/manager.rs](../src/wal/manager.rs) and [src/btree/mod.rs](../src/btree/mod.rs).

`#[cfg(test)]` does not reach into another crate. So hooks in `fdb-query` that tests of `fdb` use are behind `#[cfg(any(test, feature = "test-hooks"))]`: the probes in [profile.rs](../crates/fdb-query/src/exec/profile.rs), the counting allocator in [test_alloc.rs](../crates/fdb-query/src/test_alloc.rs), refused admissions, failing writes of runs, and tables in memory. Wherever such a hook is set, called or read, it needs the same condition, or a test counts nothing without failing to compile. Only the `dev-dependencies` of `fdb` switch the feature on, and never a normal build. This includes `cargo build --all-targets`, so build programs for measurements without it. Hooks that only tests of the same crate use stay `#[cfg(test)]`.

| Subsystem | Files with unit tests |
| --- | --- |
| **Core & database** | [crates/fdb-query/src/checksum.rs](../crates/fdb-query/src/checksum.rs), [src/db/tests.rs](../src/db/tests.rs), [src/db/tests/adversarial.rs](../src/db/tests/adversarial.rs) |
| **Pages & storage** | [src/page/index_page.rs](../src/page/index_page.rs), [src/page/meta.rs](../src/page/meta.rs), [src/page/mod.rs](../src/page/mod.rs), [src/storage/buffer_pool.rs](../src/storage/buffer_pool.rs) |
| **B+ tree & indexes** | [src/btree/mod.rs](../src/btree/mod.rs), [crates/fdb-query/src/index/key.rs](../crates/fdb-query/src/index/key.rs) |
| **MVCC & WAL** | [src/mvcc/hint_sweeper.rs](../src/mvcc/hint_sweeper.rs), [src/mvcc/txn.rs](../src/mvcc/txn.rs), [src/wal/manager.rs](../src/wal/manager.rs), [src/wal/record.rs](../src/wal/record.rs) |
| **CDC & DBSP** | [src/cdc/codec.rs](../src/cdc/codec.rs), [crates/fdb-query/src/exec/block.rs](../crates/fdb-query/src/exec/block.rs), [src/cdc/log.rs](../src/cdc/log.rs), [src/cdc/manifest.rs](../src/cdc/manifest.rs), [src/cdc/mod.rs](../src/cdc/mod.rs), [src/cdc/segment.rs](../src/cdc/segment.rs), [crates/fdb-query/src/dbsp/circuit/tests.rs](../crates/fdb-query/src/dbsp/circuit/tests.rs), [crates/fdb-query/src/dbsp/operator.rs](../crates/fdb-query/src/dbsp/operator.rs), [crates/fdb-query/src/dbsp/ops/join.rs](../crates/fdb-query/src/dbsp/ops/join.rs), [crates/fdb-query/src/dbsp/ops/mod.rs](../crates/fdb-query/src/dbsp/ops/mod.rs), [crates/fdb-query/src/dbsp/retire.rs](../crates/fdb-query/src/dbsp/retire.rs), [crates/fdb-query/src/local/tests.rs](../crates/fdb-query/src/local/tests.rs), [src/dbsp/step.rs](../src/dbsp/step.rs) |
| **Push pipelines** | [crates/fdb-query/src/exec/pipeline/agg/exact_float_sum.rs](../crates/fdb-query/src/exec/pipeline/agg/exact_float_sum.rs), [crates/fdb-query/src/exec/pipeline/agg/tests.rs](../crates/fdb-query/src/exec/pipeline/agg/tests.rs), [crates/fdb-query/src/exec/pipeline/agg/wide_sum.rs](../crates/fdb-query/src/exec/pipeline/agg/wide_sum.rs), [crates/fdb-query/src/exec/pipeline/join/tests.rs](../crates/fdb-query/src/exec/pipeline/join/tests.rs), [crates/fdb-query/src/exec/pipeline/memory_tables.rs](../crates/fdb-query/src/exec/pipeline/memory_tables.rs), [crates/fdb-query/src/exec/pipeline/mod.rs](../crates/fdb-query/src/exec/pipeline/mod.rs), [crates/fdb-query/src/exec/pipeline/plan.rs](../crates/fdb-query/src/exec/pipeline/plan.rs), [crates/fdb-query/src/exec/pipeline/pool.rs](../crates/fdb-query/src/exec/pipeline/pool.rs), [crates/fdb-query/src/exec/pipeline/pressure.rs](../crates/fdb-query/src/exec/pipeline/pressure.rs), [crates/fdb-query/src/exec/pipeline/scan.rs](../crates/fdb-query/src/exec/pipeline/scan.rs), [crates/fdb-query/src/exec/pipeline/scheduler/tests.rs](../crates/fdb-query/src/exec/pipeline/scheduler/tests.rs), [crates/fdb-query/src/exec/pipeline/sort/tests.rs](../crates/fdb-query/src/exec/pipeline/sort/tests.rs), [crates/fdb-query/src/exec/pipeline/spool.rs](../crates/fdb-query/src/exec/pipeline/spool.rs), [crates/fdb-query/src/exec/pipeline/window/tests.rs](../crates/fdb-query/src/exec/pipeline/window/tests.rs), [src/exec/storage/inlj_tests.rs](../src/exec/storage/inlj_tests.rs), [src/exec/storage/mod.rs](../src/exec/storage/mod.rs), [src/exec/storage/scan.rs](../src/exec/storage/scan.rs) |
| **Out-of-core spill** | [crates/fdb-query/src/exec/spill/hash_part.rs](../crates/fdb-query/src/exec/spill/hash_part.rs), [crates/fdb-query/src/exec/spill/manager.rs](../crates/fdb-query/src/exec/spill/manager.rs), [crates/fdb-query/src/exec/spill/memory.rs](../crates/fdb-query/src/exec/spill/memory.rs), [crates/fdb-query/src/exec/spill/merge/tests.rs](../crates/fdb-query/src/exec/spill/merge/tests.rs), [crates/fdb-query/src/exec/spill/mod.rs](../crates/fdb-query/src/exec/spill/mod.rs), [crates/fdb-query/src/exec/spill/run_file/paged_index_tests.rs](../crates/fdb-query/src/exec/spill/run_file/paged_index_tests.rs), [crates/fdb-query/src/exec/spill/run_file/tests.rs](../crates/fdb-query/src/exec/spill/run_file/tests.rs), [crates/fdb-query/src/exec/spill/spine/tests.rs](../crates/fdb-query/src/exec/spill/spine/tests.rs), [crates/fdb-query/src/exec/spill/workspace.rs](../crates/fdb-query/src/exec/spill/workspace.rs) |
| **Queries that need a database** | [src/exec/database_tests/profile.rs](../src/exec/database_tests/profile.rs), [src/exec/database_tests/read_sweep.rs](../src/exec/database_tests/read_sweep.rs), [src/exec/database_tests/recursive.rs](../src/exec/database_tests/recursive.rs) |
| **Vectorized execution & expressions** | [crates/fdb-query/src/exec/batch.rs](../crates/fdb-query/src/exec/batch.rs), [crates/fdb-query/src/exec/group_index.rs](../crates/fdb-query/src/exec/group_index.rs), [crates/fdb-query/src/exec/join_core.rs](../crates/fdb-query/src/exec/join_core.rs), [crates/fdb-query/src/exec/keys.rs](../crates/fdb-query/src/exec/keys.rs), [crates/fdb-query/src/exec/mod.rs](../crates/fdb-query/src/exec/mod.rs), [crates/fdb-query/src/exec/profile.rs](../crates/fdb-query/src/exec/profile.rs), [crates/fdb-query/src/exec/selection.rs](../crates/fdb-query/src/exec/selection.rs), [crates/fdb-query/src/exec/vec_expr/tests.rs](../crates/fdb-query/src/exec/vec_expr/tests.rs), [crates/fdb-query/src/exec/vec_expr/tests/differential.rs](../crates/fdb-query/src/exec/vec_expr/tests/differential.rs) |
| **SQL compiler & executor** | [crates/fdb-query/src/stack.rs](../crates/fdb-query/src/stack.rs), [crates/fdb-query/src/sql/binder/budget.rs](../crates/fdb-query/src/sql/binder/budget.rs), [src/sql/executor.rs](../src/sql/executor.rs), [crates/fdb-query/src/sql/expr/like.rs](../crates/fdb-query/src/sql/expr/like.rs), [crates/fdb-query/src/sql/ir/validate.rs](../crates/fdb-query/src/sql/ir/validate.rs), [crates/fdb-query/src/sql/opt/access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs), [crates/fdb-query/src/sql/opt/decorrelate.rs](../crates/fdb-query/src/sql/opt/decorrelate.rs), [crates/fdb-query/src/sql/opt/join_order.rs](../crates/fdb-query/src/sql/opt/join_order.rs), [crates/fdb-query/src/sql/opt/mod.rs](../crates/fdb-query/src/sql/opt/mod.rs), [crates/fdb-query/src/sql/opt/rewrite.rs](../crates/fdb-query/src/sql/opt/rewrite.rs), [crates/fdb-query/src/sql/opt/stats.rs](../crates/fdb-query/src/sql/opt/stats.rs), [src/sql/stats.rs](../src/sql/stats.rs), [crates/fdb-query/src/sql/types.rs](../crates/fdb-query/src/sql/types.rs) |

---

## Writing tests

Choose the test layer and verification commands based on what your change touches:

```mermaid
flowchart TD
    CHG["Your change"] --> KIND{"What kind of behavior?"}
    KIND -- "Internal invariant or codec" --> UNIT["Add unit test in the module"]
    KIND -- "Public behavior / SQL / MVCC / CDC" --> REG["Add regression test in matching tests/*_tests.rs"]
    KIND -- "Durability, WAL, or format change" --> REOPEN["Add drop-and-reopen test in tests/recovery_tests.rs or cdc_tests.rs"]
    KIND -- "Latches, CoW pool, group commit, or MT execution" --> CONC["Add threaded test in tests/concurrency_tests.rs or group_commit_tests.rs"]
    UNIT --> CHECK1["cargo test --locked --all-targets"]
    REG --> CHECK1
    REOPEN --> CHECK1
    CONC --> CHECK2["cargo test --locked --release --test concurrency_tests"]
    CHECK1 --> LINT["cargo fmt --all -- --check && cargo clippy --locked --all-targets -- -D warnings"]
    CHECK2 --> LINT
```

All integration tests allocate unique temporary database directories under `std::env::temp_dir()` keyed by test name and `std::process::id()`, removing any leftover directory before opening and cleaning up when done:

```rust
fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}
```

### Behavioral regression test

Patterned on [tests/mvcc_tests.rs](../tests/mvcc_tests.rs): isolate the exact scenario that regressed, assert both the error/state transition and post-condition, and clean up the directory.

```rust
use fdb::{ColumnDef, DataType, Database, DbConfig, Error, Value};

#[test]
fn concurrent_update_returns_write_conflict() {
    let dir = test_dir("mvcc_conflict_regression");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("qty", DataType::Int64, false)])
        .unwrap();

    let mut seed = db.begin_txn();
    let rid = seed.insert(tid, vec![Value::Int64(10)]).unwrap();
    seed.commit().unwrap();

    let mut t1 = db.begin_txn();
    let mut t2 = db.begin_txn();
    assert!(t1.update(tid, rid, &[(0, Value::Int64(20))]).unwrap());
    assert!(matches!(
        t2.update(tid, rid, &[(0, Value::Int64(30))]),
        Err(Error::WriteConflict { .. })
    ));
    t2.abort().unwrap();
    t1.commit().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}
```

### Durability-after-reopen test

Patterned on [tests/recovery_tests.rs](../tests/recovery_tests.rs): for any crash-recovery, WAL, checkpoint, or persistence fix, drop the `Database` handle (without checkpointing if testing WAL redo/undo), optionally simulate an uncommitted crash with `std::mem::forget(txn)` or append torn bytes to `wal.log`, reopen the same directory, and assert both `Database::last_recovery()` metadata and visible data.

```rust
use fdb::{ColumnDef, DataType, Database, DbConfig, Value};

#[test]
fn committed_writes_survive_uncheckpointed_reopen_while_leaked_txn_undoes() {
    let dir = test_dir("reopen_durability");
    let cfg = DbConfig {
        page_size: 16_384,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, committed_rid, ghost_rid) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("ledger", vec![ColumnDef::new("seq", DataType::Int64, false)])
            .unwrap();

        let mut committed = db.begin_txn();
        let committed_rid = committed.insert(tid, vec![Value::Int64(42)]).unwrap();
        committed.commit().unwrap();

        // Leak an uncommitted transaction so its Drop does not write TxnAbort,
        // then flush WAL via a second commit before dropping `db` without checkpoint().
        let mut crashed = db.begin_txn();
        let ghost_rid = crashed.insert(tid, vec![Value::Int64(-1)]).unwrap();
        std::mem::forget(crashed);

        let mut flusher = db.begin_txn();
        flusher.insert(tid, vec![Value::Int64(43)]).unwrap();
        flusher.commit().unwrap();
        (tid, committed_rid, ghost_rid)
    };

    let reopened = Database::open(&dir, cfg).unwrap();
    let rec = reopened.last_recovery().expect("WAL recovery must have run");
    assert_eq!(rec.undone_txns, 1);

    let read = reopened.begin_txn();
    assert_eq!(
        read.get(tid, committed_rid).unwrap().unwrap().values[0],
        Value::Int64(42)
    );
    assert!(read.get(tid, ghost_rid).unwrap().is_none());

    let _ = std::fs::remove_dir_all(&dir);
}
```

### Release-mode concurrency test

Patterned on [tests/concurrency_tests.rs](../tests/concurrency_tests.rs): share an `Arc<Database>` across writer and wait-free Arrow reader threads, signal readers to stop with an `AtomicBool` after writers join, verify end-state invariants (such as DBSP view parity or reopen survival), and run the suite under `--release` (`opt-level = 3`, thin LTO) so timing races are not masked by debug overhead.

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use fdb::{ColumnDef, DataType, Database, DbConfig, Value};

#[test]
fn concurrent_writers_and_wait_free_arrow_readers() {
    let dir = test_dir("concurrent_htap_example");
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                page_size: 16_384,
                buffer_pool_pages: 64,
                sync_on_commit: false,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let tid = db
        .create_table("events", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let scans = Arc::new(AtomicUsize::new(0));

    let reader = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        let scans = Arc::clone(&scans);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let txn = db.begin_txn();
                let _ = txn.scan_all_arrow(tid, Some(&[0])).unwrap();
                scans.fetch_add(1, Ordering::Relaxed);
            }
        })
    };

    let mut writers = Vec::new();
    for w in 0..4i64 {
        let db = Arc::clone(&db);
        writers.push(thread::spawn(move || {
            for i in 0..100i64 {
                let mut txn = db.begin_txn();
                txn.insert(tid, vec![Value::Int64(w * 1000 + i)]).unwrap();
                txn.commit().unwrap();
            }
        }));
    }

    for h in writers {
        h.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    reader.join().unwrap();

    let txn = db.begin_txn();
    let total_rows: usize = txn
        .scan_all_arrow(tid, Some(&[0]))
        .unwrap()
        .iter()
        .map(|b| b.visible_count())
        .sum();
    assert_eq!(total_rows, 400);

    let _ = std::fs::remove_dir_all(&dir);
}
```

Run concurrency suites in release mode before opening a PR:

```bash
cargo test --locked --release --test concurrency_tests
```

---

## Fuzzing

Whatever decodes bytes from a file, a connection or a user has a fuzz target in [fuzz/](../fuzz/). A fuzzer changes inputs, sees which code each one reaches, and keeps those that reach something new. `fuzz/` is a workspace of its own, so a normal build neither downloads nor builds its dependency `libfuzzer-sys`. Neither `cargo fuzz` nor a nightly compiler is needed:

```bash
TMPDIR=/var/tmp fuzz/run.sh frame 60
```

| Target | Input | Also checked |
| --- | --- | --- |
| `frame` | Frames of a connection, one after the other | What was decoded is the same after encoding and decoding it |
| `sql` | A statement of a user who sees a part of the database, up to the finished plan | Names of hidden tables do not appear, and guessing one gives the same answer as a name that does not exist |
| `wal` | The type and payload of a record | The same as for `frame` |
| `catalog` | The catalog or meta page | The same after writing and reading it |
| `leaf` | A leaf or internal page of a table or an index, then what scans read from it | |
| `cdc` | A segment or the manifest of the CDC log | The same for the manifest |
| `view` | The manifest or a run of a view checkpoint | The same for the manifest |
| `open` | One change of a page or a log record of a small database, which is then opened, read and changed, twice | |

- **What is a failure:** a panic, more than 60 seconds for an input, or an allocation of more than 512 MiB at once. An error is fine. An input that takes 5 seconds is only reported, because a stall of the disk also counts.
- **Checksums** are put in by the targets ([targets.rs](../fuzz/src/targets.rs)). Otherwise nearly every input would end at the first one.
- **The first inputs** come from a small database with every kind of object ([seeds.rs](../fuzz/src/seeds.rs)). After a new kind of object or record, add it to `OBJECTS`.
- **If a target fails,** it writes the input to `fuzz/artifacts/<target>/`. Fix the cause, and copy the input to `tests/data/fuzz/<target>-<what>`. [fuzz_findings_tests.rs](../tests/fuzz_findings_tests.rs) then runs it with every `cargo test`.
- **Resources:** a target uses one processor and up to 2 GiB of memory. Run as many at a time as half of the free processors and memory allow. What it has learned stays in `fuzz/corpus/`, which git ignores, and its other files go to a directory in `TMPDIR`, which is removed at the end. It must not be in memory or on NFS.

---

## Tests with real file systems

`failed_sync_tests.rs` and `full_disk_tests.rs` simulate a disk that fails, and so only know the rules that they were given. [device-tests/](../device-tests/) lets Linux decide what is left on an ext4 file system. It is a program and a workspace of its own, needs Linux with `sudo`, and is no part of `cargo test`:

```bash
device-tests/run.sh power 100
```

| Kind | What happens |
| --- | --- |
| `power` | Random statements on a disk that records every write (`dm-log-writes`). A mark follows each statement that the database reported as done. The recording is then replayed up to 16 moments, half of them right after the disk wrote its cache. Each time, the file system is mounted and the database opened. Every third run uses ext4 without a journal: with one, a sync of any file also saves all earlier changes of directories, which hides that a sync of a directory is missing. Without one, ext4 itself loses a whole file now and then. The run says how many of its moments it skipped because of that |
| `full` | A file system of 64 to 256 MiB is full now and then, because of a file next to the database. ext4 often notices that only during a sync. Before each check, it is made larger if there is too little room to open the database |
| `errors` | All writes fail for a few statements (`dm-flakey`). ext4 then usually refuses everything until it is mounted again, after `e2fsck` |

Afterwards, every reported commit has to be there and no failed one, the table has to agree with its indexes and views, the database has to be usable, and `pax-inspect verify` must find nothing.

- **Arguments:** the kind, the number of runs (100), and the first seed (1). Three runs go on at the same time.
- **What it does as root:** it only starts `modprobe` for the two modules, `losetup`, `dmsetup`, `mount` and `umount`, with `sudo -n` and their full paths. Everything else runs as the user, including the database.
- **What it touches:** only files in a new directory `fdbtest-<pid>` in `$TMPDIR` (`/var/tmp`), and loop devices, mounts and mapped devices for them. All are removed at the end, also after an error. The kernel modules stay loaded.
- **After `kill -9`,** `device-tests/run.sh clean` removes what is left of programs that do not run any more. It also deletes the files of failed runs.
- **If a run fails,** its directory stays, and the message names it. `device-tests/run.sh replay <directory>` checks a recording of `power` again. The other kinds are repeated with their seed. Turn the cause into an ordinary test where it can be simulated.

---

## Maintaining the documentation gate

[tests/docs_tests.rs](../tests/docs_tests.rs) guards all Markdown files in `docs/*.md` plus the repo-root `ROOT_MARKDOWN_FILES` (`README.md` and `AGENTS.md`) against mentioning identifiers that have been deleted from the code (`docs_do_not_mention_identifiers_removed_from_src`), and against relative links without a file (`links_in_the_docs_lead_to_a_file`).

Because this repository has no CI workflow file, this test acts as the in-repo grep gate during `cargo test --locked --all-targets`:

- Each entry in `FORBIDDEN_IDENTIFIERS` is a `(&str, &str)` pair `(identifier, reason)`.
- Matching is a plain line-by-line substring check (`line.contains(identifier)`), so **never** write a forbidden identifier anywhere in `docs/*.md`, `README.md`, or `AGENTS.md`—not even as a historical aside. Describe removed designs in prose instead.
- `docs_tests.rs` also asserts that `docs/*.md` is non-empty and that every file in `ROOT_MARKDOWN_FILES` exists, preventing the gate from passing vacuously if a file is moved or renamed.

### When you remove a public identifier

1. Add a new `(exact_spelling, why_it_is_forbidden)` tuple to `FORBIDDEN_IDENTIFIERS` in [tests/docs_tests.rs](../tests/docs_tests.rs):

   ```rust
   const FORBIDDEN_IDENTIFIERS: &[(&str, &str)] = &[
       // ... existing entries ...
       (
           "old_removed_symbol",
           "removed in <change>: replaced by <new API> in src/<module>",
       ),
   ];
   ```

2. Run the gate:

   ```bash
   cargo test --locked --test docs_tests
   ```

3. Update every `file:line` site reported in the failure message until the gate passes.
4. Remove an entry from `FORBIDDEN_IDENTIFIERS` only if an identifier with that exact spelling is genuinely reintroduced.

---

## Benchmarks

[src/bin/pax-bench.rs](../src/bin/pax-bench.rs) is a self-contained HTAP and durability benchmark harness. Run it in release mode (`Cargo.toml` configures `opt-level = 3`, `lto = "thin"`, `codegen-units = 1`):

```bash
TMPDIR=/var/tmp cargo run --release --bin pax-bench
```

**No benchmark starts where it could do harm.** [bench_tmp](../src/bin/bench_tmp/mod.rs) prints how much memory and disk space a run needs, and ends it with status 2 if that is more than half of what is free, or if `TMPDIR` is in memory or on NFS. `/tmp` is in memory on many systems. A new benchmark has to use it too, and [bench_tmp_tests.rs](../tests/bench_tmp_tests.rs) lists them all. The estimate is for the largest size of the files at a time, and not for everything that is written: `view-cdc-bench large` has 1.1 GiB of files and writes 10 GB.

[src/bin/view-cdc-bench.rs](../src/bin/view-cdc-bench.rs) measures what [durable view subscriptions](CDC.md#durable-view-subscriptions) cost commits, async views and the disk, and compares [in-memory views](SQL.md#in-memory-views) with durable ones. It takes about four minutes, or name any of its parts `steady`, `large`, `abandoned` and `memory`. It uses and deletes its own directory under `TMPDIR`, which must be on a local disk:

```bash
TMPDIR=/var/tmp cargo run --release --bin view-cdc-bench
```

[src/bin/ingest-bench.rs](../src/bin/ingest-bench.rs) measures [Z-set ingestion](RUST_API.md#applying-z-set-deltas-ingestmodrs): single rows and 10,000 rows per delta on each access path, pushes from several streams, and copies that catch up with or follow a source. It takes about two minutes and up to 1.1 GiB of disk space. Name any of its parts `apply`, `streams`, `catchup` and `live` to run only those. `commits=<n>` sets how many source commits to catch up with, and `pages=<n>` makes the buffer pool smaller, up to 4096 pages, so that pages are evicted while deltas are applied. It uses and deletes its own directory under `TMPDIR`:

```bash
TMPDIR=/var/tmp cargo run --release --bin ingest-bench -- apply streams
```

[src/bin/rights-bench.rs](../src/bin/rights-bench.rs) measures what [users and rights](SQL.md#users-and-rights) cost: calls of the host, of a user and of a user with a condition, commits with a view, reading a slot, and a database with up to 100 users. It takes about half a minute. Name any of its parts `calls`, `views`, `events` and `many` to run only those. It uses and deletes its own directory under `TMPDIR`:

```bash
TMPDIR=/var/tmp cargo run --release --bin rights-bench
```

[src/bin/live-view-bench.rs](../src/bin/live-view-bench.rs) measures how long the commits of an application take that changes one row at a time: with many in-memory views, with 100 views that share the pool of a user, with `LIMIT` views, while views merge and are read in between, with a view that computes much, with [views without contents](SQL.md#views-without-contents) and how long creating those takes, with up to 500 views that a commit does not concern, and during `CHECKPOINT`, `VACUUM` and `CREATE INDEX`, for which it also shows how much was written to `data.pax`. Its part `index` does the same for an index that is larger than the default buffer pool and for the checkpoint after it, and shows how many changed pages were evicted. `cancel` cancels such a build. `open` creates and drops small views of a large table that an index can fill, and shows what that costs the commits of another application. It also counts how often the threads of an idle database wake up. All parts take about eight minutes. Name any of `views`, `pool`, `limit`, `merge`, `step`, `changes`, `skip`, `create`, `open`, `maintenance`, `index`, `cancel` and `idle` to run only those. `rows=N` sets the size of the table for `changes`, `create`, `open`, `maintenance`, `index` and `cancel`, `pages=N` the size of the buffer pool, up to 4096 pages, `rounds=N` how often `index` repeats, `secs=N` how long `idle` counts:

```bash
TMPDIR=/var/tmp cargo run --release --bin live-view-bench -- idle secs=60
```

[src/bin/udf-bench.rs](../src/bin/udf-bench.rs) measures compiled native scalar function performance on Linux x86-64: channel-only and integrated 1-row latency (cold, wake, steady, `poll=0` vs `10 µs`), dense and sparse 4,096-row batches, 1-row commits with a materialized view vs matched built-in baseline, combined host + worker CPU at 1 call/ms, zero idle worker CPU/wakeups, NU-28 zero-activity checks, multi-thread pool contention, and non-UDF baseline queries/commits. Build `fdb-udf-worker` in release mode first, or name any subset of `channel`, `calls`, `batch`, `commit`, `periodic`, `idle`, `zero`, `contention`, and `baseline`:

```bash
cargo build --locked --release --bin fdb-udf-worker
TMPDIR=/var/tmp cargo run --locked --release --bin udf-bench
```

[local_view_bench.rs](../crates/fdb-query/examples/local_view_bench.rs) measures how long an app waits for a [view without a database](RUST_API.md#views-without-a-database-localrs): checking a query, creating the view and a change of one row, with 10,000 and 100,000 rows. It uses one thread and no files, and takes a few seconds:

```bash
cargo run --release -p fdb-query --example local_view_bench
```

### Flags and temporary directories

- `--keep-sample`: preserves `fdb_bench_32768` in `TMPDIR` at the end of the run so you can inspect it with `pax-inspect` (`summary`, `tree orders`, `page <id>`, `wal`, `verify`). Without this flag, all benchmark directories are deleted when their sub-run finishes.
- **Directory warning**: `pax-bench` unconditionally deletes and recreates its fixed directories under `TMPDIR`: `fdb_bench_16384`, `fdb_bench_32768`, `fdb_bench_65536`, `fdb_bench_group_commit_serial`, and `fdb_bench_group_commit_grouped`.

### What `pax-bench` measures

First, `run_suite_for_page_size` runs a 7-stage workload for each of **16 KiB**, **32 KiB**, and **64 KiB** pages (`num_rows = 20_000`, `buffer_pool_pages = 512`, `avg_varlen_budget = 24`, `sync_on_commit = false` to isolate engine throughput from SSD `fdatasync` latency) on a 6-column `orders` table containing fixed-width columns, an inline `<= 12 B` `VarChar` (`sku`), and an in-page heap `> 12 B` `VarChar` (`note`):

| Stage | Workload | Metrics printed |
| --- | --- | --- |
| 1. Batched OLTP inserts | 20,000 rows in transactions of 100 rows (triggers B+ tree splits) | Wall time (ms), rows/sec |
| 2. Projected point reads | 5,000 random-stride `get_projected` lookups on 1 column (`amount`) | Wall time (ms), ops/sec |
| 3. Single-column MVCC updates | 2,000 updates in transactions of 50 rows | Wall time (ms), ops/sec |
| 4. Zero-copy Arrow scans | 2-column projected filtered `aggregate_f64_batches` vs full 6-column scan | Wall time (ms) for each, PAX projection speedup |
| 5. DBSP incremental view | Creates a `MaterializedView` (`sum_by_region`) via `create_materialized_view` and times a 10-row update commit | IVM step latency (ms) vs full projected scan |
| 6. Concurrent HTAP (200 ms) | 2 OLTP update threads + 2 wait-free Arrow OLAP scan threads | Commits, scans, buffer-pool CoW clone rate (`cow_clones` vs `inplace_mutations`), MVCC hint-bit fast-path hit rate and sweeper counters |
| 7. Checkpoint & WAL recovery | `checkpoint()`, 100 post-checkpoint inserts without another checkpoint, drop, reopen | Checkpoint time (ms), recovery time (ms), replayed WAL record count |

Second, `run_group_commit_benchmark` runs 8 concurrent writer threads × 40 single-row commits (320 durable commits total, 32 KiB pages, `buffer_pool_pages = 256`, `sync_on_commit = true`) comparing `GroupCommitConfig { enabled: false, .. }` (serial `fdatasync`) against `GroupCommitConfig::default()` (grouped epochs), reporting commits/sec, sync epochs, average and max commits per sync, and speedup.

---

## On-disk format change checklist

Before changing any persisted page, catalog, WAL, CDC, or spill run layout, read [docs/STORAGE_FORMAT.md](STORAGE_FORMAT.md) (especially §9, *Format versions and compatibility*).

### Authoritative magic numbers and versions

`fdb` checks file identity and format versions for **exact equality** on open in both directions—there is **no in-place migration and no downgrade**, and `checkpoint()` never converts between versions.

| Artifact | Magic / Identity | Version constant | Source |
| --- | --- | --- | --- |
| `data.pax` `MetaPage` | `FILE_MAGIC = b"PAXDB004"` (`LEGACY_FILE_MAGICS` has `PAXDB001` to `PAXDB003`) | `FORMAT_VERSION = 1` | [src/page/meta.rs](../src/page/meta.rs) |
| `data.pax` `PageHeader` | `PAGE_MAGIC_BYTE = 0x50` (`'P'`), `PageType` `0..=7` | `CatalogPage` checks `schema_version == FORMAT_VERSION` | [src/page/mod.rs](../src/page/mod.rs), [src/page/meta.rs](../src/page/meta.rs) |
| `wal.log` frames | `WAL_MAGIC = 0x5741_4C32` (`"WAL2"`) | `WalRecordType` tags `1..=23` | [src/wal/record.rs](../src/wal/record.rs) |
| `cdc/seg_*.clog` | `SEGMENT_MAGIC = b"FDBC"`, `FRAME_MAGIC = b"CFRM"`, `INDEX_MAGIC = b"CIDX"` | `SEGMENT_VERSION = 1` | [src/cdc/segment.rs](../src/cdc/segment.rs) |
| `cdc/manifest.current` | `MANIFEST_MAGIC = b"FDSM"` | `MANIFEST_FORMAT_VERSION = 1` | [src/cdc/manifest.rs](../src/cdc/manifest.rs) |
| `ColumnarBlock` (CDC & `.run`) | `BLOCK_MAGIC = b"FDBB"` | Flags bit 0 `FLAG_HAS_WEIGHTS`, bit 1 `FLAG_HAS_KEYS` | [crates/fdb-query/src/exec/block.rs](../crates/fdb-query/src/exec/block.rs) |
| Ephemeral `.run` and `.spine` files | `RUN_MAGIC = b"FDBR"` | `RUN_VERSION = 1` | [crates/fdb-query/src/exec/spill/run_file/mod.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs) |

### Checklist for any persisted layout change

- [ ] **Bump the version (and file magic if reusing version numbers or breaking pre-version framing)**:
  - Update `FORMAT_VERSION` (and `FILE_MAGIC` / `LEGACY_FILE_MAGICS` if changing file identity) in [src/page/meta.rs](../src/page/meta.rs), `WAL_MAGIC` / `WalRecordType` in [src/wal/record.rs](../src/wal/record.rs), `SEGMENT_VERSION` in [src/cdc/segment.rs](../src/cdc/segment.rs), `MANIFEST_FORMAT_VERSION` in [src/cdc/manifest.rs](../src/cdc/manifest.rs), or `RUN_VERSION` in [crates/fdb-query/src/exec/spill/run_file/mod.rs](../crates/fdb-query/src/exec/spill/run_file/mod.rs) as applicable.
- [ ] **Fail closed before mutating anything on disk**:
  - Verify that `Database::open` rejects unknown magics (`Error::UnsupportedFileFormat`) and foreign versions (`Error::UnsupportedFormatVersion`) *before* recovery reads or truncates `wal.log`, leaving `data.pax` and `wal.log` byte-identical.
- [ ] **Bound all untrusted lengths and counts before allocation**:
  - Follow the pattern in [src/page/meta.rs](../src/page/meta.rs) and [src/cdc/manifest.rs](../src/cdc/manifest.rs): validate every decoded `u32` count against the remaining buffer bytes before calling `Vec::with_capacity`, reject trailing bytes where applicable, and cover header metadata in CRC32C checksums.
  - FDBR v1 requires `RUN_FLAG_HAS_DESCRIPTOR_CRC` on both `.run` and `.spine` files. Verify the descriptor CRC32C before decoding the schema, sort directions, Bloom policy or run statistics.
- [ ] **Update `pax-inspect` verification**:
  - Update decoding and structural checks in [src/bin/pax-inspect.rs](../src/bin/pax-inspect.rs) (`summary`, `verify`, `tree`, `page`, `wal`) so `pax-inspect verify` validates the new layout.
- [ ] **Update documentation**:
  - Update byte offsets, field tables, and §9 in [docs/STORAGE_FORMAT.md](STORAGE_FORMAT.md).
- [ ] **Add recovery and rejection regression tests**:
  - Add reopen-without-checkpoint, checkpoint-and-reopen, torn-tail, and foreign-version/legacy-magic rejection tests in [tests/recovery_tests.rs](../tests/recovery_tests.rs) (and [tests/cdc_tests.rs](../tests/cdc_tests.rs) or [tests/spill_tests.rs](../tests/spill_tests.rs) as appropriate).
- [ ] **Call out compatibility impact in the PR**:
  - Explicitly state whether existing databases can be opened or must be recreated/exported.

---

## Commit and pull request checklist

There is no mandatory commit-prefix convention in this repository; write a concise, imperative subject describing the change (for example, `Fix WAL replay after a page split`).

Before opening a pull request:

- [ ] `cargo fmt --all -- --check` passes.
- [ ] `cargo clippy --locked --all-targets -- -D warnings` passes.
- [ ] `cargo test --locked --all-targets` passes (including `tests/docs_tests.rs`).
- [ ] If you touched locking, MVCC, the buffer pool, group commit, hint sweeping, or parallel pipelines, `cargo test --locked --release --test concurrency_tests` passes.
- [ ] Every behavior change has a regression test; durability fixes verify state after dropping and reopening the database.
- [ ] Any new `unsafe` block has a `// SAFETY:` comment documenting its invariants.
- [ ] Any removed public identifier is added to `FORBIDDEN_IDENTIFIERS` in [tests/docs_tests.rs](../tests/docs_tests.rs) and stale doc mentions are cleaned up.
- [ ] Any on-disk format or compatibility change follows the [On-disk format change checklist](#on-disk-format-change-checklist) and is called out clearly in the PR description.
- [ ] The PR description summarizes the behavior change, lists the exact commands you ran, and links any relevant issue.
- [ ] If remediating a security finding, independently verify the defect, patch defensively without breaking intended functionality, add safe local regression tests, and document any remaining risks.
