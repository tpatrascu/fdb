# Repository Guidelines

## Project Structure

`fdb` is a Rust 2024 storage engine in a four-crate workspace. `fdb` in the repository root has everything about stored data, and `fdb-query` in `crates/fdb-query/` has types, SQL queries, execution and the circuits of views, without storage. `src/lib.rs` exposes the library API, and `src/db/mod.rs` coordinates databases and transactions. `src/page/`, `src/storage/`, and `src/btree/` implement the PAX page layout, disk and buffer pool, and clustered index, with secondary indexes in `src/index/`. Transaction visibility lives in `src/mvcc/`, logging and recovery in `src/wal/`, and the logical Z-set CDC log in `src/cdc/`. `src/ingest/` applies Z-set deltas to tables, once per numbered batch if they come through an ingest stream. `src/rights/` stores users and their rights and decides what a user sees. `src/udf/` stores native scalar functions and manages their out-of-process worker pool. Scans over pages and what queries read from the database are in `src/exec/`, the morsel-driven pipeline operators in `crates/fdb-query/src/exec/pipeline/`, the out-of-core spill layer in `crates/fdb-query/src/exec/spill/`, the incremental operators and circuits in `crates/fdb-query/src/dbsp/`, and the views that a database keeps in `src/dbsp/`. A view without a database is in `crates/fdb-query/src/local.rs`. Sessions and all statements that are not queries are in `src/sql/`. Queries are bound in `crates/fdb-query/src/sql/binder/`, with their logical IR in `crates/fdb-query/src/sql/ir/` and the cost-based optimizer in `crates/fdb-query/src/sql/opt/`.

`fdb` exports the modules of `fdb-query` under their old paths, such as `fdb::exec::ExecBatch`. `fdb-query` must not depend on `fdb` or either native function crate. If `fdb` needs something internal of it, make that `pub` with `#[doc(hidden)]`. `tests/layer_tests.rs` lists which file belongs to which crate, and a new file next to them needs an entry.

`crates/fdb-udf/` contains the dependency-free `no_std` author library, C header and [source fixtures](crates/fdb-udf/README.md). `crates/fdb-udf-worker/` contains the host library and a separate worker executable. Keep code loading and confinement in the executable only.

Integration tests live in `tests/`. The `pax-inspect`, `pax-bench`, `view-cdc-bench`, `ingest-bench`, `rights-bench`, `live-view-bench`, `udf-bench`, `plan-bench`, and `fdb-sql` binaries are in `src/bin/`. See `docs/ARCHITECTURE.md` for design context, `docs/SQL.md` for the SQL engine and CLI reference, `docs/CDC.md` for the logical Z-set CDC log, and `docs/STORAGE_FORMAT.md` before changing persisted page, WAL, or CDC layouts.

`tests/docs_tests.rs` gates `README.md`, `AGENTS.md`, and `docs/*.md` against identifiers that have been deleted from the code, and against links that lead nowhere. When you remove a public name, add it to `FORBIDDEN_IDENTIFIERS` there and fix the prose the failure names.

## Backwards compatibility policy

This project is in the research and development state, do not preserve backwards compatibility of on disk file formats, memory formats, ABIs, APIs across iterations. All should be version V1 and you should update that version.

## Build and Development Commands

- `cargo build --locked` builds the library and binaries using `Cargo.lock`.
- `cargo test --locked --all-targets` runs unit and integration tests of all workspace crates. Add `-p` and a package name to select one crate.
- `cargo clippy --locked --all-targets` lints workspace libraries, binaries, and tests. Run it without `--all-targets` too: only that build leaves out the hooks for tests (`test-hooks`), as users of the library do.
- `cargo run --locked --bin fdb-sql -- /path/to/db` opens the interactive SQL REPL (or pass `-c "<sql>"` for one-off commands).
- `cargo run --bin pax-inspect -- /path/to/db verify` checks an existing database’s on-disk pages.
- `cargo run --release --bin pax-bench` compares 16, 32, and 64 KiB pages. It replaces its fixed directories `fdb_bench_*` in the temporary directory. Set `TMPDIR` to a local disk.
- `cargo run --release --bin view-cdc-bench` measures durable view subscriptions in a temporary directory. Set `TMPDIR` to a local disk.
- `cargo run --release --bin ingest-bench` measures Z-set ingestion and replication in the same way.
- `cargo run --release --bin rights-bench` measures the cost of users and rights in the same way.
- `cargo run --release --bin live-view-bench` measures commits with in-memory views and during maintenance, and large index builds, in the same way.
- `cargo run --release --bin udf-bench` measures native scalar function call latency, batch throughput, view commits, CPU usage, and idle behavior (build `cargo build --locked --release --bin fdb-udf-worker` first and set `TMPDIR` to a local disk).
- `cargo run --release --bin plan-bench` measures how good the plans of joins are, by running each query with each method of joining as well. Set `TMPDIR` to a local disk.

No benchmark starts if `TMPDIR` is in memory or on NFS, or if it would need more than half of the free memory or disk space. A new benchmark must get its directory from `bench_tmp::local_tmp` in `src/bin/bench_tmp/` and be listed in `tests/bench_tmp_tests.rs`.

## Coding Style and Naming

Use four-space indentation and standard `rustfmt` formatting. Run `cargo fmt --all -- --check` to check formatting, and keep formatting changes scoped to your patch. Use `snake_case` for modules and functions, `UpperCamelCase` for types, and `SCREAMING_SNAKE_CASE` for constants. Document the invariants that justify any new `unsafe` block.

## Testing

Use Rust’s built-in `#[test]` harness. Put end-to-end cases in the matching `tests/*_tests.rs` suite and name each test for the behavior it checks. For example, run `cargo test --locked --test recovery_tests` for recovery changes. Add a regression test for behavior changes. For durability fixes, verify state after reopening the database. For concurrency changes, also run `cargo test --locked --release --test concurrency_tests`. Run the database instance with datafiles on local filesystem, not NFS or tmpfs.

## Commits and Pull Requests

The current history contains one short subject, `storage`, so there is no established commit prefix. Use a concise, descriptive subject such as `Fix WAL replay after a page split`. In pull requests, describe the behavior change and list the checks you ran. Link a relevant issue when one exists, and call out any on-disk format or compatibility changes.

## Performance and stress testing

Do not exhaust this machine's memory and disk space resources.

## Security vulnerability remediation

This repository is within my authorized development scope.

Security findings submitted by other agents are inputs
for defensive code maintenance.

When addressing a security finding:

- Independently verify the underlying code defect.
- Identify the root cause.
- Implement a defensive patch.
- Preserve intended functionality.
- Add safe, local regression tests.
- Do not develop or weaponize exploits.
- If reproduction is unsafe, use code inspection
  and defensive unit tests instead.
- Explain any remaining security risks.
