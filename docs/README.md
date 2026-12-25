# `fdb` Documentation

## Getting Started & Usage

| If you want to… | Start here |
| --- | --- |
| Create a database and run your first SQL queries, views, and inspections | [Getting started](GETTING_STARTED.md) |
| Look up SQL syntax, functions, operators, type rules, or REPL commands | [SQL engine and CLI reference](SQL.md) |
| Embed `fdb` in Rust (tables, transactions, Arrow scans, SQL streams, views) | [Rust API guide](RUST_API.md) |
| Look up every `DbConfig` and sub-config field, default, and validation rule | [Configuration reference](CONFIGURATION.md) |
| Handle or retry a specific `fdb::Error` variant | [Error reference](ERRORS.md) |
| Configure, inspect (`pax-inspect`), tune, back up, or troubleshoot a database | [Operations guide](OPERATIONS.md) |
| Limit the size of a database, or make room in a full one | [A full database](OPERATIONS.md#a-full-database) |

## Streaming & Incremental Views

| If you want to… | Start here |
| --- | --- |
| Build a CDC consumer that bootstraps and resumes after a restart | [Change data capture](CDC.md) |
| Apply signed row changes to tables or views, each batch once | [Applying Z-set deltas](RUST_API.md#applying-z-set-deltas-ingestmodrs) |
| Copy tables or a view of another database and keep them up to date | [Copying tables of another database](RUST_API.md#copying-tables-of-another-database-ingestsubscriberrs) |
| Understand DBSP Z-sets, incremental operators, and materialized views | [DBSP Z-sets and incremental views](DBSP_ZSETS.md) |
| Keep a query over rows of your own app up to date, without a database | [The example of `fdb_query::local`](../crates/fdb-query/examples/local_view.rs) and [its documentation](../crates/fdb-query/src/local.rs) |

## Engine Internals & On-Disk Format

| If you want to… | Start here |
| --- | --- |
| Follow a write or query end-to-end across all seven layers | [System architecture](ARCHITECTURE.md) |
| Understand MVCC snapshot isolation, WAL group commit, recovery, and lock order | [Transactions, MVCC, and durability](TRANSACTIONS.md) |
| Understand secondary index key encoding, unique checks, and vacuum pruning | [Secondary indexes](INDEXES.md) |
| Trace SQL parsing, binding, IR rewrites, decorrelation, join order, and lowering | [SQL compiler internals](SQL_INTERNALS.md) |
| Dive into vectorized expressions, push pipelines, Grace hash join, and spilling | [Vectorized execution engine](EXECUTION.md) |
| Decode the exact bytes in a page, WAL frame, CDC segment, or `.run` file | [On-disk storage format](STORAGE_FORMAT.md) |

## Contributors & Reference

| If you want to… | Start here |
| --- | --- |
| Navigate the test suites, run `pax-bench`, or follow the PR checklist | [Contributing guide](CONTRIBUTING.md) |
| Look up an engine term (`PAX`, `morsel`, `Z-set`, `horizon`, `ByteView`, …) | [Glossary](GLOSSARY.md) |
