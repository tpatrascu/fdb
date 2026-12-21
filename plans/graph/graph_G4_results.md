# Phase G4 results

Tracking [phase G4](graph_plan.md#phase-g4-session-temporary-tables-rename-persisted-arrays--spill-cap) from `0865cff` against the [graph requirements](../../specs/graph_reqs.md).

## Progress

| Step | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| G4.1 | SES-2 | Done | The ephemeral buffer pool owns a frame reservation, skips lazy WAL record construction and uses local MVCC publication. Temporary writes, splits and cleanup leave the permanent WAL unchanged. |
| G4.2 | SES-2, SES-3, SES-4, DBSP-1 | Done | [Transaction tests](../../tests/sql_transaction_tests.rs) cover shadowing, constraints, upsert with returning, CTAS, transactional table and index DDL, mixed DML, rollback, all three commit actions, prepared statements and view/CDC rejection. [Concurrency tests](../../tests/concurrency_tests.rs) exercise identical private names and recursive reads alongside a permanent writer. |
| G4.3 | SES-6 | Done | [Recovery tests](../../tests/recovery_tests.rs) verify stable IDs, invalidated plans, the rename CDC event and continued use of a slot enrolled under the old name. The session tests cover rollback and dependent-view rejection. |
| G4.4 | TYP-4 | Done | [Packed list codec](../../src/page/list.rs), PAX projections, defaults and overflow reads. Recovery covers depths 1–4, NULL and empty lists, CTAS, update, checkpoint, WAL replay, two reopens and materialized view seed/update/reopen. |
| G4.5 | ENG-12 | Done | [Spill tests](../../tests/spill_tests.rs) check run bytes against file sizes, shared page admission, evicted CTAS data, failed split and overflow allocations, and full reclamation. [Spool unit test](../../src/exec/spill/run_index.rs) covers both entries and locations. |
| W16 | Client PageRank loop | Passed | All 24 topology and execution-mode combinations passed. |
| Documentation | SQL, storage, architecture, resources, transactions, CDC | Updated | See references below. |
| Verification | Repository gates | Passed after a test-only correction | 1,176 enabled tests passed across the full run and SQL query suite rerun. Six existing tests were ignored. Release concurrency passed separately. |

## Design and verification notes

- The [session store](../../src/sql/temp_store.rs) owns a private PAX file through its disk manager. High-bit IDs are allocated across sessions and never reused in the process. The temporary catalog stores index handles and commit actions with each table. `ExecContext` already carries the transaction, so [transaction dispatch](../../src/db/txn.rs) owns the local snapshot and undo journal. Scans, joins and DML share that decision.
- Temporary CTAS pulls one pipeline batch at a time. Truncate swaps in empty roots while retaining table and index IDs. Rollback restores old trees first, then undoes row versions and index writes, including the case where a replacement tree reused a row ID. A mixed truncate stages reversible local changes without opening a snapshot that would block permanent DDL.
- A session reserves one eighth of the database memory budget in whole pages, clamped to 4–64 frames. Free pages remain available for reuse inside the file and count toward `max_spill_bytes` until the file closes. A two-page regression forces a failed split, partial overflow chain and second overflow column, then successfully reuses the space. The orphan test recreates an abandoned session file after close, reopens the database, and checks that a similarly named unrelated file survives.
- V1 is updated in place. The PAX payload is schema-directed. Catalog, WAL and CDC reuse the G3 list tags. Secondary index keys remain scalar. Watched renames add CDC DDL tag 4. A rename advances the schema version without adding a column, so slot checks validate stable IDs, column prefixes and permitted width changes. This also covers versions larger than the column count.
- [W16](../../tests/graph_sql_tests.rs) runs on path, cycle, star, grid, complete, disconnected, Erdős–Rényi and RMAT fixtures. Each uses one and four workers at normal memory, then two workers with a 256 KiB statement limit and verified spilling. The client prepares `TRUNCATE`, `INSERT SELECT`, `FULL JOIN` convergence and `UPDATE FROM` once. It compares each round’s L1 change and the final vector with a Rust reference at tolerance `1e-9` for up to 50 rounds, including redistribution of dangling mass. Final rename invalidates the update plan. Session drop returns live files, bytes and reserved memory to zero.

## Documentation

[SQL](../../docs/SQL.md) and [SQL internals](../../docs/SQL_INTERNALS.md) describe scope and planning. [Architecture](../../docs/ARCHITECTURE.md) and [transactions](../../docs/TRANSACTIONS.md) explain the private pool and journal. [Storage format](../../docs/STORAGE_FORMAT.md) and [CDC](../../docs/CDC.md) describe V1 encodings. [Configuration](../../docs/CONFIGURATION.md) and [errors](../../docs/ERRORS.md) cover the live spill budget and refusal behavior.

## Verification environment

Local ext4 for builds and databases (`TMPDIR=/var/tmp/fdb-g4` and `CARGO_TARGET_DIR=/var/tmp/fdb-g4-target`), four build jobs and dev debuginfo disabled. No new dependencies.

## Checks

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `git diff --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` | Passed |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --release --test concurrency_tests` | 18 passed |
| `cargo test --locked --all-targets --no-fail-fast -- --test-threads=4` | 1,175 passed, 6 ignored, 1 obsolete G1 assertion failed. Graph tests had 13 passes and 1 ignored latency gate. |
| `cargo test --locked --test sql_query_tests -- --test-threads=4` | All 21 passed after replacing the G1 temporary CTAS rejection with checks for copied rows, private catalog scope, untyped NULL rejection and cleanup on query failure. |

The only edit following the full run was in `tests/sql_query_tests.rs`. The rerun covered that entire target. Combined coverage was 786 unit tests and 390 integration tests, with no remaining failures. Formatting, whitespace and strict Clippy checks passed again after the test update.
