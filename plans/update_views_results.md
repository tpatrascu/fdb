# Updatable views and INSTEAD OF triggers — implementation results

- **Snapshot** — 2026-12-22, working tree based on `1be4416`
- **Specification** — [Updatable views and INSTEAD OF triggers](../specs/update_views.md)
- **Plan** — [Phases W0–W7](update_views_plan.md)

**Current status.** Phases W0–W7 are implemented. All tests, formatting and
Clippy pass. §4 lists what differs from the specification or stays open.

## 1. Progress by phase

| Phase | State | Evidence |
| --- | --- | --- |
| W0 — Ordinary reads | Unchanged | The existing ordinary view tests pass. The rejections of writes moved to a join view. |
| W1 — Target binding | Implemented | [`view_dml.rs`](../src/sql/binder/view_dml.rs) classifies each level and composes expressions down to the table. A test covers 22 shapes without a mapping, each directly and below another view, with statements that match nothing. |
| W2 — Automatic DML | Implemented | Binds to ordinary table statements. `writes_through_views_match_direct_dml` compares results and table contents with direct DML. |
| W3 — Check options | Implemented | Stored in the catalog entry, evaluated innermost first for all rows before the first write. |
| W4 — Trigger language | Implemented | [`trigger.rs`](../src/sql/binder/trigger.rs) finds statement ends, parses and binds. One scanner serves scripts, the REPL and the parser. |
| W5 — Catalog and recovery | Implemented | Triggers live in the entry of their view. Recovery tests cover WAL replay, a checkpoint, twelve kinds of damage to a trigger or check, a full catalog page and `ADD COLUMN`. |
| W6 — Trigger execution | Implemented | [`view_write.rs`](../src/sql/view_write.rs) freezes the images, then runs the planned actions. Prepared writes compare a generation per view and event. |
| W7 — Integration | Implemented | Transactions, write conflicts, a DDL race, memory limits, CDC and both kinds of materialized view have tests. |

**Compatibility.** The [V1 catalog layout](../docs/STORAGE_FORMAT.md) changed
in place. Databases with ordinary views from the previous layout must be recreated.

## 2. Automated checks

The test databases used local ext4 storage under `/var/tmp`, with debug
information disabled. The debug binaries were built once with
`cargo test --locked --all-targets --no-run` and run four at a time.

| Check | Result |
| --- | --- |
| All debug test binaries | 1,338 passed, 1 failed, 6 ignored. The failure was a wrong `INSERT` in the setup of the new recovery test. |
| `sql_tests`, `view_recovery_tests` and `docs_tests` after correcting that test and adding a case for the expression limit | 68 passed, 0 failed, 3 ignored |
| `cargo test --locked --release --test concurrency_tests` | 21 passed, 0 failed |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets` | Passed without warnings |

Only test files changed between the first two rows.

## 3. New tests

| Suite | Tests |
| --- | --- |
| [SQL](../tests/sql_tests.rs) | The examples of spec §§1.1, 1.2, 4 and 5.2, mapping rules, comparison with direct DML, images and results, trigger DDL, checked chains, prepared routes, statement boundaries, expansion, expression and memory limits |
| [Transactions](../tests/sql_transaction_tests.rs) | Failures before and after the first change on both routes, own writes, write conflicts |
| [Recovery](../tests/view_recovery_tests.rs) | Triggers and checks after WAL replay and checkpoint, damaged records |
| [Concurrency](../tests/concurrency_tests.rs) | Trigger DDL against prepared writes. Every statement takes one route for all rows or changes nothing. |
| [CDC](../tests/cdc_tests.rs), [in-memory views](../tests/in_memory_view_tests.rs) | Same deltas and materialized rows as direct DML, no extra events, materialized targets refused |

## 4. Remaining differences

- **Cancellation.** The session API has cancel tokens for streams only, so a running view write cannot be cancelled. This is the same for table DML.
- **Memory.** Candidate rows, images and results do not spill. A write that does not fit `statement_memory_limit_bytes` fails with `Error::MemoryLimitExceeded` before or after its first change, and is rolled back. Sorts, joins and aggregates that feed it can spill as usual.
- **`EXPLAIN LOGICAL`.** A view write shows the route and the physical plans of its parts, not a `PlanGraph`.
- **Materialized targets.** `INSERT`, `UPDATE` and `DELETE` on a materialized view still fail with `Error::TableNotFound`, as before.
- **Table inserts.** `INSERT INTO t VALUES ... LIMIT n`, or with `ORDER BY` or `OFFSET`, used to ignore those clauses. It now applies them, because view and table inserts share the code that reads the source.
