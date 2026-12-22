# Updatable views and INSTEAD OF triggers — implementation results

- **Snapshot** — 2026-12-22, working tree based on `aa87325`
- **Specification** — [Updatable views and INSTEAD OF triggers](../specs/update_views.md)
- **Plan** — [Phases W0–W7](update_views_plan.md)

**Current status.** Ordinary views work as read sources. The specification
and implementation plan are written. Automatic writes, check options and
`INSTEAD OF` triggers are unimplemented. All four focused prerequisite tests
passed. The CLI still rejects writes through a simple view.

## 1. Progress by phase

| Phase | State | Evidence or remaining work |
| --- | --- | --- |
| W0 — Ordinary reads | Implemented, focused checks passed | [Ordinary view results](non_materialized_views_results.md) record the broader baseline and remaining verification. See §2 for the rerun. |
| W1 — Target binding | Pending | [Insert binding](../src/sql/binder/dml.rs) and [shared target resolution](../src/sql/binder/scope.rs) still call [`reject_view_target`](../src/sql/binder/ordinary.rs). There is no event-specific mapping. |
| W2 — Automatic DML | Pending | [Table DML](../src/sql/executor.rs) provides mutation and result handling. View candidates, private row identities, write mapping and result projection still need integration. |
| W3 — Check options | Pending | [`OrdinaryViewEntry`](../src/page/meta.rs) stores the definition, schema and read dependencies. It has no check mode. The check clause failed the CLI probe. |
| W4 — Trigger language | Pending | The [statement parser](../src/sql/binder/preprocess.rs) rejected the trigger block in §3. Transition scopes and action binding remain to be added. |
| W5 — Catalog and recovery | Pending | [Ordinary DDL](../src/db/ordinary_views.rs) publishes and validates view definitions. Trigger ownership, action dependencies, inspection and validation on reopen are outstanding. |
| W6 — Trigger execution | Pending | The [planner](../src/sql/planner.rs) tracks ordinary view identities. Event-specific invalidation, pinned routes, image evaluation and action execution remain to be implemented. |
| W7 — Integration | Pending | Neither write route is available for transaction, concurrency, resource, CDC, DBSP or crash testing. |

The intended targets are ordinary views only. Durable and in-memory DBSP
views stay read-only and cannot own triggers. W7 will verify their maintenance
when writes through ordinary views change the underlying tables.

## 2. Automated baseline checks

Reran the following commands on local ext4 storage under `/var/tmp` with
four test threads and debug information disabled.

```sh
cargo test --locked --test sql_tests --test view_recovery_tests ordinary_
cargo test --locked --lib page::meta::tests::ordinary_views_require_distinct_names_and_older_dependencies
```

| Test | Result | What it establishes |
| --- | --- | --- |
| [`ordinary_views_expand_in_the_callers_snapshot`](../tests/sql_tests.rs) | Passed | Nested reads, snapshots, read-your-writes, rollback, DML sources, inspection and invalidation of prepared reads and streams. |
| [`ordinary_views_protect_dependencies_and_keep_saved_names_private`](../tests/sql_tests.rs) | Passed | Dependency guards, namespace rules, shadowing and the current rejection of simple view writes and check options. |
| [`ordinary_view_definitions_survive_wal_replay_and_checkpoint`](../tests/view_recovery_tests.rs) | Passed | Stable output after `ADD COLUMN`, catalog overflow handling, durable drops and ordinary definitions restored from checkpoint and WAL. |
| [`ordinary_views_require_distinct_names_and_older_dependencies`](../src/page/meta.rs) | Passed | Catalog validation rejects duplicate names and references to later views. |

The earlier release run of `cargo test --locked --release --test concurrency_tests`
finished with 19 passed and 0 failed. That build began before the last ordinary
view validation changes. It provides historical baseline evidence only.
The full W7 checks still need to run against the implementation of view writes.

## 3. Manual SQL baseline

Ran each statement separately with `fdb-sql -c` against one fresh local
database. The setup succeeded.

```sql
CREATE TABLE t (id INT NOT NULL, x INT);
INSERT INTO t VALUES (1, 10);
CREATE VIEW v AS SELECT id, x FROM t;
```

| Statement | Observed result | Planned change |
| --- | --- | --- |
| `INSERT INTO v VALUES (2, 20)` | SQL plan error, view 'v' is read-only | W2 inserts one base row. |
| `UPDATE v SET x=11 WHERE id=1` | Same read-only error | W2 updates the matched row. |
| `DELETE FROM v WHERE id=1` | Same read-only error | W2 deletes the matched row. |
| `CREATE VIEW pos AS SELECT * FROM t WHERE x > 0 WITH CHECK OPTION` | SQL parse error at `WITH` | W3 saves a cascaded check. |
| `CREATE TRIGGER ins INSTEAD OF INSERT ON v FOR EACH ROW BEGIN INSERT INTO t VALUES (NEW.id, NEW.x); END;` | SQL parse error at end of input | W4–W6 bind, store and run the override on subsequent inserts. |
| `SHOW TRIGGERS` | SQL plan error, unrecognized configuration parameter 'triggers' | W5 lists trigger metadata. |

The final `SELECT * FROM t` returned only `(1, 10)`. These rejections
document the starting behavior. No successful view write or trigger firing
has been verified.

## 4. Next implementation steps

1. Start W1 with binder tests for a direct projection, nested aliases,
   duplicate bare references, a computed output and a join. Check that a
   zero-match statement still validates the target.
2. In W2 move the three rejection assertions on simple `v` to an untriggered
   join. Add positive projection tests for all three events and retain the
   existing read, dependency and shadowing assertions. In W3 replace the
   simple check-clause rejection with positive and ineligible cases.
3. For each completed phase, record the source revision, exact checks,
   results and outstanding failures here. Use [spec §8](../specs/update_views.md#8-delivery-and-acceptance-tests)
   and the [W7 checks](update_views_plan.md#9-w7--integration-and-release-checks)
   for final acceptance.
