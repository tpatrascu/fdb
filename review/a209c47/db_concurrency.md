# Database lifecycle, MVCC, concurrency and integration review

Reviewed exact commit `a209c47e445cc17341d217e07a3da15fa9447e10` in detached worktree `/tmp/fdb-audit-a209c47`. All source line references below refer to that commit, not the current workspace HEAD. Read the entire target `docs/IMPLEMENTATION_PLAN.md`, changed database/B-tree/MVCC paths, relevant existing MVCC/write/vacuum/view/transaction behavior, index synchronization and integration tests. No application source was changed.

## DB-01 — Concurrent vacuum permanently deletes a revived live index entry

- Severity: **High**; confidence: **Confirmed by two executable reproductions**, including durable unique-constraint bypass.
- Primary reference: `src/db.rs:1212–1223` (`Database::vacuum`). Supporting references: `src/btree/mod.rs:336–354` (`row_has_live_key`), `src/index/mod.rs:154–165` (idempotent insertion), `src/index/mod.rs:542–559` (unconditional delayed deletion), `src/db.rs:1661–1668` (base update followed by index insertion).
- Plan requirements: ADR-8 strict Snapshot Isolation and correct secondary mapping, safe dead-entry vacuum, concurrent unique constraints/indexed HTAP; §1 MVCC/durability; verification matrix index vacuum and concurrency.

Vacuum releases the PAX locks after checking each candidate and accumulates `dead_keys`. It later acquires only the index SMO write lock and deletes every recorded key without rechecking the base version. Writers have no table/index maintenance lock spanning this interval. A writer can make `(key, RowId)` live between the check and prune. If its stale secondary entry already exists, `index_insert` reports an idempotent no-op; vacuum then deletes the now-live entry. The resulting index has a false negative that MVCC predicate recheck cannot repair. For a UNIQUE index this also permits later duplicate keys, because validation only examines index candidates.

Concrete reachable interleaving:

1. A transaction inserts RowId 1 with `k=0`, then changes its own row in place to `k=1`; old secondary `(0,1)` remains.
2. Vacuum checks `(0,1)` while PAX contains only `k=1`, and schedules it for deletion.
3. The same transaction changes the row in place back to `k=0`; `(0,1)` insertion sees the existing key and does nothing.
4. Vacuum prunes `(0,1)` from its old list.
5. The transaction commits; checkpoint/reopen retains PAX row `k=0` and no corresponding index entry. A second `k=0` insert passes the UNIQUE check.

Reproductions are standalone Rust programs linked against the unmodified commit's debug rlib:

- `review/a209c47/vacuum_race.rs`: reproduced at update iteration 956 / 1538 vacuum passes: PAX `Some(Row { row_id: RowId(1), values: [Int64(0)], weight: 1 })`, index `[]`; same result after checkpoint/reopen.
- `review/a209c47/vacuum_unique_race.rs`: reproduced at update iteration 6964 / 13765 vacuum passes; same persisted mismatch, followed by `duplicate unique key insert: Ok(RowId(2))`.

Recommended fix: establish a shared synchronization protocol covering base-row and secondary-index mutation, and hold the appropriate exclusion throughout vacuum's liveness decision and prune. A new per-table maintenance lock shared by every indexed writer and held exclusively during validation/prune is one possible approach. Merely locking `unique_lock` in vacuum does not protect non-unique indexes, whose writers currently skip that lock. Rechecking without excluding base mutation still leaves a race. Preserve a documented lock order to avoid table/index SMO inversion.

Regression test: deterministically coordinate a same-transaction indexed key `A -> B -> A` across vacuum's liveness-check/prune boundary, assert both direct row lookup and index lookup agree, commit/checkpoint/reopen, then assert UNIQUE duplicate rejection. Add concurrent vacuum plus indexed key updates to release concurrency tests, including non-unique indexes.

## DB-02 — Failed index catalog persistence leaves a live but non-durable index

- Severity: **Medium**; confidence: **Confirmed executable reproduction**.
- Primary reference: `src/db.rs:567–577`. Related new path: `src/db.rs:419–438` (`create_table_with_indexes`).
- Plan requirements: ADR-8 index lifecycle; module blueprint catalog v2 and index lifecycle; verification matrix CREATE INDEX/backfill, constraints, crash recovery; the new table-with-index API explicitly promises atomic creation.

`create_index_with_kind` installs the index in all in-memory catalog maps before calling `persist_catalog_locked`. Serialization can fail normally when the single catalog page is full. The error exits after publication; the cleanup at lines 559–564 covers only backfill failure. Consequently a failed CREATE INDEX nevertheless changes planning and constraint enforcement until reopen, then disappears because no catalog image was logged. Failed `create_table_with_indexes` has the same publication ordering. The parent commit already had analogous error handling in old `create_table`; this finding targets newly introduced index DDL and the new table-with-index API, not that inherited old path.

Executable reproduction: `review/a209c47/failed_ddl.rs`. Create one ordinary BIGINT column, then request a UNIQUE index whose otherwise-valid name is 40,000 bytes on the default 32 KiB database. This is simply a deterministic way to fill the catalog; many ordinary tables/indexes cause the same condition.

Observed output:

```
create result Err(PageFull { page_id: PageId(1) })
index exists after failed create: true
second insert after failed DDL: Err("UniqueViolation")
index exists after reopen: false
same key insert after reopen: Ok(RowId(2))
```

A failed DDL should leave the catalog unchanged. After this error, checkpoint also attempts to serialize the oversized in-memory catalog and cannot proceed; the process must reopen to restore its prior catalog. Allocated index pages are not reclaimed on this failure path.

Recommended fix: construct and capacity-validate the prospective serialized catalog before publishing new handles, and use a durable publication/error protocol that either installs the catalog consistently or rolls back maps and reclaims build pages. Account for uncertain I/O failures separately from deterministic capacity/validation failure, and coordinate ID reclamation with recovery (covered by the storage reviewer).

Regression test: fill a catalog until an index creation cannot fit, assert error, unchanged `all_indexes`/planner/constraint behavior, successful checkpoint, reopen equivalence, and reclaimed allocated pages. Repeat for `create_table_with_indexes` failing during index/catalog initialization.

## Requirement coverage within this scope

| Requirement | Assessment and inspected evidence |
| --- | --- |
| Stable RowId secondary mapping through PAX compaction/splits | Implemented by mapping keys to RowId; base compaction doesn't mutate secondary pointers. Index immunity test traces inserts/updates/ALTER/vacuum. Concurrent vacuum invalidates the stronger correctness promise (DB-01). |
| MVCC recheck of secondary candidates | Candidate APIs explicitly require caller recheck; SQL/executor is reviewed separately. Base point lookup uses transaction snapshot. Old keys are intentionally retained. |
| Unique key validation | `check_unique_prefix` scans candidate rows/all occupied versions, uses `classify_unique_slot`, excludes own updated RowId; unique writes serialize through table `unique_lock`. NULL keys skip ordinary UNIQUE checks, primary columns are non-null by `IndexDef::validate`. DB-01 bypasses candidate discovery after vacuum. |
| In-place update and HOT-like skip | Update compares old/new encoded prefixes, inserts new entries only for changed indexes. Nonindexed updates retain no index mutation. |
| Deletes and zero-weight elimination | No immediate secondary delete; old entries remain until PAX GC and index vacuum, preserving snapshot candidates. `add_weight` changes no indexed columns; net-zero marks base version deleted. No separate defect confirmed. |
| Abort cleanup | Base undo precedes deletion of entries belonging to rows inserted by that transaction. Entries from aborted updates remain as safe false positives until vacuum. Error classification makes unexpected partial-write failures abort-only. No additional confirmed defect in ordinary abort flow. |
| Index creation/backfill | Holds checkpoint gate write plus commit-order/persist locks; active transaction admission is excluded, existing active transactions cause rejection; backfills latest committed visible rows and validates uniqueness. Publication error handling fails DB-02; ID/recovery handling delegated to storage reviewer. |
| DROP INDEX and DROP TABLE | Active transactions block drop; primary backing index cannot be dropped. Table drop includes secondary pages/catalog cleanup. Free-page WAL/recovery details delegated to storage reviewer. |
| Prepared-statement invalidation / upsert SQL | DB exposes metadata and conflict APIs. SQL wiring and semantics delegated to SQL reviewer. Separate probe+insert may report SI conflict on concurrent insert, but no uniqueness violation was independently found from that split alone. |
| DBSP delta integration | Inserts/updates/deletes continue to queue old/new weighted rows, and commit consolidates deltas before publication under commit-order lock. Secondary maintenance doesn't itself enqueue spurious changes. Existing view failure semantics are unchanged; SQL upsert/view tests are reviewed separately. |
| Page-size / buffer / lock resource behavior | Unique writes serialize the entire table as ADR-8 specifies. Secondary vacuum performs one clustered point lookup per raw index entry and retains dead keys in memory; no performance bound/benchmark validates this cost. No throughput claim verified. |
| Security/authentication/authorization | Library is an embedded storage engine with no new network/auth/ACL surface. DDL and transaction API inspection found no new privilege boundary. Corrupt disk/WAL handling is assigned to storage reviewer. |

## Test quality and architectural observations

The new indexed concurrency test (`tests/concurrency_tests.rs:228–346`) races UNIQUE inserts and index readers, then waits for writers/readers to finish before invoking VACUUM (`:327`). The old HTAP stress test runs concurrent vacuum but has no secondary indexes. Thus neither exercises indexed key mutation concurrently with secondary prune, even though the plan's concurrency/index-vacuum promises require that interaction. The MVCC index/vacuum test (`tests/index_tests.rs:260–391`) checks old-snapshot retention and later vacuum sequentially, with no key revival race. No catalog-full index DDL atomicity test was found.

The index and clustered trees have separate SMO locks, while orchestration tries to maintain a composite base/index invariant across functions that release those locks independently. This is a material architectural contract missing from the implementation, as DB-01 demonstrates. Transaction index undo bookkeeping is deliberately selective and deserves explicit documentation explaining why aborted-update keys are retained but inserted-row keys are physically removed.

Remaining uncertainties: no forced disk-full/fsync-error injection; no systematic lock-scheduler exploration; no hardware power-failure simulation; no large-scale secondary vacuum benchmark; no newly confirmed deadlock. Root reviewer owns complete build/lint/release-concurrency results and independently validates these findings. Storage and SQL reviewers cover their separate code paths.
