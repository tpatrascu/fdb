# Improvements for FRT, part 4: follow a query without storing its result

**Status:** proposed and implemented on 2026-12-26, see [the results](../plans/frt_improvements_results.md#20-fi-19--a-view-without-contents). The number continues those of [part 3](frt_improvements_3.md).
**Based on:** commit `c29dba3`, its code and documentation, and measurements ([appendix A](#appendix-a-measurements)). There is no trial patch.

The [store of FRT](../../frt/specs/frt_store.md) keeps the lists on the screen of an app up to date. For this it only needs to know which rows a commit adds or removes. Today it can only get that from a materialized view, which also stores the whole result and reads the whole table when it is created. For large tables, this is too slow or does not fit into memory.

## 1. Summary

| # | Improvement | For | Measured today | When |
| --- | --- | --- | --- | --- |
| [FI-19](#fi-19-a-view-without-contents) | An in-memory view without contents, which only delivers changes | Performance | With a million rows, a view for one list of 200 rows takes about 0.5 s to create. One view for all lists does not fit into 64 MiB | Before phase C of [step S2](../../frt/plans/store_s2_plan.md#7-c--lists-without-a-view) of the store. Phases A and B do not need it |

## 2. Performance

### FI-19: A view without contents

**Problem.** An app shows one list out of a large table:

```sql
SELECT id, title FROM tasks WHERE list = 3 AND NOT done
```

The store reads its rows with an ordinary query, which uses an index and takes about 1 ms. After that it needs the changes, and has two ways to get them:

| | 100,000 rows | A million rows |
| --- | --- | --- |
| One view for each list | 18 ms to create | 0.46 to 0.65 s to create |
| One view for all lists | 0.62 s to create, 18 MiB | Fails after 7 s with `ViewMemoryExceeded` (pool of 64 MiB) |

Both costs come from the contents of the view, which nobody reads here. The changes themselves need neither the table nor the contents: whether a row belongs to this list can be seen from the row alone.

**What is there already.** For such queries, fdb calculates the changes without the contents today. `LinearCircuitEval` ([linear.rs](../crates/fdb-query/src/dbsp/circuit/linear.rs)) gets the changed rows of a commit and has no state. `try_reserve_optimistic` ([view.rs](../src/dbsp/view.rs)) makes a run of its result, uses it as the change for the readers, and also adds it to the contents. So this proposal mostly leaves something out.

**Proposal.** A new option for in-memory views:

```sql
CREATE MATERIALIZED VIEW open_tasks IN MEMORY (contents = none) AS
    SELECT list, id, title FROM tasks WHERE NOT done;
```

```rust
// New: follow with the rights of the user, without a snapshot.
let mut reader: ViewReader = session.open_view_cdc_reader("open_tasks")?;
```

**1. Which queries.** Those for which the circuit is `CircuitCommitMode::OptimisticLinear`: columns, expressions, `WHERE` and `UNION ALL` over tables.

- Joins, `GROUP BY`, `DISTINCT`, `LIMIT` and other views as a source need state. `CREATE` refuses them, and the error says that the query needs contents.
- **Rights do not change this.** A condition of a right can only contain comparisons and the like, so a query of a user stays linear.
- `contents = none` together with `REFRESH ASYNC`, or without `IN MEMORY`, is an error.

**2. Creating it reads no table.** It checks the query and the rights as today, and then registers the view while it holds `commit_ddl_gate.write()`. There is no scan, and nothing to catch up with, so phase B of `create_materialized_view_from_graph` ([views.rs](../src/db/views.rs)) is not needed. It still waits for commits that are already running.

A transaction that has already written to a table without any view or consumer can still fail with `CdcConsumerRaced`, as with every view. The store of FRT has its own solution for this.

**3. Commits.** The view takes the same way as today, but without `output_spine`:

- **Fast path:** `try_reserve_optimistic` calculates the run. `can_accept_optimistic_l0`, the limit for the weights and the list of runs for the contents are not needed.
- **Exact path:** still needed if a commit is too large for the fast path, or changes another view that is not linear. It must also work without `output_spine`, and so must `flush_all_spines`.
- **Do not keep the last change** (`last_delta`). After an import, it would hold memory in the pool of the user until the next commit. `MaterializedView::last_delta` then returns `None`.
- A commit that changes nothing in the result, for example only a column that the query does not read, delivers nothing. This is so today.

**4. Reading its contents is always an error, never an empty result.** This is the largest risk of the change: code that is forgotten would find a view with zero rows. So `OutputState` should get a variant of its own, for which `live()` fails. All of these must fail:

- a query that reads it, also inside another view
- `open_view_cdc_reader_with_snapshot`, `snapshot_output` and `materialize_rows`
- using it as a target of `apply_zset` or of a subscription

A user who may not see the view still gets `TableNotFound`. fdb must check that first.

**5. Following it.** `SqlSession::open_view_cdc_reader` is new, and works for ordinary views too. Today only the host has it, on `Database`. It checks the rights like `open_view_cdc_reader_with_snapshot`.

**The reader delivers every change after its `position()`.** The store then combines it with an ordinary query:

1. Open the reader.
2. Begin a transaction at version S, and read the rows with a query.
3. Drop all changes with `commit_ts <= S`. Everything after them belongs on top of these rows.

For this to be correct, two things must hold. **I have not checked them in the code,** so each needs a test:

- S is never smaller than the `position()` of a reader that was opened before.
- Once `latest_commit_ts()` returns V, `next_batch` finds all changes up to V.

**6. What stays the same.**

| | |
| --- | --- |
| Rights | `RightsChanged`, also for rows that were not read yet. The view goes with its creator |
| Failing queries | `ViewEvicted` with the reason `Failed`, and the commit succeeds |
| Time | `limit_step_ms`, and the limit for all views of a user together |
| Memory | `limit_bytes` and the pool of the user. They count steps and changes that were not read. If they are not enough, the view is given up, because a missing change must not go unnoticed |
| Slow readers | `CdcSlotExpired`, and the view stays |
| Others | TTL, `DROP`, `ALTER TABLE ... ADD COLUMN` on a source |

`EXPLAIN DBSP` shows `contents = none`, and `ViewMemoryStats` has zero `state_bytes` and `runs`.

**Risks to check**

- **Order.** Changes must arrive in the order of the commits, also if some take the fast path and others the exact one. The locks that ensure this today also protect the contents, so do not remove them with the contents.
- **Eviction.** `prepare_eviction` and `release_locked` expect a circuit with contents. A view without them must be given up in the same way, and free its memory.
- **Many readers.** Each one reserves its queue at once: up to 128 KiB in a pool of 64 MiB. That is fine for the store, which has at most 100 per app. But it means that "no contents" is not "no memory".

**Not part of this**

- **Views with contents that are filled through an index.** Totals and joins of one list would then also open quickly. The store can live without it.
- **Parameters in views.** The store takes them out itself.
- **Joins without contents.** They need the rows of both sides.

**Alternative: the store calculates the changes itself,** with `LocalView` of `fdb-query`. I measured this, and it is fast enough. But the store would then have to apply the rights of each app to rows that it reads without a user. A mistake there shows hidden rows. In fdb, this is already solved and tested.

**Done when**

- **creating** such a view on a table with ten million rows takes less than 1 ms if no commit is running, and as long as on an empty table;
- **its memory** does not depend on the size of the table, and is back at the same value after an import of 100,000 rows has been read;
- **a commit** with 1, 10 and 100 of these views is not slower than with ordinary views with the same queries, for one changed row and for 2,000;
- **random runs** give the same changes as an ordinary view with the same query, commit by commit. They include several writers, users with conditions and hidden columns, changes of rights, commits above the limit of the fast path, other views on the same table that are not linear, and rolled back transactions;
- **a snapshot by query plus the changes** equals a new query at every later version, with opening at any moment between commits;
- every way to read contents from number 4 has a test, as host and as user. So have division by zero, a full pool, a time limit that is exceeded, and a reader that is too slow;
- `live-view-bench` measures creating and commits with it, and [SQL](../docs/SQL.md), [the Rust API](../docs/RUST_API.md) and [Operations](../docs/OPERATIONS.md) describe the option.

## 3. Tests in FRT

None waits for this yet. Phase C of the [plan for step S2](../../frt/plans/store_s2_plan.md#7-c--lists-without-a-view) runs its random tests with both kinds of views and compares the bundles.

## Appendix A: Measurements

Made on 2026-12-26 on a computer with 16 processors, with fdb at `c29dba3`. Release build without LTO, all files in memory, and no disk sync. **Other programs used the computer heavily** (load of 15 to 32), so the times are too high rather than too low. They should be repeated on a quiet computer.

- **Table:** `tasks`, with the primary key `(space, id)`, an index on `(space, list)`, titles of about 40 bytes and 200 rows in each list.
- **Views:** in memory, `REFRESH SYNC`, created by a user with a pool of 64 MiB.

| | 100,000 rows | A million rows |
| --- | --- | --- |
| Create a view for one list | 12 to 28 ms, mostly about 18 | 0.46 to 0.65 s |
| Its memory, with a reader | 0.16 MiB | Not noted |
| Open a reader with its snapshot | 0.035 to 0.05 ms | Not noted |
| Create a view for all lists | 0.62 s, 17.6 MiB, at most 38 MiB while creating | `ViewMemoryExceeded` after 7.3 s |
| Read one list from the table, by index | 1 ms | Not measured |

**Commits of one changed row,** 100,000 rows, median:

| Views for one list | 0 | 1 | 10 | 100 |
| --- | --- | --- | --- | --- |
| Time | 0.06 ms | 0.14 ms | 0.27 ms | 1.66 ms |

**Calculating a filter without a view,** with `LocalView` of `fdb-query`:

| Changed rows | 1 | 100 | 2,000 |
| --- | --- | --- | --- |
| Time | 0.075 ms | 0.42 ms | 6.8 ms |

Preparing the query took 0.16 ms, and creating the empty view 0.015 ms. This is why I expect that creating a view without contents can take less than 1 ms.

The program for these measurements was temporary and is deleted.
