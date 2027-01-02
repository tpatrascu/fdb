# Audit report: `b50b70b`

**vectorized_optimizer_dbsp_spine/phase_6d implementation and specs**

- **Target:** `b50b70b0fd1bb97f6334fc230fa2fc1b5efc0f41`, range `b50b70b^..b50b70b`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/phase6d_plan.md`, steps P6D.1 to P6D.8, added by the same commit
- **Method:** One auditor read the change log, its manifest, the recovery of views, the new settings and the SQL statements. A new random test wrote to four tables with different limits, slots and views, cleaned up, closed and copied the running database, and compared every delivered change with its own record. Small programs then repeated each problem here, in the code before this commit (`00ead0a`) and at HEAD
- **Line numbers:** those of `b50b70b`. "At HEAD" says whether a finding still applies at `33e4c11`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

Only tables that a slot, a view or a setting asks for are now recorded in the change log. This works: a commit to a table that nobody watches logs nothing and costs 41 instead of 49 microseconds while a slot watches another table. In 16,661 random commits no slot missed a change or got a wrong one.

But history can now begin at a different commit for each table, and two places still treat all tables alike.

- **The database may refuse to open.** Two synchronous views on different tables are enough, if one was created later and the older history of its table has been cleaned up. It happened with default settings after a normal close. The tables are intact, and the database opens once the folders in `views/` are removed.
- **A slot can lose its position for no reason.** If a busy table is cleaned up, a slot on a quiet table may expire, although everything it still needs is there. The replica then has to be copied again.

Both are new in this commit.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 1 | 0 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:config` | `src/cdc/mod.rs`, `src/page/meta.rs`, `src/db/catalog.rs` | R-01 |
| `sub:log` | `src/cdc/{log,manifest,segment,codec,reader}.rs` | R-02, R-05 |
| `sub:commit` | `src/db/txn.rs`, `src/btree/mod.rs` | R-03 |
| `sub:views` | `src/db/{views,view_checkpoint,view_replication}.rs`, `src/dbsp/view.rs`, `src/cdc/view_log/*` | R-04, R-05 |
| `sub:open` | `src/db/{mod,view_recovery}.rs` | R-06 |
| `sub:sql` | `src/sql/{executor,planner}.rs`, `src/sql/binder/*` | R-07 |
| `sub:tests` | `tests/*`, `src/db/tests/*`, `src/bin/*`, `docs/*` | R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | P6D.1: keep the settings and the limits of each table in the catalog | `sub:config` | Met | read; they survive reopening | – |
| R-02 | P6D.2: know for each table where its history begins | `sub:log` | Partial | the bounds are right, but removing a segment raises them for all tables | F-002 |
| R-03 | P6D.3: record only watched tables, refuse transactions that started too early | `sub:commit` | Met | no missing change in the random test; costs measured | – |
| R-04 | P6D.4: dropping the last view or slot stops the recording | `sub:views` | Met | read; the commit's tests pass | – |
| R-05 | P6D.5: limits by age and size for each table, compaction | `sub:log` | Partial | works for sealed segments | F-002, F-003, F-004, F-005 |
| R-06 | P6D.6: open in two phases; lost history of one table only affects views on it | `sub:open` | **Not met** | opening fails | F-001 |
| R-07 | P6D.7: SQL statements | `sub:sql` | Met | read; used by the tests here | – |
| R-08 | P6D.8: statistics, tests, documents, measurements | `sub:tests` | Partial | suite passes; the three measurements that the plan asks for are not in the repository | – |

## 4. Canonical findings

### F-001: The database can't be opened if the history of one table was cleaned up

- **Severity / Confidence / Category:** Critical / Confirmed by running / availability
- **Slice / Req ID:** `sub:open` / R-06
- **Location:** `src/db/view_recovery.rs:464`, `replay_sync_views`; compare `:367`, `choose_reseeds`
- **Issue and failure scenario:** `choose_reseeds` correctly checks each view against its own tables and its own checkpoint. Then `replay_sync_views` reads the log once for all synchronous views together: from the oldest checkpoint, and for the tables of all views. If the history of table `b` was removed up to a commit after the oldest checkpoint, the reader refuses. The view on `b` has a newer checkpoint and doesn't need this history, but `Database::open` returns the error.

  A new view gets its first checkpoint on its own, so its checkpoint is newer than the others until the next common one. Before this commit, history was removed for all tables at the same point, so the check of each view also covered the common reader.
- **Evidence:** view `va` on table `a`, later a view `vb` on table `b`, then a normal close and a new open, twice:

  | Case | `00ead0a` | `b50b70b` |
  | --- | --- | --- |
  | **All settings at their defaults:** slot `replica` on `b`, 40 MB into `b`, `CHECKPOINT`, three rows into `a`, 35 MB into `b`, create `vb`, drop the slot | not run | **fails both times** |
  | The same without dropping the slot, so nothing is cleaned up | not run | opens |
  | Segments of 2 KB, no automatic checkpoints: another view on `b` is dropped after `vb` was created | opens | **fails both times** |
  | Both views on `a` | opens | opens |

  Message: `CDC slot 'view recovery' requested commit_ts 43, which was evicted (min available: 69)`. In the third case, a copy of the running database, as after a crash, fails in the same way. The random test found it by itself (seed 1006, with size limits).

  After the folders in `views/` were removed, the database opened and computed both views again. Neither the message nor the documents mention this. Durable output slots of views would be lost.
- **Fix and regression test:** check the history per view while reading: a table's changes matter only after the checkpoint of the views that use it. For example, leave the combined check out, as `choose_reseeds` has already decided, or read from a separate position for each group of tables. `RepairPlan::replay` in `src/db/view_replication.rs:490` combines tables and checkpoints in the same way; there the slot would expire. In any case a view that can't be brought up to date should be computed again and not stop the database. Test the four cases above.
- **At HEAD:** open. The case with default settings and the one with small segments fail in the same way, now in `src/db/view_recovery.rs:1100`.

### F-002: Cleaning up a busy table expires slots and views of a quiet table

- **Severity / Confidence / Category:** High / Confirmed by running / correctness of retention
- **Slice / Req ID:** `sub:log` / R-02, R-05
- **Location:** `src/cdc/log.rs:2544`, `plan_gc_with_mode`; the bound is used in `src/cdc/manifest.rs:218`, `coverage_floor_for_table`, and `src/cdc/log.rs:2798`, `min_available_for_tables`
- **Issue and failure scenario:** A segment is removed once all tables *in it* can go. If it is the oldest one, the common bound `min_available_commit_ts` rises too, and this bound applies to every table. A slot on a table without changes in that segment has not lost anything, but its position is now below the bound. `open_cdc_slot` returns `CdcSlotExpired`, and the consumer has to start again with a new snapshot. A view is computed again from its table while opening.

  A quiet table next to a busy one is the usual case, and a consumer that is away for a while is what slots are for. The plan asks for this bound ("whenever the leading segment(s) are removed, advance …"), but also for readers of other tables to skip removed segments "seamlessly". The commit's own test always puts the kept table into the oldest segment, so it can't notice.
- **Evidence:** tables `busy` and `quiet`, one slot on each, segments of 16 KB. 2,400 commits to `busy`, all read and acknowledged, then one to `quiet`:

  | | `00ead0a` | `b50b70b` | HEAD |
  | --- | --- | --- | --- |
  | The slot on `quiet` is opened | delivers the change | **expired**, available from 1452 | **expired** |
  | View on `quiet` with one change, view on `busy` dropped, reopened | one change applied | **computed again** | **computed again** |

  The random test found it as well, without any limit by age or size: in one run, 3 of 55 slots expired.
- **Fix and regression test:** when a segment is removed, raise only the bounds of the tables in it, and the one for slots on all tables. Raise the common bound only as far as no slot or view on another table still needs. Test: repeat the two cases above, with the quiet table in the oldest, a middle and no segment.
- **At HEAD:** open, as shown.

### F-003: The age limit of a table doesn't apply while other tables are written

- **Severity / Confidence / Category:** Low / Confirmed by running / retention
- **Slice / Req ID:** `sub:log` / R-05
- **Location:** `src/cdc/log.rs:1619`, `seal_expired_active_segment_locked`
- **Issue and failure scenario:** The open segment is only closed early if its *newest* change is too old. As long as any table is written, the old changes of all others stay, until the segment reaches `segment_size_bytes`, 64 MiB by default. With few writes that can take weeks. `docs/CDC.md` says that the limit expires history of that age. The plan describes the same rule, so this is a gap in the plan too.
- **Evidence:** `busy` may keep history for one second. After 500 commits to it, `quiet` was written five times a second. Six seconds later a slot could still read all 500 commits. In a test with closed segments of 16 KB, the history was gone after 4.5 seconds, as it should be.
- **Fix and regression test:** compare the *oldest* change of a table in the open segment with its limit, and close the segment then. Or document that the limit is only checked for closed segments. Repeat the test above.
- **At HEAD:** open. The same 500 commits were still there.

### F-004: A failed directory sync during compaction can make history unusable

- **Severity / Confidence / Category:** Low / By reading / crash safety
- **Slice / Req ID:** `sub:log` / R-05
- **Location:** `src/cdc/log.rs:2780`, `compact_mixed_segments_with_mode`; `src/cdc/manifest.rs:734`
- **Issue and failure scenario:** The manifest is renamed into place, then the directory is synced. If only the sync fails, compaction treats the whole write as failed and deletes the new segment, while the manifest on disk already names it. If the process ends before the next successful write of the manifest, the next start finds the segment missing and drops it and all later ones. Their changes are then only in the WAL, if at all.
- **Evidence:** read only. It needs an I/O error at one particular point.
- **Fix and regression test:** after the rename, keep both files and let the next write or start decide. Test with an error injected between the rename and the sync, followed by a reopen.
- **At HEAD:** open, by reading. The code is the same.

### F-005: Compaction reads whole segments without using the memory budget

- **Severity / Confidence / Category:** Low / By reading / resources
- **Slice / Req ID:** `sub:log` / R-05
- **Location:** `src/cdc/log.rs:2700`, `compact_mixed_segments_with_mode`
- **Issue and failure scenario:** The plan asks for compaction "under `MemoryManager` budget". The code decodes one commit at a time without reserving memory. One commit may hold up to 256 MiB by default, so this much can be used beyond the limit.
- **Evidence:** read only.
- **Fix and regression test:** reserve the size of the commit first, and try later if there is no room. Test with a large commit and a small limit.
- **At HEAD:** open, by reading. The code is the same.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:open`: The database can't be opened if the history of one table was cleaned up. At HEAD: open
- F-002 (High), `sub:log`: Cleaning up a busy table expires slots and views of a quiet table. At HEAD: open

**Tier 2: optional or polish (Medium, Low)**

- F-003 (Low), `sub:log`: The age limit of a table doesn't apply while other tables are written. At HEAD: open
- F-004 (Low), `sub:log`: A failed directory sync during compaction can make history unusable. At HEAD: open, by reading
- F-005 (Low), `sub:log`: Compaction reads whole segments without using the memory budget. At HEAD: open, by reading

## 6. High-leverage adversarial and differential tests to add

- Random writes to several tables with different limits, slots and views. Compare every delivered change with a record of all commits, and allow a slot to expire only if a change it needs was removed.
- Reopen after each cleanup, with views whose checkpoints differ: one new view, one on a quiet table, one that could not be saved.
- Each retention rule with the kept table in the oldest, a middle, the open and no segment.
- Errors between the rename of the manifest and the sync of its directory.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets`, debug build, programs started four at a time | 1,103 passed, 1 failed, 5 ignored. `one_delta_larger_than_the_queue_is_replayed_async` failed on the busy machine and passed three times alone |
| `cargo test --locked --doc` | 2 passed |
| New random test of the change log, 13 databases | 16,661 commits, 22,766 delivered changes, 147 slots, 221 reopenings, 611 comparisons of views: no wrong or missing change. 7 slots expired without need (F-002) |
| The same, seed 1006 with size limits | can't be opened again, four of four runs (F-001) |
| Replicas of filtered slots next to writers, 34 processes killed | 312 comparisons, no difference |
| Views next to writers, 23 processes killed | 259 comparisons, no difference |
| Random changes, many kinds of views, two memory settings | 648 comparisons, no difference |
| Change streams of views under concurrent writes, two memory settings | 21,502 comparisons, no difference |
| Compaction next to readers and new slots from old commits, 30 seconds | 445 compactions, 448 slots, no error |
| Views created on a quiet table while a busy one is written and cleaned up | created, no history missing |

Microseconds per `UPDATE` of one row by its key, optimized build, best of five, two runs:

| | `00ead0a` | `b50b70b` |
| --- | --- | --- |
| Nothing is watched | 39.5 / 38.7 | 41.0 / 43.3 |
| A slot watches another table | 47.1 / 50.3 | 40.3 / 41.5 |
| A slot watches this table | 47.5 / 51.9 | 48.8 / 51.2 |

**Not verified**

- A real power loss. Killing a process keeps the operating system's file cache.
- The wrong expiry of a view's output slot in `RepairPlan::replay` (see F-001). It follows from the code, but was not run.
- Jumps of the system clock. The commit's own tests cover a jump back.
