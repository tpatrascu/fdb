# Audit report: `1eb9d20`

**vectorized_optimizer_dbsp_spine/phase_6b implementation**

- **Target:** `1eb9d208057e5864d93c0d88fea03caf3a8243d0` (2026-12-19 01:11:35 +0200), range `1eb9d20^..1eb9d20`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/phase6b_plan.md`, steps P6B.1 to P6B.8. Results of the author in `phase6a_results.md`, section "Phase 6B implementation results"
- **Method:** One auditor read how views are saved, restored, created and dropped. A new random test changed tables and views from several threads, killed the process at random times, and compared every view with its query after each start. Opening was measured after large transactions and after many small ones. The usual random tests were compared with `3a5f176`, the code before this commit
- **Line numbers:** those of `1eb9d20`. "At HEAD" says whether a finding still applies at `c234c31`. All three findings were run there

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

Materialized views now survive a restart. Their state is saved from time to time, and opening the database replays only the later changes. The results are right: in 2,626 comparisons no view was lost or wrong, although 367 processes were killed while they worked.

But opening can fail. If the last transactions need more memory to replay than the limit allows, the whole database refuses to open, tables included. The same transactions were accepted while it was running. This happened with limits from 400,000 bytes to 256 MiB. No data is lost, and a higher limit opens the database.

Opening also takes long after many small commits, and the number of views is now limited.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 2 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:catalog` | `src/page/meta.rs`, `src/db/catalog.rs`, `src/sql/binder/*`, `src/sql/opt/stats.rs`, `src/wal/recovery.rs` | R-01 |
| `sub:state` | `src/dbsp/checkpoint.rs`, `src/dbsp/circuit/checkpoint.rs`, `src/dbsp/ops/*`, `src/exec/spill/*` | R-02, R-03 |
| `sub:views` | `src/db/{views,view_checkpoint,checkpoint}.rs`, `src/dbsp/view.rs`, `src/cdc/*` | R-04, R-05 |
| `sub:open` | `src/db/{view_recovery,mod}.rs` | R-06 |
| `sub:tests` | `tests/*`, `src/db/tests/view_checkpoint.rs`, `docs/*` | R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | P6B.1: store view definitions so that they can be planned again | `sub:catalog` | Met | all views came back, also after added columns | F-003 |
| R-02 | P6B.2: save and restore the state of every operator | `sub:state` | Met | 30 kinds of views and views on views, no wrong rows | – |
| R-03 | P6B.3: a checkpoint is either complete or not there | `sub:state` | Met | 367 killed processes; the tests with injected errors pass | – |
| R-04 | P6B.4: keep the history that a view still needs | `sub:views` | Met | no view had to be computed again in the random test | – |
| R-05 | P6B.5 and P6B.6: `CREATE` and `DROP` survive a crash; automatic checkpoints | `sub:views` | Met | no confirmed view lost, no dropped view came back | – |
| R-06 | P6B.7: bring the views up to date while opening | `sub:open` | Partial | works if memory suffices | F-001, F-002 |
| R-07 | P6B.8: tests and documents | `sub:tests` | Met | suite passes | – |

## 4. Canonical findings

### F-001: A database with views can't be opened again with its own memory limit

- **Severity / Confidence / Category:** High / Confirmed by running / availability
- **Slice / Req ID:** `sub:open` / R-06
- **Location:** `src/db/view_recovery.rs:363`, `replay_sync_views`, called from `:179`, `recover_views`
- **Issue and failure scenario:** While opening, the changes since the last checkpoint are applied to the views one commit at a time. If one commit needs more memory than the limit, `Database::open` returns "execution memory limit exceeded". Every further attempt fails in the same way, so the tables can't be reached either. The author chose this on purpose, to avoid a hidden full computation of the view. But a transaction that was accepted should not lock the user out. The program that runs the database may not be able to raise its limit.
- **Evidence:** one view `SELECT k, COUNT(*), SUM(x) … GROUP BY k`, one transaction that inserts the rows, then close and open with the same limit, optimized build:

  | Memory limit | Rows in one transaction | Commit | Open with the same limit | Opens with |
  | --- | --- | --- | --- | --- |
  | 2,000,000 | 10,000 | ok | ok | |
  | 2,000,000 | 20,000 | ok | **fails** | 4,000,000 |
  | 16,000,000 | 80,000 | ok | **fails** | 32,000,000 |
  | 16,000,000 | 160,000 | ok | **fails** | 64,000,000 |
  | 64,000,000 | 320,000 | ok | **fails** | 128,000,000 |
  | 268,435,456 | 1,500,000 | ok | **fails** | 536,870,912 |
  | 536,870,912 (default) | up to 4,000,000 | ok | ok | |

  With the default limit, the automatic checkpoint after 64 MiB of changes had already saved the largest transactions. It also happens with small changes when memory is short: in the random view test, four of 50 databases with limits of 400,000 and 1,000,000 bytes could not be reopened.
- **Fix and regression test:** open the database even if a view can't be brought up to date. Keep the view's checkpoint and history, mark the view as failed with the reason, and let the user drop it or open again with more memory. Or replay a large commit in parts. Test that every accepted transaction can be followed by a reopen with the same limit.
- **At HEAD:** open. The same row counts fail with limits of 2,000,000, 16,000,000 and 64,000,000 bytes.

### F-002: Opening takes about one millisecond for each commit since the last checkpoint

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance
- **Slice / Req ID:** `sub:open` / R-06
- **Location:** `src/db/view_recovery.rs:363`, `replay_sync_views`; the threshold in `src/exec/mod.rs:111`, `view_checkpoint_delta_bytes`
- **Issue and failure scenario:** Each commit is applied in a step of its own, however small. The automatic checkpoint only starts after 64 MiB of changes, and closing the database doesn't save the views. With small commits, several hundred thousand of them fit below the threshold. After a normal exit the next start would then take many minutes. The author lists this as an open limit, with an estimate of four minutes.
- **Evidence:** a grouped view and a join view over 20,000 rows, then updates of single rows, optimized build:

  | Commits since the checkpoint | Changes in the log | Time to open | HEAD |
  | --- | --- | --- | --- |
  | 0 | 0 | below 0.01 s | |
  | 1,000 | 98,000 bytes | 0.82 s | 0.81 s |
  | 5,000 | 490,000 bytes | 4.68 s | 4.23 s |
  | 20,000 | 1,960,000 bytes | 24.08 s | |
  | 20,000, without views | | 0.14 s | |

- **Fix and regression test:** combine several commits into one step while replaying, as asynchronous views do. Or also start a checkpoint after a number of commits. Save the views when the database is closed normally.
- **At HEAD:** open. `docs/OPERATIONS.md` recommends running `CHECKPOINT` before a planned shutdown.

### F-003: Only some 60 to 240 views fit into a database, and then no table can be created

- **Severity / Confidence / Category:** Medium / Confirmed by running / regression, limit
- **Slice / Req ID:** `sub:catalog` / R-01
- **Location:** `src/db/catalog.rs:863`, `catalog_page_for`
- **Issue and failure scenario:** All tables, indexes and views share one catalog page of 32 KiB, and it now holds the full text of every view. The plan keeps this single page on purpose, and `docs/SQL.md` mentions the limit. But before this commit the number of views was not limited in this way. Applications with many views, or a few views with long queries, now get the error "page 1 is full". After that, `CREATE TABLE` can fail with the same error.
- **Evidence:** one table, then views until the first error:

  | Text of each view | `3a5f176` | `1eb9d20` | HEAD |
  | --- | --- | --- | --- |
  | about 65 bytes | 400 of 400 created | 237 | |
  | about 70 bytes | | 212, then `CREATE TABLE` fails too | 205, the same |
  | about 450 bytes | | 61 | 60 |

- **Fix and regression test:** let the catalog span several pages, or store the query text in overflow pages. Until then, name the catalog, its size and the space that views take in the message. Test 1,000 views.
- **At HEAD:** open.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:open`: A database with views can't be opened again with its own memory limit. At HEAD: open

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:open`: Opening takes about one millisecond for each commit since the last checkpoint. At HEAD: open
- F-003 (Medium), `sub:catalog`: Only some 60 to 240 views fit into a database, and then no table can be created. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- After every accepted transaction of a random test, reopen with the same memory limit.
- Random views, views on views, added columns and checkpoints from several threads, with the process killed at random times. Compare every view with its query after each start.
- A time limit for opening after 100,000 small commits.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `1eb9d20`, debug build, programs started four at a time | 1,049 passed, 0 failed, 5 ignored |
| `cargo test --locked --doc` | 2 passed |
| Random views and changes with killed processes: both sync modes, three checkpoint thresholds, limits of 1,000,000 to 268,435,456 bytes, debug and optimized builds | 2,626 comparisons, no difference. 367 processes killed, no view lost, none computed again |
| Random changes, 30 kinds of views, compared with their queries, with reopening, four memory settings | 2,227, 2,520, 8,099 and 1,643 comparisons, no wrong rows. Four databases could not be reopened (F-001) |
| Change streams under concurrent writes | 4,502 snapshots, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 266, 92 and 0, as before |
| CPU instructions of queries, optimized build | up to 2 percent more than `3a5f176` |

In five of the view tests an asynchronous view did not catch up in time. This also happens in earlier versions (F-002 of `review/ff190ce`).

**Not verified**

- A real power loss. Killing a process keeps the operating system's file cache.
- How long commits wait while the state of a large view is copied for a checkpoint.
- Which part of the replay asks for the most memory in F-001.
