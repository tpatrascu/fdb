# Saved data can be lost after a failed sync

| | |
| --- | --- |
| **Severity** | High: commits that were reported as saved are lost, partly without any error |
| **Found** | 2026-12-26 at `66196af`, while checking [what FRT has to do after a failed write](../../../frt/specs/improvements_for_fdb1.md#5-a-failed-sync-can-lose-later-commits) |
| **Status** | Fixed on 2026-12-26, see [Fix](#fix). Reproduced with simulated failures |
| **Affected** | All versions with the current code for syncing. In the history, that is `6424f75` for the log and `8ae3d5c` for the data file, both of 2026-12-02. Only `66196af` was tested |

## Summary

If `fdatasync` fails once, fdb calls it again later and trusts the second result. On Linux, the second call can succeed although the data never reached the disk. fdb then treats it as saved. If the power fails afterwards, the data is gone.

This needs two events: a sync that fails, and later a power failure or a crash of the operating system. If only the process ends, nothing was lost in the tests.

## Why a second sync proves nothing

When Linux cannot write a page, it reports that at the next sync, once for each open file. On ext4 and XFS, the page then counts as clean, although the disk still has the old contents. The next sync has nothing left to write, and succeeds. The page is only written if it is changed again. See [Fsync Errors](https://wiki.postgresql.org/wiki/Fsync_Errors) in the PostgreSQL wiki and [Can Applications Recover from fsync Failures?](https://www.usenix.org/conference/atc20/presentation/rebello) (USENIX ATC 2020).

Until the page is dropped from memory, reading the file still returns the new contents. So the damage cannot be seen by reading.

## Results

[`failed_sync.rs`](failed_sync.rs) lets one sync fail, continues, and opens a copy of the files as a power failure would leave them:

| Test | What happens | Saved rows that are right after a power failure |
| --- | --- | --- |
| `log_many_pages` | A commit of 6,000 bytes fails, then 8 small ones succeed | **3 of 11.** All 8 are gone, without an error |
| `log_many_threads` | 16 threads commit, and one sync fails | **72 of 306,** without an error |
| `log_opened_again` | As the first, but the database is opened again right after the failure | **3 of 11.** Opening again does not help |
| `data_updated_rows` | `CHECKPOINT` fails after an `UPDATE`, and the next one succeeds | **0 of 200.** All rows have their old values, without an error |
| `data_new_rows` | The same after `INSERT` | **None can be read:** `CorruptPage` |
| `data_while_opening` | The sync at the end of recovery fails, opening again succeeds, then `CHECKPOINT` | **0 of 200,** without an error |
| `log_one_page` | A commit of 10 bytes fails | 11 of 11. The next commit changes the same page, so it is written after all |

- **If only the process is killed,** all rows are there in every test.
- **Without the failing sync,** the same seven tests pass. So the losses do not come from the simulation itself.

To run them:

```sh
cp review/66196af/failed_sync.rs tests/
TMPDIR=/path/on/a/local/disk cargo test --locked --test failed_sync
```

Six of the seven fail until this is fixed. The number of rows in `log_many_threads` differs from run to run.

## Causes in the code

1. **The log is synced again after a failure.** [`sync_epoch_io_locked`](../../src/wal/manager.rs) (line 673) leaves `synced_lsn` as it is, so the next call syncs again and then publishes everything up to `written_lsn` as durable. Two tests expect a retry to work: the one that ends with "Next sync retries `sync_data` and persists everything already written!" and `sync_of_old_lsn_retries_a_failed_checkpoint_directory_barrier`.
2. **A failed commit hides the problem at once.** [`finish_failed_commit`](../../src/db/commit.rs) (line 173) writes `TxnAbort` and syncs again. That succeeds, so the caller gets an ordinary `Io` instead of `CommitOutcomeUnknown`, and everybody goes on. Recovery stops at the first damaged record, so all later commits are lost.
3. **Pages count as clean before the data file is synced.** [`flush_all`](../../src/storage/buffer_pool.rs) (line 927) clears `dirty` after writing, and syncs at the end. If that fails, the next checkpoint finds nothing to write, its sync succeeds, and it replaces the log. The log had the only good copy. Pages that were written to make room in the pool have the same problem.
4. **Recovery trusts what it reads.** [`recover`](../../src/wal/recovery.rs) (lines 761, 840 and 1149) skips a change if the page already has it. But the page may only be in memory and not on the disk.

The change log does this correctly already: [`SegmentWriter::sync_data`](../../src/cdc/segment.rs) accepts nothing more after a failed sync.

## Fix

The fix is the one [proposed below](#proposed-fix). [`Syncs`](../../src/storage/syncs.rs) remembers a failed sync for all files of the database, and `RecoveryRequired(None)` is the error without a table. `WalManager::renew` writes the new log at opening. If there is no room for a second file, it writes the same bytes over the old ones, so that a database on a full disk can still be opened.

**The change log was affected too,** other than stated above. `SegmentWriter::sync_data` noted the failure, but did not check it at the next sync. The next `CHECKPOINT` therefore succeeded and shortened `wal.log`. A failed sync of a segment is now final as well, and opening writes the end of an unsealed segment once more.

**Opening takes longer** after a crash. With a log of 64 MB, the median went from about 147 ms to 345 ms (release build without LTO, ext4). About 160 ms of that are the new log, the rest are pages.

`tests/failed_sync_tests.rs` has the cases of `failed_sync.rs` and a random test. For each part of the fix, at least one test fails if only that part is missing.

**Still open: pages that are only partly written.** Recovery cannot repair a page of 32 KB of which only some 4 KB parts are old. Opening then fails with `CorruptPage`. The random test shows it with a power failure alone, without any failed sync, if it writes the parts of a page one by one. So this is a fault of its own.

## Proposed fix

1. **A failed sync is final for the open database.** This covers the log, its directory and the data file, also when the failure happens in `sync_without_blocking` or `truncate_to`. From then on, no commit, checkpoint, `VACUUM` or DDL starts, and the log is not shortened. Reading still works.
2. **Commits that waited for this sync return `CommitOutcomeUnknown`,** because their cancellation cannot be saved either. Later writes return an error that asks for opening again. `RecoveryRequired` names a table today, so it needs a form without one.
3. **Opening does not rely on what was only read.** If the log has records after its last checkpoint, recovery
   - writes the log to a new file, syncs it and replaces the old one, as `reset_with_checkpoint` does,
   - writes every page that the log changes, even if the page already has the change.

   This is needed after every crash, because the failure may have happened just before it.
4. **A write that fails stays an ordinary error,** as since FI-20. A full disk that is reported by `write` must not close the database.

**A new log at every opening costs time** in proportion to its size. Measure this with a log of 64 MB.

## Done when

- all tests in `failed_sync.rs` pass and are part of `tests/`. Those that go on after the failure have to expect the new errors;
- a random test lets syncs fail in the log, the directory and the data file, during commits, checkpoints, `VACUUM`, DDL and opening. After each power failure, all commits that were reported as saved are there;
- a failed sync during opening makes opening fail, and the next attempt loses nothing;
- the two tests under cause 1 expect the new behaviour;
- `docs/TRANSACTIONS.md`, `docs/OPERATIONS.md` and `docs/ERRORS.md` describe it.

## Until it is fixed

After any `Io` from a commit or checkpoint, no step inside fdb is safe in all cases:

- **For the log,** a successful `CHECKPOINT` helps, because it writes a new log.
- **For the data file,** a second `CHECKPOINT` is what loses the data.

fdb does not tell which of the two has failed. The safest is to stop writing, keep the process running, and export the data to another disk. A rising `sync_epoch_errors` in the statistics shows a failure of the log, but it also counts failed writes.

## Not checked

- **A real disk that fails.** The simulation follows the behaviour described above for pages of 4 KB. Btrfs behaves differently.
- **Loss without a power failure.** If Linux drops such a page from memory, fdb should read the old contents from then on. This follows from the same behaviour, but was not tried.
- **Pages that are only partly written.** A page of fdb has 32 KB. Whether recovery can repair one of which only some 4 KB parts are old should be checked with the fix.
- **Checkpoints of views and the manifests of the change log.** They write new files and rename them, which looks right, but was not tested with failed syncs.
