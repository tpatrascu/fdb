# The simulated power loss copies files that do not fit together

**Status:** Fixed on 2026-12-23, see [Fix](#fix). Found on 2026-12-23, line numbers refer to
`3f05cbb`.

| | |
| --- | --- |
| **Test** | `the_output_of_a_view_on_a_copy_never_outlives_the_commits_it_belongs_to`, `src/db/tests/unsynced_commits.rs:278` |
| **Severity** | Low. The mistake is in the test, no data is at risk |
| **Frequency** | Under load about 1 run in 15. Alone, the test failed once in 385 runs, and only with the [second failure](#a-second-rarer-failure) |
| **Cause** | `Node::power_loss`, `src/db/tests/unsynced_commits.rs:39` |

## Summary

The test sometimes fails while it opens the files that a power loss would have left behind:

```text
corrupt CDC file '.../views/v_1/cdc/e_1/manifest.current' at offset 0: inconsistent cuts:
slot 'out' acknowledged 1, checkpoint Some(1), output 2..=16, committed head 12
```

This looks as if the output of a view was stored for commits 13 to 16, although the log had
lost them. That would break the rule that the test is named after. **fdb keeps the rule,
though.** The test puts together a state that never existed on disk.

## Cause

`power_loss` takes three steps while the database keeps running:

1. Read how far `wal.log` is synced (`durable_lsn`).
2. Copy all files, one after another.
3. Cut the copied log at the position from step 1.

The background writer of the view can become active between steps 1 and 2. It syncs the log
and then publishes output for the new commits. The copy contains this output, but step 3
removes the commits from the log, because it uses the old position. Opening such a copy is
rightly refused by `Epoch::validate` (`src/cdc/view_log/writer.rs:171`).

The writer itself does it in the right order. In `start_output`
(`src/db/view_replication.rs`), it calls `sync_wal` before `drain` writes output, and does the
same before a replay.

## Evidence

A separate copy of `3f05cbb` was changed to print `durable_lsn` before and after the files
are copied.

- **The position moved in every such failure.** In four of four it went from 65 to 85 while
  the files were copied.
- **A pause makes it certain.** The same change can wait after step 1, and in the proposed
  order below also before the log is copied:

| Order of the copy | 300 ms pause | No pause, under load |
| --- | --- | --- |
| Position first, then all files (today) | 5 of 5 failed | 4 of 69 failed, one of them with the second failure |
| All other files, then the position, then `wal.log` | 0 of 5 failed | 0 of 69 failed |

The failures do not depend on the changes for user permissions, which were in progress at the
time. Without them 5 of 63 runs failed under load, with them 2 of 63.

## Reproduce

Add this line after `let durable = self.db.wal.durable_lsn();` in `power_loss`:

```rust
std::thread::sleep(Duration::from_millis(300));
```

```bash
cargo test --locked --lib the_output_of_a_view_on_a_copy
```

It fails within a second.

## Proposed fix

Copy `wal.log` last, and read the position right before that:

1. Copy everything except `wal.log`.
2. Read `durable_lsn`.
3. Copy `wal.log` and cut it at that position.

Whatever output is in the copy was published after its commits were synced, so the position
from step 2 covers them.

- **Checkpoints.** One that resets the log between steps 1 and 3 would remove commits that
  the copied pages do not have yet. The test does not start one itself, and none of the 74
  runs had this problem. A comment should say so.
- **Files that disappear.** Step 1 has to skip files that are renamed or deleted during the
  copy, see below.

## A second, rarer failure

`crash_copy` (`src/db/tests/ingest_streams.rs:64`) lists a directory and then copies each file.
If the writer renames or deletes one in between, `std::fs::copy(...).unwrap()` in line 72
fails. This happened in 1 of 385 runs of the test on its own and in 1 of 69 under load.

Which file it was is not known. `manifest.tmp` is likely, since each publication renames it to
`manifest.current`. Other tests also call `crash_copy`. Those that do so while something is
written in the background can fail in the same way.

## Tests to add

- Keep the pause as a second run of the test, with the fixed order. It then checks the
  interleaving that is now left to chance.
- To see that the test still finds real errors, remove `sync_wal` from `start_output` in a
  separate copy of the code. The test must fail.

## How this was checked

With debug builds on a local disk, 8 cores. "Under load" means six copies of the test program
at once, each running the modules `unsynced_commits`, `ingest_streams` and `view_checkpoint`.
The fix was only tried in the separate copy, which has been deleted. Removing `sync_wal` was
not tried.

## Fix

Both failures are fixed in the tests, the engine did not change. `crash_copy` existed three times
with the same mistakes and is now shared, in `tests/support/crash_copy.rs`.

- **Order.** `wal.log` is copied last, and `power_loss` reads `durable_lsn` right before that. It
  also holds `checkpoint_gate`, so a checkpoint cannot reset the log during the copy.
- **A third race, not described above.** With the proposed order alone, a segment could be copied
  before the `manifest.current` that names its new length. Opening then fails with "missing
  committed output". Each manifest is now copied before its directory is even listed.
- **Files that disappear** are skipped. One of them is `cdc/manifest.<seq>.tmp`, not only
  `manifest.tmp`.

`output_published_during_a_power_loss_fits_the_commits_that_are_left` replaces the proposed second
run with a pause. It pauses 30 ms after each file and commits all the time, because without the
commits the third race did not show. In a separate copy of the code, it failed in 2 of 2 runs with
each of these changes, and passed in 2 of 2 without them:

| Change | Failure |
| --- | --- |
| Position read before the files are copied | Inconsistent cuts |
| Manifest copied after its segments | Missing committed output |
| No `sync_wal` in `start_output` | Inconsistent cuts |
| Files that disappear are not skipped | No such file |
