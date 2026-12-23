# Two tests for the output of views give up too early

**Status:** Fixed on 2026-12-23, see [Fix](#fix). Found on 2026-12-23, line numbers refer to
`3f05cbb`.

| | |
| --- | --- |
| **Tests** | `one_delta_larger_than_the_queue_is_replayed_async` and `constrained_memory_and_descriptors_only_slow_output_down_async` in `src/db/tests/view_replication.rs` |
| **Severity** | Low. Nothing is lost or stuck, but the test suite fails on a busy machine |
| **Frequency** | None in 3 runs on an idle machine. With four copies at once, the first one failed in 4 of 4 runs |
| **Cause** | The limit of 20 s in `drain`, `src/db/tests/view_replication.rs:259` |

## Summary

On a busy machine, the tests fail with messages such as:

```text
panicked at src/db/tests/view_replication.rs:262:9: stalled at 3
panicked at src/db/tests/view_replication.rs:262:9: stalled at 6
```

**Nothing has stalled.** The view is still computing one large change, and the test stops
waiting after 20 s (`WAIT`, line 12). With a longer limit, both tests pass.

## Cause

`drain` waits until a reader has received all output up to the last commit. It has one
deadline for everything.

In the first test, a single transaction adds 12,000 groups, and the next one removes them.
Memory is limited to 4 MiB, and the output is larger than the queue, so the view has to compute
it again from the log. A commit is delivered as a whole. Therefore the position stays at 3
until all 12,000 rows are done, which looks the same as a writer that is stuck.

The other test adds and removes 5,000 rows three times, with 3 MiB of memory. Its output fits
into the queue, so nothing is computed twice. It is just a lot of work with little memory.

## Evidence

A separate copy of `3f05cbb` was changed to print how long the wait took, together with
`view_cdc_stats`. This is the first wait of `one_delta_larger…_async`:

| Copies of the test program at once | Limit | Time | Result |
| --- | --- | --- | --- |
| 1, only these tests, one at a time | 20 s | 4.0–5.3 s | Passed |
| 2 | 90 s | 11.2–11.6 s | Passed |
| 4 | 20 s | — | **4 of 4 failed** |
| 4 | 120 s | 28.1–30.0 s | Passed |

- **No attempt failed.** `producer_failures` was 0 and `last_error` empty in every run, also
  when the limit was reached. So the writer was not waiting to try again either.
- **`constrained_memory…_async`** took 1.8–2.0 s alone and up to 16.1 s with four copies. It
  passed in these runs, just below the limit. It failed when a release build ran at the same
  time.

The failures do not depend on the changes for user permissions, which were in progress at the
time. Next to that release build, the first test failed in 6 of 6 runs without them and in 6 of
6 with them, the second in 5 of 6 and 6 of 6.

## Reproduce

Run four copies of the test program at the same time, on 8 cores:

```bash
cargo test --locked --lib --no-run   # prints the path of the program
for i in 1 2 3 4; do <program> view_replication unsynced_commits & done; wait
```

## Proposed fix

1. **Raise the limit in `drain` to 120 s.** A passing test does not get slower, because the
   limit only matters if output is really missing.
2. **Say why it gave up.** Print `view_cdc_stats` with the message. `producer_failures` and
   `last_error` show at once whether the writer is stuck or only slow.

Fewer rows would help too, but the first test needs a change that is larger than the queue. It
asserts `queue_overflows >= 1`, so a smaller number has to be tried.

## Worth a look: the asynchronous view takes twice as long

On an idle machine, the same wait took 2.0–2.2 s for the synchronous view and 4.0–5.3 s for the
asynchronous one. Both overflowed the queue twice and were repaired twice. A part of this may
be normal, because an asynchronous view computes its own contents in the background while the
test already waits.

This was not examined further. A short profile of a debug build showed no single expensive
function, and release builds were not measured.

## How this was checked

With debug builds on a local disk, 8 cores. The longer limit was only tried in the separate
copy, which has been deleted.

## Fix

As proposed: `drain` waits up to 120 s (`OUTPUT_WAIT`), and its message contains `view_cdc_stats` of
every view. The other waits keep their 20 s. Four copies of the test program at once, each with
`view_replication`, `unsynced_commits` and `ingest_streams` and with clippy running next to them,
passed 4 of 4. The speed of the asynchronous view was not examined.
