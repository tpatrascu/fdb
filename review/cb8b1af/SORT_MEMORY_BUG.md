# A sort with little memory and many workers can run out of memory

| | |
| --- | --- |
| **Severity** | Medium: a correct query fails with an error, now and then. No wrong results, and no data is lost |
| **Found** | 2026-12-27 through `nobody_else_can_use_the_files_of_a_new_database` in [`file_mode_tests.rs`](../../tests/file_mode_tests.rs), which failed once in the full test suite at `1b7c30a` |
| **Status** | Open. Reproduced at `cb8b1af` |
| **Affected** | Seen with 16 workers and a limit of 4 MiB. Not seen with 8 workers or fewer, or with 8 MiB. The default of 512 MiB was not tried |

## Summary

`ORDER BY` over more rows than fit into memory writes sorted runs to disk. **With many workers and little memory, it sometimes fails with `MemoryLimitExceeded` instead,** about 1 KB over the limit. The same statement usually succeeds when it is repeated.

The test is right to fail. It checks the modes of files, and only sorts to get a file of a run, so its subject has nothing to do with this bug.

## Results

The same 60,000 rows, sorted again and again with `SELECT * FROM t ORDER BY name DESC, n`:

| Build | Workers | Limit | Sorts that failed |
| --- | --- | --- | --- |
| Debug, unchanged `cb8b1af` | 16 | 4 MiB | **6 of 130** |
| | 1 | 4 MiB | 0 of 100 |
| | 16 | 8 MiB | 0 of 74 |
| Release | 16 | 4 MiB | **11 of 974** |
| | 8 | 4 MiB | 0 of 542 |
| | 4 | 4 MiB | 0 of 574 |
| | 1 | 4 MiB | 0 of 713 |
| | 16 | 8 MiB, twice the rows | 0 of 293 |

- The release build had no LTO, and additional code that recorded refused reservations.
- Several of these ran at the same time, on a computer with 16 threads. The timing of the workers decides whether a sort fails.
- 490 of the 974 sorts ran in a database without views and slots, and 6 of those failed. So nothing else in the database has to use memory.
- The test itself failed in 2 of 31 runs next to other programs, and in none of 79 later runs.

## Cause

A sort protects a small workspace, so that it can always write at least one row to disk, even if no other memory is free. For this table it has 6,633 bytes. **It is enough for one run of one row, but not for several in a row:**

1. Together, the workers hold nearly all of the 4 MiB. One of them has to write its rows to disk, and takes the lock for that ([`SpillGate::drain`](../../crates/fdb-query/src/exec/pipeline/sort/flush.rs#L438)).
2. Nothing is free for sorting them. So [`flush_run_or_split`](../../crates/fdb-query/src/exec/pipeline/sort/flush.rs#L285) halves the rows again and again, and writes a run for each part, down to a single row.
3. Each finished run keeps some memory for as long as it exists: 520 bytes for itself ([line 29](../../crates/fdb-query/src/exec/pipeline/sort/flush.rs#L29)), and its index ([`writer.rs`, line 910](../../crates/fdb-query/src/exec/spill/run_file/writer.rs#L910)). If nothing is free, this comes out of the workspace, and does not go back to it.
4. After a few such runs, the workspace is too small even for one row. A single row cannot be halved, so the statement fails.

**The memory would be there.** The other workers hold rows that they could write to disk. But the worker that writes does not ask them to, and it could not wait for them either: they need the lock that it holds ([`SortLocal::relieve`](../../crates/fdb-query/src/exec/pipeline/sort/mod.rs#L767)).

## Evidence

- **The workspace shrinks.** In a copy with additional output, all of 6,766 flushes began with the full 6,633 bytes. The 6 that failed ended with 1,417 to 2,019 bytes, all others with 6,633.
- **Others could have released memory.** At these 6 failures, the other workers held about 2.4 MB of rows that they could have written to disk.
- **It depends on the workspace.** With eight times as much of it, 0 of 138 sorts failed. With the normal size, 7 of 142 did at the same time.

## Possible fixes

Neither was tried.

- **Ask the other workers, recommended.** If a single row does not fit, give up the lock, let the others release memory with `admit_with_relief`, and go on with the remaining rows. `SpillGate::admit_direct` already does this for a batch that has no reservation yet.
- **Fewer runs.** Sort the rows of a flush once and write them as several blocks of one run, instead of one run for each half. Then only the index grows.

A larger workspace alone is not a fix. It makes the failure rarer, but enough small runs use it up as well.

Until then, a host that sets a small limit can use fewer workers (`exec.worker_threads`), or repeat a read that failed.

## Reproduce

[`small_sort.rs`](small_sort.rs) uses only the public API:

```sh
cp review/cb8b1af/small_sort.rs tests/
TMPDIR=/var/tmp cargo test --locked --test small_sort -- --nocapture --test-threads=3
rm tests/small_sort.rs
```

It takes about a minute. `sixteen_workers` fails, but can also pass by chance.

A regression test should not depend on timing. The tests in [`sort/tests.rs`](../../crates/fdb-query/src/exec/pipeline/sort/tests.rs) already have a competitor that takes all free memory at a chosen point. One worker with a batch of many rows next to it should be enough to reach step 4.

## Not checked

- **`ORDER BY` with `LIMIT` and window functions** use the same workspace. They were not tried.
- **`statement_memory_limit_bytes`,** a limit for a single statement, was not tried either.
