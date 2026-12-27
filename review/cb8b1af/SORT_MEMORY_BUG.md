# A sort with little memory and many workers can run out of memory

| | |
| --- | --- |
| **Severity** | Medium: a correct query fails with an error, now and then. No wrong results, and no data is lost |
| **Found** | 2026-12-27 through `nobody_else_can_use_the_files_of_a_new_database` in [`file_mode_tests.rs`](../../tests/file_mode_tests.rs), which failed once in the full test suite at `1b7c30a` |
| **Status** | Fixed on 2026-12-27, see [Fix](#fix). Reproduced at `cb8b1af`, to which all line numbers refer |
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

## Fix

**The workspace is now large enough to write a whole batch, and is full again afterwards.** All of it is in [`flush.rs`](../../crates/fdb-query/src/exec/pipeline/sort/flush.rs):

- **Larger blocks.** This was the larger part of the problem, and is not in the description above. A run consists of blocks, and each has an entry in the index. If nothing was free, each block had only one row. Now the size of a block also depends on the workspace. For 1,024 rows as above, writing them without other memory took 179 KB before and 25 KB with this change alone.
- **A larger workspace.** `sort_flush_headroom` calculates what a whole batch needs, not only one row. For 1,024 rows as above that is 63 KB. All workers of a sort share one workspace.
- **A batch pays for its runs.** When a batch was written, its own memory fills up the workspace before anybody else can take it. If several batches were joined first, the memory of the originals is kept until they are written.

This is different from what this report recommended at first, which was to ask the other workers to release memory. They would have to write their rows with the same workspace, which is then used up.

### Tests

Two new tests in [`sort/tests.rs`](../../crates/fdb-query/src/exec/pipeline/sort/tests.rs) take all other memory away at the worst moment, so they do not need luck:

- `a_flush_needs_nothing_but_its_workspace`: six kinds of rows, from 1 to 4,096 of them.
- `staged_batches_that_were_joined_are_written_without_other_memory`

Each of the changes above was removed once in a copy, and at least one of the tests failed.

An older test expected eight cases to fail because the workspace was used up. They now succeed, and the test checks their results.

With 16 workers and 4 MiB, **0 of 1,050 sorts failed** in a release build with the fix. At the rate from above, about 12 would have.

### Speed

Release builds without LTO, one after the other, medians of two rounds each:

| Workers | Limit | Rows | Before | After |
| --- | --- | --- | --- | --- |
| 16 | 4 MiB | 60,000 | 113 and 111 ms | 113 and 108 ms |
| 4 | 4 MiB | 60,000 | 93 and 97 ms | 97 and 97 ms |
| 16 | 8 MiB | 200,000 | 349 and 341 ms | 357 and 355 ms |
| 16 | 64 MiB | 600,000 | 698 and 704 ms | 707 and 706 ms |

### What can still fail

- **Very little memory.** The workspace is at most an eighth of the limit, or enough for one row if that is more. If a batch needs more than that, a sort can still fail while others hold the rest.
- **Merging the runs** at the end needs memory too. If another query holds all of it at that time, the sort fails, as before. The workers of the sort itself have released theirs by then.

## Reproduce

[`small_sort.rs`](small_sort.rs) uses only the public API:

```sh
cp review/cb8b1af/small_sort.rs tests/
TMPDIR=/var/tmp cargo test --locked --test small_sort -- --nocapture --test-threads=3
rm tests/small_sort.rs
```

It takes about a minute. At `cb8b1af`, `sixteen_workers` fails, but can also pass by chance.

## Not checked

- **`ORDER BY` with `LIMIT` and window functions** use the same workspace, so the fix applies to them as well. They were not tried.
- **`statement_memory_limit_bytes`,** a limit for a single statement, was not tried either.
