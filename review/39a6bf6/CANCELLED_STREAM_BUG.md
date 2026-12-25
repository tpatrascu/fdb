# A cancelled stream can end without an error

**Status:** Fixed on 2026-12-25, see [Fix](#fix). Found on 2026-12-25, line numbers refer to `39a6bf6`.

## Summary

If the token of a session is cancelled while a stream computes a batch, the stream often ends with
`None` instead of `Error::Cancelled`. The caller then takes a part of the result for all of it.

| ID | Severity | Cause | Location |
| --- | --- | --- | --- |
| C-01 | High: rows are missing without an error | `next_batch_inner` looks at the token of the session only before the work, not after it | `src/sql/executor.rs:344` |

This contradicts the documentation of `SqlBatchStream::next_batch` and
[`docs/RUST_API.md`](../../docs/RUST_API.md#cancel-a-statement): "A stream returns
`Some(Err(Error::Cancelled))` once, then `None`."

- **Affected:** streams of a session with `set_cancel_token`, for example to limit the time of a
  query.
- **Not affected:** a stream that is cancelled with its own token. It ends with `None` on purpose.
- **Probably not affected:** `SqlSession::execute`. It never returned a partial result in 200
  attempts with five queries.

## How to see it

Cancel from another thread while the stream runs, and read it to the end:

```rust
let token = CancelToken::new();
session.set_cancel_token(Some(token.clone()));
std::thread::spawn(move || {
    std::thread::sleep(Duration::from_millis(5));
    token.cancel();
});
let mut rows = 0;
for batch in session.execute_stream("SELECT id FROM t")? {
    rows += batch?.num_rows();
}
// Often gets here, with fewer rows than the table has.
```

60 attempts each, cancelled after 0.5 to 18.2 ms, on a table with 60,000 rows. In all of them the
token was cancelled before the stream ended:

| Query | `worker_threads` | `Cancelled` | Ended without an error |
| --- | --- | --- | --- |
| `SELECT id FROM t` | 1 | 18 | **42, all with rows missing** |
| | 4 | 10 | **50, all with rows missing** |
| `SELECT id FROM t WHERE id IN (1, 59999) OR title LIKE '%y%y%y%'` | 1 | 60 | 0 |
| | 4 | 58 | **2, both with rows missing** |
| `SELECT * FROM generate_series(1, 1000000000000) AS g (n) WHERE n < 0` | 1 | 11 | **49** |
| | 4 | 26 | **34** |
| `SELECT id FROM t WHERE title LIKE '%y%y%y%'` | 1 and 4 | 120 | 0 |
| `SELECT id FROM t ORDER BY title` | 1 and 4 | 120 | 0 |

The numbers depend on the moment and on the load of the computer. In an earlier run with other
moments, the query with `LIKE '%y%y%y%'` and `id IN` also returned 1 of its 2 rows with one worker.

## Cause

1. `next_batch_inner` checks `is_cancelled_by_session()` and then calls `iter.next_batch(&ctx)`.
2. The token is cancelled during that call. Some places report this as `Err(Cancelled)`, others
   just stop with `Ok(None)`: `StageStepperState::step` in `src/exec/pipeline/scheduler/mod.rs`,
   and the sources in `src/exec/pipeline/scan.rs`, such as line 384.
3. `Ok(None) => self.finish(None)` treats that as the normal end. The stream is then `Done`, so the
   check at the beginning of the next call does not report it either.

Whether the error appears therefore depends on which place notices the token first.

The existing test, `a_stream_ends_with_its_own_token_and_fails_with_that_of_the_session` in
`tests/cancel_tests.rs`, only cancels between two batches. There the first check finds it.

## Fix

The fix is not the one [proposed below](#proposed-fix), but in `PipelineBatchIter::next_batch`, which
produces the batches. It now returns `Err(Cancelled)` if the work ends without a batch after a cancel.
`None` therefore always means that all rows were read. This also fixed two faults that were not known
when this report was written:

| Fault | Before the fix |
| --- | --- |
| `CREATE TEMP TABLE ... AS` in a transaction reads its query with the same iterator. When cancelled, it could report success and keep a table with rows missing. Outside of a transaction, the commit noticed the token | An endless query, cancelled within 5 ms, reported success |
| A stream whose own token was cancelled during a batch could end with `Error::Cancelled` instead of `None` | 37 of 40 attempts with a join, 1 of 40 with `generate_series` |

For the second one, `SqlBatchStream` now turns the error into `None` if only its own token was
cancelled.

`tests/cancel_tests.rs` has three new tests. Without the fix all of them fail, the second one in 10 of
10 runs. With it, they passed in 20 of 20.

- `a_stream_cancelled_during_a_batch_ends_like_one_cancelled_before_it`
- `a_cancelled_stream_never_ends_as_if_it_were_complete`
- `a_cancelled_temporary_table_is_not_created_with_a_part_of_its_rows`

Three unit tests in `src/exec/pipeline/scheduler/tests.rs` expected `None` from the iterator after a
cancel. They now expect the error, and still check that everything is released.

## Proposed fix

Look at the token again when the work ends without a batch:

```rust
Ok(None) if self.cancelled.is_cancelled_by_session() => {
    self.finish(Some(Error::Cancelled))
}
Ok(None) => self.finish(None),
```

- **It covers every source and operator,** because all of them end here. They can keep stopping with
  `Ok(None)`, which a stream with its own token needs.
- **A stream that is cancelled just as it reaches its real end** then also fails, although no row is
  missing. The caller cannot tell these cases apart, so the error is the safe answer. It already is
  one today if the token is cancelled before the last call.

I tried this in a copy. In the same 600 attempts, no cancelled stream ended without an error: 548
got `Cancelled`, and 52 were complete before their token was cancelled. `cancel_tests`, `sql_tests`
and `vectorized_exec_tests` passed. The other tests were not run.

## Tests to add

In `tests/cancel_tests.rs`:

- **Cancel during a batch.** The endless `generate_series` above returns no row, so its first call
  runs until it is cancelled. Cancel it from another thread after a few milliseconds and expect
  `Some(Err(Error::Cancelled))`, then `None`. Repeat it about 20 times with one and four workers,
  because a single attempt can pass without the fix.
- **Never a partial result.** Read `SELECT id FROM t` to the end with many different moments of
  cancelling. If it ends without an error, all rows must be there.
- **The token of the stream itself,** cancelled during a batch, still ends it with `None`.

## How this was checked

With a debug build of `39a6bf6` in a temporary copy that has been deleted. FRT found the problem: its
store limits the time of queries with this token. It now checks the token itself after every batch,
so it does not depend on the fix.
