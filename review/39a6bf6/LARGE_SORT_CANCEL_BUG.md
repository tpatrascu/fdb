# A large sort notices too late that it is cancelled

**Status:** Open. Found on 2026-12-25, line numbers refer to `39a6bf6`.

## Summary

A cancelled `ORDER BY` first finishes sorting all rows that it holds in memory. The more memory the
statement may use, the longer that takes: up to 0.3 s with 64 MiB and 1.5 s with 256 MiB. The default
is 512 MiB, which I did not measure.

| ID | Severity | Cause | Location |
| --- | --- | --- | --- |
| C-02 | Medium: late, but the result is correct | The sort of the standard library cannot be stopped | `src/exec/pipeline/sort/flush.rs:58`, `src/exec/pipeline/sort/mod.rs:149` |
| C-03 | Low, only noticeable with much memory | Encoding the sort keys and freeing them does not look at the token either | `flush.rs:54` and the end of `flush_sorted_run` |

[`docs/RUST_API.md`](../../docs/RUST_API.md#cancel-a-statement) says that a statement notices the
token within a few milliseconds, and lists the exceptions. Sorting is not one of them. The limit in
`tests/cancel_tests.rs` is 50 ms.

- **Affected:** `ORDER BY`, and window functions with `OVER (ORDER BY ...)`.
- **Who notices:** a host that limits the time of queries. FRT allows an app 2 s per query, and a
  sort can exceed that while it occupies a thread.

## Measurements

A release build without LTO, on an idle computer. Each row stands for 16 attempts that were
cancelled after 0.1 to 0.94 s. "Late" is the time from the cancel until the call returned.

```sql
SELECT n FROM generate_series(1, 1000000000) AS s (n) ORDER BY n * 7919 % 1000003;
```

| Query | `statement_memory_limit_bytes` | `worker_threads` | Late, median | Late, longest | Over 50 ms |
| --- | --- | --- | --- | --- | --- |
| `ORDER BY` | 8 MiB | 1 | 13 ms | 31 ms | 0 |
| | 64 MiB | 1 | 116 ms | **315 ms** | 10 |
| | 64 MiB | 4 | 16 ms | **188 ms** | 6 |
| | 256 MiB | 1 | 1.2 s | **1.5 s** | 13 |
| `row_number() OVER (ORDER BY ...)` | 8 MiB | 1 | 9 ms | 18 ms | 0 |
| | 64 MiB | 1 | 115 ms | **241 ms** | 11 |
| | 64 MiB | 4 | 71 ms | **184 ms** | 8 |
| | 256 MiB | 1 | 1.3 s | **1.7 s** | 15 |

What still ran after the cancel, longest case of `ORDER BY` with one worker:

| Step | 8 MiB | 64 MiB | 256 MiB |
| --- | --- | --- | --- |
| Sorting | 19 ms | **289 ms** | **1.5 s** |
| Encoding the keys | 6 ms | 5 ms | 54 ms |
| Freeing the keys | 4 ms | 23 ms | 68 ms |
| Rows in a run | 126,976 | 1,044,480 | 2,795,520 |

`a_cancelled_statement_ends_within_50_ms` does not find this, because it sorts only 20,000 rows.

## Cause

`flush_sorted_run` checks the token before and after sorting a run, but `indices.sort_by(...)` in
between runs to its end. A run is as large as the memory allows. `sort_batch_indices` does the same
for sorts that fit into memory.

## Proposed fix

**C-02.** fdb already has a sort that can be stopped, `stop::sort`. So far only
`src/exec/spill/spine/stager.rs` uses it. It needs an order without equal items, so the row number
decides between equal keys. This also keeps the sort stable:

```rust
let bytes = row_keys.iter().map(|key| key.len()).sum();
stop::sort(&mut indices, bytes, |&a, &b| {
    row_keys[a as usize].cmp(&row_keys[b as usize]).then(a.cmp(&b))
})?;
```

I tried this in both places. The remaining delay comes from C-03:

| Query | Memory | Workers | Late, longest | Over 50 ms |
| --- | --- | --- | --- | --- |
| `ORDER BY` | 8 MiB | 1 | 10 ms | 0 of 16 |
| | 64 MiB | 1 | 29 ms | 0 of 16 |
| | 64 MiB | 4 | 15 ms | 0 of 16 |
| | 256 MiB | 1 | 164 ms | 15 of 16 |
| `row_number() OVER (ORDER BY ...)` | 8 MiB | 1 | 10 ms | 0 of 16 |
| | 64 MiB | 1 | 61 ms | 1 of 16 |
| | 64 MiB | 4 | 55 ms | 1 of 16 |
| | 256 MiB | 1 | 203 ms | 15 of 16 |

**It makes some sorts slower.** The whole query with one worker and a token, median of 5 runs. The
order of the rows was the same (every 997th row compared):

| Memory | Rows | `ORDER BY` | Today | With `stop::sort` |
| --- | --- | --- | --- | --- |
| 64 MiB | 1,000,000 | `n * 7919 % 1000003` | 578 ms | 522 ms |
| 64 MiB | 1,000,000 | `n % 10` | 393 ms | **570 ms** |
| 512 MiB | 2,000,000 | `n * 7919 % 1000003` | 913 ms | 805 ms |
| 512 MiB | 2,000,000 | `n` | 216 ms | **281 ms** |

The standard sort is probably faster there because it recognizes parts that are already in order.
`stop::sort` could do something similar: not merge two parts if the last item of the first one is
already smaller than the first item of the second one. I have not tried this.

**C-03.** Call `stop::check` every few thousand rows while the keys are encoded. The keys are one
`Vec<u8>` per row, which makes freeing them slow. Smaller runs or one buffer for all keys would
solve that, but they are larger changes. Until then, the table of exceptions in `docs/RUST_API.md`
should name sorts and their memory.

**Not checked:** other sorts of the standard library that also know no token, such as
`window/ram_eval.rs:146`, `agg/acc.rs:1142` and `agg/acc.rs:1380` in `src/exec/pipeline/`.

## Tests to add

- **Time:** the query above and the window function with 64 MiB in
  `a_cancelled_statement_ends_within_50_ms`, cancelled at different moments. Twenty thousand rows are
  not enough, a run should have about a million.
- **Order:** the rows of a sort with many equal keys in the same order with and without a token.
- **Speed:** sorts of random, ordered and mostly equal keys before and after the fix.

## How this was checked

In a temporary copy of `39a6bf6` that has been deleted. It measured the time of every step and could
switch the fix on and off. With the fix for C-02, the unit tests of sorting, window functions and
`stop`, and `spill_tests`, `cancel_tests` and `vectorized_exec_tests` passed. The other tests were
not run, and neither was the ignored test of the 50 ms.
