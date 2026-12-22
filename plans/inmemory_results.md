# In-Memory Views: Measurements

Run on 2026-12-22 with `view-cdc-bench memory` (release build), on a laptop with an i7-1165G7 (4 cores, 8 threads) and a local ext4 disk. One writer, `sync_on_commit = false`, 10 changed rows per commit. With WAL syncs the cost of the disk would hide the cost of the views. The numbers are medians of three rounds. They show proportions, not guarantees.

- **sums:** `SELECT k, SUM(v) ... GROUP BY k` with 1,000 groups
- **many sums:** the same with 100,000 groups of one row
- **copy:** `SELECT _k, k, v FROM t` with 100,000 rows

## In memory against durable

| view | rows | storage | mode | commits/s | p50 µs | p99 µs | max ms | applied after ms | WAL MiB | CDC MiB | state MiB | peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| sums | 1000 | no view |  | 25101 | 4.6 | 24.1 | 0.4 | 0.0 | 33.0 | 0.0 | 0.0 | 0.0 |
| sums | 1000 | durable | sync | 987 | 1002.6 | 2154.7 | 9.3 | 0.0 | 39.9 | 6.8 | 0.0 | 0.0 |
| sums | 1000 | durable | async | 16277 | 15.4 | 33.1 | 5.9 | 803.5 | 39.9 | 6.8 | 0.0 | 0.0 |
| sums | 1000 | in memory | sync | 7593 | 88.6 | 221.6 | 0.5 | 0.0 | 33.0 | 0.0 | 0.3 | 0.7 |
| sums | 1000 | in memory | async | 17118 | 15.2 | 41.8 | 3.7 | 51.6 | 39.9 | 6.8 | 0.4 | 1.2 |
| many sums | 100000 | no view |  | 23588 | 4.1 | 29.6 | 0.1 | 0.0 | 30.1 | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | durable | sync | 557 | 1601.9 | 3248.2 | 89.4 | 0.0 | 37.0 | 6.8 | 0.0 | 0.0 |
| many sums | 100000 | durable | async | 18950 | 11.6 | 42.6 | 3.6 | 2256.6 | 37.0 | 6.8 | 0.0 | 0.0 |
| many sums | 100000 | in memory | sync | 4817 | 124.2 | 389.2 | 19.6 | 0.0 | 30.1 | 0.0 | 35.0 | 65.9 |
| many sums | 100000 | in memory | async | 19928 | 10.7 | 37.8 | 10.1 | 410.7 | 37.0 | 6.8 | 33.0 | 66.5 |
| copy | 100000 | no view |  | 23530 | 4.6 | 29.5 | 0.1 | 0.0 | 30.1 | 0.0 | 0.0 | 0.0 |
| copy | 100000 | durable | sync | 9735 | 21.5 | 556.0 | 36.7 | 0.0 | 37.0 | 6.8 | 0.0 | 0.0 |
| copy | 100000 | durable | async | 20162 | 11.0 | 40.4 | 3.3 | 7.6 | 37.0 | 6.8 | 0.0 | 0.0 |
| copy | 100000 | in memory | sync | 15240 | 14.6 | 114.2 | 6.5 | 0.0 | 30.1 | 0.0 | 8.5 | 17.9 |
| copy | 100000 | in memory | async | 13865 | 18.8 | 47.1 | 4.3 | 0.0 | 37.0 | 6.8 | 6.7 | 18.0 |

- **`SYNC` commits are 1.6 to 9 times faster** than with a durable view, and p99 is 5 to 10 times lower.
- **A `SYNC` in-memory view adds no I/O.** WAL and CDC bytes equal those of the run without a view. The durable view adds 6.8 MiB to each.
- **`ASYNC` gains little for the writer**, because the CDC log is written either way. The view catches up 5 to 15 times faster when it aggregates. Differences between the `ASYNC` rates are within the variation between runs: for the copy, an earlier run had the order reversed.
- **The longest commit** with 100,000 groups took 20 ms. That is a full merge of the state inside one commit. With the durable view it was 89 ms.

## Which limit is enough

`REFRESH SYNC`, 5,000 commits. Rows that repeat a result are left out.

| view | rows | limit MiB | result | state MiB | peak MiB | max ms |
| --- | --- | --- | --- | --- | --- | --- |
| sums | 1000 | 1 | enough | 0.3 | 0.7 | 0.3 |
| many sums | 100000 | 1 | not created | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | 8 | not created | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | 16 | not created | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | 32 | not created | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | 48 | evicted | 0.0 | 0.0 | 0.0 |
| many sums | 100000 | 64 | enough | 27.5 | 63.8 | 16.3 |
| many sums | 100000 | 128 | enough | 27.6 | 65.9 | 15.0 |
| copy | 100000 | 1 | not created | 0.0 | 0.0 | 0.0 |
| copy | 100000 | 8 | not created | 0.0 | 0.0 | 0.0 |
| copy | 100000 | 16 | enough | 10.9 | 15.2 | 11.4 |
| copy | 100000 | 32 | enough | 6.7 | 17.9 | 7.6 |
| copy | 100000 | 48 | enough | 6.7 | 17.9 | 7.0 |
| copy | 100000 | 64 | enough | 6.7 | 17.9 | 6.8 |
| copy | 100000 | 128 | enough | 6.7 | 17.9 | 6.5 |

## Conclusions

| Setting | Value | Reason |
| :--- | :--- | :--- |
| `RAM_FULL_MERGE_RATIO` | 0.5, kept | Peak memory is about 2 to 3 times the state. Other ratios were not measured |
| `RAM_MAX_RUNS` | 32, kept | Not measured separately |
| Sizing rule, 2.5 times the live state plus the largest change | Plausible | The smallest limits tried that worked were about 2.4 times the state, and the next smaller ones failed. The steps are coarse |
| `in_memory_view_default_limit_bytes` | 64 MiB, kept | Enough for about 100,000 groups of a simple sum. **That is close to the edge:** 48 MiB was not enough. Larger aggregates need an explicit `limit_bytes` |
| `in_memory_view_budget_bytes` | 256 MiB, kept | Four views with the default limit. A choice, not a measurement |

An aggregate needs much more memory than its rows suggest: about 290 bytes of state per group here, against about 70 bytes per row for a copy. It keeps its inputs, its groups and its output.
