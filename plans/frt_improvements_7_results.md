# FRT Improvements 7 Results

What came out of the [plan](frt_improvements_7_plan.md) for the [spec](../specs/frt_improvements_7.md).

All numbers are from one computer with 16 threads, 44 GiB of memory and an ext4 file system on NVMe. They were measured with a release build without link-time optimization, before and after each change alike. A sync of the disk alone takes 3.1 to 3.4 ms there, and 10 to 12.5 ms for the slowest percent.

## P0: Before any change

**`ingest-bench apply pages=256`**, ms to apply 10,000 rows, three runs:

| Index | Update | Delete | Insert |
| --- | --- | --- | --- |
| Primary key | 463, 455, 443 | 309, 318, 300 | 468, 481, 449 |
| Not unique | 578, 597, 614 | 574, 591, 571 | 196, 215, 204 |
| None | 529, 530, 512 | 299, 319, 293 | 62, 58, 58 |

**`live-view-bench index rows=10000000 rounds=3`**, while an app changes 50 rows per second:

| Work | Took ms | p50 commit ms | p99 commit ms | Longest commit ms | Commits above 100 ms |
| --- | --- | --- | --- | --- | --- |
| `CREATE INDEX`, random keys | 68,631, 68,973, 68,949 | 6.24, 6.36, 6.34 | 18.79, 22.56, 28.90 | 344, 499, 450 | 13, 8, 4 |
| `CHECKPOINT` after it | 704, 689, 676 | 4.18, 3.74, 3.88 | 12.01, 4.21, 10.80 | 573, 573, 536 | 1, 1, 1 |

Each build evicted 1,188 MiB of changed pages, and wrote 1,282 MiB to `data.pax`.

**`live-view-bench open rows=10000000`**, views of 100 rows, with 100,000 lists:

| Query | Median ms | p99 ms | KiB of memory |
| --- | --- | --- | --- |
| Total | 22.54 | 44.37 | 4 |
| `DISTINCT` | 19.73 | 38.40 | 3 |
| `LIMIT` | 18.85 | 37.54 | 11 |
| Join, filters repeated | 20.18 | 35.12 | 25 |
| Join | 223.97 | 240.23 | 9,096 |

| Another app | Views per second | Commits | Median commit ms | p99 commit ms |
| --- | --- | --- | --- | --- |
| Does nothing | 0 | 2,113 | 3.46 | 12.51 |
| Opens views | 37 | 934 | 9.98 | 32.12 |
