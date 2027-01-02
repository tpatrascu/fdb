# Results: Five Estimates of the Planner That Are Still Wrong

For [statistics_estimates_plan.md](statistics_estimates_plan.md).

## Phase 1: `plan-bench` shows the errors

`plan-bench` with 100,000 orders on 2027-01-02, one turn, medians in milliseconds. The code of the database is that of `07f7992`. The virtual machine has 16 processors and an ext4 disk.

| Query | Rows, expected and real | Chosen | Best | Ratio | For |
| --- | --- | --- | --- | --- | --- |
| The newest 0.3 % of the events with their sessions | 275 and about 900 | 2.9 | 1.9 | 1.5 | ST-15 |
| The newest 3 % | 275 and about 9,000 | 22.0 | 2.8 | **7.8** | ST-15 |
| The newest 12 % | 275 and about 36,000 | 64.9 | 2.7 | **24** | ST-15 |
| The newest 3 % from `$1` on | 275 and about 9,000 | 20.6 | 2.8 | **7.4** | ST-15 |
| 3,000 tasks from `$1` on, joined to themselves | 73 and about 3,400 | 7.1 | 4.9 | 1.4 | ST-15 |
| 40,000 numbers with their events | 100 and 40,000 | 91.0 | 2.8 | **33** | ST-16 |
| Sessions with their number of events | 1,104 and 75,000 | 161 | 9.4 | **17** | ST-17 |
| Customers with a view that nobody needs | | 5.2 | 0.26 | **20** | ST-18 |
| The key of a view, each once | | 8.6 | 4.6 | 1.9 | ST-18 |
| Customers of a rare country, a view and their items | | 13.6 | 9.8 | 1.4 | ST-18 |

For the first seven, "best" is the fastest of the forced methods. For the last three, it is the version by hand.

**The size after opening** (ST-19), as the planner sees it:

| Table | Estimated | Real |
| --- | --- | --- |
| `customers` | 9,396 | 20,000 |
| `products` | 1,518 | 2,000 |
| `orders` | 62,169 | 100,000 |
| `items` | 281,450 | 300,000 |
| `lists` | 3,795 | 5,000 |
| `tasks` | 74,880 | 100,000 |
| `events` | 281,285 | 300,000 |
| `sessions` | 193,617 | 300,000 |

**All 45 queries of the first table** take 1.56 times as long as the best plan on average. The 38 that were there before take 1.16 times as long, and the 7 others 7.8 times.

### The forced columns were not forced

The suspicion of the plan was right. If the parameters match far more or fewer rows than usual, the first execution plans again, and by then the method was set back. All four columns then showed the plan that the planner chooses, with a ratio of 1.00. Now each method is also set for the first execution:

| Query | Chosen | Hash join | Look up left | Look up right | Ratio before | Now |
| --- | --- | --- | --- | --- | --- | --- |
| 20 items of a large customer | 1.4 | 1.4 | 0.48 | 11.6 | 1.00 | **2.95** |
| Items of a large customer | 2.8 | 2.6 | 7.5 | 747 | 1.01 | 1.07 |
| Orders `$1` of a rare country `$2` | 0.57 | 1.5 | 0.53 | 225 | 1.00 | 1.07 |

- **"20 items of a large customer" is a slow plan that nobody saw.** None of ST-15 to ST-19 is about it, and its cause was not examined. The same is true for "orders of a large customer" with 2.5 times.
- **The average of 1.11 in the [spec](../specs/statistics.md#34-estimates-that-are-still-wrong)** was a little too good for that reason.

### Different from the plan

- **The events are joined with `sessions`, not with the customers,** and that table has 300,000 rows instead of 75,000. Three of four sessions have no event. With the smaller tables, the planner chose the right plan in spite of its wrong estimate, because it expected both plans to cost about the same: 1,268 for looking up 275 customers, and 1,463 for the hash join.
- **The newest 3 % with a parameter** is in the first table as well. By hand, with `s.id + 0` as the key, the hash join took 8.1 ms instead of 2.9.
- **The query with `spent`** also joins the items. Without them, the ratio was 0.99, because reading the view takes most of the time.
- **`--explain`** prints the plans for the given parameters, if an execution made some.
- **The benchmark needs more disk,** up to 679 MiB. It announced 390 and announces 781 now. The whole run took 93 seconds.

### Checks

2,293 tests without a failure, Clippy with and without tests, and `cargo fmt`. Only `plan-bench` has changed, and no code of the database.
