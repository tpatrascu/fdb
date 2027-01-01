# What became of the review findings since 2026-12-27

This covers all 111 findings of the reports on commits from 2026-12-27 to 2027-01-01. Each was checked against the code first. The work is on branch `review-fixes`, from `718c51b` on. Older reports were not looked at again, except for those [at the end](#afterwards-reports-on-commits-from-december-2-to-4).

| | Critical | High | Medium | Low |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 3 | 7 | 43 | 47 |
| Fixed in part | 0 | 0 | 1 | 1 |
| Fixed earlier | 1 | 2 | 1 | 0 |
| Already gone | 0 | 0 | 0 | 2 |
| Not confirmed | 0 | 0 | 0 | 1 |
| Not changed | 0 | 0 | 0 | 1 |
| Open | 0 | 0 | 0 | 1 |

"Fixed earlier" means by a commit before this work. While fixing F-003 of `59c2519`, a new check in `pax-inspect verify` showed one more defect: a failed `VACUUM` on a full disk lost pages. Commit `2e00933` fixes it.

## Checks

On `f42999d`: formatting, lint with and without `--all-targets`, and all 2,269 tests passed, and so did the 39 concurrency tests in release mode. 14 tests are ignored by default and were not run.

The 18 commits from `4dfb228` to `f42999d` were each built with their tests. Most new tests were also run once without their fix, and failed. Not shown by such a test are F-001 of `28c71d4` (joins give up their blocks when memory is short) and F-006 of `aef006d` (estimates are found by a hash).

## What remains

- The open points in the table below.
- If the system stops before the record about freed pages is synced, those pages can stay unused. `pax-inspect verify` reports them.
- On a full disk, giving up a failed `CREATE` can still lose single pages (`abandon_staged_pages` in `src/db/catalog.rs`).
- A database that is already in the state of F-001 of `2d89378` still does not open. The fix only keeps databases from getting there.
- A stored view whose circuit reads *more* tables in a later version than its catalog entry lists is still refused when the database is opened.
- Native functions miss several goals of M5, see [the results](../plans/native_udfs_results.md#the-goals-of-m5-one-by-one).

## All findings

| Review | Finding | Severity | State | Commit or reason |
| --- | --- | --- | --- | --- |
| [`24d26c0`](24d26c0/AUDIT_REPORT.md) | F-001: Any tie at the cut drops the fast result and reads the table a second time, slowly | Medium | Fixed | `db7b264` |
| [`24d26c0`](24d26c0/AUDIT_REPORT.md) | F-002: The refill in three steps is tested with one insert and one checkpoint only | Medium | Fixed | `6f1062f` |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-001: After a `LIMIT` view was filled again during opening, the database does not open anymore if a subscription had read everything | Critical | Fixed | `d6b7380` |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-002: A refill keeps as many rows in memory as the commit deletes, so a large `DELETE` or `UPDATE` fails | High | Fixed | `e928d49` |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-003: Recovery fills `ASYNC` views again without need, and expires outputs that are complete | Medium | Fixed | `4825610` |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-004: A commit that does not concern the view can read its whole window again | Medium | Fixed | `d023aeb` |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-005: Tests that P1 asks for are missing, among them the one for a wrong timestamp | Medium | Fixed in part | `b6c3b59`, `f42999d`. Open: a test that a commit which evicts other views reads the table once, see F-006 |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-006: A refill that runs out of memory reads the table again at each attempt | Low | Open | At most 9 reads, and only if the memory of all views is used up. To avoid them, the collector would have to know beforehand how much it needs |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-007: The new entry for commits does not check that the circuit was filled | Low | Fixed | `94132bc` |
| [`2d89378`](2d89378/AUDIT_REPORT.md) | F-008: A checkpoint with an inconsistent `LIMIT` state does not name the view | Low | Fixed | `5e4aedf` |
| [`5357501`](5357501/AUDIT_REPORT.md) | F-001: `pax-inspect verify` reports corruption for an index that is partly freed | Medium | Fixed | `e585ead` |
| [`5357501`](5357501/AUDIT_REPORT.md) | F-002: A disk that is full for a moment loses the clean-up until the database is opened again | Low | Fixed | `de38848` |
| [`59c2519`](59c2519/AUDIT_REPORT.md) | F-001: A long value that fails on a full disk still loses pages | Medium | Fixed | `d45c230` |
| [`59c2519`](59c2519/AUDIT_REPORT.md) | F-002: Two moments in a checkpoint lose the pages that were given back | Low | Fixed | `d0bd111` |
| [`59c2519`](59c2519/AUDIT_REPORT.md) | F-003: The tests cannot see lost pages of tables and long values | Low | Fixed | `2e00933`, `458a6a7` |
| [`a448bbf`](a448bbf/AUDIT_REPORT.md) | F-001: A query loses rows if a union has one branch for `NaN` and one for `-NaN` | Medium | Fixed earlier | `d20b9b8` |
| [`ce6de1f`](ce6de1f/AUDIT_REPORT.md) | F-001: The binder still takes `0.0` and `-0.0` for the same, and `NaN` for different from itself | Medium | Fixed | `e611354` |
| [`d44e98d`](d44e98d/AUDIT_REPORT.md) | F-001: A `committed_head` near the maximum is accepted | Low | Fixed | `966cb0b` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-001: The early wake-up makes all later ones do nothing, also in the next commit | Medium | Fixed | `9cf04bf` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-002: With functions enabled, a commit looks at all views, wakes workers of views that it does not concern, and keeps them from ending | Medium | Fixed | `24c0be5` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-003: The summary for M5 leaves out results that missed their goal | Medium | Fixed | `41dba34` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-004: The benchmark compares two different spans of time for commits after a pause | Medium | Fixed | `54c555a` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-005: Nothing tests a failure while a wake-up is pending, which is the normal path of a commit with functions | Medium | Fixed | `9cf04bf` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-006: The host polls twice, so for up to 20 instead of 10 µs | Low | Fixed | `9cf04bf` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-007: The result of a dense batch of numbers is no longer reserved in the memory manager | Low | Fixed | `41dba34` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-008: A worker that dies within 10 ms of its last answer makes the next query fail | Low | Fixed | `9d1cf28` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-009: "p99" is the largest of 21 averages, the time of the host counts one thread, and the throughput includes starting workers | Low | Fixed | `54c555a` |
| [`d457bd4`](d457bd4/AUDIT_REPORT.md) | F-010: `docs/RUST_API.md` gives a wrong return type for `create_function` | Low | Fixed | `41dba34` |
| [`e588fe8`](e588fe8/AUDIT_REPORT.md) | F-001: An older floor in memory is ignored when recording goes from all tables to some | Low | Fixed | `4f0beb7` |
| [`0839285`](0839285/AUDIT_REPORT.md) | F-001: A second index with the same first column cancels the distinct values of the index | High | Fixed earlier | `f9ba680` |
| [`0839285`](0839285/AUDIT_REPORT.md) | F-002: A failed check forgets a delayed edition | Low | Fixed | `01afd56` |
| [`0839285`](0839285/AUDIT_REPORT.md) | F-003: No test covers more than one index per column, or a table that changes while it is sampled | Medium | Fixed | `8970af6` |
| [`0839285`](0839285/AUDIT_REPORT.md) | F-004: An empty sample is taken again for every plan, also if the table has many pages | Low | Fixed | `444abc9` |
| [`0839285`](0839285/AUDIT_REPORT.md) | F-005: The lock order does not name the new locks | Low | Fixed | `8970af6` |
| [`1616498`](1616498/AUDIT_REPORT.md) | F-001: The box for the tests with `EXPLAIN` is checked, but none asserts the method that is chosen with `LIMIT` | Low | Fixed | `94132bc` |
| [`66293ec`](66293ec/AUDIT_REPORT.md) | F-001: `UPDATE` and `DELETE` scan the table for filters for which a query uses the index | Medium | Fixed | `043d867` |
| [`66293ec`](66293ec/AUDIT_REPORT.md) | F-002: The check that kept `_row_id` out of the candidates is gone | Low | Fixed | `043d867` |
| [`66293ec`](66293ec/AUDIT_REPORT.md) | F-003: The new test has no filter for which the two sides could differ | Low | Fixed | `043d867` |
| [`ac497c7`](ac497c7/AUDIT_REPORT.md) | F-001: The planner panics for two recursive tables that use each other | Critical | Fixed earlier | `eef2238` |
| [`ac497c7`](ac497c7/AUDIT_REPORT.md) | F-002: A `LIMIT` above a materialized subquery favours lookups for all of its rows | Medium | Fixed | `e12b6b2` |
| [`ac497c7`](ac497c7/AUDIT_REPORT.md) | F-003: A `LIMIT` above an anti join or a filter favours lookups although no row may pass | Medium | Fixed | `e12b6b2` |
| [`ac497c7`](ac497c7/AUDIT_REPORT.md) | F-004: A hash join builds the larger side although the phase knows better | Low | Already gone | Gone since `aef006d`: the share of a filter now comes from sampled rows |
| [`ac497c7`](ac497c7/AUDIT_REPORT.md) | F-005: Neither F-001 nor F-002 and F-003 can be noticed by the tests | Medium | Fixed | `e12b6b2` |
| [`cb1d3d4`](cb1d3d4/AUDIT_REPORT.md) | F-001: Joins over a complete unique key can be estimated far too small | Medium | Fixed | `c95a7c0` |
| [`e6e4a40`](e6e4a40/AUDIT_REPORT.md) | F-001: Errors that only a forced method gives are dropped | Medium | Fixed | `2a8d5b1` |
| [`e6e4a40`](e6e4a40/AUDIT_REPORT.md) | F-002: The benchmark would report a method that loses rows as the best plan | Low | Fixed | `7ea66b7` |
| [`f4abab1`](f4abab1/AUDIT_REPORT.md) | F-001: `CREATE TABLE ... AS` and `SELECT ... INTO` start again after they have created their table, and can report success with an empty one | Critical | Fixed | `d0a677b` |
| [`f4abab1`](f4abab1/AUDIT_REPORT.md) | F-002: `UPDATE` and `DELETE` through a view, or in a trigger, never use a new index if the table had none before | Medium | Fixed | `846f387` |
| [`f4abab1`](f4abab1/AUDIT_REPORT.md) | F-003: An old transaction plans a statement again at each execution after a new index | Medium | Fixed | `f55bdc8` |
| [`f4abab1`](f4abab1/AUDIT_REPORT.md) | F-004: No test reaches the comparison of the meaning, or a planning that fails | Medium | Fixed | `65d6a60` |
| [`0ed7e3b`](0ed7e3b/AUDIT_REPORT.md) | F-001: A plan for one value is reused although another parameter makes it wrong | Medium | Fixed | `996990f` |
| [`0ed7e3b`](0ed7e3b/AUDIT_REPORT.md) | F-002: A revocation that is noticed while planning for values is dropped, and a write still runs | Low | Fixed | `6f7c526` |
| [`0ed7e3b`](0ed7e3b/AUDIT_REPORT.md) | F-003: An older transaction can use a plan that relies on a newer unique index | Low | Fixed | `d76f1a8` |
| [`0ed7e3b`](0ed7e3b/AUDIT_REPORT.md) | F-004: Failures, users and concurrent sessions are not tested with plans for values | Medium | Fixed | `a0ecf7b` |
| [`6b7bcbc`](6b7bcbc/AUDIT_REPORT.md) | F-001: "Take the same time" does not agree with two of the six measured queries | Medium | Fixed | `94132bc` |
| [`6b7bcbc`](6b7bcbc/AUDIT_REPORT.md) | F-002: The documents name a branch of FRT that no longer exists | Low | Fixed | `94132bc` |
| [`72bf819`](72bf819/AUDIT_REPORT.md) | F-001: All 31 reports were committed with "Checks at HEAD: pending" | Low | Not changed | It is about the texts of the reports, which stay as they were written |
| [`8fbafdf`](8fbafdf/AUDIT_REPORT.md) | F-001: One `UPDATE` of all rows usually gives no new edition | High | Fixed earlier | `138e42e` |
| [`8fbafdf`](8fbafdf/AUDIT_REPORT.md) | F-002: `VACUUM` while an edition is delayed makes nearly every write wake the thread | Medium | Fixed | `9cdda02` |
| [`8fbafdf`](8fbafdf/AUDIT_REPORT.md) | F-003: A check that fails when a delayed edition is due is never repeated | Low | Fixed | `01afd56` |
| [`8fbafdf`](8fbafdf/AUDIT_REPORT.md) | F-004: `refresh_statistics` can leave a table without a sample | Low | Fixed | `9eb688f` |
| [`8fbafdf`](8fbafdf/AUDIT_REPORT.md) | F-005: The tests of the thread miss its failure paths and can pass without the interesting interleavings | Medium | Fixed | `8970af6` |
| [`94dbb8d`](94dbb8d/AUDIT_REPORT.md) | F-001: Deleting from a view counts as growth | Medium | Fixed | `c779b7a` |
| [`94dbb8d`](94dbb8d/AUDIT_REPORT.md) | F-002: "A smaller view has to wait" passes without the delay | Medium | Fixed | `e4c4f96` |
| [`94dbb8d`](94dbb8d/AUDIT_REPORT.md) | F-003: A view that grows while planning fails is remembered with the wrong size | Low | Fixed | `e4c4f96` |
| [`aef006d`](aef006d/AUDIT_REPORT.md) | F-001: Cancelling a statement while it takes the first sample leaves the table without sampled rows for all sessions | Medium | Fixed | `8af6c3d` |
| [`aef006d`](aef006d/AUDIT_REPORT.md) | F-002: `=` on a column with values on overflow pages counts as almost no rows | Medium | Fixed | `9a8722b` |
| [`aef006d`](aef006d/AUDIT_REPORT.md) | F-003: The rows of a table can need more than 256 KB, and the tests accept that | Low | Fixed | `94132bc` |
| [`aef006d`](aef006d/AUDIT_REPORT.md) | F-004: Several test cases cannot detect the defect that they are named for | Low | Fixed | `df877d5`, `3a961e1` |
| [`aef006d`](aef006d/AUDIT_REPORT.md) | F-005: A new sample can lose its rows because the old one of the same table still counts | Low | Fixed | `b18417b` |
| [`aef006d`](aef006d/AUDIT_REPORT.md) | F-006: The key of a remembered share prints all literals, also for a hit | Low | Fixed | `df877d5` |
| [`f9ba680`](f9ba680/AUDIT_REPORT.md) | F-001: The newest index counts, also if another one knows the distinct values better | Low | Fixed | `c41bc3c` |
| [`fcfca1f`](fcfca1f/AUDIT_REPORT.md) | F-001: A new edition that another session has planned for makes older transactions plan at each execution | Medium | Fixed | `94e2c69` |
| [`fcfca1f`](fcfca1f/AUDIT_REPORT.md) | F-002: The plan of an older transaction can be stored for everybody | Low | Fixed | `961bacc` |
| [`fcfca1f`](fcfca1f/AUDIT_REPORT.md) | F-003: A prepared `EXPLAIN LOGICAL` of a join or a recursion follows the data | Low | Already gone | Joins and recursions follow the data now |
| [`fcfca1f`](fcfca1f/AUDIT_REPORT.md) | F-004: The counter also rises for plans that are used only once | Low | Fixed | `961bacc` |
| [`fcfca1f`](fcfca1f/AUDIT_REPORT.md) | F-005: A statement on a temporary table can keep its early plan until `COMMIT` | Low | Fixed | `94e2c69` |
| [`fcfca1f`](fcfca1f/AUDIT_REPORT.md) | F-006: The branches for old transactions and failed planning are not tested for a change of data alone | Low | Fixed | `a0ecf7b` |
| [`01d67cf`](01d67cf/AUDIT_REPORT.md) | F-001: A view loses rows if the unused side joins text with `TIMESTAMP` | High | Fixed | `b864892` |
| [`01d67cf`](01d67cf/AUDIT_REPORT.md) | F-002: A stored `ASYNC` view from an older version can stop the whole database from opening | Medium | Fixed | `4dfb228` |
| [`01d67cf`](01d67cf/AUDIT_REPORT.md) | F-003: The tests cannot find F-001 and F-002 | Low | Fixed | `2a8d5b1` |
| [`01d67cf`](01d67cf/AUDIT_REPORT.md) | F-004: The documentation contradicts itself | Low | Fixed | `94132bc` |
| [`138e42e`](138e42e/AUDIT_REPORT.md) | F-001: An `UPDATE` of all rows still gives no edition after a large `DELETE` without `VACUUM` | Medium | Fixed | `8e971e7` |
| [`138e42e`](138e42e/AUDIT_REPORT.md) | F-002: Each part of the fix can be removed without a failing test | Medium | Fixed | `8e971e7` |
| [`138e42e`](138e42e/AUDIT_REPORT.md) | F-003: Slow growth by half now gives an edition too, and five texts still state the old rule | Low | Fixed | `94132bc` |
| [`28c71d4`](28c71d4/AUDIT_REPORT.md) | F-001: A join keeps blocks although little memory is free | Low | Fixed | `4d97f16` |
| [`28c71d4`](28c71d4/AUDIT_REPORT.md) | F-002: Rows of a view in memory are charged again while they are passed on | Low | Fixed | `4d97f16` |
| [`28c71d4`](28c71d4/AUDIT_REPORT.md) | F-003: The new test covers fewer joins than the results say | Low | Fixed in part | `3a961e1`. Open: joins over ranges and recursions in this test |
| [`4500152`](4500152/AUDIT_REPORT.md) | F-001: A `GROUP BY` over another one can crash the planner | Critical | Fixed | `561fdb1` |
| [`4500152`](4500152/AUDIT_REPORT.md) | F-002: Two readers of one CTE are taken for the same row, so groups are merged and names are wrong | High | Fixed | `ac4063f` |
| [`4500152`](4500152/AUDIT_REPORT.md) | F-003: Columns change places in `UNION ALL` and `EXCEPT` | High | Fixed | `90b4efa` |
| [`4500152`](4500152/AUDIT_REPORT.md) | F-004: Grouping by the right side of an `ASOF JOIN` is refused | High | Fixed | `79afd15` |
| [`4500152`](4500152/AUDIT_REPORT.md) | F-005: The tests leave out the shapes that fail | Medium | Fixed | `2a8d5b1`, `f42999d` |
| [`4500152`](4500152/AUDIT_REPORT.md) | F-006: Tables behind a `Boundary` are read again, although the documentation says never | Low | Fixed | `94132bc` |
| [`75cb8fb`](75cb8fb/AUDIT_REPORT.md) | F-001: A recursion with `random()` or a volatile native function in a joined side returns wrong rows, or fails | High | Fixed | `db42401` |
| [`75cb8fb`](75cb8fb/AUDIT_REPORT.md) | F-002: Nothing is split if the step has another join | Medium | Fixed | `3b90d3a` |
| [`75cb8fb`](75cb8fb/AUDIT_REPORT.md) | F-003: The cost does not count how many pairs a key finds | Low | Not confirmed | Measured with 1, 2, 10 and 100 values of `kind`, 2,000 rows on each side: split into several joins 32, 17, 6 and 1.5 ms, as one join 22, 39, 34 and 31 ms |
| [`75cb8fb`](75cb8fb/AUDIT_REPORT.md) | F-004: The random recursions cannot find a pair that comes twice | Low | Fixed | `f42999d` |
| [`af59fe4`](af59fe4/AUDIT_REPORT.md) | F-001: A query with two readers of a CTE can fail on rows that the CTE removes | Medium | Fixed | `2f08572` |
| [`af59fe4`](af59fe4/AUDIT_REPORT.md) | F-002: Readers that need all rows still get a copy | Medium | Fixed | `052e82e` |
| [`af59fe4`](af59fe4/AUDIT_REPORT.md) | F-003: Long chains of CTEs take very long to plan | Medium | Fixed | `bb186e3` |
| [`af59fe4`](af59fe4/AUDIT_REPORT.md) | F-004: The test for shared parts no longer has one | Low | Fixed | `94132bc` |
| [`d20b9b8`](d20b9b8/AUDIT_REPORT.md) | F-001: The comment of the random test now belongs to the new one | Low | Fixed | `94132bc` |
| [`d2683f0`](d2683f0/AUDIT_REPORT.md) | F-001: A user can tell a hidden row from a missing one if the recursion would otherwise fail | Medium | Fixed | `03b5535` |
| [`d2683f0`](d2683f0/AUDIT_REPORT.md) | F-002: Two documents still describe the old behaviour | Low | Fixed | `94132bc` |
| [`d2683f0`](d2683f0/AUDIT_REPORT.md) | F-003: The random test accepts an error that only the early end has | Low | Fixed | `f42999d` |
| [`d9b9078`](d9b9078/AUDIT_REPORT.md) | F-001: A depth limit makes a recursion with `USING KEY` fail if its step has an aggregate without `GROUP BY` | Medium | Fixed | `3584941` |
| [`d9b9078`](d9b9078/AUDIT_REPORT.md) | F-002: The random test does not notice if the rule makes a query fail | Medium | Fixed | `3584941` |
| [`d9b9078`](d9b9078/AUDIT_REPORT.md) | F-003: The documentation does not say that a filter can decide whether a recursion ends | Low | Fixed | `94132bc` |
| [`dab1f4c`](dab1f4c/AUDIT_REPORT.md) | F-001: A `LEFT JOIN` goes away although it doubles rows, if text is joined with `TIMESTAMP` below it | High | Fixed | `b864892` |
| [`dab1f4c`](dab1f4c/AUDIT_REPORT.md) | F-002: Some invalid plans still only count as an error in the random tests | Low | Fixed | `2a8d5b1` |

## Afterwards: reports on commits from December 2 to 4

Commits `0be76ef` and `de80f0f` added reports on 27 old commits. About 30 of their findings were marked as still fully or partly present at `f0f6a3f`, four of them critical. These four and what has the same cause were fixed first, and then the high ones. Each new test was also run on the old code, and failed.

| Review | Finding | Severity | State | Commit or reason |
| --- | --- | --- | --- | --- |
| [`0c0aaa4`](0c0aaa4/AUDIT_REPORT.md) | F-001: A checkpoint reports success although a page was not written, and a crash then loses confirmed changes | Critical | Fixed | `449e9a4` |
| [`c2aa358`](c2aa358/AUDIT_REPORT.md) | F-001: A row that is inserted during `ALTER TABLE ADD COLUMN` can make the database impossible to open | Critical | Fixed | `8369fae` |
| [`a209c47`](a209c47/AUDIT_REPORT.md) | F-003: `INSERT ... ON CONFLICT DO UPDATE` stores wrong values if a column is added meanwhile | Critical | Fixed | `464037a` |
| [`1b27466`](1b27466/AUDIT_REPORT.md) | F-001: After a power failure during `CREATE INDEX`, the database may not open | Critical | Fixed | `34bf9c9` |
| [`8ae3d5c`](8ae3d5c/AUDIT_REPORT.md) | F-015: Rows that are written during ADD COLUMN get wrong values in the new column | High | Fixed | `8369fae` |
| [`e15dc63`](e15dc63/AUDIT_REPORT.md) | F-001: An update that meets an `ALTER TABLE` can delete the row and still be committed | Medium | Fixed | `8369fae` |
| [`c2aa358`](c2aa358/AUDIT_REPORT.md) | F-002: A crash between the new schema and its catalog record can also leave a log that is refused | Medium | Fixed | `8369fae`. The review did not reproduce it, and no test shows it |
| [`8ae3d5c`](8ae3d5c/AUDIT_REPORT.md) | F-039: A damaged chain of overflow pages can use all memory | Low | Fixed earlier | `5b19d1f` |
| [`281ef10`](281ef10/AUDIT_REPORT.md) | F-009: The schema in a table name is ignored, so another table is changed or dropped | High | Fixed | `16d7892` |
| [`281ef10`](281ef10/AUDIT_REPORT.md) | F-007: Clauses of `SELECT` and of functions are ignored, and the result is wrong | High | Fixed | `7eca864` |
| [`281ef10`](281ef10/AUDIT_REPORT.md) | F-008: Constraints and options of `CREATE TABLE` are accepted without effect | High | Fixed | `f44c448`. The length in `VARCHAR(n)` is still ignored, as `docs/SQL.md` says |
| [`281ef10`](281ef10/AUDIT_REPORT.md) | F-014: Values change silently when they are stored or cast | High | Fixed | `b278979`. Floats are rounded like in PostgreSQL, and `FLOAT` has 64 bits |
| [`281ef10`](281ef10/AUDIT_REPORT.md) | F-011: `CASE` and `COALESCE` take the type of the first branch, and `SUM` cuts the other values | High | Fixed | `91c0f42` |
| [`8ae3d5c`](8ae3d5c/AUDIT_REPORT.md) | F-016: Valid rows with several long strings are refused | High | Fixed | `621ec6a` |
| [`8ae3d5c`](8ae3d5c/AUDIT_REPORT.md) | F-005: Writes fail after a column with a long default is added to full pages | Critical | Fixed | `621ec6a`. The panic was fixed earlier |
| [`8ae3d5c`](8ae3d5c/AUDIT_REPORT.md) | F-023: A failed update can be committed as a deletion | High | Fixed earlier | `e15dc63` and `8369fae`. `tests/mvcc_tests.rs` covers it |

On `34bf9c9`: formatting, lint with and without `--all-targets`, and all 2,283 tests passed, and so did the 91 tests for concurrency, recovery and torn pages in release mode.

On `621ec6a`: formatting, lint with and without `--all-targets`, and all 2,293 tests passed, and so did the 91 release tests. Each commit before it was compiled with its tests. The six new SQL tests were run on `99cfa85`, and failed. Two of the three cases of F-016 were tried there with the command-line tool, and failed too. Inserts and updates of short rows take the same time as before, to within 2 %.

These changes are deliberate, and a statement that relied on the old behaviour now gives another result or an error: floats are rounded instead of cut, `FLOAT` has 64 bits, and what was ignored is refused.

**What remains:** The open medium and low findings of these reports were not looked at yet, for example F-027 of `281ef10` (`ROLLBACK TO SAVEPOINT`). Of the high ones, F-004 of `281ef10` was not seen again, and nothing was changed for it. A database whose log already has a row with too few columns still does not open. Rows that already got wrong values keep them.
