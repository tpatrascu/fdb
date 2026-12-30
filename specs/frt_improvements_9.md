# Improvements for FRT, part 9: the right index for a table that is still empty

**Status:** proposed on 2026-12-30. The numbers continue those of [part 8](frt_improvements_8.md).
**Based on:** fdb `ef91c6e`, plus trials with a changed copy of it ([appendix A](#appendix-a-trials)). Nothing else in this repository has been changed.

## 1. Summary

| # | Improvement | Category | What was measured | Where in code |
| --- | --- | --- | --- | --- |
| [FI-51](#fi-51-an-estimate-below-one-match-must-not-beat-a-complete-unique-key) | An estimate below one match must not beat a complete unique key | Performance | A statement prepared while its table was empty reads one of 10,000 rows in 19.7 ms instead of 0.02 ms. **With the change, 0.01 ms** | [access_path.rs](../crates/fdb-query/src/sql/opt/access_path.rs) |

## 2. Proposal

### FI-51: An estimate below one match must not beat a complete unique key

**Problem.** Take a table with a composite key and a second index that begins with the same column:

```sql
CREATE TABLE tasks (space BIGINT NOT NULL, id BIGINT NOT NULL, title TEXT NOT NULL,
                    votes BIGINT NOT NULL, PRIMARY KEY (space, id));
CREATE UNIQUE INDEX by_title ON tasks (space, title);
-- Prepared now, while the table is empty:
SELECT title, votes FROM tasks WHERE space = $1 AND id = $2;
```

The plan uses `by_title` with only `space` as its key, and checks `id` row by row. So it reads every row of the space to return one:

| Rows, all in one space | Prepared while empty | Prepared with these rows |
| --- | --- | --- |
| 64 | 0.14 ms | 0.02 ms |
| 1,000 | 2.6 ms | 0.01 ms |
| 10,000 | 19.7 ms | 0.02 ms |
| 100,000 | 231 ms | 0.05 ms |

**Cause.** `pick_index` takes the candidate with the lowest estimated cost, and the two estimates do not fit together:

- For a unique index whose key is completely known, `index_matches` always returns 1.
- For every other index it returns what is there now. In an empty table, that is 0.

So 0 beats 1. `ScanScore` ranks a complete unique key first, but it only decides ties.

**Why it lasts.** For a statement that runs once, the choice does not matter, because there is nothing to read. But a prepared statement keeps its plan until the schema, an index or a view changes. Growth of the table does not count.

**What is affected**

- `SELECT`, `UPDATE` and `DELETE`, because [statement_plan.rs](../src/sql/statement_plan.rs) uses `pick_index` too. An `UPDATE` by the same key takes 28 ms with 10,000 rows.
- An ordinary second index as well as a unique one.
- Constants as well as parameters. With constants the table does not even have to be empty: `WHERE space = 9 AND id = 5` chooses `by_title` in a table of 100,000 rows if there is no space 9 yet.

FRT runs into this whenever a shared table has a second index that begins with `space`, such as a `UNIQUE (space, title)`. The key of every shared table begins with `space`, and the store prepares the statements of an app when the app is installed.

**Proposal.** In `pick_index`, count every candidate as at least one match when candidates are compared with each other:

```rust
let matches = |cost: &Option<AccessCost>| cost.map_or(f64::INFINITY, |c| c.matches.max(1.0));
matches(cost_a).total_cmp(&matches(cost_b)).then_with(|| Reverse(a).cmp(&Reverse(b)))
```

- **A complete unique key then always wins.** Its estimate is 1, nothing can be lower, and `ScanScore` ranks it first in a tie.
- **Comparing matches is the same as comparing costs here,** because all candidates read the same table, so the cost per match is the same.
- **Nothing is lost for other candidates.** Estimates of 0 and 1 differ by one row at most. The fixed ranking now decides between them, and it prefers more known columns.
- **The stored `AccessCost` stays as it is.** The comparison with a PAX scan does not change, and `EXPLAIN` still shows `rows~0` for an ordinary index over an empty table.

**Alternative: compare the first field of `ScanScore` before the costs.** This gave the same plans in all trials. It needs a special case, though, and changes nothing for two incomplete keys with estimates of 0 and 1.

**Not to change:** `pick_seed_index_plan` compares costs in the same way. Its plan is used at once and never kept, so an estimate of 0 does no harm there.

**Documentation.** Steps 4 and 5 of the index selection in [INDEXES.md](../docs/INDEXES.md), and the estimates in [SQL_INTERNALS.md](../docs/SQL_INTERNALS.md#index-or-pax-scan), should say that estimates below one match count as one, so that the ranking decides.

**Done when**

- a unit test of `pick_index` with estimates of 0 for an incomplete key and 1 for a complete unique one chooses the unique one, in both orders of the candidates;
- a test in [sql_index_tests.rs](../tests/sql_index_tests.rs) prepares `SELECT`, `UPDATE` and `DELETE` by the complete key while the table is empty, with a unique and with an ordinary second index. The plans use the primary key, and after 10,000 rows the statements return and change the right row;
- the same holds for constants whose first column has a value that is not in the table yet;
- `access_path_follows_selectivity_skew_and_table_growth` passes unchanged;
- all other tests pass, and changed plans in expected outputs are explained.

---

## 3. Not part of this

**Preparing again when a table grows.** FI-51 only helps if a complete unique key is known. If a statement has to choose between two incomplete ones, for example `list = $1 AND votes > $2` with an index on each column, a plan made for an empty table can still be a bad one later. fdb could remember the estimated rows in the plan and choose again once they have changed a lot. That costs something for every execution and needs a measurement first. Until then, the host has to prepare such statements again itself, as [FRT does](#4-impact-on-frt).

## 4. Impact on FRT

| FRT | What changes |
| --- | --- |
| Reading rows by their key, and commands that do | Fast from the first row on. Before the store worked around this, one row took 14 ms with 10,000 rows, and a command that reads a row first took 18.2 ms instead of 4.5 ms |
| Workaround in the store | Since `088cfad`, it prepares its statements again after 64 new rows in a table and whenever that number has doubled. **It should stay,** because of the statements in [section 3](#3-not-part-of-this) |

FRT does not have to change anything for FI-51.

## Appendix A: Trials

Made on 2026-12-30 with an Intel Core i5-1240P. Release build without LTO, with the crate versions of FRT's `Cargo.lock`. The programs are not part of the repository.

- **Setup:** the table above, with a unique, an ordinary or no second index. All rows are in one space. One pair of statements was prepared while the table was empty, the other pair after each size was reached.
- **Times:** medians in one run. 201 reads by different keys, or 41 with 100,000 rows. 41 updates in one transaction that was rolled back.
- **Not tried:** `DELETE`. That it is affected follows from the code, because it chooses its index in the same function as `UPDATE`.
- **Variants:** unchanged, at least one match, and complete unique key first. Without a second index, all three were equally fast.

| Prepared while empty, 10,000 rows | Unchanged | At least one match | Unique key first |
| --- | --- | --- | --- |
| Read, unique second index | 19.7 ms | 0.011 ms | 0.009 ms |
| Read, ordinary second index | 18.7 ms | 0.009 ms | 0.010 ms |
| Update, unique second index | 27.8 ms | 0.026 ms | 0.018 ms |
| Update, ordinary second index | 15.5 ms | 0.017 ms | 0.020 ms |
