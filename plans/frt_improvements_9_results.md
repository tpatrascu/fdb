# Results of the FRT improvements, part 9

- **Plan:** [frt_improvements_9_plan.md](frt_improvements_9_plan.md), only FI-51. The results of FI-52 are in those of the statistics plan
- **Machine:** virtual machine with 16 processors, databases on a local ext4 disk

## FI-51: commit `Let a complete unique key win over an empty index (FI-51)`

`pick_index` compares matches instead of costs, and an estimate below one match counts as one. The stored `AccessCost` is unchanged.

| Test | Without the change | With it |
| --- | --- | --- |
| `estimates_below_one_match_leave_the_choice_to_the_ranking` | Fails: the incomplete key with 0 matches is chosen | Passes |
| `complete_unique_key_wins_although_the_table_is_still_empty` | Fails: the plan contains `index=by_title` with `rows~0/1` | Passes. `UPDATE`, `SELECT` and `DELETE` scan 1 of 10,000 rows |

**Checks:** `cargo fmt --all -- --check`, both runs of `cargo clippy --locked` with `-D warnings`, and `cargo test --locked --all-targets`: 2,107 tests, none failed.

**Deviations:** none.

