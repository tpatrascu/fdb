# A new view with a time limit can lack commits

**Status:** Fixed on 2026-12-24, see [Fix](#fix). Found on 2026-12-24, line numbers refer to `d093fac`.

| | |
| --- | --- |
| **Affects** | `REFRESH SYNC` views `IN MEMORY` with a limit for the time of a step, created while others write |
| **Severity** | High. The view returns wrong rows without an error, and stays wrong |
| **Frequency** | Rare in the existing tests, 1 of 144 runs. The [test below](#reproduce) fails every time |
| **Since** | `0958c5a`, phase F11 |
| **Cause** | `Database::replay_view_seed_tail`, [`src/db/views.rs:1366`](../../src/db/views.rs#L1366) |

## Summary

`CREATE MATERIALIZED VIEW ... IN MEMORY (limit_step_ms = N)` succeeds, but the view does not contain
some of the commits that came while it was created. Rows that they inserted are missing. Rows that they
deleted are still there.

- **Nothing reports it.** The statement succeeds, and the view follows all later commits.
- **It does not go away** until the view is dropped and created again.
- **Whatever reads the view gets the same mistake,** such as other views and subscriptions.
- The tables are not affected, and neither are durable views or views without a limit.

The limit can also come from `exec.in_memory_view_default_limit_step_ms` or
`exec.in_memory_view_user_limit_step_ms`.

## Cause

A new view first reads a snapshot, and then catches up with the commits since then. It applies the last
ones while other commits wait. For this part, its time limit applies.

`replay_view_seed_tail` works in bursts of up to 256 commits:

1. Read commits from the log. Each one moves the position of the reader forward.
2. Apply all of them in one step.

If the time ends during step 2, the reader is set back to the start of the burst (line 1466), and nothing
is lost. If it ends during step 1, the function returns at once, without setting the reader back:

```rust
if circuit.cancellation().load(AtomicOrdering::Acquire) {
    return Err(Error::Cancelled);
}
```

`create_materialized_view_from_graph` then lets the other commits go on and tries again, with up to
three attempts in total (line 847). It continues from the position of the reader, which is already past the
commits that were never applied. The check before the view is published compares only positions, so it finds
nothing wrong.

Before F11, this early return was correct. `Cancelled` always ended the creation, so nobody used the reader
again.

## Evidence

- **Found by an existing test.** `time_limits_race_drops_and_failing_commits` in
  `tests/concurrency_tests.rs` failed once with Q2 of `plans/crates_plan.md`: a view had counted 4,962
  rows instead of 5,049.
- **Older than that work.** The code of `5025b4a`, from before it, failed in 1 of 144 runs of this test
  under load (`FDB_STEP_SEED=2002`, but the seed does not determine the timing). The view lacked 27 rows,
  nearly all from one short period, and still had 2 deleted ones.
- **Setting the reader back is enough.** The test below, in a debug build:

| | Failed | Rows in the view |
| --- | --- | --- |
| `d093fac` | 20 of 20 | 65 to 175 of 203 |
| With only the reader set back at line 1366 | 0 of 20 | 203 of 203 |

## Reproduce

Add this to `src/db/tests/in_memory_views.rs` of `d093fac`. It commits 200 rows right
before the view keeps others out for the first time. In a debug build, reading them takes longer than 1 ms.

```rust
/// The time can also end while the last commits are read, not only while they are applied.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn a_new_view_that_runs_out_of_time_while_reading_loses_no_commits() {
    const COMMITS: i64 = 200;
    let mut fx = Fixture::new("timeout_while_reading");
    let weak = Arc::downgrade(&fx.db);
    // Right before the view keeps others out for the first time.
    *fx.db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
        if call == 0 {
            let mut session = SqlSession::new(weak.upgrade().unwrap());
            for id in 1..=COMMITS {
                let sql = format!("INSERT INTO t VALUES ({}, 1, 'late')", 1000 + id);
                session.execute(&sql).unwrap();
            }
        }
    }));
    let query = "SELECT id FROM t";
    fx.sql(&format!(
        "CREATE MATERIALIZED VIEW v IN MEMORY (limit_step_ms = 1) AS {query}"
    ));
    *fx.db.test_seed_register_hook.lock().unwrap() = None;
    fx.views.push(("v".into(), query.into()));
    assert!(fx.db.stats().view_seeds.gated_timeouts > 0);
    fx.check();
    fx.close();
}
```

```bash
cargo test --locked --lib a_new_view_that_runs_out_of_time_while_reading
```

**Why the tests did not cover it.** `a_new_view_holds_up_commits_no_longer_than_its_limit` checks this
limit, but inserts all rows in one commit that is slow to apply. Its time always ends in step 2.

## Fix

`replay_view_seed_tail` now sets the reader back to the start of the burst after every error while it
reads, in one place. Before, it did so only after an error while it applies the burst. This covers the
time limit, and also a commit that is too large for the memory limit (line 1384), a changed schema
(line 1398) and a log that cannot be read (line 1370).

From reading the code, those three did not lose commits. The creation fails, or starts again from a new
snapshot. After a commit that is too large, the caller does try again (line 722), but the same commit is
refused every time. The function no longer relies on this.

The test in `src/db/tests/in_memory_views.rs` has the same name as the one above, but does not depend on the
speed of the computer. A hook, `test_seed_read_hook`, waits after the first of three commits is read until
the time has ended. The test also checks a commit that comes after the creation. Both versions
have the same hook:

| | Failed |
| --- | --- |
| `f66e555`, without the fix | 40 of 40 |
| With the fix | 0 of 100 |
| With the fix, release build | 0 of 60 |

## Without the fix

- Create such views while nobody writes to their tables, or without a limit.
- To check a view, compare it with its query. If they differ, drop it and create it again.
- `stats().view_seeds.gated_timeouts` counts how often the time ended during a creation. If it is `0`, no
  view has been affected since the database was opened. Views in memory do not outlive that.

## Not examined

- What a view shows if a row that it lacks is deleted later.
- How often this happens in production. It needs a view that is created under constant writes, and a limit
  that is short compared to the time for reading up to 256 commits.
