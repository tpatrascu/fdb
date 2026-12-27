# A test of the time limits of views fails if creating them is too slow

| | |
| --- | --- |
| **Severity** | Low: a mistake in a test. fdb does what it should |
| **Found** | 2026-12-27, when the full test suite failed once at `1b7c30a` |
| **Status** | Fixed on 2026-12-27, see [Fix](#fix). Reproduced at `cb8b1af`, to which all line numbers refer |
| **Affected** | `time_limits_race_drops_and_failing_commits` in [`concurrency_tests.rs`](../../tests/concurrency_tests.rs#L2257) |

## Summary

The test creates views with a time limit of 1 ms, and expects that more than 3 of them are evicted because a commit takes too long:

```rust
assert!(evicted.evicted_too_slow > 3 && failed.load(Ordering::Relaxed) > 0);
```

**A view can only be evicted if it was created. On a busy computer, most are already refused at the end of their creation,** and then too few are left. The test then fails at [line 2405](../../tests/concurrency_tests.rs#L2405).

## Results

| Debug build | Runs that failed | Evicted views |
| --- | --- | --- |
| Next to other programs | **5 of 49** | 1 to 11 |
| Alone | 0 of 13 | 4 to 11 |

In the full suite, 3 views were evicted and 22 refused. Even alone, one run had only 4, the fewest that are enough.

All failures were at this line. None of the later checks failed, such as those of the contents of the views.

## Cause

The test creates 26 views with a limit: 2 at the start, and one in each of 24 rounds. Nearly all of them end in one of two ways:

- **Refused:** the end of the creation takes longer than 1 ms three times, and `CREATE` fails with `ViewTooSlow`. This is [documented](../../docs/SQL.md#limit-the-time-of-a-view), and the test accepts it.
- **Evicted:** the view exists, and then a commit takes too long.

Refused and evicted views together were 25 in 48 of the 49 runs, and 24 in the other one. So every refused view is one less that can be evicted, and **22 refused views are enough for the test to fail.** The runs that passed had 14 to 21.

The number `> 3` is older than the refusals. When the test was written in `791ab95`, every creation had to succeed. Later it was changed to accept `ViewTooSlow`, but the number stayed.

## Fix

The test goes on until 4 views were evicted, for at most 240 rounds instead of 24:

```rust
for round in 0..10 * ROUNDS {
    let evicted = db.stats().in_memory_views.evicted_too_slow;
    if round >= ROUNDS && evicted >= MIN_EVICTED {
        break;
    }
```

- **240 rounds are enough.** In 82 runs next to other programs, 4 evictions took 5 to 26 rounds, with a median of 10.
- **24 were not.** One of these 82 runs needed more.
- With the fix, 26 of 26 runs next to other programs passed.

Counting the refused views as well would also have made the test pass. But then it could pass without a single eviction, which is what it is about.

## Reproduce

Run several at once, for example 6, until one fails:

```sh
TMPDIR=/var/tmp cargo test --locked --test concurrency_tests time_limits_race -- --nocapture
```

The line with `views refused` shows both numbers. `FDB_STEP_SEED` selects a seed, but it does not determine the timing.
