# A6 implementation and verification

[Workstream A6 and sign-off commands](architecture_review_plan.md) · [A5 results](architecture_review_plan_A5_results.md)

**Status on 2026-12-18: implemented and verified.** The stack-safety review found inputs inside the documented limits that still aborted the process. They are fixed and covered by tests. No storage format changed.

## State of the checkout

The checkout is on `main`.

| Where | Scope |
| --- | --- |
| `03596f9` | Repository rustfmt baseline |
| `df94f14` | Module splits and relocation of unit tests |
| `833d573` | Behavior changes, new tests, documentation |
| Working tree, uncommitted | Stack memory accounting, the borrowing binder, the spill index fix, their tests and documentation |

## Implementation

### Decomposition

- Database, binder, join, aggregate, window and run files are module trees. Every production file in them is under 1,500 lines.
- Large test modules moved out of sort, spine, merge, circuit, scheduler and vector expressions.
- View inlining lives in `src/sql/ir/inline.rs`. Borrowed and owned transactions share `TxnOps` in `src/db/txn.rs`.

### Hygiene and documentation

- Formatting and strict Clippy are clean for the whole repository. Operator constructors are no longer visible outside the crate where callers could break their invariants. The ownership of the view catalog is documented.
- The `fdb-sql` help text matches the syntax. Its view, `EXPLAIN` and `SHOW` forms were run against the binary.
- `docs/CONTRIBUTING.md` lists all test suites and the moved unit tests, without test counts that go stale. It names `stacker`, uses `-D warnings`, and corrects the minimum Rust version to 1.88, which Arrow 60 already requires.
- `docs/SQL.md` and `docs/SQL_INTERNALS.md` describe the limits and stack handling below.

### Stack safety

Lowering, topological ordering, validation, dependent join expansion and join ordering use explicit work lists.

The review then ran 282 combinations of query shape, depth and statement type (query, `EXPLAIN`, `CREATE MATERIALIZED VIEW`), each in its own process on a 2 MiB thread. The earlier tests had only covered derived tables, `IN` and `UNION ALL`. These inputs aborted the process:

| Input | Cause |
| --- | --- |
| 61 `INTERSECT` branches (limit 65) | Each fused join takes about 40 KiB in the operator push loop |
| 100 nested `NOT`, `-` or `CASE` (limit 128) | No stack check in expression binding, and a 12-parenthesis trigger that these never reach |
| Subqueries in `LEFT JOIN ON` inside expressions, 32 levels | The rewrite for the left side recursed without a check |
| 64 parenthesized joins, or 100 joins without parentheses | `sqlparser` keeps 128 KiB free, less than its debug frames can use, and does not count the second form against its recursion limit |
| 50,000-term chains of `+`, `AND` or `UNION` | Dropping the syntax tree overflowed |
| 16 nested subqueries under 100-term chains | Each expression was within its limit, the path through all of them was not |

The fixes:

- **`src/stack.rs`** is the only user of `stacker`. Recursive functions check the remaining stack at each level and continue on a temporary 2 MiB segment below 512 KiB. Parsing and binding reserve headroom sized from the token stream, which replaces the parenthesis count and its fixed 16 MiB segment.
- **Stack memory counts against `memory_limit_bytes`** beyond a free 4 MiB per thread. See the next section.
- **`check_token_budget`** bounds syntax depth before the parser runs, at 65,536 levels, and limits joins still waiting for `ON` to 64. Commas reset the count, so bulk `VALUES` and long lists are unaffected. A 20,000-row insert is part of the test.
- **`MAX_PATH_EXPR_DEPTH` (512)** sums expression depth across nested subqueries.

All 282 combinations now return rows or an error. Chains just below the token limit do too.

### Stack memory accounting

The first version left two risks open: segments were outside `memory_limit_bytes`, and one statement could reserve 128 MiB. Both are closed.

- **Charging.** `SqlSession`, stream pulls, pool helpers, view creation and view steps name the database's `MemoryManager` for their thread, and every segment is charged to it while mapped. A refusal is `Error::MemoryLimitExceeded`. Walks that cannot return an error finish uncharged: planning then fails the statement, execution goes on, so a committed write is never reported as failed.
- **Free allowance.** The first 4 MiB of segments on a thread are not charged. Headroom is an upper bound that ordinary statements barely touch. Charging all of it failed 12 existing tests that join and sort under limits of 128 KiB to 2 MiB.
- **Smaller reservations.** The token scan now separates syntax that nests from chains the parser builds in a loop. A release build reserves at most 33 MiB for parsing and binding, down from 128 MiB. The deepest accepted syntax touches 9 MiB in release and 40 MiB in debug builds.
- **No syntax copies.** The binder borrows the syntax tree. It used to clone each expression subquery at every nesting level.

The tighter estimate was checked with a wider probe: 63 shapes at 14 depths, 882 cases, each in its own process on a 2 MiB thread. A first version of the estimate allowed 96 KiB per level and overflowed on 30 parentheses around a table in `FROM`, which needs 104 KiB in debug builds. It now allows 128 KiB in debug and 32 KiB in release builds, plus a fixed base, and `parser_recursion_fits_its_reserved_stack_at_every_depth` covers that syntax. On the final source there was no crash in debug or release builds.

### Cost of the stack checks

Two release builds of the final source were compared: this one, and one whose `stack.rs` only calls through. Each case is a full `SqlSession::execute` on a 2 MiB thread, pinned to one core, which also gives the engine one worker. Instruction counts are medians of 3 runs with setup subtracted, and repeat runs differ by at most 0.06%. Latency is the median of 21 or 33 alternating pairs.

| Statement | User instructions per statement, without checks | With checks | Median latency difference |
| --- | ---: | ---: | ---: |
| Point read | 312,456 | +0.71% | +1.0% |
| Single-row update | 284,966 | +0.41% | 0.0% |
| Filter, group, sort | 927,780 | +0.23% | +0.1% |
| Nested `IN` and `EXISTS` | 1,594,889 | +0.07% | -1.4% |
| 80-predicate `WHERE` | 5,069,722 | +0.67% | +1.9% |
| `CASE` aggregate over 20,000 rows | 4,587,410 | +0.23% | +1.1% |
| Six-table join over 20,000 rows | 1,425,595,428 | +0.07% | not measured pinned |

The checks cost less than 1% of instructions. The latency differences are below the noise, since the middle half of the runs of one build already spans 4% to 10%. Without pinning, single runs of one build varied by up to 75%, so those numbers were discarded.

**Pre-lowered subqueries.** Subqueries are lowered ahead of the expression that uses them and cached by address. They keep their outer scopes: `lowered_subqueries_resolve_every_enclosing_scope` compares fixed expected rows, optimized and unoptimized, for correlation across two levels, through derived tables, before and after aggregation, next to mark columns, and in `LEFT JOIN ON` and `ORDER BY`. A debug assertion checks that no cache entry outlives lowering.

### Spill index under memory pressure

`correlated_in_isolated_across_worker_counts_and_trigger_ratios` failed once during this work, at 815 bytes over its 128 KiB limit. A run writer moves its block index to disk when it outgrows its budget, and needs a little memory to do so. If other workers held that memory, the query failed, although the move only saves memory. The fault predates A6.

The writer now keeps the resident index, which is valid and already charged, and tries again at the next block. This covers full entries, the locations of a paged index, and the locations of unsorted runs. Only a refusal before anything has moved is tolerated. The file format is unchanged. Two unit tests refuse the move for several blocks in a row, and until the run is sealed, then check every entry. Both failed before the fix.

### Verification harness

- **`tests/differential_matrix_tests.rs`** compares unoptimized RAM SQL, SQL spilling at 256 KiB, sync views, async views behind a causal barrier, and state rebuilt from signed CDC, after every mutation. The large case has 20,001 facts, a three-table join, `LEFT`, `NOT IN` and a window whose ranks all shift. Others cover frames, offsets, float and mixed keys, cancellation and overflow class. Unit tests in `src/exec/profile.rs` check the vector path counters and chunk boundaries.
- **`src/db/tests/adversarial.rs`** fills the remaining memory after view admission and checks that publication allocates nothing and reads no runs. It forces a write error on a spine file before the WAL and checks unchanged state, retry and reopen. It also overlaps an active spill with reordered commits, and vacuum with a lagging async view.
- The enrollment test that once timed out now waits for the pending announcement before it releases publication. It passed in every run since. Keep that order if it recurs.

## Verification

Run on the final source tree, with database files on local ext4.

| Gate | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Clean |
| `cargo clippy --locked --all-targets -- -D warnings` | Clean |
| All test targets, debug | 30 binaries, 0 failures, 697 library tests |
| `zz_recursion`, debug | 13 passed |
| `zz_recursion`, release | 13 passed |
| `concurrency_tests`, release | 10 passed |
| Relative links in `docs/`, `README.md`, `AGENTS.md` | All resolve |

The debug targets were built with `cargo test --locked --all-targets --no-run`. The binaries then ran four at a time, with the spill suite split in three. One spill test is marked `#[ignore]`, as before.

## Remaining limits

- **Uncharged stack.** Up to 4 MiB of segments per thread are outside `memory_limit_bytes`, like the thread's own stack. Syntax trees and plans are not charged either, as before.
- **Strict overcommit** (`vm.overcommit_memory=2`) can refuse a segment that fits the budget. `stacker` panics in that case.
- **Some recursion remains** over owned expression trees, as the plan only required work lists for the IR and optimizer walks. A new recursive walk with large frames needs `crate::stack::try_guarded`, or `guarded` if it cannot return an error.
- **Files over 1,500 lines** remain outside the modules A6 names, for example `src/exec/batch.rs`, `src/dbsp/view.rs` and `src/sql/planner.rs`. Some of those counts include inline tests.

## Running the gates again

The repository is on NFS and `/tmp` is tmpfs, so point both the database files and the build at a local disk.

```sh
export D="$(mktemp -d /var/tmp/fdb-a6.XXXXXX)"
export TMPDIR="$D" CARGO_TARGET_DIR="$D/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0
ulimit -c 0

cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests --test zz_recursion
git diff aa6dcce --check
```
