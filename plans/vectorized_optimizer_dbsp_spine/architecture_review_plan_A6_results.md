# A6 implementation and verification

[Workstream A6 and sign-off commands](architecture_review_plan.md) · [A5 results](architecture_review_plan_A5_results.md)

**Status on 2026-12-18: implemented and verified.** The stack-safety review found inputs inside the documented limits that still aborted the process. They are fixed and covered by tests. No storage format changed.

## State of the checkout

The checkout is on `main`. Two local commits hold the mechanical changes. **Everything else is uncommitted**, including the new files, which a plain `git diff` omits.

| Where | Scope |
| --- | --- |
| `03596f9` | Repository rustfmt baseline |
| `df94f14` | Module splits and relocation of unit tests |
| Working tree | Behavior changes, new tests, documentation |
| Untracked | `src/stack.rs`, `src/sql/ir/lower/work.rs`, `src/db/tests/adversarial.rs`, `tests/differential_matrix_tests.rs`, this file |

Keep the two mechanical commits separate from the logic changes. Nothing has been pushed.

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

- **`src/stack.rs`** holds the only two uses of `stacker`. Recursive functions check the remaining stack at each level and continue on a temporary segment below 512 KiB. Parsing and binding reserve headroom sized from the token stream, which replaces the parenthesis count and its fixed 16 MiB segment.
- **`check_token_budget`** bounds syntax depth before the parser runs, at 65,536 levels, and limits joins still waiting for `ON` to 64. Commas reset the count, so bulk `VALUES` and long lists are unaffected. A 20,000-row insert is part of the test.
- **`MAX_PATH_EXPR_DEPTH` (512)** sums expression depth across nested subqueries.

All 282 combinations now return rows or an error. Chains just below the token limit do too.

**Pre-lowered subqueries.** Subqueries are lowered ahead of the expression that uses them and cached by address. They keep their outer scopes: `lowered_subqueries_resolve_every_enclosing_scope` compares fixed expected rows, optimized and unoptimized, for correlation across two levels, through derived tables, before and after aggregation, next to mark columns, and in `LEFT JOIN ON` and `ORDER BY`. A debug assertion checks that no cache entry outlives lowering.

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
| All test targets, debug | 30 binaries, 0 failures, 687 library tests |
| `zz_recursion`, debug | 11 passed |
| `zz_recursion`, release | 11 passed |
| `concurrency_tests`, release | 10 passed |
| Relative links in `docs/`, `README.md`, `AGENTS.md` | All resolve |

The debug targets were built with `cargo test --locked --all-targets --no-run`. The binaries then ran four at a time, with the spill suite split in three. One spill test is marked `#[ignore]`, as before.

## Remaining limits

- **Stack use is not capped at 2 MiB.** Deep statements succeed on 2 MiB threads because they continue on temporary segments. Parsing and binding can reserve up to 128 MiB of address space for one statement. Pages are only used when touched. With strict overcommit (`vm.overcommit_memory=2`), that reservation can fail.
- **Segments are outside `memory_limit_bytes`.** They are short-lived, and small unless a statement is near the limits.
- **Some recursion remains** over owned expression trees, as the plan only required work lists for the IR and optimizer walks. A new recursive walk with large frames needs `crate::stack::guarded`.
- **Not measured:** statement latency before and after the stack checks. A check is a thread-local read, and short statements do not allocate a segment on 2 MiB threads in release builds by the sizes used. No benchmark confirms it.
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
