Evidence captured during the independent audit of 6424f75 ("group commit").

Environment: Linux 6.18.65, rustc/cargo stable, rustfmt 1.9.0.
Review worktree: a detached `git worktree` at 6424f75 (throwaway); the primary
checkout at /home/gigid/dev/fdb was never modified.

  build.log         cargo build --locked --all-targets           -> exit 0
  test-debug.log    cargo test  --locked --all-targets           -> 109 passed / 0 failed
  test-release.log  cargo test --locked --release (concurrency, group_commit, recovery) -> 19 passed / 0 failed
  wal-unit.log      cargo test --locked --lib wal::manager       -> 4 passed / 0 failed
  flake.log         8x repeat of --release --test group_commit_tests -> 6 passed each
  clippy-sites-6424f75.txt / clippy-sites-95cd019.txt
                    clippy warning sites at the commit and at its parent; identical
                    set (modulo line shifts) => no new lints introduced.
  fmt-6424f75.log   cargo fmt --all -- --check: 133 diffs at 6424f75 vs 134 at the
                    parent 95cd019 => repo-wide pre-existing rustfmt drift, NOT a
                    defect of this commit.
  bench.log         cargo run --release --bin pax-bench (group commit section)
  probe.log         review/6424f75/probes/audit_probe_tests.rs results
