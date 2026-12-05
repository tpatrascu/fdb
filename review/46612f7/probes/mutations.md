# Mutation probes — do the Component 1 tests actually validate the plan requirements?

Each mutation was applied to the pinned worktree copy of `46612f7`, the suite was run,
and the file was restored. Both the worktree and the main repo were verified clean
afterwards (`git status --short` empty).

A mutation that is **NOT CAUGHT** means no test in the repository distinguishes the
correct implementation from the broken one — i.e. the corresponding plan requirement
is asserted by documentation only.

| ID | Mutation | Command | Result | Meaning |
|----|----------|---------|--------|---------|
| M1 | Delete `config.exec.validate()?` from `Database::open` (`src/db.rs:176`) | `cargo test --locked --all-targets` | **NOT CAUGHT** — all 21 test binaries green | Open-time config validation is unwired-testable; nothing proves `Database::open` rejects an invalid `ExecutionConfig` |
| M2 | `ExecBatch::compact_views()` → `Ok(self.clone())` (full no-op) | `cargo test --locked --lib exec::batch` | **NOT CAUGHT** — `compact_views_reduces_pinned_buffer_size` still passes | The only compaction test is vacuous; it measures `total_buffer_bytes_used()` (view-referenced bytes) instead of `data_buffers()` capacity (retained allocation) |
| M3 | Remove `.max(1)` from `ExecutionConfig::pax_scan_config()` (`src/exec/mod.rs:103-104`) | `cargo test --locked --all-targets` | **NOT CAUGHT** | The defensive clamp that protects `PaxRangeCursor` from a 0 config is untested |
| M4 | `ExecBatch::concat` promotes unweighted rows to `0` instead of `+1` (`src/exec/batch.rs:270`) | `cargo test --locked --lib exec::batch` | CAUGHT (3 tests fail) | Weight-promotion requirement is genuinely covered |
| M5 | `ExecBatch::filter` drops `weights` entirely | `cargo test --locked --lib exec::batch` | CAUGHT (1 test fails) | Lockstep filter requirement is genuinely covered |
| M6 | Coalescer flush condition `pending_rows >= target` → `> target` (`src/exec/batch.rs:357`) | `cargo test --locked --lib exec::batch` | **NOT CAUGHT** | Weak mutant (final content is identical), but it shows the general path's *incremental* `next_completed()` behaviour before `finish()` is never asserted — only `finish_and_drain()` is |
| M7 | `ExecBatch::with_weights` null-count check removed (`src/exec/batch.rs:55`) | `cargo test --locked --lib exec::batch` | CAUGHT (1 test fails) | Invariant check is genuinely covered |
| M8 | `ExecBatch::drop_zero_weights` → no-op | `cargo test --locked --lib exec::batch` | CAUGHT (1 test fails) | Zero-weight elimination is genuinely covered |

## Reading

The weight/lockstep core of `ExecBatch` is well covered (M4, M5, M7, M8 all caught).
The gaps are concentrated in exactly the areas the report flags as defects:
buffer compaction (M2), configuration validation and clamping (M1, M3), and the
coalescer's streaming behaviour (M6).
