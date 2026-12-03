# Review of `6424f75` — "group commit"

Independent audit of the *Group Commit WAL* implementation
(parent `95cd019` → `6424f75`, 12 files, +2361 / −137).

**Verdict: APPROVE WITH FOLLOW-UPS.** No confirmed correctness, durability,
isolation or data-loss defect in the group-commit path. 0 Critical · 0 High ·
4 Medium · 11 Low. The plan is implemented in full; the weak spot is
failure-path and panic-path test coverage.

## Contents

| File | What it is |
| :--- | :--- |
| [`REPORT.md`](REPORT.md) | The report: executive summary, verdict, all 15 findings with file:line / failure scenario / evidence / fix / regression test, regression risks, test gaps, architectural concerns, prioritized remediation, and what could **not** be verified |
| [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md) | Change inventory + requirement-by-requirement compliance table (59 plan requirements and 7 verification steps, each with the satisfying `file:line` and how it was checked) |
| [`CHANGE_INVENTORY.txt`](CHANGE_INVENTORY.txt) | `git diff --stat` / `--name-status` for `95cd019..6424f75` |
| [`probes/audit_probe_tests.rs`](probes/audit_probe_tests.rs) | The two probes written for this audit (linger-window latency; lock-graph / fallback deadlock stress). Not part of the product — copy into `tests/` of a throwaway worktree to re-run |
| [`logs/`](logs/) | Captured build, test, release-test, flake-rerun, clippy, fmt, benchmark and probe output — see `logs/README.txt` |

## Top three follow-ups

1. **GC-01 (Medium)** — a panic inside Stage-3 `apply_views()` poisons
   `commit_publish_state`, and `CommitSlotGuard::drop` then double-panics into
   `abort()`. The guard the plan called "panic-safe" is not panic-safe for the
   one case it was named for. `src/db.rs:1454-1467, 1487-1493`.
2. **GC-02 (Medium, confirmed empirically)** — `max_delay_us > 0` charges the
   full linger window to a *lone* committer: 21.5 ms per commit for a 20 ms
   window. `src/wal/manager.rs:389-409`.
3. **GC-04 (Medium)** — the Stage-3 error sequencer and the `LeaderGuard` unwind
   path, both named by the plan as safety mechanisms, have **zero** tests; the
   library's only fault-injection hooks are `#[cfg(test)]` and unreachable from
   `tests/`.

## What held up under scrutiny

- **Durability before visibility.** LSN assignment and frame encoding share one
  `append_buf` critical section; drains are `io_file`-serialized and always take
  a contiguous LSN prefix; every `Ok` from `flush_up_to` is gated on real
  durability; `TxnStatus::Committed` is published only after the sync.
- **The `GroupByView` optimistic headroom reservation** — the riskiest idea in
  the plan. The bound is sound (proof traced in `COVERAGE_MATRIX.md` V6), and a
  probe forced 1500 consecutive near-`i64::MAX` fallbacks while 6 threads
  committed on the fast path, with the view matching a fresh `snapshot_zset`
  aggregation exactly.
- **The lock graph.** Acyclic and stress-clean: 5904 commits over 5 s with two
  permanent-fallback threads plus concurrent `checkpoint()`, `vacuum()` and view
  register/drop — no stalls.
- **MVCC prefix consistency and the `O(N/64)` hint-bit fast path** are preserved
  (`all_visible_ts == read_ts` always holds), and unique-index enforcement stays
  conservative for in-flight committers.
- **3.80×** durable multi-threaded commit throughput (887 → 3372 commits/s),
  82 `fdatasync` epochs for 320 commits.

## Caveats on scope

- `cargo fmt --all -- --check` fails, but that is **pre-existing** repo-wide
  rustfmt drift (133 diffs here vs 134 at the parent, in files this commit never
  touched). `cargo clippy` shows **no new lints**.
- Audit scope is `95cd019..6424f75`. `main` is at `958d02c`, four commits ahead;
  those were not audited, but every finding here was re-checked and **all still
  apply at HEAD**.
- The primary checkout was never modified. All builds/tests ran in a throwaway
  `git worktree` at `6424f75`; no application code was changed.
