# Independent Audit — `0c0aaa4` "new architecture phase 1"

Scope: the Phase 1 Storage Scan Upgrades implementation at commit
`0c0aaa433bd40ca9166f7b0d840ca5cbcae34876`, audited against
[`progress/phase1_storage_scan_upgrades.md`](../../progress/phase1_storage_scan_upgrades.md)
and `specs/vectorized_optimizer_dbsp_spine_spec.md` §3 / §11 Phase 1.

No application code was modified by this review.

| File | Contents |
| :--- | :--- |
| [`REPORT.md`](REPORT.md) | Full report: executive summary, verdict, compliance matrix, findings, remediation plan |
| [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md) | Requirement decomposition and per-requirement review coverage |
| [`CHANGE_INVENTORY.txt`](CHANGE_INVENTORY.txt) | `git show --stat` for the audited commit |
| [`probes/`](probes) | Probe test sources (HEAD and parent `ef2fa21` baselines) |
| [`logs/`](logs) | Raw probe output, `cargo test`, `clippy`, `fmt` logs |

## Headline

Two **confirmed regressions** against the parent commit `ef2fa21`:

1. **F-01 (High)** — releasing `smo_lock.read()` before leaf extraction lets a
   concurrent SMO-write (`vacuum`, `ROLLBACK`/`undo_row`, insert-triggered
   compaction) reclaim overflow pages the cursor is about to read. A read-only
   scan then fails with `Error::CorruptPage { reason: "expected Overflow page,
   got Free" }`. Deterministically reproduced; parent commit is immune.
2. **F-02 (High)** — 4096-row `BatchCoalescer` output destroys `LIMIT n` early
   termination. `SELECT a FROM t LIMIT 1` now reads **167 of 167 leaf pages**
   (parent: **1**). Amplification is unbounded in table size.

Everything else the plan promised was implemented and independently verified to
work. 14 further findings (Medium → Low) are in `REPORT.md`.

## Reproducing

Probes are archived rather than left in `tests/` so the product suite stays
unchanged. To re-run:

```sh
cp review/0c0aaa4/probes/head_probes.rs tests/zz_review_probe_tests.rs
cargo test --locked --test zz_review_probe_tests -- --nocapture --test-threads=1
rm tests/zz_review_probe_tests.rs
```

The parent baselines need a worktree at `ef2fa21`:

```sh
git worktree add /tmp/wt-parent HEAD~1
cp review/0c0aaa4/probes/parent_probe_*.rs /tmp/wt-parent/tests/
(cd /tmp/wt-parent && cargo test --test zz_parent_rollback --test zz_parent_limit \
                                 --test zz_parent_probe -- --nocapture)
git worktree remove /tmp/wt-parent --force
```
