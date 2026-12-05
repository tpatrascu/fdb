# Probe harness — review of commit `46612f7` (Phase 3, Component 1)

These are **review artifacts**, not application code. Nothing here was added to the
repository's `tests/` directory. They were executed against a throwaway `git worktree`
pinned at `46612f7`, never against the main working tree:

```sh
git worktree add /tmp/wt-46612f 46612f7
cp review/46612f/probes/comp1_findings_probe.rs /tmp/wt-46612f/tests/
cd /tmp/wt-46612f
cargo test --locked --test comp1_findings_probe -- --nocapture --test-threads=1
rm tests/comp1_findings_probe.rs
```

Captured output: [`../logs/probe_output.log`](../logs/probe_output.log).

Each test maps to one finding in [`../REPORT.md`](../REPORT.md):

| Probe | Finding | What it demonstrates |
|---|---|---|
| `f01` | C1-F01 | `push()` after `finish()` discards rows and returns `Ok` |
| `f02` | C1-F02 | a failed `concat` destroys buffered rows; `finish` then reports success |
| `f03` | C1-F03 | `filter`/`slice` retain the whole source buffer; `concat` retains N× |
| `f04` | C1-F04 | the weighted/0-column coalescer path retains 56× the fast path |
| `f05` | C1-F05 | `take` out-of-range: `Err`, silent success, or panic depending on shape |
| `f06` | C1-F06 | `concat`/`push` never validate the schema; columns dropped silently |
| `f07` | C1-F07 | `push` panics instead of returning `Err` on a fast-path schema mismatch |
| `f08` | C1-F08, C1-F09 | `validate()` accepts zero sizing; `spill_dir` doc contradicts its default |
| `f09` | C1-F10 | `rows_to_record_batch` skips type validation when `rows` is empty |
| `f10` | — (control) | 300 randomized trials confirming chunk order, weights and bounds ARE correct |
| `f11` | — (control) | 200 randomized 0-column trials confirming row counts are preserved |

The mutation probes are documented separately in [`mutations.md`](mutations.md); they were
applied to the worktree copy and reverted, and both the worktree and the main repository
were verified clean (`git status --short` empty) afterwards.
