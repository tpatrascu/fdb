# Phase 6A agent handover

The [scoped CDC implementation](phase6a_plan.md) is **complete, including P6A.6**. The [results](phase6a_results.md) hold the review findings, evidence and open limits. The next phase is [6B](phase6b_plan.md).

## Working tree

The work is uncommitted on `main` at `3f48105`. Start with `git status --short` and `git diff --stat`. Read the untracked files too, especially [subscription.rs](../../src/cdc/subscription.rs), the results and this handover. The [spec](../../specs/vectorized_optimizer_dbsp_spine_spec.md) and three Phase 6 plans were already changed or untracked before this implementation. Preserve them. Leave durable view checkpoints (6B) and view-output slots (6C) for their own phases.

## Code map and invariants

| Area | Where to resume | Invariant |
| --- | --- | --- |
| Enrollment and bootstrap | [Database CDC API](../../src/db/cdc.rs), [subscriptions](../../src/cdc/subscription.rs) | `AllTables` or immutable table IDs with optional SQL predicates. Snapshot and pending slot share a cut. Install the destination durably before calling `CdcBootstrap::complete`. |
| Binding and delivery | [binder](../../src/sql/binder/preprocess.rs), [reader](../../src/cdc/reader.rs) | Compile against saved schemas. Apply the predicate independently to signed images. Skip unrelated blocks, detach partial output and retain memory charges on Arrow aliases. Advance only after the whole frame succeeds. Raw CDC and DBSP continue to see the full log. |
| Lifecycle and retention | [log](../../src/cdc/log.rs), [manifest](../../src/cdc/manifest.rs) | Validate generations on waits, completion, acknowledgement and drop. Acknowledge delivered batches or verified progress only. Even a no-match subscription pins full segments until acknowledgement or forced expiry. |
| Recovery | [database open](../../src/db/mod.rs), [checkpoint](../../src/db/checkpoint.rs), [WAL recovery](../../src/wal/recovery.rs), [meta](../../src/page/meta.rs) | Distinguish committed head, last frame, recording floor, retained floor and permanent loss. Include paired DDL and committed empty transactions. Preserve WAL for repairable gaps. `discard_after` cuts the log to the recovered head before anything projects or appends. |

The public slot API and v1 layouts changed intentionally. Use fresh databases. The `FDSM` manifest stores slot bindings and generations. A separate checksummed `generation.floor` prevents reuse after manifest loss. The WAL checkpoint and meta page retain the committed cut. See [storage format](../../docs/STORAGE_FORMAT.md) and the [consumer example](../../docs/CDC.md).

## Remaining actions

1. Commit the work when asked. Include the untracked `src/cdc/subscription.rs`.
2. In 6B, run view recovery after `discard_after` and `resolve_history`. A durable view checkpoint above the recovered head has the same problem as a slot acknowledged above it.

## Reproduce locally

The checkout is on NFS and `/tmp` is tmpfs. Keep database files on local disk. Reuse the existing build directory on this machine after checking space and filesystem type. On a new machine choose an equivalent local directory.

```sh
findmnt -T /var/tmp -o TARGET,FSTYPE,AVAIL
export TMPDIR=/var/tmp/fdb6a-work
mkdir -p "$TMPDIR"
export CARGO_TARGET_DIR="$TMPDIR/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets --no-fail-fast
CARGO_BUILD_JOBS=2 CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 cargo test --locked --release --test concurrency_tests
git diff --check
```

The release overrides limit resource use. Shell variables must be set in the same shell as each command, otherwise builds and test databases land on NFS and tmpfs.
