# Phase 4B remediation report

## Verdict

The audited Phase 4B spill scope is ready for production on the validated Linux configuration, subject to the runtime limits described below. The full debug suite and both required release suites passed. Repository-wide formatting still returns exit 1 for differences inherited from HEAD, and Clippy reports existing warnings outside the changed paths.

All 28 original findings have executed verification. The closing changes add deterministic unit and SQL coverage for spill boundaries and cleanup. The 2 MiB stress runs cover 50+ MiB working inputs, 100,000 wide groups, and `LIMIT 50000 OFFSET 1000`. The corresponding 512 MiB reference runs assert zero spill. The original audit and the full evidence and decision log are retained. [Original audit](AUDIT_REPORT.md) · [Remediation state](REMEDIATION_STATE.md)

## Finding dispositions

| Original | Verified | Already resolved | Invalid | Blocked | Deferred | Newly tracked |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 28 | 28 | 0 | 0 | 0 | 0 | 0 |

R21 was already met by the implementation at audit time and had no corresponding finding. Interim test and integration failures are recorded in the state file.

## Requirement compliance

The evidence column identifies the accepted incremental gate by source fingerprint or revision. The final validation below covers the integrated tree.

| Requirement | Finding | Correction | Regression coverage | Evidence | Status |
| --- | --- | --- | --- | --- | --- |
| R01 · Bounded memory and lifetime | F-006, F-010, F-013–F-016, F-020–F-023 | Preserve query charges through handoffs, account for replay state and Arrow buffers, and release owned state at terminal transitions. | Concurrent reservation peaks, managed-read ownership, rejected final blocks, tight SQL budgets, and terminal cleanup. | `1994acee`, `493b4794`, `d2c6d620`, `43aa5f6d`, `b58f5487` | Met |
| R02 · Spill namespace and file lifecycle | F-011, F-012, F-022 | Lock each database namespace, restrict Unix permissions, and tie cleanup to the last file owner. | Configured database isolation, default permissions, orphan sweep, name uniqueness, and early drop. | `6df70bc`, `9a90d037`, `a1cc2cae` | Met |
| R03 · Keyed block codec | F-018 | Validate packed offsets and preserve keyed payloads while keeping keyed blocks out of CDC readers. | Typed bit-exact round trip, CDC rejection, and invalid index and fence checks. | `4c18b89`, `a1cc2cae` | Met |
| R04 · Run Format v1 | F-013, F-018, F-024, F-027 | Validate file sections, checksums and sort fences, reject invalid standalone append targets, and budget file-backed reads. | Standalone reopen, every CRC region, truncation, empty and zero-column runs, Bloom and block seek. | `4c18b89`, `035e8936`, `a1cc2cae` | Met |
| R05 · Merge modes and seek | F-013, F-016, F-017 | Retain RAM seek state and bound retained Z-set representatives and output through replay. | Mixed-source rewind, checked weight overflow, cancellation, hot prefixes, and fan-in two over 27 runs. | `59bf9df4`, `43aa5f6d`, `a1cc2cae` | Met |
| R06 · Radix routing | F-013 | Bound scatter and writer workspace and account for live indexes. | Exact partition assignments, empty-partition elision, and largest-first relief under pressure. | `1994acee`, `a1cc2cae` | Met |
| R07 · Execution errors and telemetry | F-027, F-028 | Report path and read-range context and reuse one query ID across eager and lazy SQL execution. | Truncated block diagnostics and per-query file-name attribution across the SQL seam. | `035e8936`, `cb512e3` | Met |
| R08 · Scheduler flush contracts | F-009, F-010, F-022 | Carry the stage-local stop position, drain downstream accepted rows, and bound flush output. | Chained flushes in push and pull, LIMIT before and during flush, and cancellation inside a flush. | `11767e2b`, `4f4b9375`, `a1cc2cae` | Met |
| R09 · Spool and replay | F-013, F-019 | Roll sequential runs at schema and weight changes and charge indexed replay. | Mixed spool weights, concurrent positional consumers, shared CTE, and ordered LIMIT/OFFSET. | `1994acee`, `d24aad9f`, `b58f5487` | Met |
| R10 · External sort | F-004, F-013, F-014, F-021 | Preserve exact key order across run transitions and reserve compaction and merge workspace. | Late dynamic keys, split flushes, and exact 50+ MiB ordered SQL sort. | `4f720d12`, `ec3b7bc8`, `b58f5487` | Met |
| R11 · TopK | F-004, F-014, F-021 | Retain exact keys and selected rows through fallback and preserve offset and limit. | Late dynamic TopK, long-key charges, and 50,000 rows with a 1,000-row offset. | `4f720d12`, `ec3b7bc8`, `b58f5487` | Met |
| R12 · Standard aggregation | F-005, F-015, F-021, F-023 | Merge exact signed integer and binary64 partials and reserve before replay mutations. | Floating reassociation, checked integer cancellation, and two 100,000-group typed differentials. | `df938384`, `493b4794`, `b58f5487` | Met |
| R13 · DISTINCT aggregate | F-005, F-006, F-015, F-023 | Partition full deduplication keys, bound reduction, and cancel at replay boundaries. | Hot groups, mixed ungrouped specs, and SQL COUNT/SUM/AVG DISTINCT at tight budgets. | `493b4794`, `d2c6d620`, `b58f5487` | Met |
| R14 · Weighted DISTINCT | F-015, F-021, F-023 | Isolate hot keys, retain exact signed pieces, and publish positive survivors. | Wide-key admission, signed-weight replay, and EXCEPT with verified survivor runs. | `493b4794`, `b58f5487` | Met |
| R15 · External Window | F-004, F-013, F-014, F-019, F-021 | Sort with stable partition and peer comparison rules and preserve schema and weights through spool transitions. | Dynamic window keys, weighted oversized replay, and partitioned SQL differential. | `4f720d12`, `ec3b7bc8`, `b58f5487` | Met |
| R16 · Oversized Window | F-007, F-008, F-014 | Bound the active frame and offset cache and evaluate selected rows with the same peer rules as RAM. | Tiny sliding frames, large offsets, selected error operands, oversized peers, and a 50+ MiB SQL partition. | `a611d6f5`, `ec3b7bc8`, `b58f5487` | Met |
| R17 · Grace build and probe | F-002, F-014, F-021 | Preserve ordered build history for fallback and size partitions against current headroom. | Known/mixed families, NULL keys, small pressure ratios, and exact 50+ MiB SQL joins. | `ca6c7cd`, `ec3b7bc8`, `b58f5487` | Met |
| R18 · Grace replay and skew | F-003, F-009, F-010, F-014, F-022 | Resume repartition and skew replay across bounded output and release the final owner. | Non-progress skew, scalar cardinality errors, chained SQL joins, and cleanup at EOF/LIMIT. | `4f4b9375`, `d94d41cf`, `ec3b7bc8`, `b58f5487` | Met |
| R19 · Join-kind semantics | F-001–F-003 | Share match evaluation across fallback and preserve residual NULL and scalar cardinality semantics. | Typed projected IN/NOT IN, Grace Mark EXISTS, mixed numeric keys, and later-block Single errors. | `ca6c7cd`, `d94d41cf`, `b58f5487` | Met |
| R20 · Spilled nested-loop joins | F-003, F-014 | Reserve decoded state and tile input while retaining match and cardinality state across blocks. | Explicit CROSS, non-equi joins, projected Mark, and later-block Single checks. | `d94d41cf`, `ec3b7bc8`, `b58f5487` | Met |
| R21 · Reusable plans and final SQL stage | None | Retain immutable plan descriptors and execution-owned state. | Materialized and streaming parity, plus fresh spill IDs for repeated prepared execution. | Original audit, `cb512e3`, `b58f5487` | Met |
| R22 · Storage and lifecycle documentation | F-027 | Document descriptors, checksums, keyed frames, and temporary-file ownership. | Documentation suite and normal standalone Format v1 reopen. | `035e8936`, final docs test | Met |
| R23 · Planned unit coverage | F-025 | Assert real contention, exact checksum regions, routing, merge, and scheduler behavior. | 281 execution tests at the targeted gate, with seven additional tests. | `a1cc2cae` | Met |
| R24 · SQL Sort and TopK differential | F-026 | Retain wide operands and compare exact ordered bits against a zero-spill reference. | Typed Sort and TopK plans, 50+ MiB, retired runs after reduction, and 50,000/1,000 LIMIT/OFFSET. | `b58f5487` | Met |
| R25 · SQL join differential | F-026 | Exercise planned operator kinds and identify eager build stages by their live run schemas. | Mixed numeric and NULL residuals, Mark and Cross, all-key skew, chained push/pull, and 50+ MiB inputs. | `b58f5487` | Met |
| R26 · SQL aggregate differential | F-026 | Retain 50+ MiB of wide keys and test grouped/ungrouped DISTINCT and weighted EXCEPT. | 100,000 groups, exact signed and unsigned boundaries, AVG across five types and MIN/MAX across nine. | `b58f5487` | Met |
| R27 · SQL window differential | F-026 | Keep width in window input and cover all required functions and frames. | Ordered partitions, ROWS/RANGE frames, and a single 50+ MiB partition. | `b58f5487` | Met |
| R28 · CTE and SQL hygiene | F-026 | Attribute the CTE run by schema and check cleanup at each terminal transition. | Shared CTE, normal EOF, early LIMIT, live reader cancellation, division by zero, early drop, orphan sweep, and a 64-byte SQL failure. | `b58f5487` | Met |

## Architecture and deployment

- Spill ownership resides in `src/exec/spill/{memory,manager,run_file,merge,hash_part}.rs`, with database and context wiring in `src/db.rs`, `src/exec/mod.rs` and `src/exec/spill/mod.rs`. Query allocations follow their owners, including Arrow buffers returned by spill readers. Namespace locks survive as long as a live manager or file needs them.
- `src/exec/pipeline/{scheduler,plan,mod,join,spool}.rs` and `src/sql/executor.rs` coordinate breaker, replay, and cleanup state. Both SQL execution modes use the same eager builder for required upstream stages. Grace probe resumes across bounded emissions with the scheduler applying stage-local stop and cancellation. The SQL stream releases its owned MVCC snapshot and execution state on EOF, cancellation, and errors.
- `src/exec/pipeline/{sort,window,agg}.rs`, `src/exec/pipeline/agg/{distinct_keys,exact_float_sum}.rs`, and `src/exec/vec_expr.rs` implement exact ordering, typed window and aggregate replay, and bounded admission. The regression changes at the final checkpoint are in six spill and scheduler unit modules and `tests/spill_tests.rs`.
- Keyed codec contracts are enforced in `src/cdc/{codec,log,mod}.rs`. Format v1 standalone files retain the same public layout. The private aggregate subtotal encoding and its reader-side index representation changed within ephemeral spills. This requires no durable database migration. A configured spill root now uses a database-specific child directory. Use a root whose path and ancestors the service trusts. [Storage format](../../docs/STORAGE_FORMAT.md) · [Execution](../../docs/EXECUTION.md)
- The integrated history also includes the separate CDC default change in `d6986c5`. `CdcConfig::enabled` defaults to false. Deployments that expect unconditional logical logging must set it explicitly. Durable slots and subscribed views can still enable recording. [CDC](../../docs/CDC.md)

## Final validation

Validated on Linux at HEAD `1cd4b6037eb8ebe580094000d856600cde8600cd` plus tracked source diff SHA-256 `b58f54871433d9677a91861a69c3b29f5b5bc8ec76e3fd6a4119d99464276444`.

Toolchain `rustc 1.95.0` and `cargo 1.95.0`. The fingerprint and tracked source status matched before and after the read-only Luna gate.

| Command | Exit | Result |
| --- | ---: | --- |
| `cargo build --locked` | 0 | Build passed. |
| `cargo check --locked --all-targets` | 0 | All targets type-checked. |
| `cargo clippy --locked --all-targets` | 0 | Existing warnings only, outside modified paths. |
| `cargo test --locked --all-targets` | 0 | 683 passed, including 447 unit and 236 integration tests. |
| `cargo test --locked --release --test spill_tests` | 0 | 13 passed in 17.10 seconds after the optimized build. |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 passed in 0.45 seconds after the optimized build. |
| `cargo fmt --all -- --check` | 1 | 153 inherited formatter hunks. The sole hunk in modified files is the `create_managed` call at `run_file.rs:528`. The exact text matches HEAD. |
| `git diff --check` | 0 | Whitespace check passed. |

Incremental milestones included spill-core codec and cleanup, scheduler and join replay, aggregate storage and 256 KiB repetition, F-016 mixed merge ownership, and F-025 and F-026 coverage gates. The F-025 gate passed 281 execution and 11 SQL spill tests. The final F-026 targeted gate passed all 13 SQL spill tests in 146.02 seconds with test checking, Clippy, scoped formatting, and whitespace checks. Each accepted source fingerprint and earlier failure is in the decision log. [Remediation state](REMEDIATION_STATE.md)

## Residual risks and limitations

- The hard cap covers tracked execution reservations. Total process RSS and live descriptor high-water were outside the final measurements. Conservative accounting of shared Arrow buffers can lead to earlier spilling at small target batch sizes. The wide RAM references used larger target batches and asserted zero spill.
- The active-window and indivisible-row limits can return `MemoryLimitExceeded` under configured caps. Hot merge prefixes can require repeated scans, with bounded output and the original checked addition order. Large spill runs still retain an index entry per block.
- The chained-join tests identify each eager build in the shared builder by inspecting live files through the pull entry point. The synchronous final probe reports query-wide spill. The CTE test identifies its producer independently from the join build. SQL cancellation coverage stops at a batch boundary while spill data is live. Lower-level tests cover cancellation inside a flush, merge, and aggregate replay.
- Crash-orphan sweep and standalone Format v1 reopen passed in the tested environment. Phase 5 interoperability, injected storage failures across a process crash, and non-Linux permission behavior remain outside this gate.
- The configured specialists were GPT-6.2 Sol with high effort for remediation and GPT-6 Luna with high effort for read-only validation. The host-selected orchestrator model and effort were unavailable for in-session attestation. When the host rejected creating and reusing a Luna thread for F-016 with `agent thread limit reached`, the orchestrator ran the read-only gates directly while the remediator paused edits. F-025, F-026, and the final suite used Luna.
