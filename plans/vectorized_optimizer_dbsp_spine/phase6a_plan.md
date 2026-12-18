# Phase 6A implementation plan for scoped CDC replication slots

**Status** — Proposed against `3f48105`. Implements [the specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) §§4, 8.1, 9, 11 and 12. [Phase 6B](phase6b_plan.md) builds durable view recovery on the shared history and retention guarantees established here. Read [CDC](../../docs/CDC.md), [storage layouts](../../docs/STORAGE_FORMAT.md) and [the A4 results](architecture_review_plan_A4_results.md) before changing persistence or enrollment.

**Acceptance scenario** — Replicate orders for tenant 42 excluding drafts, customers for tenant 42, and all currencies. Concurrently run a second slot for tenant 17. Move an order between tenants, change its status, delete a customer, then run a long sequence of commits matching neither slot. Each destination must equal the corresponding SQL result after bootstrap, resume and crash replay. Both consumers must be able to acknowledge the unrelated traffic. A raw reader and DBSP must still see complete changes.

## Boundaries and existing code

| Existing behavior | Change |
| --- | --- |
| [Slot type](../../src/cdc/mod.rs) and [manifest](../../src/cdc/manifest.rs) persist an optional table ID list and a timestamp. | Persist a generation, immutable subscription, schema bindings and bootstrap status. |
| [Database enrollment](../../src/db/cdc.rs) drains in-flight commits. Snapshot creation returns an unrestricted `OwnedTransaction`. | Keep atomic enrollment and return a scoped, read-only snapshot that shares the tail predicate. |
| [Log reader](../../src/cdc/reader.rs) skips empty matches. The public path moves the cursor before decoding. The admitted path in [the codec](../../src/cdc/codec.rs) can skip unrelated table blocks. | Share bounded frame decoding, make reads retryable and expose batches and verified progress to external slots. |
| [Retention](../../src/cdc/log.rs) uses durable acknowledgements and in-memory view pins. Acknowledgements currently identify a slot by name alone. | Validate generation and delivered progress, retain segment-level GC and make history coverage explicit across restarts. |

Keep a single complete base-table log. Recording is active for a slot even if its predicate always evaluates to false and `cdc.enabled` is false. Exclude predicate evaluation from mutation buffering, WAL assembly, Stage 3, crash projection and internal DBSP reads. Never create a filtered log, per-slot row index, circuit or spine. A slot saves output bandwidth. It still reads shared frames and can retain whole segments.

## P6A.1 — Define the public contract and v1 durable state

**Files** — `src/cdc/{mod,manifest,log}.rs`, new `src/cdc/subscription.rs`, `src/db/cdc.rs`, `src/error.rs`, `src/lib.rs`.

Implement the two base-table variants of §9.4's `CdcSubscription` plus `CdcTableSubscription`, `CdcSlot` and `CdcReadEvent`. Use a dedicated `CdcSlotReader` for durable subscriptions. Preserve batch-only `CdcReader` for ad-hoc base reads, live view output and internal DBSP. Update existing durable callers and examples in place under the repository's v1 policy.

```rust
let scope = CdcSubscription::Tables(vec![
    CdcTableSubscription {
        table_id: orders,
        predicate: Some("tenant_id = 42 AND status <> 'draft'".into()),
    },
    CdcTableSubscription {
        table_id: customers,
        predicate: Some("tenant_id = 42".into()),
    },
    CdcTableSubscription { table_id: currencies, predicate: None },
]);
let (slot, snapshot) = db.create_cdc_slot_with_snapshot("tenant_42", scope)?;
```

1. `AllTables` follows future base tables. For a fixed set, sort by ID and reject empty lists, duplicates, unknown IDs and empty predicate strings. `None` selects all rows of that table. Persist the original SQL separately from compiled expressions. These variants apply to base tables only.
2. Persist a checked, nonzero generation allocator in the checksummed CDC manifest. Allocate and publish a new generation in the same manifest update as creation. Never recycle it after DROP or reopen. Reject exhaustion. Use `(name, generation)` for bootstrap completion, acknowledgement, DROP and destination receipts. Revalidate after blocking waits and before returning slot data. Old handles cannot mutate a new slot with the same name.
3. Replace the old slot record in Format v1. Encode bounded name, generation, durable cut, bootstrap state, scope tag and sorted per-table records. Each record includes the ID, predicate presence, SQL bytes and enough original schema metadata to rebind after DDL, including referenced column positions, names, types, nullability and immutable defaults. Store the schema version and a validated prefix description. Persist neither Arrow buffers nor process-local expression objects.
4. Use a distinct v1 layout identifier, checked little-endian lengths, bounded decoding, exact consumption and the existing CRC and atomic manifest publication protocol. Update minimum sizes, corruption offsets, inspection and golden fixtures. Reject invalid tags, impossible generations and oversized counts before allocation. Include the continuity fields from P6A.5 in the same layout. Ensure every manifest rewrite preserves unrelated slots, pins and segment metadata.
5. Keep `create_cdc_slot(name, from_commit_ts, subscription)` for an existing compatible baseline. Start at the inclusive timestamp after checking coverage. Initialize the bookmark to the preceding cut and reject starts beyond the next possible commit. A changed scope requires a new generation and snapshot. Do not copy the previous acknowledgement to the new generation.

**Gate** — Reopen all-table, table-only and mixed subscriptions. Exercise failed manifest writes, DROP/recreate, stale handles, malformed definitions, corrupt lengths and generation exhaustion. Verify that a failed creation leaves no visible slot and a failed acknowledgement releases no history.

## P6A.2 — Bind deterministic predicates once per schema

**Files** — `src/sql/binder/{preprocess,expr,scope}.rs`, `src/sql/ir/`, `src/exec/vec_expr/`, `src/cdc/subscription.rs`.

- Parse exactly one scalar expression with full input consumption, existing token limits and `crate::stack` accounting. Use a single-relation scope from the supplied table ID. Resolve names with SQL folding and quoting. Require a Boolean result and reject unsupported syntax before publishing a slot. Compile via the existing typed expression lowering to `VecExpr`.
- Support comparisons, ranges, constant `IN`, null predicates, Boolean operators and deterministic scalar operations supported by both paths. Preserve SQL evaluation order, three-valued logic, float ordering and checked errors. Reject parameters, `_row_id`, other relations, subqueries, aggregates, windows and volatile functions. Avoid per-row parsing and scalar row conversion.
- Capture schema stamps before compilation and revalidate under the enrollment gates. On reader open, rebuild from the saved binding and check the recorded table identity and compatible column prefix. Cache only validated mappings. An unrelated slot with an unusable predicate must not prevent internal recovery. Report binding errors for that slot and never fall back to all rows. Fail manifest corruption at the codec boundary.
- Use explicit source ordinals and types for historical frames. Reuse the validation rules in `normalize_delta_to_schema`. Synthesize missing predicate operands from proven append-only defaults or NULL. If the required historical mapping cannot be established, reject that history and require a compatible bootstrap. Preserve the recorded schema and full width in the emitted batch. An added column appears in the destination through ordered DDL.
- Emit selected table DDL regardless of row predicates. DROP terminates that ID with one lifecycle event and no synthetic row deletions. Keep enough binding metadata to consume retained pre-DROP frames even after reopen. A fixed subscription never follows a reused table name.

**Gate** — Compare the bound predicate with SQL `WHERE` on NULLs, signed zero, NaN, long strings and binary values, constant predicates, short-circuited errors and compatible schema versions. Exercise a dropped table, same-name replacement and a historical frame predating a defaulted column.

## P6A.3 — Filter complete signed transactions on read

**Files** — `src/cdc/{reader,codec,segment}.rs`, `src/exec/batch.rs`, `src/exec/vec_expr/` and the shared selection kernels. Reuse the behavior of [DBSP linear filtering](../../src/dbsp/circuit/linear.rs) without requiring a DBSP circuit.

1. Extract a single-frame read operation from `next_batch_admitted`. Validate frame bounds and checksum, skip unrelated table block decoding and return the examined timestamp even when nothing matched. Keep the existing internal batch adapters, including `next_batch_through`. A slot must be able to stop after bounded work even if no selected table occurs.
2. Bind table-level pruning before decode. Evaluate each selected predicate against consolidated signed Arrow data. Retain SQL TRUE rows. Apply the same selection to every column, validity bit and weight. Preserve duplicates as their original signed multiplicities. Omit empty entries. Keep DDL in order and return at most one complete matching `CdcBatch` with the original `txn_id` and `commit_ts`, including all selected tables and chunks.
3. Use active rows and Arrow kernels. Reserve frame bytes, decoded owners, masks, gather buffers and output overlap through the database memory manager. Forward safe identity owners. For a partial selection, materialize dense results once at the external boundary. Ensure exported buffers cannot expose excluded bytes through offsets, validity padding, view backing buffers or page aliases. Repack variable-width payloads as needed and measure these copies. Preserve reservations through the last alias.
4. Stage physical position, local schema updates and output together. Commit reader advancement only after the whole frame succeeds. On decode, predicate, cancellation or allocation failure, restore the segment offset and DDL state or invalidate the reader explicitly. Retry pressure at the same commit. A permanently oversized transaction returns a typed error without partial delivery or acknowledgement.
5. Do not look up current base rows to determine membership. For a single update the following cases follow directly from the signed inputs. Test the same rules against already consolidated multi-step transactions.

| Before satisfies predicate | After satisfies predicate | Output |
| --- | --- | --- |
| Yes | Yes | `-old`, `+new` unless they cancel |
| Yes | No | `-old` |
| No | Yes | `+new` |
| No | No | No row delta |

**Gate** — Compare two overlapping filters with independent Rust bags and the unfiltered CDC stream. Test rollback, net-zero commits, same-row repeated updates, updates across tenants, multiple chunks, late errors in the second table and retry with no lost or duplicated entries. Verify every public output buffer with excluded sentinel values, including long byte views.

## P6A.4 — Bootstrap the selected rows at a single cut

**Files** — `src/db/{cdc,txn}.rs`, `src/exec/mod.rs`, new scoped snapshot adapter, `src/cdc/manifest.rs`.

1. Under `checkpoint_gate.read() → commit_ddl_gate.write()`, revalidate the plan and freeze the selected table IDs and schemas, including the then-current set for `AllTables`. Arm recording before publication. Use the existing short sequencer section to begin the read transaction at `S`. Preserve the `CdcConsumerRaced` check for transactions begun while recording was idle.
2. Persist the generation in a pending-bootstrap state pinned at `S`. Release the sequencer before manifest I/O and both gates before scanning. On creation failure finish the read transaction and unwind provisional resources. The initial cut is a retention boundary. It is not proof of destination installation.
3. Wrap the owned snapshot in `CdcSnapshot` exposing only scoped streaming and completion. Enumerate the frozen schema and stream each selected table once, including empty tables. Restrict to MVCC-visible rows at `S` before evaluating fallible predicates. Project the frozen width across concurrent `ADD COLUMN`. Apply exactly the tail predicate and output qualifying rows at unit weight. Use PAX pushdown only with proven equivalence and residual checks.
4. Finish the read transaction promptly after the complete scan or on cancellation. Return a generation-bound completion handle only on success. After installing the snapshot and receipt durably at the destination, the caller completes the bootstrap. Verify that the required tail remains available and atomically mark the slot ready. `open_cdc_slot` refuses pending generations and starts a ready one at `S + 1`.
5. An interrupted or expired bootstrap requires dropping the pending generation and starting a fresh snapshot. Expose pending status on listing and allow administrative cleanup. If completion returns an uncertain outcome, inspect the durable generation and state on reopen. Never resume from an incomplete snapshot.

**Gate** — Pause after taking the snapshot and commit changes on both sides of the predicate, including DDL. Compare snapshot plus tail with filtered SQL at the same head. Test callback errors, cancellation, concurrent vacuum, a crash before and after completion, retention eviction during a slow scan and release of the MVCC pin.

## P6A.5 — Report verified progress and protect history

**Files** — `src/cdc/{reader,log,manifest}.rs`, `src/db/{mod,cdc,checkpoint}.rs`, `src/mvcc/txn.rs`, `src/wal/{record,recovery}.rs` and `src/page/meta.rs` for the recovered commit boundary.

### Reader and acknowledgement protocol

| Position | Meaning |
| --- | --- |
| Examined | Highest continuous cut whose frames were successfully processed or whose absence was verified. Private lookahead cannot advance delivery. |
| Delivered | Highest cut returned by a complete `Batch` or `Progress` event. |
| Acknowledged | Cut durably recorded in the manifest after the destination commits all preceding matching changes. Only this slot position participates in GC. |

- Implement `next_event()` and `next_event_blocking(timeout)`. A matching batch covers preceding fully skipped commits. With only unmatched traffic, return `Progress { through_commit_ts }` at a bounded frame or byte interval and when caught up. Cap work by a sampled frontier to prevent starvation. Check the original deadline and cancellation between frames. Suppress duplicate progress and use the existing condition variable when idle. Close and DROP must wake waiters.
- Return a matching batch before any progress covering it. A timeout, error or empty poll cannot certify a gap. In particular, avoid relying on the current blocking loop, which waits for a matching batch even if many unmatched frames were examined.
- Expose `reader.ack(through_commit_ts)` on the generation-bound reader. For a bounded implementation accept the latest returned boundary and idempotent repeats of the durable cut. Consumers may process several events and acknowledge the latest only after all are durable. Reject future, stale-generation and regressing acknowledgements. Revalidate under the log mutex and persist the candidate slot and GC plan before making changes visible. Replace the unchecked name-only acknowledgement path, including any public `CdcLog` bypass.
- Store a destination receipt keyed by `(slot_name, generation, commit_ts)` in the same transaction as the replicated data or DDL. Persist progress after all earlier destination writes. A crash before acknowledgement can redeliver data. On resume deduplicate using the receipt. Subscribers sharing one generation share a bookmark and must coordinate their destination.

**Example** — The last returned matching batch is 100. Commits 101–120 are examined successfully with no matches. A progress event through 120 permits acknowledgement at 120 after applying 100. If predicate evaluation fails at 121, the reader must not certify 121 or anything later. Reopening resumes at 121. A second slot at 80 can still pin the same files.

### Shared recovery and retention contract for 6B

1. Preserve slot pins through startup sanitization and WAL projection, including the first-frame recording floor. Track the inclusive retained minimum separately from the interval of continuous recording. Re-arming after a period with no recording must not advertise incomplete history. Share one coverage check for creating, opening and consuming intervals, bootstrap completion and future view recovery. For a nonempty interval `(C, H]`, equality of `C + 1` with the inclusive floor is safe.
2. Distinguish the published committed head from reserved timestamps and the last frame. Audit `TxnManager::new_for_database` and `recover` for DDL-only, empty and aborted tails. Retain the committed cut through the v1 WAL checkpoint and meta image where required. Fold in valid committed transactions and paired `LogicalDdl` records. Expose a verified frontier only after projection and coverage checks. Never infer that an absent frame was empty from timestamps alone.
3. Preserve retryable projection failures and the WAL needed for repair. Before forgetting a permanent gap or projecting past it, persist a conservative `reseed_through` cut in the CDC manifest. When the head is unknown, persist a pending gap flag until recovery supplies it. Clear a pending recoverable tail loss only after proving WAL refill. Reject a required interval crossing permanent loss, including after a second crash. A recoverable gap blocks progress until repaired.
4. Compute base GC from all durable base-slot acknowledgements, including pending bootstrap cuts, and all independent view pins. Retain the existing persist-before-unlink order, hard retention cap and `CdcSlotExpired` behavior. Forced eviction cannot be waived because a filter usually matches nothing. Reject attempts to acknowledge unexamined missing history. MVCC vacuum remains independent of slot acknowledgements.
5. Keep admitted frame decoding and coverage checks reusable without constructing an external slot. Phase 6B adds provisional startup pins and durable checkpoint pins to the existing seed and async pins. It owns view reseeding. Phase 6A owns external generation invalidation and re-bootstrap.

**Gate** — Reopen after matching and progress-only acknowledgements. Rotate during projection, force expiry, fail a GC manifest write, interrupt permanent gap handling twice and verify no skipped data. Check concurrent DROP/recreate while a reader blocks and while an older generation acknowledges.

### Shared slot lifecycle for [Phase 6C](phase6c_plan.md)

- Keep name allocation, checked generations, pending completion, destination receipts and stale-handle checks independent of the source. Store each subscription behind a validated tag. Reject unsupported tags in 6A. Phase 6C adds `View` with its own immutable ID, output epoch, schema and predicate (§10.5).
- Let the source supply its snapshot, coverage, read frontier, wakeups and retention checks. A 6A snapshot owns an MVCC transaction and emits unit weights. A 6C snapshot owns immutable view output and preserves multiplicities. Reuse the Boolean binding and weighted selection kernels across both.
- In 6C dispatch from the durable descriptor before opening a reader or validating an acknowledgement. Never pass a view slot to the base decoder or include its bookmark in base GC, gap handling or expiry. Retain all source records on manifest rewrites. Continue rejecting `ViewZSetDelta` in the base codec.

## P6A.6 — Verification and handoff

| Suite | Required evidence |
| --- | --- |
| [CDC](../../tests/cdc_tests.rs) | End-to-end bootstrap, historical start, table-only and all-table subscriptions, overlapping filters, DDL, membership changes and no-match progress. Reuse the existing slot durability and enrollment races. |
| [Recovery](../../tests/recovery_tests.rs) | Reopen after data and progress delivery, destination commit before acknowledgement, incomplete bootstrap, torn manifest writes, WAL projection, forced eviction and a second crash. Validate generation, definitions and exact resume position. |
| [Database unit tests](../../src/db/tests.rs) and [concurrency](../../tests/concurrency_tests.rs) | Pause enrollment, snapshot scan, decode, acknowledgement and GC with deterministic hooks. Verify writers continue during snapshot and filtering, barriers remain responsive, and readers wake on shutdown. |
| [Differential matrix](../../tests/differential_matrix_tests.rs) and [DBSP](../../tests/dbsp_circuit_tests.rs) | Compare a filtered snapshot plus signed tail with SQL after each committed mutation. Run a restrictive slot alongside unfiltered readers, sync and async views. Check all changes reach the internal paths. |
| Codec, binder, reader and expression unit tests | Reject malformed records and unsupported predicates. Exercise lost history, low memory, late errors, sparse selection, buffer ownership and signed weight alignment. |

**Performance** — With recording active in both cases, compare zero, one and several overlapping slots on the same mutation sequence. Measure commit latency, logical bytes and group syncs separately from reader CPU, frame bytes read, blocks decoded, rows selected, output bytes, scratch and retention. Verify no per-slot predicate dispatch on commit. Demonstrate Arrow kernel use and safe reuse, with explicit reasons for gathers. Measure a highly selective slot and one that never matches. Defer column-only decoding, segment summaries, Bloom pruning and shared evaluation until evidence justifies them.

**Scope** — The scoped API controls its own output. An application granting unrestricted database, raw CDC or file access still grants access outside a subscription. Document this boundary. Authorization, wire transport, online subscription migration, column redaction and cross-table predicates are outside this phase.

**Documentation** — Update [CDC](../../docs/CDC.md), [Rust API](../../docs/RUST_API.md), [storage format](../../docs/STORAGE_FORMAT.md), [operations](../../docs/OPERATIONS.md), [errors](../../docs/ERRORS.md), [configuration](../../docs/CONFIGURATION.md), crate exports and examples. Replace the existing name-only acknowledgements and unrestricted snapshot example. Cover bootstrapping, durable destination receipts, expiry, DDL and recovery. Update [the identifier gate](../../tests/docs_tests.rs) for removed public names.

Run from the repository root. Verify local disk and available space first. Substitute another local directory if `/var/tmp` is NFS or tmpfs.

```sh
findmnt -T /var/tmp -o TARGET,FSTYPE,AVAIL
work_dir="$(mktemp -d /var/tmp/fdb-phase6a.XXXXXX)"
export TMPDIR="$work_dir" CARGO_TARGET_DIR="$work_dir/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2

cargo test --locked --lib
cargo test --locked --test cdc_tests --test recovery_tests --test dbsp_circuit_tests
cargo test --locked --test differential_matrix_tests --test docs_tests
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
git diff --check
```

**Exit criterion** — Both example replicas remain correct after restart and predicate crossings. A consumer with no matches can release retained segments safely. Internal DBSP readers remain independent of external scopes. Phase 6B can use the coverage, pin and admitted decoder APIs without depending on an external subscription.
