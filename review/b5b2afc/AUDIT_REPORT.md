# A1 audit · execution memory ownership

## 1. Executive summary and verdict

**Needs Remediation** · 10 High, 6 Medium, 2 Low. No Critical finding.

A temporary reservation failure in optional CDC coalescing can permanently stop async refresh. Raw merge and spilled scalar joins can return memory to the global budget while Arrow aliases remain live. A widening projection can transfer a fraction of its footprint to a sink, which can then retire the next batch’s charge. Several DBSP paths continue allocating after hard admission failures. These defects invalidate the A1 memory guarantee even when the reported peak stays within the configured limit.

The main successful changes are independent key and payload reservations on keyed merge output, removal of OLAP custom buffer wrappers, and direct transfer of exclusive dense batches. The remaining failures cluster around derived arrays, bare Arrow aliases and spill fallback.

**Scope.** Reviewed the A1 change `ef56b52..b5b2afc` as it survives at `main` HEAD `e9749bf`. All locations below use HEAD line numbers. Compared with the parent for attribution and with A2 for superseding changes. Findings tagged **missing-req** identify explicit A1 obligations left incomplete. F-016 covers the corresponding test gaps. No unrelated pre-existing defects or A2-only changes are scored. Reviewed source and tests only.

## 2. Subsystem slice map

Two parallel, disjoint read-only reviews followed by cross-module tracing. All 23 files were modified. There were no additions, deletions or renames. Counts are additions/deletions in the target commit.

| Slice | Files | Changed lines | Assigned requirements |
|---|---:|---:|---|
| S1 · Ownership and OLAP | 11 | +2,065 / −340 = 2,405 | R01–R06, R10–R13, R18 |
| S2 · Spill, spine, DBSP and CDC | 12 | +1,763 / −501 = 2,264 | R07–R09, R14–R17, R19 |
| Total | 23 | +3,828 / −841 = 4,669 | R20–R21 checked across both |

| Slice | File | + | − |
|---|---|---:|---:|
| S1 | `src/exec/batch.rs` | 915 | 20 |
| S1 | `src/exec/mod.rs` | 19 | 1 |
| S1 | `src/exec/spill/memory.rs` | 306 | 23 |
| S1 | `src/exec/pipeline/agg.rs` | 44 | 13 |
| S1 | `src/exec/pipeline/join.rs` | 260 | 141 |
| S1 | `src/exec/pipeline/scan.rs` | 14 | 5 |
| S1 | `src/exec/pipeline/scheduler.rs` | 3 | 3 |
| S1 | `src/exec/pipeline/sort.rs` | 365 | 73 |
| S1 | `src/exec/pipeline/spool.rs` | 75 | 26 |
| S1 | `src/exec/pipeline/window.rs` | 59 | 31 |
| S1 | `src/sql/executor.rs` | 5 | 4 |
| S2 | `src/db.rs` | 2 | 2 |
| S2 | `src/dbsp/circuit.rs` | 331 | 118 |
| S2 | `src/dbsp/ops/agg.rs` | 150 | 29 |
| S2 | `src/dbsp/ops/join.rs` | 237 | 55 |
| S2 | `src/dbsp/ops/mod.rs` | 143 | 39 |
| S2 | `src/dbsp/ops/window.rs` | 177 | 51 |
| S2 | `src/dbsp/view.rs` | 146 | 29 |
| S2 | `src/exec/spill/merge.rs` | 126 | 54 |
| S2 | `src/exec/spill/mod.rs` | 3 | 2 |
| S2 | `src/exec/spill/run_file.rs` | 18 | 13 |
| S2 | `src/exec/spill/spine.rs` | 287 | 109 |
| S2 | `tests/dbsp_circuit_tests.rs` | 143 | 0 |

Database subscription error propagation, spill exports and SQL schema alignment were reviewed with their adjacent subsystems. `hash_part.rs` is absent from A1. Its direct staging contract was traced solely to check R11.

## 3. Requirement compliance matrix

The numbered checklist follows the [plan](../../plans/vectorized_optimizer_dbsp_spine/architecture_review_plan.md) at lines 142–232 and 515–555. R01–R19 cover A1 and invariants 1–3, including N-001, F-006, F-007/F-008 and NEW-A from Part IV. “Met” is source-level evidence. Runtime gates remain unverified.

| Req ID | Requirement | Slice | Status | Finding IDs |
|---|---|---|---|---|
| R01 | Explicit constructors, public payload/weight reads, private non-default ownership, safe attachment including bufferless batches | S1 | Met | — |
| R02 | Stage fresh batches once, absorb exclusive dense charges, admit bounded copies for shared, sparse, foreign or pinned inputs | S1 | Partial | F-004, F-005, F-011 |
| R03 | Preserve only actual aliases across slice, filter, take, project, negate, limit and schema alignment | S1 | Partial | F-003, F-004, F-012 |
| R04 | Logical sizing and right-sizing of views, fixed, Boolean and weight slices above 2× and 4 KiB | S1 | Met for oversized uncharged inputs | F-005 covers copy admission |
| R05 | Clamped relabeled split, transfer without global churn, per-query accounting, soft admit and OLAP/spine/CDC telemetry | S1 | Met for primitives | — |
| R06 | 4 MiB default, 16 KiB minimum, 4,096-row default, byte and row coalescing | S1 | Partial | F-014 |
| R07 | Independent merge keys through prefix iteration, payload-only readers skip output key creation | S2 | Partial | F-013 |
| R08 | Retained reads avoid wrappers, only memory runs pin buffers, single-charge compaction and bufferless anchor | S2 | Partial | F-003, F-018 |
| R09 | Continuous admission through both memory builders, unkeyed staging, oversized spill, merge and disk writer | S2 | Partial | F-003, F-008 |
| R10 | Remove unconditional sort detach, borrow direct flush and stage dense inputs without copying | S1 | Partial | F-005, F-016 |
| R11 | Stage TopK, window, CTE, spool, hash and nested-loop builds, DISTINCT and radix writer | S1 | Partial | F-004, F-011, F-012 |
| R12 | Transfer all five finalization paths and close all six release-before-spill windows | S1 | Partial | F-005, F-009, F-012 |
| R13 | Admit nonempty ResultBuffer and StageStepper queues and pending input | S1 | Missing | F-010 |
| R14 | Byte-bound linear scan, filter, project and union, release last references, consume Values once | S2 | Partial | F-004, F-007, F-015 |
| R15 | Admit expander, group state/output, join tiles, window callbacks and prefixes before allocation | S2 | Partial | F-006 |
| R16 | Pre-admit subscriber rings and async burst workspace with correct lifetimes and error handling | S2 | Partial | F-001, F-002, F-017 |
| R17 | Five chained RAM compactions, exact prefix-only bytes, unweighted bufferless pinned and charged lifetime tests | S2 | Partial | F-016 |
| R18 | Count actual copies on PAX, direct flush and seven real spilled-spool consumers, enforce ≤1.25× peak and cleanup | S1 | Partial | F-016 |
| R19 | Verify wide scan, fan-out, expansion, spill callback, coalescing and ring admission under cap | S2 | Partial | F-016 |
| R20 | Build, all targets, lint, release concurrency, docs, 60 loaded spill runs and five parallel spill/circuit repeats | Both | Unverified by request | — |
| R21 | Preserve PAX, WAL and CDC frame layouts, synchronous runtime and Phase 6/7 boundaries | Both | Met in target diff | — |

**Workstream boundaries.** The remaining plan items are assigned to later milestones. Each row includes that milestone’s verification gate and Part IV items. None is scored against A1.

| Req ID | Requirement | Slice | Status | Finding IDs |
|---|---|---|---|---|
| R22 · A2 §§1–5 | Run index and descriptor, managed reopen, FD cache, atomic staging, wide weights, key validation, merge, hot prefixes and stats. Invariant 4, F-014, F-017–022, F-025 writer, F-026, NEW-B | — | Separate HEAD commit | — |
| R23 · A3 §§1–5 | Type lattice, codecs, joins and residuals, windows, exact aggregates, structural explanation, bootstrap, SQL and dependencies. Invariant 5, F-010, F-012–013, F-015, F-021 operators, F-027–029, F-032 | — | Outside target | — |
| R24 · A4 §§1–5 | Publication, flush, enrollment, off-gate seeding, stamps, lock ordering, CDC manifest and rotation, streaming WAL, cancellation. Invariant 6, F-011, F-025 view, F-034, F-043, NEW-C/D | — | Outside target | — |
| R25 · A5 §§1–3 | Worker pool, scan and operator copy reductions, key reuse, byte targets everywhere, benchmarks and wide stress. Shared F-006 follow-up | — | Outside target | — |
| R26 · A6 §§1–3 | Mechanical module splits, stack safety, lint and docs cleanup, five-surface differential oracle, HTAP, fault, fixture and concurrency gates. F-030–031, F-033, deferred recursion N-001 | — | Outside target | — |

## 4. Canonical findings

### F-001 · A failed optional concat terminates async refresh

**High / High / concurrency / R16**  
**Location** `src/dbsp/view.rs:1590–1622,1641–1647,1744–1752,1050–1059`

**Issue and scenario.** Two individually processable commits enter one burst. An OLAP worker consumes the remaining workspace before concatenation. Even after it releases memory, this view stops advancing and waiters see a terminal error.

**Evidence.** The reader advances for both commits. The new concat reservation uses `try_grow(...)?`. Its error reaches `record_async_error`, fails the CDC hub, sets `last_error` and breaks the worker loop before publication.

**Fix and test.** Reserve concat workspace before accepting another frame or keep replayable frames and fall back to smaller bursts. Gate the worker before concat, hold competing bytes, then release them. Check ordered, exactly-once application, watermark and subscriber health.

### F-002 · Rejected CDC inputs remain live outside the budget

**High / High / bug / R16**  
**Location** `src/dbsp/view.rs:1486,1576–1610,1712–1741,1770–1774`

**Issue and scenario.** A first frame larger than free memory is processed anyway. A following over-budget frame can remain resident throughout the current step.

**Evidence.** `first_admitted` only gates further coalescing. The worker always clones the first delta into the map. A single batch bypasses concat admission. Lookahead decodes before checking size, and rejection stores a bare `pending_batch`, sometimes after explicitly shrinking its charge. The original `first` also retains aliases when concat shrinks input bytes.

**Fix and test.** Admit decoding and retained frames, move entries instead of cloning, and keep a reservation with pending data or preserve a replay position. Pause after lookahead with an oversized second frame and separately deny the first reservation. Account for all still-live inputs.

### F-003 · Removing buffer pins exposed raw merge and scalar join aliases

**High / High / integration / R03, R08, R09**  
**Location** `src/exec/spill/merge.rs:374–378,459–471,1068–1075,1159–1197`, `src/exec/pipeline/join.rs:2683–2698,4282–4302,5612–5626`, `src/exec/spill/run_file.rs:3307–3319`

**Issue and scenario.** At the last row of a disk block a competing reservation can reuse the decoded payload’s budget before the raw gather reads it. A buffered scalar join result can likewise outlive the charge for a long string on its build side.

**Evidence.** A1 moved the custom buffer owner to `ExecBatch`. Raw picks retain only `RecordBatch` clones. Clearing the cursor drops both charge handles before interleave. Single-join output clones left columns and uses Arrow take on the right, then emits `ExecBatch::new`. Arrow 60.2 `take_byte_view` clones the data-buffer Arc. The local read owner expires on return. This is a charge lifetime error. Arrow keeps the data valid.

**Fix and test.** Preserve owners through gather and across emitted aliases, or admit independent output copies. Pause a one-block raw merge before gather and hold a spilled Single result beyond tile cleanup. A competing claim on those live bytes must fail.

### F-004 · Derived batches can carry only the old input charge

**High / High / bug / R02, R03, R11, R14**  
**Location** `src/exec/batch.rs:242–264,362–372,534–568,750–754,784–815,856–860,891–909,1355–1365`, `src/exec/pipeline/spool.rs:290–299,881–890`, `src/dbsp/circuit.rs:457–469,705–715`

**Issue and scenario.** Project a charged integer batch to the original column plus several computed columns. The wider result can enter a retaining sink for the original price. Spilling it can also subtract a later batch’s charge.

**Evidence.** One shared column or retained weights preserve the old reservation. Negation can add a weight vector. DBSP projection always derives ownership. The sole-owner staging check guards only against excessive parent size, then absorbs the old amount. Spool retirement and batch splitting use the wider measured size against a pooled reservation. Clamping hides the shortfall. In the other direction, partial filters and takes assume sharing from the view type alone, even for entirely inline strings. A borrowed zero-length slice marks itself uncharged while Arrow slices can still retain parent value and weight buffers.

**Fix and test.** Account for newly allocated buffers separately, reconcile before transfer and retire each batch’s actual charge. Stage a mixed projection followed by a second batch, force spill and check the remaining charge between writes. Repeat with implicit-to-explicit weights. Check actual buffer identity after filtering inline strings and after dropping the parent of an empty slice.

### F-005 · Detach and spill fallback can discard live charges

**High / High / bug / R02, R04, R10, R12**  
**Location** `src/exec/batch.rs:423–452,511–522,615–657,673–687`, `src/exec/pipeline/sort.rs:1091–1116,1150–1172`, `src/exec/pipeline/join.rs:917–939`

**Issue and scenario.** With room for logical row bytes but insufficient Arrow capacity, a shared or pinned copy can leave staging uncharged. An admitted fresh batch can also lose its charge while earlier batches are written.

**Evidence.** Oversized fresh inputs detach before admission. Shared copies reserve logical bytes, then allocate indices and arrays. If actual sizing fails, the code drops `copy_res` and returns the live detached batch. `unstage_for_spill(false, …)` shrinks immediately. Sort can continue after its direct-flush reservation fails.

**Fix and test.** Preflight peak copy workspace. Keep the original on failed admission and transfer every successfully staged charge into the pending writer. Use a one-row shared slice with many columns and force failure between logical and actual sizing. Pause before the write and verify no premature reuse.

### F-006 · DBSP allocates after hard rejection across four operators

**High / High / missing-req / R15**  
**Location** `src/dbsp/ops/join.rs:461–474,617–659,897–934`, `src/dbsp/ops/agg.rs:1444–1494,1537–1559`, `src/dbsp/ops/window.rs:292–299,338–351,446–461,488–505`, `src/dbsp/ops/mod.rs:1292–1328`

**Issue and scenario.** A wide singleton join tile with a rejecting residual can allocate and return success even when no tile bytes fit. The same pressure can leave group transitions, window prefixes and expansion scratch outside the cap.

**Evidence.** Join allocates index and weight vectors first, halves a byte estimate by row count, then ignores failed singleton retries and final resizes. Group-by treats hard denial as soft pressure and pushes data before flushing. Window copies every prefix before resizing, ignores failed growth and adds callback weights without reserving them. Expansion allocates up to 4,096 indices before admission and charges only the used length. One selected row can hold 16 KiB of index capacity.

**Fix and test.** Reserve capacity before constructing vectors, estimate each split from its own rows, and require successful singleton admission or return a controlled error. Hold available memory below one transition. Check no allocation after refusal for a filtered join, wide MAX, long partition prefix and a row of weight two.

### F-007 · Linear evaluation still materializes entire deltas

**High / High / missing-req / R14**  
**Location** `src/dbsp/circuit.rs:395–466,496–555,776–810`, `src/dbsp/view.rs:1187–1193`, `src/exec/batch.rs:1580–1592`

**Issue and scenario.** Project a multi-kilobyte string from many narrow rows and fan out through UNION ALL. An entire projected column can exceed the cap before fallback. A large union can force exact evaluation even when each bounded chunk fits.

**Evidence.** Tier 1 keeps one batch per stream, reserves input width for project, evaluates all rows and concatenates all branches. A string scalar expands per row. Last-use release works but does not bound a single operation. Only the exact scan helper chunks the delta, and it ignores both filter admission failures. The new fallback catches a returned memory error after work has already occurred.

**Fix and test.** Pass admitted chunks through scan, filter, project and union. Size expanding expressions by output and bound the exact fallback too. Test 4,096 narrow rows projected to a 4 KiB literal under 2 MiB. Check chunk sizes and equality with a reference multiset, including last-use release.

### F-008 · Spine spill retry loses key ownership and skips singleton admission

**High / High / bug / R09**  
**Location** `src/exec/spill/spine.rs:193–195,2332–2343,2362–2384,2404–2419,2453–2477,2639–2671`

**Issue and scenario.** Key encoding fits, but sorting fails under contention. Chunked spill still needs the entire encoded key vector after its reservation has gone. A single very wide row can also be detached and encoded after outright denial.

**Evidence.** The builder consumes the only admission. Failed resize drops it while the caller still borrows `keys` for fallback. The build estimate counts one key allocation while `out_keys` reserves a second. Full-row packing overlaps row vectors with packed keys. NUL bytes double during ordered encoding. The oversized loop uses mean row width and falls through on a failed one-row request.

**Fix and test.** Retain a separate key owner until last use or discard full keys and regenerate only admitted chunks. Bound escaping, simultaneous copies and each singleton before allocation. Force a failed builder resize with one wide zero-filled binary row among short rows and inspect charges during retry.

### F-009 · Ordinary hash aggregation still releases state before writing

**High / High / missing-req / R12**  
**Location** `src/exec/pipeline/agg.rs:2194–2228,2351–2359,2384–2416,2953–2962,2985–2988,3015–3025,3114–3116`, `src/exec/pipeline/window.rs:307–320`

**Issue and scenario.** A pressured worker releases a live group table before it acquires the partition writer. Another worker can consume the returned budget while the first converts the table into partials.

**Evidence.** The ordinary spill calls still pass `None` to the optional materialization reservation. The changed finalizer releases the entire output charge on failed growth while `full_batch` remains live. Multi-chunk aggregate and RAM window output also create detached copies before the sink admits them.

**Fix and test.** Move table reservations through the existing optional writer parameter, preserve output coverage on failure, and pre-admit each detached chunk. Pause a grouped spill before conversion, try to claim its budget in a second worker, then check rows and cleanup. Force multiple output chunks in both sinks.

### F-010 · Materialized and streaming output queues bypass admission

**High / High / missing-req / R13**  
**Location** `src/exec/pipeline/spool.rs:704–722,737–759`, `src/exec/pipeline/scheduler.rs:534–539,695–699,748–753,771–795`

**Issue and scenario.** A public ResultSink can retain arbitrarily many fresh scan batches without query charges. One amplifying streaming step can enqueue multiple wide results while holding its pending input.

**Evidence.** ResultSink ignores the context and extends vectors. The stepper pushes outputs from processing and flush into a deque and retains the unsent source. A1 changes the final input slice, leaving queue admission absent. Adaptive sizing runs after emission. This gap concerns these batch APIs, independent of the SQL row collector.

**Fix and test.** Attach charges before enqueue, bound pending bytes and release or transfer them on pop, cancellation, error and drop. Exercise uncharged PAX-like batches and a fan-out operator. Pause polling after the first result and measure the remaining queue.

### F-011 · DISTINCT can panic on a valid foreign-manager batch

**Medium / High / bug / R02, R11**  
**Location** `src/exec/pipeline/agg.rs:3245–3269,3693–3717`, `src/exec/spill/memory.rs:442–450,482–485`, `src/exec/spill/merge.rs:769–784,961–966`

**Issue and scenario.** Feed an exclusive, all-unique nonempty merge result from manager A into a public DistinctSink initialized under database B. A manager mismatch panics instead of returning a result or admission error.

**Evidence.** DISTINCT removes the exclusive producer reservation and calls `absorb` directly. Its transfer asserts manager pointer equality. The common staging path checks manager identity and can detach. Shared and subset DISTINCT branches instead copy before the later `resize`.

**Fix and test.** Route retained unique rows through common staging and pre-admit subset gathers. Use two managers and public pipeline APIs. Verify correct rows or a typed error, no panic, and zero residual bytes in both managers.

### F-012 · Three retaining boundaries still double-count buffers

**Medium / High / missing-req / R03, R11, R12**  
**Location** `src/exec/pipeline/spool.rs:261–267,330–335,600–602`, `src/exec/pipeline/agg.rs:3580–3584,3889–3891`, `src/exec/spill/hash_part.rs:373–395,419–423`

**Issue and scenario.** With enough budget for one retained buffer, another consumer can trigger an unnecessary spill or refusal. A read alias can also outlive the spool that pays for it.

**Evidence.** Checked in-memory staging strips ownership and seals a pooled reservation beside the batches. Readers clone uncharged batches. The next sink charges the same buffers again. In-memory DISTINCT emits a fresh wrapper while its gather charge remains live. The plan’s radix migration is absent from the diff. Its direct public append charges the entire batch while retaining any incoming owner.

**Fix and test.** Keep per-batch owners across spool reads, transfer the DISTINCT gather charge and use common staging for direct radix append. Test two readers, dropping the spool first, and a charged direct append with headroom for writer scratch only.

### F-013 · Sliced spine keys are uncharged and unused keys are still built

**Medium / High / missing-req / R07**  
**Location** `src/exec/spill/spine.rs:766–779,1127–1145,1199–1214`, `src/exec/spill/memory.rs:509–513`, `src/dbsp/ops/join.rs:688–709`, `src/exec/spill/merge.rs:1012–1031`

**Issue and scenario.** One memory run larger than the scan target creates a fresh packed key slice. A prefix iterator keeps that allocation with no corresponding charge. A partial positive range also returns newly gathered payload and keys uncharged.

**Evidence.** The full-run path shares its owner. Slices and takes allocate offsets and bytes (`src/cdc/codec.rs:180–213`) and use `OwnedEncodedKeys::new`, which carries no reservation. Group and window loops discard keyed results (`src/dbsp/ops/agg.rs:1569`, `src/dbsp/ops/window.rs:214`). A2 fixed the spine payload method itself. Its Z-set arm still calls keyed output, with no production use of that arm established.

**Fix and test.** Use charged key ranges or pre-admit copies. Expose payload-only scan and range methods to consumers that discard keys. Retain one wide slice after dropping the payload, iterator and run. Compare remaining bytes with actual key capacity. Count key construction during window replay.

### F-014 · Byte targets permit invalid values and oversized chunks

**Medium / High / missing-req / R06**  
**Location** `src/exec/mod.rs:143–153,685–700,730–738`, `src/exec/batch.rs:1175–1185,1231–1250`

**Issue and scenario.** A 16 KiB target with 100 rows, the first four carrying 12 KiB each and the others tiny, can emit all four wide rows together. Weighted input below the row threshold can be emitted as one oversized chunk. A configured target of one byte is accepted.

**Evidence.** Validation rejects only zero. The unweighted path estimates a fixed row count from the mean. The weighted path flushes all remaining rows after crossing the target. Splitting happens after a complete selected PAX leaf is materialized, so it cannot bound that earlier allocation. Broader scan changes belong to A5.

**Fix and test.** Validate the 16 KiB minimum and accumulate actual row widths on both paths, allowing only an unavoidable oversized singleton. Test 16,383 and 16,384, skew in both orders, weighted input, and ordered row/weight preservation.

### F-015 · Consuming Values erases the explained cardinality

**Medium / High / bug / R14**  
**Location** `src/dbsp/circuit.rs:1462–1479,1758–1760,2025–2036,2475`, `src/sql/views.rs:84–85`

**Issue and scenario.** A two-row Values node appears as `Values [rows=0]` in DBSP explanation after initialization.

**Evidence.** A1 replaces the initialization batch with an empty record to reclaim storage. Lowering initializes before returning. Explanation still reads the replaced batch’s row count. The parent cloned the batch and preserved the count.

**Fix and test.** Preserve the original cardinality as scalar metadata. Explain a two-row Values graph, assert two rows in the plan and verify the initialization payload has been released.

### F-016 · Gate tests cannot establish the claimed coverage

**Medium / High / test-gap / R10, R17–R19**  
**Location** `src/exec/batch.rs:627–629,2445–2457,2502–2517`, `src/exec/pipeline/sort.rs:4162–4249,4353–4376`, `src/exec/spill/merge.rs:3612–3629`, `src/exec/spill/spine.rs:3693–3767`, `tests/dbsp_circuit_tests.rs:1637–1697`

**Issue and scenario.** A newly introduced copy, an undercharged key slice or an async worker that never coalesces can pass these assertions.

**Evidence.** The counter covers one detach branch and is checked for an increase. The sink fixture attaches synthetic producer charges, substitutes WindowPartition, allows TopK nearly 1.5× and compares DISTINCT peak with live usage. The merge test reads the charge as its own oracle. Ten inserts at fanout four do not prove five chained compactions. The pinned empty-schema test supplies weights. The integration test checks the final SELECT’s tracked peak, without proving window spill, coalescing or allocation coverage during maintenance.

**Fix and test.** Use independent byte and copy measurements, production readers, forced execution paths and per-stage cleanup checks. Gate the scenarios in §6 and require real compaction, coalescing and spill counters.

### F-017 · Evicted ring storage and its reservation retire separately

**Low / High / concurrency / R16**  
**Location** `src/dbsp/view.rs:389–398,481–505,509–515`

**Issue and scenario.** A subscriber whose first event exceeds its byte limit keeps an empty allocated ring and charge after polling expiration. A nonempty eviction briefly releases its charge before freeing the detached ring.

**Evidence.** Eviction moves the entire queue. Polling handles only nonzero length, ignoring retained capacity. For nonempty queues it moves storage to `stale`, releases the reservation inside the lock and frees the queue later.

**Fix and test.** Move storage and reservation as a pair even when length is zero, then drop in order outside the lock. Test both first-event and full-ring eviction while the expired reader remains open.

### F-018 · Spill planning still budgets removed wrappers

**Low / High / integration / R08**  
**Location** `src/exec/spill/run_file.rs:2609–2613,3255–3260,3317–3319`, `src/exec/spill/merge.rs:2223–2238,2326–2334`

**Issue and scenario.** For short blocks with many columns, the old 512-byte-per-array allowance inflates estimated read headroom and can change fan-in or cause a planning rejection.

**Evidence.** Retained reads attach an owner directly. Their planning bound still takes the maximum of serialized length and wrapper overhead plus downstream scratch. Reduction sums this bound when deciding whether runs fit. The excess affects planning only.

**Fix and test.** Remove wrapper allowance from OLAP read bounds while preserving the memory-run allowance. Compare a short, wide block’s estimated and admitted workspace near a fan-in threshold.

## 5. Prioritized remediation plan

### Tier 1 · Must-fix · High and missing requirements

1. **Protect async progress first** (F-001, F-002). Keep a replay point until admission and publication succeed. Fall back to smaller bursts under temporary pressure. Make a single unprocessable frame an explicit, observable failure.
2. **Establish ownership at each boundary** (F-003–F-005, F-011–F-013). Track retained aliases, fresh bytes and key allocations separately. Make staging preserve the original on refusal and validate the destination manager. Migrate remaining readers, DISTINCT and radix to that contract. F-011 belongs here because R11 requires that migration.
3. **Preserve admission during spill and buffering** (F-008–F-010). Use the corrected transfer contract from step 2 for builder retries, writers, finalizers, pending input and output queues. Reserve peak scratch before conversion. Exercise both pressure and hard rejection.
4. **Bound work before allocation** (F-006, F-007, F-014). Validate byte targets, split by actual widths and apply the same admission rule to DBSP operators, exact fallback and expansion. Reject an unadmittable singleton without materializing it.
5. **Require independent evidence** (F-016). Add the probes below alongside each fix. Require the A1 and shared R20 gates before sign-off.

### Tier 2 · Optional / polish · Medium and Low

1. Retain Values cardinality independently of its initialization payload (F-015).
2. Retire evicted queue capacity with its charge, including empty queues (F-017).
3. Recalculate spill planning bounds after the ownership changes stabilize (F-018).

## 6. High-leverage adversarial and differential tests to add

| Priority | Scenario | Independent pass condition |
|---|---|---|
| 1 | Deny first-frame, lookahead and concat admission separately. Release pressure after two commits, then send a third. | Compare ordered deltas and final watermark with single-frame replay. Each commit appears once. A pending frame retains its charge or can be replayed. |
| 2 | Pause at last-row gather, spilled Single output, aggregate writer acquisition and failed spine sort. Let another worker request the live bytes. | The competing claim fails until the last alias drops. Count distinct backing allocations and capacities independently of reservation labels. Check cleanup on cancellation and writer error. |
| 3 | Generate slice, filter, take, mixed project and negate chains over fixed, Boolean, inline and long views, nulls and explicit weights. Vary drop order, manager and consumer count. | Compare rows and weights to eager copies. Check unique retained capacities, both query accounts, spill retirement and zero bytes after final drop. Include empty slices and unweighted zero-column and NullArray owners. |
| 4 | Drive actual PAX sort and direct flush. Feed a spilled spool through sort, TopK, window, hash build, nested-loop build, CTE and DISTINCT separately. | Count all detach paths per operation. Require zero detaches, the planned 1.25× peak bound for each spilled consumer, correct rows and no residual charge. |
| 5 | Force five successive RAM compactions of the previous result. Exercise a whole run, a slice and a partial positive range with long keys. | After each compaction only the run footprint remains. Drop payload and retain only prefix keys. Compare usage with independently measured key bytes. Payload-only scans build no output keys. |
| 6 | Run skewed weighted scans, widening UNION ALL, repeated expansion, filtered join tiles, MAX transitions and spilling windows with room for zero, one and several rows. Pause or drop a streaming reader mid-fan-out. | Compare successful results with a high-budget reference. Observe actual spill and queue occupancy. Check allocations before each refusal, peak live bytes during maintenance and cleanup on every exit. |

## 7. Unverified areas and remaining uncertainties

- Review only. No build, test, lint, static analysis, benchmark or stress command was run. Prior results were not independently verified. R20 includes 60 loaded spill iterations and five parallel spill and circuit repetitions at eight test threads.
- Source traces establish the control flow and ownership transitions. Actual peak bytes, timing, frequency of contention and production impact remain unmeasured. No persisted-data corruption, authorization bypass or sensitive-data disclosure was established in scope.
- A1 changes Rust source compatibility for external struct literals, configuration fields, evaluator arguments and keyed iterator results. Downstream consumers outside this repository were unavailable. The target leaves PAX, WAL and CDC frame layouts unchanged. Later workstreams, including A2 format changes, were checked only where they affected A1 attribution.
- Both parallel reviewers were launched with the same default role and no model override for the requested inheritance. The repository config sets the subagent default to Sol. Agent status did not expose the resolved models, so inheritance of the active chat model could not be verified.
