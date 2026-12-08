# Phase 4A Independent Audit — `e82b170` ("fix architecture implementation")

- **Plan:** `plans/vectorized_optimizer_dbsp_spine/phase4a_plan.md`
- **Target:** `e82b170` (HEAD), 46 files, +5480 / -1999
- **Method:** 6 parallel read-only subsystem audits (single inherited model) + cross-seam verification pass. Every finding below was independently re-inspected at source before inclusion; false positives and duplicates were dropped (see §8).
- **Not run:** no build/test/clippy/fmt (per instruction). All findings are static traces; nothing is runtime-confirmed.

---

## 1. Executive Summary & Verdict

### Verdict: **Needs Remediation**

The architecture is sound and the plan was followed closely. Format v1 cleanup (R1, R21, R23) is complete and precise — the weight-strip is the cleanest part of the change set, with every column-ordinal producer/consumer pair verified mutually consistent and no positional drift. The three-stage commit pipeline, checkpoint ordering (R15), recovery ordering (R16), and GC isolation (R17) all match the plan's design. The `.clog`/manifest formats are internally self-consistent and the durability ordering (segment fsync → manifest `tmp`→`fsync`→`rename`→dir `fsync`) is correct.

Remediation is required for one Critical and eight High findings, concentrated in **error handling on the Stage 3 / recovery-projection seam** rather than in the happy path:

1. **F-001 (Critical):** A transaction whose consolidated delta encodes to more than 256 MiB commits durably, fails Stage 3, and then makes `Database::open` fail **permanently** — the projection loop rebuilds the identical oversized frame from the WAL on every open attempt and propagates the error out of `open()`. There is no escape hatch: disabling CDC does not bypass the projection. This is an unrecoverable-database bug reachable from a single large bulk-load transaction.
2. **F-002 (High):** Any Stage 3 `append_committed` failure leaves the transaction committed but its CDC frame missing forever. The plan asserts (line 309) "on reopen, WAL tail projection guarantees exact recovery" — that is **false** once any later transaction appends, because recovery only projects frames with `commit_ts > cdc_last_ts`. Consumers silently skip the lost transaction. The commit also returns a bare `Err` indistinguishable from an abort, inviting double-apply on retry.
3. **F-003 (High):** `FORMAT_VERSION` was reset `3 → 1` while `FILE_MAGIC`/`WAL_MAGIC` were left unchanged, and version 1 was a real historical format. A legacy v1 database now passes the version gate and is misinterpreted instead of failing closed; its `wal.log` is read and destructively truncated before the version check runs.

The dominant systemic weakness is **no poisoning or degradation path on CDC I/O error**. Four separate findings (F-001, F-002, F-005, F-013) share this root cause: a failed write leaves in-memory state, on-disk state, and the manifest mutually inconsistent, with no mechanism to fail safe. The reader's missing progress guards (F-012) then convert that inconsistency into a livelock rather than an error.

Test coverage is broad but **two of the plan's own verification bullets are provably vacuous**: the chunked-large-transaction test (F-007) cannot distinguish 11 chunks from zero chunking because the reader coalesces them, and the segment-GC test (F-008) asserts only in-memory counters that are incremented even when the `remove_file` call fails. Crash-matrix row C4 is never actually simulated (F-023).

---

## 2. Subsystem Slice Map

| Slice | Changed files (lines) | Requirements |
| :-- | :-- | :-- |
| **A — CDC codec & public types** | `src/cdc/codec.rs` (1050 new), `src/cdc/mod.rs` (247 new) | R4–R8, R26, R27 |
| **B — CDC on-disk storage** | `src/cdc/segment.rs` (758 new), `src/cdc/log.rs` (583 new), `src/cdc/manifest.rs` (294 new), `src/cdc/reader.rs` (203 new) | R9, R18p, R19p, R28–R36 |
| **C — Database integration** | `src/db.rs` (894), `src/mvcc/txn.rs` (87), `src/error.rs` (32), `src/lib.rs` (8), `src/mvcc/hint_sweeper.rs` (2) | R11–R18, R20p, R22, R35b, R37–R42 |
| **D — WAL & page format** | `src/wal/record.rs` (241), `src/wal/recovery.rs` (171), `src/wal/manager.rs` (39), `src/page/meta.rs` (109), `src/page/pax_leaf.rs` (60), `src/types.rs` (87), `src/bin/pax-inspect.rs` (6), `src/bin/pax-bench.rs` (2) | R1p, R2, R3, R21, R25, R43, R44 |
| **E — Weight strip** | `src/btree/mod.rs` (224), `src/exec/mod.rs` (185), `src/exec/pipeline/{scan,join,plan}.rs` (76), `src/sql/{executor,planner,binder}.rs` (198), `src/sql/opt/stats.rs` (30), `src/sql/ir/{lower,mod}.rs` (6), `src/dbsp/zset.rs` (8) | R1p, R20p, R23, R24 |
| **F — Tests & docs** | `tests/cdc_tests.rs` (798 new), `tests/recovery_tests.rs` (183), `tests/group_commit_tests.rs` (280), `tests/dbsp_tests.rs` (216), `tests/mvcc_tests.rs` (76), `tests/sql_query_tests.rs` (59), + 6 smaller test files, `docs/{STORAGE_FORMAT,DBSP_ZSETS,SQL}.md` (165) | R45, R46a–c |
| **Seam pass (lead)** | cross-slice contracts: commit↔WAL↔CDC↔recovery, `commit_ts` sequencing, frame-payload identity, schema registry | R10, R13, R16, R18, R19 |

Every changed file is assigned to exactly one slice. `src/bin/pax-bench.rs`, `src/sql/ir/mod.rs`, `src/mvcc/hint_sweeper.rs`, `src/dbsp/zset.rs`, `src/sql/ir/lower.rs`, `docs/SQL.md` are mechanical glue (≤8 lines each), reviewed as low-risk.

---

## 3. Requirement Compliance Matrix

| Req | Requirement | Slice | Status | Findings |
| :-- | :-- | :-- | :-- | :-- |
| R1 | `PaxLeaf` weights + all B+ tree weight plumbing removed | D, E | **Met** | — |
| R2 | `FORMAT_VERSION=1`, meta `next_view_id`@92..96 / `cdc_flushed_commit_ts`@96..104, `CatalogData::views` | D | **Partial** | F-003, F-019 |
| R3 | Legacy WAL variants deleted; `WalRecordType` renumbered 1..=18; new variants | D | **Met** | F-020 |
| R4 | Shared CRC32C columnar block codec, all `DataType`s + weights + keys flag | A | **Partial** | F-010, F-039 |
| R5 | `encode/decode_exec_batch` with full validation | A | **Partial** | F-028 |
| R6 | `encode/decode_cdc_entry` + `_ddl`; `ColumnDef::encode/decode` `pub(crate)` | A | **Met** | — |
| R7 | `normalize_delta_to_schema` pads added columns in O(1) | A | **Partial** | F-027 |
| R8 | `CdcBatch`/`CdcEntry` pure Z-set, no row_ids, no CRUD envelopes | A | **Met** | — |
| R9 | Segmented `.clog`, 64 MiB rotation, sparse index footers, atomic manifest | B | **Partial** | F-034 |
| R10 | 100% synchronous public CDC API | B, C | **Met** | — |
| R11 | Stage 1: pre-encode outside lock; atomic `append_batch` | C | **Partial** | F-001, F-018, F-020 |
| R12 | Stage 2: single unlocked group flush | C | **Met** | — |
| R13 | Stage 3 in strict `commit_ts` order: publish → CDC append → views | C | **Partial** | F-002 |
| R14 | DDL emission under `commit_ddl_gate.write()`, same WAL flush | C | **Partial** | F-016 |
| R15 | Checkpoint flushes CDC + manifest before WAL truncation | C | **Met** | — |
| R16 | `open()`: CdcLog→recover→project→fsync ordering | C | **Partial** | F-001, F-009 |
| R17 | GC isolation; `vacuum` uses `oldest_active_read_ts` only | B, C | **Met** | — |
| R18 | Lock hierarchy strictly acyclic; `cdc_log` a leaf; reader non-blocking | B, C | **Partial** | F-017, F-018 |
| R19 | Crash matrix C1–C6 | B, C, F | **Partial** | F-005, F-023, F-026 |
| R20 | Unweighted view seeding; Stage 3 reuses consolidated deltas | C, E | **Met** | — |
| R21 | `types.rs`: `Row::weight` / `include_weight` gone, `ViewId` added | D | **Met** | — |
| R22 | `build_diff_weights` removed; `reserve_and_publish_system_commit_ts` added | C | **Partial** | F-021 |
| R23 | `diff_zset_batches*` etc. removed; `ExecBatch.weights` kept | E | **Met** | — |
| R24 | `_weight` removed from SQL; RowId scan → `BatchOnly` | E | **Partial** | F-030, F-040 |
| R25 | `pax-inspect`: weights gone, new meta fields printed | D, F | **Partial** | F-031 |
| R26 | `CdcConfig`/`CdcStats`/`CdcSlot`/`CdcDdlEvent` shapes + `validate()` | A | **Met** | — |
| R27 | `consolidate_pending_deltas` semantics | A | **Met** | F-029 |
| R28 | Segment/frame/footer layouts; writer/reader/`sanitize_active_segment` | B | **Partial** | F-005, F-032, F-034 |
| R29 | Manifest types, checksummed encoding, atomic write, `load_manifest` | B | **Met** | F-033 |
| R30 | `CdcLog::open` 4 steps incl. orphan sweep | B | **Partial** | F-006, F-026 |
| R31 | `append_committed`: monotonic, rotate/seal, sync, notify | B | **Partial** | F-005, F-013 |
| R32 | `flush_and_sync` | B | **Met** | — |
| R33 | Slot management persists manifest + triggers GC | B | **Met** | — |
| R34 | `maybe_gc_segments` pinning + retention cap | B | **Partial** | F-014, F-022, F-034 |
| R35 | `close()` sets closed + notifies; `Drop` calls it first | B, C | **Met** | — |
| R36 | `CdcReader` semantics, filter, expiry, blocking tail, `position()` | B | **Partial** | F-012 |
| R37 | Four new `Error` variants | C | **Met** | — |
| R38 | `DbConfig.cdc`, `DatabaseStats.cdc`, `Arc<CdcLog>`, catalog view state | C | **Met** | F-022 |
| R39 | All weighted `Database`/`Transaction` APIs removed | C | **Met** | F-035 |
| R40 | `pending_deltas` +1/-1/(-1,+1); `record_cdc` determination | C | **Partial** | F-015 |
| R41 | Seven public CDC methods + gap-free snapshot + test hook | C | **Partial** | F-004, F-038 |
| R42 | `lib.rs` exports | C | **Met** | — |
| R43 | `WalManager::append_batch` atomicity | D | **Met** | F-020 |
| R44 | Recovery: legacy branches gone, chunk seq verification, `RecoveredCdcFrame` | D | **Partial** | F-009 |
| R45 | Docs updated for Format v1 + CDC | F | **Partial** | F-025 |
| R46a | Existing test cutover without coverage loss | F | **Partial** | F-024 |
| R46b | New `tests/cdc_tests.rs` suite (6 bullet groups) | F | **Partial** | F-007, F-008, F-029, F-037 |
| R46c | Crash-matrix tests C1–C6 + CLI verify | F | **Partial** | F-023, F-031 |

**Totals:** 25 Met, 21 Partial, 0 Missing.

---

## 4. Canonical Findings

### CRITICAL

#### F-001 — Oversized transaction commits durably, then permanently prevents `Database::open`
- **Severity** Critical · **Confidence** High · **Category** bug · **Req** R11, R13, R16
- **Location** `src/db.rs:2740`, `src/db.rs:272`, `src/cdc/segment.rs:251`
- **Issue.** `prepare_commit_deltas` chunks the WAL records by **row count only** (`wal_chunk_rows`), but packs *all* chunks into a **single** `.clog` frame per transaction. `SegmentWriter::append_frame` rejects any payload over `MAX_FRAME_PAYLOAD_LEN` (256 MiB). The size check happens in Stage 3 — after `TxnCommit` is fsynced. The transaction is therefore durably committed with no CDC frame. On the next `Database::open`, the WAL tail projection reconstructs the *identical* oversized payload via `pack_frame_entries(chunks)` and `append_committed` returns the same `Err`, which propagates out of `open()` with `?`. The database can never be opened again. Because `open()` fails, no checkpoint can ever run to truncate the offending WAL records, and disabling CDC does not help — the projection loop has no `enabled` check.
- **Failure scenario.** Bulk-load transaction of ~300k rows × 1 KiB `VarBytes` (or any txn whose consolidated encoded delta exceeds 256 MiB). `commit()` returns `Err` but the rows are visible and durable. Process restart ⇒ `Database::open` returns `Err(Unsupported("CDC frame payload … exceeds max …"))` forever. Total, unrecoverable data-availability loss.
- **Evidence.**
  ```
  db.rs:2726   let len = (total - offset).min(chunk_rows);   // rows only — no byte budget
  db.rs:2740   let frame = pack_frame_entries(&chunk_payloads)?;   // ONE frame = whole txn
  db.rs:1943   self.wal.append_batch(txn_id, &records)?    // Stage 1 ok
  db.rs:1947   self.wal.flush_up_to(lsn)?;                 // TxnCommit now DURABLE
  db.rs:2039   .append_committed(self.commit_ts, …, frame_payload)   // Err(Unsupported)
  segment.rs:251  if payload.len() > MAX_FRAME_PAYLOAD_LEN { return Err(Error::Unsupported(..)) }
  db.rs:271    let payload = pack_frame_entries(chunks)?;
  db.rs:272    cdc.append_committed(*commit_ts, *txn_id, &payload)?;   // `?` escapes open()
  ```
- **Fix.** (a) Bound chunking by encoded **bytes** as well as rows and emit one `.clog` frame per bounded group rather than per transaction; (b) validate total frame size **before** Stage 1 so an oversized txn fails cleanly pre-commit; (c) make the `open()` projection loop non-fatal — record the failure, leave the frames in the WAL, and surface it via `CdcStats`.
- **Test.** Commit a txn whose consolidated delta encodes past 256 MiB; assert the failure occurs before `TxnCommit` is durable and the rows are *not* visible; assert `Database::open` succeeds on reopen. Property test: for random schemas with `VarChar`/`VarBytes` up to `page_size`, every emitted WAL chunk payload and `.clog` frame stays under its limit for any transaction shape.

---

### HIGH

#### F-002 — Stage 3 CDC append failure creates a permanent silent gap and reports an ambiguous commit outcome
- **Severity** High · **Confidence** High · **Category** bug · **Req** R13
- **Location** `src/db.rs:2034-2047`, `src/db.rs:1958`, `src/wal/recovery.rs` + `src/db.rs:270`
- **Issue.** Two defects on one path. (1) **Permanent gap:** if `append_committed` fails for `commit_ts = T`, the txn is already published and durable; the next transaction appends `T+1` successfully, advancing `last_commit_ts`. On reopen, recovery projects only frames with `commit_ts > cdc_last_ts`, so `T` is never restored. The CDC stream has a silent, permanent hole — consumers skip `T` with no error. The plan's claim at line 309 that "WAL tail projection guarantees exact recovery" holds **only** when the failed transaction is the last one. There is no poisoning flag to prevent later appends from stranding the hole. (2) **Ambiguous outcome:** `cdc_result?` returns a bare `Err` from `commit()`, indistinguishable from an abort, so a retrying client double-applies. It also skips the `finished` bookkeeping (`pending_deltas.clear()`, hint-sweeper enqueue) that follows.
- **Failure scenario.** ENOSPC (or F-001's size error) on commit `T`; commit `T+1` succeeds. A CDC consumer reconstructing table state from the stream is now permanently and silently wrong by exactly transaction `T`. The existing C2 test (`src/db.rs:4749`) masks this because the skipped commit is the *last* one.
- **Evidence.**
  ```
  db.rs:2032  self.txn_mgr.publish_commit(self.txn_id, self.commit_ts, lsn);
  db.rs:2035  *finished = true;                      // rows visible, TxnCommit fsynced
  db.rs:2039  .append_committed(self.commit_ts, …)   // Err -> frame never written
  db.rs:1958  cdc_result?;                           // bare Err out of commit()
  log.rs:171  if commit_ts <= guard.last_commit_ts { return Err(CdcCorrupt) }  // T+1 unaffected
  db.rs:270   if *commit_ts > cdc_last_ts { … }      // T <= cdc_last_ts(=T+1): never projected
  grep poison|degraded src/cdc/log.rs -> no such flag
  ```
- **Fix.** Mark the `CdcLog` degraded on any append failure and refuse further appends until a successful reopen heals the tail (this preserves the plan's recovery invariant by construction). Separately, return a dedicated committed-but-CDC-degraded outcome instead of a bare `Err`, and move the `finished` bookkeeping before the `?`.
- **Test.** Extend `test_before_cdc_append_hook` to return `Result<bool>`; skip the append for `T`, then commit `T+1`, reopen, and assert the stream contains both `T` and `T+1` (currently fails). Assert the error type identifies a committed transaction and that rows are visible to a fresh snapshot.

#### F-003 — `FORMAT_VERSION` reset to a previously-used value with unchanged magic; WAL truncated before the version check
- **Severity** High · **Confidence** High · **Category** security · **Req** R2, R3
- **Location** `src/page/meta.rs:17`, `src/page/meta.rs:96-101`, `src/wal/recovery.rs:66-69`
- **Issue.** `FORMAT_VERSION` went `3 → 1`, but `FILE_MAGIC` (`b"PAXDB001"`) and `WAL_MAGIC` (`"WAL1"`) are unchanged — and version `1` was a real historical format (confirmed present at commits `8ae3d5c`, `a209c47`, which had 4 PAX system arrays including `weights[]`, legacy WAL discriminants, and a catalog with no `views`). A legacy v1 database therefore **passes** the `format_version != FORMAT_VERSION` gate and is silently misinterpreted under incompatible layouts, rather than failing closed. Compounding this, `recover()` calls `read_all_frames` and destructively `truncate_to` **before** the meta page version is ever checked, so the legacy WAL is irreversibly truncated during the failed open.
- **Failure scenario.** Open a database created at `a209c47`: version gate passes (1 == 1); the old WAL decodes under renumbered discriminants (`MarkDeleted=4` → now `ClearSlot=4`, `PageImage=6` → now `LeafCompaction=6`), producing a decode error classified as a torn tail, which truncates the WAL; PAX leaves are then read with a 3-system-array layout against 4-array pages. Silent corruption with the original WAL already destroyed.
- **Evidence.**
  ```
  meta.rs:17    pub const FORMAT_VERSION: u32 = 1;        // was 3 at e82b170^
  meta.rs:12    pub const FILE_MAGIC: &[u8; 8] = b"PAXDB001";   // unchanged
  meta.rs:96    if format_version != FORMAT_VERSION { Err(UnsupportedFormatVersion) }  // 1==1 passes
  recovery.rs:66  let (frames, valid_len, had_corrupt_tail) = wal.read_all_frames()?;
  recovery.rs:68  wal.truncate_to(valid_len)?;             // destructive, BEFORE…
  recovery.rs:71  MetaPageData::read_from(&buf)            // …the version check
  git log -S"FORMAT_VERSION: u32 = 1" -> 8ae3d5c, a209c47 (same FILE_MAGIC)
  ```
- **Fix.** Bump `FILE_MAGIC` to `b"PAXDB002"` and `WAL_MAGIC` to `"WAL2"` so legacy files fail closed on identity, not on a reused version number; and move the meta-page version check ahead of `read_all_frames`/`truncate_to`.
- **Test.** Fixture `data.pax` + `wal.log` stamped with the legacy v1 layout; assert `Error::UnsupportedFormatVersion` and that `wal.log` is byte-identical after the failed open.

#### F-004 — Gap-free slot guarantee is breakable when `cdc.enabled = false`
- **Severity** High · **Confidence** Med · **Category** concurrency · **Req** R41
- **Location** `src/db.rs:2768`, `src/db.rs:452-467`
- **Issue.** `record_cdc` is decided at the *start* of `commit()` via `cdc.should_record()`. With `cdc.enabled = false` and zero slots, that is `false`, so the transaction carries `cdc_frame = None`. `create_cdc_slot_with_snapshot` takes `commit_ddl_gate.read()` (which commits also hold, so it excludes nothing) and `commit_publish_state`, pinning `acked_commit_ts = published_commit_ts`. A transaction already past Stage 1 with a reserved `commit_ts` greater than that watermark will publish **after** the slot is created and emit no frame — so the consumer's snapshot does not contain it and the tail never delivers it. The documented "zero gaps, zero duplicates" guarantee is violated.
- **Failure scenario.** `cdc.enabled=false`. Thread T commits (reserves `commit_ts=10`, `record_cdc=false`, enters Stage 2). Thread B calls `create_cdc_slot_with_snapshot` → `read_ts = published = 9`, slot acked at 9, tails from 10. T's Stage 3 publishes 10 with no frame. Transaction 10 is in neither the snapshot nor the stream — permanently lost to that consumer. (Not reachable at the default `enabled = true`, where `should_record()` is unconditionally true.)
- **Evidence.**
  ```
  db.rs:2768  let record_cdc = !self.pending_deltas.is_empty() && db.cdc.should_record();
  log.rs:137  fn should_record { if self.config.enabled { true } else { !slots.is_empty() || … } }
  db.rs:456   let _ddl_gate = self.commit_ddl_gate.read();      // commits hold .read() too
  db.rs:459   let snapshot = self.txn_mgr.begin();              // read_ts = published_commit_ts
  db.rs:461   create_slot_acked(name, snapshot.read_ts, …)
  db.rs:2039  // T's Stage 3: cdc_frame_payload == None -> no frame at commit_ts 10
  ```
- **Fix.** Decide `record_cdc` inside Stage 1 under `commit_assign_lock` (after `reserve_commit_ts`), and have slot creation acquire `commit_assign_lock` as well so every commit that could outlive the decision is drained. Simplest correct alternative: always record whenever `cdc/` exists.
- **Test.** With `cdc.enabled=false`, park a writer between Stage 2 and Stage 3 via a hook, call `create_cdc_slot_with_snapshot` from another thread, release the writer, then assert `snapshot_scan + Σ(slot deltas) == final table state`.

#### F-005 — `SegmentWriter` has no write-error poisoning: offset divergence permanently corrupts the segment
- **Severity** High · **Confidence** Med · **Category** bug · **Req** R28, R31
- **Location** `src/cdc/segment.rs:270`, `src/cdc/segment.rs:286`, `src/cdc/log.rs:202-215`
- **Issue.** `append_frame` does `self.file.write_all(&buf)?` and only advances `self.write_offset` on success. A partial write followed by an error (ENOSPC/EIO) persists N bytes and advances the OS file cursor, while `write_offset` stays stale by N. Every subsequent append then writes at the wrong offset, and `CdcLog` records `meta.data_end_offset = new_end` from the stale counter — so the manifest permanently disagrees with the file. Nothing poisons the writer or drops it to force rotation.
- **Failure scenario.** Disk fills mid-frame. The append returns `Err` (F-002 path). Disk space is freed; the next commit's append succeeds at the wrong offset, writing a frame that overlaps the torn bytes. The manifest's `data_end_offset` and `max_commit_ts` now overstate readable content, which directly feeds F-012's livelock and the reopen loop.
- **Evidence.**
  ```
  segment.rs:269  let frame_offset = self.write_offset;
  segment.rs:270  self.file.write_all(&buf)?;      // short write + Err: N bytes persist, cursor += N
  segment.rs:286  self.write_offset += buf.len() as u64;   // never reached -> stale by N
  log.rs:213      meta.data_end_offset = new_end;  // manifest records the wrong end
  ```
- **Fix.** On any `write_all`/`sync_data` error, mark the `SegmentWriter` poisoned (reject further appends) and `set_len(write_offset)` to discard the partial bytes; have `CdcLog` drop `active_writer` so the next append rotates to a fresh segment. Pair with F-002's degraded-log flag.
- **Test.** Inject a writer that accepts 100 bytes then returns ENOSPC; assert the segment is poisoned, that reopen leaves no gap between `flushed_commit_ts` and actual frame content, and that a reader never sees a decode error for a committed `commit_ts`.

#### F-006 — A missing `manifest.current` causes the orphan sweep to delete the entire CDC history
- **Severity** High · **Confidence** High · **Category** bug · **Req** R30
- **Location** `src/cdc/log.rs:47-59`, `src/cdc/manifest.rs:226-246`
- **Issue.** `load_manifest` returns `CdcManifest::initial()` (empty `segments`) when `manifest.current` is absent. `CdcLog::open` then builds `referenced` from that empty list and **unlinks every parseable `seg_*.clog` file** — with no size or frame check and no warning. Separately, `load_manifest` deletes every `manifest.*.tmp` *before* validating `manifest.current`, destroying the only alternative copy, so a corrupt `manifest.current` has no fallback.
- **Failure scenario.** An operator restores a backup without `manifest.current`, or the manifest is lost to a filesystem fault, while all `.clog` segments are intact. Opening the database silently and irreversibly deletes the complete CDC history.
- **Evidence.**
  ```
  manifest.rs:228  for entry in read_dir(cdc_dir)? { … s.ends_with(".tmp") … remove_file }  // swept first
  manifest.rs:241  if !current_path.exists() { return Ok(CdcManifest::initial()); }
  log.rs:50        let referenced: HashSet<u64> = manifest.segments.iter()…collect();   // empty
  log.rs:55        && !referenced.contains(&seg_id)
  log.rs:57        let _ = std::fs::remove_file(entry.path());    // deletes live segments
  ```
- **Fix.** Validate `manifest.current` before deleting any `.tmp` (and fall back to a verifying `.tmp`). Restrict the sweep to `seg_id >= manifest.next_seg_id` or to files containing no valid frames; when `manifest.current` is missing but `.clog` files exist, rebuild the manifest by scanning segment headers/footers instead of deleting.
- **Test.** Write N commits, `rm cdc/manifest.current`, reopen, and assert the frames are recovered (or the open fails loudly) — never silently deleted.

#### F-007 — The chunked-large-transaction test cannot detect whether chunking happened at all
- **Severity** High · **Confidence** High · **Category** test-gap · **Req** R46b(b)
- **Location** `tests/cdc_tests.rs:300-313`, `tests/cdc_tests.rs:271-281`
- **Issue.** The test asserts only `data.entries.len() == 1` plus total row count and weight sum. `unpack_frame_entries` **coalesces** consecutive same-`(table_id, schema_version)` chunks, so that assertion holds identically for 1 chunk and for 11. The chunk-splitting loop could be deleted entirely and the test would still pass. It also uses 10,500 rows with `wal_chunk_rows = 1024` instead of the plan's 15,000 rows at `4096`, so the production default chunk size is never exercised end-to-end anywhere. The "recovers cleanly after crash" half is a clean `drop` + reopen, not a crash.
- **Evidence.**
  ```
  cdc_tests.rs:274   cdc: CdcConfig { wal_chunk_rows: 1024, ..Default::default() },
  cdc_tests.rs:281   const TOTAL_ROWS: i64 = 10_500;   // plan: 15_000 @ 4096
  cdc_tests.rs:305   assert_eq!(data.entries.len(), 1);
  cdc_tests.rs:308   assert_eq!(delta.num_rows(), TOTAL_ROWS as usize);
  codec.rs:735       // unpack_frame_entries coalesces consecutive same-(table,version) chunks
  ```
- **Fix.** Use the spec'd 15,000 rows / `wal_chunk_rows = 4096`, and assert on the WAL itself via `WalManager::inspect_file` (already used in `tests/group_commit_tests.rs:81`): exactly 4 `LogicalDeltaChunk` frames, `seq` contiguous `0..4`, `is_last` true only on the final one, and the last chunk holding `15_000 % 4096` rows.
- **Test.** As above, plus a genuine crash (skip checkpoint, kill without flush) for the recovery half.

#### F-008 — Segment-GC test asserts only in-memory counters that advance even when unlink fails
- **Severity** High · **Confidence** High · **Category** test-gap · **Req** R46b(f), R34
- **Location** `tests/cdc_tests.rs:759-767`, `src/cdc/log.rs:282-283`
- **Issue.** The test checks `cdc_stats().segments` and `segments_gc_deleted`. The source discards the unlink result (`let _ = std::fs::remove_file(...)`) and then unconditionally increments `segments_gc_deleted`, so both assertions pass even if no file is ever removed from the filesystem — exactly the regression the test exists to catch. The companion "GC decoupled from VACUUM" claim is also half-tested: it verifies `vacuum` reclaimed B+ tree slots but never asserts that `vacuum` left the pinned `.clog` segments alone.
- **Evidence.**
  ```
  cdc_tests.rs:763  assert!(stats_after_ack.segments < stats_before_vacuum.segments, …);
  cdc_tests.rs:767  assert!(stats_after_ack.segments_gc_deleted > 0);
  log.rs:282        let _ = std::fs::remove_file(self.cdc_dir.join(segment_filename(seg_id)));
  log.rs:283        guard.segments_gc_deleted += 1;    // counted even if unlink failed
  ```
- **Fix.** Snapshot `read_dir(cdc/)` before and after `ack_cdc_slot` and assert the specific `seg_*.clog` files disappeared from disk; assert the surviving set matches `cdc_stats().segments`. Add `assert_eq!(cdc_stats().segments, before)` and `segments_gc_deleted == 0` immediately after `vacuum`. Propagate (or at least count) unlink failures in the source.

#### F-009 — Recovery buffers every `LogicalDeltaChunk` in the WAL; the checkpoint/`cdc_flushed` filter the plan requires is absent
- **Severity** High · **Confidence** High · **Category** missing-req · **Req** R44
- **Location** `src/wal/recovery.rs:137-146`, `src/wal/recovery.rs:727`
- **Issue.** R44 requires buffering chunks "only for frames after the latest checkpoint LSN or where `commit_ts > cdc_flushed_commit_ts`". No such predicate exists: every `LogicalDeltaChunk` payload in the whole WAL is `clone()`d into `raw_delta_chunks`, and filtering happens only later at projection time in `db.rs:270` against `cdc_last_ts`. `RecoveryResult::cdc_flushed_commit_ts` is computed and returned but **read by nothing**. Because `checkpoint()` only truncates `wal.log` when `no_active_txns` holds, chunks can accumulate across many checkpoints, making recovery memory proportional to total WAL size rather than to the unprojected tail.
- **Failure scenario.** A long-lived read transaction prevents WAL truncation across several checkpoints; the WAL accumulates many GiB of logical chunks. Recovery clones all of them into memory before discarding nearly all — OOM on a machine sized for the database, not for the WAL. A hostile/corrupt WAL with chunks for a never-committed txn amplifies this (no `is_last` bound on buffering).
- **Evidence.**
  ```
  recovery.rs:137  WalRecord::LogicalDeltaChunk { seq, is_last, payload } => {
  recovery.rs:140      raw_delta_chunks.entry(frame.txn_id).or_default()
  recovery.rs:141          .push((*seq, *is_last, payload.clone()));   // no LSN/ts predicate
  recovery.rs:95   let mut cdc_flushed_commit_ts = meta.cdc_flushed_commit_ts;
  recovery.rs:727  cdc_flushed_commit_ts,        // returned…
  grep '\.cdc_flushed_commit_ts' src/db.rs -> only checkpoint writes; never read from `rec`
  ```
- **Fix.** Skip buffering a chunk whose frame LSN is at or below the latest checkpoint LSN, and drop assembled frames with `commit_ts <= cdc_flushed_commit_ts` before returning. Either consume the returned field or delete it and document `cdc_last_ts` as the authority.
- **Test.** Build a WAL with N committed chunk-bearing txns plus a Checkpoint whose `cdc_flushed_commit_ts` exceeds all of them; assert `recover()` returns zero frames and peak `raw_delta_chunks` size is zero. Add a hostile case: 100k chunks for a never-committed txn, asserting bounded peak RSS.

---

### MEDIUM

#### F-010 — `ColumnarBlock` wire format deviates from the plan, and the CRC does not cover the header
- **Severity** Medium · **Confidence** High · **Category** missing-req, security · **Req** R4
- **Location** `src/cdc/codec.rs:57`, `:302-313`, `:359-367`
- **Issue.** The plan mandates a 20-byte header with `payload_crc32c` at `[16..20]` and the CRC covering bytes `[20..]`. The implementation inserts `payload_len: u32` at `[16..20]`, pushing the CRC to `[20..24]` for a 24-byte header. It also adds a third header bitset (`has_nulls_bits`) not in the spec. Encoder and decoder agree, so nothing is broken today — but the codec is explicitly specified as the shared format for Phase 4B/5 `.run`/`.spine` files, and a reader written to the plan would misparse every block. Separately, the CRC covers only the payload, so a flipped bit in `row_count`, `col_count`, `flags`, or `payload_len` passes validation undetected; in `.clog`/WAL this is masked by the outer frame CRC, but `.run`/`.spine` files have no outer checksum.
- **Evidence.**
  ```
  codec.rs:57   pub const BLOCK_HEADER_LEN: usize = 24;        // plan: 20
  codec.rs:311  out.extend_from_slice(&payload_len.to_le_bytes());  // [16..20] — not in plan
  codec.rs:312  out.extend_from_slice(&checksum.to_le_bytes());     // [20..24] — plan: [16..20]
  codec.rs:304  let checksum = crc32c(&payload);               // header bytes [0..24] excluded
  ```
- **Fix.** The `payload_len` field is genuinely needed (the decoder is a cursor over a multi-entry buffer), so amend the plan and `docs/STORAGE_FORMAT.md` §8.1 to the 24-byte reality — and widen the CRC to cover `header[4..] || payload`.
- **Test.** Byte-offset assertion test pinning each header field's range; then a single-bit sweep over bytes `0..24` asserting every flip yields `Err`.

#### F-011 — Unbounded `Vec::with_capacity` on untrusted on-disk counts across five decoders
- **Severity** Medium · **Confidence** High · **Category** security · **Req** R4, R29, R2
- **Location** `src/cdc/codec.rs:370, 551, 583, 743`; `src/cdc/manifest.rs:135, 159, 168`; `src/page/meta.rs:187-188, 291-292`
- **Issue.** Counts read straight from disk size allocations before any check that the remaining bytes could hold that many elements. `u32::MAX` in any of these fields requests tens of GiB; allocation failure aborts the process rather than returning an error. The codebase already has the correct pattern elsewhere (`src/wal/record.rs:495` bounds `count > input.len() / 8`), so this is an inconsistency, not an unknown. CRC/checksum gates make these reachable only via crafted files or a CRC collision, which is why this is Medium rather than High.
- **Evidence.**
  ```
  codec.rs:370   let mut col_types = Vec::with_capacity(col_count);     // col_count = u32::MAX -> 4 GiB
  codec.rs:743   let mut raw_entries = Vec::with_capacity(count);       // 4e9 * sizeof(CdcEntry)
  manifest.rs:135  let mut segments = Vec::with_capacity(seg_count);    // 49 B/elem * 2^32
  meta.rs:292    let mut views = Vec::with_capacity(view_count);
  vs. record.rs:495  if count < 2 || count > input.len() / 8 { CorruptWal }   // correct pattern
  ```
- **Fix.** Bound every count by `remaining / min_element_size` before reserving, or use `Vec::new()` + `push`.
- **Test.** For each decoder, a crafted input with a maximal count and a fixed-up checksum must return `Err` under a ~256 MiB RSS limit.

#### F-012 — Blocking reader livelocks (and re-opens a segment forever) when manifest metadata overstates on-disk frames
- **Severity** Medium · **Confidence** Med · **Category** concurrency · **Req** R36
- **Location** `src/cdc/reader.rs:126-151`, `src/cdc/reader.rs:155-201`, `src/cdc/log.rs:557-560`
- **Issue.** Two missing progress guards sharing one precondition. (1) `wait_for_commit_ts` returns `true` **immediately** whenever `last_commit_ts >= target`; `next_batch_blocking` loops on `next_batch()` → `None` → wait → `true` → … at 100% CPU forever. (2) `segment_for_commit_ts` returns the same segment whenever `seg.max_commit_ts >= target`, so if a segment's recorded `max_commit_ts` overstates its readable frames the reader re-opens the same file indefinitely. Both require manifest/file divergence — which F-005 and F-013 produce, and which `CdcLog::open`'s `seg_max_ts.max(manifest.flushed_commit_ts)` seeding can also create if truncation ever cuts below `flushed_commit_ts`. I could not construct a divergence path from a clean run alone, hence Med confidence; the amplification of F-005 is the real exposure.
- **Evidence.**
  ```
  log.rs:559      if guard.last_commit_ts >= target_commit_ts { return true; }   // immediate
  reader.rs:127   if let Some(batch) = self.next_batch()? { return … }           // None
  reader.rs:143   let woke = self.log.wait_for_commit_ts(self.next_commit_ts, remaining);
  reader.rs:151   }  // loop, no progress check
  log.rs:531      if seg.max_commit_ts >= target_commit_ts { return Ok(Some(seg.clone())); }
  log.rs:102      let last_commit_ts = seg_max_ts.max(manifest.flushed_commit_ts);
  ```
- **Fix.** Track `last_commit_ts` observed before the wait; if `woke` is true but `next_batch()` made no progress and the watermark is unchanged, return `Ok(None)` or `CdcCorrupt`. In `next_raw_frame`, remember the last `seg_id` opened and error on a segment that yields no frame at/after `next_commit_ts`.
- **Test.** Construct a manifest with `flushed_commit_ts = 100` but segments only to `max_commit_ts = 50`; open a reader at 51 and assert `next_batch_blocking(Some(50ms))` returns within the timeout and burns under 5 ms CPU. Variant with an inflated non-last `max_commit_ts` bounding syscalls via a counting wrapper.

#### F-013 — `seal_and_sync` failure loses the writer and leaves the segment unsealed, disabling the retention cap
- **Severity** Medium · **Confidence** High · **Category** bug · **Req** R31, R34
- **Location** `src/cdc/log.rs:253-260`, `src/cdc/segment.rs:297`, `src/cdc/log.rs:494-497`, `src/cdc/log.rs:64-93`
- **Issue.** `rotate_active_segment_locked` does `guard.active_writer.take()` and then `old_writer.seal_and_sync()?`. Since `seal_and_sync(mut self)` consumes the writer, an error loses it while the segment's meta stays `sealed = false`. The next append sees `active_writer.is_none()` and pushes a **second** unsealed segment. Thereafter `plan_gc_locked` phase 2 breaks immediately (`if !first.sealed { break }`), so `max_retention_bytes` can never be enforced again, and `CdcLog::open` only sanitizes the *last* segment, so the earlier unsealed segment's torn tail is never truncated.
- **Evidence.**
  ```
  log.rs:253      if let Some(old_writer) = guard.active_writer.take() {
  log.rs:254          let (data_end, total_len) = old_writer.seal_and_sync()?;   // Err -> writer gone
  log.rs:257          meta.sealed = true;                                       // skipped
  segment.rs:297  pub fn seal_and_sync(mut self) -> Result<(u64, u64)>           // consumes self
  log.rs:494      if !first.sealed { break; }      // retention cap permanently unenforceable
  log.rs:71       if !last_seg.sealed { … }        // only the LAST segment is sanitized
  ```
- **Fix.** Seal through `&mut` (or restore the writer on error) so writer and meta stay consistent; have `CdcLog::open` sanitize/seal **every** unsealed segment, not just the last.
- **Test.** Fault-inject an fsync failure in `seal_and_sync`, append past the size threshold twice, reopen, and assert exactly one unsealed segment and a correctly enforced retention cap.

#### F-014 — GC mutates the in-memory manifest before persisting it
- **Severity** Medium · **Confidence** High · **Category** bug · **Req** R34
- **Location** `src/cdc/log.rs:463-509`, `:279-284`, `:296-301`, `:366-371`
- **Issue.** `plan_gc_locked` removes segments and advances `min_available_commit_ts` *in place*, then the caller persists the manifest. If `write_manifest_atomic` fails, the eviction is already applied in memory — readers get spurious `CdcSlotExpired` for data still on disk — and the returned `to_unlink` list is dropped, leaking `.clog` files until the next open.
- **Evidence.**
  ```
  log.rs:279  let unlinks = self.plan_gc_locked(guard);   // segments already removed in memory
  log.rs:280  write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;   // Err -> early return
  log.rs:472  guard.manifest.min_available_commit_ts = …max(removed.max_commit_ts + 1);
  ```
- **Fix.** Compute the plan against a clone, persist first, then commit the in-memory mutation and unlink; restore prior state on failure.
- **Test.** Fault-inject a manifest write failure during `ack_slot`; assert `min_available_commit_ts` is unchanged, files intact, and a reader at the old watermark still succeeds.

#### F-015 — `pending_deltas` is recorded unconditionally, with no cap and no backpressure
- **Severity** Medium · **Confidence** High · **Category** bug · **Req** R40
- **Location** `src/db.rs:2385, 2436-2437, 2544`, discarded at `src/db.rs:2682`
- **Issue.** Every mutation pushes into `pending_deltas` regardless of `record_cdc`/`need_views`; with CDC disabled and no views the entire buffer is discarded at commit. A bulk-load transaction therefore holds a full in-memory copy of every inserted row (two copies per update) for nothing, and there is no cap at any configuration — a large enough transaction OOMs rather than failing cleanly.
- **Evidence.**
  ```
  db.rs:2385  self.pending_deltas.entry(table_id).or_default().push((values, 1));   // unconditional
  db.rs:2436  deltas.push((outcome.old_values, -1)); deltas.push((outcome.new_values, 1));
  db.rs:2682  if self.pending_deltas.is_empty() || (!record_cdc && !need_views) { return empty }
  ```
- **Fix.** Cache a conservative `record_deltas: bool` on `TxnState` at `begin` and skip the push (and the `old_values`/`new_values` materialization) when false; add a configurable cap that fails or spills the txn.
- **Test.** With CDC disabled and no views, insert 5M rows in one txn; assert bounded peak RSS and `pending_deltas.is_empty()`.

#### F-016 — DDL CDC frame is dropped from the live stream when the catalog install fails
- **Severity** Medium · **Confidence** High · **Category** bug · **Req** R14, R19-C6
- **Location** `src/db.rs:1455-1464`, `:604-608`, `:768-772`, `:1096-1100`
- **Issue.** `ddl_ts` is reserved **and published** (`publish_cursor`/`published_commit_ts` advanced) before the WAL flush, but `cdc.append_committed` is only reached if `install_logged_catalog_image` succeeds. On an I/O error the live CDC stream permanently loses that DDL event — only a restart recovers it via WAL projection — while `published_commit_ts` already counts the timestamp.
- **Evidence.**
  ```
  db.rs:1455  let ddl_ts = self.reserve_ddl_commit_ts_locked();     // publishes immediately
  db.rs:1456  let lsn = self.wal.append_batch_buffered(TxnId::NONE, &[LogicalDdl, page_rec]);
  db.rs:604   self.install_logged_catalog_image(image, lsn)?;        // Err returns here
  db.rs:605   if let Some((ddl_ts, frame_payload)) = pending_ddl { … append_committed(..)? }  // skipped
  ```
- **Fix.** Record the pending DDL frame for a later drain and surface a degraded-CDC signal (folds into F-002's degraded-log flag), or append to `CdcLog` before returning the install error, since the WAL record is already queued and recovery installs it anyway.
- **Test.** Inject an `install_logged_catalog_image` failure during `create_table`; assert the live reader eventually observes the `CreateTable` frame or the API reports a CDC-degraded outcome, and that reopen heals the gap.

#### F-017 — `commit_publish_state` (the global Stage 3 sequencer) is held across up to four fsyncs
- **Severity** Medium · **Confidence** High · **Category** concurrency · **Req** R18
- **Location** `src/db.rs:2026-2052`, `src/db.rs:458-461`, `src/cdc/log.rs:193`
- **Issue.** Stage 3 calls `append_committed` while holding `commit_publish_state`; a segment rotation inside that call performs `seal_and_sync` + segment create + `sync_dir` + two manifest fsyncs. `create_cdc_slot_with_snapshot` likewise holds the sequencer across `create_slot_acked`'s atomic manifest write. Every concurrent commit's publish stalls for the full duration. The plan places `cdc_log.write_state` below `commit_publish_state` so this is not a lock-order violation, but it defeats the group-commit pipeline's purpose and contradicts the plan's brief-hold intent.
- **Evidence.**
  ```
  db.rs:2026  let mut pub_st = self.db.commit_publish_state.lock().unwrap();   // held to :2052
  log.rs:193      if needs_rotate { self.rotate_active_segment_locked(..)?; }  // 3-4 fsyncs
  db.rs:458   let _pub_st = self.commit_publish_state.lock().unwrap();
  db.rs:461   self.cdc.create_slot_acked(…)   // -> write_manifest_atomic -> 2 fsyncs
  ```
- **Fix.** Capture `read_ts` under the sequencer in slot creation, release it, then persist the slot. For Stage 3, pre-create/pre-seal the next segment outside the publish lock, or advance `next_publish_ts` before the rotation I/O.
- **Test.** 8 concurrent committers with `segment_size_bytes = 4 KiB`; assert no commit blocks longer than N ms on rotation and that slot creation does not stall unrelated commits.

#### F-018 — Stage 1 clones every chunk payload and may issue a WAL `write(2)` under `commit_assign_lock`
- **Severity** Medium · **Confidence** High · **Category** concurrency · **Req** R11
- **Location** `src/db.rs:1940-1947`, `src/wal/manager.rs:348-353`
- **Issue.** Plan line 49 requires `commit_assign_lock` hold time to stay "in the nanosecond range". Stage 1 does `records.extend_from_slice(wal_delta_chunks)`, deep-cloning every pre-encoded payload (`WalRecord: Clone`), and `append_batch` can trigger `flush_write_only` — a real `write(2)` — all before `assign_guard` is dropped. Hold time therefore scales with transaction size.
- **Evidence.**
  ```
  db.rs:1926  let mut assign_guard = Some(self.commit_assign_lock.lock().unwrap());
  db.rs:1941  records.extend_from_slice(wal_delta_chunks);     // full memcpy of all payloads
  db.rs:1943  self.wal.append_batch(txn_id, &records)?
  manager.rs:351  if let Some(target) = auto_flush_target { self.flush_write_only(target)?; }
  db.rs:1946  if !serialize_sync { drop(assign_guard.take()); }   // released only after
  ```
- **Fix.** Pass owned records (or add `append_batch_with_tail(records, commit_rec)` that borrows) to avoid the clone, and split `append_batch` into a buffer-only call under the lock plus the auto-flush after the guard is dropped.
- **Test.** 8 threads committing 64 MiB transactions; assert small-txn commit latency behind a large one stays bounded.

#### F-019 — `CatalogData::read_from` has no `schema_version` gate
- **Severity** Medium · **Confidence** High · **Category** missing-req · **Req** R2
- **Location** `src/page/meta.rs:254-268`
- **Issue.** `write_to` stamps `schema_version: FORMAT_VERSION`, but `read_from` checks only the page type. A foreign-format catalog page is parsed as Format v1 and fails (if at all) with a misleading `InvalidSchema("unexpected EOF")`. This compounds F-003: the new `views` vector changes the payload layout, so a legacy catalog page now mis-parses rather than being rejected.
- **Evidence.**
  ```
  meta.rs:245  schema_version: FORMAT_VERSION,          // written
  meta.rs:256  if hdr.page_type != PageType::Catalog { … }    // only page_type checked
  meta.rs:290  let view_count = read_u32(&mut slice)? as usize;   // legacy payload -> EOF
  ```
- **Fix.** Add `if hdr.schema_version != FORMAT_VERSION { return Err(UnsupportedFormatVersion { … }) }` after the page-type check.
- **Test.** Stamp a catalog page with `schema_version = 2`, re-checksum, assert `UnsupportedFormatVersion`.

#### F-020 — `encode_wal_frame` silently truncates `payload_len`; `LogicalDeltaChunk` is not byte-bounded
- **Severity** Medium · **Confidence** Med · **Category** bug · **Req** R3, R43, R11
- **Location** `src/wal/record.rs:771`, `src/db.rs:2724-2726`
- **Issue.** `encode_wal_frame` computes `payload_len` with an unchecked `as u32` while the CRC covers the true byte range. Chunking is bounded only by row count, so 4096 rows × ~1 MiB blobs produces a ~4 GiB chunk whose length header wraps — the frame then fails CRC at recovery, is classified as a torn tail, and the entire WAL suffix is silently truncated. Shares F-001's root cause (no byte budget).
- **Evidence.**
  ```
  db.rs:2724  let chunk_rows = db.config.cdc.wal_chunk_rows.max(1);    // rows only
  record.rs:771  let payload_len = (out.len() - start - WAL_FRAME_HEADER_SIZE) as u32;  // wraps
  record.rs:780  let csum = crc32c(&out[start + 8..]);                 // CRC over true bytes
  ```
- **Fix.** Chunk by `min(wal_chunk_rows, byte_budget)` and return an error (never truncate) for an oversized frame in `encode_wal_frame`/`append_batch`.
- **Test.** Commit 4096 rows each with a ~1 MiB `VarBytes` value; assert a clean pre-commit error or that every chunk stays under budget and the DB reopens.

#### F-021 — Stage 3 panic poisons the commit sequencer; the system-`commit_ts` precondition is `debug_assert` only
- **Severity** Medium · **Confidence** Med · **Category** concurrency · **Req** R22
- **Location** `src/db.rs:2026-2040`, `src/mvcc/txn.rs:244-255`, `src/mvcc/txn.rs:291`
- **Issue.** `publish_commit` and `append_committed` run under `commit_publish_state` with **no** `catch_unwind` (unlike `apply_views`). Any panic there — e.g. `CdcLog`'s `.expect("active segment writer must exist")` — poisons the mutex, after which every `commit()` panics at `.lock().unwrap()` and the `Database` is permanently wedged. Separately, `reserve_and_publish_system_commit_ts`'s only safety check is a `debug_assert!(st.committing.is_empty())`, compiled out in release; a future caller reaching it with a user commit in flight would blindly jump `publish_cursor`, tripping the hard `assert_eq!` in `publish_commit` and producing exactly that poisoning panic. (All current DDL callers do hold `commit_ddl_gate.write()` and `finish_err` does clear `committing`, so this is latent, not live.)
- **Evidence.**
  ```
  txn.rs:246  debug_assert!(st.committing.is_empty(), …);        // release: no check
  txn.rs:251  st.publish_cursor = ts; st.published_commit_ts = ts;   // blind jump
  txn.rs:291  assert_eq!(commit_ts, st.publish_cursor + 1, "commit slots must resolve in order");
  db.rs:2026  let mut pub_st = self.db.commit_publish_state.lock().unwrap();
  db.rs:2032  self.db.txn_mgr.publish_commit(..);   // panic here -> poisoned sequencer
  ```
- **Fix.** Promote both `debug_assert`s to checked errors returned *before* mutating state, and wrap the publish + CDC append in `catch_unwind` so a panic resolves the slot and advances `next_publish_ts` rather than poisoning the mutex.
- **Test.** Release-mode test driving `reserve_and_publish_system_commit_ts` with a fabricated in-flight `committing` entry asserts an error; a panic injected into the CDC append asserts subsequent commits still succeed.

#### F-022 — CDC on by default + GC skipped with zero consumers ⇒ up to 4 GiB of disk per database
- **Severity** Medium · **Confidence** High · **Category** integration · **Req** R34, R38
- **Location** `src/db.rs:107`, `src/cdc/mod.rs:58`, `src/cdc/log.rs:449-468`
- **Issue.** `CdcConfig::default()` has `enabled: true`, so every database now writes CDC frames. `min_pinned_ts_locked` returns `None` when there are no slots and no view watermarks, so phase-1 GC is **skipped entirely** and sealed segments are retained up to the 4 GiB `max_retention_bytes` cap even though nothing pins them. `stats()` simultaneously reports `min_pinned_commit_ts = 0`, which reads as "pinned at 0". This deviates from R34's `min_pinned_ts = min(slots, watermarks)` formulation.
- **Evidence.**
  ```
  db.rs:107   cdc: CdcConfig::default(),                      // enabled: true
  mod.rs:58   enabled: true, max_retention_bytes: 4 GiB
  log.rs:455  .chain(guard.view_watermarks.values().copied()).min()   // None when both empty
  log.rs:467  if let Some(min_pinned) = … { … }               // whole phase 1 skipped
  log.rs:424  let min_pinned_commit_ts = …unwrap_or(0);       // misleading
  ```
- **Fix.** Treat "no consumers" as `min_pinned = flushed_commit_ts` (GC all sealed segments) or make the retention policy explicit; report `min_pinned_commit_ts` with an unpinned sentinel. Document the default disk cost of `cdc.enabled = true`.
- **Test.** Default config, no slots, commit past 5 GiB of logical deltas; assert `bytes_retained` stays under a small bound and `segments_gc_deleted` advances.

#### F-023 — Crash-matrix C4 is never simulated; C1 covers only half its requirement; all six cases share one test fn
- **Severity** Medium · **Confidence** High · **Category** test-gap · **Req** R46c
- **Location** `tests/recovery_tests.rs:1117-1276`
- **Issue.** Three distinct weaknesses. (a) **C4** ("mid-`checkpoint()` before WAL truncation") runs a complete, successful `checkpoint()` followed by a clean drop — the crash point is never reached, so only post-checkpoint stream continuity is tested. (b) **C1** plants a chunk with neither `TxnCommit` nor `TxnAbort`, so the explicitly-**aborted** half is untested; the payload is garbage (`vec![1,2,3,4]`), so a projection attempt would fail on decode rather than on commit status. (c) All six cases live in one `#[test]`, so the first failure masks the rest and no case can be run in isolation. (d) The C2/C3 tear is assumed, not verified — nothing asserts the CDC log ended at `ts1` before reopen, so a frame-geometry change could silently degrade it to a clean reopen.
- **Fix.** Split into four `#[test]` fns; add a `test_checkpoint_abort_after_cdc_flush` hook for a real C4; add a C1 sub-case with a validly-encoded chunk plus `TxnAbort` plus a later commit; assert the pre-reopen truncation point in C2/C3.

#### F-024 — Deleted weighted tests removed the only coverage of four still-live source paths
- **Severity** Medium · **Confidence** High · **Category** test-gap · **Req** R46a
- **Location** `tests/group_commit_tests.rs`, `tests/dbsp_tests.rs`, `tests/sql_query_tests.rs`
- **Issue.** The cutover deleted coverage rather than porting it, for code that still exists: `DistinctView::last_delta` / `GroupByView::last_delta` / `JoinView::last_delta` (`src/dbsp/view.rs:118, 402, 721`) now have **zero** test references, losing the only assertion on view retraction deltas; `"join output weight overflow"` (`src/dbsp/view.rs:499`) is unreachable from any test; the AVG `>i128` f64 fallback (`src/dbsp/operator.rs:424, 438`) is dead-untested; and the `AggSpec::Count` / `"COUNT overflow"` case was dropped from a 2-case loop with no replacement.
- **Fix.** Port the retraction half of the deleted `DistinctView` test using plain `insert`/`delete`; for the three overflow branches, either add direct unit tests on the accumulators or delete the branches if genuinely unreachable with ±1 weights.

#### F-025 — Documentation mismatches, including two fully stale documents
- **Severity** Medium · **Confidence** High · **Category** docs · **Req** R45
- **Location** `docs/STORAGE_FORMAT.md:59, 214, 245`; `docs/ARCHITECTURE.md`; `docs/IMPLEMENTATION_PLAN.md`
- **Issue.** In the updated doc: `ViewCatalogEntry` is documented as `definition_sql` / `checkpoint_commit_ts` where the code has `sql_definition` / `created_at_commit_ts` (`src/page/meta.rs:163, 166`) — the latter also semantically misleading; `source_tables`' `count: u32` prefix is undocumented; the `LeafCompaction` payload is described as `retired_count: u32` + chain *heads* where the code writes `encode_drop_page_list` (a `page_encoding: u8` discriminator, whole chains); and §8.2 names `segments`/`slots` without byte layouts, so the manifest cannot be parsed from the spec. Outside the plan's three-doc scope, `docs/ARCHITECTURE.md` (lines 8, 55, 230, 249, 301) and `docs/IMPLEMENTATION_PLAN.md` (33, 36, 44, 45, 83, 86, 87) still document `weights: [i64; N]` on every PAX leaf, `diff_zset`/`snapshot_zset`, `insert_weighted`/`add_weight`, and `UpdateWeight`/`UpdateInPlace` — now actively contradicting `STORAGE_FORMAT.md`.
- **Fix.** Correct the four field/payload mismatches, expand §8.2 with the manifest element layouts, and extend the cleanup to the two stale docs (or banner `IMPLEMENTATION_PLAN.md` as historical). Add a CI grep gate rejecting the removed identifiers in `docs/`.

#### F-026 — A missing, zero-length, or corrupt CDC file makes `Database::open` fail permanently with no repair path
- **Severity** Medium · **Confidence** High · **Category** bug · **Req** R19, R30
- **Location** `src/cdc/log.rs:47, 73`, `src/cdc/segment.rs:336-344`, `src/cdc/manifest.rs:245`
- **Issue.** A manifest referencing a missing or zero-length active segment, or a `manifest.current` that fails CRC, propagates `Err` out of `CdcLog::open` and therefore out of `Database::open`, with no reconciliation. A zero-length segment is specifically treated as fatal (`file_len < SEGMENT_HEADER_LEN`) rather than as an empty tail. Same class as F-001: a CDC-side fault takes the whole database offline.
- **Fix.** Treat a missing/zero-length referenced segment as a truncated tail (drop the meta, reconcile `last_commit_ts`) and let WAL projection refill; validate `manifest.current` before sweeping `.tmp` candidates and fall back to a verifying one.
- **Test.** Crash-matrix cases that (a) truncate the active `.clog` to 0 bytes, (b) unlink it, (c) flip one byte in `manifest.current` — each asserting `Database::open` succeeds with CDC reconciled from the WAL.

#### F-027 — `normalize_delta_to_schema` drops the `recorded_schema` parameter and is never wired into the read path
- **Severity** Medium · **Confidence** High · **Category** missing-req · **Req** R7
- **Location** `src/cdc/codec.rs:822-854`
- **Issue.** The plan specifies `normalize_delta_to_schema(delta, recorded_schema, target_schema)`; the implementation takes only `(delta, target_schema)`, so normalization is purely positional — the shared prefix is validated by Arrow **data type** only and the rebuilt batch adopts the target's field names wholesale, silently relabeling columns if orders ever diverge. It also has no caller in `src/`: only `codec.rs` tests and `tests/cdc_tests.rs:435`. Consumers must therefore normalize themselves, which the plan's R7 framing does not say. Benign today (no RENAME/DROP COLUMN exists, and `src/db.rs:1053` rejects a NOT NULL added column without a default), so Medium.
- **Fix.** Either accept `recorded_schema` and assert name-and-type equality on the shared prefix, or document the function as positional-only and amend the plan's signature.
- **Test.** Target with a renamed prefix column must `Err`; narrower target `Err`s; prefix type mismatch `Err`s; non-nullable added column with no default and `row_count > 0` `Err`s.

#### F-028 — Zero-weight rows are rejected only at decode, so a producer bug writes a permanently undecodable frame
- **Severity** Medium · **Confidence** High · **Category** bug · **Req** R5
- **Location** `src/cdc/codec.rs:611-619`, `:701-705`
- **Issue.** `encode_cdc_entry` checks only that weights are *present*; the "no zero weights" invariant is enforced exclusively in `decode_cdc_entry`. A producer bug that emits a 0-weight row therefore writes a durable frame that every reader rejects forever — one poisoned frame makes the CDC stream permanently undecodable from that point, instead of failing the offending commit. Currently unreachable because `consolidate_pending_deltas` filters `w != 0`, hence Medium.
- **Fix.** Mirror the check in `encode_cdc_entry` so the invariant is enforced at write time.
- **Test.** A `ZSetDelta` whose weights contain 0 must fail `encode_cdc_entry`; keep the decode-side rejection as a paired regression.

#### F-029 — Z-set semantics assertions are weaker than the plan's bullets require
- **Severity** Medium · **Confidence** High · **Category** test-gap · **Req** R46b(a), R46b(e)
- **Location** `tests/cdc_tests.rs:86-109, 191-207, 243-261, 643-680`
- **Issue.** (a) INSERT(+1), UPDATE(−1/+1) and DELETE(−1) are never asserted *directly* — correctness rests entirely on a global `recon == snapshot` identity that cannot localize a sign error. (b) `-0.0` vs `+0.0` have no distinguishing weight assertion, and NaN appears exactly once, so same-txn NaN-identity consolidation (two identical NaN rows must fold to weight +2) is never exercised. (c) "multi-table commits" never asserts that one frame carries two `ZSetDelta` entries, nor their ascending-`TableId` order — which `batches[3].entries[0] == t1` silently depends on. (d) The gap-free test relies on `thread::sleep(5ms)` for writer overlap and never counts consumed deltas, so if the writers finish first the snapshot equals the final state, zero deltas are applied, and the assertion passes trivially — the test would also pass with tail bootstrap removed. (`writers_done` at line 609 is dead: stored, never loaded.)
- **Fix.** Add direct per-row `weight()` assertions for insert/update/delete and for `±0.0`; insert the same NaN row twice in one txn and assert one row at weight 2; assert `entries.len() == 2` with `table_id`s `[t1, t2]`; replace the sleep with a `Barrier`/counter gate and assert `tailed >= N` plus `snapshot_only != final_state`.

---

### LOW

| ID | Finding | Location | Req |
| :-- | :-- | :-- | :-- |
| F-030 | `DbspCompat::BatchOnly` marker is write-only (no code reads `dbsp_compat`) **and** over-triggers: `lower_relation` always appends a RowId col and pruning runs only inside `optimize()`, so with the optimizer off every base scan is marked `BatchOnly` and `merge_compat` poisons the tree. Plan text is literally satisfied; the gate has no effect. | `src/sql/opt/stats.rs:154-161`, `src/sql/ir/lower.rs:553` | R24 |
| F-031 | `pax-inspect` prints neither `next_view_id` nor `cdc_flushed_commit_ts` (R25 explicitly requires both), and `cmd_verify` never opens `cdc/`, so the plan's "CLI verification" step cannot detect any CDC defect. | `src/bin/pax-inspect.rs:86-104, 591` | R25, R46c |
| F-032 | Sealed-footer `index_offset + 8 + FOOTER_LEN` and `index_offset + 8 + count*16 + FOOTER_LEN` use unchecked `u64` arithmetic — overflow panics in debug (where `CdcCorrupt` is required) and wraps in release. `verify_sealed_trailer` uses `checked_add` for the same computation, so the hardening is inconsistent. Gated by the footer CRC. | `src/cdc/segment.rs:555, 573` vs `:464` | R28 |
| F-033 | `CdcManifest::decode`'s `corrupt` closure captures `cur` by copy, so every `CdcCorrupt` reports `offset: 0` regardless of where decoding failed. Recovery errors elsewhere also hardcode `offset: 0`. | `src/cdc/manifest.rs:102-106`, `src/wal/recovery.rs:198` | R29, R44 |
| F-034 | Cosmetic plan deviations, code self-consistent and docs already match: segment filenames are 16-digit (`seg_{:016}.clog`) not the plan's 10-digit; footer is 36 B not 32 B (the plan's own field list sums to 36, so the plan is arithmetically wrong); GC advances `min_available_commit_ts` to `removed.max_commit_ts + 1` rather than `next_oldest.min_commit_ts`. Also `parse_segment_filename` accepts `"+000000000000001"` as seg 1. | `src/cdc/segment.rs:51, 59-70`, `src/cdc/log.rs:472` | R9, R28, R34 |
| F-035 | Doc comments still reference deleted APIs: `insert_weighted` (`db.rs:2452`), `snapshot_zset` (`txn.rs:225`), `add_weight` as a load-bearing invariant in the `row_has_live_key` safety argument (`btree/mod.rs:631`) — the last leaves the index-VACUUM proof obligation uncheckable. | `src/db.rs:2452`, `src/mvcc/txn.rs:225`, `src/btree/mod.rs:631` | R39, R1 |
| F-036 | Every CDC entry point uses `lock().unwrap()`, so one panic under the lock poisons it and turns every later call — including `close()`, invoked from `Database::drop` — into a panic, i.e. panic-in-drop ⇒ abort. | `src/cdc/log.rs:439` et al. | R35 |
| F-037 | Untested CDC surfaces: slot durability across reopen (the comment at `cdc_tests.rs:790` claims it but never reopens), `CdcSlotNotFound`/`CdcSlotAlreadyExists` (asserted nowhere in the repo), `CdcConfig::validate()` rejections; plus dead test code (`writers_done`) and an unbounded `next_batch_blocking(None)` + `join()` that hangs instead of failing on a missed wakeup. | `tests/cdc_tests.rs:535-568, 609, 790-793` | R46b |
| F-038 | On a database whose earlier runs had CDC disabled, `min_available_commit_ts` is still 0, so `create_cdc_slot(name, 1, …)` succeeds and the consumer silently receives an incomplete stream instead of `CdcSlotExpired`. | `src/cdc/log.rs:333`, `src/cdc/reader.rs:35` | R41 |
| F-039 | `FLAG_HAS_KEYS` is accepted as a known flag but no key section is ever parsed, so a future `.run` block (or a header bit-flip, which the CRC does not cover — F-010) decodes as keyless instead of erroring. | `src/cdc/codec.rs:353-358` | R4 |
| F-040 | `_weight` is no longer a reserved identifier, so `CREATE TABLE t (_weight BIGINT)` is legal while CDC carries a separate out-of-band weights array — a consumer keying on the field name now sees a user column that is not the Z-set weight. | `src/sql/binder.rs:1205, 1543, 2126` | R24 |
| F-041 | `WalManager::append_batch` returns `Ok(Lsn::ZERO)` for an empty slice, indistinguishable from a real LSN, so a caller that then calls `flush_up_to(lsn)` believes it achieved durability for records never appended. Guarded at the only current call site. | `src/wal/manager.rs:369-372` | R43 |
| F-042 | `PaxLeafRef::new` validates each column's `value_offset` against a single `bitmap_stride` rather than the column's real `array_byte_len(slot_capacity)`, so a crafted leaf page can reach `aligned_slice`'s `assert!` (panic) during WAL redo instead of returning `CorruptPage`. Pre-existing logic inside a function this change set touched (`4 *` → `3 *` system arrays, which is itself correct). | `src/page/pax_leaf.rs:267-277`, `src/page/mod.rs:231` | R1 |

---

## 5. Prioritized Remediation Plan

### Tier 1 — Must-Fix (Critical / High / Missing Req)

**Group 1 — Size bounding (root cause: no byte budget anywhere on the logical-delta path).** Fixes F-001, F-020, and half of F-011.
1. Add a byte budget alongside `wal_chunk_rows` in `prepare_commit_deltas`; emit one `.clog` frame per bounded chunk group instead of one per transaction.
2. Validate total frame and per-record payload sizes **before** Stage 1 so an oversized transaction fails pre-commit.
3. Make `encode_wal_frame`/`append_batch` return an error rather than truncating `payload_len`.
4. Make the `Database::open` projection loop non-fatal (record + surface via `CdcStats`; leave frames in the WAL).

**Group 2 — CDC failure semantics (root cause: no poisoning or degradation path on CDC I/O error).** Fixes F-002, F-005, F-013, F-016, and defuses F-012.
1. Add a degraded/poisoned flag to `CdcLog`: once an append fails, refuse further appends until a reopen heals the tail. This restores the plan's recovery invariant by construction and removes the mid-stream-gap class entirely.
2. Poison `SegmentWriter` on write/sync error and `set_len(write_offset)`; drop `active_writer` so the next append rotates.
3. Seal through `&mut` (or restore on error) so writer and meta never diverge; sanitize **every** unsealed segment at open.
4. Return a dedicated committed-but-CDC-degraded outcome from `commit()`; move `finished` bookkeeping before the `?`.
5. Queue the DDL frame for a later drain on catalog-install failure.

**Group 3 — Format identity (independent, small, high value).** Fixes F-003, F-019.
1. Bump `FILE_MAGIC` → `b"PAXDB002"` and `WAL_MAGIC` → `"WAL2"`.
2. Move the meta-page version check ahead of `read_all_frames`/`truncate_to`.
3. Add the `schema_version` gate to `CatalogData::read_from`.

**Group 4 — Open-path resilience (root cause: CDC faults take the whole database offline).** Fixes F-006, F-026.
1. Validate `manifest.current` before sweeping `.tmp`; fall back to a verifying `.tmp`.
2. Restrict the orphan sweep to `seg_id >= next_seg_id` or to frame-less files; rebuild the manifest from segment headers when it is missing.
3. Treat missing/zero-length referenced segments as a truncated tail, not a fatal error.

**Group 5 — Gap-free guarantee.** Fixes F-004.
- Decide `record_cdc` under `commit_assign_lock` after `reserve_commit_ts`, and have slot creation drain in-flight commits (or always record when `cdc/` exists).

**Group 6 — Recovery memory.** Fixes F-009.
- Add the checkpoint-LSN / `cdc_flushed_commit_ts` predicate before buffering chunks; consume or delete the dead `RecoveryResult` field.

**Group 7 — Vacuous tests (these must land with Groups 1–2, or the fixes are unverified).** Fixes F-007, F-008.
- Assert WAL chunk counts via `inspect_file` at the spec'd 15,000 rows / 4096; assert filesystem unlinks via `read_dir` snapshots and propagate `remove_file` failures.

**Dependency order:** Group 3 and Group 7 are independent and can land immediately. Group 1 must precede Group 2's step 1 (otherwise the degraded flag turns F-001 into a permanently degraded log instead of a clean pre-commit rejection). Group 4 is independent. Group 2 must land before F-012's progress guards are relied upon.

### Tier 2 — Optional / Polish (Medium / Low)

- **Concurrency/throughput:** F-017 (move fsyncs out of the publish sequencer), F-018 (drop the Stage 1 clone), F-021 (`catch_unwind` + promote `debug_assert`s), F-036 (poison-tolerant locks).
- **Hardening:** F-011 (bound all `with_capacity` counts), F-032 (`checked_add`), F-010 (widen CRC over the header), F-028 (enforce no-zero-weights at encode), F-039 (reject `HAS_KEYS`), F-042 (validate column array ends).
- **Correctness/consistency:** F-014 (persist manifest before in-memory eviction), F-015 (conditional `pending_deltas` + cap), F-022 (GC with zero consumers; honest `min_pinned` reporting), F-038 (seed `min_available` for pre-CDC history), F-027 (`normalize_delta_to_schema` signature), F-030 (wire or document the `BatchOnly` gate), F-040 (re-reserve `_weight`), F-041 (error on empty `append_batch`).
- **Tests/docs:** F-023 (split crash tests, real C4, aborted-txn C1), F-024 (restore the four lost coverages), F-029 (direct weight assertions, NaN multiplicity, real overlap gate), F-037 (slot durability + error paths), F-025 (doc fixes + CI grep gate), F-031 (`pax-inspect` fields + `cdc/` verification), F-033/F-034/F-035 (offsets, plan text, stale comments).

---

## 6. High-Leverage Adversarial / Differential Tests to Add

Ranked by likelihood of exposing a hidden defect.

1. **Oversized-transaction survival (F-001).** Commit a txn encoding past 256 MiB; assert the failure precedes durability and that `Database::open` succeeds afterwards. Repeat with `cdc.enabled=false` to pin the escape hatch.
2. **Mid-stream CDC gap (F-002).** Extend `test_before_cdc_append_hook` to return `Result<bool>`; skip the append for `T`, commit `T+1`, reopen, assert the stream contains **both**. This currently fails and is the single highest-value test in the set.
3. **WAL-chunk structural assertions (F-007).** 15,000 rows at `wal_chunk_rows=4096`; assert 4 `LogicalDeltaChunk` frames, contiguous `seq`, single `is_last`, final chunk of `15_000 % 4096` rows — plus the recovery differential after a real crash.
4. **Filesystem-level GC (F-008).** `read_dir` snapshots around `ack_cdc_slot`; assert the specific files vanished, and that `vacuum` deletes nothing.
5. **Decoder fuzz, never-panic (F-011, F-032, F-042).** 100k seeded random byte strings (and 100k with valid magics) through `decode_exec_batch`, `decode_cdc_entry`, `decode_cdc_ddl`, `unpack_frame_entries`, `CdcManifest::decode`, `WalRecord::decode_payload`, `MetaPageData/CatalogData::read_from`, and `PaxLeafRef::new`: must return `Ok`/`Err`, never panic, never allocate beyond input length. Run under a ~256 MiB RSS cap.
6. **Single-bit sweep (F-010).** For every bit of an encoded block and of a sealed segment trailer, assert `Err`. Expect current failures across the uncovered header bytes — that is the finding.
7. **`sanitize_active_segment` corruption matrix (F-005, F-026).** Zero-length; header-only; flipped header CRC; frame header truncated at each of 1..27 bytes; `payload_len` = remaining+1 / `u32::MAX` / 0; payload CRC flip in first/middle/last frame; non-monotonic `commit_ts` mid-file; `commit_ts == prev_max`; garbage starting with `CFRM`; garbage starting with `CIDX` with a torn trailer; valid trailer while the manifest says unsealed.
8. **Gap-free differential under real concurrency (F-004, F-029).** `cdc.enabled` ∈ {true,false}; N writer threads on INSERT/UPDATE/DELETE; consumer calls `create_cdc_slot_with_snapshot`, scans, then tails; assert `snapshot + Σdeltas == final state` exactly over 1000 iterations, with a hook parking a writer between Stage 2 and Stage 3, and asserting a minimum delta count so the overlap is proven.
9. **Liveness bounds (F-012, F-037).** (a) `next_batch_blocking(None)` + concurrent `Database` drop returns within 100 ms via `recv_timeout`; (b) `next_batch_blocking(Some(50ms))` with no writers returns on time and burns <5 ms CPU; (c) a manifest with `flushed_commit_ts >` max segment ts must not spin; (d) an inflated non-last `max_commit_ts` must not loop re-opening (bound syscalls).
10. **Short-write injection (F-005, F-013).** A writer accepting 100 bytes then ENOSPC, and an fsync-failing `seal_and_sync`; assert poisoning, exactly one unsealed segment after reopen, an enforced retention cap, and no reader-visible gap.
11. **Frozen `WalRecordType` table (R3).** Assert all 18 discriminants for both `as u8` and `from_u8`, and that `from_u8(0)` and `from_u8(19..=255)` yield `CorruptWal`.
12. **Meta-page byte-offset freeze (R2).** Sentinel values; assert `buf[92..96]`/`buf[96..104]`, no range overlap, checksum sensitivity across `92..104`, and `new()` defaults `next_view_id == 1` / `cdc_flushed_commit_ts == 0`.
13. **Chunk-sequence violations (R44).** For a committed txn: `seq [0,2]`, `[1,0]`, `[0,0]`, `is_last` on seq 0 then seq 1, and no `is_last` — each must return `CorruptWal`. Plus interleaved txns preserving per-txn order, and the `commit_ts == cdc_flushed_commit_ts` boundary projecting exactly `{T+1}`.
14. **Differential column/value identity (R20, R23).** ~30 statements (`SELECT *`, `t.*`, `_row_id`, `RETURNING *`, ON CONFLICT, index-scan and PAX-scan variants, INLJ) asserting the full `(name, type, nullable)` tuple list and all values against hard-coded expectations — the only thing that catches a one-column ordinal drift that still type-checks.
15. **Views-without-CDC differential (R20).** `cdc.enabled=false` with Distinct/GroupBy/Join views; randomized mutations; assert view contents equal a from-scratch re-seed after every commit (proves unweighted seeding and net-zero drops agree).
16. **Legacy-format rejection (F-003).** Fixtures at versions 0, 2, 3 **and** the legacy v1 layout; all must fail `UnsupportedFormatVersion` leaving `data.pax` and `wal.log` byte-identical.
17. **Durability-ordering syscall assertions.** A recording `File` shim asserting `write(tmp) → fsync(tmp) → rename → fsync(dir)` for every manifest write, and `fsync(segment) → manifest write → unlink(evicted)` for rotation + GC.
18. **Roundtrip property matrix (R4/R5).** All 9 `DataType`s × nullability × {all-null, none, mixed} × `row_count ∈ {0,1,7,8,9,4095,4096}` × weights; bit-identical comparison (`to_bits()` for floats), plus empty-string-vs-NULL discrimination and Bool tail-bit behavior at non-aligned slice offsets.

---

## 7. Unverified Areas & Remaining Uncertainties

- **Nothing was compiled or executed.** No `cargo build/test/clippy/fmt` was run, per instruction. Compile-level completeness of the removals, residual dead-code warnings, and the actual pass/fail state of the 798 new lines in `tests/cdc_tests.rs` and 183 in `tests/recovery_tests.rs` are all unverified. Every finding is a static trace.
- **Reachability of F-012** (reader livelock) from a *clean* run could not be established — I could not construct a manifest/file divergence without a prior I/O error. Its exposure is as an amplifier of F-005/F-013, not as an independent defect.
- **F-005 assumes a short `write(2)` is possible** under ENOSPC/EIO on the target filesystem; this was not empirically confirmed.
- **Whether legacy Format-v1 databases exist in the wild** (F-003) is unknown. Git history confirms the version number and magic were both used at `8ae3d5c`/`a209c47`; whether any such file still exists is an operational question, and the plan's "no backwards compatibility" stance may make the misinterpretation acceptable to the author — but failing closed is strictly safer than failing silently.
- **Peak-memory claims** (F-009, F-015) are from code reading, not measurement.
- **`BufferPool::replace_page` / `free_pages_with_wal` ordering:** whether the catalog page can become durable in `data.pax` before its paired `LogicalDdl` WAL frame is flushed (which would break C6 from the storage side) was not traced — `src/storage/` is outside the change set.
- **`decode_exec_batch(..., Some(schema))`** — the R5 "types match supplied schema" branch — has no production caller; its runtime behavior is exercised only by tests.
- **Phase 4B/5 `.run`/`.spine` reuse** of the codec does not exist yet, so F-010's practical impact is projected, not observed.
- **Concurrency findings** (F-004, F-017, F-018, F-021, F-036) were derived by lock-scope tracing, not by running TSan or `loom`. F-004's interleaving in particular deserves a stress test before the fix is designed.
- **`sanitize_active_segment` on a mid-file zeroed region** (power-loss writeback hole) rather than a truncated tail was reasoned about but not tested.
- **`src/exec/batch.rs`, `src/dbsp/view.rs`, `src/dbsp/operator.rs`, `src/sql/views.rs`** were read only as callers/contracts; they are outside the change set and were not audited. F-024 and F-030 reference live code in them whose correctness I did not assess.
