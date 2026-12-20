# Phase 6D implementation plan for selective object-scoped CDC recording, safe view-drop disabling, granular per-object retention, and durable internal CDC configuration

**Status** — Proposed against `00ead0a`. Implements [the specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) §§1, 2, 3.5, 9, 10.4, 10.5, 11 and 12. Builds on [Phase 6A](phase6a_plan.md) (scoped base slots and verified coverage), [Phase 6B](phase6b_plan.md) (durable view checkpoints and recovery) and [Phase 6C](phase6c_plan.md) (durable view output replication). Read [CDC](../../docs/CDC.md), [configuration](../../docs/CONFIGURATION.md), [SQL](../../docs/SQL.md) and [storage layouts](../../docs/STORAGE_FORMAT.md) before changing catalog, segment or manifest persistence.

**Acceptance scenario** — Open a database with no CDC parameters on `DbConfig`. Create three base tables: `orders`, `customers` and high-churn `audit_events`. Create a materialized view `order_totals` over `orders` and a filtered base replication slot `cust_slot` on `customers`. Configure granular retention via SQL: 7 days / 2 GiB on `orders`, 1 hour / 64 MiB on `audit_events`, and 24 hours / 512 MiB on `order_totals` (with a 6C durable view slot on `order_totals`). Commit heavy inserts, updates, deletes and `ALTER TABLE ADD COLUMN` across all three tables. Verify that:

1. While `audit_events` has no view, slot or explicit capture entry, mutations and DDL on `audit_events` buffer zero `pending_deltas`, skip `read_row` on `DELETE`, write zero `LogicalDeltaChunk` WAL records, emit zero `.clog` frames and emit zero `LogicalDdl` events.
2. `orders` and `customers` record complete Z-set deltas and DDL; after a crash without a second checkpoint, `order_totals` recovers from its checkpoint with zero base-table scans and `cust_slot` resumes with exact filtered state.
3. Enabling `audit_events` (`ALTER TABLE audit_events ENABLE CDC;` or `ALTER DATABASE SET CDC CAPTURE TABLES (audit_events);`) persists durably across reopen with no external config file, starts coverage on `audit_events` at `head + 1` without disturbing earlier coverage on `orders` or `customers`, and rejects a historical slot on `audit_events` predating that cut with `CdcSlotExpired` while still admitting one on `orders` from its earlier cut.
4. Advancing the clock past `audit_events`'s 1-hour retention (or exceeding its 64 MiB cap) expires and reclaims `audit_events` history — including compacting dead `audit_events` entries out of mixed sealed segments — without expiring `orders`'s 7-day history or disturbing `order_totals`, while advancing past `order_totals`'s 24-hour output retention expires lagging 6C slots on `order_totals` independently of base CDC.
5. Dropping the 6C slot and then executing `DROP MATERIALIZED VIEW order_totals` atomically removes `order_totals`'s per-view retention override, **automatically disables CDC logging on `orders`** (since nothing else uses `orders`), clears `orders`'s continuous coverage durably before stopping recording, immediately reclaims sealed segments pinned only by `orders`, and leaves `customers` and `audit_events` completely unaffected. Subsequent writes to `orders` emit zero logical deltas without reopening.

## Boundaries and existing code

| Existing behavior | Phase 6D change |
| --- | --- |
| [`DbConfig::cdc`](../../src/db/mod.rs) supplies per-open `CdcConfig` on `Database::open`. Reopening with different settings can silently change recording or caps. | Remove `DbConfig::cdc`. Persist `CdcConfig` — including explicit capture scope and per-table / per-view retention overrides — as an internal WAL-backed object in [`CatalogData`](../../src/page/meta.rs) (Page 1), managed via Rust APIs and SQL DDL/inspection. |
| [`CdcLog::should_record`](../../src/cdc/log.rs) is a single database-wide boolean (`config.enabled \|\| !slots.is_empty() \|\| !view_pins.is_empty()`). One view or slot forces recording for every base table. | Compute an effective base-table recording scope as the union of explicit `CdcConfig::capture`, active/seeding views' transitive base tables, and active durable base-table slots. Record only enabled tables and their DDL. |
| [`Database::delta_recording_armed`](../../src/db/mod.rs) is a monotonic `AtomicBool` that never turns off until reopen, and [`TxnState::dropped_deltas`](../../src/db/txn.rs) aborts any writer when any consumer appears. | Own an immutable `Arc<RecordingPolicy>` inside `CdcLog` synced atomically on every consumer/config change; latch it once per transaction and track `dropped_delta_tables` per table so unwatched tables skip buffering and only abort on `CdcConsumerRaced` when a mutated table itself becomes enabled. |
| [`finish_view_drop`](../../src/db/views.rs) calls `release_view` outside `commit_ddl_gate`, ignores manifest-write failure when clearing the recording floor, and does not clean up per-view config or refresh recording policy. | Serialize `release_view` under `checkpoint_gate.read() -> commit_ddl_gate.write() -> publish`, strip per-view retention atomically in `begin_view_drop`, persist cleared coverage floors **before** disabling recording (fail-closed `pending_disable`), and automatically disable unshared base tables and reclaim their sealed segments on view drop. |
| [`CdcManifest`](../../src/cdc/manifest.rs) stores one global `recording_complete_from: u64` and one global `max_retention_bytes` cap; 6C epochs share one global `view_max_retention_bytes`; neither tracks wall-clock age or per-table bytes. | Replace `recording_complete_from` with `all_tables_complete_from` + `table_complete_from`; add per-table `table_min_available` + `all_tables_min_available`, monotonic `wall_time_ms` and per-segment `table_bytes`; enforce granular time-period and byte retention per table and per view with dead-table segment compaction. |
| [`Database::open`](../../src/db/mod.rs) opens `CdcLog` with caller-supplied `DbConfig::cdc` before reading `CatalogData`. | Split CDC open into catalog-free sanitization (`open_sanitized`), recover `CatalogData::cdc_config` from `data.pax` + `wal.log`, apply config and provisional view pins, reconcile per-object coverage, then project WAL tail. |

Keep a single commit-ordered `.clog` stream (`<db_dir>/cdc/`) so multi-table transactions stay atomic and strictly ordered by `commit_ts`. Never evaluate external row predicates on commit, in WAL projection or in Stage 3: recording stays table-scoped so DBSP views and overlapping slots over an enabled table still receive complete deltas. Keep Format v1 and update `CatalogData`, `.clog` frame headers, `CdcManifest`, `.vclog` headers and view output manifests in place with zero legacy compatibility shims.

### Scope, coverage, and retention invariants

| Concept | Owner & persistence | Semantics |
| --- | --- | --- |
| `CdcCaptureMode` (`Auto`, `AllTables`, `Tables(Vec<TableId>)`) | Internal `CatalogData::cdc_config` (Page 1, WAL-backed) | Explicit capture override. Default `Auto` records nothing on its own; `AllTables` records all existing and future base tables; `Tables` explicitly enables the sorted unique existing IDs in addition to automatic consumers. |
| `CdcRetentionOverride` (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`) | Internal `CatalogData::cdc_config` (`table_retention`, `view_retention`) | Optional per-table and per-view retention overrides; `None` fields inherit database defaults in `CdcConfig`. Resolved values enforce `min_retention_secs <= max_retention_secs` when `max_retention_secs > 0`. |
| `CdcRecordingScope` (`None`, `AllTables`, `Tables(Vec<TableId>)`) | Derived inside `CdcLog` (`recording_policy`) | Effective base-table recording set = `cdc_config.capture` $\cup$ durable base-table slots (`view_epoch.is_none()`) $\cup$ transitive `source_table_ids` of registered and seeding materialized views $\cup$ `pending_disable` (tables whose manifest floor clear has not yet succeeded on disk). Excludes `CdcSubscription::View` slots (covered via their view) and constant views with empty `source_table_ids`. |
| `all_tables_complete_from: u64`, `table_complete_from: BTreeMap<TableId, u64>` | `cdc/manifest.current` | Inclusive first `commit_ts` continuously recorded for all tables (`0` when `AllTables` is inactive) and per tracked base table (`> 0`). |
| `min_available_commit_ts`, `all_tables_min_available`, `table_min_available` | `cdc/manifest.current` | Global physical segment eviction floor, global `AllTables` availability floor (advances when any table expires or is compacted out of a segment), and per-table logical expiration floors. |

For any base table `t`:

- `rec_from(t) = min_nonzero(all_tables_complete_from, table_complete_from.get(t))`.
- If `pending_gap` is set or `rec_from(t) == 0`, history for `t` is unavailable (`floor(t) = latest_commit_ts + 1`).
- Otherwise `floor(t) = max(min_available_commit_ts, table_min_available.get(t).unwrap_or(0), rec_from(t), reseed_through + 1)`.
- For a nonempty table set `S` (a base slot's `Tables` or a view's transitive base tables): `floor(S) = max_{t in S} floor(t)`. An empty set (e.g., a constant view `SELECT 1`) requires no base-table history (`floor = 0`).
- For `AllTables`: `floor = latest_commit_ts + 1` if `all_tables_complete_from == 0 || pending_gap`, else `max(min_available_commit_ts, all_tables_min_available, all_tables_complete_from, reseed_through + 1)`.

**Coverage transition rules (all intentional base-scope mutations hold `checkpoint_gate.read() -> commit_ddl_gate.write()`):**

1. **Expanding `AllTables` (inactive $\to$ active at `head`):** Set `all_tables_complete_from = head + 1`. Preserve all existing nonzero entries in `table_complete_from` so already-enabled tables retain their earlier history.
2. **Shrinking `AllTables` (active with `F_all` $\to$ inactive):** Before setting `all_tables_complete_from = 0`, for every table `t` remaining in `EffectiveRecordingScope`, set `table_complete_from[t] = min_nonzero(table_complete_from.get(t), F_all)`. Remove `table_complete_from` entries outside the new scope.
3. **Enabling a table `t` at `head`:** If `rec_from(t) == 0`, set `table_complete_from[t] = head + 1`. Never raise an existing nonzero floor.
4. **Disabling a table `t` (persist-before-stop rule):** Never remove `t` from `EffectiveRecordingScope` / `recording_policy` until the `manifest.current` write clearing `table_complete_from[t]` (and/or `all_tables_complete_from`) has **succeeded** on disk. If that manifest write fails (e.g., ENOSPC), keep `t` in `pending_disable` (continuing to record `t` conservatively) until a subsequent manifest write succeeds or reopen reconciles from `CatalogData`. This guarantees that an unrecorded commit window can never coexist with an older `table_complete_from[t]` on disk if `t` is later re-enabled before a crash.

## P6D.1 — Persist internal `CdcConfig` with per-object retention in `CatalogData` and remove `DbConfig::cdc`

**Files** — `src/cdc/mod.rs`, `src/page/meta.rs`, `src/db/{mod,catalog,cdc,checkpoint}.rs`, `src/bin/pax-inspect.rs`, `src/lib.rs`.

```rust
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum CdcCaptureMode {
    #[default]
    Auto,
    AllTables,
    Tables(Vec<TableId>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CdcRecordingScope {
    None,
    AllTables,
    Tables(Vec<TableId>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CdcRetentionOverride {
    /// Minimum retention window in seconds (`None` = inherit DB default; `Some(0)` = eager GC).
    pub min_retention_secs: Option<u64>,
    /// Maximum retention period in seconds (`None` = inherit DB default; `Some(0)` = no age limit).
    pub max_retention_secs: Option<u64>,
    /// Per-object hard byte ceiling (`None` = inherit DB default).
    pub max_retention_bytes: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CdcEffectiveRetention {
    pub min_retention_secs: u64,
    pub max_retention_secs: u64,
    pub max_retention_bytes: usize,
}
```

1. Update `CdcConfig` (`src/cdc/mod.rs`):
   - Replace `enabled: bool` with `pub capture: CdcCaptureMode` (default `Auto`).
   - Add database-wide time retention defaults: `pub min_retention_secs: u64` (default `0`), `pub max_retention_secs: u64` (default `0` = no age limit), `pub view_min_retention_secs: u64` (default `0`), `pub view_max_retention_secs: u64` (default `0` = no age limit).
   - Keep `segment_size_bytes`, `max_retention_bytes`, `view_max_retention_bytes`, `wal_chunk_rows`, `wal_chunk_bytes`, `max_txn_frame_bytes`, `max_txn_delta_rows`, `max_txn_delta_bytes` and `sync_on_append` with existing defaults.
   - Add granular per-object override maps: `pub table_retention: BTreeMap<TableId, CdcRetentionOverride>` and `pub view_retention: BTreeMap<ViewId, CdcRetentionOverride>`.
   - Provide `effective_table_retention(TableId)` and `effective_view_retention(ViewId)` helpers.
   - In `CdcConfig::validate()`: enforce existing bounds, reject empty or duplicate `CdcCaptureMode::Tables`, enforce `min_retention_secs <= max_retention_secs` when `max_retention_secs > 0` for the database defaults AND for every **resolved** per-table and per-view effective retention (so a per-object `min_retention_secs` cannot exceed an inherited default `max_retention_secs`), enforce `max_retention_bytes > 0` on overrides, and reject all-`None` empty overrides (helpers normalize all-`None` overrides by removing the map entry).
2. Remove `DbConfig::cdc` from `DbConfig` (`src/db/mod.rs`). Re-export `CdcCaptureMode`, `CdcRecordingScope`, `CdcRetentionOverride` and `CdcEffectiveRetention` from `src/lib.rs`.
3. Extend Format v1 `CatalogData` (`src/page/meta.rs`) to append `pub cdc_config: CdcConfig` after `next_view_id`. Encode fixed-width little-endian fields:
   - `capture_tag: u8` (`0 = Auto`, `1 = AllTables`, `2 = Tables` + bounded `u32` count + ascending unique `u32` table IDs),
   - 12 `u64` tuning/retention defaults (`segment_size_bytes`, `min_retention_secs`, `max_retention_secs`, `max_retention_bytes`, `view_min_retention_secs`, `view_max_retention_secs`, `view_max_retention_bytes`, `wal_chunk_rows`, `wal_chunk_bytes`, `max_txn_frame_bytes`, `max_txn_delta_rows`, `max_txn_delta_bytes`),
   - `sync_on_append: u8`,
   - `table_retention`: bounded `u32` count + ascending unique `(table_id: u32, flags: u8, optional u64 fields...)`,
   - `view_retention`: bounded `u32` count + ascending unique `(view_id: u32, flags: u8, optional u64 fields...)`.
4. In `CatalogData::read_from`, bound every count against remaining bytes before allocation; reject unknown tags/flag bits, empty/unsorted/duplicate ID lists, `sync_on_append > 1`, any `TableId` not in `CatalogData::tables`, any `ViewId` not in `CatalogData::views`, `u64` values exceeding `usize::MAX`, invalid `CdcConfig::validate()`, and trailing bytes. Update `pax-inspect` to decode, display and verify `CatalogData::cdc_config`.
5. Add Rust APIs on `Database`:
   - `pub fn cdc_config(&self) -> CdcConfig`
   - `pub fn set_cdc_config(&self, config: CdcConfig) -> Result<CdcConfig>`
   - `pub fn update_cdc_config(&self, f: impl FnOnce(&mut CdcConfig)) -> Result<CdcConfig>`
   - `pub fn set_table_cdc_retention(&self, table_id: TableId, retention: Option<CdcRetentionOverride>) -> Result<CdcConfig>`
   - `pub fn set_view_cdc_retention(&self, view_id: ViewId, retention: Option<CdcRetentionOverride>) -> Result<CdcConfig>`
   - `pub fn cdc_recording_scope(&self) -> CdcRecordingScope`
6. Ensure every catalog serialization helper (`catalog_page`, `prospective_catalog_page`, `staged_catalog_image`, `catalog_page_with_views`, `persist_catalog_locked`) writes the live `CatalogState::cdc_config` and checks `Error::PageFull` before mutating state.
7. On `DROP TABLE`, if `table_id` is present in `cdc_config.capture` (`Tables`) or `cdc_config.table_retention`: emit `CdcDdlEvent::DropTable { table_id }` while the table is still enabled, then strip `table_id` from both `capture` (normalizing empty `Tables` to `Auto`) and `table_retention` in the same atomic `DropTable` catalog image.

**Gate** — Round-trip `CatalogData` with all capture modes and per-table/per-view retention overrides; reject corrupt tags/flags, dangling `TableId`/`ViewId` references, cross-default `min > max` violations, `PageFull` and trailing bytes. Verify `set_cdc_config`, `set_table_cdc_retention` and `set_view_cdc_retention` persist across reopen with no `DbConfig` parameter, and verify `DROP TABLE` strips both capture and retention references atomically.

## P6D.2 — Effective recording scope and per-object coverage in `CdcManifest` and `CdcLog`

**Files** — `src/cdc/{manifest,log,mod,segment}.rs`, `src/db/{cdc,views}.rs`, `src/bin/pax-inspect.rs`.

1. Update Format v1 `.clog` `RawFrameHeader` (`src/cdc/segment.rs`) from 28 B to 36 B by adding `wall_time_ms: u64` (covered by `frame_crc32c`). Update `sanitize_active_segment`, `SegmentWriter`, `SegmentReader` and `pax-inspect`.
2. Update Format v1 `CdcSegmentMeta` (`src/cdc/manifest.rs`) to record:
   - `pub min_wall_time_ms: u64`, `pub max_wall_time_ms: u64`,
   - `pub table_bytes: Vec<(TableId, u64)>` (sorted unique `(TableId, encoded_bytes)` for every base table with `ZSetDelta` or `Ddl` entries in that segment).
3. Replace `recording_complete_from: u64` in Format v1 `CdcManifest` (`src/cdc/manifest.rs`) with:
   - `pub all_tables_complete_from: u64`,
   - `pub all_tables_min_available: u64`,
   - `pub table_complete_from: Vec<(TableId, u64)>` (sorted unique `TableId`, `complete_from > 0`),
   - `pub table_min_available: Vec<(TableId, u64)>` (sorted unique `TableId`, `min_available > 0`).
   Bound every count against remaining bytes before allocation; reject unsorted/duplicate IDs, zero floors and trailing bytes. Update `pax-inspect` to validate every base slot against its subscription's coverage floor.
4. In `rebuild_manifest_from_segments`, reconstruct `min_wall_time_ms`, `max_wall_time_ms` and `table_bytes` by scanning frames, and fail closed on continuity: set `all_tables_complete_from = 0`, `table_complete_from = empty`, `pending_gap = true` so no consumer infers per-table coverage without an authoritative manifest.
5. Extend `ViewPins` (`src/cdc/log.rs`) so each view pin (`seeds`, `positions`, `checkpoints`) associates its `ViewId` with the view's transitive `source_table_ids: Vec<TableId>` (stored per pin kind so a seed pin and a checkpoint pin stay cleanly decoupled). Views with empty `source_table_ids` (constant views) neither add tables to `EffectiveRecordingScope` nor participate in `pinned_commit_ts()`.
6. Exclude `CdcSubscription::View` slots (`slot.view_epoch.is_some()`) from base-table `EffectiveRecordingScope` and base-table retention pins; their base tables are owned by their registered materialized views.
7. Own `recording_policy: RwLock<Arc<RecordingPolicy>>` **inside `CdcLog`** and update it via one internal helper `sync_policy_locked(&guard)` on every mutation of `config`, `slots`, `view_pins` or `pending_disable`. This makes drift between `CdcLog` and transaction latching impossible and removes all lock-order risk from `ViewSeedPin::drop`.
8. Implement per-object coverage checks in `CdcLog`:
   - `history_available_from_tables(&self, tables: &[TableId], latest: u64) -> u64`
   - `history_available_from_subscription(&self, sub: &CdcSubscription, latest: u64) -> u64`
   - `check_coverage_for_subscription(m: &CdcManifest, name: &str, sub: &CdcSubscription, next: u64) -> Result<()>`
   Use `check_coverage_for_subscription` across `create_slot_acked`, `validate_slot`, `complete_bootstrap`, `ack_slot`, `wait_slot` and `slot_head`. Update ad-hoc `CdcReader` to check `all_tables_min_available` when unfiltered (`table_filter = None`) and `max(min_available_commit_ts, max_{t in filter} table_min_available[t])` when filtered, and allow `segment_for_commit_ts` to skip segments whose `table_bytes` do not intersect a table-filtered reader!
9. Update first-frame `min_available_commit_ts` initialization to use `earliest_active_floor = min_nonzero(all_tables_complete_from, table_complete_from.values().min())`. Update `discard_after(head)` to clamp `all_tables_complete_from`, `all_tables_min_available`, `table_complete_from` and `table_min_available` to `head + 1`, then run scope reconciliation (carrying forward `all_tables_complete_from` if `AllTables` turned off, stripping floors for tables outside the reconciled scope, and initializing newly enabled tables at `head + 1`).
10. In `Database::drop_cdc_slot`, take `checkpoint_gate.read() -> commit_ddl_gate.write()` for **base-table slots** (`slot.view_epoch.is_none()`) before calling `cdc.drop_slot` (enforcing the persist-before-stop rule on coverage floor cleanup), while keeping view-slot drops off `commit_ddl_gate` to preserve `view.lock_enrollment()` ordering.

**Gate** — Unit-test every coverage transition (`Auto -> Tables([T1]) -> Tables([T1, T2]) -> AllTables -> Tables([T2]) -> Auto`), `discard_after`, first-frame initialization, `AllTables` carry-forward, `pending_disable` on injected manifest-write failure, constant views, view slots, and zero-I/O segment skipping on filtered readers.

## P6D.3 — Selective per-table delta buffering, commit encoding, DDL emission and race protection

**Files** — `src/db/{mod,txn,commit,cdc,catalog}.rs`, `src/btree/mod.rs`.

1. Remove `Database::delta_recording_armed: AtomicBool`. Transactions latch `recording_policy: Arc<RecordingPolicy>` once in `begin_txn` / `begin_owned_txn` via `self.cdc.recording_policy()` (one uncontended `RwLock::read()` + `Arc::clone`, zero per-row locks or atomics). `RecordingPolicy` holds:
   - `scope: RecordingScope` (`None`, `AllTables`, or sorted small `Vec<TableId>`),
   - `config: Arc<CdcConfig>`.
2. In `TxnState` (`src/db/txn.rs`):
   - Replace `record_deltas: bool` and `dropped_deltas: bool` with `recording_policy: Arc<RecordingPolicy>` and `dropped_delta_tables: HashSet<TableId>`.
   - Separate `mutated_rows: usize` (total mutations for `OwnedTransaction::write_statement` partial-statement detection) from `buffered_delta_rows: usize` (buffered CDC delta rows bounded by `recording_policy.config.max_txn_delta_rows`).
   - In `push_delta`: increment `mutated_rows`. If `!self.recording_policy.includes(table_id)`, record `table_id` in `dropped_delta_tables` and return `Ok(())` without cloning values or charging `buffered_delta_rows` / `delta_bytes`.
3. In `btree::delete_row` (`src/btree/mod.rs`): add `capture_old_values: bool` (passed as `self.recording_policy.includes(table_id)` from `TxnState::delete`). When `false`, skip `leaf.read_row(&schema, s, None, &ovf_reader)` and return an empty `old_values`, avoiding payload and overflow reads on unwatched deletes.
4. In `TxnState::commit_with_stats` (holding `checkpoint_gate.read() -> commit_ddl_gate.read()`):
   - Sample the **live** `policy = db.cdc.recording_policy()`.
   - Fail closed with `Error::CdcConsumerRaced { txn }` **only** if any `tid` in `self.dropped_delta_tables` satisfies `policy.includes(tid) || db.views.has_sync_views_for(tid)`. Writes to unwatched tables never abort when an unrelated table gains a consumer.
   - Pass `&policy` to `prepare_commit_deltas`: for each `tid` in `self.pending_deltas`, encode WAL `LogicalDeltaChunk`s and `.clog` entries **only** if **live** `policy.includes(tid)` (guaranteeing that an in-flight transaction started before a view/slot drop emits zero post-drop CDC frames!), and populate `view_deltas` **only** if `db.views.has_sync_views_for(tid)`. Consolidate a table only when at least one of the two is true. Enforce `effective_cdc_frame_limit(&policy.config)` pre-commit. Track per-table encoded payload byte sizes so Stage 3 updates `CdcSegmentMeta::table_bytes` accurately without re-decoding the frame!
   - If a commit produces no enabled deltas, `wal_chunks` is empty and `cdc_frame` is `None`; Stage 3 still calls `cdc.note_empty_commit(commit_ts)` so slots and async views advance across unwatched commits.
5. Make `LogicalDdl` emission selective (`src/db/cdc.rs`, `src/db/catalog.rs`):
   - `CREATE TABLE`: emit `CdcDdlEvent::CreateTable` (and reserve `ddl_ts`) **only** when `live_policy.is_all_tables()`.
   - `ALTER TABLE ... ADD COLUMN`: emit `CdcDdlEvent::AddColumn` **only** when `live_policy.includes(table_id)`.
   - `DROP TABLE`: emit `CdcDdlEvent::DropTable` **only** when `live_policy.includes(table_id)` (evaluated before stripping `table_id` from explicit `CdcCaptureMode::Tables` and `table_retention`).

**Gate** — Commit mixed transactions touching watched and unwatched tables. Verify zero `pending_deltas`, zero `LogicalDeltaChunk`s, zero `.clog` frames and zero `LogicalDdl` for unwatched tables (including `DELETE` with overflow blobs). Race `begin_txn` against consumer enablement on (a) the same table (`CdcConsumerRaced`) and (b) an unrelated table (commit succeeds). Verify an in-flight transaction started before a drop emits zero post-drop frames once live `policy` disables the table.

## P6D.4 — Safe view deletion (`DROP MATERIALIZED VIEW`) and automatic CDC disabling

**Files** — `src/db/{views,view_checkpoint,catalog,cdc}.rs`, `src/dbsp/view.rs`, `src/cdc/log.rs`.

Deleting a materialized view touches `CatalogData`, `ViewRegistry`, async worker threads, `ViewCheckpointer`, `CdcLog` pins, `CdcManifest` coverage floors, `recording_policy`, and on-disk view files. Every transition below is required so view deletion automatically disables CDC logging for unshared source tables without introducing silent gaps, dangling catalog references, deadlocks, or leaked pins:

### Lock hierarchy preserved across view drop and config updates

```text
ViewCheckpointer::pass
  -> checkpoint_gate
    -> commit_ddl_gate
      -> view_checkpoints.publish
        -> catalog_persist_lock
          -> views.inner
            -> catalog
              -> cdc.inner
                -> cdc.recording_policy
```

(`Epoch::state` and `view.lock_enrollment()` are never acquired while holding `checkpoint_gate`, `commit_ddl_gate`, or `catalog_persist_lock`.)

### Step-by-step `DROP MATERIALIZED VIEW` protocol

1. **`begin_view_drop` (`checkpoint_gate.read() -> catalog_persist_lock -> views.inner.write()`):**
   - Reject if any dependent view exists (`check_no_dependents`) or if any 6C CDC slot — active, pending, or expired tombstone — references `view_id` (`self.cdc.references_view(id)`).
   - Build the prospective `CatalogData` image omitting **both** `view_id` from `views_catalog` **and** any per-view override for `view_id` from `cdc_config.view_retention` (preventing dangling `ViewId` entries in `CatalogData` on reopen!).
   - Queue `PageImage(CATALOG)` into WAL (`log_catalog_image`), update `CatalogState::views_catalog` and `CatalogState::cdc_config.view_retention`, mark `target.dropping = true` and `target.cancel()`, then install the logged catalog image.
   - Because `set_cdc_config` and `set_view_cdc_retention` validate `ViewId`s against `CatalogState::views_catalog` under `catalog_persist_lock` (never `ViewRegistry` alone), a concurrent `ALTER MATERIALIZED VIEW ... SET CDC RETENTION` racing `begin_view_drop` cannot write a catalog image referencing a dropping view.
2. **`finish_view_drop` — Phase 1 (unregister & stop workers):**
   - Acquire `checkpoint_gate.read() -> commit_ddl_gate.write()` (fixing the existing omission of `checkpoint_gate.read()` before `commit_ddl_gate.write()`!) and call `self.views.finish_drop(&target)?`. Release both gates.
   - Call `view.mark_dropped_and_close_cdc()`, `self.wake_view_barriers()`, and **`view.stop_and_join_async_worker(&self.cdc)`**. Joining the async worker *before* releasing pins guarantees an exiting worker cannot call `update_view_watermark` afterwards and resurrect `view_pins.positions` (and therefore recording) for a dropped view.
3. **`finish_view_drop` — Phase 2 (durability gate before releasing pins):**
   - Wait for `installed.and_then(|()| self.wal.sync_up_to(lsn))?`.
   - **Failure rule (uncertain durable drop):** If catalog install or WAL sync fails, return the error **without** calling `release_view`. Leaving `view_pins.checkpoints` intact keeps the view's source tables conservatively recorded and its history pinned for the rest of the session so a crash recovery that brings the view back can still replay `(C, H]` with zero gaps. If the drop *did* survive on reopen, `Database::open` reconciles without the view, disables unshared tables and sweeps `views/v_<view_id>/`.
4. **`finish_view_drop` — Phase 3 (atomic pin release & automatic disabling):**
   - Acquire `checkpoint_gate.read() -> commit_ddl_gate.write() -> view_checkpoints.lock_publish()` (strictly matching the lock hierarchy above) and call `self.cdc.release_view(view.view_id())`:
     - Holding `publish` after `finish_drop` prevents any concurrent `ViewCheckpointer::write_view` from re-inserting `pin_view_checkpoint` for the dropped view.
     - Holding `commit_ddl_gate.write()` drains all in-flight commits so no commit straddles the scope shrink.
     - Inside `CdcLog::release_view(view_id)`: remove `view_id` from `seeds`, `positions`, and `checkpoints`; recompute the desired `EffectiveRecordingScope` across remaining views, active seeds, durable base slots, and `cdc_config.capture`.
     - For every base table `t` no longer referenced by any remaining consumer or explicit capture entry: stage removing `t` from `manifest.table_complete_from` (and `table_min_available` if no retained segment still carries `t`) and write `manifest.current` atomically.
     - **Persist-before-stop invariant:** Only after `write_manifest_atomic` succeeds does `CdcLog` commit the shrunk `EffectiveRecordingScope` and refresh `recording_policy` (disabling `t` immediately!). If `write_manifest_atomic` fails, add `t` to `pending_disable` so `t` remains conservatively recorded until a later manifest write clears `table_complete_from[t]` on disk (preventing stale-floor resurrection across a subsequent re-enable + crash).
     - Tables still used by another view (including cascaded siblings or a concurrent Phase B `ViewSeedPin`), a base slot, or explicit `cdc_config.capture` stay enabled with their original `table_complete_from[t]` untouched.
   - Release `publish`, `commit_ddl_gate`, and `checkpoint_gate`.
5. **`finish_view_drop` — Phase 4 (off-gate reclamation):**
   - Call `let _ = self.cdc.collect_garbage();`. Because disabled tables are excluded from `min_retention_secs` protection (no historical slot can enroll once continuous coverage is cleared), sealed `.clog` segments belonging solely to newly disabled tables are reclaimed immediately!
   - Call `store.destroy()` to remove `views/v_<view_id>/` (respecting deferred unlinks for live `SpineSnapshot` / `Lease` readers).
6. **Concurrent edge cases explicitly covered:**
   - **Failed/aborted seed (`ViewSeedPin::drop`):** Calls `cdc.release_view_seed(view_id)` which applies the same persist-before-stop cleanup and automatically updates `CdcLog::recording_policy`, disabling tables that only the aborted seed needed.
   - **Immediate same-name recreate (`DROP VIEW v` racing `CREATE VIEW v`):** `ViewPins` is keyed by monotonic non-reused `ViewId`, so `release_view(old_id)` never removes pins or recording for `new_id`.
   - **Cascaded views (`V2` over `V1` + `T2`, `V1` over `T1`):** Dropping `V2` disables `T2` while keeping `T1` enabled for `V1`; then dropping `V1` disables `T1`. If `V1` is dropped while a new cascaded view `V_seed` over `V1` is in Phase B, `V_seed` fails Phase C validation and its `ViewSeedPin::drop` cleans up any remaining seed pins.
   - **Constant views (`SELECT 1`):** Strip `view_retention[view_id]` without touching base-table recording or base pins.

**Gate** — Fault-inject and race every boundary of `DROP MATERIALIZED VIEW`:
1. Drop sole view over `T1` $\to$ verify `cdc_recording_scope() == None`, zero `pending_deltas` and zero `.clog` frames on subsequent writes, and sealed segments reclaimed immediately even when `min_retention_secs > 0`.
2. Drop one of two views sharing `T1` (and a view over `[T1, T2]` beside a view/slot over `[T1]`) $\to$ verify `T2` disables while `T1` keeps its exact earlier `table_complete_from[T1]`.
3. Inject WAL sync failure in `finish_view_drop` $\to$ verify `T1` stays recorded and pinned; reopen and verify clean recovery under both WAL-survived and WAL-lost outcomes.
4. Inject `manifest.current` write failure in `release_view` $\to$ verify `T1` stays conservatively recorded (`pending_disable`), re-enable `T1` + crash $\to$ verify zero silent hole; let next manifest write succeed $\to$ verify `T1` disables cleanly.
5. Race `DROP MATERIALIZED VIEW` against concurrent `checkpoint_view`, `Database::checkpoint`, `set_view_cdc_retention`, `create_cdc_slot`, same-name `CREATE MATERIALIZED VIEW`, active `ViewSeedPin`, and in-flight commits on `T1` (verifying zero post-drop frames and zero deadlocks).

## P6D.5 — Granular per-object retention periods, wall-clock expiry, dead-table compaction and 6C integration

**Files** — `src/cdc/{log,manifest,segment,reader,mod}.rs`, `src/cdc/view_log/{mod,codec,manifest,writer}.rs`, `src/db/{cdc,view_replication}.rs`.

### Wall-clock timekeeping

- Stamp every `.clog` frame (`RawFrameHeader::wall_time_ms`) and every `.vclog` commit header with UTC Unix milliseconds clamped monotonically against `last_wall_time_ms` (`now_ms().max(last_wall_time_ms)`), seeded from existing segments on open.
- Compute segment age as `now_ms.saturating_sub(seg.max_wall_time_ms)` so backward OS/NTP clock jumps yield age `0` and **never** prematurely expire live history.
- Route clock reads through an internal clock abstraction (overridable in tests via deterministic mock clock) so multi-hour and multi-day retention tests execute in milliseconds without wall-clock sleeps.

### Strict 4-tier retention precedence

For every enabled base table `t` (using `cdc_config.effective_table_retention(t)`) and every active 6C view epoch `v` (using `cdc_config.effective_view_retention(v)`):

1. **Hard byte ceilings (`max_retention_bytes` — per-object AND global base-log):** Highest priority; evicts oldest data even across consumer pins and `min_retention_secs`.
2. **Maximum retention period (`max_retention_secs > 0`):** Second priority; expires history whose `age >= max_retention_secs * 1000` even across consumer pins and `min_retention_secs`.
3. **Active consumer pins (base slots, non-constant view seeds/positions/checkpoints, 6C view slots):** Third priority; retains history needed by active consumers within (1) and (2).
4. **Minimum retention period (`min_retention_secs > 0`):** Fourth priority; keeps history for **enabled** objects for at least `min_retention_secs` after write even once consumers have acked/checkpointed past it (or with no slots yet), subordinate to (1) and (2). Disabled objects never retain segments for `min_retention_secs`.

### Base CDC per-table expiration, selective segment unlink, and dead-table compaction

1. **Per-table logical expiration (`plan_gc`):**
   - For each table `t` referenced in `manifest.segments`:
     - Resolve `ret = config.effective_table_retention(t)`.
     - **Idle active segment expiry:** If the active segment is non-empty, `ret.max_retention_secs > 0`, and `now_ms.saturating_sub(active.max_wall_time_ms) >= ret.max_retention_secs * 1000`, seal/rotate the active segment first (or when `EffectiveRecordingScope == None`, seal without opening a replacement!) so idle expired data is never pinned indefinitely by the lack of new writes.
     - For sealed segments containing `t` (oldest first): if `ret.max_retention_secs > 0 && age >= ret.max_retention_secs * 1000`, advance `table_min_available[t] = max(table_min_available[t], seg.max_commit_ts + 1)` and `all_tables_min_available = max(all_tables_min_available, seg.max_commit_ts + 1)`.
     - Sum `seg.table_bytes[t]` across surviving sealed segments for `t`; while total exceeds `ret.max_retention_bytes`, expire oldest sealed segments containing `t`, advancing `table_min_available[t]` and `all_tables_min_available`.
   - Classify each table `t` inside a sealed segment `seg` as **reclaimable** iff:
     - `seg.max_commit_ts < table_min_available[t]` (expired), **OR**
     - no active base slot or view pin for `t` (including `AllTables` slots) is `<= seg.max_commit_ts`, **AND** (`t` is disabled **OR** `now_ms.saturating_sub(seg.max_wall_time_ms) >= ret.min_retention_secs * 1000`).
2. **O(1) whole-segment reclamation:**
   - Any sealed segment `seg` where **every** table in `seg.table_bytes` is reclaimable (and `seg.max_commit_ts <= flushed_commit_ts`, and no `AllTables` slot pin / `AllTables` `min_retention_secs` holds it) is dropped from `manifest.segments` and unlinked — **including non-leading single-table segments** (e.g., reclaiming `T_events`-only segments while an older `T_orders` segment remains live!).
   - Whenever the leading segment(s) are removed, advance physical `min_available_commit_ts = max(min_available_commit_ts, removed.max_commit_ts + 1)`. Whenever any non-leading segment is removed, `all_tables_min_available` is already `>= removed.max_commit_ts + 1`, so unfiltered readers and `AllTables` slots fail closed with `CdcSlotExpired` while `T_orders` readers skip seamlessly across the unlinked `T_events`-only segment.
3. **Dead-table compaction for mixed sealed segments:**
   - When a sealed segment `seg` mixes dead/reclaimable tables with still-live tables and `dead_bytes * 2 >= seg.byte_len` (and either `dead_bytes >= segment_size_bytes / 4` or total base bytes exceed `config.max_retention_bytes`), run a bounded off-commit-lock compaction pass:
     - Read `seg` sequentially (under `MemoryManager` budget), strip `CdcEntry` items belonging to dead/reclaimable tables, drop empty frames, preserve exact original `(commit_ts, txn_id, wall_time_ms)` and multi-table atomicity for surviving live tables, write and `fdatasync` a new sealed segment (`new_seg_id`, rebuilding `table_bytes` and sparse index), `sync_dir`, atomically replace `seg` in `manifest.current` (keeping `manifest.segments` sorted by `min_commit_ts`), then unlink the old `seg`.
     - If `seg` was concurrently dropped before commit, discard the temporary compacted file safely.
   - **Global hard backstop:** After whole-segment unlink and dead-table compaction, if total `manifest.segments` bytes still exceed global `config.max_retention_bytes`, evict oldest sealed segments from the front, advancing `min_available_commit_ts` and `all_tables_min_available` (existing Phase 2 safety invariant).

### Per-view 6C output retention (`src/cdc/view_log/`)

1. Add `wall_time_ms: u64` to `.vclog` commit headers and `(min_wall_time_ms: u64, max_wall_time_ms: u64)` to `Segment` metadata in `views/v_<view_id>/cdc/e_<epoch>/manifest.current`.
2. Store the view's resolved `CdcEffectiveRetention` (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`) and `target` segment size inside `Epoch::state` (replacing immutable `cap`/`target` fields), updated live via `Epoch::apply_config(&CdcConfig)`.
3. In `Epoch::collect()` (and on `open`, `ack`, `publish`, `apply_config`, and periodic retention tick):
   - **Phase 1:** Reclaim segments where `seg.last <= pin` AND `now_ms.saturating_sub(seg.max_wall_time_ms) >= min_retention_secs * 1000` (keeping the newest active segment unless expired by Phase 2).
   - **Phase 2 (age & byte ceiling):** Identify oldest segments exceeding `max_retention_secs` (including an idle final segment if its `max_wall_time_ms` exceeds `max_retention_secs`!) or pushing total bytes over `max_retention_bytes`. Durably expire all overtaken view slots in `cdc/manifest.current` (`expire_view_slots`) **before** advancing epoch `floor` and retiring/unlinking `.vclog` segments (preserving 6C's exact expiry-before-unlink invariant!).
4. **Periodic retention sweep:** Run a lightweight periodic retention check (reusing `ViewCheckpointer`'s maintenance loop or a lazy sweeper thread spawned only when any non-zero `max_retention_secs` / `view_max_retention_secs` is configured) so age-based expiration runs promptly even during idle periods, and enforce retention eagerly on `open`, `checkpoint`, `set_cdc_config`, `create_cdc_slot` and `open_cdc_slot`.

**Gate** — With deterministic mock clock:
1. Verify per-table `max_retention_secs` expires `T_fast` (1h) without affecting `T_slow` (7d), both for single-table segments (O(1) non-leading unlink) and mixed segments (dead-table compaction shrinks bytes while preserving `T_slow` frames byte-for-byte).
2. Verify `min_retention_secs` holds sealed history on enabled tables after ack (allowing historical `create_cdc_slot` attachment), yields to `max_retention_bytes` and `max_retention_secs`, and does **not** hold segments once a table is disabled by `DROP MATERIALIZED VIEW`.
3. Verify backward OS clock jump never expires history prematurely; verify idle active segment expires after `max_retention_secs` with zero new writes.
4. Verify independent per-view `min_retention_secs`, `max_retention_secs` and `max_retention_bytes` across two 6C replicated views (different retention periods, persist-expiry-before-unlink, live tightening via `set_view_cdc_retention`).

## P6D.6 — Two-phase startup, crash recovery, and live config propagation

**Files** — `src/db/{mod,checkpoint,views,view_recovery,view_checkpoint,view_replication}.rs`, `src/cdc/log.rs`.

### Open sequence

1. Open and sanitize `<db_dir>/cdc/` via `CdcLog::open_sanitized(dir.join("cdc"))` (sanitizes segments/manifest with default placeholder config, performs zero GC and defers coverage reconciliation).
2. Open `data.pax` and `wal.log`. On new DB creation, initialize `CatalogData::default()` (containing `CdcConfig::default()`). On reopen, run `recover(&disk, &wal, cdc_last_ts)` and read `MetaPageData` + `CatalogData` (validating `cat.cdc_config`).
3. Install `cat.cdc_config` into `cdc` (`cdc.apply_config(cat.cdc_config.clone())`). Register all catalog table schemas.
4. Resolve each cataloged view's transitive base-table set from `cat.views` and install provisional `0` recovery pins `cdc.pin_view_checkpoint(view.view_id, 0, &transitive_tables)` for every view with `!transitive_tables.is_empty()` **before** `discard_after`, `resolve_history` or WAL projection.
5. Reconcile `EffectiveRecordingScope`, `all_tables_complete_from`, `table_complete_from`, and `table_min_available` inside `discard_after(rec.committed_head)`, then run `resolve_history(rec.committed_head, rec.cdc_flushed_commit_ts)`.
6. Project recovered WAL frames `(cdc_last_ts, wal_latest_ts]` into `CdcLog` (computing `table_bytes` per frame and stamping monotonic `wall_time_ms`). Bound projected frames by hard **`MAX_FRAME_PAYLOAD_LEN`** rather than soft `cat.cdc_config.max_txn_frame_bytes` so lowering the soft cap after a commit never breaks crash projection.
7. Sync projected frames and run `recover_views()`:
   - In `choose_reseeds` (`src/db/view_recovery.rs`): for each view `v`, compute transitive `T(v)`. If `T(v).is_empty()` (constant view), skip base-CDC coverage checks. Otherwise check `self.cdc.history_available_from_tables(&T(v), head) > cut + 1`. Missing or expired history on `T2` reseeds only views depending on `T2`, never views depending solely on `T1`.
   - Prepare 6C view output epochs using the view's resolved `cat.cdc_config.effective_view_retention(view_id)`.
8. After view recovery replaces provisional `0` pins with real checkpoint cuts, run an initial retention enforcement pass (`cdc.collect_garbage()` and per-epoch `collect()`).

### Live `set_cdc_config` / `set_*_cdc_retention` publication

1. Acquire `checkpoint_gate.read() -> commit_ddl_gate.write() -> catalog_persist_lock`.
2. Validate `new_config` (`CdcConfig::validate()`, verify every `TableId` in `capture` and `table_retention` exists in `CatalogState::tables_by_id`, verify every `ViewId` in `view_retention` exists in `CatalogState::views_catalog`, normalize empty overrides and sorted lists) and preflight `CatalogData::write_to` (`PageFull` fails cleanly before any mutation).
3. Persist the updated `CatalogData` via WAL (`log_catalog_image` + `install_logged_catalog_image` + `wal.sync_up_to(lsn)`) **first** so `CatalogData` remains the sole durable authority across crashes.
4. Under `commit_ddl_gate.write()`, update `CatalogState::cdc_config` and call `self.cdc.apply_config_and_reconcile(new_config, self.latest_commit_ts())`:
   - Applies the persist-before-stop invariant for any tables leaving `EffectiveRecordingScope`, updates `all_tables_complete_from` / `table_complete_from` for newly enabled tables at `head + 1`, persists `manifest.current`, and refreshes `recording_policy`.
5. Release `catalog_persist_lock`, `commit_ddl_gate` and `checkpoint_gate` **before** enforcing updated retention:
   - Run `self.cdc.collect_garbage()` if base retention tightened or tables were disabled.
   - Propagate updated `CdcConfig` to all active 6C `Epoch`s (`epoch.apply_config(&new_config)` then `epoch.collect()`).

**Gate** — Crash after WAL catalog sync and before `manifest.current` update for scope expansion, `AllTables -> Tables` shrink, and view drop; verify exact reconciled coverage on reopen. Lower `max_txn_frame_bytes` after committing a large WAL frame (before checkpoint), crash and verify clean WAL projection. Verify per-table view recovery isolation and constant-view recovery without base CDC.

## P6D.7 — SQL DDL and inspection syntax

**Files** — `src/sql/binder/{preprocess,hir,mod}.rs`, `src/sql/{planner,executor}.rs`, `src/bin/fdb-sql.rs`.

Extend `preprocess.rs` using `PostgreSqlDialect` tokenization, PostgreSQL identifier folding/quoting and `crate::stack` accounting:

| SQL Statement | Behavior |
| --- | --- |
| `ALTER DATABASE SET CDC (<key> = <val>, ...)` | Atomically updates database-wide `CdcConfig` fields in `CatalogData` via `update_cdc_config`. Keys: `segment_size_bytes`, `min_retention_secs`, `max_retention_secs`, `max_retention_bytes`, `view_min_retention_secs`, `view_max_retention_secs`, `view_max_retention_bytes`, `wal_chunk_rows`, `wal_chunk_bytes`, `max_txn_frame_bytes`, `max_txn_delta_rows`, `max_txn_delta_bytes` (non-negative integers), `sync_on_append` (`true`/`false`). Rejects unknown/duplicate keys, empty option lists, invalid bounds and trailing tokens. |
| `ALTER DATABASE SET CDC CAPTURE AUTO` | Sets `cdc_config.capture = CdcCaptureMode::Auto`. |
| `ALTER DATABASE SET CDC CAPTURE ALL TABLES` | Sets `cdc_config.capture = CdcCaptureMode::AllTables`. |
| `ALTER DATABASE SET CDC CAPTURE TABLES (t1, t2, ...)` | Resolves table names against catalog (with SQL quoting/folding), rejects unknown/duplicate names and empty lists, sets `cdc_config.capture = CdcCaptureMode::Tables(...)`. |
| `ALTER DATABASE RESET CDC` | Resets `CatalogData::cdc_config` (including all per-object overrides) to `CdcConfig::default()`. |
| `ALTER TABLE <name> ENABLE CDC` | Adds `<name>` to explicit capture (`Auto -> Tables([t])`, `Tables(s) -> Tables(s U {t})`, no-op if already enabled or `AllTables`). |
| `ALTER TABLE <name> DISABLE CDC` | Removes `<name>` from `Tables` (normalizing empty remainder to `Auto`; no-op if `Auto`). Rejects with `Error::SqlPlan` when `capture == AllTables`. |
| `ALTER TABLE <name> SET CDC RETENTION (<key> = <uint \| DEFAULT>, ...)` | Sets/clears per-table `CdcRetentionOverride` fields (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`) via `set_table_cdc_retention`. |
| `ALTER TABLE <name> RESET CDC RETENTION` | Removes the per-table retention override (reverts to database defaults). |
| `ALTER MATERIALIZED VIEW <name> SET CDC RETENTION (<key> = <uint \| DEFAULT>, ...)` | Sets/clears per-view `CdcRetentionOverride` fields (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`) governing that view's 6C output log via `set_view_cdc_retention`. |
| `ALTER MATERIALIZED VIEW <name> RESET CDC RETENTION` | Removes the per-view retention override (reverts to database view defaults). |
| `SHOW CDC CONFIG` | Returns `(setting VARCHAR, value VARCHAR)` rows for all persisted database-wide `CdcConfig` fields plus `effective_scope`. Supported in both `execute` and `execute_stream`. |
| `SHOW CDC OBJECTS` | Returns `(object_type VARCHAR, object_id INT64, object_name VARCHAR, explicit BOOLEAN, views INT64, slots INT64, enabled BOOLEAN, complete_from INT64, min_available INT64, min_retention_secs INT64, max_retention_secs INT64, max_retention_bytes INT64)` for base tables and materialized views (nullable `complete_from` / `min_available` when absent). Supported in both `execute` and `execute_stream`. |

1. Add `BoundStatement` and `PhysicalPlan` variants (`AlterDatabaseSetCdc`, `AlterTableSetCdc`, `AlterTableSetCdcRetention`, `AlterViewSetCdcRetention`, `ShowCdcConfig`, `ShowCdcObjects`) with `EXPLAIN` formatting.
2. Enforce `ensure_no_open_txn` on every `ALTER DATABASE ... CDC`, `ALTER TABLE ... CDC` and `ALTER MATERIALIZED VIEW ... CDC` statement.
3. Update `fdb-sql` help text if applicable.

**Gate** — End-to-end SQL tests in `tests/sql_query_tests.rs` and `tests/cdc_tests.rs`: quoted/mixed-case identifiers, `DEFAULT` field clearing, invalid keys/bounds (`min > max` across DB defaults), transaction rejection (`BEGIN ... COMMIT`), `DISABLE CDC` under `ALL TABLES`, `EXPLAIN`, `execute_stream`, `DROP MATERIALIZED VIEW` / `DROP TABLE` cleanup reflected in `SHOW CDC OBJECTS`, and reopen persistence of every SQL-configured setting.

## P6D.8 — Telemetry, caller migration, verification and sign-off

1. **Telemetry (`src/cdc/mod.rs`):** Extend `CdcStats` with `pub recording_all_tables: bool`, `pub enabled_table_count: usize`, `pub segments_compacted: u64`, and `pub bytes_reclaimed_by_compaction: u64`.
2. **Caller & tool migration:** Update `src/bin/view-cdc-bench.rs`, `src/bin/pax-inspect.rs` and all existing tests/examples that previously mutated `DbConfig::cdc` to configure CDC via `db.set_cdc_config(...)`, `db.update_cdc_config(...)`, `db.set_*_cdc_retention(...)` or SQL. Keep `CdcLog::open_with_config` available for standalone `CdcLog` unit tests.

| Suite | Evidence |
| --- | --- |
| [CDC](../../tests/cdc_tests.rs) | Selective recording acceptance scenario, unwatched table isolation, per-table coverage floors, `CdcConsumerRaced` per-table precision, per-table and per-view retention periods (time + bytes + `min_retention_secs` + idle expiry + backward clock guard + dead-table compaction), SQL & Rust APIs. |
| [Recovery](../../tests/recovery_tests.rs) and [view recovery](../../tests/view_recovery_tests.rs) | Reopen persistence of `CatalogData::cdc_config` and retention overrides, crash across WAL-catalog/manifest boundaries (expansion, shrink, view drop), `pending_disable` safety across manifest write failure, lowering `max_txn_frame_bytes` before crash projection, per-table view recovery isolation, constant-view recovery without base CDC, `pax-inspect verify`. |
| [DBSP](../../tests/dbsp_circuit_tests.rs) and [SQL](../../tests/sql_query_tests.rs) | `DROP MATERIALIZED VIEW` automatic CDC disabling (sole consumer, shared consumer, cascaded views, constant views, 6C view-slot blocking), per-view 6C retention expiry, SQL grammar/validation/transaction rejection. |
| [Concurrency](../../tests/concurrency_tests.rs) and [database hooks](../../src/db/tests.rs) | Concurrent commits on watched and unwatched tables racing `DROP MATERIALIZED VIEW`, `checkpoint_view`, `Database::checkpoint`, `set_cdc_config`, `set_*_cdc_retention`, `create_cdc_slot`, `drop_cdc_slot`, `ViewSeedPin` aborts, and dead-table compaction with zero deadlocks or lost frames. |

**Measurements** — Benchmark (a) a high-churn unwatched OLTP table alongside a watched sibling table (one view + one slot), verifying ~0 logical CDC bytes, zero `pending_deltas` work, and skipped `DELETE` overflow reads; (b) `DROP MATERIALIZED VIEW` immediately returning a previously watched table to baseline OLTP throughput and zero CDC bytes; and (c) mixed-retention tables (`1h` high-churn vs `7d` low-churn), measuring compaction overhead and steady-state `.clog` bytes retained.

**Landing order** — Land P6D.1 (`CatalogData` + per-object retention + removal of `DbConfig::cdc`) and P6D.2 (`CdcManifest` + `.clog` header + `CdcLog` scope/policy) first, then P6D.3 (selective `TxnState` / `delete_row` / DDL), P6D.4 (safe `DROP MATERIALIZED VIEW` + `pending_disable`), P6D.5 (per-object time/byte retention, compaction & 6C integration), P6D.6 (two-phase open & live propagation), P6D.7 (SQL DDL + `SHOW CDC`), then P6D.8 (bench, docs, identifier gate). Update [CDC](../../docs/CDC.md), [configuration](../../docs/CONFIGURATION.md), [SQL](../../docs/SQL.md), [storage format](../../docs/STORAGE_FORMAT.md), [Rust API](../../docs/RUST_API.md), [DBSP](../../docs/DBSP_ZSETS.md), [operations](../../docs/OPERATIONS.md), [architecture](../../docs/ARCHITECTURE.md) and [README](../../README.md). Add `CdcConfig::enabled` and `DbConfig::cdc` to `FORBIDDEN_IDENTIFIERS` in [the identifier gate](../../tests/docs_tests.rs).

Run from the repository root after verifying local disk type and free space. Substitute another local disk if `/var/tmp` is NFS or tmpfs.

```sh
findmnt -T /var/tmp -o TARGET,FSTYPE,AVAIL
work_dir="$(mktemp -d /var/tmp/fdb-phase6d.XXXXXX)"
export TMPDIR="$work_dir" CARGO_TARGET_DIR="$work_dir/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2

cargo test --locked --lib
cargo test --locked --test recovery_tests --test cdc_tests --test view_recovery_tests
cargo test --locked --test dbsp_circuit_tests --test sql_query_tests --test docs_tests
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests --test zz_recursion
cargo test --locked --release --lib db::tests::adversarial
git diff --check
```
