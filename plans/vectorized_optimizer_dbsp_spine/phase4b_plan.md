# Phase 4B Implementation Plan: `MemoryManager` & Out-of-Core Spill-to-Disk

Implements **Phase 4B** of [`specs/vectorized_optimizer_dbsp_spine_spec.md`](file:///home/gigid/dev/fdb/specs/vectorized_optimizer_dbsp_spine_spec.md) (§2, §7.2, §8.1–§8.3, §11, §12).

Phase 4B adds bounded-memory execution and out-of-core spill-to-disk across every stateful vectorized pipeline operator (`CteSpoolSink`/`SpoolBuffer`, `SortSink`, `TopKSink`, `HashAggregateSink`, `DistinctSink`, `WindowSink`, Grace `HashJoin`, and `NestedLoopJoin`), while keeping the Phase 3 in-memory fast path zero-overhead whenever a query fits within `ExecutionConfig::memory_limit_bytes * spill_trigger_ratio`. The on-disk sorted run format (`.run` / `.spine`) and k-way `MergeCursor` are built in their final Format v1 layout so Phase 5 (`ColumnarSpine` & composable DBSP circuits) reuses them with zero format changes.

---

## Goal Description

1. **Unified Memory Accounting (`src/exec/spill/memory.rs`, §8.1):**
   - Implement lock-free `MemoryManager` (owned by `Database` and shared across active queries and future Phase 5 DBSP spines) with atomic `used_bytes`, `peak_bytes`, `spill_trigger_bytes`, and hard `limit_bytes`.
   - Implement RAII `MemoryReservation` guards (`Send + Sync + 'static`) backed by both the global `MemoryManager` and a per-query `QueryMemoryAccount` inside `AtomicExecutionStats`, ensuring `ExecutionStats::peak_memory_bytes` accurately tracks each query's peak memory and guarantees zero leaked bytes on normal completion, error, cancellation, early `LIMIT` stop, or dropped `SqlBatchStream`.
   - Populate `ExecutionStats::{peak_memory_bytes, bytes_spilled, spill_files_created}` and add `Error::MemoryLimitExceeded` and `Error::SpillCorrupt`.
2. **Ephemeral Spill File Lifecycle (`src/exec/spill/manager.rs`, §8.2):**
   - Implement `SpillManager` writing ephemeral runs to `<db_dir>/tmp_spill/q_<query_id>_<seq>.run` (or `ExecutionConfig::spill_dir` when set) without `fsync`, sweeping orphaned `q_*.run` files on `Database::open()` right after acquiring `fdb.lock`.
   - Wrap every spill file in an RAII `Arc<SpillFile>` that unlinks itself on final drop.
3. **Shared `ColumnarBlock` Keys & `.run`/`.spine` File Format (`src/cdc/codec.rs`, `src/exec/spill/run_file.rs`, §8.2):**
   - Implement the reserved `FLAG_HAS_KEYS` section in `ColumnarBlock` (`"FDBB"`) via flat `EncodedKeys { offsets: Vec<u32>, bytes: Vec<u8> }` (while keeping `decode_exec_batch*` rejecting `FLAG_HAS_KEYS` for CDC safety).
   - Implement `RunFileWriter` and `pread`-based lock-free `RunFileReader` for the shared `.run`/`.spine` `"FDBR"` format (64B checksummed header, schema + sort descriptor, `"FDBB"` blocks, CRC32C-checked Sparse Block Index with `min_key`/`max_key`, optional cache-line `BlockedBloomFilter`, and 16B checksummed footer) with defensive bounds checking before every allocation.
4. **Reusable K-Way `MergeCursor` & Radix Hash Partitioner (`src/exec/spill/merge.rs`, `src/exec/spill/hash_part.rs`, §8.3):**
   - Implement `MergeCursor` over any mix of in-memory sorted runs and on-disk `.run`/`.spine` readers, supporting both `MergeMode::RawSort` (OLAP external sort / window) and `MergeMode::ZSetConsolidate` (weight summing with zero-weight elimination for `Distinct` and Phase 5 `ColumnarSpine`), plus $O(\log B)$ `seek(encoded_key)` and automatic multi-pass fan-in reduction when `runs.len() > max_fanin`.
   - Implement `RadixPartitionWriter` with HashDoS-resistant per-execution seeded deterministic hashing, lazy file creation, memory-bounded staging buffers, and largest-buffer-first flushing.
5. **Incremental EOF Flush & Spillable Pipeline Operators (`src/exec/pipeline/`):**
   - Add `VectorizedOp::flush_next` (`FlushStatus::{More, Done, Stopped}`, default no-op `Done`) to `src/exec/pipeline/mod.rs` and `scheduler.rs` (`run_worker` and `StageStepperState`), allowing spilled Grace `HashJoinProbeOp` (including chained multi-way joins and lazy `SqlBatchStream` iteration) to emit incrementally with $O(\text{one partition})$ RAM.
   - Upgrade `SpoolBuffer` / `SpoolSource` to transparently back sealed outputs with `InMemory`, `SpilledRuns`, or lazy `SortedMerge`.
   - Add bounded-memory spill paths to `CteSpoolSink`, `SortSink`, `TopKSink`, `HashAggregateSink` (standard partial-agg + `DISTINCT`-agg), `DistinctSink` (Z-set partitioned consolidation), `WindowSink` (external sort + partition-at-a-time + oversized-partition streaming fallback), `HashJoin` (Grace Hash Join with recursive re-partitioning + chunked skewed-key fallback across all 7 `JoinKind`s), and `NestedLoopJoin`.

---

## Architecture & Key Invariants

### 1. Lock Hierarchy & Concurrency Invariants
Phase 4B introduces zero new cross-subsystem mutexes:
- `MemoryManager` and `QueryMemoryAccount` use lock-free atomics (`AtomicUsize`, `Ordering::AcqRel` / `Relaxed`) only — impossible to deadlock with storage, WAL, CDC, or catalog locks.
- `SpillManager` uses lock-free atomics (`AtomicU64` for query/sequence IDs, `AtomicUsize` for live spill file count) plus an idempotent directory-init guard (`OnceLock` / `Mutex` leaf never calling into any other subsystem).
- `RunFileReader` reads immutable sealed `.run` files via positional `pread` (`FileExt::read_at`), so multiple `SpoolSource` workers (or Phase 5 `ColumnarSpine` readers) can read blocks concurrently with zero lock contention.
- Operator staging locks (`SpoolBuffer`, `HashJoinState`, `HashAggregateSink`, `DistinctSink`, `SortSink`, `WindowSink`) are strictly query-local and never call into `Database`, `BufferPool`, `WalManager`, or `CdcLog` while held.
- Spilled Grace `HashJoinProbeOp::supports_parallel()` returns `false` (checked in `Pipeline::effective_workers` *after* `HashJoinBuildSink::finalize()` has completed), ensuring in-memory joins stay 100% parallel across workers while spilled Grace joins run cleanly on one coordinator thread without `W * P` simultaneous partition buffers.

### 2. Memory Budgeting & Spill Pressure Model
- `Database::open()` creates `MemoryManager::new(config.exec.memory_limit_bytes, config.exec.spill_trigger_ratio)`:
  - `spill_trigger_bytes = ((limit_bytes as f64) * spill_trigger_ratio).floor() as usize`, clamped to `1..=limit_bytes`.
- Every spillable operator holds a `MemoryReservation` and tracks batch memory via `exec_batch_memory_bytes(&batch)` (compacting sparse views via `compact_sparse_views()` before retaining so sliced `StringViewArray`/`BinaryViewArray` buffers never over-count or pin multi-MiB parent buffers) plus explicit structural overhead for hash tables, sort key arenas, and staging vectors.
- **Spill trigger protocol:**
  1. Before retaining a batch or growing a table by `delta`, the operator calls `reservation.try_grow_checked(delta)`:
     - Returns `Ok(MemoryPressure::Ok)` if `used <= spill_trigger_bytes`.
     - Returns `Ok(MemoryPressure::ShouldSpill)` if `spill_trigger_bytes < used <= limit_bytes`.
     - Returns `Err(Error::MemoryLimitExceeded { requested, limit })` if `used + delta > limit_bytes`.
  2. Whenever `ShouldSpill` or `MemoryLimitExceeded` occurs and the operator has spillable buffered state, it flushes its buffered state to disk (sorted `.run` or radix partition files), calls `reservation.release_all()` (or `shrink(freed)`), and retries `try_grow` for the incoming batch.
  3. Only if an indivisible allocation genuinely exceeds `limit_bytes` even with all spillable state flushed does the operator propagate `Error::MemoryLimitExceeded`.
- **Dynamic fanout sizing:** When `limit_bytes` is small (e.g., 2 MiB in stress tests), partition count `P` (`choose_partition_count(budget)`) and merge fan-in `max_fanin` (`choose_merge_fanin(budget, est_block_bytes)`) scale down cleanly (e.g., `P` in `{8, 16, 32, 64}`, `max_fanin` in `2..=64`) so write/read buffers always stay well below `spill_trigger_bytes`.

### 3. Shared `.run` / `.spine` On-Disk Format (Format v1)
Shared verbatim between Phase 4B ephemeral OLAP spills (`.run`) and Phase 5 durable `ColumnarSpine` runs (`.spine`):

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ 1. File Header (64 bytes):                                                 │
│    [0..4]   magic: "FDBR"                                                  │
│    [4..8]   version: u32 (= 1)                                             │
│    [8..12]  flags: u32                                                     │
│               bit 0: RUN_FLAG_SORTED       (blocks carry FLAG_HAS_KEYS)    │
│               bit 1: RUN_FLAG_HAS_WEIGHTS  (blocks carry FLAG_HAS_WEIGHTS) │
│               bit 2: RUN_FLAG_HAS_BLOOM    (BlockedBloomFilter present)    │
│    [12..16] block_count: u32                                               │
│    [16..24] row_count: u64                                                 │
│    [24..32] index_offset: u64                                              │
│    [32..40] bloom_offset: u64 (0 if RUN_FLAG_HAS_BLOOM unset)              │
│    [40..48] schema_offset: u64 (= 64)                                      │
│    [48..52] schema_len: u32                                                │
│    [52..60] reserved: [u8; 8] (must be zero)                               │
│    [60..64] header_crc32c: u32 (CRC32C over bytes [4..60])                 │
├────────────────────────────────────────────────────────────────────────────┤
│ 2. Schema & Sort Descriptor (starts at byte 64, length `schema_len`):      │
│    col_count: u32                                                          │
│    for col in 0..col_count:                                                │
│      data_type: u8, nullable: u8, name_len: u32, name_utf8: [u8; name_len] │
│    sort_key_count: u32                                                     │
│    for key in 0..sort_key_count:                                           │
│      flags: u8 (bit 0 = asc, bit 1 = nulls_first)                          │
├────────────────────────────────────────────────────────────────────────────┤
│ 3. Data Blocks 0..M-1 (each is a §8.2 `ColumnarBlock` "FDBB"):             │
│    CRC32C over [4..20] || payload; includes FLAG_HAS_KEYS iff SORTED,      │
│    FLAG_HAS_WEIGHTS iff HAS_WEIGHTS.                                       │
├────────────────────────────────────────────────────────────────────────────┤
│ 4. Sparse Block Index (at `index_offset`, CRC32C-checked):                 │
│    entry_count: u32 (= block_count)                                        │
│    for b in 0..entry_count:                                                │
│      file_offset: u64, block_len: u32, row_count: u32,                     │
│      min_key_len: u32, min_key: [u8; min_key_len],                         │
│      max_key_len: u32, max_key: [u8; max_key_len]                          │
│    index_crc32c: u32                                                       │
├────────────────────────────────────────────────────────────────────────────┤
│ 5. [Optional] Blocked Bloom Filter (at `bloom_offset`, if HAS_BLOOM):      │
│    num_blocks: u32 (64-byte cache-line blocks, 512 bits/block)             │
│    hash_seed: u64                                                          │
│    data: [u8; num_blocks * 64]                                             │
│    bloom_crc32c: u32                                                       │
├────────────────────────────────────────────────────────────────────────────┤
│ 6. File Footer (16 bytes, at file_len - 16):                               │
│    [0..8]   index_offset: u64                                              │
│    [8..12]  magic: "FDBR"                                                  │
│    [12..16] footer_crc32c: u32 (CRC32C over [0..12])                       │
└────────────────────────────────────────────────────────────────────────────┘
```

- **Defensive validation:** On open and block read, validate file length (`>= 80`), footer magic & CRC, header magic, version `== 1`, reserved zero bytes, header CRC, `schema_offset == 64`, section ordering (`64 + schema_len <= index_offset <= bloom_offset <= file_len - 16`), index CRC, per-block `file_offset + block_len <= index_offset`, and per-block `"FDBB"` CRC. Reject any corruption with `Error::SpillCorrupt { path, reason }` before reserving memory from untrusted counts.

### 4. Incremental EOF Flushing (`VectorizedOp::flush_next`)
To support out-of-core Grace Hash Join inside both push pipelines (`run_worker`) and lazy pull streams (`PipelineBatchIter` / `SqlBatchStream`) without buffering an entire join's output in RAM:
- `VectorizedOp` gains `flush_next(&self, local, ctx, emit) -> Result<FlushStatus>` (default: `Ok(FlushStatus::Done)`).
- In `run_worker`, once `source.next_batch` returns `Ok(None)`, each operator `op_idx = 0..ops.len()` is flushed in order, pushing emitted batches downstream through `ops[op_idx + 1..]` to `sink` until `Done` or `Stopped`.
- In `StageStepperState`, once `source` hits EOF, `flush_op_idx` advances `0..ops.len()`, calling `flush_next` one unit at a time and returning as soon as `self.buffered` has a batch ready.
- Chained spilled joins (`Scan(A) -> HashJoinProbe(B) -> Filter -> HashJoinProbe(C) -> Project`) execute seamlessly: `op[0]` flushes `(A ⋈ B)` into `op[1]`'s probe partitioner, and once `op[0]` reports `Done`, `op[1]` flushes `(A ⋈ B) ⋈ C` downstream!

### 5. Semantic Equivalence Matrix (Spilled vs. In-Memory)
- **Exact float & NULL order:** Reuses `src/index/key.rs` (`total_cmp` bits for `f32`/`f64`, `-0.0 < +0.0`, NaN bit-pattern order, `ASC`/`DESC` bit inversion, `NULLS FIRST`/`NULLS LAST`) and `ColumnarBlock` lossless IEEE-754 bit encoding.
- **Exact integer overflow & precision:** `HashAggregateSink` partial-aggregate spill encodes `SumI64` as exact `i128` (`(hi: Int64 nullable, lo: UInt64)`) and `Avg` as exact `(int_sum_hi: Int64, int_sum_lo: UInt64, float_sum: Float64, count: UInt64)`, eliminating spurious intermediate overflow or float rounding drift.
- **Exact join semantics across all 7 `JoinKind`s (`Inner`, `Left`, `Semi`, `Anti`, `Cross`, `Single`, `Mark { is_in }`):** Including NULL non-null-safe key handling, cross-family type-error / `sql_compare` fallback, and 100% single-key skew fallback via chunked build probing with compact per-probe-row bitsets.

---

## Proposed Changes

### Component 1: Error Variants, Telemetry & Public Exports

#### [MODIFY] [error.rs](file:///home/gigid/dev/fdb/src/error.rs)
- Add `Error::MemoryLimitExceeded { requested: usize, limit: usize }` and `Error::SpillCorrupt { path: PathBuf, reason: String }` with clear `Display` implementations.

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/mod.rs)
- Declare `pub mod spill;` and re-export `MemoryManager`, `MemoryReservation`, `SpillManager`, `MergeCursor`, `MergeMode`, `RunFileReader`, `RunFileWriter`.
- Add an internal `query_mem: Arc<QueryMemoryAccount>` field inside `AtomicExecutionStats`:
  - `AtomicExecutionStats::default()` and `from_stats()` initialize `query_mem` cleanly.
  - `AtomicExecutionStats::query_memory_account(&self) -> &Arc<QueryMemoryAccount>` gives `ExecContext` access to the per-query memory tracker without changing `ExecContext::new` or `SqlBatchStream` public APIs.
  - `AtomicExecutionStats::snapshot(&self)` returns `peak_memory_bytes = self.peak_memory_bytes.load(Relaxed).max(self.query_mem.peak_bytes() as u64)`.
- Update `ExecutionStats` doc comments on `peak_memory_bytes`, `bytes_spilled`, and `spill_files_created` to reflect live Phase 4B tracking.

#### [MODIFY] [lib.rs](file:///home/gigid/dev/fdb/src/lib.rs)
- Re-export `MemoryManager`, `MemoryReservation`, `SpillManager`, `MergeCursor`, `MergeMode` from `crate::exec`.

---

### Component 2: Shared `ColumnarBlock` `FLAG_HAS_KEYS` Extension

#### [MODIFY] [codec.rs](file:///home/gigid/dev/fdb/src/cdc/codec.rs)
- Define flat packed key storage:
  ```rust
  #[derive(Debug, Clone, PartialEq, Eq)]
  pub struct EncodedKeys {
      pub offsets: Vec<u32>,
      pub bytes: Vec<u8>,
  }
  ```
  with `EncodedKeys::new()`, `with_capacity`, `from_row_keys(&[Vec<u8>]) -> Result<Self>`, `len() -> usize` (`offsets.len().saturating_sub(1)`), `key_at(&self, row: usize) -> &[u8]`, `memory_bytes(&self) -> usize`, and `slice(&self, offset: usize, len: usize) -> Self` / `take(&self, indices: &[u32]) -> Self`.
- Add `pub fn encode_keyed_exec_batch(batch: &ExecBatch, keys: Option<&EncodedKeys>, out: &mut Vec<u8>) -> Result<()>`:
  - Shares the exact `ColumnarBlock` `"FDBB"` header, CRC32C over `[4..20] || payload`, column type tags, `nullable_bits`, `has_nulls_bits`, column buffers, and optional `FLAG_HAS_WEIGHTS` with `encode_exec_batch` (which delegates to `encode_keyed_exec_batch(batch, None, out)`).
  - When `keys` is `Some(k)`: sets `FLAG_HAS_KEYS`, validates `k.len() == batch.num_rows()`, and writes `[key_offsets: (row_count + 1) * u32 LE][key_bytes: total_key_bytes]` immediately after `has_nulls_bits` and before payload columns.
- Add `pub fn decode_keyed_exec_batch(input: &mut &[u8], expected_schema: Option<&SchemaRef>) -> Result<(ExecBatch, Option<EncodedKeys>)>`:
  - Validates `"FDBB"` magic, CRC32C, flags, bounds on `col_count`, `row_count`, and when `(flags & FLAG_HAS_KEYS) != 0`, reads and strictly validates `row_count + 1` monotonic `u32` `key_offsets` (`offsets[0] == 0`, `offsets[i] <= offsets[i+1]`, `offsets[row_count] <= remaining_bytes`) before reading `key_bytes`.
- Keep `decode_exec_batch` and `decode_exec_batch_with_names` explicitly rejecting `FLAG_HAS_KEYS` (preserving the Phase 4A CDC invariant that `.clog` frames never contain sort keys).

---

### Component 3: Out-of-Core Spill Core (`src/exec/spill/`)

#### [NEW] [mod.rs](file:///home/gigid/dev/fdb/src/exec/spill/mod.rs)
- Wire submodules: `pub mod hash_part;`, `pub mod manager;`, `pub mod memory;`, `pub mod merge;`, `pub mod run_file;`.
- Export shared helpers (`choose_partition_count`, `choose_merge_fanin`, `SpillError` mapping helper turning codec/IO errors on spill paths into `Error::SpillCorrupt`).

#### [NEW] [memory.rs](file:///home/gigid/dev/fdb/src/exec/spill/memory.rs)
- `MemoryManager`:
  ```rust
  pub struct MemoryManager {
      limit_bytes: usize,
      spill_trigger_bytes: usize,
      used_bytes: AtomicUsize,
      peak_bytes: AtomicUsize,
  }
  ```
  - `new(limit_bytes: usize, spill_trigger_ratio: f64) -> Self`
  - `from_config(cfg: &ExecutionConfig) -> Self`
  - `limit_bytes(&self) -> usize`, `spill_trigger_bytes(&self) -> usize`, `used_bytes(&self) -> usize`, `peak_bytes(&self) -> usize`, `available_bytes(&self) -> usize`, `should_spill(&self) -> bool`
  - `reserve(self: &Arc<Self>, label: &'static str, query_account: Option<Arc<QueryMemoryAccount>>) -> MemoryReservation`
- `QueryMemoryAccount`:
  - Per-query atomic `used_bytes: AtomicUsize`, `peak_bytes: AtomicUsize` updated in lockstep with `MemoryManager` on every grow/shrink/drop.
- `MemoryPressure`: `enum MemoryPressure { Ok, ShouldSpill }`.
- `MemoryReservation` (`Send + Sync + 'static`):
  - `try_grow(&mut self, delta: usize) -> Result<MemoryPressure>` (CAS loop enforcing `cur + delta <= limit_bytes`; updates `peak_bytes` and `query_account`; returns `Err(Error::MemoryLimitExceeded { requested: cur + delta, limit })` if exceeded).
  - `shrink(&mut self, delta: usize)` (saturating, atomically decrements both `mgr.used_bytes` and `query_account.used_bytes`).
  - `resize(&mut self, new_bytes: usize) -> Result<MemoryPressure>` (calls `try_grow` or `shrink`).
  - `release_all(&mut self)` (shrinks `self.reserved` to `0`).
  - `reserved(&self) -> usize`.
  - `impl Drop`: releases any remaining `self.reserved` bytes unconditionally.
- Memory estimation helpers:
  - `record_batch_memory_bytes(batch: &RecordBatch) -> usize`: sums `col.get_array_memory_size()` across columns (handling zero-column batches with minimal fixed overhead, and verifying `StringViewArray`/`BinaryViewArray` variadic data buffer accounting via unit tests).
  - `exec_batch_memory_bytes(batch: &ExecBatch) -> usize`: `record_batch_memory_bytes(&batch.batch) + batch.weights.as_ref().map_or(0, |w| w.get_array_memory_size())`.

#### [NEW] [manager.rs](file:///home/gigid/dev/fdb/src/exec/spill/manager.rs)
- `SpillManager`:
  - Holds `dir: PathBuf`, `dir_ready: OnceLock<()>`, `next_query_id: AtomicU64`, `next_file_seq: AtomicU64`, `active_files: AtomicUsize`, `total_files_created: AtomicU64`, `total_bytes_spilled: AtomicU64`, `ephemeral_dir: bool` (true only for test-only `SpillManager::ephemeral()` so `Drop` cleans up the temp dir).
  - `open(dir: PathBuf, sweep_orphans: bool) -> Result<Self>`: if `sweep_orphans && dir.exists()`, scans `dir` and removes stale `q_*.run` files left by a prior crash (never touching unrelated files or subdirectories).
  - `alloc_query_id(&self) -> u64`.
  - `create_spill_file(&self, query_id: u64, stats: &AtomicExecutionStats) -> Result<(Arc<SpillFile>, File)>`:
    - Lazily creates `self.dir` via `create_dir_all` on first spill.
    - Creates `<dir>/q_<query_id>_<seq>.run` with `OpenOptions::new().read(true).write(true).create_new(true)`.
    - Increments `active_files`, `total_files_created`, and `stats.inc_spill_files_created()`.
  - `record_bytes_spilled(&self, bytes: u64, stats: &AtomicExecutionStats)`.
  - `active_file_count(&self) -> usize` (directly assertable in tests to verify 0 leaked spill files!).
- `SpillFile`:
  - Owns `path: PathBuf` and `active_files: Arc<AtomicUsize>`.
  - `impl Drop`: `let _ = std::fs::remove_file(&self.path); self.active_files.fetch_sub(1, Ordering::Relaxed);`.

#### [NEW] [run_file.rs](file:///home/gigid/dev/fdb/src/exec/spill/run_file.rs)
- Implements the Format v1 `.run` / `.spine` binary format defined in §3 above:
  - Constants: `RUN_MAGIC = *b"FDBR"`, `RUN_VERSION = 1`, `RUN_HEADER_LEN = 64`, `RUN_FOOTER_LEN = 16`, `RUN_FLAG_SORTED = 1 << 0`, `RUN_FLAG_HAS_WEIGHTS = 1 << 1`, `RUN_FLAG_HAS_BLOOM = 1 << 2`.
  - `SortKeyDir { pub asc: bool, pub nulls_first: bool }`.
  - `BlockIndexEntry { pub file_offset: u64, pub block_len: u32, pub row_count: u32, pub min_key: Vec<u8>, pub max_key: Vec<u8> }`.
  - `BlockedBloomFilter`: 64-byte (512-bit) cache-line blocked bloom filter (~10 bits/key, 8 probes within one 64B cache line using double hashing from a 64-bit hash), serialized with CRC32C. Enabled optionally via `RunWriteOptions { sorted, has_weights, enable_bloom, expected_rows }` (off by default for ephemeral OLAP `.run` spills, ready to turn on in Phase 5 for `.spine` runs!).
  - `RunFileWriter`:
    - Writes 64B placeholder header + schema/sort descriptor at construction.
    - `append_block(&mut self, batch: &ExecBatch, keys: Option<&EncodedKeys>, stats: &AtomicExecutionStats) -> Result<()>`:
      - Encodes via `encode_keyed_exec_batch`, validates sortedness (`keys.key_at(0) >= prev_max_key` in debug / sorted mode), records `BlockIndexEntry` (`min_key = first key`, `max_key = last key`), inserts keys into optional `BlockedBloomFilter`, writes sequentially via 64 KiB `BufWriter`, updates `bytes_spilled`.
    - `finish(self) -> Result<Arc<RunFileReader>>`:
      - Writes Sparse Block Index + CRC32C, optional Bloom Filter + CRC32C, 16B Footer + CRC32C.
      - Seeks to offset 0, writes finalized 64B Header + CRC32C, flushes `BufWriter`, and constructs `Arc<RunFileReader>` reusing the open `File` handle!
  - `RunFileReader` (`Send + Sync`, lock-free `pread` via `FileExt::read_at`):
    - `open_file(spill_file: Option<Arc<SpillFile>>, path: PathBuf, file: File) -> Result<Arc<Self>>` (works for both ephemeral `Arc<SpillFile>` `.run` files and Phase 5 durable `.spine` files where `spill_file` is `None`!).
    - Accessors: `schema()`, `sort_dirs()`, `is_sorted()`, `has_weights()`, `block_count()`, `row_count()`, `file_bytes()`, `index_entries()`, `min_key()`, `max_key()`.
    - `read_block(&self, block_idx: usize) -> Result<(ExecBatch, Option<EncodedKeys>)>`: reads `[file_offset .. file_offset + block_len]` via `read_exact_at`, decodes via `decode_keyed_exec_batch`, mapping any decode error to `Error::SpillCorrupt`.
    - `may_contain_key(&self, encoded_key: &[u8]) -> bool`: checks global `[min_key, max_key]` fence bounds + optional `BlockedBloomFilter`.
    - `seek_block(&self, encoded_key: &[u8]) -> Option<usize>`: binary search on `index_entries` returning the first block whose `max_key >= encoded_key` in $O(\log B)$.

#### [NEW] [merge.rs](file:///home/gigid/dev/fdb/src/exec/spill/merge.rs)
- `MergeMode`:
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  pub enum MergeMode {
      /// Emit every row in sorted key order (OLAP ExternalSort, Window, SortMergeJoin).
      RawSort,
      /// Sum `i64` weights of equal keys (`checked_add`), dropping net-zero entries
      /// (Distinct and Phase 5 ColumnarSpine compaction/reads).
      ZSetConsolidate,
  }
  ```
- `MergeRunSource`:
  - `InMemory { batch: ExecBatch, keys: EncodedKeys }`
  - `OnDisk(Arc<RunFileReader>)`
- `MergeCursor`:
  - Maintains per-run cursor state (`current_block_idx`, `current_batch`, `current_keys`, `current_row`), a `MemoryReservation` tracking the currently loaded block per active run, and a `BinaryHeap<Reverse<HeapItem>>` keyed by `(current_key, run_idx, row_idx)`.
  - `new(schema, sources, mode, target_batch_size, reservation) -> Result<Self>`
  - `seek(&mut self, encoded_key: &[u8]) -> Result<()>`: repositions every source via `seek_block` + binary search within the block and rebuilds the heap in $O(K (\log B + \log R))$.
  - `next_batch(&mut self, ctx: &ExecContext<'_>) -> Result<Option<(ExecBatch, EncodedKeys)>>`:
    - Checks `ctx.is_cancelled()`.
    - **`RawSort`:** pops up to `target_batch_size` smallest entries from the min-heap, groups consecutive/per-run `(run_idx, row_idx)` picks or gathers rows into a coalesced `ExecBatch` + `EncodedKeys`, advancing/loading the next block lazily (updating `MemoryReservation` when switching blocks!).
    - **`ZSetConsolidate`:** pops all heap entries matching the current minimum key, accumulates `net_weight: i64` via `checked_add` (using implicit `+1` if `weights` is `None`), skips emission when `net_weight == 0`, emits consolidated row with `weights = Some(Int64Array)` when `net_weight != 0`! (When a key's rows span multiple non-identical payloads — Phase 5 prefix-keyed spines — sub-groups by full encoded row bytes before summing weights so consolidation is always exact.)
- `reduce_sorted_runs(runs: Vec<Arc<RunFileReader>>, schema: &SchemaRef, sort_dirs: &[SortKeyDir], mode: MergeMode, max_fanin: usize, query_id: u64, ctx: &ExecContext<'_>) -> Result<Vec<Arc<RunFileReader>>>`:
  - While `runs.len() > max_fanin`: merges batches of `max_fanin` runs via `MergeCursor` into new sorted `.run` files, dropping consumed input `Arc<RunFileReader>`s immediately so disk usage stays bounded and old `.run` files are unlinked right away!

#### [NEW] [hash_part.rs](file:///home/gigid/dev/fdb/src/exec/spill/hash_part.rs)
- `PartitionHasher`:
  - Initialized from a per-query/per-join random `u64` seed (`RandomState::new().hash_one(0u64)`) for HashDoS resistance, with deterministic `next_depth_seed(seed: u64, depth: u32) -> u64` (SplitMix64 avalanche) so build and probe sides always agree across recursion levels.
  - `partition_of(&self, key_bytes: &[u8], num_partitions: usize) -> usize`: fast seeded 64-bit byte hash `& (num_partitions - 1)` (asserting `num_partitions.is_power_of_two()`).
- `RadixPartitionWriter`:
  - Buffers per-partition `Vec<ExecBatch>` (or compact row slices) for `0..num_partitions`, tracked under a `MemoryReservation`.
  - `write_batch_by_partitions(&mut self, batch: &ExecBatch, part_ids: &[u16], ctx: &ExecContext<'_>) -> Result<()>`:
    - Groups row indices by `part_id`, slices/takes per-partition sub-batches (skipping empty partitions), appends to each partition's staging buffer, and flushes the largest staging buffer to its lazily opened `RunFileWriter` whenever a partition reaches `part_flush_bytes` OR `reservation` signals `ShouldSpill` / `MemoryLimitExceeded`!
  - `finish(self, ctx: &ExecContext<'_>) -> Result<Vec<Option<Arc<RunFileReader>>>>`:
    - Flushes all non-empty staging buffers, finishes open `RunFileWriter`s, drops `MemoryReservation`, and returns `Vec<Option<Arc<RunFileReader>>>` of length `num_partitions`.

---

### Component 4: `Database`, `ExecContext`, Scheduler EOF Flush & Spillable `SpoolBuffer`

#### [MODIFY] [db.rs](file:///home/gigid/dev/fdb/src/db.rs)
- Add `memory_mgr: Arc<MemoryManager>` and `spill_mgr: Arc<SpillManager>` fields to `Database`.
- In `Database::open()`:
  - Construct `memory_mgr = Arc::new(MemoryManager::from_config(&config.exec))`.
  - Resolve `spill_dir = config.exec.spill_dir.clone().unwrap_or_else(|| dir.join("tmp_spill"))`.
  - Construct `spill_mgr = Arc::new(SpillManager::open(spill_dir, true)?)` right after acquiring `fdb.lock` (sweeping any stale `q_*.run` files from a prior crash).
- Add public read-only accessors `Database::memory_manager(&self) -> &Arc<MemoryManager>` and `Database::spill_manager(&self) -> &Arc<SpillManager>`.

#### [MODIFY] [mod.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/mod.rs)
- Add `FlushStatus` enum (`More`, `Done`, `Stopped`).
- Add default method `flush_next(&self, local: &mut Self::LocalState, ctx: &ExecContext<'_>, emit: &mut dyn FnMut(ExecBatch) -> Result<bool>) -> Result<FlushStatus>` to `VectorizedOp` (and `flush_next_dyn` on `DynVectorizedOp`).
- Extend `ExecContext<'a>` with:
  - `memory: Arc<MemoryManager>`
  - `spill: Arc<SpillManager>`
  - `query_id: u64`
  - Keep `ExecContext::new(db, txn, params, config, stats, cancelled)` signature unchanged (clones `Arc::clone(db.memory_manager())`, `Arc::clone(db.spill_manager())`, allocates `query_id = db.spill_manager().alloc_query_id()`).
  - Keep `ExecContext::for_test(...)` unchanged (creates `Arc::new(MemoryManager::from_config(config))` and lazy `Arc::new(SpillManager::ephemeral())`), plus add `#[cfg(test)] pub(crate) fn for_test_with_spill(...)` for spill unit tests.
  - Add convenience methods:
    - `ctx.reserve_memory(&self, label: &'static str) -> MemoryReservation`
    - `ctx.memory_manager(&self) -> &Arc<MemoryManager>`
    - `ctx.spill_manager(&self) -> &Arc<SpillManager>`
    - `ctx.query_id(&self) -> u64`

#### [MODIFY] [scheduler.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/scheduler.rs)
- In `run_worker`:
  - After the source loop exits cleanly (`!pipeline_stop && !ctx.is_cancelled()`), iterate `op_idx` from `0..pipeline.ops.len()`:
    - Split `op_locals` at `op_idx` (`let (head, tail) = op_locals.split_at_mut(op_idx + 1);`).
    - Loop calling `pipeline.ops[op_idx].0.flush_next_dyn(&mut head[op_idx], ctx, &mut |out| { ... push_through_ops(out, &pipeline.ops, tail, op_idx + 1, ctx, sink_fn) ... })` until `FlushStatus::Done` or `FlushStatus::Stopped` (setting `pipeline_stop = true` on `Stopped`).
- In `StageStepperState`:
  - Add `flush_op_idx: Option<usize>` (initialized to `None`).
  - When `source.next_batch_dyn` returns `Ok(None)`, set `self.flush_op_idx = Some(0)` and continue the pull loop instead of immediately setting `self.done = true`.
  - When `self.flush_op_idx == Some(idx)`:
    - If `idx >= ops.len()`, set `self.done = true` and return `Ok(None)`.
    - Otherwise call `ops[idx].0.flush_next_dyn(...)` pushing any emitted batches through `ops[idx + 1..]` into `self.buffered`:
      - `FlushStatus::Done` -> `self.flush_op_idx = Some(idx + 1)`
      - `FlushStatus::Stopped` -> `self.done = true`
      - `FlushStatus::More` -> keep `self.flush_op_idx = Some(idx)`
    - If `!self.buffered.is_empty()`, immediately return `Ok(self.buffered.pop_front())` so `SqlBatchStream` streams lazily with bounded memory!

#### [MODIFY] [spool.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/spool.rs)
- Upgrade `SpoolBuffer` to support both zero-copy RAM and out-of-core `.run` / lazy `MergeCursor` storage:
  ```rust
  enum SealedSpool {
      InMemory {
          batches: Vec<ExecBatch>,
          _reservation: MemoryReservation,
      },
      SpilledRuns {
          runs: Vec<Arc<RunFileReader>>,
      },
      SortedMerge {
          schema: SchemaRef,
          runs: Vec<Arc<RunFileReader>>,
          offset: usize,
          limit: Option<usize>,
      },
  }
  ```
- Staging state (`SpoolStaging` under `Mutex`):
  - Holds `batches: Vec<ExecBatch>`, `reservation: Option<MemoryReservation>`, and `writer: Option<RunFileWriter>`.
  - `push_batch_checked(&self, batch: ExecBatch, ctx: &ExecContext<'_>) -> Result<()>`:
    - If `writer` is already open: writes `batch` directly to `writer.append_block(&batch, None, ctx.stats)`!
    - Otherwise: compacts sparse views, reserves `exec_batch_memory_bytes(&batch)`. If `ShouldSpill` or `MemoryLimitExceeded`, opens a sequential `RunFileWriter`, flushes all buffered `batches` + `batch` to it, drops buffered `batches`, and calls `reservation.release_all()`!
  - `seal_checked(&self, ctx: &ExecContext<'_>) -> Result<()>`: if `writer` is open, finishes it into `SealedSpool::SpilledRuns`; otherwise seals `SealedSpool::InMemory` transferring the `MemoryReservation` so memory stays accounted for until the `SpoolBuffer` drops!
  - `seal_sorted_merge(&self, schema: SchemaRef, runs: Vec<Arc<RunFileReader>>, offset: usize, limit: Option<usize>)`: seals `SealedSpool::SortedMerge` (used directly by spilled `SortSink` / `TopKSink`!).
  - Keep `push_batches` / `seal` convenience helpers for existing unit tests.
- Update `CteSpoolSink`:
  - `LocalState` holds `batches: Vec<ExecBatch>` + `reservation: MemoryReservation`; when `consume` hits memory pressure, flushes `local.batches` directly into `self.buffer.push_batch_checked(...)` and releases local reservation!
- Update `SpoolSource`:
  - `InMemory`: unchanged lock-free `next_idx.fetch_add(1)`.
  - `SpilledRuns`:
    - Unordered (`!self.ordered`): lock-free atomic `next_idx.fetch_add(1)` mapping to `(run_idx, block_idx)` and calling `run.read_block(block_idx)` concurrently via `pread`!
    - Ordered (`self.ordered`): sequential block cursor `0..total_blocks`.
  - `SortedMerge`:
    - `max_parallelism = 1`; `init_local` constructs a fresh `MergeCursor::new(schema, runs, MergeMode::RawSort, ctx.target_batch_size(), ctx.reserve_memory("spool_merge"))` with `skip_remaining = offset` and `take_remaining = limit`.
    - `next_batch` pulls from `MergeCursor`, applies `offset`/`limit` slicing cleanly, and returns `Ok(None)` when exhausted!

---

### Component 5: Spillable Physical Operators

#### [MODIFY] [sort.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/sort.rs)
1. **`SortSink` (External Merge Sort):**
   - `SortLocal`: `{ batches: Vec<ExecBatch>, reservation: MemoryReservation, spilled_runs: Vec<Arc<RunFileReader>>, has_dynamic: bool }`.
   - Helper `flush_sorted_run(schema, order_by, batches, ctx) -> Result<Arc<RunFileReader>>`:
     - Concats `batches`, evaluates sort keys into `EncodedKeys`, sorts `0..n` by `EncodedKeys`, reorders `ExecBatch` and `EncodedKeys`, writes sorted blocks (`target_batch_size` rows each) to `RunFileWriter` (`RUN_FLAG_SORTED`, `FLAG_HAS_KEYS`, `RUN_FLAG_HAS_WEIGHTS` if weighted), and finishes into `Arc<RunFileReader>`.
   - In `consume`: compact sparse views, check `reservation.try_grow(bytes + sort_headroom)`. If `ShouldSpill` / `MemoryLimitExceeded` and `!local.batches.is_empty()` and `!local.has_dynamic`, flush `local.batches` via `flush_sorted_run`, release `local.reservation`, and retry reserving the incoming batch.
   - In `combine`: collect `local.spilled_runs`; if any run has already spilled OR combining `local.batches` crosses `spill_trigger_bytes`, flush `local.batches` to a sorted `.run` file immediately and release its reservation.
   - In `finalize`:
     - If `spilled_runs.is_empty()` and in-memory sort fits in budget: run exact Phase 3 in-memory sort, publishing into `self.output` via `push_batch_checked` / `seal_checked`.
     - Otherwise: flush any remaining `staged` batches into a final sorted `.run` file, run `reduce_sorted_runs` if `runs.len() > max_fanin`, and call `self.output.seal_sorted_merge(self.schema, runs, 0, None)` (or `SpilledRuns` when `order_by.is_empty()`)!
2. **`TopKSink` (`ORDER BY ... LIMIT k [OFFSET o]`):**
   - Track `TopKLocal` batches + heap memory with `MemoryReservation`.
   - If `TopKLocal` exceeds `spill_trigger_bytes` (e.g., very large `k + offset` under a tight memory limit) and `!fallback_dynamic`: drain the current heap rows as a sorted `.run` file, switch `TopKLocal` into external-sort spilling mode, and in `finalize()` reduce runs and seal `SortedMerge { schema, runs, offset: self.offset, limit: Some(self.limit) }`!

#### [MODIFY] [agg.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/agg.rs)
1. **Partial-Aggregate Spill Encoding for `HashAggTable`:**
   - Add `HashAggTable::estimated_memory_bytes(&self) -> usize` (summing `key_map`, `key_bytes_order`, `group_cols`, and all `ColAggAcc` buffers/sets).
   - **Standard (non-`DISTINCT`) aggregates (`!self.has_distinct_aggs()`):**
     - Define deterministic partial-aggregate Arrow schema (`partial_schema`):
       - `[group_col_0 .. group_col_{G-1}]`
       - For each agg:
         - `CountStar` / `Count` -> `Int64`
         - `SumI64` -> `sum_hi: Int64 (nullable, NULL iff !seen)`, `sum_lo: UInt64` (exact lossless `i128`!)
         - `SumU64` -> `UInt64 (nullable)`
         - `SumF64` -> `Float64 (nullable)`
         - `Avg` -> `int_hi: Int64`, `int_lo: UInt64`, `float_sum: Float64`, `count: UInt64` (exact lossless `i128 + f64 + u64`!)
         - `Min(dt)` / `Max(dt)` -> `dt (nullable)`
     - `HashAggTable::drain_to_partial_batch(&mut self, partial_schema) -> Result<(ExecBatch, Vec<Vec<u8>>)>` and `HashAggTable::merge_partial_batch(&mut self, batch: &RecordBatch, ctx: &ExecContext<'_>) -> Result<()>`.
   - **Shared radix-partitioned spill state on `HashAggregateSink`:**
     - `seed: u64`, `spilled: AtomicBool`, `partitioner: Mutex<Option<RadixPartitionWriter>>`.
     - In `consume`: periodically update `local.reservation.resize(local.table.estimated_memory_bytes())`. When `ShouldSpill` / `MemoryLimitExceeded` triggers (and `group_by` is non-empty):
       - Drain `local.table` into a partial-aggregate batch + group keys, hash each group key with `(seed, P)`, write into the shared `RadixPartitionWriter`, reset `local.table`, and `local.reservation.release_all()`!
       - (Ungrouped aggregates without `DISTINCT` have at most 1 group — O(1) memory, never need spilling!)
     - In `combine`: if `spilled` is set or merging `local` into `global` crosses `spill_trigger_bytes`, spill `global` (if non-empty) and `local` into `partitioner` and release memory!
     - In `finalize`:
       - **In-memory fast path (`!spilled`):** unchanged, writing output chunks via `self.output.push_batch_checked(...)` + `seal_checked`.
       - **Partitioned spill path (`spilled`):**
         - Flush any remaining `global` groups into `partitioner`, finish `partitioner` -> `Vec<Option<Arc<RunFileReader>>>`.
         - Process each non-empty partition `p` via a LIFO work stack `(depth, reader)`:
           - Load `reader`'s partial-aggregate blocks into a fresh `HashAggTable` under a `MemoryReservation`.
           - If a single partition overflows `spill_trigger_bytes` and `depth < MAX_AGG_RECURSION_DEPTH`, re-partition its remaining + accumulated partial groups with `next_depth_seed(seed, depth + 1)` and push child partitions onto the work stack!
           - Finalize the partition's `HashAggTable` into output chunks, push via `self.output.push_batch_checked(...)`, and immediately drop the `HashAggTable`, its `MemoryReservation`, and `reader` (unlinking the partition `.run` file!).
         - Call `self.output.seal_checked(ctx)?`.
   - **`DISTINCT`-aggregate spill path (`self.has_distinct_aggs()`):**
     - **Grouped (`!group_by.is_empty()`):** When memory triggers spill, switch to raw-projected `(group_cols..., agg_arg_cols...)` radix partitioning by `group_key` (flushing any already-accumulated distinct values / groups first, or writing evaluated `(group_cols, arg_cols)` rows per partition). In `finalize()`, process one group partition at a time into a fresh `HashAggTable` (recursively re-partitioning by `group_key` if multiple groups overflow a partition).
     - **Ungrouped (`group_by.is_empty()`):** If a `HashSet` in `CountDistinct`/`Sum*Distinct`/`AvgDistinct` hits memory trigger, spill the argument values radix-partitioned by `hash(arg_value) % P`, deduplicate per partition in bounded RAM, and combine the per-partition counts/sums cleanly!
2. **`DistinctSink` (Partitioned Z-Set Consolidation):**
   - Track `DistinctLocal` memory via `MemoryReservation`.
   - When `consume` or `combine` hits `ShouldSpill` / `MemoryLimitExceeded`:
     - Flush `DistinctLocal`'s unique rows with their consolidated weights (`ExecBatch::with_weights(rb, weights)` — splitting any rare `|w| > i64::MAX` entry into chunks so `i128` never truncates!) into a shared `RadixPartitionWriter` keyed by `hash(seed, row_key_bytes) % P`, reset `DistinctLocal`, and release its `MemoryReservation`!
   - In `finalize()`:
     - If spilled: finish `partitioner` and process each partition `p` via a LIFO stack (recursing with `next_depth_seed` if a partition overflows), summing Z-set weights per key (`checked_add`), emitting surviving rows (`net_w > 0`) into `self.output.push_batch_checked(...)`, and dropping each partition's table + `.run` file before advancing!

#### [MODIFY] [window.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/window.rs)
- Track staged batches in `WindowSink` (`WindowLocal` + `staged`) with `MemoryReservation`.
- When memory hits `spill_trigger_bytes` (and `!has_dynamic`):
  - Evaluate combined sort keys `(partition_by[0..P] ASC NULLS LAST, order_by[0..O])`, sort buffered batches, write a sorted `.run` file (`RUN_FLAG_SORTED`, `FLAG_HAS_KEYS`), and release `MemoryReservation`!
- In `finalize()`:
  - **In-memory fast path (`spilled_runs.is_empty()`):** unchanged, pushing output chunks via `self.output.push_batch_checked(...)` + `seal_checked`.
  - **Out-of-core path (`!spilled_runs.is_empty()`):**
    - Flush remaining staged batches into a final sorted `.run` file; run `reduce_sorted_runs` if `runs.len() > max_fanin`.
    - Open a `MergeCursor` (`MergeMode::RawSort`) streaming rows in global `(partition_by, order_by)` order.
    - **Partition-at-a-time streaming:**
      - Accumulate rows belonging to the current partition into `part_batches` (under a `MemoryReservation`).
      - When `partition_by` changes (detected by comparing evaluated `partition_by` columns across adjacent rows and against the active partition's boundary key) or `MergeCursor` reaches EOF:
        - Evaluate `peer_start`, `peer_end`, `dense_ranks`, and every `VecWindowFunc` on that single partition (reusing `eval_window_column` verbatim!), push output chunks via `self.output.push_batch_checked(...)`, and clear `part_batches` + release reservation!
    - **Oversized single-partition fallback (e.g., unpartitioned `OVER (ORDER BY x)` over 50 MiB under a 2 MiB budget):**
      - If a single partition exceeds `spill_trigger_bytes` while accumulating:
        - Spill the partition's sorted rows into a single temporary partition `.run` file.
        - **1-pass streaming evaluator** for prefix/ranking/offset functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`/`LEAD` with bounded offset, `FIRST_VALUE`, and `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` over `UNBOUNDED PRECEDING .. CURRENT ROW` in both `ROWS` and peer-buffered `RANGE` mode): streams the partition `.run` file block-by-block maintaining O(1) running state (+ current peer group or offset ring buffer).
        - **2-pass streaming evaluator** for whole-partition frames (`UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING` aggregates + `FIRST_VALUE`/`LAST_VALUE`): Pass 1 reduces the partition `.run` file in O(1) RAM; Pass 2 streams output batches with the constant frame result!
        - For arbitrary bounded sliding `ROWS BETWEEN M PRECEDING AND N FOLLOWING` exceeding RAM: maintain a bounded sliding ring buffer of `M + N + 1` rows (returning `Error::MemoryLimitExceeded` only if a single active frame or single peer group itself genuinely exceeds `limit_bytes`).

#### [MODIFY] [join.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/join.rs)
1. **Grace Hash Join (`HashJoinState`, `HashJoinBuildSink`, `HashJoinProbeOp`):**
   - Replace `HashJoinState::table: OnceLock<HashJoinTable>` with `mode: OnceLock<HashJoinMode>` (`InMemory { table, _reservation }` vs `Spilled { seed, num_partitions, partitions, right_families, mixed_families, total_build_rows, has_any_rows }`), plus shared `seed: u64`, `spilled_flag: AtomicBool`, and `spill_writer: Mutex<Option<BuildSpillState>>` (holding the single shared `RadixPartitionWriter` and accumulated family metadata).
   - Add `HashJoinState::is_spilled(&self) -> bool`.
   - **Build phase (`HashJoinBuildSink`):**
     - `LocalState` tracks staged `RecordBatch`es with `MemoryReservation`.
     - Before building in memory, estimate full `HashJoinTable` RAM (`raw_bytes + n * (8 + 8 + 4 + 16) + bucket_cap * 4 + key_bytes`) and check against `MemoryManager`.
     - Whenever any worker's `consume`, `combine`, or `finalize` hits `ShouldSpill` / `MemoryLimitExceeded` (or `spilled_flag` is already set):
       - Evaluate `right_keys` on the staged batches, encode canonical keys via `encode_join_row_key`, update `right_families` / `mixed_families`, drop NULL non-null-safe build rows (Wait: if `mixed_families` is observed, keep an auxiliary fallback `.run` of all build rows too so cross-family `sql_compare` type-error semantics stay 100% identical!), hash with `(seed, num_partitions)`, and write into the shared `RadixPartitionWriter`, releasing local memory!
     - In `finalize`: either reserve & build `HashJoinMode::InMemory`, or finalize `RadixPartitionWriter` into `HashJoinMode::Spilled`.
   - **Probe phase (`HashJoinProbeOp`):**
     - `supports_parallel(&self) -> bool { !self.state.is_spilled() }`.
     - `LocalState` becomes `HashJoinProbeLocal` (`InMemory` = zero-sized no-op; `Grace(Box<GraceProbeState>)` lazily initialized on first batch if `state.is_spilled()`).
     - **`process()` in Grace mode:**
       - Evaluates `left_keys`, encodes canonical keys + `probe_fams`.
       - Immediately drops NULL non-null-safe rows for `Inner`/`Semi`, or immediately emits unmatched output via `emit(...)` for `Left`/`Anti`/`Single`/`Mark` (zero spill I/O for guaranteed-unmatched rows!).
       - Immediately handles rows hashing to empty build partitions (`state.partitions[p].is_none()`) the same way (drop for `Inner`/`Semi`, emit unmatched immediately for `Left`/`Anti`/`Single`/`Mark`)!
       - If `mixed_families || !has_compatible_families`: routes probe rows into a `cross_family_fallback` `.run` file (handled in `flush_next` via block-nested-loop over all build partitions with exact `probe_fallback_each`).
       - Writes remaining probe rows to `GraceProbeState::probe_partitioner` using the exact `(state.seed, state.num_partitions)`.
     - **`flush_next()` in Grace mode (incremental, 1 probe batch per call):**
       - On first call: finalizes `probe_partitioner` into `probe_partitions`, pushes non-empty `(depth = 0, build_reader, probe_reader)` pairs onto a LIFO `pending_tasks` stack.
       - Maintains `active_task: Option<ActiveGraceTask>` so each `flush_next` invocation processes at most one probe block/tile and returns `FlushStatus::More` (keeping `StageStepperState::buffered` bounded for `SqlBatchStream`!):
         1. **Normal partition (build table fits in partition budget):** loads `build_reader` into `HashJoinTable` with `MemoryReservation`, streams `probe_reader` blocks through the exact existing `JoinStreamEvaluator`, and drops `HashJoinTable` + `probe_reader` on partition completion!
         2. **Oversized partition (`depth < MAX_GRACE_DEPTH = 4`):** re-partitions `build_reader` with `next_depth_seed(seed, depth + 1)`. If `max_child_rows < 0.9 * parent_rows` (real spread), re-partitions `probe_reader` with the same seed (immediately handling empty child build partitions!) and pushes child tasks onto `pending_tasks`.
         3. **Skewed partition (`depth >= MAX_GRACE_DEPTH` or `max_child_rows >= 0.9 * parent_rows`):** runs **Chunked Skewed Build Mode**:
            - Reads `build_reader` in memory-bounded chunks (each chunk builds a `HashJoinTable` fitting in partition budget).
            - For `Inner`/`Cross`: streams `probe_reader` against each build chunk emitting matches directly.
            - For `Left`/`Semi`/`Anti`/`Single`/`Mark`: tracks per-probe-row `matched_bits` (and `saw_null_bits` for `MarkIn`) sized `ceil(probe_rows / 8)` bytes under `MemoryReservation`; emits `Left` and `Single` matches on the fly (raising `"scalar subquery produced more than one row"` immediately on a second match across any chunk!); after the last build chunk, makes one streaming pass over `probe_reader` emitting unmatched/finalized rows for `Left`, `Semi`, `Anti`, `Single`, and `Mark`!
       - If `emit` returns `Ok(false)` (downstream `LIMIT` satisfied), clears `active_task` and `pending_tasks` immediately (releasing reservations and unlinking spill files) and returns `Ok(FlushStatus::Stopped)`.
2. **Spillable `NestedLoopJoinBuildSink` / `NestedLoopJoinProbeOp`:**
   - Track `NestedLoopJoinState` right-side batches under `MemoryReservation`.
   - When right side crosses `spill_trigger_bytes`, spill right-side batches into a sequential `.run` file (`NestedLoopJoinMode::Spilled(Arc<RunFileReader>)`).
   - In `NestedLoopJoinProbeOp::process`, when spilled, tile each left chunk (`chunk_size` rows) across `right_reader`'s blocks one block at a time while preserving the single `JoinStreamEvaluator` match state across all right blocks of that left tile!

#### [MODIFY] [plan.rs](file:///home/gigid/dev/fdb/src/exec/pipeline/plan.rs)
- Verify `RuntimeState` construction and `execute_pipeline_plan` / `open_pipeline_plan_stream` require zero descriptor changes (all spill state lives cleanly inside `SpoolBuffer`, `HashJoinState`, `NestedLoopJoinState`, and operator `LocalState`s, and `PipelinePlan` remains 100% immutable and reusable across prepared-statement executions!).
- Ensure `ResultSink` does not hold an unbounded `SpoolBuffer` spill (final materialized `SqlSession::execute` already converts batches to `Vec<Vec<Value>>`, while `SqlSession::execute_stream` streams directly from `PipelineBatchIter` without `ResultSink`!).

---

### Component 6: Documentation & Comprehensive Verification Suite

#### [MODIFY] [STORAGE_FORMAT.md](file:///home/gigid/dev/fdb/docs/STORAGE_FORMAT.md)
- Document the `FLAG_HAS_KEYS` section in `ColumnarBlock` (`"FDBB"`) and the shared Format v1 `.run` / `.spine` (`"FDBR"`) file layout, sparse block index, blocked bloom filter, and `<db_dir>/tmp_spill/` lifecycle.

#### [NEW] Unit Tests in `src/exec/spill/` and `src/exec/pipeline/`
- `src/exec/spill/memory.rs`: concurrent `try_grow`/`shrink` contention, `spill_trigger_bytes` vs `limit_bytes` (`MemoryLimitExceeded`), RAII drop cleanup, `QueryMemoryAccount` isolation between concurrent queries, `exec_batch_memory_bytes` accuracy on `StringViewArray`/`BinaryViewArray` long strings and zero-column batches.
- `src/exec/spill/manager.rs`: unique `q_<qid>_<seq>.run` naming, RAII unlink on drop, `Database::open` orphan sweep ignoring non-matching files.
- `src/exec/spill/run_file.rs`: round-trip of all 9 `DataType`s + NULLs + `-0.0`/`+0.0`/`NaN` + embedded-NUL `VarChar`/`VarBytes` + `weights = Some/None` + `EncodedKeys` + zero-column batches + empty runs; `BlockedBloomFilter` zero false negatives; `seek_block` accuracy; corruption matrix (bit flip in header, block header, block payload, sparse index, bloom filter, footer, truncated file, oversized untrusted counts) all returning `Error::SpillCorrupt`.
- `src/exec/spill/merge.rs`: `RawSort` vs `ZSetConsolidate` (exact cancellation to 0, overflow error, multi-run stability), mixed in-memory + on-disk runs, `seek(encoded_key)`, multi-pass `reduce_sorted_runs` with `max_fanin = 2` over 25 runs.
- `src/exec/spill/hash_part.rs`: deterministic partitioning, lazy empty-partition elision, largest-buffer-first flush under tight memory budget.
- `src/exec/pipeline/scheduler.rs`: `flush_next` unit tests for chained flushing operators in both `execute_pipeline` and `PipelineBatchIter`, early `LIMIT` stop during `flush_next`, and cancellation during `flush_next`.

#### [NEW] [spill_tests.rs](file:///home/gigid/dev/fdb/tests/spill_tests.rs)
End-to-end SQL & streaming differential stress suite comparing **low-memory spilled execution** (`memory_limit_bytes = 2 MiB`, and even tighter `256 KiB`–`512 KiB` unit cases) against **generous RAM execution** (`memory_limit_bytes = 512 MiB`) for **byte-exact equality** (including `f32`/`f64` bit patterns, NULLs, long strings):
1. **External Merge Sort & Multi-Pass Fan-In:** 50+ MiB dataset under `memory_limit_bytes = 2 MiB` with `ORDER BY` (multi-column `ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`, floats with `-0.0`/`+0.0`/`NaN`, long `VarChar`s); verify `bytes_spilled > 0`, `spill_files_created > 0`, `peak_memory_bytes <= limit`, and exact ordered equality vs. RAM.
2. **Large `TopK` Fallback:** `ORDER BY ... LIMIT 50000 OFFSET 1000` under tiny memory budget verifying external-sort fallback matches RAM identically.
3. **Grace Hash Join (All 7 `JoinKind`s + Multi-Way Chained + Skew):**
   - `INNER`, `LEFT`, `SEMI` (`EXISTS`), `ANTI` (`NOT EXISTS`), `SINGLE` (scalar subquery including >1 row error!), `MARK` (`IN`/`NOT IN`), with and without `residual_on`, NULL join keys, and cross-numeric (`INT32 = INT64 = FLOAT64`) keys under `2 MiB` memory limit on 50+ MiB join inputs.
   - **Extreme Skew Test:** 100% of build rows sharing a single hot key exceeding `memory_limit_bytes`, verifying recursive non-progress detection + chunked skewed build fallback succeeds with exact results across `INNER`, `LEFT`, `SEMI`, `ANTI`, `SINGLE`, and `MARK`.
   - **Chained 3-Way Spilled Join (`A JOIN B JOIN C`):** Both joins spill in the same pipeline, executed via both `SqlSession::execute` and lazy `SqlSession::execute_stream`.
   - **Spilled `NestedLoopJoin`:** Cross / non-equi join exceeding `memory_limit_bytes` completes with exact results.
4. **Partitioned `HashAggregate` & `Distinct`:**
   - High-cardinality `GROUP BY` (100K+ groups, 50+ MiB input) under `2 MiB` limit with `COUNT(*)`, `COUNT(x)`, `SUM(i64)` (including near-`i64::MAX` canceling positive/negative values verifying exact `i128` partial state!), `SUM(u64)`, `SUM(f64)`, `AVG`, `MIN`, `MAX` across all types.
   - `COUNT(DISTINCT x)`, `SUM(DISTINCT x)`, `AVG(DISTINCT x)` both grouped and ungrouped under low memory.
   - `SELECT DISTINCT` and `A EXCEPT B` (Z-set cancellation) under `2 MiB` limit.
5. **External `Window` Evaluation:**
   - Multi-partition `PARTITION BY grp ORDER BY val` (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `SUM`/`AVG`/`MIN`/`MAX` with `ROWS` and `RANGE` frames) under `2 MiB` limit.
   - Unpartitioned `OVER (ORDER BY val)` (single 50+ MiB partition exceeding `2 MiB` limit) verifying oversized-partition streaming fallback matches RAM identically.
6. **Spilled `CteSpoolSink` (`ref_count > 1`):**
   - Large `WITH big AS (...) SELECT ... FROM big a JOIN big b ...` where the CTE itself spills to `.run` and is scanned concurrently/repeatedly by multiple consumers.
7. **Resource Hygiene, Cancellation & Crash-Orphan Sweep:**
   - After every query (normal finish, `LIMIT 10` early stop, `CancelToken::cancel()` mid-spill, runtime error like division-by-zero / `Single` multi-row error, and half-consumed dropped `SqlBatchStream`): assert `db.memory_manager().used_bytes() == 0`, `db.spill_manager().active_file_count() == 0`, and `<db_dir>/tmp_spill/` contains **zero `.run` files**!
   - Plant fake orphaned `q_999_0.run` + an unrelated `keep.txt` in `<db_dir>/tmp_spill/`, reopen `Database::open()`, and assert `q_999_0.run` was swept while `keep.txt` remains untouched.
   - Verify `Error::MemoryLimitExceeded` is returned cleanly (without panic or leak) for an intentionally non-spillable tiny limit (e.g., `memory_limit_bytes = 64` bytes).

---

## Verification Commands

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test spill_tests
cargo test --locked --release --test concurrency_tests
```
