# Independent audit — `46612f7` "vectorized_optimizer_dbsp_spine phase 3 plan comp 1 impl"

**Scope:** Phase 3, **Component 1** only (`ExecutionConfig`, `ExecutionStats`, `ExecBatch`).
**Plan:** [`progress/phase3_vectorized_push_pipelines.md`](../../progress/phase3_vectorized_push_pipelines.md) — checklist item "Component 1", design decisions §2 and §4, detailed breakdown §1, test strategy §7.1.
**Spec:** [`specs/vectorized_optimizer_dbsp_spine_spec.md`](../../specs/vectorized_optimizer_dbsp_spine_spec.md) §4.1, §10.1, §10.3.
**Reviewed artifact:** a `git worktree` pinned at `46612f7`. `src/exec/batch.rs` is byte-identical at `46612f7` and at `HEAD` (`f02c07b`), so the code audited is the code that shipped.
**Companion documents:** [`CHANGE_INVENTORY.md`](CHANGE_INVENTORY.md), [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md), [`REQUIREMENTS.md`](REQUIREMENTS.md), [`probes/`](probes/), [`logs/`](logs/).

No application code was modified. Nothing was fixed.

---

## 1. Executive summary

Component 1 delivers what the plan named, and the parts that the rest of the engine
actually uses are correct. The `DbConfig::scan` → `DbConfig::exec` cutover is complete
and consistent across `src/` and `tests/` (two stale `docs/` references excepted), all
seven `ExecutionConfig` fields and all seven `ExecutionStats` counters exist with the
spec's exact defaults, and `ExecBatch`'s weight-lockstep contract survives a 300-trial
randomized differential fuzz (plus a 200-trial 0-column pass) and five independent
mutation probes. The whole repository
builds, tests (debug **and** release) and lints clean at this commit, with zero clippy
warnings in any touched file. Formatting is the one gate that does not hold: the commit
adds two new `rustfmt` violations in files it touched (C1-F19), masked by a large
pre-existing repo-wide backlog.

The defects are concentrated in one place: **`ExecBatchCoalescer`**, the one piece of
Component 1 that no later component ended up calling. It carries four confirmed
defects — two silent-data-loss paths and two memory-amplification paths — none of which
the unit tests can detect. Separately, `compact_views`, the helper the plan introduced
specifically "so buffered batches never pin oversized backing buffers", is **never called
anywhere in the engine**, and the single test that claims to verify it passes when the
method is replaced by a no-op.

Because `ExecBatchCoalescer` is currently dead code, none of its four defects is
reachable from SQL today. That is the only reason this review does not report a Critical
finding: the same code reached by a Phase 4 spill buffer or a DBSP delta coalescer would
lose rows and amplify memory by ~56×. Everything that *is* reachable
(`ExecBatch::new`/`filter`/`slice`/`take`/`negate`/`weights_slice`/`append_rows`, the
converters, and the config plumbing) was verified correct.

**19 findings: 0 Critical, 4 High, 8 Medium, 7 Low. All 19 are confirmed defects — no unverified risks are reported as findings.**

## 2. Overall implementation verdict

> **ACCEPT WITH REQUIRED REMEDIATION.**

The component is architecturally sound and its live surface is correct. It should not be
built on further until C1-F01 … C1-F04 are fixed, because every one of them is a
*silent* failure mode (lost rows reported as success; unbounded retention reported as
nothing) in a primitive that Phase 4's spill manager and Phase 5's Spine are both
specified to feed. Fixing them is a contained job in a single 132-line struct.

The two test-quality findings (C1-F16, C1-F17) should be fixed in the same pass: as it
stands, a future change could delete `compact_views`' body or `Database::open`'s
validation call and the suite would stay green.

## 3. Requirement-by-requirement compliance

Full matrix with per-requirement evidence in [`REQUIREMENTS.md`](REQUIREMENTS.md). Summary:

| Plan requirement | Verdict | Evidence |
|---|---|---|
| `ExecutionConfig` in `src/exec/mod.rs`, re-exported from `src/lib.rs`, field `exec` on `DbConfig` | **MET** | `exec/mod.rs:57`, `lib.rs:29-33`, `db.rs:88` |
| `memory_limit_bytes` default 512 MiB | **MET** | `exec/mod.rs:47`, `:81` |
| `spill_trigger_ratio` default 0.75 | **MET** | `exec/mod.rs:50`, `:82` |
| `spill_dir: Option<PathBuf>` default `None` | **MET** (doc contradicts itself) | `exec/mod.rs:83`; **C1-F09** |
| `worker_threads` default `available_parallelism().unwrap_or(1).max(1)` | **MET** | `exec/mod.rs:76-80`, `:84` |
| `target_batch_size` default 4096 | **MET** | `exec/mod.rs:44`, `:85` |
| `cursor_chunk_leaves` default 64 | **MET** | `exec/mod.rs:41`, `:86` |
| `spine_mem_budget_bytes` default 32 MiB | **MET** | `exec/mod.rs:53`, `:87` |
| Replace `DbConfig::scan: PaxScanConfig` with `DbConfig::exec` | **MET** | `db.rs:88`, `:100`; `PaxScanConfig` retained at `exec/mod.rs:203` per plan |
| `ExecutionConfig::pax_scan_config(&self) -> PaxScanConfig` for `PaxRangeCursor` | **MET** | `exec/mod.rs:94-100`; 5 call sites in `db.rs` (`:1294, 2343, 2368, 2396, 3044`) plus `exec.cursor_chunk_leaves.max(1)` at `:1257` |
| Update existing `DbConfig` literals across `src/` and `tests/` | **MET** | 5 test files + `db.rs:2998`; `src/bin/*` use `..default()` and needed no change (verified by grep) |
| `ExecutionConfig::validate()` + its `Database::open` call | **SCOPE ADDITION** — asked for by neither plan nor spec | `exec/mod.rs:103-125`, `db.rs:176`. Sound instinct, but incomplete (**C1-F08**) and untested (**C1-F17**) |
| `ExecutionStats` with the 7 named counters | **MET** | `exec/mod.rs:129-137` |
| Atomic counters snapshotted into `ExecutionStats` | **MET** | `AtomicExecutionStats` `exec/mod.rs:141-198`; 4 of 7 never written at HEAD → **C1-F14** |
| `ExecutionStats` on `SqlSession::last_exec_stats()` / `SqlBatchStream::stats()` | **DEFERRED** to Component 6 (per plan) | present at HEAD: `sql/mod.rs:77` |
| `ExecBatch { batch, weights }` + invariant (`len` match, no nulls) | **MET** | `batch.rs:26-32`, `:47-65`; mutation M7 caught |
| 0-column support across `filter`/`take`/`slice`/`concat`/coalescer | **MET** | `batch.rs:147,185,260,304`; probes F05/F06 + 200-trial fuzz |
| Lockstep `filter` | **MET** | `batch.rs:126-165`; mutation M5 caught |
| Lockstep `take` | **MET** for ≥1 column; **PARTIAL** (3 inconsistent OOB behaviours) | `batch.rs:170-199`; **C1-F05** |
| Lockstep `slice` | **MET** | `batch.rs:118-123` |
| Lockstep `concat`, promoting `None` → `+1` when any input is weighted | **MET** (promotion); **PARTIAL** (no schema validation, buffer amplification) | `batch.rs:251-278`; mutation M4 caught; **C1-F03**, **C1-F06** |
| `negate` | **MET** (checked, rejects `i64::MIN`) | `batch.rs:202-220` |
| `drop_zero_weights` | **MET** | `batch.rs:223-235`; mutation M8 caught |
| `compact_views` | **PARTIAL** — implemented and correct, but zero callers and its only test is vacuous | `batch.rs:239-245`; **C1-F16**, **C1-F18** |
| `ExecBatchCoalescer` | **PARTIAL** — chunking/order/weights correct; 4 confirmed defects | `batch.rs:289-420`; **C1-F01…F04, F06, F07** |
| `rows_to_record_batch` | **MET** (skips type check on empty input) | `batch.rs:546-708`; **C1-F10** |
| `record_batch_to_rows` / `append_exec_batch_rows` | **DEVIATED** — neither name exists; delivered as `ExecBatch::append_rows` delegating to the pre-existing `sql::types::append_record_batch_rows` | `batch.rs:281-283`, `sql/types.rs:724`. Functionally equivalent; reuse is the better call. Noted for traceability only. |
| `arrow_schema_from_metas` | **MET** but **untested and uncalled** | `batch.rs:475-481` |
| `value_to_array` | **MET** | `batch.rs:502-541` |
| `extract_value_at` | **MET** (duplicates existing `ColumnReader`) | `batch.rs:711-794`; **C1-F12** |
| `arrow_schema_from_types`, `zero_col_record_batch`, `arrow_type_to_fdb` | **MET** (scope addition, justified) | `batch.rs:424,466,484`; `arrow_type_to_fdb` verified exact inverse of `DataType::to_arrow_type` |
| Verification: `cargo test --locked --all-targets` | **MET** | 21 binaries / 258 tests / 0 failures |
| Verification: `cargo test --locked --release --all-targets` | **MET** | `logs/release_all_targets.log`, exit 0 |
| Verification: `cargo clippy --locked --all-targets`, 0 warnings in touched files | **MET** | 10 warnings, all pre-existing in untouched files |
| Verification: `cargo fmt --all -- --check` scoped to modified files | **NOT MET** | 2 new violations in touched files (`src/lib.rs:28`, `tests/dbsp_tests.rs:13`) → **C1-F19** |
| §7.1 unit tests in `src/exec/batch.rs` | **PARTIAL** | 6 tests; strong on weights, vacuous on compaction, absent on error paths. §7 below. |

Nothing in Component 1's plan text is entirely absent. One naming deviation
(`record_batch_to_rows`/`append_exec_batch_rows`) and one spec item the plan itself
dropped (spec §10.3 asks for `ExecutionStats` on `DatabaseStats`; the plan asks only for
`SqlSession`/`SqlBatchStream` — the plan governs, so this is not a finding).

---

## 4. Findings by severity

### C1-F01 — `ExecBatchCoalescer::push()` after `finish()` silently discards every row

| | |
|---|---|
| **Severity** | High |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Silent data loss |
| **Location** | `src/exec/batch.rs:392-396` (the `finished` guard) and `src/exec/batch.rs:323-354` (`push`, which never consults `finished`) |
| **Plan requirement** | §1 "`ExecBatchCoalescer`"; §7.1 coalescer tests |
| **Reachability** | Latent — no caller at HEAD (see C1-F18) |

**Description.** `finish()` sets `self.finished = true` and returns early on every
subsequent call. `push()` has no corresponding check, so it happily buffers rows into
`arrow_coalescer` / `pending` that no later `finish()` will ever flush. `push()` returns
`Ok(())`, `finish_and_drain()` returns `Ok(vec![])`, and the rows are gone.

**Concrete failure scenario.** A streaming sink coalesces to `target_batch_size`, hits an
early-`LIMIT` boundary, calls `finish_and_drain()` to emit what it has, the limit is then
raised or a second partition starts, and it resumes pushing. Every row pushed after that
first flush is dropped and the query returns a short result with no error. The same
applies to any retry/resume loop built on the coalescer.

**Evidence** (`logs/probe_output.log`, probe `f01`):
```
F01 arrow fast path: flushed 2, then pushed 3 more -> recovered 0
F01 general path: pushed 3 after finish -> recovered 0
```

**Recommended fix.** Make the contract explicit and unmissable. Either reject the misuse:
```rust
pub fn push(&mut self, batch: ExecBatch) -> Result<()> {
    if self.finished {
        return Err(Error::SqlExec("ExecBatchCoalescer::push after finish".into()));
    }
    ...
```
or make `finish()` re-flushable by clearing `self.finished` in `push()`. The first is
preferable — it turns a silent miscount into a loud bug. At minimum add
`debug_assert!(!self.finished)`.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f01`, inverted: push after
`finish_and_drain()` and assert either `Err` or that the rows come back.

---

### C1-F02 — `drain_full_chunks()` destroys buffered rows when `concat` fails, then reports success

| | |
|---|---|
| **Severity** | High |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Silent data loss on the error path |
| **Location** | `src/exec/batch.rs:370-380` |
| **Plan requirement** | §1 "`ExecBatchCoalescer`" |
| **Reachability** | Latent — no caller at HEAD |

**Description.** The function mutates its own state *before* the fallible operation:

```rust
parts.extend(self.pending.drain(..taken));          // :370  rows leave `pending`
...
self.pending_rows -= self.target_batch_size;        // :378  counter committed
let chunk = ExecBatch::concat(&self.schema, &parts)?; // :379 may fail -> `parts` dropped
```

When `concat` returns `Err`, `parts` is dropped on the error return. The rows are already
out of `pending` and already deducted from `pending_rows`, so the coalescer is left in a
self-consistent *but wrong* state that claims to hold nothing. A later `finish()` sees
`pending_rows == 0` and returns `Ok`.

**Concrete failure scenario.** Two batches whose schema differs from the coalescer's are
pushed (which `push` does not reject — see C1-F06). The second `push` returns the arrow
schema error; the caller logs it and continues to `finish_and_drain()`, which returns
`Ok(vec![])`. Two rows were destroyed and the final state reports clean. Any transient
`concat` failure (schema drift between two upstream morsels, an arrow allocation failure
under the Phase 4 memory limit) has the same shape.

**Evidence** (probe `f02`):
```
F02 push #1 (wrong schema) err = None
F02 push #2 (wrong schema) err = Some("Arrow error: Invalid argument error: column types must match schema types, expected Int64 but found Utf8View at column index 0")
F02 finish_and_drain -> Ok with 0 batches; the 2 buffered rows are gone
```

**Recommended fix.** Commit state only after the fallible step succeeds — compute
`parts` by cloning/slicing, call `concat`, and only then `drain` and decrement. Or add a
`poisoned: bool` set on any internal error so that `finish`/`next_completed` return `Err`
rather than a falsely-clean result.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f02`, asserting that after
a failed `push` the coalescer either still holds the rows or reports `Err` from `finish`.

---

### C1-F03 — `ExecBatch::concat` multiplies retained view buffers by the input count; `filter`/`slice` retain the whole source

| | |
|---|---|
| **Severity** | High |
| **Confidence** | Confirmed (measured) |
| **Type** | Memory amplification / unbounded retention |
| **Location** | `src/exec/batch.rs:263` (`concat::concat_batches`), `:150` (`filter_record_batch`), `:120` (`slice`), `:239` (`compact_views`, zero callers) |
| **Plan requirement** | §1 "`compact_views`"; §7.1 "`StringViewArray` compaction" |
| **Reachability** | `concat`: latent. `filter`/`slice`: live (`src/exec/pipeline/scan.rs:354,370,522,533,686`, `spool.rs:264,410`) but bounded there — see "Scope" below. |

**Description.** Arrow's `filter`, `slice` and `concat` kernels do not rebuild
`Utf8View`/`BinaryView` data buffers; they re-reference them. So filtering a 200-row
batch down to 1 row keeps the entire backing allocation alive, and concatenating N slices
of such a batch keeps N copies of that allocation alive. `compact_views()` is the
component's answer to this, and nothing calls it.

Note that the repo already knows this: `extract_selected_rows` (`src/exec/mod.rs:417`)
and `extract_selected_rows_u32` (`:436`) deliberately pair every filter/take with
`compact_byte_view_columns`, and `detach_full_batch` (`:299`) exists solely to drop the
`page_buf` refcount. Component 1's new `ExecBatch` methods break that established
pairing.

**Concrete failure scenario.** Any breaker that buffers sliced/filtered batches — the
Phase 4 `CteSpool`/sort-run spill buffers, or a `TopKSink` holding 1 surviving row from
each of 1,000 input batches — retains 1,000 full source allocations instead of 1,000
rows. At the measured ratio that is ~112 MB of retained buffers for ~300 KB of live data,
which defeats `memory_limit_bytes` before Phase 4 can even observe it.

**Evidence** (probe `f03`, measuring `data_buffers().capacity()`, i.e. actual retained allocation):
```
F03 source batch retains 114688 bytes
F03 ExecBatch::filter(1 of 200) retains 114688 bytes  <-- NOT compacted
F03 ExecBatch::slice(7,1)       retains 114688 bytes  <-- NOT compacted
F03 concat of 2 1-row slices -> 2 rows, retains 229376 bytes (2x source)
F03 concat of 4 1-row slices -> 4 rows, retains 458752 bytes (4x source)
F03 concat of 8 1-row slices -> 8 rows, retains 917504 bytes (8x source)
F03 ...after .compact_views(): 2456 bytes
```

**Scope note (verified, not assumed).** The live `filter`/`slice` call sites in
`src/exec/pipeline/scan.rs` are fed by `OwnedPaxCursor`, whose output already went through
`extract_selected_rows` → `compact_byte_view_columns` and arrow's own `BatchCoalescer`.
Retention there is therefore bounded by one `target_batch_size` batch, not by `page_buf`.
This finding is about the primitive's contract and the unbounded `concat` case, not a
live leak in today's scan path.

**Recommended fix.** Apply arrow's own heuristic inside `concat` (and at each coalescer
chunk boundary): if summed `data_buffers()` capacity exceeds the referenced bytes by more
than a small factor, `gc()` the view columns. Alternatively document on `filter`, `slice`
and `concat` that the caller must call `compact_views()` before buffering, and make every
buffering sink do so.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f03`, asserting that
`concat` of N slices retains O(referenced bytes), not O(N × source).

---

### C1-F04 — the coalescer's weighted / 0-column path retains ~56× more memory than its unweighted path

| | |
|---|---|
| **Severity** | High |
| **Confidence** | Confirmed (measured) |
| **Type** | Memory amplification, asymmetric between OLAP and Z-set paths |
| **Location** | `src/exec/batch.rs:304-305` (fast path delegates to `arrow_select::coalesce::BatchCoalescer`, which *does* gc views) vs `:349-353` + `:356-383` (general path, which concatenates by reference) |
| **Plan requirement** | §1 "`ExecBatchCoalescer`" handling weighted and 0-column batches "cleanly alongside normal Arrow batches" |
| **Reachability** | Latent — no caller at HEAD |

**Description.** The coalescer has two internal paths. The unweighted, ≥1-column path
hands off to arrow's `BatchCoalescer`, which copies view data into fresh right-sized
buffers. The weighted-or-0-column path buffers `ExecBatch`es and merges them with
`ExecBatch::concat`, which does not. Identical input through the two paths therefore has
radically different memory behaviour — and the expensive path is specifically the Z-set
path (`weights = Some`), i.e. the DBSP/incremental-view path, which by design holds
batches the longest.

**Concrete failure scenario.** A DBSP delta stream of small signed batches sliced out of
larger ones is coalesced for a Spine insert. The coalescer retains one full source
allocation per input batch instead of one compacted buffer per chunk; `spine_mem_budget_bytes`
accounting based on logical row counts under-reports actual RSS by one to two orders of
magnitude.

**Evidence** (probe `f04`, same four one-row slices through each path):
```
F04 same 4 one-row slices: arrow fast path retains 8192, general (weighted) path retains 458752
```

**Recommended fix.** Call `compact_views()` on each chunk emitted by `drain_full_chunks`
(`batch.rs:380`) and `finish` (`batch.rs:409`), gated on the same oversize heuristic arrow
uses, so both paths have one memory profile.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f04`, asserting the two
paths retain within a small constant factor of each other.

---

### C1-F05 — `ExecBatch::take` has three different out-of-range behaviours, one of which panics

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Inconsistent error contract; panic instead of `Result` |
| **Location** | `src/exec/batch.rs:185-189` (0-column branch: `zero_col_record_batch(..., indices.len())`, no bounds check) and `:192` (`take::take(w, indices, None)` — `None` means `check_bounds: false`) |
| **Plan requirement** | §1 lockstep `take` |
| **Reachability** | The defective shapes are unreachable today, but not because the method is unused. `ExecBatch::take` has exactly one caller at HEAD — `src/exec/pipeline/join.rs:826` (Semi/Anti join) — and I verified it is safe by construction: `keep_indices` (`join.rs:817-822`) is built from `matched.iter().enumerate()`, and `matched = vec![false; n_left]` (`join.rs:779`) with `n_left = left_batch.num_rows()` (`join.rs:698`), so indices are in-bounds and non-null, the batch is unweighted (`ExecBatch::new`) and has ≥1 column. Change any of those three properties and the panic becomes live. |

**Description.** For the same out-of-range index vector:

- ≥1 column → `Err` (arrow's `take_record_batch` bounds-checks).
- 0 columns, unweighted → `Ok`, silently fabricating `indices.len()` rows.
- 0 columns, weighted → **panic** inside arrow, because the weight `take` is called with
  `None` options and the 0-column shortcut skipped the batch-level check that would
  otherwise have errored first.

A panic is materially worse than an `Err` here: Component 3 runs operators inside
`std::thread::scope` worker threads, where a panic unwinds out of the scope rather than
propagating as `Error`.

**Evidence** (probe `f05`):
```
F05 1-column take(oob) is_err = true
F05 0-column unweighted take(oob) -> Ok(3 rows)  <-- no bounds check
thread '...' panicked at arrow-select-60.2.0/src/take.rs:594:34:
index out of bounds: the len is 3 but the index is 99
F05 0-column WEIGHTED take(oob) -> Err("PANIC inside arrow_select::take")
```

**Recommended fix.** Validate once, up front, before either branch:
```rust
let n = self.num_rows();
if indices.iter().flatten().any(|i| i as usize >= n) {
    return Err(Error::InvalidSchema(format!("take index out of bounds for {n} rows")));
}
```

**Related note (not a separate finding).** `ExecBatch::slice` (`batch.rs:118`) also panics
on out-of-range, inheriting `RecordBatch::slice` semantics, while its siblings return
`Result`. I checked both live call sites (`scan.rs:363-371` and `scan.rs:526-536`) and
both are correctly guarded, so this is a missing `# Panics` doc note rather than a defect.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f05`, asserting `Err` for
all three shapes.

---

### C1-F06 — `concat` and `push` never validate the schema they are handed, and silently drop columns

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Silent data loss / self-inconsistent output |
| **Location** | `src/exec/batch.rs:256-257` (single-input shortcut returns the input verbatim, ignoring `schema`), `:260-262` (empty `schema` → `zero_col_record_batch` regardless of the inputs' columns), `:323` (`push` performs no schema check) |
| **Plan requirement** | §1 lockstep `concat`; `ExecBatchCoalescer` |
| **Reachability** | Latent for `concat`; `push` is the coalescer entry point |

**Description.** `ExecBatch::concat(schema, batches)` takes a schema and then uses it only
in the multi-input, non-empty-schema case. The single-input shortcut at `:256` returns
`batches[0].clone()` whatever its schema is, and the empty-schema branch at `:260`
produces a 0-column batch regardless of what the inputs contained. The coalescer never
checks that a pushed batch matches its declared schema, so the inconsistency surfaces
differently depending on how chunks happen to be composed.

**Concrete failure scenario.** A pipeline stage builds a coalescer from an output schema
derived from the plan, while an upstream operator emits a batch with a stale or projected
schema. Instead of a loud error at the boundary, chunks assembled from a single part keep
the wrong schema and chunks assembled from several parts lose columns — so downstream
column indices shift and the query returns wrong values rather than failing.

**Evidence** (probe `f06`):
```
F06 concat(requested=Utf8View, 1 Int64 input) -> produced Int64
F06 concat(requested=0 fields, 2 Int64 inputs) -> 0 cols / 3 rows (column dropped silently)
F06 0-field coalescer fed 1-column batches -> [(1, 2), (1, 1)] (cols, rows) per batch
```
The last line is the sharpest form: a coalescer declared with `Schema::empty()` emitted
batches carrying one column — contradicting its own `self.schema`.

**Recommended fix.** Check `batch.schema() == self.schema` at the top of `push`, and
`b.schema() == *schema` for every input at the top of `concat`, before any shortcut.
Return `Error::InvalidSchema`.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f06`, asserting `Err` for
each of the three shapes.

---

### C1-F07 — `ExecBatchCoalescer::push` panics on a fast-path schema mismatch

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Panic instead of `Result` |
| **Location** | `src/exec/batch.rs:342` (`ac.push_batch(batch.batch)?`) |
| **Plan requirement** | §1 `ExecBatchCoalescer` |
| **Reachability** | Latent — no caller at HEAD |

**Description.** `push` declares `-> Result<()>`, but on the unweighted fast path a
mismatched column type reaches arrow's downcast and aborts the thread rather than
returning the `Err` the signature promises. Note the asymmetry with the general path,
which accepts the same bad batch without complaint (C1-F02/C1-F06) — so the same misuse
either panics or silently corrupts depending on whether weights are present.

**Evidence** (probe `f07`):
```
thread '...' panicked at arrow-array-60.2.0/src/cast.rs:885:33: primitive array
F07 fast-path push(wrong schema) -> Err("PANIC in arrow_array::cast ('primitive array')")
```

**Recommended fix.** The schema check from C1-F06 fixes this too; it must run before
`ac.push_batch`.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f07`.

---

### C1-F08 — `ExecutionConfig::validate()` checks 3 of 7 fields; `worker_threads`, `target_batch_size` and `cursor_chunk_leaves` all accept 0

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Incomplete validation / incorrect default handling |
| **Location** | `src/exec/mod.rs:103-125` |
| **Plan requirement** | §1 `ExecutionConfig`; design decision §2. Note: `validate()` itself is a **scope addition** — neither the plan nor spec §10.1 asks for config validation. The instinct is right (it matches `validate_page_size`); the issue is that it is half-done and untested. |

**Description.** `validate()` rejects `memory_limit_bytes == 0`, a non-finite or
out-of-range `spill_trigger_ratio`, and `spine_mem_budget_bytes == 0`. It says nothing
about the three sizing fields. `pax_scan_config()` (`:94-100`) defensively clamps two of
them with `.max(1)`, which protects `PaxRangeCursor` — but the fields themselves stay 0
for every direct consumer the plan introduces in components 3-5 (`target_batch_size` is
read directly by `ExecBatchCoalescer::new`, the morsel scheduler and every breaker).

This is also inconsistent with the repo's own convention: `validate_page_size`
(`src/page/mod.rs:22-29`) range-checks its numeric field and returns the same
`Error::InvalidConfig`.

**Concrete failure scenario.** `DbConfig { exec: ExecutionConfig { target_batch_size: 0, .. } }`
opens successfully. `ExecBatchCoalescer::new` clamps to 1 (`batch.rs:303`), so every query
degenerates to one row per batch — a silent ~1000× throughput regression with no
diagnostic. `worker_threads: 0` is similarly accepted and relies on every future consumer
spelling the predicate as `<= 1` rather than `== 1`.

**Evidence** (probe `f08`):
```
F08 validate(worker_threads=0, target_batch_size=0, cursor_chunk_leaves=0) -> ok = true
F08 pax_scan_config() clamps to (1, 1), but cfg.target_batch_size stays 0
```

**Verified good.** `Database::open` does call `config.exec.validate()?` (`db.rs:176`), and
it does so *before* `std::fs::create_dir_all`, so a rejected config leaves no directory
behind. Confirmed by probe `f06`/`p6`: `open(spill_trigger_ratio = 0.0)` →
`"invalid configuration: exec.spill_trigger_ratio must be finite in (0.0, 1.0], got 0"`,
and `dir.exists() == false`.

**Recommended fix.** Reject 0 for all three fields in `validate()`.

**Suggested regression test.** Assert `validate()` is `Err` for each of the three at 0,
and add a `Database::open` test (which also closes C1-F17).

---

### C1-F09 — `spill_dir`'s documented default contradicts its actual default, and `None` has no documented resolution rule

| | |
|---|---|
| **Severity** | Low (Medium as a Phase 4 trap) |
| **Confidence** | Confirmed |
| **Type** | Incorrect documentation / under-specified contract |
| **Location** | `src/exec/mod.rs:62` (doc comment) and `:63` (field) vs `:83` (`Default` impl) |
| **Plan requirement** | §1 "`spill_dir: Option<PathBuf>` (default `None`)" vs spec §10.1 "(default: `<db_dir>/tmp_spill`)" |

**Description.** The doc comment was copied verbatim from the spec, which states the
*effective* path; the plan resolves this as `None` meaning "derive it". The field's
rustdoc therefore asserts a default the `Default` impl does not produce, and nothing
anywhere records how `None` is to be resolved.

**Concrete failure scenario (forward-looking).** Phase 4 implements spilling against this
field. With no stated rule, resolving `None` to `std::env::temp_dir()` is a natural
reading — which would write spilled user table data outside the database directory,
outside the directory lock, and into a world-traversable `/tmp` on a shared host. The
spec's intent (`<db_dir>/tmp_spill`, inside the locked directory) is the safe one and
should be written down where the implementer will see it.

**Evidence** (probe `f08`): `spill_dir doc says '<db_dir>/tmp_spill'; actual default = None`.

**Recommended fix.** Reword to `/// Directory for temporary OLAP spill files. `None` =>
`<db_dir>/tmp_spill`, resolved when a pipeline first needs to spill.`

**Suggested regression test.** Once Phase 4 lands: assert the resolved path is under the
database directory when `spill_dir` is `None`.

---

### C1-F10 — `rows_to_record_batch` skips Arrow-type validation entirely when `rows` is empty

| | |
|---|---|
| **Severity** | Low |
| **Confidence** | Confirmed (reproduced) |
| **Type** | Inconsistent validation / deferred failure |
| **Location** | `src/exec/batch.rs:552-554` (the `n_rows == 0` shortcut) precedes the per-field `arrow_type_to_fdb` check at `:566` |
| **Plan requirement** | §1 `rows_to_record_batch` |

**Description.** With rows present, an unsupported Arrow type in the schema is rejected.
With zero rows, the function returns `Ok(RecordBatch::new_empty(schema))` — a batch
carrying a schema the rest of the engine provably cannot read, which will fail later at
whatever point first touches a column.

**Concrete failure scenario.** An `IndexScanSource` or `ViewScanSource` chunk that happens
to be empty passes validation; the identical code path fails once a non-empty chunk
arrives. The error surfaces at a different operator than the one that is actually
misconfigured, which is the hard way to debug it.

**Evidence** (probe `f09`):
```
F09 rows_to_record_batch(Date32, 1 row)  -> Some("unsupported: unsupported Arrow data type in fdb executor: Date32")
F09 rows_to_record_batch(Date32, 0 rows) -> is_ok = true
```

**Recommended fix.** Validate every field's type before the `n_cols == 0` / `n_rows == 0`
shortcuts.

**Suggested regression test.** `probes/comp1_findings_probe.rs::f09`, inverted.

---

### C1-F11 — the `DbConfig::scan` → `DbConfig::exec` rename left two documentation files factually wrong

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed |
| **Type** | Incomplete migration |
| **Location** | `docs/ARCHITECTURE.md:149`, `docs/DBSP_ZSETS.md:56` |
| **Plan requirement** | Design decision §2 "update existing `DbConfig` literals across `src/` and `tests/`" |

**Description.** Both files document a field that no longer exists:

- `docs/ARCHITECTURE.md:149` — "`DbConfig::scan` defaults to 64 leaves per chunk and 4,096 rows per coalesced batch."
- `docs/DBSP_ZSETS.md:56` — "Differences borrow the configured leaf chunk size from `DbConfig::scan` …"

The plan named only `src/` and `tests/`, so this is arguably outside the letter of the
instruction — but `AGENTS.md:7` directs contributors to `docs/ARCHITECTURE.md` for design
context, and this is a breaking public-API rename. A reader following the docs writes code
that does not compile.

**Evidence.** `grep -rn "DbConfig" docs/*.md README.md`; the field is gone as of `db.rs:88`.

**Recommended fix.** `s/DbConfig::scan/DbConfig::exec/` in both, and mention the new
`memory_limit_bytes` / `worker_threads` / spill fields in `ARCHITECTURE.md`.

**Suggested regression test.** Not unit-testable. A `grep` guard in CI for removed public
field names would catch the class.

---

### C1-F12 — `extract_value_at` re-implements, with per-cell downcasting, a converter the repo already has

| | |
|---|---|
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Type** | Duplication / avoidable per-row cost |
| **Location** | `src/exec/batch.rs:711-794` (84 lines) vs `src/sql/types.rs:620-719` (`ColumnReader`) |
| **Plan requirement** | §1 `extract_value_at` (the plan named the helper; it did not ask for a second type-dispatch table) |

**Description.** `src/sql/types.rs:620` documents `ColumnReader` as existing precisely "to
extract rows from a `RecordBatch` **without per-cell downcasting**". `extract_value_at`
re-implements the identical 9-type dispatch and performs `data_type()` match +
`as_any().downcast_ref()` on *every call*, which is the pattern the existing type was
built to avoid.

Downstream call sites — enabled by this API, though added in later components — are
per-row loops:
- `src/exec/vec_expr.rs:3588` — once per row for every `CAST(x AS VARCHAR)` (`for i in 0..len`).
- `src/exec/pipeline/agg.rs:985` — once per new `GROUP BY` group, per key column.

Separately, the 9-type Arrow mapping now exists in three places that must stay in sync:
`DataType::to_arrow_type` (`src/types.rs:221-233`), `arrow_type_to_fdb`
(`src/exec/batch.rs:484-499`), `ColumnReader::from_array` (`src/sql/types.rs:634-651`).

**Concrete failure scenario.** Adding a tenth `DataType` requires finding all three
tables; missing `arrow_type_to_fdb` yields `Error::Unsupported` from inside the executor
for a type the binder accepted.

**Recommended fix.** Expose a `ColumnReader`-based batched extractor
(`extract_values_into(&dyn Array, rows, &mut Vec<Value>)`) from one module and have
`extract_value_at` delegate to it for the genuinely single-row cases.

**Suggested regression test.** A differential test asserting
`extract_value_at(col, i) == ColumnReader::from_array(col).get(i)` for all 9 types × null/non-null.

---

### C1-F13 — `compact_byte_view_columns` lost its move-through fast path in the refactor

| | |
|---|---|
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Type** | Performance regression on the main scan path |
| **Location** | `src/exec/mod.rs:346-350` now delegates to `src/exec/batch.rs:434-443`, whose no-views branch is `return Ok(batch.clone())` |
| **Plan requirement** | None — incidental to the refactor |

**Description.** Before this commit the function took the batch by value and returned
`Ok(batch)` by move when the schema had no view columns. It now takes by value, borrows,
and the shared implementation clones. `RecordBatch::clone` allocates a fresh
`Vec<ArrayRef>` and bumps every column's `Arc`.

**Concrete failure scenario.** Every batch emitted by `extract_selected_rows`
(`src/exec/mod.rs:417`) and `extract_selected_rows_u32` (`:436`) for any table without a
`VARCHAR`/`VARBYTES` column now pays one heap allocation plus N atomic increments it did
not pay before. Small per batch; it is on the hottest scan path in the engine.

**Evidence.** `git show 46612f7 -- src/exec/mod.rs` — the deleted body's
`return Ok(batch);` versus `batch.rs:441-443`.

**Recommended fix.** Keep the by-value variant:
```rust
fn compact_byte_view_columns(batch: RecordBatch) -> Result<RecordBatch> {
    if !has_view_columns(batch.schema_ref()) { return Ok(batch); }
    compact_byte_view_record_batch(&batch)
}
```

**Suggested regression test.** Not meaningfully unit-testable; covered by `pax-bench`.

---

### C1-F14 — `ExecutionStats` exposes four counters that are never written, including after all seven components

| | |
|---|---|
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Type** | Misleading public telemetry |
| **Location** | `src/exec/mod.rs:129-137` (struct), `:151-186` (mutators) |
| **Plan requirement** | §1 "`ExecutionStats` (atomic counters during execution)" lists all 7 without marking any deferred |

**Description.** At `HEAD` (all seven components complete), only `rows_scanned`,
`batches_processed` and `pipelines_executed` have any writer. `record_peak_memory`,
`add_bytes_spilled`, `inc_spill_files_created` and `inc_spine_compactions` have **zero
callers anywhere**. `bytes_spilled`, `spill_files_created` and `spine_compactions` are
legitimately Phase 4/5 concerns. `peak_memory_bytes` is not, and nothing on the struct
says so.

**Concrete failure scenario.** `SqlSession::last_exec_stats()` (`src/sql/mod.rs:77`) is
public API. A caller reading `peak_memory_bytes` to size a workload gets `0` and cannot
distinguish "not measured" from "measured as zero".

**Evidence.** `grep -rn "\.record_peak_memory(\|\.add_bytes_spilled(\|\.inc_spill_files_created(\|\.inc_spine_compactions(" src` → no hits outside the definitions.

**Recommended fix.** Doc-comment the four as reserved for Phase 4/5 and always `0` until
then, or model them as `Option<u64>` in the snapshot.

**Suggested regression test.** Once Phase 4 lands, assert the counters are non-zero after
a forced spill.

---

### C1-F15 — `AtomicExecutionStats::snapshot()` is not a coherent cross-counter snapshot

| | |
|---|---|
| **Severity** | Low |
| **Confidence** | Confirmed (by inspection) |
| **Type** | Under-documented concurrency contract |
| **Location** | `src/exec/mod.rs:188-198` |
| **Plan requirement** | §1 "atomic counters during execution, snapshotted into `ExecutionStats`" |

**Description.** `snapshot()` (`:188-198`) performs seven independent `Relaxed` loads. This is *not* a
data race — relaxed atomics are well-defined — but the seven values can come from
different instants, so a snapshot taken while workers are still running can report e.g.
`batches_processed` from after a `rows_scanned` it does not include.

The ordering choice is otherwise correct: all writes are `fetch_add`/`fetch_max`, and the
read that matters (after `std::thread::scope` joins its workers) is ordered by the join,
so no stronger ordering is needed for the normal path.

**Concrete failure scenario.** `SqlBatchStream::stats()` (plan design decision §2, wired
in Component 6) is specified to be callable mid-stream. Mid-stream snapshots will be
internally inconsistent, which matters if a caller derives a ratio such as
rows-per-batch.

**Recommended fix.** Document on `snapshot()` that it is only internally coherent once
the pipeline has completed.

**Suggested regression test.** Not practically testable; documentation change.

---

### C1-F16 — the only test that claims to verify view compaction passes when `compact_views()` is a no-op

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (mutation-tested) |
| **Type** | Vacuous test |
| **Location** | `src/exec/batch.rs:1051-1075` (`compact_views_reduces_pinned_buffer_size`), assertion at `:1073` |
| **Plan requirement** | §7.1 "`StringViewArray` compaction" |

**Description.** The test asserts `sv.total_buffer_bytes_used() < 512`. That arrow method
reports the bytes *referenced by the views in range* — not the retained `data_buffers()`
allocation. For a 1-row filtered slice of a 200-row batch it returns 307 whether or not
compaction ran, so the assertion cannot fail. The test measures the wrong quantity and
therefore validates nothing.

**Evidence.** Mutation M2 (`probes/mutations.md`): replacing the entire body of
`compact_views` with `Ok(self.clone())` leaves `compact_views_reduces_pinned_buffer_size`
**passing**. Probe `f03` shows the divergence directly — the same uncompacted array
reports `total_buffer_bytes_used() == 307` and `data_buffers()` capacity `== 114688`.

**Recommended fix.**
```rust
let retained: usize = sv.data_buffers().iter().map(|b| b.capacity()).sum();
assert!(retained < 1024, "compaction did not release the source buffer: {retained}");
```

**Suggested regression test.** The corrected assertion above, plus the same check applied
to the coalescer's output (which would then also catch C1-F04).

---

### C1-F17 — the open-time config validation and the `pax_scan_config()` clamps are untested

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (mutation-tested) |
| **Type** | Missing test coverage of a delivered requirement |
| **Location** | `src/db.rs:176`; `src/exec/mod.rs:97-98`; test at `src/exec/mod.rs:1506` |
| **Plan requirement** | Design decision §2; §1 `pax_scan_config` |

**Description.** `execution_config_validation_and_stats` exercises `validate()` as a pure
function and never through `Database::open`. Nothing exercises the `.max(1)` clamps.

**Evidence** (`probes/mutations.md`):
- **M1** — delete `config.exec.validate()?` from `Database::open`: all 21 test binaries / 258 tests stay green.
- **M3** — delete both `.max(1)` clamps from `pax_scan_config()` (`:97-98`): entire suite stays green.

**Recommended fix.** Add a `Database::open` test asserting `Err(Error::InvalidConfig(_))`
for an invalid `exec` config (and that no directory is left behind), plus a unit test
pinning `pax_scan_config()` output for a zero-valued config.

**Suggested regression test.** As described; probe `p6` is a working starting point.

---

### C1-F18 — most of the Component 1 surface has no caller, and `pub` re-export suppresses every dead-code signal

| | |
|---|---|
| **Severity** | Low (as a defect); high as an explanation |
| **Confidence** | Confirmed |
| **Type** | Maintainability / dead code |
| **Location** | `src/exec/batch.rs:289-420` (`ExecBatchCoalescer`), `:251-278` (`concat`), `:239` (`compact_views`), `:223` (`drop_zero_weights`), `:47` (`with_weights`), `:77` (`new_zero_column`), `:475` (`arrow_schema_from_metas`); re-exported at `src/lib.rs:29-33` and `src/exec/mod.rs:25-31` |
| **Plan requirement** | §1 asked for all of these, so this is **not** a plan violation |

**Description.** At `HEAD`, with all seven components complete, the following have no
non-test caller: `ExecBatchCoalescer` (and therefore `ExecBatch::concat`, its only
consumer), `compact_views`, `drop_zero_weights`, `with_weights`, `new_zero_column`,
`arrow_schema_from_metas`. Component 4 coalesces via `OwnedPaxCursor`'s
own `arrow_select::coalesce::BatchCoalescer` instead. Because every item is `pub` and
re-exported from the crate root, `dead_code` never fires — which is exactly why clippy is
clean and why C1-F01 through C1-F04, C1-F06 and C1-F07 shipped undetected.

Two consequences worth recording:

1. **Spec §4.1's stated invariant has no enforcement point.** The spec says "rows with
   `w[i] == 0` are eliminated before entering stateful sinks." `drop_zero_weights` is the
   mechanism and it is never invoked, so the invariant holds only if every producer
   happens to never emit a zero weight. That should be verified in the Component 5 review.
2. **`compact_views` is the designated answer to C1-F03/C1-F04 and is never called**, so
   the memory property the plan set out to guarantee is not guaranteed anywhere.

**Recommended fix.** Either wire `ExecBatchCoalescer` into the places the plan intended
(and fix F01-F04/F06/F07 first), or move it behind `pub(crate)` so the compiler reports
what is unused, and record in the Phase 4 plan that it is the intended spill-buffer
primitive.

**Suggested regression test.** Not applicable. Reducing visibility is the test.

---

### C1-F19 — the commit introduces 2 new `cargo fmt` violations, in files it touched

| | |
|---|---|
| **Severity** | Medium |
| **Confidence** | Confirmed (measured against the parent commit) |
| **Type** | Failed verification gate |
| **Location** | `src/lib.rs:28-34`, `tests/dbsp_tests.rs:13-18` |
| **Plan requirement** | "Verification: … and scoped `cargo fmt --all -- --check`" |

**Description.** The plan's verification line claims a scoped `cargo fmt --all -- --check`.
It does not hold. Both violations sit on lines this commit wrote:

1. **`src/lib.rs:31`** — the new `DEFAULT_*` re-exports are mis-ordered.
   `DEFAULT_SPINE_MEM_BUDGET_BYTES` precedes `DEFAULT_SPILL_TRIGGER_RATIO`; rustfmt sorts
   `SPILL` before `SPINE`:
   ```
   -    DEFAULT_MEMORY_LIMIT_BYTES, DEFAULT_SPINE_MEM_BUDGET_BYTES, DEFAULT_SPILL_TRIGGER_RATIO,
   +    DEFAULT_MEMORY_LIMIT_BYTES, DEFAULT_SPILL_TRIGGER_RATIO, DEFAULT_SPINE_MEM_BUDGET_BYTES,
   ```
2. **`tests/dbsp_tests.rs:16`** — inserting `ExecutionConfig` into the `use fdb::{...}`
   list pushed the line to **101 columns** (measured: `awk 'NR==16{print length($0)}'` →
   `101`), one past rustfmt's 100-column limit, so rustfmt reflows `Value` to the next line.

**Why this is easy to miss — and why I initially recorded this gate as passing.** The
repository carries a large pre-existing `rustfmt` backlog, so `cargo fmt --all -- --check`
has never been green and its output is dominated by unrelated files. The two new blocks are
invisible unless you compare counts against the merge base. Isolated by building both
commits and counting `Diff in` blocks: **122 at the parent `a1111ca` → 124 at `46612f7`**;
`src/lib.rs` goes 0 → 1 and `tests/dbsp_tests.rs` goes 15 → 16, and every other file's
block count is unchanged. My first pass read only the head of the output (which showed
`src/bin/pax-bench.rs`, pre-existing) and wrongly concluded the gate held.

`src/exec/batch.rs` — the commit's main deliverable — is fmt-clean.

**Concrete failure scenario.** A contributor following `AGENTS.md` ("Run `cargo fmt --all --
--check` … keep formatting changes scoped to your patch") runs `cargo fmt` and gets two
unrelated-looking reformatting hunks mixed into their own diff, or — the common outcome —
gives up on the gate entirely because it was already failing.

**Recommended fix.** `cargo fmt -- src/lib.rs tests/dbsp_tests.rs`. More durably: add a CI
step that compares the fmt-violation count against the merge base so the pre-existing
backlog stops masking new violations.

**Suggested regression test.** A CI check asserting the `Diff in` count does not increase
relative to the merge base for the files a commit touches.

---

## 5. Missing or incomplete functionality

Nothing from Component 1's plan text is wholly absent. Incomplete items:

1. **`compact_views` is implemented but not integrated** and not meaningfully tested
   (C1-F03, C1-F04, C1-F16, C1-F18). The plan's stated purpose — "so buffered batches
   never pin oversized backing buffers" — is not achieved anywhere in the engine.
2. **`ExecutionConfig::validate()` covers 3 of 7 fields** (C1-F08).
3. **4 of the 7 `ExecutionStats` counters are never written** (C1-F14). Three are
   legitimately Phase 4/5; `peak_memory_bytes` is undocumented as deferred.
4. **`record_batch_to_rows` / `append_exec_batch_rows` do not exist under those names**
   (`ExecBatch::append_rows` → `sql::types::append_record_batch_rows`). Functionally
   complete; the reuse is the right decision. Recorded for traceability only.
5. **`arrow_schema_from_metas` has no test and no caller** — delivered, unverified.
6. **`docs/` not migrated** (C1-F11).
7. **The `cargo fmt` verification gate does not hold** (C1-F19).

## 6. Regression risks

| Risk | Assessment |
|---|---|
| `DbConfig::scan` → `exec` is a **breaking public API change** | Intended by the plan ("No Backward Compatibility"). All in-repo call sites updated and verified. External callers break at compile time, which is the right failure mode. `PaxScanConfig` is still exported, so a caller may be misled into thinking the old field exists — mitigated by C1-F11's doc fix. |
| `PaxScanConfig` was `Copy + PartialEq + Eq`; `ExecutionConfig` is only `Clone` | `DbConfig` previously derived only `Debug, Clone`, so nothing lost. Verified no in-repo code compares or copies the config. |
| Scan call sites now construct a `PaxScanConfig` per call instead of reading a `Copy` field | 2-field struct build; negligible. Verified all 5 sites (`db.rs:1294, 2343, 2368, 2396, 3044`). |
| `compact_byte_view_columns` now clones on the no-views path | Real but small regression on the hottest scan path (C1-F13). |
| `ExecutionConfig::default()` calls `available_parallelism()` | Only reached from `DbConfig::default()`, i.e. at open time (verified: no hot-path caller). But the new default means a default-configured `Database` will spawn host-scaled worker threads from Component 3 onward; tests that open many databases concurrently may oversubscribe. Worth watching in the Component 3 review. |
| `Database::open` now rejects configs it previously accepted | Correct and desirable. Verified the check runs before `create_dir_all`, so no partial directory is left on rejection. |
| `extract_value_at` per-cell downcasting on new per-row paths | C1-F12; affects `CAST(... AS VARCHAR)` and `GROUP BY` key materialization added in later components. |
| Existing behaviour preserved | Full debug **and** release suites pass unchanged (258 tests, 21 binaries); the only pre-existing clippy/fmt complaints are in files this commit did not touch. No semantic regression found in the scan, MVCC, DBSP or SQL paths. |

## 7. Test coverage gaps

The weight/lockstep core is genuinely well covered — mutations M4 (weight promotion),
M5 (filter lockstep), M7 (null-weight invariant) and M8 (zero-weight elimination) were all
caught. The gaps:

| Gap | Evidence |
|---|---|
| View compaction is asserted with the wrong metric; the test is vacuous | Mutation M2 not caught (C1-F16) |
| `Database::open`'s `validate()` call is unexercised | Mutation M1 not caught (C1-F17) |
| `pax_scan_config()`'s `.max(1)` clamps are unexercised | Mutation M3 not caught (C1-F17) |
| The coalescer's *incremental* behaviour (`next_completed()` before `finish()`) is only asserted on the arrow fast path; the general path is only tested via `finish_and_drain()` | Mutation M6 (flush predicate `>=` → `>`) not caught |
| `push`-after-`finish` — no test | C1-F01 |
| Coalescer error paths (`concat` failure, schema mismatch) — no test | C1-F02, C1-F06, C1-F07 |
| `ExecBatch::take` / `slice` out-of-range — no test | C1-F05 |
| `ExecBatch::concat` schema mismatch / empty-schema — no test | C1-F06 |
| `rows_to_record_batch` row-length mismatch (`batch.rs:555-562`) — no test | branch never executed |
| `rows_to_record_batch` empty-rows type-validation bypass — no test | C1-F10 |
| `arrow_schema_from_metas` — no test at all | C1-F18 |
| `arrow_type_to_fdb` error branch, `extract_value_at` OOB and unsupported-type branches — no test | `batch.rs:495, 713, 788` |
| `ExecBatch::empty`, `into_record_batch`, `num_columns` on a weighted batch, `new_zero_column` with a mismatched weight length — no test | — |
| `ExecutionConfig` zero-sizing validation — no test (because it is not implemented) | C1-F08 |

Mutation detail: [`probes/mutations.md`](probes/mutations.md).

## 8. Architectural concerns

1. **`ExecBatchCoalescer`'s two-path design is the root cause of four findings.** The
   fast path delegates to a mature arrow component; the general path hand-rolls buffering,
   chunk splitting, concatenation and state transitions. The two paths have different
   memory behaviour (C1-F04), different schema-error behaviour (panic vs silent accept —
   C1-F06/C1-F07), and the hand-rolled one owns both data-loss bugs (C1-F01/C1-F02).
   The simplification worth considering: keep *one* path (the general one) and call
   `compact_views` at each chunk boundary, so there is one behaviour to reason about and
   test. The arrow fast path buys an allocation, not a correctness property.

2. **Fallible operations mutate state before they can fail.** C1-F02 is the instance; the
   pattern (`drain` → decrement → `?`) is worth auditing wherever the later components
   buffer batches, because the symptom is silent loss rather than an error.

3. **Panic-vs-`Result` inconsistency across the `ExecBatch` surface.** `filter`, `take`,
   `negate`, `concat` and `with_weights` return `Result`; `slice` panics; `take` panics in
   one of three shapes; `push` panics on one path and silently accepts on the other.
   Component 3 runs these inside `std::thread::scope`, where a panic is a far worse
   outcome than an `Err`. The surface should pick one convention and document the
   exceptions with `# Panics`.

4. **Three copies of the 9-type Arrow ↔ `fdb` mapping** (`src/types.rs:221`,
   `src/exec/batch.rs:484`, `src/sql/types.rs:634`), and a second row-extraction
   implementation that re-introduces the per-cell downcasting the first one was written to
   avoid (C1-F12).

5. **Blanket `pub` + crate-root re-export of the whole surface** removes the compiler's
   dead-code signal, which is why six defects in uncalled code shipped with clippy clean
   (C1-F18). `pub(crate)` until a component actually needs the symbol externally would
   have surfaced the integration gap at compile time.

## 9. Prioritized remediation plan

**P0 — before building anything further on this component**

1. **C1-F01** — reject (or support) `push` after `finish`. ~5 lines. `src/exec/batch.rs:323`.
2. **C1-F02** — reorder `drain_full_chunks` so `concat` succeeds before state is committed, or add a poison flag. ~15 lines. `src/exec/batch.rs:356-383`.
3. **C1-F06 + C1-F07** — one schema check at the top of `push` and of `concat` fixes both. ~10 lines. `src/exec/batch.rs:251, 323`.
4. **C1-F16** — fix the compaction assertion to measure `data_buffers()` capacity. ~3 lines. `src/exec/batch.rs:1073`. Do this *before* 5 and 6, so they are verifiable.

**P1 — before Phase 4 (spill) starts, since Phase 4 depends on these properties**

5. **C1-F04** — compact views at each coalescer chunk boundary. ~5 lines. `src/exec/batch.rs:380, 409`.
6. **C1-F03** — compact (or document the caller contract for) `concat`/`filter`/`slice`. `src/exec/batch.rs:251, 126, 118`.
7. **C1-F08** — validate the three sizing fields. ~12 lines. `src/exec/mod.rs:103`.
8. **C1-F17** — add the `Database::open` validation test and the `pax_scan_config()` clamp test.
9. **C1-F09** — document the `spill_dir: None` resolution rule *before* Phase 4 reads the field. ~2 lines.
10. **C1-F18** — decide: wire `ExecBatchCoalescer` in, or demote to `pub(crate)`.

**P2 — correctness hardening and hygiene**

11. **C1-F05** — bounds-check `take`; add `# Panics` to `slice`.
12. **C1-F10** — validate schema types before the empty-input shortcuts.
13. **C1-F11** — fix `docs/ARCHITECTURE.md:149` and `docs/DBSP_ZSETS.md:56`.
14. **C1-F13** — restore the move-through fast path in `compact_byte_view_columns`.
15. **C1-F14 + C1-F15** — document the deferred counters and `snapshot()`'s coherence contract.
16. **C1-F12** — unify on one row extractor and one type-mapping table.
17. **C1-F19** — `cargo fmt -- src/lib.rs tests/dbsp_tests.rs`; add a CI guard comparing the fmt-violation count against the merge base.
18. Close the §7 coverage gaps, in particular the coalescer error paths and the untested branches.

## 10. Review coverage and remaining uncertainties

Coverage detail: [`COVERAGE_MATRIX.md`](COVERAGE_MATRIX.md). Every line of
`src/exec/batch.rs` and every line added to `src/exec/mod.rs`, `src/db.rs` and
`src/lib.rs` was read. Execution paths were traced end to end from `Database::open` and
from the live `ExecBatch` consumers in `src/exec/pipeline/scan.rs` and `spool.rs` back
into the component. Every finding above was reproduced by an executable probe or a
mutation, not inferred.

### Explicitly NOT verified

1. **Components 2-7 are out of scope.** `src/exec/vec_expr.rs`,
   `src/exec/pipeline/*`, `src/sql/*` and `OwnedPaxCursor` were read only far enough to
   determine which Component 1 APIs they consume. Any defect inside them is not covered.
2. **Spec §4.1's zero-weight invariant** ("rows with `w[i] == 0` are eliminated before
   entering stateful sinks") — I confirmed `drop_zero_weights` has no caller, but I did
   **not** verify whether Component 5's sinks are nonetheless safe because no producer
   emits a zero weight. That needs the Component 5 review.
3. **Phase 4/5 config fields** (`memory_limit_bytes`, `spill_trigger_ratio`, `spill_dir`,
   `spine_mem_budget_bytes`) have no reader anywhere yet, so their *semantics* could not
   be tested — only their presence, defaults and validation. C1-F09's risk is therefore
   forward-looking, not demonstrated.
4. **Concurrency under real contention.** `AtomicExecutionStats` was analysed by
   inspection; I did not build a multi-threaded stress harness, because at `46612f7` there
   is no scheduler to drive it (Component 3). The `Relaxed`-ordering conclusion is an
   inspection result, not a measurement.
5. **Memory figures are allocator-observed `data_buffers().capacity()` sums on x86-64
   Linux with arrow 60.2.0.** The ratios (8×, 56×) are reproducible here but are not
   portable constants.
6. **No fuzzing of `rows_to_record_batch`'s coercion matrix.** I spot-checked
   `Float64`→`Int64` truncation, NaN/overflow rejection and `VarChar`→`Int64` parsing
   against `coerce_value`; I did not exhaustively differential-test all 81 type pairs. The
   function delegates to the pre-existing `coerce_value`, so parity is structural rather
   than verified.
7. **`arrow_schema_from_metas` is untested by the repo and unexercised by me** beyond
   reading it; it has no caller to trace.
8. **One unreproduced test flake, reported by a second reviewer, which I could not
   confirm or rule out.** An independent compliance pass reported that an early
   `cargo test --locked --all-targets` run against **pre-existing** build artifacts in its
   worktree failed 3 of the new `src/exec/batch.rs` unit tests, with panics at
   `batch.rs:887` and `:897` — assertions that are deterministically true by inspection
   (`:887` is `assert!(ExecBatch::with_weights(rb, Int64Array::from(vec![Some(1), None, Some(1), Some(1)])).is_err())`).
   It could not reproduce this in 137 subsequent runs after a rebuild. In my own
   worktree — compiled from scratch — the suite passed on every run, in debug and in
   release. `src/exec/batch.rs` contains no `unsafe` (verified: 0 occurrences), and the
   two `unsafe` blocks in `src/exec/mod.rs:278,285` are pre-existing and unreachable from
   these tests. The most likely explanation is a corrupted build artifact (that reviewer's
   first cargo invocation was SIGPIPE-killed by a piped `head`), but I cannot prove it, so
   I am recording it rather than dismissing it. **Recommendation:** `cargo clean` followed
   by a repeated-run check before signing Component 1 off. I am not raising it as a
   finding because I have no reproduction and a benign explanation fits.
9. **No security/authorization surface exists** in this component to review. `fdb` is an
   embedded engine with no authentication layer; Component 1 adds no I/O, no
   deserialization of untrusted bytes, no path handling (C1-F09 is the only path-adjacent
   item and it is forward-looking), and no `unsafe`. The reachable-panic question
   (C1-F05, C1-F07) is the one availability-relevant item, and I verified both live
   `slice` call sites are correctly guarded.
