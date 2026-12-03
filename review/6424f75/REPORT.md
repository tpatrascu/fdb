# Independent Audit — commit `6424f75` "group commit"

| | |
| :--- | :--- |
| **Commit under audit** | `6424f754db9a473d7b8cf299d9e8ba6ec0c23f77` (parent `95cd019`) |
| **Plan** | `~/.gemini/antigravity/brain/a0f3b70c-0781-44f5-81a6-a6ddeec1b7a4/implementation_plan.md` — *Group Commit WAL* |
| **Diff size** | 12 files, **+2361 / −137** |
| **Reviewed at** | 2026-12-03 |
| **Method** | Full re-read of every changed file plus the surrounding subsystems (MVCC visibility, unique-index enforcement, vacuum horizon, hint sweeper, recovery, buffer-pool WAL-before-data, SQL session layer); end-to-end lock-graph tracing; build / clippy / fmt / full test suite in debug **and** release; 8× flake reruns; the plan's own benchmark; and two purpose-written stress/latency probes |
| **Repository state** | The primary checkout was **not modified**. All execution happened in a throwaway `git worktree` at `6424f75`. No application code was changed. |
| **Note on HEAD** | `main` is at `958d02c`, four commits ahead. Every finding below was re-checked against HEAD and **all of them still apply** (the pipeline, the reservation logic, `publish_cursor`, and the `append` doc comment are unchanged; `.claude/settings.local.json` is still tracked). |

---

## 1. Executive summary

The plan was implemented essentially in full and, unusually for a change of this
risk profile, implemented *correctly in its hard parts*. All 21 WAL requirements,
19 commit-pipeline requirements, 12 DBSP requirements and 7 deliverables map onto
real code (see `COVERAGE_MATRIX.md`); nothing was faked, stubbed, or silently
dropped.

I specifically tried to break the three places where this kind of change usually
breaks, and could not:

1. **LSN ordering / durability.** LSN assignment and frame encoding share one
   `append_buf` critical section, so `pending` is always exactly the undrained
   LSN suffix; drains are serialized by `io_file` and always take a contiguous
   prefix. Every `Ok` return from `flush_up_to` is gated on
   `durable_lsn >= target` or on a leader whose `write_all` + `sync_data` covered
   `written_lsn >= target`. Status publication (`TxnStatus::Committed`) happens
   strictly after the sync. **Durability-before-visibility holds.**
2. **The `GroupByView` optimistic headroom reservation**, which is the single
   most dangerous idea in the plan — a wrong bound turns into
   `.expect("reserved group-by headroom guarantees valid output")` at
   `src/dbsp/view.rs:191`. I traced the invariant to a proof (see
   `COVERAGE_MATRIX.md` V6): the *last* reserver for a group observes every
   still-in-flight commit's worst-case per-group delta in `reserved_pos`/`neg`
   and every already-applied delta in `cur`, which bounds both the final value
   and every intermediate prefix. `compute_checked_bounds` mirrors
   `AggAcc::apply` term-for-term, and `prepare_step` validates a strict *subset*
   of what the reservation bounds. A 5-second probe forced 1500 consecutive
   near-`i64::MAX` fallbacks while 6 threads committed on the optimistic path;
   the view matched a fresh `snapshot_zset` aggregation exactly.
3. **The lock graph.** `sync_coord → io_file → append_buf` is acyclic and
   `sync_coord` is never held across I/O. On the `Database` side,
   `checkpoint_gate → commit_ddl_gate → {group_by_fallback_lock →} view locks →
   commit_assign_lock → commit_publish_state` is consistently ordered. The one
   genuinely subtle cycle risk — a fallback committer holding a `GroupByView`
   write lock while waiting in Stage 3 for a *lower* `commit_ts` whose owner needs
   that same lock — is excluded because the fallback's `in_flight == 0` wait
   necessarily drains every lower-`commit_ts` reservation before it takes the
   lock. Probe B confirmed this empirically: 5904 commits over 5 s with two
   permanent-fallback threads plus concurrent `checkpoint()`, `vacuum()`, and
   view register/drop — zero stalls.

The benchmark goal is met: **3.80× durable multi-threaded commit throughput**
(887 → 3372 commits/s), with 82 `fdatasync` epochs for 320 commits.

What is *not* in good shape is the **failure-path and panic-path coverage**. The
Stage-3 error sequencer (`CommitSlotGuard::finish_err`) and the panic-safe
`LeaderGuard` — both explicitly called out in the plan as safety mechanisms —
have **zero tests**, and the Stage-3 success path has a latent
panic → mutex-poison → double-panic → `abort()` escalation (GC-01). There are no
correctness defects I can demonstrate, but there are two real behavioural traps
(GC-01, GC-02), one deviation from the plan's stated design (GC-05), and a
tail of low-severity accuracy/hygiene issues.

## 2. Overall verdict

> **APPROVE WITH FOLLOW-UPS.** No confirmed correctness, durability, isolation,
> or data-loss defect was found in the group-commit path. The change is safe to
> keep. Before relying on `max_delay_us > 0` in production, fix **GC-02**; before
> trusting the error paths, land the tests for **GC-04** and the poison fix for
> **GC-01**.

Severity distribution: **0 Critical · 0 High · 4 Medium · 11 Low.**

`cargo fmt --all -- --check` fails, but that is **pre-existing repo-wide rustfmt
drift** (133 diffs here vs 134 at the parent, across files this commit never
touched) — it is not attributable to this change. `cargo clippy` produces an
**identical** warning-site set to the parent commit: no new lints.

## 3. Requirement compliance

See **`COVERAGE_MATRIX.md`** for the per-requirement table (59 plan requirements
+ 7 verification steps, each with the file:line that satisfies it and how it was
checked). Summary:

| Section | ✅ verified | ⚠️ caveat/deviation | ❌ missing |
| :--- | :-- | :-- | :-- |
| B.1 WAL epoch group commit (W1–W21) | 17 | 4 (W4, W12, W13, W16) | 0 |
| B.2 Commit pipeline (C1–C19) | 15 | 4 (C8, C13, C19, +doc) | 0 |
| B.3 DBSP views (V1–V12) | 11 | 1 (V12 hold-time) | 0 |
| B.4 Deliverables + verification (D1–D6, V-1…V-7) | 11 | 2 (D6 doc overclaim, V-6 pre-existing fmt) | 0 |

---

## 4. Findings, ranked by severity

### GC-01 — A panic inside Stage-3 `apply_views()` escalates to process `abort()` (and would otherwise wedge every future commit)

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | High (mechanism confirmed by inspection; trigger reachability low) |
| **Status** | Confirmed defect (robustness) |
| **Files** | `src/db.rs:1454-1467`, `src/db.rs:1487-1493`; trigger site `src/dbsp/view.rs:184-199` |
| **Plan requirement** | §2 — *"protected by a panic-safe RAII slot guard so panics or Stage 1/2 errors still advance `next_publish_ts` cleanly"* |

**Description.** `CommitSlotGuard::finish_ok` holds the `commit_publish_state`
`MutexGuard` (`pub_st`) across the call to `apply_views()` and only sets
`self.resolved = true` *after* it returns:

```rust
let mut pub_st = self.db.commit_publish_state.lock().unwrap();   // 1455
...
apply_views();                                                   // 1463  <-- may panic
pub_st.next_publish_ts = self.commit_ts + 1;                     // 1464
self.resolved = true;                                            // 1465
```

If `apply_views()` unwinds, `pub_st` drops **while panicking**, which poisons
`commit_publish_state`. `self.resolved` is still `false`, so
`Drop for CommitSlotGuard` (1487-1493) runs `finish_err`, whose first statement
is `self.db.commit_publish_state.lock().unwrap()` (1473) — that `unwrap()` panics
on the poison, i.e. a panic while already unwinding, which Rust turns into an
immediate `abort()`. The guard is therefore *not* panic-safe for the one case the
plan named it for.

Had the mutex not been poisoned, the outcome would be worse rather than better:
`next_publish_ts` would never reach `commit_ts + 1`, so **every subsequent
`Transaction::commit()` would block forever** on `commit_publish_cv`.

**Concrete failure scenario.** A single DBSP view-application panic — the
`.expect("reserved group-by headroom guarantees valid output")` at
`src/dbsp/view.rs:191`, or any future `debug_assert`/overflow panic inside
`IncrementalDistinct::step` / `IncrementalJoin::step` / `ZSet::add_assign` —
kills the whole process instead of failing one transaction. In a debug build,
arithmetic in the Z-set weight accumulation is overflow-checked, so a hostile or
pathological weight pattern reaches this path more easily than in release.

**Evidence.** Source as quoted. I could not trigger the `expect` (the reservation
invariant holds — see `COVERAGE_MATRIX.md` V6 and `logs/probe.log`), so this is a
defence-in-depth defect, not an exploitable one.

**Recommended fix.** Two independent changes:
1. Run `apply_views()` *before* taking, or outside the scope of, the poisoning
   guard — or wrap it in `std::panic::catch_unwind` — and advance
   `next_publish_ts` in a way that cannot be skipped by an unwind.
2. Make the sequencer poison-tolerant: replace
   `commit_publish_state.lock().unwrap()` with
   `.unwrap_or_else(PoisonError::into_inner)` in both `finish_ok` and
   `finish_err`, so `Drop` can always advance the slot. (Same treatment already
   exists in `LeaderGuard::drop`, `src/wal/manager.rs:156-157`, which uses
   `if let Ok(mut coord) = …lock()`.)

**Suggested regression test.** Add a lib-level test that injects a panicking
`apply_views` closure into `execute_commit_stages` (behind `#[cfg(test)]`) from
one thread while a second thread commits, and assert the second commit still
completes and `latest_commit_ts()` advances.

---

### GC-02 — `max_delay_us > 0` charges the full linger window to a lone committer

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | Confirmed empirically |
| **Status** | Confirmed defect (performance) |
| **Files** | `src/wal/manager.rs:389-409` |
| **Plan requirement** | §1 — *"`max_delay_us` … configurable `> 0` for staggered arrivals on fast NVMe/tmpfs"*; `> 0` is also the value used by 3 of the 6 new integration tests |

**Description.** Once a thread wins leadership it enters the linger loop whenever
`max_delay_us > 0 && coord.waiting_syncers < max_batch`:

```rust
if self.group_commit.max_delay_us > 0 && coord.waiting_syncers < max_batch {   // 392
    coord.lingering = true;
    let deadline = Instant::now() + Duration::from_micros(self.group_commit.max_delay_us);
    while coord.waiting_syncers < max_batch { … wait_timeout … }               // 396-407
}
```

With the default `max_batch_size = 64`, a single committer satisfies
`1 < 64` and therefore **sleeps the entire `max_delay_us`** before issuing its
one `fdatasync` — even though there is no in-flight sync to piggyback on and no
second waiter in sight. The window is a pure latency tax, not a batching
opportunity, whenever the leader is alone.

**Concrete failure scenario.** An operator tunes `max_delay_us: 20_000` (20 ms)
for a bursty workload. Any single-threaded phase of that workload — migrations,
nightly batch jobs, a warm-up loop, an idle period between bursts — drops to
~47 commits/s.

**Evidence** (`logs/probe.log`, probe A):

```
PROBE A: 5 lone durable commits with max_delay_us=20000 took 107.61419ms
```

≈ 21.5 ms per commit for a 20 ms window — the window is paid in full, every time.

**Recommended fix.** Skip the linger when there is nothing to wait for. The
cheapest correct guard is to require evidence of concurrency, e.g. linger only if
`coord.waiting_syncers > 1`, or only if another thread has appended since this
leader's own `target` (`append_buf.next_lsn - 1 > target.0`), or only while a
previous epoch's `fdatasync` is still in flight. Also worth documenting the
latency/throughput trade-off on `GroupCommitConfig::max_delay_us`.

**Suggested regression test.** Assert that `N` sequential single-threaded commits
with `max_delay_us = 20_000` complete in well under `N * 20 ms`.

---

### GC-03 — WAL epoch errors are amplified across the batch and delivered to callers whose frames were never written

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | High (inspection; partially exercised by the new unit tests) |
| **Status** | Confirmed behaviour change |
| **Files** | `src/wal/manager.rs:141-149` (`LeaderGuard::finish`), `src/wal/manager.rs:382-388` (follower check) |
| **Plan requirement** | §1 — *"all followers that entered before that epoch receive `Err(Error::Io(...))` instead of looping"* |

**Description.** The error gate is epoch-granular, not LSN-granular:

```rust
if let Some((err_epoch, kind, ref msg)) = coord.last_error
    && err_epoch > entry_epoch                                   // 382-383
{ … return Err(io_err.into()); }
```

Any caller that entered before the failing epoch gets that epoch's error — including
callers whose frames arrived *after* the leader drained `pending` and were
therefore never part of the failed `write_all`/`sync_data`. The direction is safe
(spurious `Err`, never a spurious `Ok`), and the design is deliberate, but the
operational consequence is new: with group commit **one transient I/O error now
aborts up to `max_batch_size` unrelated concurrent transactions** where
previously it aborted exactly one.

This compounds with the pre-existing `TxnCommit`-then-`TxnAbort` sequence
described in **GC-15**: a single `fdatasync` hiccup now writes that pattern for
a whole batch of transactions at once.

**Concrete failure scenario.** A momentary `EIO`/`ENOSPC` on `wal.log` during one
epoch returns `Err` to 64 in-flight `commit()` calls. Each then aborts on drop,
each appends a `TxnAbort`, and the application sees 64 failures instead of one —
with no indication that 63 of them were collateral.

**Recommended fix.** Record the failing epoch's drained LSN range alongside
`last_error` and only fail callers whose `target` falls inside it; others should
re-loop and elect a fresh leader. At minimum, document the amplification on
`GroupCommitConfig` and surface a `sync_epoch_errors` counter in `WalStats` so
operators can see it.

**Suggested regression test.** With `test_write_hook` failing exactly once, have
thread A append + sync (victim) and thread B append *after* A's drain, then
assert B's `flush_up_to` succeeds rather than inheriting A's error.

---

### GC-04 — The plan's two named safety mechanisms (Stage-3 error sequencer, `LeaderGuard` unwind) have zero test coverage

| | |
| :--- | :--- |
| **Severity** | Medium |
| **Confidence** | Confirmed |
| **Status** | Test-coverage gap |
| **Files** | `src/db.rs:1469-1493`; `src/wal/manager.rs:154-171`; `tests/group_commit_tests.rs` |
| **Plan requirement** | §1 (*panic-safe RAII `LeaderGuard`*), §2 (*panic-safe RAII slot guard*), §2 (*on `Err`: `abort_committing` … advance `next_publish_ts`*) |

**Description.** Not one of the 6 new integration tests or 4 new unit tests
drives a commit through `CommitSlotGuard::finish_err`, and none drives a leader
through `LeaderGuard::drop`. The passing suite therefore says nothing about the
behaviours the plan singled out as the correctness-critical failure handling:
that a failed commit releases its publish slot, that `abort_committing` leaves
`published_commit_ts` untouched, that the `ReservedGroupByDelta` reservations are
released, and that other committers make progress afterwards. GC-01 is a direct
consequence of this blind spot.

The root obstacle is structural: the only error-injection seams
(`test_write_hook`, `test_sync_hook`) are `#[cfg(test)]` on the library, so
integration tests in `tests/` cannot reach them. I was unable to inject a WAL
failure through the public API at all (see §10).

**Concrete failure scenario.** A refactor reorders `self.resolved = true` or the
`notify_all` in `finish_err` and the suite stays green while every durable commit
after the first I/O error deadlocks.

**Recommended fix.** Expose a `#[cfg(any(test, feature = "test-hooks"))]` fault
-injection hook on `WalManager` (or a `DbConfig` test-only field), then add
lib-level tests for: (a) Stage-2 `flush_up_to` failure → `Err`, slot advanced,
view reservations released (`in_flight == 0`), next commit succeeds;
(b) Stage-1 `append` failure → same; (c) a panicking leader → followers get
`Err`, a later epoch recovers; (d) a panicking `apply_views` → see GC-01.

---

### GC-05 — `publish_cursor` does not compute the contiguous prefix the plan specified, and is never read

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Deviation from plan / dead state |
| **Files** | `src/mvcc/txn.rs:104`, `:149`, `:237`, `:246` |
| **Plan requirement** | §2 — *"Track `publish_cursor: u64` (highest contiguously resolved `commit_ts` slot) … and `published_commit_ts: u64` (highest actually-committed `commit_ts <= publish_cursor`)"* |

**Description.** Both fields are updated with a plain `.max()`:

```rust
st.publish_cursor = st.publish_cursor.max(commit_ts);        // 237 (publish_commit)
st.published_commit_ts = st.published_commit_ts.max(commit_ts);
…
st.publish_cursor = st.publish_cursor.max(commit_ts);        // 246 (abort_committing)
```

No contiguity is computed, and `publish_cursor` is **never read** — the whole
"`published_commit_ts <= publish_cursor`" relationship the plan describes is
unenforced. Today this is harmless: the Stage-3 sequencer resolves slots in
strict `commit_ts` order, so `max` *is* the contiguous frontier. But the
invariant now lives entirely in `db.rs`'s sequencer rather than in the type that
the plan said would own it, and the dead field misleads the next reader into
thinking `TxnManager` is order-independent (see GC-06).

**Concrete failure scenario.** A future change introduces a second publication
path (a parallel apply, a recovery fast-path, a bulk loader) that publishes out
of order. `published_commit_ts` jumps ahead of an unresolved slot, `begin()`
hands out a `read_ts` inside a hole, and `snapshot_zset`/`diff_zset`/view seeding
observe a torn prefix — with no assertion anywhere to catch it.

**Recommended fix.** Either (a) implement the real prefix logic — keep a set of
resolved-but-not-contiguous slots, advance `publish_cursor` while
`cursor + 1 ∈ resolved`, and derive `published_commit_ts` from it (which also
makes `TxnManager` safe against out-of-order publication and fixes GC-06), or
(b) delete `publish_cursor`, document that ordered publication is a `db.rs`
precondition, and add a `debug_assert!(commit_ts == st.published_commit_ts + 1 ||
…)` in `publish_commit`/`abort_committing` to catch violations.

**Suggested regression test.** A `TxnManager`-level unit test that publishes
`commit_ts` 3 before 2 and asserts `latest_commit_ts()` does not expose 3 until
2 resolves.

---

### GC-06 — `TxnManager::commit()` bypasses the Stage-3 sequencer and would permanently wedge the commit pipeline

| | |
| :--- | :--- |
| **Severity** | Low (would be High if reachable from a live `Database`) |
| **Confidence** | Confirmed |
| **Status** | Latent footgun / dead code |
| **Files** | `src/mvcc/txn.rs:249-270` |
| **Plan requirement** | §2 — *"Keep `TxnManager::commit()` intact for direct unit-test callers"* |

**Description.** The retained method calls `reserve_commit_ts` and then
`publish_commit`/`abort_committing` directly, never touching
`Database::commit_publish_state`:

```rust
let commit_ts = self.reserve_commit_ts(txn_id)?;   // consumes a sequencer slot
…
Ok(lsn)  => { self.publish_commit(txn_id, commit_ts, lsn); … }
Err(err) => { self.abort_committing(txn_id, commit_ts); … }
```

If it is ever invoked against a live `Database`'s `TxnManager`, that `commit_ts`
slot is consumed but `next_publish_ts` never advances past it, so **every
subsequent `Transaction::commit()` blocks forever** in
`CommitSlotGuard::finish_ok`'s `while pub_st.next_publish_ts < self.commit_ts`
loop. Nothing in the signature or the doc comment warns of this.

**Why it is only Low today:** `Database::txn_mgr` is a private field
(`src/db.rs:124`) with no public accessor, so an out-of-crate caller cannot obtain
the live manager — the method is only callable against a standalone `TxnManager`,
where the hazard does not exist. It also currently has **no caller at all**
(not even a test), so the plan's stated justification does not hold.

**Concrete failure scenario.** Someone adds a `pub fn txn_manager(&self)`
accessor, or an in-crate helper (a bulk loader, a recovery path, a future SQL
`COMMIT` shortcut) calls `txn_mgr.commit(...)`. The database silently stops
accepting commits — no error, no panic, just every writer blocked.

**Recommended fix.** Delete it, or rename it to `commit_unsequenced` and document
loudly that it must never be used on a `TxnManager` owned by a `Database`.
Implementing GC-05 option (a) would also make it safe.

**Suggested regression test.** With the prefix logic in place, a unit test that
interleaves `TxnManager::commit` with reserved-but-unpublished slots and asserts
no hang.

---

### GC-07 — `WalManager::append()`'s "never blocks on an in-flight `fdatasync`" guarantee is false on the auto-spill path

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Incorrect doc comment / unflagged latency cliff |
| **Files** | `src/wal/manager.rs:284-305`, `:328-339`, `:4-7` (module header); same text at HEAD `src/wal/manager.rs:284-285` |
| **Plan requirement** | §1 — *"releases `append_buf` immediately — **never blocked by an in-flight `fdatasync`**"* |

**Description.** The doc comment states the guarantee unconditionally:

```rust
/// Append a record to the WAL buffer and return its assigned monotonic `Lsn`.
/// Never blocks on an in-flight `fdatasync`.        // 284-285
pub fn append(&self, …) -> Result<Lsn> {
    …
    if let Some(target) = auto_flush_target {
        self.flush_write_only(target)?;              // 302-304
    }
```

`flush_write_only` acquires `io_file` (`:332`), which an epoch leader holds across
`write_all` **and** `sync_data` (`:431-446`). So once `pending` crosses
`auto_flush_bytes` (default 1 MiB), the appending thread blocks for a full disk
sync. The *plan's* wording is accurate — it scopes the guarantee to the buffer
path and describes the spill separately — but the code's comment is not.

**Concrete failure scenario.** A bulk `INSERT` transaction generating > 1 MiB of
WAL stalls mid-statement behind an unrelated transaction's `fdatasync`, producing
a latency spike that the documented contract says cannot happen.

**Evidence.** `write_flushes` stayed `0` across every run including the 5 s stress
probe (`logs/probe.log`), i.e. the path is also entirely unexercised by the tests.

**Recommended fix.** Correct the comment to scope the guarantee to the buffering
step, and note that the spill can block on `io_file`. Optionally use
`io_file.try_lock()` for the opportunistic spill and simply defer when a leader
holds it.

**Suggested regression test.** A unit test with `auto_flush_bytes = 4096` that
asserts `write_flushes > 0` and that the WAL stays byte-contiguous.

---

### GC-08 — The zero-view fast path silently drops the commit-time delta validation

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Unflagged behaviour change |
| **Files** | `src/db.rs:2044-2050`, `src/db.rs:2014-2035` |
| **Plan requirement** | §3 — *"if `!db.views.has_views_for_any(touched_tables)`, skip constructing `ArrowZSetBatch` deltas entirely during commit"* |

**Description.** Before this commit, `commit()` always ran the delta-building
loop — `db.table_schema(tid)?` plus
`ArrowZSetBatch::from_weighted_rows(&schema, &rows)?` — for every touched table,
and any error aborted the commit. Now:

```rust
let commit_ts = if !has_subscribed_views {
    db.execute_commit_stages(txn_id, serialize_sync, || {})?   // 2049-2050
} else {
    let arrow_deltas = self.build_arrow_deltas(db)?;           // 2052
```

When no view subscribes the touched tables, neither call happens. The
optimisation is exactly what the plan asked for, but it also removes a validation
step, so commits that previously failed now succeed. That is arguably the better
behaviour (the rows are already in the pages by then, so failing at commit was
late anyway) — but it is an unremarked semantic change with no test pinning
either behaviour.

**Concrete failure scenario.** A row whose `Value` variants do not match the
table schema (e.g. after a partially-applied schema evolution) now commits
cleanly on a view-less table, and the mismatch is only discovered later when a
view is registered and `snapshot_zset` seeding hits
`ArrowZSetBatch::from_weighted_rows`.

**Recommended fix.** Decide and document the intent. If commit-time validation
is load-bearing, keep a cheap schema-arity/type check on the fast path; if not,
note in `commit()` that delta validation is view-gated.

**Suggested regression test.** Commit a row that fails
`from_weighted_rows` on a table with no views, assert the intended outcome, then
register a view and assert seeding behaves as intended.

---

### GC-09 — `WalStats.bytes_written` and `records_appended` omit checkpoint-replacement frames

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Metric inaccuracy vs. documented meaning |
| **Files** | `src/wal/manager.rs:56-57` (doc), `:589-600`, `:621-625`; counters at `:295`, `:503-504` |
| **Plan requirement** | §1 — `WalStats` with `records_appended`, `bytes_written` |

**Description.** `reset_with_checkpoint` encodes its `Checkpoint` frame and the
meta-page `PageImage` by hand into `frame_bytes` and writes them straight to the
replacement file (`:589-600`, `:622`), bypassing both `append()` (which bumps
`records_appended`) and `drain_and_write_locked` (which bumps `bytes_written`).
The field doc says *"Total WAL frame bytes written to `wal.log`"*, which is then
false — a full meta page (16–64 KiB) per checkpoint is invisible.

**Concrete failure scenario.** An operator sizing WAL I/O from
`DatabaseStats.wal.bytes_written` under-counts by one page image per checkpoint,
and `records_appended` under-counts by 2.

**Recommended fix.** Add `records_appended.fetch_add(2, …)` and
`bytes_written.fetch_add(frame_bytes.len() as u64, …)` in
`reset_with_checkpoint`, or narrow the field docs to "bytes written through the
append path".

**Suggested regression test.** Capture `wal_stats()` before and after
`Database::checkpoint()` on a quiesced database and assert `bytes_written` grew by
the frame size.

---

### GC-10 — Oversized drained buffers are dropped instead of recycled, resetting `pending` to zero capacity every epoch

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Performance defect |
| **Files** | `src/wal/manager.rs:20`, `:475-480`, `:506-512` |
| **Plan requirement** | §1 — *"a reusable `spare: Vec<u8>`"*, *"swapping `pending` with a reusable buffer"* |

**Description.** The drain takes `spare` (leaving `app.spare` at capacity 0) and
swaps it into `pending`:

```rust
let mut buf = std::mem::take(&mut app.spare);   // 475  -> app.spare = Vec::new()
buf.clear();
std::mem::swap(&mut app.pending, &mut buf);     // 477
```

and only hands the buffer back if it is small enough:

```rust
if write_buf.capacity() <= MAX_RETAINED_SPARE_CAP {   // 507 (256 KiB)
    … app.spare = write_buf;
}
```

When a drained batch exceeds 256 KiB the buffer is freed and `app.spare` stays at
capacity 0 — so the *next* drain swaps a zero-capacity `Vec` into `pending`, and
the appenders re-grow it from scratch. Exactly the write-heavy workload the cap
is meant to protect pays a full realloc/copy ladder on every epoch, inside the
`append_buf` critical section.

**Concrete failure scenario.** A bulk load producing ~1 MiB WAL batches
reallocates and memcpy-grows `pending` (0 → 1 MiB, ~8 doublings) under the
`append_buf` lock once per epoch, serialising all appenders behind it.

**Recommended fix.** When the drained buffer is over the cap, shrink-and-retain
it (`write_buf.shrink_to(MAX_RETAINED_SPARE_CAP); app.spare = write_buf;`) or
pre-reserve `pending` to a floor after the swap.

**Suggested regression test.** Benchmark-style assertion is fragile; instead
assert in a unit test that `append_buf.spare.capacity() > 0` after a drain larger
than `MAX_RETAINED_SPARE_CAP`.

---

### GC-11 — `.claude/settings.local.json` committed to the repository

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Repository hygiene; outside the plan's file list |
| **Files** | `.claude/settings.local.json` (added by this commit, still tracked at HEAD) |

**Description.** A local agent permission file (`"Bash(cargo test *)"`,
`"Bash(echo \"EXIT=$?\")"`) was committed. It is not in the plan's *Files to
Modify / Create* table, has nothing to do with group commit, and the `.local`
suffix is the conventional marker for a per-developer, git-ignored file.

**Recommended fix.** `git rm --cached .claude/settings.local.json` and add
`.claude/settings.local.json` to `.gitignore`.

---

### GC-12 — Batching assertions in the new tests are timing-dependent

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | High |
| **Status** | Test-robustness risk (not reproduced here) |
| **Files** | `tests/group_commit_tests.rs:112-121`, `:410-417`, `:732-735`; `src/wal/manager.rs:738-745`, `:806-811` |

**Description.** Several assertions require the OS scheduler to actually overlap
commits: `sync_epochs < expected_commits`, `max_commits_per_sync >= 2`, and the
unit test's `sync_epochs == 1` for 4 staggered arrivals. With `max_delay_us = 0`
(the config used by `concurrent_durable_commits_batch_fdatasync_and_survive_crash_reopen`),
coalescing depends entirely on threads arriving while an `fdatasync` is in flight
— guaranteed by nothing. On a single-vCPU CI runner, or under
`RUST_TEST_THREADS=1` with heavy sibling load, perfectly correct code can produce
`max_commits_per_sync == 1`.

I ran the release suite **8 consecutive times with zero failures**
(`logs/flake.log`), so this is a latent risk rather than an observed flake.

By contrast `group_commit_disabled_runs_serial_sync_per_commit`'s
`max_commits_per_sync == 1` is *not* flaky, and deserves a note saying why: with
`serialize_sync`, `commit_assign_lock` is held across Stages 1–3
(`src/db.rs:1430`), so no second `TxnCommit` frame can enter `pending` before the
first thread's sync completes.

**Recommended fix.** Gate the batching assertions on
`std::thread::available_parallelism() > 1`, or set a small non-zero
`max_delay_us` in the batching tests so coalescing is deterministic, or assert a
weaker invariant (`sync_epochs <= commits`) plus a separate opt-in
(`#[ignore]`) performance test.

---

### GC-13 — The `pending_dir_sync` branch in `sync_epoch_io_locked` is effectively dead, and the fast path can skip a leftover directory sync

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed |
| **Status** | Dead code + narrow durability edge case |
| **Files** | `src/wal/manager.rs:441`, `:631-640`, `:343-347`, `:526-538` |
| **Plan requirement** | §1 — *"executes a single `write_all` + `sync_data` (plus any `pending_dir_sync`)"* |

**Description.** `reset_with_checkpoint` sets `pending_dir_sync = Some(directory)`
at `:632` and consumes it nine lines later at `:637-640`, all under the same
`io_file` guard. So in every successful path the field is `None` by the time any
epoch leader looks at it, and the `|| file_state.pending_dir_sync.is_some()`
disjunct at `:441` can never fire.

It *can* be left `Some` if `file_state.file.sync_data()?` at `:636` fails. In
that narrow case the recovery depends on a later caller reaching
`sync_epoch_io_locked` — but `sync_up_to_impl`'s lock-free fast path
(`:343-347`) returns `Ok` purely on `durable_lsn >= target` and never inspects
`pending_dir_sync`, so a caller whose target is already durable would return
without ever fsyncing the directory. (`flush_sync`'s `target == Lsn::ZERO` branch
at `:532-537` does handle it, but only when the WAL is empty.)

**Concrete failure scenario.** `sync_data` fails during checkpoint replacement;
`reset_with_checkpoint` returns `Err` with `pending_dir_sync = Some(dir)`;
subsequent syncs all hit the `durable_lsn` fast path; the machine loses power; the
`rename()` of `wal.checkpoint.N` → `wal.log` was never durably recorded in the
parent directory.

**Recommended fix.** Either drop the now-unreachable disjunct and handle the
failed-`sync_data` case explicitly inside `reset_with_checkpoint` (retry the
directory sync, or restore the previous file state), or make the `durable_lsn`
fast path fall through when a directory sync is outstanding (e.g. an
`AtomicBool dir_sync_pending`, checked lock-free before the fast-path return).

**Suggested regression test.** With `test_sync_hook` failing once, call
`reset_with_checkpoint`, then a `flush_up_to` on an already-durable LSN, and
assert the directory sync still happens.

---

### GC-14 — The `GroupByView` exact-overflow fallback holds the view write lock and the registry read lock across a full `fdatasync`

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | High |
| **Status** | Architectural note (no deadlock; latency only) |
| **Files** | `src/dbsp/view.rs:295-320`, `:138-144`, `:811-859`; `src/db.rs:2053-2068` |
| **Plan requirement** | §3 — *"record an RAII headroom reservation, **drop the view lock**, and proceed through full Group Commit `fdatasync`"* (the stated goal for the optimistic path) |

**Description.** On the fallback path, `commit_deltas_with_publish` holds
`ViewRegistry.inner.read()` (`:819`) and `PreparedGroupByViewDelta` holds both the
`GroupByView::reservations` `MutexGuard` and `inner.write()` (`:138-144`,
`:307-317`) across the closure — which is `execute_commit_stages`, i.e. across
Stage 1, the Stage-2 `fdatasync`, **and** the Stage-3 publish wait. For the
duration, every reader of that view (`snapshot()`, `last_delta()`, `steps()`)
and every other commit touching it blocks on a disk sync.

I verified there is **no deadlock** here: a fallback committer can only be waiting
on a lower `commit_ts` whose owner also needs that view lock if that owner's
reservation predated the fallback's `in_flight == 0` wait — which the wait
excludes by construction. Probe B hammered exactly this interleaving for 5 s with
two permanent-fallback threads and found no stall (`logs/probe.log`).

Note the same shape applies to **every** view-touching commit when
`group_commit.enabled == false` (`src/db.rs:2053-2058`) — but that matches the
pre-change behaviour of `commit_deltas`, so it is not a regression.

**Concrete failure scenario.** A `SUM(BIGINT)` view sitting near `i64::MAX` puts
every commit on that table into the fallback path; dashboard reads of
`group_view.snapshot()` then block for a full `fdatasync` per commit.

**Recommended fix.** Document the hold in `commit_deltas_with_publish`, and
consider a two-phase fallback: validate exactly under the lock, release it, sync,
then re-validate-and-apply under the lock in Stage 3.

---

### GC-15 — Pre-existing, now batch-wide: a Stage-2 failure leaves `TxnCommit` followed by `TxnAbort` for the same `txn_id` in the WAL

| | |
| :--- | :--- |
| **Severity** | Low |
| **Confidence** | Confirmed (recovery verified correct) |
| **Status** | Pre-existing hazard amplified by this change; no defect introduced |
| **Files** | `src/db.rs:1418-1438`, `:2081-2104`; `src/wal/recovery.rs:104-112` |

**Description.** If `wal.flush_up_to` fails after `wal.append` succeeded, the
`TxnCommit { txn_id, commit_ts }` frame is already buffered. `commit()` returns
`Err`, `finished` stays `false`, and `Drop` runs `abort_internal`, which appends
`TxnAbort { txn_id }` and physically undoes the row versions. The WAL therefore
carries both records for one transaction.

**I verified recovery resolves this correctly:** the analysis pass inserts into
`txn_statuses` in frame order, so the later `TxnAbort` wins
(`src/wal/recovery.rs:109-112`), matching the in-memory decision. `next_commit_ts`
is still advanced past the abandoned `commit_ts` (`:107`), which is harmless.
**No corruption.**

What changed is the blast radius: per GC-03, one epoch failure now produces this
pattern for a whole batch at once. And there is no test for it.

**Concrete failure scenario.** `fdatasync` fails for a 64-transaction epoch; 64
`TxnCommit`/`TxnAbort` pairs land in the WAL; a power cut before the aborts are
durable leaves 64 transactions that recovery will treat as **committed** while
their row versions were already physically undone in memory (and possibly
flushed).

**Recommended fix.** Out of scope for this commit, but worth a tracked issue:
treat a Stage-2 sync failure as fatal (poison the `Database` and refuse further
writes) rather than attempting a WAL-logged abort over a WAL that just failed.

**Suggested regression test.** With an injected sync failure, assert that after
reopen the affected transactions are absent, and add an explicit recovery test
for the `TxnCommit`-then-`TxnAbort` frame sequence.

---

## 5. Missing or incomplete functionality

Nothing from the plan is absent. Two items are incomplete rather than missing:

| Plan item | State |
| :--- | :--- |
| `publish_cursor` as the *contiguously resolved* prefix (§2) | Reduced to a never-read `.max()` — **GC-05** |
| `TxnManager::commit()` "kept for direct unit-test callers" (§2) | Kept, but has no caller and is unsafe against a live `Database` — **GC-06** |

One item was added beyond the plan: `.claude/settings.local.json` — **GC-11**.

## 6. Regression risks

| Risk | Assessment |
| :--- | :--- |
| Durability / ACID | **Low.** `commit_ts` order == LSN order (Stage 1 pairs them under one mutex); frames reach disk in ascending LSN order; publication strictly follows the sync. Verified by reading every `Ok`-return in `sync_up_to_impl`, plus crash-reopen assertions in 3 of the 6 new tests and the pre-existing `recovery_tests` (8/8) and `concurrency_tests` (5/5) suites in release mode. |
| Snapshot isolation / MVCC | **Low.** `read_ts = published_commit_ts` is a hole-free committed prefix. Verified by reasoning over `begin`/`is_visible_locked` and by the `snapshot(t1)+diff(t1,t2)==snapshot(t2)` invariant test under 6 concurrent writers. |
| Hint-bit `O(N/64)` fast path | **Low.** `all_visible_ts == read_ts` always holds (`min(committing) - 1 >= published_commit_ts`), so the sweeper and the all-visible fast path are unaffected; `plan_hint_stamps` never hints a `committing` txn because its status is still `Active`. |
| Unique-index enforcement | **Low.** `classify_unique_slot` maps a `committing` txn (status `Active`) to `UniqueSlotState::Concurrent` — conservative and correct. `concurrent_unique_index_contention_and_indexed_htap` passes in release. |
| Vacuum / GC horizon | **Low.** A committing txn stays in `active` until `publish_commit`, so `oldest_active_read_ts()` cannot advance past it. |
| DDL ↔ commit races | **Low.** All 8 DDL/view-lifecycle sites take `commit_ddl_gate.write()` (`db.rs:525, 647, 749, 812, 877, 1124, 1175, 1220`), and commits hold `read()` across all three stages, so view seeding at `latest_commit_ts()` cannot observe an in-flight commit. `checkpoint_gate` is always acquired *before* `commit_ddl_gate` on every path (all 23 `checkpoint_gate` acquisition sites checked), so no lock-order inversion. |
| Deadlock | **Low–Medium.** Reasoned acyclic and stress-probed clean (5904 commits / 5 s with the fallback, checkpoint, vacuum and view churn). The residual risk is maintainability: the ordering argument for the fallback path depends on a non-local property (`in_flight == 0` drains all lower `commit_ts` holders) that is documented nowhere. |
| Failure-path regressions | **Medium.** Entirely untested — GC-01, GC-03, GC-04, GC-15. |
| Public API | **Low.** `DbConfig` gained `group_commit` and `DatabaseStats` gained `wal`; neither is `#[non_exhaustive]`, so out-of-crate struct-literal constructors break. `tests/hint_sweeper_tests.rs:28` needed exactly this fix. Pre-1.0 library; acceptable but worth a changelog note. |
| Default behaviour change | **Low, intentional.** `group_commit.enabled` defaults to `true`, so every existing `sync_on_commit` user silently switches to batched syncs. |

## 7. Test coverage gaps

| # | Gap | Severity |
| :-- | :--- | :-- |
| T1 | Stage-3 error sequencer (`CommitSlotGuard::finish_err`) — no test | GC-04, Medium |
| T2 | `LeaderGuard` unwind path — no test | GC-04, Medium |
| T3 | Panicking `apply_views` — no test (and currently aborts the process) | GC-01, Medium |
| T4 | `auto_flush_bytes` spill path — `write_flushes == 0` in every run, including the 5 s stress probe | GC-07, Low |
| T5 | `GroupByView` headroom near **`i64::MIN`**, and `Count`-driven fallback — only the `SUM(INT64)`/`i64::MAX` side is tested | Low |
| T6 | `WalStats.piggybacked_waiters`, `fast_path_syncs`, `max_waiters_per_sync` — never asserted | Low |
| T7 | `reset_with_checkpoint` reached *with* concurrent group commit — the DDL test always has active txns, so it takes the append branch and the `"checkpoint replacement requires a flushed WAL"` guard is never exercised under load | Low |
| T8 | Recovery of a `TxnCommit`-then-`TxnAbort` frame pair for one `txn_id` | GC-15, Low |
| T9 | Batching assertions are scheduler-dependent | GC-12, Low |
| T10 | Real power-loss durability (the "crash" tests drop the `Database`, which exercises replay but not a mid-`fdatasync` cut) | Low |

## 8. Architectural concerns

1. **The commit-pipeline invariant is distributed and undocumented.** The
   soundness of `publish_commit`/`abort_committing` (`.max()` == contiguous
   frontier) depends on an ordering property enforced 1500 lines away in
   `db.rs`'s sequencer, with no assertion at the `TxnManager` boundary and a dead
   `publish_cursor` field implying otherwise. GC-05 + GC-06.
2. **Deadlock-freedom rests on a non-local argument.** That a fallback committer
   can never hold a `GroupByView` lock while waiting on a lower `commit_ts` that
   needs it follows from `prepare_batches`' `in_flight == 0` wait draining all
   earlier reservations. The lock-order comments in `view.rs:120` and
   `wal/manager.rs:4-7` are good; this cross-module argument deserves the same
   treatment in `prepare_for_group_commit` / `commit_deltas_with_publish`.
3. **Two parallel view-application paths.** `prepare_for_group_commit` +
   `PreparedGroupCommitViews` and `commit_deltas_with_publish` +
   `PreparedViewDelta` duplicate the filter / dedup / apply-order logic. I
   verified they are currently in exact parity (`COVERAGE_MATRIX.md` V11), but
   they will drift. The fallback also runs `extract_rows` twice per view.
4. **Error handling is `expect`-heavy on the hot publish path.** Three `expect`s
   (`view.rs:191`, `operator.rs:463`, `operator.rs:418`) sit inside Stage 3,
   where a panic is maximally expensive (GC-01). The validated-before-publish
   design is right; the enforcement should not be a panic.
5. **No fault-injection seam for integration tests**, which is the structural
   cause of the entire §7 failure-path gap (GC-04).

## 9. Prioritized remediation plan

| Order | Finding | Action | Effort |
| :-- | :--- | :--- | :-- |
| 1 | **GC-01** | Make the publish sequencer poison-tolerant (`unwrap_or_else(PoisonError::into_inner)`) and move/guard `apply_views()` so an unwind cannot skip `next_publish_ts` | S |
| 2 | **GC-02** | Suppress the linger window when there is no concurrency to wait for (`waiting_syncers > 1`, or a newer pending append, or an in-flight epoch) | S |
| 3 | **GC-04** | Add a `#[cfg(any(test, feature = "test-hooks"))]` WAL fault-injection seam; add tests T1–T3 | M |
| 4 | **GC-05** / **GC-06** | Implement the real contiguous-prefix cursor in `TxnManager` (or delete `publish_cursor` + add a `debug_assert`), then delete or rename `TxnManager::commit()` | M |
| 5 | **GC-03** | Scope epoch errors to the failed LSN range; add a `sync_epoch_errors` stat | M |
| 6 | **GC-12** | Make the batching assertions deterministic (non-zero `max_delay_us` or a parallelism gate) | S |
| 7 | **GC-07**, **GC-09**, **GC-13** | Fix the `append` doc comment; count checkpoint frames in `WalStats`; resolve the `pending_dir_sync` dead branch / fast-path skip | S |
| 8 | **GC-10** | `shrink_to` + retain oversized drain buffers instead of dropping them | S |
| 9 | **GC-11** | Untrack `.claude/settings.local.json`, add to `.gitignore` | XS |
| 10 | **GC-08**, **GC-14** | Document the two behaviour/latency changes; add tests T5–T8 | S |
| 11 | **GC-15** | Separate tracked issue: define the policy for a Stage-2 sync failure (fatal vs. WAL-logged abort) | M |

## 10. Review coverage and remaining uncertainties

**Covered.** Every line of the diff was read. Beyond it I read, in full or in the
relevant part: `src/wal/manager.rs` (whole file, both revisions),
`src/wal/recovery.rs` analysis phase, `src/mvcc/txn.rs` visibility /
unique-slot / horizon / hint-stamp logic, `src/dbsp/operator.rs`
`AggAcc`/`GroupEntry`/`prepare_step`/`apply_step`, `src/dbsp/view.rs` whole file,
`src/db.rs` commit / checkpoint / DDL / view-registration / vacuum paths, and
`src/mvcc/hint_sweeper.rs`'s `TxnManager` usage. Execution paths were traced end
to end (`Transaction::commit` → Stage 1/2/3 → `WalManager` → `recover`), not
function by function.

**Executed** (all in a throwaway worktree at `6424f75`; logs in `logs/`):
`cargo build --locked --all-targets` (clean) · `cargo test --locked --all-targets`
(**109 passed / 0 failed**) · release `concurrency_tests` + `group_commit_tests` +
`recovery_tests` (**19 passed / 0 failed**) · `cargo test --locked --lib
wal::manager` (**4/4**) · 8× release `group_commit_tests` (clean) ·
`cargo clippy --locked --all-targets` (no new lints vs parent) ·
`cargo fmt --all -- --check` (fails; pre-existing) ·
`cargo run --release --bin pax-bench` (**3.80×**) · 2 purpose-written probes
(`probes/audit_probe_tests.rs`).

**Could not verify.**

1. **Any WAL I/O failure through the public API.** `test_write_hook` /
   `test_sync_hook` are `#[cfg(test)]` on the library, so integration tests cannot
   reach them, and I found no out-of-band way to fail a held `File` handle
   (permissions don't affect an open fd; `RLIMIT_FSIZE` raises `SIGXFSZ`, which
   Rust does not mask, killing the process instead of returning `EFBIG`).
   **Consequence: GC-01, GC-03, GC-15 and the Stage-3 error path are verified by
   inspection only.** This is the single largest hole in this review.
2. **True power-loss durability.** The "crash" tests drop the `Database` without
   checkpointing — that exercises WAL replay, not a cut mid-`fdatasync`. A
   `dm-flakey`/VM harness would be needed.
3. **`auto_flush_bytes` spill under concurrency** — `write_flushes` was `0` in
   every run I made, including the stress probe.
4. **Single-vCPU / serialized-runner behaviour** of the batching assertions
   (GC-12) — not reproducible on this 8-core host.
5. **Negative-side (`i64::MIN`) and `Count`-driven headroom fallback** — the code
   is symmetric with the verified `i64::MAX`/`SumI64` side, but no test or probe
   exercised it.
6. **Long-horizon stability.** The deadlock probe ran 5 s / ~5900 commits. That is
   strong but not exhaustive; a soak run (minutes to hours, with `max_delay_us`
   varied and under `RUST_TEST_THREADS=1`) would raise confidence further.
7. **Scope.** This audit covers `95cd019..6424f75`. The four later commits on
   `main` (notably `1b27466` and `958d02c`, which touch `src/db.rs` and
   `src/mvcc/txn.rs` heavily) were **not** audited, beyond confirming that every
   finding above still applies at HEAD.
