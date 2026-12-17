# A1.3 implementation results

[Architecture review plan](architecture_review_plan_A1.3.md)

## Status

**A1.3 declared done by the user on 2026-12-17** (see [Closure](#closure)). All six
cells that were still open are complete. A stress failure found by gate run 4
was fixed at the root (source block reads now take part in relief), with a
regression test. The last gate run was stopped at the user's request, after
the benchmarks, the support gate and 3 of 5 paired rounds had passed on the
final tree. Stress and loaded did not run on that tree. The user's decisions
are recorded: 30 loaded rounds instead of 60, and stopping the final run. The
final tree is `885709c` plus the uncommitted source-read fix. A1.2 is at
`5cb33ab`, and the historical performance reference is `ff190ce`.

## Environment

The Linux host reports eight CPUs and Rust 1.100.1. The repository is on NFS.
Hardware counters are available with the existing `perf_event_paranoid=1`.
The benchmark compares clean archives of both reference revisions with the
A1.2 harness and its original fixtures.

## Progress and evidence

The query pressure paths and the A3 async view paths both use the same timed
wait API in the baseline. A1.3 replaces the query paths. The view callers still
need their existing asynchronous retry behavior until A3.

### Baseline top-k profiling

Measured three alternating rounds of 20 runs per revision with the existing
`a1_2_bench` top-k workload (400,000 rows, four workers, 1 GiB and 8 MiB).
Times in milliseconds, with 25th–75th percentiles in parentheses.

| Workload | `ff190ce` | `5cb33ab` |
|---|---:|---:|
| `mem_topk` | 255.7 (246.4–267.9) | 252.8 (240.5–263.3) |
| `spill_topk` | 257.4 (248.4–268.4) | 251.5 (239.4–262.3) |

The historical slowdown did not recur on this host. Sampling with
`perf record -F 499` found the key-column reservation loop in both builds.
Samples attributed to `prepare_key_column` in the historical binary mostly
moved to `MemoryReservation::try_grow` in A1.2. The benchmark's eager top-k
breaker drives its sink directly. The lazy stage pulls only the final 100 rows
and does not show queue overflow or re-funding in the sampled path.
The sample profile did not isolate the cost of the TLS scopes or relief hook.
The implementation admits each key column with a single reservation operation,
including its peak reallocation and encoding scratch.

### First verification pass

- The focused `cargo test --locked --lib distinct_spill -- --test-threads=8`
  passed all five selected tests on the initial set-operator patch.
- The first `cargo test --locked --all-targets` stopped after the library
  suite (534 passed, four failed). Two top-k accounting assertions omitted the
  workspace or expected its charge to disappear while the sink still owned it.
  The hash-build finalizer counted its own workspace toward the pre-existing
  table spill threshold, and the skew fixture used a one-row output target that
  also fragmented build routing. The next revision accounts for the protected
  bytes separately and bounds build routing independently from the output target.

### Implementation inventory

| Step | Working-tree implementation | Evidence and open items |
|---|---|---|
| A1.3.1 | Query-local registry, lock-free sink estimates, per-generation acknowledgement, stalled-worker exit and cancellation wakeups, and `NoRelief` trace attribution. Sort yields its write gate to an identified charged flush. | Registry tests exercise a sibling release, concurrent requesters, cancellation, exit with an omitted acknowledgement, and a hard-limit refusal from a foreign query. The four-worker projection test drives the normal scheduler and projection. |
| A1.3.2 | Top-k admits a candidate key column in one operation, funds the sort gate before retaining candidates, and transfers the input once into the external path. Compaction and survivor gather remain optional. | Candidate refusal has an allocation-counter test. The end-to-end spill fixture covers `OFFSET`; the unit fixture covers first and later candidate refusal, combine, finalize and a withheld workspace. |
| A1.3.3 | Hash build funds shared staging and drains it under a radix workspace. Nested-loop build uses `SequentialSpillRuns`. Probe routing and recursive radix writes retain their funding across gather and writer startup. | The unchanged 128 KiB fixture and its 256 KiB variant both passed a focused run. At 256 KiB some joins fit in RAM; the same SQL and rows are compared at both limits. |
| A1.3.4 | Intermediate and raw sorted merges admit heads, refill, gather, and writer scratch. The intermediate group also checks for space for ordinary output batches before increasing fan-in. | A focused replay of the original external sort, top-k, window and multi-consumer CTE fixture passed after the fan-in fix. Unit cases cover weighted two-way refill under a competitor and partial-run cleanup on an injected write error. |
| A1.3.5 | Aggregate DISTINCT and set workers share credit helpers. The set path admits key planning and row retention before applying net weights. Combine spills its untouched input on refused admission. | The original two-worker 256 KiB aggregate DISTINCT, SELECT DISTINCT and EXCEPT fixture passed. The ten stress ranges are a separate gate. |
| A1.3.6 | DBSP admits state/output transitions and their conversion before building rows or blobs, caps wide-weight conversion in chunks, and holds input owners through handoff. Window output protects weights and accounts for retained prefixes. | The wide-view tests now assert exact prior rows and the applied watermark after a rejected commit, followed by a successful retry. The full wide-row and concurrent circuit gates are tracked below. |
| A1.3.7 | Profile-guided key admission change. | The historical baseline results are above. The final before/after benchmark gate still requires completed alternating rounds. |
| A1.3.8 | Execution and configuration docs updated. | The final verification commands and deterministic matrix are still in progress. |

### Merge regression and recovery

A first replay with unrestricted intermediate fan-in consumed almost all of the
hard limit in the protected pass. The cursor then emitted singleton blocks
under ordinary load, growing paged index locations until the next merge group
or window spool could not fund its workspace. The first sort trace ended on a
91,340-byte merge workspace request with 257,094 bytes already in use under
262,144 bytes. The window trace ended on a 68,502-byte sequential write
workspace request with 2,093,055 bytes in use under 2,097,152 bytes.

Intermediate merge selection now checks the output batch allowance with a
reservation before taking a larger group. Decoded heads use already-admitted
bytes, and mandatory index entry growth and paging are covered by the pass
labels. The unchanged external sort, top-k, window and CTE tests passed
together in a focused replay after these fixes (2 tests, 6.43 seconds).
The full spill and circuit suites are separate gates.

### Verification environment interruption

The development host restarted during the first long verification attempt.
Process inspection after restart confirmed the original stress, full spill,
release concurrency and comparison benchmarks were gone. Their partial logs
are diagnostic evidence only. They are being replayed from the current tree.

### Focused regression results after the restart

- The complete spill integration suite passed in 233.38 seconds (18 passed,
  1 opt-in stress test ignored) on the candidate before the last fallback
  credit and its accounting checks. This includes the 50 MiB and 16 KiB OLAP
  fixtures, the 128 KiB and 256 KiB join fixtures, the historical 256 KiB set
  fixture, and all three 2 MiB wide-view fixtures with refused commit and retry.
- The four-worker projection test exercised a real scheduler, a sibling with
  charged output, and a competitor holding the remaining bytes. It emitted
  both expected projected rows and finished with zero tracked bytes.
- The top-k covered-boundary and the no-allocation candidate-key tests passed.
  The initial two-drain top-k test used five narrow rows whose released payload
  could not pay the first retained run index. The test now uses wide payloads,
  keeps the competitor across two funded drains, and checks exact rows and
  payloads with ties and `OFFSET`.
- Focused shared hash-build and set-credit tests passed. The hash test forces
  drain after shared staging at 128 and 256 KiB and 0.75/1.0 spill ratios.
  The signed set test distinguishes one applied contribution from a duplicate
  retry and checks the negative case before any set state changes.
- The full command matrix is running against the source fingerprint recorded
  in the verification directory. A first simultaneous Cargo invocation hit
  an executable-link race (`ETXTBSY`) before any spill test ran. The loaded
  loop now uses its own build directory.

### Focused top-k candidate performance after the restart

Three alternating 20-run rounds for each tree. The candidate was built before
the final merge-budget and test-only changes. Both workload modes produced
zero spill files during these top-k measurements.

| Workload | `ff190ce` | `5cb33ab` | A1.3 candidate |
|---|---:|---:|---:|
| `mem_topk` | 114.9 (101.4–128.7) | 105.4 (101.4–108.3) | 57.7 (54.5–58.7) |
| `spill_topk` | 108.6 (101.2–127.7) | 106.4 (102.9–109.6) | 56.5 (53.4–58.8) |

The lab ran the three hypotheses against a separate instrumented A1.2 archive.
The final-tree comparison repeats the top-k workloads and runs the rest of the
SQL and DBSP workloads on the same fixtures.

**Verification logs** are recorded under `/var/tmp/fdb-a13.ubwr0k/final-checks`,
with the working-tree SHA-256 in `revision.sha256`. Each completed stress,
paired or loaded round receives a timestamped entry in its respective
`.pass` ledger.

### Sign-off audit fixes

- RAM hash builds now charge actual bucket, key-buffer, evaluated column and
  concatenation growth with the build drain still funded. The original staged
  rows stay available until table construction succeeds. A regression test
  admits the table estimate, forces a refusal on actual wide-key growth, and
  compares the replayed spill rows exactly with the untouched input.
- Sort workers waiting for an identified charged flush now use the query
  registry condition and acknowledge other relief requests while waiting.
  A cancellation test keeps the charged gate registration live and verifies
  that the rejected direct admission wakes without waiting for that charge to
  be released.
- The superseded tree's 24-seed first stress range passed all four query
  variants in 446.70 seconds. The final tree repeats that range.
- The instrumented A1.2 benchmark did not show a speedup from retaining the
  idle queue workspace, skipping admission scopes or bypassing the
  `RefCell`/relief hook. Each experiment used 20 samples per workload and
  build variant, alternating its control. Host load rose during that
  session, so those differences are diagnostic and do not establish the
  cause of the historical 4% shift. The reserve-per-column change is
  independent of all three hypotheses.

The current sign-off logs live in `/var/tmp/fdb-a13.ubwr0k/verified`. The gates
check the working-tree fingerprint before and after each command. Independent
spills and stress iterations use separate Cargo targets and disk-backed
temporary directories. Earlier debug builds and top-k snapshots were stopped
once the audit fixes changed the source fingerprint.

## Current-tree results

The verification fingerprint is
`eb3ac230edb81ac1a7b48c170eb77f978a550a6c6212533647b8a88d8c39a154`
on base `3a79696`.

| Gate | Recorded result |
|---|---|
| Format | `cargo fmt --all -- --check` exited 1 on the seven existing files listed by A1.2. Changed Rust files are formatted. |
| Build and clippy | `cargo build --locked` and `cargo clippy --locked --all-targets` exited 0. |
| Unit, CDC and DBSP within all-targets | 552 library tests, 28 CDC tests and 12 DBSP circuit tests passed. The all-targets command stopped during the spill suite when verification was paused. |
| Loaded spill loop | Round 1 passed (18 passed, 1 opt-in stress test ignored, 348.91 seconds). Round 2 stopped before completion. |
| Seeded stress | Range 1 passed all 24 seeds for each query family with `FDB_DISTINCT_SEED0=10570756` (387.74 seconds). Range 2 stopped before completion. |
| Top-k performance | Three alternating rounds completed with 60 samples per mode and revision. The A1.3 medians were 29.6% and 33.2% below `ff190ce` for `mem_topk` and `spill_topk`, respectively. The first alternating SQL benchmark round completed. The second stopped, and the DBSP benchmark rounds are pending. |

Final top-k measurements, in milliseconds (median, 25th percentile–75th percentile).

| Workload | `ff190ce` | `5cb33ab` | A1.3 |
|---|---:|---:|---:|
| `mem_topk` | 146.6 (133.4–184.1) | 159.1 (145.9–182.8) | 103.1 (87.6–150.9) |
| `spill_topk` | 148.8 (139.8–198.0) | 151.2 (146.3–168.5) | 99.4 (86.8–125.5) |

The final benchmark session ran alongside the verification workloads. The
three revisions alternated in the same session and used the original
400,000-row inputs and memory caps.

### Deterministic evidence by path

| Path | Current evidence | Remaining coverage to audit |
|---|---|---|
| Query relief and sort gate | Four real workers run a projection and a hoarding sink. The requester gets exact output after one sibling relieves its state. Registry tests cover no releaser, concurrent requests, exit without acknowledgement and cancellation. The gate test cancels with the charged flush registration still outstanding. | Full ownership/ratio sweep across queue consumers and a gate held during long physical I/O. |
| Sort, top-k and sequential spools | The existing sort second-drain and cancellation/writer-failure cases still pass. New tests force first and later top-k candidate admission, combine and finalize under a full competitor. The unfunded control leaves the heap empty, and candidate-key refusal performs zero allocations. Sequential buffer tests still cover refusal before retention and FIFO draining. | Exhaustive ownership combinations at each transfer and distinct tie payloads under worker-order changes. |
| Grace join, nested-loop join and radix | Shared hash build drains under a fully claiming competitor at 128 and 256 KiB and with both trigger ratios. It refuses to retain data if the workspace is withheld. The estimated-but-unfundable RAM hash table falls back with exact rows. The integration fixtures cover all join kinds, chained and streaming joins, nested-loop joins and skew. Existing radix tests cover multiple partitions, borrowed rows and withheld write space. | Isolated competition during recursive probe repartition and fault injection for every join transfer boundary. |
| Merge | Two-way raw merge reads signed 4 KiB rows from repeated blocks after the competitor claims all remaining bytes. Omitting funding refuses before reading. An injected error after the first intermediate write removes the partial run. | A controlled competitor change between successive fan-in selections and cross-product coverage with pinned, sparse and foreign input. |
| Aggregate DISTINCT and set operators | The 256 KiB two-worker SQL fixture passed. The signed singleton test uses the credit under a full competitor, and withholding credit leaves the table unchanged. | A separate injected refusal at every combine and replay entry point. |
| DBSP | The wide fixture checks exact prior rows, unchanged applied watermark and successful retry at 1, 4 and 16 KiB. Wide conversion refuses before staging a logical delta, and a later pair of wide weights cancels exactly. Concurrent circuit pressure checks exact snapshots and applied timestamps for both views. | Per-boundary competitor injection during finalize, and allocation-counter proofs for MAX and window-prefix construction. |

The outstanding matrix cells above remain open for the exit audit.

### Pause checkpoint

The four verification jobs were stopped. The ledgers contain **1/60 loaded
spill rounds**, **1/10 seeded stress ranges**, **3/3 focused top-k rounds**,
and **1/2 alternating SQL rounds** for the current fingerprint. Interrupted
rounds have no pass entry. The 5 paired spill and DBSP rounds and the final
release concurrency command remain pending, along with completion of the
all-targets command and separate docs and CDC commands.

The run scripts, command logs, benchmark TSVs and pass ledgers are in
`/var/tmp/fdb-a13.ubwr0k/verified`. The results of the completed rounds
remain available there. There is no verification process running in the
background.

## Resumed session: checkpoint cells

The paused fingerprint (`eb3ac230…`) still matched the tree on resumption and no
verification process was running. The open cells named by the A1.3 checkpoints
were closed first, because each new test changes the fingerprint and restarts
the long gates.

| Checkpoint | Test | Result |
|---|---|---|
| A1.3.4 fan-in shrinking between selections | `merge::tests::intermediate_fanin_shrinks_as_a_competitor_grows_between_groups` | Passed. 16 equal runs, fan-in 8. A test hook sets the free bytes before each group to exactly the computed requirement: groups are 8, 3, 2, 2 with one run carried. After each selection a competitor claims every remaining byte and one more byte is refused; each drain completes on protected bytes. Output order, payloads and signed weights are exact, with zero memory and zero files afterwards. |
| A1.3.3 recursive probe repartition | `join::tests::recursive_probe_repartition_writes_from_its_workspace_under_a_competitor` | Passed. A depth-1 repartition opens three child partitions, one with no build rows. After the routing workspace is funded, a competitor claims every byte until the scatter finishes; the inner join output is exact. The negative control claims every byte before funding: `MemoryLimitExceeded` with no file created and no byte spilled. |
| A1.3.5 refusal at each mutation, combine and replay | `agg::tests::set_operator_refusal_at_each_admission_applies_every_contribution_once` | Passed (18.9 s, debug). Two workers with signed contributions per key, where a lost or duplicated contribution from either worker flips some key's result. An unrefused run records the admission sequence (575 in memory at 1 MiB; 14,880 spilled at 128 KiB). The test then refuses the first, last and six evenly spaced occurrences of every label, one per run. |

The first fan-in attempt assumed a k-way group needs `r(k-1) + r(k)` free. The
selection holds the batch allowance while it grows the workspace, so a group of
three or more needs `2·r(k)`. This matches the intent stated in the code, and
the test asserts it.

Two testing aids were added, both `#[cfg(test)]` only:
- `refuse_nth_admission` and `record_admission_labels` in `memory.rs` refuse
  or record the nonzero admissions of the current thread. Workspace loans still
  apply to an injected refusal.
- Selection hooks in `reduce_sorted_runs` and the probe repartition.

The first sweep attempt refused every admission and took more than ten minutes
in the spilled configuration. The second diverged because `DistinctSink` uses a
random partition hash; the test now fixes the seed.

Set refusal outcomes (recovered, terminal):

| Label | 1 MiB, in memory | 128 KiB, spilled |
|---|---|---|
| `distinct_local`, `aggregate_replay_keys`, `distinct_gather` | all recovered | all recovered |
| `distinct_combine_concat` (combine) | 2, 0 | not reached: combine drains a spilled sink |
| `distinct_part_merge` (replay) | not reached | 8, 0 |
| radix drain and spill writer labels | not reached | all recovered |
| `set_distinct_progress` | 0, 2 (credit funding in `init_local`) | 2, 2 |
| `sequential_spill_workspace`, `spool_block_lookup` (output spool) | 0, 1 | 0, 1 each |
| `aggregate_replay_partition_ids` (replay split) | not reached | 0, 8 |
| `aggregate_spill_read` | not reached | 4, 4 |

Every recovered run matched the reference exactly. Every terminal run returned
`MemoryLimitExceeded` with the output spool unsealed. All runs ended with zero
memory and zero files. The test pins the terminal set, so a refusal on any
other path now fails it.

**Residual gap.** The replay split (`aggregate_spill_children`) reads and routes
a partition with hard-limit admissions after dropping the replay table. A full
competitor at that instant ends the query cleanly. The split is shared by all
aggregate replay and is outside the A1.3.5 list; it is recorded under
[remaining cells](#remaining-cells-after-the-resumed-session).

### DBSP finalize boundaries and singleton allocation probes

| Checkpoint | Test | Result |
|---|---|---|
| A1.3.6 competitor at each finalize boundary | `dbsp::circuit::tests::dbsp_finalize_refusal_at_each_boundary_keeps_operator_state` | Passed (0.5 s). An aggregate step (MAX over wide text, SUM, COUNT(*); a new maximum, a retracted maximum, a cancelled group and a new group with weight 2) and a window step (ROW_NUMBER; insert, retract and new partition) run at 1, 4 and 16 KiB rows. For the first occurrence of each of the 9 to 22 admission labels, the step runs once with that admission refused and once with every admission refused from that point. A refusal either recovers with the reference delta or fails with memory back to the pre-step charge. Every hard denial fails with `MemoryLimitExceeded`. A final step on the same operator matches an independent reference operator, so no failed attempt changed operator state. |
| A1.1 (c)(ii) wide `MAX` transition | `dbsp::circuit::tests::refused_wide_max_transition_allocates_nothing_and_retries_exactly` | Passed. A 64 KiB maximum is replaced while every admission from `dbsp_agg_state_transition`, or from `dbsp_agg_out_transition`, is refused: zero heap allocations from the first refusal to the error, the same charge as before the step, and an exact retry. |
| A1.1 (c)(iii) long window prefix | `dbsp::circuit::tests::refused_long_window_prefix_allocates_nothing_and_retries_exactly` | Passed. 32 KiB partition keys, denied from `dbsp_window_prefixes` and from `dbsp_window_part_prefix`, with the same checks. |

`deny_from_label` (test-only, `memory.rs`) refuses the labelled admission and
every later one on the thread, and counts allocations from that instant with the
existing counting allocator. It measures the A1.1 definition, allocations after
the hard denial. A mutation check confirmed its sensitivity: an allocation added
on the refused-prefix error path failed the window test (`allocations_after: 1`).
A copy placed *before* the admission is not detected by this probe; the code
orders each copy after its admission, which was checked by inspection.

### Join boundaries and cancellation

| Checkpoint | Test | Result |
|---|---|---|
| A1.3.3 every join transfer boundary | `join::tests::hash_join_refusal_or_write_failure_at_each_boundary_is_exact_or_clean` | Passed (about 13 s, debug). A spilled LEFT join (1,200 build rows, 600 probe rows, 200 unmatched, 128 KiB) records 1,697 admissions over 22 labels. Up to eight occurrences per label are refused one at a time, 25 points across its 183 run-file writes fail from that write onwards, and the run is cancelled just before each of the 154 sampled admissions. |
| §4.1 cancellation at each transfer boundary (set operators) | the set sweep above | Cancelled at 27/27 sampled points in memory and 104/105 spilled; the remaining point completed before it observed the flag and published exact output. |

Join refusal outcomes: build staging and routing, the hash table, the radix
writes, repartition routing and workspaces, and probe headroom all recovered
exactly. Terminal (clean `MemoryLimitExceeded`): output construction
(`join_output`, `join_left_padded_output`), reading a Grace probe block,
funding the repartition probe workspace, and some reads of spilled build and
probe blocks. Every write failure surfaced the injected I/O error. Every
cancelled run returned `Cancelled`. All runs ended with zero memory and zero
files.

`act_at_nth_admission` and `count_run_writes` are the test-only helpers for
the cancellation and write-failure sweeps.

The library suite is now 559 tests (552 plus the seven above), all passing. The
patch adds no clippy warnings, and only the seven pre-existing files differ
under `cargo fmt --check`.

### Remaining cells after the resumed session

| Path | Covered now | Still open (proposed owner) |
|---|---|---|
| Query relief and sort gate | As above, plus the deterministic relief tests. Done in [the funded cells](#the-six-remaining-cells-funded): the ownership and trigger-ratio sweep across queue consumers and a gate held through long physical I/O. | None. |
| Sort, top-k, sequential spools | First/later/combine/finalize switch, exact ties and `OFFSET`, zero-allocation candidate refusal. Done in the funded cells: every input ownership at every transfer, and tie payloads under every worker order. | None. |
| Joins and radix | Every boundary for refusal, write failure and cancellation on one worker; recursive repartition under a competitor. Done in the funded cells: the sweep with four build workers. | None. |
| Merge | Fan-in shrink between groups, two-way under a full competitor, write error cleanup. Done in the funded cells: the input-kind cross-product. | None. |
| Aggregate replay split | Done in the funded cells: the dropped table's charge funds the split. | None. |
| DBSP | Every finalize boundary at three widths; MAX and window-prefix probes; refused old-state and extremum reads relieve the step's own buffers and retry. | None. |
| Aggregate and set relief | Grouped and DISTINCT tables answer cross-worker relief requests (found by the SQL benchmark). | None. |

These cells were reported for the exit decision, not waived. All six were then funded; see [the funded cells](#the-six-remaining-cells-funded).

### Final gate run (sequential)

The first attempt to prebuild the gates ran four test builds and the release
benchmark build at once. The host restarted during those builds. The
repository guidelines now require that performance and stress testing not
exhaust the machine's memory or disk. The final gates therefore run strictly
one command at a time:

- `CARGO_BUILD_JOBS=4`, `nice -n 10` and idle I/O priority;
- one shared Cargo target and temporary directory under
  `/var/tmp/fdb-a13.ubwr0k/verified2`, instead of one per mode;
- the whole run is in a user systemd scope (`fdb-a13-gates`) with
  `MemoryMax=8G` and `MemorySwapMax=0`. The host has 16 GiB and no swap, so a
  runaway job is killed inside the scope instead of exhausting the host;
- before every gate command, a guard waits until at least 3 GiB is available,
  and stops the run if `/var/tmp` has under 20 GiB free or the gate's temporary
  directory exceeds 5 GiB. The shared target directory is about 6.4 GiB.

`orchestrate.sh` runs the release benchmarks alone first (top-k, SQL, DBSP;
alternating `ff190ce`, `5cb33ab` and A1.3), then the support commands, the 5
paired rounds, the 10 seeded stress ranges and the 60 spill rounds. **Deviation
from the plan:** the 60 spill rounds run back to back on an otherwise idle
machine, not under the concurrent load of the other gates.

The fingerprint no longer includes `AGENTS.md`. The user edited that file twice
during the run, and each edit stopped every gate at its first fingerprint check
although the code was unchanged. `docs_tests` still reads it in the support
gate.

### DBSP regression found by the first benchmark round

The first sequential attempt ran the release benchmarks. The 8 MiB DBSP
workload (`spill_dbsp`: three materialized views, 40 commits of 2,500 rows)
failed on A1.3 at commit 29: `MemoryLimitExceeded { requested: 8393971, limit:
8388608 }`, 5,363 bytes over. Both `ff190ce` and `5cb33ab` completed it, each
with a peak of 8,159,391 bytes (229 KB below the limit). The DBSP benchmark
rounds had never run before this session; this session's earlier changes were
test-only, so the regression came from the A1.3 implementation.

**Diagnosis.** A traced copy of the harness (scratch only) showed the refusal:
a 756,860-byte `merge_disk_block` read with no admission scope and no protected
workspace, in `SpineGroupByOp::lookup_old_state` →
`SpinePrefixCursor::first_positive_under_prefix`. At that moment the group-by
held about 220 KB of its own buffered state and output transitions. The read is
mandatory, but nothing released the operator's own state before failing. The
same holds for the `MIN`/`MAX` extremum probe in `finalize_group`.

**Fix** (`src/dbsp/ops/agg.rs`). Both reads now run under an admission scope
(`dbsp_aggregate/old_state_lookup`, `dbsp_aggregate/extremum_probe`). On
refusal with buffered transitions, the step flushes its state and output
buffers into their consolidators and retries the read once. `seek_prefix`
repositions every run from scratch, so the retry is idempotent. A second
refusal is the hard limit. This is the A1.2 rule of relieving locally first,
already used for the transition admissions in the same closure.

**Regression test.**
`dbsp::circuit::tests::refused_old_state_lookup_releases_buffered_transitions_and_retries`
persists 64 wide `MAX` group states to disk, then refuses the last disk-block
read of each phase in a step that touches every group. The step now produces
the reference delta with the charge restored. Negative controls: without the
retries the old-state phase fails, and without the extremum retry alone the
extremum phase fails. `record_admission_sites` (test-only) records each
admission's scope for this selection.

**Benchmark after the fix.** The same 8 MiB run completes on A1.3 in 71.4 s
(references 83.3–83.6 s), with a peak of 8,388,259 bytes, under the limit. The
read-back of the three views peaks at 1,692,680 bytes, versus 892,243 for both
references. That is within the limit, but higher, and is noted for the
performance review.

The same first attempt also showed `ff190ce` refusing `group_many` at 8 MiB in
its second SQL round, after passing the first. That is the historical reference
failing. `measure.sh` now records a failed run as a `FAILED` row and continues
the round, rather than aborting the comparison.

Checks on the fixed tree: 560 library tests and 12 DBSP circuit tests pass; the
patch adds no clippy warnings; only the seven pre-existing files differ under
`cargo fmt --check`. Scratch builds were removed from the RAM-backed `/tmp`
after use.

### Second run: every gate passed, one benchmark round did not

The run with fingerprint `43afa892…` (scope `fdb-a13-gates-2`, 2026-12-16
20:08–00:24) passed every gate:

| Gate | Result |
| --- | --- |
| support (build, clippy, all tests, concurrency, docs, CDC) | exit 0 |
| paired | 5 of 5 rounds |
| stress | 10 of 10 ranges |
| loaded | 60 of 60 rounds |
| top-k benchmark | 3 of 3 rounds |
| DBSP benchmark | 5 of 5 rounds, A1.3 completing the 8 MiB workload in every round |
| SQL benchmark | **A1.3 refused `group_many` under 8 MiB in round 1** |

The new rule in `measure.sh` (record a failed run and continue) let that
failure through as a recorded round. `measure.sh` now fails the round when the
revision under test fails, and keeps the continue-and-record rule only for the
reference revisions. That run's logs are kept in
`/var/tmp/fdb-a13.ubwr0k/verified2/run-2/`.

### SQL regression: no relief from the aggregate sinks

`SELECT id % 100000, COUNT(*), SUM(v) FROM fact GROUP BY id % 100000` under
8 MiB with 4 workers peaks within a few kilobytes of the limit in every
revision. Six invocations of 40 measured runs each:

| Revision | Invocations passed |
| --- | --- |
| `ff190ce` | 6 of 6 |
| `5cb33ab` (A1.2) | 6 of 6 |
| A1.3 before the fix | 1 of 6 |

**Diagnosis.** A traced run (scratch copy of the harness) ended in a
`Terminal`/`NoRelief` refusal of `project_output` (the `id % 100000`
projection on worker 2), 32,776 bytes with 8,364,090 used. All three sibling
workers acknowledged, but none released anything. `HashAggregateSink` and
`DistinctSink` implement neither `relievable_bytes` nor `relieve_pressure`, at
A1.2 or in this patch. A1.3.1 builds the estimate from "the sinks that already
implement `relieve_pressure`", so every aggregating sibling published 0 and was
counted as acknowledged without being asked. A1.2 hid this gap with
`grow_after_releases`, whose timed wait let a sibling's aggregate spill on its
own refused growth. A1.3 removed that wait as planned, so the projection failed
while the siblings' tables held the memory.

**Fix** (`src/exec/pipeline/agg.rs`). Both sinks now take part in relief:

- `HashAggregateSink::relievable_bytes` publishes the local table's charge when
  spilling would release it: any grouped table, and a global aggregate with
  DISTINCT keys. `relieve_pressure` spills the table through
  `spill_table_to_partitioner`, or `drain_distinct_local` for DISTINCT. These
  are the same funded paths `consume` uses when its own growth is refused,
  attributed to `hash_agg/relief`.
- `DistinctSink` publishes its retained rows' charge, excluding the protected
  progress credit. `relieve_pressure` runs `drain_local` on that credit,
  attributed to `distinct/relief`.

**Regression test.**
`exec::pipeline::agg::tests::grouped_table_relieves_a_sibling_workers_refused_admission`
gives one registered worker a real 2,048-group table while the rest of the
limit is held elsewhere. Another worker's mandatory `project_output` admission
is refused and requests relief. The sibling acknowledges between "batches" as
`run_worker` does. The admission succeeds through the sibling's spill: the
trace shows `worker_relief` for exactly the table's charge and
`FallbackSucceeded` with one acknowledgement. The aggregate's output stays
exact and every byte is returned. Negative control: with the estimate forced
to 0, the admission is refused (`MemoryLimitExceeded`), as in the benchmark.

**After the fix.** The reproduction ran 600 measured `spill_group_many` runs
(three invocations of 200) with no refusal and a maximum peak of 8,388,604
bytes. Before the fix, the same harness failed on its fourth run. 561 library
tests pass; the patch adds no clippy warnings; only the seven pre-existing
files differ under `cargo fmt --check`.

The final sequential run restarted with fingerprint
`6d1f76dd2107c1655bb822deabba3c091a1a16f8c2d00bcf7d3bc71f8d84bd71`
(`src`, `tests`, `docs`, `Cargo.toml`, `Cargo.lock`, `README.md`) on base
`3a79696`, in scope `fdb-a13-gates-3`.

### Final run: every gate and benchmark passed

Scope `fdb-a13-gates-3`, 2026-12-17 00:39–05:05, fingerprint
`6d1f76dd2107c1655bb822deabba3c091a1a16f8c2d00bcf7d3bc71f8d84bd71`, unchanged
at the end. Commands ran one at a time, under an 8 GiB memory cap with swap
disabled, with the memory and disk guards described above. Free memory never
fell below the guard's 3 GiB threshold, and `/var/tmp` kept about 146 GB free.

| Gate | Result |
| --- | --- |
| support (build, clippy, all tests, concurrency, docs, CDC) | exit 0 |
| paired | 5 of 5 rounds |
| stress | 10 of 10 ranges |
| loaded | 60 of 60 rounds |
| top-k benchmark | 3 of 3 rounds |
| SQL benchmark | 2 of 2 rounds; no failed run of any revision |
| DBSP benchmark | 5 of 5 rounds; no failed run of any revision |

`cargo fmt --check` lists only the seven files that already differed at `3a79696`.

Median time per workload across all rounds (ms), and the A1.3 peak (bytes):

| Workload | `ff190ce` | `5cb33ab` | A1.3 | A1.3 / A1.2 | A1.3 peak | A1.2 peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| mem_topk | 99.2 | 100.5 | 50.8 | 0.51 | 5,045,907 | 4,089,077 |
| spill_topk | 96.8 | 98.4 | 49.2 | 0.50 | 5,984,575 | 3,937,910 |
| mem_group_many | 99.3 | 100.3 | 95.9 | 0.96 | 65,440,202 | 58,243,056 |
| spill_group_many | 312.8 | 299.1 | 273.7 | 0.92 | 8,386,266 | 8,388,606 |
| mem_sort_full | 299.2 | 288.2 | 269.9 | 0.94 | 158,915,660 | 158,915,660 |
| spill_sort_full | 2,023.6 | 2,040.6 | 1,283.0 | 0.63 | 8,381,885 | 7,835,368 |
| mem_window | 323.9 | 328.5 | 299.4 | 0.91 | 86,438,722 | 86,438,722 |
| spill_window | 576.0 | 586.1 | 412.8 | 0.70 | 8,336,840 | 8,388,600 |
| mem_join_agg | 59.9 | 58.4 | 55.8 | 0.96 | 1,637,136 | 1,637,136 |
| spill_join_agg | 60.0 | 55.7 | 47.4 | 0.85 | 1,637,136 | 1,637,136 |
| mem_project_join | 29.9 | 33.2 | 30.5 | 0.92 | 128,911 | 121,632 |
| spill_project_join | 30.5 | 30.8 | 30.2 | 0.98 | 126,863 | 121,632 |
| mem_scan_agg | 29.0 | 28.6 | 30.8 | 1.08 | 68,690 | 68,674 |
| spill_scan_agg | 28.9 | 28.6 | 28.7 | 1.00 | 68,690 | 68,674 |
| mem_scan_filter | 28.6 | 29.0 | 29.8 | 1.03 | 67,562 | 67,546 |
| spill_scan_filter | 28.9 | 28.7 | 28.6 | 1.00 | 67,562 | 67,546 |
| mem_dbsp | 24,368.3 | 24,471.9 | 24,774.6 | 1.01 | 17,510,984 | 17,675,462 |
| spill_dbsp | 84,993.2 | 85,919.0 | 76,048.8 | 0.89 | 8,388,259 | 8,159,391 |
| mem_dbsp_read | 45.1 | 45.2 | 45.0 | 1.00 | 1,159,328 | 1,159,328 |
| spill_dbsp_read | 47.2 | 48.8 | 51.2 | 1.05 | 1,692,680 | 892,243 |

Every A1.3 peak is within its limit. No A1.3 workload is more than 8% slower
than A1.2, and the mem_scan_agg difference is within the round-to-round spread
of these 30 ms queries. Points for the performance review:

- top-k is about twice as fast. Its peak is higher: +1.0 MB in memory and
  +2.0 MB under 8 MiB.
- The 8 MiB DBSP view read peaks at 1.69 MB, against 0.89 MB for A1.2.
- spill_dbsp now peaks 30 bytes under its 8 MiB limit, against 229 KB of
  headroom for A1.2. It completes because of the relieve-and-retry fix, not
  because A1.3 uses less memory there.

## The six remaining cells, funded

On 2026-12-17 the user asked for all six open cells to be completed, and for the
gates to run once more. The user also decided that this run would use **30
loaded rounds instead of the plan's 60**. That decision is the user's, recorded
here and in the gate script; it is not a pass of the plan's 60-round
requirement.

Item 1 changed production code. Items 2–6 added tests and found no production
defect. Their failures during development were test bugs, listed with each item.

| Cell | Change and test | Result |
|---|---|---|
| 1. Aggregate replay split (aggregate operators) | `aggregate_spill_children` now takes the dropped replay table's charge and moves it into an `aggregate_split_workspace` (`SpillWorkspace::fund_from`, which calls `LoanPool::deposit_from`, so the bytes never return to the manager). It drains the split under that workspace, then releases it (`SpillWorkspace::release`). The DISTINCT-key path passes its charge through `DistinctKeys::into_memory`. Test: `agg::tests::replay_split_is_funded_by_the_dropped_table_under_a_competitor`. | At the `Funded` hook a competitor claims every free byte, and one more byte is refused. The children are exact. Negative control (`WITHHOLD_SPLIT_FUNDING` releases the charge instead): `MemoryLimitExceeded`, with zero memory and zero files. The set sweep's terminal set no longer contains `aggregate_replay_partition_ids` or `aggregate_spill_read`: refusals there now recover. Found during development: child readers borrowed from the pool and kept it alive, leaking 14,195 bytes. Fixed by `release()` after the drain. |
| 2. Joins with four workers (join operators) | `join::tests::four_build_workers_refusal_write_failure_or_cancellation_is_exact_or_clean`. Four real build threads start on a barrier and receive 25-row batches round-robin. For each worker, eight sampled points each get a refusal, a write failure from that write on, and cancellation. The probe stays on one worker: a spilled hash join probe is not parallel (`supports_parallel()` is false). | 88 runs per execution, three executions: 21–25 refusals fired and every one recovered with exact output. 15–17 write failures and 19–24 cancellations ended clean, with zero memory and zero files. A sibling of the failed writer may report the poisoned-writer error; that is accepted as clean. |
| 3. Merge input cross-product (spill layer) | `merge::tests::merge_input_kind_cross_product_is_exact_under_a_competitor`. Seven input kinds: fresh, charged, pinned external, sparse slice, foreign manager, shared partial, and on-disk run. All 28 pairs plus all seven together. Raw sort merge only, because the head-room check `next_raw_batch_headroom` is raw-only. | Before each output a competitor leaves exactly the headroom. The first output with zero free bytes is refused, then retried exactly. Output is charged; the foreign manager's charge is unchanged; rows and weights are exact. Afterwards: zero memory on both managers and zero files. |
| 4a. Sort and top-k ownership at each transfer (sort operators) | `sort::tests::sort_and_topk_accept_every_input_ownership_at_every_transfer`. `SortSink` and `TopKSink` (`OFFSET 2 LIMIT 5`) × 7 ownership kinds × 5 boundaries (RAM; first batch after funding; later batch; combine; finalize) × 1 and 2 workers = 140 cases, at 128 KiB with trigger 1.0. | 124 cases return the exact window. 16 end in `MemoryLimitExceeded` with a `HardLimit` trace, as the test requires: fresh input at the first and later boundaries, and shared and foreign input at the first boundary. Each needs new bytes the query cannot free while the competitor holds every byte. Fresh input must be charged in full before it is retained or flushed (`F-005`). Shared and foreign input carry another owner's charge, so flushing them frees nothing for the next workspace. Every case ends with zero memory on both managers and zero files. |
| 4b. Tie payloads under changed worker order (sort operators) | `sort::tests::sort_and_topk_tie_payloads_are_valid_under_every_worker_order`. Four 8-row batches over five keys, with a unique payload per row. All 24 batch orders × 1, 2 and 4 workers × a full sort and top-k windows `3+7` and `13+1`, which cut through tie groups × in memory (16 MiB) and spilled (40 KiB): 432 runs. | Each result has the reference key sequence, and every row is a distinct, unused input row with its own payload. The validator first checks itself: it rejects a payload moved to another key and a repeated row. Zero memory and zero files after each run. |
| 5. Relief ownership and trigger-ratio sweep across queue consumers (pipeline scheduling) | `scheduler::tests::relief_ownership_and_trigger_ratio_sweep_across_queue_consumers`. Four workers take the roles requester, owner, a bystander parked at the sort gate's independent-release wait, and a bystander that exits. Every requester/owner pair (12) × both bystander placements × consumer (between batches, stage output queue `pop`, `SpoolBuffer` consumer) × ratio 0.75 and 1.0 × owner releases or not: 288 runs. Barriers order every step. | All three other workers are asked before any answers. The owner answers last, and its release happens inside the consumer call. The consumer returns its exact queued batch. With a release: `FallbackSucceeded` with 3 acknowledgements. Without: `Terminal`/`NoRelief` with 3 acknowledgements. Negative control: with the `SpoolBuffer` consumer's acknowledgement removed, the test fails promptly (no release inside the call) instead of hanging. Test bug fixed: the no-release owner dropped its hoard on exit. |
| 6. Sort gate held through long physical I/O (pipeline scheduling) | `sort::tests::sort_gate_held_through_long_physical_io_keeps_relief_and_cancellation_live`, using the new test-only `run_file::pause_run_writes`, which stalls one thread's run-file block writes. Worker A spills its staged sort batches and stalls in its first block write with the write gate held. Worker B, refused by a competitor, requests more than A's staged bytes. Worker C has staged batches whose relief needs the gate. | During the stall the gate stays held (`try_write` fails) and B is not answered. After the write resumes, C flushes and releases exactly its staged bytes (`worker_relief`), B is admitted (`FallbackSucceeded`), and the sort output is exact. Cancelled variant: cancellation during the stall wakes B with `Cancelled` while A still holds the gate. Afterwards: zero memory and zero files. Test bugs fixed: workers registered after the request was posted, and the test asserted completion order and acknowledgement counts that legitimately vary. |

Checks on this tree, before the gate run: the five threaded tests (items 2, 5
and 6, the four-worker projection relief test and the grouped-table relief
test) passed 100 of 100 repeated runs,
after the test bugs above failed 6 of 40 and then 7 of 60. The library suite
is 568 tests, all passing. Clippy reports no warning on a patch line; one
`type_complexity` warning on the split hook was fixed with a type alias.
`cargo fmt --check` lists only the seven pre-existing files.
`docs/EXECUTION.md` now describes the split funding and every acknowledgement
point.

### Gate run 4

Scope `fdb-a13-gates-4`, fingerprint
`f3b89a8eddde6154fe92bba2df8fa86051a6a05247207f6da53bb161f7db3e7b`, on base
`3a79696`. It uses the same scripts, memory cap and guards as the final run,
with **30 loaded rounds (the user's decision)**. Run 3's logs are archived in
`verified2/run-3/`. The benchmark tree was refreshed from the working tree, and
the benchmark binary rebuilt.

The three benchmarks ran first and all passed, with no failed run of any
revision: top-k 3 of 3 rounds, SQL 2 of 2, DBSP 5 of 5. At 12:12, while they
ran, the working tree was committed as `885709c implement A1.3`. The gate
script requires HEAD to be the base `3a79696`, so support, paired, stress and
loaded refused to start (exit 1, empty logs, archived in `verified2/run-4-start/`).
Nothing failed. The commit holds exactly the fingerprinted content:
`git diff --binary 3a79696 885709c -- src tests docs Cargo.toml Cargo.lock README.md`
hashes to `f3b89a8e…`, and the working tree is clean against it. The base was
moved to `885709c`, with the fingerprint of an empty diff against it. The
remaining gates then started in scope `fdb-a13-gates-4b` at 12:23. The benchmark
steps resumed from their completed round counts and did not run again.

Results on `885709c` (scope `fdb-a13-gates-4b`, 12:23–14:46):

| Gate | Result |
| --- | --- |
| support (build, clippy, all tests, concurrency, docs, CDC) | exit 0 |
| paired | 5 of 5 rounds |
| **stress** | **ranges 1–5 passed; range 6 failed (exit 101); ranges 7–10 not run** |
| loaded | 30 of 30 rounds (the user's reduced count) |
| top-k / SQL / DBSP benchmarks | 3 of 3, 2 of 2, 5 of 5 (run before the commit, same content) |

### Stress range 6: source block reads had no relief

**Failure.** Range 6 (`FDB_DISTINCT_SEED0=10610351`), seed `0x62ecca7e9` (index
10): `SELECT grp, tag … WHERE v % 2 = 0 EXCEPT SELECT grp, tag … WHERE v % 3 = 0`
under 256 KiB with two workers failed with `MemoryLimitExceeded`. The last
trace event was a `Refused/HardLimit` `spool_read_block` of 3,692 bytes, with
260,746 bytes in use, no admission scope and no relief.

**Reproduction.** The seed alone passed 30 of 30 runs. The whole range, rerun
12 times on the same tree, failed once, at a different seed (`0x6cd0421a2`,
index 11) with the same signature: a 969-byte `spool_read_block` refusal at
261,277 bytes. Worker 0 was admitting into its DISTINCT table immediately before.

**Root cause.** EXCEPT runs as three pipelines. Two DISTINCT pipelines spool
their outputs. A third reads both spools (`ConcatSource` of two
`SpoolSource`s, the right one negated) into the EXCEPT DISTINCT sink. A
spilled spool's block read in `SpoolSource::next_batch` was a plain
`reserve_memory("spool_read_block")`. When it was refused while the sibling
worker held DISTINCT table state, the read failed outright. It never asked its
own sink, or the sibling through the registry, to release anything, although
both DISTINCT sinks can relieve. Whether it failed depended on the two workers'
interleaving. The stage output queue's overflow read
(`stage_stepper_overflow_block`) had the same gap. Neither read is new in
A1.3; the stress harness found the gap.

**Fix.** `pressure::read_block_with_relief` admits both reads through
`admit_with_relief`, under an admission scope `source/block_read`. It asks the
local sink first, then the query's registry, using the block's encoded length
as the request estimate. A refused read retains nothing, so it is retried as is.
`docs/EXECUTION.md` lists these reads among the relief callers.

**Regression test.** `scheduler::tests::spilled_source_block_reads_ask_a_sibling_for_relief`
covers a sealed spilled `SpoolBuffer` and the stage queue's second overflow
block. (The first overflow `pop` finishes the writer and frees its workspace,
so it does not meet the competitor.) A competitor holds every free byte, and a
sibling worker holds a 96 KiB hoard. With release: exact rows, a charged
batch, and `FallbackSucceeded` with one acknowledgement. Without release:
`Terminal`/`NoRelief` and the hoard unchanged. Afterwards: zero memory and zero
files. Negative control: with the two plain reservations restored, the test
fails at once with no relief outcome. The library suite is 569 tests, all
passing. Clippy reports no warning on any line changed since `3a79696`. Format:
only the seven pre-existing files.

With the fix, range 6 passed 24 of 24 full reruns, against 2 failures in 13
runs without it (the gate run plus 12 reruns). At a failure rate near 1 in 12,
24 clean runs would still happen by chance about 12% of the time. The root
cause and the deterministic regression test are therefore the main evidence;
the reruns are consistent with them.

### Gate run 5

Scope `fdb-a13-gates-5`, base `885709c` plus the uncommitted fix, fingerprint
`3c7f0e60a891e43e589669970144be370ea1c3b8abf54171047042743fdb366b`. Every gate
and benchmark runs again, with 30 loaded rounds (the user's decision). The
benchmark tree was refreshed and the binary rebuilt, because the read path
changed. Run 4's logs are archived in `verified2/run-4/`.

At 17:00 the user stopped the run and declared A1.3 done. Results at that point:

| Gate | Result on fingerprint `3c7f0e60…` |
| --- | --- |
| top-k / SQL / DBSP benchmarks | 3 of 3, 2 of 2, 5 of 5 rounds; no failed run of any revision |
| support (build, clippy, all tests, concurrency, docs, CDC) | exit 0 (format: only the seven pre-existing files) |
| paired | 3 of 5 rounds passed; round 4 was stopped mid-run with no failure |
| stress | not run on this tree |
| loaded | not run on this tree |

## Closure

**The user declared A1.3 done on 2026-12-17.** All six cells that were open have
been completed. The final tree is `885709c` plus the source-read relief fix,
which is uncommitted.

The record does not claim more than ran:

- **Loaded rounds.** The user reduced them from the plan's 60 to 30. Thirty of
  30 passed on `885709c`, before the source-read fix. 60 of 60 passed on run 3's
  earlier tree.
- **Stress.** The fixed tree did not run the stress gate. On `885709c`, ranges
  1–5 passed and range 6 found the source-read defect. Range 6 then passed 24
  of 24 full reruns with the fix, and the fix has a deterministic regression
  test with a negative control. Ranges 7–10 have not run on any tree since the
  six cells were funded. They passed on run 3's tree, which lacked both the
  cells and the fix.
- **Paired and loaded on the fixed tree.** Paired passed 3 of 5 rounds; loaded
  did not run. The fix changes only the two source block reads.

After closure, at the user's request, all builds and test artifacts were
deleted: the gate and benchmark directories under `/var/tmp/fdb-a13.ubwr0k`,
including the `verified2/run-*` log archives cited above; the dev build
directory; the repository's `target/`; and the loose `/var/tmp/fdb-a13-*.log`
files. The measurements and failure traces quoted in this file are the
remaining record.

Remaining risk: other plain `read_batch_retained` admissions exist outside the
two pipeline-source reads, at the join, top-k and window run reads. They run
where the operator owns the state that would be relieved, or in single-worker
probe phases. No gate failed on them, and they were not audited for this
interleaving.
