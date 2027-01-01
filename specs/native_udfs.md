# Specification for user-defined functions in machine code

**Status** — Based on `77c7afb`. The author interface and single worker are implemented.
See the [implementation plan](../plans/native_udfs_plan.md) for database integration and
[appendix A](#appendix-a-measurements) for the earlier prototypes.

**Scope** — Scalar functions, stored in the database, called from SQL and allowed in materialized views.
The goals are **security, low latency and low power usage**. Vectorized execution is required.

## 1. Summary

- **Native functions are optional and off by default.** The host opts in through
  `DbConfig.udf.enabled`. A database without function definitions starts no UDF machinery.
- **Functions are ordinary machine code**, for example from Rust. There is no VM and no interpreter.
- **They run in a worker**, a separate process that may not make a single useful system call. The database
  process never runs or parses their code.
- **Database and worker share memory. Whoever waits polls it for at most 10 µs, then sleeps.** While calls
  follow each other, a round trip takes 0.2 µs, as fast as with constant polling. Without calls, no CPU time
  is used at all.
- **The only interface is a batch**: columns in, a column out. In large batches, a simple function costs
  about 1.6 ns per row, including all copies, and the compiler can use vector instructions.
- **All materialized views support functions**, in every operator of their DBSP circuits. They trust the
  author: machine code cannot be checked for purity, so the host promises it with `IMMUTABLE`.
- **A small channel of its own**, instead of the IPC of FRT or `io_uring`. Both were measured, and are 4 to
  170 times slower for this purpose ([section 5](#5-the-channel)).

## 2. Decisions

| # | Question | Decision |
| --- | --- | --- |
| D1 | What counts? | Security, latency and power usage. Vectorized execution is required. |
| D2 | Where do functions run? | As machine code in a locked process of their own, without a VM ([section 3](#3-the-worker)) |
| D3 | How do the processes wait? | They poll for up to 10 µs, then sleep (NU-5) |
| D4 | Interface? | Batches only. One row is a batch of one ([section 4](#4-the-batch-interface)). |
| D5 | What carries the calls? | A shared-memory channel of `fdb`, not the IPC of FRT and not `io_uring` ([section 5](#5-the-channel)) |
| D6 | Which types? | All of fixed width, text and bytes. No lists in V1. |
| D7 | How many workers? | By default, half of the cores at the same time (NU-6) |
| D8 | Who creates functions? | Only the host. Users need the right `EXECUTE` (NU-14, NU-16). |
| D9 | Which views? | All kinds, only with functions declared `IMMUTABLE` (NU-19, NU-24) |
| D10 | A function fails in a stored `REFRESH SYNC` view? | The commit fails, after one more try if the worker crashed or took too long (NU-25) |
| D11 | A function fails while the database opens? | The database opens, and the view is unreadable (NU-27) |
| D12 | `LocalView`? | Supported if the host provides the functions (NU-23) |
| D13 | FRT? | `fdb` only prepares for it, with a replaceable way to start workers (NU-13). FRT stays unchanged until this part works. |
| D14 | When are native functions available? | The host enables them per open through `DbConfig`. Only databases with definitions can start UDF machinery (NU-28). |

### 2.1 Threat model

The host is trusted, as in [UP-D2](users_permissions.md#1-decisions). The author of a function is trusted
**only to keep the promise `IMMUTABLE`**. Otherwise the code counts as hostile, because it can contain
mistakes that a user exploits with the right arguments. It must not

1. read or change anything except its arguments and its results,
2. pass the arguments of one user to another,
3. stop the database, or occupy it for longer than the time limit.

It can return wrong values, or fail.

## 3. The worker

**NU-28. Optional per database.** The host sets `udf.enabled` on the
[`DbConfig`](../src/db/mod.rs) passed to `Database::open`. The default is `false`.
The setting lasts for that open. SQL and stored definitions cannot enable it.

```rust
let mut config = DbConfig::default();
config.udf.enabled = true;
let db = Database::open(dir, config)?;
```

| Setting and catalog state | Behavior |
| --- | --- |
| Disabled, with or without definitions | No UDF runtime. Refuse creation and authorized calls with `UdfUnavailable`. Preserve definitions, rights and dependencies. Allow metadata inspection and host drop under the usual rules. |
| Enabled, no definitions | No UDF runtime. An absent catalog, an empty table and a table with only the next-ID row all count as empty. |
| Enabled, definitions present | Reading metadata alone starts nothing. Start execution machinery on demand for an authorized call, pre-wake or recovery step that needs a committed function. |

With no runtime, do not locate or probe the executable, start processes or threads,
construct a pool, schedule timers, poll, map channels or reserve function memory.
Opening and work unrelated to UDFs require no installed worker. A first
definition follows NU-14. On dropping the last definition, prevent new leases,
finish or cancel outstanding work, reap workers, join UDF threads and release all
runtime resources before returning. Do not wait for the idle timeout. Stale plans
cannot restart the runtime. These rules apply to database workers. NU-23 still
allows an independent provider for local queries.

**NU-1. A program of its own.** `fdb-udf-worker` is a small program next to the host. A worker serves one
function file for **one set of rights**, that is one user or the host. A function can remember arguments, and
in the prototype one did, so a worker is never handed to somebody else.

**NU-2. Starting.** The host uses `posix_spawn`, never `fork`: with 1 GiB of memory in use, `fork` alone
took 15 ms and `posix_spawn` 0.14 ms. The worker gets an empty environment and three handles in the
places of standard input, output and error: arguments, results and code. It then restricts itself in this
order:

| Step | Effect |
| --- | --- |
| Map the three memories, close all handles | Arguments can only be read. The kernel enforces it with seals (`F_SEAL_FUTURE_WRITE`). |
| `PR_SET_PDEATHSIG`, no core dumps, `PR_SET_DUMPABLE` off | It ends with the thread that started it, and leaves nothing behind. |
| `PR_SET_TSC` | Reading the clock of the CPU ends the worker. That makes attacks through timing harder. |
| `PR_SET_SPECULATION_CTRL`, both kinds | Limits speculative execution |
| First filter (`seccomp`) | Only managing its own memory is still allowed. **Now it reads the file.** |
| Second filter | **Only `futex` is still allowed. Now foreign code runs for the first time.** |

The spawning thread must outlive the workers it starts because `PR_SET_PDEATHSIG` belongs to it.

**NU-3. The file** is a shared library (ELF) for Linux on x86-64, at most 4 MiB, that needs nothing else. The
worker loads it itself, without the loader of the system. It accepts only segments, relocations relative to the start of the
file and exported names. It refuses other libraries, missing symbols, memory that is both writable and
executable, thread variables and code that runs on loading. `CREATE FUNCTION` lets a worker load the file
once, so errors appear there.

**NU-4. Memory** is reserved at the start, by default 16 MiB for the function, since the worker cannot ask for
more later. It is charged to the `MemoryManager`, together with the shared memory.

**NU-5. Waiting.** Both sides follow the same rule: **poll for at most 10 µs** (`UdfConfig::poll`), using the
`PAUSE` instruction, **then sleep with `futex`**. Sleeping and waking costs about as much CPU time as this
polling. So waiting never costs much more than twice the best possible choice, whenever the next call comes.

- **If the host knows that nothing follows, it says so** in the header of the part, for the last batch of a
  statement or of a view in a commit. The worker then sleeps at once.
- **Waking early.** Waking takes 8 to 30 µs. A statement wakes the workers it needs before it reads the first
  row, and a transaction with its first write, or at the latest before it computes its views. So this time mostly
  overlaps with other work.
- `poll = 0` never polls. This saves some more CPU time if calls are rare, and costs 8 to 10 µs per batch.
- After a minute without a call, the worker is ended. A new start took 3.4 ms.

**NU-6. How many.** `UdfConfig::workers` limits all workers that run at the same time. The default is half
of the cores, at least one. Each thread of a parallel query borrows a worker for one batch. If none is free, it
uses a new one within the limit, or else waits. A thread never holds one worker while it waits for another, so
they cannot block each other.

### 3.1 Power usage

This computer offers no measurement of energy, so CPU time of both processes together stands for it. All
variants use the same security measures:

| How to wait | One row, calls follow each other | 4,096 rows | CPU time for 4,096 rows | One call per millisecond uses |
| --- | --- | --- | --- | --- |
| Always poll | 0.2 µs | 6.1–6.8 µs | 14–16 µs | **100% of a core** |
| **Poll for 10 µs, then sleep** | **0.2 µs** | **6.1–6.5 µs** | 13–14 µs | **3 to 5%** |
| Always sleep | 8–10 µs | 15–16 µs | 16–17 µs | 2 to 3% |
| Always sleep, both on the same core | 8–9 µs | 13–15 µs | 13–17 µs | 2 to 3% |

The loop of this test without any call used 0.5 to 0.7%.

- **For queries over many rows, power usage and latency agree.** The CPU time goes into computing and
  copying, and sleeping more often only adds to it.
- **Rare calls** are the only case in which sleeping at once is better. That is what the notice in NU-5 is for.
- **Sharing a core brings no advantage.** Without protection it would: a round trip took 2.4 µs. But hostile
  code and the database would then share the branch prediction of the CPU. `PR_SET_SPECULATION_CTRL` makes
  the kernel clear it on every switch, and the advantage is gone. The kernel may choose the cores freely.
- **Vector instructions save power too**, because the same work needs less CPU time: 15 instead of 70 ns per
  row for the hash in [section 4.2](#42-for-the-vectorized-execution).

## 4. The batch interface

### 4.1 For authors

```rust
#![no_std]

// A function for one row. The macro writes the loop, and the compiler can turn it into vector instructions.
fdb_udf::scalar!(gross(net: i64, percent: i64) -> i64 {
    net.wrapping_add(net.wrapping_mul(percent) / 100)
});

// Or the whole batch, for authors who arrange the loop themselves.
fdb_udf::batch!(scale(values: &[f64], factor: &[f64], out: &mut [f64]) -> Result<(), Failed> { /* ... */ });
```

`fdb-udf` is a small crate without dependencies. It contains the two macros, the start of the file, an
allocator for the reserved memory that is reset for each batch, and `memcpy` and its relatives. The
documentation names the options for the compiler. The prototype used
`--crate-type cdylib -C panic=abort -C target-cpu=... -C link-args="-nostdlib -Wl,-Bsymbolic"`.
Other languages can use the C interface:

```c
struct fdb_batch {
    size_t         rows;
    const void    *args[8];     // one per column, for text two: offsets (uint32_t, rows + 1) and bytes
    void          *out;         // values, or for text the offsets
    uint8_t       *nulls;       // set byte k to 1 if result k is NULL
    uint8_t       *out_bytes;   // text only
    size_t         capacity;    // of out_bytes
};
int64_t name(const struct fdb_batch *batch);   // -1, or the number of the row that failed
```

| SQL | In the batch |
| --- | --- |
| `BOOL` | One byte, 0 or 1 |
| `INT`, `BIGINT`, `UINT64`, `TIMESTAMP` | `i32`, `i64`, `u64`, `i64` |
| `REAL`, `DOUBLE` | `f32`, `f64` |
| `TEXT`, `BYTES` | Offsets and bytes |

At most 8 entries in `args`.

### 4.2 For the vectorized execution

**NU-7. The host packs the rows while it copies them.** Copying is necessary anyway, and leaving out rows in
the same step costs little. So a function gets only the rows that need it: those chosen by `CASE`, `AND`,
`OR` or `COALESCE`, and without a NULL in any argument, for which the result is NULL. This has three
advantages:

- Loops have no special cases, so vector instructions apply.
- A function never sees a value that a filter removed, or that lies behind a NULL.
- Few chosen rows are cheap: 413 of 4,096 rows took 2 to 3 µs instead of 6 to 9 µs.

If all rows are chosen, the host copies whole columns, which is about 1.5 times faster than packing them.

**NU-8. Parts of 512 rows, up to four on the way.** While the worker computes one part, the host writes the
next and collects the one before. For 4,096 rows this lowered the time from 2.1–2.5 to 1.5–1.8 ns per row.
The results always come in order.

**NU-9. One row is a batch of one,** for point lookups, `VALUES` and the evaluator for single rows. Header and up
to 48 bytes of data share a cache line, so one row travels in one step each way.

**How much the vector instructions bring** depends on the function. `net * percent / 100` with integers
stays a normal loop. A hash with 100 rounds became 4.5 times faster, from 69–74 to 15–16 ns per row, when the
author exchanged the two loops with `batch!`.

**NU-10. The CPU.** The author chooses the oldest CPU at compile time. If the computer lacks an instruction,
the worker ends with `UdfFailed`. A file can also contain several variants and ask the CPU at run time.

## 5. The channel

**NU-11. Two shared memories**, one that only the host writes, one for the results. Each has four places for
parts of a batch, and each place starts with a header line. The host fills a place and then writes its
number. The worker polls the next number, computes and writes the same number to the results. In this way no
call needs the kernel.

**NU-12. The host trusts nothing it reads.** The worker can change the results at any time, also while the
host reads them. So the host

- reads through atomic operations, never through a normal reference to this memory. This cost nothing
  measurable compared with `memcpy`.
- reads each value once and checks the copy: a `BOOL` is 0 or 1, offsets increase and stay within the memory,
  text is valid UTF-8. `NaN` always gets the same bits.
- takes row counts and positions from its own notes.
- looks at the clock only if an answer takes long. It then also looks at the flag of
  [`stop.rs`](../crates/fdb-query/src/exec/stop.rs), so a statement can be cancelled.

### 5.1 Compared with the IPC of FRT and `io_uring`

A round trip with 16 bytes, median of two runs each, between two cores:

Here, polling means without a limit of 10 µs, to compare the transports alone:

| Transport | Time | Cores that are busy while polling |
| --- | --- | --- |
| **Shared memory, polling** | **0.15 µs** | 1 for the worker |
| `io_uring`, message between two rings, polling | 0.6 to 0.8 µs | 1 |
| The same, a kernel thread submits | 0.8 to 0.9 µs | 3 |
| Bare socket of `frt-ipc`, polling | 2.6 to 3.0 µs | 1 |
| `io_uring`, socket, a kernel thread submits | 3.4 to 4.3 µs | 3 |
| Shared memory, sleeping with `futex` | 8 to 12 µs | 0 |
| `io_uring`, socket, one system call per step | 10 to 14 µs | 0 |
| **Channel of `frt-ipc`, as apps use it** | **18 to 25 µs** | 0 |

**The IPC of FRT is not worth it for calls.** It is made for another purpose: many partners, typed messages,
sleeping when idle. Its [specification](../../frt/specs/frt_ipc.md) deliberately excludes polling to
save energy. NU-5 respects the reason for this rule, though not its wording. Its regions are closer to what is needed, but packing two columns through them took 0.7 to 0.8 µs
for a single row, which alone is five times a whole round trip here. For 4,096 rows it was about 2 µs, close to
a plain copy. There is also a practical obstacle: FRT depends on `fdb`, so `fdb` cannot depend on `frt-ipc`
without a cycle between the repositories.

What `fdb` adopts from it: sealed memory, atomic reads of memory that others can change, buffers at
multiples of 64 bytes, and no values behind a NULL in shared memory.

**`io_uring` does not reduce the latency.** It saves system calls, and polling shared memory has none. All its
variants add the kernel as a third party. One use was conceivable: waking a sleeping worker kept the host busy
for 0.1 instead of 2 to 3 µs. But the answer came no earlier, and a kernel thread needs one more core for it.
It would also mean allowing `io_uring` in the host, which the sandbox of the FRT store refuses.

### 5.2 Together with FRT

**NU-13.** The host can replace the way workers are started:

```rust
pub trait WorkerLauncher: Send + Sync {
    /// Starts `fdb-udf-worker` with these handles. The default uses `posix_spawn`.
    fn launch(&self, handles: WorkerHandles) -> Result<Box<dyn WorkerProcess>>;
}
```

The FRT store may not start programs. There, the broker would do it: the store sends it the three handles
**through the IPC of FRT**, which is made for that, and the broker starts the worker in its own sandbox
with namespaces and a limit on memory. After that, store and worker talk only through the shared memory.

FRT needs three additions for this: a profile for the worker, a call in the interface of the broker, and an
exception from its rule against polling, limited to 10 µs as in NU-5. This specification does not change anything there.

## 6. SQL and Rust

```text
CREATE FUNCTION name(parameter type [, ...]) RETURNS type
    LANGUAGE native [IMMUTABLE] AS 'file in hexadecimal' [, 'exported name']
DROP FUNCTION [IF EXISTS] name
SHOW FUNCTIONS
GRANT EXECUTE ON FUNCTION name TO user
REVOKE EXECUTE ON FUNCTION name FROM user
```

```rust
impl Database {
    /// The same as CREATE FUNCTION, with the file as bytes, and with limits for time and memory.
    pub fn create_function(&self, function: &FunctionSpec, file: &[u8]) -> Result<()>;
}
```

The parser that `fdb` uses, `sqlparser` 0.64, accepts all of these statements.

- **NU-14. Creating** needs an unrestricted session, NU-28 enabled and no explicit transaction.
  Its `StatementKind` is `Admin`. For both SQL and Rust, check the request and stage the
  definition privately in the database's catalog transaction before starting a disposable
  validator. Only that validator may use the staged definition. Reap it before publishing
  the definition. Failure rolls back the definition. Creating the first function therefore
  needs no execution pool or background thread.
- **NU-15. Names.** Functions have a namespace of their own. Names of built-in functions are refused. There is
  no overloading and no `OR REPLACE`. IDs are never used again, so nothing that refers to a function
  silently gets other code. `DROP FUNCTION` fails while a view uses the function.
- **NU-16. Rights.** Without `EXECUTE`, a function does not exist for a user. A view calls functions with the
  rights of its creator, and the right counts for the hash of
  [UP-21](users_permissions.md#8-changing-rights).
- **NU-17. Optimizer.** A function can fail, so it is **never infallible**: no condition with a function
  moves into a boundary ([UP-10](users_permissions.md#5-reading)), and a function never sees a row that its
  caller cannot read. It is not pushed into a scan and never runs while a page latch is held. Cheaper
  conditions run first. Without `IMMUTABLE`, calls are also neither merged nor moved.
- **NU-18. Not allowed** in conditions of `GRANT`, which must not fail, in triggers, in `DEFAULT`
  and in predicates of subscriptions.

## 7. Materialized views

### 7.1 Where functions can be used

**NU-19. In all kinds of views**, durable and `IN MEMORY`, `REFRESH SYNC` and `ASYNC`, with `contents = none`, and
in views over views:

```sql
CREATE MATERIALIZED VIEW revenue AS
    SELECT region(address) AS region, SUM(gross(price, percent)) AS total
    FROM orders WHERE is_valid(code) GROUP BY region(address);
```

**NU-20. In every operator of a DBSP circuit that evaluates expressions.** A circuit computes only the changes of
a commit, as rows with weights. A function sees the rows, never the weights:

| Operator | A function can be in | Calls per commit |
| --- | --- | --- |
| Filter, projection | The condition, the columns | For each changed row. These operators keep no state, so nothing else has to change. |
| Join | Keys, other conditions | Keys for each changed row, conditions for each pair that a change creates or removes |
| `GROUP BY` | Groups, arguments, `FILTER` | For each changed row, not for the rest of the group |
| `DISTINCT`, `ORDER BY ... LIMIT`, window functions | Columns and sort keys | For each changed row |
| Recursion | Each step | For the new rows of each round |

**Not possible:** as a time column for event time, which must be a column of the table. A condition with a function
also does not count as `column = constant`, so every commit to the table computes
[such a view](../docs/SQL.md#many-views-on-one-table).

**NU-21. The changes of a commit are one batch.** The operators already evaluate expressions through `VecExpr`
for whole batches, so they use the interface of section 4 without a detour. For an `UPDATE`, the old and
the new row are in the same batch. Two places need care:

- The projection first computes a single row to estimate the memory it needs. For a function with a result of
  fixed width, this is unnecessary and is left out.
- Commits on the fast path compute their views at the same time. Each thread borrows its own worker.

**NU-22. What a commit pays.** The first call wakes the worker, 8 to 30 µs, and further operators in the same
commit cost 0.2 µs plus their rows. Creating a view and replaying many changes work with full batches.

**NU-23. A `LocalView`** of `fdb-query` computes the same circuits without a database, for example in an FRT app. It
cannot start workers itself. `LocalQuery::new` therefore gets an optional source of functions from its host,
the same trait that `fdb` implements. Without one, functions are unknown there.

### 7.2 Trust

**NU-24. `IMMUTABLE` is a promise of the author**: the same arguments always give the same result, whatever was
computed before. Without it, a view is refused with `ViewNotIncremental`, like one with `random()`.

`fdb` cannot check the promise. **If it is broken, the view becomes wrong**: when a row is deleted, the circuit
computes its value again and removes that one, so an old value can remain and another one is missing. `fdb`
does not reliably notice. The remedy is to drop the view and create it again. The most likely mistakes are
state from an earlier batch, uninitialized memory, and `f64` results that differ between CPUs because a file
contains several variants.

### 7.3 Failures

**NU-25. If a function fails** for a row, the same happens as with a division by zero today: a stored
`REFRESH SYNC` view makes the commit fail, an in-memory view is evicted, and the thread of a `REFRESH ASYNC`
view stops. **A worker that crashes or exceeds its time** can be a coincidence, so the batch is repeated once
in a new worker. Only the second failure counts.

This means that a function in a stored `REFRESH SYNC` view can block writing to its tables, until the host
drops the view.

**NU-26. Time limits.** [`limit_step_ms`](../docs/SQL.md#limit-the-time-of-a-view) measures the CPU time of the
committing thread, which stands still while a worker computes. So the time waiting for workers is added.
Otherwise a slow function would escape the limit.

**NU-27. Opening the database.** Stored views are brought up to date while it opens, and an error there makes
opening fail today. A function must not have this power. If it fails during this step, or no worker can be
started, the database opens anyway, and the view and those above it are unreadable. Commits to its tables
fail with an error that names the view, until the host drops it.

When the host disables UDFs, use stored dependencies to make affected views and their
dependents unavailable for that open without attempting execution. Apply the same write
restrictions to affected stored views. Unrelated work continues. Disabling alone must
never persist a recovery failure. On a later enabled open, resume normal recovery while
honoring any previously recorded failures.

## 8. Limits and errors

| Limit | Default | If reached |
| --- | --- | --- |
| Time for one part of up to 512 rows | 100 ms, `FunctionSpec` can change it | The worker is ended, `UdfFailed` |
| Memory of a function | 16 MiB, `FunctionSpec` can change it | The function decides, usually by failing |
| Workers at the same time | Half of the cores | Calls wait |
| Polling | 10 µs, for host and worker | They sleep |
| Crashes in a row | 3 | From then on at most one start per second |

| Error | Meaning |
| --- | --- |
| `UdfFailed { function, reason }` | The function reported a row, crashed, took too long or returned invalid data |
| `InvalidFunction { function, reason }` | The file was refused |
| `UdfUnavailable { reason }` | Native functions are disabled, no worker could be started, or the platform is unsupported |

Reasons are fixed texts and numbers. Nothing from a worker appears in an error. `DatabaseStats` counts
calls, rows, starts, crashes and the time spent waiting for a free worker.

## 9. Implementation notes

| Change | Place |
| --- | --- |
| Per-open opt-in (NU-28) | `DbConfig.udf: UdfConfig` in [src/db/mod.rs](../src/db/mod.rs), with `enabled: bool` defaulting to `false` |
| Program for the worker, with loader and restrictions. Channel and pool of workers. | New crate `crates/fdb-udf-worker`, program and library |
| Macros and allocator for authors, `no_std` | New crate `crates/fdb-udf` |
| Storing and looking up functions | New `src/udf/`, entry in `tests/layer_tests.rs` |
| The trait through which expressions call a function with a batch and the chosen rows | `crates/fdb-query/src/exec/udf.rs`, so that `fdb-query` gets no new dependency |
| Finding a function by name | New method of `RelationCatalog` in `crates/fdb-query/src/sql/binder/catalog.rs`, without a default, as with `read_access` |
| Expressions | A new variant in `HirExpr`, `MirExpr`, `BoundExpr` and `VecExpr` that holds an `Arc` to the function. Not a new `ScalarFunc`, which is `Copy`. |
| State of views | The ID of the function in the fingerprint of `dbsp/circuit/checkpoint.rs` |
| `IMMUTABLE` (NU-24) | `is_non_deterministic` in `crates/fdb-query/src/sql/`, which `dbsp/circuit/validate.rs` asks |
| Projection without the first single row (NU-21) | `crates/fdb-query/src/dbsp/circuit/linear.rs` |
| Functions in a `LocalView` (NU-23) | `crates/fdb-query/src/local.rs` |
| Time limits (NU-26) | `src/dbsp/step.rs` |
| Opening with a failing function (NU-27) | `src/db/view_recovery.rs`, which passes such errors on today |
| Statements and rights | `src/sql/statement/`, `src/rights/` |

Functions are rows of a hidden system table with the ID `TEMP_ID_BIT - 3`, next to `POSITIONS` and `RIGHTS`.
Every `unsafe` block of the channel names the rule of NU-12 that it relies on. Update the documents in `docs/`,
`AGENTS.md`, which speaks of two crates, and the line on functions in [graph_reqs.md](graph_reqs.md).

## 10. Delivery and acceptance tests

Test NU-28 with both settings and both empty and populated catalogs. Verify zero
UDF runtime resources when disabled or empty, including after failed first creation,
last drop and reopen. Check that a later opt-in can use preserved definitions.

| Milestone | Required observations |
| --- | --- |
| **M1. Worker and channel** (§3–5) | Hostile functions try every system call, write to arguments and code, read the clock, never return, overflow the stack, and change results while the host reads them. Each time only the call fails, and the host reads nothing outside its memory. Damaged files never crash more than a worker. No worker is left after the host is killed. |
| **M2. Queries** (§4, 6) | All types with extreme values, NULL, `NaN` and empty text, with 1 to 4,096 rows and every pattern of chosen rows, equal to a built-in expression. With one and several threads, with fewer workers than threads, and with cancelling at every point. |
| **M3. Rights** (NU-1, 16, 17) | The comparison of two databases of [users and permissions](users_permissions.md#12-delivery-and-acceptance-tests), extended by a function that fails for one value. A function that returns its previous argument never returns one of another user. |
| **M4. Views** (§7) | For every operator of NU-20 and every kind of view: after random inserts, updates and deletes, the view equals the query, also after a crash and a reopen, with several commits at once, and in a `LocalView`. A function that fails, hangs or is missing never prevents opening. A slow one does not escape `limit_step_ms`. |
| **M5. Latency and power** | On the computer of appendix A, inside `fdb`: at most 0.3 µs for one row while calls follow each other, at most 3 ns per row for `price` with 4,096 rows. A commit of one row to a table with one such view takes at most 50 µs longer. One call per millisecond uses at most 5% of a core. **Without calls, workers use no CPU time and never wake up.** Queries and commits without functions do not become slower. |

All milestones pass the checks of [AGENTS.md](../AGENTS.md), on a local file system.

## 11. Known risks

- **The kernel and the CPU are the only boundary.** The worker cannot make system calls except `futex`, but
  its memory accesses and errors still reach the kernel. Attacks through side effects of the CPU, such as
  Spectre, are made harder by NU-2 but were not tested. If this matters more than latency, a VM inside the
  worker adds a second boundary ([appendix B](#appendix-b-alternatives)).
- **`futex` is allowed**, because saving power requires sleeping. It is the only addition to a worker without any
  system call, which also worked in a prototype. The filter could allow just its two operations, waiting and
  waking.
- **Workers.** Several functions, users and threads multiply their number. Beyond the limit, calls wait. If all
  cores are busy, waking takes longer: the slowest 1% of calls took 1 to 4 ms.
- **A function can encode its arguments in its result.** Whoever sees the result sees what the function makes
  of them.
- **Only Linux on x86-64.** On other systems, `CREATE FUNCTION` fails with `UdfUnavailable`.

**Not in V1:** lists, aggregates, table functions, arguments that stay constant for a batch without being
copied for each row, and results that `fdb` uses in shared memory without a copy. The last one would need a way to
take write access away from the worker for each batch.

## Appendix A: measurements

Measured on 2026-12-27 on an i7-1165G7 with Linux 7.0, in a virtual machine (KVM, 7 cores), release build,
host and worker on fixed cores. Ranges show two runs. The functions are written in Rust and loaded as in
NU-3. Results were compared with the same code in the host for 1 to 4,096 rows, and for text with the
standard library.

**Nanoseconds per row, by rows per call:**

| Function | | 1 | 8 | 64 | 512 | 4,096 |
| --- | --- | --- | --- | --- | --- | --- |
| `price`: `net + net * percent / 100`, `BIGINT` | In the host, unprotected | 4–5 | 1.3 | 0.8–1.2 | 0.8–0.9 | 0.9 |
| | Worker, all rows in one part | 131–177 | 22–24 | 6–7 | 3.2–3.3 | 2.1–2.3 |
| | **Worker, parts of 512** | | | | 3.2–3.5 | **1.6** |
| `fprice`: the same with `DOUBLE` | In the host, unprotected | 3–4 | 0.6–0.7 | 0.5–0.6 | 0.5 | 0.5–0.6 |
| | Worker, all rows in one part | 170–172 | 30–31 | 8 | 3.4–3.9 | 2.1–2.5 |
| | **Worker, parts of 512** | | | | 3.6–4.3 | **1.5–1.8** |
| Hash with 100 rounds | Worker, one row after the other | 245–253 | 95–98 | 74–76 | 70–74 | 69–74 |
| | **Worker, 32 rows at once** | 233–303 | 117–127 | 20–27 | 16–19 | **15–16** |
| `upper`, 37 bytes of text per row | In the host, unprotected | 10 | 2.5 | 0.7–1.0 | 0.6–1.0 | 0.9–1.1 |
| | Worker, parts of 512 | 204–286 | 54–65 | 24–25 | 20–21 | 13–14 |

With parts of 1,024 rows the times were the same as with 512. With 256 they were longer.

**Choosing rows**, `fprice`, for the whole batch of 4,096:

| Rows chosen | Packed | All rows computed |
| --- | --- | --- |
| 4,096 | 10–14 µs | 6–9 µs |
| 2,047 | 5–8 µs | 6–9 µs |
| 413 | 2–3 µs | 6–9 µs |
| 43 | 0.4–0.6 µs | 6–8 µs |

**Other observations:**

- Limiting speculation changed a call with one row from 118–123 to 125–154 ns, and nothing for 4,096 rows.
- Two and three pairs of host and worker at once computed about two and three times as many rows or more.
- After a pause of 1 ms, a call to an active worker took 0.2 µs, and to a sleeping one 11 to 30 µs. With seven
  other threads computing all the time, the slowest 1% of calls took 6 ms.
- Until a worker was ready: 3.4 ms. With 1 GiB of memory in the host and `fork`, 36 ms.
- Functions that wrote to their arguments or their code, made a system call, read the clock, used an
  invalid pointer or caused a panic: the worker ended each time. An endless loop: the host gave up after
  100 ms. 20,000 randomly damaged files: refused or loaded, without a crash of the loader.

**Ways of waiting** (section 3.1), `fprice`, all with limited speculation except the last row, microseconds per
batch. "CPU" is the CPU time of both processes per batch. The pauses of 10 µs are 250 rounds with `PAUSE`:

| | 1 row, CPU | 64 rows, CPU | 512 rows, CPU | 4,096 rows, CPU |
| --- | --- | --- | --- | --- |
| Always poll | 0.2, 0.5 | 0.5, 1.1–1.3 | 1.7–1.8, 3.7–4.3 | 6.1–6.8, 14–16 |
| Poll for 10 µs | 0.2, 0.5 | 0.5, 1.1 | 1.7, 3.6–3.7 | 6.1–6.5, 13–14 |
| Always sleep, different cores | 7.8–9.9, 8.5–9.8 | 8.0–9.8, 8.3–10 | 9.1–9.2, 9.5–9.8 | 15–16, 16–17 |
| Always sleep, same core | 8.1–8.7, 8.6–9.2 | 8.1–8.4, 8.7–8.9 | 8.6–9.2, 9.1–10 | 13–15, 13–17 |
| The same without limited speculation | 2.4–2.5, 2.6–2.7 | 2.5–2.7, 2.8–2.9 | 3.1–3.2, 3.4 | 7.0–7.6, 7.2–8.3 |

One call after each millisecond of sleep, medians: always polling 0.6 to 0.7 µs for one row, polling for 10 µs 11
to 13 µs, always sleeping 10 to 17 µs. The slowest 1% took 0.03 to 0.33 ms with every variant that sleeps.

**Transports** (section 5.1) were measured between two threads instead of two processes, all in one program.

**Not tried:** anything inside `fdb` and thus any view, real energy, the notice of NU-5 that nothing follows, the macros of section 4.1, starting a worker with `posix_spawn` and its three
handles (the prototype used `fork`), results with NULL, waking workers in advance, several functions in one
query, cores reserved for workers, a second CPU model, and starting through FRT. The limits of section 8 and
the targets of M5 are estimates.

## Appendix B: alternatives

Measured earlier on the same computer:

| | One simple call | 100 loop rounds | 4,096 rows, per row | Purity enforced | Boundaries |
| --- | --- | --- | --- | --- | --- |
| **Machine code in a worker, this design** | **0.10 to 0.20 µs** | **0.19 to 0.25 µs** | **1.6 ns** | No | Kernel and CPU |
| Wasmtime in a polling worker | 0.10 to 0.18 µs | 0.28 µs | 6 to 7 ns | Yes, by refusing instructions that write memory | Wasmtime, then kernel and CPU |
| `tinywasm` in the host, an interpreter in safe Rust | 0.09 to 0.13 µs | 1.8 to 2.2 µs | 54 to 67 ns | Yes, in the same way | The Rust compiler |
| Machine code in a worker that sleeps | 2.4 to 8 µs | | | No | Kernel and CPU |

For a single simple call, all but the last are equally fast. Machine code wins with longer functions and with
batches.

**For power usage**, the interpreter would be the best choice if functions are only ever called for single rows
with pauses in between: it needs no second process to be woken. For batches it is the worst, with about 20
times as much CPU time per row. It decodes and carries out each instruction of the function separately, for every
row. WebAssembly has vector instructions of 128 bits, which `tinywasm` can carry out as well, but they were not
measured. They would handle two `BIGINT` or `DOUBLE` values per instruction, so they could not close this gap.
