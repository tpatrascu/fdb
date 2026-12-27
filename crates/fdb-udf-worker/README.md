# Native scalar worker

The library drives one single-threaded worker for one export. Only the
executable parses or maps the submitted ELF image. This package has no
database, query or SQL dependency. Pooling, memory reservations and
separation by principal belong to the caller. Never share a worker or its
mappings across principals. A function can remember everything it sees.

## Installation

Build `cargo build --locked --release --bin fdb-udf-worker`. Install that
version beside the host executable in a trusted directory. The default
`Launcher` uses that absolute sibling path. An explicit absolute path
can be supplied by a trusted host. The thread performing the spawn must
live as long as the worker. Let the launcher reap its own children.

Execution requires Linux x86-64, a libc with
`posix_spawn_file_actions_addclosefrom_np` and the kernel protections
in [NU-2](../../specs/native_udfs.md). Unsupported targets expose a stub
returning `UdfUnavailable`. A missing executable, failed confinement,
invalid file and missing export have distinct errors. There is no
fallback that executes a function in the host.

Use the [author build instructions](../fdb-udf/README.md). The worker
accepts self-contained ELF64 shared objects up to 4 MiB with section
headers, a dynamic symbol table, defined global function exports and
only relative relocations. Name the exact export (up to 255 bytes).
Validation checks the image and export. The caller must supply the
matching signature and CPU baseline.

## One channel

- `Worker::validate` starts a disposable process without running any
  author code. `Worker::start` also invokes the optional `fdb_udf_init`
  once after confinement. The default two-second startup deadline covers
  the handshake. A custom launcher must return promptly.
- `Config` selects the output kind and variable byte capacity per part.
  The default 16 MiB function region includes the page-rounded image
  and remaining scratch space. `MAPPING_BYTES` covers both shared rings.
  Allow separately for the sealed file and owned input and output buffers.
- `Worker::call` takes a dense row count, typed inputs, a last-use hint
  and a cancellation callback. Fixed buffers are little-endian. TEXT
  and BYTES supply one more u32 offset than rows, from zero to the byte
  length. Pack away NULL and inactive input rows first. Retain the
  mapping to original rows for results and zero-based `Failed` indices.
- The host publishes up to four parts, each with a 100 ms default deadline,
  at most 512 rows and 4 MiB of variable input. It returns an owned
  `Output` only after all parts succeed. Any in-flight failure retires
  the worker. Calls are never replayed to grow a buffer.
- `pre_wake` is optional and runs no author function. Set last use on
  the final call of a burst to skip the next worker poll. Polling uses
  a calibrated finite instruction count. Elapsed time can exceed the
  target under scheduling delays. Set `poll` to zero for immediate sleep.

See the [real channel tests](tests/channel.rs) for C and Rust examples
and [wire layout](src/wire.rs) for ownership and ordering. The
[results](../../plans/native_udfs_results.md) describe the checks to date
and remaining isolation work.
