# FRT improvements 8

Work starts from `9b9ef3e`. FI-50 (P7) is excluded. FRT integration follows the merge to main.

## P0. Baseline

Release binaries, seven processors, local ext4 under /var/tmp. The workspace itself is on NFS.
The guard estimates 9,765 MiB for ten million rows, more than half of all physical RAM here.
Use four million as the larger case for both comparisons. Measurements use a frozen copy of
the P0 sources. The log breakdown counts encoded records at append time across rotations,
excluding checkpoint replacement frames. The peak log size with log=N is sampled every 5 ms
between checkpoints. Disk latency is for 200 small writes followed individually by fdatasync.

## P1. LIMIT prefixes

P0 is `e3da12f`. The prefix collector copies selected values into a charged ordered map, so
one surviving row cannot pin an input batch. Each exact attempt shares the same cache for its
view under the fallback lock. A storage snapshot registered by the transaction manager pins
the latest committed state. Index probes can abandon a partial result and restart the collector.
Output repair also expires an exhausted epoch. V1 manifests add a partial flag per slot.

The 1,500-change model, the manifest tests, failed commit, 3,000 deletions during creation
and reopen after each injected checkpoint failure with a child view passed.

## P2. Query execution and early refills

P1 is `2d89378`. A snapshot-backed table source shares the PAX morsel scan with queries.
The current planner picks the access path. A plan choosing an index uses the indexed seed
reader, which handles a concurrent index drop. Missing order, incompatible types and a tie
across the last pair also use the seed reader. The detached read remembers up to 1 MiB
of changes and drops its result when a synchronous refill overtakes it.

The model and nullable float test passed. A concurrent insert and checkpoint during the
detached scan, an aborted commit, creation replay and recovery replay passed. The native
function test selected by the broad filter passed after building fdb-udf-worker.

## P3. Checkpoints during index builds

P2 is `24d26c0`. Catalog images now include unpublished roots. The work queue can be
empty while the active cleaner still owns the tree. Leaves can be reused after each
synced batch. Only pending index reclamation tolerates leaves with another owner.
A logged split that could not be installed still prevents rotation.

All 17 existing build tests, 43 recovery and nine torn-page tests passed. Additional
checks passed for an incomplete split during a build and after cancellation, and for
reopening before and after checkpoints with reused leaves. The file magic changed.
