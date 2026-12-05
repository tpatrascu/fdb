# Component 1 remediation progress

The starting point was clean `main` at `9e1cc9d4e2c319f7170d03695ef8b3c029bd0066`, tracking `origin/main`. The [plan](REMEDIATION_PLAN.md) records dependency order and acceptance criteria. The [verification matrix](VERIFICATION_MATRIX.md) links each requirement to evidence. The [log](REMEDIATION_LOG.md) records batch commands and decisions.

All five implementation batches passed their targeted gates. The final repository integration gate is **VERIFIED**. Debug and release each passed 296 tests. The dedicated release concurrency suite passed eight tests. Doctests, build, type-check, Clippy, scoped formatting and backward reopen checks passed. Global rustfmt still flags 121 inherited blocks. The batch evidence below refers to executed tests and scope checks.

| Finding | Severity | Status | Workstream and dependencies | Modified area | Evidence and remaining concerns |
|---|---|---|---|---|---|
| C1-F01 | High | VERIFIED | A, batch contracts | Batch lifecycle | Close then reject future pushes. Finish is idempotent and drains once. |
| C1-F02 | High | VERIFIED | A, after F06 | Chunk assembly | Queue commit follows assembly. Rejected input preserves accepted rows. An internal error ends output and remains visible on finish. |
| C1-F03 | High | VERIFIED | B/C, after F06/F16 | Batch concat and materialization | Independent source fixtures retain only compact view data after merging sparse inputs. Transient selections remain zero-copy. |
| C1-F04 | High | VERIFIED | B, after F02/F03/F16 | Coalescer retention | Unweighted and weighted full chunks and partial remainders preserve rows and stay below capacity bounds. |
| C1-F05 | Medium | VERIFIED | A, batch contracts | Batch gather | Checked gathers cover weighted, nullable and zero-column cases. |
| C1-F06 | Medium | VERIFIED | A, batch contracts | Batch concat and push | Exact schema and weight checks precede fast paths, including empty inputs. |
| C1-F07 | Medium | VERIFIED | A, after F06 | Arrow push ingress | Mismatch returns an error before Arrow and leaves valid buffered rows available. |
| C1-F08 | Medium | VERIFIED | D, config | Execution validation | Database open rejects each zero execution size and leaves the target path absent. |
| C1-F09 | Low | VERIFIED | D, config | Execution config rustdoc and guides | Tests pin the stored default. Docs specify the effective database-local path for future spill operators. |
| C1-F10 | Low | VERIFIED | E, conversions | Row builder | Unsupported schemas and invalid row widths fail for empty shapes. Valid zero-column row counts are preserved. |
| C1-F11 | Medium | VERIFIED | D, after F08/F09 | Architecture and DBSP guides | Current docs use `DbConfig::exec` and `cursor_chunk_leaves`. |
| C1-F12 | Low | VERIFIED | E, conversions | Batch conversion, shared types, cast, group keys and windows | All nine types and nulls round-trip. Readers are prepared outside row loops. |
| C1-F13 | Low | VERIFIED | B, after F03 | PAX selection | Fixed-width owned batches move through directly. Scan integration passed. |
| C1-F14 | Low | VERIFIED | D, telemetry | `ExecutionStats` rustdoc | Future memory, spill and Spine counters have documented availability. Counter accumulator tests passed. |
| C1-F15 | Low | VERIFIED | D, telemetry | Atomic snapshot rustdoc | Live samples are independent. Post-join totals are stable and covered by parallel scheduler tests. |
| C1-F16 | Medium | VERIFIED | B, buffer ownership | View compaction tests | Real retained capacity and data equality are asserted for text, binary, inline and null views. |
| C1-F17 | Medium | VERIFIED | D, after F08 | Config and database-open tests | Open-time check and both standalone clamps are covered. |
| C1-F18 | Low | VERIFIED | C, after A/B | Cursors, scheduler and materializing consumers | Cursor contracts, mixed weights, all-zero inputs and sparse CTE buffering are exercised. |
| C1-F19 | Medium | VERIFIED | E, after the source batches | Public exports and DBSP import | Both audited hunks clear the scoped check. The repository has inherited format differences. |
| C1-N01 | Medium | VERIFIED | A, next to F05 | Batch slice | Overflowing ranges follow the documented rejection contract. |
| C1-G01–G03 | Coverage | VERIFIED | A/E | Batch regressions | Exact thresholds, sizing clamp, conversion errors, metadata and accessors have tests. |
