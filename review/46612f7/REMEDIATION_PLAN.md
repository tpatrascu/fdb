# Component 1 remediation plan

Scope is Phase 3 Component 1 at audit commit `46612f7`, integrated into the current Phase 3 pipeline. The acceptance baseline is [the Phase 3 plan](../../progress/phase3_vectorized_push_pipelines.md), [the spec](../../specs/vectorized_optimizer_dbsp_spine_spec.md) and [the decomposed audit requirements](REQUIREMENTS.md). Earlier audit directories cover different commits and components. Preserve their artifacts and the original Component 1 audit.

## Execution order and acceptance criteria

| Finding | Original severity | Requirements | Verified root cause and component | Fix and likely files | Dependency | Acceptance and regression | Risk |
|---|---|---|---|---|---|---|---|
| C1-F01 | High | E8, H8 | Coalescer push ignores terminal state | Reject push after successful finish in `src/exec/batch.rs` | — | Repeated finish succeeds, later pushes fail on every path | Existing misuse now returns an error |
| C1-F06 | Medium | D12, E10, G5 | Concat shortcuts and push accept mismatched schemas | Validate declared schema including metadata in `batch.rs` | — | Reject single/multiple and empty/mismatched inputs before any state change | Strict schema equality for callers of the public helpers |
| C1-F07 | Medium | E10, H8 | Arrow coalescer assumes matching types | Share ingress validation with F06 in `batch.rs` | F06 | Typed error and accepted rows can still be flushed | Avoid passing invalid schema to Arrow |
| C1-F02 | High | E9, H8 | Coalescer commits queue updates ahead of fallible assembly | Make general chunk commit transactional and handle Arrow failures explicitly in `batch.rs` | F06 | Invalid push preserves accepted rows. Internal failures return errors on finish. Full chunks emit at the target. | Preserve order, mixed weights and bounded chunk size |
| C1-F05 | Medium | D4, D6, G3, H2 | Zero-column gather bypasses Arrow's checked gather | Check zero-column indices and document slice bounds in `batch.rs` | — | Invalid gather returns an error across shapes. Valid nullable unweighted gather succeeds. | Preserve bounds/NULL semantics and the checked Arrow fast path |
| C1-F16 | Medium | H9 | Test measures referenced bytes | Test retained capacities for string and binary views in `batch.rs` | — | The filtered batch pins a larger allocation. Compacted data and weights match. | Allocator size classes require relative or generous limits |
| C1-F03 | High | D18, H9 | View kernels share source allocations | Compact when retaining disproportionate view allocations in concat and at materialization boundaries. Document zero-copy selection in `batch.rs` | F06, F16 | Retained memory tracks selected payload. Row order, weight and nullability match. | Avoid copying compacted dense input on ordinary scans |
| C1-F04 | High | E5, H8 | General coalescer buffers/emits views by reference | Apply compaction to retained partial batches and completed chunks in `batch.rs` | F02, F03, F16 | Weighted/unweighted inputs stay within conservative retention bounds for full and partial output | Avoid large-buffer retention on sliced remainder |
| C1-F13 | Low | scan hot path | Delegation clones fixed-width batches | Restore owning no-view move path in `exec/mod.rs` and `batch.rs` | F03 | Numeric scan suite and inspect move branch | Preserve mandatory view detachment from PAX pages |
| C1-F18 | Low | C6, D18, E1–E6, F6 | Stateful ingress bypasses zero filtering and the live paths bypass shared helpers | Enforce weight normalization and compact materialized batches at retention points. Reuse the batch coalescer for projected PAX scans and cover the public metadata helper. | F01–F07, F13, F16 | Stateful sinks receive nonzero weights. Compare scan and CTE results and exercise public constructors. | Preserve SQL multiplicity and scan early-stop/morsel behavior |
| C1-F08 | Medium | A18, H10 | Sizing fields bypass database validation | Reject three zero values in `exec/mod.rs` | — | Each zero field yields a named invalid config | Standalone cursor config retains clamping |
| C1-F17 | Medium | A17–A18, H10 | Only pure validation tested | Verify open before directory creation in `tests/vectorized_exec_tests.rs` and clamp in `exec/mod.rs` | F08 | Invalid open leaves no directory and valid default opens | Test paths isolated |
| C1-F09 | Low (medium future impact) | A6 | Effective default described as stored value | Define `None` resolution to database-local `tmp_spill` in config docs | — | Defaults test and rustdoc agree | Future spill implementation must implement the documented rule |
| C1-F10 | Low | F2–F3 | Conversion shortcuts run before validation | Validate row width and supported schema in `batch.rs`, including empty shapes | — | Reject unsupported empty schema and nonempty rows for zero columns. Accept valid empty shapes and preserve row counts. | Zero-column callers must pass one empty vector per row |
| C1-F12 | Low | C5, F8–F9 | Duplicate Arrow type and per-cell downcasts | Reuse SQL `ColumnReader` and hoist reader construction in row loops. Share Arrow type discrimination. | — | All supported types and nulls round-trip, edge errors remain checked | Preserve owned `Value` and cast semantics |
| C1-F11 | Medium | A12–A16 | Architecture and DBSP docs use removed field | Migrate both docs to current config names and defaults | F08, F09 | Code and docs use the same names. | Avoid implying future features are live |
| C1-F14 | Low | B5–B8 | Public counters lack active producers for memory/spill/Spine | Describe zero/unavailable semantics pending the later memory manager, spill and Spine work in `exec/mod.rs` | — | Rustdoc identifies unavailable counters. Counter accumulator tests pass. | Avoid misrepresenting partial measurements as query-wide peak |
| C1-F15 | Low | B13 | Independent atomics load at different times | Document live and quiescent snapshots in `exec/mod.rs` | — | Counter contract matches scheduler ordering and tests | Avoid adding cross-worker contention |
| C1-F19 | Medium | I4 | Audit found two changes with formatting violations | Format audited hunks in `src/lib.rs`, `tests/dbsp_tests.rs` and compare baseline formatting | All code batches | Audited hunks clear, no new formatting violations | Existing unrelated formatting backlog |
| C1-N01 | Medium (new) | D7–D8, G4 | Arrow slice range arithmetic can wrap in release before the zero-column path constructs its result | Check offset and remaining length before delegation in `batch.rs` | F05 | Invalid range follows the documented slice panic contract in both profiles | Keep legitimate zero-copy slices unchanged |

## Batch gates

1. A covers lifecycle, schemas and bounds (F01, F02, F05–F07, C1-N01).
2. B covers buffer ownership and metric-sensitive tests (F03, F04, F13, F16).
3. C covers live pipeline ingress and coalescer integration (F18).
4. D covers configuration and telemetry (F08, F09, F11, F14, F15, F17).
5. E covers conversion, remaining test gaps and scoped formatting (F10, F12, F19).
6. Run repository-wide integration, including debug and release suites, doctests, build, type-check, lint and formatting comparison.

The orchestrator owns the shared contracts and integrates each serial assignment before the next starts. Batch-local tests, integration tests, check, lint and diff inspection gate handoff. Test gaps without an audit ID use the `C1-Gxx` namespace in the verification matrix. The two conversion helper names are fulfilled by the existing `ExecBatch::append_rows` interface and SQL row decoder. Database-wide stats exposure and later out-of-core milestones are outside the Component 1 plan.
