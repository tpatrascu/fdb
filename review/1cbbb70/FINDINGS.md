# Findings index — `1cbbb70`

Full detail for each ID is in [`REPORT.md` §4](REPORT.md).

| ID | Sev | Conf | Status | File:line | Requirement | One line |
|---|---|---|---|---|---|---|
| F-001 | High | High | CONFIRMED | `src/exec/vec_expr.rs:1576` | R47/R16 | Arithmetic casts whole operands to the promoted type before NULL masking, so `uint64_col OP int64_null` errors instead of returning `NULL` |
| F-002 | Medium | High | CONFIRMED | `:3838`, `:3912`, `:4147`, `:1287`, `:1365`, `:135`, `:1568`, `:4042` | R47/R13/R14/R36 | Type errors raised from the static column type even when every row is `NULL`; scalar returns `NULL` |
| F-003 | Medium | High | CONFIRMED | `:326`, `:355`, `:361` | R30/R31/R47 | `ILIKE` ASCII fast paths miss non-ASCII text that Unicode-lowercases to ASCII (U+212A, U+0130) — silent wrong answers |
| F-004 | Medium | High | CONFIRMED | `:2546` | R07/R39/R47 | `IN` list uses `item.is_fallible()` only, ignoring comparison fallibility; a matched row's `Timestamp`/`VarChar` parse error still propagates |
| F-006 | Medium | High | CONFIRMED (cost unmeasured) | `:1437`, `:1493`, `:2546` | R05 | `is_fallible()` recomputed per batch instead of "tracked" statically |
| F-007 | Medium | High | CONFIRMED (cost unmeasured) | `:1576` | R04 | Scalar arithmetic operands materialised into full-length arrays though Arrow kernels accept `Datum` |
| F-010 | Medium | High | CONFIRMED | `:1793`, `:392`, `:1377`, `:4157`, `:753`, `:1119`, `:492`/`:643` | R47 | ~400 lines of `sql::expr` oracle logic duplicated rather than shared (F-003 is this risk realised) |
| F-012 | Medium | High | CONFIRMED | `:4187–4226` | R42 | Test harness discards error text and collapses to pass on `(Err, Err)`; 8 enumerated coverage gaps hid F-001…F-004 |
| F-005 | Low | High | CONFIRMED | `src/lib.rs:28` | R46 | `cargo fmt --all -- --check` fails, incl. a region this commit rewrote |
| F-008 | Low | High | CONFIRMED | `:2789` | R24/R04 | `||` has no array-vs-scalar fast path; `col \|\| 'lit'` allocates ~3 strings/row while `CONCAT()` does not |
| F-009 | Low | High | CONFIRMED | `:8`, `:392`, `:383`, `:373` | R40 | "Zero-allocation" / "linear-time" `LIKE`/`ILIKE` claims inaccurate for the General and ContainsAsciiCi paths |
| F-011 | Low | High | CONFIRMED | `:99`, `:979`, `:988`, `:183`, `:195`, `:295` | R10/R11 | `into_array_inferred` has zero callers anywhere; `eval_bool_mask`/`eval_bool_3vl` untested; internals exposed as public API |
| F-013 | Low | High | CONFIRMED | `:1019` | — | Dead `Binary{And\|Or}` eval branch deep-clones both subtrees per batch |
| F-014 | Low | High | CONFIRMED | `:499–509` | — | `from_mir` returns `Err` for a missing slot but panics on a short `cols` slice |

No Critical findings. F-001…F-004 violate the component's "Zero Semantic Regressions" contract and
are latent until the Component 6 cutover makes `VecExpr` the only expression evaluator for `SELECT`.

## Investigated and dismissed (false positives — see REPORT §10)

`arrow_arith::numeric::{add,sub,mul}` not being checked kernels · overflow error-message mismatch ·
`x IN (10,'abc')` type mixing · `CASE` operand-form / `AND`-chain analogues of F-004 ·
`CASE WHEN <non-bool>` under `FALSE AND` · `CASE`/`COALESCE` literal widening ·
`cast_array`'s `else if let` float→int buffer-length hazard · `from_mir`'s `cols[c.0]` idiom ·
sliced-`RecordBatch` offsets · 0-column batches · `Dynamic` `u64::MAX` precision.
