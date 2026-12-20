# Phase G1 Results: Language Basics, Session Settings & Multi-Table DML

Tracking implementation of [graph_plan.md](graph_plan.md) Phase **G1** (specification [specs/graph_reqs.md](../../specs/graph_reqs.md)) against base commit `c955c27`.

## Status

| Step | Deliverable | Requirements | Status | Notes |
| --- | --- | --- | --- | --- |
| G1.1 | Math functions & `GREATEST`/`LEAST` | `FN-1`, `FN-2` | In Progress | Starting implementation |
| G1.2 | Aggregate `FILTER (WHERE ...)` & `ARG_MIN`/`ARG_MAX` | `AGG-1`, `AGG-2` | Pending | |
| G1.3 | `RIGHT OUTER JOIN` & `FULL OUTER JOIN` | `QRY-2` | Pending | |
| G1.4 | Session settings (`SET`/`SHOW`/`RESET`, `LOCAL`, Rust API) | `SES-1` | Pending | |
| G1.5 | Permanent CTAS, permanent `TRUNCATE`, `UPDATE ... FROM`, `DELETE ... USING` | `SES-3` (perm), `SES-4` (perm), `SES-5` | Pending | |
| G1.6 | Test suites, `tests/graph_sql_tests.rs` (W9, W15), docs & quality gates | Verification & Docs | Pending | |

## Step Log

_(Updated as each sub-phase completes.)_
