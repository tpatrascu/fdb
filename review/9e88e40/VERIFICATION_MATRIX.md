# Verification matrix

Requirement definitions are in [REQUIREMENTS.md](REQUIREMENTS.md). Status reflects remediation evidence on the cumulative tree. Planned regressions are listed in [REMEDIATION_PLAN.md](REMEDIATION_PLAN.md).

| Requirement | Findings | Remediation and regression evidence | Status |
| --- | --- | --- | --- |
| R01 Owned PAX cursor | F-007, F-017, F-019, F-020 | Awaiting owned-cursor batch. | DEFERRED |
| R02 Row ID and limit coercion | F-006, F-008, F-010, F-019, F-021 | F-006 verified by direct type and numeric boundary cases and a SQL scan on a populated table. Broader coercion and optimizer parity are deferred. | PARTIAL |
| R03 Index key coercion | F-010, F-019 | Awaiting parity and helper coverage. | DEFERRED |
| R04 PAX morsels | F-002, F-004, F-007, F-008, F-010, F-017, F-019 | F-002 verified on 24 predicates. F-004 verified for pushed filters, residual filters and source limit slicing. F-006 verified strict Row ID bounds. Remaining PAX changes are deferred. | PARTIAL |
| R05 Secondary index scans | F-001, F-003, F-010, F-015, F-016, F-018, F-019, F-023 | F-001/F-003/F-023 verified by four index source tests, 32 affected integration tests and 8 release concurrency tests. Partial work for F-015, F-016, F-018 and F-019. See the log for the tested tree. | PARTIAL |
| R06 View scans | F-009, F-018, F-019, F-020, F-021 | Awaiting view snapshot and source contract batches. | DEFERRED |
| R07 Values and empty sources | F-012, F-014, F-018, F-019 | Awaiting runtime typing, arithmetic and error checks. | DEFERRED |
| R08 Concat | F-011, F-018, F-019 | Awaiting schema and error checks. | DEFERRED |
| R09 Spool | F-013, F-014, F-019, F-022 | Awaiting spool contracts. | DEFERRED |
| R10 Results | F-019, F-022 | Awaiting buffer and sink tests. | DEFERRED |
| R11 Filter, project, negate | F-004, F-015, F-019, F-022 | F-004 verified capacity and signed weights after a partial filter. Constructor and negation concerns remain. | PARTIAL |
| R12 Limit and offset | F-004, F-005, F-014, F-019 | F-004 verified capacity and signed weights after slicing. F-005 verified zero demand in push, pull, ordinary and ordered SQL plans, plus offset validation, required aggregates and shared stages. Arithmetic is deferred. | PARTIAL |
| R13 Wiring and static checks | F-022 | Awaiting cumulative lint, format, exports and docs. | DEFERRED |
| R14 Regression quality | F-019 | High-severity fixtures added and checked within each batch. Remaining audit §7 coverage is deferred. | PARTIAL |
