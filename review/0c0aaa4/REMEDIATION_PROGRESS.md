# Phase 1 remediation progress

Baseline `0c0aaa433bd40ca9166f7b0d840ca5cbcae34876` on `main` tracks `origin/main`. The user had modified `AGENTS.md`, and the current audit directory was untracked. Source audit checksums and baseline logs were captured in `/tmp/fdb-remediation-baseline/`.

| ID | Severity | Status | Owner | Dependencies | Files, change, evidence and concerns |
| --- | --- | --- | --- | --- | --- |
| F-01 | High | IN_PROGRESS | Orchestrator | F-03 shared fix | See stage 1 |
| F-03 | Medium | IN_PROGRESS | Orchestrator | F-01 shared fix | See stage 1 |
| GAP-01 | Coverage | IN_PROGRESS | Orchestrator | F-01, F-03 | See stage 1 |
| F-02 | High | PENDING | SQL agent | Stage 1 | See stage 2 |
| F-04 | Medium | PENDING | Orchestrator | — | See stage 3 |
| F-05 | Medium | PENDING | Orchestrator | F-12 shared fix | See stage 4 |
| F-12 | Low | PENDING | Orchestrator | F-05 shared fix | See stage 4 |
| F-06 | Medium | PENDING | Orchestrator | Stage 1 | See stage 5 |
| F-07 | Low | PENDING | Orchestrator | Stage 1 | See stage 6 |
| F-08 | Low | PENDING | Orchestrator | Stage 1 | See stage 7 |
| F-09 | Low | PENDING | Orchestrator | — | See stage 8 |
| F-10 | Low | PENDING | Orchestrator | Stages 1, 5 | See stage 9 |
| F-11 | Low | PENDING | Orchestrator | Stage 1 | See stage 10 |
| GAP-02 | Low | PENDING | Orchestrator | F-10 | See stage 11 |
| F-13 | Low | PENDING | Orchestrator | Stages 1–3, 6, 9 | See stage 12 |
| F-15 | Low | PENDING | Orchestrator | — | See stage 13 |
| F-16 | Low | PENDING | Orchestrator | — | See stage 14 |
| F-14 | Low | PENDING | Buffer pool agent | — | See stage 15 |
| F-17 | Low | PENDING | Buffer pool agent | — | See stage 16 |
| GAP-03 | Coverage | PENDING | Orchestrator | F-04, F-16 | See stage 17 |
| GAP-04 | Coverage | PENDING | Buffer pool agent | — | See stage 17 |
| GAP-05 | Coverage | PENDING | Orchestrator | F-02 | See stage 17 |
