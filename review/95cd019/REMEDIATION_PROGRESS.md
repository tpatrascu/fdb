# Review 95cd019 remediation progress

Scope: the original findings F1–F9 only, as requested. Supplemental notes S1–S9 are excluded.

Baseline: `b27f148`. Status: complete. All seven open findings are integrated, and the two previously fixed findings are verified.

Each open finding was reviewed and tested in an isolated worktree by one subagent at a time. Each completed patch was integrated before the next subagent started. Temporary worktrees were cleaned after integration; changes remain in the main working tree.

| Finding | Status | Work / validation |
| --- | --- | --- |
| F1: failed compaction mutates live pages | Integrated | Stage changes only when compaction is needed; live frame survives build/WAL failure. Two regressions pass for vacuum/insert, including reopen, overflow reclamation and zero CoW. Hint suite 8/8; recovery 13/13. Both regressions fail on original code. |
| F2: sweeper pins overflow pages | Integrated | Leaf-only pre-pin validation with nonblocking pool/frame latches. Deterministic recycled-candidate regression plus 400 indexed concurrent aborts: no leaks, reopen correct. Buffer-pool 3/3; hint suite 9/9. Negative check fails without filtering. |
| F3: concurrent duplicate commit | Verified prior fix | `6424f75`; dedicated deterministic regression checks duplicate public commit preserves reservation/timestamp/WAL/frontier and old snapshot invisibility after hint stamping. Removing guard fails regression. Group commit 6/6. |
| F4: split overwrites hints | Verified prior fix | `1b27466`; existing split-window regression passes, including persisted hints after reopen. Group commit 6/6. |
| F5: resident sweep starvation | Integrated | Elapsed-time deadlines run resident sampling independently of queue traffic. Deterministic real-worker regression recovers busy and overflowed candidates with a continuously nonempty queue; old queue-empty condition fails it. Hint suite 9/9. |
| F6: migrated split rows miss commit candidates | Integrated | Periodic recovery from F5 covers migrated siblings; commit candidates documented as advisory. Regression proves active rows remain invisible and sibling gets hints before first scan despite original-leaf-only commit candidates. Resident tests 2/2; hint suite 9/9. Negative check fails without sampling. |
| F7: unbounded batch / spawn failure | Integrated | Clamp batches to pool capacity/4096; bounded initial allocation. Startup returns Result and Database::open propagates spawn errors. Zero/extreme live-worker and injected spawn-failure tests pass; no retained dead queue. Unit 3/3; hint suite 9/9. Negative check reproduces capacity overflow. |
| F8: malformed pages / panic safety | Integrated | Validate PAX structure before typed access, restore mutable buffers on unwind, enforce hint length at runtime. Malformed valid-CRC matrix and sweeper lock-usability tests pass. PAX suite 5/5 in debug and release; page unit tests 4/4. Original constructors/helpers fail new regressions. |
| F9: metrics / readiness / lock recursion | Integrated | Dedicated explicit metric; readiness guard; historical/view seed scans disable inline sweeping under outer gates. Regressions cover snapshots plus distinct/group-by/join seeds. Hint suite 11/11; DBSP 6/6; readiness test passes. Old metrics/inline behavior fail regressions. Readiness guard is defensive (descent also checks). |

## Validation

Targeted checks and negative regression checks are recorded per finding above. Final combined validation is listed below.

Combined validation:

| Check | Result |
| --- | --- |
| `cargo build --locked` | Passed |
| `cargo test --locked --all-targets` | Passed: 139 tests |
| `cargo clippy --locked --all-targets` | Passed; only existing warnings remain after cleaning new style warnings |
| `cargo test --locked --test pax_page_tests` | Passed: 5 tests after style cleanup |
| `cargo test --locked --release --test concurrency_tests` | Passed: 6 tests |
| `cargo fmt --all -- --check` | Existing baseline failures; zero new formatting deviations relative to `b27f148` |
| `git diff --check` | Passed |

F8's PAX suite also passed in release mode in its isolated validation. No persisted page or WAL format changes. `HintSweeper::start` now returns `Result`, and `HintSweeperStats` exposes `explicit_pages_hinted`.

## Supplemental remediation

Baseline `627418e`. See [the plan](REMEDIATION_PLAN.md) and the shared
[verification matrix](../VERIFICATION_MATRIX.md) for the active supplemental pass.

| ID | Severity | Status | Owner | Dependency | Evidence / remaining work |
| --- | --- | --- | --- | --- | --- |
| S1 | Unassigned | VERIFIED | Buffer pool | F1 | Guard watermark can regress. |
| S2 | Unassigned | VERIFIED | Buffer pool | F8 | Validate quiet stamp before dirtying. |
| S3 | Unassigned | VERIFIED | MVCC | F1 | Missing status differs from visibility classification. |
| S4 | Unassigned | VERIFIED | Sweeper lifecycle | — | Poisoned queue shutdown. |
| S5 | Unassigned | VERIFIED | Buffer pool | F2 | Preserve demand eviction headroom. |
| S6 | Unassigned | VERIFIED | Buffer pool | F2 | Filter non-leaves before write latching. |
| S7 | Unassigned | VERIFIED | MVCC | F8 | Exact maximum and public helper contract. |
| S8 | Unassigned | ALREADY_RESOLVED | Integration | F3 | Published frontier implemented at HEAD. |
| S9 | Unassigned | VERIFIED | Explicit sweep and config | F9 | Complete traversal and effective config docs. |
| N1 | New, High | PENDING | Compaction recovery | F1 | Confirm queued image survives a failed spill and can strand overflow pages. |

Integrated the buffer and MVCC worktree patches into the main working tree. Integrated validation passed 168 all-target debug tests, the locked build, Clippy, and all 6 release concurrency tests. Clippy retains the 10 baseline warning sites. Repository-wide rustfmt reports 132 existing hunks versus 133 at baseline. The changes pass git diff --check. The compaction worktree contains no patch after its agent encountered an automatic security review error. N1 still needs implementation and verification. The S7 public Rust field now uses `Option<u64>`.
