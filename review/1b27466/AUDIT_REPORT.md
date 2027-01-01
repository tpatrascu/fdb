# Audit report: `1b27466`

**Fix secondary index recovery, vacuum, and DDL publication**

- **Target:** `1b27466322c401683f40ca0642ac8a6e7ed96e30` (2026-12-03 16:50:20 +0200), range `1b27466^..1b27466`, without uncommitted changes
- **Plan / spec:** `review/a209c47/REMEDIATION_PLAN.md` (findings F1 to F6, SQL-01, and test gaps T1 to T9)
- **Method:** read-only audit in four slices by the orchestrator, and probes of the findings at this commit and at `main`. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `1b27466`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit repairs the findings of an earlier review of the secondary indexes. Most of the repairs hold: `VACUUM` no longer removes entries that a row needs again, index numbers are never used twice, `-0.0` and `0.0` are treated the same way with and without an index, a full catalog refuses a new object before anybody can see it, and options without support are refused.

The repair of F6, which returns the pages of unfinished builds, has a serious defect. After a power failure at the wrong moment, the database does not open any more (F-001). It also misses pages that had been freed shortly before (F-002). Both come from the same place: one page can have several entries, and recovery does not choose between them by age.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:recovery-identity` | `src/wal/recovery.rs`, `src/wal/record.rs`, `src/wal/manager.rs`, `src/page/index_page.rs`, `src/page/meta.rs`, `src/storage/disk.rs`, `src/bin/pax-inspect.rs`, `docs/STORAGE_FORMAT.md`, `tests/recovery_tests.rs` | R-02, R-05, R-06, R-08 |
| `sub:ddl-publication` | `src/db.rs`, `src/error.rs`, `tests/index_tests.rs`, `tests/sql_index_tests.rs` | R-04, R-09 |
| `sub:index-maintenance` | `src/btree/mod.rs`, `src/index/mod.rs`, `src/index/key.rs`, `docs/ARCHITECTURE.md`, `tests/concurrency_tests.rs` | R-01, R-03 |
| `sub:sql-options` | `src/sql/binder.rs`, `src/sql/types.rs`, `docs/SQL.md`, `tests/sql_numeric_tests.rs`, `tests/sql_query_tests.rs` | R-07 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F1: `VACUUM` does not remove an index entry that became live again | `sub:index-maintenance` | Met | `index_maintenance_lock`; each group of 256 entries is checked again under the lock | - |
| R-02 | F2: an index number is never used twice, also after a crash | `sub:recovery-identity` | Met | numbers are reserved before the build; `IndexBuildBegin` raises the counter in recovery | - |
| R-03 | F3: keys of `REAL` and `DOUBLE` have the same order as comparisons | `sub:index-maintenance` | Met | `encode_value` without special treatment of zero; results with and without an index agree | - |
| R-04 | F4: a catalog that is full refuses the object before it becomes visible | `sub:ddl-publication` | Met | `prospective_catalog_page` runs before pages are allocated and before the log record | - |
| R-05 | F5: documents name the real limits between file versions | `sub:recovery-identity` | Met | `docs/STORAGE_FORMAT.md` §8; version 2 is refused with a clear message | - |
| R-06 | F6: pages of interrupted builds are returned | `sub:recovery-identity` | Broken | works for fresh pages; reused pages are lost or prevent opening | F-001, F-002 |
| R-07 | SQL-01: options without support are refused | `sub:sql-options` | Met | `DEFERRABLE`, `NOT ENFORCED`, `USING HASH`, `INCLUDE`, `CONCURRENTLY` | - |
| R-08 | T8: `pax-inspect verify` finds index pages without an owner | `sub:recovery-identity` | Met | found the lost pages of this audit | - |
| R-09 | N7: a failed log write does not free pages that the catalog may still name | `sub:ddl-publication` | Met | `append_buffered`, then publish, then write | - |

## 4. Canonical findings

### F-001: After a power failure during `CREATE INDEX`, the database may not open

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:recovery-identity` / R-06
- **Location:** `src/wal/recovery.rs:598-614` (end of `recover`), `:706-712` (`recover_free_list`)
- **Issue and failure scenario:** Recovery now frees the pages of index builds that were not finished. It knows such a page from the record `IndexBuildBegin`, which is logged before the first image of the page. If the log ends between the two, the page still has the content of its former owner. When that owner was a build on another table, recovery takes this for damage ("retired page belongs to a different table") and refuses to open the database. No data is lost, but there is no command that repairs it. Which of the two builds is looked at first depends on the order of a `HashMap`, so the same files open on one try and fail on another.
- **Evidence:** default settings: `CREATE UNIQUE INDEX` on `users` fails because of a duplicate, then `CREATE INDEX` on `orders`. The data file is not synced in between. With the data file of the last checkpoint and a log that ends in the first page of the second index, 45 of 352 opens failed, all with an end between byte 66,200 and byte 97,700.
- **Fix and regression test:** a page whose last image is older than the record that reserved it is free, whoever owned it before. Merge all retirements of a page by the highest log position. Test: cut the log after every record of a build that reuses pages of another table, and open each copy several times.
- **At HEAD:** **still present, and easier to reach.** `DROP INDEX` or `DROP TABLE` followed by `CREATE INDEX` on another table is enough; 28 of 80 opens failed. A `CHECKPOINT` in between avoids it. Also in `f0f6a3f`

### F-002: An interrupted build that reuses freed pages still loses them

- **Severity / Confidence / Category:** Medium / Confirmed (reproduced) / bug
- **Slice / Req ID:** `sub:recovery-identity` / R-06
- **Location:** `src/wal/recovery.rs:598-614` (`retired_pages.entry(page_id).or_insert(..)`)
- **Issue and failure scenario:** If a page was freed by a drop or by a failed build, and then taken by a new build, recovery keeps only one of the two entries for it. If this is the older one, the page looks as if a later owner had it, and it is skipped. Nothing owns the page then, no command frees it, and `pax-inspect verify` reports a damaged file. Finding F6 of the plan promises that these pages are returned.
- **Evidence:** `DROP INDEX i; CREATE INDEX i ...` with a log that ends during the build: after 224 of 244 opens, `verify` reported index pages without an owner. Two failed builds: 96 of 244. A build on fresh pages: 0 of 244.
- **Fix and regression test:** keep the entry with the highest log position. Test: as for F-001, and count the pages without an owner.
- **At HEAD:** fixed. The later entry counts

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:recovery-identity`: After a power failure during `CREATE INDEX`, the database may not open. At HEAD: still present, and easier to reach

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:recovery-identity`: An interrupted build that reuses freed pages still loses them. At HEAD: fixed

## 6. High-leverage adversarial and differential tests to add

- Cut the log after every record while builds reuse the pages of dropped indexes, dropped tables and failed builds, on the same and on another table. Open every copy several times, because the order of a `HashMap` changes.
- After each of these opens: checkpoint, `pax-inspect verify`, and no page without an owner.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `1b27466`, debug build | 123 passed, 0 failed, 0 ignored |
| Random changes of indexed tables with 400 simulated crashes, compared with a model | no errors |
| `VACUUM` against rows that get their earlier key again: 16,655 changes, 5,081 runs | no lost entry |
| Interrupted build on fresh pages, 61 ends of the log | no lost pages |
| Full catalog with 146 indexes | new index refused and not visible; `CHECKPOINT` works |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- The power failure was simulated: the log was cut, and the data file was the one of the last sync.
- The files under `review/a209c47/` are evidence of the earlier review. They were not audited.
