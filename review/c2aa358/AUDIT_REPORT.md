# Audit report: `c2aa358`

**Replay in-place updates with exact column changes**

- **Target:** `c2aa358551d153e7f82e852ed87e1b4b9b000579` (2026-12-02 15:12:50 +0200), range `c2aa358^..c2aa358`, without uncommitted changes
- **Plan / spec:** no separate plan; the commit message and `docs/ARCHITECTURE.md`, `docs/STORAGE_FORMAT.md` of the same commit
- **Method:** read-only audit by the orchestrator, without separate reviewers, because the change is small. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `c2aa358`. "At HEAD" says whether a finding still applies at `576b1a9`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

Replay no longer repeats values that did not change, and it no longer ignores errors. Both were needed: before, committed rows could vanish without a word. But strict replay meets an old race: a row written during `ALTER TABLE ADD COLUMN` is logged with one value too few. Before, replay wrote such a row with a wrong value. Now the whole database refuses to open. This still happens at HEAD.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 0 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:redo` | `src/wal/recovery.rs` (rewritten redo), `src/wal/record.rs` (+49), `src/btree/mod.rs` (+6/-4), `tests/recovery_tests.rs` (+53), two documents | R-01 to R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Replay of an in-place update needs no more space than the update did | `sub:redo` | Met | `UpdateColumns` holds only the changed columns; tested | - |
| R-02 | A record that cannot be replayed is an error, not ignored | `sub:redo` | Met | `let _ =` is gone; every step uses `?` | - |
| R-03 | Every log that the program itself writes can be replayed | `sub:redo` | Broken | `schema.validate_row(values)?` compares with the columns of the page, which may be more than those of the record | F-001, F-002 |
| R-04 | Slot records are applied only to the layout that they were made for | `sub:redo` | Met | images are installed first, and records with an older LSN than the page are skipped | - |
| R-05 | Updates with long values in overflow pages can be replayed | `sub:redo` | Met | `row_has_overflow` keeps them out of this path; they are logged as page images | - |
| R-06 | Records for pages with fewer columns than the table are replayed | `sub:redo` | Met | the schema is cut to the columns of the page | - |

## 4. Canonical findings

### F-001: A row that is inserted during `ALTER TABLE ADD COLUMN` can make the database impossible to open

- **Severity / Confidence / Category:** Critical / Confirmed (reproduced) / concurrency
- **Slice / Req ID:** `sub:redo` / R-03
- **Location:** `src/wal/recovery.rs` (`schema.validate_row(values)?` in the `InsertSlot` branch), `src/btree/mod.rs` `insert_row`
- **Issue and failure scenario:** T1 inserts a row and has read the schema with N columns. Another thread adds a column, and a third one inserts a row that rebuilds the last leaf with N+1 columns. T1 now gets the leaf and writes its N values there; the new column keeps 0 or the value of an older row. The log record has N values. After a crash, or a normal exit without a checkpoint, replay finds N values for a page with N+1 columns and returns `InvalidSchema`, so `Database::open` fails every time. The row need not even be committed.
- **Evidence:** a probe with 6 inserting threads and an `ALTER TABLE` every few milliseconds, copying the files right after such a row: at `4317143`, which has the same replay, the copy does not open (`row has 3 values, expected 5 for table 'items'`). Before this commit, `insert_row_at_slot` accepted such a record.
- **Fix and regression test:** let writers read the schema under the lock that they hold for the leaf, and let `ALTER` take it exclusively; or compare the version of the schema again once the leaf is latched. Replay could fill missing values with the defaults of the columns, which would also open databases that are already affected. Test: a hook between `schema_snapshot` and the latch.
- **At HEAD:** **still present, and reproduced.** `src/btree/mod.rs:1017` and `:1410` read the schema before they hold the leaf, and `add_column_as` (`src/db/catalog.rs:698`) holds `checkpoint_gate` only shared, as writers do. `writable_table` and `admit_row` do not keep it out. In 5 of 5 cases, a copy of the files taken right after the row was committed did not open (`row has 13 values, expected 14`). While the database stays open, the new column of these rows reads 0 instead of its default. A checkpoint or a later full image of the page hides the problem

### F-002: A crash between the new schema and its catalog record can also leave a log that is refused

- **Severity / Confidence / Category:** Medium / Plausible / concurrency
- **Slice / Req ID:** `sub:redo` / R-03
- **Location:** `src/wal/recovery.rs` (`page.num_columns() > schema.columns.len()`), `src/db.rs` `alter_table_add_column`
- **Issue and failure scenario:** `ALTER TABLE` publishes the schema in memory first and logs the catalog afterwards. In between, a writer can rebuild a leaf with the new column and log it. If the log is flushed up to that point and the process dies, the leaf has more columns than the catalog, and replay refuses it. The window is a few microseconds long.
- **Evidence:** the order of `*schema = candidate` and `persist_catalog_locked`. Not reproduced.
- **Fix and regression test:** log the catalog first and publish the schema after it. Test: cut the log after each record of an `ALTER` with writers.
- **At HEAD:** the same order: `*schema = candidate` comes before `log_catalog_image_with_ddl`. Not reproduced

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:redo`: A row that is inserted during `ALTER TABLE ADD COLUMN` can make the database impossible to open. At HEAD: still present, and reproduced

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:redo`: A crash between the new schema and its catalog record can also leave a log that is refused. At HEAD: the same order: `*schema = candidate` comes before `log_catalog_image_with_ddl`

## 6. High-leverage adversarial and differential tests to add

- Cut the log after every record of a random workload with `ALTER TABLE`, and open each result.
- Inserts, updates and deletes during repeated `ALTER TABLE ADD COLUMN`, comparing all values with a model, before and after a crash.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `c2aa358`, debug build | 25 passed, 0 failed, 0 ignored |
| Probe at `4317143`: inserts during `ALTER TABLE`, then open a copy of the files | 1 affected row found, and that copy does not open |

**Not verified**

- The probe was not run at `c2aa358` itself, because there `commit` panics after an added column (fixed by the next commit). The replay code is the same.
