use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use fdb::index::key::encode_scan_bounds;
use fdb::{ColumnDef, DataType, Database, DbConfig, Error, RowId, Value};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "fdb_index_{tag}_{}_{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn run_pax_inspect_verify(dir: &Path) {
    let bin = env!("CARGO_BIN_EXE_pax-inspect");
    let out = Command::new(bin)
        .arg(dir)
        .arg("verify")
        .output()
        .expect("failed to execute pax-inspect");
    assert!(
        out.status.success(),
        "pax-inspect verify failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A dropped index gives back its leaves in several steps, and the catalog names it until the end. This
/// makes the files of a moment in between.
#[test]
fn pax_inspect_accepts_an_index_that_is_partly_freed() {
    use fdb::page::index_page::IndexInternalRef;
    use fdb::page::meta::{CatalogData, MetaPageData};
    use fdb::page::pax_leaf::PaxLeafRef;
    use fdb::storage::disk::DiskManager;
    use fdb::types::PageId;

    let dir = temp_dir("partly_freed");
    let copy = dir.with_extension("copy");
    let _ = std::fs::remove_dir_all(&copy);
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let mut session = fdb::SqlSession::new(Arc::clone(&db));
    session
        .execute_batch(
            "CREATE TABLE t (id BIGINT, k BIGINT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 5000) AS g(i);
             CREATE INDEX t_k ON t (k);",
        )
        .unwrap();
    let reader = db.begin_owned_txn();
    session.execute_batch("DROP INDEX t_k; CHECKPOINT").unwrap();
    std::fs::create_dir(&copy).unwrap();
    for file in ["data.pax", "wal.log"] {
        std::fs::copy(dir.join(file), copy.join(file)).unwrap();
    }
    reader.finish_readonly().unwrap();
    drop((session, db));
    let _ = std::fs::remove_dir_all(&dir);
    run_pax_inspect_verify(&copy);

    // Without a log, the checkpoint is all there is.
    std::fs::remove_file(copy.join("wal.log")).unwrap();
    let (disk, created) = DiskManager::open_or_create(copy.join("data.pax"), 8192).unwrap();
    assert!(!created);
    let mut meta = MetaPageData::read_from(&disk.read_page(PageId::META).unwrap()).unwrap();
    let catalog = CatalogData::read_from(&disk.read_page(PageId::CATALOG).unwrap()).unwrap();
    let root = catalog.pending_drops[0].root_page_id;
    let (free, used, inner) = {
        let page = disk.read_page(root).unwrap();
        let node = IndexInternalRef::new(&page).unwrap();
        assert_eq!(node.level(), 1);
        (node.leftmost_child(), node.child_at(1), root)
    };
    disk.set_alloc_state(meta.next_page_id, meta.free_list_head, meta.free_pages);
    disk.free_page(free, meta.lsn).unwrap();
    (_, meta.free_list_head, meta.free_pages) = disk.alloc_state();
    let write_meta = |meta: &MetaPageData| {
        let mut page = disk.read_page(PageId::META).unwrap();
        page.with_mut(|bytes| meta.write_to(bytes));
        disk.write_page(PageId::META, &mut page).unwrap();
    };
    let verify = || {
        let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
            .arg(&copy)
            .arg("verify")
            .output()
            .unwrap();
        (out.status.success(), String::from_utf8(out.stdout).unwrap())
    };
    // The list of free pages does not have it yet.
    let (is_valid, report) = verify();
    assert!(
        is_valid && report.contains("1 page(s) are neither used nor free"),
        "{report}"
    );
    write_meta(&meta);
    let (is_valid, report) = verify();
    assert!(
        is_valid && report.contains("Every page is either used or free"),
        "{report}"
    );

    // The leaf of a table in place of another one.
    let leaf = catalog.tables.iter().find(|t| t.schema.name == "t");
    let mut page = disk.read_page(leaf.unwrap().root_page_id).unwrap();
    if PaxLeafRef::new(&page).is_err() {
        let node = fdb::page::btree_internal::BTreeInternalRef::new(&page).unwrap();
        page = disk.read_page(node.leftmost_child()).unwrap();
    }
    let mut header = fdb::page::PageHeader::read_from(&page, None).unwrap();
    header.page_id = used;
    page.with_mut(|bytes| header.write_to(bytes));
    disk.write_page(used, &mut page).unwrap();
    run_pax_inspect_verify(&copy);

    // An inner page is only given back at the end.
    disk.free_page(inner, meta.lsn).unwrap();
    (_, meta.free_list_head, meta.free_pages) = disk.alloc_state();
    write_meta(&meta);
    assert!(!verify().0);
    std::fs::remove_dir_all(&copy).unwrap();
}

#[test]
fn secondary_index_multi_level_splits_composite_and_pax_inspect_verify() {
    let dir = temp_dir("splits");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        ..Default::default()
    };

    let (tid, idx_code, idx_cat_score) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "products",
                vec![
                    ColumnDef::new("code", DataType::VarChar, false),
                    ColumnDef::new("category", DataType::Int32, false),
                    ColumnDef::new("score", DataType::Int64, false),
                    ColumnDef::new("payload", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let idx_code = db
            .create_index("idx_products_code", tid, vec![0], true)
            .unwrap();
        let idx_cat_score = db
            .create_index("idx_products_cat_score", tid, vec![1, 2], false)
            .unwrap();

        // Insert 1,200 rows with wide-ish string keys on 8 KiB pages to force multi-level splits.
        let mut txn = db.begin_txn();
        for i in 0..1200i64 {
            let code = format!("sku-{:05}-{}", i, "k".repeat(48));
            let cat = (i % 7) as i32;
            let score = (i * 13) % 500;
            let payload = format!("item-{i}");
            txn.insert(
                tid,
                vec![
                    Value::VarChar(code),
                    Value::Int32(cat),
                    Value::Int64(score),
                    Value::VarChar(payload),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();

        // Duplicate unique key must fail cleanly.
        let mut txn = db.begin_txn();
        let dup = format!("sku-{:05}-{}", 42, "k".repeat(48));
        assert!(matches!(
            txn.insert(
                tid,
                vec![
                    Value::VarChar(dup),
                    Value::Int32(0),
                    Value::Int64(0),
                    Value::VarChar("dup".into()),
                ],
            ),
            Err(Error::UniqueViolation { .. })
        ));
        txn.abort().unwrap();

        // Verify composite range scan: category = 3 AND 100 <= score < 200
        let txn = db.begin_txn();
        let lo_val = Value::Int64(100);
        let hi_val = Value::Int64(200);
        let (lo, hi) = encode_scan_bounds(
            &[Value::Int32(3)],
            Some((&lo_val, true)),
            Some((&hi_val, false)),
        )
        .unwrap();
        let mut found = Vec::new();
        txn.index_scan_range(idx_cat_score, &lo, hi.as_deref(), |rid| {
            found.push(rid);
            Ok(true)
        })
        .unwrap();
        let expected_count = (0..1200i64)
            .filter(|&i| {
                (i % 7) == 3 && {
                    let s = (i * 13) % 500;
                    (100..200).contains(&s)
                }
            })
            .count();
        assert_eq!(found.len(), expected_count);
        for rid in found {
            let row = txn.get(tid, rid).unwrap().unwrap();
            assert_eq!(row.values[1], Value::Int32(3));
            let Value::Int64(s) = row.values[2] else {
                panic!("expected i64");
            };
            assert!((100..200).contains(&s));
        }

        // Exact lookup via unique string index
        let target_code = format!("sku-{:05}-{}", 999, "k".repeat(48));
        let rids = txn
            .index_get(idx_code, &[Value::VarChar(target_code.clone())])
            .unwrap();
        assert_eq!(rids.len(), 1);
        let row = txn.get(tid, rids[0]).unwrap().unwrap();
        assert_eq!(row.values[0], Value::VarChar(target_code));
        assert_eq!(row.values[3], Value::VarChar("item-999".into()));

        drop(txn);
        db.checkpoint().unwrap();
        (tid, idx_code, idx_cat_score)
    };

    run_pax_inspect_verify(&dir);

    // Reopen and verify indexes survived checkpoint intact
    {
        let db = Database::open(&dir, cfg).unwrap();
        let idxs = db.list_indexes(tid).unwrap();
        assert_eq!(idxs.len(), 2);
        let txn = db.begin_txn();
        let target_code = format!("sku-{:05}-{}", 500, "k".repeat(48));
        let rids = txn
            .index_get(idx_code, &[Value::VarChar(target_code)])
            .unwrap();
        assert_eq!(rids.len(), 1);
        assert_eq!(
            txn.get(tid, rids[0]).unwrap().unwrap().values[3],
            Value::VarChar("item-500".into())
        );
        let cat_rids = txn.index_get(idx_cat_score, &[Value::Int32(0)]).unwrap();
        assert_eq!(cat_rids.len(), (0..1200).filter(|i| i % 7 == 0).count());
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn secondary_index_immune_to_pax_compaction_splits_and_alter_table() {
    let dir = temp_dir("pax_immunity");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        sync_on_commit: false,
        ..Default::default()
    };

    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table(
            "docs",
            vec![
                ColumnDef::new("slug", DataType::VarChar, false),
                ColumnDef::new("body", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let idx_slug = db
        .create_index("idx_docs_slug", tid, vec![0], true)
        .unwrap();

    // Insert 200 rows -> forces multiple PAX leaf splits on 8 KiB pages.
    let mut rids = Vec::new();
    {
        let mut txn = db.begin_txn();
        for i in 0..200 {
            let rid = txn
                .insert(
                    tid,
                    vec![
                        Value::VarChar(format!("doc-{i:04}")),
                        Value::VarChar(format!("v1-{}", "a".repeat(200))),
                    ],
                )
                .unwrap();
            rids.push(rid);
        }
        txn.commit().unwrap();
    }

    // Repeatedly update the non-indexed `body` column to force PAX compactions, splits, and overflow.
    for round in 2..=5 {
        let mut txn = db.begin_txn();
        for (i, &rid) in rids.iter().enumerate() {
            let body = if round == 4 && i % 20 == 0 {
                format!("overflow-{round}-{i}-{}", "z".repeat(2500))
            } else {
                format!("v{round}-{i}-{}", "b".repeat(220))
            };
            txn.update(tid, rid, &[(1, Value::VarChar(body))]).unwrap();
        }
        txn.commit().unwrap();
        db.vacuum(tid).unwrap();
    }

    // Lazy schema evolution: ADD COLUMN with default value
    db.alter_table_add_column(
        tid,
        ColumnDef::new("tag", DataType::VarChar, false)
            .with_default(Value::VarChar("general".into())),
    )
    .unwrap();

    // Secondary index lookups must still resolve every single RowId accurately!
    let txn = db.begin_txn();
    for (i, &expected_rid) in rids.iter().enumerate() {
        let slug = format!("doc-{i:04}");
        let found = txn
            .index_get(idx_slug, &[Value::VarChar(slug.clone())])
            .unwrap();
        assert_eq!(found, vec![expected_rid]);
        let row = txn.get(tid, found[0]).unwrap().unwrap();
        assert_eq!(row.values[0], Value::VarChar(slug));
        assert!(matches!(&row.values[1], Value::VarChar(s) if s.starts_with("v5-")));
        assert_eq!(row.values[2], Value::VarChar("general".into()));
    }
    drop(txn);
    db.checkpoint().unwrap();
    drop(db);

    run_pax_inspect_verify(&dir);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn secondary_index_mvcc_snapshot_recheck_abort_and_vacuum() {
    let dir = temp_dir("mvcc_vacuum");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table(
            "users",
            vec![
                ColumnDef::new("email", DataType::VarChar, false),
                ColumnDef::new("score", DataType::Int64, false),
            ],
        )
        .unwrap();
    let idx_email = db
        .create_index("idx_users_email", tid, vec![0], true)
        .unwrap();
    let idx_score = db
        .create_index("idx_users_score", tid, vec![1], false)
        .unwrap();

    let rid = {
        let mut t = db.begin_txn();
        let rid = t
            .insert(
                tid,
                vec![Value::VarChar("alice@old".into()), Value::Int64(10)],
            )
            .unwrap();
        t.commit().unwrap();
        rid
    };

    // Snapshot S1 sees old email & score
    let s1 = db.begin_txn();

    // Writer commits update changing both indexed columns
    {
        let mut w = db.begin_txn();
        w.update(
            tid,
            rid,
            &[
                (0, Value::VarChar("alice@new".into())),
                (1, Value::Int64(90)),
            ],
        )
        .unwrap();
        w.commit().unwrap();
    }

    // Aborted insert must not leak into index
    {
        let mut aborted = db.begin_txn();
        let _ = aborted
            .insert(
                tid,
                vec![Value::VarChar("ghost@none".into()), Value::Int64(50)],
            )
            .unwrap();
        aborted.abort().unwrap();
    }

    // S1 sees old version when looking up old key, and rejects new key upon MVCC recheck
    let s1_old_rids = s1
        .index_get(idx_email, &[Value::VarChar("alice@old".into())])
        .unwrap();
    assert_eq!(s1_old_rids, vec![rid]);
    assert_eq!(
        s1.get(tid, s1_old_rids[0]).unwrap().unwrap().values[0],
        Value::VarChar("alice@old".into())
    );
    let s1_new_rids = s1
        .index_get(idx_email, &[Value::VarChar("alice@new".into())])
        .unwrap();
    assert_eq!(s1_new_rids, vec![rid]);
    // MVCC recheck sees `alice@old != alice@new`!
    assert_eq!(
        s1.get(tid, s1_new_rids[0]).unwrap().unwrap().values[0],
        Value::VarChar("alice@old".into())
    );
    // Ghost aborted entry was cleaned on abort
    assert!(
        s1.index_get(idx_email, &[Value::VarChar("ghost@none".into())])
            .unwrap()
            .is_empty()
    );

    // Vacuum while S1 is active must NOT reclaim old version or old index entries!
    let stats_while_active = db.vacuum(tid).unwrap();
    assert_eq!(stats_while_active.index_entries_reclaimed, 0);
    assert_eq!(
        s1.index_get(idx_email, &[Value::VarChar("alice@old".into())])
            .unwrap(),
        vec![rid]
    );
    drop(s1);

    // Once S1 closes, vacuum reclaims the dead PAX version AND dead index entries!
    let stats_after = db.vacuum(tid).unwrap();
    assert!(
        stats_after.index_entries_reclaimed >= 2,
        "expected >= 2 dead index entries reclaimed (old email + old score), got {}",
        stats_after.index_entries_reclaimed
    );

    let s2 = db.begin_txn();
    assert!(
        s2.index_get(idx_email, &[Value::VarChar("alice@old".into())])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s2.index_get(idx_email, &[Value::VarChar("alice@new".into())])
            .unwrap(),
        vec![rid]
    );
    assert!(
        s2.index_get(idx_score, &[Value::Int64(10)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s2.index_get(idx_score, &[Value::Int64(90)]).unwrap(),
        vec![rid]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn secondary_index_crash_recovery_without_checkpoint_and_drop_reclamation() {
    let dir = temp_dir("recovery");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, idx_keep) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "orders",
                vec![
                    ColumnDef::new("order_no", DataType::Int64, false),
                    ColumnDef::new("customer", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let idx_keep = db.create_index("idx_order_no", tid, vec![0], true).unwrap();
        let _idx_temp = db
            .create_index("idx_customer_tmp", tid, vec![1], false)
            .unwrap();

        let mut txn = db.begin_txn();
        for i in 0..400i64 {
            txn.insert(
                tid,
                vec![
                    Value::Int64(i),
                    Value::VarChar(format!("cust-{:04}-{}", i % 50, "c".repeat(32))),
                ],
            )
            .unwrap();
        }
        txn.commit().unwrap();

        // Drop one index without checkpointing -> WAL DropIndex + IndexTreeSplit + IndexInsert replay
        db.drop_index("idx_customer_tmp").unwrap();

        // Also insert another batch after drop without checkpointing
        let mut txn = db.begin_txn();
        for i in 400..500i64 {
            txn.insert(
                tid,
                vec![Value::Int64(i), Value::VarChar(format!("cust-{i:04}"))],
            )
            .unwrap();
        }
        txn.commit().unwrap();

        // Simulate crash (drop without checkpoint)
        (tid, idx_keep)
    };

    // Reopen -> runs WAL recovery!
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert!(!db.index_exists("idx_customer_tmp"));
        assert!(db.index_exists("idx_order_no"));
        let txn = db.begin_txn();
        for i in [0i64, 199, 399, 400, 499] {
            let rids = txn.index_get(idx_keep, &[Value::Int64(i)]).unwrap();
            assert_eq!(rids.len(), 1, "missing recovered key {i}");
            let row = txn.get(tid, rids[0]).unwrap().unwrap();
            assert_eq!(row.values[0], Value::Int64(i));
        }
        drop(txn);
        db.checkpoint().unwrap();
    }
    run_pax_inspect_verify(&dir);

    // Drop the entire table (with its remaining secondary index) and reopen
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.drop_table("orders").unwrap();
        // Drop without checkpoint -> WAL DropTable recovery must reclaim table + index pages
    }
    {
        let db = Database::open(&dir, cfg).unwrap();
        assert!(!db.table_exists("orders"));
        assert!(!db.index_exists("idx_order_no"));
        assert!(db.all_indexes().is_empty());
        db.checkpoint().unwrap();
    }
    run_pax_inspect_verify(&dir);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn secondary_index_unique_nulls_and_cross_txn_write_conflict() {
    let dir = temp_dir("unique_nulls");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let tid = db
        .create_table(
            "profiles",
            vec![ColumnDef::new("handle", DataType::VarChar, true)],
        )
        .unwrap();
    let _idx = db.create_index("idx_handle", tid, vec![0], true).unwrap();

    // Multiple NULLs are distinct in UNIQUE indexes
    {
        let mut t = db.begin_txn();
        t.insert(tid, vec![Value::Null]).unwrap();
        t.insert(tid, vec![Value::Null]).unwrap();
        t.commit().unwrap();
    }

    // Two concurrent transactions inserting the same unique non-NULL key: second gets WriteConflict
    let mut t1 = db.begin_txn();
    let mut t2 = db.begin_txn();
    t1.insert(tid, vec![Value::VarChar("ada".into())]).unwrap();
    assert!(matches!(
        t2.insert(tid, vec![Value::VarChar("ada".into())]),
        Err(Error::WriteConflict { .. })
    ));
    t1.commit().unwrap();
    // Even after t1 commits, t2's older snapshot still gets WriteConflict
    assert!(matches!(
        t2.insert(tid, vec![Value::VarChar("ada".into())]),
        Err(Error::WriteConflict { .. })
    ));
    t2.abort().unwrap();

    // A fresh snapshot sees t1's committed row -> UniqueViolation
    let mut t3 = db.begin_txn();
    assert!(matches!(
        t3.insert(tid, vec![Value::VarChar("ada".into())]),
        Err(Error::UniqueViolation { .. })
    ));
    // And t3 is still usable after a clean UniqueViolation!
    let r = t3
        .insert(tid, vec![Value::VarChar("grace".into())])
        .unwrap();
    assert!(r > RowId(0));
    t3.commit().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
}

/// F2: a failed index build must not release its identity, and recovery must never let the
/// abandoned build's split records redirect the replacement index's root.
#[test]
fn failed_index_build_keeps_its_identity_and_never_redirects_a_later_index() {
    for retry_name in ["small", "bad"] {
        let dir = temp_dir(&format!("id_reuse_{retry_name}"));
        let cfg = DbConfig {
            page_size: 8192,
            buffer_pool_pages: 32,
            sync_on_commit: true,
            ..Default::default()
        };

        let (tid, base_id, retry_id) = {
            let db = Database::open(&dir, cfg.clone()).unwrap();
            let tid = db
                .create_table(
                    "wide",
                    vec![
                        ColumnDef::new("k", DataType::VarChar, false),
                        ColumnDef::new("n", DataType::Int64, false),
                    ],
                )
                .unwrap();

            // 50 wide keys force multiple backfill splits; the last duplicates the first so
            // the UNIQUE backfill fails only after the tree has grown and been logged.
            let mut txn = db.begin_txn();
            for i in 0..50i64 {
                let key = if i == 49 { 0 } else { i };
                txn.insert(
                    tid,
                    vec![
                        Value::VarChar(format!("{key:04}-{}", "w".repeat(800))),
                        Value::Int64(i),
                    ],
                )
                .unwrap();
            }
            txn.commit().unwrap();

            // A successful index first, so the identity the failed build consumes is known.
            let base_id = db.create_index("base_n", tid, vec![1], false).unwrap();

            let err = db.create_index("bad", tid, vec![0], true).unwrap_err();
            assert!(
                matches!(err, Error::UniqueViolation { .. }),
                "expected the duplicate wide key to fail the backfill, got {err:?}"
            );
            assert!(!db.index_exists("bad"));

            let retry_id = db.create_index(retry_name, tid, vec![1], false).unwrap();

            let txn = db.begin_txn();
            let rids = txn.index_get(retry_id, &[Value::Int64(42)]).unwrap();
            assert_eq!(rids.len(), 1);
            assert_eq!(
                txn.get(tid, rids[0]).unwrap().unwrap().values[1],
                Value::Int64(42)
            );
            drop(txn);
            // Simulate a crash: no checkpoint, so the abandoned build's WAL is still replayed.
            (tid, base_id, retry_id)
        };

        {
            let db = Database::open(&dir, cfg.clone())
                .unwrap_or_else(|err| panic!("reopen after the abandoned build failed: {err:?}"));
            assert!(!db.index_exists("bad") || retry_name == "bad");
            let recovered = db.index_by_name(retry_name).unwrap();
            assert_eq!(recovered.index_id, retry_id);
            let txn = db.begin_txn();
            for n in [0i64, 42, 49] {
                let rids = txn
                    .index_get(retry_id, &[Value::Int64(n)])
                    .unwrap_or_else(|err| {
                        panic!("recovered index lookup for key {n} failed: {err:?}")
                    });
                assert_eq!(rids.len(), 1, "key {n} lost after recovery");
                assert_eq!(
                    txn.get(tid, rids[0]).unwrap().unwrap().values[1],
                    Value::Int64(n)
                );
            }
            drop(txn);
            db.checkpoint().unwrap();

            // The abandoned build consumed an identity that must never be handed out again.
            assert!(
                retry_id.0 >= base_id.0 + 2,
                "the replacement index ({retry_id:?}) reused the abandoned build's identity \
                 (base {base_id:?})"
            );
        }
        run_pax_inspect_verify(&dir);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// F2: an index removed together with its table must not release its identity either, so a
/// replacement index created after reopening cannot inherit the dropped index's split records.
#[test]
fn index_dropped_with_its_table_keeps_its_identity_across_reopen() {
    let dir = temp_dir("drop_table_id_reuse");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };

    let dropped_id = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table("wide", vec![ColumnDef::new("k", DataType::VarChar, false)])
            .unwrap();
        let idx = db.create_index("wide_k", tid, vec![0], false).unwrap();
        let mut txn = db.begin_txn();
        for i in 0..50i64 {
            txn.insert(
                tid,
                vec![Value::VarChar(format!("{i:04}-{}", "w".repeat(800)))],
            )
            .unwrap();
        }
        txn.commit().unwrap();
        db.drop_table("wide").unwrap();
        // Crash before any checkpoint: the dropped index's split records survive in the WAL.
        idx
    };

    let replacement_id = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert!(!db.table_exists("wide"));
        let tid = db
            .create_table("small", vec![ColumnDef::new("n", DataType::Int64, false)])
            .unwrap();
        let idx = db.create_index("small_n", tid, vec![0], false).unwrap();
        let mut txn = db.begin_txn();
        txn.insert(tid, vec![Value::Int64(42)]).unwrap();
        txn.commit().unwrap();
        idx
    };

    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db.table_id("small").unwrap();
        let txn = db.begin_txn();
        let rids = txn
            .index_get(replacement_id, &[Value::Int64(42)])
            .unwrap_or_else(|err| panic!("replacement index lookup failed after reopen: {err:?}"));
        assert_eq!(rids.len(), 1, "replacement index lost its only key");
        assert_eq!(
            txn.get(tid, rids[0]).unwrap().unwrap().values[0],
            Value::Int64(42)
        );
        drop(txn);
        db.checkpoint().unwrap();

        assert_ne!(
            replacement_id, dropped_id,
            "a replacement index reused the identity of an index dropped with its table"
        );
    }
    run_pax_inspect_verify(&dir);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F4: a `CREATE INDEX` that cannot fit in the catalog page must publish nothing — no
/// metadata, no constraint enforcement, no page leak — and must leave checkpointing possible.
#[test]
fn catalog_full_create_index_publishes_nothing_and_leaves_the_database_usable() {
    let dir = temp_dir("catalog_full");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };

    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table("t", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    let first = txn.insert(tid, vec![Value::Int64(7)]).unwrap();
    txn.commit().unwrap();

    let before = db.stats().total_pages_allocated;
    let indexes_before = db.all_indexes();
    // An otherwise valid name that cannot fit in the single 8 KiB catalog page.
    let huge = "x".repeat(9_000);
    let err = db
        .create_index(huge.clone(), tid, vec![0], true)
        .unwrap_err();
    assert!(
        matches!(err, Error::PageFull { .. }),
        "expected a catalog capacity failure, got {err:?}"
    );

    assert!(!db.index_exists(&huge));
    assert_eq!(db.all_indexes(), indexes_before);
    assert_eq!(
        db.stats().total_pages_allocated,
        before,
        "a failed index creation staged pages that were never reclaimed"
    );

    // The phantom index must not enforce uniqueness, and the catalog must stay serializable.
    let mut txn = db.begin_txn();
    let second = txn.insert(tid, vec![Value::Int64(7)]).unwrap();
    txn.commit().unwrap();
    db.checkpoint().unwrap();

    // A later ordinary index still works and reuses the identity space cleanly.
    let ok_idx = db.create_index("t_n", tid, vec![0], false).unwrap();
    let txn = db.begin_txn();
    let mut rids = txn.index_get(ok_idx, &[Value::Int64(7)]).unwrap();
    rids.sort();
    assert_eq!(rids, vec![first, second]);
    drop(txn);
    db.checkpoint().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.index_exists(&huge));
    assert!(reopened.index_exists("t_n"));
    drop(reopened);
    run_pax_inspect_verify(&dir);
    let _ = std::fs::remove_dir_all(&dir);
}

fn pax_inspect_summary(dir: &Path) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_pax-inspect"))
        .arg(dir)
        .arg("summary")
        .output()
        .expect("failed to execute pax-inspect");
    assert!(
        out.status.success(),
        "pax-inspect summary failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Parse `height=N` for one named index out of `pax-inspect summary`.
fn index_height(summary: &str, index_name: &str) -> usize {
    let line = summary
        .lines()
        .find(|l| l.contains(&format!("index '{index_name}'")))
        .unwrap_or_else(|| panic!("index '{index_name}' missing from summary:\n{summary}"));
    let height = line
        .split("height=")
        .nth(1)
        .and_then(|rest| rest.split(',').next())
        .unwrap_or_else(|| panic!("no height in {line}"));
    height.trim().parse().expect("height must be a number")
}

/// T5: the test named "multi_level" uses ~60-byte keys and never asserts the tree's height, so
/// it does not prove that parent insertion and root growth work beyond a root-plus-leaves tree.
///
/// This drives the workload the audit's independent probe used — wide randomized keys on 8 KiB
/// pages with a small buffer pool — asserts at least two internal levels, and then checks every
/// key, an indexed range, indexed deletes, vacuum and two reopens.
#[test]
fn deep_secondary_index_asserts_root_height_and_survives_maintenance() {
    let dir = temp_dir("deep_height");
    let cfg = DbConfig {
        page_size: 8192,
        // Small enough that the build must evict and re-fetch index pages.
        buffer_pool_pages: 16,
        sync_on_commit: false,
        ..Default::default()
    };
    const ROWS: i64 = 1_000;

    // A cheap deterministic shuffle so insertion order is not already sorted.
    let key_for = |i: i64| {
        let scrambled = (i * 7919) % ROWS;
        format!("{scrambled:06}-{}", "w".repeat(800))
    };

    let (tid, idx) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "wide",
                vec![
                    ColumnDef::new("k", DataType::VarChar, false),
                    ColumnDef::new("n", DataType::Int64, false),
                ],
            )
            .unwrap();
        let idx = db.create_index("wide_k", tid, vec![0], true).unwrap();
        for batch in 0..10 {
            let mut txn = db.begin_txn();
            for i in 0..ROWS / 10 {
                let row = batch * (ROWS / 10) + i;
                txn.insert(tid, vec![Value::VarChar(key_for(row)), Value::Int64(row)])
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        db.checkpoint().unwrap();
        (tid, idx)
    };

    let summary = pax_inspect_summary(&dir);
    let height = index_height(&summary, "wide_k");
    assert!(
        height >= 3,
        "a {ROWS}-row wide-key index should have at least two internal levels, got height={height}\n{summary}"
    );

    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let txn = db.begin_txn();
        for row in 0..ROWS {
            let key = Value::VarChar(key_for(row));
            let rids = txn.index_get(idx, std::slice::from_ref(&key)).unwrap();
            assert_eq!(rids.len(), 1, "key for row {row} missing after reopen");
            assert_eq!(
                txn.get(tid, rids[0]).unwrap().unwrap().values[1],
                Value::Int64(row)
            );
        }
        drop(txn);

        // Delete half the rows through the index, then vacuum and checkpoint.
        let mut txn = db.begin_txn();
        for row in 0..ROWS {
            if row % 2 == 0 {
                let key = Value::VarChar(key_for(row));
                let rids = txn.index_get(idx, std::slice::from_ref(&key)).unwrap();
                assert!(txn.delete(tid, rids[0]).unwrap());
            }
        }
        txn.commit().unwrap();
        db.vacuum(tid).unwrap();
        db.checkpoint().unwrap();
    }
    run_pax_inspect_verify(&dir);

    {
        let db = Database::open(&dir, cfg).unwrap();
        let txn = db.begin_txn();
        let mut live = 0usize;
        for row in 0..ROWS {
            let key = Value::VarChar(key_for(row));
            let rids = txn.index_get(idx, std::slice::from_ref(&key)).unwrap();
            // Index candidates may be stale; the visible base row is the authority.
            let visible: Vec<_> = rids
                .into_iter()
                .filter(|&rid| txn.get(tid, rid).unwrap().is_some())
                .collect();
            if row % 2 == 0 {
                assert!(visible.is_empty(), "deleted row {row} is still visible");
            } else {
                assert_eq!(visible.len(), 1, "surviving row {row} lost its candidate");
                live += 1;
            }
        }
        assert_eq!(live, (ROWS / 2) as usize);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// F4 / T4: plain `create_table` shares the validated publication helper, so a catalog that
/// cannot hold the new table must leave no table and no allocated pages behind either.
#[test]
fn catalog_full_create_table_publishes_nothing() {
    let dir = temp_dir("catalog_full_plain_table");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();

    let before_pages = db.stats().total_pages_allocated;
    let huge = "w".repeat(9_000);
    let err = db
        .create_table(
            huge.clone(),
            vec![ColumnDef::new("n", DataType::Int64, false)],
        )
        .unwrap_err();
    assert!(
        matches!(err, Error::PageFull { .. }),
        "expected a catalog capacity failure, got {err:?}"
    );
    assert!(!db.table_exists(&huge));
    assert!(db.list_tables().is_empty());
    assert_eq!(
        db.stats().total_pages_allocated,
        before_pages,
        "a failed table creation staged pages that were never reclaimed"
    );

    db.checkpoint().unwrap();
    let tid = db
        .create_table("ok", vec![ColumnDef::new("n", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    txn.insert(tid, vec![Value::Int64(1)]).unwrap();
    txn.commit().unwrap();
    db.checkpoint().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.table_exists(&huge));
    assert!(reopened.table_exists("ok"));
    drop(reopened);
    run_pax_inspect_verify(&dir);
    let _ = std::fs::remove_dir_all(&dir);
}

/// F4 / T4: `create_table_with_indexes` promises atomic creation, so a catalog that cannot hold
/// the new table and its indexes must leave no table, no index and no allocated pages behind.
#[test]
fn catalog_full_create_table_with_indexes_publishes_nothing() {
    let dir = temp_dir("catalog_full_table");
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 32,
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();

    let before_pages = db.stats().total_pages_allocated;
    let huge = "y".repeat(9_000);
    let err = db
        .create_table_with_indexes(
            "wide_catalog",
            vec![ColumnDef::new("n", DataType::Int64, false)],
            vec![(huge.clone(), vec![0], true, false)],
        )
        .unwrap_err();
    assert!(
        matches!(err, Error::PageFull { .. }),
        "expected a catalog capacity failure, got {err:?}"
    );

    assert!(!db.table_exists("wide_catalog"));
    assert!(!db.index_exists(&huge));
    assert!(db.all_indexes().is_empty());
    assert_eq!(
        db.stats().total_pages_allocated,
        before_pages,
        "a failed atomic creation staged pages that were never reclaimed"
    );

    // The database must remain fully usable, including checkpointing its catalog.
    db.checkpoint().unwrap();
    let (tid, index_ids) = db
        .create_table_with_indexes(
            "ok",
            vec![ColumnDef::new("n", DataType::Int64, false)],
            vec![("ok_n".into(), vec![0], true, false)],
        )
        .unwrap();
    let mut txn = db.begin_txn();
    let rid = txn.insert(tid, vec![Value::Int64(3)]).unwrap();
    txn.commit().unwrap();
    let txn = db.begin_txn();
    assert_eq!(
        txn.index_get(index_ids[0], &[Value::Int64(3)]).unwrap(),
        vec![rid]
    );
    drop(txn);
    db.checkpoint().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(!reopened.table_exists("wide_catalog"));
    assert!(reopened.table_exists("ok"));
    assert!(reopened.index_exists("ok_n"));
    drop(reopened);
    run_pax_inspect_verify(&dir);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Specification FI-18: entries are added in their order, so the pages of an index that does not fit
/// into the pool are not written again and again.
#[test]
fn building_a_large_index_writes_its_pages_about_once_and_stats_count_every_write() {
    const ROWS: i64 = 20_000;
    let dir = temp_dir("bytes_written");
    let mut cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 16,
        sync_on_commit: false,
        ..Default::default()
    };
    // It could write pages between two looks at the statistics.
    cfg.hint_sweeper.enabled = false;
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let t = db
        .create_table("t", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();
    let mut txn = db.begin_txn();
    for i in 0..ROWS {
        // Has no common factor with `ROWS`, so every key occurs once, far from the ones before it.
        txn.insert(t, vec![Value::Int64(i * 7_919 % ROWS)]).unwrap();
    }
    txn.commit().unwrap();
    db.checkpoint().unwrap();

    let size = || std::fs::metadata(dir.join("data.pax")).unwrap().len();
    let (size_before, before) = (size(), db.stats().data_bytes_written);
    assert!(before >= size_before, "{before} < {size_before}");
    db.create_index("t_k", t, vec![0], false).unwrap();
    db.checkpoint().unwrap();
    let written = db.stats().data_bytes_written - before;
    let grown = size() - size_before;
    assert_eq!(written % 8192, 0);
    assert!(grown > 3 * 16 * 8192, "{grown} fits into the pool");
    assert!(
        (grown..2 * grown).contains(&written),
        "{written} written for {grown}"
    );

    // A page counts each time.
    let (size_before, before) = (size(), db.stats().data_bytes_written);
    for k in 0..10 {
        let mut txn = db.begin_txn();
        txn.update(t, RowId(1), &[(0, Value::Int64(-k))]).unwrap();
        txn.commit().unwrap();
        db.checkpoint().unwrap();
    }
    let again = db.stats().data_bytes_written - before;
    let grown = size() - size_before;
    assert!(again >= 10 * 8192 && grown < 10 * 8192, "{again}, {grown}");

    // Only what this open writes counts, and nothing has changed since the checkpoint.
    drop(db);
    let db = Database::open(&dir, cfg).unwrap();
    let opened = db.stats().data_bytes_written;
    assert!(opened < written, "{opened} written by opening");
    let txn = db.begin_txn();
    assert!(txn.get(t, RowId(1)).unwrap().is_some());
    txn.commit().unwrap();
    assert_eq!(db.stats().data_bytes_written, opened);
    println!("{written} bytes written for an index of {grown}");
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
