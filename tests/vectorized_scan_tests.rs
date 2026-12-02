//! Tests for Arrow vectorized scans, projection, NULL handling,
//! Arrow compute predicates/aggregations, range scans, and `ALTER TABLE ADD COLUMN` schema evolution.

use arrow_array::{Array, Int64Array, StringViewArray};

use fdb::{
    ColumnDef, ColumnPredicate, DataType, Database, DbConfig, RowId, Value, aggregate_f64_batches,
    aggregate_i64_batches,
};

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn vectorized_arrow_scans_predicates_aggregations_and_range_trim() {
    let dir = test_dir("vec_scan");
    let db = Database::open(
        &dir,
        DbConfig {
            page_size: 16_384,
            buffer_pool_pages: 64,
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();

    let tid = db
        .create_table(
            "metrics",
            vec![
                ColumnDef::new("host", DataType::VarChar, false),
                ColumnDef::new("cpu", DataType::Float64, true),
                ColumnDef::new("bytes", DataType::Int64, true),
                ColumnDef::new("ok", DataType::Bool, false),
            ],
        )
        .unwrap();

    let mut rids = Vec::new();
    let mut expected_count = 0u64;
    let mut expected_sum_bytes = 0i64;
    let mut expected_sum_cpu = 0.0f64;

    {
        let mut txn = db.begin_txn();
        for i in 0..600i64 {
            let ok = i % 3 != 0;
            let cpu = if i % 10 == 0 {
                Value::Null
            } else {
                Value::Float64((i % 100) as f64 * 0.5)
            };
            let bytes = if i % 15 == 0 {
                Value::Null
            } else {
                Value::Int64(i * 10)
            };
            let host = if i % 2 == 0 {
                format!("h-{i}") // inline <= 12B
            } else {
                format!("prod-us-east-node-{i:04}") // heap > 12B
            };
            if ok && i >= 100 && i < 450 {
                if let Value::Int64(b) = bytes {
                    expected_count += 1;
                    expected_sum_bytes += b;
                }
                if let Value::Float64(c) = cpu {
                    expected_sum_cpu += c;
                }
            }
            let rid = txn
                .insert(tid, vec![Value::VarChar(host), cpu, bytes, Value::Bool(ok)])
                .unwrap();
            rids.push(rid);
        }
        txn.commit().unwrap();
    }

    // Range scan [rids[100]..rids[450]) projected to [bytes (2), ok (3)]
    let txn = db.begin_txn();
    let batches = txn
        .scan_arrow(
            tid,
            rids[100]..rids[450],
            Some(&[2, 3]),
            false,
            false,
        )
        .unwrap();
    let pred_ok = ColumnPredicate::Eq {
        col: 1,
        value: Value::Bool(true),
    };
    let agg_bytes = aggregate_i64_batches(&batches, 0, Some(&pred_ok)).unwrap();
    assert_eq!(agg_bytes.count, expected_count);
    assert_eq!(agg_bytes.sum_i64, expected_sum_bytes);

    // Projected [cpu (1), ok (3)]
    let batches_cpu = txn
        .scan_arrow(tid, rids[100]..rids[450], Some(&[1, 3]), false, false)
        .unwrap();
    let agg_cpu = aggregate_f64_batches(&batches_cpu, 0, Some(&pred_ok)).unwrap();
    assert!((agg_cpu.sum_f64 - expected_sum_cpu).abs() < 1e-6);

    // StringView predicate on host column
    let all_hosts = txn.scan_all_arrow(tid, Some(&[0])).unwrap();
    let host_pred = ColumnPredicate::Eq {
        col: 0,
        value: Value::VarChar("prod-us-east-node-0123".into()),
    };
    let mut matched = 0usize;
    for b in &all_hosts {
        let dense = b.filter_with_predicate(&host_pred).unwrap();
        if dense.num_rows() > 0 {
            let sv = dense.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(sv.value(0), "prod-us-east-node-0123");
            matched += dense.num_rows();
        }
    }
    assert_eq!(matched, 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn schema_evolution_add_column_reads_old_and_new_pax_pages() {
    let dir = test_dir("schema_evo");
    let cfg = DbConfig { sync_on_commit: false, ..Default::default() };
    let db = Database::open(&dir, cfg.clone()).unwrap();

    let tid = db
        .create_table(
            "users",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("name", DataType::VarChar, false),
            ],
        )
        .unwrap();

    // Insert v1 rows
    let r_old = {
        let mut txn = db.begin_txn();
        let r = txn
            .insert(tid, vec![Value::Int64(1), Value::VarChar("Alice".into())])
            .unwrap();
        txn.commit().unwrap();
        r
    };

    // ALTER TABLE ADD COLUMN tier INT64 NOT NULL DEFAULT 7, bio VARCHAR NULL
    let v2 = db
        .alter_table_add_column(
            tid,
            ColumnDef::new("tier", DataType::Int64, false).with_default(Value::Int64(7)),
        )
        .unwrap();
    assert_eq!(v2, 2);
    let v3 = db
        .alter_table_add_column(tid, ColumnDef::new("bio", DataType::VarChar, true))
        .unwrap();
    assert_eq!(v3, 3);

    // Reading old-version PAX page before any write must seamlessly return defaults & NULL!
    {
        let txn = db.begin_txn();
        let row = txn.get(tid, r_old).unwrap().unwrap();
        assert_eq!(
            row.values,
            vec![
                Value::Int64(1),
                Value::VarChar("Alice".into()),
                Value::Int64(7),
                Value::Null,
            ]
        );
        // Also via zero-copy Arrow scan!
        let batches = txn.scan_arrow(tid, RowId(0)..RowId(u64::MAX), None, false, false).unwrap();
        let dense = batches[0].filter_visible().unwrap();
        let tiers = dense.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(tiers.value(0), 7);
        assert!(dense.column(3).is_null(0));
    }

    // Inserting a v3 row lazily upgrades the PAX page to schema v3!
    let r_new = {
        let mut txn = db.begin_txn();
        let r = txn
            .insert(
                tid,
                vec![
                    Value::Int64(2),
                    Value::VarChar("Bob".into()),
                    Value::Int64(42),
                    Value::VarChar("engineer working on PAX B+ trees".into()),
                ],
            )
            .unwrap();
        txn.commit().unwrap();
        r
    };

    // Crash reopen and verify both old-migrated and new rows survive!
    drop(db);
    let db2 = Database::open(&dir, cfg).unwrap();
    let txn = db2.begin_txn();
    assert_eq!(
        txn.get(tid, r_old).unwrap().unwrap().values[2],
        Value::Int64(7)
    );
    assert_eq!(
        txn.get(tid, r_new).unwrap().unwrap().values[2],
        Value::Int64(42)
    );
    assert_eq!(
        txn.get(tid, r_new).unwrap().unwrap().values[3],
        Value::VarChar("engineer working on PAX B+ trees".into())
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scans_materialize_only_the_requested_visible_rows() {
    let dir = test_dir("dense_scan");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let tid = db
        .create_table(
            "labels",
            vec![ColumnDef::new("text", DataType::VarChar, true)],
        )
        .unwrap();
    let mut writer = db.begin_txn();
    let first = writer
        .insert(
            tid,
            vec![Value::VarChar("first long inline-page value".into())],
        )
        .unwrap();
    let second = writer
        .insert(
            tid,
            vec![Value::VarChar("second long inline-page value".into())],
        )
        .unwrap();
    writer.commit().unwrap();

    let reader = db.begin_txn();
    let range = first..second;
    let batches = reader
        .scan_arrow(tid, range.clone(), Some(&[0]), false, false)
        .unwrap();
    let batch = batches[0].filter_visible().unwrap();
    let text = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        text.iter().collect::<Vec<_>>(),
        vec![Some("first long inline-page value")]
    );
    assert_eq!(
        text.data_buffers()
            .iter()
            .map(|buf| buf.len())
            .sum::<usize>(),
        text.value(0).len()
    );

    let empty_projection = reader
        .scan_arrow(tid, range, Some(&[]), false, false)
        .unwrap();
    let batch = empty_projection[0].filter_visible().unwrap();
    assert_eq!((batch.num_rows(), batch.num_columns()), (1, 0));
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
