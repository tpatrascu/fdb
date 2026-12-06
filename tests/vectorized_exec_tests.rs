//! End-to-end integration tests for Phase 3 in-memory vectorized push pipelines:
//! - Parallel (`worker_threads = 4`) vs single-thread (`worker_threads = 1`) equivalence across
//!   multi-leaf tables (scans, filters, projections, all join kinds, hash aggregates, distinct,
//!   union/intersect/except, sort, fused O(k) TopK, windows, shared CTEs, correlated subqueries).
//! - Lazy streaming via `SqlSession::execute_stream*` / `SqlBatchStream`, RAII `ReadOnlyGuard`
//!   MVCC GC-horizon reclamation on early drop / mid-stream error / cancel, explicit `BEGIN`
//!   transaction snapshot visibility, and `ExecutionStats` reporting.
//! - Long overflow `Utf8View`/`BinaryView` strings, `total_cmp` floats, checked integer
//!   boundaries, and vectorized `EXPLAIN` output.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::sql::types::append_record_batch_rows;
use fdb::{
    Database, DbConfig, Error, ExecutionConfig, OrdValue, RowId, SqlResult, SqlSession, Value,
};

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(0);

fn temp_dir(prefix: &str) -> PathBuf {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "fdb_vec_exec_{prefix}_{}_{}",
        std::process::id(),
        id
    ));
    let _ = std::fs::remove_dir_all(&path);
    path
}

fn open_db(path: &PathBuf, worker_threads: usize, target_batch_size: usize) -> Arc<Database> {
    Arc::new(
        Database::open(
            path,
            DbConfig {
                sync_on_commit: false,
                page_size: 8192,
                exec: ExecutionConfig {
                    worker_threads,
                    target_batch_size,
                    cursor_chunk_leaves: 2,
                    ..ExecutionConfig::default()
                },
                ..DbConfig::default()
            },
        )
        .expect("open db"),
    )
}

#[test]
fn database_open_rejects_zero_execution_sizes_before_creating_directory() {
    let defaults = ExecutionConfig::default();
    let cases = [
        (
            "worker_threads",
            ExecutionConfig {
                worker_threads: 0,
                ..defaults.clone()
            },
        ),
        (
            "target_batch_size",
            ExecutionConfig {
                target_batch_size: 0,
                ..defaults.clone()
            },
        ),
        (
            "cursor_chunk_leaves",
            ExecutionConfig {
                cursor_chunk_leaves: 0,
                ..defaults
            },
        ),
    ];
    for (field, exec) in cases {
        let path = temp_dir(field);
        let result = Database::open(
            &path,
            DbConfig {
                exec,
                ..DbConfig::default()
            },
        );
        assert!(matches!(
            result,
            Err(Error::InvalidConfig(message)) if message.contains(field)
        ));
        assert!(!path.exists());
    }
}

fn query_rows(res: SqlResult) -> Vec<Vec<Value>> {
    match res {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected SqlResult::Query, got {other:?}"),
    }
}

fn sorted_rows(mut rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    rows.sort_by(|a, b| {
        let ka: Vec<OrdValue> = a.iter().cloned().map(OrdValue).collect();
        let kb: Vec<OrdValue> = b.iter().cloned().map(OrdValue).collect();
        ka.cmp(&kb)
    });
    rows
}

fn seed_multi_leaf_schema(s: &mut SqlSession) {
    s.execute(
        "CREATE TABLE orders (
            id INT NOT NULL PRIMARY KEY,
            cust_id INT NOT NULL,
            region VARCHAR NOT NULL,
            amount BIGINT,
            price DOUBLE,
            note VARCHAR
        )",
    )
    .unwrap();
    s.execute(
        "CREATE TABLE customers (
            id INT NOT NULL PRIMARY KEY,
            name VARCHAR NOT NULL,
            tier VARCHAR,
            credit BIGINT
        )",
    )
    .unwrap();
    s.execute(
        "CREATE TABLE refunds (
            order_id INT NOT NULL,
            reason VARCHAR NOT NULL
        )",
    )
    .unwrap();

    // Seed 120 customers (including some NULL tiers & long >12B overflow strings).
    s.execute("BEGIN").unwrap();
    let ins_c = s
        .prepare("INSERT INTO customers VALUES ($1, $2, $3, $4)")
        .unwrap();
    for cid in 1..=120i32 {
        let name = if cid % 3 == 0 {
            format!("customer_with_long_overflow_name_{cid:04}_end")
        } else {
            format!("c{cid}")
        };
        let tier = match cid % 5 {
            0 => Value::Null,
            1 => Value::VarChar("gold".into()),
            2 => Value::VarChar("silver_tier_extended_label".into()),
            3 => Value::VarChar("bronze".into()),
            _ => Value::VarChar("platinum_vip_member".into()),
        };
        let credit = if cid % 11 == 0 {
            Value::Null
        } else {
            Value::Int64(i64::from(cid) * 100)
        };
        s.execute_prepared(
            &ins_c,
            &[Value::Int32(cid), Value::VarChar(name), tier, credit],
        )
        .unwrap();
    }
    s.execute("COMMIT").unwrap();

    // Seed 900 orders across 4KB pages so the B+ tree spans many leaf pages / morsels.
    s.execute("BEGIN").unwrap();
    let ins_o = s
        .prepare("INSERT INTO orders VALUES ($1, $2, $3, $4, $5, $6)")
        .unwrap();
    let regions = [
        "north_region_long_payload",
        "south",
        "east_atlantic_zone",
        "west",
        "central_hub_overflow_string",
    ];
    for oid in 1..=900i32 {
        // Include some unmatched cust_ids (> 120) to exercise LEFT/ANTI/NOT EXISTS.
        let cust_id = (oid % 135) + 1;
        let region = regions[(oid as usize) % regions.len()];
        let amount = if oid % 17 == 0 {
            Value::Null
        } else {
            Value::Int64(i64::from((oid * 37) % 1000) - 200)
        };
        let price = match oid % 23 {
            0 => Value::Null,
            1 => Value::Float64(-0.0),
            2 => Value::Float64(0.0),
            _ => Value::Float64(f64::from((oid * 13) % 500) / 4.0),
        };
        let note = if oid % 19 == 0 {
            Value::Null
        } else if oid % 2 == 0 {
            Value::VarChar(format!(
                "long_overflow_order_description_payload_{oid:05}_padding_bytes_xyz"
            ))
        } else {
            Value::VarChar(format!("n{oid}"))
        };
        s.execute_prepared(
            &ins_o,
            &[
                Value::Int32(oid),
                Value::Int32(cust_id),
                Value::VarChar(region.into()),
                amount,
                price,
                note,
            ],
        )
        .unwrap();
    }
    s.execute("COMMIT").unwrap();

    // Seed 150 refunds (including duplicates for set-op & semi-join coverage).
    s.execute("BEGIN").unwrap();
    let ins_r = s.prepare("INSERT INTO refunds VALUES ($1, $2)").unwrap();
    for i in 1..=150i32 {
        let oid = (i * 5) % 900 + 1;
        let reason = if i % 2 == 0 {
            "damaged_in_transit_long_reason"
        } else {
            "dup"
        };
        s.execute_prepared(&ins_r, &[Value::Int32(oid), Value::VarChar(reason.into())])
            .unwrap();
    }
    s.execute("COMMIT").unwrap();
}

#[test]
fn parallel_four_workers_matches_single_thread_across_all_sql_operators() {
    let dir1 = temp_dir("par_vs_seq_1");
    let dir4 = temp_dir("par_vs_seq_4");

    let db1 = open_db(&dir1, 1, 64);
    let db4 = open_db(&dir4, 4, 64);

    let mut s1 = SqlSession::new(Arc::clone(&db1));
    let mut s4 = SqlSession::new(Arc::clone(&db4));
    seed_multi_leaf_schema(&mut s1);
    seed_multi_leaf_schema(&mut s4);

    // Confirm the orders table spans multiple PAX morsels so parallel execution actually fans out.
    let orders_tid = db4.table_id("orders").unwrap();
    let morsels = db4
        .split_table_morsels(orders_tid, RowId(0)..RowId(u64::MAX), 4)
        .unwrap();
    assert!(
        morsels.morsels.len() >= 4,
        "expected >= 4 morsels for parallel test, got {}",
        morsels.morsels.len()
    );

    // (sql, ordered: bool) — ordered queries must match exact row order; unordered queries
    // match as multisets.
    let cases: &[(&str, bool)] = &[
        // 1. Filtered scan + expressions + LIKE over inline & overflow Utf8View strings + CASE
        (
            "SELECT id, UPPER(region), CASE WHEN amount IS NULL THEN -9999 WHEN amount > 300 THEN amount * 2 ELSE amount + 1 END
             FROM orders
             WHERE (note LIKE '%overflow%' OR region ILIKE 'SOUTH') AND id % 3 != 0
             ORDER BY id",
            true,
        ),
        // 2. HashAggregate grouped + COUNT(DISTINCT) + SUM + AVG + MIN + MAX + HAVING
        (
            "SELECT region, COUNT(*), COUNT(amount), COUNT(DISTINCT cust_id), SUM(amount), MIN(amount), MAX(amount), AVG(price)
             FROM orders
             GROUP BY region
             HAVING COUNT(*) > 50
             ORDER BY region",
            true,
        ),
        // 3. Ungrouped HashAggregate over non-empty and empty filter
        (
            "SELECT COUNT(*), COUNT(amount), SUM(amount), MIN(price), MAX(price) FROM orders WHERE id > 100",
            false,
        ),
        (
            "SELECT COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM orders WHERE id < 0",
            false,
        ),
        // 4. INNER & LEFT HashJoin (multi-way)
        (
            "SELECT o.id, c.name, c.tier, o.amount
             FROM orders o
             LEFT JOIN customers c ON o.cust_id = c.id
             WHERE o.id <= 300
             ORDER BY o.id",
            true,
        ),
        (
            "SELECT c.tier, COUNT(*), SUM(o.amount)
             FROM orders o
             JOIN customers c ON o.cust_id = c.id
             WHERE c.credit IS NOT NULL
             GROUP BY c.tier
             ORDER BY c.tier NULLS FIRST",
            true,
        ),
        // 5. Semi / Anti / Mark joins via EXISTS, NOT EXISTS, IN, NOT IN
        (
            "SELECT o.id, o.cust_id
             FROM orders o
             WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id)
             ORDER BY o.id",
            true,
        ),
        (
            "SELECT o.id
             FROM orders o
             WHERE NOT EXISTS (SELECT 1 FROM customers c WHERE c.id = o.cust_id)
             ORDER BY o.id",
            true,
        ),
        (
            "SELECT id, id IN (SELECT order_id FROM refunds) AS has_refund
             FROM orders
             WHERE id <= 150
             ORDER BY id",
            true,
        ),
        // 6. Scalar subquery (JoinKind::Single)
        (
            "SELECT c.id, c.name, (SELECT MAX(o.amount) FROM orders o WHERE o.cust_id = c.id) AS max_amt
             FROM customers c
             WHERE c.id <= 40
             ORDER BY c.id",
            true,
        ),
        // 7. Non-equi NestedLoopJoin
        (
            "SELECT c.id, COUNT(*)
             FROM customers c
             JOIN refunds r ON r.order_id < c.id * 2 AND r.order_id >= c.id
             WHERE c.id <= 25
             GROUP BY c.id
             ORDER BY c.id",
            true,
        ),
        // 8. DISTINCT + UNION + UNION ALL + INTERSECT + EXCEPT (Z-set Negate + Distinct)
        (
            "SELECT DISTINCT region, cust_id % 7 FROM orders ORDER BY region, cust_id % 7",
            true,
        ),
        (
            "SELECT cust_id FROM orders WHERE id <= 200
             EXCEPT
             SELECT id FROM customers WHERE id % 2 = 0
             ORDER BY cust_id",
            true,
        ),
        (
            "SELECT id FROM customers WHERE id <= 80
             INTERSECT
             SELECT cust_id FROM orders WHERE amount > 400
             ORDER BY id",
            true,
        ),
        (
            "SELECT id FROM customers WHERE id <= 20
             UNION
             SELECT cust_id FROM orders WHERE id <= 30
             ORDER BY id",
            true,
        ),
        // 9. Fused O(k) TopK (ORDER BY ... DESC NULLS FIRST LIMIT k OFFSET o)
        (
            "SELECT id, amount, price
             FROM orders
             ORDER BY amount DESC NULLS FIRST, price ASC NULLS LAST, id ASC
             LIMIT 25 OFFSET 10",
            true,
        ),
        (
            "SELECT id, amount
             FROM orders
             ORDER BY amount ASC NULLS LAST, id DESC
             LIMIT 15",
            true,
        ),
        // 10. Window functions (ranking, LAG/LEAD, FIRST/LAST_VALUE, running & sliding frames)
        (
            "SELECT id, region, amount,
                    ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST, id ASC),
                    RANK() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST),
                    DENSE_RANK() OVER (PARTITION BY region ORDER BY amount DESC NULLS LAST),
                    LAG(amount, 1, -1) OVER (PARTITION BY region ORDER BY id ASC),
                    LEAD(amount, 2) OVER (PARTITION BY region ORDER BY id ASC),
                    SUM(amount) OVER (PARTITION BY region ORDER BY id ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
                    AVG(price) OVER (PARTITION BY region ORDER BY id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
             FROM orders
             WHERE id <= 120
             ORDER BY id",
            true,
        ),
        // 11. Shared multi-reference CTE (CteSpool -> multiple SpoolSource consumers)
        (
            "WITH regional AS (
                SELECT region, COUNT(*) AS cnt, SUM(amount) AS total
                FROM orders
                WHERE amount IS NOT NULL
                GROUP BY region
             )
             SELECT a.region, a.cnt, a.total, b.avg_total
             FROM regional a
             CROSS JOIN (SELECT AVG(total) AS avg_total FROM regional) b
             WHERE a.total >= b.avg_total
             ORDER BY a.region",
            true,
        ),
    ];

    for (sql, ordered) in cases {
        let r1 = query_rows(
            s1.execute(sql)
                .unwrap_or_else(|e| panic!("seq failed on {sql}: {e}")),
        );
        let r4 = query_rows(
            s4.execute(sql)
                .unwrap_or_else(|e| panic!("par failed on {sql}: {e}")),
        );
        let stats4 = s4.last_exec_stats();
        assert!(
            stats4.pipelines_executed >= 1,
            "expected pipelines_executed >= 1 for {sql}"
        );
        if *ordered {
            assert_eq!(
                r1, r4,
                "ordered mismatch between 1-thread and 4-thread for:\n{sql}"
            );
        } else {
            assert_eq!(
                sorted_rows(r1),
                sorted_rows(r4),
                "unordered mismatch between 1-thread and 4-thread for:\n{sql}"
            );
        }
    }

    // Verify parameterized PreparedStatement reuse across calls under worker_threads = 4.
    let prep = s4
        .prepare(
            "SELECT o.id, o.amount
             FROM orders o
             JOIN customers c ON o.cust_id = c.id
             WHERE o.amount > $1 AND c.tier = $2
             ORDER BY o.id
             LIMIT $3",
        )
        .unwrap();
    let res_gold = query_rows(
        s4.execute_prepared(
            &prep,
            &[
                Value::Int64(400),
                Value::VarChar("gold".into()),
                Value::Int64(10),
            ],
        )
        .unwrap(),
    );
    let res_plat = query_rows(
        s4.execute_prepared(
            &prep,
            &[
                Value::Int64(100),
                Value::VarChar("platinum_vip_member".into()),
                Value::Int64(5),
            ],
        )
        .unwrap(),
    );
    assert_eq!(res_gold.len(), 10);
    assert_eq!(res_plat.len(), 5);
    assert_ne!(res_gold, res_plat);
    assert!(s4.last_exec_stats().rows_scanned > 0);
    assert!(s4.last_exec_stats().batches_processed > 0);

    drop(s1);
    drop(s4);
    drop(db1);
    drop(db4);
    let _ = std::fs::remove_dir_all(&dir1);
    let _ = std::fs::remove_dir_all(&dir4);
}

#[test]
fn zero_limit_skips_sql_input_in_materialized_and_streaming_execution() {
    let dir = temp_dir("zero_limit");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session.execute("CREATE TABLE t (x BIGINT)").unwrap();
    session.execute("INSERT INTO t VALUES (0), (1)").unwrap();

    let zero = [Value::Int64(0)];
    for (sql, params, optimize) in [
        ("SELECT 1 / x FROM t LIMIT $1 OFFSET 0", &zero[..], true),
        (
            "SELECT 1 / x FROM (VALUES (0)) AS v(x) LIMIT $1",
            &zero[..],
            true,
        ),
        ("SELECT 1 / x FROM t LIMIT 0", &[][..], false),
        (
            "SELECT 1 / x AS k FROM t ORDER BY k LIMIT $1 OFFSET 0",
            &zero[..],
            true,
        ),
        (
            "SELECT k FROM (SELECT DISTINCT 1 / x AS k FROM t) AS d LIMIT $1",
            &zero[..],
            true,
        ),
    ] {
        let stmt = if optimize {
            session.prepare(sql)
        } else {
            session.prepare_unoptimized(sql)
        }
        .unwrap();
        let rows = query_rows(
            session
                .execute_prepared(&stmt, params)
                .unwrap_or_else(|err| panic!("{sql}: {err}")),
        );
        assert!(rows.is_empty(), "{sql}");
        let stats = session.last_exec_stats();
        assert_eq!(stats.rows_scanned, 0, "{sql}");
        assert_eq!(stats.batches_processed, 0, "{sql}");

        let mut stream = session
            .execute_prepared_stream(&stmt, params)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert_eq!(stream.schema().fields().len(), 1, "{sql}");
        assert!(stream.next_batch().is_none(), "{sql}");
        assert_eq!(stream.stats().rows_scanned, 0, "{sql}");
        assert_eq!(stream.stats().batches_processed, 0, "{sql}");
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn zero_limit_preserves_empty_aggregates_and_shared_producers() {
    let dir = temp_dir("zero_limit_dag");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session.execute("CREATE TABLE t (x BIGINT)").unwrap();
    session.execute("INSERT INTO t VALUES (0), (1)").unwrap();

    let sql = "SELECT COUNT(*) FROM (
        SELECT DISTINCT 1 / x FROM t LIMIT $1 OFFSET 0
    ) AS d";
    let zero = [Value::Int64(0)];
    let rows = query_rows(session.execute_params(sql, &zero).unwrap());
    assert_eq!(rows, vec![vec![Value::Int64(0)]]);
    assert_eq!(session.last_exec_stats().rows_scanned, 0);

    // Both branches refer to the same spool. The live branch still needs its producer.
    let sql = "WITH c AS (SELECT DISTINCT x FROM t)
        (SELECT 1 / x FROM c LIMIT $1 OFFSET 0) UNION ALL SELECT x FROM c";
    let rows = query_rows(session.execute_params(sql, &zero).unwrap());
    assert_eq!(
        sorted_rows(rows),
        vec![vec![Value::Int64(0)], vec![Value::Int64(1)]]
    );

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn zero_limit_still_validates_offset() {
    let dir = temp_dir("zero_limit_offset");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session.execute("CREATE TABLE t (x BIGINT)").unwrap();
    session.execute("INSERT INTO t VALUES (0)").unwrap();

    let params = [Value::Int64(0), Value::Int64(-1)];
    for (sql, params) in [
        ("SELECT 1 / x FROM t LIMIT 0 OFFSET -1", &[][..]),
        ("SELECT 1 / x FROM t LIMIT $1 OFFSET $2", &params[..]),
        (
            "SELECT 1 / x AS k FROM t ORDER BY k LIMIT 0 OFFSET -1",
            &[][..],
        ),
        (
            "SELECT 1 / x AS k FROM t ORDER BY k LIMIT $1 OFFSET $2",
            &params[..],
        ),
    ] {
        assert!(
            matches!(session.execute_params(sql, params), Err(Error::SqlExec(err)) if err.contains("OFFSET must be non-negative")),
            "{sql}"
        );
        assert!(
            matches!(session.execute_stream_params(sql, params), Err(Error::SqlExec(err)) if err.contains("OFFSET must be non-negative")),
            "{sql}"
        );
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn execute_stream_early_drop_error_cancel_and_explicit_txn_visibility() {
    let dir = temp_dir("stream_mvcc");
    let db = open_db(&dir, 4, 64);
    let mut writer = SqlSession::new(Arc::clone(&db));
    let reader = SqlSession::new(Arc::clone(&db));

    writer
        .execute(
            "CREATE TABLE items (id INT NOT NULL, denom BIGINT NOT NULL, payload VARCHAR NOT NULL)",
        )
        .unwrap();
    let tid = db.table_id("items").unwrap();

    // Insert 700 rows with 80-byte payloads across multiple 4KB leaf pages so streaming yields
    // many 64-row batches. Row 500 has denom = 0 to trigger a deterministic mid-stream error.
    writer.execute("BEGIN").unwrap();
    let ins = writer
        .prepare("INSERT INTO items VALUES ($1, $2, $3)")
        .unwrap();
    for i in 1..=700i32 {
        let denom = if i == 500 { 0 } else { 2 };
        let payload = format!("stream_payload_row_{i:04}_{}", "x".repeat(60));
        writer
            .execute_prepared(
                &ins,
                &[
                    Value::Int32(i),
                    Value::Int64(denom),
                    Value::VarChar(payload),
                ],
            )
            .unwrap();
    }
    writer.execute("COMMIT").unwrap();

    // 1. Multi-batch streaming matches materialized execute() row-for-row + metadata + stats.
    let expected = query_rows(
        writer
            .execute("SELECT id, payload FROM items WHERE id <= 300 ORDER BY id")
            .unwrap(),
    );
    let mut stream = reader
        .execute_stream("SELECT id, payload FROM items WHERE id <= 300 ORDER BY id")
        .unwrap();
    assert_eq!(stream.columns().len(), 2);
    assert_eq!(stream.columns()[0].name, "id");
    assert_eq!(stream.columns()[1].name, "payload");
    assert_eq!(stream.schema().fields().len(), 2);

    let mut streamed_rows = Vec::new();
    let mut batch_count = 0usize;
    for res in &mut stream {
        let eb = res.unwrap();
        assert!(!eb.is_empty());
        batch_count += 1;
        append_record_batch_rows(&eb.batch, &mut streamed_rows).unwrap();
    }
    assert!(
        batch_count >= 4,
        "expected >= 4 streamed batches for 300 rows at batch_size=64, got {batch_count}"
    );
    assert_eq!(streamed_rows, expected);
    assert!(stream.stats().rows_scanned >= 700);
    assert!(stream.stats().batches_processed >= 1);
    drop(stream);

    // 2. Early-drop MVCC GC-horizon leak test:
    //    Open a lazy streaming scan (no upstream breaker), pull 1 batch, then delete 200 rows.
    //    While the stream is alive, vacuum must NOT reclaim those deleted rows; as soon as the
    //    stream is dropped early, ReadOnlyGuard releases the snapshot and vacuum reclaims them.
    let mut early_stream = reader
        .execute_stream("SELECT id, payload FROM items")
        .unwrap();
    let first = early_stream.next_batch().unwrap().unwrap();
    assert!(!first.is_empty());

    writer.execute("DELETE FROM items WHERE id <= 200").unwrap();

    let vac_while_open = db.vacuum(tid).unwrap();
    assert_eq!(
        vac_while_open.slots_reclaimed, 0,
        "active SqlBatchStream must pin MVCC snapshot so vacuum cannot reclaim live versions"
    );

    drop(early_stream);

    let vac_after_drop = db.vacuum(tid).unwrap();
    assert!(
        vac_after_drop.slots_reclaimed >= 200,
        "dropping SqlBatchStream early must release ReadOnlyGuard so vacuum reclaims dead slots (got {})",
        vac_after_drop.slots_reclaimed
    );

    // 3. Mid-stream error cleanup test:
    //    Pull batches from `SELECT id, 100 / denom FROM items` until row 500 hits division by zero.
    //    Verify earlier batches succeeded, error is surfaced, and snapshot is released cleanly.
    let mut err_stream = reader
        .execute_stream("SELECT id, 100 / denom FROM items")
        .unwrap();
    let mut ok_batches = 0usize;
    let mut saw_err = None;
    for item in &mut err_stream {
        match item {
            Ok(b) => {
                assert!(!b.is_empty());
                ok_batches += 1;
            }
            Err(e) => {
                saw_err = Some(e);
                break;
            }
        }
    }
    assert!(ok_batches >= 1, "expected at least one batch before error");
    assert!(
        saw_err
            .expect("expected division-by-zero error mid-stream")
            .to_string()
            .contains("division by zero")
    );

    // Delete 50 more rows while err_stream is still in scope; since it already released its
    // ReadOnlyGuard on error, vacuum must reclaim them immediately!
    writer
        .execute("DELETE FROM items WHERE id > 200 AND id <= 250")
        .unwrap();
    let vac_after_err = db.vacuum(tid).unwrap();
    assert!(
        vac_after_err.slots_reclaimed >= 50,
        "mid-stream error must release ReadOnlyGuard so vacuum reclaims dead slots (got {})",
        vac_after_err.slots_reclaimed
    );
    drop(err_stream);

    // 4. Explicit cancel() stops streaming and releases autocommit snapshot.
    let mut cancel_stream = reader.execute_stream("SELECT id FROM items").unwrap();
    assert!(cancel_stream.next_batch().unwrap().is_ok());
    cancel_stream.cancel();
    assert!(cancel_stream.next_batch().is_none());

    writer
        .execute("DELETE FROM items WHERE id > 250 AND id <= 300")
        .unwrap();
    let vac_after_cancel = db.vacuum(tid).unwrap();
    assert!(
        vac_after_cancel.slots_reclaimed >= 50,
        "cancelled SqlBatchStream must release ReadOnlyGuard (got {})",
        vac_after_cancel.slots_reclaimed
    );
    drop(cancel_stream);

    // 5. Autocommit execute() error must also release ReadOnlyGuard.
    assert!(writer.execute("SELECT 100 / denom FROM items").is_err());
    writer
        .execute("DELETE FROM items WHERE id > 300 AND id <= 350")
        .unwrap();
    let vac_after_exec_err = db.vacuum(tid).unwrap();
    assert!(
        vac_after_exec_err.slots_reclaimed >= 50,
        "errored autocommit execute() must release ReadOnlyGuard (got {})",
        vac_after_exec_err.slots_reclaimed
    );

    // 6. Explicit BEGIN transaction snapshot visibility + prepared stream + non-read rejection.
    writer.execute("BEGIN").unwrap();
    writer
        .execute("INSERT INTO items VALUES (9999, 1, 'uncommitted_stream_row_visible_in_txn')")
        .unwrap();
    let prep = writer
        .prepare("SELECT id, payload FROM items WHERE id = $1")
        .unwrap();
    {
        let mut txn_stream = writer
            .execute_prepared_stream(&prep, &[Value::Int32(9999)])
            .unwrap();
        let mut seen = Vec::new();
        for b in &mut txn_stream {
            append_record_batch_rows(&b.unwrap().batch, &mut seen).unwrap();
        }
        assert_eq!(
            seen,
            vec![vec![
                Value::Int32(9999),
                Value::VarChar("uncommitted_stream_row_visible_in_txn".into()),
            ]]
        );
    }
    // Session's explicit transaction must still be open after dropping borrowed stream.
    assert!(writer.in_transaction());

    // Reader outside the transaction must NOT see uncommitted row 9999 yet.
    let mut outsider_stream = reader
        .execute_stream_params("SELECT id FROM items WHERE id = $1", &[Value::Int32(9999)])
        .unwrap();
    assert!(outsider_stream.next_batch().is_none());
    drop(outsider_stream);

    writer.execute("COMMIT").unwrap();

    // After COMMIT, reader sees row 9999 via execute_stream.
    let mut after_commit = reader
        .execute_stream_params("SELECT id FROM items WHERE id = $1", &[Value::Int32(9999)])
        .unwrap();
    let mut committed_rows = Vec::new();
    for b in &mut after_commit {
        append_record_batch_rows(&b.unwrap().batch, &mut committed_rows).unwrap();
    }
    assert_eq!(committed_rows, vec![vec![Value::Int32(9999)]]);

    // Non-read statements must be rejected by execute_stream.
    assert!(
        reader
            .execute_stream("INSERT INTO items VALUES (10000, 1, 'no')")
            .is_err()
    );
    assert!(
        reader
            .execute_stream("DELETE FROM items WHERE id = 9999")
            .is_err()
    );

    drop(writer);
    drop(reader);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn overflow_views_total_cmp_floats_checked_ints_and_explain_pipeline_tags() {
    let dir = temp_dir("edge_semantics");
    let db = open_db(&dir, 4, 32);
    let mut s = SqlSession::new(Arc::clone(&db));

    s.execute(
        "CREATE TABLE edges (
            id INT NOT NULL PRIMARY KEY,
            f DOUBLE,
            i64_v BIGINT,
            u64_v UINT64,
            s_val VARCHAR,
            b_val BLOB
        )",
    )
    .unwrap();

    let long_a = "αβγδεζηθικλμνξοπ_overflow_prefix_shared_1234567890_alpha";
    let long_b = "αβγδεζηθικλμνξοπ_overflow_prefix_shared_1234567890_beta";
    let blob_a = vec![0xABu8; 48];
    let blob_b = vec![0xCDu8; 48];

    let ins = s
        .prepare("INSERT INTO edges VALUES ($1, $2, $3, $4, $5, $6)")
        .unwrap();
    s.execute_prepared(
        &ins,
        &[
            Value::Int32(1),
            Value::Float64(f64::NEG_INFINITY),
            Value::Int64(i64::MIN),
            Value::UInt64(0),
            Value::VarChar(long_a.into()),
            Value::VarBytes(blob_a.clone()),
        ],
    )
    .unwrap();
    s.execute_prepared(
        &ins,
        &[
            Value::Int32(2),
            Value::Float64(-0.0),
            Value::Int64(0),
            Value::UInt64(u64::MAX),
            Value::VarChar(long_b.into()),
            Value::VarBytes(blob_b.clone()),
        ],
    )
    .unwrap();
    s.execute_prepared(
        &ins,
        &[
            Value::Int32(3),
            Value::Float64(0.0),
            Value::Int64(i64::MAX),
            Value::UInt64(u64::MAX - 1),
            Value::VarChar(long_a.into()),
            Value::VarBytes(blob_a.clone()),
        ],
    )
    .unwrap();
    s.execute_prepared(
        &ins,
        &[
            Value::Int32(4),
            Value::Float64(f64::INFINITY),
            Value::Int64(42),
            Value::UInt64(10),
            Value::VarChar("short".into()),
            Value::VarBytes(vec![1, 2, 3]),
        ],
    )
    .unwrap();
    s.execute_prepared(
        &ins,
        &[
            Value::Int32(5),
            Value::Float64(f64::NAN),
            Value::Int64(-42),
            Value::UInt64(10),
            Value::Null,
            Value::Null,
        ],
    )
    .unwrap();
    s.execute_prepared(
        &ins,
        &[
            Value::Int32(6),
            Value::Float64(-f64::NAN),
            Value::Null,
            Value::Null,
            Value::VarChar(long_b.into()),
            Value::VarBytes(blob_b.clone()),
        ],
    )
    .unwrap();

    // 1. total_cmp float ordering: -NaN < -Inf < -0.0 < +0.0 < +Inf < +NaN
    let ordered_ids = query_rows(
        s.execute("SELECT id FROM edges ORDER BY f ASC NULLS LAST")
            .unwrap(),
    );
    assert_eq!(
        ordered_ids,
        vec![
            vec![Value::Int32(6)], // -NaN
            vec![Value::Int32(1)], // -Inf
            vec![Value::Int32(2)], // -0.0
            vec![Value::Int32(3)], // +0.0
            vec![Value::Int32(4)], // +Inf
            vec![Value::Int32(5)], // +NaN
        ]
    );

    // -0.0 != +0.0 under fdb's total_cmp semantics, and distinct keeps both.
    let zero_rows = query_rows(s.execute("SELECT id FROM edges WHERE f = 0.0").unwrap());
    assert_eq!(zero_rows, vec![vec![Value::Int32(3)]]);
    assert_eq!(
        query_rows(s.execute("SELECT DISTINCT f FROM edges").unwrap()).len(),
        6
    );

    // 2. Overflow Utf8View & BinaryView equality, LIKE, SUBSTRING, GROUP BY, DISTINCT, and TopK.
    let overflow_grp = query_rows(
        s.execute(
            "SELECT s_val, COUNT(*), MIN(b_val), MAX(b_val)
             FROM edges
             WHERE s_val LIKE '%overflow_prefix_shared%'
             GROUP BY s_val
             ORDER BY s_val",
        )
        .unwrap(),
    );
    assert_eq!(
        overflow_grp,
        vec![
            vec![
                Value::VarChar(long_a.into()),
                Value::Int64(2),
                Value::VarBytes(blob_a.clone()),
                Value::VarBytes(blob_a),
            ],
            vec![
                Value::VarChar(long_b.into()),
                Value::Int64(2),
                Value::VarBytes(blob_b.clone()),
                Value::VarBytes(blob_b),
            ],
        ]
    );

    // 3. Checked integer overflow, div-by-zero, and fallible short-circuiting.
    assert!(
        s.execute("SELECT i64_v + 1 FROM edges WHERE id = 3")
            .is_err(),
        "i64::MAX + 1 must overflow"
    );
    assert!(
        s.execute("SELECT -i64_v FROM edges WHERE id = 1").is_err(),
        "-i64::MIN must overflow"
    );
    assert!(
        s.execute("SELECT u64_v + 1 FROM edges WHERE id = 2")
            .is_err(),
        "u64::MAX + 1 must overflow"
    );
    assert!(
        s.execute("SELECT 1.0 / f FROM edges WHERE id = 2").is_err(),
        "1.0 / -0.0 must reject float division by zero"
    );
    // Short-circuiting must protect untaken fallible branches.
    let safe = query_rows(
        s.execute(
            "SELECT id,
                    CASE WHEN i64_v != 0 THEN 100 / i64_v ELSE -1 END
             FROM edges
             WHERE (id = 2 AND (FALSE AND 1 / 0 = 1)) OR id = 2
             ORDER BY id",
        )
        .unwrap(),
    );
    assert_eq!(safe, vec![vec![Value::Int32(2), Value::Int64(-1)]]);

    // 4. Verify vectorized EXPLAIN outputs pipeline tags and retains OLTP fast-path tags.
    let explain = |s: &mut SqlSession, sql: &str| -> String {
        query_rows(s.execute(&format!("EXPLAIN {sql}")).unwrap())
            .into_iter()
            .map(|r| match &r[0] {
                Value::VarChar(line) => line.clone(),
                other => panic!("expected VarChar in EXPLAIN, got {other:?}"),
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    let ex_agg = explain(
        &mut s,
        "SELECT s_val, COUNT(*) FROM edges GROUP BY s_val ORDER BY s_val LIMIT 3",
    );
    assert!(
        ex_agg.contains("PaxMorselSource"),
        "missing PaxMorselSource:\n{ex_agg}"
    );
    assert!(
        ex_agg.contains("HashAggregate"),
        "missing HashAggregate:\n{ex_agg}"
    );
    assert!(ex_agg.contains("TopK"), "missing TopK:\n{ex_agg}");

    let ex_idx = explain(&mut s, "SELECT id FROM edges WHERE id = 2");
    assert!(ex_idx.contains("IndexScan"), "missing IndexScan:\n{ex_idx}");

    let ex_pg = explain(&mut s, "SELECT id FROM edges WHERE _row_id = 1");
    assert!(ex_pg.contains("PointGet"), "missing PointGet:\n{ex_pg}");

    let ex_win = explain(
        &mut s,
        "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM edges",
    );
    assert!(ex_win.contains("Window"), "missing Window:\n{ex_win}");

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression tests for review/f040a6b/ cross-module findings:
/// - `F-006`: shared ordered CTEs with streaming ops (hidden sort column `Project`, `OFFSET`)
///   preserve exact row order under `worker_threads = 4` vs `worker_threads = 1`.
/// - `F-009`: streaming `CROSS JOIN` bounds work on pull 1 and drops cleanly.
/// - `F-012`: crate-root pipeline API (`Pipeline`, `BoxedSource`, `BoxedSink`, `execute_pipeline`)
///   is usable end-to-end from external callers.
/// - `F-013`: `UNION ALL` with streaming ops does not double-count `batches_processed`.
/// - `F-018`: streaming `PointGet` preserves `rows_scanned`, `PointUpdate`/`PointDelete` report
///   `rows_scanned == 1`, and streaming `UNION ALL` aligns every batch's schema to `stream.schema()`.
#[test]
fn shared_ordered_ctes_streaming_telemetry_schema_alignment_and_public_pipeline_api() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // 1. Shared ordered CTEs with hidden ORDER BY column and with OFFSET (F-006).
    let run_ordered_cte_queries = |workers: usize| -> (Vec<Vec<Value>>, Vec<Vec<Value>>) {
        let dir = temp_dir(&format!("ordered_cte_w{workers}"));
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            exec: ExecutionConfig {
                worker_threads: workers,
                target_batch_size: 32,
                ..ExecutionConfig::default()
            },
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, cfg).unwrap());
        let mut s = SqlSession::new(Arc::clone(&db));
        s.execute("CREATE TABLE orders (id INT64 NOT NULL, amount INT64 NOT NULL)")
            .unwrap();
        s.execute("BEGIN").unwrap();
        for i in 1..=320i64 {
            // Scramble amount relative to id so sort order is completely distinct from RowId order.
            let amount = ((i * 73) % 320) * 10 + (i % 7);
            s.execute(&format!("INSERT INTO orders VALUES ({i}, {amount})"))
                .unwrap();
        }
        s.execute("COMMIT").unwrap();

        // Shared ordered CTE with hidden sort column (`amount` trimmed by ProjectOp) chained into
        // a second shared CTE with streaming ProjectOp + outer LIMIT 10.
        let r1 = query_rows(
            s.execute(
                "WITH
                   c1 AS (SELECT id FROM orders ORDER BY amount DESC, id ASC),
                   c2 AS (SELECT id + 0 AS id FROM c1)
                 SELECT id FROM c2
                 WHERE id >= (SELECT MIN(id) FROM c1)
                   AND id <= (SELECT MAX(id) FROM c2)
                 LIMIT 10",
            )
            .unwrap(),
        );

        // Shared ordered CTE with OFFSET (LimitOffsetOp attached to ordered SpoolSource).
        let r2 = query_rows(
            s.execute(
                "WITH c AS (SELECT id FROM orders ORDER BY amount DESC, id ASC OFFSET 10)
                 SELECT id FROM c
                 WHERE id >= (SELECT MIN(id) FROM c)
                 LIMIT 15",
            )
            .unwrap(),
        );

        drop(s);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        (r1, r2)
    };

    let (st_r1, st_r2) = run_ordered_cte_queries(1);
    assert_eq!(st_r1.len(), 10);
    assert_eq!(st_r2.len(), 15);
    for _ in 0..3 {
        let (par_r1, par_r2) = run_ordered_cte_queries(4);
        assert_eq!(
            par_r1, st_r1,
            "parallel shared ordered CTE with hidden sort column scrambled row order"
        );
        assert_eq!(
            par_r2, st_r2,
            "parallel shared ordered CTE with OFFSET scrambled row order"
        );
    }

    // 2. UNION ALL batches_processed parity (F-013), streaming PointGet & DML rows_scanned,
    //    streaming UNION ALL schema equality (F-018), streaming CROSS JOIN (F-009),
    //    and crate-root Pipeline API (F-012).
    let dir = temp_dir("telemetry_schema_stream");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        exec: ExecutionConfig {
            worker_threads: 1,
            target_batch_size: 128,
            ..ExecutionConfig::default()
        },
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let mut s = SqlSession::new(Arc::clone(&db));
    s.execute("CREATE TABLE t1 (a INT64 NOT NULL)").unwrap();
    s.execute("CREATE TABLE t2 (b INT64 NOT NULL)").unwrap();
    s.execute("BEGIN").unwrap();
    for i in 1..=20i64 {
        s.execute(&format!("INSERT INTO t1 VALUES ({i})")).unwrap();
        s.execute(&format!("INSERT INTO t2 VALUES ({})", i + 100))
            .unwrap();
    }
    s.execute("COMMIT").unwrap();

    // F-013: UNION ALL with streaming ProjectOp reports same batches_processed as plain UNION ALL.
    let _ = s
        .execute("SELECT a FROM t1 UNION ALL SELECT b FROM t2")
        .unwrap();
    let plain_batches = s.last_exec_stats().batches_processed;
    let _ = s
        .execute("SELECT a + 1 FROM t1 UNION ALL SELECT b + 2 FROM t2")
        .unwrap();
    let ops_batches = s.last_exec_stats().batches_processed;
    assert_eq!(
        ops_batches, plain_batches,
        "StageAsSource must not double-count batches_processed"
    );

    // F-018: Streaming UNION ALL must align every yielded ExecBatch's schema to stream.schema().
    {
        let mut stream = s
            .execute_stream("SELECT a FROM t1 UNION ALL SELECT b FROM t2")
            .unwrap();
        let expected_schema = stream.schema();
        let mut batch_count = 0usize;
        let mut row_count = 0usize;
        for item in &mut stream {
            let eb = item.unwrap();
            assert_eq!(
                eb.batch.schema(),
                expected_schema,
                "yielded batch schema must equal SqlBatchStream::schema()"
            );
            batch_count += 1;
            row_count += eb.num_rows();
        }
        assert!(batch_count >= 2);
        assert_eq!(row_count, 40);
    }

    // F-018: Streaming PointGet preserves rows_scanned == 1.
    {
        let mut pg_stream = s
            .execute_stream("SELECT a FROM t1 WHERE _row_id = 1")
            .unwrap();
        assert_eq!(pg_stream.stats().rows_scanned, 1);
        let first = pg_stream.next_batch().unwrap().unwrap();
        assert_eq!(first.batch.schema(), pg_stream.schema());
        assert_eq!(first.num_rows(), 1);
        assert!(pg_stream.next_batch().is_none());
    }

    // F-018: PointUpdate and PointDelete report rows_scanned == 1.
    s.execute("UPDATE t1 SET a = 999 WHERE _row_id = 1")
        .unwrap();
    assert_eq!(s.last_exec_stats().rows_scanned, 1);
    s.execute("DELETE FROM t1 WHERE _row_id = 1").unwrap();
    assert_eq!(s.last_exec_stats().rows_scanned, 1);

    // F-009: Streaming CROSS JOIN pulls only 1 bounded batch and releases cleanly on early drop.
    s.execute("CREATE TABLE cj_left (x INT64 NOT NULL)")
        .unwrap();
    s.execute("CREATE TABLE cj_right (y INT64 NOT NULL)")
        .unwrap();
    s.execute("BEGIN").unwrap();
    for i in 0..256i64 {
        s.execute(&format!("INSERT INTO cj_left VALUES ({i})"))
            .unwrap();
    }
    for j in 0..64i64 {
        s.execute(&format!("INSERT INTO cj_right VALUES ({j})"))
            .unwrap();
    }
    s.execute("COMMIT").unwrap();
    {
        let mut cj_stream = s
            .execute_stream("SELECT x, y FROM cj_left CROSS JOIN cj_right")
            .unwrap();
        let first = cj_stream.next_batch().unwrap().unwrap();
        assert_eq!(first.num_rows(), 128);
        assert_eq!(first.batch.schema(), cj_stream.schema());
        drop(cj_stream);
    }

    // F-012: Crate-root public pipeline API is coherent and usable directly from `fdb::*`.
    {
        struct OneEmptySource;
        impl fdb::PipelineSource for OneEmptySource {
            type LocalState = ();
            fn init_local(&self, _ctx: &fdb::ExecContext<'_>) -> fdb::Result<()> {
                Ok(())
            }
            fn next_batch(
                &self,
                _local: &mut (),
                _ctx: &fdb::ExecContext<'_>,
            ) -> fdb::Result<Option<fdb::ExecBatch>> {
                Ok(None)
            }
        }
        struct FlagSink(Arc<AtomicUsize>);
        impl fdb::PipelineSink for FlagSink {
            type LocalState = ();
            fn init_local(&self, _ctx: &fdb::ExecContext<'_>) -> fdb::Result<()> {
                Ok(())
            }
            fn consume(
                &self,
                _batch: fdb::ExecBatch,
                _local: &mut (),
                _ctx: &fdb::ExecContext<'_>,
            ) -> fdb::Result<bool> {
                Ok(true)
            }
            fn combine(&self, _local: (), _ctx: &fdb::ExecContext<'_>) -> fdb::Result<()> {
                Ok(())
            }
            fn finalize(&self, _ctx: &fdb::ExecContext<'_>) -> fdb::Result<()> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }

        let txn = db.begin_owned_txn();
        let stats = fdb::AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = fdb::ExecContext::new(&db, &txn, &[], &db.config().exec, &stats, &cancelled);
        let fin_count = Arc::new(AtomicUsize::new(0));
        let p = fdb::Pipeline::new(
            "crate_root_smoke",
            fdb::BoxedSource::new(OneEmptySource),
            vec![],
            fdb::BoxedSink::new(FlagSink(Arc::clone(&fin_count))),
        );
        assert_eq!(p.name(), "crate_root_smoke");
        fdb::execute_pipeline(&p, &ctx).unwrap();
        assert_eq!(fin_count.load(Ordering::Relaxed), 1);
        txn.finish_readonly().unwrap();
    }

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
