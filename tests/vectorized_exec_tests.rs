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

use fdb::sql::planner::PhysicalPlan;
use fdb::sql::types::{append_record_batch_rows, coerce_value};
use fdb::{
    CancelToken, Database, DbConfig, Error, ExecutionConfig, OrdValue, RowId, SqlResult,
    SqlSession, Value,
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

/// Regression test for `review` finding `F-001`: routing DML scans and `INSERT ... SELECT`
/// source queries through the parallel morsel scheduler made their row order (and therefore
/// `RowId` assignment and `RETURNING` order) race-dependent. `PipelinePlan::serial` pins those
/// plans to one worker, so repeated runs under `worker_threads = 4` must reproduce the exact
/// `worker_threads = 1` sequences.
#[test]
fn returning_and_insert_select_order_is_stable_under_parallelism() {
    struct DmlOrder {
        insert_select: Vec<Vec<Value>>,
        update_returning: Vec<Vec<Value>>,
        delete_returning: Vec<Vec<Value>>,
    }

    let run_once = |workers: usize, rep: usize| -> DmlOrder {
        let dir = temp_dir(&format!("dml_order_w{workers}_r{rep}"));
        let db = open_db(&dir, workers, 64);
        let mut s = SqlSession::new(Arc::clone(&db));
        seed_multi_leaf_schema(&mut s);

        // The DML scan plans fan out only if the source table spans several morsels.
        let orders_tid = db.table_id("orders").unwrap();
        let morsels = db
            .split_table_morsels(orders_tid, RowId(0)..RowId(u64::MAX), 4)
            .unwrap();
        assert!(
            morsels.morsels.len() >= 4,
            "expected >= 4 morsels for order-stability test, got {}",
            morsels.morsels.len()
        );

        // 1. `INSERT INTO ... SELECT` must assign `RowId`s in source scan order. Read the copy
        //    back `ORDER BY _row_id` so the verification scan itself is order-deterministic:
        //    a permuted insert then shows up as a permuted `(_row_id, row)` pairing.
        s.execute(
            "CREATE TABLE orders_copy (
                id INT NOT NULL,
                cust_id INT NOT NULL,
                region VARCHAR NOT NULL,
                amount BIGINT,
                price DOUBLE,
                note VARCHAR
            )",
        )
        .unwrap();
        s.execute("INSERT INTO orders_copy SELECT * FROM orders")
            .unwrap();
        let insert_select = query_rows(
            s.execute(
                "SELECT _row_id, id, cust_id, region, amount, price, note
                 FROM orders_copy ORDER BY _row_id",
            )
            .unwrap(),
        );
        assert_eq!(insert_select.len(), 900);

        // 2. `UPDATE ... RETURNING *` over a predicate matching rows in every morsel.
        let update_returning = query_rows(
            s.execute("UPDATE orders SET amount = amount + 1 WHERE id % 7 = 0 RETURNING *")
                .unwrap(),
        );
        assert!(update_returning.len() > 100, "update matched too few rows");

        // 3. `DELETE ... RETURNING <col>` over a predicate matching rows in every morsel.
        let delete_returning = query_rows(
            s.execute("DELETE FROM orders WHERE id % 11 = 0 RETURNING id")
                .unwrap(),
        );
        assert!(delete_returning.len() > 50, "delete matched too few rows");

        drop(s);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        DmlOrder {
            insert_select,
            update_returning,
            delete_returning,
        }
    };

    // Exact sequence equality, reported as the first differing position so a race does not
    // dump nine hundred rows into the failure message.
    fn assert_same_sequence(label: &str, got: &[Vec<Value>], expected: &[Vec<Value>]) {
        assert_eq!(got.len(), expected.len(), "{label}: row count differs");
        for (i, (g, e)) in got.iter().zip(expected).enumerate() {
            assert_eq!(g, e, "{label}: row {i} differs");
        }
    }

    let reference = run_once(1, 0);
    for workers in [1usize, 4] {
        for rep in 1..=5 {
            let got = run_once(workers, rep);
            let at = format!("workers={workers}, rep={rep}");
            assert_same_sequence(
                &format!("INSERT INTO ... SELECT RowId order ({at})"),
                &got.insert_select,
                &reference.insert_select,
            );
            assert_same_sequence(
                &format!("UPDATE ... RETURNING order ({at})"),
                &got.update_returning,
                &reference.update_returning,
            );
            assert_same_sequence(
                &format!("DELETE ... RETURNING order ({at})"),
                &got.delete_returning,
                &reference.delete_returning,
            );
        }
    }
}

/// Three independent `DISTINCT` breaker stages feed one final cross-join stage. Upstream
/// stages are built, executed, and dropped one at a time, so this covers that per-stage
/// construction end to end (every stage must still run exactly once, in topological order).
#[test]
fn three_distinct_cte_breakers_execute_sequentially_with_correct_results() {
    let dir = temp_dir("three_breakers");
    for workers in [1, 4] {
        let db = open_db(&dir, workers, 64);
        let mut session = SqlSession::new(Arc::clone(&db));
        session.execute("CREATE TABLE t1 (x BIGINT)").unwrap();
        session.execute("CREATE TABLE t2 (y BIGINT)").unwrap();
        session.execute("CREATE TABLE t3 (z BIGINT)").unwrap();
        session
            .execute("INSERT INTO t1 VALUES (1), (1), (2)")
            .unwrap();
        session
            .execute("INSERT INTO t2 VALUES (10), (20), (20)")
            .unwrap();
        session
            .execute("INSERT INTO t3 VALUES (100), (100)")
            .unwrap();

        let sql = "WITH a AS (SELECT DISTINCT x FROM t1),
                        b AS (SELECT DISTINCT y FROM t2),
                        c AS (SELECT DISTINCT z FROM t3)
                   SELECT a.x, b.y, c.z FROM a, b, c";
        let rows = sorted_rows(query_rows(session.execute(sql).unwrap()));
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Int64(10), Value::Int64(100)],
                vec![Value::Int64(1), Value::Int64(20), Value::Int64(100)],
                vec![Value::Int64(2), Value::Int64(10), Value::Int64(100)],
                vec![Value::Int64(2), Value::Int64(20), Value::Int64(100)],
            ],
            "workers={workers}"
        );

        // Same three breakers behind an aggregate over the joined output.
        let agg = "WITH a AS (SELECT DISTINCT x FROM t1),
                        b AS (SELECT DISTINCT y FROM t2),
                        c AS (SELECT DISTINCT z FROM t3)
                   SELECT count(*), sum(a.x + b.y + c.z) FROM a, b, c";
        assert_eq!(
            query_rows(session.execute(agg).unwrap()),
            vec![vec![Value::Int64(4), Value::Int64(466)]],
            "workers={workers}"
        );

        drop(session);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for `review` finding `F-006`: the `ref_count > 1` pre-pass used to wrap a
/// shared breaker in a second `CteSpool` stage even though the breaker already lowers to a bare
/// `SpoolSource` over its own output spool, so the same rows were retained twice behind a pure
/// copying pass (which also inflated `num_spools` and `pipelines_executed`).
#[test]
fn shared_breaker_cte_reuses_its_own_spool() {
    let dir = temp_dir("shared_breaker_spool");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (k BIGINT, v BIGINT)")
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30), (3, 40)")
        .unwrap();

    // `g` is a `DISTINCT` breaker referenced twice, so it lowers to a bare `SpoolSource` that
    // both consumers can read directly from the breaker's own spool.
    let sql = "WITH g AS (SELECT DISTINCT k FROM t) SELECT x.k, y.k FROM g x, g y";
    let prepared = session.prepare(sql).unwrap();
    let PhysicalPlan::Query { plan, .. } = &*prepared.plan() else {
        panic!("expected a Query plan, got {:?}", prepared.plan());
    };
    let stage_names: Vec<&str> = plan.stages.iter().map(|s| s.name.as_str()).collect();

    assert_eq!(
        plan.num_spools, 1,
        "shared breaker must allocate exactly one spool, got stages {stage_names:?}"
    );
    assert!(
        !stage_names.iter().any(|n| n.starts_with("cte_spool_")),
        "no copying `cte_spool` stage may wrap an already-spooled breaker, got stages {stage_names:?}"
    );

    // `g` is {1, 2, 3}, so the cross join yields all nine ordered pairs.
    let rows = sorted_rows(query_rows(
        session.execute_prepared(&prepared, &[]).unwrap(),
    ));
    assert_eq!(rows.len(), 9);
    assert_eq!(rows[0], vec![Value::Int64(1), Value::Int64(1)]);
    assert_eq!(rows[8], vec![Value::Int64(3), Value::Int64(3)]);

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for `review` finding `F-022`: `PipelinePlan::validate` enforces the
/// producer-id invariants that runtime compilation indexes and unwraps without checking, so
/// every plan the planner actually emits must satisfy them.
#[test]
fn planner_output_satisfies_pipeline_plan_id_invariants() {
    let dir = temp_dir("plan_validate");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (k BIGINT, v BIGINT)")
        .unwrap();
    session
        .execute("CREATE TABLE u (k BIGINT, w BIGINT)")
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30), (3, 40)")
        .unwrap();
    session
        .execute("INSERT INTO u VALUES (1, 7), (2, 8)")
        .unwrap();

    let statements = [
        // Shared CTE joined with itself: one spool with several readers.
        "WITH g AS (SELECT DISTINCT k FROM t) SELECT x.k, y.k FROM g x, g y",
        // Aggregate spool feeding a sort spool.
        "SELECT k, SUM(v) FROM t GROUP BY k ORDER BY k DESC",
        // `Concat` final stage over two branches.
        "SELECT k FROM t UNION ALL SELECT k FROM u",
        // Hash join build stage probed by the final stage.
        "SELECT t.v, u.w FROM t JOIN u ON t.k = u.k",
        // Nested-loop (non-equi) join build stage.
        "SELECT t.v, u.w FROM t JOIN u ON t.k < u.k",
        // Window spool.
        "SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) FROM t",
        // `TopK` spool.
        "SELECT k FROM t ORDER BY v LIMIT 2",
        // `INSERT ... SELECT` lowers its source query through the same path.
        "INSERT INTO u SELECT DISTINCT k, v FROM t",
        // DML scan plans built by `build_mapped_scan_for_dml`.
        "UPDATE t SET v = v + 1 WHERE k > 1",
        "DELETE FROM t WHERE v > 100",
    ];

    for sql in statements {
        let prepared = session
            .prepare(sql)
            .unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
        let plan = prepared.plan();
        let plans: Vec<&fdb::exec::pipeline::PipelinePlan> = match &*plan {
            PhysicalPlan::Query { plan, .. } | PhysicalPlan::InsertSelect { plan, .. } => {
                vec![plan]
            }
            PhysicalPlan::ScanUpdate { scan, .. } | PhysicalPlan::ScanDelete { scan, .. } => {
                vec![scan]
            }
            other => panic!("{sql} lowered to an unexpected plan: {other:?}"),
        };
        for plan in plans {
            plan.validate()
                .unwrap_or_else(|e| panic!("invalid PipelinePlan for {sql}: {e}"));
        }
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for `review` finding `F-009`: the streaming `PointGet` arm builds its batch
/// through `rows_to_record_batch`, which coerces each value to the declared `ColumnMeta` type,
/// while the materialized arm returned raw `eval_expr` values. The same SQL therefore answered
/// `Value::Int64(5)` through `execute()` and `"5"` through `execute_stream()`. Both paths must
/// now agree, and each must agree with the column metadata it advertises.
#[test]
fn point_get_execute_and_stream_agree_on_types() {
    let dir = temp_dir("point_get_types");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (k INT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session.execute("INSERT INTO t VALUES (1, 10)").unwrap();

    let cases: [(&str, &str, Vec<Value>); 5] = [
        // Untyped parameter: inferred as VARCHAR at bind time, so both paths must stringify.
        (
            "untyped param",
            "SELECT $1 FROM t WHERE _row_id = 1",
            vec![Value::Int64(5)],
        ),
        (
            "u64::MAX param",
            "SELECT $1 FROM t WHERE _row_id = 1",
            vec![Value::UInt64(u64::MAX)],
        ),
        (
            "NULL param",
            "SELECT $1 FROM t WHERE _row_id = 1",
            vec![Value::Null],
        ),
        // Mixed-type CASE: promoted to one type by the binder.
        (
            "mixed CASE",
            "SELECT CASE WHEN k = 1 THEN 1 ELSE 2.5 END FROM t WHERE _row_id = 1",
            vec![],
        ),
        (
            "typed columns",
            "SELECT k, v, _row_id FROM t WHERE _row_id = 1",
            vec![],
        ),
    ];

    for (label, sql, params) in cases {
        let SqlResult::Query {
            columns,
            rows: materialized,
        } = session.execute_params(sql, &params).unwrap()
        else {
            panic!("{label}: expected a query result");
        };

        let stream = session.execute_stream_params(sql, &params).unwrap();
        let schema = stream.schema();
        let mut streamed = Vec::new();
        for res in stream {
            let eb = res.unwrap_or_else(|e| panic!("{label}: stream errored: {e}"));
            assert_eq!(
                eb.batch.schema(),
                schema,
                "{label}: batch schema must equal the stream's advertised schema"
            );
            append_record_batch_rows(&eb.batch, &mut streamed).unwrap();
        }

        assert_eq!(
            materialized, streamed,
            "{label}: execute() and execute_stream() must return identical values"
        );

        // Both paths must also agree with the advertised column metadata: a value already in
        // its declared type is left unchanged by coercing it to that type again.
        assert_eq!(
            columns.len(),
            schema.fields().len(),
            "{label}: column count"
        );
        for row in &materialized {
            for (val, col) in row.iter().zip(&columns) {
                assert_eq!(
                    &coerce_value(val.clone(), col.data_type).unwrap(),
                    val,
                    "{label}: value {val:?} is not in its declared column type {:?}",
                    col.data_type
                );
            }
        }
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A cloned `CancelToken` must be able to stop a `SqlBatchStream` that *another* thread is
/// driving, which the stream-owned `cancel(&self)` alone could never express: `next_batch`
/// takes `&mut self`, so the driving thread holds the only reference to the stream.
#[test]
fn cancel_token_from_another_thread_stops_stream() {
    let dir = temp_dir("cancel_token_thread");
    let db = open_db(&dir, 4, 64);
    let mut writer = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut writer);
    let tid = db.table_id("orders").unwrap();

    let reader = SqlSession::new(Arc::clone(&db));
    // No breaker in this plan, so the stream is pulled lazily batch by batch.
    let stream = reader
        .execute_stream("SELECT id, region FROM orders")
        .unwrap();
    let token = stream.cancel_token();

    // The stream itself is `Send`, so it can be driven on a worker thread while the main
    // thread keeps the detached handle.
    fn assert_send<T: Send>(_: &T) {}
    assert_send(&stream);
    assert_send(&token);

    let (progress_tx, progress_rx) = std::sync::mpsc::channel::<usize>();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();

    let (mut stream, rows_after, batches) = std::thread::scope(|scope| {
        let driver = scope.spawn(move || {
            let mut stream = stream;
            let mut rows = 0usize;
            let mut batches = 0usize;
            while let Some(res) = stream.next_batch() {
                let eb = res.expect("batch must not error");
                assert!(!eb.is_empty());
                rows += eb.num_rows();
                batches += 1;
                if batches == 2 {
                    // Park here until the main thread has cancelled through its clone.
                    progress_tx.send(rows).unwrap();
                    resume_rx.recv().unwrap();
                }
            }
            (stream, rows, batches)
        });

        let rows_before_cancel = progress_rx.recv().unwrap();
        assert!(
            rows_before_cancel > 0 && rows_before_cancel < 900,
            "driver thread must still be mid-table when cancelled (got {rows_before_cancel})"
        );
        assert!(!token.is_cancelled());
        token.cancel();
        assert!(token.is_cancelled());
        resume_tx.send(()).unwrap();

        let (stream, rows, batches) = driver.join().unwrap();
        assert_eq!(
            rows, rows_before_cancel,
            "no further batch may be produced after the cancellation landed"
        );
        (stream, rows, batches)
    });

    assert_eq!(
        batches, 2,
        "stream must stop at the batch boundary after cancel"
    );
    assert!(
        rows_after < 900,
        "cancelled stream must yield fewer rows than the 900-row table (got {rows_after})"
    );
    // The loop above already ended on `None`; cancellation is sticky, so it stays `None`.
    assert!(stream.next_batch().is_none());

    // Cancelling must release the autocommit `ReadOnlyGuard` just like exhaustion or early
    // drop does: the MVCC GC horizon is free while the cancelled stream is still in scope.
    writer
        .execute("DELETE FROM orders WHERE id <= 200")
        .unwrap();
    let vac_after_cancel = db.vacuum(tid).unwrap();
    assert!(
        vac_after_cancel.slots_reclaimed >= 200,
        "token-cancelled stream must release its ReadOnlyGuard (got {})",
        vac_after_cancel.slots_reclaimed
    );

    drop(stream);
    drop(reader);
    drop(writer);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `execute_stream*` runs every upstream breaker pipeline to completion before the
/// `SqlBatchStream` value exists, so the token has to be supplied up front to make that phase
/// interruptible at all.
#[test]
fn cancelled_token_stops_the_eager_breaker_phase() {
    let dir = temp_dir("cancel_token_breaker");
    let db = open_db(&dir, 4, 64);
    let mut writer = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut writer);

    let reader = SqlSession::new(Arc::clone(&db));
    let sorted_sql = "SELECT region, id FROM orders ORDER BY region, id";
    let grouped_sql = "SELECT region, COUNT(*) FROM orders GROUP BY region";

    for sql in [sorted_sql, grouped_sql] {
        let token = CancelToken::new();
        token.cancel();
        // The error surfaces at open, not on the first poll: `open_pipeline_plan_stream`
        // checks the flag before building or running any breaker stage.
        let err = reader
            .execute_stream_params_with_token(sql, &[], token)
            .err()
            .unwrap_or_else(|| panic!("pre-cancelled token must fail to open a stream for {sql}"));
        assert!(
            matches!(err, Error::Cancelled),
            "expected Error::Cancelled for {sql}, got {err:?}"
        );
    }

    // The failed opens released their autocommit snapshots, so the same queries still run
    // normally with a live token.
    let fresh = reader
        .execute_stream_params_with_token(sorted_sql, &[], CancelToken::new())
        .unwrap();
    let mut rows = Vec::new();
    for res in fresh {
        append_record_batch_rows(&res.unwrap().batch, &mut rows).unwrap();
    }
    assert_eq!(rows.len(), 900);

    let prepared = reader.prepare(grouped_sql).unwrap();
    let pre_cancelled = CancelToken::new();
    pre_cancelled.cancel();
    assert!(matches!(
        reader
            .execute_prepared_stream_with_token(&prepared, &[], pre_cancelled)
            .err(),
        Some(Error::Cancelled)
    ));

    drop(reader);
    drop(writer);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A live-but-idle stream keeps its read snapshot in `txn_mgr.active`, which pins
/// `oldest_active_read_ts()` and therefore blocks DDL reclamation from every other session
/// until the stream is consumed, cancelled, or dropped.
#[test]
fn idle_stream_blocks_drop_table_then_releases() {
    let dir = temp_dir("idle_stream_drop");
    let db = open_db(&dir, 4, 64);
    let mut writer = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut writer);

    writer
        .execute("CREATE INDEX idx_orders_region ON orders (region)")
        .unwrap();

    let reader = SqlSession::new(Arc::clone(&db));
    let mut stream = reader
        .execute_stream("SELECT id, region FROM orders")
        .unwrap();
    assert!(!stream.next_batch().unwrap().unwrap().is_empty());

    // Half-consumed autocommit read stream: FI-27 lets DROP INDEX and DROP TABLE succeed
    // immediately via deferred physical page reclamation, while active writers on `orders` still
    // block drops with `TransactionsActive`.
    let mut writer_txn = db.begin_owned_txn();
    let tid = db.table_id("orders").unwrap();
    writer_txn
        .insert(
            tid,
            vec![
                Value::Int32(9_999_999),
                Value::Int32(1),
                Value::VarChar("north".into()),
                Value::Int64(10),
                Value::Float64(1.0),
                Value::VarChar("active_writer".into()),
            ],
        )
        .unwrap();
    let blocked_table = db.drop_table("orders").unwrap_err();
    assert!(
        blocked_table
            .to_string()
            .contains("cannot drop table 'orders' while transactions are active"),
        "unexpected error while a writer on orders is open: {blocked_table}"
    );
    let blocked_index = db.drop_index("idx_orders_region").unwrap_err();
    assert!(
        blocked_index
            .to_string()
            .contains("cannot drop index 'idx_orders_region' while transactions are active"),
        "unexpected error while a writer on orders is open: {blocked_index}"
    );
    writer_txn.abort().unwrap();

    // Now only the half-consumed read stream is open: deferred drops succeed immediately, and the
    // open stream invalidates cleanly without touching freed pages.
    db.drop_index("idx_orders_region")
        .expect("read-only stream must not block DROP INDEX");
    db.drop_table("orders")
        .expect("read-only stream must not block DROP TABLE");
    assert!(!db.table_exists("orders"));
    let next = stream.next_batch();
    assert!(
        matches!(next, Some(Err(fdb::Error::StatementInvalidated(_)))),
        "expected StatementInvalidated on dropped table stream"
    );

    drop(stream);
    // Checkpoint reclaims the deferred-dropped pages now that the stream ended.
    db.checkpoint().unwrap();

    drop(reader);
    drop(writer);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Pins the DML scan row layout emitted by the planner: the columns that assignments and
/// RETURNING read, in table order, then `_row_id`. The predicate's columns are not returned.
#[test]
fn dml_scan_plans_emit_mapped_columns_then_row_id() {
    let dir = temp_dir("dml_scan_layout");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    // One user column, the narrowest shape a table can have.
    session.execute("CREATE TABLE one (a BIGINT)").unwrap();
    session.execute("INSERT INTO one VALUES (1), (2)").unwrap();
    session
        .execute("CREATE TABLE three (a BIGINT, b VARCHAR, c INT)")
        .unwrap();

    for (sql, expected) in [
        ("UPDATE one SET a = a + 1 WHERE a > 0", vec!["a"]),
        ("DELETE FROM one WHERE a > 0", vec![]),
        ("UPDATE three SET c = 1 WHERE a > 0", vec![]),
        ("UPDATE three SET c = c + a, a = 2", vec!["a", "c"]),
        (
            "UPDATE three SET c = 1 WHERE a > 0 RETURNING c, _row_id, b",
            vec!["b", "c"],
        ),
        ("DELETE FROM three WHERE a > 0", vec![]),
        (
            "DELETE FROM three WHERE a > 0 RETURNING *",
            vec!["a", "b", "c"],
        ),
    ] {
        let prepared = session.prepare(sql).unwrap();
        let plan = prepared.plan();
        let scan = match &*plan {
            PhysicalPlan::ScanUpdate { scan, .. } | PhysicalPlan::ScanDelete { scan, .. } => scan,
            other => panic!("{sql}: expected a scan DML plan, got {other:?}"),
        };
        let names: Vec<&str> = scan
            .output_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        let mut want = expected.clone();
        want.push("_row_id");
        assert_eq!(names, want, "{sql}: DML scan row layout");

        // The layout contract only holds if the scan is also pinned to source order (`F-001`).
        assert!(scan.serial, "{sql}: DML scan plan must be serial");
        scan.validate().expect("DML scan plan must validate");
    }

    // The weight column must carry real Z-set weights, not a default: deleting then reading
    // back through a DML scan still reports the surviving row exactly once.
    assert_eq!(
        query_rows(
            session
                .execute("DELETE FROM one WHERE a = 1 RETURNING a")
                .unwrap()
        ),
        vec![vec![Value::Int64(1)]]
    );
    assert_eq!(
        sorted_rows(query_rows(session.execute("SELECT a FROM one").unwrap())),
        vec![vec![Value::Int64(2)]]
    );

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for `review` finding `F-011` (and audit §6 item 6): `pipelines_executed` was
/// incremented lazily on the streaming final stage's first poll, so a stream that was opened and
/// dropped unpolled reported one pipeline fewer than the identical materialized execution.
#[test]
fn pipelines_executed_matches_between_materialized_and_streaming_paths() {
    let dir = temp_dir("pipelines_executed_parity");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (k BIGINT, v BIGINT)")
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30), (3, 40), (3, 50)")
        .unwrap();

    // One plan per breaker count: 0 upstream stages, 1 (aggregate), and 2 (aggregate + sort).
    for sql in [
        "SELECT k FROM t",
        "SELECT k, count(*) FROM t GROUP BY k",
        "SELECT k, count(*) FROM t GROUP BY k ORDER BY k",
        "WITH g AS (SELECT DISTINCT k FROM t) SELECT x.k FROM g x, g y",
    ] {
        session.execute(sql).unwrap();
        let materialized = session.last_exec_stats().pipelines_executed;
        assert!(
            materialized >= 1,
            "{sql}: expected at least the final pipeline"
        );

        // Opened and never polled: the count must already match.
        let unpolled = session.execute_stream(sql).unwrap();
        assert_eq!(
            unpolled.stats().pipelines_executed,
            materialized,
            "{sql}: unpolled stream must report the same pipelines_executed"
        );
        drop(unpolled);

        // Fully drained: still the same, i.e. polling must not double-count.
        let mut stream = session.execute_stream(sql).unwrap();
        while let Some(batch) = stream.next_batch() {
            batch.unwrap();
        }
        assert_eq!(
            stream.stats().pipelines_executed,
            materialized,
            "{sql}: drained stream must report the same pipelines_executed"
        );
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for `review` finding `F-018` (and audit §6 item 4): `EXPLAIN` must print the
/// fields that discriminate one physical plan from another, not only the mandated tag names.
///
/// Covers the two physical tags asserted nowhere else (`Sort`, `CteSpoolSink`), the
/// `SpoolSource` `ordered` flag that shared-CTE determinism (`F-012`) depends on, `_row_id`
/// range pushdown on `PaxMorselSource` (bounds plus their inclusivity), `IndexScan` key bounds
/// and residual filters, and `Display` (never `Debug`) rendering of limit/offset expressions.
#[test]
fn explain_prints_discriminating_plan_fields_and_breaker_tags() {
    let dir = temp_dir("explain_fields");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE items (id BIGINT, category VARCHAR NOT NULL, price BIGINT)")
        .unwrap();
    session
        .execute("CREATE INDEX idx_cat_price ON items (category, price)")
        .unwrap();
    session
        .execute(
            "INSERT INTO items VALUES
                 (1, 'book', 10), (2, 'book', 20), (3, 'book', 30),
                 (4, 'game', 15), (5, 'game', 45)",
        )
        .unwrap();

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
    /// The single de-indented plan line whose operator starts with `tag`.
    fn only_line(plan: &str, tag: &str) -> String {
        let mut hits = plan
            .lines()
            .map(str::trim)
            .filter(|l| l.starts_with(tag))
            .map(str::to_string);
        let first = hits
            .next()
            .unwrap_or_else(|| panic!("no `{tag}` line in plan:\n{plan}"));
        assert_eq!(hits.next(), None, "`{tag}` is not unique in plan:\n{plan}");
        first
    }
    fn lines_with(plan: &str, tag: &str) -> Vec<String> {
        let hits: Vec<String> = plan
            .lines()
            .map(str::trim)
            .filter(|l| l.starts_with(tag))
            .map(str::to_string)
            .collect();
        assert!(!hits.is_empty(), "no `{tag}` line in plan:\n{plan}");
        hits
    }

    // 1. `ORDER BY` with no limit lowers to the `Sort` breaker, read back through an *ordered*
    //    `SpoolSource`: the two sides of order-preserving execution, both visible in EXPLAIN.
    let sort_plan = explain(&mut session, "SELECT id FROM items ORDER BY price DESC, id");
    assert_eq!(
        only_line(&sort_plan, "=> Sort"),
        "=> Sort [spool=#0, keys=2]",
        "plan:\n{sort_plan}"
    );
    assert_eq!(
        only_line(&sort_plan, "SpoolSource"),
        "SpoolSource [spool=#0, ordered=true]",
        "plan:\n{sort_plan}"
    );

    // 2. A shared *ordered* CTE spools the sorted rows once and every reader sees `ordered=true`.
    let ordered_cte = explain(
        &mut session,
        "WITH c AS (SELECT id FROM items ORDER BY price)
         SELECT (SELECT MIN(id) FROM c), (SELECT MAX(id) FROM c)",
    );
    assert_eq!(
        only_line(&ordered_cte, "=> CteSpoolSink"),
        "=> CteSpoolSink [spool=#1]",
        "plan:\n{ordered_cte}"
    );
    let shared_readers = lines_with(&ordered_cte, "SpoolSource [spool=#1");
    assert_eq!(shared_readers.len(), 2, "plan:\n{ordered_cte}");
    for line in &shared_readers {
        assert_eq!(
            line, "SpoolSource [spool=#1, ordered=true]",
            "ordered shared CTE reader must advertise ordered=true, plan:\n{ordered_cte}"
        );
    }

    // 3. A shared *unordered* CTE prints `ordered=false` on every reader of its spool.
    let unordered_cte = explain(
        &mut session,
        "WITH c AS MATERIALIZED (SELECT id, price FROM items WHERE price > 5)
         SELECT a.id FROM c a JOIN c b ON a.id = b.id",
    );
    assert_eq!(
        only_line(&unordered_cte, "=> CteSpoolSink"),
        "=> CteSpoolSink [spool=#0]",
        "plan:\n{unordered_cte}"
    );
    let unordered_readers = lines_with(&unordered_cte, "SpoolSource [spool=#0");
    assert_eq!(unordered_readers.len(), 2, "plan:\n{unordered_cte}");
    for line in &unordered_readers {
        assert_eq!(
            line, "SpoolSource [spool=#0, ordered=false]",
            "unordered shared CTE reader must advertise ordered=false, plan:\n{unordered_cte}"
        );
    }

    // 4. `_row_id` range pushdown is visible on `PaxMorselSource`, inclusivity included:
    //    `[` / `]` for an inclusive endpoint, `(` / `)` for an exclusive one.
    let half_open = explain(
        &mut session,
        "SELECT id FROM items WHERE _row_id >= 2 AND _row_id < 5",
    );
    let half_open_line = only_line(&half_open, "PaxMorselSource");
    assert!(
        half_open_line.contains("row_id_bounds=[2,5)"),
        "missing _row_id range pushdown: {half_open_line}"
    );
    let flipped = explain(
        &mut session,
        "SELECT id FROM items WHERE _row_id > 1 AND _row_id <= 4",
    );
    assert!(
        only_line(&flipped, "PaxMorselSource").contains("row_id_bounds=(1,4]"),
        "exclusive lower / inclusive upper bounds must be distinguishable:\n{flipped}"
    );
    // An unbounded scan omits the key entirely rather than printing `None`.
    let unbounded = explain(&mut session, "SELECT id FROM items");
    assert_eq!(
        only_line(&unbounded, "PaxMorselSource"),
        "PaxMorselSource [table=items, projection=[0], row_id=false]",
        "plan:\n{unbounded}"
    );

    // 5. `IndexScan` shows its `eq_prefix` / range key expressions and residual filters.
    let index_plan = explain(
        &mut session,
        "SELECT id, price FROM items WHERE category = 'book' AND price >= 15 AND price < 35",
    );
    let index_line = only_line(&index_plan, "IndexScan");
    for needle in [
        "index=idx_cat_price",
        "unique=false",
        "eq_prefix=['book']",
        "range=[15,35)",
        "filters=[(category = 'book') AND (price >= 15) AND (price < 35)]",
    ] {
        assert!(
            index_line.contains(needle),
            "IndexScan line missing `{needle}`: {index_line}"
        );
    }

    // 6. Limit / offset expressions render through `Display`, never `Debug`.
    let topk = explain(
        &mut session,
        "SELECT id FROM items ORDER BY price LIMIT 3 OFFSET 2",
    );
    assert_eq!(
        only_line(&topk, "=> TopK"),
        "=> TopK [spool=#0, keys=1, limit=3, offset=2]",
        "plan:\n{topk}"
    );
    let limit_only = explain(&mut session, "SELECT id FROM items LIMIT 3 OFFSET 2");
    assert_eq!(
        only_line(&limit_only, "-> LimitOffset"),
        "-> LimitOffset [limit=3, offset=2]",
        "plan:\n{limit_only}"
    );
    for plan in [
        &sort_plan,
        &ordered_cte,
        &unordered_cte,
        &half_open,
        &flipped,
        &index_plan,
        &topk,
        &limit_only,
    ] {
        assert!(
            !plan.contains("Some(") && !plan.contains("Literal("),
            "EXPLAIN must not leak Debug formatting:\n{plan}"
        );
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Regression test for `review` finding `F-032`: `PhysicalPlan::Query::output_columns` was the
/// bind-time `Vec<ColumnMeta>` while the pipeline builds its arrays from post-optimizer graph
/// types. The optimizer inserts coercing `Cast`s and constant-folds, so the two could disagree
/// and a `SqlResult::Query` could report rows that do not match its own column metadata.
/// `F-025` is covered here too: a prefix selection over a materialized view must keep the
/// view's full width, so the projection is neither dropped as an identity nor misindexed.
#[test]
fn query_rows_always_match_their_declared_column_metadata() {
    let dir = temp_dir("declared_types");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (a INT, b BIGINT, c DOUBLE, d VARCHAR)")
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1, 10, 1.5, 'x'), (2, 20, 2.5, 'y')")
        .unwrap();
    // Five-column view so a prefix selection cannot be mistaken for a full identity.
    session
        .execute(
            "CREATE MATERIALIZED VIEW mv AS
             SELECT a, count(*) AS n, sum(b) AS sb, min(c) AS mc, max(d) AS md
             FROM t GROUP BY a",
        )
        .unwrap();

    let queries = [
        // Set-operation branch coercion: the optimizer casts branches to a common type.
        "SELECT NULL AS x UNION SELECT CAST(1 AS INT) UNION SELECT 2",
        "SELECT a FROM t UNION ALL SELECT b FROM t",
        "SELECT CAST(a AS BIGINT) + b FROM t",
        // Constant folding.
        "SELECT 1 + 1, 2.0 * 3, 'a' || 'b' FROM t",
        "SELECT a, count(*), sum(b), avg(c) FROM t GROUP BY a",
        "SELECT a, b FROM t ORDER BY b DESC LIMIT 1",
        "SELECT DISTINCT a FROM t",
        // Materialized view: full width, and a single-column prefix selection of it.
        "SELECT * FROM mv",
        "SELECT md FROM mv",
        "SELECT a, n FROM mv ORDER BY a",
    ];

    for sql in queries {
        let SqlResult::Query { columns, rows } = session.execute(sql).unwrap() else {
            panic!("{sql}: expected a query result");
        };
        for row in &rows {
            assert_eq!(
                row.len(),
                columns.len(),
                "{sql}: row width must match column count"
            );
            for (val, col) in row.iter().zip(&columns) {
                assert_eq!(
                    &coerce_value(val.clone(), col.data_type).unwrap(),
                    val,
                    "{sql}: value {val:?} is not in its declared column type {:?}",
                    col.data_type
                );
            }
        }
        // The streaming path publishes its schema from the pipeline, so it must agree with the
        // reconciled metadata rather than with the stale bind-time types.
        let stream = session.execute_stream(sql).unwrap();
        let schema = stream.schema();
        assert_eq!(schema.fields().len(), columns.len(), "{sql}: schema width");
        for (field, col) in schema.fields().iter().zip(&columns) {
            assert_eq!(
                field.data_type(),
                &col.data_type.to_arrow_type(),
                "{sql}: column '{}' declared {:?} but the stream publishes {:?}",
                col.name,
                col.data_type,
                field.data_type()
            );
        }
    }

    // The view's own rows are unaffected by the prefix selection above.
    assert_eq!(
        sorted_rows(query_rows(session.execute("SELECT md FROM mv").unwrap())),
        vec![
            vec![Value::VarChar("x".into())],
            vec![Value::VarChar("y".into())]
        ]
    );

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-019` / `F-020`: a large `LIMIT` and a set operation must both still produce the exact
/// single-threaded answer once they are allowed to fan out across workers.
///
/// With `target_batch_size = 32` and `worker_threads = 4` the parallel-limit threshold is
/// `128`, so `LIMIT 400` runs the shared-budget `LimitOffsetOp` over a split morsel list while
/// `LIMIT 5` stays serial and keeps scan order. The `UNION ALL` / `EXCEPT` branches run through
/// `ConcatSource`, which now reports the minimum parallelism over its branches instead of 1.
#[test]
fn large_limit_and_set_operations_match_single_thread_under_parallelism() {
    let dir1 = temp_dir("par_limit_1");
    let dir4 = temp_dir("par_limit_4");
    let db1 = open_db(&dir1, 1, 32);
    let db4 = open_db(&dir4, 4, 32);
    let mut s1 = SqlSession::new(Arc::clone(&db1));
    let mut s4 = SqlSession::new(Arc::clone(&db4));
    seed_multi_leaf_schema(&mut s1);
    seed_multi_leaf_schema(&mut s4);

    // Order-insensitive shapes: the exact multiset must agree between 1 and 4 workers.
    let set_ops = [
        "SELECT id FROM orders UNION ALL SELECT order_id FROM refunds",
        "SELECT id FROM orders UNION SELECT order_id FROM refunds",
        "SELECT id FROM orders EXCEPT SELECT order_id FROM refunds",
        "SELECT region FROM orders UNION ALL SELECT tier FROM customers",
    ];
    for sql in set_ops {
        let expected = sorted_rows(query_rows(s1.execute(sql).unwrap()));
        assert!(!expected.is_empty(), "{sql}: fixture produced no rows");
        for attempt in 0..5 {
            let got = sorted_rows(query_rows(s4.execute(sql).unwrap()));
            assert_eq!(
                got, expected,
                "{sql}: attempt {attempt} diverged on 4 workers"
            );
        }
    }

    // A large `LIMIT` is satisfied by an arbitrary qualifying subset once it goes parallel, so
    // assert the count exactly and membership against the full serial answer.
    let filtered = "SELECT id FROM orders WHERE amount > -100";
    let all_ids: Vec<Value> = query_rows(s1.execute(filtered).unwrap())
        .into_iter()
        .map(|mut r| r.pop().unwrap())
        .collect();
    assert!(
        all_ids.len() > 400,
        "fixture must exceed the limit under test, got {}",
        all_ids.len()
    );
    let limited = format!("{filtered} LIMIT 400");
    for attempt in 0..10 {
        let rows = query_rows(s4.execute(&limited).unwrap());
        assert_eq!(rows.len(), 400, "attempt {attempt}: wrong row count");
        let mut ids: Vec<Value> = rows.into_iter().map(|mut r| r.pop().unwrap()).collect();
        let before = ids.len();
        ids.sort_by_key(|a| OrdValue(a.clone()));
        ids.dedup();
        assert_eq!(ids.len(), before, "attempt {attempt}: duplicate rows");
        for id in &ids {
            assert!(
                all_ids.contains(id),
                "attempt {attempt}: {id:?} does not qualify"
            );
        }
    }

    // A small `LIMIT` (at or below the threshold) stays serial, so it is still the first N rows
    // in scan order and byte-identical to the single-threaded result.
    for sql in [
        format!("{filtered} LIMIT 5"),
        format!("{filtered} LIMIT 5 OFFSET 7"),
        // A non-zero OFFSET keeps even a large limit serial.
        format!("{filtered} LIMIT 400 OFFSET 3"),
    ] {
        let expected = query_rows(s1.execute(&sql).unwrap());
        for attempt in 0..5 {
            assert_eq!(
                query_rows(s4.execute(&sql).unwrap()),
                expected,
                "{sql}: attempt {attempt} must keep scan order"
            );
        }
    }

    drop(s1);
    drop(s4);
    drop(db1);
    drop(db4);
    let _ = std::fs::remove_dir_all(&dir1);
    let _ = std::fs::remove_dir_all(&dir4);
}

/// `F-026`: a query-level `VALUES` relation is built columnar from cells folded once, so a large
/// `INSERT INTO t SELECT ... FROM (VALUES ...)` no longer runs row-oriented through the pipeline.
///
/// Covers the shapes that reach `SourceDesc::Values`: a bare `VALUES`, a derived table, an
/// `INSERT ... SELECT` over one, and a prepared statement whose cells are parameters.
#[test]
fn query_level_values_relations_are_built_columnar_and_stay_correct() {
    let dir = temp_dir("values_columnar");
    let db = open_db(&dir, 4, 32);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE dest (k BIGINT NOT NULL, label VARCHAR)")
        .unwrap();

    // 500 rows spans many chunks at target_batch_size = 32, and mixes inline (<= 12B) with
    // overflow (> 12B) string payloads plus NULLs.
    const N: i64 = 500;
    let tuples: Vec<String> = (1..=N)
        .map(|i| {
            if i % 7 == 0 {
                format!("({i}, NULL)")
            } else if i % 2 == 0 {
                format!("({i}, 'long_overflow_values_payload_{i:05}_padding')")
            } else {
                format!("({i}, 'v{i}')")
            }
        })
        .collect();
    let values_list = tuples.join(", ");

    let expected: Vec<Vec<Value>> = (1..=N)
        .map(|i| {
            let label = if i % 7 == 0 {
                Value::Null
            } else if i % 2 == 0 {
                Value::VarChar(format!("long_overflow_values_payload_{i:05}_padding"))
            } else {
                Value::VarChar(format!("v{i}"))
            };
            vec![Value::Int64(i), label]
        })
        .collect();

    // Bare `VALUES` and a derived table both lower to the same source.
    for sql in [
        format!("VALUES {values_list}"),
        format!("SELECT * FROM (VALUES {values_list}) AS v"),
    ] {
        let rows = query_rows(session.execute(&sql).unwrap());
        assert_eq!(rows.len(), N as usize, "row count");
        assert_eq!(sorted_rows(rows), sorted_rows(expected.clone()));
    }

    // `INSERT ... SELECT` over a `VALUES` relation: the scan input is the columnar source.
    session
        .execute(&format!(
            "INSERT INTO dest SELECT * FROM (VALUES {values_list}) AS v"
        ))
        .unwrap();
    assert_eq!(
        sorted_rows(query_rows(
            session.execute("SELECT k, label FROM dest").unwrap()
        )),
        sorted_rows(expected.clone())
    );

    // A filter and an aggregate over the `VALUES` relation agree with the expected rows.
    assert_eq!(
        query_rows(
            session
                .execute(&format!(
                    "SELECT count(*), sum(column1) FROM (VALUES {values_list}) AS v WHERE column1 > 250"
                ))
                .unwrap()
        ),
        vec![vec![Value::Int64(250), Value::Int64((251..=N).sum())]]
    );

    // Parameter cells are folded at source construction; the folded values must be the ones
    // that reach the stream. The casts are explicit because an untyped `$n` inside `VALUES`
    // binds as VarChar, so the declared column type (not the supplied value) would decide the
    // output type - unchanged by this fix, but it would obscure what the test is checking.
    let prepared = session
        .prepare("SELECT * FROM (VALUES (CAST($1 AS BIGINT), $2), (CAST($3 AS BIGINT), $4)) AS v")
        .unwrap();
    assert_eq!(
        query_rows(
            session
                .execute_prepared(
                    &prepared,
                    &[
                        Value::Int64(11),
                        Value::VarChar("param_overflow_payload_one".into()),
                        Value::Int64(22),
                        Value::Null,
                    ],
                )
                .unwrap()
        ),
        vec![
            vec![
                Value::Int64(11),
                Value::VarChar("param_overflow_payload_one".into())
            ],
            vec![Value::Int64(22), Value::Null],
        ]
    );

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-028`: a `SqlBatchStream` validates its catalog stamps once at open, but then lives
/// arbitrarily long. `ALTER TABLE ... ADD COLUMN` bumps `schema.version` in place and is *not*
/// blocked by an active read snapshot (unlike `DROP TABLE` / `DROP INDEX`), so without a
/// per-batch re-check the stream keeps emitting batches shaped by its captured projection after
/// the schema it was planned against is gone.
#[test]
fn live_stream_fails_when_concurrent_ddl_invalidates_its_schema_stamp() {
    let dir = temp_dir("stream_stamp_alter");
    let db = open_db(&dir, 4, 64);
    let mut writer = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut writer);

    let reader = SqlSession::new(Arc::clone(&db));
    let mut stream = reader
        .execute_stream("SELECT id, region FROM orders")
        .unwrap();
    // Drain a known number of batches first, so the handshake is deterministic rather than
    // timing-dependent: the invalidation lands strictly between batch 2 and batch 3.
    for i in 0..2 {
        assert!(
            !stream.next_batch().expect("batch").expect("ok").is_empty(),
            "batch {i} should be non-empty before any DDL"
        );
    }

    // DDL on an *unrelated* table must not invalidate this stream. Without this the fix could
    // pass by being over-broad and failing every stream on any DDL at all.
    writer
        .execute("ALTER TABLE customers ADD COLUMN unrelated_col INT")
        .unwrap();
    assert!(
        !stream.next_batch().expect("batch").expect("ok").is_empty(),
        "DDL on customers must not invalidate a stream over orders"
    );

    // Now invalidate the stamp this stream actually holds, from a second session.
    writer
        .execute("ALTER TABLE orders ADD COLUMN added_mid_stream INT")
        .unwrap();
    let err = stream
        .next_batch()
        .expect("the stream must report the invalidation rather than ending cleanly")
        .expect_err("the stream must not keep emitting batches after its schema changed");
    let message = err.to_string();
    assert!(
        message.contains("invalidated") && message.contains("orders"),
        "unexpected error: {message}"
    );
    // Terminal: the stream stays ended rather than resuming on the next poll.
    assert!(stream.next_batch().is_none());

    // The invalidation path must release the MVCC snapshot like every other failure exit, so a
    // gated DDL succeeds even while the (dead) stream value is still alive.
    db.drop_table("refunds")
        .expect("an invalidation-terminated stream must have released its snapshot");

    drop(stream);
    drop(reader);
    drop(writer);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-028`, view half: `Database::drop_view` takes only `commit_ddl_gate.write()` and is
/// completely ungated on active transactions, so a live stream over a materialized view must
/// notice the view disappearing mid-iteration.
#[test]
fn live_stream_fails_when_its_materialized_view_is_dropped() {
    let dir = temp_dir("stream_stamp_view");
    let db = open_db(&dir, 4, 64);
    let mut writer = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut writer);
    // 135 distinct cust_ids spans several batches at target_batch_size = 64.
    writer
        .execute(
            "CREATE MATERIALIZED VIEW orders_by_cust AS
             SELECT cust_id, count(*) AS n FROM orders GROUP BY cust_id",
        )
        .unwrap();

    let reader = SqlSession::new(Arc::clone(&db));
    let mut stream = reader
        .execute_stream("SELECT cust_id, n FROM orders_by_cust")
        .unwrap();
    assert!(!stream.next_batch().expect("batch").expect("ok").is_empty());

    assert!(db.drop_view("orders_by_cust").unwrap());
    let err = stream
        .next_batch()
        .expect("the stream must report the dropped view rather than ending cleanly")
        .expect_err("the stream must not keep emitting batches from a dropped view");
    let message = err.to_string();
    assert!(
        message.contains("invalidated") && message.contains("orders_by_cust"),
        "unexpected error: {message}"
    );
    assert!(stream.next_batch().is_none());

    drop(stream);
    drop(reader);
    drop(writer);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-003` (part a): `SqlBatchStream::schema()` is the schema every yielded batch actually
/// carries, for every query shape — not just the `UNION ALL` / `PointGet` / `CROSS JOIN` shapes
/// already covered elsewhere in this file.
///
/// The highest-yield case is a bare scan of a `NOT NULL` column: the planner's `schema_for_cols`
/// hard-codes `nullable: true`, while a bare `PaxMorselSource` emits the storage schema built
/// from the table's real flags, so the two disagree unless the final stage normalizes its
/// batches (`align_batch_schema`). Nullability is therefore asserted explicitly — comparing
/// `SchemaRef`s alone would still catch it, but a field-by-field check names the culprit.
///
/// `arrow-ipc` is not a dependency of this crate, so an IPC `StreamWriter` is not reachable
/// without adding one. `RecordBatch::try_new` is used instead: it performs the same validation a
/// writer would (every column's type must match its field, and a non-nullable field must contain
/// no nulls), so a batch that it accepts under the advertised schema is one a writer would accept.
#[test]
fn stream_schema_is_honored_by_every_batch_across_query_shapes() {
    let dir = temp_dir("stream_schema_matrix");
    let db = open_db(&dir, 4, 16);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute(
            "CREATE TABLE sm (
                k INT NOT NULL PRIMARY KEY,
                grp VARCHAR NOT NULL,
                v BIGINT,
                f DOUBLE
            )",
        )
        .unwrap();
    session.execute("BEGIN").unwrap();
    for i in 1..=120i32 {
        session
            .execute(&format!(
                "INSERT INTO sm VALUES ({i}, 'g{}', {}, {}.5)",
                i % 7,
                if i % 11 == 0 {
                    "NULL".to_string()
                } else {
                    (i64::from(i) * 3).to_string()
                },
                i
            ))
            .unwrap();
    }
    session.execute("COMMIT").unwrap();
    // Second table so the UNION ALL branches carry *different* source column names.
    session.execute("CREATE TABLE sm2 (other BIGINT)").unwrap();
    session
        .execute("INSERT INTO sm2 VALUES (900), (901), (902)")
        .unwrap();

    let shapes: [(&str, &str); 9] = [
        // The nullability divergence: `k` and `grp` are NOT NULL in storage.
        ("not-null bare scan", "SELECT k, grp FROM sm"),
        ("nullable bare scan", "SELECT v, f FROM sm"),
        (
            "group by",
            "SELECT grp, count(*), sum(v) FROM sm GROUP BY grp",
        ),
        ("order by", "SELECT k, v FROM sm ORDER BY v DESC"),
        ("distinct", "SELECT DISTINCT grp FROM sm"),
        ("limit zero", "SELECT k, grp FROM sm LIMIT 0"),
        ("zero columns", "SELECT FROM sm"),
        // F-003 (part b): branches whose source columns are named differently must still
        // publish one consistent set of field names.
        (
            "union all mismatched branch names",
            "SELECT v FROM sm UNION ALL SELECT other FROM sm2",
        ),
        ("top k", "SELECT k, v FROM sm ORDER BY k LIMIT 10 OFFSET 5"),
    ];

    for (label, sql) in shapes {
        let mut stream = session.execute_stream(sql).unwrap();
        let advertised = stream.schema();
        let mut batches = 0usize;
        let mut rows = 0usize;
        while let Some(item) = stream.next_batch() {
            let eb = item.unwrap_or_else(|e| panic!("{label}: stream errored: {e}"));
            assert_eq!(
                eb.batch.schema(),
                advertised,
                "{label}: batch {batches} schema must equal the advertised stream schema"
            );
            // Field-by-field, so a nullability-only divergence names the offending column.
            for (got, want) in eb.batch.schema().fields().iter().zip(advertised.fields()) {
                assert_eq!(got.name(), want.name(), "{label}: field name");
                assert_eq!(got.data_type(), want.data_type(), "{label}: field type");
                assert_eq!(
                    got.is_nullable(),
                    want.is_nullable(),
                    "{label}: field '{}' nullability",
                    want.name()
                );
            }
            // Would an IPC writer built from the advertised schema accept this batch?
            if !advertised.fields().is_empty() {
                arrow_array::RecordBatch::try_new(
                    Arc::clone(&advertised),
                    eb.batch.columns().to_vec(),
                )
                .unwrap_or_else(|e| {
                    panic!("{label}: batch {batches} is not valid under the advertised schema: {e}")
                });
            }
            batches += 1;
            rows += eb.num_rows();
        }
        match label {
            "limit zero" => assert_eq!(rows, 0, "{label}: must yield no rows"),
            "zero columns" => assert_eq!(advertised.fields().len(), 0, "{label}: width"),
            "top k" => assert_eq!(rows, 10, "{label}: row count"),
            "union all mismatched branch names" => {
                assert_eq!(rows, 123, "{label}: row count");
                assert_eq!(advertised.fields().len(), 1, "{label}: width");
            }
            _ => assert!(rows > 0, "{label}: expected rows"),
        }
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-004`: pin the documented `ExecutionStats` reporting contract on `SqlSession`.
///
/// `last_exec_stats()` is documented as telemetry "from the most recent **materialized**
/// statement executed via `execute`, `execute_params`, `execute_prepared`, or `execute_batch`",
/// with streaming queries reporting via `SqlBatchStream::stats()` instead. Three consequences
/// follow, and all three are asserted here because each could regress independently:
/// per-statement reset (not cumulative), streaming leaving the materialized counter untouched,
/// and `execute_batch` reporting its final statement.
#[test]
fn last_exec_stats_reports_the_last_materialized_statement_only() {
    let dir = temp_dir("stats_contract");
    let db = open_db(&dir, 4, 16);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE st (k INT NOT NULL PRIMARY KEY, v BIGINT)")
        .unwrap();
    session.execute("BEGIN").unwrap();
    for i in 1..=200i32 {
        session
            .execute(&format!(
                "INSERT INTO st VALUES ({i}, {})",
                i64::from(i) * 2
            ))
            .unwrap();
    }
    session.execute("COMMIT").unwrap();

    // A materialized scan reports its own work.
    let full = query_rows(session.execute("SELECT k, v FROM st").unwrap());
    assert_eq!(full.len(), 200);
    let scan_stats = session.last_exec_stats();
    assert_eq!(
        scan_stats.rows_scanned, 200,
        "a full scan must report every row it scanned"
    );
    assert!(scan_stats.batches_processed > 1, "multi-batch at size 16");
    assert!(scan_stats.pipelines_executed >= 1);

    // Running it again reports the same numbers rather than doubling them: `execute_plan`
    // resets the counter per statement, so the value is never cumulative.
    let again = query_rows(session.execute("SELECT k, v FROM st").unwrap());
    assert_eq!(again.len(), 200);
    assert_eq!(
        session.last_exec_stats().rows_scanned,
        scan_stats.rows_scanned,
        "stats must be per-statement, not accumulated across executions"
    );

    // A PointGet reports only its single row, proving the reset is real and not a coincidence
    // of running the same statement twice.
    let _ = session
        .execute("SELECT v FROM st WHERE _row_id = 1")
        .unwrap();
    assert_eq!(
        session.last_exec_stats().rows_scanned,
        1,
        "a point lookup must not inherit the previous scan's row count"
    );

    // Streaming does NOT touch the materialized counter: the stream reports separately.
    let before_stream = session.last_exec_stats();
    let mut stream = session.execute_stream("SELECT k, v FROM st").unwrap();
    let mut streamed_rows = 0usize;
    while let Some(item) = stream.next_batch() {
        streamed_rows += item.unwrap().num_rows();
    }
    assert_eq!(streamed_rows, 200);
    let stream_stats = stream.stats();
    assert_eq!(
        stream_stats.rows_scanned, 200,
        "SqlBatchStream::stats() is where streaming telemetry is reported"
    );
    drop(stream);
    assert_eq!(
        session.last_exec_stats().rows_scanned,
        before_stream.rows_scanned,
        "a streaming query must leave last_exec_stats on its last materialized statement"
    );
    assert_eq!(
        session.last_exec_stats().batches_processed,
        before_stream.batches_processed,
        "a streaming query must not alter materialized batches_processed"
    );

    // `execute_batch` reports its *final* statement's telemetry.
    let results = session
        .execute_batch("SELECT k FROM st; SELECT v FROM st WHERE _row_id = 2")
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(
        session.last_exec_stats().rows_scanned,
        1,
        "execute_batch must report the last statement in the batch, not the sum"
    );

    // A prepared statement reports through the same counter.
    let prepared = session
        .prepare("SELECT v FROM st WHERE k > $1 AND k <= $2")
        .unwrap();
    let _ = session
        .execute_prepared(&prepared, &[Value::Int32(150), Value::Int32(200)])
        .unwrap();
    assert_eq!(
        session.last_exec_stats().rows_scanned,
        50,
        "k is the primary key, so the range is pushed into the index scan and only the 50 \
         qualifying rows are ever scanned"
    );

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-027`: `UPDATE`'s per-row `SET` assignments are evaluated by scalar `eval_expr`
/// (`eval_assignments`), while every query path evaluates the same expression through `VecExpr`.
/// The plan accepts that scalar site, so this test is what holds the two implementations to the
/// same answers end to end: for each expression, `UPDATE t SET target = <expr>` must store
/// exactly the values `SELECT <expr> FROM t` produces, row for row.
///
/// `src/exec/vec_expr.rs` already fuzzes scalar-vs-`VecExpr` parity at the expression level; this
/// covers the SQL level, where coercion to the target column's declared type and
/// `validate_for_column` also apply.
#[test]
fn update_set_assignments_agree_with_vectorized_query_evaluation() {
    let dir = temp_dir("set_differential");
    let db = open_db(&dir, 4, 16);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute(
            "CREATE TABLE d (
                k INT NOT NULL PRIMARY KEY,
                i BIGINT,
                f DOUBLE,
                s VARCHAR,
                tgt_i BIGINT,
                tgt_f DOUBLE,
                tgt_s VARCHAR
            )",
        )
        .unwrap();
    // Rows chosen to hit the boundaries the repo's differential suite cares about: integer
    // MIN/MAX, +/-0.0, NULL in every operand position, and inline vs overflow strings.
    let seed: [(i32, &str, &str, &str); 8] = [
        (1, "0", "0.0", "'a'"),
        (
            2,
            "-1",
            "-0.0",
            "'overflow_string_payload_beyond_twelve_bytes'",
        ),
        (3, "9223372036854775807", "1.5", "'c'"),
        (4, "-9223372036854775807", "-1.5", "''"),
        (5, "NULL", "0.0", "NULL"),
        (6, "42", "NULL", "'f'"),
        (7, "-7", "2.25", "'gg'"),
        (8, "1000000", "1e308", "'h'"),
    ];
    session.execute("BEGIN").unwrap();
    for (k, i, f, s) in seed {
        session
            .execute(&format!(
                "INSERT INTO d (k, i, f, s) VALUES ({k}, {i}, {f}, {s})"
            ))
            .unwrap();
    }
    session.execute("COMMIT").unwrap();

    // (expression, target column) pairs. Each must round-trip identically through both paths.
    let cases: [(&str, &str); 18] = [
        // NULL propagation and arithmetic.
        ("i + 1", "tgt_i"),
        ("i - 1", "tgt_i"),
        ("i * 2", "tgt_i"),
        ("-i", "tgt_i"),
        // Cross-numeric promotion: BIGINT operand with a DOUBLE operand.
        ("i + f", "tgt_f"),
        ("f * 2.0", "tgt_f"),
        ("f / 2.0", "tgt_f"),
        // -0.0 vs +0.0 must survive identically through both paths.
        ("f + 0.0", "tgt_f"),
        ("f * -1.0", "tgt_f"),
        // Comparison / boolean folded into a stored value.
        ("CASE WHEN i > 0 THEN 1 ELSE 0 END", "tgt_i"),
        ("CASE WHEN f < 0.0 THEN f ELSE -f END", "tgt_f"),
        ("CASE WHEN i IS NULL THEN -1 ELSE i END", "tgt_i"),
        // COALESCE over a nullable column.
        ("COALESCE(i, -999)", "tgt_i"),
        ("COALESCE(s, 'was_null')", "tgt_s"),
        // Strings, inline and overflow.
        ("s || '_suffix'", "tgt_s"),
        ("SUBSTRING(s, 1, 3)", "tgt_s"),
        // Cross-type casts.
        ("CAST(f AS BIGINT)", "tgt_i"),
        ("CAST(i AS DOUBLE)", "tgt_f"),
    ];

    for (expr, target) in cases {
        // Compare *outcomes*, not just values: with i64::MAX and i64::MIN+1 in the fixture some
        // of these expressions legitimately raise checked-overflow errors, and the two paths
        // must agree on those too. Asserting only on the success cases would quietly skip the
        // most divergence-prone inputs.
        let vectorized = session.execute(&format!("SELECT k, {expr} FROM d"));
        let assigned = session.execute(&format!("UPDATE d SET {target} = {expr}"));

        match (vectorized, assigned) {
            (Ok(query_result), Ok(_)) => {
                let reference = sorted_rows(query_rows(query_result));
                let stored = sorted_rows(query_rows(
                    session
                        .execute(&format!("SELECT k, {target} FROM d"))
                        .unwrap(),
                ));
                assert_eq!(
                    stored, reference,
                    "expr `{expr}` stored into {target}: scalar SET assignment disagreed with \
                     vectorized evaluation"
                );
            }
            (Err(query_err), Err(assign_err)) => {
                assert_eq!(
                    query_err.to_string(),
                    assign_err.to_string(),
                    "expr `{expr}`: both paths rejected it but with different errors"
                );
            }
            (Ok(_), Err(assign_err)) => panic!(
                "expr `{expr}`: vectorized evaluation succeeded but the scalar SET \
                 assignment failed with {assign_err}"
            ),
            (Err(query_err), Ok(_)) => panic!(
                "expr `{expr}`: the scalar SET assignment succeeded but vectorized \
                 evaluation failed with {query_err}"
            ),
        }
    }

    // Both paths must also *fail* the same way, not just succeed the same way. A checked
    // overflow is raised by the scalar assignment and by the vectorized projection alike.
    let overflow = "i * 9223372036854775807";
    let query_err = session
        .execute(&format!("SELECT {overflow} FROM d"))
        .expect_err("vectorized evaluation must reject the overflow");
    let update_err = session
        .execute(&format!("UPDATE d SET tgt_i = {overflow}"))
        .expect_err("the scalar SET assignment must reject the same overflow");
    assert_eq!(
        query_err.to_string(),
        update_err.to_string(),
        "both paths must report checked overflow identically"
    );

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// R14: `PipelinePlan` is an immutable blueprint and every piece of mutable execution state is
/// per-invocation, so reusing one `PreparedStatement` must be side-effect free — both when
/// re-run sequentially and when run from many threads at once.
///
/// This is what catches a cached `Arc<SpoolBuffer>` or an `AtomicUsize` that leaked into a plan
/// descriptor instead of living in per-invocation runtime state: a spool retained across runs
/// would make run 3 differ from run 1 (stale or doubled rows), and a shared cursor would make
/// concurrent runs interfere.
#[test]
fn prepared_plan_reuse_is_side_effect_free_sequentially_and_concurrently() {
    let dir = temp_dir("prepared_reuse");
    let db = open_db(&dir, 4, 32);
    let mut session = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut session);

    // A plan with a breaker (the join build side) and a spool, so a leaked buffer would show.
    let prepared = session
        .prepare(
            "SELECT o.id, o.amount, c.tier
             FROM orders o
             JOIN customers c ON o.cust_id = c.id
             WHERE o.amount > $1 AND c.tier = $2
             ORDER BY o.id
             LIMIT $3",
        )
        .unwrap();
    let params_a = [
        Value::Int64(400),
        Value::VarChar("gold".into()),
        Value::Int64(10),
    ];
    let params_b = [
        Value::Int64(100),
        Value::VarChar("platinum_vip_member".into()),
        Value::Int64(5),
    ];

    // Run A, then B, then A again: run 3 must be byte-identical to run 1.
    let run1 = query_rows(session.execute_prepared(&prepared, &params_a).unwrap());
    let run2 = query_rows(session.execute_prepared(&prepared, &params_b).unwrap());
    let run3 = query_rows(session.execute_prepared(&prepared, &params_a).unwrap());
    assert_eq!(run1.len(), 10);
    assert_eq!(run2.len(), 5);
    assert_ne!(
        run1, run2,
        "the two parameter sets must select different rows"
    );
    assert_eq!(
        run1, run3,
        "re-running the same prepared plan with the same parameters must be byte-identical"
    );

    // Interleave the two parameter sets several more times: no run may drift from its reference.
    for round in 0..5 {
        assert_eq!(
            query_rows(session.execute_prepared(&prepared, &params_a).unwrap()),
            run1,
            "round {round}: parameter set A drifted"
        );
        assert_eq!(
            query_rows(session.execute_prepared(&prepared, &params_b).unwrap()),
            run2,
            "round {round}: parameter set B drifted"
        );
    }

    // The same `&PreparedStatement` shared across 8 threads. `execute_prepared` takes
    // `&mut self`, so each thread owns a `SqlSession`, but all of them share this one immutable
    // plan over the same `Arc<Database>` -- which is exactly the sharing R14 promises is safe.
    fn assert_sync<T: Sync>(_: &T) {}
    assert_sync(&prepared);

    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for t in 0..8 {
            let db = Arc::clone(&db);
            let prepared = &prepared;
            let barrier = &barrier;
            let (params, expected) = if t % 2 == 0 {
                (&params_a, &run1)
            } else {
                (&params_b, &run2)
            };
            handles.push(scope.spawn(move || {
                let mut worker = SqlSession::new(db);
                // Release all threads together so the executions genuinely overlap.
                barrier.wait();
                for round in 0..4 {
                    let got = query_rows(worker.execute_prepared(prepared, params).unwrap());
                    assert_eq!(
                        &got, expected,
                        "thread {t} round {round} diverged from the single-threaded reference"
                    );
                }
            }));
        }
        for h in handles {
            h.join().expect("no worker thread may panic");
        }
    });

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `F-011` / R12+R15: the final pipeline stage of a streaming query is lazy, so pulling one
/// batch must scan only that batch's worth of rows rather than the whole table.
///
/// The contract is shape-dependent and the test pins both halves: a streaming shape (plain or
/// filtered scan) is lazy, while a blocking operator (`ORDER BY`, `GROUP BY`, `DISTINCT`) has to
/// consume its whole input up front to produce its first row. Asserting laziness for a blocking
/// shape would be asserting a bug, so each shape is checked against what it actually promises.
#[test]
fn streaming_first_batch_scans_only_what_it_needs() {
    let dir = temp_dir("stream_laziness");
    let db = open_db(&dir, 1, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    seed_multi_leaf_schema(&mut session);
    // `orders` holds 900 rows; one batch is 64.
    let total_rows = 900u64;

    // Lazy shapes: one batch pulled => one source batch processed, a small fraction scanned.
    // The filtered shape yields fewer rows than the table holds because `seed_multi_leaf_schema`
    // stores a NULL `amount` on every 17th order, and `NULL > -100000` is NULL: 900 - 52 = 848.
    // The scan still *reads* all 900 rows either way, which is what `rows_scanned` counts.
    for (sql, expected_rows) in [
        ("SELECT id, amount FROM orders", 900u64),
        ("SELECT id, amount FROM orders WHERE amount > -100000", 848),
    ] {
        let mut stream = session.execute_stream(sql).unwrap();
        let first = stream.next_batch().expect("a batch").expect("ok");
        assert!(!first.is_empty(), "{sql}: first batch must be non-empty");
        let stats = stream.stats();
        assert_eq!(
            stats.batches_processed, 1,
            "{sql}: exactly one source batch may be consumed for the first output batch"
        );
        assert!(
            stats.rows_scanned < total_rows / 4,
            "{sql}: expected a small fraction of {total_rows} rows scanned, got {}",
            stats.rows_scanned
        );
        // Draining the rest does reach the whole table, confirming the fixture really is large.
        let mut rows = first.num_rows() as u64;
        while let Some(batch) = stream.next_batch() {
            rows += batch.expect("ok").num_rows() as u64;
        }
        assert_eq!(
            rows, expected_rows,
            "{sql}: full drain must yield every qualifying row"
        );
        assert_eq!(stream.stats().rows_scanned, total_rows);
    }

    // Blocking shapes: the breaker consumes its whole input before the first batch appears.
    for sql in [
        "SELECT id, amount FROM orders ORDER BY amount",
        "SELECT region, count(*) FROM orders GROUP BY region",
        "SELECT DISTINCT region FROM orders",
    ] {
        let mut stream = session.execute_stream(sql).unwrap();
        let _ = stream.next_batch().expect("a batch").expect("ok");
        assert_eq!(
            stream.stats().rows_scanned,
            total_rows,
            "{sql}: a blocking operator must have consumed its whole input up front"
        );
    }

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Companion to `shared_breaker_cte_reuses_its_own_spool`: `F-006`'s fix was deliberately
/// limited to the zero-op case, and this pins that boundary so a future "optimization" cannot
/// quietly widen it.
///
/// When a shared CTE's lowered stage carries operators, the `CteSpool` wrapper is **kept on
/// purpose**: the breaker's own spool holds the pre-`Project` row layout, so the consumers
/// genuinely need the re-materialized one. A shared aggregate CTE therefore allocates two
/// spools, not one. (The audit expected `num_spools == 1` here; that would mean dropping a
/// spool whose layout differs from what the consumers read, so the expectation is wrong and
/// the real contract is asserted instead.)
#[test]
fn shared_aggregate_cte_keeps_its_cte_spool_wrapper() {
    let dir = temp_dir("shared_agg_cte");
    let db = open_db(&dir, 4, 64);
    let mut session = SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE TABLE t (k BIGINT, v BIGINT)")
        .unwrap();
    session
        .execute("INSERT INTO t VALUES (1, 10), (1, 20), (2, 30), (3, 40)")
        .unwrap();

    let sql = "WITH g AS (SELECT k, count(*) c FROM t GROUP BY k)
               SELECT x.k, y.c FROM g x, g y";
    let prepared = session.prepare(sql).unwrap();
    let PhysicalPlan::Query { plan, .. } = &*prepared.plan() else {
        panic!("expected a Query plan, got {:?}", prepared.plan());
    };
    let stage_names: Vec<&str> = plan.stages.iter().map(|s| s.name.as_str()).collect();

    assert_eq!(
        plan.num_spools, 2,
        "an aggregate CTE lowers to `Spool + Project`, so its re-materializing wrapper is \
         required; got stages {stage_names:?}"
    );
    assert!(
        stage_names.iter().any(|n| n.starts_with("hash_agg_")),
        "expected the aggregate breaker, got {stage_names:?}"
    );
    assert!(
        stage_names.iter().any(|n| n.starts_with("cte_spool_")),
        "the `cte_spool` wrapper must be kept when the shared stage carries ops, got \
         {stage_names:?}"
    );

    // Correctness of the shape itself: g = {(1,2), (2,1), (3,1)}, so the cross join is 9 rows.
    let rows = sorted_rows(query_rows(
        session.execute_prepared(&prepared, &[]).unwrap(),
    ));
    assert_eq!(rows.len(), 9);

    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stream_next_batch_with_eof_reports_exhaustion_and_releases_snapshot() {
    let dir = temp_dir("stream_eof");
    let db = open_db(&dir, 1, 16);
    let mut session = SqlSession::new(Arc::clone(&db));

    session
        .execute(
            "CREATE TABLE items (id INT NOT NULL PRIMARY KEY, grp INT NOT NULL, v INT NOT NULL)",
        )
        .unwrap();
    session
        .execute("CREATE INDEX idx_items_grp ON items (grp)")
        .unwrap();
    session
        .execute("CREATE TABLE exact16 (id INT NOT NULL PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    session
        .execute("CREATE TABLE small_t (id INT NOT NULL PRIMARY KEY, v INT NOT NULL)")
        .unwrap();
    session
        .execute("CREATE TABLE scratch (id INT NOT NULL PRIMARY KEY, v INT NOT NULL)")
        .unwrap();

    for i in 1..=100i32 {
        let grp = if i <= 5 {
            1
        } else if i <= 55 {
            2
        } else {
            3
        };
        session
            .execute_params(
                "INSERT INTO items VALUES ($1, $2, $3)",
                &[Value::Int32(i), Value::Int32(grp), Value::Int32(i * 10)],
            )
            .unwrap();
    }
    for i in 1..=16i32 {
        session
            .execute_params(
                "INSERT INTO exact16 VALUES ($1, $2)",
                &[Value::Int32(i), Value::Int32(i * 2)],
            )
            .unwrap();
    }
    for i in 1..=7i32 {
        session
            .execute_params(
                "INSERT INTO small_t VALUES ($1, $2)",
                &[Value::Int32(i), Value::Int32(i * 3)],
            )
            .unwrap();
    }
    session
        .execute("CREATE MATERIALIZED VIEW mv_small AS SELECT id, v FROM small_t")
        .unwrap();

    let scratch_tid = db.table_id("scratch").unwrap();
    let mut next_scratch_id = 1i32;

    // 1. Single-batch queries must return `(batch, true)` on the very first pull AND immediately
    //    release their owned autocommit MVCC snapshot without needing a second poll or drop.
    let single_batch_cases: &[(&str, usize)] = &[
        ("SELECT id, grp, v FROM items WHERE id = 3", 1),
        ("SELECT id, grp, v FROM items WHERE grp = 1", 5),
        ("SELECT id, v FROM small_t", 7),
        ("SELECT id, v FROM exact16", 16),
        ("SELECT COUNT(*) FROM items", 1),
        ("SELECT id, v FROM items ORDER BY v DESC LIMIT 5", 5),
        ("SELECT id, v FROM items LIMIT 3", 3),
        ("VALUES (1, 'a'), (2, 'b')", 2),
        ("SHOW TABLES", 5),
        ("SELECT id, v FROM mv_small", 7),
        ("SELECT * FROM generate_series(1, 5)", 5),
    ];

    for &(sql, expected_rows) in single_batch_cases {
        let writer = SqlSession::new(Arc::clone(&db));
        let mut writer = writer;
        let del_id = next_scratch_id;
        next_scratch_id += 1;
        writer
            .execute_params(
                "INSERT INTO scratch VALUES ($1, $2)",
                &[Value::Int32(del_id), Value::Int32(99)],
            )
            .unwrap();

        let mut stream = session.execute_stream(sql).unwrap();
        // Delete after opening `stream` so any pinned snapshot prevents vacuuming `del_id`.
        writer
            .execute_params("DELETE FROM scratch WHERE id = $1", &[Value::Int32(del_id)])
            .unwrap();

        let (batch, eof) = stream
            .next_batch_with_eof()
            .unwrap_or_else(|| panic!("{sql}: expected one batch"))
            .unwrap_or_else(|e| panic!("{sql}: unexpected error {e:?}"));
        assert_eq!(batch.num_rows(), expected_rows, "{sql}: row count mismatch");
        assert!(
            eof,
            "{sql}: expected eof == true immediately on single-batch query"
        );
        assert!(stream.is_exhausted(), "{sql}: stream must report exhausted");

        // While `stream` is STILL alive (and without calling `next_batch*` a second time), its
        // autocommit snapshot must already be released so vacuum can reclaim `del_id`.
        let vac = db.vacuum(scratch_tid).unwrap();
        assert!(
            vac.slots_reclaimed >= 1,
            "{sql}: expected MVCC snapshot released on eof == true without extra poll (reclaimed={})",
            vac.slots_reclaimed
        );

        // Subsequent poll after eof == true returns `None` cleanly.
        assert!(
            stream.next_batch_with_eof().is_none(),
            "{sql}: expected None after eof"
        );
        assert!(stream.is_exhausted());
    }

    // 2. Zero-row queries return `None` immediately and report exhausted.
    for sql in [
        "SELECT id, v FROM items WHERE id = -999",
        "SELECT id, v FROM items WHERE FALSE",
        "SELECT id, v FROM items WHERE grp = 999",
    ] {
        let mut stream = session.execute_stream(sql).unwrap();
        assert!(
            stream.next_batch_with_eof().is_none(),
            "{sql}: expected empty stream"
        );
        assert!(
            stream.is_exhausted(),
            "{sql}: expected exhausted after empty stream"
        );
    }

    // 3. Multi-batch queries must never report `eof == true` early and must return exact rows.
    let multi_batch_cases: &[(&str, bool)] = &[
        ("SELECT id, grp, v FROM items", true),
        ("SELECT id, grp, v FROM items WHERE grp = 2", true),
        ("SELECT id, v FROM items ORDER BY v DESC", true),
        (
            "SELECT id, v FROM items UNION ALL SELECT id, v FROM small_t",
            true,
        ),
        (
            "SELECT a.id, b.v FROM items a INNER JOIN small_t b ON a.id = b.id",
            false,
        ),
        (
            "SELECT a.id, b.id FROM small_t a FULL OUTER JOIN exact16 b ON a.id = b.id",
            false,
        ),
    ];

    for &(sql, expect_final_eof) in multi_batch_cases {
        let expected = sorted_rows(query_rows(session.execute(sql).unwrap()));
        let mut stream = session.execute_stream(sql).unwrap();
        let mut got = Vec::new();
        let mut batches = 0usize;
        let mut saw_eof = false;
        while let Some(res) = stream.next_batch_with_eof() {
            let (batch, eof) = res.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert!(!saw_eof, "{sql}: yielded another batch after eof == true");
            batches += 1;
            append_record_batch_rows(&batch.batch, &mut got).unwrap();
            if eof {
                saw_eof = true;
                assert!(stream.is_exhausted());
            }
        }
        assert!(stream.is_exhausted());
        assert_eq!(sorted_rows(got), expected, "{sql}: row mismatch");
        if expect_final_eof {
            assert!(
                saw_eof,
                "{sql}: expected final batch to report eof == true (batches={batches})"
            );
            assert!(batches >= 2, "{sql}: expected multi-batch query");
        }
    }

    // 4. Verify non-final batch of a multi-batch stream keeps snapshot pinned until eof == true.
    let del_id = next_scratch_id;
    let mut writer = SqlSession::new(Arc::clone(&db));
    writer
        .execute_params(
            "INSERT INTO scratch VALUES ($1, $2)",
            &[Value::Int32(del_id), Value::Int32(7)],
        )
        .unwrap();
    let mut stream = session.execute_stream("SELECT id, v FROM items").unwrap();
    writer
        .execute_params("DELETE FROM scratch WHERE id = $1", &[Value::Int32(del_id)])
        .unwrap();
    let (first, first_eof) = stream.next_batch_with_eof().unwrap().unwrap();
    assert!(!first_eof);
    assert!(!stream.is_exhausted());
    assert!(first.num_rows() < 100);
    assert_eq!(
        db.vacuum(scratch_tid).unwrap().slots_reclaimed,
        0,
        "non-exhausted multi-batch stream must keep its snapshot pinned"
    );
    let mut saw_eof = false;
    while let Some(res) = stream.next_batch_with_eof() {
        let (_, eof) = res.unwrap();
        if eof {
            saw_eof = true;
            // Snapshot released immediately on final batch while `stream` is still alive.
            assert!(db.vacuum(scratch_tid).unwrap().slots_reclaimed >= 1);
            break;
        }
    }
    assert!(saw_eof);
    drop(stream);

    // 5. Session cancellation & user-session detachment on `next_batch_with_eof`.
    session.execute("CREATE USER alice").unwrap();
    session.execute("GRANT SELECT ON small_t TO alice").unwrap();
    let mut alice = SqlSession::new(Arc::clone(&db));
    alice.set_user(Some("alice")).unwrap();
    let token = CancelToken::new();
    alice.set_cancel_token(Some(token.clone()));

    let mut ustream = alice.execute_stream("SELECT id, v FROM small_t").unwrap();
    let (ubatch, ueof) = ustream.next_batch_with_eof().unwrap().unwrap();
    assert_eq!(ubatch.num_rows(), 7);
    assert!(ueof);
    assert!(ustream.next_batch_with_eof().is_none());
    drop(ustream);

    let mut cstream = alice.execute_stream("SELECT id, v FROM small_t").unwrap();
    token.cancel();
    assert!(matches!(
        cstream.next_batch_with_eof(),
        Some(Err(Error::Cancelled))
    ));
    assert!(cstream.is_exhausted());

    drop(cstream);
    drop(alice);
    drop(writer);
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
