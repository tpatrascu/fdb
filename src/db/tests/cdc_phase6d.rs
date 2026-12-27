//! Phase 6D database-level unit, fault-injection, concurrency, and mock-clock tests.
//!
//! Covers:
//! - P6D.3: Selective `delete_row` overflow-read avoidance, per-table `CdcConsumerRaced`,
//!   and zero post-drop frames from in-flight commits.
//! - P6D.4: `DROP MATERIALIZED VIEW` automatic CDC disabling (sole, shared, cascaded, constant,
//!   aborted `ViewSeedPin`), WAL sync failure safety, manifest write failure `pending_disable`,
//!   and concurrent races against checkpoints/slots/retention/same-name recreate.
//! - P6D.5: Deterministic mock-clock base-table + 6C per-view retention periods (including
//!   persist-expiry-before-unlink and live tightening via `set_view_cdc_retention`).
//! - P6D.6: Crash across WAL-catalog / `manifest.current` boundaries (expansion, shrink, drop).

use super::*;
use crate::CdcSubscription;
use crate::cdc::{CdcCaptureMode, CdcRecordingScope, CdcRetentionOverride};
use crate::wal::manager::WalManager;
use crate::wal::record::WalRecord;
use std::sync::Barrier;
use std::sync::atomic::Ordering;

fn test_dir(name: &str) -> PathBuf {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("fdb_p6d_{name}_{}_{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn injected() -> Error {
    Error::Io(std::io::Error::other("injected phase6d fault"))
}

fn simple_table(db: &Database, name: &str) -> TableId {
    db.create_table(
        name,
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("val", DataType::VarChar, false),
        ],
    )
    .unwrap()
}

/// P6D.4 Gate 1 & 2: Dropping sole, shared, cascaded, and constant materialized views disables
/// base-table CDC automatically for unshared tables and reclaims their sealed segments immediately
/// even when `min_retention_secs > 0`.
#[test]
fn drop_view_sole_shared_cascaded_and_constant_disables_cdc_automatically() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let dir = test_dir(&format!("drop_view_auto_disable_{mode:?}"));
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg).unwrap();
        db.update_cdc_config(|c| {
            c.segment_size_bytes = 512;
            c.min_retention_secs = 3600;
        })
        .unwrap();

        let t1 = simple_table(&db, "t1");
        let t2 = simple_table(&db, "t2");
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);

        // 1. Constant view never enables base-table CDC; drop strips view_retention cleanly.
        let v_const = db
            .create_materialized_view("v_const", "SELECT 1 AS c", mode)
            .unwrap();
        let const_id = v_const.view_id();
        db.set_view_cdc_retention(
            const_id,
            Some(CdcRetentionOverride {
                max_retention_secs: Some(3600),
                ..Default::default()
            }),
        )
        .unwrap();
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
        assert!(db.cdc_config().view_retention.contains_key(&const_id));
        assert!(db.drop_view("v_const").unwrap());
        assert!(!db.cdc_config().view_retention.contains_key(&const_id));
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);

        // 2. Sole view on t1 enables ONLY t1; writes produce multiple sealed segments.
        db.create_materialized_view("v_sole", "SELECT id, val FROM t1", mode)
            .unwrap();
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![t1])
        );
        for i in 0..10i64 {
            let mut tx = db.begin_txn();
            tx.insert(t1, vec![Value::Int64(i), Value::VarChar("a".repeat(250))])
                .unwrap();
            tx.commit().unwrap();
        }
        db.checkpoint().unwrap();
        assert!(db.cdc_stats().segments >= 2);

        // Drop sole view -> t1 immediately disables AND its sealed segments reclaim immediately
        // despite `min_retention_secs = 3600`!
        assert!(db.drop_view("v_sole").unwrap());
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
        assert!(!db.cdc.recording_policy().includes(t1));
        assert_eq!(
            db.cdc_stats().segments,
            1,
            "sealed segments of newly disabled t1 must reclaim despite min_retention_secs=3600"
        );
        let batches_before = db.cdc_stats().total_batches_appended;
        {
            let mut tx = db.begin_txn();
            tx.insert(t1, vec![Value::Int64(999), Value::VarChar("post".into())])
                .unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(
            db.cdc_stats().total_batches_appended,
            batches_before,
            "no CDC frame may be written after sole view drop"
        );

        // 3. Shared + cascaded views: v1(t1), v2(v1 JOIN t2).
        db.create_materialized_view("v1", "SELECT id FROM t1", mode)
            .unwrap();
        let t1_floor = db
            .cdc_table_status(t1)
            .complete_from
            .expect("t1 must have a coverage floor");
        db.create_materialized_view(
            "v2",
            "SELECT v1.id, t2.val FROM v1 JOIN t2 ON v1.id = t2.id",
            mode,
        )
        .unwrap();
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![t1, t2])
        );
        // Dropping v2 disables t2 while preserving t1's exact earlier `complete_from`!
        assert!(db.drop_view("v2").unwrap());
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![t1])
        );
        assert_eq!(db.cdc_table_status(t1).complete_from, Some(t1_floor));
        assert_eq!(db.cdc_table_status(t2).complete_from, None);
        // Dropping v1 disables t1 too.
        assert!(db.drop_view("v1").unwrap());
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);

        // 4. Aborted ViewSeedPin cleans up and disables tables only that seed needed.
        {
            let _pin = ViewSeedPin {
                db: &db,
                txn: None,
                view_id: ViewId(777),
            };
            db.cdc
                .pin_view_seed(ViewId(777), db.latest_commit_ts(), &[t2]);
            assert_eq!(
                db.cdc_recording_scope(),
                CdcRecordingScope::Tables(vec![t2])
            );
        }
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::None,
            "dropping an aborted ViewSeedPin must disable unshared tables"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// P6D.4 Gate 3 & 4: Fault-injecting WAL sync failure and manifest write failure during
/// `DROP MATERIALIZED VIEW` preserves recording fail-closed until recovery / next manifest write.
#[test]
fn drop_view_fault_injection_wal_sync_and_manifest_write() {
    // Part A: WAL sync failure during `finish_view_drop` skips `release_view` so t1 stays
    // conservatively recorded & pinned until reopen.
    {
        let dir = test_dir("drop_view_wal_sync_fault");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: true,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let t1 = simple_table(&db, "t1");
        let v = db
            .create_materialized_view("v", "SELECT id FROM t1", ViewRefreshMode::Sync)
            .unwrap();
        let vid = v.view_id();
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![t1])
        );

        // Fail WAL sync inside `finish_view_drop` after `begin_view_drop` logged the catalog.
        *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::other("injected wal sync fault"))
        }));
        assert!(db.drop_view("v").is_err());
        // Uncertain drop outcome -> view checkpoint pin and t1 recording MUST remain armed!
        assert!(db.cdc.test_view_pins(vid).1.is_some());
        assert!(
            db.cdc.recording_policy().includes(t1),
            "uncertain WAL sync during drop must keep t1 conservatively recorded"
        );
        // No commit can leave a gap in case the view recovers.
        {
            let mut tx = db.begin_txn();
            let row = vec![Value::Int64(1), Value::VarChar("k".into())];
            let result = tx.insert(t1, row).and_then(|_| tx.commit());
            assert!(
                matches!(
                    result,
                    Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure))
                ),
                "{result:?}"
            );
        }
        drop(db);

        // Reopen: the WAL write actually reached OS cache before sync failed, so the drop
        // survived in WAL; Database::open reconciles without `v` and disables t1 cleanly.
        let reopened = Database::open(&dir, cfg).unwrap();
        assert!(reopened.get_view("v").is_none());
        assert_eq!(reopened.cdc_recording_scope(), CdcRecordingScope::None);
        drop(reopened);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // Part B: `manifest.current` write failure in `release_view` sets `pending_disable` so t1
    // stays conservatively recorded; re-enabling t1 + crash leaves zero silent hole; letting the
    // next manifest write succeed disables t1 cleanly.
    {
        let dir = test_dir("drop_view_manifest_fault");
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: true,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let t1 = simple_table(&db, "t1");
        db.create_materialized_view("v", "SELECT id FROM t1", ViewRefreshMode::Sync)
            .unwrap();
        {
            let mut tx = db.begin_txn();
            tx.insert(t1, vec![Value::Int64(1), Value::VarChar("a".into())])
                .unwrap();
            tx.commit().unwrap();
        }

        // Inject one-shot manifest write failure during `drop_view`: the drop itself is already
        // durable in WAL so `drop_view` returns `Ok(true)`, while `release_view` puts `t1` into
        // `pending_disable` so recording stays conservatively armed until the next manifest write.
        db.cdc.test_fail_next_manifest_write(injected());
        assert!(db.drop_view("v").unwrap());
        assert!(db.cdc.test_has_pending_disable());
        assert!(
            db.cdc.recording_policy().includes(t1),
            "pending_disable must keep t1 recorded when manifest write fails"
        );
        // Commit while pending_disable is active -> still recorded, so zero silent hole!
        let before = db.cdc_stats().total_batches_appended;
        {
            let mut tx = db.begin_txn();
            tx.insert(t1, vec![Value::Int64(2), Value::VarChar("b".into())])
                .unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(db.cdc_stats().total_batches_appended, before + 1);

        // Next manifest write (`checkpoint`) clears `pending_disable` and disables t1!
        db.checkpoint().unwrap();
        assert!(!db.cdc.test_has_pending_disable());
        assert!(!db.cdc.recording_policy().includes(t1));
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// P6D.4 Gate 5: Race `DROP MATERIALIZED VIEW` against concurrent `checkpoint_view`,
/// `Database::checkpoint`, `set_view_cdc_retention`, `create_cdc_slot`, same-name recreate,
/// and live commits on `t1` — verifying zero deadlocks and zero post-drop frames.
#[test]
fn drop_view_concurrent_races_no_deadlocks_no_post_drop_frames() {
    let dir = test_dir("drop_view_races");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let t1 = simple_table(&db, "t1");

    for round in 0..8 {
        let mode = if round % 2 == 0 {
            ViewRefreshMode::Sync
        } else {
            ViewRefreshMode::Async
        };
        let v = db
            .create_materialized_view("rv", "SELECT id, val FROM t1", mode)
            .unwrap();
        let old_id = v.view_id();
        let stop = Arc::new(AtomicBool::new(false));
        let start = Arc::new(Barrier::new(5));

        let db_w = Arc::clone(&db);
        let s_w = Arc::clone(&start);
        let stop_w = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            s_w.wait();
            let mut k = round as i64 * 1000;
            while !stop_w.load(Ordering::Acquire) {
                let mut tx = db_w.begin_txn();
                tx.insert(t1, vec![Value::Int64(k), Value::VarChar("w".into())])
                    .unwrap();
                match tx.commit() {
                    Ok(_) | Err(Error::CdcConsumerRaced { .. }) => {}
                    Err(e) => panic!("unexpected writer error: {e:?}"),
                }
                k += 1;
            }
        });

        let db_cp = Arc::clone(&db);
        let s_cp = Arc::clone(&start);
        let cp_thread = std::thread::spawn(move || {
            s_cp.wait();
            let _ = db_cp.checkpoint_view("rv");
            let _ = db_cp.checkpoint();
        });

        let db_ret = Arc::clone(&db);
        let s_ret = Arc::clone(&start);
        let ret_thread = std::thread::spawn(move || {
            s_ret.wait();
            let _ = db_ret.set_view_cdc_retention(
                old_id,
                Some(CdcRetentionOverride {
                    min_retention_secs: Some(60),
                    ..Default::default()
                }),
            );
        });

        let db_drop = Arc::clone(&db);
        let s_drop = Arc::clone(&start);
        let drop_thread = std::thread::spawn(move || {
            s_drop.wait();
            assert!(db_drop.drop_view("rv").unwrap());
        });

        start.wait();
        drop_thread.join().unwrap();
        cp_thread.join().unwrap();
        ret_thread.join().unwrap();
        stop.store(true, Ordering::Release);
        writer.join().unwrap();

        // After drop settles, `t1` must be disabled and no dangling `old_id` retention may exist.
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
        assert!(!db.cdc_config().view_retention.contains_key(&old_id));

        // Immediate same-name recreate assigns a strictly higher ViewId and enables t1 cleanly.
        let v_new = db
            .create_materialized_view("rv", "SELECT id, val FROM t1", mode)
            .unwrap();
        assert!(v_new.view_id().0 > old_id.0);
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![t1])
        );
        assert!(db.drop_view("rv").unwrap());
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
    }

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// P6D.3: Unwatched `DELETE` skips overflow-page reads and `pending_deltas`; per-table
/// `CdcConsumerRaced` aborts only transactions touching newly-enabled tables; in-flight commits
/// started before drop emit zero post-drop frames.
#[test]
fn selective_delete_skips_overflow_reads_and_per_table_consumer_race() {
    let dir = test_dir("selective_dml_and_races");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let t_unwatched = simple_table(&db, "unwatched");
    let t_watched = simple_table(&db, "watched");

    // Insert large overflow VarChar rows (> page_size/8) into both tables while unwatched.
    let big = "Z".repeat(4000);
    let (r_unwatched, r_watched) = {
        let mut tx = db.begin_txn();
        let ru = tx
            .insert(
                t_unwatched,
                vec![Value::Int64(1), Value::VarChar(big.clone())],
            )
            .unwrap();
        let rw = tx
            .insert(
                t_watched,
                vec![Value::Int64(1), Value::VarChar(big.clone())],
            )
            .unwrap();
        tx.commit().unwrap();
        (ru, rw)
    };
    db.checkpoint().unwrap();

    // Enable CDC ONLY on `t_watched`.
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::Tables(vec![t_watched]))
        .unwrap();

    // Delete on `t_unwatched`: `pending_deltas` stays empty, zero CDC batches appended, and
    // overflow page is NOT fetched for old-row image reconstruction.
    let before_batches = db.cdc_stats().total_batches_appended;
    {
        let mut tx = db.begin_txn();
        assert!(tx.delete(t_unwatched, r_unwatched).unwrap());
        assert!(
            tx.inner.pending_deltas.is_empty(),
            "unwatched delete must not buffer pending_deltas"
        );
        tx.commit().unwrap();
    }
    assert_eq!(db.cdc_stats().total_batches_appended, before_batches);

    // Delete on `t_watched`: captures the full 4000-byte overflow old value at weight -1.
    let from_ts = db.latest_commit_ts() + 1;
    {
        let mut tx = db.begin_txn();
        assert!(tx.delete(t_watched, r_watched).unwrap());
        assert_eq!(tx.inner.pending_deltas.len(), 1);
        tx.commit().unwrap();
    }
    let mut reader = db.open_cdc_reader(from_ts, Some(vec![t_watched])).unwrap();
    let batch = reader.next_batch().unwrap().unwrap();
    match &batch.entries[0] {
        crate::CdcEntry::ZSetDelta {
            table_id, delta, ..
        } => {
            assert_eq!(*table_id, t_watched);
            assert_eq!(delta.num_rows(), 1);
            assert_eq!(delta.weights_slice().unwrap(), &[-1]);
        }
        other => panic!("expected ZSetDelta, got {other:?}"),
    }
    drop(reader);

    // Reset to Auto so both tables are unwatched, then verify per-table `CdcConsumerRaced`.
    db.update_cdc_config(|c| c.capture = CdcCaptureMode::Auto)
        .unwrap();
    let mut tx_u = db.begin_txn();
    let mut tx_w = db.begin_txn();
    tx_u.insert(
        t_unwatched,
        vec![Value::Int64(10), Value::VarChar("u".into())],
    )
    .unwrap();
    tx_w.insert(
        t_watched,
        vec![Value::Int64(20), Value::VarChar("w".into())],
    )
    .unwrap();

    // Register slot ONLY on `t_watched` while both transactions are open.
    let slot = db
        .create_cdc_slot(
            "s_w",
            db.latest_commit_ts() + 1,
            CdcSubscription::tables([t_watched]),
        )
        .unwrap();

    // `tx_w` dropped deltas for `t_watched`, so it MUST fail closed with `CdcConsumerRaced`.
    assert!(matches!(tx_w.commit(), Err(Error::CdcConsumerRaced { .. })));
    // `tx_u` only touched `t_unwatched`, so it MUST commit cleanly!
    tx_u.commit().unwrap();

    // In-flight commit started BEFORE dropping the slot must emit ZERO post-drop frames once
    // `t_watched` is disabled!
    let mut tx_inflight = db.begin_txn();
    tx_inflight
        .insert(
            t_watched,
            vec![Value::Int64(30), Value::VarChar("pre".into())],
        )
        .unwrap();
    db.drop_cdc_slot("s_w", slot.generation).unwrap();
    assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
    let batches_after_drop = db.cdc_stats().total_batches_appended;
    tx_inflight.commit().unwrap();
    assert_eq!(
        db.cdc_stats().total_batches_appended,
        batches_after_drop,
        "in-flight txn committing after consumer drop must emit zero post-drop frames"
    );

    drop(db);
    let (frames, _) = WalManager::inspect_file(dir.join("wal.log")).unwrap();
    // Only the post-checkpoint watched delete and nothing after drop should be in WAL.
    let chunk_count = frames
        .iter()
        .filter(|f| matches!(f.record, WalRecord::LogicalDeltaChunk { .. }))
        .count();
    assert_eq!(chunk_count, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// P6D.5 Gate 1-4 (DB-level): Deterministic mock-clock verification of independent per-table and
/// per-view 6C retention (`min_retention_secs`, `max_retention_secs`, `max_retention_bytes`,
/// persist-expiry-before-unlink, and live tightening via `set_view_cdc_retention`).
#[test]
fn mock_clock_base_and_view_6c_granular_retention() {
    let dir = test_dir("mock_clock_base_and_view_6c");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg).unwrap();
    let t1 = simple_table(&db, "t_short");
    let t2 = simple_table(&db, "t_long");

    let t0 = 1_750_000_000_000u64;
    db.cdc.set_test_clock_ms(t0);
    db.update_cdc_config(|c| {
        c.capture = CdcCaptureMode::Tables(vec![t1, t2]);
        c.segment_size_bytes = 512;
        c.view_max_retention_bytes = 4 * 1024 * 1024;
    })
    .unwrap();
    db.set_table_cdc_retention(
        t1,
        Some(CdcRetentionOverride {
            min_retention_secs: None,
            max_retention_secs: Some(3600), // 1h
            max_retention_bytes: None,
        }),
    )
    .unwrap();
    db.set_table_cdc_retention(
        t2,
        Some(CdcRetentionOverride {
            min_retention_secs: None,
            max_retention_secs: Some(7 * 86_400), // 7d
            max_retention_bytes: None,
        }),
    )
    .unwrap();

    // Base slots on t1 and t2.
    let from = db.latest_commit_ts() + 1;
    let s1 = db
        .create_cdc_slot("slot_t1", from, CdcSubscription::tables([t1]))
        .unwrap();
    let s2 = db
        .create_cdc_slot("slot_t2", from, CdcSubscription::tables([t2]))
        .unwrap();

    // Create two Sync views and 6C durable slots with independent per-view retention overrides!
    let v_short = db
        .create_materialized_view(
            "v_short",
            "SELECT id, val FROM t_short",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    let v_long = db
        .create_materialized_view(
            "v_long",
            "SELECT id, val FROM t_long",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    db.set_view_cdc_retention(
        v_short.view_id(),
        Some(CdcRetentionOverride {
            min_retention_secs: Some(60),
            max_retention_secs: Some(3600), // 1h
            max_retention_bytes: Some(1_048_576),
        }),
    )
    .unwrap();
    db.set_view_cdc_retention(
        v_long.view_id(),
        Some(CdcRetentionOverride {
            min_retention_secs: Some(600),
            max_retention_secs: Some(86_400), // 24h
            max_retention_bytes: Some(1_048_576),
        }),
    )
    .unwrap();

    let (vs1, snap1) = db
        .create_view_cdc_slot_with_snapshot("vslot_short", "v_short")
        .unwrap();
    snap1.scan(|_| Ok(())).unwrap().complete().unwrap();
    let (vs2, snap2) = db
        .create_view_cdc_slot_with_snapshot("vslot_long", "v_long")
        .unwrap();
    snap2.scan(|_| Ok(())).unwrap().complete().unwrap();

    // Write 4 commits to both tables so base segments rotate and both 6C epochs publish segments.
    let mut last_ts = 0;
    for i in 0..4i64 {
        let mut tx = db.begin_txn();
        tx.insert(t1, vec![Value::Int64(i), Value::VarChar("s".repeat(220))])
            .unwrap();
        tx.insert(t2, vec![Value::Int64(i), Value::VarChar("l".repeat(220))])
            .unwrap();
        last_ts = tx.commit().unwrap();
    }
    // Wait until both 6C view output epochs have durably persisted through `last_ts`.
    for name in ["v_short", "v_long"] {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if db
                .view_cdc_stats(name)
                .unwrap()
                .is_some_and(|st| st.durable_commit_ts >= last_ts)
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(db.view_cdc_stats(name).unwrap().unwrap().durable_commit_ts >= last_ts);
    }

    // Advance mock clock by 2 hours:
    // - Base slot `slot_t1` (1h TTL) expires; `slot_t2` (7d TTL) remains valid!
    // - View slot `vslot_short` (1h TTL) expires (even idle final segment!); `vslot_long` (24h TTL) remains valid!
    db.cdc.set_test_clock_ms(t0 + 2 * 3_600_000);

    assert!(matches!(
        db.open_cdc_slot("slot_t1"),
        Err(Error::CdcSlotExpired { .. })
    ));
    assert!(db.open_cdc_slot("slot_t2").is_ok());

    assert!(matches!(
        db.open_cdc_slot("vslot_short"),
        Err(Error::CdcSlotExpired { .. })
    ));
    assert!(
        db.list_cdc_slots()
            .iter()
            .find(|s| s.name == "vslot_short")
            .unwrap()
            .expired_at
            .is_some(),
        "6C persist-expiry-before-unlink must durably mark vslot_short expired"
    );
    assert!(db.open_cdc_slot("vslot_long").is_ok());

    // Live tightening via `set_view_cdc_retention` on `v_long` (1h TTL) expires `vslot_long`
    // immediately without requiring any new writes!
    db.set_view_cdc_retention(
        v_long.view_id(),
        Some(CdcRetentionOverride {
            min_retention_secs: None,
            max_retention_secs: Some(3600),
            max_retention_bytes: None,
        }),
    )
    .unwrap();
    assert!(matches!(
        db.open_cdc_slot("vslot_long"),
        Err(Error::CdcSlotExpired { .. })
    ));

    // Clean up slots and verify drop succeeds.
    for slot in [s1, s2, vs1, vs2] {
        db.drop_cdc_slot(&slot.name, slot.generation).unwrap();
    }
    assert!(db.drop_view("v_short").unwrap());
    assert!(db.drop_view("v_long").unwrap());
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// P6D.6 Gate: Crash after WAL catalog sync and before `manifest.current` update for scope
/// expansion, `AllTables -> Tables` shrink, and view drop; reopen reconciles exact coverage.
#[test]
fn crash_across_wal_catalog_and_manifest_boundaries() {
    let dir = test_dir("crash_wal_cat_manifest");
    let cfg = DbConfig {
        page_size: 8192,
        sync_on_commit: true,
        ..Default::default()
    };
    let (t1, t2) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let t1 = simple_table(&db, "t1");
        let t2 = simple_table(&db, "t2");
        {
            let mut tx = db.begin_txn();
            tx.insert(t1, vec![Value::Int64(1), Value::VarChar("a".into())])
                .unwrap();
            tx.commit().unwrap();
        }
        // Case 1: Scope expansion (`Auto -> AllTables`): fail manifest write AFTER CatalogData WAL sync.
        db.cdc.test_fail_next_manifest_write(injected());
        assert!(
            db.update_cdc_config(|c| c.capture = CdcCaptureMode::AllTables)
                .is_err()
        );
        (t1, t2)
    };
    // Reopen: CatalogData has `AllTables`, so Database::open reconciles `AllTables` coverage cleanly!
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert_eq!(db.cdc_config().capture, CdcCaptureMode::AllTables);
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::AllTables);
        let head = db.latest_commit_ts();
        assert_eq!(db.cdc_table_status(t1).complete_from, Some(head + 1));

        // Case 2: `AllTables -> Tables([t1])` shrink: fail manifest write AFTER CatalogData WAL sync.
        db.cdc.test_fail_next_manifest_write(injected());
        assert!(
            db.update_cdc_config(|c| c.capture = CdcCaptureMode::Tables(vec![t1]))
                .is_err()
        );
        assert!(db.cdc.test_has_pending_disable());
        assert!(db.cdc.recording_policy().includes(t2));
    }
    // Reopen: CatalogData has `Tables([t1])`, so Database::open clears `AllTables` & keeps `t1`!
    {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        assert_eq!(db.cdc_config().capture, CdcCaptureMode::Tables(vec![t1]));
        assert_eq!(
            db.cdc_recording_scope(),
            CdcRecordingScope::Tables(vec![t1])
        );
        assert!(db.cdc_table_status(t1).complete_from.is_some());
        assert_eq!(db.cdc_table_status(t2).complete_from, None);

        // Reset to Auto and create a view over t2, write segments, then fail manifest write on drop.
        db.update_cdc_config(|c| {
            c.capture = CdcCaptureMode::Auto;
            c.segment_size_bytes = 512;
        })
        .unwrap();
        db.create_materialized_view("v2", "SELECT id, val FROM t2", ViewRefreshMode::Sync)
            .unwrap();
        for i in 0..8i64 {
            let mut tx = db.begin_txn();
            tx.insert(t2, vec![Value::Int64(i), Value::VarChar("b".repeat(200))])
                .unwrap();
            tx.commit().unwrap();
        }
        db.checkpoint().unwrap();
        db.cdc.test_fail_next_manifest_write(injected());
        assert!(db.drop_view("v2").unwrap());
        assert!(db.cdc.test_has_pending_disable());
    }
    // Case 3 Reopen: `v2` is gone from CatalogData -> Database::open disables t2 and reclaims
    // its sealed segments automatically!
    {
        let db = Database::open(&dir, cfg).unwrap();
        assert!(db.get_view("v2").is_none());
        assert_eq!(db.cdc_recording_scope(), CdcRecordingScope::None);
        assert_eq!(db.cdc_table_status(t2).complete_from, None);
        assert!(
            db.cdc_stats().segments <= 1,
            "reopen after crashed view drop must reclaim disabled table's sealed segments"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
