use super::*;
mod add_column;
mod adversarial;
mod cdc_phase6d;
#[path = "../../tests/support/crash_copy.rs"]
mod crash_copy;
mod failed_log_writes;
mod in_memory_views;
mod index_build;
mod index_order;
mod ingest_streams;
mod maintenance;
mod rights;
mod settled;
mod size_limit;
mod skipped_views;
mod statistics;
mod subscriptions;
mod unsynced_commits;
mod view_checkpoint;
mod view_errors;
mod view_keys;
mod view_panics;
mod view_pools;
mod view_replication;
mod view_ttl;

#[test]
fn historical_cursor_retains_overflow_versions_between_chunks() {
    let dir = std::env::temp_dir().join(format!("fdb_retained_history_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(
        &dir,
        DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            exec: ExecutionConfig {
                cursor_chunk_leaves: 1,
                ..ExecutionConfig::default()
            },
            ..DbConfig::default()
        },
    )
    .unwrap();
    let table_id = db
        .create_table(
            "history",
            vec![ColumnDef::new("bytes", crate::DataType::VarBytes, false)],
        )
        .unwrap();
    let mut writer = db.begin_txn();
    let rows: Vec<_> = (0..128)
        .map(|n| {
            writer
                .insert(table_id, vec![Value::VarBytes(vec![n; 1500])])
                .unwrap()
        })
        .collect();
    let before = writer.commit().unwrap();
    let mut writer = db.begin_txn();
    for &row in rows.iter().skip(64) {
        writer.delete(table_id, row).unwrap();
    }
    let _after = writer.commit().unwrap();

    let table = db.get_table_handle(table_id).unwrap();
    assert!(
        db.split_table_morsels(table_id, RowId(0)..RowId(u64::MAX), 1)
            .unwrap()
            .est_leaf_count
            > 1
    );
    let snap = db.txn_mgr.snapshot_at(before);
    let mut cursor = crate::PaxRangeCursor::new(
        &db.bp,
        &db.txn_mgr,
        &table,
        RowId(0)..RowId(u64::MAX),
        None,
        true,
        &snap,
        db.config.exec.pax_scan_config(),
    );
    let snapshots_before = db.stats().buffer_pool.arrow_snapshots;
    let first = cursor.next_leaf_batch().unwrap().unwrap();
    assert_eq!(db.stats().buffer_pool.arrow_snapshots - snapshots_before, 1);
    assert!(first.num_rows() < rows.len());
    let stats =
        std::thread::scope(|scope| scope.spawn(|| db.vacuum(table_id).unwrap()).join().unwrap());
    assert_eq!(stats.overflow_chains_freed, 0);

    let mut seen = std::collections::BTreeMap::new();
    let mut batch = Some(first);
    while let Some(current) = batch {
        let ids = current
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .unwrap();
        let bytes = current
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::BinaryViewArray>()
            .unwrap();
        for (&id, bytes) in ids.values().iter().zip(bytes.iter()) {
            assert!(seen.insert(RowId(id), bytes.unwrap().to_vec()).is_none());
        }
        batch = cursor.next_leaf_batch().unwrap();
    }
    drop(cursor);
    assert_eq!(seen.len(), rows.len());
    for (n, row) in rows.iter().enumerate() {
        assert_eq!(seen[row], vec![n as u8; 1500]);
    }
    assert_eq!(db.vacuum(table_id).unwrap().overflow_chains_freed, 64);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn wal_sync_unwind_cancels_the_commit_and_preserves_later_view_updates() {
    for enabled in [true, false] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_cancel_wal_unwind_{enabled}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, config.clone()).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let base_ts = db.latest_commit_ts();
        let view = db
            .create_materialized_view("counts", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        let mut failed = db.begin_txn();
        let failed_row = failed.insert(table, vec![Value::Int64(11)]).unwrap();
        *db.wal.test_sync_hook.lock().unwrap() =
            Some(Box::new(|| panic!("injected commit sync panic")));
        assert!(catch_unwind(AssertUnwindSafe(|| failed.commit())).is_err());
        assert!(!db.txn_mgr.has_active_txns());
        assert_eq!(view.in_flight_reservations(), 0);
        assert_eq!(db.latest_commit_ts(), base_ts);

        let mut next = db.begin_txn();
        let next_row = next.insert(table, vec![Value::Int64(22)]).unwrap();
        assert_eq!(next.commit().unwrap(), base_ts + 2);
        assert_eq!(view.steps(), 1);
        drop(view);
        drop(db);
        let reopened = Database::open(&dir, config).unwrap();
        let reader = reopened.begin_txn();
        assert!(reader.get(table, failed_row).unwrap().is_none());
        assert!(reader.get(table, next_row).unwrap().is_some());
        drop(reader);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn exact_group_by_commit_allows_view_reads_while_wal_syncs() {
    let dir = std::env::temp_dir().join(format!("fdb_exact_view_read_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = DbConfig {
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, config).unwrap();
    let table = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    let base_ts = db.latest_commit_ts();
    let view = db
        .create_materialized_view(
            "counts",
            "SELECT n, COUNT(*) FROM t GROUP BY n",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    let mut writer = db.begin_txn();
    writer.insert(table, vec![Value::Int64(11)]).unwrap();
    let (entered, syncing) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let released = Mutex::new(released);
    *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
        entered.send(()).unwrap();
        released
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        Ok(())
    }));
    std::thread::scope(|scope| {
        let commit = scope.spawn(move || writer.commit().unwrap());
        syncing.recv_timeout(Duration::from_secs(5)).unwrap();
        let (send_snapshot, snapshot_ready) = std::sync::mpsc::channel();
        let reader = Arc::clone(&view);
        scope.spawn(move || {
            send_snapshot
                .send(reader.materialize_rows().unwrap())
                .unwrap();
        });
        let snapshot = snapshot_ready.recv_timeout(Duration::from_secs(2));
        release.send(()).unwrap();
        assert!(snapshot.unwrap().is_empty());
        assert_eq!(commit.join().unwrap(), base_ts + 1);
    });
    assert_eq!(view.steps(), 1);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stage_one_and_two_failures_release_view_reservations_and_publish_slots() {
    for fail_spill in [true, false] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_release_commit_slot_{fail_spill}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                auto_flush_bytes: 4096,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut db = Database::open(&dir, config.clone()).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let base_ts = db.latest_commit_ts();
        let mut view = db
            .create_materialized_view("counts", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        let mut failed = db.begin_txn();
        let failed_row = failed.insert(table, vec![Value::Int64(11)]).unwrap();
        let hook = if fail_spill {
            for id in 100..210 {
                let txn_id = TxnId(id);
                db.wal
                    .append_buffered(txn_id, WalRecord::TxnAbort { txn_id })
                    .unwrap();
            }
            &db.wal.test_write_hook
        } else {
            &db.wal.test_sync_hook
        };
        *hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
        }));

        let result = failed.commit();
        match fail_spill {
            true => assert!(matches!(result, Err(Error::Io(_))), "{result:?}"),
            // The sync that would make taking it back certain cannot be trusted either.
            false => assert!(
                matches!(result, Err(Error::CommitOutcomeUnknown { .. })),
                "{result:?}"
            ),
        }
        assert_eq!(db.wal_stats().sync_epoch_errors, u64::from(!fail_spill));
        assert_eq!(db.latest_commit_ts(), base_ts);
        assert_eq!(view.in_flight_reservations(), 0);
        assert!(view.materialize_rows().unwrap().is_empty());

        if !fail_spill {
            assert!(db.needs_recovery());
            assert!(matches!(
                db.begin_txn().commit(),
                Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure))
            ));
            drop(view);
            drop(db);
            db = Database::open(&dir, config).unwrap();
            view = db.get_view("counts").unwrap();
        }
        let steps = view.steps();
        let mut writer = db.begin_txn();
        writer.insert(table, vec![Value::Int64(22)]).unwrap();
        assert_eq!(writer.commit().unwrap(), base_ts + 2);
        assert_eq!(view.steps(), steps + 1);
        // The log had the commit, although nobody could promise that.
        let found = db.begin_txn().get(table, failed_row).unwrap().is_some();
        assert_eq!(found, !fail_spill);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn database_manager_rejects_direct_commit_without_consuming_a_slot() {
    let dir = std::env::temp_dir().join(format!("fdb_staged_only_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let txn = db.begin_txn();
    let watermarks = db.txn_mgr.watermarks();
    let wal_lsn = db.wal.current_lsn();
    assert!(matches!(
        db.txn_mgr.commit(txn.txn_id(), &db.wal),
        Err(Error::InvalidConfig(_))
    ));
    assert_eq!(db.txn_mgr.watermarks(), watermarks);
    assert_eq!(db.wal.current_lsn(), wal_lsn);
    assert_eq!(txn.commit().unwrap(), 1);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn reopen_keeps_an_aborted_tail_slot_out_of_the_commit_frontier() {
    let dir = std::env::temp_dir().join(format!("fdb_aborted_tail_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = DbConfig::default();
    let db = Database::open(&dir, config.clone()).unwrap();
    assert_eq!(db.begin_txn().commit().unwrap(), 1);
    let txn = db.begin_txn();
    let txn_id = txn.txn_id();
    db.wal
        .append(
            txn_id,
            WalRecord::TxnCommit {
                txn_id,
                commit_ts: 2,
            },
        )
        .unwrap();
    txn.abort().unwrap();
    db.wal.flush_sync().unwrap();
    drop(db);

    let reopened = Database::open(&dir, config).unwrap();
    assert_eq!(reopened.latest_commit_ts(), 1);
    let txn = reopened.begin_txn();
    assert_eq!(txn.read_ts(), 1);
    assert_eq!(txn.commit().unwrap(), 3);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn failed_commit_is_canceled_durably_or_reports_an_unknown_outcome() {
    // A failed write can be followed by a sync, a failed sync cannot.
    for sync_failure in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_cancel_commit_{sync_failure}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: true,
            ..Default::default()
        };
        let mut db = Database::open(&dir, config.clone()).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let base_ts = db.latest_commit_ts();
        let mut failed = db.begin_txn();
        let failed_id = failed.txn_id();
        let failed_row = failed.insert(table, vec![Value::Int64(11)]).unwrap();
        let hook = match sync_failure {
            true => &db.wal.test_sync_hook,
            false => &db.wal.test_write_hook,
        };
        *hook.lock().unwrap() = Some(Box::new(|| Err(std::io::Error::other("commit failed"))));

        let err = failed.commit().unwrap_err();
        let (frames, _, corrupt) = db.wal.read_all_frames().unwrap();
        assert!(!corrupt);
        let outcomes = frames
            .iter()
            .filter(|frame| frame.txn_id == failed_id)
            .filter(|frame| {
                matches!(
                    frame.record,
                    WalRecord::TxnCommit { .. } | WalRecord::TxnAbort { .. }
                )
            })
            .collect::<Vec<_>>();
        assert!(matches!(outcomes[0].record, WalRecord::TxnCommit { .. }));
        if sync_failure {
            // Nothing is written after it.
            assert_eq!(outcomes.len(), 1);
            assert!(
                matches!(err, Error::CommitOutcomeUnknown { txn_id, .. } if txn_id == failed_id)
            );
            assert!(db.wal.durable_lsn() < outcomes[0].lsn);
            assert!(db.txn_mgr.has_active_txns());
        } else {
            assert!(matches!(err, Error::Io(_)));
            assert_eq!(outcomes.len(), 2);
            assert!(matches!(outcomes[1].record, WalRecord::TxnAbort { .. }));
            assert!(db.wal.durable_lsn() >= outcomes[1].lsn);
            assert!(!db.txn_mgr.has_active_txns());
        }
        assert_eq!(db.latest_commit_ts(), base_ts);
        assert!(db.begin_txn().get(table, failed_row).unwrap().is_none());
        if sync_failure {
            drop(db);
            db = Database::open(&dir, config.clone()).unwrap();
        }
        let mut next = db.begin_txn();
        let next_row = next.insert(table, vec![Value::Int64(22)]).unwrap();
        assert_eq!(next.commit().unwrap(), base_ts + 2);
        drop(db);

        let reopened = Database::open(&dir, config).unwrap();
        let reader = reopened.begin_txn();
        // The log had the commit, although nobody could promise that.
        let found = reader.get(table, failed_row).unwrap().is_some();
        assert_eq!(found, sync_failure);
        assert!(reader.get(table, next_row).unwrap().is_some());
        drop(reader);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn view_apply_unwind_preserves_committed_rows_and_releases_publish_slot() {
    for enabled in [true, false] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_publish_unwind_{enabled}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, config.clone()).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let base_ts = db.latest_commit_ts();
        let mut first = db.begin_txn();
        let first_row = first.insert(table, vec![Value::Int64(11)]).unwrap();
        let mut second = db.begin_txn();
        let second_row = second.insert(table, vec![Value::Int64(22)]).unwrap();

        let (applying, start) = std::sync::mpsc::channel();
        *db.test_apply_views_hook.lock().unwrap() = Some(Box::new(move || {
            applying.send(()).unwrap();
            panic!("injected view apply panic");
        }));
        std::thread::scope(|scope| {
            let first = scope.spawn(move || first.commit());
            start.recv_timeout(Duration::from_secs(5)).unwrap();
            let second = scope.spawn(move || second.commit());
            assert!(first.join().is_err());
            assert_eq!(second.join().unwrap().unwrap(), base_ts + 2);
        });
        assert_eq!(db.latest_commit_ts(), base_ts + 2);

        {
            let reader = db.begin_txn();
            assert_eq!(
                reader.get(table, first_row).unwrap().unwrap().values,
                vec![Value::Int64(11)]
            );
            assert_eq!(
                reader.get(table, second_row).unwrap().unwrap().values,
                vec![Value::Int64(22)]
            );
        }
        drop(db);
        let reopened = Database::open(&dir, config).unwrap();
        let reader = reopened.begin_txn();
        assert!(reader.get(table, first_row).unwrap().is_some());
        assert!(reader.get(table, second_row).unwrap().is_some());
        drop(reader);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn failed_schema_compaction_preserves_unhinted_leaf_until_reopen() {
    for insert_path in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_failed_schema_compaction_{insert_path}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            group_commit: GroupCommitConfig {
                auto_flush_bytes: 4096,
                ..Default::default()
            },
            hint_sweeper: HintSweeperConfig {
                enabled: false,
                quiet_read_stamping: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut txn = db.begin_txn();
        let mut rids = Vec::new();
        for i in 0..35 {
            rids.push(txn.insert(tid, vec![Value::Int64(i)]).unwrap());
        }
        txn.commit().unwrap();
        let root = db.get_table_handle(tid).unwrap().root_page();
        let before = db.bp.fetch_read(root).unwrap().to_vec();
        assert_eq!(PaxLeafRef::new(&before).unwrap().hinted_xmin_count(), 0);
        // For an insert, the compaction writes defaults that need overflow pages to the log first.
        // A vacuum leaves the leaf without the column, and fails at the image of the leaf.
        db.alter_table_add_column(
            tid,
            ColumnDef::new("pad", crate::DataType::VarChar, false)
                .with_default(Value::VarChar("x".repeat(2000))),
        )
        .unwrap();
        if !insert_path {
            let mut txn = db.begin_txn();
            assert!(txn.delete(tid, rids.pop().unwrap()).unwrap());
            txn.commit().unwrap();
        }
        let rows = rids.len();
        let before = db.bp.fetch_read(root).unwrap().to_vec();
        failed_log_writes::fill_log(&db);
        let fail = failed_log_writes::fail_write(&db.wal, 0);
        if insert_path {
            let mut txn = db.begin_txn();
            let values = vec![Value::Int64(99), Value::VarChar("x".repeat(2000))];
            assert!(matches!(txn.insert(tid, values), Err(Error::Io(_))));
            assert!(fail.came());
            txn.abort().unwrap();
        } else {
            assert!(matches!(db.vacuum(tid), Err(Error::Io(_))));
            assert!(fail.came());
        }
        assert_eq!(&*db.bp.fetch_read(root).unwrap(), before.as_slice());
        // Force the failed page to disk, then verify the absence of speculative hints
        // survives reopening and both scan and point-read visibility agree.
        db.checkpoint().unwrap();
        drop(db);
        let db = Database::open(&dir, cfg).unwrap();
        let page = db.bp.fetch_read(root).unwrap();
        let leaf = PaxLeafRef::new(&page).unwrap();
        assert_eq!(leaf.hinted_xmin_count(), 0);
        assert_eq!(leaf.max_commit_ts(), 0);
        drop(page);
        let txn = db.begin_txn();
        assert!(txn.get(tid, rids[0]).unwrap().is_some());
        assert_eq!(
            txn.scan_all_arrow(tid, None)
                .unwrap()
                .iter()
                .map(|b| b.visible_count())
                .sum::<usize>(),
            rows
        );
        drop(txn);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn failed_compaction_wal_append_preserves_slots_deletes_and_overflow_chains() {
    for insert_path in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_failed_compaction_wal_{insert_path}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            group_commit: GroupCommitConfig {
                auto_flush_bytes: 4096,
                ..Default::default()
            },
            hint_sweeper: HintSweeperConfig {
                enabled: false,
                quiet_read_stamping: false,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("blob", crate::DataType::VarBytes, false)],
            )
            .unwrap();
        let blob = vec![0xAA; 2500];
        let mut txn = db.begin_txn();
        let rids: Vec<_> = (0..3)
            .map(|_| {
                txn.insert(tid, vec![Value::VarBytes(blob.clone())])
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        let mut txn = db.begin_txn();
        txn.delete(tid, rids[0]).unwrap();
        txn.commit().unwrap();
        // Model a crash-aborted delete that has not yet been physically undone.
        let mut txn = db.begin_txn();
        txn.delete(tid, rids[1]).unwrap();
        db.txn_mgr.abort(txn.txn_id(), &db.wal).unwrap();
        txn.inner.finished = true;
        drop(txn);
        db.begin_txn().commit().unwrap(); // Put the deletion below the GC horizon.
        db.alter_table_add_column(
            tid,
            ColumnDef::new("n", crate::DataType::Int64, false).with_default(Value::Int64(7)),
        )
        .unwrap();
        let root = db.get_table_handle(tid).unwrap().root_page();
        let before = db.bp.fetch_read(root).unwrap().to_vec();
        let original = PageBuf::from_bytes(&before);
        let leaf = PaxLeafRef::new(&original).unwrap();
        assert_eq!(leaf.active_delete_count(), 2);
        let overflow = leaf.var_slots(0)[0].overflow_page();
        // Enough that the log has to be written before it takes another record.
        let image = db.bp.fetch_read(PageId::CATALOG).unwrap().to_vec();
        let page_id = PageId::CATALOG;
        (db.wal)
            .append_buffered(TxnId::NONE, WalRecord::PageImage { page_id, image })
            .unwrap();
        *db.wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
        }));
        if insert_path {
            let mut txn = db.begin_txn();
            assert!(matches!(
                txn.insert(tid, vec![Value::VarBytes(blob.clone()), Value::Int64(9)]),
                Err(Error::Io(_))
            ));
            txn.abort().unwrap();
        } else {
            assert!(matches!(db.vacuum(tid), Err(Error::Io(_))));
        }
        assert_eq!(&*db.bp.fetch_read(root).unwrap(), before.as_slice());
        assert_eq!(
            db.bp.read_overflow_chain(overflow, blob.len()).unwrap(),
            blob
        );
        // A retry can still discover and reclaim the dead row's overflow chain.
        // Compaction must install its staged image without cloning a scan's old buffer.
        let snapshot = db.bp.fetch_arrow_snapshot(root).unwrap();
        let cow_before = db.bp.stats().cow_clones;
        let result = db.vacuum(tid).unwrap();
        assert_eq!(db.bp.stats().cow_clones, cow_before);
        assert_eq!(snapshot.as_slice(), before.as_slice());
        drop(snapshot);
        assert_eq!(result.slots_reclaimed, 1);
        assert_eq!(result.overflow_chains_freed, 1);
        assert_eq!(
            PageHeader::read_from(&db.disk.read_page(overflow).unwrap(), Some(overflow))
                .unwrap()
                .page_type,
            PageType::Free
        );
        db.checkpoint().unwrap();
        drop(db);
        let db = Database::open(&dir, cfg).unwrap();
        let txn = db.begin_txn();
        assert!(txn.get(tid, rids[0]).unwrap().is_none());
        for &rid in &rids[1..] {
            assert_eq!(
                txn.get(tid, rid).unwrap().unwrap().values,
                vec![Value::VarBytes(blob.clone()), Value::Int64(7)]
            );
        }
        assert_eq!(
            txn.scan_all_arrow(tid, None)
                .unwrap()
                .iter()
                .map(|b| b.visible_count())
                .sum::<usize>(),
            2
        );
        drop(txn);
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn pinned_root_rejects_drop_before_logging_or_changing_catalog() {
    let dir = std::env::temp_dir().join(format!("fdb_drop_preflight_{}", std::process::id()));
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let table_id = db
        .create_table(
            "items",
            vec![ColumnDef::new("x", crate::DataType::Int32, false)],
        )
        .unwrap();
    let root = db.get_table_handle(table_id).unwrap().root_page();
    let pin = db.bp.fetch_read(root).unwrap();
    let before = db.wal.current_lsn();
    assert!(matches!(db.drop_table("items"), Err(Error::PagePinned(id)) if id == root));
    assert_eq!(db.table_id("items").unwrap(), table_id);
    assert_eq!(db.wal.current_lsn(), before);
    drop(pin);
    db.drop_table("items").unwrap();
    db.checkpoint().unwrap();
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn morsel_estimate_uses_full_occupancy_and_refreshes_after_vacuum() {
    let dir = std::env::temp_dir().join(format!("fdb_morsel_rows_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    let db = Database::open(&dir, config.clone()).unwrap();
    let table_id = db
        .create_table(
            "items",
            vec![ColumnDef::new("x", crate::DataType::VarChar, false)],
        )
        .unwrap();
    let range = RowId(0)..RowId(u64::MAX);
    let mut writer = db.begin_txn();
    let payload = Value::VarChar("x".repeat(900));
    let rows: Vec<_> = (0..600)
        .map(|_| writer.insert(table_id, vec![payload.clone()]).unwrap())
        .collect();
    writer.commit().unwrap();
    let plan = db.split_table_morsels(table_id, range.clone(), 4).unwrap();
    assert_eq!(plan.tree_height, 2);
    assert!((450..=810).contains(&plan.est_row_count), "{plan:?}");

    let reader = db.begin_txn();
    let small_range = rows[0]..rows[2];
    reader
        .scan_arrow(table_id, small_range, Some(&[]), false)
        .unwrap();
    assert_eq!(
        db.split_table_morsels(table_id, range.clone(), 4).unwrap(),
        plan
    );
    let total: usize = reader
        .scan_all_arrow(table_id, Some(&[]))
        .unwrap()
        .iter()
        .map(|batch| batch.batch().num_rows())
        .sum();
    assert_eq!(total, 600);
    drop(reader);
    assert_eq!(
        db.split_table_morsels(table_id, range.clone(), 4)
            .unwrap()
            .est_row_count,
        total
    );
    db.checkpoint().unwrap();
    drop(db);

    let db = Database::open(&dir, config).unwrap();
    let reopened = db.split_table_morsels(table_id, range.clone(), 4).unwrap();
    assert!(
        (450..=810).contains(&reopened.est_row_count),
        "{reopened:?}"
    );
    let mut writer = db.begin_txn();
    for row in rows.iter().step_by(2) {
        assert!(writer.delete(table_id, *row).unwrap());
    }
    writer.commit().unwrap();
    db.vacuum(table_id).unwrap();
    assert_eq!(
        db.split_table_morsels(table_id, range, 4)
            .unwrap()
            .est_row_count,
        300
    );
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn morsel_planning_takes_the_catalog_gate_before_resolving_the_table() {
    let dir = std::env::temp_dir().join(format!("fdb_morsel_admission_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(
        &dir,
        DbConfig {
            hint_sweeper: HintSweeperConfig {
                enabled: false,
                ..HintSweeperConfig::default()
            },
            ..DbConfig::default()
        },
    )
    .unwrap();
    let table_id = db
        .create_table(
            "items",
            vec![ColumnDef::new("x", crate::DataType::Int32, false)],
        )
        .unwrap();
    let plan = std::thread::scope(|scope| {
        let catalog = db.catalog.write().unwrap();
        let reader = scope.spawn(|| db.split_table_morsels(table_id, RowId(0)..RowId(2), 1));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let gate_taken = loop {
            if db.checkpoint_gate.try_write().is_err() {
                break true;
            }
            if std::time::Instant::now() >= deadline {
                break false;
            }
            std::thread::yield_now();
        };
        drop(catalog);
        let plan = reader.join().unwrap().unwrap();
        assert!(
            gate_taken,
            "morsel planning must exclude exclusive catalog work"
        );
        plan
    });
    assert_eq!(plan.morsels, vec![RowId(0)..RowId(2)]);
    db.drop_table("items").unwrap();
    assert!(matches!(
        db.split_table_morsels(table_id, RowId(0)..RowId(2), 1),
        Err(Error::TableIdNotFound(id)) if id == table_id
    ));
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn drop_excludes_transaction_admission_until_catalog_removal() {
    let dir = std::env::temp_dir().join(format!("fdb_drop_admission_{}", std::process::id()));
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    db.create_table(
        "items",
        vec![ColumnDef::new("x", crate::DataType::Int32, false)],
    )
    .unwrap();

    let excludes_admission = std::thread::scope(|scope| {
        // Park DROP before the catalog write, with its transaction check underneath
        // the admission gate. That is the interval in which the old shared gate
        // allowed either begin method to register a new transaction.
        let catalog = db.catalog.read().unwrap();
        let dropper = scope.spawn(|| db.drop_table("items"));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut drop_started = false;
        while std::time::Instant::now() < deadline {
            if db.catalog_persist_lock.try_lock().is_err() {
                drop_started = true;
                break;
            }
            std::thread::yield_now();
        }
        let excludes_admission = db.checkpoint_gate.try_read().is_err();
        drop(catalog);
        dropper.join().unwrap().unwrap();
        assert!(drop_started, "DROP did not reach the catalog update");
        excludes_admission
    });

    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
    assert!(excludes_admission);
}
#[test]
fn failed_checkpoint_io_preserves_committed_indexed_rows_on_reopen() {
    for sync_failure in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_checkpoint_io_{sync_failure}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let (tid, indexes) = db
            .create_table_with_indexes(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
                vec![("i".into(), vec![0], true, false)],
            )
            .unwrap();
        db.checkpoint().unwrap();
        let mut txn = db.begin_txn();
        let rid = txn.insert(tid, vec![Value::Int64(42)]).unwrap();
        txn.commit().unwrap();
        let hook = if sync_failure {
            &db.disk.test_sync_hook
        } else {
            &db.disk.test_write_hook
        };
        *hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
        }));
        if sync_failure {
            assert!(matches!(
                db.checkpoint(),
                Err(Error::RecoveryRequired(
                    crate::RecoveryCause::SyncFailed { .. }
                ))
            ));
            assert!(db.needs_recovery());
        } else {
            assert!(matches!(db.checkpoint(), Err(Error::Io(_))));
        }
        drop(db);

        let reopened = Database::open(&dir, cfg).unwrap();
        let txn = reopened.begin_txn();
        assert_eq!(
            txn.get(tid, rid).unwrap().unwrap().values,
            vec![Value::Int64(42)]
        );
        assert_eq!(
            txn.index_get(indexes[0], &[Value::Int64(42)]).unwrap(),
            vec![rid]
        );
        drop(txn);
        reopened.checkpoint().unwrap();
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn failed_compaction_spill_cannot_strand_the_overflow_pages_its_image_drops() {
    let dir = std::env::temp_dir().join(format!("fdb_strand_ovf_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        page_size: 8192,
        hint_sweeper: HintSweeperConfig {
            enabled: false,
            ..Default::default()
        },
        group_commit: GroupCommitConfig {
            // Every page image crosses the spill threshold, so the compaction itself
            // is the operation whose write fails.
            auto_flush_bytes: 4096,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let tid = db
        .create_table(
            "t",
            vec![ColumnDef::new("memo", crate::DataType::VarChar, false)],
        )
        .unwrap();
    let mut txn = db.begin_txn();
    let rid = txn
        .insert(tid, vec![Value::VarChar("x".repeat(cfg.page_size * 2))])
        .unwrap();
    txn.commit().unwrap();
    db.checkpoint().unwrap();
    let allocated = db.stats().total_pages_allocated;

    let mut txn = db.begin_txn();
    txn.delete(tid, rid).unwrap();
    txn.commit().unwrap();

    // The vacuum's compacted image drops the dead row's overflow references.
    *db.wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
        Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
    }));
    assert!(matches!(db.vacuum(tid), Err(Error::Io(_))));

    // Flush whatever the failed vacuum left queued, then crash without a checkpoint.
    let mut txn = db.begin_txn();
    txn.insert(tid, vec![Value::VarChar("small".into())])
        .unwrap();
    txn.commit().unwrap();
    drop(db);

    // Recovery installs the compacted leaf, so it must retire the chain that image
    // abandons: three overflow pages that nothing references have to come back as
    // free pages rather than staying allocated forever.
    let reopened = Database::open(&dir, cfg).unwrap();
    let txn = reopened.begin_txn();
    assert!(txn.get(tid, rid).unwrap().is_none());
    drop(txn);
    for name in ["first", "second", "third"] {
        reopened
            .create_table(
                name,
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
    }
    assert_eq!(reopened.stats().total_pages_allocated, allocated);
    reopened.checkpoint().unwrap();
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn failed_catalog_wal_write_keeps_its_published_index_pages() {
    for sync_failure in [false, true] {
        let dir = std::env::temp_dir().join(format!(
            "fdb_catalog_io_{sync_failure}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = DbConfig {
            page_size: 8192,
            group_commit: GroupCommitConfig {
                // Root image fits; appending the catalog crosses the spill threshold.
                auto_flush_bytes: 12_000,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, cfg.clone()).unwrap();
        let tid = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        db.checkpoint().unwrap();
        let hook = if sync_failure {
            &db.wal.test_sync_hook
        } else {
            &db.wal.test_write_hook
        };
        *hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::from(std::io::ErrorKind::StorageFull))
        }));
        if sync_failure {
            assert!(matches!(
                db.create_index("i", tid, vec![0], true),
                Err(Error::RecoveryRequired(
                    crate::RecoveryCause::SyncFailed { .. }
                ))
            ));
            assert!(db.needs_recovery());
        } else {
            assert!(matches!(
                db.create_index("i", tid, vec![0], true),
                Err(Error::Io(_))
            ));
        }
        // Once the catalog record is queued, an I/O failure has an uncertain outcome.
        // Keep the publication and its pages so a later flush cannot resurrect freed roots.
        assert!(db.index_exists("i"));
        let iid = db.all_indexes()[0].index_id;
        let db = if sync_failure {
            drop(db);
            Database::open(&dir, cfg.clone()).unwrap()
        } else {
            db
        };
        let mut txn = db.begin_txn();
        let rid = txn.insert(tid, vec![Value::Int64(7)]).unwrap();
        txn.commit().unwrap();
        drop(db);

        let reopened = Database::open(&dir, cfg).unwrap();
        assert!(reopened.index_exists("i"));
        let txn = reopened.begin_txn();
        assert_eq!(txn.index_get(iid, &[Value::Int64(7)]).unwrap(), vec![rid]);
        drop(txn);
        let mut txn = reopened.begin_txn();
        assert!(matches!(
            txn.insert(tid, vec![Value::Int64(7)]),
            Err(Error::UniqueViolation { .. })
        ));
        txn.abort().unwrap();
        reopened.checkpoint().unwrap();
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn resident_sweep_hints_rows_migrated_by_another_transactions_split() {
    use std::time::{Duration, Instant};

    let dir = std::env::temp_dir().join(format!("fdb_migrated_hints_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        page_size: 8192,
        buffer_pool_pages: 64,
        avg_varlen_budget: 200,
        sync_on_commit: false,
        hint_sweeper: HintSweeperConfig {
            enabled: false,
            quiet_read_stamping: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut db = Database::open(&dir, cfg).unwrap();
    let tid = db
        .create_table(
            "t",
            vec![ColumnDef::new("s", crate::DataType::VarChar, false)],
        )
        .unwrap();
    let handle = db.get_table_handle(tid).unwrap();
    let original_leaf = handle.root_page();
    let mut seed = db.begin_txn();
    let first = seed
        .insert(tid, vec![Value::VarChar("s".repeat(400))])
        .unwrap();
    for _ in 0..3 {
        seed.insert(tid, vec![Value::VarChar("s".repeat(400))])
            .unwrap();
    }
    seed.commit().unwrap();

    // Use the internal transaction state so the worker can be started only
    // after arranging the exact migration and the first, pre-commit sweep.
    let mut writer = TxnState::new(db.txn_mgr.begin(), db.cdc.recording_policy());
    for _ in 0..11 {
        writer
            .insert(
                &txn::RowStorage::new(&db, None),
                tid,
                vec![Value::VarChar("w".repeat(400))],
            )
            .unwrap();
    }
    assert_eq!(writer.written_leaf_pages, HashSet::from([original_leaf]));
    let mut splitter = db.begin_txn();
    assert!(
        splitter
            .update(tid, first, &[(0, Value::VarChar("u".repeat(1024)))])
            .unwrap()
    );
    splitter.commit().unwrap();
    let sibling = PaxLeafRef::new(&db.bp.fetch_read(original_leaf).unwrap())
        .unwrap()
        .next_leaf();
    assert!(
        !sibling.is_none(),
        "the concurrent update must split the leaf"
    );
    assert_eq!(writer.written_leaf_pages, HashSet::from([original_leaf]));

    // The sibling has already been inspected while its migrated creator is
    // active. Such an inspection cannot stamp those slots or expose them.
    let inspected = db.hint_sweeper_stats().pages_inspected;
    db.hint_sweeper.on_quiet_scan_leaf(sibling);
    assert_eq!(db.hint_sweeper_stats().pages_inspected, inspected + 1);
    {
        let page = db.bp.fetch_read(sibling).unwrap();
        let leaf = PaxLeafRef::new(&page).unwrap();
        assert_eq!(leaf.active_delete_count(), 0);
        let migrated: Vec<_> = (0..leaf.slot_capacity())
            .filter(|&slot| {
                leaf.is_occupied(slot) && leaf.xmins()[slot] == writer.snapshot.own_txn_id.0
            })
            .collect();
        assert!(
            !migrated.is_empty(),
            "the sibling must contain migrated rows"
        );
        let reader = db.begin_txn();
        let visibility = db.txn_mgr.build_visibility(&leaf, &reader.inner.snapshot);
        assert!(!visibility.used_fast_path);
        for slot in migrated {
            assert!(!crate::page::pax_leaf::bitmap_get(
                leaf.xmin_hint_bitmap(),
                slot
            ));
            assert!(!visibility.selection.contains(&(slot as u16)));
        }
    }

    db.hint_sweeper = HintSweeper::start(
        HintSweeperConfig {
            enabled: true,
            quiet_read_stamping: false,
            sweep_interval_ms: 10,
            batch_pages_per_tick: 64,
            ..Default::default()
        },
        Arc::clone(&db.bp),
        Arc::clone(&db.txn_mgr),
        Arc::clone(&db.checkpoint_gate),
    )
    .unwrap();
    // Commit enqueues only the original leaf, never the migrated sibling.
    writer.commit(&db).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let hinted = PaxLeafRef::new(&db.bp.fetch_read(sibling).unwrap())
            .unwrap()
            .all_occupied_xmin_hinted();
        if hinted || Instant::now() >= deadline {
            assert!(hinted, "resident sweep missed the migrated sibling");
            break;
        }
        // Reading page bytes directly does not enqueue a scan/point-read retry.
        std::thread::sleep(Duration::from_millis(1));
    }
    let before = db.stats();
    let reader = db.begin_txn();
    let batches = reader.scan_all_arrow(tid, None).unwrap();
    assert_eq!(
        db.split_table_morsels(tid, RowId(0)..RowId(u64::MAX), 1)
            .unwrap()
            .est_leaf_count,
        2
    );
    assert_eq!(batches.iter().map(|b| b.visible_count()).sum::<usize>(), 15);
    let after = db.stats();
    assert_eq!(
        after.visibility_fast_path_hits - before.visibility_fast_path_hits,
        1
    );
    drop(batches);
    drop(reader);
    drop(handle);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn leaf_split_preserves_hints_stamped_during_its_snapshot_window() {
    use crate::page::pax_leaf::PaxLayout;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = std::env::temp_dir().join(format!("fdb_split_hints_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        page_size: 8192,
        hint_sweeper: HintSweeperConfig {
            enabled: false,
            quiet_read_stamping: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Arc::new(Database::open(&dir, cfg.clone()).unwrap());
    let tid = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    let schema = db.table_schema(tid).unwrap();
    let capacity = PaxLayout::compute(8192, &schema, cfg.avg_varlen_budget)
        .unwrap()
        .slot_capacity;
    let mut txn = db.begin_txn();
    for i in 0..capacity {
        txn.insert(tid, vec![Value::Int64(i as i64)]).unwrap();
    }
    txn.commit().unwrap();

    // Force a sweep after the split takes its snapshot. A stamp must either be excluded
    // here or survive installation; otherwise these same slots are counted a second time.
    let attempted = Arc::new(AtomicBool::new(false));
    let handle = db.get_table_handle(tid).unwrap();
    let sweep_db = Arc::clone(&db);
    let attempted_hook = Arc::clone(&attempted);
    *handle.test_split_snapshot_hook.lock().unwrap() = Some(Box::new(move |pid| {
        attempted_hook.store(true, Ordering::SeqCst);
        sweep_db.hint_sweeper.on_quiet_scan_leaf(pid);
    }));
    let mut txn = db.begin_txn();
    txn.insert(tid, vec![Value::Int64(capacity as i64)])
        .unwrap();
    txn.commit().unwrap();
    assert!(attempted.load(Ordering::SeqCst));
    db.sweep_hints(tid).unwrap();
    assert_eq!(db.hint_sweeper_stats().slots_hinted, (capacity + 1) as u64);
    assert_eq!(db.sweep_hints(tid).unwrap().slots_hinted, 0);

    db.checkpoint().unwrap();
    drop(handle);
    drop(db);
    let reopened = Database::open(&dir, cfg).unwrap();
    assert_eq!(reopened.sweep_hints(tid).unwrap().slots_hinted, 0);
    let txn = reopened.begin_txn();
    let rows: usize = txn
        .scan_all_arrow(tid, None)
        .unwrap()
        .iter()
        .map(|batch| batch.visible_count())
        .sum();
    assert_eq!(rows, capacity + 1);
    drop(txn);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F1: `VACUUM` must not be able to delete a secondary index entry that an indexed writer
/// revived while vacuum was between its liveness decision and its prune.
///
/// The window is only reachable deterministically from inside the crate, through the
/// private `test_vacuum_prune_hook` (the same approach as `WalManager`'s failure-injection
/// unit tests), so this regression test lives here rather than in `tests/`.
#[test]
fn vacuum_cannot_prune_an_index_entry_a_writer_revived() {
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::time::{Duration, Instant};

    let dir = std::env::temp_dir().join(format!("fdb_vacuum_revive_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    let table_id = db
        .create_table(
            "accounts",
            vec![ColumnDef::new("k", crate::DataType::Int64, false)],
        )
        .unwrap();
    let index_id = db
        .create_index("accounts_k", table_id, vec![0], true)
        .unwrap();

    let row_id = {
        let mut txn = db.begin_txn();
        let row_id = txn.insert(table_id, vec![Value::Int64(0)]).unwrap();
        txn.commit().unwrap();
        row_id
    };
    // Move the row off key 0, leaving `(0, row_id)` stale but still physically present.
    {
        let mut txn = db.begin_txn();
        assert!(
            txn.update(table_id, row_id, &[(0, Value::Int64(1))])
                .unwrap()
        );
        txn.commit().unwrap();
    }

    let paused = Arc::new(AtomicBool::new(false));
    let revived = Arc::new(AtomicBool::new(false));
    let revived_inside_window = Arc::new(AtomicBool::new(false));
    {
        let paused = Arc::clone(&paused);
        let revived = Arc::clone(&revived);
        let revived_inside_window = Arc::clone(&revived_inside_window);
        *db.test_vacuum_prune_hook.lock().unwrap() = Some(Box::new(move || {
            paused.store(true, AtomicOrdering::SeqCst);
            // Give the writer every chance to revive the key. With the exclusion in place
            // it cannot even start, so this wait is expected to run to its deadline.
            let deadline = Instant::now() + Duration::from_millis(500);
            while Instant::now() < deadline && !revived.load(AtomicOrdering::SeqCst) {
                std::thread::yield_now();
            }
            revived_inside_window
                .store(revived.load(AtomicOrdering::SeqCst), AtomicOrdering::SeqCst);
        }));
    }

    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !paused.load(AtomicOrdering::SeqCst) {
                std::thread::yield_now();
            }
            let mut txn = db.begin_txn();
            assert!(
                txn.update(table_id, row_id, &[(0, Value::Int64(0))])
                    .unwrap()
            );
            txn.commit().unwrap();
            revived.store(true, AtomicOrdering::SeqCst);
        });
        db.vacuum(table_id).unwrap();
    });

    assert!(
        !revived_inside_window.load(AtomicOrdering::SeqCst),
        "an indexed writer revived a key inside vacuum's decision-and-prune window"
    );

    let assert_consistent = |db: &Database| {
        let txn = db.begin_txn();
        let row = txn.get(table_id, row_id).unwrap().unwrap();
        assert_eq!(
            row.values,
            vec![Value::Int64(0)],
            "base row lost its revived key"
        );
        assert_eq!(
            txn.index_get(index_id, &[Value::Int64(0)]).unwrap(),
            vec![row_id],
            "the index lost the candidate for a live key"
        );
        drop(txn);
        let mut txn = db.begin_txn();
        let duplicate = txn.insert(table_id, vec![Value::Int64(0)]);
        assert!(
            matches!(duplicate, Err(Error::UniqueViolation { .. })),
            "UNIQUE validation accepted a duplicate of a live key: {duplicate:?}"
        );
        txn.abort().unwrap();
    };

    assert_consistent(&db);
    db.checkpoint().unwrap();
    drop(db);

    let reopened = Database::open(&dir, cfg).unwrap();
    assert_consistent(&reopened);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn crash_case_c2_durable_wal_commit_before_stage3_cdc_append_projects_on_reopen() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_c2_hook_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, ts1, ts2) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
            .unwrap();
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut t1 = db.begin_txn();
        t1.insert(tid, vec![Value::Int64(10)]).unwrap();
        let ts1 = t1.commit().unwrap();

        // Inject C2: skip Stage 3 `cdc.append_committed` for t2 after `TxnCommit` is durable in WAL!
        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| Ok(false)));
        let mut t2 = db.begin_txn();
        t2.insert(tid, vec![Value::Int64(20)]).unwrap();
        let ts2 = t2.commit().unwrap();

        // Live `cdc/` is missing ts2 right before crash!
        assert_eq!(db.cdc.last_commit_ts(), ts1);
        (tid, ts1, ts2)
    };

    // Reopen: WAL tail projection must restore ts2 into `cdc/` in strict commit_ts order!
    let db2 = Database::open(&dir, cfg).unwrap();
    assert_eq!(db2.cdc.last_commit_ts(), ts2);
    let mut reader = db2.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
    let b1 = reader.next_batch().unwrap().unwrap();
    let b2 = reader.next_batch().unwrap().unwrap();
    assert!(reader.next_batch().unwrap().is_none());
    assert_eq!(b1.commit_ts, ts1);
    assert_eq!(b2.commit_ts, ts2);

    drop(reader);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}
/// Regression for the permanent mid-stream CDC gap (F-002): a Stage 3 append failure at `T`
/// used to leave `T` invisible to every consumer forever, because `T+1` appended cleanly and
/// advanced `last_commit_ts` past the hole (reopen only projects `commit_ts > cdc_last_ts`).
/// Now the first failure degrades the log, every later append is refused, and both frames
/// come back in order on reopen.
#[test]
fn stage3_cdc_append_failure_leaves_no_silent_mid_stream_gap() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_stage3_fail_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, rows, ts_t, ts_next) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
            .unwrap();
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut warm = db.begin_txn();
        warm.insert(tid, vec![Value::Int64(1)]).unwrap();
        let ts0 = warm.commit().unwrap();

        // T: make the Stage 3 CDC append fail with a retryable `Error::Io` cause.
        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| {
            Err(Error::Io(std::io::Error::other(
                "injected Stage 3 CDC append failure",
            )))
        }));
        let mut t = db.begin_txn();
        let txn_id_t = t.inner.snapshot.own_txn_id;
        let row_t = t.insert(tid, vec![Value::Int64(10)]).unwrap();
        let ts_t = match t.commit() {
            Err(Error::CommittedWithDegradedCdc {
                txn_id, commit_ts, ..
            }) => {
                assert_eq!(txn_id, txn_id_t);
                commit_ts
            }
            other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
        };
        assert_eq!(ts_t, ts0 + 1);

        // T is committed and durable: its row is visible to a fresh snapshot.
        {
            let snap = db.begin_txn();
            assert!(
                snap.get(tid, row_t).unwrap().is_some(),
                "T must be committed"
            );
        }
        let degradation = db
            .cdc_degradation()
            .expect("T's failure must degrade the log");
        assert!(degradation.retryable, "an Error::Io cause heals on reopen");
        assert_eq!(degradation.at_commit_ts, ts_t);
        assert!(db.cdc_stats().degraded);
        assert_eq!(db.cdc.last_commit_ts(), ts0, "no frame may exist for T");

        // T+1: its frame must be *refused*, not silently appended past the hole.
        let mut t2 = db.begin_txn();
        let row_next = t2.insert(tid, vec![Value::Int64(20)]).unwrap();
        let ts_next = match t2.commit() {
            Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
            other => panic!("expected CommittedWithDegradedCdc for T+1, got {other:?}"),
        };
        assert_eq!(ts_next, ts_t + 1);
        assert_eq!(
            db.cdc.last_commit_ts(),
            ts0,
            "a degraded log must refuse to append past the gap"
        );
        assert_eq!(
            db.cdc_degradation().unwrap().at_commit_ts,
            ts_t,
            "the first degradation must keep naming the earliest gap"
        );
        (tid, vec![row_t, row_next], ts_t, ts_next)
    };

    // Reopen: the unprojected `wal.log` tail restores BOTH frames in order and heals the log.
    let db2 = Database::open(&dir, cfg).unwrap();
    assert!(!db2.cdc_stats().degraded);
    assert!(db2.cdc_degradation().is_none());
    assert_eq!(db2.cdc.last_commit_ts(), ts_next);
    let mut reader = db2.open_cdc_reader(ts_t, Some(vec![tid])).unwrap();
    let b1 = reader.next_batch().unwrap().unwrap();
    let b2 = reader.next_batch().unwrap().unwrap();
    assert!(reader.next_batch().unwrap().is_none());
    assert_eq!(b1.commit_ts, ts_t);
    assert_eq!(b2.commit_ts, ts_next);
    {
        let snap = db2.begin_txn();
        for row in &rows {
            assert!(snap.get(tid, *row).unwrap().is_some());
        }
    }
    drop(reader);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Companion to F-009's memory fix: the recovery buffering floor must never drop a frame the
/// projection loop still needs. A commit whose Stage 3 CDC append was skipped (crash between
/// the WAL fsync and the `.clog` append) is durable in `wal.log` but absent from the CDC log,
/// so its `commit_ts` is above the reopened log's watermark and recovery must still
/// materialise it — while the frames below the watermark stay unmaterialised. This is the
/// property that makes `cdc_last_ts`, and not `MetaPageData::cdc_flushed_commit_ts`, the
/// only safe predicate.
#[test]
fn recovery_still_materialises_the_cdc_frames_the_log_is_missing() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_tail_floor_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..DbConfig::default()
    };

    let (tid, row_skipped, ts_projected, ts_skipped) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
            .unwrap();
        let tid = db
            .create_table(
                "events",
                vec![ColumnDef::new("v", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut projected = db.begin_txn();
        projected.insert(tid, vec![Value::Int64(1)]).unwrap();
        let ts_projected = projected.commit().unwrap();

        // Crash between the WAL fsync and the `.clog` append: `Ok(false)` skips the append
        // without degrading the log, exactly as a process death there would leave it.
        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| Ok(false)));
        let mut skipped = db.begin_txn();
        let row_skipped = skipped.insert(tid, vec![Value::Int64(2)]).unwrap();
        let ts_skipped = skipped.commit().unwrap();
        assert_eq!(
            db.cdc.last_commit_ts(),
            ts_projected,
            "the skipped commit must be absent from the CDC log"
        );
        assert!(db.cdc_degradation().is_none(), "a skip must not degrade");
        (tid, row_skipped, ts_projected, ts_skipped)
    };

    let db2 = Database::open(&dir, cfg).unwrap();
    let rec = db2.last_recovery().expect("reopen must run recovery");
    let materialised: Vec<u64> = rec
        .recovered_cdc_frames
        .iter()
        .map(|f| f.commit_ts())
        .collect();
    assert_eq!(
        materialised,
        vec![ts_skipped],
        "exactly the frame missing from the CDC log may be materialised \
         (projected frame {ts_projected} must be left in the WAL)"
    );

    // And it really was refilled, so the consumer sees a seamless stream.
    assert_eq!(db2.cdc.last_commit_ts(), ts_skipped);
    let mut reader = db2.open_cdc_reader(ts_skipped, Some(vec![tid])).unwrap();
    let batch = reader
        .next_batch()
        .unwrap()
        .expect("the refilled frame must be readable");
    assert_eq!(batch.commit_ts, ts_skipped);
    assert!(reader.next_batch().unwrap().is_none());
    {
        let snap = db2.begin_txn();
        assert!(snap.get(tid, row_skipped).unwrap().is_some());
    }

    drop(reader);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Regression for F-004: with `cdc.enabled = false`, `create_cdc_slot_with_snapshot` used to
/// take `commit_ddl_gate` for *read*, which excludes nothing, because commits hold the same
/// shared lock. A transaction that had already reserved its `commit_ts` and decided "no CDC
/// frame" then published *after* the slot had been pinned at the lower
/// `published_commit_ts` — so it was in neither the consumer's snapshot nor its tail, and
/// was permanently lost to that consumer. `snapshot + slot deltas` must equal the final
/// table state, with zero gaps and zero duplicates.
#[test]
fn slot_creation_drains_commits_that_already_decided_not_to_record_cdc() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_slot_drain_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(
        Database::open(
            &dir,
            DbConfig {
                sync_on_commit: true,
                ..DbConfig::default()
            },
        )
        .unwrap(),
    );
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("v", crate::DataType::Int64, false)],
        )
        .unwrap();
    let mut warm = db.begin_txn();
    let _row_a = warm.insert(tid, vec![Value::Int64(1)]).unwrap();
    warm.commit().unwrap();
    assert!(
        !db.cdc.should_record(),
        "cdc is disabled and no slot exists yet"
    );

    // Park T in the F-004 window: `commit_ts` reserved, WAL durable, `record_cdc == false`,
    // nothing published, `commit_ddl_gate.read()` still held.
    let (parked_tx, parked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |ts| {
        parked_tx.send(ts).unwrap();
        release_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
    }));
    let writer = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let mut t = db.begin_txn();
            let row = t.insert(tid, vec![Value::Int64(2)]).unwrap();
            (row, t.commit().unwrap())
        })
    };
    let parked_ts = parked_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();

    // The consumer asks for a snapshot-aligned slot while T is reserved but unpublished.
    let (slot_tx, slot_rx) = std::sync::mpsc::channel();
    let consumer = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let created = db
                .create_cdc_slot_with_snapshot("c", crate::CdcSubscription::tables([tid]))
                .unwrap();
            slot_tx.send(created.0.acked_commit_ts).unwrap();
            created
        })
    };
    // Give slot creation a real chance to finish while T is parked. Pre-fix it did, pinning
    // the watermark below T's `commit_ts`; post-fix it is still blocked on the exclusive
    // gate. Either way T is released only afterwards, so the snapshot's contents below are a
    // deterministic consequence of which of the two happened.
    let pinned_before_t_published = slot_rx.recv_timeout(std::time::Duration::from_millis(300));

    release_tx.send(()).unwrap();
    let (_row_b, ts_b) = writer.join().unwrap();
    assert_eq!(ts_b, parked_ts);
    let acked = match pinned_before_t_published {
        Ok(acked) => acked,
        Err(_) => slot_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap(),
    };
    let (_slot, snap) = consumer.join().unwrap();

    // T emitted no frame, so the only place it can be delivered is the snapshot.
    assert!(
        acked >= ts_b,
        "the slot watermark ({acked}) must cover the drained commit ({ts_b})"
    );
    assert!(
        pinned_before_t_published.is_err(),
        "slot creation must block on the in-flight commit rather than pin a watermark \
         below it"
    );

    // Every commit that decides after the slot exists records a frame, cdc.enabled or not.
    assert!(db.cdc.should_record(), "the new slot pins recording on");
    let mut t2 = db.begin_txn();
    let _row_c = t2.insert(tid, vec![Value::Int64(3)]).unwrap();
    let ts_c = t2.commit().unwrap();
    let mut values = Vec::new();
    snap.scan(|_, b| {
        values.extend_from_slice(
            b.batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .values(),
        );
        Ok(())
    })
    .unwrap()
    .complete()
    .unwrap();
    values.sort();
    assert_eq!(
        values,
        vec![1, 2],
        "snapshot must cover drained commits and exclude the later commit"
    );
    let mut reader = db.open_cdc_slot("c").unwrap();
    let Some(crate::CdcReadEvent::Batch(batch)) = reader.next_event().unwrap() else {
        panic!("missing C")
    };
    assert_eq!(batch.commit_ts, ts_c);
    assert!(reader.next_event().unwrap().is_none());
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A `CommittedWithDegradedCdc` commit must still run the caller's `finished` bookkeeping.
/// Pre-fix `execute_commit_stages` dropped the CDC failure through `?` *before* returning to
/// `TxnState::commit`, so `pending_deltas` were never cleared and the written leaf pages were
/// never handed to the hint sweeper even though the transaction was committed and published.
#[test]
fn committed_with_degraded_cdc_still_finishes_the_transaction() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_degraded_bk_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: true,
            ..Default::default()
        },
    )
    .unwrap();
    db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("v", crate::DataType::Int64, false)],
        )
        .unwrap();

    *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| {
        Err(Error::Io(std::io::Error::other(
            "injected Stage 3 CDC append failure",
        )))
    }));
    // Drive `TxnState::commit` through the handle's fields so the transaction state stays
    // observable after the failing commit (`Transaction::commit` consumes the handle).
    let mut txn = db.begin_txn();
    let row = txn
        .inner
        .insert(
            &txn::RowStorage::new(txn.db, None),
            tid,
            vec![Value::Int64(7)],
        )
        .unwrap();
    let err = txn.inner.commit(txn.db).unwrap_err();
    assert!(
        matches!(err, Error::CommittedWithDegradedCdc { .. }),
        "got {err:?}"
    );
    assert!(
        txn.inner.finished,
        "the transaction is committed, not pending"
    );
    assert!(
        txn.inner.pending_deltas.is_empty(),
        "commit() skipped clearing pending_deltas for a committed transaction"
    );
    assert!(
        txn.inner.written_leaf_pages.is_empty(),
        "commit() never handed the written leaf pages to the hint sweeper"
    );
    // Drop must not abort (or physically undo) an already-committed transaction.
    drop(txn);

    {
        let snap = db.begin_txn();
        assert!(
            snap.get(tid, row).unwrap().is_some(),
            "Drop undid a committed row"
        );
    }
    // Ordinary maintenance and reads keep working on a degraded-CDC database.
    db.vacuum(tid).unwrap();
    {
        let snap = db.begin_txn();
        assert_eq!(
            snap.get(tid, row).unwrap().unwrap().values[0],
            Value::Int64(7)
        );
    }
    assert!(db.cdc_stats().degraded);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-021: a panic in the Stage 3 CDC append must resolve the commit slot and advance the
/// sequencer instead of poisoning it.
///
/// Pre-fix the panic escaped `CommitSlotGuard::finish_ok` while `commit_publish_state` was
/// held, so the mutex stayed poisoned (every later `commit()` panicked at
/// `.lock().unwrap()`) *and* the slot was never resolved, so `next_publish_ts` never
/// advanced and every other committer blocked on `commit_publish_cv` forever.
#[test]
fn stage3_cdc_append_panic_resolves_the_slot_without_poisoning_the_sequencer() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_panic_seq_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("v", crate::DataType::Int64, false)],
        )
        .unwrap();
    let base_ts = db.latest_commit_ts();

    // Both transactions are prepared up front so the second can enter Stage 3 while the
    // first is still inside it, holding the sequencer.
    let mut first = db.begin_txn();
    let first_row = first.insert(tid, vec![Value::Int64(10)]).unwrap();
    let mut second = db.begin_txn();
    let second_row = second.insert(tid, vec![Value::Int64(20)]).unwrap();

    let (entered, in_stage3) = std::sync::mpsc::channel();
    *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(move |_ts| {
        entered.send(()).unwrap();
        panic!("injected Stage 3 CDC append panic");
    }));

    let second_outcome = std::thread::scope(|scope| {
        let h1 = scope.spawn(move || first.commit());
        in_stage3.recv_timeout(Duration::from_secs(5)).unwrap();
        // (a) The panic surfaces to the committing caller rather than being swallowed.
        assert!(
            h1.join().is_err(),
            "the Stage 3 panic never reached the caller"
        );

        // (b) The sequencer is neither poisoned nor deadlocked.
        let (done, second_done) = std::sync::mpsc::channel();
        let h2 = scope.spawn(move || {
            let outcome = second.commit();
            done.send(()).unwrap();
            outcome
        });
        second_done
            .recv_timeout(Duration::from_secs(20))
            .expect("the second commit deadlocked on commit_publish_cv or panicked");
        h2.join().expect("the second commit panicked")
    });

    // The panicked `commit_ts` left an unconfirmed CDC frame, so the log is degraded and
    // the second commit is reported as committed-with-degraded-CDC. That is the F-002
    // contract, not a failure: refusing to append past the gap is what lets the reopen
    // below refill it from the `wal.log` logical tail.
    let second_ts = match second_outcome {
        Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
        other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
    };
    assert_eq!(second_ts, base_ts + 2, "commit_ts publication order broke");
    assert_eq!(db.latest_commit_ts(), base_ts + 2);
    let degradation = db
        .cdc
        .degradation()
        .expect("the panic must degrade the log");
    assert!(!degradation.retryable, "a panic is a permanent defect");
    assert_eq!(degradation.at_commit_ts, base_ts + 1);

    // (c) Neither transaction's rows were undone: both were published before the panic and
    // before the refused append respectively.
    {
        let snap = db.begin_txn();
        assert_eq!(
            snap.get(tid, first_row).unwrap().unwrap().values[0],
            Value::Int64(10),
            "the panicking transaction's committed rows were undone"
        );
        assert_eq!(
            snap.get(tid, second_row).unwrap().unwrap().values[0],
            Value::Int64(20)
        );
    }
    // Dropping the database after a Stage 3 panic must not panic either.
    drop(db);

    // A reopen heals the stream: both frames come back from the WAL logical tail in order.
    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(reopened.cdc.degradation().is_none());
    assert_eq!(reopened.cdc.last_commit_ts(), base_ts + 2);
    let mut reader = reopened
        .open_cdc_reader(base_ts + 1, Some(vec![tid]))
        .unwrap();
    let b1 = reader.next_batch().unwrap().unwrap();
    let b2 = reader.next_batch().unwrap().unwrap();
    assert!(reader.next_batch().unwrap().is_none());
    assert_eq!(b1.commit_ts, base_ts + 1);
    assert_eq!(b2.commit_ts, base_ts + 2);
    drop(reader);
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-036: a panic that poisons `CdcLog::inner` must not turn every later `CdcLog` call --
/// `CdcLog::close()` from `impl Drop for Database` above all -- into a panic.
///
/// Pre-fix all 29 `inner.lock().unwrap()` sites propagated the poison, so the log was
/// unusable for the rest of the session and `Database::drop` panicked *inside* `Drop`
/// (which aborts the process outright when it happens during an unwind). The recovery is
/// not a silent one: it fails the log closed through the same degradation machinery a
/// failed append uses, so a reopen can heal the stream.
#[test]
fn a_panic_poisoning_the_cdc_log_degrades_it_instead_of_wedging_the_database() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_poison_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("v", crate::DataType::Int64, false)],
        )
        .unwrap();
    let mut healthy = db.begin_txn();
    let healthy_row = healthy.insert(tid, vec![Value::Int64(1)]).unwrap();
    let ts1 = healthy.commit().unwrap();
    assert_eq!(db.cdc.last_commit_ts(), ts1);

    // Poison `inner` the only way it can be poisoned: a panic while it is held.
    let poisoned = catch_unwind(AssertUnwindSafe(|| db.cdc.test_poison_inner()));
    assert!(poisoned.is_err(), "the test panic did not unwind");

    // (a) Later `CdcLog` calls return instead of panicking.
    assert_eq!(db.cdc.last_commit_ts(), ts1);
    let stats = db.cdc_stats();
    assert!(stats.degraded);
    assert!(!stats.degraded_retryable);
    // (b) The log reports itself degraded, naming the panic, permanently.
    let degradation = db.cdc.degradation().expect("poison must degrade the log");
    assert!(!degradation.retryable, "a panic is a permanent defect");
    assert!(
        degradation.reason.contains("panic"),
        "the recorded reason must name the panic: {}",
        degradation.reason
    );
    assert_eq!(degradation.at_commit_ts, ts1);
    // Idempotent: repeated acquisitions keep the first reason and stay degraded.
    assert_eq!(db.cdc.degradation().unwrap().reason, degradation.reason);

    // (c) Live appends are refused, so the committing transaction is reported as
    // committed-with-degraded-CDC and no frame is appended past the gap.
    let mut blocked = db.begin_txn();
    let blocked_row = blocked.insert(tid, vec![Value::Int64(2)]).unwrap();
    let ts2 = match blocked.commit() {
        Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
        other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
    };
    assert_eq!(ts2, ts1 + 1);
    assert_eq!(
        db.cdc.last_commit_ts(),
        ts1,
        "a refused append must not advance last_commit_ts past the gap"
    );

    // (d) Dropping the `Database` runs `CdcLog::close()` on the poisoned mutex and must
    // neither panic nor abort.
    let dropped = catch_unwind(AssertUnwindSafe(|| drop(db)));
    assert!(
        dropped.is_ok(),
        "Database::drop panicked on a poisoned CdcLog"
    );

    // (e) A reopen heals the stream: a fresh `CdcLog` starts undegraded and the WAL-tail
    // projection restores the frame the poisoned session refused.
    let reopened = Database::open(&dir, cfg).unwrap();
    assert!(reopened.cdc.degradation().is_none(), "reopen must heal");
    assert!(!reopened.cdc_stats().degraded);
    assert_eq!(reopened.cdc.last_commit_ts(), ts2);
    let mut reader = reopened.open_cdc_reader(ts1, Some(vec![tid])).unwrap();
    let b1 = reader.next_batch().unwrap().unwrap();
    let b2 = reader.next_batch().unwrap().unwrap();
    assert!(reader.next_batch().unwrap().is_none());
    assert_eq!(b1.commit_ts, ts1);
    assert_eq!(b2.commit_ts, ts2);
    drop(reader);
    // Both transactions' rows survived the poisoning.
    {
        let snap = reopened.begin_txn();
        assert_eq!(
            snap.get(tid, healthy_row).unwrap().unwrap().values[0],
            Value::Int64(1)
        );
        assert_eq!(
            snap.get(tid, blocked_row).unwrap().unwrap().values[0],
            Value::Int64(2)
        );
    }
    drop(reopened);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Regression for F-016: when a DDL's catalog install fails, its already-published CDC
/// `commit_ts` used to vanish from the live stream with no error and no record. The install
/// outcome is *uncertain*, so the frame must not be appended speculatively -- instead the log
/// is degraded naming the DDL `commit_ts`, and a reopen re-projects the event from `wal.log`.
#[test]
fn failed_ddl_catalog_install_degrades_cdc_instead_of_dropping_the_event() {
    let dir = std::env::temp_dir().join(format!("fdb_cdc_ddl_install_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = DbConfig {
        sync_on_commit: true,
        ..Default::default()
    };

    let (tid, ddl_ts, txn_ts) = {
        let db = Database::open(&dir, cfg.clone()).unwrap();
        db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
            .unwrap();
        let tid = db
            .create_table(
                "evolve",
                vec![ColumnDef::new("a", crate::DataType::Int64, false)],
            )
            .unwrap();
        let mut warm = db.begin_txn();
        warm.insert(tid, vec![Value::Int64(1)]).unwrap();
        warm.commit().unwrap();

        // Fail the `wal.flush_up_to` inside `install_logged_catalog_image` for the ALTER.
        *db.wal.test_write_hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::other(
                "injected catalog install flush failure",
            ))
        }));
        let err = db
            .alter_table_add_column(tid, ColumnDef::new("b", crate::DataType::Int64, true))
            .unwrap_err();
        assert!(
            matches!(err, Error::Io(_)),
            "the install error must be returned unchanged, got {err:?}"
        );

        let degradation = db
            .cdc_degradation()
            .expect("a dropped DDL frame must degrade the CDC log");
        assert!(degradation.retryable, "an Error::Io cause heals on reopen");
        assert!(
            degradation
                .reason
                .contains(&degradation.at_commit_ts.to_string()),
            "the reason must name the DDL commit_ts: {}",
            degradation.reason
        );
        let ddl_ts = degradation.at_commit_ts;

        // A later commit flushes the queued `LogicalDdl` record; its own frame is refused
        // because the log is already degraded.
        let mut t = db.begin_txn();
        t.insert(tid, vec![Value::Int64(2), Value::Null]).unwrap();
        let txn_ts = match t.commit() {
            Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
            other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
        };
        assert!(txn_ts > ddl_ts);
        (tid, ddl_ts, txn_ts)
    };

    // Reopen heals the log and delivers the DDL event that used to be dropped silently.
    let db2 = Database::open(&dir, cfg).unwrap();
    assert!(!db2.cdc_stats().degraded, "a reopen must heal the gap");
    let mut reader = db2.open_cdc_reader(ddl_ts, Some(vec![tid])).unwrap();
    let ddl = reader.next_batch().unwrap().unwrap();
    assert_eq!(ddl.commit_ts, ddl_ts);
    assert!(
        matches!(
            ddl.entries[0],
            crate::CdcEntry::Ddl(crate::CdcDdlEvent::AddColumn { .. })
        ),
        "expected the AddColumn DDL event, got {:?}",
        ddl.entries[0]
    );
    let data = reader.next_batch().unwrap().unwrap();
    assert_eq!(data.commit_ts, txn_ts);
    drop(reader);
    drop(db2);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Regression for F-015: with `cdc.enabled = false`, no durable slot and no registered view,
/// nothing in the process can consume logical Z-set deltas, so a mutating transaction must
/// not hold a second in-memory copy of every row it touches. `prepare_commit_deltas` threw
/// that buffer away unread; now it is never built. The mutations and the commit are
/// unaffected.
#[test]
fn deltas_are_not_buffered_when_nothing_can_consume_them() {
    let dir = std::env::temp_dir().join(format!("fdb_f015_skip_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(
        &dir,
        DbConfig {
            page_size: 8192,
            sync_on_commit: false,
            ..DbConfig::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    assert!(
        !db.cdc.should_record(),
        "cdc is disabled and there is no slot or view to consume deltas"
    );

    let mut seed = db.begin_txn();
    let kept = seed.insert(tid, vec![Value::Int64(1)]).unwrap();
    let removed = seed.insert(tid, vec![Value::Int64(2)]).unwrap();
    assert!(
        seed.inner.pending_deltas.is_empty(),
        "two inserts buffered logical deltas nothing can consume"
    );
    assert!(seed.inner.dropped_delta_tables.contains(&tid));
    assert_eq!(seed.inner.mutated_rows, 2, "the drops are still counted");
    assert_eq!(seed.inner.buffered_delta_rows, 0);
    assert_eq!(seed.inner.delta_bytes, 0);
    seed.commit().unwrap();

    let mut txn = db.begin_txn();
    assert!(txn.update(tid, kept, &[(0, Value::Int64(7))]).unwrap());
    assert!(txn.delete(tid, removed).unwrap());
    assert!(
        txn.inner.pending_deltas.is_empty(),
        "an update (retraction + insertion) and a delete buffered logical deltas \
         nothing can consume"
    );
    assert_eq!(txn.inner.mutated_rows, 3);
    assert_eq!(txn.inner.buffered_delta_rows, 0);
    txn.commit().unwrap();

    let snap = db.begin_txn();
    assert_eq!(
        snap.get(tid, kept).unwrap().unwrap().values,
        vec![Value::Int64(7)]
    );
    assert!(snap.get(tid, removed).unwrap().is_none());
    drop(snap);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

fn snapshot_weight_total(snap: &crate::exec::spill::SpineSnapshot) -> i64 {
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancelled).unwrap();
    let mut total = 0i64;
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        total += match eb.weights_slice() {
            Some(ws) => ws.iter().sum::<i64>(),
            None => eb.num_rows() as i64,
        };
    }
    total
}

fn view_test_db(label: &str, group_commit: bool) -> (PathBuf, Database, TableId) {
    let dir = std::env::temp_dir().join(format!(
        "fdb_view_pub_{label}_{group_commit}_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled: group_commit,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let table = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    (dir, db, table)
}

/// F-001: an enrollment that races a publication either sees the old snapshot and receives
/// the event, or sees the new snapshot and receives nothing for that commit.
#[test]
fn view_cdc_enrollment_during_publication_has_no_duplicate_or_gap() {
    let cases = [
        ("tier1", true, "SELECT n FROM t", ViewRefreshMode::Sync),
        ("tier2", false, "SELECT n FROM t", ViewRefreshMode::Sync),
        (
            "exact",
            true,
            "SELECT n, COUNT(*) AS c FROM t GROUP BY n",
            ViewRefreshMode::Sync,
        ),
        ("async", true, "SELECT n FROM t", ViewRefreshMode::Async),
    ];
    for (label, group_commit, sql, mode) in cases {
        let (dir, db, table) = view_test_db(label, group_commit);
        let view = db.create_materialized_view("v", sql, mode).unwrap();
        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        view.set_test_publication_hook(Box::new(move || {
            paused_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let db = Arc::new(db);
        let writer_db = Arc::clone(&db);
        let writer = std::thread::spawn(move || {
            let mut txn = writer_db.begin_txn();
            txn.insert(table, vec![Value::Int64(7)]).unwrap();
            txn.commit().unwrap()
        });
        paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let enroll_db = Arc::clone(&db);
        let enroller =
            std::thread::spawn(move || enroll_db.open_view_cdc_reader_with_snapshot("v"));
        // The async worker may still hold the coalescing guard at the swap.
        // Observe the announcement before enrollment waits on that guard.
        view.wait_for_pending_enrollment();
        assert!(!enroller.is_finished());
        release_tx.send(()).unwrap();
        let commit_ts = writer.join().unwrap();
        let (mut reader, snap) = enroller.join().unwrap().unwrap();
        if mode == ViewRefreshMode::Async {
            assert!(
                db.wait_for_view_commit_ts("v", commit_ts, Some(Duration::from_secs(10)))
                    .unwrap()
            );
        }
        let start = snapshot_weight_total(&snap);
        let mut tail = 0i64;
        while let Some(batch) = reader.next_batch().unwrap() {
            assert!(batch.commit_ts <= commit_ts);
            for entry in batch.entries {
                if let crate::cdc::CdcEntry::ViewZSetDelta { delta, .. } = entry {
                    tail += snapshot_weight_total(&delta);
                }
            }
        }
        assert_eq!(
            start + tail,
            1,
            "{label}: snapshot plus tail must hold one row"
        );
        assert_eq!(
            start, 1,
            "{label}: enrollment waits for the publication boundary"
        );
        drop(reader);
        drop(view);
        drop(Arc::try_unwrap(db).ok().unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// F-004: the synchronous barrier stays pending until Stage 3 has applied the view.
#[test]
fn sync_view_barrier_waits_for_view_publication() {
    for group_commit in [true, false] {
        let (dir, db, table) = view_test_db("barrier", group_commit);
        db.create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Sync)
            .unwrap();
        let target = db.latest_commit_ts() + 1;
        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        *db.test_apply_views_hook.lock().unwrap() = Some(Box::new(move || {
            paused_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let mut txn = db.begin_txn();
                txn.insert(table, vec![Value::Int64(1)]).unwrap();
                txn.commit().unwrap()
            });
            paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(db.committed_ts() >= target, "MVCC already published");
            // A transaction reads the commit before the readers have it, never after.
            let mut reader = db.open_view_cdc_reader("v").unwrap();
            assert!(reader.position() < target);
            assert_eq!(db.begin_txn().read_ts(), target);
            // This is why the commit must not be reported yet.
            assert!(reader.next_batch().unwrap().is_none());
            let db = &db;
            let latest = scope.spawn(move || {
                let latest = db.latest_commit_ts();
                (latest, reader.next_batch().unwrap().map(|b| b.commit_ts))
            });
            std::thread::sleep(Duration::from_millis(50));
            assert!(!latest.is_finished(), "waits for the views");
            assert!(db.view_applied_commit_ts("v").unwrap() < target);
            assert!(
                !db.wait_for_view_commit_ts("v", target, Some(Duration::from_millis(100)))
                    .unwrap()
            );
            assert_eq!(
                db.get_view("v").unwrap().materialize_rows().unwrap().len(),
                0
            );
            release_tx.send(()).unwrap();
            assert_eq!(writer.join().unwrap(), target);
            assert_eq!(latest.join().unwrap(), (target, Some(target)));
        });
        assert!(db.wait_for_view_commit_ts("v", target, None).unwrap());
        assert!(db.view_applied_commit_ts("v").unwrap() >= target);
        assert_eq!(
            db.get_view("v").unwrap().materialize_rows().unwrap().len(),
            1
        );
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// F-004: a no-timeout barrier on a future commit returns promptly when the view is dropped.
#[test]
fn sync_view_barrier_without_timeout_returns_after_drop() {
    let (dir, db, _table) = view_test_db("barrier_drop", true);
    db.create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Sync)
        .unwrap();
    let target = db.latest_commit_ts() + 100;
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            done_tx
                .send(db.wait_for_view_commit_ts("v", target, None))
                .unwrap();
        });
        std::thread::sleep(Duration::from_millis(50));
        assert!(db.drop_view("v").unwrap());
        let outcome = done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(!outcome.unwrap());
    });
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-001: enrollment during a coalesced async step waits for that step, so no subscriber
/// receives one event spanning several source commits.
#[test]
fn view_cdc_enrollment_waits_for_coalesced_async_step() {
    let (dir, db, table) = view_test_db("coalesce", true);
    let view = db
        .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
        .unwrap();
    let (step_tx, step_rx) = std::sync::mpsc::channel::<usize>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let arm = |tx: std::sync::mpsc::Sender<usize>| {
        let rx = Arc::clone(&release_rx);
        view.set_test_async_step_hook(Box::new(move |count| {
            tx.send(count).unwrap();
            rx.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }));
    };
    arm(step_tx.clone());
    let insert = |n: i64| {
        let mut txn = db.begin_txn();
        txn.insert(table, vec![Value::Int64(n)]).unwrap();
        txn.commit().unwrap()
    };
    insert(1);
    assert_eq!(step_rx.recv_timeout(Duration::from_secs(10)).unwrap(), 1);
    insert(2);
    let last = insert(3);
    arm(step_tx.clone());
    release_tx.send(()).unwrap();
    assert_eq!(step_rx.recv_timeout(Duration::from_secs(10)).unwrap(), 2);
    std::thread::scope(|scope| {
        let enroller = scope.spawn(|| db.open_view_cdc_reader_with_snapshot("v").unwrap());
        view.wait_for_pending_enrollment();
        assert!(
            !enroller.is_finished(),
            "enrollment waits for the coalesced step"
        );
        release_tx.send(()).unwrap();
        let (mut reader, snap) = enroller.join().unwrap();
        assert_eq!(snapshot_weight_total(&snap), 3);
        assert!(reader.next_batch().unwrap().is_none());
    });
    assert!(
        db.wait_for_view_commit_ts("v", last, Some(Duration::from_secs(10)))
            .unwrap()
    );
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Commit a transaction whose logical delta cancels to nothing, so Stage 3 emits no CDC
/// frame (`note_empty_commit`).
fn commit_frameless(db: &Database, table: TableId) -> u64 {
    let mut txn = db.begin_txn();
    let row = txn.insert(table, vec![Value::Int64(-1)]).unwrap();
    assert!(txn.delete(table, row).unwrap());
    txn.commit().unwrap()
}

/// Commit one row whose Stage 3 CDC append fails, returning its (visible) `commit_ts`.
fn commit_with_lost_cdc_frame(db: &Database, table: TableId, n: i64) -> u64 {
    *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_ts| {
        Err(Error::Io(std::io::Error::other(
            "injected Stage 3 CDC append failure",
        )))
    }));
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(n)]).unwrap();
    match txn.commit() {
        Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) => commit_ts,
        other => panic!("expected CommittedWithDegradedCdc, got {other:?}"),
    }
}

/// F-002: a later frameless commit raises the observed head past a commit whose CDC frame
/// was lost. The async worker must not treat that as proof the lost commit was empty: the
/// barrier fails with a gap error and the view stays below the lost commit.
#[test]
fn async_view_barrier_fails_instead_of_crossing_lost_cdc_frame_after_empty_commit() {
    let (dir, db, table) = view_test_db("f002_empty", true);
    let view = db
        .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
        .unwrap();
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(1)]).unwrap();
    let applied = txn.commit().unwrap();
    assert!(
        db.wait_for_view_commit_ts("v", applied, Some(Duration::from_secs(10)))
            .unwrap()
    );

    let lost = commit_with_lost_cdc_frame(&db, table, 2);
    let empty = commit_frameless(&db, table);
    assert!(empty > lost);

    for target in [lost, empty] {
        let err = db
            .wait_for_view_commit_ts("v", target, Some(Duration::from_secs(10)))
            .expect_err("a barrier across a lost CDC frame must fail, not succeed or hang");
        assert!(err.to_string().contains("CDC log gap"), "{err}");
    }
    assert!(
        view.applied_commit_ts() < lost,
        "the view advanced across the lost commit {lost}: {}",
        view.applied_commit_ts()
    );
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 1);
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-002: a new async view's seed watermark is not commit activity, so registering it
/// after a lost CDC frame must not let an existing async view skip that frame. The new view
/// is seeded from MVCC and therefore does contain the lost commit's row.
#[test]
fn async_view_seed_watermark_does_not_let_another_view_cross_lost_cdc_frame() {
    let (dir, db, table) = view_test_db("f002_seed", true);
    let view = db
        .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
        .unwrap();
    let lost = commit_with_lost_cdc_frame(&db, table, 5);
    let seeded = db
        .create_materialized_view("v2", "SELECT n FROM t", ViewRefreshMode::Async)
        .unwrap();
    assert!(seeded.applied_commit_ts() >= lost);
    assert_eq!(snapshot_weight_total(&seeded.snapshot_output().unwrap()), 1);
    assert!(seeded.last_error().is_none());

    let err = db
        .wait_for_view_commit_ts("v", lost, Some(Duration::from_secs(10)))
        .expect_err("a barrier across a lost CDC frame must fail");
    assert!(err.to_string().contains("CDC log gap"), "{err}");
    assert!(view.applied_commit_ts() < lost);
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 0);
    drop((view, seeded));
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-003: on a log that has never recorded a frame, a frameless commit right after an async
/// view's seed followed by the first real frame must not expire the view's reader -- the
/// frameless commit is not lost history.
#[test]
fn async_view_survives_frameless_commit_before_first_cdc_frame() {
    let (dir, db, table) = view_test_db("f003", true);
    assert_eq!(db.cdc.min_available_commit_ts(), 0, "no frame recorded yet");
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
        started_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    let view = db
        .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
        .unwrap();
    let seed_ts = view.applied_commit_ts();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    let empty = commit_frameless(&db, table);
    assert_eq!(empty, seed_ts + 1);
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(9)]).unwrap();
    let first_frame = txn.commit().unwrap();
    assert!(
        db.cdc.min_available_commit_ts() <= empty,
        "the frameless commit {empty} was reported as unavailable history"
    );
    release_tx.send(()).unwrap();

    assert!(
        db.wait_for_view_commit_ts("v", first_frame, Some(Duration::from_secs(10)))
            .unwrap()
    );
    assert!(view.last_error().is_none(), "{:?}", view.last_error());
    assert_eq!(
        view.materialize_rows().unwrap(),
        vec![vec![Value::Int64(9)]]
    );
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Open a database whose CDC log retains only a few small segments, create async view `v`
/// over `t` with its worker parked before its first read, and commit until retention has
/// evicted history the worker still needs. Returns the release sender and the last commit.
fn async_view_behind_retention(
    label: &str,
) -> (
    PathBuf,
    Database,
    Arc<MaterializedView>,
    std::sync::mpsc::Sender<()>,
    u64,
) {
    let dir = std::env::temp_dir().join(format!("fdb_view_term_{label}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: true,
            ..Default::default()
        },
    )
    .unwrap();
    db.update_cdc_config(|cdc| {
        cdc.capture = crate::CdcCaptureMode::AllTables;
        cdc.segment_size_bytes = 512;
        cdc.max_retention_bytes = 2048;
    })
    .unwrap();
    let table = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
        started_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    }));
    let view = db
        .create_materialized_view("v", "SELECT n FROM t", ViewRefreshMode::Async)
        .unwrap();
    let seed_ts = view.applied_commit_ts();
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let mut last = seed_ts;
    for i in 0..2_000i64 {
        if db.cdc_stats().min_available_commit_ts > seed_ts + 1 {
            break;
        }
        let mut txn = db.begin_txn();
        for j in 0..16 {
            txn.insert(table, vec![Value::Int64(i * 16 + j)]).unwrap();
        }
        last = txn.commit().unwrap();
    }
    assert!(
        db.cdc_stats().min_available_commit_ts > seed_ts + 1,
        "retention never evicted the parked view's history"
    );
    (dir, db, view, release_tx, last)
}

/// F-024: a base CDC expiration that terminates the async worker reaches the barrier as the
/// typed `CdcSlotExpired`, not a stringified `SqlExec`.
#[test]
fn async_view_barrier_reports_typed_cdc_slot_expired() {
    let (dir, db, view, release_tx, last) = async_view_behind_retention("barrier");
    release_tx.send(()).unwrap();
    match db.wait_for_view_commit_ts("v", last, Some(Duration::from_secs(10))) {
        Err(Error::CdcSlotExpired { slot, .. }) => assert_eq!(slot, "view:v"),
        other => panic!("expected CdcSlotExpired, got {other:?}"),
    }
    // A barrier issued after the failure sees the same typed error, and `last_error` keeps
    // its human-readable form.
    assert!(matches!(
        view.wait_for_commit_ts(last, None),
        Err(Error::CdcSlotExpired { .. })
    ));
    assert!(
        view.last_error()
            .is_some_and(|e| e.contains("evicted") && e.contains("view:v")),
        "{:?}",
        view.last_error()
    );
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-024: a view CDC tail blocked with no timeout wakes with the worker's typed terminal
/// error instead of hanging until DROP.
#[test]
fn view_cdc_tail_without_timeout_wakes_with_worker_terminal_error() {
    let (dir, db, view, release_tx, _last) = async_view_behind_retention("tail");
    let mut reader = db.open_view_cdc_reader("v").unwrap();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let tail = std::thread::spawn(move || {
        let res = reader.next_batch_blocking(None);
        result_tx.send(res.map(|b| b.map(|b| b.commit_ts))).unwrap();
        reader
    });
    std::thread::sleep(Duration::from_millis(50));
    release_tx.send(()).unwrap();
    match result_rx.recv_timeout(Duration::from_secs(10)) {
        Ok(Err(Error::CdcSlotExpired { slot, .. })) => assert_eq!(slot, "view:v"),
        Ok(other) => panic!("expected CdcSlotExpired, got {other:?}"),
        Err(_) => panic!("view CDC tail stayed blocked after the async worker failed"),
    }
    let mut reader = tail.join().unwrap();
    // The terminal state is sticky for every later poll.
    assert!(matches!(
        reader.next_batch(),
        Err(Error::CdcSlotExpired { .. })
    ));
    drop(reader);
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-024: DROP's stop flag reaches an in-flight window partition replay, which aborts with
/// nothing published, so DROP does not wait for the whole replay and the worker exits
/// without recording an error.
#[test]
fn drop_view_cancels_in_flight_async_window_replay() {
    let (dir, db, table) = view_test_db("f024_drop", true);
    let view = db
        .create_materialized_view(
            "w",
            "SELECT n, ROW_NUMBER() OVER (ORDER BY n) AS rn FROM t",
            ViewRefreshMode::Async,
        )
        .unwrap();
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(1)]).unwrap();
    let first = txn.commit().unwrap();
    assert!(
        db.wait_for_view_commit_ts("w", first, Some(Duration::from_secs(10)))
            .unwrap()
    );
    let applied_before = view.applied_commit_ts();
    let steps_before = view.steps();
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 1);

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    view.set_test_window_replay_hook(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    }));
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(2)]).unwrap();
    txn.commit().unwrap();
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    std::thread::scope(|scope| {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let db = &db;
        scope.spawn(move || {
            let dropped = db.drop_view("w");
            done_tx.send(dropped).unwrap();
        });
        // `drop_view` marks the view dropped, then raises the stop flag and joins.
        let deadline = Instant::now() + Duration::from_secs(10);
        while !view.is_dropped() {
            assert!(Instant::now() < deadline, "drop_view never started");
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(100));
        release_tx.send(()).unwrap();
        assert!(
            done_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("drop_view did not complete")
                .unwrap()
        );
    });
    assert_eq!(view.applied_commit_ts(), applied_before);
    assert_eq!(view.steps(), steps_before);
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 1);
    assert!(view.last_error().is_none(), "{:?}", view.last_error());
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

fn stage3_test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn reset_stage3_alloc_probe(db: &Database) {
    db.test_stage3_view_allocs.store(0, AtomicOrdering::SeqCst);
    db.test_stage3_view_applies.store(0, AtomicOrdering::SeqCst);
}

fn stage3_alloc_probe(db: &Database) -> (u64, u64) {
    (
        db.test_stage3_view_allocs.load(AtomicOrdering::SeqCst),
        db.test_stage3_view_applies.load(AtomicOrdering::SeqCst),
    )
}

/// F-005: Tier-1 reservations that publish in the reverse of their reservation order must
/// still find enough pre-WAL capacity, and Stage-3 publication (including evicting a slow
/// view CDC subscriber) must not allocate at all.
#[test]
fn stage3_tier1_reordered_group_commits_publish_without_allocating() {
    let dir = stage3_test_dir("stage3_tier1_no_alloc");
    let config = DbConfig {
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, config).unwrap();
    let table = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    let view = db
        .create_materialized_view("lin", "SELECT n FROM t", ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(
        view.commit_mode(),
        crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
    );
    // One subscriber that the second publication evicts, and one that keeps up.
    view.set_cdc_buffer_limits(1, usize::MAX);
    let mut evicted_reader = db.open_view_cdc_reader("lin").unwrap();
    view.set_cdc_buffer_limits(16, usize::MAX);
    let mut live_reader = db.open_view_cdc_reader("lin").unwrap();

    // A reserves first (from an empty L0) and parks before Stage 1, so B and C reserve
    // later yet publish first.
    let mut a = db.begin_txn();
    a.insert(table, vec![Value::Int64(1)]).unwrap();
    let (parked_tx, parked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(move || {
        parked_tx.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    reset_stage3_alloc_probe(&db);
    let (ts_a, ts_b, ts_c) = std::thread::scope(|scope| {
        let a = scope.spawn(move || a.commit().unwrap());
        parked_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(view.in_flight_reservations(), 1);
        let mut b = db.begin_txn();
        b.insert(table, vec![Value::Int64(2)]).unwrap();
        let ts_b = b.commit().unwrap();
        let mut c = db.begin_txn();
        c.insert(table, vec![Value::Int64(3)]).unwrap();
        let ts_c = c.commit().unwrap();
        assert_eq!(view.steps(), 2, "B and C published while A was parked");
        release_tx.send(()).unwrap();
        (a.join().unwrap(), ts_b, ts_c)
    });
    assert!(ts_b < ts_c && ts_c < ts_a, "A must publish last");
    assert_eq!(
        stage3_alloc_probe(&db),
        (0, 3),
        "Stage-3 Tier-1 publication allocated"
    );

    assert_eq!(view.in_flight_reservations(), 0);
    assert_eq!(view.steps(), 3);
    assert_eq!(view.applied_commit_ts(), ts_a);
    assert_eq!(view.spine_stats().mem_runs, 3);
    let mut rows = view.materialize_rows().unwrap();
    rows.sort_by_key(|r| match r[0] {
        Value::Int64(n) => n,
        _ => unreachable!(),
    });
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)]
        ]
    );
    for ts in [ts_b, ts_c, ts_a] {
        assert_eq!(live_reader.next_batch().unwrap().unwrap().commit_ts, ts);
    }
    assert!(matches!(
        evicted_reader.next_batch(),
        Err(Error::CdcSlotExpired { .. })
    ));
    drop((evicted_reader, live_reader, view, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-005: Tier-2 exact publication of a stateful aggregate view, with one subscriber being
/// evicted, performs no allocation at Stage 3 (with and without group commit).
#[test]
fn stage3_tier2_exact_publish_and_cdc_eviction_do_not_allocate() {
    for enabled in [true, false] {
        let dir = stage3_test_dir(&format!("stage3_tier2_no_alloc_{enabled}"));
        let config = DbConfig {
            sync_on_commit: true,
            group_commit: GroupCommitConfig {
                enabled,
                ..Default::default()
            },
            ..Default::default()
        };
        let db = Database::open(&dir, config).unwrap();
        let table = db
            .create_table(
                "t",
                vec![ColumnDef::new("n", crate::DataType::Int64, false)],
            )
            .unwrap();
        let view = db
            .create_materialized_view(
                "agg",
                "SELECT n, COUNT(*) AS c FROM t GROUP BY n",
                ViewRefreshMode::Sync,
            )
            .unwrap();
        assert_ne!(
            view.commit_mode(),
            crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
        );
        view.set_cdc_buffer_limits(1, usize::MAX);
        let mut evicted_reader = db.open_view_cdc_reader("agg").unwrap();
        view.set_cdc_buffer_limits(16, usize::MAX);
        let mut live_reader = db.open_view_cdc_reader("agg").unwrap();

        reset_stage3_alloc_probe(&db);
        let mut tss = Vec::new();
        for n in [1, 1, 2] {
            let mut txn = db.begin_txn();
            txn.insert(table, vec![Value::Int64(n)]).unwrap();
            tss.push(txn.commit().unwrap());
        }
        assert_eq!(
            stage3_alloc_probe(&db),
            (0, 3),
            "Stage-3 Tier-2 publication allocated (group commit {enabled})"
        );
        assert_eq!(view.steps(), 3);
        let mut rows = view.materialize_rows().unwrap();
        rows.sort_by_key(|r| match r[0] {
            Value::Int64(n) => n,
            _ => unreachable!(),
        });
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::Int64(2)],
                vec![Value::Int64(2), Value::Int64(1)]
            ]
        );
        for ts in &tss {
            assert_eq!(live_reader.next_batch().unwrap().unwrap().commit_ts, *ts);
        }
        assert!(matches!(
            evicted_reader.next_batch(),
            Err(Error::CdcSlotExpired { .. })
        ));
        drop((evicted_reader, live_reader, view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// F-016: the Tier-1 weight proof is seeded from per-run weight bounds, not row counts. A
/// shared constant `UNION ALL` subgraph consolidates to one row of weight `i64::MAX`; a unit
/// insert of the same row on the base-table branch must be rejected before WAL instead of
/// being appended as an L0 run whose combined key weight overflows on read.
#[test]
fn optimistic_init_bound_counts_constant_weight_not_rows() {
    let dir = stage3_test_dir("f016_const_weight");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let t = db
        .create_table(
            "t",
            vec![ColumnDef::new("x", crate::DataType::Int64, false)],
        )
        .unwrap();
    // c_i weighs 2^i for row (1) and d_i = c_0 + .. + c_i weighs 2^(i+1) - 1, so d_62
    // consolidates to a single row of weight i64::MAX.
    let mut ctes = vec![
        "c0 AS (SELECT 1 AS x)".to_string(),
        "d0 AS (SELECT x FROM c0)".to_string(),
    ];
    for i in 1..=62 {
        let p = i - 1;
        ctes.push(format!(
            "c{i} AS (SELECT x FROM c{p} UNION ALL SELECT x FROM c{p})"
        ));
        ctes.push(format!(
            "d{i} AS (SELECT x FROM c{i} UNION ALL SELECT x FROM d{p})"
        ));
    }
    let sql = format!(
        "WITH {} SELECT x FROM d62 UNION ALL SELECT x FROM t",
        ctes.join(", ")
    );
    let view = db
        .create_materialized_view("hot", &sql, ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(
        view.commit_mode(),
        crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
    );
    let expect_initial = |view: &MaterializedView| {
        let snap = view.snapshot_output().unwrap();
        let cancelled = AtomicBool::new(false);
        let mut iter = snap.scan_all(&cancelled).unwrap();
        let mut total = 0i128;
        while let Some((eb, _)) = iter.next_batch().unwrap() {
            total += eb
                .weights_slice()
                .unwrap()
                .iter()
                .map(|&w| i128::from(w))
                .sum::<i128>();
        }
        assert_eq!(total, i128::from(i64::MAX));
    };
    expect_initial(&view);
    let steps = view.steps();

    let mut w = db.begin_txn();
    let row = w.insert(t, vec![Value::Int64(1)]).unwrap();
    assert!(w.commit().is_err(), "overflowing view delta must abort");
    assert!(db.begin_txn().get(t, row).unwrap().is_none());
    assert_eq!(view.steps(), steps);
    assert_eq!(view.in_flight_reservations(), 0);
    expect_initial(&view);

    // A row that does not collide with the constant still commits.
    let mut ok = db.begin_txn();
    ok.insert(t, vec![Value::Int64(2)]).unwrap();
    ok.commit().unwrap();
    assert_eq!(view.steps(), steps + 1);
    drop((view, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-016: a spilled exact delta must not pin an `OptimisticLinear` view on the exact path:
/// the weight bound is recomputed from the published runs after every publication.
#[test]
fn small_spilled_exact_delta_keeps_view_tier1_eligible() {
    let dir = stage3_test_dir("f016_spilled_exact");
    let mut config = DbConfig::default();
    config.exec.spine_mem_budget_bytes = 16 * 1024;
    let db = Database::open(&dir, config).unwrap();
    let t = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    let view = db
        .create_materialized_view("lin", "SELECT n FROM t", ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(
        view.commit_mode(),
        crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
    );

    // Larger than the spine budget: Tier-1 admission fails and the exact delta spills.
    let mut big = db.begin_txn();
    for n in 0..4000 {
        big.insert(t, vec![Value::Int64(n)]).unwrap();
    }
    big.commit().unwrap();
    let delta = view.last_delta().unwrap();
    assert!(
        delta
            .runs()
            .iter()
            .any(|r| matches!(r, crate::exec::spill::SpineRun::OnDisk(_))),
        "exact delta should have spilled"
    );

    for n in [10_000, 10_001] {
        let saw_tier1 = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&saw_tier1);
        let v = Arc::clone(&view);
        *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(move || {
            flag.store(v.in_flight_reservations() == 1, AtomicOrdering::SeqCst);
        }));
        let mut w = db.begin_txn();
        w.insert(t, vec![Value::Int64(n)]).unwrap();
        w.commit().unwrap();
        assert!(
            saw_tier1.load(AtomicOrdering::SeqCst),
            "small linear write after a spilled exact step must take Tier-1"
        );
    }
    assert_eq!(view.materialize_rows().unwrap().len(), 4002);
    drop((view, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// F-023: an exact-fallback commit parked inside WAL sync must not hold any per-view
/// reservation mutex. A concurrent optimistic writer of the same view sees the admission
/// marker, falls back, and publishes strictly after the parked commit.
#[test]
fn exact_fallback_releases_per_view_reservation_lock_during_wal_sync() {
    let dir = stage3_test_dir("exact_fallback_no_view_lock_in_sync");
    let config = DbConfig {
        sync_on_commit: true,
        group_commit: GroupCommitConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let db = Database::open(&dir, config).unwrap();
    let t = db
        .create_table(
            "t",
            vec![ColumnDef::new("n", crate::DataType::Int64, false)],
        )
        .unwrap();
    let u = db
        .create_table(
            "u",
            vec![ColumnDef::new("k", crate::DataType::Int64, false)],
        )
        .unwrap();
    let lin = db
        .create_materialized_view("lin", "SELECT n FROM t", ViewRefreshMode::Sync)
        .unwrap();
    let agg = db
        .create_materialized_view(
            "agg",
            "SELECT k, COUNT(*) AS c FROM u GROUP BY k",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    assert_eq!(
        lin.commit_mode(),
        crate::dbsp::circuit::CircuitCommitMode::OptimisticLinear
    );

    // W1 touches the stateful view too, so it takes the exact path for both views.
    let mut w1 = db.begin_txn();
    w1.insert(t, vec![Value::Int64(1)]).unwrap();
    w1.insert(u, vec![Value::Int64(7)]).unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let entered_tx = Mutex::new(entered_tx);
    *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(move || {
        entered_tx.lock().unwrap().send(()).unwrap();
        release_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        Ok(())
    }));
    std::thread::scope(|scope| {
        let w1 = scope.spawn(move || w1.commit().unwrap());
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Inside the WAL sync: both prepared views are admitted, yet unlocked.
        for view in [&lin, &agg] {
            assert!(view.exact_in_progress());
            assert!(
                view.try_lock_reservations_for_test(),
                "per-view reservation mutex held across WAL sync"
            );
        }
        assert_eq!(lin.steps(), 0);

        // W2 is an optimistic candidate for `lin` only; the marker forces it onto the
        // exact path, where it waits on the view's fallback lock behind W1.
        let w2 = scope.spawn(|| {
            let mut w2 = db.begin_txn();
            w2.insert(t, vec![Value::Int64(2)]).unwrap();
            w2.commit().unwrap()
        });
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !w2.is_finished(),
            "W2 must serialize behind the parked exact commit"
        );
        assert_eq!(lin.in_flight_reservations(), 0);
        assert!(lin.try_lock_reservations_for_test());

        release_tx.send(()).unwrap();
        let ts1 = w1.join().unwrap();
        let ts2 = w2.join().unwrap();
        assert!(ts1 < ts2);
        assert_eq!(lin.applied_commit_ts(), ts2);
        assert_eq!(agg.applied_commit_ts(), ts1);
    });
    for view in [&lin, &agg] {
        assert!(!view.exact_in_progress());
    }
    assert_eq!(lin.steps(), 2);
    assert_eq!(lin.materialize_rows().unwrap().len(), 2);
    assert_eq!(
        agg.materialize_rows().unwrap(),
        vec![vec![Value::Int64(7), Value::Int64(1)]]
    );

    // A WAL failure aborts the exact step and must clear the admission marker.
    *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| {
        Err(std::io::Error::other("injected sync failure"))
    }));
    let mut failed = db.begin_txn();
    failed.insert(u, vec![Value::Int64(8)]).unwrap();
    assert!(failed.commit().is_err());
    assert!(!agg.exact_in_progress());
    drop((lin, agg, db));
    std::fs::remove_dir_all(dir).unwrap();
}

/// A1.1 / F-001 + F-002: separately deny first-frame, lookahead, and concat admission under
/// tight competing memory pressure, verify subscriber enrollment stays unblocked while waiting,
/// release pressure, send another commit, and compare final rows/watermarks with single-commit
/// replay. Also verify prompt cancellation during a pressure wait and typed permanent-oversize
/// reporting without advancing past the oversized commit.
#[test]
fn async_view_recovers_from_first_frame_lookahead_and_concat_pressure() {
    // Worker publication wakes waiters just before the CDC pin is advanced.
    // Observe both sides, allowing that short interval but never a skipped commit.
    let check_progress = |db: &Database, v: &MaterializedView, ts: u64| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while db.cdc.test_view_watermark(v.view_id()) != Some(ts) && Instant::now() < deadline {
            std::thread::yield_now();
        }
        assert_eq!(db.cdc.test_view_watermark(v.view_id()), Some(ts));
        assert_eq!(v.applied_commit_ts(), ts);
    };
    // --- Case 1: Deny first-frame admission, verify enrollment is unblocked, release, send 3rd commit ---
    {
        let dir = stage3_test_dir("a11_async_first_frame");
        let mut cfg = DbConfig::default();
        cfg.exec.memory_limit_bytes = 768 * 1024;
        cfg.exec.spine_mem_budget_bytes = 128 * 1024;
        let db = Database::open(&dir, cfg).unwrap();
        let t = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", crate::DataType::Int64, false),
                    ColumnDef::new("payload", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();

        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let (release_start_tx, release_start_rx) = std::sync::mpsc::channel::<()>();
        *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
            start_tx.send(()).unwrap();
            release_start_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }));
        let view = db
            .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
            .unwrap();
        let seed_ts = view.applied_commit_ts();
        start_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Commit two ~24 KiB deltas while the worker is parked.
        let big = "a".repeat(24 * 1024);
        let mut tx1 = db.begin_txn();
        tx1.insert(t, vec![Value::Int64(1), Value::VarChar(big.clone())])
            .unwrap();
        let ts1 = tx1.commit().unwrap();
        let mut tx2 = db.begin_txn();
        tx2.insert(t, vec![Value::Int64(2), Value::VarChar(big.clone())])
            .unwrap();
        let ts2 = tx2.commit().unwrap();

        // Fill almost the entire MemoryManager so even first-frame decode is denied.
        let mut blocker = db.memory_manager().reserve("olap_blocker", None);
        let fill = db.memory_manager().available_bytes().saturating_sub(2048);
        blocker.try_grow(fill).unwrap();
        let pressure = view.observe_pressure();
        release_start_tx.send(()).unwrap();

        let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(phase, "first");
        check_progress(&db, &view, seed_ts);
        assert!(view.snapshot_output().unwrap().is_physically_empty());
        assert_eq!(view.applied_commit_ts(), seed_ts);
        assert!(
            view.last_error().is_none(),
            "temporary first-frame pressure must not terminate async view: {:?}",
            view.last_error()
        );

        // Release a small sliver for subscriber enrollment while first-frame is still blocked,
        // proving CoalesceGuard is NOT held during the pressure wait.
        let sub_headroom = 16 * 1024;
        view.set_cdc_buffer_limits(16, 64 * 1024 * 1024);
        blocker.shrink(sub_headroom);
        let mut sub = db.open_view_cdc_reader("v").unwrap();
        assert_eq!(sub.position(), seed_ts);
        view.set_cdc_buffer_limits(1, 64 * 1024 * 1024);
        let mut slow = db.open_view_cdc_reader("v").unwrap();
        check_progress(&db, &view, seed_ts);

        // Release between the capacity and owner checks.
        drop(blocker);
        resume.send(()).unwrap();
        let mut tx3 = db.begin_txn();
        tx3.insert(t, vec![Value::Int64(3), Value::VarChar(big.clone())])
            .unwrap();
        let ts3 = tx3.commit().unwrap();

        assert!(
            db.wait_for_view_commit_ts("v", ts3, Some(Duration::from_secs(3)))
                .unwrap(),
            "timed out waiting for ts3={ts3}: applied={}, err={:?}, used={}, olap={}, cdc={}, spine={}",
            view.applied_commit_ts(),
            view.last_error(),
            db.memory_manager().used_bytes(),
            db.memory_manager().olap_used_bytes(),
            db.memory_manager().view_cdc_used_bytes(),
            db.memory_manager().spine_used_bytes(),
        );
        assert!(view.last_error().is_none(), "{:?}", view.last_error());
        assert_eq!(view.applied_commit_ts(), ts3);

        // Because the subscriber enrolled during the wait, retry saw the subscriber and
        // delivered every commit individually in strict order (no coalescing across commits).
        let mut seen_ts = Vec::new();
        while seen_ts.len() < 3 {
            let ev = sub
                .next_batch_blocking(Some(Duration::from_secs(5)))
                .unwrap()
                .expect("expected per-commit view CDC event");
            seen_ts.push(ev.commit_ts);
        }
        assert_eq!(seen_ts, vec![ts1, ts2, ts3]);
        check_progress(&db, &view, ts3);
        assert!(matches!(
            slow.next_batch(),
            Err(Error::CdcSlotExpired { .. })
        ));
        drop(slow);

        let mut rows = view.materialize_rows().unwrap();
        rows.sort_by_key(|r| match r[0] {
            Value::Int64(id) => id,
            _ => unreachable!(),
        });
        assert_eq!(
            rows,
            vec![
                vec![Value::Int64(1), Value::VarChar(big.clone())],
                vec![Value::Int64(2), Value::VarChar(big.clone())],
                vec![Value::Int64(3), Value::VarChar(big)],
            ]
        );
        assert!(db.memory_manager().view_cdc_used_bytes() > 0);
        drop(sub);
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
        drop((view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    // --- Case 2: Deny lookahead admission, verify 1st applies, no uncharged pending frame, then replay ---
    {
        let dir = stage3_test_dir("a11_async_lookahead");
        let mut cfg = DbConfig::default();
        cfg.exec.memory_limit_bytes = 1024 * 1024;
        cfg.exec.spine_mem_budget_bytes = 256 * 1024;
        let db = Database::open(&dir, cfg).unwrap();
        let t = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", crate::DataType::Int64, false),
                    ColumnDef::new("payload", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();

        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let (release_start_tx, release_start_rx) = std::sync::mpsc::channel::<()>();
        *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
            start_tx.send(()).unwrap();
            release_start_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }));
        let view = db
            .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
            .unwrap();
        start_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Commit 1 is small (~4 KiB), Commit 2 is ~80 KiB.
        let mut tx1 = db.begin_txn();
        tx1.insert(
            t,
            vec![Value::Int64(10), Value::VarChar("s".repeat(4 * 1024))],
        )
        .unwrap();
        let ts1 = tx1.commit().unwrap();
        let mut tx2 = db.begin_txn();
        tx2.insert(
            t,
            vec![Value::Int64(20), Value::VarChar("L".repeat(80 * 1024))],
        )
        .unwrap();
        let ts2 = tx2.commit().unwrap();

        // Gate before lookahead so commit 1 is admitted, then deny commit 2's lookahead read.
        let (before_la_tx, before_la_rx) = std::sync::mpsc::channel();
        let (resume_la_tx, resume_la_rx) = std::sync::mpsc::channel::<()>();
        view.set_test_async_before_lookahead_hook(Box::new(move || {
            before_la_tx.send(()).unwrap();
            resume_la_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        let (after_la_tx, after_la_rx) = std::sync::mpsc::channel();
        let (resume_after_tx, resume_after_rx) = std::sync::mpsc::channel::<()>();
        view.set_test_async_after_lookahead_hook(Box::new(move || {
            after_la_tx.send(()).unwrap();
            resume_after_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }));

        release_start_tx.send(()).unwrap();
        before_la_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Commit 1 is admitted right now; leave ~70 KiB free (enough for commit 1's 4 KiB
        // step, strictly below commit 2's 80 KiB lookahead decode).
        let mut blocker = db.memory_manager().reserve("la_blocker", None);
        let hold = db
            .memory_manager()
            .available_bytes()
            .saturating_sub(70 * 1024);
        blocker.try_grow(hold).unwrap();
        resume_la_tx.send(()).unwrap();

        after_la_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        // Commit 2 was refused before decoding — view_cdc_used_bytes must hold only commit 1!
        assert!(
            db.memory_manager().view_cdc_used_bytes() < 32 * 1024,
            "refused lookahead must not keep uncharged/oversized bytes: {}",
            db.memory_manager().view_cdc_used_bytes()
        );
        resume_after_tx.send(()).unwrap();

        // Commit 1 applies cleanly despite lookahead refusal.
        assert!(
            db.wait_for_view_commit_ts("v", ts1, Some(Duration::from_secs(10)))
                .unwrap()
        );
        check_progress(&db, &view, ts1);
        // Change the schema while frame 2 is still unadmitted. Replay
        // must project both widths onto the original view schema.
        db.alter_table_add_column(t, ColumnDef::new("extra", crate::DataType::Int64, true))
            .unwrap();
        check_progress(&db, &view, ts1);
        // Release blocker, send commit 3, and verify all 3 commits apply in order.
        drop(blocker);
        let mut tx3 = db.begin_txn();
        tx3.insert(
            t,
            vec![
                Value::Int64(30),
                Value::VarChar("m".repeat(4 * 1024)),
                Value::Int64(99),
            ],
        )
        .unwrap();
        let ts3 = tx3.commit().unwrap();
        assert!(ts2 < ts3);
        assert!(
            db.wait_for_view_commit_ts("v", ts3, Some(Duration::from_secs(3)))
                .unwrap(),
            "timed out waiting for ts3={ts3}: applied={}, err={:?}, used={}, olap={}, cdc={}, spine={}",
            view.applied_commit_ts(),
            view.last_error(),
            db.memory_manager().used_bytes(),
            db.memory_manager().olap_used_bytes(),
            db.memory_manager().view_cdc_used_bytes(),
            db.memory_manager().spine_used_bytes(),
        );
        assert!(view.last_error().is_none(), "{:?}", view.last_error());
        let mut ids: Vec<i64> = view
            .materialize_rows()
            .unwrap()
            .into_iter()
            .map(|r| match r[0] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![10, 20, 30]);
        check_progress(&db, &view, ts3);
        drop((view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    // --- Case 3: Deny concat admission (F-001), verify fallback to smaller group without failing ---
    {
        let dir = stage3_test_dir("a11_async_concat_fallback");
        let mut cfg = DbConfig::default();
        cfg.exec.memory_limit_bytes = 512 * 1024;
        cfg.exec.spine_mem_budget_bytes = 128 * 1024;
        let db = Database::open(&dir, cfg).unwrap();
        let t = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", crate::DataType::Int64, false),
                    ColumnDef::new("payload", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();

        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let (release_start_tx, release_start_rx) = std::sync::mpsc::channel::<()>();
        *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
            start_tx.send(()).unwrap();
            release_start_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }));
        let view = db
            .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
            .unwrap();
        start_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Commit two ~20 KiB batches that coalesce into one burst before concat.
        let payload = "c".repeat(20 * 1024);
        let mut tx1 = db.begin_txn();
        tx1.insert(t, vec![Value::Int64(1), Value::VarChar(payload.clone())])
            .unwrap();
        let ts1 = tx1.commit().unwrap();
        let mut tx2 = db.begin_txn();
        tx2.insert(t, vec![Value::Int64(2), Value::VarChar(payload.clone())])
            .unwrap();
        let _ts2 = tx2.commit().unwrap();

        let (concat_tx, concat_rx) = std::sync::mpsc::channel();
        let (resume_concat_tx, resume_concat_rx) = std::sync::mpsc::channel::<()>();
        view.set_test_async_before_concat_hook(Box::new(move || {
            concat_tx.send(()).unwrap();
            resume_concat_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }));
        let step_counts = Arc::new(Mutex::new(Vec::new()));
        let sc = Arc::clone(&step_counts);
        view.set_test_async_step_hook(Box::new(move |count| {
            sc.lock().unwrap().push(count);
        }));

        release_start_tx.send(()).unwrap();
        // Worker has admitted BOTH commits and is about to reserve concat workspace.
        concat_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        // Steal almost all remaining memory so `async_view_concat` is refused.
        let mut blocker = db.memory_manager().reserve("concat_blocker", None);
        let steal = db.memory_manager().available_bytes().saturating_sub(1024);
        blocker.try_grow(steal).unwrap();
        let pressure = view.observe_pressure();
        let seed = view.applied_commit_ts();
        resume_concat_tx.send(()).unwrap();

        let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(phase, "concat");
        check_progress(&db, &view, seed);
        resume.send(()).unwrap();
        assert!(
            view.last_error().is_none(),
            "F-001: concat refusal must never terminate async refresh: {:?}",
            view.last_error()
        );

        // Release pressure and send commit 3.
        drop(blocker);
        let mut tx3 = db.begin_txn();
        tx3.insert(t, vec![Value::Int64(3), Value::VarChar(payload.clone())])
            .unwrap();
        let ts3 = tx3.commit().unwrap();

        assert!(
            db.wait_for_view_commit_ts("v", ts3, Some(Duration::from_secs(3)))
                .unwrap(),
            "timed out waiting for ts3={ts3}: applied={}, err={:?}, used={}, olap={}, cdc={}, spine={}",
            view.applied_commit_ts(),
            view.last_error(),
            db.memory_manager().used_bytes(),
            db.memory_manager().olap_used_bytes(),
            db.memory_manager().view_cdc_used_bytes(),
            db.memory_manager().spine_used_bytes(),
        );
        assert!(view.last_error().is_none(), "{:?}", view.last_error());
        assert_eq!(view.applied_commit_ts(), ts3);
        assert!(ts1 < ts3);
        // The first step fell back to 1 commit (no concat!).
        assert_eq!(*step_counts.lock().unwrap(), vec![1]);
        let mut ids: Vec<i64> = view
            .materialize_rows()
            .unwrap()
            .into_iter()
            .map(|r| match r[0] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3]);
        check_progress(&db, &view, ts3);
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
        drop((view, db));
        std::fs::remove_dir_all(dir).unwrap();
    }

    // --- Case 4: Prompt cancellation while waiting on pressure & permanent oversize detection ---
    {
        let dir = stage3_test_dir("a11_async_cancel_and_oversize");
        let mut cfg = DbConfig::default();
        cfg.exec.memory_limit_bytes = 96 * 1024;
        cfg.exec.spine_mem_budget_bytes = 32 * 1024;
        let db = Database::open(&dir, cfg).unwrap();
        let t = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", crate::DataType::Int64, false),
                    ColumnDef::new("payload", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();

        // 4a: Prompt cancellation while parked on temporary pressure.
        let view_cancel = db
            .create_materialized_view(
                "v_cancel",
                "SELECT id, payload FROM t",
                ViewRefreshMode::Async,
            )
            .unwrap();
        let mut blocker = db.memory_manager().reserve("cancel_blocker", None);
        let fill = db.memory_manager().available_bytes().saturating_sub(512);
        blocker.try_grow(fill).unwrap();
        let mut tx1 = db.begin_txn();
        tx1.insert(
            t,
            vec![Value::Int64(1), Value::VarChar("z".repeat(8 * 1024))],
        )
        .unwrap();
        let pressure = view_cancel.observe_pressure();
        let _ts1 = tx1.commit().unwrap();
        let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(phase, "first");
        resume.send(()).unwrap();
        let t0 = Instant::now();
        assert!(db.drop_view("v_cancel").unwrap());
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "drop_view during pressure wait took {:?}",
            t0.elapsed()
        );
        drop((view_cancel, blocker));

        // 4b: Permanently oversized single frame (> 96 KiB limit) reports typed
        // MemoryLimitExceeded and does NOT advance applied_commit_ts or watermark.
        let view_over = db
            .create_materialized_view(
                "v_over",
                "SELECT id, payload FROM t",
                ViewRefreshMode::Async,
            )
            .unwrap();
        let seed_ts = view_over.applied_commit_ts();
        let mut tx_big = db.begin_txn();
        tx_big
            .insert(
                t,
                vec![Value::Int64(99), Value::VarChar("X".repeat(120 * 1024))],
            )
            .unwrap();
        let big_ts = tx_big.commit().unwrap();
        match db.wait_for_view_commit_ts("v_over", big_ts, Some(Duration::from_secs(5))) {
            Err(Error::MemoryLimitExceeded { .. }) => {}
            other => {
                panic!("expected typed MemoryLimitExceeded for oversized frame, got {other:?}")
            }
        }
        check_progress(&db, &view_over, seed_ts);
        assert_eq!(
            view_over.applied_commit_ts(),
            seed_ts,
            "applied_commit_ts must not advance past a permanently oversized frame"
        );
        drop((view_over, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// A1.1 / F-017: both first-event eviction (empty ring with allocated capacity) and full-ring
/// eviction must retire the queue storage and its `ViewCdc` reservation together outside the
/// hub lock as soon as the expired reader polls, even while the reader stays open.
#[test]
fn view_cdc_subscriber_eviction_retires_storage_and_reservation_together() {
    let dir = stage3_test_dir("a11_f017_eviction");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let t = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("id", crate::DataType::Int64, false),
                ColumnDef::new("s", crate::DataType::VarChar, false),
            ],
        )
        .unwrap();
    let view = db
        .create_materialized_view("v", "SELECT id, s FROM t", ViewRefreshMode::Sync)
        .unwrap();

    // 1. First-event eviction: max_bytes = 1 guarantees the very first event evicts while
    //    sub.queue.len() == 0 (but sub.queue.capacity() >= 64!).
    view.set_cdc_buffer_limits(64, 1);
    let mut first_evicted = db.open_view_cdc_reader("v").unwrap();
    let ring1_bytes = db.memory_manager().view_cdc_used_bytes();
    assert!(
        ring1_bytes > 0,
        "subscriber ring must reserve ViewCdc bytes"
    );

    // 2. Full-ring eviction: max_batches = 2, large max_bytes.
    view.set_cdc_buffer_limits(2, 64 * 1024 * 1024);
    let mut full_evicted = db.open_view_cdc_reader("v").unwrap();
    let both_rings = db.memory_manager().view_cdc_used_bytes();
    assert!(both_rings > ring1_bytes);
    let ring2_bytes = both_rings - ring1_bytes;

    // Commit 3 events: commit 1 evicts `first_evicted` (len == 0); commits 1..2 fill
    // `full_evicted` and commit 3 evicts it (len == 2).
    for i in 0..3i64 {
        let mut txn = db.begin_txn();
        txn.insert(
            t,
            vec![Value::Int64(i), Value::VarChar("payload".repeat(32))],
        )
        .unwrap();
        txn.commit().unwrap();
    }

    // Poll `first_evicted` while keeping it open: must return CdcSlotExpired AND release
    // its entire empty-but-allocated ring reservation immediately!
    match first_evicted.next_batch() {
        Err(Error::CdcSlotExpired { .. }) => {}
        other => panic!("expected CdcSlotExpired for first-event eviction, got {other:?}"),
    }
    assert_eq!(
        db.memory_manager().view_cdc_used_bytes(),
        ring2_bytes,
        "F-017: first-event eviction must release its empty allocated ring charge while reader remains open"
    );

    // Poll `full_evicted` while keeping it open: must return CdcSlotExpired AND release its
    // ring reservation outside the lock.
    match full_evicted.next_batch() {
        Err(Error::CdcSlotExpired { .. }) => {}
        other => panic!("expected CdcSlotExpired for full-ring eviction, got {other:?}"),
    }
    assert_eq!(
        db.memory_manager().view_cdc_used_bytes(),
        0,
        "F-017: full-ring eviction must release its ring charge while reader remains open"
    );

    drop((first_evicted, full_evicted, view, db));
    std::fs::remove_dir_all(dir).unwrap();
}

// ------------------------------------------------------------------------------------
// A4: off-gate seeding, per-view locking, flush coordination, cancellation, CDC floors.
// ------------------------------------------------------------------------------------

fn a4_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_a4_{label}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Two tables `a(k, v)` and `b(k, w)` with a few rows each.
fn a4_db(label: &str) -> (PathBuf, Arc<Database>, TableId, TableId) {
    let dir = a4_dir(label);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let a = db
        .create_table(
            "a",
            vec![
                ColumnDef::new("k", crate::DataType::Int64, false),
                ColumnDef::new("v", crate::DataType::Int64, false),
            ],
        )
        .unwrap();
    let b = db
        .create_table(
            "b",
            vec![
                ColumnDef::new("k", crate::DataType::Int64, false),
                ColumnDef::new("w", crate::DataType::Int64, false),
            ],
        )
        .unwrap();
    let mut txn = db.begin_txn();
    for i in 0..40i64 {
        txn.insert(a, vec![Value::Int64(i % 4), Value::Int64(i)])
            .unwrap();
    }
    for k in 0..4i64 {
        txn.insert(b, vec![Value::Int64(k), Value::Int64(k * 100)])
            .unwrap();
    }
    txn.commit().unwrap();
    (dir, db, a, b)
}

fn a4_cleanup(dir: PathBuf, db: Arc<Database>) {
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn exhausted_limit_seed_restarts_from_the_new_snapshot() {
    let (dir, db, a, _) = a4_db("limit_reseed");
    let mut txn = db.begin_txn();
    let ids = (0..3000)
        .map(|i| {
            txn.insert(a, vec![Value::Int64(0), Value::Int64(-1 - i)])
                .unwrap()
        })
        .collect::<Vec<_>>();
    txn.commit().unwrap();
    let writer = db.clone();
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        let mut txn = writer.begin_txn();
        for id in ids {
            assert!(txn.delete(a, id).unwrap())
        }
        txn.commit().unwrap();
    }));
    let view = db
        .create_materialized_view(
            "v",
            "SELECT v FROM a ORDER BY v LIMIT 20",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 20);
    assert_eq!(db.stats().view_seeds.replay_refills, 1);
    assert_eq!(db.stats().view_seeds.fresh_snapshots, 1);
    drop(view);
    a4_cleanup(dir, db);
}

fn assert_commit_lands_while_view_seeds(mode: ViewRefreshMode) {
    let (dir, db, a, _) = a4_db(&format!("seed_unlocked_{mode:?}"));
    let landed = Arc::new(Mutex::new(None::<u64>));
    {
        let db2 = Arc::clone(&db);
        let landed = Arc::clone(&landed);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let mut txn = db2.begin_txn();
                txn.insert(a, vec![Value::Int64(9), Value::Int64(1000)])
                    .unwrap();
                tx.send(txn.commit().unwrap()).unwrap();
            });
            // With the gate held across seeding this commit could not finish.
            let ts = rx
                .recv_timeout(Duration::from_secs(10))
                .expect("a commit blocked behind view seeding");
            *landed.lock().unwrap() = Some(ts);
        }));
    }
    let view = db
        .create_materialized_view("v", "SELECT k, v FROM a", mode)
        .unwrap();
    let ts = landed.lock().unwrap().expect("the seed hook did not run");
    assert!(
        db.wait_for_view_commit_ts("v", ts, Some(Duration::from_secs(10)))
            .unwrap()
    );
    // The commit that landed mid-seed is in the view exactly once.
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 41);
    assert!(!db.txn_mgr.has_active_txns(), "the seeding snapshot leaked");
    if mode == ViewRefreshMode::Sync {
        assert_eq!(
            db.cdc.test_view_watermark(view.view_id()),
            None,
            "the temporary seeding watermark leaked"
        );
    }
    drop(view);
    a4_cleanup(dir, db);
}

#[test]
fn chained_sync_seed_merges_mixed_commit_once_and_recovers_from_eviction() {
    for evict in [false, true] {
        let (dir, db, a, b) = a4_db(&format!("seed_chain_{evict}"));
        let upstream = db
            .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        if evict {
            upstream.set_cdc_buffer_limits(1, 1);
        }
        let writer = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let mut txn = writer.begin_txn();
            txn.insert(a, vec![Value::Int64(8), Value::Int64(81)])
                .unwrap();
            txn.insert(b, vec![Value::Int64(8), Value::Int64(82)])
                .unwrap();
            txn.commit().unwrap();
            // No upstream publication for this base-only commit.
            let mut txn = writer.begin_txn();
            txn.insert(b, vec![Value::Int64(8), Value::Int64(83)])
                .unwrap();
            txn.commit().unwrap();
        }));
        let joined = db
            .create_materialized_view(
                "j",
                "SELECT u.v, b.w FROM u JOIN b ON u.k = b.k",
                ViewRefreshMode::Sync,
            )
            .unwrap();
        assert_eq!(
            snapshot_weight_total(&joined.snapshot_output().unwrap()),
            42
        );
        assert_eq!(joined.applied_commit_ts(), db.latest_commit_ts());
        let stats = db.stats().view_seeds;
        assert_eq!(stats.fresh_snapshots, u64::from(evict));
        assert_eq!(
            stats.gated_enrollment_failures + stats.gated_history_gaps + stats.gated_long_tails,
            0
        );
        assert!(stats.max_commit_lag >= 2);
        if !evict {
            assert!(stats.replay_bytes > 0);
            assert_eq!(stats.replay_frames, 2);
        }
        assert!(!db.txn_mgr.has_active_txns());
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
        drop((joined, upstream));
        a4_cleanup(dir, db);
    }
}

#[test]
fn ddl_waits_for_internal_seed_without_holding_commit_gates() {
    for op in 0..2 {
        let (dir, db, a, b) = a4_db(&format!("seed_ddl_{op}"));
        db.create_index("idx", b, vec![0], false).unwrap();
        let (start, ready) = std::sync::mpsc::channel();
        let (release, resume) = std::sync::mpsc::channel();
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            start.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        std::thread::scope(|scope| {
            let seed = scope.spawn(|| {
                db.create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
            });
            ready.recv_timeout(Duration::from_secs(10)).unwrap();
            let ddl = scope.spawn(|| match op {
                0 => db.drop_index("idx"),
                _ => db.drop_table("b"),
            });
            let (guard, _) = db
                .seed_changed
                .wait_timeout_while(
                    db.seed_admission.lock().unwrap(),
                    Duration::from_secs(5),
                    |a| a.waiting_ddl == 0,
                )
                .unwrap();
            assert_eq!(guard.waiting_ddl, 1);
            drop(guard);
            let mut txn = db.begin_txn();
            txn.insert(a, vec![Value::Int64(8), Value::Int64(9)])
                .unwrap();
            txn.commit().unwrap();
            release.send(()).unwrap();
            ddl.join().unwrap().unwrap();
            let view = seed.join().unwrap().unwrap();
            assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 41);
        });
        assert!(!db.txn_mgr.has_active_txns());
        a4_cleanup(dir, db);
    }
}

#[test]
fn sync_seed_retries_first_frame_lookahead_concat_and_prepare_once() {
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
    let run = |inject: Option<usize>| {
        let (dir, db, a, _) = a4_db("seed_admission");
        let writer = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            for i in 1..=3 {
                let mut txn = writer.begin_txn();
                txn.insert(a, vec![Value::Int64(8), Value::Int64(i)])
                    .unwrap();
                txn.commit().unwrap();
            }
        }));
        let create =
            || db.create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync);
        let (v, labels) = match inject {
            None => record_admission_labels(create),
            Some(n) => {
                let (result, label) = refuse_nth_admission(n, create);
                (result, vec![label.unwrap()])
            }
        };
        let view = v.unwrap();
        assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 43);
        assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
        assert_eq!(db.stats().view_seeds.replay_frames, 3);
        assert!(db.seed_admission.lock().unwrap().pins.is_empty());
        assert!(!db.txn_mgr.has_active_txns());
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0);
        assert_eq!(db.cdc.test_view_watermark(view.view_id()), None);
        drop(view);
        a4_cleanup(dir, db);
        labels
    };
    let labels = run(None);
    let first = labels
        .iter()
        .position(|&l| l == "async_view_cdc_decode")
        .unwrap();
    let metadata = labels.iter().position(|&l| l == "seed_metadata").unwrap();
    let lookahead = metadata + 1;
    assert_eq!(labels[lookahead], "async_view_cdc_decode");
    let concat = labels.iter().position(|&l| l == "seed_concat").unwrap();
    for n in [first, metadata, lookahead, concat, concat + 1] {
        assert_eq!(run(Some(n)), [labels[n]]);
    }
}

/// Refuse every admission a chained seed makes, one per run: tables, an upstream view, a
/// mixed commit, an empty commit and a base-only commit. Each run registers the exact view
/// or fails with `MemoryLimitExceeded`, and never leaks a pin, charge or registration.
#[test]
fn every_refused_seed_admission_is_exact_or_clean() {
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
    let (dir, db, a, b) = a4_db("seed_sweep");
    let upstream = db
        .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let upstream_rows = snapshot_weight_total(&upstream.snapshot_output().unwrap());
    let sql = "SELECT u.v, b.w FROM u JOIN b ON u.k = b.k";
    let baseline = db.memory_manager().used_bytes();
    // Each attempt commits a matching pair under its own key, so `expected` grows by one.
    let attempt = |round: i64, inject: Option<usize>| {
        let writer = Arc::clone(&db);
        // Injection is per thread, so commits on another one leave only the seed to refuse.
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let commits = move || {
                let key = Value::Int64(100 + round);
                let mut txn = writer.begin_txn();
                txn.insert(a, vec![key.clone(), Value::Int64(1)]).unwrap();
                txn.insert(b, vec![key, Value::Int64(1)]).unwrap();
                txn.commit().unwrap();
                writer.begin_txn().commit().unwrap();
                // Two base-only commits coalesce into one burst.
                for value in 1..=2 {
                    let mut txn = writer.begin_txn();
                    txn.insert(b, vec![Value::Int64(-1 - round), Value::Int64(value)])
                        .unwrap();
                    txn.commit().unwrap();
                }
            };
            std::thread::spawn(commits).join().unwrap();
        }));
        let create = || db.create_materialized_view("j", sql, ViewRefreshMode::Sync);
        let (result, labels) = match inject {
            None => record_admission_labels(create),
            Some(n) => {
                let (result, label) = refuse_nth_admission(n, create);
                (result, label.into_iter().collect())
            }
        };
        // A refusal in phase A returns before the hook runs.
        let ran = db.test_view_seed_hook.lock().unwrap().take().is_none();
        assert!(db.seed_admission.lock().unwrap().pins.is_empty());
        assert!(!db.txn_mgr.has_active_txns());
        (result, labels, ran)
    };
    let mut expected = 40;
    let (view, labels, _) = attempt(0, None);
    expected += 1;
    assert_eq!(
        snapshot_weight_total(&view.unwrap().snapshot_output().unwrap()),
        expected
    );
    assert!(db.drop_view("j").unwrap());
    for needed in ["async_view_cdc_decode", "seed_metadata", "seed_concat"] {
        assert!(labels.contains(&needed), "{needed} missing in {labels:?}");
    }
    let mut refused = 0;
    for n in 0..labels.len() {
        let (result, fired, ran) = attempt(n as i64 + 1, Some(n));
        expected += i64::from(ran);
        match result {
            Ok(view) => {
                assert_eq!(
                    snapshot_weight_total(&view.snapshot_output().unwrap()),
                    expected,
                    "admission {n} {fired:?}"
                );
                assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
                drop(view);
                assert!(db.drop_view("j").unwrap());
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                refused += 1;
                assert!(db.views.get_view("j").is_none());
            }
            Err(error) => panic!("admission {n} {fired:?}: {error}"),
        }
        assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0, "{fired:?}");
    }
    eprintln!("seed admissions={} refused={refused}", labels.len());
    assert!(refused < labels.len());
    // Every hook committed exactly one row to the upstream's table.
    assert_eq!(
        snapshot_weight_total(&upstream.snapshot_output().unwrap()),
        upstream_rows + (expected - 40)
    );
    // Only the upstream state, which grew with the commits, remains charged.
    assert!(db.memory_manager().used_bytes() >= baseline);
    assert!(db.drop_view("u").unwrap());
    drop(upstream);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    a4_cleanup(dir, db);
}

/// Nothing a seed pinned or charged may outlive it, whatever its outcome.
fn assert_seed_released(db: &Database, context: &str) {
    assert!(
        db.seed_admission.lock().unwrap().pins.is_empty(),
        "{context}"
    );
    assert!(!db.txn_mgr.has_active_txns(), "{context}");
    assert_eq!(db.memory_manager().view_cdc_used_bytes(), 0, "{context}");
}

fn commit_pair(db: &Database, table: TableId, k: i64, v: i64) {
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(k), Value::Int64(v)])
        .unwrap();
    txn.commit().unwrap();
}

/// A writer that commits before every registration attempt leaves a short tail each time.
/// It is replayed under the gate from one snapshot, not chased or rescanned.
#[test]
fn steady_writers_get_a_short_gated_replay_instead_of_a_gated_scan() {
    let (dir, db, a, _) = a4_db("seed_steady");
    let writer = Arc::downgrade(&db);
    *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
        commit_pair(&writer.upgrade().unwrap(), a, 9, call as i64);
    }));
    let view = db
        .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let calls = db.test_seed_register_calls.load(AtomicOrdering::Relaxed);
    assert_eq!(calls, 1);
    assert_eq!(
        snapshot_weight_total(&view.snapshot_output().unwrap()),
        40 + calls as i64
    );
    assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
    let stats = db.stats().view_seeds;
    assert_eq!(stats.gated_tail_replays, 1);
    assert_eq!(stats.replay_frames, calls);
    assert_eq!(stats.fresh_snapshots + stats.gated_long_tails, 0);
    assert!(stats.max_lag_bytes > 0);
    assert!(stats.max_gate_time <= stats.gate_time);
    // The registered view keeps stepping with later commits.
    *db.test_seed_register_hook.lock().unwrap() = None;
    commit_pair(&db, a, 9, -1);
    assert_eq!(
        snapshot_weight_total(&view.snapshot_output().unwrap()),
        41 + calls as i64
    );
    assert_seed_released(&db, "steady");
    drop(view);
    a4_cleanup(dir, db);
}

/// A tail wider than one burst is chased off the gate until it stops shrinking, then
/// finished under it without a rescan.
#[test]
fn wide_steady_writers_are_chased_then_finished_under_the_gate() {
    let dir = a4_dir("seed_wide_steady");
    let mut config = DbConfig::default();
    config.exec.memory_limit_bytes = 1024 * 1024;
    config.sync_on_commit = false;
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let wide = db
        .create_table(
            "wide",
            vec![
                ColumnDef::new("k", crate::DataType::Int64, false),
                ColumnDef::new("pad", crate::DataType::VarChar, false),
            ],
        )
        .unwrap();
    let writer = Arc::downgrade(&db);
    *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |_| {
        let db = writer.upgrade().unwrap();
        for _ in 0..3 {
            let mut txn = db.begin_txn();
            for k in 0..20 {
                txn.insert(
                    wide,
                    vec![Value::Int64(k), Value::VarChar("x".repeat(3_000))],
                )
                .unwrap();
            }
            txn.commit().unwrap();
        }
    }));
    let view = db
        .create_materialized_view("v", "SELECT k FROM wide", ViewRefreshMode::Sync)
        .unwrap();
    let calls = db.test_seed_register_calls.load(AtomicOrdering::Relaxed);
    assert_eq!(
        snapshot_weight_total(&view.snapshot_output().unwrap()),
        60 * calls as i64
    );
    let stats = db.stats().view_seeds;
    assert!(stats.max_lag_bytes > cdc_burst_byte_cap(db.memory_manager()) as u64);
    assert_eq!(
        (
            stats.gated_tail_replays,
            stats.fresh_snapshots,
            stats.gated_long_tails
        ),
        (1, 0, 0)
    );
    // The first lag is measured against nothing; the next ones do not shrink.
    assert_eq!(calls, VIEW_SEED_STALLED_ROUNDS + 1);
    assert_seed_released(&db, "wide");
    drop(view);
    a4_cleanup(dir, db);
}

/// Refuse each admission of the gated tail replay. The seed must fall back to another
/// path and stay exact, or fail cleanly.
#[test]
fn refused_gated_tail_replay_is_exact_or_clean() {
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
    let attempt = |inject: Option<usize>| {
        let (dir, db, a, _) = a4_db("seed_gated_refusal");
        let writer = Arc::downgrade(&db);
        *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |call| {
            let db = writer.upgrade().unwrap();
            // Injection is per thread, so only the seed can be refused.
            std::thread::spawn(move || commit_pair(&db, a, 9, call as i64))
                .join()
                .unwrap();
        }));
        let create =
            || db.create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync);
        let (result, labels) = match inject {
            None => record_admission_labels(create),
            Some(n) => {
                let (result, label) = refuse_nth_admission(n, create);
                (result, label.into_iter().collect())
            }
        };
        let calls = db.test_seed_register_calls.load(AtomicOrdering::Relaxed);
        match &result {
            Ok(view) => {
                assert_eq!(
                    snapshot_weight_total(&view.snapshot_output().unwrap()),
                    40 + calls as i64
                );
                assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
            }
            Err(Error::MemoryLimitExceeded { .. }) => {
                assert!(db.views.get_view("v").is_none());
            }
            Err(error) => panic!("{inject:?}: {error}"),
        }
        assert_seed_released(&db, &format!("{inject:?}"));
        let stats = db.stats().view_seeds;
        drop(result);
        a4_cleanup(dir, db);
        (labels, stats)
    };
    let (labels, stats) = attempt(None);
    assert_eq!(stats.gated_tail_replays, 1);
    // The last decode starts the gated replay; everything after it belongs to it.
    let gated = labels
        .iter()
        .rposition(|&l| l == "async_view_cdc_decode")
        .unwrap();
    let mut fell_back = 0;
    for (n, &label) in labels.iter().enumerate().skip(gated) {
        let (fired, stats) = attempt(Some(n));
        assert_eq!(fired, [label]);
        fell_back += stats.fresh_snapshots;
    }
    assert!(fell_back > 0, "no refusal reached the fallback: {labels:?}");
}

/// Cancel a chained seed at every admission it makes, then refuse that same admission.
/// Cancellation ends with `Cancelled`, or with the exact view once no check remains.
#[test]
fn cancelled_seed_under_pressure_is_exact_or_clean() {
    use crate::exec::spill::memory::{act_at_nth_admission, record_admission_labels};
    let (dir, db, a, b) = a4_db("seed_cancel");
    let upstream = db
        .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let create = || {
        db.create_materialized_view(
            "j",
            "SELECT u.v, b.w FROM u JOIN b ON u.k = b.k",
            ViewRefreshMode::Sync,
        )
    };
    let hook = |round: i64| {
        let writer = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let commits = move || {
                commit_pair(&writer, a, 100 + round, 1);
                commit_pair(&writer, b, 100 + round, 1);
            };
            std::thread::spawn(commits).join().unwrap();
        }));
    };
    let mut expected = 40;
    hook(0);
    let (view, labels) = record_admission_labels(create);
    expected += 1;
    assert_eq!(
        snapshot_weight_total(&view.unwrap().snapshot_output().unwrap()),
        expected
    );
    assert!(db.drop_view("j").unwrap());
    // A hog that takes every free byte at the cancelled admission makes it fail as well.
    for hog in [false, true] {
        let mut cancelled = 0;
        for n in 0..labels.len() {
            hook(n as i64 + 1 + if hog { 1_000 } else { 0 });
            let held = Arc::new(Mutex::new(None));
            let action = {
                let (db, held) = (Arc::clone(&db), Arc::clone(&held));
                move || {
                    if let Some(flag) = db.test_seed_cancel.lock().unwrap().as_ref() {
                        flag.store(true, AtomicOrdering::Release);
                    }
                    if hog {
                        // Another thread, so the hog's admission is not the one observed.
                        let memory = Arc::clone(db.memory_manager());
                        let charge = std::thread::spawn(move || {
                            let mut charge = memory.reserve("hog", None);
                            let free = memory.limit_bytes() - memory.used_bytes();
                            charge.try_grow(free).unwrap();
                            charge
                        });
                        *held.lock().unwrap() = Some(charge.join().unwrap());
                    }
                }
            };
            let (result, fired) = act_at_nth_admission(n, action, create);
            held.lock().unwrap().take();
            let ran = db.test_view_seed_hook.lock().unwrap().take().is_none();
            expected += i64::from(ran);
            let context = format!("hog={hog} admission {n} {fired:?}");
            match result {
                Ok(view) => {
                    assert_eq!(
                        snapshot_weight_total(&view.snapshot_output().unwrap()),
                        expected,
                        "{context}"
                    );
                    drop(view);
                    assert!(db.drop_view("j").unwrap());
                }
                Err(Error::Cancelled) => cancelled += 1,
                Err(Error::MemoryLimitExceeded { .. }) if hog => {}
                Err(error) => panic!("{context}: {error}"),
            }
            assert!(db.views.get_view("j").is_none(), "{context}");
            assert_seed_released(&db, &context);
        }
        eprintln!(
            "cancel hog={hog} admissions={} cancelled={cancelled}",
            labels.len()
        );
        assert!(hog || cancelled > 0);
    }
    assert!(db.drop_view("u").unwrap());
    drop(upstream);
    assert_eq!(db.memory_manager().used_bytes(), 0);
    a4_cleanup(dir, db);
}

/// Measure a seed's live heap with the test allocator, which knows nothing of the memory
/// manager, and check that the tracked peak accounts for it.
#[test]
fn seed_heap_peak_is_covered_by_the_tracked_peak() {
    for (label, sql) in [
        ("project", "SELECT k, v FROM a"),
        ("group", "SELECT v, COUNT(*), SUM(k) FROM a GROUP BY v"),
    ] {
        let (dir, db, a, _) = a4_db("seed_peak");
        let mut txn = db.begin_txn();
        for i in 0..8_000 {
            txn.insert(a, vec![Value::Int64(i % 13), Value::Int64(1_000 + i)])
                .unwrap();
        }
        txn.commit().unwrap();
        let writer = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let commits = move || {
                for chunk in 0..3 {
                    let mut txn = writer.begin_txn();
                    for i in 0..2_000 {
                        let v = 100_000 + chunk * 2_000 + i;
                        txn.insert(a, vec![Value::Int64(i % 13), Value::Int64(v)])
                            .unwrap();
                    }
                    txn.commit().unwrap();
                }
            };
            std::thread::spawn(commits).join().unwrap();
        }));
        // Load the scanned pages first, so the buffer pool is not counted as seed memory.
        let warm = db
            .create_materialized_view("warm", "SELECT k FROM b", ViewRefreshMode::Sync)
            .unwrap();
        assert!(db.drop_view("warm").unwrap());
        drop(warm);
        assert_eq!(db.memory_manager().used_bytes(), 0);
        let scope = crate::test_alloc::AllocScope::start();
        let view = db
            .create_materialized_view("v", sql, ViewRefreshMode::Sync)
            .unwrap();
        let heap = scope.snapshot().peak_net_bytes as usize;
        drop(scope);
        let tracked = db.memory_manager().peak_bytes();
        eprintln!("seed peak {label}: heap={heap} tracked={tracked}");
        // Catalog clones, plan nodes and other fixed-size state are not charged.
        assert!(
            heap <= tracked + 256 * 1024,
            "{label}: heap={heap} tracked={tracked}"
        );
        assert!(
            heap > 256 * 1024,
            "{label}: heap={heap} is too small to judge"
        );
        drop(view);
        a4_cleanup(dir, db);
    }
}

/// DDL queued behind a seed while the seed is refused memory: the DDL always completes,
/// and the view is exact or cleanly refused.
#[test]
fn ddl_crossed_with_seed_pressure_completes_without_deadlock() {
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
    let attempt = |op: usize, inject: Option<usize>| {
        let (dir, db, a, b) = a4_db("seed_ddl_pressure");
        if op == 1 {
            db.create_index("idx", b, vec![0], false).unwrap();
        }
        let (sent, ddl) = std::sync::mpsc::channel();
        let other = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            let queued = Arc::clone(&other);
            let handle = std::thread::spawn(move || match op {
                0 => queued.create_index("idx", b, vec![0], false).map(|_| ()),
                1 => queued.drop_index("idx"),
                2 => queued.drop_table("b"),
                _ => queued.create_index("idx", a, vec![0], false).map(|_| ()),
            });
            // `CREATE INDEX` does not wait for the seed, and nothing signals `seed_changed`
            // when its thread ends, so this polls.
            let deadline = Instant::now() + Duration::from_secs(10);
            while other.seed_admission.lock().unwrap().waiting_ddl == 0 && !handle.is_finished() {
                assert!(Instant::now() < deadline, "DDL neither waited nor finished");
                std::thread::sleep(Duration::from_millis(1));
            }
            let writer = Arc::clone(&other);
            std::thread::spawn(move || commit_pair(&writer, a, 8, 1))
                .join()
                .unwrap();
            sent.send(handle).unwrap();
        }));
        let create = || {
            db.create_materialized_view(
                "v",
                "SELECT k, SUM(v) FROM a GROUP BY k",
                ViewRefreshMode::Sync,
            )
        };
        let (result, labels) = match inject {
            None => record_admission_labels(create),
            Some(n) => {
                let (result, label) = refuse_nth_admission(n, create);
                (result, label.into_iter().collect())
            }
        };
        let context = format!("op={op} {inject:?} {labels:?}");
        match &result {
            // Four groups and the one committed while the DDL waited.
            Ok(view) => assert_eq!(
                snapshot_weight_total(&view.snapshot_output().unwrap()),
                5,
                "{context}"
            ),
            Err(Error::MemoryLimitExceeded { .. }) => {}
            Err(error) => panic!("{context}: {error}"),
        }
        if let Ok(handle) = ddl.try_recv() {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !handle.is_finished() {
                assert!(Instant::now() < deadline, "DDL stuck: {context}");
                std::thread::sleep(Duration::from_millis(1));
            }
            handle.join().unwrap().unwrap();
        }
        assert_seed_released(&db, &context);
        let refused = result.is_err();
        drop(result);
        a4_cleanup(dir, db);
        (labels, refused)
    };
    for op in 0..4 {
        let (labels, _) = attempt(op, None);
        let refused = (0..labels.len())
            .filter(|&n| attempt(op, Some(n)).1)
            .count();
        eprintln!("ddl op={op} admissions={} refused={refused}", labels.len());
        assert!(refused < labels.len());
    }
}

/// A view over three upstreams, one of them idle and two fed by the same commits, and a
/// table. Same-commit changes merge once and the idle queue holds nothing back.
#[test]
fn fan_in_seed_merges_shared_commits_and_ignores_an_idle_upstream() {
    let (dir, db, a, b) = a4_db("seed_fan_in");
    let idle = db
        .create_table(
            "idle",
            vec![
                ColumnDef::new("k", crate::DataType::Int64, false),
                ColumnDef::new("x", crate::DataType::Int64, false),
            ],
        )
        .unwrap();
    for k in 0..10 {
        commit_pair(&db, idle, k, k);
    }
    for (name, sql) in [
        ("ua", "SELECT k, v FROM a"),
        ("uc", "SELECT k, COUNT(*) AS c FROM a GROUP BY k"),
        ("ui", "SELECT k, x FROM idle"),
    ] {
        db.create_materialized_view(name, sql, ViewRefreshMode::Sync)
            .unwrap();
    }
    let writer = Arc::clone(&db);
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        for round in 0..3 {
            let mut txn = writer.begin_txn();
            txn.insert(a, vec![Value::Int64(round), Value::Int64(500 + round)])
                .unwrap();
            txn.insert(b, vec![Value::Int64(7), Value::Int64(round)])
                .unwrap();
            txn.commit().unwrap();
            commit_pair(&writer, b, round, 1_000 + round);
        }
        commit_pair(&writer, a, 7, 700);
    }));
    let sql = "SELECT ua.v, uc.c, ui.x, b.w FROM ua JOIN uc ON ua.k = uc.k \
               JOIN ui ON ua.k = ui.k JOIN b ON ua.k = b.k";
    db.create_materialized_view("j", sql, ViewRefreshMode::Sync)
        .unwrap();
    let rows = |db: &Arc<Database>, sql: &str| {
        let mut session = crate::SqlSession::new(Arc::clone(db));
        let mut rows: Vec<String> = match session.execute(sql).unwrap() {
            crate::SqlResult::Query { rows, .. } => {
                rows.iter().map(|row| format!("{row:?}")).collect()
            }
            other => panic!("{other:?}"),
        };
        rows.sort();
        rows
    };
    let base = "SELECT a.v, c.c, idle.x, b.w FROM a \
                JOIN (SELECT k, COUNT(*) AS c FROM a GROUP BY k) c ON a.k = c.k \
                JOIN idle ON a.k = idle.k JOIN b ON a.k = b.k";
    let expected = rows(&db, base);
    assert!(expected.len() > 40);
    assert_eq!(rows(&db, "SELECT * FROM j"), expected);
    // The idle upstream is live, not skipped.
    commit_pair(&db, idle, 7, 70);
    assert_eq!(rows(&db, "SELECT * FROM j"), rows(&db, base));
    let stats = db.stats().view_seeds;
    assert_eq!(stats.fresh_snapshots + stats.gated_history_gaps, 0);
    assert_seed_released(&db, "fan-in");
    a4_cleanup(dir, db);
}

/// An upstream dropped and recreated during the scan makes the dependent stale, and a
/// racing creation wins under `IF NOT EXISTS`.
#[test]
fn seed_rejects_a_recreated_upstream_and_if_not_exists_returns_the_winner() {
    let (dir, db, a, _) = a4_db("seed_recreate");
    db.create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let other = Arc::clone(&db);
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        assert!(other.drop_view("u").unwrap());
        commit_pair(&other, a, 8, 8);
        other
            .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
    }));
    let error = db
        .create_materialized_view("j", "SELECT v FROM u", ViewRefreshMode::Sync)
        .err()
        .unwrap();
    assert!(error.to_string().contains("stale"), "{error}");
    assert!(db.views.get_view("j").is_none());
    assert_seed_released(&db, "recreated");
    let view = db
        .create_materialized_view("j", "SELECT v FROM u", ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 41);

    let other = Arc::clone(&db);
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        other
            .create_materialized_view("w", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
    }));
    let mut session = crate::SqlSession::new(Arc::clone(&db));
    session
        .execute("CREATE MATERIALIZED VIEW IF NOT EXISTS w REFRESH SYNC AS SELECT k, v FROM a")
        .unwrap();
    let winner = db.views.get_view("w").unwrap();
    assert_eq!(winner.output_schema().fields().len(), 1);
    assert_seed_released(&db, "if not exists");
    drop((session, winner, view));
    a4_cleanup(dir, db);
}

#[test]
fn sync_seed_rejects_an_oversized_commit_and_releases_pins() {
    let dir = a4_dir("seed_oversized");
    let mut config = DbConfig::default();
    config.exec.memory_limit_bytes = 128 * 1024;
    config.sync_on_commit = false;
    let db = Arc::new(Database::open(&dir, config).unwrap());
    let id = db
        .create_table(
            "wide",
            vec![
                ColumnDef::new("k", crate::DataType::Int64, false),
                ColumnDef::new("pad", crate::DataType::VarChar, false),
            ],
        )
        .unwrap();
    let writer = Arc::clone(&db);
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        let mut txn = writer.begin_txn();
        for k in 0..48 {
            txn.insert(id, vec![Value::Int64(k), Value::VarChar("x".repeat(4096))])
                .unwrap();
        }
        txn.commit().unwrap();
    }));
    let result = db.create_materialized_view("v", "SELECT k FROM wide", ViewRefreshMode::Sync);
    assert!(
        matches!(result, Err(Error::MemoryLimitExceeded { requested, limit, .. }) if requested > limit && limit == 128 * 1024),
        "{:?}",
        result.err()
    );
    assert!(db.views.get_view("v").is_none());
    assert!(!db.txn_mgr.has_active_txns());
    assert!(!db.cdc.should_record());
    assert_eq!(db.memory_manager().used_bytes(), 0);
    let view = db
        .create_materialized_view("v", "SELECT k FROM wide", ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 48);
    drop(view);
    a4_cleanup(dir, db);
}

/// A4: view creation does not hold `commit_ddl_gate` across the snapshot scan; a commit
/// that lands during seeding is caught up exactly once.
#[test]
fn sync_view_seeding_lets_commits_through_and_catches_them_up() {
    assert_commit_lands_while_view_seeds(ViewRefreshMode::Sync);
}

#[test]
fn async_view_seeding_lets_commits_through_and_catches_them_up() {
    assert_commit_lands_while_view_seeds(ViewRefreshMode::Async);
}

/// A4: Phase C re-validates under the gate. A schema change during the unlocked scan makes
/// the view stale, and every pin (MVCC snapshot, CDC watermark) is released.
#[test]
fn view_seeding_rejects_a_schema_change_made_during_the_unlocked_scan() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let (dir, db, a, _) = a4_db(&format!("seed_stale_{mode:?}"));
        {
            let db2 = Arc::clone(&db);
            *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
                db2.alter_table_add_column(
                    a,
                    ColumnDef::new("x", crate::DataType::Int64, false)
                        .with_default(Value::Int64(0)),
                )
                .unwrap();
            }));
        }
        let err = db
            .create_materialized_view("v", "SELECT k, v FROM a", mode)
            .err()
            .expect("a view over a table altered mid-seed must be stale");
        assert!(err.to_string().contains("stale"), "{err}");
        assert!(db.views.get_view("v").is_none());
        assert!(!db.txn_mgr.has_active_txns(), "the seeding snapshot leaked");
        assert!(!db.cdc.should_record(), "the seeding watermark leaked");
        a4_cleanup(dir, db);
    }
}

/// A4: a view of the same name registered while this one seeded wins; `IF NOT EXISTS`
/// returns it.
#[test]
fn view_seeding_rechecks_the_name_under_the_gate() {
    let (dir, db, _, _) = a4_db("seed_name");
    let db2 = Arc::clone(&db);
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        db2.create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
            .unwrap();
    }));
    let err = db
        .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .err()
        .unwrap();
    assert!(err.to_string().contains("already exists"), "{err}");
    assert_eq!(
        db.views
            .get_view("v")
            .unwrap()
            .output_schema()
            .fields()
            .len(),
        1
    );
    assert!(!db.txn_mgr.has_active_txns());
    a4_cleanup(dir, db);
}

/// F-011: a plan bound against upstream view `u` must not be created over a different
/// registration of `u` (dropped and recreated with the same shape after binding).
#[test]
fn view_creation_rejects_a_plan_bound_to_a_replaced_upstream_registration() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        let (dir, db, _, _) = a4_db(&format!("f011_{mode:?}"));
        db.create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let sql = "SELECT k FROM u";
        let crate::sql::binder::BoundStatement::Query(query) =
            crate::sql::binder::parse_and_bind(&db, sql).unwrap()
        else {
            unreachable!()
        };
        let plan = BoundViewPlan::bind(&db, &query, mode.into()).unwrap();
        assert!(db.drop_view("u").unwrap());
        db.create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        let err = db
            .create_materialized_view_from_graph("w", sql.into(), plan, mode.into(), false, None)
            .err()
            .expect("a stale upstream registration must be rejected");
        assert!(err.to_string().contains("stale"), "{mode:?}: {err}");
        assert!(db.views.get_view("w").is_none());
        a4_cleanup(dir, db);
    }
}

/// F-034: a second view with an already registered `ViewId` is rejected and leaves the
/// registry unchanged.
#[test]
fn registry_rejects_a_duplicate_view_id() {
    let (dir, db, _, _) = a4_db("f034_a");
    let (dir2, db2, _, _) = a4_db("f034_b");
    let v = db
        .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let w = db2
        .create_materialized_view("w", "SELECT k FROM a", ViewRefreshMode::Sync)
        .unwrap();
    assert_eq!(v.view_id(), w.view_id());
    let err = db.views.register(Arc::clone(&w)).unwrap_err();
    assert!(err.to_string().contains("already registered"), "{err}");
    assert!(db.views.get_view("w").is_none());
    assert!(Arc::ptr_eq(
        &db.views.get_view_by_id(v.view_id()).unwrap(),
        &v
    ));
    drop((v, w));
    a4_cleanup(dir, db);
    a4_cleanup(dir2, db2);
}

/// A4: an enrollment that unwinds between announcing itself and subscribing must not leave
/// `pending_enrollments` raised, or every later publication would wait on it forever.
#[test]
fn panicking_cdc_enrollment_releases_its_pending_count() {
    let (dir, db, a, _) = a4_db("enroll_panic");
    let view = db
        .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
        .unwrap();
    view.set_test_enrollment_hook(Box::new(|| panic!("injected enrollment panic")));
    let unwound = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let _ = view.open_cdc_subscription(None);
    }));
    assert!(unwound.is_err());
    assert_eq!(view.test_pending_enrollments(), 0);
    // Publication still proceeds.
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(1), Value::Int64(1)])
        .unwrap();
    txn.commit().unwrap();
    let mut reader = db.open_view_cdc_reader("v").unwrap();
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(2), Value::Int64(2)])
        .unwrap();
    let ts = txn.commit().unwrap();
    let batch = reader
        .next_batch_blocking(Some(Duration::from_secs(10)))
        .unwrap()
        .expect("the view CDC tail stalled");
    assert_eq!(batch.commit_ts, ts);
    drop((reader, view));
    a4_cleanup(dir, db);
}

/// A4: a DDL's `commit_ts` is visible before its CDC frame exists, but the published
/// frontier only passes it once the frame is appended.
#[test]
fn ddl_frontier_does_not_pass_the_ddl_before_its_cdc_frame() {
    let dir = a4_dir("ddl_frontier");
    let cfg = DbConfig::default();
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    db.update_cdc_config(|cdc| cdc.capture = crate::CdcCaptureMode::AllTables)
        .unwrap();
    let seen = Arc::new(Mutex::new(None));
    {
        let seen = Arc::clone(&seen);
        *db.test_before_ddl_cdc_append_hook.lock().unwrap() =
            Some(Box::new(move |frontier, ddl_ts| {
                *seen.lock().unwrap() = Some((frontier, ddl_ts));
            }));
    }
    db.create_table(
        "t",
        vec![ColumnDef::new("n", crate::DataType::Int64, false)],
    )
    .unwrap();
    let (frontier, ddl_ts) = seen.lock().unwrap().expect("the DDL appended no frame");
    assert!(
        frontier < ddl_ts,
        "published frontier {frontier} passed DDL {ddl_ts} before its CDC frame"
    );
    assert!(db.published_view_frontier() >= ddl_ts);
    a4_cleanup(dir, db);
}

/// A4: on a log with nothing recorded, `create_cdc_slot` refuses history it cannot serve
/// up front instead of handing out a stream with a silent hole.
#[test]
fn cdc_slot_creation_refuses_unrecorded_history_up_front() {
    let (dir, db, a, _) = a4_db("slot_upfront");
    assert!(db.latest_commit_ts() >= 1);
    match db.create_cdc_slot("s", 1, crate::CdcSubscription::AllTables) {
        Err(Error::CdcSlotExpired { requested_ts, .. }) => assert_eq!(requested_ts, 1),
        other => panic!("expected CdcSlotExpired, got {other:?}"),
    }
    let from = db.latest_commit_ts() + 1;
    db.create_cdc_slot("s", from, crate::CdcSubscription::AllTables)
        .unwrap();
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(1), Value::Int64(1)])
        .unwrap();
    let ts = txn.commit().unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    assert_eq!(
        {
            let Some(crate::CdcReadEvent::Batch(b)) = reader.next_event().unwrap() else {
                panic!()
            };
            b.commit_ts
        },
        ts
    );
    drop(reader);
    a4_cleanup(dir, db);
}

/// A4 CDC reopen floor: arm a slot at `seed_ts`, commit a frameless transaction, reopen
/// before any frame exists, then commit a real row: the slot must stream it without a false
/// `CdcSlotExpired`.
#[test]
fn cdc_arming_floor_survives_reopen_before_the_first_frame() {
    let (dir, db, a, _) = a4_db("floor_reopen");
    let (slot, snapshot_txn) = db
        .create_cdc_slot_with_snapshot("s", crate::CdcSubscription::AllTables)
        .unwrap();
    let seed_ts = slot.acked_commit_ts;
    snapshot_txn
        .scan(|_, _| Ok(()))
        .unwrap()
        .complete()
        .unwrap();
    let mut txn = db.begin_txn();
    let row = txn
        .insert(a, vec![Value::Int64(-1), Value::Int64(-1)])
        .unwrap();
    assert!(txn.delete(a, row).unwrap());
    let empty = txn.commit().unwrap();
    assert_eq!(empty, seed_ts + 1);
    assert_eq!(db.cdc.min_available_commit_ts(), 0, "no frame recorded yet");
    drop(db);

    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(7), Value::Int64(7)])
        .unwrap();
    let real = txn.commit().unwrap();
    assert!(db.cdc.min_available_commit_ts() <= empty);
    let mut reader = db
        .open_cdc_slot("s")
        .expect("false CdcSlotExpired after reopen");
    let Some(crate::CdcReadEvent::Batch(batch)) = reader.next_event().unwrap() else {
        panic!("the real row is missing")
    };
    assert_eq!(batch.commit_ts, real);
    drop(reader);
    a4_cleanup(dir, db);
}

/// F-025: a flush waits for a Tier-2 commit paused between WAL sync and publication, then
/// flushes the published state; nothing the commit installed is lost, and the pre-flush
/// in-memory runs are released by the flush itself.
#[test]
fn cancellation_without_drop_aborts_before_wal_and_stale_drop_cannot_remove_replacement() {
    let (dir, db, a, _) = a4_db("cancel_keeps_view");
    let view = db
        .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let before = db.latest_commit_ts();
    view.cancel();
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(9), Value::Int64(9)])
        .unwrap();
    assert!(matches!(txn.commit(), Err(Error::Cancelled)));
    assert_eq!(db.latest_commit_ts(), before);
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 40);
    let pending = db.view_dropper.begin("v").unwrap().unwrap().view;
    assert!(!db.drop_view("v").unwrap());
    assert!(db.views.finish_drop(&pending).unwrap().is_some());
    let next = db
        .create_materialized_view("v", "SELECT k FROM a", ViewRefreshMode::Sync)
        .unwrap();
    assert!(db.views.finish_drop(&pending).unwrap().is_none());
    assert!(Arc::ptr_eq(&db.views.get_view("v").unwrap(), &next));
    assert_eq!(snapshot_weight_total(&next.snapshot_output().unwrap()), 40);
    drop((pending, view, next));
    a4_cleanup(dir, db);
}

#[test]
fn queued_flush_failure_releases_optimistic_writers_and_old_snapshot() {
    let (dir, db, a, _) = a4_db("flush_optimistic");
    let view = db
        .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let old = view.snapshot_output().unwrap();
    let (paused, waiting) = std::sync::mpsc::channel();
    let (resume, go) = std::sync::mpsc::channel();
    *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_| {
        paused.send(()).unwrap();
        go.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    let write = |v| {
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(0), Value::Int64(v)])
            .unwrap();
        txn.commit().unwrap()
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(|| write(41));
        waiting.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(view.in_flight_reservations(), 1);
        let failed = scope.spawn(|| {
            crate::exec::spill::run_file::fail_run_write_after(0, || {
                view.flush_all_spines_to_disk(false)
            })
        });
        view.wait_for_exclusive_queue(1);
        let flush = scope.spawn(|| view.flush_all_spines_to_disk(false));
        view.wait_for_exclusive_queue(2);
        let writer = scope.spawn(|| {
            for i in 42..=61 {
                write(i);
            }
        });
        view.wait_for_exclusive_queue(3);
        resume.send(()).unwrap();
        first.join().unwrap();
        assert!(failed.join().unwrap().is_err());
        flush.join().unwrap().unwrap();
        writer.join().unwrap();
    });
    assert_eq!(snapshot_weight_total(&old), 40);
    drop(old);
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 61);
    assert_eq!(view.in_flight_reservations(), 0);
    assert!(!view.exact_in_progress());
    drop(view);
    a4_cleanup(dir, db);
}

/// Fail the test instead of hanging when `handles` do not finish in time.
fn join_within(handles: Vec<std::thread::JoinHandle<()>>, limit: Duration, context: &str) {
    let deadline = Instant::now() + limit;
    for handle in handles {
        while !handle.is_finished() {
            assert!(Instant::now() < deadline, "{context}: a thread is stuck");
            std::thread::sleep(Duration::from_millis(1));
        }
        handle.join().unwrap();
    }
}

/// Refuse each admission of a commit's exact preparation while an async view exists. The
/// commit pauses the worker, prepares again and succeeds.
#[test]
fn commit_refused_memory_pauses_async_workers_and_retries() {
    use crate::exec::spill::memory::{record_admission_labels, refuse_nth_admission};
    let (dir, db, a, _) = a4_db("commit_pause");
    let sql = "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k";
    let sync = db
        .create_materialized_view("s", sql, ViewRefreshMode::Sync)
        .unwrap();
    let lagging = db
        .create_materialized_view("l", sql, ViewRefreshMode::Async)
        .unwrap();
    let write = |k| {
        let mut txn = db.begin_txn();
        txn.insert(a, vec![Value::Int64(k), Value::Int64(1)])
            .unwrap();
        txn.commit()
    };
    let (first, labels) = record_admission_labels(|| write(100));
    first.unwrap();
    let mut groups = 5;
    let mut refused = Vec::new();
    for n in 0..labels.len() {
        let (result, label) = refuse_nth_admission(n, || write(200 + n as i64));
        match result {
            Ok(_) => groups += 1,
            Err(Error::MemoryLimitExceeded { .. }) => refused.push(label.unwrap()),
            Err(error) => panic!("{n} {label:?}: {error}"),
        }
        assert_eq!(
            snapshot_weight_total(&sync.snapshot_output().unwrap()),
            groups
        );
        assert!(!db.views.async_gate().is_paused());
    }
    eprintln!("commit admissions={labels:?} refused={refused:?}");
    assert!(refused.is_empty(), "{refused:?}");
    let last = db.latest_commit_ts();
    assert!(
        lagging
            .wait_for_commit_ts(last, Some(Duration::from_secs(10)))
            .unwrap()
    );
    assert_eq!(
        snapshot_weight_total(&lagging.snapshot_output().unwrap()),
        groups
    );
    drop((sync, lagging));
    a4_cleanup(dir, db);
}

/// An async step holds nearly all memory until a commit asks for it. The commit waits for
/// that step instead of failing.
#[test]
fn commit_waits_for_the_memory_of_a_running_async_step() {
    let (dir, db, a, _) = a4_db("commit_borrow");
    let sql = "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k";
    let sync = db
        .create_materialized_view("s", sql, ViewRefreshMode::Sync)
        .unwrap();
    let lagging = db
        .create_materialized_view("l", sql, ViewRefreshMode::Async)
        .unwrap();
    let (held, holding) = std::sync::mpsc::channel();
    let worker_db = Arc::downgrade(&db);
    lagging.set_test_async_step_hook(Box::new(move |_| {
        let db = worker_db.upgrade().unwrap();
        let memory = Arc::clone(db.memory_manager());
        let mut hog = memory.reserve("hog", None);
        hog.try_grow(memory.available_bytes()).unwrap();
        held.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !db.views.async_gate().is_paused() && Instant::now() < deadline {
            std::thread::yield_now();
        }
    }));
    commit_pair(&db, a, 50, 1);
    holding.recv_timeout(Duration::from_secs(10)).unwrap();
    commit_pair(&db, a, 51, 1);
    assert_eq!(snapshot_weight_total(&sync.snapshot_output().unwrap()), 6);
    let last = db.latest_commit_ts();
    assert!(
        lagging
            .wait_for_commit_ts(last, Some(Duration::from_secs(10)))
            .unwrap()
    );
    assert_eq!(
        snapshot_weight_total(&lagging.snapshot_output().unwrap()),
        6
    );
    drop((sync, lagging));
    a4_cleanup(dir, db);
}

/// Three writers stream optimistic commits while a fourth commits exact ones and two
/// threads flush, one of them with injected write failures. No optimistic reservation may
/// overtake a queued flush or exact writer, and every commit must reach the view.
#[test]
fn sustained_optimistic_stream_never_overtakes_queued_flushes() {
    const FLUSHES: usize = 25;
    let (dir, db, a, _) = a4_db("flush_stream");
    let view = db
        .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let old = view.snapshot_output().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let rows = Arc::new(std::sync::atomic::AtomicI64::new(40));
    let mut writers = Vec::new();
    for w in 0..4i64 {
        let (db, stop, rows) = (Arc::clone(&db), Arc::clone(&stop), Arc::clone(&rows));
        writers.push(std::thread::spawn(move || {
            // Writer 3 commits a duplicate-heavy batch, so run weights vary.
            let batch = if w == 3 { 64 } else { 1 };
            let mut i = 0;
            while !stop.load(AtomicOrdering::Acquire) {
                let mut txn = db.begin_txn();
                for j in 0..batch {
                    let v = if w == 3 { j % 4 } else { i };
                    txn.insert(a, vec![Value::Int64(10 + w), Value::Int64(v)])
                        .unwrap();
                }
                txn.commit().unwrap();
                rows.fetch_add(batch, AtomicOrdering::Relaxed);
                i += 1;
            }
        }));
    }
    let mut flushers = Vec::new();
    for failing in [false, true] {
        let view = Arc::clone(&view);
        flushers.push(std::thread::spawn(move || {
            for i in 0..FLUSHES {
                // Let the stream resume first, or back-to-back flushes keep it out.
                let seen = view.admission_counts().0;
                let deadline = Instant::now() + Duration::from_secs(10);
                while view.admission_counts().0 < seen + 2 {
                    assert!(Instant::now() < deadline, "the optimistic stream stalled");
                    std::thread::yield_now();
                }
                if failing && i % 2 == 0 {
                    // Fails unless a flush just before it left nothing in memory.
                    let _ = crate::exec::spill::run_file::fail_run_write_after(0, || {
                        view.flush_all_spines_to_disk(false)
                    });
                } else {
                    view.flush_all_spines_to_disk(false).unwrap();
                }
            }
        }));
    }
    join_within(flushers, Duration::from_secs(60), "flushes");
    stop.store(true, AtomicOrdering::Release);
    join_within(writers, Duration::from_secs(60), "writers");
    let (optimistic, exclusive, overtaken) = view.admission_counts();
    eprintln!("stream optimistic={optimistic} exclusive={exclusive} overtaken={overtaken}");
    assert!(optimistic >= 2 * FLUSHES as u64);
    assert!(exclusive >= 2 * FLUSHES as u64);
    assert_eq!(overtaken, 0, "a reservation overtook a queued ticket");
    assert_eq!(
        snapshot_weight_total(&old),
        40,
        "an old snapshot must not move"
    );
    drop(old);
    let expected = rows.load(AtomicOrdering::Relaxed);
    assert_eq!(
        snapshot_weight_total(&view.snapshot_output().unwrap()),
        expected
    );
    assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
    assert_eq!(view.in_flight_reservations(), 0);
    view.flush_all_spines_to_disk(false).unwrap();
    assert_eq!(view.spine_stats().mem_runs, 0);
    commit_pair(&db, a, 1, 1);
    assert_eq!(
        snapshot_weight_total(&view.snapshot_output().unwrap()),
        expected + 1
    );
    drop(view);
    a4_cleanup(dir, db);
}

/// Two threads drop and recreate one view by name while writers commit and a third view
/// depends on a survivor. The survivor misses nothing and its drop stays rejected.
#[test]
fn racing_drops_and_replacements_lose_no_delta_of_a_survivor() {
    let (dir, db, a, _) = a4_db("drop_race");
    let survivor = db
        .create_materialized_view("s", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let dependent = db
        .create_materialized_view(
            "d",
            "SELECT k, COUNT(*) AS c FROM s GROUP BY k",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let rows = Arc::new(std::sync::atomic::AtomicI64::new(40));
    let mut writers = Vec::new();
    for w in 0..2i64 {
        let (db, stop, rows) = (Arc::clone(&db), Arc::clone(&stop), Arc::clone(&rows));
        writers.push(std::thread::spawn(move || {
            let mut i = 0;
            while !stop.load(AtomicOrdering::Acquire) {
                commit_pair(&db, a, i % 4, 100 + w);
                rows.fetch_add(1, AtomicOrdering::Relaxed);
                i += 1;
            }
        }));
    }
    let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut droppers = Vec::new();
    for _ in 0..2 {
        let (db, dropped) = (Arc::clone(&db), Arc::clone(&dropped));
        droppers.push(std::thread::spawn(move || {
            // A round drops nothing while the other thread is still dropping the view, so
            // rounds alone do not bound the number of drops.
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut rounds = 0;
            while rounds < 10 || dropped.load(AtomicOrdering::Relaxed) < 10 {
                assert!(Instant::now() < deadline, "too few drops");
                rounds += 1;
                match db.create_materialized_view(
                    "v",
                    "SELECT v, COUNT(*) FROM a GROUP BY v",
                    ViewRefreshMode::Sync,
                ) {
                    Ok(_) => {}
                    Err(error) => {
                        assert!(error.to_string().contains("already exists"), "{error}");
                    }
                }
                if db.drop_view("v").unwrap() {
                    dropped.fetch_add(1, AtomicOrdering::Relaxed);
                }
                let error = db.drop_view("s").unwrap_err();
                assert!(matches!(error, Error::SqlExec(_)), "{error}");
            }
        }));
    }
    join_within(droppers, Duration::from_secs(60), "drops");
    stop.store(true, AtomicOrdering::Release);
    join_within(writers, Duration::from_secs(60), "writers");
    assert!(dropped.load(AtomicOrdering::Relaxed) >= 10);
    let expected = rows.load(AtomicOrdering::Relaxed);
    assert_eq!(
        snapshot_weight_total(&survivor.snapshot_output().unwrap()),
        expected
    );
    for view in [&survivor, &dependent] {
        assert_eq!(view.applied_commit_ts(), db.latest_commit_ts());
    }
    assert_eq!(
        snapshot_weight_total(&dependent.snapshot_output().unwrap()),
        4
    );
    assert_seed_released(&db, "drop race");
    drop((survivor, dependent));
    a4_cleanup(dir, db);
}

/// Drop the database while views it handed out are being flushed, scanned and waited on.
/// Every thread returns, and a reopened database holds every commit.
#[test]
fn shutdown_races_flushes_readers_and_waiters_without_hanging() {
    for round in 0..6 {
        let (dir, db, a, _) = a4_db("shutdown_race");
        let mut threads = Vec::new();
        for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
            let view = db
                .create_materialized_view(
                    &format!("v{mode:?}"),
                    "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k",
                    mode,
                )
                .unwrap();
            for role in 0..3 {
                let view = Arc::clone(&view);
                threads.push(std::thread::spawn(move || match role {
                    0 => {
                        for _ in 0..20 {
                            // Shutdown cancels an async view, so its flush may stop early.
                            match view.flush_all_spines_to_disk(false) {
                                Ok(()) | Err(Error::Cancelled) => {}
                                Err(error) => panic!("{error}"),
                            }
                        }
                    }
                    1 => {
                        for _ in 0..20 {
                            assert!(snapshot_weight_total(&view.snapshot_output().unwrap()) <= 5);
                        }
                    }
                    // Never reached: only shutdown or the deadline can end this wait.
                    _ => {
                        let wait = view.wait_for_commit_ts(u64::MAX, Some(Duration::from_secs(20)));
                        assert!(!matches!(wait, Ok(true)));
                    }
                }));
            }
        }
        for i in 0..round * 4 {
            commit_pair(&db, a, 9, i);
        }
        let started = Instant::now();
        drop(db);
        let stopped = started.elapsed();
        join_within(threads, Duration::from_secs(30), "shutdown");
        eprintln!(
            "shutdown round={round} drop={stopped:?} all={:?}",
            started.elapsed()
        );
        assert!(stopped < Duration::from_secs(10));
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        let view = db
            .create_materialized_view("v", "SELECT k, v FROM a", ViewRefreshMode::Sync)
            .unwrap();
        assert_eq!(
            snapshot_weight_total(&view.snapshot_output().unwrap()),
            40 + round * 4
        );
        drop(view);
        a4_cleanup(dir, db);
    }
}

#[test]
fn view_flush_waits_for_an_in_flight_exact_commit() {
    let (dir, db, a, _) = a4_db("f025_flush");
    let view = db
        .create_materialized_view(
            "g",
            "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
    *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_ts| {
        paused_tx.send(()).unwrap();
        resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    std::thread::scope(|scope| {
        let committer = scope.spawn(|| {
            let mut txn = db.begin_txn();
            for i in 0..20i64 {
                txn.insert(a, vec![Value::Int64(i % 4), Value::Int64(1000 + i)])
                    .unwrap();
            }
            txn.commit().unwrap()
        });
        paused_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(
            view.exact_in_progress(),
            "the commit should hold the exact marker"
        );
        let (flushed_tx, flushed_rx) = std::sync::mpsc::channel();
        let view = &view;
        let flusher = scope.spawn(move || {
            view.flush_all_spines_to_disk(false).unwrap();
            flushed_tx.send(()).unwrap();
        });
        view.wait_for_exclusive_queue(1);
        let second = scope.spawn(move || view.flush_all_spines_to_disk(false).unwrap());
        view.wait_for_exclusive_queue(2);
        assert!(
            flushed_rx.try_recv().is_err(),
            "flush ran while an exact step sat between preparation and publication"
        );
        resume_tx.send(()).unwrap();
        committer.join().unwrap();
        flushed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        flusher.join().unwrap();
        second.join().unwrap();
    });
    assert_eq!(view.spine_stats().mem_runs, 0, "flush left in-memory runs");
    // The flush republished the output: readers no longer pin the pre-flush runs.
    let published = view.snapshot_output().unwrap();
    assert!(
        published
            .runs()
            .iter()
            .all(|r| matches!(r, crate::exec::spill::SpineRun::OnDisk(_))),
        "the published output snapshot still references pre-flush in-memory runs"
    );
    drop(published);
    // 60 rows in 4 groups, 15 per group; SUM over the original and new values.
    let mut totals: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    for i in 0..40i64 {
        let e = totals.entry(i % 4).or_default();
        e.0 += 1;
        e.1 += i;
    }
    for i in 0..20i64 {
        let e = totals.entry(i % 4).or_default();
        e.0 += 1;
        e.1 += 1000 + i;
    }
    let mut seen = BTreeMap::new();
    let cancelled = AtomicBool::new(false);
    let snap = view.snapshot_output().unwrap();
    let mut iter = snap.scan_all(&cancelled).unwrap();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let cols: Vec<&arrow_array::Int64Array> = (0..3)
            .map(|c| eb.batch.column(c).as_any().downcast_ref().unwrap())
            .collect();
        for r in 0..eb.num_rows() {
            assert_eq!(eb.weights_slice().map_or(1, |w| w[r]), 1);
            seen.insert(cols[0].value(r), (cols[1].value(r), cols[2].value(r)));
        }
    }
    assert_eq!(seen, totals);
    // A commit after the flush still applies on top of the flushed runs.
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(0), Value::Int64(5)])
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(snapshot_weight_total(&view.snapshot_output().unwrap()), 4);
    drop((iter, snap, view));
    a4_cleanup(dir, db);
}

/// A4: Tier-2 commits on disjoint views no longer serialize on one global lock across WAL
/// sync: while one commit holds view `x`'s fallback lock, a commit that only steps view `y`
/// completes.
#[test]
fn tier2_commits_on_disjoint_views_do_not_serialize() {
    let (dir, db, a, b) = a4_db("tier2_disjoint");
    let _x = db
        .create_materialized_view("x", "SELECT DISTINCT k FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let _y = db
        .create_materialized_view("y", "SELECT DISTINCT k FROM b", ViewRefreshMode::Sync)
        .unwrap();
    let (held_tx, held_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    db.views
        .set_test_after_fallback_locks_hook(Box::new(move || {
            held_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
    std::thread::scope(|scope| {
        let db = &db;
        let slow = scope.spawn(move || {
            let mut txn = db.begin_txn();
            txn.insert(a, vec![Value::Int64(50), Value::Int64(0)])
                .unwrap();
            txn.commit().unwrap()
        });
        held_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        scope.spawn(move || {
            let mut txn = db.begin_txn();
            txn.insert(b, vec![Value::Int64(60), Value::Int64(0)])
                .unwrap();
            done_tx.send(txn.commit().unwrap()).unwrap();
        });
        let fast = done_rx.recv_timeout(Duration::from_secs(10));
        release_tx.send(()).unwrap();
        fast.expect("a commit on view y waited for the commit holding view x");
        slow.join().unwrap();
    });
    a4_cleanup(dir, db);
}

/// A4 cancellation: pause the step of the operator labelled `label`, then DROP the view:
/// the drop returns promptly, the paused step observes the token and returns
/// `Error::Cancelled` from inside the operator, and (Sync) the commit that ran it succeeds.
fn assert_drop_cancels_operator(label: &'static str, sql: &str, mode: ViewRefreshMode) {
    let (dir, db, a, b) = a4_db(&format!("cancel_{label}_{mode:?}"));
    let hooks = Arc::new(crate::dbsp::ops::TestOpHooks::default());
    *db.test_op_hooks.lock().unwrap() = Some(Arc::clone(&hooks));
    let view = db.create_materialized_view("v", sql, mode).unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    hooks.arm(
        label,
        Box::new(move |token: &AtomicBool| {
            entered_tx.send(()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            while !token.load(AtomicOrdering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
        }),
    );
    std::thread::scope(|scope| {
        let committer = scope.spawn(|| {
            let mut txn = db.begin_txn();
            txn.insert(a, vec![Value::Int64(1), Value::Int64(77)])
                .unwrap();
            txn.insert(b, vec![Value::Int64(1), Value::Int64(88)])
                .unwrap();
            txn.commit()
        });
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| panic!("{label}/{mode:?}: the operator step never ran"));
        let started = Instant::now();
        assert!(db.drop_view("v").unwrap());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{label}/{mode:?}: drop_view waited for the step"
        );
        assert_eq!(
            hooks.wait_outcome(Duration::from_secs(10)),
            Some(true),
            "{label}/{mode:?}: the operator did not observe the cancellation"
        );
        committer
            .join()
            .unwrap()
            .unwrap_or_else(|e| panic!("{label}/{mode:?}: the commit failed: {e:?}"));
    });
    assert!(view.is_dropped());
    drop(view);
    a4_cleanup(dir, db);
}

const A4_OPERATOR_QUERIES: [(&str, &str); 5] = [
    ("distinct", "SELECT DISTINCT k FROM a"),
    ("join", "SELECT a.k, a.v, b.w FROM a JOIN b ON a.k = b.k"),
    ("group_by", "SELECT k, COUNT(*), SUM(v) FROM a GROUP BY k"),
    (
        "window",
        "SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM a",
    ),
    ("top_k", "SELECT k, v FROM a ORDER BY v DESC LIMIT 3"),
];

#[test]
fn drop_view_cancels_every_stateful_operator_in_a_sync_commit() {
    for (label, sql) in A4_OPERATOR_QUERIES {
        assert_drop_cancels_operator(label, sql, ViewRefreshMode::Sync);
    }
}

#[test]
fn drop_view_cancels_every_stateful_operator_in_an_async_worker() {
    for (label, sql) in A4_OPERATOR_QUERIES {
        assert_drop_cancels_operator(label, sql, ViewRefreshMode::Async);
    }
}

/// A4: a view whose DROP has begun accepts no new dependents, so the drop can never be
/// refused after it cancelled the view.
#[test]
fn a_view_being_dropped_accepts_no_dependents() {
    let (dir, db, _, _) = a4_db("drop_dependents");
    let u = db
        .create_materialized_view("u", "SELECT k, v FROM a", ViewRefreshMode::Sync)
        .unwrap();
    let pending = db.view_dropper.begin("u").unwrap().unwrap();
    let err = db
        .create_materialized_view("w", "SELECT k FROM u", ViewRefreshMode::Sync)
        .err()
        .expect("a dependent of a view being dropped was registered");
    assert!(err.to_string().contains("being dropped"), "{err}");
    assert!(db.view_dropper.finish(pending).unwrap());
    drop(u);
    a4_cleanup(dir, db);
}

/// A failed append is not corruption and nothing is lost: the slot must say that a reopen repairs
/// it, certify nothing meanwhile, and deliver the commit afterwards.
#[test]
fn scoped_slot_reports_a_repairable_projection_gap_and_resumes_after_reopen() {
    let dir = std::env::temp_dir().join(format!("fdb_slot_repair_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let t = db
        .create_table(
            "t",
            vec![ColumnDef::new("v", crate::DataType::Int64, false)],
        )
        .unwrap();
    let start = db.latest_commit_ts() + 1;
    db.create_cdc_slot("s", start, crate::CdcSubscription::AllTables)
        .unwrap();
    let (_, snapshot) = db
        .create_cdc_slot_with_snapshot("pending", crate::CdcSubscription::AllTables)
        .unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_| {
        Err(Error::Io(std::io::Error::other("injected")))
    }));
    let mut tx = db.begin_txn();
    tx.insert(t, vec![Value::Int64(1)]).unwrap();
    let Err(Error::CommittedWithDegradedCdc { commit_ts, .. }) = tx.commit() else {
        panic!("the injected append failure must surface")
    };
    let refused = |err: Error| {
        assert!(
            matches!(err, Error::CdcRepairRequired { at_commit_ts, .. } if at_commit_ts == commit_ts),
            "{err:?}"
        )
    };
    for _ in 0..2 {
        refused(reader.next_event().unwrap_err());
        refused(reader.next_event_blocking(None).unwrap_err());
        assert_eq!(reader.position(), start - 1);
        assert!(reader.ack(commit_ts).is_err());
    }
    let bootstrap = snapshot.scan(|_, _| Ok(())).unwrap();
    refused(bootstrap.complete().unwrap_err());
    // A checkpoint must keep the WAL that the repair needs.
    db.checkpoint().unwrap();
    drop((reader, db));
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let mut reader = db.open_cdc_slot("s").unwrap();
    let Some(crate::CdcReadEvent::Batch(batch)) = reader.next_event().unwrap() else {
        panic!("the repaired commit must be delivered")
    };
    assert_eq!(batch.commit_ts, commit_ts);
    reader.ack(commit_ts).unwrap();
    drop((reader, db));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn event_time_sync_failure_arms_writers_but_defers_reclamation() {
    let dir = stage3_test_dir("floor_sync_failure");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("ts", DataType::Timestamp, false)],
        )
        .unwrap();
    let mut tx = db.begin_txn();
    tx.insert(tid, vec![Value::Timestamp(1)]).unwrap();
    tx.commit().unwrap();
    db.create_materialized_view("v", "SELECT ts, COUNT(*) OVER (ORDER BY ts RANGE INTERVAL '1 microsecond' PRECEDING) AS n FROM events", ViewRefreshMode::Sync).unwrap();
    let fail_sync = |db: &Database| {
        *db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(|| {
            Err(std::io::Error::other("injected WAL sync failure"))
        }));
    };
    let check_late = |db: &Database| {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Timestamp(9)]).unwrap();
        assert!(matches!(tx.commit(), Err(Error::LateEvent { .. })));
    };
    fail_sync(&db);
    assert!(db.advance_view_event_time("v", 10).is_err());
    let stats = db.view_event_time("v").unwrap().unwrap();
    assert_eq!(stats.floor_micros, 10);
    assert_eq!(stats.reclaimed_floor_micros, None);
    assert_eq!(stats.trace_rows, [1]);
    let write_late = |db: &Database| {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Timestamp(9)])?;
        tx.commit()
    };
    assert!(write_late(&db).is_err());
    assert!(db.needs_recovery());
    assert!(matches!(
        db.advance_view_event_time("v", 10),
        Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure))
    ));
    drop(db);
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    check_late(&db);
    db.advance_view_event_time("v", 10).unwrap();
    let stats = db.view_event_time("v").unwrap().unwrap();
    assert_eq!(stats.reclaimed_floor_micros, Some(10));
    assert_eq!(stats.trace_rows, [0]);
    let mut tx = db.begin_txn();
    let transient = tx.insert(tid, vec![Value::Timestamp(2)]).unwrap();
    tx.delete(tid, transient).unwrap();
    tx.insert(tid, vec![Value::Timestamp(10)]).unwrap();
    tx.commit().unwrap();
    db.checkpoint_view("v").unwrap();
    drop(db);
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    check_late(&db);
    assert_eq!(
        snapshot_weight_total(&db.get_view("v").unwrap().snapshot_output().unwrap()),
        2
    );
    fail_sync(&db);
    assert!(db.drop_view("v").is_err());
    assert!(write_late(&db).is_err());
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn lagging_async_view_reclaims_only_after_the_superseding_floor_cut() {
    let dir = stage3_test_dir("async_event_time_cut");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let tid = db
        .create_table(
            "events",
            vec![ColumnDef::new("ts", DataType::Timestamp, false)],
        )
        .unwrap();
    let insert = |t| {
        let mut tx = db.begin_txn();
        tx.insert(tid, vec![Value::Timestamp(t)]).unwrap();
        tx.commit()
    };
    insert(1).unwrap();
    let timeout = Duration::from_secs(30);
    let (release, blocked) = std::sync::mpsc::channel::<()>();
    *db.test_async_worker_start_hook.lock().unwrap() = Some(Box::new(move || {
        blocked.recv_timeout(timeout).unwrap();
    }));
    let view = db.create_materialized_view(
        "v", "SELECT ts, COUNT(*) OVER (ORDER BY ts RANGE INTERVAL '1 microsecond' PRECEDING) AS n FROM events",
        ViewRefreshMode::Async).unwrap();
    // Event 2 still needs event 1. Its frame would be wrong if the seed
    // were pruned while the worker was paused.
    insert(2).unwrap();
    db.advance_view_event_time("v", 10).unwrap();
    let cut = insert(10).unwrap();
    db.advance_view_event_time("v", 20).unwrap();
    let pending = db.view_event_time("v").unwrap().unwrap();
    assert_eq!(pending.effective_commit_ts, cut);
    assert_eq!(pending.trace_rows, [1]);
    assert_eq!(pending.reclaimed_floor_micros, None);
    assert!(matches!(insert(19), Err(Error::LateEvent { .. })));
    release.send(()).unwrap();
    assert!(view.wait_for_commit_ts(cut, Some(timeout)).unwrap());
    // The async worker publishes progress just before starting maintenance.
    let deadline = Instant::now() + timeout;
    loop {
        let status = db.view_event_time("v").unwrap().unwrap();
        if status.reclaimed_floor_micros == Some(20) {
            assert_eq!(status.trace_rows, [0]);
            break;
        }
        assert!(Instant::now() < deadline, "{status:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        view.materialize_rows().unwrap(),
        vec![
            vec![Value::Timestamp(1), Value::Int64(1)],
            vec![Value::Timestamp(2), Value::Int64(2)],
            vec![Value::Timestamp(10), Value::Int64(1)],
        ]
    );
    drop(view);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// `exec.max_spill_bytes` is shared with session temp tables and spilling queries. An async
/// view that cannot spill because someone else holds the budget waits for it; it fails only
/// when nobody else holds spill.
#[test]
fn async_view_waits_for_spill_held_by_others_and_fails_on_its_own_overflow() {
    let open = |name: &str, limit: u64| {
        let cfg = DbConfig {
            sync_on_commit: false,
            exec: crate::exec::ExecutionConfig {
                memory_limit_bytes: 4 << 20,
                spine_mem_budget_bytes: 1024,
                max_spill_bytes: Some(limit),
                ..Default::default()
            },
            ..DbConfig::default()
        };
        let dir = stage3_test_dir(name);
        let db = Database::open(&dir, cfg).unwrap();
        let t = db
            .create_table(
                "t",
                vec![
                    ColumnDef::new("id", crate::DataType::Int64, false),
                    ColumnDef::new("payload", crate::DataType::VarChar, false),
                ],
            )
            .unwrap();
        let view = db
            .create_materialized_view("v", "SELECT id, payload FROM t", ViewRefreshMode::Async)
            .unwrap();
        (dir, db, t, view)
    };
    let insert = |db: &Database, t: TableId, ids: std::ops::Range<i64>| {
        let mut txn = db.begin_txn();
        for id in ids {
            txn.insert(t, vec![Value::Int64(id), Value::VarChar("x".repeat(1000))])
                .unwrap();
        }
        txn.commit().unwrap()
    };

    // Another holder takes nearly all of the budget, as a session's temp tables would.
    const LIMIT: u64 = 64 << 20;
    let (dir, db, t, view) = open("async_view_shared_spill", LIMIT);
    // Hold the worker just before its step, so the commit itself can still spill.
    let (at_step, step_reached) = std::sync::mpsc::channel();
    let (go, wait_go) = std::sync::mpsc::channel::<()>();
    view.set_test_async_step_hook(Box::new(move |_| {
        at_step.send(()).unwrap();
        wait_go.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    let ts = insert(&db, t, 0..200);
    step_reached.recv_timeout(Duration::from_secs(10)).unwrap();
    let (blocker, _file) = db.spill_manager().create_temp_pax_file(0).unwrap();
    let free = LIMIT - db.spill_manager().active_spill_bytes();
    blocker.try_reserve_spill_bytes(free - 4096).unwrap();
    let pressure = view.observe_pressure();
    go.send(()).unwrap();
    let (phase, resume) = pressure.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(phase, "spill");
    assert!(view.last_error().is_none(), "{:?}", view.last_error());
    drop(blocker);
    drop(_file);
    resume.send(()).unwrap();
    assert!(
        db.wait_for_view_commit_ts("v", ts, Some(Duration::from_secs(10)))
            .unwrap(),
        "applied={} err={:?}",
        view.applied_commit_ts(),
        view.last_error()
    );
    assert!(view.last_error().is_none(), "{:?}", view.last_error());
    assert_eq!(view.materialize_rows().unwrap().len(), 200);
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);

    // With nobody else holding spill, waiting cannot help: the view reports the error.
    let (dir, db, t, view) = open("async_view_own_spill", 256 << 10);
    insert(&db, t, 0..2000);
    let deadline = Instant::now() + Duration::from_secs(10);
    while view.last_error().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        view.last_error()
            .is_some_and(|e| e.contains("spill limit exceeded")),
        "{:?}",
        view.last_error()
    );
    drop(view);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The high ID bit routes a table or index to the session temp store, and the ID below it and the
/// one before belong to system tables, so no permanent allocation path may hand them out.
#[test]
fn permanent_table_and_index_ids_stop_below_the_reserved_ones() {
    let limit = TableId::FUNCTIONS.0;
    let mut next = limit - 1;
    assert_eq!(
        super::catalog::take_permanent_id(&mut next, "table").unwrap(),
        limit - 1
    );
    assert!(matches!(
        super::catalog::take_permanent_id(&mut next, "table"),
        Err(Error::InvalidSchema(m)) if m == "table IDs have been exhausted"
    ));
    assert_eq!(next, limit);

    let dir = stage3_test_dir("permanent_id_ceiling");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let cols = || vec![ColumnDef::new("a", crate::DataType::Int64, false)];
    {
        let mut cat = db.catalog.write().unwrap();
        cat.next_table_id = limit - 1;
        cat.next_index_id = limit - 1;
    }
    let last = db.create_table("last", cols()).unwrap();
    assert!(!last.is_temp() && !last.is_system());
    assert!(db.create_table("over", cols()).is_err());
    let index = db.create_index("last_a", last, vec![0], false).unwrap();
    assert!(!index.is_temp());
    assert!(db.create_index("last_a2", last, vec![0], false).is_err());
    // A failed allocation reserves nothing: here the index IDs run out first.
    db.catalog.write().unwrap().next_table_id = 100;
    let spec = vec![("over_a".to_string(), vec![0], false, false)];
    assert!(db.create_table_with_indexes("over", cols(), spec).is_err());
    assert_eq!(db.catalog.read().unwrap().next_table_id, 100);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Checking a definition can be cancelled at any time. That must not look like a wrong schema.
#[test]
fn a_cancelled_check_of_a_view_or_trigger_says_so() {
    use crate::exec::stop::{Cancellation, cancellable};
    let dir = std::env::temp_dir().join(format!("fdb_cancelled_check_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
    let mut session = crate::SqlSession::new(Arc::clone(&db));
    for sql in [
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT)",
        "CREATE VIEW low AS SELECT id, n FROM t WHERE n IN (SELECT id FROM t)",
        "CREATE VIEW checked AS SELECT id, n FROM t WHERE n > 1 WITH CHECK OPTION",
        "CREATE VIEW fired AS SELECT l.id, c.n FROM low l JOIN checked c ON l.id = c.id",
        "CREATE TRIGGER g INSTEAD OF DELETE ON fired FOR EACH ROW
         BEGIN DELETE FROM t WHERE id = OLD.id; END",
    ] {
        session
            .execute(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let statement = Arc::new(Cancellation::default());
    statement.cancel();
    let entries = db.catalog.read().unwrap().ordinary_views.clone();
    let mut cancelled = 0;
    for entry in &entries {
        let mut results = vec![cancellable(Some(&statement), || {
            crate::sql::binder::validate_ordinary_view(&db, entry)
        })];
        for trigger in &entry.triggers {
            results.push(cancellable(Some(&statement), || {
                crate::sql::binder::validate_trigger(&db, entry, trigger)
            }));
        }
        for result in results {
            match result {
                // It did not look.
                Ok(()) => {}
                Err(Error::Cancelled) => cancelled += 1,
                Err(err) => panic!("{}: {err:?}", entry.name),
            }
        }
    }
    assert!(cancelled > 0);
    drop((session, db));
    std::fs::remove_dir_all(dir).unwrap();
}
