//! Faults and races at every step of a view checkpoint, of CREATE and of DROP.

use super::*;
use crate::dbsp::checkpoint::{CheckpointStep, ViewManifest, at_checkpoint_step};
use crate::exec::stop;
use crate::{SqlResult, SqlSession};
use std::sync::mpsc::channel;

const SUMS: &str = "SELECT k, SUM(v) AS s FROM a GROUP BY k";

fn config() -> DbConfig {
    let mut config = DbConfig::default();
    config.exec.view_checkpoint_delta_bytes = 0;
    config
}

fn setup(name: &str) -> (PathBuf, Arc<Database>, TableId) {
    let dir = std::env::temp_dir().join(format!("fdb_vckpt_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    let a = db
        .create_table(
            "a",
            vec![
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    for v in 1..=3 {
        insert(&db, a, v);
    }
    (dir, db, a)
}

fn insert(db: &Database, table: TableId, v: i64) -> u64 {
    let mut txn = db.begin_txn();
    txn.insert(table, vec![Value::Int64(v % 2), Value::Int64(v)])
        .unwrap();
    txn.commit().unwrap()
}

fn reopen(dir: &Path, db: Arc<Database>) -> Arc<Database> {
    assert!(Arc::into_inner(db).is_some(), "still shared");
    Arc::new(Database::open(dir, config()).unwrap())
}

/// `SUM(v)` over all groups of the view, which every commit changes.
fn total(db: &Database, view: &str) -> i64 {
    db.get_view(view)
        .unwrap()
        .materialize_rows()
        .unwrap()
        .iter()
        .map(|row| match row[1] {
            Value::Int64(v) => v,
            ref other => panic!("{other:?}"),
        })
        .sum()
}

fn injected() -> Error {
    Error::Io(std::io::Error::other("injected"))
}

fn run_files(db: &Database, id: ViewId) -> Vec<String> {
    let dir = db.dir.join(format!("views/v_{}", id.0));
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

/// Whichever step fails, the view keeps working, one complete checkpoint stays current, the pin
/// does not move ahead of it, and both a retry and a reopen succeed.
#[test]
fn a_failure_at_any_step_leaves_one_complete_checkpoint() {
    for step in [
        CheckpointStep::WriteRun,
        CheckpointStep::WriteManifest,
        CheckpointStep::Publish,
        CheckpointStep::SyncDir,
    ] {
        for retry in [false, true] {
            let (dir, db, a) = setup("steps");
            let view = db
                .create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
                .unwrap();
            let id = view.view_id();
            drop(view);
            let old = db.view_checkpoint_commit_ts("g").unwrap();
            let files = run_files(&db, id);
            insert(&db, a, 10);
            at_checkpoint_step(step, || Err(injected()));
            assert!(matches!(db.checkpoint_view("g"), Err(Error::Io(_))));
            assert_eq!(db.view_checkpoint_commit_ts("g").unwrap(), old);
            assert_eq!(db.cdc.test_view_pins(id), (None, old));
            let after = run_files(&db, id);
            if step == CheckpointStep::SyncDir {
                // Either manifest may be the durable one, so both sets of runs are there.
                assert!(after.len() > files.len() && files.iter().all(|f| after.contains(f)));
            } else {
                assert_eq!(after, files, "{step:?}");
            }
            assert_eq!(db.stats().view_checkpoints.failures, 1);
            // A failed pass must not let the WAL go.
            at_checkpoint_step(step, || Err(injected()));
            let wal = db.wal.current_lsn();
            assert!(db.checkpoint().is_err());
            assert!(db.wal.current_lsn() >= wal);
            insert(&db, a, 20);
            assert_eq!(total(&db, "g"), 36);
            if retry {
                assert_eq!(db.checkpoint_view("g").unwrap(), db.latest_commit_ts());
                assert_eq!(run_files(&db, id).len(), files.len(), "{step:?}");
            }
            let db = reopen(&dir, db);
            let stats = db.stats().view_recovery;
            assert_eq!((stats.restored, stats.base_scans), (1, 0), "{step:?}");
            assert_eq!(total(&db, "g"), 36);
            assert_eq!(run_files(&db, id).len(), files.len(), "orphans are gone");
            insert(&db, a, 30);
            assert_eq!(total(&db, "g"), 66);
            a4_cleanup(dir, db);
        }
    }
}

/// A parent's checkpoint never passes one of its children's, also when the child's fails.
#[test]
fn a_parent_is_not_published_past_a_child_that_failed() {
    let (dir, db, a) = setup("parent_child");
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("c", "SELECT s, k FROM g", ViewRefreshMode::Sync)
        .unwrap();
    insert(&db, a, 10);
    let old = db.view_checkpoint_commit_ts("g").unwrap();
    // The child is written first, so the fault hits it.
    at_checkpoint_step(CheckpointStep::Publish, || Err(injected()));
    assert!(db.checkpoint_view("g").is_err());
    assert_eq!(db.view_checkpoint_commit_ts("c").unwrap(), old);
    assert_eq!(db.view_checkpoint_commit_ts("g").unwrap(), old);
    let cut = db.checkpoint_view("g").unwrap();
    assert_eq!(db.view_checkpoint_commit_ts("c").unwrap(), Some(cut));
    a4_cleanup(dir, db);
}

/// Commits, reads and other DDL go on while a checkpoint is being written, and the checkpoint
/// still holds exactly the state of its own cut.
#[test]
fn commits_finish_while_a_checkpoint_is_written() {
    // With `unsaved`, the dependent that appears meanwhile has no checkpoint yet, so the pass
    // has to start over and take it along. Otherwise its own is newer than this cut.
    for unsaved in [false, true] {
        let (dir, db, a) = setup("paused");
        db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
            .unwrap();
        let cut = insert(&db, a, 10);
        let (paused, waiting) = channel();
        let (resume, go) = channel::<()>();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                at_checkpoint_step(CheckpointStep::WriteRun, move || {
                    paused.send(()).unwrap();
                    go.recv_timeout(Duration::from_secs(20)).unwrap();
                    Ok(())
                });
                db.checkpoint_view("g").unwrap()
            });
            waiting.recv_timeout(Duration::from_secs(20)).unwrap();
            insert(&db, a, 100);
            assert_eq!(total(&db, "g"), 116);
            db.create_table("other", vec![ColumnDef::new("x", DataType::Int64, false)])
                .unwrap();
            if unsaved {
                at_checkpoint_step(CheckpointStep::WriteRun, || {
                    Err(Error::MemoryLimitExceeded {
                        requested: 2,
                        limit: 1,
                        scope: crate::error::MemoryLimitScope::Global,
                    })
                });
            }
            db.create_materialized_view("c", "SELECT k, s FROM g", ViewRefreshMode::Sync)
                .unwrap();
            insert(&db, a, 1000);
            resume.send(()).unwrap();
            let saved = writer.join().unwrap();
            assert_eq!(saved > cut, unsaved);
            assert!(db.view_checkpoint_commit_ts("c").unwrap() >= Some(saved));
        });
        let db = reopen(&dir, db);
        assert_eq!(db.stats().view_recovery.restored, 2);
        assert_eq!((total(&db, "g"), total(&db, "c")), (1116, 1116));
        a4_cleanup(dir, db);
    }
}

#[test]
fn drop_wins_over_a_checkpoint_in_progress() {
    for mode in [ViewRefreshMode::Sync, ViewRefreshMode::Async] {
        for step in [CheckpointStep::WriteRun, CheckpointStep::WriteManifest] {
            let (dir, db, a) = setup("drop_race");
            let id = {
                let view = db.create_materialized_view("g", SUMS, mode).unwrap();
                view.view_id()
            };
            let ts = insert(&db, a, 10);
            db.wait_for_view_commit_ts("g", ts, Some(Duration::from_secs(10)))
                .unwrap();
            let (paused, waiting) = channel();
            let (resume, go) = channel::<()>();
            std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    at_checkpoint_step(step, move || {
                        paused.send(()).unwrap();
                        go.recv_timeout(Duration::from_secs(20)).unwrap();
                        Ok(())
                    });
                    db.checkpoint_view("g")
                });
                waiting.recv_timeout(Duration::from_secs(20)).unwrap();
                let dropper = scope.spawn(|| db.drop_view("g").unwrap());
                // The name is gone from the registry before the files are.
                let deadline = Instant::now() + Duration::from_secs(20);
                while db.get_view("g").is_some() {
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
                resume.send(()).unwrap();
                assert!(dropper.join().unwrap());
                assert!(writer.join().unwrap().is_err());
            });
            assert_eq!(db.cdc.test_view_pins(id), (None, None));
            assert_eq!(db.cdc.test_view_watermark(id), None);
            assert!(!db.dir.join(format!("views/v_{}", id.0)).exists());
            let db = reopen(&dir, db);
            assert!(db.list_views().is_empty());
            a4_cleanup(dir, db);
        }
    }
}

/// An initial checkpoint that cannot be written fails CREATE before anything is durable. One
/// that only lacks memory is made up for in the background.
#[test]
fn create_survives_or_undoes_a_failed_initial_checkpoint() {
    let (dir, db, a) = setup("initial");
    at_checkpoint_step(CheckpointStep::WriteManifest, || Err(injected()));
    assert!(
        db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
            .is_err()
    );
    assert!(db.list_views().is_empty());
    assert!(db.catalog.read().unwrap().views_catalog.is_empty());
    assert_eq!(db.cdc_stats().min_pinned_commit_ts, None);
    assert_eq!(std::fs::read_dir(dir.join("views")).unwrap().count(), 0);

    at_checkpoint_step(CheckpointStep::WriteRun, || {
        Err(Error::MemoryLimitExceeded {
            requested: 2,
            limit: 1,
            scope: crate::error::MemoryLimitScope::Global,
        })
    });
    let id = {
        let view = db
            .create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
            .unwrap();
        view.view_id()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while db.view_checkpoint_commit_ts("g").unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "{:?}",
            db.stats().view_checkpoints
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        db.cdc.test_view_pins(id).1,
        db.view_checkpoint_commit_ts("g").unwrap()
    );
    insert(&db, a, 10);
    let db = reopen(&dir, db);
    assert_eq!(db.stats().view_recovery.base_scans, 0);
    assert_eq!(total(&db, "g"), 16);
    a4_cleanup(dir, db);
}

/// An upstream checkpointed past the seed of a view being created: the child's own first
/// checkpoint could not be replayed from, so it gets another one.
#[test]
fn a_child_seeded_before_its_parents_checkpoint_gets_a_new_one() {
    let (dir, db, a) = setup("overtaken");
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    let shared = Arc::downgrade(&db);
    *db.test_seed_register_hook.lock().unwrap() = Some(Box::new(move |round| {
        if round == 0 {
            let db = shared.upgrade().unwrap();
            insert(&db, a, 10);
            db.checkpoint_view("g").unwrap();
        }
    }));
    db.create_materialized_view("c", "SELECT k, s FROM g", ViewRefreshMode::Sync)
        .unwrap();
    *db.test_seed_register_hook.lock().unwrap() = None;
    let deadline = Instant::now() + Duration::from_secs(20);
    while db.view_checkpoint_commit_ts("c").unwrap().is_none() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        db.view_checkpoint_commit_ts("c").unwrap() >= db.view_checkpoint_commit_ts("g").unwrap()
    );
    insert(&db, a, 20);
    let db = reopen(&dir, db);
    assert_eq!(db.stats().view_recovery.base_scans, 0);
    assert_eq!((total(&db, "g"), total(&db, "c")), (36, 36));
    a4_cleanup(dir, db);
}

/// The log must be durable up to a checkpoint's cut even when commits do not sync.
#[test]
fn a_checkpoint_syncs_the_wal_it_depends_on() {
    let dir = std::env::temp_dir().join(format!("fdb_vckpt_fence_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut cfg = config();
    cfg.sync_on_commit = false;
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    let a = db
        .create_table(
            "a",
            vec![
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("v", DataType::Int64, false),
            ],
        )
        .unwrap();
    insert(&db, a, 1);
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    assert!(db.wal.durable_lsn() >= db.wal.current_lsn(), "CREATE");
    insert(&db, a, 2);
    let lsn = db.wal.current_lsn();
    assert!(db.wal.durable_lsn() < lsn);
    db.checkpoint_view("g").unwrap();
    assert!(db.wal.durable_lsn() >= lsn);
    assert!(db.drop_view("g").unwrap());
    assert!(db.wal.durable_lsn() >= db.wal.current_lsn(), "DROP");
    a4_cleanup(dir, db);
}

/// Restoring validates every slot before it installs any, and gives back what it took.
#[test]
fn a_damaged_last_run_releases_everything_the_open_acquired() {
    let (dir, db, _) = setup("release");
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    let id = db.get_view("g").unwrap().view_id();
    let last = run_files(&db, id)
        .into_iter()
        .rfind(|n| n.starts_with("run_"))
        .unwrap();
    let path = db.dir.join(format!("views/v_{}/{last}", id.0));
    drop(db);
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    for _ in 0..3 {
        let err = Database::open(&dir, config()).err().unwrap();
        assert!(matches!(err, Error::ViewCheckpointCorrupt { .. }), "{err}");
    }
    std::fs::write(&path, &bytes).unwrap();
    let db = Database::open(&dir, config()).unwrap();
    assert_eq!(total(&db, "g"), 6);
    assert_eq!(db.memory_mgr.olap_used_bytes(), 0);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Views whose frames could not be projected are computed from the tables, without touching the
/// WAL the frames are still in. A later open projects them from there.
#[test]
fn an_unprojected_wal_tail_reseeds_and_keeps_the_wal() {
    let (dir, db, a) = setup("unprojected");
    drop(db);
    let cfg = config();
    let db = Database::open(&dir, cfg.clone()).unwrap();
    db.update_cdc_config(|cdc| cdc.segment_size_bytes = 1024)
        .unwrap();
    for (name, mode) in [("g", ViewRefreshMode::Sync), ("h", ViewRefreshMode::Async)] {
        db.create_materialized_view(name, SUMS, mode).unwrap();
    }
    for v in 0..20 {
        insert(&db, a, v * 100);
    }
    let frames = db.cdc.last_commit_ts();
    // Two commits are durable, but the process dies before their frames are written. The first
    // frame fits the segment its commit prepared, the second needs another one.
    let mut lost = 0;
    for _ in 0..2 {
        *db.test_before_cdc_append_hook.lock().unwrap() = Some(Box::new(|_| Ok(false)));
        let mut txn = db.begin_txn();
        for v in 0..200 {
            txn.insert(a, vec![Value::Int64(v), Value::Int64(1)])
                .unwrap();
        }
        lost = txn.commit().unwrap();
    }
    let sum = 6 + 19_000 + 400;
    assert_eq!(total(&db, "g"), sum);
    let next = db.cdc.test_next_segment_path();
    drop(db);
    std::fs::create_dir(&next).unwrap();

    let db = Database::open(&dir, cfg.clone()).unwrap();
    assert!(db.cdc.requires_wal_repair());
    let stats = db.stats().view_recovery;
    assert_eq!((stats.restored, stats.reseeded_unprojected_wal), (0, 2));
    assert_eq!((total(&db, "g"), total(&db, "h")), (sum, sum));
    // The tail stays in the WAL through a checkpoint. The view goes on.
    db.checkpoint().unwrap();
    let mut txn = db.begin_txn();
    txn.insert(a, vec![Value::Int64(1), Value::Int64(5)])
        .unwrap();
    assert!(matches!(
        txn.commit(),
        Err(Error::CommittedWithDegradedCdc { .. })
    ));
    assert_eq!(total(&db, "g"), sum + 5);
    drop(db);

    std::fs::remove_dir(&next).unwrap();
    let db = Database::open(&dir, cfg).unwrap();
    assert!(!db.cdc.is_degraded());
    assert_eq!(db.cdc.last_commit_ts(), lost + 1);
    assert!(lost > frames);
    let stats = db.stats().view_recovery;
    assert_eq!((stats.restored, stats.base_scans), (2, 0));
    db.wait_for_view_commit_ts("h", lost + 1, Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!((total(&db, "g"), total(&db, "h")), (sum + 5, sum + 5));
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// A definition the catalog cannot vouch for fails the open. It is never skipped.
#[test]
fn an_inconsistent_view_catalog_fails_the_open() {
    type Damage = fn(&mut Vec<ViewCatalogEntry>);
    let cases: &[(&str, Damage)] = &[
        ("used twice", |v| v[1].name = v[0].name.clone()),
        ("a table has the same name", |v| v[0].name = "a".into()),
        ("after the last commit", |v| {
            v[0].created_at_commit_ts = u64::MAX;
        }),
        ("does not precede it", |v| {
            v[0].source_view_ids = vec![v[1].view_id];
        }),
        ("table id 99", |v| v[0].source_table_ids = vec![TableId(99)]),
        ("table 'g' not found", |v| v[1].source_view_ids.clear()),
        ("does not list", |v| v[0].table_bindings.clear()),
        ("columns of table", |v| {
            v[0].table_bindings[0].visible_columns = 9;
        }),
        ("output columns", |v| v[0].output_names.push("x".into())),
        ("must be a query", |v| {
            v[0].sql_definition = "DROP TABLE a".into();
        }),
        ("single query", |v| {
            v[0].sql_definition.push_str("; SELECT 1 AS one");
        }),
        ("reads other tables", |v| v[0].source_table_ids.clear()),
        ("another definition", |v| {
            v[0].sql_definition = v[0].sql_definition.replace("SUM", "MIN");
        }),
    ];
    let (dir, db, _) = setup("catalog");
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("c", "SELECT k, s FROM g", ViewRefreshMode::Sync)
        .unwrap();
    db.checkpoint().unwrap();
    assert!(Arc::into_inner(db).is_some());
    let bad = dir.with_extension("bad");
    for (reason, damage) in cases {
        let _ = std::fs::remove_dir_all(&bad);
        copy_dir(&dir, &bad);
        let db = Database::open(&bad, config()).unwrap();
        damage(&mut db.catalog.write().unwrap().views_catalog);
        db.persist_catalog().unwrap();
        drop(db);
        let err = Database::open(&bad, config())
            .err()
            .expect(reason)
            .to_string();
        assert!(err.contains(reason), "{reason}: {err}");
    }
    std::fs::remove_dir_all(&bad).unwrap();
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    assert_eq!(db.stats().view_recovery.restored, 2);
    a4_cleanup(dir, db);
}

/// An update of fdb can compute the same view with another circuit. The saved state is of no use then,
/// but the tables have everything.
#[test]
fn a_view_that_another_build_saved_is_computed_again() {
    let (dir, db, a) = setup("other_layout");
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("c", "SELECT k, s FROM g", ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("later", SUMS, ViewRefreshMode::Async)
        .unwrap();
    db.checkpoint().unwrap();
    let ids = ["g", "later"].map(|view| db.get_view(view).unwrap().view_id());
    // Whether the log has more than the checkpoint, or nothing has changed since.
    let mut db = db;
    for expected in [6, 16] {
        assert!(Arc::into_inner(db).is_some());
        for id in ids {
            let path = dir.join(format!("views/v_{}/manifest.current", id.0));
            let mut saved = ViewManifest::decode(&std::fs::read(&path).unwrap()).unwrap();
            saved.layout.push(0);
            std::fs::write(&path, saved.encode()).unwrap();
        }
        db = Arc::new(Database::open(&dir, config()).unwrap());
        let stats = db.stats().view_recovery;
        assert_eq!(
            (stats.reseeded_other_layout, stats.reseeded_no_checkpoint),
            (2, 0)
        );
        for view in ["g", "c", "later"] {
            assert_eq!(total(&db, view), expected, "{view}");
        }
        // They are saved again, and restored like any other view.
        db.checkpoint().unwrap();
        db = reopen(&dir, db);
        let stats = db.stats().view_recovery;
        assert_eq!((stats.restored, stats.base_scans), (3, 0));
        for view in ["g", "c", "later"] {
            assert_eq!(total(&db, view), expected, "{view}");
        }
        let head = insert(&db, a, 10);
        db.wait_for_view_commit_ts("later", head, None).unwrap();
    }
    a4_cleanup(dir, db);
}

/// An update of fdb can also need fewer tables for the same view, if it removes a join that changes nothing.
#[test]
fn a_view_that_another_build_read_from_more_tables_is_computed_again() {
    let (dir, db, a) = setup("more_tables");
    let b = db
        .create_table("b", vec![ColumnDef::new("k", DataType::Int64, false)])
        .unwrap();
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("later", SUMS, ViewRefreshMode::Async)
        .unwrap();
    db.checkpoint().unwrap();
    for view in &mut db.catalog.write().unwrap().views_catalog {
        view.source_table_ids.push(b);
    }
    db.persist_catalog().unwrap();
    let entries = db.catalog.read().unwrap().views_catalog.clone();
    assert!(Arc::into_inner(db).is_some());
    for entry in entries {
        let path = dir.join(format!("views/v_{}/manifest.current", entry.view_id.0));
        let mut saved = ViewManifest::decode(&std::fs::read(&path).unwrap()).unwrap();
        saved.definition.clear();
        entry.encode(&mut saved.definition);
        saved.layout.push(0);
        std::fs::write(&path, saved.encode()).unwrap();
    }
    let db = Arc::new(Database::open(&dir, config()).unwrap());
    assert_eq!(db.stats().view_recovery.reseeded_other_layout, 2);
    assert_eq!((total(&db, "g"), total(&db, "later")), (6, 6));
    let head = insert(&db, a, 10);
    db.wait_for_view_commit_ts("later", head, None).unwrap();
    db.checkpoint().unwrap();
    // From now on, their state is restored, although the catalog still lists both tables.
    let db = reopen(&dir, db);
    let stats = db.stats().view_recovery;
    assert_eq!((stats.restored, stats.base_scans), (2, 0));
    assert_eq!((total(&db, "g"), total(&db, "later")), (16, 16));
    db.drop_view("later").unwrap();
    db.drop_view("g").unwrap();
    db.drop_table("b").unwrap();
    a4_cleanup(dir, db);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A DROP that cannot be logged changes nothing. One whose log record may be lost keeps the
/// files and the history a reopen would need.
#[test]
fn a_failed_drop_is_either_undone_or_recoverable() {
    let (dir, db, a) = setup("failed_drop");
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    let id = db.get_view("g").unwrap().view_id();
    assert!(
        db.views
            .begin_drop("g", |_| Err::<(), _>(injected()))
            .is_err()
    );
    insert(&db, a, 10);
    assert_eq!(total(&db, "g"), 16);

    *db.wal.test_sync_hook.lock().unwrap() =
        Some(Box::new(|| Err(std::io::Error::other("injected"))));
    assert!(db.drop_view("g").is_err());
    assert!(db.get_view("g").is_none());
    assert!(db.cdc.test_view_pins(id).1.is_some());
    assert!(!run_files(&db, id).is_empty());
    assert!(db.needs_recovery());
    let create = db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync);
    assert!(matches!(
        create,
        Err(Error::RecoveryRequired(RecoveryCause::PriorSyncFailure))
    ));
    drop(create);
    let db = reopen(&dir, db);
    // The log had the record. The name is free and the new view gets its own ID.
    let next = {
        let view = db
            .create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
            .unwrap();
        view.view_id()
    };
    assert!(next > id);
    let db = reopen(&dir, db);
    assert_eq!(db.get_view("g").unwrap().view_id(), next);
    assert_eq!(total(&db, "g"), 16);
    assert!(run_files(&db, id).is_empty());
    a4_cleanup(dir, db);
}

/// History goes as soon as the last checkpoint that needs it is replaced. If that cannot be
/// recorded, it stays and the checkpoint stands.
#[test]
fn a_checkpoint_releases_exactly_the_history_before_it() {
    let dir = std::env::temp_dir().join(format!("fdb_vckpt_gc_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config();
    let db = Arc::new(Database::open(&dir, cfg).unwrap());
    // Every commit gets a segment of its own.
    db.update_cdc_config(|cdc| cdc.segment_size_bytes = 1024)
        .unwrap();
    let columns = vec![
        ColumnDef::new("k", DataType::Int64, false),
        ColumnDef::new("v", DataType::Int64, false),
        ColumnDef::new("pad", DataType::VarChar, false),
    ];
    let a = db.create_table("a", columns).unwrap();
    let commit = || {
        let mut txn = db.begin_txn();
        let pad = Value::VarChar("p".repeat(1500));
        txn.insert(a, vec![Value::Int64(1), Value::Int64(1), pad])
            .unwrap();
        txn.commit().unwrap()
    };
    commit();
    db.create_materialized_view("g", SUMS, ViewRefreshMode::Sync)
        .unwrap();
    db.create_materialized_view("h", SUMS, ViewRefreshMode::Async)
        .unwrap();
    let start = db.view_checkpoint_commit_ts("g").unwrap();
    for _ in 0..4 {
        commit();
    }
    let floor = || db.cdc.min_available_commit_ts();
    let head = commit();
    db.wait_for_view_commit_ts("h", head, None).unwrap();
    // The worker is done with it all, the checkpoints are not.
    assert!(floor() <= start.unwrap() + 1);
    db.checkpoint_view("g").unwrap();
    assert!(floor() <= start.unwrap() + 1);
    db.cdc.test_fail_next_manifest_write(injected());
    assert_eq!(db.checkpoint_view("h").unwrap(), head);
    assert!(floor() <= start.unwrap() + 1);
    commit();
    let last = commit();
    assert_eq!(floor(), head + 1, "rotation collected what nobody needs");
    db.wait_for_view_commit_ts("h", last, None).unwrap();
    db.checkpoint_view("h").unwrap();
    assert_eq!(floor(), head + 1);
    db.checkpoint_view("g").unwrap();
    // The active segment is never collected.
    assert_eq!(floor(), last);
    a4_cleanup(dir, db);
}

/// Restored spines have room reserved for their first in-memory runs, like any other.
#[test]
fn publication_after_a_restore_allocates_nothing() {
    let (dir, db, a) = setup("allocs");
    for (name, sql) in [("linear", "SELECT v, k FROM a WHERE v > 0"), ("g", SUMS)] {
        db.create_materialized_view(name, sql, ViewRefreshMode::Sync)
            .unwrap();
        db.checkpoint().unwrap();
    }
    let db = reopen(&dir, db);
    reset_stage3_alloc_probe(&db);
    for v in 10..20 {
        insert(&db, a, v);
    }
    assert_eq!(stage3_alloc_probe(&db), (0, 10));
    a4_cleanup(dir, db);
}

#[test]
fn limit_checkpoint_reseeds_exhausted_prefix_and_child() {
    for step in [
        CheckpointStep::WriteRun,
        CheckpointStep::WriteManifest,
        CheckpointStep::Publish,
        CheckpointStep::SyncDir,
    ] {
        let (dir, db, a) = setup("limit_steps");
        db.set_test_topk_spare(0);
        let mut txn = db.begin_txn();
        let ids = (0..3000)
            .map(|i| {
                txn.insert(a, vec![Value::Int64(0), Value::Int64(-1 - i)])
                    .unwrap()
            })
            .collect::<Vec<_>>();
        txn.commit().unwrap();
        db.create_materialized_view(
            "p",
            "SELECT k,v FROM a ORDER BY v LIMIT 2",
            ViewRefreshMode::Sync,
        )
        .unwrap();
        db.create_materialized_view("c", "SELECT k,v FROM p", ViewRefreshMode::Sync)
            .unwrap();
        // Reads the table itself, so it does not need the rows of the other view.
        db.create_materialized_view("a_async", "SELECT k,v FROM p", ViewRefreshMode::Async)
            .unwrap();
        db.checkpoint_view("a_async").unwrap();
        let mut txn = db.begin_txn();
        for id in ids {
            assert!(txn.delete(a, id).unwrap());
        }
        txn.commit().unwrap();
        assert_eq!(total(&db, "c"), 3);
        assert_eq!(db.stats().view_seeds.commit_refills, 1);
        at_checkpoint_step(step, || Err(injected()));
        assert!(db.checkpoint_view("p").is_err());
        let db = reopen(&dir, db);
        assert_eq!(db.stats().view_seeds.replay_refills, 1, "{step:?}");
        let recovery = db.stats().view_recovery;
        assert_eq!(recovery.reseeded_upstream, 1, "{step:?} {recovery:?}");
        let head = db.latest_commit_ts();
        db.wait_for_view_commit_ts("a_async", head, None).unwrap();
        assert_eq!(total(&db, "a_async"), 3);
        assert_eq!(total(&db, "p"), 3);
        assert_eq!(total(&db, "c"), 3);
        insert(&db, a, -10);
        assert_eq!(total(&db, "c"), -9);
        a4_cleanup(dir, db);
    }
}

#[test]
fn failed_commit_discards_prepared_limit_refill() {
    let (dir, db, a) = setup("limit_abort");
    db.set_test_topk_spare(0);
    db.create_materialized_view(
        "p",
        "SELECT k,v FROM a ORDER BY v LIMIT 1",
        ViewRefreshMode::Sync,
    )
    .unwrap();
    let mut txn = db.begin_txn();
    txn.delete(a, RowId(1)).unwrap();
    let fault = super::failed_log_writes::fail_write(&db.wal, 0);
    assert!(txn.commit().is_err());
    assert!(fault.came());
    assert_eq!(db.stats().view_seeds.commit_refills, 1);
    assert_eq!(total(&db, "p"), 1);
    let mut txn = db.begin_txn();
    assert!(txn.delete(a, RowId(1)).unwrap());
    txn.commit().unwrap();
    assert_eq!(total(&db, "p"), 2);
    a4_cleanup(dir, db);
}

/// The next commit reads the table for its view while the one before has changed the view but is not
/// visible yet. It must still read the table as of that commit.
#[test]
fn a_refill_sees_the_commit_that_is_just_being_published() {
    let (dir, db, a) = setup("limit_published");
    db.set_test_topk_spare(0);
    let view = db
        .create_materialized_view(
            "p",
            "SELECT k,v FROM a ORDER BY v LIMIT 1",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    let (paused, is_paused) = channel();
    let (release, is_released) = channel::<()>();
    view.set_test_publication_hook(Box::new(move || {
        paused.send(()).unwrap();
        is_released.recv_timeout(Duration::from_secs(10)).unwrap();
    }));
    let delete = |id: u64| {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let mut txn = db.begin_txn();
            assert!(txn.delete(a, RowId(id)).unwrap());
            txn.commit().unwrap();
        })
    };
    let first = delete(1);
    is_paused.recv_timeout(Duration::from_secs(10)).unwrap();
    let second = delete(2);
    std::thread::sleep(Duration::from_millis(200));
    release.send(()).unwrap();
    first.join().unwrap();
    second.join().unwrap();
    assert_eq!(db.stats().view_seeds.commit_refills, 2);
    assert_eq!(total(&db, "p"), 3);
    drop(view);
    a4_cleanup(dir, db);
}

/// A checkpoint that says that rows were left out, but has fewer than the view needs, is damaged.
#[test]
fn a_damaged_limit_checkpoint_names_its_view() {
    let (dir, db, _) = setup("limit_short");
    db.set_test_topk_spare(0);
    db.create_materialized_view(
        "p",
        "SELECT k,v FROM a ORDER BY v LIMIT 5",
        ViewRefreshMode::Sync,
    )
    .unwrap();
    db.checkpoint().unwrap();
    let id = db.get_view("p").unwrap().view_id();
    assert!(Arc::into_inner(db).is_some());
    let path = dir.join(format!("views/v_{}/manifest.current", id.0));
    let mut saved = ViewManifest::decode(&std::fs::read(&path).unwrap()).unwrap();
    assert!(saved.partial.is_empty());
    saved.partial = (saved.slots.iter().map(|&(slot, _)| slot))
        .filter(|slot| slot.role == crate::dbsp::ops::SlotRole::TopK)
        .collect();
    assert_eq!(saved.partial.len(), 1);
    std::fs::write(&path, saved.encode()).unwrap();
    match Database::open(&dir, config()).map(|_| ()) {
        Err(Error::ViewCheckpointCorrupt { view, .. }) => assert_eq!(view, "p"),
        other => panic!("{other:?}"),
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Whatever happens while a view reads its next rows after a commit, its rows stay right, and the commit
/// succeeds.
#[test]
fn an_early_limit_read_can_be_overtaken_or_fail() {
    type Act = fn(&Arc<Database>, TableId);
    let acts: [(&str, Act, u64); 6] = [
        // Another commit needs more rows than are left, and reads the table itself.
        (
            "refill",
            |db, a| {
                let mut txn = db.begin_txn();
                for id in 3..=8 {
                    assert!(txn.delete(a, RowId(id)).unwrap());
                }
                txn.commit().unwrap();
            },
            1,
        ),
        // More changes than are kept for the read.
        (
            "many",
            |db, a| {
                for from in [0, 20_000] {
                    let mut txn = db.begin_txn();
                    for v in from..from + 20_000 {
                        txn.insert(a, vec![Value::Int64(0), Value::Int64(-v)])
                            .unwrap();
                    }
                    txn.commit().unwrap();
                }
            },
            0,
        ),
        ("drop view", |db, _| assert!(db.drop_view("p").unwrap()), 0),
        (
            "drop index",
            |db, _| {
                SqlSession::new(Arc::clone(db))
                    .execute("DROP INDEX by_v")
                    .unwrap();
            },
            0,
        ),
        ("panic", |_, _| panic!("injected"), 0),
        (
            "cancel",
            |_, _| stop::statement().expect("has a token").cancel(),
            0,
        ),
    ];
    for (name, act, refills) in acts {
        let (dir, db, a) = setup("early_limit_acts");
        for i in 4..=40 {
            insert(&db, a, i);
        }
        let mut session = SqlSession::new(Arc::clone(&db));
        session.execute("CREATE INDEX by_v ON a (v)").unwrap();
        db.set_test_topk_spare(3);
        db.create_materialized_view(
            "p",
            "SELECT k,v FROM a ORDER BY v LIMIT 2",
            ViewRefreshMode::Sync,
        )
        .unwrap();
        let other = Arc::clone(&db);
        *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || act(&other, a)));
        session.set_cancel_token(Some(crate::CancelToken::new()));
        session.execute("DELETE FROM a WHERE v <= 2").unwrap();
        session.set_cancel_token(None);
        assert!(
            db.test_view_seed_hook.lock().unwrap().is_none(),
            "{name}: nothing was read after the commit"
        );
        assert_eq!(db.stats().view_seeds.commit_refills, refills, "{name}");
        let check = |db: &Arc<Database>| {
            let mut session = SqlSession::new(Arc::clone(db));
            let SqlResult::Query { rows, .. } = session
                .execute("SELECT k, v FROM a ORDER BY v LIMIT 2")
                .unwrap()
            else {
                panic!("no rows")
            };
            let values: Vec<i64> = (rows.iter())
                .map(|row| match row[1] {
                    Value::Int64(v) => v,
                    ref other => panic!("{other:?}"),
                })
                .collect();
            assert_eq!(total(db, "p"), values.iter().sum::<i64>(), "{name}");
            values[0]
        };
        let has_view = db.get_view("p").is_some();
        assert_eq!(has_view, name != "drop view");
        // Each deletes the first row, so that the view needs its next ones.
        for _ in 0..if has_view { 12 } else { 0 } {
            let first = check(&db);
            session
                .execute(&format!("DELETE FROM a WHERE v = {first}"))
                .unwrap();
        }
        drop(session);
        let db = reopen(&dir, db);
        if has_view {
            check(&db);
        }
        a4_cleanup(dir, db);
    }
}

#[test]
fn early_limit_read_catches_up_without_blocking_writers_or_checkpoint() {
    let (dir, db, a) = setup("early_limit");
    for i in 4..=12 {
        insert(&db, a, i);
    }
    db.set_test_topk_spare(3);
    db.create_materialized_view(
        "p",
        "SELECT k,v FROM a ORDER BY v LIMIT 2",
        ViewRefreshMode::Sync,
    )
    .unwrap();
    let writer = db.clone();
    *db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
        insert(&writer, a, -1);
        writer.checkpoint().unwrap();
    }));
    let mut txn = db.begin_txn();
    txn.delete(a, RowId(1)).unwrap();
    txn.delete(a, RowId(2)).unwrap();
    txn.commit().unwrap();
    assert_eq!(db.stats().view_seeds.post_commit_refills, 1);
    assert_eq!(total(&db, "p"), 2);
    let mut txn = db.begin_txn();
    assert!(txn.delete(a, RowId(3)).unwrap());
    txn.commit().unwrap();
    assert_eq!(total(&db, "p"), 3);
    assert_eq!(db.stats().view_seeds.commit_refills, 0);
    let db = reopen(&dir, db);
    assert_eq!(total(&db, "p"), 3);
    a4_cleanup(dir, db);
}
