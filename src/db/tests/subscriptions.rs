//! Subscriptions that stop between two tables, where no source is involved.

use super::*;
use crate::ingest::{
    RelationId, RelationMapping, ReplicationScope, SubscriptionEntry, SubscriptionState,
};
use crate::{DatabaseId, OnDrop};

const SUB: SubscriptionId = SubscriptionId(1);

fn open(dir: &Path) -> Arc<Database> {
    Arc::new(Database::open(dir, DbConfig::default()).unwrap())
}

/// The names of all tables, sorted.
fn tables(db: &Database) -> Vec<String> {
    let mut tables = db.list_tables();
    tables.sort();
    tables
}

/// Create the copies `a`, `b` and `c` of a subscription.
fn with_copies(db: &Arc<Database>, generation: u64) {
    assert_eq!(db.take_subscription_id().unwrap(), SUB);
    db.change_subscriptions(None, |entries| {
        entries.push(SubscriptionEntry {
            id: SUB,
            name: "sub".into(),
            scope: ReplicationScope::AllTables,
            name_prefix: String::new(),
            source_id: DatabaseId([1; 16]),
            upstream_ids: vec![],
            slot_name: "slot".into(),
            slot_generation: generation,
            state: match generation {
                0 => SubscriptionState::Bootstrapping,
                _ => SubscriptionState::Active,
            },
            ddl_applied_ts: 0,
            relations: vec![],
        });
        Ok(())
    })
    .unwrap();
    for (i, name) in ["a", "b", "c"].into_iter().enumerate() {
        let mapping = |local_table| RelationMapping {
            source: RelationId::Table(TableId(i as u32 + 1)),
            source_version: 1,
            local_table,
        };
        let caller = DdlCaller::Applier {
            id: SUB,
            update: &|entry, table_id| entry.relations.push(mapping(table_id)),
        };
        let columns = vec![ColumnDef::new("n", DataType::Int64, false)];
        db.create_table_as(name.into(), columns, vec![], caller)
            .unwrap();
    }
}

#[test]
fn dropping_the_copies_continues_after_a_crash_between_two_tables() {
    for generation in [0, 7] {
        let dir = stage3_test_dir(&format!("subscription_drop_{generation}"));
        let db = open(&dir);
        db.create_table("own", vec![ColumnDef::new("n", DataType::Int64, false)])
            .unwrap();
        with_copies(&db, generation);
        db.change_subscriptions(None, |entries| {
            entries[0].state = SubscriptionState::Dropping;
            Ok(())
        })
        .unwrap();
        let update = &|_: &mut SubscriptionEntry, _| {};
        db.drop_table_as("a", DdlCaller::Applier { id: SUB, update }, None)
            .unwrap();

        // The files as they are, without closing the database.
        let copy = dir.with_extension("crash");
        let _ = std::fs::remove_dir_all(&copy);
        crash_copy::crash_copy(&dir, &copy);
        drop(db);

        let db = open(&copy);
        assert_eq!(tables(&db), ["b", "c", "own"]);
        assert_eq!(db.subscription("sub").unwrap().relations.len(), 2);
        // What is left is no complete copy, so it cannot be kept.
        let kept = db.drop_subscription("sub", OnDrop::Keep);
        assert!(matches!(kept, Err(Error::SubscriptionInvalid(_))));
        // An active writer on one of the subscription's tables delays it and changes nothing.
        let writer = db.begin_owned_txn();
        let b_id = db.table_id("b").unwrap();
        db.txn_mgr.mark_table_written(writer.txn_id(), b_id);
        assert!(matches!(
            db.drop_subscription("sub", OnDrop::Drop),
            Err(Error::TransactionsActive(_))
        ));
        assert_eq!(tables(&db), ["b", "c", "own"]);
        drop(writer);

        // An active read-only snapshot does NOT block drop_subscription (FI-27 deferred drops).
        let reader = db.begin_owned_txn();
        let slot = db.drop_subscription("sub", OnDrop::Drop).unwrap().unwrap();
        assert_eq!((&*slot.slot_name, slot.generation), ("slot", generation));
        assert!(slot.error.is_none());
        drop(reader);
        db.checkpoint().unwrap();
        drop(db);
        let db = open(&copy);
        assert_eq!(tables(&db), ["own"]);
        assert!(db.subscription("sub").is_none());
        drop(db);
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::remove_dir_all(&copy).unwrap();
    }
}

#[test]
fn partial_copies_stay_unreadable_after_a_reopen() {
    let dir = stage3_test_dir("subscription_partial");
    let db = open(&dir);
    with_copies(&db, 0);
    drop(db);
    let db = open(&dir);
    for name in ["a", "b", "c"] {
        let id = db.table_id(name).unwrap();
        let read = db.begin_owned_txn().get(id, RowId(1));
        assert!(matches!(read, Err(Error::SubscriptionNotReady(sub)) if sub == "sub"));
        let index = db.create_index(format!("i_{name}"), id, vec![0], false);
        assert!(matches!(index, Err(Error::SubscriptionNotReady(_))));
    }
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_applier_changes_only_its_own_tables() {
    let dir = stage3_test_dir("subscription_applier");
    let db = open(&dir);
    with_copies(&db, 7);
    let id = db.table_id("a").unwrap();
    let insert = |applier: Option<SubscriptionId>| {
        let mut txn = db.begin_owned_txn();
        if let Some(applier) = applier {
            txn.act_as(applier);
        }
        txn.insert(id, vec![Value::Int64(1)])?;
        txn.commit()
    };
    for applier in [None, Some(SubscriptionId(2))] {
        let refused = insert(applier);
        assert!(matches!(
            refused,
            Err(Error::ReplicatedTableReadOnly { .. })
        ));
    }
    insert(Some(SUB)).unwrap();
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_dropped_subscription_leaves_no_position() {
    let dir = stage3_test_dir("subscription_position");
    let db = open(&dir);
    with_copies(&db, 7);
    // A crash between dropping a subscription and its position leaves the first one.
    let names = ["\0subscription/9", "\0subscription/1", "stream"];
    for name in names {
        db.open_position(name).unwrap();
    }
    let left = db.drop_subscription("sub", OnDrop::Keep).unwrap();
    assert_eq!(left.unwrap().slot_name, "slot");
    let positions = db.list_positions(|_| true).unwrap();
    let left: Vec<_> = positions.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(left, ["stream"]);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_drop_with_an_unknown_outcome_is_not_taken_for_applied() {
    let dirs =
        ["source", "copy"].map(|name| stage3_test_dir(&format!("subscription_doubt_{name}")));
    let [source, copy] = dirs.each_ref().map(|dir| open(dir));
    let column = || vec![ColumnDef::new("n", DataType::Int64, false)];
    source.create_table("t", column()).unwrap();
    let from = || Box::new(crate::DatabaseSource::new(Arc::clone(&source)));
    let options = crate::SubscriptionOptions::new(ReplicationScope::AllTables);
    let mut sub = copy.create_subscription("sub", from(), options).unwrap();
    source.drop_table("t").unwrap();
    // As if the log had failed while the table was dropped. In memory it is gone.
    let id = copy.table_id("t").unwrap();
    copy.catalog.write().unwrap().incomplete_drop = Some(id);
    assert!(copy.needs_recovery());
    for _ in 0..2 {
        let step = sub.step(std::time::Duration::ZERO);
        assert!(
            matches!(step, Err(Error::RecoveryRequired(RecoveryCause::Table(table))) if table == id)
        );
    }
    drop(sub);
    let attached = copy.attach_subscription("sub", from());
    assert!(matches!(attached.err(), Some(Error::RecoveryRequired(_))));
    let slot = source.list_cdc_slots().remove(0);
    assert!(slot.acked_commit_ts < source.latest_commit_ts());
    drop(copy);
    let copy = open(&dirs[1]);
    let mut sub = copy.attach_subscription("sub", from()).unwrap();
    sub.step(std::time::Duration::ZERO).unwrap();
    assert!(copy.list_tables().is_empty());
    drop((sub, copy, source));
    for dir in dirs {
        std::fs::remove_dir_all(dir).unwrap();
    }
}
