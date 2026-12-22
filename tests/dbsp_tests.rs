//! Tests for DBSP Z-sets:
//! 1. Abelian group laws & zero-weight elimination for `ZSet`, `IndexedZSet`, `ArrowZSetBatch`
//! 2. DBSP fundamental equivalence (Incremental == Full Recompute) for:
//!    - `Delay`, `Integrate`, `Differentiate` ($I(D(s)) = s$, $D(I(s)) = s$)
//!    - `IncrementalDistinct` (multiplicity 0 -> 1 -> 2 -> 1 -> 0)
//!    - Live GROUP BY `MaterializedView` (`COUNT`, `SUM`, `AVG`, retraction-safe `MIN`/`MAX`)
//!    - Live JOIN `MaterializedView` (bilinear equi-join across inserts/updates/deletes on both tables)
//! 3. Per-step `last_delta()` retraction weights for live DISTINCT, GROUP BY, and JOIN views

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;

use fdb::dbsp::AbelianGroup;
use fdb::{
    ArrowZSetBatch, ColumnDef, DataType, Database, DbConfig, Differentiate, IncrementalDistinct,
    Integrate, MaterializedView, OrdValue, RowTuple, SpineSnapshot, Value, ViewRefreshMode, ZSet,
    values_to_tuple,
};

fn snapshot_to_zset(snap: &SpineSnapshot) -> ZSet<RowTuple> {
    let cancel = AtomicBool::new(false);
    let mut iter = snap.scan_all(&cancel).unwrap();
    let mut out = ZSet::new();
    while let Some((eb, _)) = iter.next_batch().unwrap() {
        let az = ArrowZSetBatch::new(eb.batch, eb.weights.unwrap()).unwrap();
        out.add_assign(&az.to_zset().unwrap());
    }
    out
}

fn view_snapshot_zset(view: &MaterializedView) -> ZSet<RowTuple> {
    snapshot_to_zset(&view.snapshot_output().unwrap())
}

fn view_last_delta_zset(view: &MaterializedView) -> ZSet<RowTuple> {
    view.last_delta()
        .map(|s| snapshot_to_zset(&s))
        .unwrap_or_default()
}

fn test_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn zset_abelian_group_laws_and_integration_differentiation_inverses() {
    let a = ZSet::from_pairs([("x", 2), ("y", -1), ("z", 5)]);
    let b = ZSet::from_pairs([("x", -2), ("y", 4), ("w", 1)]);
    let c = ZSet::from_pairs([("z", -5), ("w", 3)]);

    // Commutativity & associativity
    assert_eq!(a.add(&b), b.add(&a));
    assert_eq!(a.add(&b).add(&c), a.add(&b.add(&c)));
    // Identity & inverse (zero elimination)
    assert_eq!(a.add(&ZSet::zero()), a);
    assert!(a.add(&a.neg()).is_zero());
    assert_eq!(a.add(&b).weight(&"x"), 0);

    // DBSP Theorem: I(D(s)) == s and D(I(s)) == s over any stream!
    let stream = vec![a.clone(), b.clone(), c.clone(), a.neg()];
    let mut diff = Differentiate::new();
    let mut integ = Integrate::new();
    for s in &stream {
        let d = diff.step(s);
        let recovered = integ.step(&d);
        assert_eq!(recovered, s);
    }

    let mut integ2 = Integrate::new();
    let mut diff2 = Differentiate::new();
    for s in &stream {
        let acc = integ2.step(s).clone();
        let d = diff2.step(&acc);
        assert_eq!(&d, s);
    }
}

#[test]
fn incremental_distinct_tracks_multiplicity_boundaries() {
    let mut op = IncrementalDistinct::new();
    let mut materialized = ZSet::new();

    let steps = vec![
        ZSet::from_pairs([("a", 1), ("b", 2)]), // a: 0->1 (+1), b: 0->2 (+1)
        ZSet::from_pairs([("a", 1), ("b", -1)]), // a: 1->2 (0), b: 2->1 (0)
        ZSet::from_pairs([("b", -1), ("c", 1)]), // b: 1->0 (-1), c: 0->1 (+1)
        ZSet::from_pairs([("a", -2)]),          // a: 2->0 (-1)
    ];

    let mut full_input = ZSet::new();
    for delta in &steps {
        full_input.add_assign(delta);
        let out_delta = op.step(delta);
        materialized.add_assign(&out_delta);
        assert_eq!(materialized, full_input.distinct());
        assert_eq!(materialized, op.current_distinct());
    }
}

#[test]
fn live_group_by_view_matches_full_recompute_across_retractions() {
    let dir = test_dir("dbsp_groupby");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table(
            "sales",
            vec![
                ColumnDef::new("dept", DataType::VarChar, false),
                ColumnDef::new("amount", DataType::Int64, false),
                ColumnDef::new("active", DataType::Bool, false),
            ],
        )
        .unwrap();

    // Register live GroupBy view with predicate `active = true`
    let view = db
        .create_materialized_view(
            "dept_stats",
            "SELECT dept, COUNT(*), SUM(amount), AVG(amount), MIN(amount), MAX(amount) \
             FROM sales WHERE active = true GROUP BY dept",
            ViewRefreshMode::Sync,
        )
        .unwrap();

    // Helper: recompute exact group-by directly from current MVCC table snapshot
    let full_recompute = || -> ZSet<RowTuple> {
        let snap_txn = db.begin_txn();
        let mut by_dept: BTreeMap<RowTuple, Vec<i64>> = BTreeMap::new();
        for b in snap_txn.scan_all_arrow(tid, None).unwrap() {
            let batch = ArrowZSetBatch::from_unweighted(b.into_record_batch());
            let z = batch.to_zset().unwrap();
            for (row, w) in z.iter() {
                if row[2].0 == Value::Bool(true) {
                    let key = vec![row[0].clone()];
                    if let Value::Int64(v) = row[1].0 {
                        for _ in 0..w {
                            by_dept.entry(key.clone()).or_default().push(v);
                        }
                    }
                }
            }
        }
        let mut out = ZSet::new();
        for (k, vals) in by_dept {
            let cnt = vals.len() as i64;
            let sum: i64 = vals.iter().sum();
            let avg = (sum as f64) / (cnt as f64);
            let mn = *vals.iter().min().unwrap();
            let mx = *vals.iter().max().unwrap();
            out.insert(
                vec![
                    k[0].clone(),
                    OrdValue(Value::Int64(cnt)),
                    OrdValue(Value::Int64(sum)),
                    OrdValue(Value::Float64(avg)),
                    OrdValue(Value::Int64(mn)),
                    OrdValue(Value::Int64(mx)),
                ],
                1,
            );
        }
        out
    };

    // Txn 1: insert initial sales
    let (r1, r2, r3, r4) = {
        let mut t = db.begin_txn();
        let r1 = t
            .insert(
                tid,
                vec![
                    Value::VarChar("eng".into()),
                    Value::Int64(100),
                    Value::Bool(true),
                ],
            )
            .unwrap();
        let r2 = t
            .insert(
                tid,
                vec![
                    Value::VarChar("eng".into()),
                    Value::Int64(500),
                    Value::Bool(true),
                ],
            )
            .unwrap();
        let r3 = t
            .insert(
                tid,
                vec![
                    Value::VarChar("eng".into()),
                    Value::Int64(999),
                    Value::Bool(false),
                ],
            )
            .unwrap(); // filtered out
        let r4 = t
            .insert(
                tid,
                vec![
                    Value::VarChar("ops".into()),
                    Value::Int64(200),
                    Value::Bool(true),
                ],
            )
            .unwrap();
        t.commit().unwrap();
        (r1, r2, r3, r4)
    };
    assert_eq!(view_snapshot_zset(&view), full_recompute());

    // Txn 2: delete the current MAX (500) in "eng" -> tests retraction-safe Max!
    {
        let mut t = db.begin_txn();
        t.delete(tid, r2).unwrap();
        t.commit().unwrap();
    }
    assert_eq!(view_snapshot_zset(&view), full_recompute());

    // Txn 3: flip r3 active: false -> true, update r1 amount: 100 -> 50, delete r4 (entire "ops" group disappears!)
    {
        let mut t = db.begin_txn();
        t.update(tid, r3, &[(2, Value::Bool(true))]).unwrap();
        t.update(tid, r1, &[(1, Value::Int64(50))]).unwrap();
        t.delete(tid, r4).unwrap();
        t.commit().unwrap();
    }
    let snap = view_snapshot_zset(&view);
    assert_eq!(snap, full_recompute());
    assert!(
        !snap
            .iter()
            .any(|(row, _)| row[0] == OrdValue(Value::VarChar("ops".into())))
    );

    // Txn 4: aborted transaction must NOT affect the live DBSP view!
    {
        let mut t = db.begin_txn();
        t.insert(
            tid,
            vec![
                Value::VarChar("ghost".into()),
                Value::Int64(777),
                Value::Bool(true),
            ],
        )
        .unwrap();
        t.abort().unwrap();
    }
    assert_eq!(view_snapshot_zset(&view), full_recompute());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn live_bilinear_join_view_matches_full_recompute() {
    let dir = test_dir("dbsp_join");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();

    let users = db
        .create_table(
            "users",
            vec![
                ColumnDef::new("user_id", DataType::Int64, false),
                ColumnDef::new("name", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let orders = db
        .create_table(
            "orders",
            vec![
                ColumnDef::new("user_id", DataType::Int64, false),
                ColumnDef::new("total", DataType::Int64, false),
            ],
        )
        .unwrap();

    // Seed one user before registering the view (tests initial seeding!)
    let u1 = {
        let mut t = db.begin_txn();
        let r = t
            .insert(users, vec![Value::Int64(1), Value::VarChar("Alice".into())])
            .unwrap();
        t.commit().unwrap();
        r
    };

    let join_view = db
        .create_materialized_view(
            "user_orders",
            "SELECT users.user_id, users.name, orders.user_id AS o_uid, orders.total \
             FROM users JOIN orders ON users.user_id = orders.user_id",
            ViewRefreshMode::Sync,
        )
        .unwrap();

    let full_join_recompute = || -> ZSet<RowTuple> {
        let snap_txn = db.begin_txn();
        let mut left = fdb::IndexedZSet::new();
        for b in snap_txn.scan_all_arrow(users, None).unwrap() {
            left.add_assign(
                &ArrowZSetBatch::from_unweighted(b.into_record_batch())
                    .to_indexed_zset(0)
                    .unwrap(),
            );
        }
        let mut right = fdb::IndexedZSet::new();
        for b in snap_txn.scan_all_arrow(orders, None).unwrap() {
            right.add_assign(
                &ArrowZSetBatch::from_unweighted(b.into_record_batch())
                    .to_indexed_zset(0)
                    .unwrap(),
            );
        }
        let mut flat = ZSet::new();
        for ((_, l, r), w) in left.equi_join(&right).iter() {
            let mut row = l.clone();
            row.extend(r.iter().cloned());
            flat.insert(row, w);
        }
        flat
    };

    // Simultaneous insert into BOTH tables in one transaction (tests ΔA ⋈ ΔB + I(A) ⋈ ΔB + ΔA ⋈ I(B)!)
    let (u2, o1, o2) = {
        let mut t = db.begin_txn();
        let u2 = t
            .insert(users, vec![Value::Int64(2), Value::VarChar("Bob".into())])
            .unwrap();
        let o1 = t
            .insert(orders, vec![Value::Int64(1), Value::Int64(50)])
            .unwrap();
        let o2 = t
            .insert(orders, vec![Value::Int64(2), Value::Int64(75)])
            .unwrap();
        t.commit().unwrap();
        (u2, o1, o2)
    };
    assert_eq!(view_snapshot_zset(&join_view), full_join_recompute());
    assert_eq!(view_snapshot_zset(&join_view).total_weight(), 2);

    // Update Alice's name + move o2 from user 2 to user 1
    {
        let mut t = db.begin_txn();
        t.update(users, u1, &[(1, Value::VarChar("Alice-Renamed".into()))])
            .unwrap();
        t.update(orders, o2, &[(0, Value::Int64(1))]).unwrap();
        t.commit().unwrap();
    }
    assert_eq!(view_snapshot_zset(&join_view), full_join_recompute());

    // Delete Bob and order o1
    {
        let mut t = db.begin_txn();
        t.delete(users, u2).unwrap();
        t.delete(orders, o1).unwrap();
        t.commit().unwrap();
    }
    assert_eq!(view_snapshot_zset(&join_view), full_join_recompute());
    assert_eq!(view_snapshot_zset(&join_view).total_weight(), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn validate_view_before_registration_and_commit_across_added_columns() {
    let dir = test_dir("view_preflight");
    // Keep deltas available to the transaction that begins before the view is registered.
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    db.update_cdc_config(|cdc| cdc.capture = fdb::CdcCaptureMode::AllTables)
        .unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    assert!(
        db.create_materialized_view(
            "bad_projection",
            "SELECT DISTINCT nonexistent FROM items",
            ViewRefreshMode::Sync,
        )
        .is_err()
    );
    assert!(
        db.create_materialized_view(
            "bad_predicate",
            "SELECT DISTINCT v FROM items WHERE missing_col IS NULL",
            ViewRefreshMode::Sync,
        )
        .is_err()
    );
    assert!(
        db.create_materialized_view(
            "bad_aggregate",
            "SELECT v, SUM(missing_col) FROM items GROUP BY v",
            ViewRefreshMode::Sync,
        )
        .is_err()
    );
    assert!(
        db.create_materialized_view(
            "bad_join",
            "SELECT * FROM items a JOIN items b ON a.v = b.missing_col",
            ViewRefreshMode::Sync,
        )
        .is_err()
    );

    let mut writer = db.begin_txn();
    let rid = writer.insert(tid, vec![Value::Int64(32)]).unwrap();
    let added = ColumnDef::new("published", DataType::Bool, false).with_default(Value::Bool(true));
    db.alter_table_add_column(tid, added).unwrap();
    let view = db
        .create_materialized_view(
            "valid",
            "SELECT DISTINCT v, published FROM items",
            ViewRefreshMode::Sync,
        )
        .unwrap();
    let ts = writer.commit().unwrap();
    assert_eq!(db.latest_commit_ts(), ts);
    let expected = vec![Value::Int64(32), Value::Bool(true)];
    assert_eq!(
        view_snapshot_zset(&view).weight(&values_to_tuple(&expected)),
        1
    );
    let reader = db.begin_txn();
    assert_eq!(reader.get(tid, rid).unwrap().unwrap().values, expected);
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn distinct_view_last_delta_reports_per_step_membership_transitions() {
    let dir = test_dir("distinct_last_delta");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table(
            "t",
            vec![
                ColumnDef::new("k", DataType::VarChar, false),
                ColumnDef::new("n", DataType::Int64, false),
            ],
        )
        .unwrap();
    // Project `n` away so two physical rows can share one distinct key.
    let view = db
        .create_materialized_view("k_only", "SELECT DISTINCT k FROM t", ViewRefreshMode::Sync)
        .unwrap();

    let key = |k: &str| vec![OrdValue(Value::VarChar(k.into()))];
    let insert = |k: &str, n: i64| {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(tid, vec![Value::VarChar(k.into()), Value::Int64(n)])
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    let delete = |rid| {
        let mut txn = db.begin_txn();
        assert!(txn.delete(tid, rid).unwrap());
        txn.commit().unwrap();
    };

    // `SpineDistinctOp` only emits the 0 <-> >0 sign transition, so the first
    // insert of a key crosses the boundary and is published at weight +1.
    let a_first = insert("a", 1);
    assert_eq!(view.steps(), 1);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(key("a"), 1)])
    );

    // Multiplicity 1 -> 2 keeps the key present: the step runs but emits nothing.
    let a_second = insert("a", 2);
    assert_eq!(view.steps(), 2);
    assert!(view_last_delta_zset(&view).is_empty());

    // `last_delta` is the *last* step, not a running total: "a" is absent from it
    // even though it is still in the materialized snapshot.
    let b_row = insert("b", 3);
    assert_eq!(view.steps(), 3);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(key("b"), 1)])
    );
    assert_eq!(view_last_delta_zset(&view).weight(&key("a")), 0);
    assert_eq!(view_snapshot_zset(&view).weight(&key("a")), 1);

    // Multiplicity 2 -> 1 is still present, so no retraction is published yet.
    delete(a_first);
    assert_eq!(view.steps(), 4);
    assert!(view_last_delta_zset(&view).is_empty());

    // Multiplicity 1 -> 0 retracts the key at exactly -1.
    delete(a_second);
    assert_eq!(view.steps(), 5);
    assert_eq!(view_last_delta_zset(&view).weight(&key("a")), -1);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(key("a"), -1)])
    );
    assert_eq!(view_snapshot_zset(&view).weight(&key("a")), 0);

    // An update that moves the projected key retracts the old key and inserts the
    // new one within the same step.
    {
        let mut txn = db.begin_txn();
        txn.update(tid, b_row, &[(0, Value::VarChar("c".into()))])
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 6);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(key("b"), -1), (key("c"), 1)])
    );

    // An update outside the projection cancels to the zero Z-set, producing an empty delta
    // and leaving the materialized snapshot unchanged.
    {
        let mut txn = db.begin_txn();
        txn.update(tid, b_row, &[(1, Value::Int64(9))]).unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 7);
    assert!(view_last_delta_zset(&view).is_empty());
    assert_eq!(view_snapshot_zset(&view), ZSet::from_pairs([(key("c"), 1)]));

    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn group_by_view_last_delta_retracts_superseded_aggregate_rows() {
    let dir = test_dir("group_by_last_delta");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let tid = db
        .create_table(
            "sales",
            vec![
                ColumnDef::new("dept", DataType::VarChar, false),
                ColumnDef::new("amount", DataType::Int64, false),
            ],
        )
        .unwrap();
    let view = db
        .create_materialized_view(
            "dept_stats",
            "SELECT dept, COUNT(*), SUM(amount) FROM sales GROUP BY dept",
            ViewRefreshMode::Sync,
        )
        .unwrap();

    let group = |dept: &str, count: i64, sum: i64| -> RowTuple {
        vec![
            OrdValue(Value::VarChar(dept.into())),
            OrdValue(Value::Int64(count)),
            OrdValue(Value::Int64(sum)),
        ]
    };
    let insert = |dept: &str, amount: i64| {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(tid, vec![Value::VarChar(dept.into()), Value::Int64(amount)])
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    let delete = |rid| {
        let mut txn = db.begin_txn();
        assert!(txn.delete(tid, rid).unwrap());
        txn.commit().unwrap();
    };

    // A brand new group has no previous output to retract.
    let eng_100 = insert("eng", 100);
    assert_eq!(view.steps(), 1);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(group("eng", 1, 100), 1)])
    );

    // Changing an existing group publishes `(-1, old) + (+1, new)`.
    let eng_50 = insert("eng", 50);
    assert_eq!(view.steps(), 2);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(group("eng", 1, 100), -1), (group("eng", 2, 150), 1)])
    );
    assert_eq!(
        view_last_delta_zset(&view).weight(&group("eng", 1, 100)),
        -1
    );
    assert_eq!(view_last_delta_zset(&view).weight(&group("eng", 2, 150)), 1);

    // Only touched groups appear: the delta is per step, not cumulative.
    let ops_row = insert("ops", 7);
    assert_eq!(view.steps(), 3);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(group("ops", 1, 7), 1)])
    );
    assert_eq!(view_last_delta_zset(&view).weight(&group("eng", 2, 150)), 0);

    // A delete that leaves the group alive retracts the superseded aggregate row.
    delete(eng_50);
    assert_eq!(view.steps(), 4);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(group("eng", 2, 150), -1), (group("eng", 1, 100), 1)])
    );

    // A delete that empties the group retracts it with no replacement.
    delete(eng_100);
    assert_eq!(view.steps(), 5);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(group("eng", 1, 100), -1)])
    );
    assert_eq!(view_last_delta_zset(&view).len(), 1);

    // An update that moves the group key retracts the old group and adds the new one.
    {
        let mut txn = db.begin_txn();
        txn.update(tid, ops_row, &[(0, Value::VarChar("fin".into()))])
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 6);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(group("ops", 1, 7), -1), (group("fin", 1, 7), 1)])
    );
    assert_eq!(
        view_snapshot_zset(&view),
        ZSet::from_pairs([(group("fin", 1, 7), 1)])
    );

    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn join_view_last_delta_retracts_joined_rows_per_step() {
    let dir = test_dir("join_last_delta");
    let db = Database::open(
        &dir,
        DbConfig {
            sync_on_commit: false,
            ..Default::default()
        },
    )
    .unwrap();
    let users = db
        .create_table(
            "users",
            vec![
                ColumnDef::new("user_id", DataType::Int64, false),
                ColumnDef::new("name", DataType::VarChar, false),
            ],
        )
        .unwrap();
    let orders = db
        .create_table(
            "orders",
            vec![
                ColumnDef::new("user_id", DataType::Int64, false),
                ColumnDef::new("total", DataType::Int64, false),
            ],
        )
        .unwrap();
    let view = db
        .create_materialized_view(
            "user_orders",
            "SELECT users.user_id, users.name, orders.user_id AS o_uid, orders.total \
             FROM users JOIN orders ON users.user_id = orders.user_id",
            ViewRefreshMode::Sync,
        )
        .unwrap();

    let joined = |user_id: i64, name: &str, total: i64| -> RowTuple {
        vec![
            OrdValue(Value::Int64(user_id)),
            OrdValue(Value::VarChar(name.into())),
            OrdValue(Value::Int64(user_id)),
            OrdValue(Value::Int64(total)),
        ]
    };

    // A left row with no match produces an applied step with an empty delta.
    let alice = {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(users, vec![Value::Int64(1), Value::VarChar("alice".into())])
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    assert_eq!(view.steps(), 1);
    assert!(view_last_delta_zset(&view).is_empty());

    // `I(A)_{t-1} join dB` publishes the product at +1.
    let order_50 = {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(orders, vec![Value::Int64(1), Value::Int64(50)])
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    assert_eq!(view.steps(), 2);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(1, "alice", 50), 1)])
    );

    // The next step carries only the newly joined row: `last_delta` is per step.
    let order_60 = {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(orders, vec![Value::Int64(1), Value::Int64(60)])
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    assert_eq!(view.steps(), 3);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(1, "alice", 60), 1)])
    );
    assert_eq!(
        view_last_delta_zset(&view).weight(&joined(1, "alice", 50)),
        0
    );
    assert_eq!(view_snapshot_zset(&view).weight(&joined(1, "alice", 50)), 1);

    // Deleting a right row retracts exactly the joined products it produced.
    {
        let mut txn = db.begin_txn();
        assert!(txn.delete(orders, order_50).unwrap());
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 4);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(1, "alice", 50), -1)])
    );

    // Re-keying a right row to a key with no left match retracts without adding.
    {
        let mut txn = db.begin_txn();
        txn.update(orders, order_60, &[(0, Value::Int64(2))])
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 5);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(1, "alice", 60), -1)])
    );
    assert!(view_snapshot_zset(&view).is_empty());

    // The orphaned right row joins as soon as its left partner arrives.
    let bob = {
        let mut txn = db.begin_txn();
        let rid = txn
            .insert(users, vec![Value::Int64(2), Value::VarChar("bob".into())])
            .unwrap();
        txn.commit().unwrap();
        rid
    };
    assert_eq!(view.steps(), 6);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(2, "bob", 60), 1)])
    );

    // Updating a joined left row retracts every product of the old row and adds
    // the products of the new one in one step.
    {
        let mut txn = db.begin_txn();
        txn.update(users, bob, &[(1, Value::VarChar("bobby".into()))])
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 7);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(2, "bob", 60), -1), (joined(2, "bobby", 60), 1)])
    );

    // Both sides moving in one transaction exercises the `dA join dB` term.
    {
        let mut txn = db.begin_txn();
        txn.insert(users, vec![Value::Int64(3), Value::VarChar("carol".into())])
            .unwrap();
        txn.insert(orders, vec![Value::Int64(3), Value::Int64(10)])
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 8);
    assert_eq!(
        view_last_delta_zset(&view),
        ZSet::from_pairs([(joined(3, "carol", 10), 1)])
    );

    // A left update with no surviving match applies a step with an empty delta.
    {
        let mut txn = db.begin_txn();
        txn.update(users, alice, &[(1, Value::VarChar("alicia".into()))])
            .unwrap();
        txn.commit().unwrap();
    }
    assert_eq!(view.steps(), 9);
    assert!(view_last_delta_zset(&view).is_empty());
    assert_eq!(
        view_snapshot_zset(&view),
        ZSet::from_pairs([(joined(2, "bobby", 60), 1), (joined(3, "carol", 10), 1)])
    );

    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
