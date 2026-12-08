//! Tests for DBSP Z-sets:
//! 1. Abelian group laws & zero-weight elimination for `ZSet`, `IndexedZSet`, `ArrowZSetBatch`
//! 2. DBSP fundamental equivalence (Incremental == Full Recompute) for:
//!    - `Delay`, `Integrate`, `Differentiate` ($I(D(s)) = s$, $D(I(s)) = s$)
//!    - `IncrementalDistinct` (multiplicity 0 -> 1 -> 2 -> 1 -> 0)
//!    - Live `GroupByView` (`Count`, `SumI64`, `SumF64`, `AvgF64`, retraction-safe `Min`/`Max`)
//!    - Live `JoinView` (bilinear equi-join across inserts/updates/deletes on both tables)

use std::collections::BTreeMap;

use fdb::dbsp::AbelianGroup;
use fdb::{
    AggSpec, AggValue, ArrowZSetBatch, ColumnDef, ColumnPredicate, DataType, Database, DbConfig,
    Differentiate, IncrementalDistinct, Integrate, OrdValue, RowTuple, Value, ZSet,
    values_to_tuple,
};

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
        ZSet::from_pairs([("a", -2)]),           // a: 2->0 (-1)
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
    let db = Database::open(&dir, DbConfig { sync_on_commit: false, ..Default::default() }).unwrap();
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

    // Register live GroupBy view with Arrow predicate `active == true`
    let view = db
        .register_group_by_view(
            "dept_stats",
            tid,
            Some(ColumnPredicate::Eq {
                col: 2,
                value: Value::Bool(true),
            }),
            vec![0],
            vec![
                AggSpec::Count,
                AggSpec::SumI64 { col: 1 },
                AggSpec::AvgF64 { col: 1 },
                AggSpec::Min { col: 1 },
                AggSpec::Max { col: 1 },
            ],
        )
        .unwrap();

    // Helper: recompute exact group-by directly from current MVCC table snapshot
    let full_recompute = || -> BTreeMap<RowTuple, Vec<AggValue>> {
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
        by_dept
            .into_iter()
            .map(|(k, vals)| {
                let cnt = vals.len() as i64;
                let sum: i64 = vals.iter().sum();
                let avg = (sum as f64) / (cnt as f64);
                let mn = *vals.iter().min().unwrap();
                let mx = *vals.iter().max().unwrap();
                (
                    k,
                    vec![
                        AggValue::Count(cnt),
                        AggValue::SumI64(sum),
                        AggValue::AvgF64(Some(OrdValue(Value::Float64(avg)))),
                        AggValue::Min(Some(OrdValue(Value::Int64(mn)))),
                        AggValue::Max(Some(OrdValue(Value::Int64(mx)))),
                    ],
                )
            })
            .collect()
    };

    // Txn 1: insert initial sales
    let (r1, r2, r3, r4) = {
        let mut t = db.begin_txn();
        let r1 = t.insert(tid, vec![Value::VarChar("eng".into()), Value::Int64(100), Value::Bool(true)]).unwrap();
        let r2 = t.insert(tid, vec![Value::VarChar("eng".into()), Value::Int64(500), Value::Bool(true)]).unwrap();
        let r3 = t.insert(tid, vec![Value::VarChar("eng".into()), Value::Int64(999), Value::Bool(false)]).unwrap(); // filtered out
        let r4 = t.insert(tid, vec![Value::VarChar("ops".into()), Value::Int64(200), Value::Bool(true)]).unwrap();
        t.commit().unwrap();
        (r1, r2, r3, r4)
    };
    assert_eq!(view.snapshot(), full_recompute());

    // Txn 2: delete the current MAX (500) in "eng" -> tests retraction-safe Max!
    {
        let mut t = db.begin_txn();
        t.delete(tid, r2).unwrap();
        t.commit().unwrap();
    }
    assert_eq!(view.snapshot(), full_recompute());

    // Txn 3: flip r3 active: false -> true, update r1 amount: 100 -> 50, delete r4 (entire "ops" group disappears!)
    {
        let mut t = db.begin_txn();
        t.update(tid, r3, &[(2, Value::Bool(true))]).unwrap();
        t.update(tid, r1, &[(1, Value::Int64(50))]).unwrap();
        t.delete(tid, r4).unwrap();
        t.commit().unwrap();
    }
    let snap = view.snapshot();
    assert_eq!(snap, full_recompute());
    assert!(!snap.contains_key(&vec![OrdValue(Value::VarChar("ops".into()))]));

    // Txn 4: aborted transaction must NOT affect the live DBSP view!
    {
        let mut t = db.begin_txn();
        t.insert(tid, vec![Value::VarChar("ghost".into()), Value::Int64(777), Value::Bool(true)]).unwrap();
        t.abort().unwrap();
    }
    assert_eq!(view.snapshot(), full_recompute());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn live_bilinear_join_view_matches_full_recompute() {
    let dir = test_dir("dbsp_join");
    let db = Database::open(&dir, DbConfig { sync_on_commit: false, ..Default::default() }).unwrap();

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
        let r = t.insert(users, vec![Value::Int64(1), Value::VarChar("Alice".into())]).unwrap();
        t.commit().unwrap();
        r
    };

    let join_view = db
        .register_join_view("user_orders", users, 0, orders, 0)
        .unwrap();

    let full_join_recompute = || -> ZSet<(OrdValue, RowTuple, RowTuple)> {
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
        left.equi_join(&right)
    };

    // Simultaneous insert into BOTH tables in one transaction (tests ΔA ⋈ ΔB + I(A) ⋈ ΔB + ΔA ⋈ I(B)!)
    let (u2, o1, o2) = {
        let mut t = db.begin_txn();
        let u2 = t.insert(users, vec![Value::Int64(2), Value::VarChar("Bob".into())]).unwrap();
        let o1 = t.insert(orders, vec![Value::Int64(1), Value::Int64(50)]).unwrap();
        let o2 = t.insert(orders, vec![Value::Int64(2), Value::Int64(75)]).unwrap();
        t.commit().unwrap();
        (u2, o1, o2)
    };
    assert_eq!(join_view.snapshot(), full_join_recompute());
    assert_eq!(join_view.snapshot().total_weight(), 2);

    // Update Alice's name + move o2 from user 2 to user 1
    {
        let mut t = db.begin_txn();
        t.update(users, u1, &[(1, Value::VarChar("Alice-Renamed".into()))]).unwrap();
        t.update(orders, o2, &[(0, Value::Int64(1))]).unwrap();
        t.commit().unwrap();
    }
    assert_eq!(join_view.snapshot(), full_join_recompute());

    // Delete Bob and order o1
    {
        let mut t = db.begin_txn();
        t.delete(users, u2).unwrap();
        t.delete(orders, o1).unwrap();
        t.commit().unwrap();
    }
    assert_eq!(join_view.snapshot(), full_join_recompute());
    assert_eq!(join_view.snapshot().total_weight(), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn validate_view_before_registration_and_commit_across_added_columns() {
    let dir = test_dir("view_preflight");
    let db = Database::open(&dir, DbConfig::default()).unwrap();
    let tid = db
        .create_table("items", vec![ColumnDef::new("v", DataType::Int64, false)])
        .unwrap();
    assert!(
        db.register_distinct_view("bad_projection", tid, None, Some(vec![1]))
            .is_err()
    );
    assert!(
        db.register_distinct_view(
            "bad_predicate",
            tid,
            Some(ColumnPredicate::IsNull { col: 1 }),
            None
        )
        .is_err()
    );
    assert!(
        db.register_group_by_view(
            "bad_aggregate",
            tid,
            None,
            vec![0],
            vec![AggSpec::SumI64 { col: 1 }]
        )
        .is_err()
    );
    assert!(db.register_join_view("bad_join", tid, 0, tid, 1).is_err());

    let mut writer = db.begin_txn();
    let rid = writer.insert(tid, vec![Value::Int64(32)]).unwrap();
    let added = ColumnDef::new("published", DataType::Bool, false).with_default(Value::Bool(true));
    db.alter_table_add_column(tid, added).unwrap();
    let view = db
        .register_distinct_view("valid", tid, None, Some(vec![0, 1]))
        .unwrap();
    let ts = writer.commit().unwrap();
    assert_eq!(db.latest_commit_ts(), ts);
    let expected = vec![Value::Int64(32), Value::Bool(true)];
    assert_eq!(view.snapshot().weight(&values_to_tuple(&expected)), 1);
    let reader = db.begin_txn();
    assert_eq!(reader.get(tid, rid).unwrap().unwrap().values, expected);
    drop(reader);
    drop(db);
    std::fs::remove_dir_all(dir).unwrap();
}
