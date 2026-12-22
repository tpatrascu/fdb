//! `OwnedTransaction::apply_zset` with views as targets: a view changes by exactly the delta or
//! not at all, and its feed delivers the same rows. Also the reference client that keeps a local
//! copy of a view in sync.

mod support;

use std::sync::Arc;

use fdb::dbsp::AbelianGroup;
use fdb::{
    CdcReader, ConflictKind, Database, Error, ExecBatch, IngestCounts, IngestDelta, Result,
    RowConflict, SqlSession, Value, ZSet, values_to_tuple,
};
use support::view_client::{Rows, ViewClient, add_event};
use support::*;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Ordinary,
    Sync,
    Async,
    InMemory,
    InMemoryAsync,
}

const KINDS: [Kind; 5] = [
    Kind::Ordinary,
    Kind::Sync,
    Kind::Async,
    Kind::InMemory,
    Kind::InMemoryAsync,
];

impl Kind {
    fn create(self, name: &str, query: &str) -> String {
        match self {
            Kind::Ordinary => format!("CREATE VIEW {name} AS {query};"),
            Kind::Sync => format!("CREATE MATERIALIZED VIEW {name} REFRESH SYNC AS {query};"),
            Kind::Async => format!("CREATE MATERIALIZED VIEW {name} REFRESH ASYNC AS {query};"),
            Kind::InMemory => {
                format!("CREATE MATERIALIZED VIEW {name} IN MEMORY REFRESH SYNC AS {query};")
            }
            Kind::InMemoryAsync => {
                format!("CREATE MATERIALIZED VIEW {name} IN MEMORY REFRESH ASYNC AS {query};")
            }
        }
    }

    fn is_materialized(self) -> bool {
        self != Kind::Ordinary
    }
}

/// The rows of a view after the last commit.
fn contents(db: &Arc<Database>, kind: Kind, view: &str) -> Rows {
    if kind.is_materialized() {
        let reached = db.wait_for_view_commit_ts(view, db.latest_commit_ts(), None);
        assert!(reached.unwrap());
    }
    let rows = query(db, &format!("SELECT * FROM {view}"));
    ZSet::from_pairs(rows.iter().map(|row| (values_to_tuple(row), 1)))
}

/// What the feed delivers up to the last commit.
fn delivered(db: &Database, view: &str, feed: &mut CdcReader) -> Rows {
    let reached = db.wait_for_view_commit_ts(view, db.latest_commit_ts(), None);
    assert!(reached.unwrap());
    let mut rows = Rows::new();
    while let Some(batch) = feed.next_batch().unwrap() {
        add_event(&mut rows, &batch);
    }
    rows
}

/// `catalog` as one view, or as two that together do the same.
fn catalog(kind: Kind, chain: bool) -> String {
    if !chain {
        let query = "SELECT id, name, price FROM products WHERE listed";
        return kind.create("catalog", query);
    }
    let lower = "SELECT price, id AS number, listed, name FROM products WHERE listed";
    let upper = "SELECT number AS id, name, price FROM lower_catalog WHERE number > 0";
    kind.create("lower_catalog", lower) + &kind.create("catalog", upper)
}

fn for_each_catalog(name: &str, test: impl Fn(&TestDb, Kind)) {
    for kind in KINDS {
        for chain in [false, true] {
            println!("{kind:?}, chain: {chain}");
            let fx = TestDb::new(&format!("{name}_{kind:?}_{chain}"));
            fx.sql(PRODUCTS);
            fx.sql(&catalog(kind, chain));
            test(&fx, kind);
        }
    }
}

fn single_conflict(result: Result<IngestCounts>) -> RowConflict {
    let mut found = conflicts(result);
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
}

fn tuple(row: Vec<Value>) -> Option<fdb::RowTuple> {
    Some(values_to_tuple(&row))
}

/// §2.1 of the specification.
#[test]
fn an_edit_of_a_view_row_changes_the_row_of_the_table() {
    let edit = [(product(1, "Pen", 20), -1), (product(1, "Pen", 25), 1)];
    for_each_catalog("example", |fx, kind| {
        let mut feed = kind
            .is_materialized()
            .then(|| fx.open_view_cdc_reader("catalog").unwrap());
        fx.sql("UPDATE products SET cost = 15 WHERE id = 1");
        let counts = fx.apply(&[fx.delta("catalog", &edit)]).unwrap();
        assert_eq!((counts.inserted, counts.updated, counts.deleted), (0, 1, 0));
        let stored = query(fx, "SELECT * FROM products WHERE id = 1");
        let expected = [int(1), text("Pen"), int(25), int(15), Value::Bool(true)];
        assert_eq!(stored, [expected]);
        assert_eq!(
            contents(fx, kind, "catalog"),
            zset(&[(product(1, "Pen", 25), 1)])
        );
        if let Some(feed) = &mut feed {
            assert_eq!(delivered(fx, "catalog", feed), zset(&edit));
        }
    });

    for_each_catalog("example_changed", |fx, _| {
        fx.sql("UPDATE products SET price = 22 WHERE id = 1");
        let conflict = single_conflict(fx.apply(&[fx.delta("catalog", &edit)]));
        assert_eq!(conflict.relation, "catalog");
        assert_eq!(conflict.kind, ConflictKind::RowChanged);
        assert_eq!(conflict.expected, tuple(product(1, "Pen", 20)));
        assert_eq!(conflict.current, tuple(product(1, "Pen", 22)));

        fx.sql("UPDATE products SET price = 20, listed = FALSE WHERE id = 1");
        let conflict = single_conflict(fx.apply(&[fx.delta("catalog", &edit)]));
        assert_eq!(conflict.kind, ConflictKind::RowMissing);
        assert_eq!(conflict.current, None);
        let stored = query(fx, "SELECT price FROM products WHERE id = 1");
        assert_eq!(stored, [ints(&[20])]);
    });
}

#[test]
fn a_new_key_resets_the_columns_the_view_hides() {
    for_each_catalog("new_key", |fx, kind| {
        let delta = [
            (product(1, "Pen", 20), -1),
            (product(5, "Pen", 20), 1),
            (product(6, "Cap", 5), 1),
        ];
        let counts = fx.apply(&[fx.delta("catalog", &delta)]).unwrap();
        assert_eq!((counts.inserted, counts.updated, counts.deleted), (2, 0, 1));
        let stored = query(fx, "SELECT id, cost, listed FROM products ORDER BY id");
        assert_eq!(
            stored,
            [
                vec![int(2), int(777), Value::Bool(false)],
                vec![int(5), int(0), Value::Bool(true)],
                vec![int(6), int(0), Value::Bool(true)],
            ]
        );
        assert_eq!(contents(fx, kind, "catalog"), zset(&delta[1..]));
        let gone = [(product(5, "Pen", 20), -1), (product(6, "Cap", 5), -1)];
        assert_eq!(fx.apply(&[fx.delta("catalog", &gone)]).unwrap().deleted, 2);
        assert!(contents(fx, kind, "catalog").is_empty());
    });
}

#[test]
fn conflicts_never_show_what_the_view_hides() {
    for_each_catalog("hidden", |fx, _| {
        fx.sql(
            "CREATE UNIQUE INDEX products_name ON products (name);
             CREATE UNIQUE INDEX products_cost ON products (cost);
             INSERT INTO products VALUES (3, 'Cap', 5, 778, TRUE)",
        );
        let mut found = Vec::new();
        let mut push = |rows: &[(Vec<Value>, i64)]| {
            let conflict = single_conflict(fx.apply(&[fx.delta("catalog", rows)]));
            found.push(format!("{conflict:?}"));
            conflict
        };
        // The key belongs to a row that the filter hides, or to one that it shows.
        let hidden = push(&[(product(2, "New", 1), 1)]);
        assert_eq!(
            (hidden.kind, hidden.current),
            (ConflictKind::KeyExists, None)
        );
        let shown = push(&[(product(3, "New", 1), 1)]);
        assert_eq!(shown.kind, ConflictKind::KeyExists);
        assert_eq!(shown.current, tuple(product(3, "Cap", 5)));
        let taken = ConflictKind::UniqueTaken("products_name".into());
        let hidden = push(&[(product(9, "Ink", 1), 1)]);
        assert_eq!((hidden.kind, hidden.current), (taken.clone(), None));
        // An edit can take it too.
        let edited = push(&[(product(1, "Pen", 20), -1), (product(1, "Cap", 20), 1)]);
        assert_eq!(edited.kind, taken);
        assert_eq!(edited.current, tuple(product(3, "Cap", 5)));
        // The retraction of a hidden row, with the insertion that belongs to it.
        let edited = push(&[(product(2, "Ink", 30), -1), (product(2, "Ink", 31), 1)]);
        assert_eq!(edited.kind, ConflictKind::RowMissing);
        let changed = push(&[(product(3, "Cap", 6), -1)]);
        assert_eq!(changed.kind, ConflictKind::RowChanged);
        // The defaults of hidden columns can collide as well.
        fx.sql("UPDATE products SET cost = 0 WHERE id = 3");
        let default = push(&[(product(9, "New", 1), 1)]);
        let taken = ConflictKind::UniqueTaken("products_cost".into());
        assert_eq!((default.kind, default.expected), (taken, None));
        assert_eq!(default.current, tuple(product(3, "Cap", 5)));
        for conflict in found {
            assert!(!conflict.contains("77"), "{conflict}");
        }
    });
}

/// An ordinary view can contain rows for which it fails. The reason may quote a hidden value.
#[test]
fn a_view_that_fails_for_a_stored_row_does_not_reveal_it() {
    let fx = TestDb::new("failing");
    fx.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, secret VARCHAR NOT NULL
                         DEFAULT '1');
         CREATE UNIQUE INDEX t_name ON t (name);
         INSERT INTO t VALUES (1, 'a', 'hush'), (2, 'b', '5');
         CREATE VIEW v AS SELECT id, name, CAST(secret AS BIGINT) AS n FROM t",
    );
    let row = |id, name: &str, n| vec![int(id), text(name), int(n)];
    let sql = SqlSession::new(Arc::clone(&fx)).execute("SELECT * FROM v");
    assert!(sql.unwrap_err().to_string().contains("hush"));
    // The row is retracted, or holds the key or the name of a new row.
    for delta in [
        (row(1, "a", 1), -1),
        (row(1, "c", 1), 1),
        (row(3, "a", 1), 1),
    ] {
        let mut txn = fx.begin_owned_txn();
        let err = txn.apply_zset(&[fx.delta("v", &[delta])]).unwrap_err();
        assert!(matches!(err, Error::SqlExec(_)), "{err:?}");
        assert!(!format!("{err:?} {err}").contains("hush"), "{err:?}");
        // Other rows can still be changed, also in the same transaction.
        txn.apply_zset(&[fx.delta("v", &[(row(2, "b", 5), -1), (row(2, "c", 5), 1)])])
            .unwrap();
        txn.abort().unwrap();
    }
}

#[test]
fn rows_that_the_view_would_not_show_are_rejected() {
    for kind in KINDS {
        let fx = TestDb::new(&format!("rejected_{kind:?}"));
        fx.sql(PRODUCTS);
        fx.sql(&kind.create(
            "cheap",
            "SELECT id, name, price, price * 2 AS twice, price / cost AS ratio, name AS label
             FROM products WHERE price < 100",
        ));
        let row = |id, price, twice, ratio| {
            vec![int(id), text("x"), int(price), int(twice), ratio, text("x")]
        };
        let old = query(&fx, "SELECT * FROM cheap WHERE id = 1").remove(0);
        let ratio = old[4].clone();
        let mut new = old.clone();
        let push = |new: Vec<Value>| fx.apply(&[fx.delta("cheap", &[(old.clone(), -1), (new, 1)])]);

        new[2] = int(100);
        new[3] = int(200);
        let reason = rejection(push(new.clone()));
        assert!(reason.contains("filter of view 'cheap'"), "{reason}");
        new[2] = int(25);
        let reason = rejection(push(new.clone()));
        assert!(reason.contains("read-only column 'twice'"), "{reason}");
        // Two outputs show `name`, so neither writes it.
        let mut renamed = old.clone();
        (renamed[1], renamed[5]) = (text("Pencil"), text("Pencil"));
        let reason = rejection(push(renamed));
        assert!(reason.contains("read-only column 'name'"), "{reason}");
        // `cost` is 0 by default. The message does not say more than that.
        let result = fx.apply(&[fx.delta("cheap", &[(row(9, 1, 2, ratio.clone()), 1)])]);
        assert!(
            matches!(result, Err(Error::NotNullViolation { .. })),
            "{result:?}"
        );

        // Integer division gives 24 / 12 = 2.
        (new[2], new[3], new[4]) = (int(24), int(48), {
            let sql = "SELECT CAST(24 AS BIGINT) / cost FROM products WHERE id = 1";
            query(&fx, sql).remove(0).remove(0)
        });
        push(new.clone()).unwrap();
        assert_eq!(
            query(&fx, "SELECT price, cost FROM products WHERE id = 1"),
            [ints(&[24, 12])]
        );
    }

    let fx = TestDb::new("rejected_shape");
    fx.sql(PRODUCTS);
    fx.sql(&catalog(Kind::Sync, true));
    fx.sql(&Kind::Ordinary.create(
        "fails",
        "SELECT id, name, price, 1 / cost AS c FROM products WHERE listed",
    ));
    let pen = || product(1, "Pen", 20);
    let cases: [(&str, Vec<IngestDelta>); 6] = [
        (
            "weight above 1",
            vec![fx.delta("catalog", &[(product(9, "New", 1), 2)])],
        ),
        ("weight above 1", vec![fx.delta("catalog", &[(pen(), -2)])]),
        (
            "same key in unique index",
            vec![fx.delta(
                "catalog",
                &[(product(9, "A", 1), 1), (product(9, "B", 1), 1)],
            )],
        ),
        (
            "two deltas for table 'products'",
            vec![
                fx.delta("catalog", &[(pen(), -1)]),
                fx.delta("products", &[]),
            ],
        ),
        (
            "the delta has 5 columns, the target has 3",
            vec![IngestDelta {
                target: fx.ingest_target("catalog").unwrap(),
                rows: fx.delta("products", &[]).rows,
            }],
        ),
        (
            "an expression of the view fails for an inserted row",
            vec![fx.delta("fails", &[([product(9, "New", 1), ints(&[1])].concat(), 1)])],
        ),
    ];
    let before = query(&fx, "SELECT * FROM products ORDER BY id");
    for (expected, delta) in &cases {
        let mut txn = fx.begin_owned_txn();
        let reason = rejection(txn.apply_zset(delta));
        assert!(reason.contains(expected), "{reason}");
        // The transaction is still usable.
        txn.apply_zset(&[fx.delta("catalog", &[(pen(), -1), (pen(), 1)])])
            .unwrap();
        txn.commit().unwrap();
    }
    let renamed = ExecBatch::new(
        fdb::exec::batch::rows_to_record_batch(
            fx.ingest_target("lower_catalog").unwrap().schema(),
            &[vec![int(1), int(9), Value::Bool(true), text("New")]],
        )
        .unwrap(),
    );
    let mut lower = fx.delta("lower_catalog", &[]);
    lower.rows = renamed;
    fx.apply(&[lower.clone()]).unwrap();
    lower.target = fx.ingest_target("fails").unwrap();
    assert!(rejection(fx.apply(&[lower])).contains("does not match column"));
    let after = query(&fx, "SELECT * FROM products WHERE id < 9 ORDER BY id");
    assert_eq!(after, before);
}

#[test]
fn views_that_cannot_be_targets_are_refused_with_the_reason() {
    let fx = TestDb::new("ineligible");
    fx.sql(PRODUCTS);
    fx.sql(
        "CREATE TABLE other (id BIGINT PRIMARY KEY, n BIGINT);
         CREATE TABLE tags (code BIGINT, tag VARCHAR NOT NULL, note VARCHAR);
         CREATE UNIQUE INDEX tags_code ON tags (code)",
    );
    let shape = "not a plain projection and filter";
    let identify = "does not identify the rows";
    let cases = [
        (
            "SELECT p.id, o.n FROM products p JOIN other o ON p.id = o.id",
            shape,
        ),
        ("SELECT id, COUNT(*) AS n FROM products GROUP BY id", shape),
        ("SELECT DISTINCT id, name FROM products", shape),
        (
            "SELECT id, n FROM other UNION ALL SELECT id, price FROM products",
            shape,
        ),
        (
            "SELECT id FROM products WHERE id IN (SELECT id FROM other)",
            shape,
        ),
        (
            "WITH c AS (SELECT id FROM products) SELECT id FROM c",
            shape,
        ),
        (
            "SELECT id FROM (SELECT id FROM products) AS d",
            "is not a table or view",
        ),
        (
            "SELECT id + 0 AS id, price * 2 AS twice FROM products",
            "no writable column",
        ),
        ("SELECT id, id AS again FROM other", "no writable column"),
        ("SELECT name, price FROM products", identify),
        // The code can be NULL, so it does not identify a row.
        ("SELECT code, tag FROM tags", identify),
        (
            "SELECT id + 0 AS id, name, price, cost, listed FROM products",
            identify,
        ),
    ];
    for kind in [Kind::Ordinary, Kind::Sync, Kind::Async, Kind::InMemory] {
        for (i, (select, reason)) in cases.iter().enumerate() {
            let view = format!("v{i}");
            fx.sql(&kind.create(&view, select));
            // Also below a view that only passes the rows on.
            fx.sql(&kind.create("above", &format!("SELECT * FROM {view}")));
            for name in [view.as_str(), "above"] {
                match fx.ingest_target(name) {
                    Err(Error::IngestTargetInvalid(message)) => {
                        assert!(message.contains(reason), "{kind:?} {select}: {message}");
                        assert!(message.contains(name), "{message}");
                    }
                    other => panic!("{kind:?} {select}: {other:?}"),
                }
            }
            let word = if kind.is_materialized() {
                "MATERIALIZED"
            } else {
                ""
            };
            fx.sql(&format!("DROP {word} VIEW above; DROP {word} VIEW {view}"));
        }
    }
    for clause in ["ORDER BY id", "LIMIT 5", "LIMIT ALL", "OFFSET 1"] {
        fx.sql(&Kind::Ordinary.create("v", &format!("SELECT id, name FROM products {clause}")));
        let err = fx.ingest_target("v").unwrap_err().to_string();
        assert!(err.contains(shape), "{clause}: {err}");
        fx.sql("DROP VIEW v");
    }
    // A materialized view must not lose the clause on the way through its stored text.
    fx.sql(&Kind::Sync.create("v", "SELECT id, name FROM products LIMIT ALL"));
    assert!(
        fx.ingest_target("v")
            .unwrap_err()
            .to_string()
            .contains(shape)
    );

    // A trigger for any event, on any view of the chain.
    fx.sql(&catalog(Kind::Ordinary, true));
    fx.ingest_target("catalog").unwrap();
    for (view, event) in [("catalog", "DELETE"), ("lower_catalog", "UPDATE")] {
        fx.sql(&format!(
            "CREATE TRIGGER tr INSTEAD OF {event} ON {view} FOR EACH ROW
             BEGIN DELETE FROM other WHERE id = 1; END"
        ));
        let err = fx.ingest_target("catalog").unwrap_err().to_string();
        assert!(
            err.contains(&format!(
                "view '{view}' has the INSTEAD OF {event} trigger 'tr'"
            )),
            "{err}"
        );
        fx.sql(&format!("DROP TRIGGER tr ON {view}"));
    }
    fx.ingest_target("catalog").unwrap();
}

#[test]
fn a_view_of_all_columns_needs_no_key() {
    for kind in KINDS {
        let fx = TestDb::new(&format!("keyless_{kind:?}"));
        fx.sql(
            "CREATE TABLE t (a BIGINT, b VARCHAR, f DOUBLE);
             INSERT INTO t VALUES (1, 'x', 0.1), (1, 'x', 0.1), (1, 'x', 0.1), (-5, 'y', 1)",
        );
        fx.sql(&kind.create("v", "SELECT f * 3 AS f3, b, a, f FROM t WHERE a > 0"));
        let row = |a: i64, f3: f64, f: f64| {
            vec![Value::Float64(f3), text("x"), int(a), Value::Float64(f)]
        };
        let copies = || row(1, 0.1 * 3.0, 0.1);
        assert_eq!(contents(&fx, kind, "v"), zset(&[(copies(), 3)]));

        let conflict = single_conflict(fx.apply(&[fx.delta("v", &[(copies(), -4)])]));
        assert_eq!(conflict.kind, ConflictKind::TooFewCopies);
        assert_eq!(
            (&conflict.expected, &conflict.current),
            (&tuple(copies()), &tuple(copies()))
        );
        // Rows that the view cannot contain: hidden by the filter, or with a wrong value.
        for missing in [
            vec![Value::Float64(3.0), text("y"), int(-5), Value::Float64(1.0)],
            row(1, 0.3, 0.1),
        ] {
            let conflict = single_conflict(fx.apply(&[fx.delta("v", &[(missing.clone(), -1)])]));
            assert_eq!(conflict.kind, ConflictKind::RowMissing);
            assert_eq!(conflict.expected, tuple(missing));
        }
        // 0.3 is not 0.1 * 3.
        let wrong = rejection(fx.apply(&[fx.delta("v", &[(row(2, 0.3, 0.1), 1)])]));
        assert!(wrong.contains("'f3'"), "{wrong}");

        let delta = [(copies(), -2), (row(2, 0.7 * 3.0, 0.7), 2)];
        fx.apply(&[fx.delta("v", &delta)]).unwrap();
        assert_eq!(
            contents(&fx, kind, "v"),
            zset(&[(copies(), 1), delta[1].clone()])
        );
        assert_eq!(query(&fx, "SELECT COUNT(*) FROM t"), [ints(&[4])]);

        // A nullable unique index finds the row, but the view does not show what it holds now.
        fx.sql(
            "DELETE FROM t; CREATE UNIQUE INDEX t_b ON t (b); INSERT INTO t VALUES (-1, 'x', 0.1)",
        );
        let conflict = single_conflict(fx.apply(&[fx.delta("v", &[(copies(), -1)])]));
        assert_eq!(
            (conflict.kind, conflict.current),
            (ConflictKind::RowMissing, None)
        );

        // No stored row can have a value for which the view fails.
        fx.sql(&kind.create("w", "SELECT a, b, f, 10 / a AS tenth FROM t"));
        let impossible = vec![int(0), text("x"), Value::Float64(0.1), int(0)];
        let reason = rejection(fx.apply(&[fx.delta("w", &[(impossible, -1)])]));
        assert!(reason.contains("fails for a retracted row"), "{reason}");

        // The view does not show the new column.
        fx.sql("ALTER TABLE t ADD COLUMN extra BIGINT");
        let err = fx.ingest_target("v").unwrap_err().to_string();
        assert!(err.contains("does not identify the rows"), "{err}");
    }
}

#[test]
fn a_unique_index_can_be_the_key() {
    for kind in KINDS {
        let fx = TestDb::new(&format!("unique_{kind:?}"));
        // The view hides the primary key, which has no default.
        fx.sql(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b VARCHAR NOT NULL, n BIGINT);
             CREATE UNIQUE INDEX t_ab ON t (a, b);
             INSERT INTO t VALUES (1, 1, 'x', 10), (2, 1, 'y', 20)",
        );
        fx.sql(&kind.create("v", "SELECT b, n, a FROM t"));
        let row = |b: &str, n: i64| vec![text(b), int(n), int(1)];
        let swapped = [
            (row("x", 10), -1),
            (row("x", 20), 1),
            (row("y", 20), -1),
            (row("y", 10), 1),
        ];
        assert_eq!(fx.apply(&[fx.delta("v", &swapped)]).unwrap().updated, 2);
        let stored = query(&fx, "SELECT id, n FROM t ORDER BY id");
        assert_eq!(stored, [ints(&[1, 20]), ints(&[2, 10])]);
        let result = fx.apply(&[fx.delta("v", &[(row("z", 1), 1)])]);
        assert!(
            matches!(result, Err(Error::NotNullViolation { .. })),
            "{result:?}"
        );
    }
}

#[test]
fn changes_of_the_views_invalidate_targets() {
    let recreate = |kind: Kind| {
        let word = if kind.is_materialized() {
            "MATERIALIZED"
        } else {
            ""
        };
        format!(
            "DROP {word} VIEW catalog; DROP {word} VIEW lower_catalog; {}",
            catalog(kind, true)
        )
    };
    let trigger = "CREATE TRIGGER tr INSTEAD OF INSERT ON lower_catalog FOR EACH ROW
         BEGIN DELETE FROM products WHERE id = 1; END;
         DROP TRIGGER tr ON lower_catalog";
    for kind in KINDS {
        let mut fx = TestDb::new(&format!("stale_{kind:?}"));
        fx.sql(PRODUCTS);
        // Bound to the columns the table has now, not to later ones.
        fx.sql(&catalog(kind, true));
        fx.sql(&kind.create("everything", "SELECT * FROM products"));
        let mut changes = vec![
            recreate(kind),
            "ALTER TABLE products ADD COLUMN secret VARCHAR DEFAULT 'hush'".into(),
            "CREATE INDEX products_price ON products (price)".into(),
        ];
        if kind == Kind::Ordinary {
            changes.push(trigger.into());
        }
        for (step, change) in changes.iter().enumerate() {
            let stale = fx.delta("catalog", &[]);
            assert_eq!(stale.target, fx.ingest_target("catalog").unwrap());
            fx.apply(std::slice::from_ref(&stale)).unwrap();
            fx.sql(change);
            assert_ne!(stale.target, fx.ingest_target("catalog").unwrap());
            assert!(is_stale(fx.apply(&[stale])), "{kind:?}: {change}");
            // Resolving again is enough.
            let price = 20 + step as i64;
            let edit = [
                (product(1, "Pen", price), -1),
                (product(1, "Pen", price + 1), 1),
            ];
            fx.apply(&[fx.delta("catalog", &edit)]).unwrap();
        }
        assert_eq!(
            fx.ingest_target("everything")
                .unwrap()
                .schema()
                .fields()
                .len(),
            5
        );
        if matches!(kind, Kind::InMemory | Kind::InMemoryAsync) {
            continue;
        }
        // The saved definition is bound the same way after a restart.
        fx.reopen();
        let price = 20 + changes.len() as i64;
        let old = vec![int(1), text("Pen"), int(price), int(12), Value::Bool(true)];
        let mut new = old.clone();
        new[3] = int(13);
        fx.apply(&[fx.delta("everything", &[(old, -1), (new, 1)])])
            .unwrap();
        let stored = query(&fx, "SELECT cost, secret FROM products WHERE id = 1");
        assert_eq!(stored, [[int(13), text("hush")]]);
    }
}

#[test]
fn sql_still_cannot_write_to_materialized_views() {
    let fx = TestDb::new("sql_writes");
    fx.sql(PRODUCTS);
    fx.sql(&catalog(Kind::Sync, false));
    for sql in [
        "INSERT INTO catalog VALUES (9, 'New', 1)",
        "UPDATE catalog SET price = 1",
        "DELETE FROM catalog",
    ] {
        assert!(
            SqlSession::new(Arc::clone(&fx)).execute(sql).is_err(),
            "{sql}"
        );
    }
    assert_eq!(query(&fx, "SELECT COUNT(*) FROM products"), [ints(&[2])]);
}

/// A view that keeps event-time state can refuse the commit. The caller sees its error.
#[test]
fn errors_of_other_views_reach_the_caller() {
    let fx = TestDb::new("late");
    fx.sql(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, ts TIMESTAMP NOT NULL);
         CREATE TABLE prices (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, ts TIMESTAMP NOT NULL);
         INSERT INTO events VALUES (1, 1, CAST(5000 AS TIMESTAMP));
         CREATE MATERIALIZED VIEW joined AS
             SELECT e.id, p.id AS price FROM events e ASOF JOIN prices p
             MATCH_CONDITION (e.ts >= p.ts) ON e.k = p.k;
         CREATE MATERIALIZED VIEW v AS SELECT id, k, ts FROM events",
    );
    fx.advance_view_event_time("joined", 1000).unwrap();
    let mut stream = fx.open_ingest_stream("late").unwrap();
    let row = |id, ts| vec![int(id), int(1), Value::Timestamp(ts)];
    let late = [fx.delta("v", &[(row(2, 999), 1)])];
    let result = stream.push(1, &late);
    assert!(matches!(result, Err(Error::LateEvent { .. })), "{result:?}");
    // The number is still free.
    let on_time = [fx.delta("v", &[(row(2, 6000), 1)])];
    stream.push(1, &on_time).unwrap();
}

/// Random deltas through a view that hides columns and rows, next to changes that only the table
/// sees. An accepted delta changes the view by exactly its rows and nothing else.
#[test]
fn random_deltas_change_a_view_exactly() {
    const STEPS: usize = 120;
    std::thread::scope(|scope| {
        for (seed, kind) in (51..).zip(KINDS) {
            scope.spawn(move || random_deltas(kind, seed, STEPS));
        }
    });
}

/// Whether the delta of a random test fits the view and the table.
fn is_valid(view: &Rows, table: &Rows, delta: &Rows) -> bool {
    let sign = |sign: i64| delta.iter().filter(move |(_, weight)| weight * sign > 0);
    // Columns `id` and `code` are unique in the table, also in rows that the view hides.
    let unique = |column: usize| {
        let mut keys: Vec<_> = table.iter().map(|(row, _)| row[column].clone()).collect();
        keys.retain(|key| !sign(-1).any(|(row, _)| row[column] == *key));
        keys.extend(sign(1).map(|(row, _)| row[column].clone()));
        let all = keys.len();
        keys.sort();
        keys.dedup();
        keys.len() == all
    };
    let passes = |row: &fdb::RowTuple| !matches!(row[2].0, Value::Int64(n) if n >= 90);
    delta.iter().all(|(_, weight)| weight.abs() == 1)
        && sign(-1).all(|(row, _)| view.weight(row) == 1)
        && sign(1).all(|(row, _)| passes(row))
        && unique(0)
        && unique(1)
}

fn random_deltas(kind: Kind, seed: u64, steps: usize) {
    println!("{kind:?}: seed {seed}");
    let fx = TestDb::new(&format!("random_{kind:?}"));
    fx.sql(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, code BIGINT NOT NULL, n BIGINT, f DOUBLE,
                         hidden BIGINT NOT NULL DEFAULT -1, shown BOOLEAN NOT NULL DEFAULT TRUE);
         CREATE UNIQUE INDEX t_code ON t (code)",
    );
    let lower = "SELECT f, n, code, id, n % 7 AS rest FROM t WHERE shown";
    let upper = "SELECT id, code, n, f, f * 0.1 + rest AS mix FROM low WHERE n IS NULL OR n < 90";
    fx.sql(&(kind.create("low", lower) + &kind.create("v", upper)));
    let mut feed = kind
        .is_materialized()
        .then(|| fx.open_view_cdc_reader("v").unwrap());
    let mut rng = Rng(seed);
    let mut outcomes = [0; 4];
    // Builds a row that fits the expressions, mostly.
    let row = |rng: &mut Rng, id: i64| {
        let n = rng.pick(&[None, Some(1), Some(8), Some(95), Some(33)]);
        let f = rng.pick(&[None, Some(0.3), Some(-0.0), Some(f64::NAN), Some(1e300)]);
        let mix = n.zip(f).map(|(n, f)| f * 0.1 + (n % 7) as f64);
        let float = |f: Option<f64>| f.map_or(Value::Null, Value::Float64);
        let code = int(rng.below(60) as i64);
        vec![
            int(id),
            code,
            n.map_or(Value::Null, int),
            float(f),
            float(mix),
        ]
    };
    for step in 0..steps {
        let at = format!("{kind:?}, seed {seed}, step {step}");
        if rng.below(3) == 0 {
            let id = rng.below(30);
            let change = rng.pick(&["shown = NOT shown", "hidden = hidden + 1000", "n = 5"]);
            fx.sql(&format!("UPDATE t SET {change} WHERE id = {id}"));
        }
        let before = contents(&fx, kind, "v");
        let table_before = fx.rows("t");
        if let Some(feed) = &mut feed {
            delivered(&fx, "v", feed);
        }
        let shown: Vec<Vec<Value>> = before
            .iter()
            .map(|(row, _)| row.iter().map(|value| value.0.clone()).collect())
            .collect();
        let mut delta = Vec::new();
        for _ in 0..=rng.below(3) {
            let new_id = rng.below(30) as i64;
            if shown.is_empty() || rng.below(3) == 0 {
                delta.push((row(&mut rng, new_id), 1));
                continue;
            }
            let old = rng.pick(&shown);
            let Value::Int64(id) = old[0] else {
                panic!("{old:?}")
            };
            delta.push((old, -1));
            match rng.below(4) {
                0 => {}
                1 => delta.push((row(&mut rng, new_id), 1)),
                _ => delta.push((row(&mut rng, id), 1)),
            }
        }
        let folded = zset(&delta);
        let valid = is_valid(&before, &table_before, &folded);
        let changed = match fx.apply(&[fx.delta("v", &delta)]) {
            Ok(_) => {
                outcomes[0] += 1;
                assert!(valid, "{at}: applied {folded:?}");
                folded.clone()
            }
            Err(err) => {
                let outcome = match err {
                    Error::IngestConflict { .. } => 1,
                    Error::IngestRejected { .. } => 2,
                    err => panic!("{at}: {err}"),
                };
                assert!(!valid, "{at}: {err} for {folded:?}");
                outcomes[outcome] += 1;
                assert_eq!(fx.rows("t"), table_before, "{at}");
                Rows::new()
            }
        };
        let mut expected = before.clone();
        expected.add_assign(&changed);
        assert_eq!(contents(&fx, kind, "v"), expected, "{at}");
        if let Some(feed) = &mut feed {
            assert_eq!(delivered(&fx, "v", feed), changed, "{at}: feed");
        }
        // Whatever the view hides stays, unless the row was deleted. New rows have the defaults.
        let hidden = |rows: &Rows| -> std::collections::BTreeMap<_, _> {
            let part = |row: &fdb::RowTuple| (row[0].clone(), (row[4].clone(), row[5].clone()));
            rows.iter().map(|(row, _)| part(row)).collect()
        };
        let old = hidden(&table_before);
        let retracted: Vec<_> = (folded.iter().filter(|(_, w)| *w < 0))
            .map(|(row, _)| row[0].clone())
            .collect();
        for (id, values) in hidden(&fx.rows("t")) {
            match old.get(&id) {
                Some(kept) => assert_eq!(&values, kept, "{at}: {id:?}"),
                None => {
                    outcomes[3] += 1;
                    let default = (int(-1), Value::Bool(true));
                    assert_eq!((values.0.0, values.1.0), default, "{at}: {id:?}");
                }
            }
        }
        if changed.is_empty() {
            continue;
        }
        for id in retracted {
            let replaced = folded.iter().any(|(row, w)| w > 0 && row[0] == id);
            assert_eq!(
                hidden(&fx.rows("t")).contains_key(&id),
                replaced,
                "{at}: {id:?}"
            );
        }
    }
    println!("{kind:?}: seed {seed}: applied, conflict, rejected, new rows {outcomes:?}");
    assert!(outcomes.iter().all(|&count| count > 5), "{outcomes:?}");
}

/// Several clients edit one view while the table changes, lose connections and get into
/// conflicts. No edit is ever displayed twice, and in the end all of them show the same rows.
#[test]
fn clients_converge_and_never_show_an_edit_twice() {
    std::thread::scope(|scope| {
        for (seed, (kind, durable)) in (61..).zip([
            (Kind::Sync, false),
            (Kind::Sync, true),
            (Kind::Async, false),
            (Kind::Async, true),
            (Kind::InMemory, false),
            (Kind::InMemoryAsync, false),
        ]) {
            scope.spawn(move || run_clients(kind, durable, seed));
        }
    });
}

fn run_clients(kind: Kind, durable: bool, seed: u64) {
    println!("{kind:?}, durable slot: {durable}, seed {seed}");
    let fx = TestDb::new(&format!("clients_{kind:?}_{durable}"));
    fx.sql(PRODUCTS);
    fx.sql(
        "INSERT INTO products SELECT n, 'start', n, n, TRUE FROM generate_series(3, 20) AS g(n)",
    );
    fx.sql(&catalog(kind, seed.is_multiple_of(2)));
    let mut clients: Vec<_> = (0..3)
        .map(|i| ViewClient::new(&fx, &format!("client-{i}"), "catalog", durable))
        .collect();
    let mut rng = Rng(seed);
    for step in 0..400 {
        let i = rng.below(clients.len());
        let client = &mut clients[i];
        match rng.below(20) {
            0..=5 => client.edit(random_change(&mut rng, i, step)),
            6..=10 => _ = client.push(),
            11..=15 => client.receive(),
            16 => client.push_without_answer(),
            17 => client.reconnect(),
            action => {
                let change = match action {
                    18 => format!("name = 'table-{step}', price = price + 1"),
                    _ => "listed = NOT listed, name = name || '!'".into(),
                };
                let id = rng.below(40);
                fx.sql(&format!("UPDATE products SET {change} WHERE id = {id}"));
            }
        }
        clients[i].check();
    }
    for client in &mut clients {
        client.settle();
        client.check();
    }
    let expected = contents(&fx, kind, "catalog");
    let last = fx.latest_commit_ts();
    for client in &mut clients {
        client.catch_up(last);
        assert_eq!(client.displayed(), expected);
        assert_eq!(client.confirmed(), &expected);
    }
    let conflicts: usize = clients.iter().map(|client| client.conflicts).sum();
    let given_up: usize = clients.iter().map(|client| client.given_up).sum();
    println!("{kind:?}, seed {seed}: {conflicts} conflicts, {given_up} edits given up");
    assert!(conflicts > 5, "{conflicts} conflicts");
}
