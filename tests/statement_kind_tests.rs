//! Sessions that allow only some kinds of statements, see [`SqlSession::set_allowed`].

mod support;

use std::sync::Arc;

use StatementKind::*;
use fdb::{Error, SqlSession, StatementKind, Value};
use support::*;

const SCHEMA: &str = "
    CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT);
    INSERT INTO t VALUES (1, 10), (2, 20);
    CREATE TABLE plain (id BIGINT PRIMARY KEY, n BIGINT);
    CREATE INDEX plain_n ON plain (n);
    CREATE VIEW simple AS SELECT id, n FROM t;
    CREATE VIEW fired AS SELECT id, MAX(n) AS n FROM t GROUP BY id;
    CREATE TRIGGER fire INSTEAD OF INSERT ON fired FOR EACH ROW
        BEGIN INSERT INTO plain VALUES (NEW.id, NEW.n); END;
    CREATE MATERIALIZED VIEW m AS SELECT id, n FROM t;
    CREATE USER ada;
    GRANT SELECT, INSERT ON t TO ada;";

/// Every statement of the SQL reference, with other spellings where the parser takes other paths.
const STATEMENTS: &[(StatementKind, &str)] = &[
    (Query, "SELECT * FROM t"),
    (Query, "SELECT * FROM t WHERE _row_id = 1"),
    (
        Query,
        "WITH a AS (SELECT id FROM t) SELECT * FROM a UNION ALL SELECT id FROM plain",
    ),
    (Query, "VALUES (1), (2)"),
    (Query, "/* INSERT */ ; (SELECT id FROM t)"),
    (Query, "EXPLAIN SELECT * FROM t"),
    (Query, "EXPLAIN ANALYZE SELECT * FROM t"),
    (Query, "EXPLAIN LOGICAL SELECT * FROM t"),
    (Query, "EXPLAIN DBSP SELECT id FROM t"),
    (Write, "INSERT INTO t VALUES (3, 30)"),
    (Write, "INSERT INTO t SELECT id + 10, n FROM t RETURNING id"),
    (Write, "INSERT INTO simple VALUES (3, 30)"),
    (Write, "INSERT INTO fired VALUES (3, 30)"),
    (Write, "UPDATE t SET n = 1"),
    (Write, "DELETE FROM t WHERE id = 1"),
    (
        Write,
        "MERGE INTO t USING plain ON t.id = plain.id WHEN MATCHED THEN DELETE",
    ),
    (Write, "TRUNCATE plain"),
    (Write, "EXPLAIN DELETE FROM t"),
    (Write, "EXPLAIN UPDATE t SET n = 1"),
    (Transaction, "BEGIN"),
    (Transaction, "START TRANSACTION"),
    (Transaction, "COMMIT"),
    (Transaction, "ROLLBACK"),
    (Show, "SHOW TABLES"),
    (Show, "SHOW INDEXES"),
    (Show, "SHOW INDEXES FROM plain"),
    (Show, "SHOW TRIGGERS"),
    (Show, "SHOW USERS"),
    (Show, "SHOW GRANTS"),
    (Show, "SHOW GRANTS FOR ada"),
    (Show, "SHOW CDC CONFIG"),
    (Show, "SHOW CDC OBJECTS"),
    (Show, "SHOW INGEST STREAMS"),
    (Show, "SHOW SUBSCRIPTIONS"),
    (Show, "SHOW ALL"),
    (Show, "DESCRIBE t"),
    (Schema, "CREATE TABLE fresh (id BIGINT PRIMARY KEY)"),
    (Schema, "CREATE TEMP TABLE fresh (id BIGINT PRIMARY KEY)"),
    (Schema, "CREATE TABLE fresh AS SELECT * FROM t"),
    (Schema, "SELECT * INTO fresh FROM t"),
    (
        Schema,
        "SELECT id INTO fresh FROM t UNION ALL SELECT id FROM plain",
    ),
    (Schema, "ALTER TABLE plain RENAME TO renamed"),
    (Schema, "ALTER TABLE plain ADD COLUMN x BIGINT"),
    (Schema, "DROP TABLE plain"),
    (Schema, "CREATE INDEX t_n ON t (n)"),
    (Schema, "DROP INDEX plain_n"),
    (Schema, "CREATE VIEW fresh AS SELECT id FROM t"),
    (Schema, "DROP VIEW simple"),
    (Schema, "CREATE MATERIALIZED VIEW fresh AS SELECT id FROM t"),
    (
        Schema,
        "CREATE MATERIALIZED VIEW fresh IN MEMORY AS SELECT id FROM t",
    ),
    (
        Schema,
        "CREATE MATERIALIZED VIEW fresh REFRESH ASYNC AS SELECT id FROM t",
    ),
    (Schema, "DROP MATERIALIZED VIEW m"),
    (
        Schema,
        "CREATE TRIGGER other INSTEAD OF DELETE ON fired FOR EACH ROW
         BEGIN DELETE FROM t WHERE id = OLD.id; END",
    ),
    (Schema, "DROP TRIGGER fire ON fired"),
    (Schema, "EXPLAIN CREATE TABLE fresh AS SELECT * FROM t"),
    (Admin, "SET max_recursion_rounds = 77"),
    (Admin, "RESET ALL"),
    (Admin, "ALTER DATABASE SET CDC (min_retention_secs = 5)"),
    (Admin, "ALTER TABLE plain ENABLE CDC"),
    (
        Admin,
        "ALTER TABLE plain SET CDC RETENTION (min_retention_secs = 5)",
    ),
    (Admin, "ALTER MATERIALIZED VIEW m SET (ttl_secs = 100000)"),
    (
        Admin,
        "ALTER MATERIALIZED VIEW m SET CDC RETENTION (min_retention_secs = 5)",
    ),
    (Admin, "CREATE USER bob"),
    (Admin, "DROP USER ada"),
    (Admin, "GRANT SELECT ON plain TO ada"),
    (Admin, "REVOKE SELECT ON t FROM ada"),
    (Admin, "VACUUM"),
    (Admin, "VACUUM plain"),
    (Admin, "CHECKPOINT"),
];

/// All 64 sets.
fn sets() -> impl Iterator<Item = Vec<StatementKind>> {
    (0..64).map(|set: u32| {
        let kinds = StatementKind::ALL.into_iter().enumerate();
        kinds
            .filter(|(i, _)| set & (1 << i) != 0)
            .map(|(_, kind)| kind)
            .collect()
    })
}

fn others(kind: StatementKind) -> Vec<StatementKind> {
    let mut kinds = StatementKind::ALL.to_vec();
    kinds.retain(|other| *other != kind);
    kinds
}

fn is_refusal<T>(result: &fdb::Result<T>, kind: StatementKind) -> bool {
    matches!(result, Err(Error::StatementNotAllowed(refused)) if *refused == kind)
}

#[test]
fn every_statement_has_its_kind() {
    let db = TestDb::new("kinds_every");
    db.sql(SCHEMA);
    // An error about a missing name would show which names exist.
    let empty = TestDb::new("kinds_empty");
    empty.sql("CREATE USER ada");
    for (kind, sql) in STATEMENTS {
        let mut session = SqlSession::new(Arc::clone(&db));
        session.set_allowed(&[*kind]);
        let prepared = session.prepare(sql);
        let prepared = prepared.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(prepared.kind(), *kind, "{sql}");

        for db in [&db, &empty] {
            for user in [None, Some("ada")] {
                let mut session = SqlSession::new(Arc::clone(db));
                session.set_user(user).unwrap();
                session.set_allowed(&others(*kind));
                let result = session.prepare(sql);
                // Some are for the host alone, whatever its session allows.
                let for_host = matches!(
                    &result,
                    Err(Error::AccessDenied { relation: None, .. }) if user.is_some()
                );
                assert!(
                    for_host || is_refusal(&result, *kind),
                    "{sql}: {:?}",
                    result.err()
                );
            }
        }
    }
}

#[test]
fn a_session_runs_only_what_its_set_allows() {
    let db = TestDb::new("kinds_sets");
    db.sql("CREATE TABLE t (id BIGINT, n BIGINT)");
    // Each may run any number of times.
    let statements = [
        (Query, "SELECT id FROM t WHERE id = 0"),
        (Write, "INSERT INTO t VALUES (1, 1)"),
        (Transaction, "ROLLBACK"),
        (Show, "SHOW TABLES"),
        (Schema, "CREATE TABLE IF NOT EXISTS t (id BIGINT, n BIGINT)"),
        (Admin, "SET max_recursion_rounds = 77"),
    ];
    let mut inserted = 0;
    let mut count = 0;
    for set in sets() {
        for (kind, sql) in statements {
            let allowed = set.contains(&kind);
            let mut check =
                |how: &str,
                 session: &mut SqlSession,
                 run: &mut dyn FnMut(&mut SqlSession) -> fdb::Result<()>| {
                    if kind == Transaction {
                        session.set_allowed(&StatementKind::ALL);
                        session.execute("BEGIN").unwrap();
                    }
                    session.set_allowed(&set);
                    let result = run(session);
                    assert!(
                        if allowed {
                            result.is_ok()
                        } else {
                            is_refusal(&result, kind)
                        },
                        "{how} {sql} with {set:?}: {result:?}"
                    );
                    if kind == Transaction {
                        // A refused statement leaves the transaction open.
                        assert_eq!(session.in_transaction(), !allowed, "{how} {set:?}");
                    }
                    inserted += usize::from(kind == Write && allowed);
                    count += 1;
                };
            let new = || SqlSession::new(Arc::clone(&db));
            check("text", &mut new(), &mut |s| s.execute(sql).map(drop));
            check("batch", &mut new(), &mut |s| s.execute_batch(sql).map(drop));
            // Prepared while everything was allowed.
            let mut session = new();
            let prepared = session.prepare(sql).unwrap();
            check("prepared", &mut session, &mut |s| {
                s.execute_prepared(&prepared, &[]).map(drop)
            });
            if kind == Query {
                check("stream", &mut new(), &mut |s| {
                    s.execute_stream(sql).map(drop)
                });
                check("prepared stream", &mut session, &mut |s| {
                    s.execute_prepared_stream(&prepared, &[]).map(drop)
                });
            }
        }
    }
    assert_eq!(count, 64 * (6 * 3 + 2));
    assert_eq!(inserted, 32 * 3);
    assert_eq!(query(&db, "SELECT id FROM t").len(), inserted);
}

#[test]
fn a_batch_stops_at_the_first_statement_that_is_not_allowed() {
    let db = TestDb::new("kinds_batch");
    db.sql(SCHEMA);
    let mut session = SqlSession::new(Arc::clone(&db));
    session.set_allowed(&[Query, Write, Transaction]);
    let result = session.execute_batch(
        "INSERT INTO t VALUES (3, 30); DROP TABLE plain; INSERT INTO t VALUES (4, 40)",
    );
    assert!(is_refusal(&result, Schema));
    let ids = || query(&db, "SELECT id FROM t ORDER BY id").concat();
    assert_eq!(ids(), ints(&[1, 2, 3]));
    assert!(db.table_id("plain").is_ok());

    // An open transaction goes on.
    let result = session.execute_batch("BEGIN; INSERT INTO t VALUES (5, 50); CHECKPOINT; COMMIT");
    assert!(is_refusal(&result, Admin));
    session.execute("COMMIT").unwrap();
    assert_eq!(ids(), ints(&[1, 2, 3, 5]));
    let error = session.execute("VACUUM").unwrap_err();
    assert_eq!(
        error.to_string(),
        "this session does not allow admin statements"
    );
}

#[test]
fn deltas_are_writes_and_view_readers_are_queries() {
    let db = TestDb::new("kinds_zsets");
    db.sql(SCHEMA);
    for user in [None, Some("ada")] {
        let mut session = SqlSession::new(Arc::clone(&db));
        session.set_user(user).unwrap();
        for set in sets() {
            session.set_allowed(&set);
            // Resolving a name does not write.
            let target = session.ingest_target("t").unwrap();
            let row = [delta_for(&target, &[(ints(&[9, 90]), 1)])];
            let checked = session.check_zset(&row);
            if set.contains(&Write) {
                checked.unwrap();
            } else {
                assert!(is_refusal(&checked, Write), "{set:?}");
                assert!(is_refusal(&session.apply_zset(&row), Write), "{set:?}");
            }
            let reader = session.open_view_cdc_reader_with_snapshot("m").map(drop);
            let missing = session.open_view_cdc_reader_with_snapshot("no").map(drop);
            assert_eq!(is_refusal(&reader, Query), !set.contains(&Query));
            assert_eq!(is_refusal(&missing, Query), !set.contains(&Query));
        }
    }
    assert_eq!(query(&db, "SELECT COUNT(*) FROM t"), [[Value::Int64(2)]]);
}
