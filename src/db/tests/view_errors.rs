//! What a statement gets to see if a relation or the definition of a view cannot be used.
//!
//! An error must not tell a user more than its rights do. So all of these texts are recorded in
//! `view_errors.txt`. A difference there has to be intended.

use std::cell::{Cell, RefCell};
use std::fmt::Write;

use super::*;
use crate::rights::Caller;
use crate::sql::binder::{
    OrdinaryView, OrdinaryViews, ReadAccess, RelationCatalog, RelationTable, RelationView,
    ViewFailure, bind_view_definition,
};
use crate::sql::temp_store::SessionCatalog;
use crate::{SqlResult, SqlSession};

const EXPECTED: &str = include_str!("view_errors.txt");

/// `maker` creates views and `app` reads. The host does both.
const SETUP: &str = "
    CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, secret VARCHAR);
    CREATE TABLE hidden (id BIGINT PRIMARY KEY);
    CREATE TABLE inbox (id BIGINT PRIMARY KEY, body VARCHAR);
    CREATE VIEW v AS SELECT id, space FROM t;
    CREATE VIEW over_v AS SELECT id FROM v;
    CREATE VIEW hidden_v AS SELECT id FROM hidden;
    CREATE MATERIALIZED VIEW m AS SELECT id, space FROM t;
    CREATE MATERIALIZED VIEW hidden_m AS SELECT id FROM hidden;
    CREATE USER app;
    CREATE USER maker;
    GRANT CREATE VIEW ON DATABASE TO maker;
    GRANT SELECT (id, space), INSERT (id, space), DELETE ON t TO app WHERE space = 1;
    GRANT INSERT ON inbox TO app;
    GRANT SELECT, UPDATE ON v TO app WHERE id > 0;
    GRANT SELECT ON over_v TO app;
    GRANT SELECT ON m TO app;
    GRANT SELECT, INSERT, DELETE ON t TO maker WHERE space = 1;
    GRANT SELECT ON over_v TO maker;";

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
    log: String,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = stage3_test_dir(&format!("view_errors_{name}"));
        let config = DbConfig {
            sync_on_commit: false,
            ..DbConfig::default()
        };
        let db = Arc::new(Database::open(&dir, config).unwrap());
        let mut fx = Self {
            dir,
            db,
            log: String::new(),
        };
        fx.run(SETUP);
        writeln!(fx.log, "# {name}").unwrap();
        fx
    }

    fn session(&self, user: &str) -> SqlSession {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        if user != "host" {
            session.set_user(Some(user)).unwrap();
        }
        session
    }

    /// Statements of the host that have to work.
    fn run(&self, sql: &str) {
        let done = self.session("host").execute_batch(sql);
        done.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn run_as(&self, user: &str, sql: &str) {
        let done = self.session(user).execute(sql);
        done.unwrap_or_else(|e| panic!("{user}: {sql}: {e}"));
    }

    fn record<T>(&mut self, what: &str, result: Result<T>) {
        let result = match result {
            Ok(_) => "ok".into(),
            Err(e) => format!("{e:?}"),
        };
        writeln!(self.log, "{what} => {result}").unwrap();
    }

    fn statements(&mut self, users: &[&str], statements: &[&str]) {
        for user in users {
            for sql in statements {
                let result: Result<SqlResult> = self.session(user).execute(sql);
                self.record(&format!("{user}: {sql}"), result);
            }
        }
    }

    /// Bind `sql` while the host runs `change`, for each of `users` in a database of its own.
    fn meanwhile(log: &mut String, users: &[&str], sql: &str, at: At, change: &str) {
        for user in users {
            let mut fx = Self::new("race");
            fx.log.clear();
            fx.run_as("maker", "CREATE VIEW made AS SELECT id, space FROM t");
            fx.run(
                "CREATE VIEW over_made AS SELECT id FROM made;
                 GRANT SELECT ON made TO app; GRANT SELECT ON over_made TO app;",
            );
            let rights = fx.db.rights().current();
            let caller = (*user != "host").then(|| Caller {
                user: rights.user(user).unwrap(),
                rights: &rights,
            });
            let result = {
                let run = || fx.run(change);
                let catalog = Interrupted {
                    catalog: SessionCatalog {
                        caller,
                        ..SessionCatalog::permanent(&fx.db)
                    },
                    at,
                    left: Cell::new(1),
                    change: RefCell::new(Some(&run)),
                };
                let result = bind_view_definition(&catalog, sql).map(drop);
                assert!(catalog.change.borrow().is_none(), "{change} did not run");
                result
            };
            let change = change.split_whitespace().collect::<Vec<_>>().join(" ");
            fx.record(&format!("{user}: {sql}, {at:?} {change}"), result);
            log.push_str(&fx.log);
            fx.close();
        }
    }

    fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// When something else changes the catalog.
#[derive(Debug, Clone, Copy, PartialEq)]
enum At {
    /// After the rights to the first name were looked up, and before the name itself.
    Rights,
    /// After the first view was looked up, and before its definition is bound.
    View,
}

struct Interrupted<'a> {
    catalog: SessionCatalog<'a>,
    at: At,
    left: Cell<usize>,
    change: RefCell<Option<&'a dyn Fn()>>,
}

impl Interrupted<'_> {
    fn reached(&self, at: At) {
        if self.at == at && self.left.replace(0) == 1 {
            let change = self.change.borrow_mut().take();
            change.expect("runs once")();
        }
    }
}

impl RelationCatalog for Interrupted<'_> {
    fn lookup_udf(
        &self,
        _name: &str,
    ) -> crate::error::Result<Option<crate::exec::udf::ResolvedUdf>> {
        Ok(None)
    }

    fn ordinary_views(&self) -> Option<&dyn OrdinaryViews> {
        self.catalog.ordinary_views()
    }
    fn registered_view(&self, id: ViewId) -> Option<u64> {
        self.catalog.registered_view(id)
    }
    fn view_boundaries(&self) -> bool {
        // The binder asks for this between the two.
        self.reached(At::View);
        self.catalog.view_boundaries()
    }
    fn read_access(&self, name: &str) -> Result<Option<ReadAccess>> {
        let access = self.catalog.read_access(name);
        self.reached(At::Rights);
        access
    }
    fn relation_table(&self, name: &str) -> Result<Option<RelationTable>> {
        self.catalog.relation_table(name)
    }
    fn relation_view(&self, name: &str) -> Option<RelationView> {
        self.catalog.relation_view(name)
    }
}

#[test]
fn errors_show_what_the_rights_allow() {
    let mut log = String::new();
    let mut add = |fx: Fixture| {
        log.push_str(&fx.log);
        fx.close();
    };
    let everyone = ["host", "app", "maker"];

    let mut fx = Fixture::new("hidden and denied");
    fx.statements(
        &everyone,
        &[
            "SELECT * FROM missing",
            "SELECT * FROM hidden",
            "SELECT * FROM hidden_v",
            "SELECT * FROM hidden_m",
            "SELECT * FROM inbox",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM hidden)",
            "WITH c AS (SELECT * FROM hidden_v) SELECT * FROM c",
            "SELECT * FROM t",
            "SELECT * FROM v",
            "SELECT * FROM m",
            "SELECT secret FROM t",
            "SELECT t.secret FROM t",
            "SELECT id FROM t WHERE secret = 'x'",
            "SELECT _row_id FROM t",
            "SELECT _row_id FROM m",
            "DESCRIBE hidden",
            "DESCRIBE inbox",
            "SHOW INDEXES ON hidden",
            "INSERT INTO hidden VALUES (1)",
            "INSERT INTO hidden_v VALUES (1)",
            "INSERT INTO over_v VALUES (1)",
            "UPDATE v SET space = 1",
            "UPDATE over_v SET id = 1",
            "DELETE FROM v",
            "DELETE FROM hidden_v",
            "INSERT INTO inbox SELECT id, 'x' FROM hidden",
            "CREATE VIEW a AS SELECT * FROM hidden",
            "CREATE VIEW b AS SELECT * FROM inbox",
            "CREATE VIEW c AS SELECT _row_id FROM t",
        ],
    );
    add(fx);

    let mut fx = Fixture::new("too deeply nested");
    let mut chain = "CREATE VIEW d1 AS SELECT 1 AS n; CREATE VIEW r0 AS SELECT 1 AS n;".to_string();
    for i in 2..=32 {
        write!(chain, "CREATE VIEW d{i} AS SELECT * FROM d{};", i - 1).unwrap();
    }
    for i in 1..=7 {
        let p = i - 1;
        write!(
            chain,
            "CREATE VIEW r{i} AS SELECT * FROM r{p} UNION ALL SELECT * FROM r{p};"
        )
        .unwrap();
    }
    for name in ["d2", "d32", "r7"] {
        write!(chain, "GRANT SELECT ON {name} TO app;").unwrap();
        write!(chain, "GRANT SELECT ON {name} TO maker;").unwrap();
    }
    fx.run(&chain);
    fx.run_as("maker", "CREATE VIEW made AS SELECT * FROM d2");
    fx.run("GRANT SELECT ON made TO app");
    fx.statements(
        &everyone,
        &[
            "SELECT * FROM d32",
            "SELECT * FROM r7, d2",
            "SELECT * FROM r7, made",
            "CREATE VIEW a AS SELECT * FROM d32",
            "CREATE VIEW b AS SELECT x.n FROM r7 AS x, d2 AS y",
        ],
    );
    add(fx);

    let mut fx = Fixture::new("the creator lost a right");
    for sql in [
        "CREATE VIEW made AS SELECT id, space FROM t",
        "CREATE VIEW nested AS SELECT id FROM made",
        "CREATE MATERIALIZED VIEW stored AS SELECT id, space FROM t",
    ] {
        fx.run_as("maker", sql);
    }
    fx.run(
        "CREATE VIEW above AS SELECT id FROM nested;
         GRANT SELECT, INSERT, DELETE ON made TO app; GRANT SELECT ON nested TO app;
         GRANT SELECT ON above TO app; GRANT SELECT ON stored TO app;",
    );
    let uses = [
        "SELECT * FROM made",
        "SELECT * FROM nested",
        "SELECT * FROM above",
        "SELECT * FROM stored",
        "SELECT 1 FROM t, above",
        "DELETE FROM made",
        "INSERT INTO made VALUES (5, 1)",
        "INSERT INTO inbox SELECT id, 'x' FROM above",
        "CREATE VIEW later AS SELECT * FROM made",
        "DESCRIBE made",
    ];
    fx.statements(&["host", "app", "maker"], &uses[..5]);
    for change in [
        "GRANT SELECT (id) ON t TO maker",
        "REVOKE SELECT, INSERT, DELETE ON t FROM maker",
    ] {
        writeln!(fx.log, "- {change}").unwrap();
        fx.run(change);
        fx.statements(&everyone, &uses);
    }
    let gone = fx.session("host").execute("DROP USER maker");
    fx.record("- DROP USER maker", gone);
    fx.statements(&["host", "app"], &uses);
    add(fx);

    log.push_str("# dropped and replaced meanwhile\n");
    let replaced = "DROP VIEW over_v; DROP VIEW v; CREATE VIEW v AS SELECT id, space FROM t;";
    let granted = format!("{replaced} GRANT SELECT ON v TO app");
    let without_table = "DROP VIEW over_made; DROP VIEW made; DROP VIEW over_v; DROP VIEW v;
        DROP MATERIALIZED VIEW m; DROP TABLE t;";
    let other_table = format!("{without_table} CREATE TABLE t (id BIGINT, space BIGINT)");
    let other_view = format!("{other_table}; CREATE VIEW v AS SELECT id, space FROM t");
    let as_table = "DROP VIEW over_v; DROP VIEW v; CREATE TABLE v (id BIGINT, space BIGINT)";
    let stored = "DROP MATERIALIZED VIEW m;
        CREATE MATERIALIZED VIEW m AS SELECT id, space FROM t";
    let revoked = "REVOKE SELECT ON t FROM maker";
    for (sql, at, change) in [
        (
            "SELECT id FROM v",
            At::Rights,
            "DROP VIEW over_v; DROP VIEW v",
        ),
        ("SELECT id FROM v", At::Rights, replaced),
        ("SELECT id FROM v", At::Rights, as_table),
        ("SELECT id FROM m", At::Rights, "DROP MATERIALIZED VIEW m"),
        ("SELECT id FROM m", At::Rights, stored),
        ("SELECT id FROM t", At::Rights, without_table),
        ("SELECT id FROM t", At::Rights, &other_table),
        (
            "SELECT id FROM v",
            At::View,
            "DROP VIEW over_v; DROP VIEW v",
        ),
        ("SELECT id FROM v", At::View, replaced),
        ("SELECT id FROM v", At::View, without_table),
        ("SELECT id FROM v", At::View, &other_table),
        ("SELECT id FROM v", At::View, &other_view),
        ("SELECT v.id FROM v, v AS x", At::View, replaced),
        ("SELECT v.id FROM v, v AS x", At::View, &granted),
        (
            "SELECT v.id FROM v, v AS x",
            At::View,
            "DROP VIEW over_v; DROP VIEW v",
        ),
        ("SELECT id FROM over_v", At::View, without_table),
        ("SELECT id FROM made", At::View, revoked),
        ("SELECT id FROM over_made", At::View, revoked),
        ("SELECT id FROM made", At::View, without_table),
    ] {
        Fixture::meanwhile(&mut log, &["host", "app"], sql, at, change);
    }

    if log != EXPECTED {
        let actual = std::env::temp_dir().join("view_errors.actual.txt");
        std::fs::write(&actual, &log).unwrap();
        for (i, (now, before)) in log.lines().zip(EXPECTED.lines()).enumerate() {
            assert_eq!(now, before, "line {}, see {}", i + 1, actual.display());
        }
        panic!("another number of lines, see {}", actual.display());
    }
}

/// What the list above cannot reach: a statement that is stopped or needs too much memory while it
/// binds a view.
#[test]
fn errors_that_say_nothing_about_a_view_stay() {
    let fx = Fixture::new("stay");
    let view = |name: &str, creator| OrdinaryView {
        creator,
        ..OrdinaryViews::view(&*fx.db, name).unwrap()
    };
    let maker = fx.db.rights().current().user("maker").unwrap();
    let too_large = || Error::MemoryLimitExceeded {
        requested: 2,
        limit: 1,
        scope: crate::error::MemoryLimitScope::Global,
    };
    let other = || Error::TableNotFound("hidden".into());
    let show = |view: &OrdinaryView, error, exceeded, restricted| {
        let failure = ViewFailure {
            error,
            exceeded,
            restricted,
        };
        format!("{:?}", OrdinaryViews::error(&*fx.db, view, failure))
    };
    for creator in [None, Some(maker)] {
        let v = view("v", creator);
        let gone = OrdinaryView {
            id: ViewId(u32::MAX),
            ..v.clone()
        };
        for restricted in [false, true] {
            for view in [&v, &gone] {
                assert_eq!(show(view, Error::Cancelled, false, restricted), "Cancelled");
            }
            let same = format!("{:?}", too_large());
            assert_eq!(show(&v, too_large(), false, restricted), same);
            // A limit is not a matter of rights, whatever the error is.
            let same = format!("{:?}", other());
            assert_eq!(show(&v, other(), true, restricted), same);
            let changed = r#"SqlPlan("view 'v' changed during binding")"#;
            assert_eq!(show(&gone, too_large(), false, restricted), changed);
            assert_eq!(show(&gone, other(), true, restricted), changed);
        }
        let lost = r#"RightsChanged("view 'v'")"#;
        let shown = match creator {
            None => [
                r#"TableNotFound("hidden")"#,
                r#"InvalidSchema("view 'v': table 'hidden' not found")"#,
            ],
            Some(_) => [lost, lost],
        };
        assert_eq!(show(&v, other(), false, false), shown[0]);
        assert_eq!(show(&v, other(), false, true), shown[1]);
    }
    fx.close();
}
