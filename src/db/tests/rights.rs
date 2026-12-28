//! Users and rights under crashes and damage, and the creators in the catalog.

use super::crash_copy::crash_copy;
use super::*;
use crate::btree::init_empty_table_root;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::types::UserId;
use crate::{SqlResult, SqlSession};

const RIGHTS: TableId = TableId::RIGHTS;

struct Fixture {
    dir: PathBuf,
    db: Arc<Database>,
}

fn open(dir: &Path) -> Arc<Database> {
    let config = DbConfig {
        page_size: 8192,
        // The change itself has to sync.
        sync_on_commit: false,
        ..DbConfig::default()
    };
    Arc::new(Database::open(dir, config).unwrap())
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = stage3_test_dir(&format!("rights_{name}"));
        let db = open(&dir);
        let fx = Self { dir, db };
        fx.sql("CREATE TABLE t (a BIGINT, b VARCHAR)");
        fx.sql("CREATE VIEW v AS SELECT a FROM t");
        fx.sql("CREATE MATERIALIZED VIEW m AS SELECT a, COUNT(*) AS n FROM t GROUP BY a");
        fx
    }

    fn sql(&self, sql: &str) -> SqlResult {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        session
            .execute(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    fn change(&self, statements: &[&str]) {
        self.db.change_rights(statements).unwrap();
    }

    fn reopen(self) -> Self {
        let Self { dir, db } = self;
        drop(Arc::into_inner(db).expect("database still shared"));
        let db = open(&dir);
        Self { dir, db }
    }

    /// Users and rights, one per line.
    fn state(&self) -> String {
        state(&self.db)
    }

    /// The rows of the table, with their IDs.
    fn rows(&self) -> Vec<(RowId, Vec<Value>)> {
        let txn = self.db.begin_txn();
        let ids = txn.system_row_ids(RIGHTS).unwrap();
        let row = |id| txn.get_system(RIGHTS, id).unwrap().unwrap().values;
        ids.into_iter().map(|id| (id, row(id))).collect()
    }

    /// Replace the row that starts with these values.
    fn damage(&self, start: &[Value], change: impl Fn(&mut Vec<Value>)) {
        let mut rows = self.rows();
        rows.retain(|(_, row)| row.starts_with(start));
        assert_eq!(rows.len(), 1, "{start:?}");
        let (id, mut row) = rows.remove(0);
        change(&mut row);
        let mut txn = self.db.begin_txn();
        assert!(txn.delete_system(RIGHTS, id).unwrap());
        txn.insert_system(RIGHTS, row).unwrap();
        txn.commit().unwrap();
    }

    fn close(self) {
        drop(self.db);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn state(db: &Database) -> String {
    let mut lines = db.list_users().unwrap();
    for g in db.list_grants(None, None, None).unwrap() {
        lines.push(format!(
            "{} {} {} {:?} {:?}{}",
            g.user,
            g.action.name(),
            g.relation.as_deref().unwrap_or("-"),
            g.columns,
            g.condition,
            g.problem.map_or(String::new(), |p| format!(" !{p}"))
        ));
    }
    lines.join("\n")
}

const BEFORE: &[&str] = &[
    "CREATE USER one",
    "CREATE USER two",
    "GRANT SELECT ON t TO one WHERE a > 1",
    "GRANT SELECT (a) ON m TO one WHERE n > 1",
    "GRANT DELETE ON v TO two",
    "GRANT CREATE TABLE ON DATABASE TO two",
];
const CHANGE: &[&str] = &[
    "GRANT SELECT (b), UPDATE (a) ON t TO one WHERE a > 2",
    "REVOKE SELECT ON m FROM one",
    "DROP USER two",
    "CREATE USER three",
    "GRANT INSERT ON v TO three",
];

#[test]
fn a_crash_at_every_step_of_a_change_leaves_all_of_it_or_none() {
    // The number says whether the change is durable when the hook runs.
    for (hook, first, durable) in [
        ("prepare", false, false),
        ("publish", false, true),
        // The table does not exist yet.
        ("prepare", true, false),
        ("publish", true, true),
    ] {
        let fx = Fixture::new(&format!("crash_{hook}_{first}"));
        let change = if first { BEFORE } else { CHANGE };
        if !first {
            fx.change(BEFORE);
        }
        let before = fx.state();
        let copy = fx.dir.with_extension("copy");
        let _ = std::fs::remove_dir_all(&copy);
        let seen = Arc::new(Mutex::new(String::new()));
        let crash = {
            let (from, to) = (fx.dir.clone(), copy.clone());
            let (db, seen) = (Arc::downgrade(&fx.db), Arc::clone(&seen));
            move || {
                crash_copy(&from, &to);
                // Until the change is durable, the old rights apply.
                let db = db.upgrade().unwrap();
                *seen.lock().unwrap() = format!("{}", db.rights().version());
            }
        };
        let version = format!("{}", fx.db.rights().version());
        match hook {
            "prepare" => {
                *fx.db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(crash));
            }
            _ => {
                *fx.db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_| crash()));
            }
        }
        fx.change(change);
        let after = fx.state();
        assert_ne!(before, after);
        assert_eq!(*seen.lock().unwrap(), version, "{hook}");
        let crashed = Fixture {
            db: open(&copy),
            dir: copy,
        };
        let expected = if durable { &after } else { &before };
        assert_eq!(crashed.state(), *expected, "{hook} {first}");
        // And a crash right after the call.
        let last = fx.dir.with_extension("last");
        let _ = std::fs::remove_dir_all(&last);
        crash_copy(&fx.dir, &last);
        let last = Fixture {
            db: open(&last),
            dir: last,
        };
        assert_eq!(last.state(), after);
        // Everything can go on.
        crashed.change(&["CREATE USER four", "GRANT SELECT ON m TO four WHERE n = 1"]);
        let state = crashed.state();
        let crashed = crashed.reopen();
        assert_eq!(crashed.state(), state);
        crashed.close();
        last.close();
        fx.close();
    }
}

#[test]
fn a_returned_change_is_synced_although_commits_are_not() {
    let fx = Fixture::new("synced");
    fx.change(BEFORE);
    let synced = Arc::new(AtomicBool::new(false));
    let hook = {
        let synced = Arc::clone(&synced);
        move || {
            synced.store(true, AtomicOrdering::Release);
            Ok(())
        }
    };
    *fx.db.wal.test_sync_hook.lock().unwrap() = Some(Box::new(hook));
    fx.sql("INSERT INTO t VALUES (1, 'x')");
    assert!(!synced.load(AtomicOrdering::Acquire));
    fx.change(CHANGE);
    assert!(synced.load(AtomicOrdering::Acquire));
    fx.close();
}

#[test]
fn a_failed_commit_changes_nothing() {
    let fx = Fixture::new("failed");
    fx.change(BEFORE);
    let (before, version) = (fx.state(), fx.db.rights().version());
    // After the first good statements.
    let mut change = CHANGE.to_vec();
    change.push("GRANT SELECT ON t TO nobody");
    let err = fx.db.change_rights(&change).unwrap_err();
    assert!(matches!(err, Error::UserNotFound(name) if name == "nobody"));
    assert_eq!(fx.state(), before);
    assert_eq!(fx.db.rights().version(), version);
    // The ID that the failed change took for `three` is still free.
    fx.change(&["CREATE USER other"]);
    let changed = fx.db.rights().version();
    assert!(changed > version);
    // Nothing changes, so what depends on the version stays valid.
    fx.change(&["REVOKE ALL ON v FROM one", "GRANT DELETE ON v TO two"]);
    assert_eq!(fx.db.rights().version(), changed);
    fx.close();
}

#[test]
fn every_user_has_a_version_of_its_own() {
    let fx = Fixture::new("versions");
    fx.change(BEFORE);
    let mut seen = HashSet::new();
    let mut last = HashMap::new();
    // Returns the users with another version than before.
    let mut changed = |db: &Database| {
        let rights = db.rights().current();
        let mut changed = Vec::new();
        for (user, name) in &rights.users {
            let stamp = rights.stamp(*user).unwrap();
            assert!(db.rights().are_unchanged([&stamp]));
            if last.insert(*user, stamp) != Some(stamp) {
                // Not even one of a dropped user, or of the time before the database was opened again.
                assert!(!seen.contains(&stamp.version));
                changed.push(name.clone());
            }
        }
        seen.extend(last.values().map(|stamp| stamp.version));
        changed
    };
    assert_eq!(changed(&fx.db), ["one", "two"]);
    let one = fx.db.rights().current().stamp(UserId(1)).unwrap();
    let two = fx.db.rights().current().stamp(UserId(2)).unwrap();
    for (change, users) in [
        ("GRANT DELETE ON v TO two", &[][..]),
        ("REVOKE UPDATE ON t FROM one", &[]),
        ("GRANT SELECT ON t TO one WHERE a > 1", &[]),
        ("GRANT SELECT ON t TO one WHERE a > 2", &["one"]),
        ("GRANT SELECT ON t TO one WHERE a > 1", &["one"]),
        ("GRANT CREATE VIEW ON DATABASE TO two", &["two"]),
        ("CREATE USER three", &["three"]),
        ("DROP USER two", &[]),
        ("CREATE USER two", &["two"]),
        ("REVOKE ALL ON t FROM one", &["one"]),
    ] {
        fx.change(&[change]);
        assert_eq!(changed(&fx.db), users, "{change}");
    }
    // The new user with the name of an old one is somebody else, and the rights of `one` were the
    // same again for a while.
    for old in [one, two] {
        assert!(!fx.db.rights().are_unchanged([&old]));
    }
    // It loses the right to the view, which nobody can read anymore.
    fx.change(&["GRANT SELECT ON m TO three"]);
    assert_eq!(changed(&fx.db), ["three"]);
    fx.sql("DROP MATERIALIZED VIEW m");
    assert!(changed(&fx.db).is_empty());
    let fx = fx.reopen();
    assert_eq!(changed(&fx.db).len(), 3);
    fx.close();
}

/// Nobody knows whether the change will survive, so the old rights stay until a reopen.
#[test]
fn an_unsynced_change_is_not_put_into_effect() {
    let fx = Fixture::new("unknown");
    fx.change(BEFORE);
    let before = fx.state();
    *fx.db.wal.test_sync_hook.lock().unwrap() =
        Some(Box::new(|| Err(std::io::Error::other("sync failed"))));
    let version = fx.db.rights().version();
    let err = fx.db.change_rights(CHANGE).unwrap_err();
    assert!(
        matches!(
            err,
            Error::RecoveryRequired(crate::RecoveryCause::SyncFailed { .. })
        ),
        "{err}"
    );
    assert!(fx.db.needs_recovery());
    assert_eq!(fx.db.rights().version(), version);
    assert_eq!(fx.db.rights().user_id("two"), Some(2));
    assert!(fx.db.change_rights(&["CREATE USER four"]).is_err());
    assert!(fx.db.list_grants(None, None, None).is_err());
    let fx = fx.reopen();
    assert_ne!(fx.state(), before);
    fx.change(&["CREATE USER four"]);
    fx.close();
}

fn int(n: i64) -> Value {
    Value::Int64(n)
}

/// Each damage and what is left of [`BEFORE`].
#[test]
fn a_damaged_row_grants_nothing_and_the_database_opens() {
    type Damage = fn(&mut Vec<Value>);
    let on_t = [int(2), int(1), Value::VarChar("t".into())];
    let select_t = "one SELECT t None Some(\"a > 1\")";
    let two = [int(1), int(2)];
    // The row, the damage, and the lines that must be gone. The last one may show a problem.
    let cases: Vec<(&str, &[Value], Damage)> = vec![
        ("kind", &on_t, |r| r[0] = int(9)),
        ("no user", &on_t, |r| r[1] = int(77)),
        ("user 0", &on_t, |r| r[1] = int(0)),
        ("huge user", &on_t, |r| r[1] = int(i64::MAX)),
        ("no condition", &on_t, |r| r[7] = Value::Null),
        ("no alias", &on_t, |r| r[2] = Value::Null),
        ("unbound", &on_t, |r| r[7] = Value::VarChar("zz > 1".into())),
        ("syntax", &on_t, |r| r[7] = Value::VarChar("a > ".into())),
        ("can fail", &on_t, |r| {
            r[7] = Value::VarChar("1 / a > 1".into())
        }),
        ("wrong alias", &on_t, |r| {
            r[2] = Value::VarChar("x".into());
            r[7] = Value::VarChar("t.a > 1".into());
        }),
        ("relation kind", &on_t, |r| r[3] = int(5)),
        ("no relation", &on_t, |r| r[3] = Value::Null),
        ("relation ID", &on_t, |r| r[4] = int(4000)),
        ("itself", &on_t, |r| r[4] = int(RIGHTS.0.into())),
        ("action", &on_t, |r| r[5] = int(6)),
        ("no action", &on_t, |r| r[5] = Value::Null),
        ("database action", &on_t, |r| r[5] = int(4)),
        ("no column", &on_t, |r| r[6] = Value::VarBytes(vec![])),
        ("half a column", &on_t, |r| {
            r[6] = Value::VarBytes(vec![0, 0, 0])
        }),
        ("column past the end", &on_t, |r| {
            r[6] = Value::VarBytes(vec![2, 0, 0, 0])
        }),
        ("column twice", &on_t, |r| {
            r[6] = Value::VarBytes(vec![0, 0, 0, 0, 0, 0, 0, 0])
        }),
        ("user without a name", &two, |r| r[2] = Value::Null),
        ("user with an empty name", &two, |r| {
            r[2] = Value::VarChar("".into())
        }),
        ("user with a used name", &two, |r| {
            r[2] = Value::VarChar("one".into())
        }),
    ];
    let fx = Fixture::new("damage");
    fx.change(BEFORE);
    let good = fx.state();
    fx.db.checkpoint().unwrap();
    for (what, start, damage) in cases {
        let dir = fx.dir.with_extension("damaged");
        let _ = std::fs::remove_dir_all(&dir);
        crash_copy(&fx.dir, &dir);
        let copy = Fixture {
            db: open(&dir),
            dir,
        };
        copy.damage(start, damage);
        let copy = copy.reopen();
        let state = copy.state();
        let granted: Vec<_> = state.lines().filter(|l| !l.contains(" !")).collect();
        let lost: Vec<_> = good.lines().filter(|l| !granted.contains(l)).collect();
        assert!(
            granted.iter().all(|l| good.lines().any(|g| g == *l)),
            "{what}: {state}"
        );
        if start == on_t {
            assert_eq!(lost, [select_t], "{what}: {state}");
            let mut session = SqlSession::new(Arc::clone(&copy.db));
            session.set_user(Some("one")).unwrap();
            let read = session.execute("SELECT * FROM t");
            assert!(matches!(read, Err(Error::TableNotFound(_))), "{what}");
            drop(session);
            // A new statement repairs it.
            copy.change(&["GRANT SELECT ON t TO one WHERE a > 1"]);
        } else {
            assert_eq!(lost.len(), 3, "{what}: {state}");
            copy.change(&[
                "CREATE USER two",
                "GRANT DELETE ON v TO two",
                "GRANT CREATE TABLE ON DATABASE TO two",
            ]);
            assert_eq!(copy.db.rights().user_id("two"), Some(3), "{what}");
        }
        assert_eq!(copy.state(), good, "{what}");
        let copy = copy.reopen();
        assert_eq!(copy.state(), good, "{what}");
        copy.close();
    }
    fx.close();
}

#[test]
fn a_right_that_is_stored_twice_grants_nothing() {
    let fx = Fixture::new("twice");
    fx.change(BEFORE);
    let good = fx.state();
    let rows = fx.rows();
    let (_, row) = rows.iter().find(|(_, r)| r[0] == int(2)).unwrap();
    let mut row = row.clone();
    row[7] = Value::VarChar("a > 0".into());
    let mut txn = fx.db.begin_txn();
    txn.insert_system(RIGHTS, row).unwrap();
    txn.commit().unwrap();
    let fx = fx.reopen();
    assert!(fx.state().contains("!the right is stored twice"));
    fx.change(&["GRANT SELECT ON t TO one WHERE a > 1"]);
    assert_eq!(fx.state(), good);
    let fx = fx.reopen();
    assert_eq!(fx.state(), good);
    fx.close();
}

/// Without the row of the counter, the other rows and the creators still protect used IDs.
#[test]
fn ids_are_not_reused_even_without_the_counter() {
    let fx = Fixture::new("counter");
    fx.change(BEFORE);
    fx.damage(&[int(0)], |r| r[0] = int(7));
    let fx = fx.reopen();
    fx.change(&["CREATE USER three"]);
    assert_eq!(fx.db.rights().user_id("three"), Some(3));
    fx.close();
}

#[test]
fn unreadable_pages_leave_no_rights_and_no_changes() {
    let fx = Fixture::new("pages");
    fx.change(BEFORE);
    fx.db.checkpoint().unwrap();
    let root = fx.db.any_table_handle(RIGHTS).unwrap().root_page();
    let Fixture { dir, db } = fx;
    drop(db);
    let data = dir.join("data.pax");
    let mut bytes = std::fs::read(&data).unwrap();
    bytes[root.0 as usize * 8192 + 5000] ^= 0xff;
    std::fs::write(&data, bytes).unwrap();
    let fx = Fixture {
        db: open(&dir),
        dir,
    };
    assert!(fx.db.list_users().is_err());
    assert!(fx.db.list_grants(None, None, None).is_err());
    assert!(fx.db.change_rights(&["CREATE USER one"]).is_err());
    // The rest works, also what removes rights.
    fx.sql("INSERT INTO t VALUES (1, 'x')");
    fx.sql("DROP VIEW v");
    fx.close();
}

/// A deleted row must not keep its space, neither within a session nor across reopens.
#[test]
fn repeated_changes_do_not_grow_the_table() {
    let mut fx = Fixture::new("grow");
    fx.change(BEFORE);
    let pages = |fx: &Fixture| {
        let handle = fx.db.any_table_handle(RIGHTS).unwrap();
        collect_table_pages(&fx.db.bp, &handle).unwrap().len()
    };
    // Also those that are not pages of the table, but hold its long conditions.
    let allocated = |fx: &Fixture| fx.db.disk.alloc_state().0;
    let start = allocated(&fx);
    let long = |n| {
        let names: Vec<_> = (0..500).map(|i| format!("'{n}_{i}'")).collect();
        format!("GRANT SELECT ON t TO one WHERE b IN ({})", names.join(","))
    };
    for round in 0..3 {
        for n in 0..200 {
            fx.change(&[&long(n)]);
            fx.change(&[&format!("GRANT DELETE ON t TO two WHERE a = {n}")]);
        }
        let most = allocated(&fx) - start;
        assert!(most < 100, "round {round}: {most} pages");
        fx = fx.reopen();
        assert!(pages(&fx) <= 3, "round {round}: {} pages", pages(&fx));
    }
    fx.close();
}

impl Fixture {
    fn sql_as(&self, user: &str, sql: &str) -> Result<SqlResult> {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        session.set_user(Some(user))?;
        session.execute(sql)
    }

    /// Open what a crash right now would leave.
    fn crashed(&self) -> Self {
        let copy = self.dir.with_extension("copy");
        let _ = std::fs::remove_dir_all(&copy);
        crash_copy(&self.dir, &copy);
        Self {
            db: open(&copy),
            dir: copy,
        }
    }

    fn slots(&self) -> Vec<String> {
        let slots = self.db.list_cdc_slots().into_iter();
        slots.map(|slot| slot.name).collect()
    }
}

/// Users cannot create tables yet, so the creator of the table is set by hand.
#[test]
fn creators_survive_every_change_of_the_catalog() {
    let fx = Fixture::new("creators");
    fx.sql("DROP VIEW v");
    fx.sql("DROP MATERIALIZED VIEW m");
    fx.change(&[
        "CREATE USER one",
        "GRANT CREATE VIEW ON DATABASE TO one",
        "GRANT SELECT (a) ON t TO one WHERE a > 1",
    ]);
    for sql in [
        "CREATE VIEW v AS SELECT a FROM t",
        "CREATE MATERIALIZED VIEW m AS SELECT a, COUNT(*) AS n FROM t GROUP BY a",
    ] {
        fx.sql_as("one", sql).unwrap();
    }
    let db = &fx.db;
    // A user that does not exist anymore.
    let creator = Some(UserId(41));
    let view = db.get_view("m").unwrap().view_id();
    let by = db.catalog.read().unwrap().view_creators[&view];
    assert_eq!(by.user, UserId(1));
    let schema = TableSchema {
        table_id: TableId(90),
        name: "c".into(),
        version: 1,
        columns: vec![ColumnDef::new("a", crate::DataType::Int64, false)],
    };
    let root = init_empty_table_root(&db.bp, &schema, 32).unwrap();
    let handle = TableHandle::new(schema, root, RowId(1), 32, None, creator);
    {
        let mut catalog = db.catalog.write().unwrap();
        catalog.tables_by_id.insert(TableId(90), Arc::new(handle));
        catalog.table_ids_by_name.insert("c".into(), TableId(90));
        catalog.next_table_id = 91;
    }
    let check = |db: &Database, table: &str, sql: &str| {
        let id = db.table_id(table).unwrap();
        assert_eq!(db.get_table_handle(id).unwrap().creator(), creator, "{sql}");
        let ordinary = db.ordinary_view("v").unwrap();
        assert_eq!(ordinary.creator, Some(UserId(1)), "{sql}");
        let catalog = db.catalog.read().unwrap();
        assert_eq!(catalog.view_creators, BTreeMap::from([(view, by)]), "{sql}");
    };
    let mut name = "c";
    for sql in [
        "ALTER TABLE c ADD COLUMN b BIGINT",
        "ALTER TABLE c RENAME TO d",
        "TRUNCATE d",
        "CREATE INDEX i ON d (a)",
        "CREATE VIEW w AS SELECT * FROM v",
        "CREATE MATERIALIZED VIEW n AS SELECT a FROM t",
        "CREATE TRIGGER g INSTEAD OF DELETE ON v FOR EACH ROW
            BEGIN DELETE FROM t WHERE a = OLD.a; END",
        "ALTER MATERIALIZED VIEW m SET (ttl_secs = 1000)",
        "DROP VIEW w",
        "DROP MATERIALIZED VIEW n",
    ] {
        fx.sql(sql);
        if sql.contains("RENAME") {
            name = "d";
        }
        check(&fx.db, name, sql);
        let crashed = fx.crashed();
        check(&crashed.db, name, sql);
        crashed.close();
    }
    let fx = fx.reopen();
    check(&fx.db, "d", "reopen");
    // The ID of a creator is not used again.
    fx.change(&["CREATE USER new"]);
    assert_eq!(fx.db.rights().user_id("new"), Some(42));
    fx.sql("DROP MATERIALIZED VIEW m");
    assert!(fx.db.catalog.read().unwrap().view_creators.is_empty());
    fx.close();
}

/// `m`, `above` and `lazy` depend on the rights of `one`, each with a slot. `other` does not.
fn with_dependent_views(name: &str) -> Fixture {
    let fx = Fixture::new(name);
    fx.change(&[
        "CREATE USER one",
        "CREATE USER two",
        "GRANT CREATE VIEW ON DATABASE TO one",
        "GRANT SELECT (a) ON t TO one WHERE a > 1",
    ]);
    fx.sql("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z')");
    for sql in [
        "CREATE VIEW plain AS SELECT a FROM t",
        "CREATE VIEW nested AS SELECT a FROM plain",
        "CREATE MATERIALIZED VIEW mine AS SELECT a FROM t",
        "CREATE MATERIALIZED VIEW above AS SELECT COUNT(*) AS n FROM mine",
        "CREATE MATERIALIZED VIEW lazy REFRESH ASYNC AS SELECT a FROM mine",
    ] {
        fx.sql_as("one", sql).unwrap();
    }
    fx.change(&[
        "GRANT SELECT ON above TO two",
        "GRANT SELECT ON plain TO two",
    ]);
    for view in ["mine", "above", "lazy", "m"] {
        let name = format!("slot_{view}");
        let (slot, snapshot) = (fx.db)
            .create_view_cdc_slot_with_snapshot(&name, view)
            .unwrap();
        snapshot.scan(|_| Ok(())).unwrap();
        fx.db
            .complete_cdc_bootstrap(&name, slot.generation)
            .unwrap();
    }
    fx
}

#[test]
fn a_crash_at_every_step_after_a_change_leaves_no_view_with_old_rights() {
    for (name, change, dropped_user) in [
        ("revoke", "REVOKE SELECT ON t FROM one", false),
        (
            "condition",
            "GRANT SELECT (a) ON t TO one WHERE a > 2",
            false,
        ),
        ("user", "DROP USER one", true),
    ] {
        let mut step = 0;
        // Until no step is left.
        loop {
            let fx = with_dependent_views(&format!("steps_{name}_{step}"));
            let copy = fx.dir.with_extension("copy");
            let _ = std::fs::remove_dir_all(&copy);
            let steps = Arc::new(Mutex::new(Vec::new()));
            *fx.db.test_rights_hook.lock().unwrap() = Some(Box::new({
                let (from, to, steps) = (fx.dir.clone(), copy.clone(), Arc::clone(&steps));
                move |what| {
                    // Nothing is stored yet.
                    if what == "users checked" {
                        return;
                    }
                    let mut steps = steps.lock().unwrap();
                    if steps.len() == step {
                        crash_copy(&from, &to);
                    }
                    steps.push(what);
                }
            }));
            fx.change(&[change]);
            let steps = steps.lock().unwrap().clone();
            let Some(what) = steps.get(step) else {
                assert_eq!(steps.len(), 9, "{steps:?}");
                fx.close();
                break;
            };
            let what = format!("{change}: {what} ({step})");
            let crashed = Fixture {
                db: open(&copy),
                dir: copy,
            };
            for fx in [&fx, &crashed] {
                assert_eq!(fx.db.list_views(), ["m"], "{what}");
                assert_eq!(fx.slots(), ["slot_m"], "{what}");
                let plain = SqlSession::new(Arc::clone(&fx.db)).execute("SELECT * FROM nested");
                match (dropped_user, name) {
                    (true, _) => {
                        assert!(matches!(plain, Err(Error::TableNotFound(_))), "{what}");
                        assert!(fx.db.ordinary_view("plain").is_none(), "{what}");
                    }
                    (_, "revoke") => {
                        assert!(matches!(plain, Err(Error::RightsChanged(_))), "{what}");
                    }
                    _ => match plain.unwrap() {
                        SqlResult::Query { rows, .. } => assert_eq!(rows.len(), 1, "{what}"),
                        other => panic!("{what}: {other:?}"),
                    },
                }
                fx.sql("INSERT INTO t VALUES (9, 'new')");
                fx.sql("SELECT * FROM m");
            }
            // The first change afterwards removes what is left of the rights to dropped views.
            crashed.change(&["CREATE USER three"]);
            fx.change(&["CREATE USER three"]);
            assert_eq!(crashed.state(), fx.state(), "{what}");
            assert!(!fx.state().contains(" above "));
            let crashed = crashed.reopen();
            assert_eq!(crashed.state(), fx.state(), "{what}");
            assert_eq!(crashed.db.list_views(), ["m"], "{what}");
            crashed.close();
            fx.close();
            step += 1;
        }
    }
}

/// If the views cannot be dropped, they are unreadable all the same, and the next change or open
/// drops them.
#[test]
fn a_view_that_cannot_be_dropped_yet_is_unreadable() {
    let fx = with_dependent_views("undroppable");
    let view = fx.db.get_view("mine").unwrap();
    // As if a slot could not be removed.
    (fx.db.cdc.reserve_view_slot("stuck", view.view_id())).unwrap();
    fx.change(&["REVOKE SELECT ON t FROM one"]);
    assert_eq!(fx.db.list_views(), ["m", "mine"]);
    let failed = SqlSession::new(Arc::clone(&fx.db)).execute("SELECT * FROM mine");
    assert!(matches!(failed, Err(Error::RightsChanged(_))), "{failed:?}");
    assert!(matches!(
        view.snapshot_output(),
        Err(Error::RightsChanged(_))
    ));
    // Nothing can be built on it. Commits still work.
    for sql in [
        "CREATE MATERIALIZED VIEW x AS SELECT a FROM mine",
        "CREATE MATERIALIZED VIEW x REFRESH ASYNC AS SELECT a FROM mine",
    ] {
        let failed = SqlSession::new(Arc::clone(&fx.db)).execute(sql);
        assert!(matches!(failed, Err(Error::RightsChanged(_))), "{failed:?}");
    }
    fx.sql("INSERT INTO t VALUES (9, 'new')");
    fx.db.checkpoint().unwrap();
    let crashed = fx.crashed();
    assert_eq!(crashed.db.list_views(), ["m"]);
    crashed.close();
    fx.db.cdc.release_view_slot("stuck");
    drop(view);
    fx.change(&["CREATE USER three"]);
    assert_eq!(fx.db.list_views(), ["m"]);
    fx.close();
}

/// The rights change after the query of a new view was bound.
#[test]
fn a_view_that_is_being_created_fails_if_its_rights_change() {
    for (mode, change) in [
        ("", "REVOKE SELECT ON t FROM one"),
        (" REFRESH ASYNC", "GRANT SELECT ON t TO one"),
        (" IN MEMORY", "REVOKE CREATE VIEW ON DATABASE FROM one"),
        ("", "DROP USER one"),
    ] {
        let fx = with_dependent_views("creating");
        let db = Arc::downgrade(&fx.db);
        *fx.db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            db.upgrade().unwrap().change_rights(&[change]).unwrap();
        }));
        let sql = format!("CREATE MATERIALIZED VIEW x{mode} AS SELECT a FROM t");
        let failed = fx.sql_as("one", &sql);
        assert!(
            matches!(&failed, Err(Error::RightsChanged(what)) if what == "view 'x'"),
            "{change}: {failed:?}"
        );
        assert!(fx.db.get_view("x").is_none());
        fx.sql("CREATE MATERIALIZED VIEW x AS SELECT a FROM t");
        let fx = fx.reopen();
        assert!(fx.db.get_view("x").is_some());
        fx.close();
    }
    // The host builds on a view that is dropped meanwhile.
    for change in ["REVOKE SELECT ON t FROM one", "DROP USER one"] {
        let fx = with_dependent_views("creating_above");
        let db = Arc::downgrade(&fx.db);
        *fx.db.test_view_seed_hook.lock().unwrap() = Some(Box::new(move || {
            db.upgrade().unwrap().change_rights(&[change]).unwrap();
        }));
        let sql = "CREATE MATERIALIZED VIEW x AS SELECT a FROM mine";
        let failed = SqlSession::new(Arc::clone(&fx.db)).execute(sql);
        assert!(failed.is_err());
        assert_eq!(fx.db.list_views(), ["m"], "{change}");
        fx.reopen().close();
    }
}

/// After `DROP USER` has found no view of others, there is no new one either.
#[test]
fn nobody_builds_on_the_views_of_a_user_that_is_being_dropped() {
    let fx = with_dependent_views("dropping_user");
    let db = Arc::downgrade(&fx.db);
    let failed = Arc::new(Mutex::new(Vec::new()));
    *fx.db.test_rights_hook.lock().unwrap() = Some(Box::new({
        let failed = Arc::clone(&failed);
        move |what| {
            if what != "users checked" {
                return;
            }
            let mut session = SqlSession::new(db.upgrade().unwrap());
            for sql in [
                "CREATE VIEW x AS SELECT a FROM nested",
                "CREATE MATERIALIZED VIEW x AS SELECT a FROM mine",
                "CREATE MATERIALIZED VIEW x IN MEMORY AS SELECT a FROM mine",
            ] {
                failed.lock().unwrap().push(session.execute(sql));
            }
            // Other views have nothing to do with it.
            session.execute("CREATE VIEW y AS SELECT a FROM t").unwrap();
        }
    }));
    fx.change(&["DROP USER one"]);
    for result in failed.lock().unwrap().drain(..) {
        assert!(
            matches!(&result, Err(Error::RightsChanged(what)) if what == "view 'x'"),
            "{result:?}"
        );
    }
    *fx.db.test_rights_hook.lock().unwrap() = None;
    assert_eq!(fx.db.list_views(), ["m"]);
    let fx = fx.reopen();
    assert!(fx.db.ordinary_view("y").is_some() && fx.db.ordinary_view("x").is_none());
    fx.close();
}

/// A damaged table of rights must not cost anybody a view that could be repaired.
#[test]
fn ordinary_views_stay_if_their_creator_cannot_be_read() {
    let fx = with_dependent_views("damaged_user");
    let row = [Value::Int64(1), Value::Int64(1)];
    fx.damage(&row, |row| row[2] = Value::Null);
    let fx = fx.reopen();
    assert!(fx.db.ordinary_view("plain").is_some());
    let failed = SqlSession::new(Arc::clone(&fx.db)).execute("SELECT * FROM plain");
    assert!(matches!(failed, Err(Error::RightsChanged(_))), "{failed:?}");
    // They can only be computed again with rights that are known.
    assert_eq!(fx.db.list_views(), ["m"]);
    fx.close();
}

/// The thread that drops unused views cannot change rights. They must be gone all the same.
#[test]
fn an_expired_view_leaves_no_usable_right() {
    let fx = Fixture::new("expired");
    fx.change(BEFORE);
    let rows = fx.rows().len();
    let view = fx.db.get_view("m").unwrap();
    let pending = fx.db.view_dropper.begin("m").unwrap().unwrap();
    drop(view);
    assert!(fx.db.view_dropper.finish(pending).unwrap());
    assert!(!fx.state().contains(" m "));
    let rights = fx.rows().len();
    assert_eq!(rights, rows);
    fx.change(&["CREATE USER three"]);
    // One user more, one right less.
    assert_eq!(fx.rows().len(), rows);
    let fx = fx.reopen();
    assert!(!fx.state().contains(" m "));
    fx.close();
}

/// A crash after the relation was dropped, but before its rights were removed.
#[test]
fn rights_to_a_relation_that_is_gone_end_when_the_database_opens() {
    let fx = Fixture::new("leftover");
    fx.change(BEFORE);
    let rows = fx.rows().len();
    let table = |id: i64| {
        [
            Value::Int64(2),
            Value::Int64(1),
            Value::VarChar("t".into()),
            Value::Int64(id),
        ]
    };
    // Tables and views that do not exist.
    fx.damage(&table(0), |row| row[4] = Value::Int64(5000));
    let fx = fx.reopen();
    assert!(!fx.state().contains(" t "), "{}", fx.state());
    assert_eq!(fx.rows().len(), rows - 1);
    fx.damage(
        &[
            Value::Int64(2),
            Value::Int64(2),
            Value::Null,
            Value::Int64(1),
        ],
        |row| row[4] = Value::Int64(5001),
    );
    let fx = fx.reopen();
    assert!(!fx.state().contains(" v "), "{}", fx.state());
    assert_eq!(fx.rows().len(), rows - 2);
    fx.close();
}

/// The IDs of in-memory views are used again, so nothing about them may reach the disk.
#[test]
fn a_right_to_an_in_memory_view_is_not_stored() {
    let fx = Fixture::new("memory");
    fx.change(BEFORE);
    let rows = fx.rows();
    fx.sql("CREATE MATERIALIZED VIEW mem IN MEMORY AS SELECT a FROM t");
    fx.change(&["GRANT SELECT ON mem TO one"]);
    assert!(fx.state().contains("one SELECT mem "), "{}", fx.state());
    assert_eq!(fx.rows(), rows);
    fx.change(&["REVOKE SELECT ON mem FROM one"]);
    assert!(!fx.state().contains(" mem "));
    fx.close();
}

/// Dropping a relation while rights to it are granted must not leave a right behind.
#[test]
fn a_grant_that_races_with_a_drop_leaves_no_right() {
    let fx = Fixture::new("race");
    fx.change(BEFORE);
    for round in 0..40 {
        fx.sql("CREATE TABLE r (a BIGINT)");
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let granted = scope.spawn(|| {
                start.wait();
                fx.db.change_rights(&["GRANT SELECT ON r TO one"])
            });
            start.wait();
            while let Err(err) = fx.db.drop_table("r") {
                assert!(matches!(err, Error::TransactionsActive(_)), "{err}");
            }
            if let Err(err) = granted.join().unwrap() {
                assert!(matches!(err, Error::TableNotFound(_)), "{err}");
            }
        });
        assert_eq!(fx.rows().len(), 7, "round {round}");
        assert_eq!(fx.db.rights().len(), 4, "round {round}");
    }
    fx.close();
}

/// The right of a user changes at any moment while it opens a reader for the view of another.
#[test]
fn a_reader_that_is_being_opened_fails_if_its_rights_change() {
    for (mode, change) in [
        ("", "REVOKE SELECT ON t FROM two"),
        (" REFRESH ASYNC", "GRANT SELECT ON t TO two"),
        (" IN MEMORY", "DROP USER two"),
        ("", "REVOKE SELECT ON t FROM one"),
        (" IN MEMORY", "DROP USER one"),
    ] {
        let fx = with_dependent_views("opening");
        fx.change(&["GRANT SELECT (a) ON t TO two WHERE a > 1"]);
        let sql = format!("CREATE MATERIALIZED VIEW x{mode} AS SELECT a FROM t");
        fx.sql_as("one", &sql).unwrap();
        let mut session = SqlSession::new(Arc::clone(&fx.db));
        session.set_user(Some("two")).unwrap();
        let view = fx.db.get_view("x").unwrap();
        // After the rights were checked, and before there is a subscription that could be ended.
        let db = Arc::downgrade(&fx.db);
        view.set_test_enrollment_hook(Box::new(move || {
            db.upgrade().unwrap().change_rights(&[change]).unwrap();
        }));
        let failed = session.open_view_cdc_reader_with_snapshot("x").map(drop);
        assert!(
            matches!(&failed, Err(Error::RightsChanged(what)) if what == "view 'x'"),
            "{change}: {failed:?}"
        );
        assert!(view.cdc_hub.reading_users().is_empty(), "{change}");
        drop((view, session));
        assert_eq!(fx.db.get_view("x").is_some(), change.contains("two"));
        fx.reopen().close();
    }
}

/// The new rights are in effect before the change ends the readers that they affect.
#[test]
fn a_reader_checks_the_rights_before_the_change_reaches_it() {
    let fx = with_dependent_views("before");
    fx.change(&["GRANT SELECT (a) ON t TO two WHERE a > 1"]);
    let mut session = SqlSession::new(Arc::clone(&fx.db));
    session.set_user(Some("two")).unwrap();
    let (reader, rows) = session.open_view_cdc_reader_with_snapshot("mine").unwrap();
    fx.sql("INSERT INTO t VALUES (9, 'new')");
    let checked = Arc::<AtomicBool>::default();
    *fx.db.test_rights_hook.lock().unwrap() = Some(Box::new({
        let checked = Arc::clone(&checked);
        let mut left = Some((reader, rows, session));
        move |what| {
            if what != "rights replaced" {
                return;
            }
            let (mut reader, mut rows, session) = left.take().unwrap();
            let changed = |what: Result<()>| {
                assert!(matches!(what, Err(Error::RightsChanged(_))), "{what:?}");
            };
            changed(rows.next_batch().map(drop));
            changed(reader.next_batch().map(drop));
            let again = session.open_view_cdc_reader_with_snapshot("mine");
            assert!(matches!(again.map(drop), Err(Error::TableNotFound(_))));
            checked.store(true, Ordering::SeqCst);
        }
    }));
    fx.change(&["REVOKE SELECT ON t FROM two"]);
    *fx.db.test_rights_hook.lock().unwrap() = None;
    assert!(checked.load(Ordering::SeqCst));
    fx.close();
}

/// Ending a reader frees what it has not read, also if nobody asks it for more.
#[test]
fn a_revoked_reader_holds_no_changes() {
    // Without an asynchronous view or a slot, which reserve such memory in the background.
    let fx = Fixture::new("unread");
    fx.change(&[
        "CREATE USER one",
        "CREATE USER two",
        "GRANT CREATE VIEW ON DATABASE TO one",
        "GRANT SELECT (a) ON t TO one WHERE a > 1",
        "GRANT SELECT (a) ON t TO two WHERE a > 1",
    ]);
    fx.sql_as("one", "CREATE MATERIALIZED VIEW mine AS SELECT a FROM t")
        .unwrap();
    let open = |user: &str| {
        let mut session = SqlSession::new(Arc::clone(&fx.db));
        session.set_user(Some(user)).unwrap();
        session
            .open_view_cdc_reader_with_snapshot("mine")
            .unwrap()
            .0
    };
    let (mut one, mut two) = (open("one"), open("two"));
    fx.sql("INSERT INTO t VALUES (9, 'new')");
    let view = fx.db.get_view("mine").unwrap();
    let users = || view.cdc_hub.reading_users();
    assert_eq!(users(), [UserId(1), UserId(2)]);
    let used = || fx.db.memory_manager().view_cdc_used_bytes();
    let both = used();
    fx.change(&["REVOKE SELECT ON t FROM two"]);
    assert_eq!(users(), [UserId(1)]);
    assert!(both > 0 && used() == both / 2, "{} {both}", used());
    // Nothing is queued for it anymore, and the other reader goes on.
    fx.sql("INSERT INTO t VALUES (10, 'new')");
    assert!(matches!(two.next_batch(), Err(Error::RightsChanged(_))));
    for _ in 0..2 {
        assert!(one.next_batch().unwrap().is_some());
    }
    drop((one, two, view));
    fx.close();
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn n6_udf_config() -> crate::DbConfig {
    let mut cfg = crate::DbConfig {
        page_size: 8192,
        ..Default::default()
    };
    cfg.udf.enabled = true;
    cfg.udf.workers = 1;
    let exe = std::env::current_exe().unwrap();
    let worker = exe
        .ancestors()
        .skip(1)
        .map(|d| d.join("fdb-udf-worker"))
        .find(|p| p.is_file())
        .expect("missing fdb-udf-worker binary beside test executable");
    cfg.udf.launcher = Some(Arc::new(crate::udf::Launcher {
        executable: Some(worker),
    }));
    cfg
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn n6_c_fixture() -> &'static [u8] {
    static BYTES: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    BYTES.get_or_init(|| {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let out = std::env::temp_dir().join(format!("fdb_rights_udf_fix_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&out);
        let status = std::process::Command::new("sh")
            .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
            .arg(&out)
            .arg("x86-64")
            .status()
            .unwrap();
        assert!(status.success());
        let bytes = std::fs::read(out.join("c.so")).unwrap();
        let _ = std::fs::remove_dir_all(&out);
        bytes
    })
}

/// Crash/reopen at each publication step of GRANT/REVOKE EXECUTE ON FUNCTION leaves all or none.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn function_execute_grant_crash_at_every_publication_step() {
    use crate::udf::FunctionSpec;
    for (hook, durable) in [("prepare", false), ("publish", true)] {
        let dir =
            std::env::temp_dir().join(format!("fdb_rights_fn_crash_{hook}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, n6_udf_config()).unwrap());
        let mut spec = FunctionSpec::new("positive", vec![DataType::Int64], DataType::Int64);
        spec.immutable = true;
        db.create_function(&spec, n6_c_fixture()).unwrap();
        db.change_rights(&["CREATE USER one", "CREATE USER two"])
            .unwrap();

        let before = state(&db);
        let copy = dir.with_extension("copy");
        let _ = std::fs::remove_dir_all(&copy);
        let version_before = db.rights().version();
        let seen = Arc::new(Mutex::new(0u64));
        let crash = {
            let (from, to) = (dir.clone(), copy.clone());
            let (db, seen) = (Arc::downgrade(&db), Arc::clone(&seen));
            move || {
                crash_copy(&from, &to);
                *seen.lock().unwrap() = db.upgrade().unwrap().rights().version();
            }
        };
        match hook {
            "prepare" => {
                *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(crash));
            }
            _ => {
                *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_| crash()));
            }
        }
        db.change_rights(&[
            "GRANT EXECUTE ON FUNCTION positive TO one",
            "GRANT EXECUTE ON FUNCTION positive TO two",
        ])
        .unwrap();
        let after = state(&db);
        assert_ne!(before, after);
        assert!(after.contains("one EXECUTE positive None None"));
        assert!(after.contains("two EXECUTE positive None None"));
        assert_eq!(*seen.lock().unwrap(), version_before, "{hook}");

        let crashed = Database::open(&copy, n6_udf_config()).unwrap();
        let expected = if durable { &after } else { &before };
        assert_eq!(state(&crashed), *expected, "{hook}");
        drop(crashed);
        let _ = std::fs::remove_dir_all(&copy);

        // Also test REVOKE EXECUTE crash at the same hook.
        let copy2 = dir.with_extension("copy2");
        let _ = std::fs::remove_dir_all(&copy2);
        let crash2 = {
            let (from, to) = (dir.clone(), copy2.clone());
            move || crash_copy(&from, &to)
        };
        match hook {
            "prepare" => {
                *db.test_after_view_prepare_hook.lock().unwrap() = Some(Box::new(crash2));
            }
            _ => {
                *db.test_before_publish_hook.lock().unwrap() = Some(Box::new(move |_| crash2()));
            }
        }
        db.change_rights(&["REVOKE EXECUTE ON FUNCTION positive FROM one"])
            .unwrap();
        let after_revoke = state(&db);
        assert!(!after_revoke.contains("one EXECUTE positive"));
        assert!(after_revoke.contains("two EXECUTE positive"));
        let crashed2 = Database::open(&copy2, n6_udf_config()).unwrap();
        let expected2 = if durable { &after_revoke } else { &after };
        assert_eq!(state(&crashed2), *expected2, "revoke {hook}");
        drop((crashed2, db));
        let _ = std::fs::remove_dir_all(&copy2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Concurrent GRANT EXECUTE ON FUNCTION racing with DROP FUNCTION must leave zero dangling grants.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn a_function_grant_that_races_with_a_drop_leaves_no_right() {
    use crate::udf::FunctionSpec;
    let dir = std::env::temp_dir().join(format!("fdb_rights_fn_race_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, n6_udf_config()).unwrap());
    db.change_rights(&["CREATE USER one"]).unwrap();
    for round in 0..30 {
        let mut spec = FunctionSpec::new("raced_fn", vec![DataType::Int64], DataType::Int64);
        spec.export = Some("positive".into());
        spec.immutable = true;
        db.create_function(&spec, n6_c_fixture()).unwrap();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let granted = scope.spawn(|| {
                start.wait();
                db.change_rights(&["GRANT EXECUTE ON FUNCTION raced_fn TO one"])
            });
            start.wait();
            db.drop_function("raced_fn").unwrap();
            if let Err(err) = granted.join().unwrap() {
                assert!(matches!(err, Error::SqlPlan(_)), "round {round}: {err}");
            }
        });
        assert!(
            db.list_grants(None, None, None).unwrap().is_empty(),
            "round {round}: leftover grant in memory"
        );
        assert_eq!(db.rights().len(), 0, "round {round}");
    }
    drop(db);
    let reopened = Database::open(&dir, n6_udf_config()).unwrap();
    assert!(reopened.list_grants(None, None, None).unwrap().is_empty());
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Damaged function grant rows grant nothing and dropped function grants are cleaned up on open.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn damaged_and_leftover_function_grants_are_safe_on_open() {
    use crate::udf::FunctionSpec;
    let dir = std::env::temp_dir().join(format!("fdb_rights_fn_dmg_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Database::open(&dir, n6_udf_config()).unwrap());
    let mut spec = FunctionSpec::new("positive", vec![DataType::Int64], DataType::Int64);
    spec.immutable = true;
    db.create_function(&spec, n6_c_fixture()).unwrap();
    db.change_rights(&[
        "CREATE USER one",
        "GRANT EXECUTE ON FUNCTION positive TO one",
    ])
    .unwrap();
    // Corrupt the stored function grant row to carry a column list (invalid for functions).
    let txn = db.begin_txn();
    let row_ids = txn.system_row_ids(RIGHTS).unwrap();
    let (row_id, mut row) = row_ids
        .into_iter()
        .find_map(|id| {
            let r = txn.get_system(RIGHTS, id).unwrap()?;
            (r.values[0] == int(2) && r.values[3] == int(2)).then_some((id, r.values))
        })
        .unwrap();
    drop(txn);
    row[6] = Value::VarBytes(vec![0, 0, 0, 0]);
    let mut txn = db.begin_txn();
    assert!(txn.delete_system(RIGHTS, row_id).unwrap());
    txn.insert_system(RIGHTS, row).unwrap();
    // Also insert a leftover grant for a nonexistent function ID 9999.
    txn.insert_system(
        RIGHTS,
        vec![
            int(2),
            int(1),
            Value::Null,
            int(2),
            int(9999),
            int(6),
            Value::Null,
            Value::Null,
        ],
    )
    .unwrap();
    txn.commit().unwrap();
    drop(db);

    let db = Arc::new(Database::open(&dir, n6_udf_config()).unwrap());
    let mut one = SqlSession::new(Arc::clone(&db));
    one.set_user(Some("one")).unwrap();
    // Damaged grant grants nothing; function is hidden.
    assert!(matches!(
        one.execute("SELECT positive(1)"),
        Err(Error::SqlPlan(_))
    ));
    // Leftover grant to function 9999 was removed on open.
    assert!(!state(&db).contains("9999"));
    assert!(state(&db).contains("!the stored right is damaged"));
    drop((one, db));
    let _ = std::fs::remove_dir_all(&dir);
}
