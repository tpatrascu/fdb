#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, OnceLock};

use arrow_array::Int64Array;
use fdb::error::{Error, UdfFailure, UdfUnavailableReason};
use fdb::exec::batch::{ExecBatch, rows_to_record_batch};
use fdb::sql::{SqlResult, SqlSession};
use fdb::types::{DataType, Value};
use fdb::udf::{FunctionSpec, Launcher, WorkerLauncher};
use fdb::{CdcSubscription, CdcTableSubscription, Database, DbConfig, IngestDelta, IngestTarget};

fn make_delta(target: &IngestTarget, rows: &[(Vec<Value>, i64)]) -> IngestDelta {
    let values: Vec<Vec<Value>> = rows.iter().map(|(r, _)| r.clone()).collect();
    let batch = rows_to_record_batch(target.schema(), &values).unwrap();
    let weights = Int64Array::from_iter_values(rows.iter().map(|(_, w)| *w));
    IngestDelta {
        target: target.clone(),
        rows: ExecBatch::with_weights(batch, weights).unwrap(),
    }
}

fn has_view(db: &Arc<Database>, name: &str) -> bool {
    let mut s = SqlSession::new(Arc::clone(db));
    query_rows(&mut s, "SHOW TABLES")
        .into_iter()
        .any(|row| row.first() == Some(&Value::VarChar(name.into())))
}

fn has_function(db: &Database, name: &str) -> bool {
    db.list_functions().into_iter().any(|f| f.name == name)
}

fn worker_binary() -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    let direct = exe.with_file_name("fdb-udf-worker");
    if direct.is_file() {
        return direct;
    }
    for dir in exe.ancestors().skip(1) {
        let candidate = dir.join("fdb-udf-worker");
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!(
        "missing fdb-udf-worker binary beside or above {}",
        exe.display()
    );
}

fn real_launcher() -> Arc<dyn WorkerLauncher> {
    Arc::new(Launcher {
        executable: Some(worker_binary()),
    })
}

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "fdb_udf_n6_{name}_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Fixtures {
    rust: Vec<u8>,
    c: Vec<u8>,
}

fn fixtures() -> &'static Fixtures {
    static FIX: OnceLock<Fixtures> = OnceLock::new();
    FIX.get_or_init(|| {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let out = TestDir::new("fixtures");
        assert!(
            Command::new("sh")
                .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
                .arg(out.path())
                .arg("x86-64")
                .status()
                .unwrap()
                .success()
        );
        Fixtures {
            rust: std::fs::read(out.path().join("rust.so")).unwrap(),
            c: std::fs::read(out.path().join("c.so")).unwrap(),
        }
    })
}

fn cfg(enabled: bool, workers: usize) -> DbConfig {
    let mut c = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    c.udf.enabled = enabled;
    c.udf.workers = workers;
    c.udf.launcher = Some(real_launcher());
    c
}

fn register_fn(
    db: &Database,
    name: &str,
    symbol: &str,
    params: Vec<DataType>,
    ret: DataType,
    immutable: bool,
    bytes: &[u8],
) {
    let mut spec = FunctionSpec::new(name, params, ret);
    spec.export = Some(symbol.into());
    spec.immutable = immutable;
    db.create_function(&spec, bytes).unwrap();
}

fn query_rows(session: &mut SqlSession, sql: &str) -> Vec<Vec<Value>> {
    match session
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected query rows for `{sql}`, got {other:?}"),
    }
}

fn user_session(db: &Arc<Database>, user: &str) -> SqlSession {
    let mut s = SqlSession::new(Arc::clone(db));
    s.set_user(Some(user)).unwrap();
    s
}

#[test]
fn n6_grant_revoke_show_grants_and_syntax_rejections() {
    let dir = TestDir::new("grant_syntax");
    let db = Arc::new(Database::open(dir.path(), cfg(true, 2)).unwrap());
    register_fn(
        &db,
        "gross",
        "gross",
        vec![DataType::Int64, DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().rust,
    );
    let mut host = SqlSession::new(Arc::clone(&db));
    // Table with the exact same name as the function: separate namespaces (NU-15).
    host.execute_batch(
        "CREATE TABLE gross (a BIGINT PRIMARY KEY); \
         CREATE VIEW v_gross AS SELECT a FROM gross; \
         CREATE USER alice; \
         CREATE USER bob;",
    )
    .unwrap();

    // Malformed / forbidden GRANT, REVOKE, and SHOW GRANTS forms.
    for bad in [
        "GRANT EXECUTE (a) ON FUNCTION gross TO alice",
        "GRANT EXECUTE ON FUNCTION gross TO alice WHERE TRUE",
        "GRANT EXECUTE, SELECT ON FUNCTION gross TO alice",
        "GRANT SELECT ON FUNCTION gross TO alice",
        "GRANT ALL ON FUNCTION gross TO alice",
        "REVOKE ALL ON FUNCTION gross FROM alice",
        "GRANT EXECUTE ON gross TO alice",
        "GRANT EXECUTE ON DATABASE TO alice",
        "REVOKE EXECUTE ON gross FROM alice",
        "REVOKE EXECUTE ON DATABASE FROM alice",
        "GRANT EXECUTE, EXECUTE ON FUNCTION gross TO alice",
        "GRANT EXECUTE ON TABLE gross TO alice",
        "GRANT EXECUTE ON VIEW v_gross TO alice",
        "GRANT EXECUTE ON SCHEMA public TO alice",
        "GRANT EXECUTE ON SEQUENCE s TO alice",
        "GRANT EXECUTE ON INDEX i TO alice",
        "GRANT EXECUTE ON TRIGGER tr TO alice",
        "GRANT EXECUTE ON FUNCTION no_such TO alice",
        "REVOKE EXECUTE ON FUNCTION no_such FROM alice",
        "GRANT EXECUTE ON FUNCTION gross TO nobody",
        "SHOW GRANTS ON FUNCTION no_such",
        "GRANT EXECUTE ON FUNCTION gross(BIGINT, BIGINT) TO alice",
    ] {
        assert!(
            host.execute(bad).is_err(),
            "expected error for `{bad}`, got Ok"
        );
    }

    // Explicit transaction refuses GRANT/REVOKE EXECUTE.
    host.execute("BEGIN").unwrap();
    assert!(
        host.execute("GRANT EXECUTE ON FUNCTION gross TO alice")
            .is_err()
    );
    host.execute("ROLLBACK").unwrap();

    // Coexisting grants on table `gross` and function `gross`.
    host.execute_batch(
        "GRANT SELECT ON gross TO alice; \
         GRANT EXECUTE ON FUNCTION gross TO alice; \
         GRANT EXECUTE ON FUNCTION gross TO bob;",
    )
    .unwrap();

    let fn_grants = query_rows(&mut host, "SHOW GRANTS ON FUNCTION gross");
    assert_eq!(fn_grants.len(), 2);
    assert_eq!(fn_grants[0][0], Value::VarChar("alice".into()));
    assert_eq!(fn_grants[0][1], Value::VarChar("EXECUTE".into()));
    assert_eq!(fn_grants[0][2], Value::VarChar("gross".into()));
    assert_eq!(fn_grants[1][0], Value::VarChar("bob".into()));
    assert_eq!(fn_grants[1][1], Value::VarChar("EXECUTE".into()));
    assert_eq!(fn_grants[1][2], Value::VarChar("gross".into()));

    let rel_grants = query_rows(&mut host, "SHOW GRANTS ON gross");
    assert_eq!(rel_grants.len(), 1);
    assert_eq!(rel_grants[0][1], Value::VarChar("SELECT".into()));
    assert_eq!(rel_grants[0][2], Value::VarChar("gross".into()));

    let alice_grants = query_rows(&mut host, "SHOW GRANTS FOR alice");
    assert_eq!(alice_grants.len(), 2);

    // Grants survive reopen.
    drop(host);
    drop(db);
    let db = Arc::new(Database::open(dir.path(), cfg(true, 2)).unwrap());
    let mut host = SqlSession::new(Arc::clone(&db));
    assert_eq!(
        query_rows(&mut host, "SHOW GRANTS ON FUNCTION gross").len(),
        2
    );

    // Dropping a user removes its function grants; revoking removes only the named user's grant.
    host.execute("DROP USER bob").unwrap();
    let fn_grants = query_rows(&mut host, "SHOW GRANTS ON FUNCTION gross");
    assert_eq!(fn_grants.len(), 1);
    assert_eq!(fn_grants[0][0], Value::VarChar("alice".into()));

    // Dropping the function removes remaining grants to it.
    host.execute("DROP FUNCTION gross").unwrap();
    let alice_grants = query_rows(&mut host, "SHOW GRANTS FOR alice");
    assert_eq!(alice_grants.len(), 1);
    assert_eq!(alice_grants[0][1], Value::VarChar("SELECT".into()));
}

#[test]
fn n6_user_visibility_show_functions_and_disabled_masking() {
    let dir = TestDir::new("visibility");
    let db = Arc::new(Database::open(dir.path(), cfg(true, 1)).unwrap());
    register_fn(
        &db,
        "positive",
        "positive",
        vec![DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().c,
    );
    register_fn(
        &db,
        "secret_fn",
        "positive",
        vec![DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().c,
    );
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT); \
         INSERT INTO t VALUES (1, 10); \
         CREATE VIEW v_pub AS SELECT id, secret_fn(a) AS x FROM t; \
         CREATE VIEW v_priv AS SELECT id, secret_fn(a) AS x FROM t; \
         CREATE USER alice; \
         GRANT EXECUTE ON FUNCTION positive TO alice; \
         GRANT SELECT ON v_pub TO alice;",
    )
    .unwrap();

    let mut alice = user_session(&db, "alice");
    // SHOW FUNCTIONS shows only `positive`.
    let shown = query_rows(&mut alice, "SHOW FUNCTIONS");
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0][0], Value::VarChar("positive".into()));

    // Hidden vs nonexistent function: identical error even with wrong arg count or wrong arg type.
    for (hidden_sql, missing_sql) in [
        ("SELECT secret_fn(1)", "SELECT no_such(1)"),
        ("SELECT secret_fn(1, 2)", "SELECT no_such(1, 2)"),
        ("SELECT secret_fn('bad')", "SELECT no_such('bad')"),
        ("SELECT secret_fn()", "SELECT no_such()"),
    ] {
        let e1 = alice.execute(hidden_sql).unwrap_err().to_string();
        let e2 = alice.execute(missing_sql).unwrap_err().to_string();
        assert_eq!(
            e1.replace("secret_fn", "X"),
            e2.replace("no_such", "X"),
            "mismatch between `{hidden_sql}` and `{missing_sql}`: `{e1}` vs `{e2}`"
        );
    }

    // Authorized call and ordinary view work when enabled.
    assert_eq!(
        query_rows(&mut alice, "SELECT positive(7)"),
        vec![vec![Value::Int64(7)]]
    );
    assert_eq!(
        query_rows(&mut alice, "SELECT x FROM v_pub"),
        vec![vec![Value::Int64(10)]]
    );
    drop((alice, host, db));

    // Reopen with UDFs disabled (NU-28).
    let db = Arc::new(Database::open(dir.path(), cfg(false, 1)).unwrap());
    assert!(!db.udf_runtime().has_pool_threads());
    let mut alice = user_session(&db, "alice");

    // SHOW FUNCTIONS still filters to authorized functions without starting workers.
    let shown = query_rows(&mut alice, "SHOW FUNCTIONS");
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0][0], Value::VarChar("positive".into()));

    // Authorized caller gets UdfUnavailable { Disabled } directly AND through authorized ordinary view.
    assert!(matches!(
        alice.execute("SELECT positive(7)"),
        Err(Error::UdfUnavailable {
            reason: UdfUnavailableReason::Disabled
        })
    ));
    assert!(matches!(
        alice.execute("SELECT x FROM v_pub"),
        Err(Error::UdfUnavailable {
            reason: UdfUnavailableReason::Disabled
        })
    ));

    // Hidden function stays indistinguishable from nonexistent even when disabled!
    let e_hidden = alice
        .execute("SELECT secret_fn(1)")
        .unwrap_err()
        .to_string();
    let e_missing = alice.execute("SELECT no_such(1)").unwrap_err().to_string();
    assert_eq!(
        e_hidden.replace("secret_fn", "X"),
        e_missing.replace("no_such", "X")
    );
    // Hidden ordinary view stays TableNotFound even when disabled.
    assert!(matches!(
        alice.execute("SELECT x FROM v_priv"),
        Err(Error::TableNotFound(_))
    ));
    assert!(!db.udf_runtime().has_pool_threads());
}

fn run_stateful_isolation(workers: usize) {
    let dir = TestDir::new(&format!("stateful_w{workers}"));
    let db = Arc::new(Database::open(dir.path(), cfg(true, workers)).unwrap());
    // Volatile registration for direct calls.
    register_fn(
        &db,
        "prev_val",
        "prev_value",
        vec![DataType::Int64],
        DataType::Int64,
        false,
        &fixtures().c,
    );
    // Marked IMMUTABLE solely to test worker isolation inside ordinary views (NU-1).
    register_fn(
        &db,
        "view_prev",
        "prev_value",
        vec![DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().c,
    );

    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT); \
         INSERT INTO t VALUES (1, 701), (2, 702), (3, 703), (4, 704); \
         CREATE USER alice; \
         CREATE USER bob; \
         CREATE USER carol; \
         CREATE USER dave; \
         GRANT EXECUTE ON FUNCTION prev_val TO alice; \
         GRANT EXECUTE ON FUNCTION prev_val TO bob; \
         GRANT EXECUTE ON FUNCTION view_prev TO alice; \
         GRANT CREATE VIEW ON DATABASE TO alice; \
         GRANT CREATE VIEW ON DATABASE TO dave; \
         GRANT SELECT ON t TO alice;",
    )
    .unwrap();

    // 1. Host worker remembers state across host calls.
    assert_eq!(
        query_rows(&mut host, "SELECT prev_val(100)"),
        vec![vec![Value::Int64(0)]]
    );
    assert_eq!(
        query_rows(&mut host, "SELECT prev_val(101)"),
        vec![vec![Value::Int64(100)]]
    );

    // 2. User `alice` never sees host state; `bob` never sees host or `alice` state.
    let mut alice = user_session(&db, "alice");
    let mut bob = user_session(&db, "bob");
    assert_eq!(
        query_rows(&mut alice, "SELECT prev_val(200)"),
        vec![vec![Value::Int64(0)]]
    );
    assert_eq!(
        query_rows(&mut alice, "SELECT prev_val(201)"),
        vec![vec![Value::Int64(200)]]
    );
    assert_eq!(
        query_rows(&mut bob, "SELECT prev_val(300)"),
        vec![vec![Value::Int64(0)]]
    );

    // When workers > 1, host worker stays untouched by unrelated user rights changes!
    host.execute("GRANT SELECT ON t TO bob").unwrap();
    if workers >= 4 {
        assert_eq!(
            query_rows(&mut host, "SELECT prev_val(102)"),
            vec![vec![Value::Int64(101)]]
        );
    } else {
        // With 1 worker, host still never observes alice/bob's values (200, 201, 300).
        let v = query_rows(&mut host, "SELECT prev_val(102)")[0][0].clone();
        assert!(v == Value::Int64(0) || v == Value::Int64(101), "got {v:?}");
    }

    // 3. Revoking and re-granting bob's EXECUTE retires bob's worker so prior state (300) is gone.
    host.execute_batch(
        "REVOKE EXECUTE ON FUNCTION prev_val FROM bob; \
         GRANT EXECUTE ON FUNCTION prev_val TO bob;",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut bob, "SELECT prev_val(301)"),
        vec![vec![Value::Int64(0)]]
    );

    // 4. Dropping and recreating a user with the SAME name never inherits prior state.
    host.execute_batch(
        "CREATE USER temp_u; \
         GRANT EXECUTE ON FUNCTION prev_val TO temp_u;",
    )
    .unwrap();
    let mut temp_u = user_session(&db, "temp_u");
    assert_eq!(
        query_rows(&mut temp_u, "SELECT prev_val(400)"),
        vec![vec![Value::Int64(0)]]
    );
    assert_eq!(
        query_rows(&mut temp_u, "SELECT prev_val(401)"),
        vec![vec![Value::Int64(400)]]
    );
    drop(temp_u);
    host.execute_batch(
        "DROP USER temp_u; \
         CREATE USER temp_u; \
         GRANT EXECUTE ON FUNCTION prev_val TO temp_u;",
    )
    .unwrap();
    let mut temp_u2 = user_session(&db, "temp_u");
    assert_eq!(
        query_rows(&mut temp_u2, "SELECT prev_val(402)"),
        vec![vec![Value::Int64(0)]]
    );
    drop(temp_u2);

    // 5. Two callers (`bob` and `carol`) of ONE creator's (`alice`'s) ordinary view NEVER share a worker.
    alice
        .execute("CREATE VIEW v_alice AS SELECT id, view_prev(a) AS pv FROM t")
        .unwrap();
    host.execute_batch(
        "GRANT SELECT ON v_alice TO bob; \
         GRANT SELECT ON v_alice TO carol; \
         GRANT SELECT ON v_alice TO dave;",
    )
    .unwrap();
    let mut dave = user_session(&db, "dave");
    dave.execute("CREATE VIEW v_nested AS SELECT id, pv FROM v_alice")
        .unwrap();
    host.execute_batch(
        "GRANT SELECT ON v_nested TO bob; \
         GRANT SELECT ON v_nested TO carol;",
    )
    .unwrap();
    let mut carol = user_session(&db, "carol");

    // Bob primes (effective=alice, invoker=bob): evaluating v_alice processes rows 701..=704, so
    // row 0 (id = 1) returns 0 on a fresh worker and 704 on the reused (alice, bob) worker.
    assert_eq!(
        query_rows(&mut bob, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(0)]]
    );
    assert_eq!(
        query_rows(&mut bob, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(704)]]
    );
    // Carol calling the EXACT SAME view must start at 0, NEVER 704 from bob!
    assert_eq!(
        query_rows(&mut carol, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(0)]]
    );
    assert_eq!(
        query_rows(&mut carol, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(704)]]
    );
    // Host calling alice's view must start at 0, NEVER bob's or carol's state!
    assert_eq!(
        query_rows(&mut host, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(0)]]
    );
    // Nested view `v_nested` (dave over alice): dave must start at 0, never seeing bob/carol/host!
    assert_eq!(
        query_rows(&mut dave, "SELECT pv FROM v_nested WHERE id = 1"),
        vec![vec![Value::Int64(0)]]
    );
    // Revoking and regranting bob's SELECT on v_alice retires (alice, bob) worker!
    host.execute_batch(
        "REVOKE SELECT ON v_alice FROM bob; \
         GRANT SELECT ON v_alice TO bob;",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut bob, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(0)]]
    );
    // Revoking and regranting alice's EXECUTE retires carol's (alice, carol) worker too!
    host.execute_batch(
        "REVOKE EXECUTE ON FUNCTION view_prev FROM alice; \
         GRANT EXECUTE ON FUNCTION view_prev TO alice;",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut carol, "SELECT pv FROM v_alice WHERE id = 1"),
        vec![vec![Value::Int64(0)]]
    );
}

#[test]
fn n6_stateful_prev_value_isolation_multi_and_single_worker() {
    run_stateful_isolation(4);
    run_stateful_isolation(1);
}

#[test]
fn n6_ordinary_views_nu24_drop_up17_disabled_reopen_dml_and_ingest() {
    let dir = TestDir::new("ordinary_views");
    let db = Arc::new(Database::open(dir.path(), cfg(true, 2)).unwrap());
    register_fn(
        &db,
        "positive",
        "positive",
        vec![DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().c,
    );
    register_fn(
        &db,
        "gross",
        "gross",
        vec![DataType::Int64, DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().rust,
    );
    register_fn(
        &db,
        "vol_calls",
        "calls",
        vec![],
        DataType::Int64,
        false,
        &fixtures().c,
    );

    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT); \
         INSERT INTO t VALUES (1, 10), (2, 20); \
         CREATE USER alice; \
         CREATE USER bob; \
         GRANT CREATE VIEW ON DATABASE TO alice; \
         GRANT SELECT, INSERT, UPDATE, DELETE ON t TO alice; \
         GRANT EXECUTE ON FUNCTION positive TO alice; \
         GRANT EXECUTE ON FUNCTION gross TO alice; \
         GRANT EXECUTE ON FUNCTION vol_calls TO alice;",
    )
    .unwrap();

    // NU-24: volatile functions rejected in ordinary views, including dead branches and unused CTEs.
    let mut alice = user_session(&db, "alice");
    for bad in [
        "CREATE VIEW bad1 AS SELECT id, vol_calls() AS c FROM t",
        "CREATE VIEW bad2 AS SELECT id, CASE WHEN FALSE THEN vol_calls() ELSE 1 END AS c FROM t",
        "CREATE VIEW bad3 AS WITH dead AS (SELECT vol_calls() AS c) SELECT id FROM t",
    ] {
        assert!(
            alice.execute(bad).is_err(),
            "expected NU-24 rejection for `{bad}`"
        );
    }

    // Create ordinary view with CHECK OPTION and nested view over it.
    alice
        .execute("CREATE VIEW v_pos AS SELECT id, a FROM t WHERE positive(a) > 0 WITH CHECK OPTION")
        .unwrap();
    alice
        .execute("CREATE VIEW v_gross AS SELECT id, gross(a, 10) AS g FROM v_pos")
        .unwrap();
    // Host view with INSTEAD OF trigger and UDF (verifies disabled open validates triggers too).
    host.execute_batch(
        "CREATE VIEW v_trig AS SELECT id, positive(a) AS pa FROM t; \
         CREATE TRIGGER tr_ins INSTEAD OF INSERT ON v_trig FOR EACH ROW \
         BEGIN INSERT INTO t VALUES (NEW.id, NEW.pa); END;",
    )
    .unwrap();

    host.execute_batch(
        "GRANT SELECT, INSERT, UPDATE, DELETE ON v_pos TO bob; \
         GRANT SELECT ON v_gross TO bob;",
    )
    .unwrap();

    // DROP FUNCTION refused while referenced by ordinary view (direct or nested).
    assert!(host.execute("DROP FUNCTION positive").is_err());
    assert!(host.execute("DROP FUNCTION gross").is_err());

    // View DML through v_pos works for bob and enforces WITH CHECK OPTION using positive(a).
    let mut bob = user_session(&db, "bob");
    bob.execute("INSERT INTO v_pos VALUES (3, 30)").unwrap();
    assert_eq!(
        query_rows(&mut bob, "SELECT id, g FROM v_gross ORDER BY id"),
        vec![
            vec![Value::Int64(1), Value::Int64(11)],
            vec![Value::Int64(2), Value::Int64(22)],
            vec![Value::Int64(3), Value::Int64(33)],
        ]
    );
    // Negative value fails positive(a) inside the view filter: for a user, WritePolicy treats a
    // failing view predicate as not admitted (AccessDenied, never revealing why); for the host,
    // WITH CHECK OPTION surfaces UdfFailed directly.
    let failed_ins = bob.execute("INSERT INTO v_pos VALUES (4, -5)");
    assert!(
        matches!(
            failed_ins,
            Err(Error::AccessDenied {
                ref action,
                relation: Some(ref rel),
            }) if action == "INSERT" && rel == "v_pos"
        ),
        "{failed_ins:?}"
    );
    let host_failed_ins = host.execute("INSERT INTO v_pos VALUES (4, -5)");
    assert!(
        matches!(
            host_failed_ins,
            Err(Error::UdfFailed {
                ref function,
                reason: UdfFailure::Row(0),
            }) if function == "positive"
        ),
        "{host_failed_ins:?}"
    );
    assert!(host.execute("INSERT INTO v_pos VALUES (4, 0)").is_err());

    // Z-set ingest through v_pos works for bob.
    let target = bob.ingest_target("v_pos").unwrap();
    let delta = make_delta(&target, &[(vec![Value::Int64(4), Value::Int64(40)], 1)]);
    bob.apply_zset(&[delta]).unwrap();
    assert_eq!(
        query_rows(&mut bob, "SELECT COUNT(*) FROM v_pos"),
        vec![vec![Value::Int64(4)]]
    );

    // Prepare statements and open streams before revoking alice's EXECUTE on positive (UP-17).
    let bob_prep = bob
        .prepare("SELECT id, g FROM v_gross ORDER BY id")
        .unwrap();
    let mut bob_stream = bob
        .execute_stream("SELECT v.id, v.g, s FROM v_gross v, generate_series(1, 50) AS s")
        .unwrap();
    assert!(bob_stream.next_batch().unwrap().is_ok());

    host.execute("REVOKE EXECUTE ON FUNCTION positive FROM alice")
        .unwrap();

    // Prepared plan, open stream, fresh query, and Z-set ingest target all fail with RightsChanged/Invalid!
    let mut saw_err = false;
    while let Some(res) = bob_stream.next_batch() {
        if let Err(err) = res {
            assert!(matches!(err, Error::RightsChanged(_)), "{err:?}");
            saw_err = true;
            break;
        }
    }
    drop(bob_stream);
    assert!(
        saw_err,
        "open stream must fail after creator EXECUTE revoke"
    );
    assert!(matches!(
        bob.execute_prepared(&bob_prep, &[]),
        Err(Error::RightsChanged(_))
    ));
    assert!(matches!(
        bob.execute("SELECT * FROM v_gross"),
        Err(Error::RightsChanged(_))
    ));
    assert!(matches!(
        host.execute("SELECT * FROM v_pos"),
        Err(Error::RightsChanged(_))
    ));
    let delta2 = make_delta(&target, &[(vec![Value::Int64(5), Value::Int64(50)], 1)]);
    assert!(matches!(
        bob.apply_zset(&[delta2]),
        Err(Error::IngestTargetInvalid(_))
    ));

    // Views remain stored across reopen (UP-17), and open succeeds even with UDFs disabled (NU-28)!
    drop(bob_prep);
    drop((bob, alice, host, db));
    let db = Arc::new(Database::open(dir.path(), cfg(false, 2)).unwrap());
    assert!(!db.udf_runtime().has_pool_threads());
    assert!(has_view(&db, "v_pos"));
    assert!(has_view(&db, "v_gross"));
    assert!(has_view(&db, "v_trig"));

    // Even while disabled, revoked creator right gives RightsChanged (not UdfUnavailable)!
    let mut bob = user_session(&db, "bob");
    assert!(matches!(
        bob.execute("SELECT * FROM v_pos"),
        Err(Error::RightsChanged(_))
    ));
    // Re-grant EXECUTE while disabled -> now reading fails with UdfUnavailable { Disabled }!
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute("GRANT EXECUTE ON FUNCTION positive TO alice")
        .unwrap();
    assert!(matches!(
        bob.execute("SELECT * FROM v_pos"),
        Err(Error::UdfUnavailable {
            reason: UdfUnavailableReason::Disabled
        })
    ));
    assert!(matches!(
        host.execute("SELECT * FROM v_trig"),
        Err(Error::UdfUnavailable {
            reason: UdfUnavailableReason::Disabled
        })
    ));
    assert!(!db.udf_runtime().has_pool_threads());
    drop((bob, host, db));

    // Reopen enabled: everything works again, and DROP FUNCTION succeeds once views are dropped.
    let db = Arc::new(Database::open(dir.path(), cfg(true, 2)).unwrap());
    let mut bob = user_session(&db, "bob");
    assert_eq!(
        query_rows(&mut bob, "SELECT COUNT(*) FROM v_gross"),
        vec![vec![Value::Int64(4)]]
    );
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute("DROP VIEW v_gross").unwrap();
    host.execute("DROP FUNCTION gross").unwrap();
    // `positive` still referenced by v_pos and v_trig.
    assert!(host.execute("DROP FUNCTION positive").is_err());
    host.execute_batch("DROP VIEW v_pos; DROP VIEW v_trig;")
        .unwrap();
    host.execute("DROP FUNCTION positive").unwrap();
}

#[test]
fn n6_forbidden_contexts_up11_masking_and_concurrent_view_drop_race() {
    let dir = TestDir::new("forbidden_and_race");
    let db = Arc::new(Database::open(dir.path(), cfg(true, 2)).unwrap());
    register_fn(
        &db,
        "positive",
        "positive",
        vec![DataType::Int64],
        DataType::Int64,
        true,
        &fixtures().c,
    );
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, secret BIGINT); \
         INSERT INTO t VALUES (1, 10, -999), (2, 20, 5); \
         CREATE VIEW v_plain AS SELECT id, a FROM t; \
         CREATE VIEW v_fail AS SELECT id, positive(secret) AS s FROM t; \
         CREATE USER alice; \
         CREATE USER bob; \
         GRANT SELECT ON t TO alice; \
         GRANT EXECUTE ON FUNCTION positive TO alice; \
         GRANT SELECT ON v_fail TO bob;",
    )
    .unwrap();

    // NU-18: forbidden contexts.
    for bad in [
        "GRANT SELECT ON t TO bob WHERE positive(a) > 0",
        "CREATE TABLE bad_def (a BIGINT DEFAULT positive(1))",
        "CREATE TRIGGER bad_when INSTEAD OF INSERT ON v_plain FOR EACH ROW \
         WHEN (positive(NEW.a) > 0) BEGIN INSERT INTO t VALUES (NEW.id, NEW.a, 0); END",
        "CREATE TRIGGER bad_body INSTEAD OF INSERT ON v_plain FOR EACH ROW \
         BEGIN INSERT INTO t VALUES (NEW.id, positive(NEW.a), 0); END",
    ] {
        assert!(host.execute(bad).is_err(), "expected NU-18 error: `{bad}`");
    }
    let tid = db.table_id("t").unwrap();
    let bad_sub = CdcSubscription::Tables(vec![CdcTableSubscription {
        table_id: tid,
        predicate: Some("positive(a) > 0".into()),
    }]);
    assert!(db.create_cdc_slot("bad_slot", 0, bad_sub).is_err());

    // UP-11: UdfFailed never leaks hidden function name, value, or batch row number to users.
    let mut alice = user_session(&db, "alice");
    let direct_err = alice.execute("SELECT positive(secret) FROM t").unwrap_err();
    assert!(matches!(direct_err, Error::Withheld), "{direct_err:?}");
    let orig = alice.last_original_error().unwrap();
    assert!(matches!(
        *orig,
        Error::UdfFailed {
            ref function,
            reason: UdfFailure::Row(0)
        } if function == "positive"
    ));

    let mut bob = user_session(&db, "bob");
    let view_err = bob.execute("SELECT * FROM v_fail").unwrap_err();
    assert!(matches!(view_err, Error::Withheld), "{view_err:?}");
    assert!(!view_err.to_string().contains("positive"));
    assert!(!view_err.to_string().contains("999"));
    let bob_orig = bob.last_original_error().unwrap();
    assert!(matches!(
        *bob_orig,
        Error::UdfFailed {
            reason: UdfFailure::Row(0),
            ..
        }
    ));
    drop((alice, bob, host));

    // Concurrent CREATE VIEW vs DROP FUNCTION race must never leave a dangling view.
    for round in 0..25 {
        let fn_name = format!("race_fn_{round}");
        let view_name = format!("race_v_{round}");
        register_fn(
            &db,
            &fn_name,
            "positive",
            vec![DataType::Int64],
            DataType::Int64,
            true,
            &fixtures().c,
        );
        let barrier = Barrier::new(2);
        let (created, dropped) = std::thread::scope(|scope| {
            let db1 = Arc::clone(&db);
            let fn_name1 = fn_name.clone();
            let view_name1 = view_name.clone();
            let b1 = &barrier;
            let t1 = scope.spawn(move || {
                let mut s = SqlSession::new(db1);
                b1.wait();
                s.execute(&format!(
                    "CREATE VIEW {view_name1} AS SELECT id, {fn_name1}(a) AS p FROM t"
                ))
            });
            let db2 = Arc::clone(&db);
            let fn_name2 = fn_name.clone();
            let b2 = &barrier;
            let t2 = scope.spawn(move || {
                b2.wait();
                db2.drop_function(&fn_name2)
            });
            (t1.join().unwrap(), t2.join().unwrap())
        });
        match (created.is_ok(), dropped.is_ok()) {
            (true, false) => {
                // View won: function must still exist, view must work.
                assert!(has_function(&db, &fn_name));
                let mut h = SqlSession::new(Arc::clone(&db));
                assert_eq!(
                    query_rows(&mut h, &format!("SELECT COUNT(*) FROM {view_name}")),
                    vec![vec![Value::Int64(2)]]
                );
                h.execute(&format!("DROP VIEW {view_name}")).unwrap();
                db.drop_function(&fn_name).unwrap();
            }
            (false, true) => {
                // Drop won: neither view nor function exists.
                assert!(!has_view(&db, &view_name));
                assert!(!has_function(&db, &fn_name));
            }
            (false, false) => {
                // Both failed (e.g., busy/conflict); clean up if still present.
                if has_view(&db, &view_name) {
                    let mut h = SqlSession::new(Arc::clone(&db));
                    h.execute(&format!("DROP VIEW {view_name}")).unwrap();
                }
                let _ = db.drop_function(&fn_name);
            }
            (true, true) => {
                panic!("round {round}: BOTH CREATE VIEW and DROP FUNCTION succeeded!");
            }
        }
    }
}
