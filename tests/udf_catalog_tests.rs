#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, OnceLock};
use std::time::Duration;

use arrow_array::{Array, Int64Array};
use fdb::error::{Error, InvalidFunctionReason, UdfUnavailableReason};
use fdb::exec::ColumnarValue;
use fdb::exec::udf::{ActiveRows, FunctionId, UdfBatch};
use fdb::sql::{SqlResult, SqlSession};
use fdb::types::{DataType, StatementKind, Value};
use fdb::udf::{
    CallOptions, FunctionSpec, Launcher, MAX_UDF_FILE, Principal, UdfCallable, UdfRuntimeActivity,
    WorkerKey, WorkerLauncher,
};
use fdb::{Database, DbConfig};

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
            "fdb_udf_n4_{name}_{}_{}",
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

fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

fn enabled_cfg(page_size: usize) -> DbConfig {
    let mut cfg = DbConfig {
        page_size,
        ..DbConfig::default()
    };
    cfg.udf.enabled = true;
    cfg.udf.launcher = Some(real_launcher());
    cfg
}

#[test]
fn n4_rust_and_sql_parity_all_types_reopen_and_hidden_system_table() {
    let dir = TestDir::new("parity");
    let rust_hex = to_hex(&fixtures().rust);
    let c_hex = to_hex(&fixtures().c);

    {
        let db = Arc::new(Database::open(dir.path(), enabled_cfg(8192)).unwrap());
        let mut sql = SqlSession::new(Arc::clone(&db));

        // Turn on CDC for all tables to verify function DDL emits ZERO public CDC rows.
        sql.execute("ALTER DATABASE SET CDC CAPTURE ALL TABLES")
            .unwrap();

        // 1. Create via SQL with default export + IMMUTABLE.
        sql.execute(&format!(
            "CREATE FUNCTION gross(net BIGINT, pct BIGINT) RETURNS BIGINT \
             LANGUAGE native IMMUTABLE AS '{rust_hex}'"
        ))
        .unwrap();

        // 2. Create via SQL with explicit export, volatile (no IMMUTABLE), and mixed 8-entry types.
        sql.execute(&format!(
            "CREATE FUNCTION my_mixed(n INT, s TEXT, x REAL, b BYTES, t TIMESTAMP, k BOOL) \
             RETURNS BIGINT LANGUAGE native AS '{rust_hex}', 'mixed'"
        ))
        .unwrap();

        // 3. Create 0-arg function via SQL.
        sql.execute(&format!(
            "CREATE FUNCTION calls() RETURNS BIGINT LANGUAGE native AS '{c_hex}'"
        ))
        .unwrap();

        // 4. Create via Rust API with memory/timeout overrides and UINT64 + DOUBLE coverage.
        let mut spec = FunctionSpec::new(
            "Scale_Fn",
            vec![DataType::Float64, DataType::Float64],
            DataType::Float64,
        );
        spec.export = Some("scale".into());
        spec.immutable = true;
        spec.memory = Some(8 << 20);
        spec.timeout = Some(Duration::from_millis(250));
        db.create_function(&spec, &fixtures().rust).unwrap();

        // Validation only: NO pool threads constructed!
        assert!(!db.udf_runtime().has_pool_threads());
        assert_eq!(db.udf_runtime().runtime_activity().pool_creations, 0);
        assert_eq!(db.udf_runtime().runtime_activity().threads_started, 0);
        assert_eq!(db.memory_manager().used_bytes(), 0);

        // Hidden system table must NOT appear in SHOW TABLES or table_exists or public CDC.
        assert!(!db.table_exists(fdb::udf::FUNCTIONS_TABLE_NAME));
        let SqlResult::Query { rows: tables, .. } = sql.execute("SHOW TABLES").unwrap() else {
            panic!("expected SHOW TABLES query");
        };
        assert!(
            tables.is_empty(),
            "system table leaked into SHOW TABLES: {tables:?}"
        );
        assert_eq!(db.stats().cdc.total_bytes_appended, 0);

        // SHOW FUNCTIONS returns metadata only, sorted by normalized name, no ELF bytes.
        let SqlResult::Query { columns, rows } = sql.execute("SHOW FUNCTIONS").unwrap() else {
            panic!("expected SHOW FUNCTIONS query");
        };
        assert_eq!(columns.len(), 8);
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0], Value::VarChar("calls".into()));
        assert_eq!(rows[1][0], Value::VarChar("gross".into()));
        assert_eq!(rows[1][3], Value::VarChar("gross".into()));
        assert_eq!(rows[1][4], Value::Bool(true));
        assert_eq!(rows[2][0], Value::VarChar("my_mixed".into()));
        assert_eq!(rows[2][3], Value::VarChar("mixed".into()));
        assert_eq!(rows[2][4], Value::Bool(false));
        assert_eq!(rows[3][0], Value::VarChar("scale_fn".into()));
        assert_eq!(rows[3][5], Value::Int64(8 << 20));
        assert_eq!(rows[3][6], Value::Int64(250));
        // Confirm no ELF magic bytes appear in any SHOW FUNCTIONS cell.
        for row in &rows {
            for val in row {
                let s = format!("{val:?}");
                assert!(!s.contains("7f454c46"));
                assert!(!s.contains("ELF"));
            }
        }

        // EXPLAIN CREATE FUNCTION must NOT print file bytes!
        let SqlResult::Query {
            rows: plan_rows, ..
        } = sql
            .execute(&format!(
                "EXPLAIN CREATE FUNCTION explain_only(x BIGINT) RETURNS BIGINT \
                 LANGUAGE native AS '{rust_hex}', 'gross'"
            ))
            .unwrap()
        else {
            panic!("expected EXPLAIN query");
        };
        let plan_text: String = plan_rows
            .iter()
            .map(|r| format!("{r:?}"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(plan_text.contains("CreateFunction"));
        assert!(!plan_text.contains("7f454c46"));
        assert!(!plan_text.contains(&rust_hex[..32]));
    }

    // Reopen WITHOUT a valid worker executable (and enabled = true): metadata must load with
    // zero worker discovery, zero pool creation, zero memory reservations!
    {
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(Arc::new(Launcher {
            executable: Some(PathBuf::from("/no/such/fdb-udf-worker")),
        }));
        let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
        let list = db.list_functions();
        assert_eq!(list.len(), 4);
        assert_eq!(list[0].name, "calls");
        assert_eq!(list[1].name, "gross");
        assert_eq!(list[1].id, FunctionId(1));
        assert_eq!(list[3].name, "scale_fn");
        assert_eq!(list[3].id, FunctionId(4));
        assert_eq!(
            db.udf_runtime().runtime_activity(),
            UdfRuntimeActivity::default()
        );
        assert!(!db.udf_runtime().has_pool_threads());
    }

    // Reopen DISABLED: metadata inspection and DROP FUNCTION still work with zero runtime activity,
    // while CREATE FUNCTION fails with UdfUnavailable(Disabled) before launch!
    {
        let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
        let mut sql = SqlSession::new(Arc::clone(&db));
        assert_eq!(db.list_functions().len(), 4);
        let SqlResult::Query { rows, .. } = sql.execute("SHOW FUNCTIONS").unwrap() else {
            panic!();
        };
        assert_eq!(rows.len(), 4);

        // CREATE FUNCTION fails with Disabled both via Rust and SQL.
        assert!(matches!(
            db.create_function(
                &FunctionSpec::new("new_fn", vec![DataType::Int64], DataType::Int64),
                &fixtures().rust
            ),
            Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled
            })
        ));
        assert!(matches!(
            sql.execute(&format!(
                "CREATE FUNCTION new_fn(a BIGINT, b BIGINT) RETURNS BIGINT \
                 LANGUAGE native AS '{rust_hex}', 'gross'"
            )),
            Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled
            })
        ));

        // DROP FUNCTION works while disabled!
        sql.execute("DROP FUNCTION calls").unwrap();
        sql.execute("DROP FUNCTION IF EXISTS calls").unwrap();
        assert!(sql.execute("DROP FUNCTION calls").is_err());
        assert_eq!(db.list_functions().len(), 3);
        assert_eq!(
            db.udf_runtime().runtime_activity(),
            UdfRuntimeActivity::default()
        );
    }

    // Reopen enabled and recreate dropped name -> strictly monotonic ID (5, NOT 3!).
    {
        let db = Arc::new(Database::open(dir.path(), enabled_cfg(8192)).unwrap());
        let mut sql = SqlSession::new(Arc::clone(&db));
        sql.execute(&format!(
            "CREATE FUNCTION calls() RETURNS BIGINT LANGUAGE native AS '{c_hex}'"
        ))
        .unwrap();
        let calls_info = db
            .list_functions()
            .into_iter()
            .find(|f| f.name == "calls")
            .unwrap();
        assert_eq!(calls_info.id, FunctionId(5));
    }
}

#[test]
fn n4_four_mib_overflow_on_smallest_page_size_and_one_byte_over_rejected() {
    let dir = TestDir::new("4mib_8k");
    let db = Arc::new(Database::open(dir.path(), enabled_cfg(8192)).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));

    // Exact 4 MiB valid ELF (padded with trailing zeroes, accepted by ELF loader).
    let mut exact_4m = fixtures().rust.clone();
    exact_4m.resize(MAX_UDF_FILE, 0);

    // 1. Rust API: exact 4 MiB succeeds on 8 KiB pages.
    let mut spec = FunctionSpec::new(
        "big_rust",
        vec![DataType::Int64, DataType::Int64],
        DataType::Int64,
    );
    spec.export = Some("gross".into());
    db.create_function(&spec, &exact_4m).unwrap();

    // 2. Rust API: 4 MiB + 1 byte rejected BEFORE launching validator.
    let mut over_4m = exact_4m.clone();
    over_4m.push(0);
    let launches_before = db.udf_runtime().runtime_activity().launcher_calls;
    assert!(matches!(
        db.create_function(
            &FunctionSpec::new("too_big_rust", vec![DataType::Int64], DataType::Int64),
            &over_4m
        ),
        Err(Error::InvalidFunction {
            reason: InvalidFunctionReason::InvalidFile,
            ..
        })
    ));
    assert_eq!(
        db.udf_runtime().runtime_activity().launcher_calls,
        launches_before
    );

    // 3. SQL API: exact 4 MiB hex (8 MiB SQL string!) succeeds on 8 KiB pages.
    let hex_4m = to_hex(&exact_4m);
    sql.execute(&format!(
        "CREATE FUNCTION big_sql(a BIGINT, b BIGINT) RETURNS BIGINT \
         LANGUAGE native IMMUTABLE AS '{hex_4m}', 'gross'"
    ))
    .unwrap();

    // 4. SQL API: 4 MiB + 1 byte hex rejected BEFORE launching validator.
    let launches_before = db.udf_runtime().runtime_activity().launcher_calls;
    let err = sql.execute(&format!(
        "CREATE FUNCTION too_big_sql(a BIGINT, b BIGINT) RETURNS BIGINT \
         LANGUAGE native AS '{hex_4m}00', 'gross'"
    ));
    assert!(matches!(
        err,
        Err(Error::InvalidFunction {
            reason: InvalidFunctionReason::InvalidFile,
            ..
        })
    ));
    assert_eq!(
        db.udf_runtime().runtime_activity().launcher_calls,
        launches_before
    );
    drop(sql);
    drop(db);

    // Reopen and verify both 4 MiB definitions persisted intact across 515+ overflow pages.
    let db = Database::open(dir.path(), enabled_cfg(8192)).unwrap();
    let fns = db.list_functions();
    assert_eq!(fns.len(), 2);
    assert_eq!(fns[0].code_bytes, MAX_UDF_FILE);
    assert_eq!(fns[1].code_bytes, MAX_UDF_FILE);
}

#[test]
fn n4_sql_subset_rejections_allowlists_users_and_explicit_txn() {
    let dir = TestDir::new("sql_rules");
    let db = Arc::new(Database::open(dir.path(), enabled_cfg(8192)).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    let rust_hex = to_hex(&fixtures().rust);

    // Create one valid function to test overloading / replacement rejections.
    sql.execute(&format!(
        "CREATE FUNCTION gross(a BIGINT, b BIGINT) RETURNS BIGINT \
         LANGUAGE native IMMUTABLE AS '{rust_hex}'"
    ))
    .unwrap();

    // Reject overloading (same name, different signature) & replacement.
    assert!(
        sql.execute(&format!(
            "CREATE FUNCTION gross(a INT) RETURNS INT LANGUAGE native AS '{rust_hex}', 'checked'"
        ))
        .is_err()
    );
    assert!(
        sql.execute(&format!(
            "CREATE OR REPLACE FUNCTION gross(a BIGINT, b BIGINT) RETURNS BIGINT \
             LANGUAGE native AS '{rust_hex}'"
        ))
        .is_err()
    );

    // Reject built-in names and aliases (scalar, aggregate, window, table, array, row).
    for builtin in [
        "lower",
        "CHAR_LENGTH",
        "substr",
        "pow",
        "ceiling",
        "log",
        "random",
        "count",
        "every",
        "min_by",
        "stddev",
        "row_number",
        "lag",
        "generate_series",
        "unnest",
        "array",
        "row",
    ] {
        let res = sql.execute(&format!(
            "CREATE FUNCTION {builtin}(a BIGINT, b BIGINT) RETURNS BIGINT \
             LANGUAGE native AS '{rust_hex}', 'gross'"
        ));
        assert!(res.is_err(), "built-in '{builtin}' must be rejected");
        let rust_res = db.create_function(
            &FunctionSpec::new(
                builtin,
                vec![DataType::Int64, DataType::Int64],
                DataType::Int64,
            ),
            &fixtures().rust,
        );
        assert!(
            rust_res.is_err(),
            "Rust built-in '{builtin}' must be rejected"
        );
    }

    // Reject extra options, unsupported languages, invalid signatures, bad hex, DROP options.
    for bad_sql in [
        format!(
            "CREATE TEMPORARY FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"
        ),
        format!("CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE sql AS '{rust_hex}'"),
        format!(
            "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native STABLE AS '{rust_hex}'"
        ),
        format!(
            "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native VOLATILE AS '{rust_hex}'"
        ),
        format!(
            "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native STRICT AS '{rust_hex}'"
        ),
        format!(
            "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native PARALLEL SAFE AS '{rust_hex}'"
        ),
        format!(
            "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native SECURITY DEFINER AS '{rust_hex}'"
        ),
        format!("CREATE FUNCTION f1(OUT a BIGINT) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"),
        format!(
            "CREATE FUNCTION f1(a BIGINT DEFAULT 1) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"
        ),
        format!("CREATE FUNCTION f1(a BIGINT[]) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"),
        format!("CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT[] LANGUAGE native AS '{rust_hex}'"),
        format!(
            "CREATE FUNCTION f1(a1 BIGINT, a2 BIGINT, a3 BIGINT, a4 BIGINT, a5 BIGINT, a6 BIGINT, a7 BIGINT, a8 BIGINT, a9 BIGINT) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"
        ),
        format!(
            "CREATE FUNCTION f1(a TEXT, b TEXT, c TEXT, d TEXT, e BOOL) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"
        ),
        "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native AS ''".to_string(),
        "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native AS 'abc'".to_string(),
        "CREATE FUNCTION f1(a BIGINT) RETURNS BIGINT LANGUAGE native AS 'zzzz'".to_string(),
        format!(
            "CREATE FUNCTION public.f1(a BIGINT) RETURNS BIGINT LANGUAGE native AS '{rust_hex}'"
        ),
        "DROP FUNCTION gross(BIGINT, BIGINT)".to_string(),
        "DROP FUNCTION gross CASCADE".to_string(),
        "DROP FUNCTION gross RESTRICT".to_string(),
        "SHOW FUNCTIONS LIKE 'g%'".to_string(),
    ] {
        assert!(sql.execute(&bad_sql).is_err(), "must reject: {bad_sql}");
    }

    // Explicit transaction rejection for CREATE FUNCTION and DROP FUNCTION.
    sql.execute("BEGIN").unwrap();
    assert!(
        sql.execute(&format!(
            "CREATE FUNCTION tx_fn(a BIGINT, b BIGINT) RETURNS BIGINT \
             LANGUAGE native AS '{rust_hex}', 'gross'"
        ))
        .is_err()
    );
    assert!(sql.execute("DROP FUNCTION gross").is_err());
    sql.execute("ROLLBACK").unwrap();

    // StatementKind allowlists: CREATE/DROP FUNCTION are Admin; SHOW FUNCTIONS is Show.
    sql.set_allowed(&[StatementKind::Query, StatementKind::Schema]);
    assert!(matches!(
        sql.execute(&format!(
            "CREATE FUNCTION denied_kind(a BIGINT, b BIGINT) RETURNS BIGINT \
             LANGUAGE native AS '{rust_hex}', 'gross'"
        )),
        Err(Error::StatementNotAllowed(StatementKind::Admin))
    ));
    assert!(matches!(
        sql.execute("DROP FUNCTION gross"),
        Err(Error::StatementNotAllowed(StatementKind::Admin))
    ));
    assert!(matches!(
        sql.execute("SHOW FUNCTIONS"),
        Err(Error::StatementNotAllowed(StatementKind::Show))
    ));
    sql.set_allowed(&[StatementKind::Show]);
    assert!(sql.execute("SHOW FUNCTIONS").is_ok());
    sql.set_allowed(&StatementKind::ALL);

    // Host-only administration: non-host user refused BEFORE lookup (even for nonexistent names).
    db.change_rights(&["CREATE USER alice"]).unwrap();
    let mut alice = SqlSession::new(Arc::clone(&db));
    alice.set_user(Some("alice")).unwrap();
    assert!(matches!(
        alice.execute(&format!(
            "CREATE FUNCTION u_fn(a BIGINT, b BIGINT) RETURNS BIGINT \
             LANGUAGE native AS '{rust_hex}', 'gross'"
        )),
        Err(Error::AccessDenied { .. })
    ));
    assert!(matches!(
        alice.execute("DROP FUNCTION nonexistent"),
        Err(Error::AccessDenied { .. })
    ));
    // Users may run SHOW FUNCTIONS, seeing only functions they hold EXECUTE on.
    assert!(matches!(
        alice.execute("SHOW FUNCTIONS"),
        Ok(SqlResult::Query { ref rows, .. }) if rows.is_empty()
    ));
    db.change_rights(&["GRANT EXECUTE ON FUNCTION gross TO alice"])
        .unwrap();
    match alice.execute("SHOW FUNCTIONS").unwrap() {
        SqlResult::Query { rows, .. } => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0], Value::VarChar("gross".into()));
        }
        other => panic!("expected SHOW FUNCTIONS rows, got {other:?}"),
    }
    db.change_rights(&["REVOKE EXECUTE ON FUNCTION gross FROM alice"])
        .unwrap();
    assert!(matches!(
        alice.execute("SHOW FUNCTIONS"),
        Ok(SqlResult::Query { ref rows, .. }) if rows.is_empty()
    ));
}

#[test]
fn n4_first_create_last_drop_teardown_reopen_empty_and_concurrent_ddl() {
    let dir = TestDir::new("lifecycle_ddl");
    let db = Arc::new(Database::open(dir.path(), enabled_cfg(8192)).unwrap());

    // 1. Failed first creation rolls back and leaves zero pool threads or memory charges.
    let bad = FunctionSpec::new("bad_first", vec![DataType::Int64], DataType::Int64);
    assert!(matches!(
        db.create_function(&bad, b"not an ELF file"),
        Err(Error::InvalidFunction {
            reason: InvalidFunctionReason::InvalidFile,
            ..
        })
    ));
    assert!(!db.udf_runtime().has_pool_threads());
    assert_eq!(db.memory_manager().used_bytes(), 0);
    assert!(db.list_functions().is_empty());

    // 2. Concurrent creates of the SAME name: exactly one succeeds, zero corruption.
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut spec = FunctionSpec::new(
                "raced_same",
                vec![DataType::Int64, DataType::Int64],
                DataType::Int64,
            );
            spec.export = Some("gross".into());
            barrier.wait();
            db.create_function(&spec, &fixtures().rust)
        }));
    }
    let ok_count = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(Result::is_ok)
        .count();
    assert_eq!(ok_count, 1);
    assert_eq!(db.list_functions().len(), 1);

    // 3. Concurrent creates of DISTINCT names: all succeed with distinct monotonic IDs.
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for i in 0..4 {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let mut spec = FunctionSpec::new(
                format!("distinct_{i}"),
                vec![DataType::Int64, DataType::Int64],
                DataType::Int64,
            );
            spec.export = Some("gross".into());
            barrier.wait();
            db.create_function(&spec, &fixtures().rust).unwrap();
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let fns = db.list_functions();
    assert_eq!(fns.len(), 5);
    let mut ids: Vec<u64> = fns.iter().map(|f| f.id.0).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 3, 4, 5]);

    // 4. Drop down to 1 function, actually run a worker on it so pool threads start,
    //    then drop the LAST function -> pool threads & workers MUST be torn down before return!
    for i in 0..4 {
        db.drop_function(&format!("distinct_{i}")).unwrap();
    }
    let last_info = db.list_functions().pop().unwrap();
    assert_eq!(last_info.name, "raced_same");

    // Invoke the live function directly via UdfRuntime to spin up the worker pool.
    let def = Arc::new(fdb::udf::UdfDefinition {
        id: last_info.id,
        name: last_info.name.clone().into(),
        export: last_info.export.clone().into(),
        signature: fdb::exec::udf::Signature::new(&last_info.parameters, last_info.return_type)
            .unwrap(),
        immutable: last_info.immutable,
        memory: last_info.memory,
        timeout: last_info.timeout,
        code: Arc::from(fixtures().rust.as_slice()),
    });
    let key = WorkerKey {
        instance_id: 1,
        function_id: last_info.id,
        effective: Principal::Host,
        invoker: Principal::Host,
        rights_generation: 0,
    };
    let resolved =
        UdfCallable::new(Arc::clone(db.udf_runtime()), key, Arc::clone(&def)).into_resolved();
    let args = [
        ColumnarValue::Array(Arc::new(Int64Array::from(vec![100]))),
        ColumnarValue::Scalar(Value::Int64(20)),
    ];
    let out = db
        .udf_runtime()
        .call(
            key,
            &def,
            UdfBatch {
                rows: 1,
                function: &resolved,
                arguments: &args,
                active: ActiveRows::All,
            },
            CallOptions::default(),
        )
        .unwrap();
    assert_eq!(
        out.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        120
    );
    assert!(db.udf_runtime().has_pool_threads());
    assert_eq!(db.udf_runtime().idle_worker_count(), 1);
    assert!(db.memory_manager().used_bytes() > 0);

    // Drop the LAST function!
    db.drop_function("raced_same").unwrap();
    assert!(db.list_functions().is_empty());
    assert!(!db.udf_runtime().has_pool_threads());
    assert_eq!(db.udf_runtime().idle_worker_count(), 0);
    assert_eq!(db.memory_manager().used_bytes(), 0);

    // Stale handle for dropped FunctionId MUST NOT restart the pool!
    let stale_res = db.udf_runtime().call(
        key,
        &def,
        UdfBatch {
            rows: 1,
            function: &resolved,
            arguments: &args,
            active: ActiveRows::All,
        },
        CallOptions::default(),
    );
    assert!(matches!(stale_res, Err(Error::StatementInvalidated(_))));
    assert!(!db.udf_runtime().has_pool_threads());
    drop(db);

    // 5. Reopen with ONLY the NextId row in TableId::FUNCTIONS -> 0 live definitions, zero UDF
    //    runtime activity, and recreating gets strictly monotonic ID 6!
    let db = Database::open(dir.path(), enabled_cfg(8192)).unwrap();
    assert!(db.list_functions().is_empty());
    assert_eq!(
        db.udf_runtime().runtime_activity(),
        UdfRuntimeActivity::default()
    );
    assert!(!db.udf_runtime().has_pool_threads());

    let mut recreated = FunctionSpec::new(
        "raced_same",
        vec![DataType::Int64, DataType::Int64],
        DataType::Int64,
    );
    recreated.export = Some("gross".into());
    db.create_function(&recreated, &fixtures().rust).unwrap();
    assert_eq!(db.list_functions()[0].id, FunctionId(6));

    // 6. Race active worker lease with last drop + checkpoint + pax-inspect verify.
    let db = Arc::new(db);
    let info6 = db.list_functions().pop().unwrap();
    let def6 = Arc::new(fdb::udf::UdfDefinition {
        id: info6.id,
        name: info6.name.clone().into(),
        export: info6.export.clone().into(),
        signature: fdb::exec::udf::Signature::new(&info6.parameters, info6.return_type).unwrap(),
        immutable: info6.immutable,
        memory: info6.memory,
        timeout: info6.timeout,
        code: Arc::from(fixtures().rust.as_slice()),
    });
    let key6 = WorkerKey {
        instance_id: 2,
        function_id: info6.id,
        effective: Principal::Host,
        invoker: Principal::Host,
        rights_generation: 0,
    };
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let db_caller = Arc::clone(&db);
    let def_caller = Arc::clone(&def6);
    let done_caller = Arc::clone(&done);
    let caller_thread = std::thread::spawn(move || {
        let resolved = UdfCallable::new(
            Arc::clone(db_caller.udf_runtime()),
            key6,
            Arc::clone(&def_caller),
        )
        .into_resolved();
        let args = [
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![100]))),
            ColumnarValue::Scalar(Value::Int64(20)),
        ];
        while !done_caller.load(Ordering::Relaxed) {
            match db_caller.udf_runtime().call(
                key6,
                &def_caller,
                UdfBatch {
                    rows: 1,
                    function: &resolved,
                    arguments: &args,
                    active: ActiveRows::All,
                },
                CallOptions::default(),
            ) {
                Ok(_) => {}
                Err(Error::StatementInvalidated(_)) => break,
                Err(other) => panic!("unexpected error during drop race: {other:?}"),
            }
        }
    });
    std::thread::sleep(Duration::from_millis(20));
    db.drop_function("raced_same").unwrap();
    done.store(true, Ordering::Relaxed);
    caller_thread.join().unwrap();
    assert!(!db.udf_runtime().has_pool_threads());
    assert_eq!(db.memory_manager().used_bytes(), 0);

    // Recreate + checkpoint + verify with pax-inspect that metadata is printed without ELF bytes.
    db.create_function(&recreated, &fixtures().rust).unwrap();
    db.checkpoint().unwrap();
    drop(db);

    let inspect_bin = worker_binary().with_file_name("pax-inspect");
    if inspect_bin.is_file() {
        let verify_out = Command::new(&inspect_bin)
            .arg(dir.path())
            .arg("verify")
            .output()
            .unwrap();
        assert!(
            verify_out.status.success(),
            "pax-inspect verify failed: {}",
            String::from_utf8_lossy(&verify_out.stderr)
        );
        let verify_stdout = String::from_utf8_lossy(&verify_out.stdout);
        assert!(verify_stdout.contains("Verification PASSED."));
        assert!(verify_stdout.contains("no orphans"));

        let summary_out = Command::new(&inspect_bin)
            .arg(dir.path())
            .arg("summary")
            .output()
            .unwrap();
        assert!(
            summary_out.status.success(),
            "pax-inspect summary failed: {}",
            String::from_utf8_lossy(&summary_out.stderr)
        );
        let summary_stdout = String::from_utf8_lossy(&summary_out.stdout);
        assert!(
            summary_stdout.contains("raced_same"),
            "stdout: {summary_stdout}"
        );
        assert!(!summary_stdout.contains("7f454c46"));
    }
}

fn host_db(dir: &TestDir) -> Arc<Database> {
    let mut cfg = enabled_cfg(8192);
    cfg.udf.workers = 1;
    let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
    register_positive(&db);
    db
}

fn register_positive(db: &Database) {
    let mut spec = FunctionSpec::new("positive", vec![DataType::Int64], DataType::Int64);
    spec.immutable = true;
    db.create_function(&spec, &fixtures().c).unwrap();
}

fn query(sql: &mut SqlSession, statement: &str) -> Vec<Vec<Value>> {
    match sql
        .execute(statement)
        .unwrap_or_else(|e| panic!("{statement}: {e}"))
    {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn native_sql_is_strict_fallible_and_never_runs_during_planning() {
    let dir = TestDir::new("binding");
    let db = host_db(&dir);
    let mut sql = SqlSession::new(db.clone());
    let mut vol_spec = FunctionSpec::new("vol_calls", vec![], DataType::Int64);
    vol_spec.export = Some("calls".into());
    db.create_function(&vol_spec, &fixtures().c).unwrap();
    let before = db.udf_runtime().stats();
    for invalid in [
        "SELECT positive()",
        "SELECT positive(1,2)",
        "SELECT positive(true)",
        "SELECT positive(DISTINCT 1)",
        "SELECT log(1,2,3)",
        "CREATE VIEW bad AS SELECT vol_calls() AS x",
        "CREATE MATERIALIZED VIEW bad AS SELECT vol_calls() AS x",
        "CREATE TABLE bad(x BIGINT DEFAULT positive(1))",
    ] {
        assert!(sql.prepare(invalid).is_err(), "{invalid}");
    }
    let failing = sql.prepare("SELECT positive(-1)").unwrap();
    let stmt = sql
        .prepare("SELECT positive($1), positive(CAST(4 AS INT)), positive(NULL)")
        .unwrap();
    assert!(failing.plan().explain().contains("positive"));
    query(&mut sql, "EXPLAIN SELECT positive(-1)");
    assert_eq!(db.udf_runtime().stats(), before);
    assert!(!db.udf_runtime().has_pool_threads());
    let SqlResult::Query { rows, .. } = sql.execute_prepared(&stmt, &[Value::Int32(2)]).unwrap()
    else {
        panic!()
    };
    assert_eq!(rows, [vec![Value::Int64(2), Value::Int64(4), Value::Null]]);
    assert_eq!(db.udf_runtime().stats().rows, 2);
    assert!(matches!(
        sql.execute_prepared(&failing, &[]),
        Err(Error::UdfFailed {
            reason: fdb::error::UdfFailure::Row(0),
            ..
        })
    ));
    assert_eq!(db.udf_runtime().stats().calls, 3);
    assert_eq!(
        query(
            &mut sql,
            "SELECT positive(sum(x)) FROM generate_series(1,5) AS g(x) HAVING positive(sum(x)) > 1"
        ),
        [vec![Value::Int64(15)]]
    );
    assert_eq!(
        query(
            &mut sql,
            "SELECT positive(positive(x)) FROM generate_series(0,2) AS g(x) ORDER BY x"
        ),
        [
            vec![Value::Null],
            vec![Value::Int64(1)],
            vec![Value::Int64(2)]
        ]
    );
    db.change_rights(&["CREATE USER alice"]).unwrap();
    let mut user = SqlSession::new(db.clone());
    user.set_user(Some("alice")).unwrap();
    assert!(user.execute_prepared(&stmt, &[Value::Int64(2)]).is_err());
    assert!(
        user.prepare("SELECT positive(1)")
            .unwrap_err()
            .to_string()
            .contains("unknown SQL function")
    );
}

#[test]
fn native_calls_obey_guards_and_preserve_original_error_rows() {
    let dir = TestDir::new("guards");
    let db = host_db(&dir);
    let mut sql = SqlSession::new(db.clone());
    for statement in [
        "SELECT CASE WHEN x>0 THEN positive(x) ELSE NULL END FROM generate_series(-3,3) AS g(x)",
        "SELECT x>0 AND positive(x)>0 FROM generate_series(-3,3) AS g(x)",
        "SELECT CASE WHEN x>0 THEN (SELECT positive(x)) END FROM generate_series(-3,3) AS g(x)",
        "SELECT x<=0 OR positive(x)>0 FROM generate_series(-3,3) AS g(x)",
        "SELECT coalesce(CASE WHEN x<=0 THEN 1 END,positive(x)) FROM generate_series(-3,3) AS g(x)",
    ] {
        let before = db.udf_runtime().stats();
        assert_eq!(query(&mut sql, statement).len(), 7);
        let after = db.udf_runtime().stats();
        assert_eq!(after.rows - before.rows, 3, "{statement}");
        assert_eq!(after.calls - before.calls, 1, "{statement}");
    }
    let error = sql
        .execute(
            "SELECT CASE WHEN x%2=0 THEN positive(CASE WHEN x=6 THEN -1 ELSE x END) END
         FROM generate_series(1,8) AS g(x)",
        )
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::UdfFailed {
                reason: fdb::error::UdfFailure::Row(5),
                ..
            }
        ),
        "{error}"
    );
    sql.execute("CREATE TABLE nums (x BIGINT)").unwrap();
    sql.execute("INSERT INTO nums VALUES (-1),(1),(2)").unwrap();
    let stmt = sql
        .prepare("SELECT x FROM nums WHERE positive(x)>0 AND x>0 ORDER BY x")
        .unwrap();
    assert!(
        stmt.plan().explain().contains("Filter"),
        "{}",
        stmt.plan().explain()
    );
    let SqlResult::Query { rows, .. } = sql.execute_prepared(&stmt, &[]).unwrap() else {
        panic!()
    };
    assert_eq!(rows, [vec![Value::Int64(1)], vec![Value::Int64(2)]]);
    let stmt = sql
        .prepare("SELECT x FROM nums WHERE _row_id=positive(1)")
        .unwrap();
    assert!(!stmt.plan().explain().contains("PointGet"));
    assert!(matches!(
        sql.execute("UPDATE nums SET x=x WHERE positive(x)>0 AND x>0")
            .unwrap(),
        SqlResult::Mutation { rows_affected: 2 }
    ));
    assert_eq!(
        query(&mut sql, "SELECT positive(x) FROM nums WHERE _row_id=2"),
        [vec![Value::Int64(1)]]
    );
}

#[test]
fn native_dml_and_streams_stamp_even_pruned_calls() {
    let dir = TestDir::new("stamps");
    {
        let db = host_db(&dir);
        let mut sql = SqlSession::new(db.clone());
        sql.execute("CREATE TABLE t(x BIGINT)").unwrap();
        assert_eq!(
            query(
                &mut sql,
                "INSERT INTO t VALUES (positive(2)) RETURNING positive(x)"
            ),
            [vec![Value::Int64(2)]]
        );
        assert_eq!(
            query(
                &mut sql,
                "UPDATE t SET x=positive(x+1) WHERE positive(x)>1 RETURNING positive(x)"
            ),
            [vec![Value::Int64(3)]]
        );
        sql.execute("CREATE VIEW v AS SELECT x FROM t").unwrap();
        assert_eq!(
            query(
                &mut sql,
                "UPDATE v SET x=positive(x+1) WHERE positive(x)>1 RETURNING positive(x)"
            ),
            [vec![Value::Int64(4)]]
        );
        let plans = [
            "INSERT INTO t VALUES (positive(1))",
            "UPDATE t SET x=positive(1)",
            "DELETE FROM t RETURNING positive(x)",
            "SELECT coalesce(42,positive(1))",
            "SELECT positive(x) FROM t WHERE _row_id=1",
        ]
        .map(|s| sql.prepare(s).unwrap());
        {
            let mut stream = sql
                .execute_stream("SELECT positive(x) FROM generate_series(1,100000) AS g(x)")
                .unwrap();
            assert!(stream.next_batch().unwrap().is_ok());
            db.drop_function("positive").unwrap();
            assert!(!db.udf_runtime().has_pool_threads());
            register_positive(&db);
            assert!(matches!(
                stream.next_batch(),
                Some(Err(Error::StatementInvalidated(_)))
            ));
        }
        for stmt in &plans {
            assert!(
                matches!(
                    sql.execute_prepared(stmt, &[]),
                    Err(Error::StatementInvalidated(_))
                ),
                "{:?}",
                stmt.plan()
            );
        }
        assert!(!db.udf_runtime().has_pool_threads());
    }
    let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
    let sql = SqlSession::new(db.clone());
    assert!(matches!(
        sql.prepare("SELECT coalesce(42,positive(1))"),
        Err(Error::UdfUnavailable {
            reason: UdfUnavailableReason::Disabled
        })
    ));
    assert_eq!(
        db.udf_runtime().runtime_activity(),
        UdfRuntimeActivity::default()
    );
}

#[test]
fn native_sliced_batches_match_recorded_lanes_and_builtin_case() {
    check_sliced_batches(false);
}

#[test]
#[ignore = "M2 exhaustive matrix, run in release mode"]
fn native_all_lengths_types_and_selections() {
    check_sliced_batches(true);
}

fn check_sliced_batches(exhaustive: bool) {
    use DataType::*;
    use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
    use fdb::exec::{
        VecExpr,
        batch::values_to_arrow_array,
        udf::{UdfCall, recording::Recorder},
    };
    use fdb::sql::binder::RelationCatalog;
    let dir = TestDir::new("types");
    let db = host_db(&dir);
    let mut random = 0x5eed_cafe_u32;
    for (ty, export, mut samples) in [
        (
            Bool,
            "copy_bool",
            vec![Value::Bool(true), Value::Bool(false)],
        ),
        (
            Int32,
            "copy_i32",
            vec![Value::Int32(i32::MAX), Value::Int32(i32::MIN)],
        ),
        (
            Int64,
            "bits",
            vec![Value::Int64(i64::MAX), Value::Int64(i64::MIN)],
        ),
        (
            UInt64,
            "bits",
            vec![Value::UInt64(u64::MAX), Value::UInt64(0)],
        ),
        (
            Timestamp,
            "bits",
            vec![Value::Timestamp(i64::MIN), Value::Timestamp(i64::MAX)],
        ),
        (
            Float32,
            "copy_f32",
            vec![
                Value::Float32(-0.),
                Value::Float32(f32::from_bits(0x7fc01234)),
                Value::Float32(f32::MAX),
            ],
        ),
        (
            Float64,
            "bits",
            vec![
                Value::Float64(-0.),
                Value::Float64(f64::from_bits(0x7ff8000000001234)),
                Value::Float64(f64::MIN),
            ],
        ),
        (
            VarChar,
            "echo",
            vec![
                Value::VarChar(String::new()),
                Value::VarChar("Καλημέρα 🌳 猫".into()),
            ],
        ),
        (
            VarBytes,
            "echo",
            vec![
                Value::VarBytes(vec![]),
                Value::VarBytes((0..=255).collect()),
            ],
        ),
    ] {
        let mut spec = FunctionSpec::new("identity_fn", vec![ty], ty);
        spec.export = Some(export.into());
        let file = if export.starts_with("copy_") {
            &fixtures().rust
        } else {
            &fixtures().c
        };
        db.create_function(&spec, file).unwrap();
        let mut sql = SqlSession::new(db.clone());
        let stmt = sql.prepare("SELECT identity_fn($1)").unwrap();
        for arg in [samples[0].clone(), Value::Null] {
            let SqlResult::Query { columns, rows } = sql
                .execute_prepared(&stmt, std::slice::from_ref(&arg))
                .unwrap()
            else {
                panic!()
            };
            assert_eq!(columns[0].data_type, ty);
            assert!(columns[0].nullable);
            assert_eq!(rows, [vec![arg]]);
        }
        let native = db.lookup_udf("identity_fn").unwrap().unwrap();
        let recorder = Arc::new(Recorder::default());
        let mut recording = native.clone();
        recording.implementation = recorder.clone();
        let col = VecExpr::Column {
            index: 0,
            name: "x".into(),
            data_type: ty,
        };
        let call = |func| VecExpr::Udf {
            func: UdfCall(Arc::new(func)),
            args: vec![col.clone()],
        };
        let branch = |expr| {
            VecExpr::Case {
                operand: None,
                when_then: vec![(
                    VecExpr::Column {
                        index: 1,
                        name: "keep".into(),
                        data_type: Bool,
                    },
                    expr,
                )],
                else_expr: None,
            }
            .compile()
        };
        let worker = branch(call(native));
        let record = branch(call(recording));
        let reference = branch(col);
        let dense = values_to_arrow_array(
            &(0..4100)
                .map(|i| samples[i % samples.len()].clone())
                .collect::<Vec<_>>(),
            ty,
        )
        .unwrap();
        samples.extend([Value::Null, Value::Null, samples[0].clone()]);
        let values = (0..4100)
            .map(|i| samples[i % samples.len()].clone())
            .collect::<Vec<_>>();
        let nullable = values_to_arrow_array(&values, ty).unwrap();
        let mut sizes = vec![0, 1, 2, 511, 512, 513, 2048, 2049, 4096];
        if exhaustive || ty == Int64 {
            sizes = (0..=4096).collect();
        }
        for n in sizes {
            for mode in 0..5 {
                if !exhaustive
                    && ty == Int64
                    && ![0, 1, 2, 511, 512, 513, 2048, 2049, 4096].contains(&n)
                    && n % 5 != mode
                {
                    continue;
                }
                let array = if mode == 0 { &dense } else { &nullable };
                let keep = BooleanArray::from(
                    (0..n + 4)
                        .map(|i| match mode {
                            0 => true,
                            1 => false,
                            2 => i % 2 == 0,
                            3 => i % 97 == 0,
                            _ => {
                                random = random.wrapping_mul(1664525).wrapping_add(1013904223);
                                random >> 31 != 0
                            }
                        })
                        .collect::<Vec<_>>(),
                );
                let batch = RecordBatch::try_from_iter([
                    ("x", array.slice(0, n + 4)),
                    ("keep", Arc::new(keep.clone()) as ArrayRef),
                ])
                .unwrap()
                .slice(3, n);
                let expected = reference.eval_array(&batch, &[], ty).unwrap();
                for (expr, canonical) in [(&record, false), (&worker, true)] {
                    let actual = expr.eval_array(&batch, &[], ty).unwrap();
                    // NU-12 canonicalizes worker NaNs. All other bits, including the sign of zero, survive.
                    let same = match ty {
                        Float32 => {
                            let bits = |a: &ArrayRef, normalize: bool| {
                                a.as_any()
                                    .downcast_ref::<arrow_array::Float32Array>()
                                    .unwrap()
                                    .iter()
                                    .map(|x| {
                                        x.map(|v| {
                                            if normalize && v.is_nan() {
                                                f32::NAN.to_bits()
                                            } else {
                                                v.to_bits()
                                            }
                                        })
                                    })
                                    .collect::<Vec<_>>()
                            };
                            bits(&actual, false) == bits(&expected, canonical)
                        }
                        Float64 => {
                            let bits = |a: &ArrayRef, normalize: bool| {
                                a.as_any()
                                    .downcast_ref::<arrow_array::Float64Array>()
                                    .unwrap()
                                    .iter()
                                    .map(|x| {
                                        x.map(|v| {
                                            if normalize && v.is_nan() {
                                                f64::NAN.to_bits()
                                            } else {
                                                v.to_bits()
                                            }
                                        })
                                    })
                                    .collect::<Vec<_>>()
                            };
                            bits(&actual, false) == bits(&expected, canonical)
                        }
                        _ => actual.to_data() == expected.to_data(),
                    };
                    assert!(same, "{ty:?} {n} {mode}");
                }
                let calls = std::mem::take(&mut *recorder.calls.lock().unwrap());
                let indices = (0..n)
                    .filter(|i| keep.value(i + 3) && array.is_valid(i + 3))
                    .collect::<Vec<_>>();
                assert_eq!(calls.len(), usize::from(!indices.is_empty()));
                assert!(calls.iter().flatten().map(|(i, _)| *i).eq(indices));
                let source = ColumnarValue::Array(array.clone());
                for (i, args) in calls.iter().flatten() {
                    let value = source.value_at(i + 3).unwrap();
                    match (&args[0], &value) {
                        (Value::Float32(a), Value::Float32(b)) => {
                            assert_eq!(a.to_bits(), b.to_bits())
                        }
                        (Value::Float64(a), Value::Float64(b)) => {
                            assert_eq!(a.to_bits(), b.to_bits())
                        }
                        _ => assert_eq!(args, [value].as_slice()),
                    }
                }
            }
        }
        db.drop_function("identity_fn").unwrap();
    }
}

#[test]
fn native_volatile_sites_are_distinct_and_not_probed_for_output_size() {
    let dir = TestDir::new("volatile");
    let db = host_db(&dir);
    db.create_function(
        &FunctionSpec::new("calls", vec![], DataType::Int64),
        &fixtures().c,
    )
    .unwrap();
    let mut sql = SqlSession::new(db.clone());
    let rows = query(
        &mut sql,
        "SELECT calls(),calls(),concat('a','b') FROM generate_series(1,3)",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Int64(2),
                Value::VarChar("ab".into())
            ];
            3
        ]
    );
    assert_eq!(db.udf_runtime().stats().rows, 6);
    let rows = query(
        &mut sql,
        "SELECT sum(calls()),sum(calls()) FROM generate_series(1,3)",
    );
    assert_eq!(rows, [vec![Value::Int64(9), Value::Int64(12)]]);
}

#[test]
fn native_nested_queries_share_one_worker_and_release_it_on_stream_drop() {
    let dir = TestDir::new("threads");
    let db = host_db(&dir);
    db.create_function(
        &FunctionSpec::new("gross", vec![DataType::Int64; 2], DataType::Int64),
        &fixtures().rust,
    )
    .unwrap();
    let start = Barrier::new(4);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut sql = SqlSession::new(db.clone());
                start.wait();
                let mut stream = sql
                    .execute_stream(
                        "SELECT positive(gross(x,100)) FROM generate_series(1,100000) AS g(x)",
                    )
                    .unwrap();
                assert!(stream.next_batch().unwrap().is_ok());
                drop(stream);
                assert_eq!(
                    query(
                        &mut sql,
                        "SELECT sum(positive(gross(x,100))) FROM generate_series(1,4096) AS g(x)"
                    ),
                    [vec![Value::Int64(4096 * 4097)]]
                );
            });
        }
    });
    assert_eq!(db.udf_runtime().idle_worker_count(), 1);
}

#[test]
fn native_correlated_volatile_calls_keep_duplicate_outer_rows() {
    let dir = TestDir::new("correlated");
    let db = host_db(&dir);
    let mut spec = FunctionSpec::new("noisy", vec![DataType::Int64], DataType::Int64);
    spec.export = Some("bits".into());
    db.create_function(&spec, &fixtures().c).unwrap();
    let mut sql = SqlSession::new(db.clone());
    assert_eq!(
        query(
            &mut sql,
            "SELECT (SELECT noisy(v.x)) FROM (VALUES (1),(1)) AS v(x)"
        ),
        [vec![Value::Int64(1)], vec![Value::Int64(1)]]
    );
    assert_eq!(db.udf_runtime().stats().rows, 2);
    assert_eq!(
        query(
            &mut sql,
            "SELECT (SELECT noisy(v.x) WHERE v.x>0) FROM (VALUES (1),(1)) AS v(x)"
        ),
        [vec![Value::Int64(1)], vec![Value::Int64(1)]]
    );
    assert_eq!(db.udf_runtime().stats().rows, 4);
}

#[test]
fn native_merge_upsert_and_closed_predicate_contexts() {
    let dir = TestDir::new("merge");
    let db = host_db(&dir);
    let mut sql = SqlSession::new(db.clone());
    sql.execute_batch(
        "CREATE TABLE t(id BIGINT PRIMARY KEY,x BIGINT);
        CREATE VIEW v AS SELECT id,x FROM t;
        INSERT INTO t VALUES (1,1)",
    )
    .unwrap();
    db.change_rights(&["CREATE USER app"]).unwrap();
    assert!(
        db.change_rights(&["GRANT SELECT ON t TO app WHERE positive(x)>0"])
            .is_err()
    );
    assert!(
        sql.execute(
            "CREATE TRIGGER ins INSTEAD OF INSERT ON v FOR EACH ROW
         BEGIN INSERT INTO t VALUES (NEW.id,positive(NEW.x)); END"
        )
        .is_err()
    );
    let sub = fdb::CdcTableSubscription {
        table_id: db.table_id("t").unwrap(),
        predicate: Some("positive(x)>0".into()),
    };
    assert!(
        db.create_cdc_slot_with_snapshot("closed", fdb::CdcSubscription::Tables(vec![sub]))
            .is_err()
    );
    assert!(!db.udf_runtime().has_pool_threads());
    sql.execute("INSERT INTO t VALUES (1,2) ON CONFLICT (id) DO UPDATE SET x=positive(excluded.x)")
        .unwrap();
    sql.execute(
        "MERGE INTO t USING (VALUES (1,3),(2,4)) s(id,x) ON t.id=s.id
        WHEN MATCHED AND positive(s.x)>0 THEN UPDATE SET x=positive(s.x+t.x)
        WHEN NOT MATCHED THEN INSERT (id,x) VALUES (s.id,positive(s.x))",
    )
    .unwrap();
    assert_eq!(
        query(&mut sql, "SELECT x FROM t ORDER BY id"),
        [vec![Value::Int64(5)], vec![Value::Int64(4)]]
    );
}

#[test]
fn native_nullable_logic_and_aggregate_filters_keep_active_lanes() {
    let dir = TestDir::new("nullable");
    let db = host_db(&dir);
    let mut sql = SqlSession::new(db.clone());
    let text = "SELECT b AND positive(x)>1, b OR positive(x)>1
                FROM (VALUES (NULL,1),(NULL,2),(true,3),(false,4)) v(b,x) ORDER BY x";
    for stmt in [
        sql.prepare(text).unwrap(),
        sql.prepare_unoptimized(text).unwrap(),
    ] {
        let before = db.udf_runtime().stats().rows;
        let SqlResult::Query { rows, .. } = sql.execute_prepared(&stmt, &[]).unwrap() else {
            panic!()
        };
        assert_eq!(
            rows,
            [
                vec![Value::Bool(false), Value::Null],
                vec![Value::Null, Value::Bool(true)],
                vec![Value::Bool(true), Value::Bool(true)],
                vec![Value::Bool(false), Value::Bool(true)]
            ]
        );
        assert_eq!(db.udf_runtime().stats().rows - before, 6);
    }
    for distinct in ["", "DISTINCT"] {
        let sql_text = format!(
            "SELECT sum({distinct} positive(x)) FILTER (WHERE x%2=0) FROM (VALUES (1),(2),(3),(-4)) v(x)"
        );
        let error = sql.execute(&sql_text).unwrap_err();
        assert!(
            matches!(
                error,
                Error::UdfFailed {
                    reason: fdb::error::UdfFailure::Row(3),
                    ..
                }
            ),
            "{error}"
        );
    }
}

/// ST-12: filters are tried on sampled rows while a statement is planned, but never those that call
/// a native function.
#[test]
fn planning_a_filter_calls_no_native_function() {
    let dir = TestDir::new("planning");
    let db = Arc::new(Database::open(dir.path(), enabled_cfg(8192)).unwrap());
    let mut sql = SqlSession::new(Arc::clone(&db));
    let mut spec = FunctionSpec::new(
        "gross",
        vec![DataType::Int64, DataType::Int64],
        DataType::Int64,
    );
    spec.export = Some("gross".into());
    db.create_function(&spec, &fixtures().rust).unwrap();
    sql.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL);
         CREATE TABLE u (id BIGINT PRIMARY KEY);
         INSERT INTO t SELECT i, i % 10 FROM generate_series(1, 1000) AS g(i);
         INSERT INTO u SELECT i FROM generate_series(0, 9) AS g(i);",
    )
    .unwrap();
    let before = db.stats().udf.calls;
    let query = sql
        .prepare("SELECT COUNT(*) FROM t JOIN u ON u.id = t.n WHERE gross(t.n, 5) > 3 AND t.n < 7")
        .unwrap();
    assert_eq!(db.stats().udf.calls, before);
    assert!(db.stats().statistics.samples_by_statements > 0);
    sql.execute_prepared(&query, &[]).unwrap();
    assert!(db.stats().udf.calls > before);
}
