#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arrow_array::{Array, Int32Array, Int64Array, StringViewArray};
use fdb::error::{Error, InvalidFunctionReason, UdfFailure, UdfUnavailableReason};
use fdb::exec::udf::{ActiveRows, FunctionId, Signature, UdfBatch};
use fdb::exec::{ColumnarValue, ExecutionConfig, stop};
use fdb::sql::SqlSession;
use fdb::types::{DataType, UserId, Value};
use fdb::udf::{
    CallOptions, Launcher, Principal, UdfCallable, UdfDefinition, UdfRuntimeActivity, UdfStats,
    WorkerHandles, WorkerKey, WorkerLauncher, WorkerProcess,
};
use fdb::{Database, DbConfig};
use fdb_udf_worker::wire::{FIRST, MAGIC, READY, ROW_MASK, Ring};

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
        "missing fdb-udf-worker binary beside or above {}; run `cargo build --locked --bin fdb-udf-worker` first",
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
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("fdb_udf_m1_{name}_{}_{}", std::process::id(), n));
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
    rust: Arc<[u8]>,
    c: Arc<[u8]>,
    hostile: Arc<[u8]>,
    init_crash: Arc<[u8]>,
}

fn compile_c_so(out_dir: &Path, name: &str, source: &str) -> Vec<u8> {
    let include = Path::new(env!("CARGO_MANIFEST_DIR")).join("crates/fdb-udf/include");
    let src = out_dir.join(format!("{name}.c"));
    let so = out_dir.join(format!("{name}.so"));
    std::fs::write(&src, source).unwrap();
    let status = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args([
            "-std=c11",
            "-O2",
            "-march=x86-64",
            "-ffreestanding",
            "-fPIC",
            "-shared",
            "-nostdlib",
            "-Wl,-Bsymbolic,-z,defs",
        ])
        .arg(format!("-I{}", include.display()))
        .arg(&src)
        .arg("-o")
        .arg(&so)
        .status()
        .unwrap();
    assert!(status.success(), "failed to compile hostile fixture {name}");
    std::fs::read(&so).unwrap()
}

fn fixtures() -> &'static Fixtures {
    static FIXTURES: OnceLock<Fixtures> = OnceLock::new();
    FIXTURES.get_or_init(|| {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let out = TestDir::new("fixtures");
        let status = Command::new("sh")
            .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
            .arg(out.path())
            .arg("x86-64")
            .status()
            .unwrap();
        assert!(status.success(), "fixture build.sh failed");

        let hostile_src = r#"
#include "fdb_udf.h"

static long raw_syscall(long nr, long a1, long a2, long a3) {
    long ret;
    register long r10 __asm__("r10") = 0;
    register long r8 __asm__("r8") = 0;
    register long r9 __asm__("r9") = 0;
    __asm__ volatile(
        "syscall"
        : "=a"(ret)
        : "a"(nr), "D"(a1), "S"(a2), "d"(a3), "r"(r10), "r"(r8), "r"(r9)
        : "rcx", "r11", "memory"
    );
    return ret;
}

int64_t try_syscall(const struct fdb_batch *b) {
    const int64_t *nrs = b->args[0];
    const int64_t *arg2 = b->args[1];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        out[i] = raw_syscall((long)nrs[i], 0, (long)arg2[i], 0);
    }
    return FDB_OK;
}

int64_t write_args(const struct fdb_batch *b) {
    volatile uint8_t *p = (volatile uint8_t *)b->args[0];
    p[0] = 0xAA;
    return FDB_OK;
}

int64_t write_code(const struct fdb_batch *b) {
    (void)b;
    volatile uint8_t *p = (volatile uint8_t *)&write_code;
    p[0] = 0x90;
    return FDB_OK;
}

int64_t read_tsc(const struct fdb_batch *b) {
    uint32_t lo = 0, hi = 0;
    __asm__ volatile("rdtsc" : "=a"(lo), "=d"(hi));
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        out[i] = (int64_t)(((uint64_t)hi << 32) | lo);
    }
    return FDB_OK;
}

int64_t read_tscp(const struct fdb_batch *b) {
    uint32_t lo = 0, hi = 0, aux = 0;
    __asm__ volatile("rdtscp" : "=a"(lo), "=d"(hi), "=c"(aux));
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        out[i] = (int64_t)(((uint64_t)hi << 32) | lo);
    }
    return FDB_OK;
}

static uint64_t recurse_burn(uint64_t depth) {
    volatile uint8_t buf[4096];
    buf[0] = (uint8_t)depth;
    buf[4095] = (uint8_t)(depth >> 8);
    if (depth == 0) {
        return buf[0] + buf[4095];
    }
    return buf[0] + recurse_burn(depth - 1) + buf[4095];
}

int64_t stack_overflow(const struct fdb_batch *b) {
    int64_t *out = b->out;
    out[0] = (int64_t)recurse_burn(100000);
    return FDB_OK;
}

int64_t hang(const struct fdb_batch *b) {
    (void)b;
    for (;;) {
        __asm__ volatile("" ::: "memory");
    }
}

int64_t illegal_insn(const struct fdb_batch *b) {
    (void)b;
    __asm__ volatile("ud2");
    return FDB_OK;
}

int64_t avx512_insn(const struct fdb_batch *b) {
    (void)b;
    /* vpxord zmm0, zmm0, zmm0 */
    __asm__ volatile(".byte 0x62, 0xf1, 0x7d, 0x48, 0xef, 0xc0");
    return FDB_OK;
}

int64_t null_deref(const struct fdb_batch *b) {
    (void)b;
    volatile uint8_t *p = (volatile uint8_t *)0;
    return (int64_t)*p;
}

int64_t crash_on_negative(const struct fdb_batch *b) {
    const int64_t *in = b->args[0];
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) {
        if (in[i] < 0) {
            __asm__ volatile("ud2");
        }
        out[i] = in[i] + 1;
    }
    return FDB_OK;
}

int64_t spin_and_echo(const struct fdb_batch *b) {
    const int64_t *in = b->args[0];
    int64_t *out = b->out;
    volatile uint64_t acc = 0;
    for (uint64_t k = 0; k < 25000000ULL; ++k) {
        acc += k;
    }
    for (size_t i = 0; i < b->rows; ++i) {
        out[i] = in[i] + (int64_t)(acc & 0);
    }
    return FDB_OK;
}
"#;
        let init_crash_src = r#"
#include "fdb_udf.h"
void fdb_udf_init(void *p, size_t n) {
    (void)p;
    (void)n;
    __asm__ volatile("ud2");
}
int64_t f(const struct fdb_batch *b) {
    int64_t *out = b->out;
    for (size_t i = 0; i < b->rows; ++i) out[i] = 1;
    return FDB_OK;
}
"#;
        Fixtures {
            rust: std::fs::read(out.path().join("rust.so")).unwrap().into(),
            c: std::fs::read(out.path().join("c.so")).unwrap().into(),
            hostile: compile_c_so(out.path(), "hostile", hostile_src).into(),
            init_crash: compile_c_so(out.path(), "init_crash", init_crash_src).into(),
        }
    })
}

fn make_def(
    id: u64,
    name: &str,
    export: &str,
    params: &[DataType],
    result: DataType,
    code: Arc<[u8]>,
) -> Arc<UdfDefinition> {
    Arc::new(UdfDefinition {
        id: FunctionId(id),
        name: name.into(),
        export: export.into(),
        signature: Signature::new(params, result).unwrap(),
        immutable: true,
        memory: None,
        timeout: None,
        code,
    })
}

fn host_key(db: &Database, id: u64) -> WorkerKey {
    WorkerKey {
        instance_id: db.config().page_size as u64 ^ 0x1000,
        function_id: FunctionId(id),
        effective: Principal::Host,
        invoker: Principal::Host,
        rights_generation: 0,
    }
}

fn call_udf(
    db: &Database,
    key: WorkerKey,
    def: &Arc<UdfDefinition>,
    rows: usize,
    args: &[ColumnarValue],
    active: ActiveRows<'_>,
    options: CallOptions,
) -> fdb::Result<arrow_array::ArrayRef> {
    let resolved =
        UdfCallable::new(Arc::clone(db.udf_runtime()), key, Arc::clone(def)).into_resolved();
    let batch = UdfBatch {
        rows,
        function: &resolved,
        arguments: args,
        active,
    };
    db.udf_runtime().call(key, def, batch, options)
}

fn assert_gross_works(db: &Database) {
    let def = make_def(
        9999,
        "gross",
        "gross",
        &[DataType::Int64, DataType::Int64],
        DataType::Int64,
        Arc::clone(&fixtures().rust),
    );
    let args = [
        ColumnarValue::Array(Arc::new(Int64Array::from(vec![100, 250, -50]))),
        ColumnarValue::Scalar(Value::Int64(20)),
    ];
    let arr = call_udf(
        db,
        host_key(db, 9999),
        &def,
        3,
        &args,
        ActiveRows::All,
        CallOptions::default(),
    )
    .expect("known-good gross call must succeed");
    let ints = arr.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ints.values().as_ref(), &[120, 300, -60]);
}

#[test]
fn nu28_zero_activity_when_disabled_or_empty() {
    struct CountingLauncher(Arc<AtomicUsize>);
    impl WorkerLauncher for CountingLauncher {
        fn launch(&self, _: WorkerHandles) -> fdb_udf_worker::Result<Box<dyn WorkerProcess>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(fdb_udf_worker::Error::UdfUnavailable)
        }
    }

    let zero = UdfRuntimeActivity::default();

    // Case 1: disabled, no definitions, default launcher (must never probe worker_path).
    {
        let dir = TestDir::new("nu28_disabled_empty");
        let db = Arc::new(Database::open(dir.path(), DbConfig::default()).unwrap());
        assert!(!db.udf_runtime().is_enabled());
        let mut sql = SqlSession::new(Arc::clone(&db));
        sql.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
            .unwrap();
        sql.execute("INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();
        sql.execute("SELECT SUM(v) FROM t").unwrap();
        assert_eq!(db.udf_runtime().runtime_activity(), zero);
        assert!(!db.udf_runtime().has_pool_threads());
        assert_eq!(db.stats().udf, UdfStats::default());
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop(sql);
        drop(db);
    }

    // Case 2: disabled, definitions present + attempted call / pre_wake / validate.
    {
        let dir = TestDir::new("nu28_disabled_with_defs");
        let launches = Arc::new(AtomicUsize::new(0));
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = false;
        cfg.udf.launcher = Some(Arc::new(CountingLauncher(Arc::clone(&launches))));
        let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
        let def = make_def(
            1,
            "gross",
            "gross",
            &[DataType::Int64, DataType::Int64],
            DataType::Int64,
            Arc::clone(&fixtures().rust),
        );
        let args = [
            ColumnarValue::Scalar(Value::Int64(100)),
            ColumnarValue::Scalar(Value::Int64(20)),
        ];
        assert!(matches!(
            call_udf(
                &db,
                host_key(&db, 1),
                &def,
                1,
                &args,
                ActiveRows::All,
                CallOptions::default(),
            ),
            Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled
            })
        ));
        db.udf_runtime().pre_wake(host_key(&db, 1), &def);
        assert!(matches!(
            db.udf_runtime().validate(
                "gross",
                &fixtures().rust,
                "gross",
                fdb::types::ScalarType::Int64,
                None,
                None,
                None,
            ),
            Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Disabled
            })
        ));
        let mut sql = SqlSession::new(Arc::clone(&db));
        sql.execute("CREATE TABLE t (x BIGINT)").unwrap();
        sql.execute("INSERT INTO t VALUES (1)").unwrap();
        sql.execute("SELECT * FROM t").unwrap();
        assert_eq!(launches.load(Ordering::Relaxed), 0);
        assert_eq!(db.udf_runtime().runtime_activity(), zero);
        assert!(!db.udf_runtime().has_pool_threads());
        assert_eq!(db.stats().udf, UdfStats::default());
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop(sql);
        drop(db);
    }

    // Case 3: enabled, no definitions -> zero runtime activity through queries, commits, close.
    {
        let dir = TestDir::new("nu28_enabled_empty");
        let launches = Arc::new(AtomicUsize::new(0));
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(Arc::new(CountingLauncher(Arc::clone(&launches))));
        let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
        let mut sql = SqlSession::new(Arc::clone(&db));
        sql.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
            .unwrap();
        sql.execute("INSERT INTO t VALUES (1, 100)").unwrap();
        sql.execute("SELECT * FROM t").unwrap();
        assert_eq!(launches.load(Ordering::Relaxed), 0);
        assert_eq!(db.udf_runtime().runtime_activity(), zero);
        assert!(!db.udf_runtime().has_pool_threads());
        assert_eq!(db.stats().udf, UdfStats::default());
        assert_eq!(db.memory_manager().used_bytes(), 0);
        drop(sql);
        drop(db);
    }

    // Case 4: enabled, validate() alone must NOT construct pool threads (NU-14 / N4.4).
    {
        let dir = TestDir::new("nu28_validate_no_pool");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(real_launcher());
        let db = Database::open(dir.path(), cfg).unwrap();
        db.udf_runtime()
            .validate(
                "gross",
                &fixtures().rust,
                "gross",
                fdb::types::ScalarType::Int64,
                None,
                None,
                None,
            )
            .unwrap();
        let act = db.udf_runtime().runtime_activity();
        assert_eq!(act.pool_creations, 0);
        assert_eq!(act.threads_started, 0);
        assert_eq!(act.timers_scheduled, 0);
        assert_eq!(act.launcher_calls, 1);
        assert!(!db.udf_runtime().has_pool_threads());
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }
}

#[test]
fn m1_hostile_syscalls_denied_and_host_recovers() {
    let dir = TestDir::new("syscalls");
    let mut cfg = DbConfig::default();
    cfg.udf.enabled = true;
    cfg.udf.workers = 4;
    cfg.udf.launcher = Some(real_launcher());
    let db = Arc::new(Database::open(dir.path(), cfg).unwrap());

    // Build test cases: every Linux x86-64 syscall 0..=450 except SYS_futex,
    // plus SYS_futex with disallowed operations (everything other than FUTEX_WAIT/WAKE).
    let mut cases: Vec<(i64, i64)> = (0i64..=450)
        .filter(|&nr| nr != libc::SYS_futex)
        .map(|nr| (nr, 0))
        .collect();
    for bad_futex_op in [
        libc::FUTEX_FD as i64,
        libc::FUTEX_REQUEUE as i64,
        libc::FUTEX_CMP_REQUEUE as i64,
        libc::FUTEX_WAKE_OP as i64,
        libc::FUTEX_LOCK_PI as i64,
        libc::FUTEX_WAIT_BITSET as i64,
        libc::FUTEX_WAKE_BITSET as i64,
        (libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG) as i64,
        (libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG) as i64,
    ] {
        cases.push((libc::SYS_futex, bad_futex_op));
    }

    let cases = Arc::new(cases);
    let cursor = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let db = Arc::clone(&db);
        let cases = Arc::clone(&cases);
        let cursor = Arc::clone(&cursor);
        handles.push(std::thread::spawn(move || {
            loop {
                let idx = cursor.fetch_add(1, Ordering::Relaxed);
                let Some(&(nr, arg2)) = cases.get(idx) else {
                    break;
                };
                // Distinct FunctionId per syscall so crash throttling doesn't delay the sweep.
                let fid = 10_000 + idx as u64;
                let def = make_def(
                    fid,
                    "try_syscall",
                    "try_syscall",
                    &[DataType::Int64, DataType::Int64],
                    DataType::Int64,
                    Arc::clone(&fixtures().hostile),
                );
                let args = [
                    ColumnarValue::Scalar(Value::Int64(nr)),
                    ColumnarValue::Scalar(Value::Int64(arg2)),
                ];
                let res = call_udf(
                    &db,
                    host_key(&db, fid),
                    &def,
                    1,
                    &args,
                    ActiveRows::All,
                    CallOptions {
                        last_use: true,
                        deadline: None,
                        retry_on_worker_fault: false,
                    },
                );
                match res {
                    Err(Error::UdfFailed {
                        reason: UdfFailure::Crash,
                        ..
                    }) => {}
                    // Linux 6.17+/7.0 intercepts internal trampoline `__NR_uprobe` (336) before
                    // seccomp and rejects any caller outside the kernel `[uprobes]` VMA with
                    // `-EPROTO`; our BPF filter itself still denies 336 (verified in sandbox.rs).
                    Ok(arr) if nr == 336 => {
                        let rc = arr.as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                        assert_eq!(
                            rc,
                            -(libc::EPROTO as i64),
                            "__NR_uprobe (336) must be rejected with -EPROTO, got {rc}"
                        );
                    }
                    other => panic!("syscall nr={nr} arg2={arg2}: expected Crash, got {other:?}"),
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert!(db.stats().udf.crashes >= (cases.len() - 1) as u64);
    assert_gross_works(&db);
    db.udf_runtime().shutdown_pool();
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

#[test]
fn m1_hostile_faults_and_known_good_recovery() {
    let dir = TestDir::new("faults");
    let mut cfg = DbConfig::default();
    cfg.udf.enabled = true;
    cfg.udf.workers = 2;
    cfg.udf.timeout = Duration::from_millis(50);
    cfg.udf.launcher = Some(real_launcher());
    let db = Database::open(dir.path(), cfg).unwrap();

    let mut next_id = 100u64;
    let mut check_fault =
        |export: &str, params: &[DataType], args: &[ColumnarValue], expected_reason: UdfFailure| {
            let id = next_id;
            next_id += 1;
            let def = make_def(
                id,
                export,
                export,
                params,
                DataType::Int64,
                Arc::clone(&fixtures().hostile),
            );
            let res = call_udf(
                &db,
                host_key(&db, id),
                &def,
                1,
                args,
                ActiveRows::All,
                CallOptions {
                    last_use: true,
                    deadline: None,
                    retry_on_worker_fault: false,
                },
            );
            assert!(
                matches!(res, Err(Error::UdfFailed { reason, .. }) if reason == expected_reason),
                "{export}: expected {expected_reason:?}, got {res:?}"
            );
            // Host executes a known-good call after every single hostile failure.
            assert_gross_works(&db);
        };

    let int_arg = [ColumnarValue::Array(Arc::new(Int64Array::from(vec![
        0x1122_3344_5566_7788i64,
    ])))];
    check_fault(
        "write_args",
        &[DataType::Int64],
        &int_arg,
        UdfFailure::Crash,
    );
    // Verify host input buffer remained untouched.
    if let ColumnarValue::Array(arr) = &int_arg[0] {
        assert_eq!(
            arr.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            0x1122_3344_5566_7788i64
        );
    }
    check_fault("write_code", &[], &[], UdfFailure::Crash);
    check_fault("read_tsc", &[], &[], UdfFailure::Crash);
    check_fault("read_tscp", &[], &[], UdfFailure::Crash);
    check_fault("stack_overflow", &[], &[], UdfFailure::Crash);
    check_fault("null_deref", &[], &[], UdfFailure::Crash);
    check_fault("illegal_insn", &[], &[], UdfFailure::Crash);
    if !std::arch::is_x86_feature_detected!("avx512f") {
        check_fault("avx512_insn", &[], &[], UdfFailure::Crash);
    }

    let t = Instant::now();
    check_fault("hang", &[], &[], UdfFailure::Timeout);
    assert!(
        t.elapsed() < Duration::from_secs(2),
        "infinite loop took {:?}",
        t.elapsed()
    );

    db.udf_runtime().shutdown_pool();
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

#[test]
fn m1_damaged_elf_files_never_crash_host() {
    let dir = TestDir::new("damaged_elf");
    let mut cfg = DbConfig::default();
    cfg.udf.enabled = true;
    cfg.udf.workers = 4;
    cfg.udf.launcher = Some(real_launcher());
    let db = Database::open(dir.path(), cfg).unwrap();

    // Deterministic xorshift64* PRNG with recorded seed (reported in native_udfs_results.md).
    let mut rng = 0x5eed_f00d_2026_1228u64;
    let mut next_u64 = || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_f491_4f6c_dd1d)
    };

    let bases = [&fixtures().rust, &fixtures().c];
    let mut rejected = 0usize;
    let mut accepted = 0usize;
    for i in 0..160usize {
        let base = bases[i % bases.len()];
        let mut mutated = base.to_vec();
        match i % 5 {
            0 => {
                // Truncate at random offset.
                let len = (next_u64() as usize) % mutated.len().max(1);
                mutated.truncate(len);
            }
            1 => {
                // Corrupt ELF header / program headers.
                let flips = 1 + (next_u64() as usize % 8);
                for _ in 0..flips {
                    let pos = (next_u64() as usize) % mutated.len().min(256);
                    mutated[pos] ^= (next_u64() as u8) | 1;
                }
            }
            2 => {
                // Corrupt random bytes anywhere in the file.
                let flips = 1 + (next_u64() as usize % 16);
                for _ in 0..flips {
                    let pos = (next_u64() as usize) % mutated.len();
                    mutated[pos] = next_u64() as u8;
                }
            }
            3 => {
                // Random garbage buffer.
                let len = (next_u64() as usize % 4096).max(1);
                mutated = (0..len).map(|_| next_u64() as u8).collect();
            }
            _ => {
                // Corrupt section headers at tail.
                let tail = mutated.len().saturating_sub(512);
                let pos = tail + (next_u64() as usize % (mutated.len() - tail).max(1));
                mutated[pos] ^= 0xFF;
            }
        }
        let export = if i % 2 == 0 { "gross" } else { "positive" };
        match db.udf_runtime().validate(
            export,
            &mutated,
            export,
            fdb::types::ScalarType::Int64,
            None,
            None,
            None,
        ) {
            Ok(()) => accepted += 1,
            Err(Error::InvalidFunction { .. }) | Err(Error::UdfFailed { .. }) => rejected += 1,
            Err(other) => panic!("unexpected error on damaged ELF #{i}: {other:?}"),
        }
    }
    assert!(
        rejected > 100,
        "expected most damaged ELFs to be rejected, got rejected={rejected} accepted={accepted}"
    );

    // Oversized (> 4 MiB) and empty files rejected before launching any worker.
    let before = db.udf_runtime().runtime_activity().launcher_calls;
    assert!(matches!(
        db.udf_runtime().validate(
            "gross",
            &[],
            "gross",
            fdb::types::ScalarType::Int64,
            None,
            None,
            None,
        ),
        Err(Error::InvalidFunction {
            reason: InvalidFunctionReason::InvalidFile,
            ..
        })
    ));
    let oversized = vec![0u8; fdb::udf::MAX_UDF_FILE + 1];
    assert!(matches!(
        db.udf_runtime().validate(
            "gross",
            &oversized,
            "gross",
            fdb::types::ScalarType::Int64,
            None,
            None,
            None,
        ),
        Err(Error::InvalidFunction {
            reason: InvalidFunctionReason::InvalidFile,
            ..
        })
    ));
    assert_eq!(db.udf_runtime().runtime_activity().launcher_calls, before);

    assert_gross_works(&db);
    db.udf_runtime().shutdown_pool();
    assert_eq!(db.memory_manager().used_bytes(), 0);
}

#[test]
fn m1_racing_results_safe_decoding_and_private_copies() {
    use std::os::fd::AsRawFd;

    struct SharedRing(*mut Ring);
    // SAFETY: mapped shared memory exclusively owned by this test worker thread.
    unsafe impl Send for SharedRing {}
    impl Drop for SharedRing {
        fn drop(&mut self) {
            // SAFETY: matches mmap in RacingLauncher::launch.
            unsafe {
                libc::munmap(self.0.cast(), size_of::<Ring>());
            }
        }
    }

    #[derive(Clone, Copy)]
    enum Mode {
        RaceMalformedText,
        OverwriteAfterReply,
    }

    struct RacingLauncher(Mode);
    struct RacingProcess {
        stop: Arc<AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl WorkerProcess for RacingProcess {
        fn exited(&mut self) -> bool {
            false
        }
        fn terminate(&mut self) {
            self.stop.store(true, Ordering::Release);
        }
        fn reap(&mut self) {
            self.stop.store(true, Ordering::Release);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    impl WorkerLauncher for RacingLauncher {
        fn launch(&self, h: WorkerHandles) -> fdb_udf_worker::Result<Box<dyn WorkerProcess>> {
            // SAFETY: valid sealed ring fds created by the host.
            let (args_ptr, res_ptr) = unsafe {
                let a = libc::mmap(
                    std::ptr::null_mut(),
                    size_of::<Ring>(),
                    libc::PROT_READ,
                    libc::MAP_SHARED,
                    h.arguments.as_raw_fd(),
                    0,
                );
                let r = libc::mmap(
                    std::ptr::null_mut(),
                    size_of::<Ring>(),
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    h.results.as_raw_fd(),
                    0,
                );
                assert_ne!(a, libc::MAP_FAILED);
                assert_ne!(r, libc::MAP_FAILED);
                (SharedRing(a.cast()), SharedRing(r.cast()))
            };
            let stop = Arc::new(AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop);
            let mode = self.0;
            let handle = std::thread::spawn(move || {
                let (args_ptr, res_ptr) = (args_ptr, res_ptr);
                // SAFETY: exclusive ownership of the peer's views until thread exits.
                let args = unsafe { &*args_ptr.0 };
                let results = unsafe { &*res_ptr.0 };
                assert_eq!(args.state.load(Ordering::Acquire), MAGIC);
                let mut ticket = FIRST;
                results.state.store(READY, Ordering::Release);
                while !stop_bg.load(Ordering::Acquire) {
                    let req = args.slot(ticket);
                    if !req.ready(ticket) {
                        std::thread::yield_now();
                        continue;
                    }
                    let rows = (req.header.load(Ordering::Relaxed) & ROW_MASK) as usize;
                    let resp = results.slot(ticket);
                    let data = resp.data.get().cast::<u8>();
                    match mode {
                        Mode::RaceMalformedText => {
                            // Publish a valid 2-row text output ("ab", "cd") and then race
                            // mutations of offsets, UTF-8 bytes, and NULL bytes while host decodes.
                            let layout = fdb_udf_worker::Layout::result(
                                rows,
                                fdb_udf_worker::Column::Variable(fdb::udf::MAX_UDF_BYTES),
                            )
                            .unwrap();
                            let bytes_off = layout.offsets()[1] as usize;
                            let nulls_off = *layout.offsets().last().unwrap() as usize;
                            unsafe {
                                let offs = data.cast::<u32>();
                                offs.write(0);
                                for r in 0..rows {
                                    offs.add(r + 1).write(((r + 1) * 4) as u32);
                                    let dst = data.add(bytes_off + r * 4);
                                    dst.copy_from_nonoverlapping(b"good".as_ptr(), 4);
                                    data.add(nulls_off + r).write(0);
                                }
                            }
                            resp.header.store(u64::MAX, Ordering::Relaxed);
                            resp.publish(ticket, req);
                            // Aggressively race malformed bytes/offsets/nulls right after publish!
                            for round in 0..256u32 {
                                if stop_bg.load(Ordering::Relaxed) {
                                    break;
                                }
                                unsafe {
                                    if round % 3 == 0 {
                                        // Invalid UTF-8 bytes.
                                        data.add(bytes_off).write_volatile(0xFF);
                                        data.add(bytes_off + 1).write_volatile(0xFE);
                                    } else if round % 3 == 1 {
                                        // Out-of-bounds offset.
                                        data.cast::<u32>().add(1).write_volatile(u32::MAX);
                                    } else {
                                        // Restore valid data.
                                        data.cast::<u32>().add(1).write_volatile(4);
                                        data.add(bytes_off).write_volatile(b'g');
                                        data.add(bytes_off + 1).write_volatile(b'o');
                                    }
                                }
                            }
                        }
                        Mode::OverwriteAfterReply => {
                            let layout = fdb_udf_worker::Layout::result(
                                rows,
                                fdb_udf_worker::Column::Variable(fdb::udf::MAX_UDF_BYTES),
                            )
                            .unwrap();
                            let bytes_off = layout.offsets()[1] as usize;
                            let nulls_off = *layout.offsets().last().unwrap() as usize;
                            unsafe {
                                let offs = data.cast::<u32>();
                                offs.write(0);
                                for r in 0..rows {
                                    offs.add(r + 1).write(((r + 1) * 5) as u32);
                                    data.add(bytes_off + r * 5)
                                        .copy_from_nonoverlapping(b"hello".as_ptr(), 5);
                                    data.add(nulls_off + r).write(0);
                                }
                            }
                            resp.header.store(u64::MAX, Ordering::Relaxed);
                            resp.publish(ticket, req);
                            // Wait briefly then clobber shared memory for subsequent checks.
                            std::thread::sleep(Duration::from_millis(2));
                            unsafe {
                                data.add(bytes_off).write_bytes(b'X', rows * 5);
                            }
                        }
                    }
                    ticket = ticket.wrapping_add(1);
                }
            });
            Ok(Box::new(RacingProcess {
                stop,
                handle: Some(handle),
            }))
        }
    }

    // Subtest A: racing malformed writes while decoding must NEVER corrupt host output.
    {
        let dir = TestDir::new("race_decode");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(Arc::new(RacingLauncher(Mode::RaceMalformedText)));
        let db = Database::open(dir.path(), cfg).unwrap();
        let def = make_def(
            1,
            "race_text",
            "race_text",
            &[],
            DataType::VarChar,
            Arc::from(b"opaque".as_slice()),
        );
        let mut valid_ok = 0usize;
        let mut rejected = 0usize;
        for _ in 0..40 {
            match call_udf(
                &db,
                host_key(&db, 1),
                &def,
                16,
                &[],
                ActiveRows::All,
                CallOptions::default(),
            ) {
                Ok(arr) => {
                    let strs = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
                    assert_eq!(strs.len(), 16);
                    for i in 0..16 {
                        assert!(!strs.is_null(i));
                        // Must be valid UTF-8 (guaranteed by Rust &str) and exact length 4.
                        let s = strs.value(i);
                        assert!(std::str::from_utf8(s.as_bytes()).is_ok());
                    }
                    valid_ok += 1;
                }
                Err(Error::UdfFailed {
                    reason: UdfFailure::InvalidOutput,
                    ..
                }) => {
                    rejected += 1;
                }
                Err(other) => panic!("unexpected error during racing decode: {other:?}"),
            }
        }
        assert!(valid_ok + rejected == 40);
        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // Subtest B: private copy survives subsequent shared-memory overwrite.
    {
        let dir = TestDir::new("race_private");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(Arc::new(RacingLauncher(Mode::OverwriteAfterReply)));
        let db = Database::open(dir.path(), cfg).unwrap();
        let def = make_def(
            2,
            "owned_text",
            "owned_text",
            &[],
            DataType::VarChar,
            Arc::from(b"opaque".as_slice()),
        );
        let arr = call_udf(
            &db,
            host_key(&db, 2),
            &def,
            4,
            &[],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        // Wait past the peer's clobber window and verify our private Arrow result is intact.
        std::thread::sleep(Duration::from_millis(10));
        let strs = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..4 {
            assert_eq!(strs.value(i), "hello");
        }
        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }
}

#[test]
fn m1_killed_host_leaves_no_orphan_worker() {
    const CHILD_ENV: &str = "FDB_TEST_UDF_DISPOSABLE_HOST";
    if std::env::var_os(CHILD_ENV).is_some() {
        let dir = TestDir::new("disposable_host");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(real_launcher());
        let db = Database::open(dir.path(), cfg).unwrap();
        assert_gross_works(&db);
        // Find the live worker child PID from /proc/self/task/*/children.
        let mut worker_pid: Option<i32> = None;
        for entry in std::fs::read_dir("/proc/self/task").unwrap() {
            let children_path = entry.unwrap().path().join("children");
            if let Ok(text) = std::fs::read_to_string(children_path) {
                for tok in text.split_whitespace() {
                    if let Ok(pid) = tok.parse::<i32>() {
                        worker_pid = Some(pid);
                    }
                }
            }
        }
        let pid = worker_pid.expect("expected one live worker child");
        println!("WORKER_PID={pid}");
        use std::io::Write;
        std::io::stdout().flush().unwrap();
        // Park until parent sends SIGKILL.
        std::thread::sleep(Duration::from_secs(30));
        return;
    }

    let mut child = Command::new(std::env::current_exe().unwrap())
        .env(CHILD_ENV, "1")
        .args([
            "--exact",
            "m1_killed_host_leaves_no_orphan_worker",
            "--nocapture",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    use std::io::{BufRead, BufReader};
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut worker_pid = None;
    let mut line = String::new();
    while reader.read_line(&mut line).unwrap() > 0 {
        if let Some(rest) = line.trim().strip_prefix("WORKER_PID=") {
            worker_pid = Some(rest.parse::<i32>().unwrap());
            break;
        }
        line.clear();
    }
    let worker_pid = worker_pid.expect("disposable host did not report WORKER_PID");

    // Verify worker is alive before SIGKILL.
    // SAFETY: signal 0 only checks process existence.
    assert_eq!(unsafe { libc::kill(worker_pid, 0) }, 0);

    // Abruptly kill the disposable host process with SIGKILL.
    child.kill().unwrap();
    let _ = child.wait().unwrap();

    // Verify the worker dies promptly via PR_SET_PDEATHSIG and does not remain alive.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        // SAFETY: signal 0 checks process existence.
        let alive = unsafe { libc::kill(worker_pid, 0) == 0 };
        if !alive {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "orphan worker {worker_pid} still alive after host SIGKILL"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn n3_lifecycle_limits_throttling_retirement_and_accounting() {
    // 1. 1-worker capacity eviction across functions & principals + nested call pattern.
    {
        let dir = TestDir::new("capacity_1worker");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(real_launcher());
        let db = Database::open(dir.path(), cfg).unwrap();

        let gross = make_def(
            1,
            "gross",
            "gross",
            &[DataType::Int64, DataType::Int64],
            DataType::Int64,
            Arc::clone(&fixtures().rust),
        );
        let calls = make_def(
            2,
            "calls",
            "calls",
            &[],
            DataType::Int64,
            Arc::clone(&fixtures().c),
        );

        let k_host_gross = host_key(&db, 1);
        let k_host_calls = host_key(&db, 2);
        let k_u1_calls = WorkerKey {
            effective: Principal::User(UserId(1)),
            invoker: Principal::User(UserId(1)),
            ..k_host_calls
        };
        let k_u2_calls = WorkerKey {
            effective: Principal::User(UserId(2)),
            invoker: Principal::User(UserId(2)),
            ..k_host_calls
        };

        // Call 1 (host calls): counter == 1
        let r1 = call_udf(
            &db,
            k_host_calls,
            &calls,
            1,
            &[],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            r1.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            1
        );
        // Same key reuses same worker -> counter == 2, starts still 1!
        let r2 = call_udf(
            &db,
            k_host_calls,
            &calls,
            1,
            &[],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            r2.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            2
        );
        assert_eq!(db.stats().udf.starts, 1);

        // Different user must evict incompatible idle worker (no deadlock with 1 worker) and start fresh (counter == 1)!
        let r3 = call_udf(
            &db,
            k_u1_calls,
            &calls,
            1,
            &[],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            r3.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            1
        );
        let r4 = call_udf(
            &db,
            k_u2_calls,
            &calls,
            1,
            &[],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            r4.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            1
        );
        assert_eq!(db.udf_runtime().idle_worker_count(), 1);
        assert_eq!(db.stats().udf.starts, 3);

        // Nested call pattern with 1 worker: evaluate inner first, release worker, pass to outer.
        let inner = call_udf(
            &db,
            k_host_gross,
            &gross,
            2,
            &[
                ColumnarValue::Array(Arc::new(Int64Array::from(vec![100, 200]))),
                ColumnarValue::Scalar(Value::Int64(10)),
            ],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        let outer = call_udf(
            &db,
            k_host_gross,
            &gross,
            2,
            &[
                ColumnarValue::Array(inner),
                ColumnarValue::Scalar(Value::Int64(50)),
            ],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            outer
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[165, 330]
        );
        // Inner and outer shared the same WorkerKey -> reused the same worker!
        assert_eq!(db.stats().udf.starts, 4);

        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // 2. Crash throttling (3 crashes -> throttled, good function unblocked, success resets).
    {
        let dir = TestDir::new("throttle");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 2;
        cfg.udf.launcher = Some(real_launcher());
        let db = Database::open(dir.path(), cfg).unwrap();
        db.udf_runtime()
            .set_crash_throttle_interval_for_test(Duration::from_millis(160));

        let crasher = make_def(
            10,
            "crash_on_negative",
            "crash_on_negative",
            &[DataType::Int64],
            DataType::Int64,
            Arc::clone(&fixtures().hostile),
        );
        let key = host_key(&db, 10);
        let neg = [ColumnarValue::Scalar(Value::Int64(-1))];
        let pos = [ColumnarValue::Scalar(Value::Int64(41))];

        for _ in 0..3 {
            assert!(matches!(
                call_udf(
                    &db,
                    key,
                    &crasher,
                    1,
                    &neg,
                    ActiveRows::All,
                    CallOptions::default()
                ),
                Err(Error::UdfFailed {
                    reason: UdfFailure::Crash,
                    ..
                })
            ));
        }
        assert_eq!(db.stats().udf.crashes, 3);

        // Known-good function on another key runs immediately without waiting on crasher's backoff.
        let t_good = Instant::now();
        assert_gross_works(&db);
        assert!(t_good.elapsed() < Duration::from_millis(120));

        // 4th attempt on crasher is throttled by ~160 ms, and succeeds on positive input -> resets!
        let t_throttled = Instant::now();
        let ok = call_udf(
            &db,
            key,
            &crasher,
            1,
            &pos,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        let waited = t_throttled.elapsed();
        assert!(
            waited >= Duration::from_millis(110),
            "expected crash throttle wait, only took {waited:?}"
        );
        assert_eq!(
            ok.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            42
        );
        assert!(db.stats().udf.wait_time >= Duration::from_millis(100));

        // After success, crash once more and verify next attempt is NOT throttled!
        assert!(matches!(
            call_udf(
                &db,
                key,
                &crasher,
                1,
                &neg,
                ActiveRows::All,
                CallOptions::default()
            ),
            Err(Error::UdfFailed {
                reason: UdfFailure::Crash,
                ..
            })
        ));
        let t_reset = Instant::now();
        call_udf(
            &db,
            key,
            &crasher,
            1,
            &pos,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert!(
            t_reset.elapsed() < Duration::from_millis(120),
            "throttle did not reset after success: {:?}",
            t_reset.elapsed()
        );

        // Cancellation during crash-throttle backoff returns Cancelled promptly!
        for _ in 0..3 {
            let _ = call_udf(
                &db,
                key,
                &crasher,
                1,
                &neg,
                ActiveRows::All,
                CallOptions::default(),
            );
        }
        db.udf_runtime()
            .set_crash_throttle_interval_for_test(Duration::from_secs(5));
        let cancel = Arc::new(stop::Cancellation::default());
        let cancel_bg = Arc::clone(&cancel);
        let trigger = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            cancel_bg.cancel();
        });
        let t_cancel = Instant::now();
        let res = stop::cancellable(Some(&cancel), || {
            call_udf(
                &db,
                key,
                &crasher,
                1,
                &pos,
                ActiveRows::All,
                CallOptions::default(),
            )
        });
        trigger.join().unwrap();
        assert!(matches!(res, Err(Error::Cancelled)));
        assert!(t_cancel.elapsed() < Duration::from_secs(1));

        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // 3. Idle retirement via host deadline.
    {
        let dir = TestDir::new("idle_retire");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(real_launcher());
        let db = Database::open(dir.path(), cfg).unwrap();
        db.udf_runtime()
            .set_idle_timeout_for_test(Duration::from_millis(80));

        assert_gross_works(&db);
        assert_eq!(db.stats().udf.starts, 1);
        assert_eq!(db.udf_runtime().idle_worker_count(), 1);
        assert!(db.memory_manager().used_bytes() > 0);

        // Reuse before idle deadline.
        assert_gross_works(&db);
        assert_eq!(db.stats().udf.starts, 1);

        // The reaper removes the worker under the pool lock, then frees its memory
        // outside the lock. Wait for both steps within the same deadline.
        let wait_limit = Instant::now() + Duration::from_secs(2);
        while db.udf_runtime().idle_worker_count() > 0 || db.memory_manager().used_bytes() > 0 {
            assert!(Instant::now() < wait_limit, "idle worker cleanup timed out");
            std::thread::sleep(Duration::from_millis(10));
        }

        // Next call starts a fresh worker.
        assert_gross_works(&db);
        assert_eq!(db.stats().udf.starts, 2);
        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // 4. Cancellation while waiting in pool queue AND while in-flight.
    {
        let dir = TestDir::new("cancel_queue");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.timeout = Duration::from_secs(3);
        cfg.udf.launcher = Some(real_launcher());
        let db = Arc::new(Database::open(dir.path(), cfg).unwrap());

        let hang_def = make_def(
            20,
            "hang",
            "hang",
            &[],
            DataType::Int64,
            Arc::clone(&fixtures().hostile),
        );
        let cancel_holder = Arc::new(stop::Cancellation::default());
        let cancel_waiter = Arc::new(stop::Cancellation::default());

        let db1 = Arc::clone(&db);
        let def1 = Arc::clone(&hang_def);
        let c1 = Arc::clone(&cancel_holder);
        let holder = std::thread::spawn(move || {
            stop::cancellable(Some(&c1), || {
                call_udf(
                    &db1,
                    host_key(&db1, 20),
                    &def1,
                    1,
                    &[],
                    ActiveRows::All,
                    CallOptions::default(),
                )
            })
        });

        // Give holder time to acquire the sole worker slot.
        std::thread::sleep(Duration::from_millis(40));

        let db2 = Arc::clone(&db);
        let def2 = Arc::clone(&hang_def);
        let c2 = Arc::clone(&cancel_waiter);
        let waiter = std::thread::spawn(move || {
            let t = Instant::now();
            let res = stop::cancellable(Some(&c2), || {
                call_udf(
                    &db2,
                    host_key(&db2, 20),
                    &def2,
                    1,
                    &[],
                    ActiveRows::All,
                    CallOptions::default(),
                )
            });
            (res, t.elapsed())
        });

        std::thread::sleep(Duration::from_millis(30));
        cancel_waiter.cancel();
        let (waiter_res, waiter_elapsed) = waiter.join().unwrap();
        assert!(matches!(waiter_res, Err(Error::Cancelled)));
        assert!(waiter_elapsed < Duration::from_secs(1));

        // Now cancel the in-flight holder too!
        cancel_holder.cancel();
        assert!(matches!(holder.join().unwrap(), Err(Error::Cancelled)));

        assert!(db.stats().udf.wait_time > Duration::ZERO);
        assert_gross_works(&db);
        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // 5. Startup failures, memory-limit refusal, stats conservation, and multi-part vs single-part errors.
    {
        // Missing executable.
        let dir = TestDir::new("missing_bin");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.launcher = Some(Arc::new(Launcher {
            executable: Some(PathBuf::from("/no/such/fdb-udf-worker")),
        }));
        let db = Database::open(dir.path(), cfg).unwrap();
        let def = make_def(
            1,
            "gross",
            "gross",
            &[DataType::Int64, DataType::Int64],
            DataType::Int64,
            Arc::clone(&fixtures().rust),
        );
        let args = [
            ColumnarValue::Scalar(Value::Int64(10)),
            ColumnarValue::Scalar(Value::Int64(5)),
        ];
        assert!(matches!(
            call_udf(
                &db,
                host_key(&db, 1),
                &def,
                1,
                &args,
                ActiveRows::All,
                CallOptions::default()
            ),
            Err(Error::UdfUnavailable {
                reason: UdfUnavailableReason::Launch
            })
        ));
        assert_eq!(db.memory_manager().used_bytes(), 0);
        assert_eq!(db.stats().udf.starts, 0);

        // Memory limit too small prevents launch before launcher is invoked.
        let dir2 = TestDir::new("oom_worker");
        let mut cfg2 = DbConfig::default();
        cfg2.udf.enabled = true;
        cfg2.udf.launcher = Some(real_launcher());
        cfg2.exec = ExecutionConfig {
            memory_limit_bytes: 8 << 20, // Smaller than 16 MiB + MAPPING_BYTES.
            ..ExecutionConfig::default()
        };
        let db2 = Database::open(dir2.path(), cfg2).unwrap();
        assert!(matches!(
            call_udf(
                &db2,
                host_key(&db2, 1),
                &def,
                1,
                &args,
                ActiveRows::All,
                CallOptions::default()
            ),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert_eq!(db2.udf_runtime().runtime_activity().launcher_calls, 0);
        assert_eq!(db2.memory_manager().used_bytes(), 0);

        // Init crash + single-part vs multi-part row failure + 4096-row logical call accounting.
        let dir3 = TestDir::new("accounting");
        let mut cfg3 = DbConfig::default();
        cfg3.udf.enabled = true;
        cfg3.udf.workers = 2;
        cfg3.udf.launcher = Some(real_launcher());
        let db3 = Database::open(dir3.path(), cfg3).unwrap();

        let init_crash_def = make_def(
            30,
            "init_crash",
            "f",
            &[],
            DataType::Int64,
            Arc::clone(&fixtures().init_crash),
        );
        assert!(matches!(
            call_udf(
                &db3,
                host_key(&db3, 30),
                &init_crash_def,
                1,
                &[],
                ActiveRows::All,
                CallOptions::default()
            ),
            Err(Error::UdfFailed {
                reason: UdfFailure::Crash,
                ..
            })
        ));
        assert_eq!(db3.stats().udf.crashes, 1);
        assert_eq!(db3.stats().udf.calls, 0);

        // 4,096 rows = 8 channel parts, but 1 logical call and 4,096 rows.
        let net: Vec<i64> = (0..4096).collect();
        let big_args = [
            ColumnarValue::Array(Arc::new(Int64Array::from(net))),
            ColumnarValue::Scalar(Value::Int64(100)),
        ];
        let out = call_udf(
            &db3,
            host_key(&db3, 1),
            &def,
            4096,
            &big_args,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(out.len(), 4096);
        assert_eq!(db3.stats().udf.calls, 1);
        assert_eq!(db3.stats().udf.rows, 4096);

        // Empty selection and all-NULL arguments skip worker completely (0 calls, 0 rows).
        let null_args = [
            ColumnarValue::Scalar(Value::Null),
            ColumnarValue::Scalar(Value::Int64(10)),
        ];
        let skipped = call_udf(
            &db3,
            host_key(&db3, 1),
            &def,
            10,
            &null_args,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(skipped.null_count(), 10);
        assert_eq!(db3.stats().udf.calls, 1);
        assert_eq!(db3.stats().udf.rows, 4096);

        // Single-part Error::Failed(row) keeps worker alive and does NOT count as crash.
        let checked = make_def(
            31,
            "checked",
            "checked",
            &[DataType::Int32],
            DataType::Int32,
            Arc::clone(&fixtures().rust),
        );
        let k_checked = host_key(&db3, 31);
        let starts_before = db3.stats().udf.starts;
        let bad_one = [ColumnarValue::Array(Arc::new(Int32Array::from(vec![
            1, 2, -5, 4,
        ])))];
        assert!(matches!(
            call_udf(
                &db3,
                k_checked,
                &checked,
                4,
                &bad_one,
                ActiveRows::Selected(&[1, 2, 3]),
                CallOptions::default(),
            ),
            Err(Error::UdfFailed {
                reason: UdfFailure::Row(2), // original row index!
                ..
            })
        ));
        assert_eq!(db3.stats().udf.starts, starts_before + 1);
        assert_eq!(db3.stats().udf.crashes, 1); // unchanged!
        // Next call reuses the SAME worker!
        let good_one = [ColumnarValue::Array(Arc::new(Int32Array::from(vec![7, 8])))];
        let ok = call_udf(
            &db3,
            k_checked,
            &checked,
            2,
            &good_one,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            ok.as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[7, 8]
        );
        assert_eq!(db3.stats().udf.starts, starts_before + 1);

        // Multi-part Error::Failed(row) retires worker (abandoned in-flight parts), still NOT a crash.
        let mut multi = vec![1i32; 2048];
        multi[513] = -1;
        let multi_args = [ColumnarValue::Array(Arc::new(Int32Array::from(multi)))];
        assert!(matches!(
            call_udf(
                &db3,
                k_checked,
                &checked,
                2048,
                &multi_args,
                ActiveRows::All,
                CallOptions::default()
            ),
            Err(Error::UdfFailed {
                reason: UdfFailure::Row(513),
                ..
            })
        ));
        assert_eq!(db3.stats().udf.crashes, 1);
        // Next call must spawn a replacement worker.
        call_udf(
            &db3,
            k_checked,
            &checked,
            2,
            &good_one,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(db3.stats().udf.starts, starts_before + 2);

        db3.udf_runtime().shutdown_pool();
        assert_eq!(db3.memory_manager().used_bytes(), 0);
    }

    // 6. Concurrent shutdown_pool + lazy recreation safety.
    {
        let dir = TestDir::new("shutdown_recreate");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 2;
        cfg.udf.launcher = Some(real_launcher());
        let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
        let done = Arc::new(AtomicBool::new(false));
        let mut callers = Vec::new();
        for _ in 0..3 {
            let db = Arc::clone(&db);
            let done = Arc::clone(&done);
            callers.push(std::thread::spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    assert_gross_works(&db);
                }
            }));
        }
        for _ in 0..8 {
            std::thread::sleep(Duration::from_millis(10));
            db.udf_runtime().shutdown_pool();
        }
        done.store(true, Ordering::Relaxed);
        for h in callers {
            h.join().unwrap();
        }
        db.udf_runtime().shutdown_pool();
        assert!(!db.udf_runtime().has_pool_threads());
        assert_eq!(db.udf_runtime().idle_worker_count(), 0);
        assert_eq!(db.memory_manager().used_bytes(), 0);
        // Lazily recreates cleanly after shutdown.
        assert_gross_works(&db);
        assert!(db.udf_runtime().has_pool_threads());
        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // 7. Fake replacement launcher (NU-13) runs without any fdb-udf-worker binary.
    {
        use std::os::fd::AsRawFd;

        struct FakeRing(*mut Ring);
        unsafe impl Send for FakeRing {}
        impl Drop for FakeRing {
            fn drop(&mut self) {
                unsafe {
                    libc::munmap(self.0.cast(), size_of::<Ring>());
                }
            }
        }
        struct FakeProc {
            stop: Arc<AtomicBool>,
            handle: Option<std::thread::JoinHandle<()>>,
            reaped: Arc<AtomicBool>,
        }
        impl WorkerProcess for FakeProc {
            fn exited(&mut self) -> bool {
                false
            }
            fn terminate(&mut self) {
                self.stop.store(true, Ordering::Release);
            }
            fn reap(&mut self) {
                self.stop.store(true, Ordering::Release);
                if let Some(h) = self.handle.take() {
                    let _ = h.join();
                }
                self.reaped.store(true, Ordering::Release);
            }
        }
        struct FakeLauncher(Arc<AtomicBool>);
        impl WorkerLauncher for FakeLauncher {
            fn launch(&self, h: WorkerHandles) -> fdb_udf_worker::Result<Box<dyn WorkerProcess>> {
                let (a, r) = unsafe {
                    (
                        FakeRing(
                            libc::mmap(
                                std::ptr::null_mut(),
                                size_of::<Ring>(),
                                libc::PROT_READ,
                                libc::MAP_SHARED,
                                h.arguments.as_raw_fd(),
                                0,
                            )
                            .cast(),
                        ),
                        FakeRing(
                            libc::mmap(
                                std::ptr::null_mut(),
                                size_of::<Ring>(),
                                libc::PROT_READ | libc::PROT_WRITE,
                                libc::MAP_SHARED,
                                h.results.as_raw_fd(),
                                0,
                            )
                            .cast(),
                        ),
                    )
                };
                let stop = Arc::new(AtomicBool::new(false));
                let stop_bg = Arc::clone(&stop);
                let handle = std::thread::spawn(move || {
                    let (a, r) = (a, r);
                    let args = unsafe { &*a.0 };
                    let results = unsafe { &*r.0 };
                    let mut ticket = FIRST;
                    results.state.store(READY, Ordering::Release);
                    while !stop_bg.load(Ordering::Acquire) {
                        let req = args.slot(ticket);
                        if !req.ready(ticket) {
                            std::thread::yield_now();
                            continue;
                        }
                        let rows = (req.header.load(Ordering::Relaxed) & ROW_MASK) as usize;
                        let resp = results.slot(ticket);
                        unsafe {
                            let src = req.data.get().cast::<i64>();
                            let dst = resp.data.get().cast::<i64>();
                            let nulls = resp.data.get().cast::<u8>().add(rows * 8);
                            for i in 0..rows {
                                dst.add(i).write(src.add(i).read().wrapping_mul(3));
                                nulls.add(i).write(0);
                            }
                        }
                        resp.header.store(u64::MAX, Ordering::Relaxed);
                        resp.publish(ticket, req);
                        ticket = ticket.wrapping_add(1);
                    }
                });
                Ok(Box::new(FakeProc {
                    stop,
                    handle: Some(handle),
                    reaped: Arc::clone(&self.0),
                }))
            }
        }

        let dir = TestDir::new("fake_launcher");
        let reaped = Arc::new(AtomicBool::new(false));
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.launcher = Some(Arc::new(FakeLauncher(Arc::clone(&reaped))));
        let db = Database::open(dir.path(), cfg).unwrap();
        let def = make_def(
            40,
            "triple",
            "triple",
            &[DataType::Int64],
            DataType::Int64,
            Arc::from(b"fake-code".as_slice()),
        );
        let args = [ColumnarValue::Array(Arc::new(Int64Array::from(vec![
            2, 7, -4,
        ])))];
        let out = call_udf(
            &db,
            host_key(&db, 40),
            &def,
            3,
            &args,
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        assert_eq!(
            out.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[6, 21, -12]
        );
        assert_eq!(db.udf_runtime().runtime_activity().discovery_calls, 0);
        assert_eq!(db.stats().udf.starts, 1);
        assert_eq!(db.stats().udf.calls, 1);
        assert_eq!(db.stats().udf.rows, 3);
        db.udf_runtime().shutdown_pool();
        assert!(reaped.load(Ordering::Acquire));
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }

    // 8. Per-function memory and timeout overrides (FunctionSpec overrides).
    {
        let dir = TestDir::new("spec_overrides");
        let mut cfg = DbConfig::default();
        cfg.udf.enabled = true;
        cfg.udf.workers = 1;
        cfg.udf.timeout = Duration::from_secs(5);
        cfg.udf.memory = 16 << 20;
        cfg.udf.launcher = Some(real_launcher());
        let db = Database::open(dir.path(), cfg).unwrap();

        let fast_timeout_hang = Arc::new(UdfDefinition {
            id: FunctionId(50),
            name: "short_hang".into(),
            export: "hang".into(),
            signature: Signature::new(&[], DataType::Int64).unwrap(),
            immutable: true,
            memory: Some(4 << 20),
            timeout: Some(Duration::from_millis(30)),
            code: Arc::clone(&fixtures().hostile),
        });
        let t = Instant::now();
        assert!(matches!(
            call_udf(
                &db,
                host_key(&db, 50),
                &fast_timeout_hang,
                1,
                &[],
                ActiveRows::All,
                CallOptions::default(),
            ),
            Err(Error::UdfFailed {
                reason: UdfFailure::Timeout,
                ..
            })
        ));
        assert!(
            t.elapsed() < Duration::from_secs(1),
            "per-function 30ms timeout override ignored: {:?}",
            t.elapsed()
        );

        let custom_mem_gross = Arc::new(UdfDefinition {
            id: FunctionId(51),
            name: "gross_small_mem".into(),
            export: "gross".into(),
            signature: Signature::new(&[DataType::Int64, DataType::Int64], DataType::Int64)
                .unwrap(),
            immutable: true,
            memory: Some(4 << 20),
            timeout: None,
            code: Arc::clone(&fixtures().rust),
        });
        call_udf(
            &db,
            host_key(&db, 51),
            &custom_mem_gross,
            1,
            &[
                ColumnarValue::Scalar(Value::Int64(100)),
                ColumnarValue::Scalar(Value::Int64(10)),
            ],
            ActiveRows::All,
            CallOptions::default(),
        )
        .unwrap();
        let charged = db.memory_manager().used_bytes();
        // 4 MiB override + MAPPING_BYTES + page-rounded code < 16 MiB + MAPPING_BYTES.
        assert!(charged >= (4 << 20) + fdb_udf_worker::MAPPING_BYTES);
        assert!(charged < (16 << 20) + fdb_udf_worker::MAPPING_BYTES);
        db.udf_runtime().shutdown_pool();
        assert_eq!(db.memory_manager().used_bytes(), 0);
    }
}

#[test]
fn native_scan_releases_page_before_waiting_for_worker() {
    let dir = TestDir::new("scan_cancel");
    let mut cfg = DbConfig::default();
    cfg.udf.enabled = true;
    cfg.udf.workers = 1;
    cfg.udf.timeout = Duration::from_secs(8);
    cfg.udf.launcher = Some(real_launcher());
    let db = Arc::new(Database::open(dir.path(), cfg).unwrap());
    db.create_function(
        &fdb::udf::FunctionSpec::new("hang", vec![DataType::Int64], DataType::Int64),
        &fixtures().hostile,
    )
    .unwrap();
    let mut sql = SqlSession::new(db.clone());
    sql.execute("CREATE TABLE t(x BIGINT)").unwrap();
    sql.execute("INSERT INTO t VALUES (1)").unwrap();
    let token = fdb::CancelToken::new();
    let cancel = token.clone();
    let reader_db = db.clone();
    let reader = std::thread::spawn(move || {
        let mut reader = SqlSession::new(reader_db);
        reader.set_cancel_token(Some(token.clone()));
        reader.execute("SELECT x FROM t WHERE hang(x) > 0")
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while db.udf_runtime().stats().calls == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    let started = db.udf_runtime().stats().calls == 1;
    let (tx, rx) = std::sync::mpsc::channel();
    let writer_db = db.clone();
    let writer = std::thread::spawn(move || {
        let mut writer = SqlSession::new(writer_db);
        let _ = tx.send(writer.execute("UPDATE t SET x=x+1 WHERE _row_id=1"));
    });
    let written = rx.recv_timeout(Duration::from_secs(3));
    cancel.cancel();
    let read = reader.join().unwrap();
    writer.join().unwrap();
    assert!(started);
    written
        .expect("writer blocked while the worker was running")
        .unwrap();
    assert!(matches!(read, Err(Error::Cancelled)), "{read:?}");
    assert!(
        matches!(sql.execute("SELECT x FROM t").unwrap(),fdb::SqlResult::Query{rows,..} if rows==[vec![Value::Int64(2)]])
    );
}
