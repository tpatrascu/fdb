//! `udf-bench`: M5 latency, throughput, CPU/power proxy, idle-wakeup, contention, and
//! zero-activity measurements for native scalar functions inside `fdb`.
//!
//! Name any subset of `channel`, `calls`, `batch`, `commit`, `periodic`, `idle`, `zero`,
//! `contention`, and `baseline` as arguments to run only those sections. Uses up to ~128 MiB of
//! disk under `$TMPDIR`, which must be on a local filesystem.

mod bench_tmp;

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
fn main() {
    let _ = bench_tmp::local_tmp(128 << 20, 512 << 20);
    eprintln!("udf-bench requires Linux x86-64");
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn main() -> fdb::Result<()> {
    linux_bench::main()
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod linux_bench {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use arrow_array::Int64Array;
    use fdb::exec::ColumnarValue;
    use fdb::exec::udf::{ActiveRows, FunctionId, Signature, UdfBatch};
    use fdb::types::{DataType, Value};
    use fdb::udf::{
        CallOptions, FunctionSpec, Launcher, UdfCallable, UdfDefinition, UdfRuntimeActivity,
        WorkerKey, WorkerLauncher,
    };
    use fdb::{Database, DbConfig, GroupCommitConfig, Result, SqlSession};
    use fdb_udf_worker::{Config as WorkerConfig, Input, Kind, Worker};

    const DISK: u64 = 128 << 20;
    const RAM: u64 = 512 << 20;

    pub fn main() -> Result<()> {
        let dir = super::bench_tmp::local_tmp(DISK, RAM)
            .join(format!("fdb_udf_bench_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let res = run(&dir);
        let _ = std::fs::remove_dir_all(&dir);
        res
    }

    fn run(dir: &Path) -> Result<()> {
        let parts: Vec<String> = std::env::args().skip(1).collect();
        let known = [
            "channel",
            "calls",
            "batch",
            "commit",
            "periodic",
            "idle",
            "zero",
            "contention",
            "baseline",
        ];
        if parts.iter().any(|p| !known.contains(&p.as_str())) {
            eprintln!(
                "usage: udf-bench [channel] [calls] [batch] [commit] [periodic] [idle] [zero] [contention] [baseline]"
            );
            std::process::exit(2);
        }
        let wanted = |name: &str| parts.is_empty() || parts.iter().any(|p| p == name);

        print_environment();
        let worker_bin = worker_binary();
        let rust_so = build_rust_fixture(dir)?;
        println!("worker binary: {}", worker_bin.display());
        println!("fixture rust.so: {} bytes\n", rust_so.len());

        if wanted("channel") {
            bench_channel(&worker_bin, &rust_so);
        }
        if wanted("calls") {
            bench_calls(&dir.join("calls"), &worker_bin, &rust_so)?;
        }
        if wanted("batch") {
            bench_batch(&dir.join("batch"), &worker_bin, &rust_so)?;
        }
        if wanted("commit") {
            bench_commit(&dir.join("commit"), &worker_bin, &rust_so)?;
        }
        if wanted("periodic") {
            bench_periodic(&dir.join("periodic"), &worker_bin, &rust_so)?;
        }
        if wanted("idle") {
            bench_idle(&dir.join("idle"), &worker_bin, &rust_so)?;
        }
        if wanted("zero") {
            bench_zero(&dir.join("zero"), &worker_bin, &rust_so)?;
        }
        if wanted("contention") {
            bench_contention(&dir.join("contention"), &worker_bin, &rust_so)?;
        }
        if wanted("baseline") {
            bench_baseline(&dir.join("baseline"))?;
        }
        Ok(())
    }

    fn print_environment() {
        let cpu = std::fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("model name"))
                    .and_then(|l| l.split_once(':'))
                    .map(|(_, v)| v.trim().to_string())
            })
            .unwrap_or_else(|| "unknown".into());
        let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease")
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "unknown".into());
        let cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let hypervisor = std::fs::read_to_string("/proc/cpuinfo")
            .map(|s| s.contains("hypervisor"))
            .unwrap_or(false);
        println!("=== udf-bench environment ===");
        println!("CPU: {cpu}");
        println!("Kernel: Linux {kernel}");
        println!("Cores: {cores} (virtualized={hypervisor})");
        println!(
            "Profile: {}",
            if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            }
        );
    }

    fn worker_binary() -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        for dir in exe.ancestors().skip(1) {
            let candidate = dir.join("fdb-udf-worker");
            if candidate.is_file() {
                return candidate;
            }
        }
        panic!(
            "missing fdb-udf-worker binary beside or above {} (build with `cargo build --locked --release --bin fdb-udf-worker`)",
            exe.display()
        );
    }

    fn build_rust_fixture(dir: &Path) -> Result<Vec<u8>> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let out = dir.join("fixtures");
        let status = Command::new("sh")
            .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
            .arg(&out)
            .arg("x86-64")
            .status()?;
        assert!(status.success(), "building fixtures failed");
        Ok(std::fs::read(out.join("rust.so"))?)
    }

    fn open_db(
        dir: &Path,
        enabled: bool,
        workers: usize,
        poll: Duration,
        bin: &Path,
    ) -> Result<Arc<Database>> {
        let _ = std::fs::remove_dir_all(dir);
        let mut cfg = DbConfig {
            sync_on_commit: false,
            buffer_pool_pages: 4096,
            group_commit: GroupCommitConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        };
        cfg.udf.enabled = enabled;
        cfg.udf.workers = workers;
        cfg.udf.poll = poll;
        if enabled {
            cfg.udf.launcher = Some(Arc::new(Launcher {
                executable: Some(bin.to_path_buf()),
            }) as Arc<dyn WorkerLauncher>);
        }
        Ok(Arc::new(Database::open(dir, cfg)?))
    }

    fn register_gross(db: &Database, rust_so: &[u8]) -> Result<()> {
        let mut spec = FunctionSpec::new(
            "gross",
            vec![DataType::Int64, DataType::Int64],
            DataType::Int64,
        );
        spec.immutable = true;
        db.create_function(&spec, rust_so)?;
        Ok(())
    }

    /// Snapshot of Linux `/proc/<pid>/schedstat` + `/proc/<pid>/status` context switches.
    #[derive(Debug, Default, Clone, Copy)]
    struct ProcMetrics {
        cpu_ns: u64,
        timeslices: u64,
        voluntary_ctxt: u64,
        nonvoluntary_ctxt: u64,
    }

    fn read_proc_metrics(pid: u32) -> Option<ProcMetrics> {
        let sched = std::fs::read_to_string(format!("/proc/{pid}/schedstat")).ok()?;
        let mut fields = sched.split_whitespace();
        let cpu_ns: u64 = fields.next()?.parse().ok()?;
        let _wait_ns: u64 = fields.next()?.parse().ok()?;
        let timeslices: u64 = fields.next()?.parse().ok()?;
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        let mut voluntary_ctxt = 0u64;
        let mut nonvoluntary_ctxt = 0u64;
        for line in status.lines() {
            if let Some(v) = line.strip_prefix("voluntary_ctxt_switches:") {
                voluntary_ctxt = v.trim().parse().unwrap_or(0);
            } else if let Some(v) = line.strip_prefix("nonvoluntary_ctxt_switches:") {
                nonvoluntary_ctxt = v.trim().parse().unwrap_or(0);
            }
        }
        Some(ProcMetrics {
            cpu_ns,
            timeslices,
            voluntary_ctxt,
            nonvoluntary_ctxt,
        })
    }

    fn child_worker_pids() -> Vec<u32> {
        let my_pid = std::process::id();
        let ppid_line = format!("PPid:\t{my_pid}");
        let mut pids = Vec::new();
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return pids;
        };
        for entry in entries.flatten() {
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let Ok(pid) = name.parse::<u32>() else {
                continue;
            };
            if let Ok(status) = std::fs::read_to_string(format!("/proc/{pid}/status"))
                && status.lines().any(|l| l.trim() == ppid_line)
            {
                pids.push(pid);
            }
        }
        pids.sort_unstable();
        pids
    }

    fn snapshot_children() -> BTreeMap<u32, ProcMetrics> {
        child_worker_pids()
            .into_iter()
            .filter_map(|pid| Some((pid, read_proc_metrics(pid)?)))
            .collect()
    }

    fn percentile(sorted: &[f64], p: f64) -> f64 {
        if sorted.is_empty() {
            return 0.0;
        }
        let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
        sorted[idx.min(sorted.len() - 1)]
    }

    fn summarize_us(samples: &mut [f64]) -> (f64, f64, f64) {
        samples.sort_by(|a, b| a.total_cmp(b));
        (
            percentile(samples, 0.50),
            percentile(samples, 0.95),
            percentile(samples, 0.99),
        )
    }

    fn bench_channel(worker_bin: &Path, rust_so: &[u8]) {
        println!("=== 1. Channel-only (fdb-udf-worker directly, `gross` / price) ===");
        let launcher = Launcher {
            executable: Some(worker_bin.to_path_buf()),
        };

        // Cold start latency
        let mut starts = Vec::with_capacity(15);
        for _ in 0..15 {
            let t0 = Instant::now();
            let w = Worker::start(
                &launcher,
                rust_so,
                "gross",
                WorkerConfig {
                    output: Kind::Int64,
                    ..WorkerConfig::default()
                },
                &|| false,
            )
            .unwrap();
            starts.push(t0.elapsed().as_secs_f64() * 1e6);
            drop(w);
        }
        let (med, p95, p99) = summarize_us(&mut starts);
        println!(
            "  cold start (15 starts):              median={med:7.1} us  p95={p95:7.1} us  p99={p99:7.1} us"
        );

        for (label, poll) in [
            ("poll=10us", Duration::from_micros(10)),
            ("poll=0   ", Duration::ZERO),
        ] {
            let mut w = Worker::start(
                &launcher,
                rust_so,
                "gross",
                WorkerConfig {
                    poll,
                    output: Kind::Int64,
                    ..WorkerConfig::default()
                },
                &|| false,
            )
            .unwrap();

            // 1-row steady state
            let net1 = 1000i64.to_le_bytes();
            let pct1 = 19i64.to_le_bytes();
            let in1 = [
                Input {
                    kind: Kind::Int64,
                    values: &net1,
                    offsets: &[],
                },
                Input {
                    kind: Kind::Int64,
                    values: &pct1,
                    offsets: &[],
                },
            ];
            for _ in 0..2000 {
                let _ = w.call(1, &in1, false, &|| false).unwrap();
            }
            let rounds = 21usize;
            let inner = 10_000usize;
            let mut one_row = Vec::with_capacity(rounds);
            for _ in 0..rounds {
                let t0 = Instant::now();
                for _ in 0..inner {
                    let _ = w.call(1, &in1, false, &|| false).unwrap();
                }
                one_row.push((t0.elapsed().as_secs_f64() * 1e6) / inner as f64);
            }
            let (med, p95, p99) = summarize_us(&mut one_row);
            println!(
                "  1-row steady ({label}, 21x10000):  median={med:7.3} us  p95={p95:7.3} us  p99={p99:7.3} us"
            );

            // Wake from sleep (2 ms pause)
            let mut wakes = Vec::with_capacity(100);
            for _ in 0..100 {
                std::thread::sleep(Duration::from_millis(2));
                let t0 = Instant::now();
                let _ = w.call(1, &in1, false, &|| false).unwrap();
                wakes.push(t0.elapsed().as_secs_f64() * 1e6);
            }
            let (med, p95, p99) = summarize_us(&mut wakes);
            println!(
                "  1-row wake   ({label}, 100x2ms):   median={med:7.2} us  p95={p95:7.2} us  p99={p99:7.2} us"
            );

            // 4,096-row batch
            let mut net4k = Vec::with_capacity(4096 * 8);
            let mut pct4k = Vec::with_capacity(4096 * 8);
            for i in 0..4096i64 {
                net4k.extend_from_slice(&(100 + i).to_le_bytes());
                pct4k.extend_from_slice(&(i % 25).to_le_bytes());
            }
            let in4k = [
                Input {
                    kind: Kind::Int64,
                    values: &net4k,
                    offsets: &[],
                },
                Input {
                    kind: Kind::Int64,
                    values: &pct4k,
                    offsets: &[],
                },
            ];
            for _ in 0..50 {
                let _ = w.call(4096, &in4k, false, &|| false).unwrap();
            }
            let mut b4k = Vec::with_capacity(rounds);
            let b_inner = 200usize;
            for _ in 0..rounds {
                let t0 = Instant::now();
                for _ in 0..b_inner {
                    let _ = w.call(4096, &in4k, false, &|| false).unwrap();
                }
                let ns_per_row = (t0.elapsed().as_secs_f64() * 1e9) / (b_inner as f64 * 4096.0);
                b4k.push(ns_per_row);
            }
            let (med, p95, p99) = summarize_us(&mut b4k);
            println!(
                "  4096-row     ({label}, 21x200):    median={med:7.2} ns/row  p95={p95:6.2}  p99={p99:6.2}"
            );
        }
        println!();
    }

    fn make_callable(
        db: &Database,
        name: &str,
        rust_so: &[u8],
    ) -> (UdfCallable, FunctionId, Arc<fdb::exec::udf::ResolvedUdf>) {
        let info = db
            .list_functions()
            .into_iter()
            .find(|f| f.name == name)
            .unwrap();
        let def = Arc::new(UdfDefinition {
            id: info.id,
            name: Arc::from(info.name.as_str()),
            export: Arc::from(info.export.as_str()),
            signature: Signature::new(&info.parameters, info.return_type).unwrap(),
            immutable: info.immutable,
            memory: info.memory,
            timeout: info.timeout,
            code: Arc::from(rust_so),
        });
        let fid = def.id;
        let key = WorkerKey {
            instance_id: 1,
            function_id: fid,
            effective: fdb::udf::Principal::Host,
            invoker: fdb::udf::Principal::Host,
            rights_generation: 0,
        };
        let callable = UdfCallable::new(db.udf_runtime().clone(), key, Arc::clone(&def));
        let resolved =
            Arc::new(UdfCallable::new(db.udf_runtime().clone(), key, def).into_resolved());
        (callable, fid, resolved)
    }

    fn bench_calls(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 2. Integrated 1-row calls inside fdb (`gross` / price) ===");
        for (label, poll) in [
            ("poll=10us", Duration::from_micros(10)),
            ("poll=0   ", Duration::ZERO),
        ] {
            let db = open_db(&dir.join(label.trim()), true, 2, poll, worker_bin)?;
            register_gross(&db, rust_so)?;
            let (callable, _fid, resolved) = make_callable(&db, "gross", rust_so);
            let a0 = ColumnarValue::Array(Arc::new(Int64Array::from(vec![1000i64])));
            let a1 = ColumnarValue::Array(Arc::new(Int64Array::from(vec![19i64])));
            let args = [a0, a1];

            // Cold first call inside fdb
            let t_cold = Instant::now();
            let _ = callable.call_with_options(
                UdfBatch {
                    function: &resolved,
                    rows: 1,
                    arguments: &args,
                    active: ActiveRows::All,
                },
                CallOptions::default(),
            )?;
            let cold_us = t_cold.elapsed().as_secs_f64() * 1e6;

            // Steady-state consecutive 1-row calls via UdfRuntime::call (`last_use=false` vs `true`)
            for last_use in [false, true] {
                for _ in 0..1000 {
                    let _ = callable.call_with_options(
                        UdfBatch {
                            function: &resolved,
                            rows: 1,
                            arguments: &args,
                            active: ActiveRows::All,
                        },
                        CallOptions {
                            last_use,
                            deadline: None,
                            retry_on_worker_fault: false,
                        },
                    )?;
                }
                let rounds = 21usize;
                let inner = if last_use { 500 } else { 5_000 };
                let mut samples = Vec::with_capacity(rounds);
                for _ in 0..rounds {
                    let t0 = Instant::now();
                    for _ in 0..inner {
                        let _ = callable.call_with_options(
                            UdfBatch {
                                function: &resolved,
                                rows: 1,
                                arguments: &args,
                                active: ActiveRows::All,
                            },
                            CallOptions {
                                last_use,
                                deadline: None,
                                retry_on_worker_fault: false,
                            },
                        )?;
                    }
                    samples.push((t0.elapsed().as_secs_f64() * 1e6) / inner as f64);
                }
                let (med, p95, p99) = summarize_us(&mut samples);
                println!(
                    "  runtime 1-row ({label}, last_use={last_use:<5}): median={med:7.3} us  p95={p95:7.3} us  p99={p99:7.3} us  (cold={cold_us:.1} us)"
                );
            }

            // Wake from sleep inside fdb (2 ms pause)
            let mut wakes = Vec::with_capacity(80);
            for _ in 0..80 {
                std::thread::sleep(Duration::from_millis(2));
                let t0 = Instant::now();
                let _ = callable.call_with_options(
                    UdfBatch {
                        function: &resolved,
                        rows: 1,
                        arguments: &args,
                        active: ActiveRows::All,
                    },
                    CallOptions {
                        last_use: true,
                        deadline: None,
                        retry_on_worker_fault: false,
                    },
                )?;
                wakes.push(t0.elapsed().as_secs_f64() * 1e6);
            }
            let (med, p95, p99) = summarize_us(&mut wakes);
            println!(
                "  runtime wake  ({label}, 80x2ms):        median={med:7.2} us  p95={p95:7.2} us  p99={p99:7.2} us"
            );

            // End-to-end prepared SQL 1-row `SELECT gross($1, $2)`
            let mut s = SqlSession::new(Arc::clone(&db));
            let stmt = s.prepare("SELECT gross($1, $2)")?;
            let params = [Value::Int64(1000), Value::Int64(19)];
            for _ in 0..500 {
                let _ = s.execute_prepared(&stmt, &params)?;
            }
            let mut sql_samples = Vec::with_capacity(21);
            for _ in 0..21 {
                let t0 = Instant::now();
                for _ in 0..200 {
                    let _ = s.execute_prepared(&stmt, &params)?;
                }
                sql_samples.push((t0.elapsed().as_secs_f64() * 1e6) / 200.0);
            }
            let (med, p95, p99) = summarize_us(&mut sql_samples);
            println!(
                "  SQL prepared  ({label}, 21x200):        median={med:7.2} us  p95={p95:7.2} us  p99={p99:7.2} us"
            );
        }
        println!();
        Ok(())
    }

    fn bench_batch(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 3. Integrated 4,096-row `price` (`gross`), dense & sparse selections ===");
        let net_vals: Vec<i64> = (0..4096).map(|i| 100 + i).collect();
        let pct_vals: Vec<i64> = (0..4096).map(|i| i % 25).collect();
        let a0 = ColumnarValue::Array(Arc::new(Int64Array::from(net_vals.clone())));
        let a1 = ColumnarValue::Array(Arc::new(Int64Array::from(pct_vals.clone())));
        let args = [a0, a1];

        let sel_2047: Vec<u32> = (0..4096u32).filter(|i| i % 2 == 0).take(2047).collect();
        let sel_413: Vec<u32> = (0..4096u32).filter(|i| i % 10 == 0).take(413).collect();
        let sel_43: Vec<u32> = (0..4096u32).filter(|i| i % 95 == 0).take(43).collect();

        for (label, poll) in [
            ("poll=10us", Duration::from_micros(10)),
            ("poll=0   ", Duration::ZERO),
        ] {
            let db = open_db(&dir.join(label.trim()), true, 2, poll, worker_bin)?;
            register_gross(&db, rust_so)?;
            let (callable, _fid, resolved) = make_callable(&db, "gross", rust_so);

            // Dense 4,096 + sparse selections via UdfRuntime::call (full Arrow pack + worker + Arrow copy!)
            let cases: [(&str, ActiveRows<'_>, usize); 4] = [
                ("dense 4096/4096", ActiveRows::All, 4096),
                ("sparse 2047/4096", ActiveRows::Selected(&sel_2047), 2047),
                ("sparse  413/4096", ActiveRows::Selected(&sel_413), 413),
                ("sparse   43/4096", ActiveRows::Selected(&sel_43), 43),
            ];
            for (cname, active, count) in cases {
                for _ in 0..30 {
                    let _ = callable.call_with_options(
                        UdfBatch {
                            function: &resolved,
                            rows: 4096,
                            arguments: &args,
                            active,
                        },
                        CallOptions::default(),
                    )?;
                }
                let rounds = 21usize;
                let inner = 200usize;
                let mut us_batch = Vec::with_capacity(rounds);
                for _ in 0..rounds {
                    let t0 = Instant::now();
                    for _ in 0..inner {
                        let _ = callable.call_with_options(
                            UdfBatch {
                                function: &resolved,
                                rows: 4096,
                                arguments: &args,
                                active,
                            },
                            CallOptions::default(),
                        )?;
                    }
                    us_batch.push((t0.elapsed().as_secs_f64() * 1e6) / inner as f64);
                }
                let (med, p95, p99) = summarize_us(&mut us_batch);
                let ns_per_sel = (med * 1000.0) / count as f64;
                let ns_per_total = (med * 1000.0) / 4096.0;
                println!(
                    "  runtime {cname} ({label}): median={med:6.2} us/batch (p95={p95:6.2} p99={p99:6.2})  {ns_per_total:5.2} ns/4096row  {ns_per_sel:5.2} ns/active"
                );
            }

            // Full SQL scan + SUM(gross(net, pct)) over 4,096-row table (dense & sparse WHERE)
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE t4k (id BIGINT PRIMARY KEY, net BIGINT, pct BIGINT)")?;
            let tid = db.table_id("t4k")?;
            let mut txn = db.begin_txn();
            for i in 0..4096i64 {
                txn.insert(
                    tid,
                    vec![Value::Int64(i), Value::Int64(100 + i), Value::Int64(i % 25)],
                )?;
            }
            txn.commit()?;

            for (qlabel, sql) in [
                (
                    "SQL builtin 4096",
                    "SELECT SUM(net + net * pct / 100) FROM t4k",
                ),
                ("SQL gross   4096", "SELECT SUM(gross(net, pct)) FROM t4k"),
                (
                    "SQL gross   ~410",
                    "SELECT SUM(gross(net, pct)) FROM t4k WHERE id % 10 = 0",
                ),
                (
                    "SQL gross    ~43",
                    "SELECT SUM(gross(net, pct)) FROM t4k WHERE id % 95 = 0",
                ),
            ] {
                let stmt = s.prepare(sql)?;
                for _ in 0..10 {
                    let _ = s.execute_prepared(&stmt, &[])?;
                }
                let mut samples = Vec::with_capacity(21);
                for _ in 0..21 {
                    let t0 = Instant::now();
                    for _ in 0..50 {
                        let _ = s.execute_prepared(&stmt, &[])?;
                    }
                    samples.push((t0.elapsed().as_secs_f64() * 1e6) / 50.0);
                }
                let (med, p95, p99) = summarize_us(&mut samples);
                println!(
                    "  {qlabel} ({label}):        median={med:6.1} us  p95={p95:6.1} us  p99={p99:6.1} us"
                );
            }
        }
        println!();
        Ok(())
    }

    fn bench_commit(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 4. 1-row commit with 1 `price` materialized view vs matched baseline ===");

        // Matched baseline: same table + same REFRESH SYNC view using built-in arithmetic (no UDF)
        let base_med = {
            let db = open_db(
                &dir.join("base"),
                false,
                2,
                Duration::from_micros(10),
                worker_bin,
            )?;
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, net BIGINT, pct BIGINT)")?;
            s.execute(
                "CREATE MATERIALIZED VIEW mv_orders AS \
                 SELECT id, net + net * pct / 100 AS total FROM orders",
            )?;
            let tid = db.table_id("orders")?;
            let mut next_id = 1i64;
            for _ in 0..100 {
                let mut txn = db.begin_txn();
                txn.insert(
                    tid,
                    vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                )?;
                txn.commit()?;
                next_id += 1;
            }
            let mut samples = Vec::with_capacity(21);
            for _ in 0..21 {
                let t0 = Instant::now();
                for _ in 0..100 {
                    let mut txn = db.begin_txn();
                    txn.insert(
                        tid,
                        vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                    )?;
                    txn.commit()?;
                    next_id += 1;
                }
                samples.push((t0.elapsed().as_secs_f64() * 1e6) / 100.0);
            }
            let (med, p95, p99) = summarize_us(&mut samples);
            println!(
                "  matched baseline (builtin view):          median={med:6.2} us  p95={p95:6.2} us  p99={p99:6.2} us"
            );
            med
        };

        for (label, poll) in [
            ("poll=10us", Duration::from_micros(10)),
            ("poll=0   ", Duration::ZERO),
        ] {
            let db = open_db(&dir.join(label.trim()), true, 2, poll, worker_bin)?;
            register_gross(&db, rust_so)?;
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, net BIGINT, pct BIGINT)")?;
            s.execute(
                "CREATE MATERIALIZED VIEW mv_orders AS \
                 SELECT id, gross(net, pct) AS total FROM orders",
            )?;
            let tid = db.table_id("orders")?;
            let mut next_id = 1i64;
            for _ in 0..100 {
                let mut txn = db.begin_txn();
                txn.insert(
                    tid,
                    vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                )?;
                txn.commit()?;
                next_id += 1;
            }
            // Steady-state consecutive 1-row commits (automatically signals last_use=true on single view)
            let mut samples = Vec::with_capacity(21);
            for _ in 0..21 {
                let t0 = Instant::now();
                for _ in 0..100 {
                    let mut txn = db.begin_txn();
                    txn.insert(
                        tid,
                        vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                    )?;
                    txn.commit()?;
                    next_id += 1;
                }
                samples.push((t0.elapsed().as_secs_f64() * 1e6) / 100.0);
            }
            let (med, p95, p99) = summarize_us(&mut samples);
            println!(
                "  UDF view steady ({label}, last_use=true): median={med:6.2} us  p95={p95:6.2} us  p99={p99:6.2} us  (delta={:+.2} us)",
                med - base_med
            );

            // First call of a commit (after 2 ms pause so worker is sleeping, exercising pre_wake)
            let mut first_samples = Vec::with_capacity(60);
            for _ in 0..60 {
                std::thread::sleep(Duration::from_millis(2));
                let mut txn = db.begin_txn();
                txn.insert(
                    tid,
                    vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                )?;
                let t0 = Instant::now();
                txn.commit()?;
                first_samples.push(t0.elapsed().as_secs_f64() * 1e6);
                next_id += 1;
            }
            let (med, p95, p99) = summarize_us(&mut first_samples);
            println!(
                "  UDF view wake   ({label}, 60x2ms):        median={med:6.2} us  p95={p95:6.2} us  p99={p99:6.2} us  (delta={:+.2} us)",
                med - base_med
            );
        }
        println!();
        Ok(())
    }

    fn bench_periodic(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 5. Periodic 1 call/ms (combined host + worker CPU, 1,000 calls = 1 s) ===");
        let my_pid = std::process::id();
        for (label, poll, last_use) in [
            ("poll=10us last_use=false", Duration::from_micros(10), false),
            ("poll=10us last_use=true ", Duration::from_micros(10), true),
            ("poll=0    last_use=false", Duration::ZERO, false),
            ("poll=0    last_use=true ", Duration::ZERO, true),
        ] {
            let db = open_db(
                &dir.join(label.replace([' ', '='], "_")),
                true,
                2,
                poll,
                worker_bin,
            )?;
            register_gross(&db, rust_so)?;
            let (callable, _fid, resolved) = make_callable(&db, "gross", rust_so);
            let a0 = ColumnarValue::Array(Arc::new(Int64Array::from(vec![1000i64])));
            let a1 = ColumnarValue::Array(Arc::new(Int64Array::from(vec![19i64])));
            let args = [a0, a1];

            // Warm worker so it exists before snapshotting child PIDs.
            let _ = callable.call_with_options(
                UdfBatch {
                    function: &resolved,
                    rows: 1,
                    arguments: &args,
                    active: ActiveRows::All,
                },
                CallOptions {
                    last_use,
                    deadline: None,
                    retry_on_worker_fault: false,
                },
            )?;
            std::thread::sleep(Duration::from_millis(5));

            let host_before = read_proc_metrics(my_pid).unwrap();
            let kids_before = snapshot_children();
            let wall_start = Instant::now();
            let mut call_us = Vec::with_capacity(1000);
            for i in 1..=1000u64 {
                let target = wall_start + Duration::from_millis(i);
                let now = Instant::now();
                if target > now {
                    std::thread::sleep(target - now);
                }
                let t0 = Instant::now();
                let _ = callable.call_with_options(
                    UdfBatch {
                        function: &resolved,
                        rows: 1,
                        arguments: &args,
                        active: ActiveRows::All,
                    },
                    CallOptions {
                        last_use,
                        deadline: None,
                        retry_on_worker_fault: false,
                    },
                )?;
                call_us.push(t0.elapsed().as_secs_f64() * 1e6);
            }
            let wall_ns = wall_start.elapsed().as_nanos() as f64;
            let host_after = read_proc_metrics(my_pid).unwrap();
            let kids_after = snapshot_children();

            let host_cpu_ns = host_after.cpu_ns.saturating_sub(host_before.cpu_ns);
            let mut worker_cpu_ns = 0u64;
            let mut worker_wakes = 0u64;
            for (pid, after) in &kids_after {
                let before = kids_before.get(pid).copied().unwrap_or_default();
                worker_cpu_ns += after.cpu_ns.saturating_sub(before.cpu_ns);
                worker_wakes += after.voluntary_ctxt.saturating_sub(before.voluntary_ctxt);
            }
            let combined_pct = ((host_cpu_ns + worker_cpu_ns) as f64 / wall_ns) * 100.0;
            let (med, _p95, p99) = summarize_us(&mut call_us);
            println!(
                "  {label}: host={:5.2}ms worker={:5.2}ms combined={:5.2}% core  wakes={worker_wakes:4}  call_med={med:5.2}us p99={p99:6.2}us",
                host_cpu_ns as f64 / 1e6,
                worker_cpu_ns as f64 / 1e6,
                combined_pct,
            );
        }
        println!();
        Ok(())
    }

    fn bench_idle(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 6. Idle worker (no calls for 2,000 ms before retirement) ===");
        let db = open_db(dir, true, 2, Duration::from_micros(10), worker_bin)?;
        register_gross(&db, rust_so)?;
        let (callable, _fid, resolved) = make_callable(&db, "gross", rust_so);
        let a0 = ColumnarValue::Array(Arc::new(Int64Array::from(vec![1000i64])));
        let a1 = ColumnarValue::Array(Arc::new(Int64Array::from(vec![19i64])));
        let args = [a0, a1];
        let _ = callable.call_with_options(
            UdfBatch {
                function: &resolved,
                rows: 1,
                arguments: &args,
                active: ActiveRows::All,
            },
            CallOptions::default(),
        )?;
        // Wait 20 ms for worker's bounded poll window to finish and enter `futex` sleep.
        std::thread::sleep(Duration::from_millis(20));

        let before = snapshot_children();
        assert_eq!(
            before.len(),
            1,
            "expected 1 live idle worker, found {}",
            before.len()
        );
        std::thread::sleep(Duration::from_millis(2000));
        let after = snapshot_children();
        assert_eq!(
            after.len(),
            1,
            "worker retired prematurely during 2s idle window"
        );

        let (pid, b) = before.into_iter().next().unwrap();
        let a = after[&pid];
        let cpu_ns = a.cpu_ns.saturating_sub(b.cpu_ns);
        let slices = a.timeslices.saturating_sub(b.timeslices);
        let vol = a.voluntary_ctxt.saturating_sub(b.voluntary_ctxt);
        let nonvol = a.nonvoluntary_ctxt.saturating_sub(b.nonvoluntary_ctxt);
        println!(
            "  worker pid={pid} over 2000ms idle: cpu_ns={cpu_ns}  timeslices={slices}  vol_ctxt={vol}  nonvol_ctxt={nonvol}"
        );
        println!();
        Ok(())
    }

    fn bench_zero(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 7. Zero-activity check (NU-28: disabled & enabled-empty) ===");
        // Populate a catalog first, then close.
        let pop_dir = dir.join("populated");
        {
            let db = open_db(&pop_dir, true, 2, Duration::from_micros(10), worker_bin)?;
            register_gross(&db, rust_so)?;
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT)")?;
            s.execute("INSERT INTO t VALUES (1, 10)")?;
            db.checkpoint()?;
        }

        for (label, path, enabled) in [
            ("disabled + populated", pop_dir, false),
            ("disabled + empty    ", dir.join("dis_empty"), false),
            ("enabled  + empty    ", dir.join("en_empty"), true),
        ] {
            let mut cfg = DbConfig {
                sync_on_commit: false,
                ..Default::default()
            };
            cfg.udf.enabled = enabled;
            let db = Arc::new(Database::open(&path, cfg)?);
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("SELECT 1 + 2")?;
            let act = db.udf_runtime().runtime_activity();
            let kids = child_worker_pids().len();
            let threads = db.udf_runtime().has_pool_threads();
            assert_eq!(act, UdfRuntimeActivity::default(), "{label}: {act:?}");
            assert_eq!(kids, 0, "{label}: unexpected worker child process");
            assert!(!threads, "{label}: unexpected pool threads");
            println!("  {label}: workers={kids} pool_threads={threads} activity={act:?}");
        }
        println!();
        Ok(())
    }

    fn bench_contention(dir: &Path, worker_bin: &Path, rust_so: &[u8]) -> Result<()> {
        println!("=== 8. Multi-thread contention (4 threads x 200 batches of 4,096 rows) ===");
        let net_vals: Vec<i64> = (0..4096).map(|i| 100 + i).collect();
        let pct_vals: Vec<i64> = (0..4096).map(|i| i % 25).collect();
        let a0 = Arc::new(Int64Array::from(net_vals));
        let a1 = Arc::new(Int64Array::from(pct_vals));

        for workers in [1usize, 2, 4] {
            let db = open_db(
                &dir.join(format!("w{workers}")),
                true,
                workers,
                Duration::from_micros(10),
                worker_bin,
            )?;
            register_gross(&db, rust_so)?;
            let (callable, _fid, resolved) = make_callable(&db, "gross", rust_so);
            let callable = Arc::new(callable);
            let barrier = Arc::new(Barrier::new(4));
            let t_all = Instant::now();
            let mut handles = Vec::new();
            for _ in 0..4 {
                let c = Arc::clone(&callable);
                let r = Arc::clone(&resolved);
                let x = Arc::clone(&a0);
                let y = Arc::clone(&a1);
                let b = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    let args = [ColumnarValue::Array(x), ColumnarValue::Array(y)];
                    b.wait();
                    let mut lat = Vec::with_capacity(200);
                    for _ in 0..200 {
                        let t0 = Instant::now();
                        let _ = c
                            .call_with_options(
                                UdfBatch {
                                    function: &r,
                                    rows: 4096,
                                    arguments: &args,
                                    active: ActiveRows::All,
                                },
                                CallOptions::default(),
                            )
                            .unwrap();
                        lat.push(t0.elapsed().as_secs_f64() * 1e6);
                    }
                    lat
                }));
            }
            let mut all_lat = Vec::with_capacity(800);
            for h in handles {
                all_lat.extend(h.join().unwrap());
            }
            let wall_ms = t_all.elapsed().as_secs_f64() * 1000.0;
            let stats = db.stats().udf;
            let (med, _p95, p99) = summarize_us(&mut all_lat);
            let mrows_s = (800.0 * 4096.0) / (wall_ms * 1000.0);
            println!(
                "  workers={workers} (4 threads): wall={wall_ms:6.2}ms  {mrows_s:6.1} Mrows/s  batch_med={med:6.1}us p99={p99:7.1}us  wait={:.2}ms starts={}",
                stats.wait_time.as_secs_f64() * 1000.0,
                stats.starts
            );
        }
        println!();
        Ok(())
    }

    fn bench_baseline(dir: &Path) -> Result<()> {
        println!("=== 9. Non-UDF queries & commits (for baseline comparison vs 2cdef81) ===");
        for (label, enabled) in [("udf.enabled=false", false), ("udf.enabled=true ", true)] {
            let db = open_db(
                &dir.join(if enabled { "en" } else { "dis" }),
                enabled,
                2,
                Duration::from_micros(10),
                Path::new("/nonexistent"),
            )?;
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE t4k (id BIGINT PRIMARY KEY, net BIGINT, pct BIGINT)")?;
            let tid = db.table_id("t4k")?;
            let mut txn = db.begin_txn();
            for i in 0..4096i64 {
                txn.insert(
                    tid,
                    vec![Value::Int64(i), Value::Int64(100 + i), Value::Int64(i % 25)],
                )?;
            }
            txn.commit()?;
            let stmt = s.prepare("SELECT SUM(net + net * pct / 100) FROM t4k")?;
            for _ in 0..20 {
                let _ = s.execute_prepared(&stmt, &[])?;
            }
            let mut q_samples = Vec::with_capacity(21);
            for _ in 0..21 {
                let t0 = Instant::now();
                for _ in 0..100 {
                    let _ = s.execute_prepared(&stmt, &[])?;
                }
                q_samples.push((t0.elapsed().as_secs_f64() * 1e6) / 100.0);
            }
            let (qmed, _qp95, qp99) = summarize_us(&mut q_samples);

            s.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, net BIGINT, pct BIGINT)")?;
            s.execute(
                "CREATE MATERIALIZED VIEW mv_orders AS \
                 SELECT id, net + net * pct / 100 AS total FROM orders",
            )?;
            let oid = db.table_id("orders")?;
            let mut next_id = 1i64;
            for _ in 0..100 {
                let mut txn = db.begin_txn();
                txn.insert(
                    oid,
                    vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                )?;
                txn.commit()?;
                next_id += 1;
            }
            let mut c_samples = Vec::with_capacity(21);
            for _ in 0..21 {
                let t0 = Instant::now();
                for _ in 0..100 {
                    let mut txn = db.begin_txn();
                    txn.insert(
                        oid,
                        vec![Value::Int64(next_id), Value::Int64(1000), Value::Int64(19)],
                    )?;
                    txn.commit()?;
                    next_id += 1;
                }
                c_samples.push((t0.elapsed().as_secs_f64() * 1e6) / 100.0);
            }
            let (cmed, _cp95, cp99) = summarize_us(&mut c_samples);
            assert_eq!(
                db.udf_runtime().runtime_activity(),
                UdfRuntimeActivity::default()
            );
            println!(
                "  {label}: query_4096 med={qmed:6.1}us p99={qp99:6.1}us | commit_1row+mv med={cmed:5.2}us p99={cp99:5.2}us"
            );
        }
        println!();
        Ok(())
    }
}
