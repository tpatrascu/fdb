#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use fdb_udf_worker::*;
use std::path::Path;
use std::process::Command;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

fn launcher() -> Launcher {
    Launcher {
        executable: Some(env!("CARGO_BIN_EXE_fdb-udf-worker").into()),
    }
}

struct Fixtures {
    rust: Vec<u8>,
    c: Vec<u8>,
}
fn files() -> &'static Fixtures {
    static FILES: OnceLock<Fixtures> = OnceLock::new();
    FILES.get_or_init(|| {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../fdb-udf/fixtures/build.sh");
        let out = std::env::temp_dir().join(format!("fdb-channel-{}", std::process::id()));
        std::fs::create_dir(&out).unwrap();
        assert!(
            Command::new("sh")
                .arg(path)
                .arg(&out)
                .status()
                .unwrap()
                .success()
        );
        let files = Fixtures {
            rust: std::fs::read(out.join("rust.so")).unwrap(),
            c: std::fs::read(out.join("c.so")).unwrap(),
        };
        std::fs::remove_dir_all(out).unwrap();
        files
    })
}

fn start(file: &[u8], name: &str, config: Config) -> Worker {
    Worker::start(&launcher(), file, name, config, &|| false)
        .expect("requires all NU-2 platform protections")
}
fn fixed(kind: Kind, values: &[u8]) -> Input<'_> {
    Input {
        kind,
        values,
        offsets: &[],
    }
}

#[test]
fn validate_without_calling_and_distinguish_launch_errors() {
    let validate = |launcher: &Launcher, file: &[u8], name: &str| {
        Worker::validate(launcher, file, name, Config::default(), &|| false)
    };
    let absent = Launcher {
        executable: Some("/no/such/fdb-udf-worker".into()),
    };
    assert_eq!(
        validate(&absent, b"opaque", "gross"),
        Err(Error::UdfUnavailable)
    );
    let launcher = launcher();
    assert_eq!(
        validate(&launcher, b"opaque", "gross"),
        Err(Error::InvalidFunction)
    );
    assert_eq!(
        validate(&launcher, &files().rust, "absent"),
        Err(Error::MissingExport)
    );
    validate(&launcher, &files().rust, "gross").unwrap();
    validate(&launcher, &files().c, "positive").unwrap();
}

#[test]
fn dense_across_wrap_reuse_and_last_use() {
    let net: Vec<_> = (0..4096i64).flat_map(i64::to_le_bytes).collect();
    let pct = 100i64.to_le_bytes().repeat(4096);
    for poll in [Duration::ZERO, Duration::from_micros(10)] {
        let mut worker = start(
            &files().rust,
            "gross",
            Config {
                poll,
                ..Default::default()
            },
        );
        worker.pre_wake().unwrap();
        worker.pre_wake().unwrap();
        for n in [0, 1, 511, 512, 513, 2048, 2049, 4096, 1] {
            let args = [
                fixed(Kind::Int64, &net[..n * 8]),
                fixed(Kind::Int64, &pct[..n * 8]),
            ];
            let out = worker.call(n, &args, n % 2 == 1, &|| false).unwrap();
            assert_eq!(out.nulls, vec![0; n]);
            let expected: Vec<_> = (0..n as i64).flat_map(|x| (x * 2).to_le_bytes()).collect();
            assert_eq!(out.values, expected);
        }
    }
}

#[test]
fn pre_wake_does_not_invoke_and_zeroed_nulls_survive_reuse() {
    let mut counter = start(&files().c, "calls", Config::default());
    for i in 1..=12i64 {
        counter.pre_wake().unwrap();
        assert_eq!(
            counter.call(1, &[], true, &|| false).unwrap().values,
            i.to_le_bytes()
        );
    }
    let mut w = start(&files().c, "positive", Config::default());
    for i in 0..8 {
        let v = if i < 4 { 0i64 } else { 42 };
        let out = w
            .call(1, &[fixed(Kind::Int64, &v.to_le_bytes())], false, &|| false)
            .unwrap();
        assert_eq!(out.nulls, [u8::from(i < 4)]);
        assert_eq!(out.values, v.to_le_bytes());
    }
}

#[test]
fn variable_input_splits_by_bytes_and_rebases_offsets() {
    let mut worker = start(
        &files().rust,
        "copy_bytes",
        Config {
            output: Kind::Bytes,
            timeout: Duration::from_secs(3),
            ..Default::default()
        },
    );
    let mut data = vec![255; MAX_BYTES + 1];
    let oversized = [Input {
        kind: Kind::Bytes,
        values: &data,
        offsets: &[0, MAX_BYTES as u32 + 1],
    }];
    assert_eq!(
        worker.call(1, &oversized, true, &|| false),
        Err(Error::InputTooLarge)
    );
    data[MAX_BYTES] = 0;
    let offsets = [0, MAX_BYTES as u32, MAX_BYTES as u32, MAX_BYTES as u32 + 1];
    let args = [Input {
        kind: Kind::Bytes,
        values: &data,
        offsets: &offsets,
    }];
    let out = worker.call(3, &args, true, &|| false).unwrap();
    assert_eq!(out.offsets, [0, MAX_BYTES, MAX_BYTES, MAX_BYTES + 1]);
    assert!(data == out.values);
}

#[test]
fn text_and_nulls_and_first_row_over_capacity() {
    let mut w = start(
        &files().rust,
        "label",
        Config {
            output: Kind::Text,
            capacity: 2,
            ..Default::default()
        },
    );
    let text = Input {
        kind: Kind::Text,
        values: "xé".as_bytes(),
        offsets: &[0, 0, 1, 3],
    };
    let out = w
        .call(3, &[text, fixed(Kind::Bool, &[1, 0, 1])], false, &|| false)
        .unwrap();
    assert_eq!(out.offsets, [0, 0, 0, 2]);
    assert_eq!(out.values, "é".as_bytes());
    assert_eq!(out.nulls, [0, 1, 0]);
    assert_eq!(
        w.call(3, &[text, fixed(Kind::Bool, &[1, 1, 1])], true, &|| false),
        Err(Error::Failed(2))
    );
}

#[test]
fn malformed_results_and_null_payloads() {
    let mut w = start(
        &files().c,
        "bad_bool",
        Config {
            output: Kind::Bool,
            ..Default::default()
        },
    );
    let result = w
        .call(1, &[fixed(Kind::Bool, &[1])], false, &|| false)
        .unwrap();
    assert_eq!(result.values, [0]);
    assert_eq!(result.nulls, [1]);
    assert_eq!(
        w.call(1, &[fixed(Kind::Bool, &[0])], true, &|| false),
        Err(Error::InvalidOutput)
    );
    let mut w = start(
        &files().c,
        "bad_offsets",
        Config {
            output: Kind::Bytes,
            capacity: 4,
            ..Default::default()
        },
    );
    assert_eq!(w.call(1, &[], true, &|| false), Err(Error::InvalidOutput));
    let mut w = start(
        &files().c,
        "echo",
        Config {
            output: Kind::Text,
            capacity: 4,
            ..Default::default()
        },
    );
    let arg = Input {
        kind: Kind::Bytes,
        values: &[255],
        offsets: &[0, 1],
    };
    assert_eq!(
        w.call(1, &[arg], true, &|| false),
        Err(Error::InvalidOutput)
    );
}

#[test]
fn canonical_nan_but_preserve_both_zeroes() {
    let mut w = start(
        &files().c,
        "bits",
        Config {
            output: Kind::Float64,
            ..Default::default()
        },
    );
    let bits = [0x7ff0000000000001u64, 1 << 63, 0, 0xffffffffffffffff];
    let data: Vec<_> = bits.into_iter().flat_map(u64::to_le_bytes).collect();
    let out = w
        .call(4, &[fixed(Kind::UInt64, &data)], true, &|| false)
        .unwrap();
    let expected: Vec<_> = [f64::NAN, -0., 0., f64::NAN]
        .into_iter()
        .flat_map(f64::to_le_bytes)
        .collect();
    assert_eq!(out.values, expected);
}

#[test]
fn failure_and_cancellation_discard_four_published_parts() {
    let mut w = start(
        &files().rust,
        "checked",
        Config {
            output: Kind::Int32,
            ..Default::default()
        },
    );
    let mut data = vec![0; 4 * 2048];
    data[513 * 4..514 * 4].copy_from_slice(&(-1i32).to_le_bytes());
    let args = [fixed(Kind::Int32, &data)];
    assert_eq!(
        w.call(2048, &args, true, &|| false),
        Err(Error::Failed(513))
    );
    assert_eq!(w.call(2048, &args, true, &|| false), Err(Error::Crash));
    // A clean call of eight parts wraps the ring once. Sweep cancellation
    // through the initial check, eight publications, eight receives and the
    // final check. A delayed response may add extra wait checks.
    let values = vec![0; 4 * 4096];
    let args = [fixed(Kind::Int32, &values)];
    for at in 1..=18 {
        let mut w = start(
            &files().rust,
            "checked",
            Config {
                output: Kind::Int32,
                ..Default::default()
            },
        );
        let checks = std::cell::Cell::new(0);
        assert_eq!(
            w.call(4096, &args, true, &|| {
                checks.set(checks.get() + 1);
                checks.get() == at
            }),
            Err(Error::Cancelled),
            "cancellation check {at}"
        );
        if at == 1 {
            assert!(w.call(4096, &args, true, &|| false).is_ok());
        } else {
            assert_eq!(w.call(4096, &args, true, &|| false), Err(Error::Crash));
        }
    }
}

#[test]
fn startup_deadline_and_cancellation_are_bounded() {
    let start_time = Instant::now();
    let config = Config {
        startup_timeout: Duration::ZERO,
        ..Default::default()
    };
    assert_eq!(
        Worker::validate(&launcher(), b"x", "x", config, &|| false),
        Err(Error::Timeout)
    );
    assert!(start_time.elapsed() < Duration::from_secs(2));
    assert_eq!(
        Worker::validate(&launcher(), b"x", "x", Config::default(), &|| true),
        Err(Error::Cancelled)
    );
}

#[test]
#[ignore = "local release channel measurement with source-built Rust fixture"]
fn channel_measurement() {
    // Pin only this measurement thread. The child inherits its affinity
    // at spawn, before this thread switches to the other selected CPU.
    let mut allowed = Vec::new();
    let size = size_of::<libc::cpu_set_t>();
    // SAFETY: the kernel fills an initialized, correctly sized CPU set.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        assert_eq!(libc::sched_getaffinity(0, size, &mut set), 0);
        for id in 0..libc::CPU_SETSIZE as usize {
            if libc::CPU_ISSET(id, &set) {
                allowed.push(id);
            }
        }
    }
    assert!(allowed.len() >= 2);
    let pin = |cpu| {
        // SAFETY: cpu came from sched_getaffinity for this thread.
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_SET(cpu, &mut set);
            assert_eq!(libc::sched_setaffinity(0, size, &set), 0);
        }
    };
    println!("host={} worker={}", allowed[0], allowed[1]);
    let n = 4096;
    let net = 100i64.to_le_bytes().repeat(n);
    let pct = 20i64.to_le_bytes().repeat(n);
    for poll in [Duration::ZERO, Duration::from_micros(10)] {
        observe_worker_poll(poll, &pin, &allowed);
        pin(allowed[1]);
        let mut w = start(
            &files().rust,
            "gross",
            Config {
                poll,
                ..Default::default()
            },
        );
        pin(allowed[0]);
        for (rows, count) in [(1, 10000), (n, 1000)] {
            let inputs = [
                fixed(Kind::Int64, &net[..rows * 8]),
                fixed(Kind::Int64, &pct[..rows * 8]),
            ];
            let mut runs = Vec::new();
            for _ in 0..5 {
                let t = Instant::now();
                for _ in 0..count {
                    let output = w.call(rows, &inputs, false, &|| false).unwrap();
                    assert_eq!(output.values[..8], 120i64.to_le_bytes());
                    std::hint::black_box(output);
                }
                runs.push(t.elapsed().as_nanos() as f64 / (count * rows) as f64);
            }
            runs.sort_by(f64::total_cmp);
            println!("poll={poll:?} rows={rows} count={count} ns/row={runs:.2?}");
        }
    }
}

// Observe the actual confined worker from outside. A pre-wake replies and
// then polls the next ticket. Time from observing that reply to observing
// the next sleep announcement. This includes observation jitter on the host.
fn observe_worker_poll(poll: Duration, pin: &dyn Fn(usize), allowed: &[usize]) {
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicPtr, Ordering};
    use wire::{FIRST, Ring};

    #[derive(Default)]
    struct Probe(AtomicPtr<Ring>);
    impl WorkerLauncher for Probe {
        fn launch(&self, h: WorkerHandles) -> Result<Box<dyn WorkerProcess>> {
            // SAFETY: fresh sealed result ring from the trusted host. Keep
            // a read-only page-aligned mapping solely for atomic observations.
            let p = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    size_of::<Ring>(),
                    libc::PROT_READ,
                    libc::MAP_SHARED,
                    h.results.as_raw_fd(),
                    0,
                )
            };
            assert_ne!(p, libc::MAP_FAILED);
            assert!(!p.is_null());
            self.0.store(p.cast(), Ordering::Release);
            launcher().launch(h)
        }
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            let p = *self.0.get_mut();
            if !p.is_null() {
                // SAFETY: the single mapping remains live until this drop.
                unsafe {
                    libc::munmap(p.cast(), size_of::<Ring>());
                }
            }
        }
    }

    pin(allowed[1]);
    let probe = Probe::default();
    let config = Config {
        poll,
        ..Default::default()
    };
    let mut w = Worker::start(&probe, &files().c, "calls", config, &|| false).unwrap();
    pin(allowed[0]);
    // SAFETY: the probe owns the aligned mapping through this loop.
    // NU-12: read only sequence and waiting through atomics, no payload.
    let results = unsafe { &*probe.0.load(Ordering::Acquire) };
    let mut samples = Vec::with_capacity(10000);
    for i in 0..10000 {
        let ticket = FIRST.wrapping_add(i);
        let reply = results.slot(ticket);
        let next = results.slot(ticket.wrapping_add(1));
        let deadline = Instant::now() + Duration::from_secs(1);
        w.pre_wake().unwrap();
        while !reply.ready(ticket) {
            assert!(Instant::now() < deadline);
            std::hint::spin_loop();
        }
        let start = Instant::now();
        while next.waiting.load(Ordering::Acquire) == 0 {
            assert!(Instant::now() < deadline);
            std::hint::spin_loop();
        }
        samples.push(start.elapsed().as_nanos());
        w.call(0, &[], false, &|| false).unwrap();
    }
    samples.sort_unstable();
    println!(
        "worker poll={poll:?} min={} median={} p99={} max={} ns over_10us={}",
        samples[0],
        samples[5000],
        samples[9900],
        samples[9999],
        samples.iter().filter(|&&n| n > 10000).count()
    );
}

#[test]
fn parent_thread_loss_terminates_the_worker() {
    // The test process remains alive. The thread which actually spawned
    // the worker goes away before its channel is used.
    let mut worker = std::thread::spawn(|| start(&files().c, "calls", Config::default()))
        .join()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match worker.call(1, &[], true, &|| false) {
            Err(Error::Crash) => break,
            Ok(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(1)),
            other => panic!("expected parent-death termination, got {other:?}"),
        }
    }
}

#[test]
fn descriptor_collisions_are_resolved_in_a_disposable_host() {
    const CHILD: &str = "FDB_TEST_CLOSED_STDIO";
    if std::env::var_os(CHILD).is_some() {
        let file = &files().c;
        // SAFETY: this test runs alone in a disposable process. Close
        // standard descriptors so the next three memfds occupy 0..=2.
        unsafe {
            for fd in 0..3 {
                libc::close(fd);
            }
        }
        let mut w = start(file, "calls", Config::default());
        let reply = w.call(1, &[], true, &|| false).unwrap();
        assert_eq!(reply.values, 1i64.to_le_bytes());
        return;
    }
    let status = Command::new(std::env::current_exe().unwrap())
        .env(CHILD, "1")
        .args([
            "--exact",
            "descriptor_collisions_are_resolved_in_a_disposable_host",
        ])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn scratch_reset_and_mixed_signature_use_real_worker() {
    let mut w = start(
        &files().rust,
        "reserve",
        Config {
            output: Kind::Bool,
            ..Default::default()
        },
    );
    let data: Vec<_> = [10u64 << 20, 10 << 20]
        .into_iter()
        .flat_map(u64::to_le_bytes)
        .collect();
    for _ in 0..2 {
        assert_eq!(
            w.call(2, &[fixed(Kind::UInt64, &data)], false, &|| false)
                .unwrap()
                .values,
            [1, 0]
        );
    }
    let mut w = start(&files().rust, "mixed", Config::default());
    // Exactly 48 bytes including both pairs of variable offsets.
    let text = Input {
        kind: Kind::Text,
        values: "é123456789012".as_bytes(),
        offsets: &[0, 14],
    };
    let bytes = Input {
        kind: Kind::Bytes,
        values: &[255],
        offsets: &[0, 1],
    };
    let out = w
        .call(
            1,
            &[
                fixed(Kind::Int32, &1i32.to_le_bytes()),
                text,
                fixed(Kind::Float32, &2.0f32.to_le_bytes()),
                bytes,
                fixed(Kind::Timestamp, &3i64.to_le_bytes()),
                fixed(Kind::Bool, &[1]),
            ],
            true,
            &|| false,
        )
        .unwrap();
    assert_eq!(out.values, 21i64.to_le_bytes());
}

#[test]
fn truncated_and_oversized_files_fail_before_execution() {
    let cfg = Config::default();
    for len in [1, 63, 64, 1000, files().rust.len() - 100] {
        assert_eq!(
            Worker::validate(&launcher(), &files().rust[..len], "gross", cfg, &|| false),
            Err(Error::InvalidFunction)
        );
    }
    let mut bytes = files().rust.clone();
    bytes.resize(MAX_FILE, 0);
    Worker::validate(&launcher(), &bytes, "gross", cfg, &|| false).unwrap();
    bytes.push(0);
    assert_eq!(
        Worker::validate(&launcher(), &bytes, "gross", cfg, &|| false),
        Err(Error::InvalidFunction)
    );
    assert_eq!(
        Worker::validate(&launcher(), &files().rust, "fdb_udf_init", cfg, &|| false),
        Err(Error::InvalidFunction)
    );
}

fn compile(definition: &str, option: &str) -> Vec<u8> {
    let dir = std::env::temp_dir().join(format!(
        "fdb-udf-check-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir(&dir).unwrap();
    let src = dir.join("functions.c");
    let so = dir.join("functions.so");
    std::fs::write(
        &src,
        format!("{definition}\nlong f(void *p) {{ return -1; }}"),
    )
    .unwrap();
    let status = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(["-shared", "-fPIC", "-nostartfiles", option])
        .arg(&src)
        .arg("-o")
        .arg(&so)
        .status()
        .unwrap();
    assert!(status.success());
    let file = std::fs::read(&so).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    file
}

#[test]
fn validation_skips_the_optional_startup_export() {
    let file = compile(
        "void fdb_udf_init(void *p, unsigned long n) { __builtin_trap(); }",
        "-nostdlib",
    );
    let cfg = Config::default();
    Worker::validate(&launcher(), &file, "f", cfg, &|| false).unwrap();
    assert!(matches!(
        Worker::start(&launcher(), &file, "f", cfg, &|| false),
        Err(Error::Crash)
    ));
}

#[test]
fn refuse_dependencies_tls_initializers_imports_and_symbol_relocations() {
    for (definition, option) in [
        ("__thread int value;", "-nostdlib"),
        (
            "__attribute__((constructor)) void before(void) {}",
            "-nostdlib",
        ),
        (
            "extern void absent(void); void other(void) { absent(); }",
            "-nostdlib",
        ),
        (
            "extern long f(void *); static long (*volatile ref)(void *) = f;",
            "-nostdlib",
        ),
        ("", "-Wl,--no-as-needed"),
        ("", "-Wl,-z,execstack"),
    ] {
        let file = compile(definition, option);
        assert_eq!(
            Worker::validate(&launcher(), &file, "f", Config::default(), &|| false),
            Err(Error::InvalidFunction),
            "{definition}, {option}"
        );
    }
}

#[test]
fn a_separate_spawner_can_own_the_worker_lifetime() {
    struct Spawner(
        std::sync::mpsc::SyncSender<WorkerHandles>,
        std::sync::Mutex<std::sync::mpsc::Receiver<Result<Box<dyn WorkerProcess>>>>,
    );
    impl WorkerLauncher for Spawner {
        fn launch(&self, handles: WorkerHandles) -> Result<Box<dyn WorkerProcess>> {
            self.0.send(handles).unwrap();
            self.1.lock().unwrap().recv().unwrap()
        }
    }

    let (send, receive) = std::sync::mpsc::sync_channel(0);
    let (reply, result) = std::sync::mpsc::sync_channel(0);
    let thread = std::thread::spawn(move || {
        for handles in receive {
            reply.send(launcher().launch(handles)).unwrap();
        }
    });
    let spawner = Spawner(send, std::sync::Mutex::new(result));
    let mut w = Worker::start(&spawner, &files().c, "calls", Config::default(), &|| false).unwrap();
    assert_eq!(
        w.call(1, &[], true, &|| false).unwrap().values,
        1i64.to_le_bytes()
    );
    drop(w);
    drop(spawner);
    thread.join().unwrap();
}
