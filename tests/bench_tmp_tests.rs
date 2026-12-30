//! The benchmarks write a lot. They must not start where that fills the memory or the disk.
#![cfg(target_os = "linux")]

use std::path::Path;
use std::process::{Command, Output};

const BENCHMARKS: [(&str, &str); 8] = [
    ("graph-bench", env!("CARGO_BIN_EXE_graph-bench")),
    ("ingest-bench", env!("CARGO_BIN_EXE_ingest-bench")),
    ("live-view-bench", env!("CARGO_BIN_EXE_live-view-bench")),
    ("pax-bench", env!("CARGO_BIN_EXE_pax-bench")),
    ("plan-bench", env!("CARGO_BIN_EXE_plan-bench")),
    ("rights-bench", env!("CARGO_BIN_EXE_rights-bench")),
    ("udf-bench", env!("CARGO_BIN_EXE_udf-bench")),
    ("view-cdc-bench", env!("CARGO_BIN_EXE_view-cdc-bench")),
];

fn run(program: &str, args: &[&str], tmp: &Path) -> Output {
    Command::new(program)
        .args(args)
        .env("TMPDIR", tmp)
        .output()
        .unwrap()
}

/// `program` ended because of `reason`, before it created any file in `tmp`.
fn assert_refused(name: &str, output: &Output, reason: &str, tmp: &Path) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{name}: {stderr}");
    assert!(stderr.contains("refusing: "), "{name}: {stderr}");
    assert!(stderr.contains(reason), "{name}: {stderr}");
    assert_eq!(std::fs::read_dir(tmp).unwrap().count(), 0, "{name}");
}

#[test]
fn benchmarks_do_not_start_in_memory() {
    let mounts = std::fs::read_to_string("/proc/mounts").unwrap();
    if !mounts.lines().any(|l| l.contains(" /dev/shm tmpfs ")) {
        eprintln!("skipped: /dev/shm is not a tmpfs");
        return;
    }
    let tmp = Path::new("/dev/shm").join(format!("fdb_bench_tmp_tests_{}", std::process::id()));
    std::fs::create_dir(&tmp).unwrap();
    for (name, program) in BENCHMARKS {
        let mut args = vec![];
        if name == "graph-bench" {
            // Small enough for the memory of any computer that runs the tests.
            args = vec!["--scale", "8", "--mem-mb", "16", "--pool-mb", "16"];
        }
        let output = run(program, &args, &tmp);
        assert_refused(name, &output, "set TMPDIR to a local disk", &tmp);
    }
    std::fs::remove_dir(&tmp).unwrap();
}

#[test]
fn benchmarks_do_not_start_if_their_arguments_need_too_much_room() {
    let tmp = std::env::temp_dir().join(format!("fdb_bench_tmp_tests_{}", std::process::id()));
    std::fs::create_dir(&tmp).unwrap();
    for (name, args) in [
        ("graph-bench", ["--mem-mb", "1000000000"]),
        ("ingest-bench", ["catchup", "commits=1000000000000"]),
        ("live-view-bench", ["maintenance", "rows=4000000000"]),
        ("plan-bench", ["--orders", "1000000000000"]),
    ] {
        let program = BENCHMARKS.iter().find(|b| b.0 == name).unwrap().1;
        let output = run(program, &args, &tmp);
        // The directory for temporary files can be in memory, which is refused before its size.
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reason = match stderr.contains("set TMPDIR to a local disk") {
            true => "set TMPDIR to a local disk",
            false => "exceeds half of the",
        };
        assert_refused(name, &output, reason, &tmp);
    }
    std::fs::remove_dir(&tmp).unwrap();
}
