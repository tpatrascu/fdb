#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::path::Path;
use std::process::Command;

fn run(command: &mut Command) {
    assert!(command.status().unwrap().success(), "{command:?}");
}

#[test]
fn freestanding_rust_and_c_obey_the_same_contract() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let out = std::env::temp_dir().join(format!("fdb-udf-fixtures-{}", std::process::id()));
    std::fs::create_dir(&out).unwrap();
    // Build for two CPU baselines. Only execute the portable version.
    for cpu in ["x86-64-v3", "x86-64"] {
        run(Command::new("sh")
            .arg(root.join("fixtures/build.sh"))
            .arg(&out)
            .arg(cpu));
    }
    let check = out.join("check");
    run(
        Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .arg("-std=c11")
            .arg("-I")
            .arg(root.join("include"))
            .arg(root.join("fixtures/check.c"))
            .arg(out.join("rust.so"))
            .arg(out.join("c.so"))
            .arg("-o")
            .arg(&check),
    );
    run(&mut Command::new(check));
    std::fs::remove_dir_all(out).unwrap();
}
