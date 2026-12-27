use std::path::Path;
use std::process::Command;

#[test]
fn cargo_supplies_the_matching_binary_even_for_a_custom_target_directory() {
    // Test harnesses live in Cargo-specific directories. Use Cargo's actual
    // path here, reserving sibling discovery for an installed application.
    let binary = Path::new(env!("CARGO_BIN_EXE_fdb-udf-worker"));
    let sibling = fdb_udf_worker::worker_path().unwrap();
    assert_eq!(sibling.parent(), std::env::current_exe().unwrap().parent());
    assert_eq!(sibling.file_name(), binary.file_name());
    // No startup handles. This must never be treated as a successful launch.
    assert!(!Command::new(binary).env_clear().status().unwrap().success());
}
