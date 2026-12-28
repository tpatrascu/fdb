//! Inputs that once made a fuzz target fail, see `fuzz/`. Each is a file in `tests/data/fuzz/` whose
//! name begins with the target. Those of `view` are in `src/fuzz.rs`.

#[allow(dead_code)]
#[path = "../fuzz/src/targets.rs"]
mod targets;

use std::path::Path;

#[test]
fn findings_stay_fixed() {
    let findings = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/fuzz");
    let scratch = std::env::temp_dir().join(format!("fdb_fuzz_findings_{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let mut count = 0;
    for finding in targets::files_below(&findings) {
        let input = std::fs::read(&finding).unwrap();
        let name = finding.file_name().unwrap().to_str().unwrap();
        println!("{name}");
        match name.split('-').next().unwrap() {
            "frame" => targets::frame(&input),
            "sql" => targets::sql(&input, &scratch),
            "wal" => targets::wal(&input),
            "catalog" => targets::catalog(&input),
            "leaf" => targets::leaf(&input, &scratch),
            "cdc" => targets::cdc(&input, &scratch),
            "open" => targets::open(&input, &scratch),
            "view" => {}
            target => panic!("no target {target}"),
        }
        count += 1;
    }
    assert!(count > 0);
    std::fs::remove_dir_all(scratch).unwrap();
}
