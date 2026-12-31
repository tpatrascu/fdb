//! SQL queries, execution and circuits must work without storage, see `specs/crates.md`. They are
//! in `crates/fdb-query`, and the compiler makes sure that nothing there uses `fdb`. What it cannot
//! see is a file in the wrong crate, or a dependency that an app must not get.

use std::collections::BTreeSet;
use std::path::Path;

/// What is in `fdb-query`. A folder stands for all files in it.
const QUERY: &[&str] = &[
    "checksum.rs",
    "dbsp/circuit/",
    "dbsp/mod.rs",
    "dbsp/operator.rs",
    "dbsp/ops/",
    "dbsp/retire.rs",
    "dbsp/view_plan.rs",
    "dbsp/zset.rs",
    "error.rs",
    "exec/batch.rs",
    "exec/block.rs",
    "exec/group_index.rs",
    "exec/join_core.rs",
    "exec/keys.rs",
    "exec/mod.rs",
    "exec/pipeline/",
    "exec/profile.rs",
    "exec/selection.rs",
    "exec/spill/",
    "exec/stop.rs",
    "exec/telemetry.rs",
    "exec/udf.rs",
    "exec/vec_expr/",
    "exec/xxh3.rs",
    "index/key.rs",
    "index/mod.rs",
    "lib.rs",
    "local.rs",
    "local/",
    "panics.rs",
    "private_fs.rs",
    "sql/binder/",
    "sql/expr.rs",
    "sql/expr/",
    "sql/index_keys.rs",
    "sql/ir/",
    "sql/mod.rs",
    "sql/opt/",
    "sql/planner.rs",
    "sql/settings.rs",
    "sql/types.rs",
    "stack.rs",
    "test_alloc.rs",
    "types.rs",
];

/// What is in `fdb`. A new operator, expression or rule of the optimizer does not belong here, even
/// if it compiles: a view in an app could not use it.
const FDB: &[&str] = &[
    "bin/",
    "btree/",
    "cdc/",
    "db/",
    "dbsp/checkpoint.rs",
    "dbsp/mod.rs",
    "dbsp/readers.rs",
    "dbsp/step.rs",
    "dbsp/usage.rs",
    "dbsp/view.rs",
    "exec/cursor.rs",
    "exec/database_tests/",
    "exec/mod.rs",
    "exec/storage/",
    "fuzz.rs",
    "index/mod.rs",
    "ingest/",
    "lib.rs",
    "mvcc/",
    "page/",
    "rights/",
    "sql/executor.rs",
    "sql/kept_plans.rs",
    "sql/mod.rs",
    "sql/prepared.rs",
    "sql/statement/",
    "sql/statement_plan.rs",
    "sql/stats.rs",
    "sql/temp_store.rs",
    "sql/view_reader.rs",
    "sql/view_write.rs",
    "sql/views.rs",
    "storage/",
    "udf/",
    "wal/",
];

/// Everything that `fdb-query` may depend on, apart from Arrow.
const QUERY_DEPENDENCIES: &[&str] = &["getrandom", "hashbrown", "sqlparser", "stacker"];

const QUERY_CRATE: &str = "crates/fdb-query";

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

#[test]
fn every_file_is_in_the_right_crate() {
    let mut errors = Vec::new();
    for (dir, list) in [("crates/fdb-query/src", QUERY), ("src", FDB)] {
        let mut files = BTreeSet::new();
        read_names(&root().join(dir), "", &mut files);
        assert!(files.len() > 100, "only {} files in {dir}", files.len());
        errors.extend(compare(&files, list).into_iter().map(|e| (dir, e)));
    }
    assert!(errors.is_empty(), "{errors:#?}");
}

#[test]
fn author_crate_has_no_dependencies() {
    let manifest = std::fs::read_to_string(root().join("crates/fdb-udf/Cargo.toml")).unwrap();
    assert!(dependencies(&manifest).is_empty());
}

#[test]
fn query_code_depends_on_nothing_else() {
    let manifest = std::fs::read_to_string(root().join(QUERY_CRATE).join("Cargo.toml")).unwrap();
    let found = dependencies(&manifest);
    assert!(found.len() > QUERY_DEPENDENCIES.len(), "{found:?}");
    for (section, name, _) in &found {
        assert!(
            name.starts_with("arrow-") || QUERY_DEPENDENCIES.contains(&name.as_str()),
            "{name} in [{section}] of fdb-query"
        );
    }
}

/// With them, every build of `fdb` would contain the hooks.
#[test]
fn only_tests_switch_on_the_test_hooks() {
    let manifest = std::fs::read_to_string(root().join("Cargo.toml")).unwrap();
    let on: Vec<_> = dependencies(&manifest)
        .into_iter()
        .filter(|(_, name, _)| name == "fdb-query")
        .map(|(section, _, value)| (section, value.contains("test-hooks")))
        .collect();
    assert_eq!(
        on,
        [
            ("dependencies".to_string(), false),
            ("dev-dependencies".to_string(), true)
        ]
    );
    let query = std::fs::read_to_string(root().join(QUERY_CRATE).join("Cargo.toml")).unwrap();
    assert!(!query.lines().any(|l| l.trim_start().starts_with("default")));
}

fn read_names(dir: &Path, prefix: &str, files: &mut BTreeSet<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = format!("{prefix}{}", path.file_name().unwrap().to_str().unwrap());
        if path.is_dir() {
            read_names(&path, &format!("{name}/"), files);
        } else if name.ends_with(".rs") {
            files.insert(name);
        }
    }
}

/// Files that the list does not cover, and entries without a file.
fn compare(files: &BTreeSet<String>, list: &[&str]) -> Vec<String> {
    let covers =
        |entry: &str, file: &str| entry == file || entry.ends_with('/') && file.starts_with(entry);
    let extra = files
        .iter()
        .filter(|file| !list.iter().any(|entry| covers(entry, file)))
        .map(|file| format!("{file} does not belong here, or is missing in the list"));
    let gone = list
        .iter()
        .filter(|entry| !files.iter().any(|file| covers(entry, file)))
        .map(|entry| format!("{entry} does not exist"));
    extra.chain(gone).collect()
}

/// Section, name and the rest of the line of each dependency.
fn dependencies(manifest: &str) -> Vec<(String, String, String)> {
    let mut found = Vec::new();
    let mut section = String::new();
    for line in manifest.lines().map(str::trim) {
        if let Some(name) = line.strip_prefix('[') {
            section = name.trim_end_matches(']').to_string();
            // `[dependencies.name]` would hide the name from this test.
            assert!(!section.contains("dependencies."), "[{section}]");
        } else if section.ends_with("dependencies")
            && section != "workspace.dependencies"
            && !line.starts_with('#')
            && let Some((name, value)) = line.split_once('=')
        {
            let name = name.trim().split('.').next().unwrap();
            found.push((section.clone(), name.to_string(), value.trim().to_string()));
        }
    }
    found
}

#[test]
fn a_file_or_dependency_in_the_wrong_place_is_found() {
    let files = ["a/b.rs", "a/c/d.rs", "lib.rs"].map(String::from).into();
    assert!(compare(&files, &["a/b.rs", "a/c/", "lib.rs"]).is_empty());
    let errors = compare(&files, &["a/b.rs", "lib.rs", "x/"]);
    assert_eq!(errors.len(), 2, "{errors:?}");
    assert!(errors[0].starts_with("a/c/d.rs does not belong here"));
    assert_eq!(errors[1], "x/ does not exist");

    let manifest = "[package]\nname = \"q\"\n[dependencies]\n# no = 1\narrow-ord.workspace = true\n\
                    [target.'cfg(unix)'.dependencies]\nlibc = \"0.2\"\n[features]\nf = []\n";
    let names: Vec<_> = dependencies(manifest).into_iter().map(|d| d.1).collect();
    assert_eq!(names, ["arrow-ord", "libc"]);
}
