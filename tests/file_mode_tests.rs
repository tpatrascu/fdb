//! Only the owner of a database can read its files, whatever the umask is. A database whose
//! owner chose other modes keeps them.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fdb::{CdcSubscription, Database, DbConfig, SqlSession};

fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("fdb_file_mode_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(dir: &Path) -> (Arc<Database>, SqlSession) {
    let mut config = DbConfig {
        page_size: 8192,
        sync_on_commit: false,
        ..DbConfig::default()
    };
    // Little enough for the sort below to spill.
    config.exec.memory_limit_bytes = 4 << 20;
    config.exec.spine_mem_budget_bytes = 1 << 20;
    let db = Arc::new(Database::open(dir, config).unwrap());
    (Arc::clone(&db), SqlSession::new(db))
}

/// Mode and inode of everything in `dir`, and of `dir` itself.
fn entries(dir: &Path) -> BTreeMap<PathBuf, (u32, u64)> {
    let mut found = BTreeMap::new();
    let mut open = vec![dir.to_path_buf()];
    while let Some(path) = open.pop() {
        // Background threads delete files meanwhile.
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            let children = std::fs::read_dir(&path).unwrap();
            open.extend(children.map(|child| child.unwrap().path()));
        }
        let name = path.strip_prefix(dir).unwrap().to_path_buf();
        found.insert(name, (meta.permissions().mode() & 0o7777, meta.ino()));
    }
    found
}

/// Names of files without the numbers in them, such as `cdc/seg_#.clog`.
fn kind(path: &Path) -> String {
    let mut kind = String::new();
    for c in path.to_str().unwrap().chars() {
        if !c.is_ascii_digit() {
            kind.push(c);
        } else if !kind.ends_with('#') {
            kind.push('#');
        }
    }
    kind
}

/// Check the modes of everything there is now, and add the kinds to `seen`.
fn check(dir: &Path, seen: &mut Vec<String>) {
    for (path, (mode, _)) in entries(dir) {
        let is_dir = dir.join(&path).is_dir();
        // A file that is gone by now was a file.
        let expected = if is_dir { 0o700 } else { 0o600 };
        assert_eq!(mode, expected, "{} has mode {mode:o}", path.display());
        seen.push(kind(&path));
    }
}

/// Files of the log, a view with a checkpoint and a slot, and a slot of a table.
fn fill(db: &Arc<Database>, sql: &mut SqlSession) {
    sql.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT NOT NULL, name VARCHAR NOT NULL);
         CREATE MATERIALIZED VIEW v AS SELECT n, COUNT(*) AS c FROM t GROUP BY n;",
    )
    .unwrap();
    let table = db.table_id("t").unwrap();
    let next = db.latest_commit_ts() + 1;
    db.create_cdc_slot("of_table", next, CdcSubscription::tables([table]))
        .unwrap();
    let (_, snapshot) = db
        .create_view_cdc_slot_with_snapshot("of_view", "v")
        .unwrap();
    snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
    write(sql, 0);
}

fn write(sql: &mut SqlSession, from: i64) {
    sql.execute(&format!(
        "INSERT INTO t SELECT i, i % 7, 'a name that takes some space ' || CAST(i AS VARCHAR)
         FROM generate_series({from}, {}) AS g(i)",
        from + 9_999
    ))
    .unwrap();
}

/// Run this test again in a process whose umask hides nothing.
#[test]
fn nobody_else_can_use_the_files_of_a_new_database() {
    const CHILD: &str = "FDB_TEST_WITHOUT_UMASK";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new("sh")
            .args(["-c", "umask 0 && exec \"$0\" \"$@\""])
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "nobody_else_can_use_the_files_of_a_new_database",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let parent = test_dir("new");
    std::fs::create_dir(&parent).unwrap();
    let mode = std::fs::metadata(&parent).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o777, "the umask still hides something");

    // Directories above the database are created too.
    let dir = parent.join("above/db");
    let mut seen = Vec::new();
    {
        let (db, mut sql) = open(&dir);
        fill(&db, &mut sql);
        check(&dir, &mut seen);
        sql.execute("CREATE TEMP TABLE mine AS SELECT * FROM t")
            .unwrap();
        let sorted = sql
            .prepare("SELECT * FROM t ORDER BY name DESC, n")
            .unwrap();
        write(&mut sql, 10_000);
        write(&mut sql, 20_000);
        write(&mut sql, 30_000);
        write(&mut sql, 40_000);
        write(&mut sql, 50_000);
        let mut rows = sql.execute_prepared_stream(&sorted, &[]).unwrap();
        rows.next_batch().unwrap().unwrap();
        check(&dir, &mut seen);
        drop(rows);
        db.checkpoint_view("v").unwrap();
        db.vacuum(db.table_id("t").unwrap()).unwrap();
        db.checkpoint().unwrap();
        check(&dir, &mut seen);
    }
    {
        let (_db, mut sql) = open(&dir);
        write(&mut sql, 60_000);
        check(&dir, &mut seen);
    }
    check(&parent.join("above"), &mut Vec::new());
    seen.sort();
    seen.dedup();
    for kind in [
        "fdb.lock",
        "data.pax",
        "wal.log",
        "cdc/generation.floor",
        "cdc/manifest.current",
        "cdc/seg_#.clog",
        "tmp_spill/.fdb-spill.lock",
        "tmp_spill/q_#_#.run",
        "tmp_spill/t_#_#.pax",
        "views/v_#/manifest.current",
        "views/v_#/run_#.spine",
        "views/v_#/cdc/e_#/manifest.current",
        "views/v_#/cdc/e_#/seg_#.vclog",
    ] {
        assert!(seen.iter().any(|s| s == kind), "no {kind} among {seen:#?}");
    }
    std::fs::remove_dir_all(parent).unwrap();
}

#[test]
fn an_existing_database_keeps_its_modes() {
    let dir = test_dir("existing");
    {
        let (db, mut sql) = open(&dir);
        fill(&db, &mut sql);
        db.checkpoint_view("v").unwrap();
    }
    // As if its owner had shared it with a group.
    for path in entries(&dir).keys().filter(|p| !p.starts_with("tmp_spill")) {
        let path = dir.join(path);
        let mode = if path.is_dir() { 0o750 } else { 0o640 };
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    }
    let before = entries(&dir);
    // Open files keep their inodes from being used again.
    let paths = before.keys().map(|path| dir.join(path));
    let _held: Vec<_> = paths
        .filter(|path| path.is_file())
        .map(|path| std::fs::File::open(path).unwrap())
        .collect();
    {
        let (db, mut sql) = open(&dir);
        write(&mut sql, 10_000);
        let (_, snapshot) = db
            .create_view_cdc_slot_with_snapshot("second", "v")
            .unwrap();
        snapshot.scan(|_| Ok(())).unwrap().complete().unwrap();
        db.checkpoint_view("v").unwrap();
        db.checkpoint().unwrap();
    }
    let after = entries(&dir);
    let mut replaced = Vec::new();
    for (path, (mode, inode)) in &before {
        if let Some((new_mode, new_inode)) = after.get(path) {
            assert_eq!(new_mode, mode, "{} has mode {new_mode:o}", path.display());
            if new_inode != inode {
                replaced.push(kind(path));
            }
        }
    }
    for kind in [
        "wal.log",
        "cdc/generation.floor",
        "cdc/manifest.current",
        "views/v_#/manifest.current",
        "views/v_#/cdc/e_#/manifest.current",
    ] {
        assert!(replaced.iter().any(|r| r == kind), "only {replaced:?}");
    }
    // New files are private in any case.
    let new = after.iter().filter(|(path, _)| !before.contains_key(*path));
    for (path, (mode, _)) in new {
        assert_eq!(mode & 0o077, 0, "{} has mode {mode:o}", path.display());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Everything that can create a file or directory. `private_fs` offers all that is needed.
const CREATES: &[&str] = &[
    "File::create",
    ".create(true)",
    ".create_new(true)",
    "create_dir(",
    "create_dir_all(",
    "DirBuilder",
    "fs::write(",
    "fs::copy(",
];

#[test]
fn only_private_fs_creates_files() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut wrong = Vec::new();
    // The spill layer is in the second one.
    for src in ["src", "crates/fdb-query/src"] {
        let files = find_creates(root, src, &mut wrong);
        assert!(files > 100, "looked at {files} files in {src} only");
    }
    assert!(
        wrong.is_empty(),
        "use `private_fs`, so that only the owner can read them:\n{}",
        wrong.join("\n")
    );
}

/// Adds the lines in `src` that create something themselves, and returns the number of files.
fn find_creates(root: &Path, src: &str, wrong: &mut Vec<String>) -> usize {
    let dir = root.join(src);
    let mut open = vec![dir.clone()];
    let mut files = 0;
    while let Some(path) = open.pop() {
        if path.is_dir() {
            open.extend(std::fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            continue;
        }
        let name = path.strip_prefix(&dir).unwrap().to_str().unwrap();
        let is_test = name.contains("/tests/") || name.ends_with("tests.rs");
        // Programs create no files of a database.
        if !name.ends_with(".rs") || is_test || name.starts_with("bin/") || name == "private_fs.rs"
        {
            continue;
        }
        files += 1;
        let text = std::fs::read_to_string(&path).unwrap();
        // Unit tests come last in a file.
        let code = ["\n#[cfg(test)]\nmod tests {", "\n#[cfg(test)]\n#[test]\n"]
            .iter()
            .filter_map(|tests| text.find(tests))
            .min()
            .map_or(&text[..], |end| &text[..end]);
        for (i, line) in code.lines().enumerate() {
            let line = line.trim();
            if !line.starts_with("//")
                && !line.contains("private_fs::")
                && CREATES.iter().any(|creates| line.contains(creates))
            {
                wrong.push(format!("{src}/{name}:{}: {line}", i + 1));
            }
        }
    }
    files
}
