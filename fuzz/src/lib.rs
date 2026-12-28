//! The fuzz targets of `fdb`, see `docs/CONTRIBUTING.md`.

mod seeds;
mod targets;

use std::path::PathBuf;
use std::sync::OnceLock;

pub use seeds::seed;

/// Nothing here has to survive a power failure, and `open` spends most of its time with syncs.
#[unsafe(no_mangle)]
pub extern "C" fn fdatasync(_: i32) -> i32 {
    0
}

/// See [`fdatasync`].
#[unsafe(no_mangle)]
pub extern "C" fn fsync(_: i32) -> i32 {
    0
}

/// A directory for the files of this process. `run.sh` removes it.
fn scratch() -> &'static PathBuf {
    static SCRATCH: OnceLock<PathBuf> = OnceLock::new();
    SCRATCH.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("fdb_fuzz_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    })
}

/// Give an input to a target.
pub fn run(target: &str, input: &[u8]) {
    match target {
        "frame" => targets::frame(input),
        "sql" => targets::sql(input, scratch()),
        "wal" => targets::wal(input),
        "catalog" => targets::catalog(input),
        "leaf" => targets::leaf(input, scratch()),
        "cdc" => targets::cdc(input, scratch()),
        "view" => fdb::fuzz::view(input, &scratch().join("view")),
        "open" => targets::open(input, scratch()),
        _ => unreachable!("unknown target {target}"),
    }
}
