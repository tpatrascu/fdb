//! Copies of the files of an open database, as a crash would leave them. Also used by the unit
//! tests, so nothing here refers to the crate.
//!
//! Threads of the database may write during the copy. A file is therefore copied before the ones
//! it refers to: these are complete by the time it is published, and what they gain later is
//! ignored when the copy is opened. Everything else refers to `wal.log`, and a `manifest.current`
//! to files next to it and in directories below.
//!
//! This does not hold for a checkpoint, a reclaimed segment or a file that is overwritten. A
//! test must not cause those during the copy.

use std::io::ErrorKind;
use std::path::Path;

const LOG: &str = "wal.log";
const MANIFEST: &str = "manifest.current";

/// What a crash right now would leave: the files as they are, with no destructor run.
pub fn crash_copy(from: &Path, to: &Path) {
    copy_all_but_log(from, to, &mut || {});
    copy_log(from, to);
}

/// The first part of [`crash_copy`]. Calls `between` before each file and once at the end.
pub fn copy_all_but_log(from: &Path, to: &Path, between: &mut dyn FnMut()) {
    std::fs::create_dir_all(to).unwrap();
    // Even before the directory is listed, or a new file that the manifest names is missed.
    between();
    copy_file(from, to, MANIFEST);
    between();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let name = name.to_str().unwrap();
        if entry.file_type().unwrap().is_dir() {
            copy_all_but_log(&entry.path(), &to.join(name), between);
        } else if ![LOG, MANIFEST, "fdb.lock"].contains(&name) {
            copy_file(from, to, name);
            between();
        }
    }
}

pub fn copy_log(from: &Path, to: &Path) {
    copy_file(from, to, LOG);
}

/// A file may be gone: temporary ones are renamed or deleted at any time. If it was needed, the
/// copy cannot be opened.
fn copy_file(from: &Path, to: &Path, name: &str) {
    match std::fs::copy(from.join(name), to.join(name)) {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => panic!("{}: {e}", from.join(name).display()),
    }
}
