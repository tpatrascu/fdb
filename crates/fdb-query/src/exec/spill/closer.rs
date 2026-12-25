//! Closes the deleted files of cancelled queries on another thread.
//!
//! The last `close` of a deleted file waits until the kernel has written those of its pages that
//! are on their way to the disk. If the disk is busy, this takes seconds, and nothing can cancel
//! it. A cancelled query does not have to wait for that.
//!
//! All others do. They have no open files besides those of the pool, and after a refused
//! reservation they allocate nothing.

use std::fs::{self, File};
use std::path::Path;
use std::sync::Mutex;

use crate::exec::stop;

/// More files than this are closed by whoever deletes them. So their number and the disk space
/// that they still need stay limited.
const MOST_FILES: usize = 64;

/// The files to close, while there is a thread that does it.
static WAITING: Mutex<Option<Vec<File>>> = Mutex::new(None);

/// Delete the file at `path`. If the query was cancelled, its space on disk becomes free a little
/// later.
pub(super) fn remove_file(path: &Path) {
    if stop::check().is_ok() {
        let _ = fs::remove_file(path);
        return;
    }
    // Keeps the file from being freed by `remove_file`.
    let file = File::open(path);
    let _ = fs::remove_file(path);
    if let Ok(file) = file {
        close(file);
    }
}

fn close(file: File) {
    let mut waiting = WAITING.lock().unwrap();
    if let Some(files) = &mut *waiting {
        if files.len() < MOST_FILES {
            files.push(file);
        } else {
            drop(waiting);
            drop(file);
        }
        return;
    }
    let thread = std::thread::Builder::new().name("fdb-spill-close".into());
    // If there can be no thread, the closure drops the file here.
    if thread.spawn(move || close_all(file)).is_ok() {
        *waiting = Some(Vec::new());
    }
}

fn close_all(first: File) {
    drop(first);
    loop {
        let mut waiting = WAITING.lock().unwrap();
        let Some(file) = waiting.as_mut().and_then(Vec::pop) else {
            // Whoever comes later starts another thread.
            *waiting = None;
            return;
        };
        drop(waiting);
        drop(file);
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::private_fs;

    #[test]
    fn deleted_files_of_a_cancelled_query_are_closed_soon() {
        let cancelled = Arc::new(AtomicBool::new(true));
        let dir = std::env::temp_dir().join(format!("fdb_closer_{}", std::process::id()));
        private_fs::create_dir_all(&dir).unwrap();
        for i in 0..3 * MOST_FILES {
            let path = dir.join(i.to_string());
            let mut file = private_fs::create(&path).unwrap();
            file.write_all(&[1; 5_000]).unwrap();
            drop(file);
            stop::polling(&cancelled, || remove_file(&path));
            assert!(!path.exists());
        }
        stop::polling(&cancelled, || remove_file(&dir.join("missing")));
        let open = || {
            let files = fs::read_dir("/proc/self/fd").unwrap().flatten();
            let targets = files.filter_map(|file| fs::read_link(file.path()).ok());
            targets.filter(|target| target.starts_with(&dir)).count()
        };
        let start = Instant::now();
        while open() > 0 {
            assert!(start.elapsed() < Duration::from_secs(60));
            std::thread::sleep(Duration::from_millis(1));
        }
        fs::remove_dir_all(dir).unwrap();
    }
}
