//! Creates the files and directories of a database so that only their owner can use them, whatever
//! the umask of the process is.
//!
//! All code that creates one goes through here, which `tests/file_mode_tests.rs` checks. What
//! exists keeps its mode. A file that replaces another one by a rename takes over the mode of
//! that file with [`keep_mode`], because its owner may have shared the database on purpose.

use std::fs::{DirBuilder, File, OpenOptions};
use std::io;
use std::path::Path;
use std::time::Duration;

/// Read and write for the owner.
#[cfg(unix)]
const FILE_MODE: u32 = 0o600;
#[cfg(unix)]
const DIR_MODE: u32 = 0o700;

fn options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, FILE_MODE);
    options
}

/// Open a file for reading and writing. An existing one keeps its contents.
#[doc(hidden)]
pub fn open_or_create(path: impl AsRef<Path>) -> io::Result<File> {
    options().create(true).truncate(false).open(path)
}

/// Create an empty file, or empty the one that is there.
#[doc(hidden)]
pub fn create(path: impl AsRef<Path>) -> io::Result<File> {
    options().create(true).truncate(true).open(path)
}

/// Create a file. Fails if the path exists.
#[doc(hidden)]
pub fn create_new(path: impl AsRef<Path>) -> io::Result<File> {
    options().create_new(true).open(path)
}

fn dir_builder() -> DirBuilder {
    #[allow(unused_mut)]
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, DIR_MODE);
    builder
}

/// Create a directory. Fails if the path exists.
#[doc(hidden)]
pub fn create_dir(dir: impl AsRef<Path>) -> io::Result<()> {
    dir_builder().create(dir)
}

/// Create a directory and all missing ones above it.
#[doc(hidden)]
pub fn create_dir_all(dir: impl AsRef<Path>) -> io::Result<()> {
    dir_builder().recursive(true).create(dir)
}

/// Take the exclusive advisory lock of `file`, or fail with [`io::ErrorKind::WouldBlock`].
///
/// A bare `try_lock` is not enough: the lock belongs to the open file *description*, and `fork`
/// duplicates that description into the child. If the host process spawns a subprocess while
/// `file` is locked, the child holds a copy of the lock until it reaches `exec` and `O_CLOEXEC`
/// closes it. Whoever locks the file in that window, after its last owner has closed it, sees it
/// locked even though nobody uses it.
///
/// So this retries for half a second. A real owner keeps the lock longer than that.
#[doc(hidden)]
pub fn lock_exclusive(file: &File) -> io::Result<()> {
    const ATTEMPTS: u32 = 50;
    const BACKOFF: Duration = Duration::from_millis(10);

    let mut attempt = 1;
    loop {
        match file.try_lock().map_err(io::Error::from) {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock && attempt < ATTEMPTS => {
                attempt += 1;
                std::thread::sleep(BACKOFF);
            }
            result => return result,
        }
    }
}

/// Give `file`, which is about to be renamed to `path`, the mode of the file it replaces, if there
/// is one. Call it before syncing `file`.
#[doc(hidden)]
pub fn keep_mode(file: &File, path: impl AsRef<Path>) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let old = match std::fs::metadata(path) {
            Ok(old) => old.permissions().mode() & 0o777,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        if file.metadata()?.permissions().mode() & 0o777 != old {
            file.set_permissions(std::fs::Permissions::from_mode(old))?;
        }
    }
    #[cfg(not(unix))]
    let _ = (file, path);
    Ok(())
}
