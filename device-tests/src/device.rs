//! Files as disks, with everything that has to be done as root.
//!
//! All files are in a directory `fdbtest-<pid>` in `$TMPDIR`, and all names of the device mapper
//! begin with that. Nothing else is ever changed or removed. Each value here removes what it stands
//! for when it is dropped, also after a panic, and [`clean`] does it for programs that were killed.

use std::fs::File;
use std::io::{Error, Result};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

const PREFIX: &str = "fdbtest-";
const SECTOR: u64 = 512;

fn output(command: &mut Command) -> Result<String> {
    let out = command.env("LC_ALL", "C").output()?;
    if out.status.success() {
        return Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned());
    }
    let reason = String::from_utf8_lossy(&out.stderr).trim().to_owned();
    Err(Error::other(format!("{command:?}: {reason}")))
}

/// The only commands that run as root, with their full paths, because others in `PATH` may have the
/// same names.
#[derive(Clone, Copy)]
enum Tool {
    Modprobe,
    Losetup,
    Dmsetup,
    Mount,
    Umount,
}

fn root(tool: Tool, args: &[&str]) -> Result<String> {
    let path = match tool {
        Tool::Modprobe => "/usr/sbin/modprobe",
        Tool::Losetup => "/usr/sbin/losetup",
        Tool::Dmsetup => "/usr/sbin/dmsetup",
        Tool::Mount => "/usr/bin/mount",
        Tool::Umount => "/usr/bin/umount",
    };
    output(Command::new("/usr/bin/sudo").args(["-n", path]).args(args))
}

pub fn load_module(name: &str) -> Result<()> {
    root(Tool::Modprobe, &[name]).map(drop)
}

/// Try again for a while, because the system can still be using it, for example to look for file
/// systems on a new device.
fn remove(what: &str, mut attempt: impl FnMut() -> Result<String>) {
    let mut result = attempt();
    for _ in 0..50 {
        if result.is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
        result = attempt();
    }
    if let Err(err) = result {
        eprintln!("cannot remove {what}: {err}. Try `device-tests/run.sh clean`");
    }
}

/// The directory of this process.
pub struct Files {
    pub dir: PathBuf,
}

impl Files {
    pub fn new() -> Result<Self> {
        let name = format!("{PREFIX}{}", std::process::id());
        let tmp = std::env::temp_dir().canonicalize()?;
        let taken = dm_names()?.iter().any(|(_, dm)| dm.starts_with(&name));
        if taken
            || loops()?
                .iter()
                .any(|(_, file)| file.starts_with(tmp.join(&name)))
        {
            return Err(Error::other(format!("devices of {name} exist already")));
        }
        let dir = tmp.join(name);
        // Fails if it exists.
        std::fs::create_dir(&dir)?;
        Ok(Self { dir })
    }
}

impl Drop for Files {
    /// Whatever failed runs have left stays.
    fn drop(&mut self) {
        let _ = std::fs::remove_dir(&self.dir);
    }
}

/// Create an empty file that takes no space yet.
pub fn sparse(path: &Path, len: u64) -> Result<()> {
    File::create_new(path)?.set_len(len)
}

/// Put an empty ext4 that belongs to this user into a new file. With a journal, a sync of any file
/// also saves all earlier changes of directories. Without one, only what was synced is certain.
pub fn format(path: &Path, len: u64, has_journal: bool) -> Result<()> {
    sparse(path, len)?;
    let own = std::fs::metadata(path)?;
    let options = format!(
        "root_owner={}:{},lazy_itable_init=0,lazy_journal_init=0",
        own.uid(),
        own.gid()
    );
    // Without room that is only for root.
    let journal = if has_journal {
        "has_journal"
    } else {
        "^has_journal"
    };
    let args = ["-q", "-F", "-m", "0", "-O", journal, "-E", &options];
    output(Command::new("/usr/sbin/mkfs.ext4").args(args).arg(path)).map(drop)
}

/// What a computer does at its start if a file system had errors.
/// Returns whether a file has lost its data. This only happens without a journal: syncing one file
/// also writes the inodes next to its own, and these can refer to a list of blocks that is not on
/// the disk yet. No program can prevent that.
pub fn check_file_system(path: &Path) -> Result<bool> {
    let mut command = Command::new("/usr/sbin/e2fsck");
    let done = (command.env("LC_ALL", "C").args(["-f", "-y"]).arg(path)).output()?;
    // 1: errors were corrected.
    match done.status.code() {
        Some(0 | 1) => {
            let report = String::from_utf8_lossy(&done.stdout);
            Ok(report.contains("has an invalid extent"))
        }
        _ => {
            let (path, status) = (path.display(), done.status);
            Err(Error::other(format!("e2fsck {path}: {status}")))
        }
    }
}

/// Make a file system larger that is not mounted.
pub fn grow(path: &Path, by: u64) -> Result<()> {
    check_file_system(path)?;
    let len = std::fs::metadata(path)?.len();
    File::options().write(true).open(path)?.set_len(len + by)?;
    output(Command::new("/usr/sbin/resize2fs").arg(path)).map(drop)
}

pub fn copy(from: &Path, to: &Path) -> Result<()> {
    let args = ["--sparse=always", "--reflink=auto"];
    output(Command::new("/usr/bin/cp").args(args).args([from, to])).map(drop)
}

/// A file as a disk.
pub struct Loop {
    pub device: String,
    sectors: u64,
}

impl Loop {
    pub fn new(file: &Path) -> Result<Self> {
        let sectors = std::fs::metadata(file)?.len() / SECTOR;
        let device = root(Tool::Losetup, &["--find", "--show", file.to_str().unwrap()])?;
        assert!(device.starts_with("/dev/loop"), "{device}");
        Ok(Self { device, sectors })
    }
}

impl Drop for Loop {
    fn drop(&mut self) {
        detach(&self.device);
    }
}

fn detach(device: &str) {
    remove(device, || root(Tool::Losetup, &["--detach", device]));
}

/// A device that passes everything on to a [`Loop`], and does something in addition.
pub struct Mapped {
    pub name: String,
    sectors: u64,
    target: String,
}

impl Mapped {
    fn new(name: &str, sectors: u64, table: &str, target: &str) -> Result<Self> {
        let name = format!("{PREFIX}{}-{name}", std::process::id());
        root(Tool::Dmsetup, &["create", &name, "--table", table])?;
        Ok(Self {
            name,
            sectors,
            target: target.into(),
        })
    }

    /// Record all writes in the order in which the disk could have them.
    pub fn recorded(name: &str, disk: &Loop, log: &Loop) -> Result<Self> {
        let (sectors, target) = (disk.sectors, &disk.device);
        let table = format!("0 {sectors} log-writes {target} {}", log.device);
        Self::new(name, sectors, &table, target)
    }

    pub fn plain(name: &str, disk: &Loop) -> Result<Self> {
        let (sectors, target) = (disk.sectors, &disk.device);
        Self::new(
            name,
            sectors,
            &format!("0 {sectors} linear {target} 0"),
            target,
        )
    }

    /// Put a mark into the recording.
    pub fn mark(&self, text: &str) -> Result<()> {
        root(Tool::Dmsetup, &["message", &self.name, "0", "mark", text]).map(drop)
    }

    /// Let all writes fail from now on, or none.
    pub fn set_failing(&self, fails: bool) -> Result<()> {
        let (sectors, target) = (self.sectors, &self.target);
        let table = if fails {
            // Always in the second of its two intervals.
            format!("0 {sectors} flakey {target} 0 0 3600 1 error_writes")
        } else {
            format!("0 {sectors} linear {target} 0")
        };
        let name = &self.name;
        root(Tool::Dmsetup, &["load", name, "--table", &table])?;
        // Without writing anything first.
        root(Tool::Dmsetup, &["suspend", "--noflush", "--nolockfs", name])?;
        root(Tool::Dmsetup, &["resume", name]).map(drop)
    }

    pub fn device(&self) -> String {
        format!("/dev/mapper/{}", self.name)
    }
}

impl Drop for Mapped {
    fn drop(&mut self) {
        remove_mapped(&self.name);
    }
}

fn remove_mapped(name: &str) {
    assert!(name.starts_with(PREFIX));
    remove(name, || root(Tool::Dmsetup, &["remove", name]));
}

pub struct Mount {
    pub dir: PathBuf,
}

impl Mount {
    pub fn new(device: &str, dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let options = ["-t", "ext4", "-o", "nosuid,nodev,noexec"];
        let args = [&options[..], &[device, dir.to_str().unwrap()]].concat();
        root(Tool::Mount, &args)?;
        Ok(Self { dir: dir.into() })
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        unmount(&self.dir);
    }
}

fn unmount(dir: &Path) {
    let dir = dir.to_str().unwrap();
    remove(dir, || root(Tool::Umount, &[dir]));
}

/// All loop devices and their files.
fn loops() -> Result<Vec<(String, PathBuf)>> {
    let mut all = Vec::new();
    for entry in std::fs::read_dir("/sys/block")? {
        let entry = entry?;
        if let Ok(file) = std::fs::read_to_string(entry.path().join("loop/backing_file")) {
            let device = format!("/dev/{}", entry.file_name().to_string_lossy());
            all.push((device, file.trim_end().into()));
        }
    }
    Ok(all)
}

/// The kernel names of all devices of the device mapper, and their own ones.
fn dm_names() -> Result<Vec<(String, String)>> {
    let mut all = Vec::new();
    for entry in std::fs::read_dir("/sys/block")? {
        let entry = entry?;
        if let Ok(name) = std::fs::read_to_string(entry.path().join("dm/name")) {
            let kernel = entry.file_name().to_string_lossy().into_owned();
            all.push((kernel, name.trim_end().into()));
        }
    }
    Ok(all)
}

/// Remove what earlier runs in `$TMPDIR` have left, also the recordings of failed ones.
pub fn clean() -> Result<()> {
    let tmp = std::env::temp_dir().canonicalize()?;
    let user = std::fs::metadata("/proc/self")?.uid();
    for entry in std::fs::read_dir(&tmp)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(pid) = name
            .strip_prefix(PREFIX)
            .and_then(|p| p.parse::<u32>().ok())
        else {
            continue;
        };
        let meta = entry.path().symlink_metadata()?;
        if !meta.is_dir() || meta.uid() != user {
            continue;
        }
        let running = std::fs::read_to_string(format!("/proc/{pid}/comm"));
        if running.is_ok_and(|comm| comm.trim_end() == "device-tests") {
            println!("{name} is still running");
            continue;
        }
        let dir = entry.path();
        // Field 5 is where it is mounted. The last ones first.
        let mounts = std::fs::read_to_string("/proc/self/mountinfo")?;
        for line in mounts.lines().rev() {
            let at = Path::new(line.split(' ').nth(4).unwrap_or(""));
            if at.starts_with(&dir) {
                println!("unmount {}", at.display());
                unmount(at);
            }
        }
        let loops = loops()?;
        let ours: Vec<_> = loops
            .iter()
            .filter(|(_, file)| file.starts_with(&dir))
            .collect();
        for (kernel, dm) in dm_names()? {
            // Both the name and the disk below have to be ours.
            let slaves = std::fs::read_dir(format!("/sys/block/{kernel}/slaves"))?;
            let below = slaves.filter_map(|slave| slave.ok()).all(|slave| {
                let device = format!("/dev/{}", slave.file_name().to_string_lossy());
                ours.iter().any(|(loop_device, _)| *loop_device == device)
            });
            if dm.starts_with(&format!("{name}-")) && below {
                println!("remove {dm}");
                remove_mapped(&dm);
            }
        }
        for (device, _) in ours {
            println!("detach {device}");
            detach(device);
        }
        println!("delete {}", dir.display());
        std::fs::remove_dir_all(dir)?;
    }
    Ok(())
}

/// Write zeros without taking space.
pub fn punch(file: &File, at: u64, len: u64) -> Result<()> {
    use std::os::fd::AsRawFd;
    let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
    // SAFETY: the file is open, and no memory is involved.
    match unsafe { libc::fallocate(file.as_raw_fd(), mode, at as i64, len as i64) } {
        0 => Ok(()),
        _ => Err(Error::last_os_error()),
    }
}

/// The writes that `dm-log-writes` has recorded, see `drivers/md/dm-log-writes.c` in Linux.
pub struct Recording {
    file: File,
    /// Of the next entry.
    at: u64,
    left: u64,
}

pub struct Entry {
    sector: u64,
    sectors: u64,
    /// Where its data is in the recording.
    data: u64,
    flags: u64,
    pub mark: Option<String>,
}

impl Entry {
    const FLUSH: u64 = 1;
    const DISCARD: u64 = 4;
    const MARK: u64 = 8;

    pub fn is_flush(&self) -> bool {
        self.flags & Self::FLUSH != 0
    }
}

impl Recording {
    const MAGIC: u64 = 0x006a_7366_7773_6872;

    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let mut head = [0; 28];
        file.read_exact_at(&mut head, 0)?;
        let number = |at: usize| u64::from_le_bytes(head[at..at + 8].try_into().unwrap());
        let sector = u32::from_le_bytes(head[24..].try_into().unwrap());
        if (number(0), number(8), u64::from(sector)) != (Self::MAGIC, 1, SECTOR) {
            return Err(Error::other(format!(
                "{} is no recording: {head:x?}",
                path.display()
            )));
        }
        Ok(Self {
            file,
            at: SECTOR,
            left: number(16),
        })
    }

    pub fn next(&mut self) -> Result<Option<Entry>> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        let mut head = [0; SECTOR as usize];
        self.file.read_exact_at(&mut head, self.at)?;
        let number = |at: usize| u64::from_le_bytes(head[at..at + 8].try_into().unwrap());
        let (flags, data_len) = (number(16), number(24) as usize);
        let mut entry = Entry {
            sector: number(0),
            sectors: number(8),
            data: self.at + SECTOR,
            flags,
            mark: None,
        };
        self.at = entry.data;
        if flags & Entry::MARK != 0 {
            let text = &head[32..32 + data_len.min(head.len() - 32)];
            let text = String::from_utf8_lossy(text);
            entry.mark = Some(text.trim_end_matches('\0').into());
        } else if flags & Entry::DISCARD == 0 {
            self.at += entry.sectors * SECTOR;
        }
        Ok(Some(entry))
    }

    /// Do to `disk` what this entry says.
    pub fn replay(&self, entry: &Entry, disk: &File) -> Result<()> {
        let (at, len) = (entry.sector * SECTOR, entry.sectors * SECTOR);
        if len == 0 || entry.mark.is_some() {
            return Ok(());
        }
        if entry.flags & Entry::DISCARD != 0 {
            return punch(disk, at, len);
        }
        let mut data = vec![0; len as usize];
        self.file.read_exact_at(&mut data, entry.data)?;
        disk.write_all_at(&data, at)
    }
}
