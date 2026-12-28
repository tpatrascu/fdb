//! Where the benchmarks put their files. All of them write a lot, so each says how much room it
//! needs, and does not start if that could fill the disk or the memory of the computer.

use std::path::{Path, PathBuf};

const MIB: u64 = 1 << 20;

/// `$TMPDIR`, or `/tmp` without it, if a benchmark can run there that has files of up to `disk`
/// bytes at a time and needs `ram` bytes of memory. Otherwise says why not and ends the process
/// with status 2. Creates nothing. Without `/proc`, it can only check the disk space.
pub fn local_tmp(disk: u64, ram: u64) -> PathBuf {
    let dir = std::env::temp_dir();
    if let Err(reason) = check(&dir, disk, ram) {
        eprintln!("refusing: {reason}");
        std::process::exit(2);
    }
    dir
}

fn check(dir: &Path, disk: u64, ram: u64) -> Result<(), String> {
    let free_ram = available_memory();
    let free_disk = free_disk(dir).ok_or_else(|| format!("cannot run df on {}", dir.display()))?;
    println!(
        "footprint estimate: {} MiB memory of {} available, {} MiB disk of {} MiB free",
        ram / MIB,
        free_ram.map_or("unknown".into(), |free| format!("{} MiB", free / MIB)),
        disk / MIB,
        free_disk / MIB
    );
    if let Some(free_ram) = free_ram
        && ram > free_ram / 2
    {
        return Err(format!(
            "estimated memory {} MiB exceeds half of the available {} MiB",
            ram / MIB,
            free_ram / MIB
        ));
    }
    if let Some(kind) = fs_type(dir)
        && matches!(kind.as_str(), "tmpfs" | "ramfs" | "nfs" | "nfs4")
    {
        return Err(format!(
            "{} is on {kind}; set TMPDIR to a local disk, such as TMPDIR=/var/tmp",
            dir.display()
        ));
    }
    if disk > free_disk / 2 {
        return Err(format!(
            "estimated disk {} MiB exceeds half of the free {} MiB under {}",
            disk / MIB,
            free_disk / MIB,
            dir.display()
        ));
    }
    Ok(())
}

/// `MemAvailable` from `/proc/meminfo`, in bytes. `None` on systems other than Linux.
fn available_memory() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    let line = text.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1024)
}

/// Free bytes of the file system holding `dir`, from POSIX `df -Pk`.
fn free_disk(dir: &Path) -> Option<u64> {
    let out = std::process::Command::new("df")
        .arg("-Pk")
        .arg(dir)
        .output()
        .ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    let kib: u64 = text
        .lines()
        .nth(1)?
        .split_whitespace()
        .nth(3)?
        .parse()
        .ok()?;
    Some(kib * 1024)
}

/// File system type of the mount holding `dir`, from `/proc/mounts`.
fn fs_type(dir: &Path) -> Option<String> {
    let dir = dir.canonicalize().ok()?;
    let mounts = std::fs::read_to_string("/proc/mounts").ok()?;
    mounts
        .lines()
        .filter_map(|l| {
            let mut f = l.split_whitespace();
            let (_, point, kind) = (f.next()?, f.next()?, f.next()?);
            dir.starts_with(point)
                .then(|| (point.len(), kind.to_string()))
        })
        .max_by_key(|(len, _)| *len)
        .map(|(_, kind)| kind)
}
