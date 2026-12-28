//! Power failures. `dm-log-writes` records what a disk was asked to write, and when it was told to
//! write its cache. Every beginning of the recording is what a power failure could have left.

use std::fs::File;
use std::io::Result;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;

use fdb::{Database, DbConfig, SqlSession};

use crate::device::{self, Loop, Mapped, Mount, Recording};
use crate::statements::{Rng, Rows, change};
use crate::{SETUP, check, config};

const DISK: u64 = 256 << 20;
/// Only what is written takes space.
const RECORDING: u64 = 4 << 30;
const STEPS: i64 = 40;

fn has_journal(seed: u64) -> bool {
    !seed.is_multiple_of(3)
}

/// How many moments of a recording to check.
const POINTS: usize = 16;

struct Step {
    sql: String,
    /// The rows, and whether the index `other` exists, after this and all steps before.
    after: (Rows, bool),
}

/// What a run does. This only depends on the seed, so that a recording can be checked again.
fn plan(seed: u64) -> (DbConfig, Vec<Step>, Rng) {
    let mut rng = Rng(seed);
    rng.below(1);
    let config = config(&mut rng);
    let mut steps = vec![Step {
        sql: SETUP.into(),
        after: Default::default(),
    }];
    for step in 0..STEPS {
        let (mut rows, mut other) = steps.last().unwrap().after.clone();
        let sql = match rng.below(12) {
            0 | 1 => "CHECKPOINT".into(),
            2 => "VACUUM t".into(),
            3 => {
                other = !other;
                match other {
                    true => "CREATE INDEX other ON t (n, id)".into(),
                    false => "DROP INDEX other".into(),
                }
            }
            4 => {
                let sql = (0..2 + rng.below(3) as i64)
                    .map(|i| change(&mut rng, step * 10 + 2000 + i, &mut rows, 40, 3000))
                    .collect::<Vec<_>>();
                format!("BEGIN; {}; COMMIT", sql.join("; "))
            }
            _ => change(&mut rng, step, &mut rows, 40, 3000),
        };
        steps.push(Step {
            sql,
            after: (rows, other),
        });
    }
    (config, steps, rng)
}

pub fn run(dir: &Path, seed: u64) -> Result<()> {
    let (config, steps, _) = plan(seed);
    let [start, disk, log] = ["start", "disk", "recording"].map(|name| dir.join(name));
    device::format(&start, DISK, has_journal(seed))?;
    device::copy(&start, &disk)?;
    device::sparse(&log, RECORDING)?;
    {
        let (disk, log) = (Loop::new(&disk)?, Loop::new(&log)?);
        let mapped = Mapped::recorded(&format!("power-{seed}"), &disk, &log)?;
        let mount = Mount::new(&mapped.device(), &dir.join("mount"))?;
        let db = Arc::new(Database::open(mount.dir.join("db"), config).unwrap());
        let mut session = SqlSession::new(db);
        for (number, step) in steps.iter().enumerate() {
            let sql = &step.sql;
            let done = session.execute_batch(sql);
            done.unwrap_or_else(|err| panic!("power {seed}: {sql:.80}: {err}"));
            // From here on, the step was reported.
            mapped.mark(&number.to_string())?;
        }
    }
    std::fs::remove_file(disk)?;
    check_recording(dir, seed)
}

pub fn replay(dir: &Path) -> Result<()> {
    let name = dir.file_name().and_then(|name| name.to_str()).unwrap_or("");
    let seed = name
        .strip_prefix("power-")
        .and_then(|seed| seed.parse().ok());
    let seed = seed.ok_or_else(|| std::io::Error::other("not a directory of `power`"))?;
    check_recording(&dir.canonicalize()?, seed)?;
    println!("the recording passed");
    Ok(())
}

fn check_recording(dir: &Path, seed: u64) -> Result<()> {
    let (config, steps, mut rng) = plan(seed);
    // The numbers of all entries after the first step, and of those that wrote the cache.
    let (mut all, mut flushes) = (Vec::new(), Vec::new());
    let mut recording = Recording::open(&dir.join("recording"))?;
    let mut number = 0;
    while let Some(entry) = recording.next()? {
        number += 1;
        if entry.mark.is_some() || !all.is_empty() {
            all.push(number);
            if entry.is_flush() {
                flushes.push(number);
            }
        }
    }
    assert!(flushes.len() > steps.len() / 2, "{} flushes", flushes.len());
    let mut points: Vec<_> = (0..POINTS)
        .map(|n| rng.pick(if n % 2 == 0 { &all } else { &flushes }))
        .collect();
    points.push(number);
    points.sort_unstable();
    points.dedup();

    let [base, test] = ["base", "test"].map(|name| dir.join(name));
    let _ = std::fs::remove_file(&base);
    device::copy(&dir.join("start"), &base)?;
    let base_file = File::options().write(true).open(&base)?;
    let mut recording = Recording::open(&dir.join("recording"))?;
    let (mut number, mut reported, mut skipped) = (0, 0, 0);
    for point in points {
        while number < point {
            let entry = recording.next()?.expect("counted before");
            recording.replay(&entry, &base_file)?;
            if let Some(step) = entry.mark.as_ref().and_then(|mark| mark.parse().ok()) {
                reported = step;
            }
            number += 1;
        }
        let _ = std::fs::remove_file(&test);
        device::copy(&base, &test)?;
        if !has_journal(seed) {
            // As at the start of the computer.
            if device::check_file_system(&test)? {
                skipped += 1;
                continue;
            }
        }
        let disk = Loop::new(&test)?;
        let mount = Mount::new(&disk.device, &dir.join("mount"))?;
        let place = || {
            format!(
                "power {seed}: entry {point} of {}, after step {reported}",
                all.len()
            )
        };
        let files = mount.dir.join("db");
        let state = catch_unwind(AssertUnwindSafe(|| check(&files, &config)));
        let state = state.unwrap_or_else(|_| panic!("{}", place()));
        // The next step can have been on its way.
        let possible = &steps[reported..steps.len().min(reported + 2)];
        assert!(
            possible.iter().any(|step| step.after == state),
            "{}: {:.80} and {:.80}: {} rows and {} instead of {:?}",
            place(),
            possible[0].sql,
            possible.last().unwrap().sql,
            state.0.len(),
            state.1,
            (possible.iter().map(|s| (s.after.0.len(), s.after.1))).collect::<Vec<_>>()
        );
    }
    if skipped > 0 {
        println!("power {seed}: {skipped} moments skipped, because ext4 had lost a file");
    }
    Ok(())
}
