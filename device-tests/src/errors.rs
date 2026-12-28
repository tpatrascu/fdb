//! A disk whose writes fail for a while, with `dm-flakey`. ext4 then usually ends its journal and
//! refuses everything until it is mounted again.

use std::io::Result;
use std::path::Path;
use std::sync::Arc;

use fdb::{Database, SqlSession};

use crate::device::{self, Loop, Mapped, Mount};
use crate::full::{check_states, step_fails_for_good};
use crate::statements::{Rng, Rows};
use crate::{SETUP, config};

const ROUNDS: usize = 3;
const STEPS: i64 = 30;

pub fn run(dir: &Path, seed: u64) -> Result<()> {
    let mut rng = Rng(seed);
    rng.below(1);
    let config = config(&mut rng);
    let file = dir.join("disk");
    device::format(&file, 256 << 20, true)?;
    let mut states = vec![Rows::new()];
    let mut log = Vec::new();
    for round in 0..=ROUNDS {
        if round > 0 {
            device::check_file_system(&file)?;
        }
        let disk = Loop::new(&file)?;
        let mapped = Mapped::plain(&format!("errors-{seed}"), &disk)?;
        let mount = Mount::new(&mapped.device(), &dir.join("mount"))?;
        let files = mount.dir.join("db");
        if round > 0 {
            check_states(&files, &config, &mut states, seed, &log);
        }
        if round == ROUNDS {
            break;
        }
        let db = Arc::new(Database::open(&files, config.clone()).unwrap());
        let mut session = SqlSession::new(db);
        if round == 0 {
            session.execute_batch(SETUP).unwrap();
        }
        // Later than the last step means never.
        let from = rng.below(STEPS as usize + 5) as i64;
        let until = from + 1 + rng.below(4) as i64;
        for step in 0..STEPS {
            if step == from || step == until {
                log.push(format!("{step}: fails {}", step == from));
                mapped.set_failing(step == from)?;
            }
            let number = round as i64 * 10_000 + step;
            if step_fails_for_good(&mut session, &mut rng, number, &mut states, &mut log) {
                break;
            }
        }
        // Closing may write something, and must not be needed for anything.
        drop(session);
        if rng.below(2) == 0 {
            mapped.set_failing(false)?;
            drop(mount);
        } else {
            drop(mount);
            mapped.set_failing(false)?;
        }
    }
    Ok(())
}
