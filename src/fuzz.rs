//! What the fuzz target `view` needs from inside of this crate. All other targets use public
//! functions, see `fuzz/src/targets.rs`. Normal builds do not have this module.

use std::path::Path;

use crate::checksum::crc32c;
use crate::dbsp::checkpoint::ViewManifest;
use crate::exec::block::{BLOCK_HEADER_LEN, BLOCK_MAGIC};
use crate::exec::spill::RunFileReader;
use crate::private_fs;

/// Put the checksum of `data[range]` at `at`, if both are inside.
fn stamp(data: &mut [u8], range: std::ops::Range<usize>, at: usize) {
    if let Some(crc) = data.get(range).map(crc32c)
        && let Some(place) = data.get_mut(at..at.saturating_add(4))
    {
        place.copy_from_slice(&crc.to_le_bytes());
    }
}

/// A manifest or a run of a view checkpoint. `scratch` is overwritten.
pub fn view(input: &[u8], scratch: &Path) {
    let mut bytes = input.to_vec();
    let len = bytes.len();
    if bytes.starts_with(b"FDBV") {
        if len < 20 {
            return;
        }
        bytes[8..16].copy_from_slice(&(len as u64).to_le_bytes());
        stamp(&mut bytes, 0..len - 4, len - 4);
        if let Ok(manifest) = ViewManifest::decode(&bytes) {
            assert_eq!(ViewManifest::decode(&manifest.encode()).unwrap(), manifest);
        }
        return;
    }
    if len < 80 {
        return;
    }
    let number = |bytes: &[u8], at: usize| {
        let field = bytes[at..at + 8].try_into().unwrap();
        usize::try_from(u64::from_le_bytes(field)).unwrap_or(usize::MAX)
    };
    // Schema, blocks, index, Bloom filter, header and footer, see `exec::spill::run_file`.
    let schema_len = number(&bytes, 48) & 0xffff_ffff;
    stamp(&mut bytes, 64..64 + schema_len, 52);
    let mut at = 64;
    while let Some(found) = bytes[at..]
        .windows(4)
        .position(|magic| magic == BLOCK_MAGIC)
    {
        at += found;
        let Some(end) = bytes.get(at + 16..at + 20).and_then(|field| {
            let payload = u32::from_le_bytes(field.try_into().unwrap()) as usize;
            Some(at + BLOCK_HEADER_LEN + payload).filter(|&end| end <= len)
        }) else {
            at += 4;
            continue;
        };
        let crc = crate::checksum::crc32c_update(
            crc32c(&bytes[at + 4..at + 20]),
            &bytes[at + BLOCK_HEADER_LEN..end],
        );
        bytes[at + 20..at + 24].copy_from_slice(&crc.to_le_bytes());
        at = end;
    }
    let (index, bloom) = (number(&bytes, 24), number(&bytes, 32));
    let index_end = if bloom == 0 { len - 16 } else { bloom };
    stamp(
        &mut bytes,
        index..index_end.saturating_sub(4),
        index_end.saturating_sub(4),
    );
    if bloom > 0 {
        stamp(&mut bytes, bloom..len - 20, len - 20);
    }
    stamp(&mut bytes, 4..60, 60);
    stamp(&mut bytes, len - 16..len - 4, len - 4);
    let mut file = private_fs::create(scratch).unwrap();
    std::io::Write::write_all(&mut file, &bytes).unwrap();
    drop(file);
    if let Ok(run) = RunFileReader::open_path(scratch.to_owned()) {
        for block in 0..run.block_count() {
            let _ = run.read_block(block);
        }
    }
}

/// The findings of the other targets are in `tests/fuzz_findings_tests.rs`.
#[cfg(test)]
#[test]
fn findings_of_the_target_view_stay_fixed() {
    let findings = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/fuzz");
    let scratch = std::env::temp_dir().join(format!("fdb_fuzz_view_{}", std::process::id()));
    for finding in std::fs::read_dir(findings).unwrap() {
        let finding = finding.unwrap();
        if finding.file_name().to_str().unwrap().starts_with("view-") {
            view(&std::fs::read(finding.path()).unwrap(), &scratch);
        }
    }
    let _ = std::fs::remove_file(scratch);
}
