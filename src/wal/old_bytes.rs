//! What the bytes of a leaf were before a change, so that recovery can repair a leaf that was only
//! partly written.
//!
//! A disk guarantees only blocks that are much smaller than a page. After a power failure, a leaf in
//! `data.pax` can therefore consist of blocks from different times. It can only be wrong where
//! something has changed since the log began, and the first record of such a change has the bytes from
//! before. Recovery puts them back, which gives the leaf as it was when the log began, and then
//! applies the records as usual. Splits and compactions log the whole leaf, which needs no repair.
//!
//! This only works if
//! - every change of a leaf is logged, apart from its checksum and its hints, and
//! - replaying a record changes exactly the bytes that the change itself has changed. A power failure
//!   can interrupt recovery too, and then the blocks come from both.

use crate::error::{Error, Result};
use crate::page::{PageBuf, PageHeader, checksum_without_hints, stamp_page_checksum};
use crate::types::{Lsn, PageId, decode_bytes, encode_bytes, read_u8, read_u32};

/// Old bytes are kept in units of this size.
const WORD: usize = 8;
/// The word of the page's LSN.
const LSN_WORD: usize = 2;
/// Compared at once, because most of a leaf stays the same.
const BLOCK: usize = 64;

const HAS_RUNS: u8 = 1;
const HAS_CHECKSUM: u8 = 2;

/// Part of a record that changes a leaf.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OldBytes {
    /// The leaf before its first change since the log began, see [`checksum_without_hints`].
    checksum: Option<u32>,
    /// For each run of words the number of the first one and how many there are, both as `u16`, and
    /// then the words. Only those that no earlier record of this log has.
    runs: Vec<u8>,
}

impl OldBytes {
    /// More than any [`Self::encode`] adds to a record.
    pub(crate) const fn max_len(page_size: usize) -> usize {
        // At worst every other word has changed, and each needs a run of its own.
        page_size + 64
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        let runs = if self.runs.is_empty() { 0 } else { HAS_RUNS };
        let checksum = self.checksum.map_or(0, |_| HAS_CHECKSUM);
        out.push(runs | checksum);
        if let Some(checksum) = self.checksum {
            out.extend_from_slice(&checksum.to_le_bytes());
        }
        if runs != 0 {
            encode_bytes(&self.runs, out);
        }
    }

    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self> {
        let flags = read_u8(input)?;
        if flags & !(HAS_RUNS | HAS_CHECKSUM) != 0 {
            return Err(Error::InvalidSchema(format!(
                "invalid flags {flags} of old bytes"
            )));
        }
        let checksum = match flags & HAS_CHECKSUM {
            0 => None,
            _ => Some(read_u32(input)?),
        };
        let runs = match flags & HAS_RUNS {
            0 => Vec::new(),
            _ => decode_bytes(input)?,
        };
        let old = Self { checksum, runs };
        old.each_run(|_, _| Ok(()))?;
        Ok(old)
    }

    fn push(&mut self, page: &[u8], words: std::ops::Range<usize>) {
        self.runs
            .extend_from_slice(&(words.start as u16).to_le_bytes());
        self.runs
            .extend_from_slice(&(words.len() as u16).to_le_bytes());
        self.runs
            .extend_from_slice(&page[words.start * WORD..words.end * WORD]);
    }

    /// Call `visit` with the number of the first word and the bytes of each run.
    fn each_run(&self, mut visit: impl FnMut(usize, &[u8]) -> Result<()>) -> Result<()> {
        let mut rest = self.runs.as_slice();
        while !rest.is_empty() {
            let run = rest.split_first_chunk::<4>().and_then(|(head, rest)| {
                let first = u16::from_le_bytes([head[0], head[1]]);
                let words = u16::from_le_bytes([head[2], head[3]]);
                let (bytes, rest) = rest.split_at_checked(usize::from(words) * WORD)?;
                (words > 0).then_some((usize::from(first), bytes, rest))
            });
            let Some((first, bytes, after)) = run else {
                return Err(Error::InvalidSchema("invalid run of old bytes".into()));
            };
            visit(first, bytes)?;
            rest = after;
        }
        Ok(())
    }
}

/// Which words of a leaf the log has already. Only the first value of a word counts, so logging it
/// again would be a waste.
///
/// Belongs to a frame of the buffer pool. If that gets another page, this is forgotten, and at worst
/// some words are logged once more.
#[derive(Debug, Default)]
pub(crate) struct LoggedWords {
    page_id: PageId,
    /// The first LSN of the log that has them.
    log_start: Lsn,
    /// The log has an image of the page.
    image: bool,
    /// A bit for each word.
    words: Vec<u64>,
}

impl LoggedWords {
    /// The log that begins with `log_start` has an image of the page.
    pub(crate) fn image_logged(&mut self, page_id: PageId, log_start: Lsn) {
        self.forget();
        self.page_id = page_id;
        self.log_start = log_start;
        self.image = true;
    }

    /// Nothing is known about the log.
    pub(crate) fn forget(&mut self) {
        self.image = false;
        self.words.clear();
    }

    /// What the record of a change from `before` to `after` needs. It counts as logged from now on,
    /// so call [`Self::forget`] if that fails. Clears the hints in `before`.
    pub(crate) fn old_bytes(
        &mut self,
        before: &mut [u8],
        after: &[u8],
        log_start: Lsn,
    ) -> Result<OldBytes> {
        debug_assert_eq!(before.len(), after.len());
        let page_id = PageHeader::read_page_id(before);
        // Anything that the log has about a page gives it a newer LSN.
        let is_first = PageHeader::read_lsn(before) < log_start;
        if is_first || self.page_id != page_id || self.log_start != log_start {
            self.forget();
            self.page_id = page_id;
            self.log_start = log_start;
        }
        let mut old = OldBytes::default();
        if self.image {
            return Ok(old);
        }
        self.words
            .resize(before.len().div_ceil(WORD).div_ceil(64), 0);
        if is_first {
            // The caller changes the LSN after this.
            old.push(before, LSN_WORD..LSN_WORD + 1);
        }
        let mut run = 0..0;
        let (old_blocks, new_blocks) =
            (before.as_chunks::<BLOCK>().0, after.as_chunks::<BLOCK>().0);
        let blocks = old_blocks.iter().zip(new_blocks);
        for (number, _) in blocks.enumerate().filter(|(_, (old, new))| old != new) {
            let first = number * BLOCK / WORD;
            for word in first..first + BLOCK / WORD {
                let bytes = match word {
                    // The rest of this word is the checksum, which only counts on disk.
                    0 => 0..4,
                    _ => word * WORD..(word + 1) * WORD,
                };
                let bit = 1 << (word % 64);
                if before[bytes.clone()] == after[bytes] || self.words[word / 64] & bit != 0 {
                    continue;
                }
                self.words[word / 64] |= bit;
                if run.end != word {
                    if !run.is_empty() {
                        old.push(before, run);
                    }
                    run = word..word;
                }
                run.end = word + 1;
            }
        }
        if !run.is_empty() {
            old.push(before, run);
        }
        if is_first {
            old.checksum = Some(checksum_without_hints(before)?);
        }
        Ok(old)
    }
}

/// A leaf with a wrong checksum, while recovery reads the log.
pub(crate) struct DamagedLeaf {
    page: PageBuf,
    /// The words that were put back, as in [`LoggedWords::words`].
    words: Vec<u64>,
    checksum: Option<u32>,
}

impl DamagedLeaf {
    pub(crate) fn new(page: PageBuf) -> Self {
        Self {
            words: vec![0; page.len().div_ceil(WORD).div_ceil(64)],
            page,
            checksum: None,
        }
    }

    /// Put back what a record has. Call this for all records of the leaf in the order of the log.
    pub(crate) fn put_back(&mut self, old: &OldBytes) -> Result<()> {
        self.checksum = self.checksum.or(old.checksum);
        let words = &mut self.words;
        self.page.with_mut(|page| {
            old.each_run(|first, bytes| {
                for (word, bytes) in (first..).zip(bytes.as_chunks::<WORD>().0) {
                    let bit = 1 << (word % 64);
                    let Some(seen) = words.get_mut(word / 64) else {
                        return Err(Error::InvalidSchema("old bytes are not in the page".into()));
                    };
                    if *seen & bit == 0 {
                        *seen |= bit;
                        page[word * WORD..(word + 1) * WORD].copy_from_slice(bytes);
                    }
                }
                Ok(())
            })
        })
    }

    /// The leaf as it was when the log began, without its hints. `None` if something is damaged that
    /// the log does not explain.
    pub(crate) fn repaired(mut self) -> Option<PageBuf> {
        let checksum = self.page.with_mut(checksum_without_hints).ok()?;
        if self.checksum != Some(checksum) {
            return None;
        }
        self.page.with_mut(stamp_page_checksum);
        Some(self.page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::PageType;

    const PAGE: usize = 8192;

    fn page(lsn: u64) -> Vec<u8> {
        let mut page: Vec<u8> = (0..PAGE).map(|i| (i % 251) as u8).collect();
        PageHeader {
            page_type: PageType::IndexLeaf,
            flags: 0,
            checksum: 0,
            page_id: PageId(7),
            table_id: crate::types::TableId(1),
            lsn: Lsn(lsn),
            schema_version: 0,
        }
        .write_to(&mut page);
        page
    }

    /// Change `at`, and return the old bytes as recovery gets them.
    fn change(page: &mut [u8], logged: &mut LoggedWords, at: &[usize], lsn: u64) -> OldBytes {
        let mut before = page.to_vec();
        for &at in at {
            page[at] ^= 0xff;
        }
        let old = logged.old_bytes(&mut before, page, Lsn(10)).unwrap();
        PageHeader::write_lsn(page, Lsn(lsn));
        let mut bytes = Vec::new();
        old.encode(&mut bytes);
        assert!(bytes.len() <= OldBytes::max_len(PAGE));
        let mut input = bytes.as_slice();
        assert_eq!(OldBytes::decode(&mut input).unwrap(), old);
        assert!(input.is_empty());
        old
    }

    fn page_buf(bytes: &[u8]) -> PageBuf {
        let mut page = PageBuf::from_bytes(bytes);
        page.with_mut(stamp_page_checksum);
        page
    }

    #[test]
    fn a_word_is_logged_once() {
        let mut page = page(5);
        let mut logged = LoggedWords::default();
        let first = change(&mut page, &mut logged, &[100, 101, 4000], 11);
        assert!(first.checksum.is_some());
        // The LSN, and one word at each place.
        assert_eq!(first.runs.len(), 3 * (4 + WORD));
        let second = change(&mut page, &mut logged, &[100, 5000], 12);
        assert_eq!(second.checksum, None);
        assert_eq!(second.runs.len(), 4 + WORD);
        assert_eq!(
            change(&mut page, &mut logged, &[100, 4001], 13),
            OldBytes::default()
        );
        logged.forget();
        assert_eq!(
            change(&mut page, &mut logged, &[100], 14).runs.len(),
            4 + WORD
        );
        logged.image_logged(PageId(7), Lsn(10));
        assert_eq!(
            change(&mut page, &mut logged, &[200], 15),
            OldBytes::default()
        );
        // The frame has got another page.
        logged.image_logged(PageId(8), Lsn(10));
        assert!(!change(&mut page, &mut logged, &[200], 16).runs.is_empty());
        // Another log has begun since.
        logged.image_logged(PageId(7), Lsn(9));
        assert!(!change(&mut page, &mut logged, &[200], 17).runs.is_empty());
    }

    #[test]
    fn any_mixture_of_blocks_is_repaired() {
        let start = page(5);
        let mut page = start.clone();
        let mut logged = LoggedWords::default();
        let mut versions = vec![page_buf(&page)];
        let mut records = Vec::new();
        let everything: Vec<usize> = (32..PAGE).step_by(16).collect();
        let changes: [&[usize]; 4] = [&[40, 600, 8191], &[40, 41, 1030], &everything, &[600]];
        for (lsn, at) in (11..).zip(changes) {
            // The buffer pool has evicted the leaf, so some words are logged again.
            if lsn == 12 {
                logged.forget();
            }
            records.push(change(&mut page, &mut logged, at, lsn));
            versions.push(page_buf(&page));
        }
        for mix in 0..200usize {
            let mut torn = vec![0; PAGE];
            for (block, bytes) in torn.as_chunks_mut::<512>().0.iter_mut().enumerate() {
                let version = &versions[(mix * 31 + block * (mix % 7 + 1)) % versions.len()];
                bytes.copy_from_slice(&version[block * 512..][..512]);
            }
            let repair = |torn: &[u8]| {
                let mut leaf = DamagedLeaf::new(PageBuf::from_bytes(torn));
                records.iter().for_each(|old| leaf.put_back(old).unwrap());
                leaf.repaired()
            };
            assert_eq!(repair(&torn).unwrap()[..], page_buf(&start)[..]);
            // No record has this byte.
            torn[56] ^= 1;
            assert!(repair(&torn).is_none());
        }
    }

    #[test]
    fn invalid_old_bytes_are_refused() {
        let decode = |bytes: &[u8]| OldBytes::decode(&mut &bytes[..]);
        assert!(decode(&[]).is_err());
        assert!(decode(&[4]).is_err());
        assert!(decode(&[HAS_CHECKSUM, 1, 2]).is_err());
        // A run without words, and one that is cut off.
        assert!(decode(&[HAS_RUNS, 4, 0, 0, 0, 1, 0, 0, 0]).is_err());
        assert!(decode(&[HAS_RUNS, 5, 0, 0, 0, 1, 0, 1, 0, 9]).is_err());
        let mut far = vec![HAS_RUNS, 12, 0, 0, 0, 0xff, 0xff, 1, 0];
        far.extend([0; WORD]);
        let far = decode(&far).unwrap();
        assert!(DamagedLeaf::new(page_buf(&page(5))).put_back(&far).is_err());
    }
}
