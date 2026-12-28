//! The entries that `CREATE INDEX` sorts together.

use crate::error::Result;
use crate::exec::stop;

/// Index entries in a limited amount of memory.
///
/// They share a few large blocks. One allocation for each would need up to twice the memory for
/// short keys, and freeing a million of them takes many milliseconds after a cancellation.
pub(super) struct IndexEntries {
    /// Never grow, so nothing is copied and no block exists twice.
    blocks: Vec<Vec<u8>>,
    refs: Vec<EntryRef>,
    block_len: usize,
    /// Capacity of all `blocks`.
    block_bytes: usize,
    limit: usize,
}

#[derive(Clone, Copy)]
struct EntryRef {
    start: u32,
    block: u16,
    /// An entry is shorter than a page, which has at most 64 KiB.
    len: u16,
}

const REF_BYTES: usize = size_of::<EntryRef>();

impl EntryRef {
    fn bytes(self, blocks: &[Vec<u8>]) -> &[u8] {
        let start = self.start as usize;
        &blocks[usize::from(self.block)][start..start + usize::from(self.len)]
    }
}

impl IndexEntries {
    /// Room for entries that need `limit` bytes with everything around them, also while they are
    /// sorted.
    pub(super) fn new(limit: usize) -> Self {
        Self {
            blocks: Vec::new(),
            refs: Vec::new(),
            block_len: limit / 64,
            block_bytes: 0,
            limit,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.refs.len()
    }

    /// The most memory that this needs with room for `refs` entries. [`Self::sort`] copies the
    /// references, and while `refs` grows, there are two of them, of which the old one is smaller.
    fn memory(&self, refs: usize) -> usize {
        self.block_bytes + 2 * refs * REF_BYTES
    }

    /// Add a copy of `entry`, or return `false` if there is no room for it. With `force`, there
    /// always is.
    pub(super) fn push(&mut self, entry: &[u8], force: bool) -> bool {
        let len = u16::try_from(entry.len()).expect("an entry is shorter than a page");
        let mut refs = self.refs.capacity();
        if self.refs.len() == refs {
            refs += (refs / 4).max(64);
        }
        let new_block = match self.blocks.last() {
            Some(block) if block.capacity() - block.len() >= entry.len() => 0,
            _ => self.block_len.max(entry.len()),
        };
        if !force && self.memory(refs) + new_block > self.limit {
            return false;
        }
        self.refs.reserve_exact(refs - self.refs.len());
        if new_block > 0 {
            let block = Vec::with_capacity(new_block);
            self.block_bytes += block.capacity();
            self.blocks.push(block);
        }
        let at = self.blocks.len() - 1;
        let block = &mut self.blocks[at];
        self.refs.push(EntryRef {
            start: u32::try_from(block.len()).expect("blocks are small"),
            block: u16::try_from(at).expect("there are few blocks"),
            len,
        });
        block.extend_from_slice(entry);
        true
    }

    /// Forget all entries but the first `len`. The memory of the others is free after
    /// [`Self::clear`]. Call it before [`Self::sort`].
    pub(super) fn truncate(&mut self, len: usize) {
        self.refs.truncate(len);
    }

    pub(super) fn clear(&mut self) {
        self.refs.clear();
        self.blocks.clear();
        self.block_bytes = 0;
    }

    /// Ends soon after the statement of this thread is cancelled.
    pub(super) fn sort(&mut self) -> Result<()> {
        let blocks = &self.blocks;
        let bytes = self.block_bytes;
        stop::sort(&mut self.refs, bytes, |a, b| {
            a.bytes(blocks).cmp(b.bytes(blocks))
        })
    }

    /// Put the entries from number `from` on into `batch`, in their order: as many as have at most
    /// `bytes` bytes together, but one at least. None if there are no more.
    pub(super) fn batch<'a>(&'a self, from: usize, bytes: usize, batch: &mut Vec<&'a [u8]>) {
        batch.clear();
        let mut left = bytes;
        for entry in &self.refs[from..] {
            let len = usize::from(entry.len);
            if len > left && !batch.is_empty() {
                break;
            }
            left = left.saturating_sub(len);
            batch.push(entry.bytes(&self.blocks));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::error::Error;

    /// An entry that differs for each `i`, in no order.
    fn entry(i: u32, len: usize) -> Vec<u8> {
        let mut entry = i.wrapping_mul(2_654_435_761).to_be_bytes().to_vec();
        entry.resize(len.max(4), 7);
        entry
    }

    #[test]
    fn entries_stay_below_the_limit_and_come_back_in_order() {
        let lens: [fn(u32) -> usize; 4] = [
            |_| 17,
            |_| 16_352,
            |i| [9, 16_352][i as usize % 2],
            |i| i as usize * 31 % 4_000,
        ];
        for limit in [1 << 20, 8 << 20] {
            for (case, len) in lens.iter().enumerate() {
                let mut entries = IndexEntries::new(limit);
                // The second time, after `clear`.
                for _ in 0..2 {
                    let mut expected = Vec::new();
                    for i in 0.. {
                        let entry = entry(i, len(i));
                        if !entries.push(&entry, false) {
                            break;
                        }
                        expected.push(entry);
                    }
                    let blocks: usize = entries.blocks.iter().map(Vec::capacity).sum();
                    let refs = entries.refs.capacity() * REF_BYTES;
                    assert!(
                        blocks + 2 * refs <= limit,
                        "case {case}: {blocks} + 2 * {refs}"
                    );
                    // Most of the memory is of use.
                    let used: usize = expected
                        .iter()
                        .map(|entry| entry.len() + 2 * REF_BYTES)
                        .sum();
                    assert!(used > limit / 10 * 7, "case {case}: {used} of {limit}");
                    expected.sort();
                    entries.sort().unwrap();
                    let (mut batch, mut at) = (Vec::new(), 0);
                    loop {
                        entries.batch(at, 20_000, &mut batch);
                        if batch.is_empty() {
                            break;
                        }
                        assert!(batch.iter().map(|entry| entry.len()).sum::<usize>() <= 20_000);
                        assert!(batch == expected[at..at + batch.len()]);
                        at += batch.len();
                    }
                    assert_eq!(at, expected.len());
                    entries.clear();
                }
            }
        }
    }

    #[test]
    fn entries_can_be_taken_back_and_one_always_fits_if_it_has_to() {
        let mut entries = IndexEntries::new(1);
        assert!(!entries.push(b"a", false));
        assert!(entries.push(b"b", true) && entries.push(b"a", true));
        entries.truncate(1);
        entries.push(b"", true);
        entries.sort().unwrap();
        let mut batch = Vec::new();
        entries.batch(0, 9, &mut batch);
        assert_eq!(batch, [b"".as_slice(), b"b"]);
        // One is there even if it is too long.
        entries.batch(1, 0, &mut batch);
        assert_eq!(batch, [b"b"]);
    }

    #[test]
    fn a_cancelled_sort_ends_before_the_entries_are_in_order() {
        let mut entries = IndexEntries::new(1 << 20);
        for i in 0..20_000 {
            assert!(entries.push(&entry(i, 17), false));
        }
        let flag = Arc::new(AtomicBool::new(true));
        let stopped = stop::polling(&flag, || entries.sort());
        assert!(matches!(stopped, Err(Error::Cancelled)));
    }
}
