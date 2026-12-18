use super::*;

/// Unified in-memory block index for [`RunFileReader`].
#[derive(Debug)]
pub(super) enum RunIndex {
    /// Full per-block min/max fences: O(log B) seek + exact block pruning.
    FullFences(Vec<BlockIndexEntry>),
    /// Compact runs (unsorted HashAgg / spilled DeltaConsolidator): 16B `BlockLocation`s plus
    /// sampled fence anchors (every `stride` blocks, always including first and last for sorted
    /// runs) so prefix seek, upper-bound pruning, and inter-block validation stay accurate without
    /// retaining O(B) unbounded fence memory.
    CompactSampled {
        locs: Vec<BlockLocation>,
        anchors: Vec<(usize, Vec<u8>, Vec<u8>)>,
    },
    /// Large indexes: 24-byte locations carrying each entry's absolute offset in the sealed
    /// index, plus budgeted anchors. Exact fences are read from the run file on demand.
    Paged {
        locs: Locations,
        anchors: Vec<(usize, Vec<u8>, Vec<u8>)>,
    },
}

pub(super) fn compact_sorted_index(
    index: Vec<BlockIndexEntry>,
    reservation: Option<&mut MemoryReservation>,
) -> RunIndex {
    let n = index.len();
    let old_bytes = index
        .capacity()
        .saturating_mul(size_of::<BlockIndexEntry>())
        + index.iter().fold(0usize, |acc, e| {
            acc.saturating_add(e.min_key.len())
                .saturating_add(e.max_key.len())
        });
    let anchor_budget = reservation.as_deref().map_or(16 * 1024, |res| {
        (res.limit_bytes() / 256).clamp(2 * 1024, 16 * 1024)
    });
    let total_anchor_bytes = index.iter().fold(0usize, |acc, e| {
        acc.saturating_add(size_of::<(usize, Vec<u8>, Vec<u8>)>())
            .saturating_add(e.min_key.len())
            .saturating_add(e.max_key.len())
    });
    let stride = total_anchor_bytes.div_ceil(anchor_budget).max(1);
    let mut locs = Vec::with_capacity(n);
    let mut anchors = Vec::new();
    let mut kept_anchor_bytes = 0usize;
    let mut kept_total_bytes = 0usize;
    for (idx, entry) in index.into_iter().enumerate() {
        locs.push(BlockLocation {
            file_offset: entry.file_offset,
            block_len: entry.block_len,
            row_count: entry.row_count,
        });
        if idx == 0 || idx + 1 == n || idx % stride == 0 {
            let entry_key_bytes = entry.min_key.len().saturating_add(entry.max_key.len());
            let entry_total =
                entry_key_bytes.saturating_add(size_of::<(usize, Vec<u8>, Vec<u8>)>());
            if kept_total_bytes.saturating_add(entry_total) <= anchor_budget {
                kept_anchor_bytes = kept_anchor_bytes.saturating_add(entry_key_bytes);
                kept_total_bytes = kept_total_bytes.saturating_add(entry_total);
                anchors.push((idx, entry.min_key, entry.max_key));
            }
        }
    }
    let new_bytes = locs
        .capacity()
        .saturating_mul(size_of::<BlockLocation>())
        .saturating_add(
            anchors
                .capacity()
                .saturating_mul(size_of::<(usize, Vec<u8>, Vec<u8>)>()),
        )
        .saturating_add(kept_anchor_bytes);
    if let Some(res) = reservation
        && old_bytes > new_bytes
    {
        res.shrink(old_bytes - new_bytes);
    }
    RunIndex::CompactSampled { locs, anchors }
}

impl RunIndex {
    #[inline]
    pub(super) fn len(&self) -> usize {
        match self {
            RunIndex::FullFences(v) => v.len(),
            RunIndex::CompactSampled { locs, .. } => locs.len(),
            RunIndex::Paged { locs, .. } => locs.len(),
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(super) fn loc(&self, block_idx: usize) -> Result<Option<BlockLocation>> {
        Ok(match self {
            RunIndex::FullFences(v) => v.get(block_idx).map(|e| BlockLocation {
                file_offset: e.file_offset,
                block_len: e.block_len,
                row_count: e.row_count,
            }),
            RunIndex::CompactSampled { locs, .. } => locs.get(block_idx).copied(),
            RunIndex::Paged { locs, .. } => locs.get(block_idx)?.map(|paged| paged.loc),
        })
    }

    #[inline]
    pub(super) fn anchors(&self) -> &[(usize, Vec<u8>, Vec<u8>)] {
        match self {
            RunIndex::FullFences(_) => &[],
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => anchors,
        }
    }

    #[inline]
    pub(super) fn min_key(&self) -> Option<&[u8]> {
        match self {
            RunIndex::FullFences(v) => v.first().map(|e| e.min_key.as_slice()),
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => anchors
                .first()
                .filter(|(b, _, _)| *b == 0)
                .map(|(_, min_k, _)| min_k.as_slice()),
        }
    }

    #[inline]
    pub(super) fn max_key(&self) -> Option<&[u8]> {
        match self {
            RunIndex::FullFences(v) => v.last().map(|e| e.max_key.as_slice()),
            RunIndex::CompactSampled { locs, anchors } => anchors
                .last()
                .filter(|(b, _, _)| *b + 1 == locs.len())
                .map(|(_, _, max_k)| max_k.as_slice()),
            RunIndex::Paged { locs, anchors } => anchors
                .last()
                .filter(|(b, _, _)| *b + 1 == locs.len())
                .map(|(_, _, max_k)| max_k.as_slice()),
        }
    }

    /// Anchor-narrowed candidate range `[lo, hi)` for the first block whose maximum is at least
    /// `encoded_key`; `hi` itself is the answer when no block in the range qualifies.
    pub(super) fn anchor_seek_range(&self, encoded_key: &[u8]) -> (usize, usize) {
        let anchors = self.anchors();
        let a_pos = anchors.partition_point(|(_, _, max_k)| max_k.as_slice() < encoded_key);
        let hi = anchors.get(a_pos).map_or(self.len(), |(blk, _, _)| *blk);
        let lo = if a_pos == 0 {
            0
        } else {
            anchors[a_pos - 1].0 + 1
        };
        (lo.min(hi), hi)
    }

    pub(super) fn seek_block(&self, encoded_key: &[u8]) -> Option<usize> {
        match self {
            RunIndex::Paged { .. } => {
                // Conservative without file access: the earliest candidate block.
                let (lo, hi) = self.anchor_seek_range(encoded_key);
                (lo.min(hi) < self.len()).then_some(lo.min(hi))
            }
            RunIndex::FullFences(v) => {
                let idx = v.partition_point(|e| e.max_key.as_slice() < encoded_key);
                (idx < v.len()).then_some(idx)
            }
            RunIndex::CompactSampled { locs, anchors } => {
                if locs.is_empty() {
                    return None;
                }
                if anchors.is_empty() {
                    return Some(0);
                }
                let a_pos = anchors.partition_point(|(_, _, max_k)| max_k.as_slice() < encoded_key);
                if a_pos >= anchors.len() {
                    let last_blk = anchors[anchors.len() - 1].0;
                    return (last_blk + 1 < locs.len()).then_some(last_blk + 1);
                }
                let (anchor_blk, ref min_k, _) = anchors[a_pos];
                if encoded_key > min_k.as_slice() {
                    Some(anchor_blk)
                } else if a_pos == 0 {
                    Some(0)
                } else {
                    Some(anchors[a_pos - 1].0 + 1)
                }
            }
        }
    }

    /// True when block `block_idx` is provably wholly `>= hi` from retained fence anchors.
    pub(super) fn block_min_key_ge(&self, block_idx: usize, hi: &[u8]) -> bool {
        match self {
            RunIndex::FullFences(v) => v.get(block_idx).is_some_and(|e| e.min_key.as_slice() >= hi),
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => {
                let pos = anchors.partition_point(|(b, _, _)| *b <= block_idx);
                if pos == 0 {
                    return false;
                }
                let (a_blk, ref a_min, ref a_max) = anchors[pos - 1];
                if a_blk == block_idx {
                    a_min.as_slice() >= hi
                } else {
                    a_max.as_slice() >= hi
                }
            }
        }
    }

    /// True when block `block_idx` is provably wholly `> key` from retained fence anchors.
    pub(super) fn block_min_key_gt(&self, block_idx: usize, key: &[u8]) -> bool {
        match self {
            RunIndex::FullFences(v) => v.get(block_idx).is_some_and(|e| e.min_key.as_slice() > key),
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => {
                let pos = anchors.partition_point(|(b, _, _)| *b <= block_idx);
                if pos == 0 {
                    return false;
                }
                let (a_blk, ref a_min, ref a_max) = anchors[pos - 1];
                if a_blk == block_idx {
                    a_min.as_slice() > key
                } else {
                    a_max.as_slice() > key
                }
            }
        }
    }

    pub(super) fn validate_block_keys(
        &self,
        block_idx: usize,
        keys: Option<&EncodedKeys>,
        sorted: bool,
        path: &Path,
    ) -> Result<()> {
        if sorted != keys.is_some() {
            return Err(corrupt(
                path,
                format!("block {block_idx} FLAG_HAS_KEYS disagrees with run header"),
            ));
        }
        let Some(keys) = keys else {
            return Ok(());
        };
        if keys.is_empty() || !keys_are_sorted(keys) {
            return Err(corrupt(
                path,
                format!("block {block_idx} keys are empty or out of order"),
            ));
        }
        let first = keys.key_at(0);
        let last = keys.key_at(keys.len() - 1);
        match self {
            RunIndex::FullFences(v) => {
                let entry = &v[block_idx];
                if first != entry.min_key.as_slice() || last != entry.max_key.as_slice() {
                    return Err(corrupt(
                        path,
                        format!("block {block_idx} keys disagree with sparse block index fences"),
                    ));
                }
            }
            RunIndex::CompactSampled { anchors, .. } | RunIndex::Paged { anchors, .. } => {
                match anchors.binary_search_by_key(&block_idx, |(b, _, _)| *b) {
                    Ok(pos) => {
                        let (_, ref min_k, ref max_k) = anchors[pos];
                        if first != min_k.as_slice() || last != max_k.as_slice() {
                            return Err(corrupt(
                                path,
                                format!(
                                    "block {block_idx} keys disagree with sampled fence anchor"
                                ),
                            ));
                        }
                    }
                    Err(ins) => {
                        if ins > 0 && first < anchors[ins - 1].2.as_slice() {
                            return Err(corrupt(
                                path,
                                format!("block {block_idx} min_key precedes previous fence anchor"),
                            ));
                        }
                        if ins < anchors.len() && last > anchors[ins].1.as_slice() {
                            return Err(corrupt(
                                path,
                                format!("block {block_idx} max_key exceeds next fence anchor"),
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn max_loc_metric<F: Fn(BlockLocation) -> usize>(&self, f: F) -> usize {
        match self {
            RunIndex::FullFences(v) => v
                .iter()
                .map(|e| {
                    f(BlockLocation {
                        file_offset: e.file_offset,
                        block_len: e.block_len,
                        row_count: e.row_count,
                    })
                })
                .max()
                .unwrap_or(0),
            RunIndex::CompactSampled { locs, .. } => locs.iter().copied().map(f).max().unwrap_or(0),
            RunIndex::Paged { locs, .. } => locs.max_metric(f),
        }
    }
}
