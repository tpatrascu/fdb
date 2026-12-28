//! Prepare a physical rewrite of an ordered event-time trace. No output
//! relation or live run list changes until the entire rewrite succeeds.
use super::*;
use crate::exec::keys::{decode_ordered_timestamp_at, encode_temporal_predecessor_bounds};
use crate::types::Value;

impl ColumnarSpine {
    pub(crate) fn retain_since(
        &self,
        cutoff: i64,
        asc: bool,
        exceptional_below: i64,
        frozen: bool,
        prefix_len: impl Fn(&[u8]) -> Result<usize> + Send + Sync + 'static,
    ) -> Result<PreparedSpineUpdate> {
        let mut charge = self.reserve("retain_runs");
        charge.try_grow(self.published_runs.len() * size_of::<SpineRun>())?;
        let mut live = Vec::with_capacity(self.published_runs.len());
        let prefix_len = Arc::new(prefix_len);
        let skip: Option<super::super::merge::BlockSkip> = if frozen {
            None
        } else {
            let prefix_len = prefix_len.clone();
            let cancel = self.cancel.clone();
            Some(Arc::new(move |a, b| {
                if cancel.load(Ordering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                // A lexicographic time fence bounds the entire unit only
                // within a single partition. Retain the checked-arithmetic
                // exception region even if it is older than the cutoff.
                let p = prefix_len(a)?;
                if b.get(..p) != a.get(..p) || prefix_len(b)? != p {
                    return Ok(false);
                }
                let (lo, hi) = if asc { (a, b) } else { (b, a) };
                Ok(
                    decode_ordered_timestamp_at(hi, p, asc)?.is_some_and(|t| t < cutoff)
                        && decode_ordered_timestamp_at(lo, p, asc)?
                            .is_some_and(|t| t >= exceptional_below),
                )
            }))
        };
        for run in self.published_runs.iter() {
            if let (Some(expired), Some(a), Some(b)) = (&skip, run.min_key(), run.max_key())
                && expired(a, b)?
            {
                #[cfg(any(test, feature = "test-hooks"))]
                crate::exec::profile::count("expired_runs", 1);
                continue;
            }
            live.push(run.clone());
        }
        let snap = SpineSnapshot::from_runs(
            self.schema.clone(),
            Arc::new(SpineRuns::charged(live, charge)),
            self.memory.clone(),
            self.target_batch_size,
        );
        let mut winner = None;
        let mut previous = None;
        let mut scratch = self.reserve("retain_keys");
        let scan = snap.retention_scan(&self.cancel, skip)?;
        let (runs, _) = self.stage_scan(scan, true, |batch, keys| {
            let keys = keys.expect("keyed trace");
            let mut selected = Vec::new();
            let mut retained = EncodedKeys::new();
            let n = batch.num_rows();
            scratch
                .resize((0..n).fold(n * 16, |acc, i| acc.saturating_add(keys.key_at(i).len())))?;
            for i in 0..n {
                let key = keys.key_at(i);
                let p = prefix_len(key)?;
                let prefix = &key[..p];
                if let Some(t) = decode_ordered_timestamp_at(key, p, asc)?
                    && t < cutoff
                    && t >= exceptional_below
                {
                    if !frozen {
                        continue;
                    }
                    if previous.as_deref() != Some(prefix) {
                        previous = Some(prefix.to_vec());
                        winner = match encode_temporal_predecessor_bounds(
                            prefix,
                            SortKeyDir::asc(),
                            &Value::Timestamp(cutoff),
                            false,
                            false,
                        ) {
                            Some(b) => {
                                snap.seek_le_keyed(&b.lo, b.hi.as_deref(), None, &self.cancel)?
                            }
                            None => None,
                        };
                    }
                    if winner
                        .as_ref()
                        .and_then(|h| h.key.as_ref())
                        .map(|k| k.key_at(0))
                        != Some(key)
                    {
                        continue;
                    }
                }
                selected.push(i as u32);
                retained.push_key(key)?;
            }
            if selected.is_empty() {
                return Ok(None);
            }
            let kept = if selected.len() == n {
                batch.clone()
            } else {
                batch
                    .take(&UInt32Array::from(selected))?
                    .compact_sparse_views()?
            };
            Ok(Some((kept, retained)))
        })?;
        self.prepare_replacement(runs)
    }

    pub(crate) fn prepare_replacement(&self, runs: Vec<SpineRun>) -> Result<PreparedSpineUpdate> {
        // Use the ordinary compaction and run-list admission path against
        // empty levels. An empty replacement still invalidates checkpoint reuse.
        let mut empty = Self::new(
            self.schema.clone(),
            self.key_spec.clone(),
            self.mem_budget_bytes,
            self.memory.clone(),
            self.backing.clone(),
            self.target_batch_size,
            None,
        )?;
        empty.set_enable_bloom(self.enable_bloom);
        empty.set_cancellation(self.cancel.clone());
        let mut update = empty.prepare_from_staged_runs(runs)?;
        if update.is_noop {
            update.next_levels = empty.levels;
        }
        update.is_noop = false;
        Ok(update)
    }
}
