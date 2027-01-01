//! Only the first rows of each partition (PL-14).
//!
//! `ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) … WHERE r <= 3` needs three rows of each partition.
//! So the others go away before the window sorts its input. The window numbers what is left, and the
//! filter above it still decides. This may therefore keep too many rows, and stop at any time.

use hashbrown::HashTable;

use super::*;
use crate::exec::pipeline::sort::gather_survivors_into_batch;
use crate::exec::spill::run_file::{hash_bytes_seeded, spill_gather_row_bytes};

/// With more rows for each partition, sorting all of them costs about the same.
pub(crate) const MOST_ROWS: usize = 32;
/// So many rows that are not needed can stay in memory, if they are less than three quarters.
const SPARE_ROWS: usize = 16 * 1024;
/// After this many rows, most of them have to be unnecessary.
const TRIAL_ROWS: usize = 64 * 1024;

/// What became of a batch.
pub(super) enum Taken {
    Yes,
    /// Yes, but it makes no sense to go on.
    Last,
    /// The caller has to sort it.
    No(ExecBatch),
}

/// A row of a batch.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    batch: u32,
    row: u32,
}

/// The keys of the rows of a batch.
struct Keys {
    partition: EncodedKeys,
    order: EncodedKeys,
}

/// The first rows of each partition among those that one thread has seen.
pub(super) struct FirstRows {
    /// Rows for each partition.
    most: usize,
    /// Numbers of partitions, by the hash of their key.
    partitions: HashTable<u32>,
    hashes: Vec<u64>,
    counts: Vec<u32>,
    /// `most` places for each partition, of which the first ones are used, in order.
    places: Vec<Place>,
    batches: Vec<StagedBatch>,
    /// As many as `batches`.
    keys: Vec<Keys>,
    staged_bytes: usize,
    /// Rows in `batches`, in `places`, and all that came.
    staged_rows: usize,
    first_rows: usize,
    seen_rows: usize,
    /// For `batches`.
    template: MemoryReservation,
    /// For everything else.
    memory: MemoryReservation,
}

impl FirstRows {
    pub(super) fn new(most: usize, ctx: &ExecContext<'_>) -> Self {
        Self {
            most,
            partitions: HashTable::new(),
            hashes: Vec::new(),
            counts: Vec::new(),
            places: Vec::new(),
            batches: Vec::new(),
            keys: Vec::new(),
            staged_bytes: 0,
            staged_rows: 0,
            first_rows: 0,
            seen_rows: 0,
            template: ctx.reserve_memory("window_first_rows"),
            memory: ctx.reserve_memory("window_first_keys"),
        }
    }

    pub(super) fn staged_bytes(&self) -> usize {
        self.staged_bytes
    }

    /// Adds the rows of `batch`. Unless the result is [`Taken::Yes`], the caller has to sort what
    /// [`Self::into_batches`] returns, and all rows that come later.
    pub(super) fn consume(
        &mut self,
        batch: ExecBatch,
        sink: &WindowSink,
        ctx: &ExecContext<'_>,
    ) -> Result<Taken> {
        // A row with a weight stands for several.
        if batch.weights.is_some() {
            return Ok(Taken::No(batch));
        }
        let rows = batch.num_rows();
        let count = checked_row_count_u32(rows, "window")?;
        let mut memory = ctx.reserve_memory("window_first_keys");
        let keys = match self.encode(&batch, sink, &mut memory, ctx) {
            Ok(keys) => keys,
            Err(Error::MemoryLimitExceeded { .. }) => return Ok(Taken::No(batch)),
            Err(error) => return Err(error),
        };
        // As if each row had a partition of its own.
        let most_new = rows.saturating_mul(self.partition_bytes());
        if !is_ok(memory.try_grow(most_new.saturating_mul(2)))?
            || !sink
                .spill_gate
                .fund(&sink.input_schema, &sink.keys(), &batch, ctx)?
        {
            return Ok(Taken::No(batch));
        }
        let number = checked_row_count_u32(self.batches.len(), "window")?;
        self.keys.push(keys);
        let mut poller = Poller::default();
        let mut is_needed = false;
        for row in 0..count {
            poller.spend(32)?;
            is_needed |= self.add(Place { batch: number, row });
        }
        self.seen_rows = self.seen_rows.saturating_add(rows);
        if !is_needed {
            self.keys.pop();
            return Ok(Taken::Yes);
        }
        let stage = sink.spill_gate.read().unwrap();
        let prepared = StagedBatch::prepare(batch, &self.template, self.staged_bytes, None)?;
        drop(stage);
        let (staged, pressure) = match prepared {
            PrepareStage::Ready { staged, pressure } => (staged, pressure),
            PrepareStage::NeedCapacity { batch, .. } => return Ok(Taken::No(batch)),
        };
        self.staged_bytes = self.staged_bytes.saturating_add(staged.reserved_bytes());
        self.staged_rows += rows;
        self.batches.push(staged);
        self.memory.absorb(&mut memory);
        self.memory.resize(self.state_bytes())?;
        let is_full = self.staged_rows > SPARE_ROWS && self.staged_rows / 4 > self.first_rows;
        let is_scarce = pressure == MemoryPressure::ShouldSpill;
        if (is_full || is_scarce) && !self.compact(sink, ctx)?
            || is_scarce && ctx.memory_manager().should_spill()
            || self.seen_rows > TRIAL_ROWS && self.first_rows / 9 > self.seen_rows / 10
        {
            return Ok(Taken::Last);
        }
        Ok(Taken::Yes)
    }

    fn encode(
        &self,
        batch: &ExecBatch,
        sink: &WindowSink,
        memory: &mut MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<Keys> {
        let batch = &batch.batch;
        let mut of_order = ctx.reserve_memory("window_first_keys");
        let keys = Keys {
            partition: encode_partition_keys(batch, &sink.partition_by, ctx.params, Some(memory))?,
            order: encode_order_keys(batch, &sink.order_by, ctx.params, Some(&mut of_order))?,
        };
        memory.absorb(&mut of_order);
        Ok(keys)
    }

    /// Memory for one partition besides its rows. The table can be half empty.
    fn partition_bytes(&self) -> usize {
        self.most * size_of::<Place>() + size_of::<u64>() + 4 * size_of::<u32>()
    }

    fn state_bytes(&self) -> usize {
        let keys = (self.keys.iter())
            .map(|keys| keys.partition.memory_bytes() + keys.order.memory_bytes())
            .sum::<usize>();
        keys + self.partitions.allocation_size()
            + self.hashes.capacity() * size_of::<u64>()
            + self.counts.capacity() * size_of::<u32>()
            + self.places.capacity() * size_of::<Place>()
    }

    /// Whether the row is now one of the first ones. Of equal rows, the one that came first stays.
    fn add(&mut self, place: Place) -> bool {
        let Self {
            most,
            partitions,
            hashes,
            counts,
            places,
            keys,
            ..
        } = self;
        let partition_key = |place: Place| {
            keys[place.batch as usize]
                .partition
                .key_at(place.row as usize)
        };
        let order_key = |place: Place| keys[place.batch as usize].order.key_at(place.row as usize);
        let key = partition_key(place);
        let hash = hash_bytes_seeded(key, 0);
        let first_place = |partition: u32| partition as usize * *most;
        let found = partitions.find(hash, |&partition| {
            hashes[partition as usize] == hash
                && partition_key(places[first_place(partition)]) == key
        });
        let Some(&partition) = found else {
            // There are at most as many partitions as rows of staged batches.
            let partition = counts.len() as u32;
            partitions.insert_unique(hash, partition, |&other| hashes[other as usize]);
            hashes.push(hash);
            counts.push(1);
            places.push(place);
            places.resize(places.len() + *most - 1, Place::default());
            self.first_rows += 1;
            return true;
        };
        let start = first_place(partition);
        let count = counts[partition as usize] as usize;
        let of_partition = &mut places[start..start + *most];
        let key = order_key(place);
        let at = (of_partition[..count].iter())
            .rposition(|&other| order_key(other) <= key)
            .map_or(0, |before| before + 1);
        if at == *most {
            return false;
        }
        if count < *most {
            counts[partition as usize] += 1;
            self.first_rows += 1;
        }
        let end = (count + 1).min(*most);
        of_partition[at..end].rotate_right(1);
        of_partition[at] = place;
        true
    }

    /// Keep only the first rows in memory. `false` if there is no memory to copy them.
    fn compact(&mut self, sink: &WindowSink, ctx: &ExecContext<'_>) -> Result<bool> {
        if self.staged_rows == self.first_rows {
            return Ok(true);
        }
        let _stage = sink.spill_gate.read().unwrap();
        let mut memory = ctx.reserve_memory("window_first_gather");
        let mut poller = Poller::default();
        let entry = size_of::<(u32, u32, u32)>() + 2 * size_of::<usize>();
        if !is_ok(memory.try_grow(self.first_rows.saturating_mul(entry)))? {
            return Ok(false);
        }
        let mut rows = Vec::with_capacity(self.first_rows);
        let mut bytes = 0usize;
        let mut key_bytes = [0usize; 2];
        for (partition, &count) in self.counts.iter().enumerate() {
            let start = partition * self.most;
            for at in start..start + count as usize {
                poller.spend(16)?;
                let Place { batch, row } = self.places[at];
                rows.push((batch, row, at as u32));
                let keys = &self.keys[batch as usize];
                key_bytes[0] += keys.partition.key_at(row as usize).len();
                key_bytes[1] += keys.order.key_at(row as usize).len();
                let batch = &self.batches[batch as usize].batch().batch;
                bytes = bytes.saturating_add(spill_gather_row_bytes(batch, row as usize));
            }
        }
        let columns = sink.input_schema.fields().len();
        let arrays = columns.saturating_mul(384 + 64 * self.batches.len());
        let of_keys = key_bytes[0] + key_bytes[1] + 2 * size_of::<u32>() * (rows.len() + 1);
        if !is_ok(memory.try_grow(bytes.saturating_add(arrays).saturating_add(of_keys)))? {
            return Ok(false);
        }
        stop::sort(&mut rows, 0, |a, b| a.cmp(b))?;
        let gathered = gather_survivors_into_batch(&sink.input_schema, &self.batches, &rows)?;
        let mut keys = Keys {
            partition: EncodedKeys::with_capacity(rows.len(), key_bytes[0]),
            order: EncodedKeys::with_capacity(rows.len(), key_bytes[1]),
        };
        for (row, &(batch, from, at)) in (0u32..).zip(&rows) {
            poller.spend(16)?;
            let old = &self.keys[batch as usize];
            keys.partition
                .push_key(old.partition.key_at(from as usize))?;
            keys.order.push_key(old.order.key_at(from as usize))?;
            self.places[at as usize] = Place { batch: 0, row };
        }
        drop(rows);
        memory.resize(exec_batch_memory_bytes(&gathered))?;
        let staged = StagedBatch::from_parts(gathered, memory);
        self.staged_bytes = staged.reserved_bytes();
        self.staged_rows = self.first_rows;
        self.batches = vec![staged];
        self.keys = vec![keys];
        self.memory.resize(self.state_bytes())?;
        Ok(true)
    }

    /// All batches with first rows, without the others if there is enough memory to remove them.
    pub(super) fn finish(
        mut self,
        sink: &WindowSink,
        ctx: &ExecContext<'_>,
    ) -> Result<Vec<StagedBatch>> {
        self.compact(sink, ctx)?;
        Ok(self.into_batches())
    }

    pub(super) fn into_batches(self) -> Vec<StagedBatch> {
        self.batches
    }
}

/// Whether there is enough memory.
fn is_ok(grown: Result<MemoryPressure>) -> Result<bool> {
    match grown {
        Ok(_) => Ok(true),
        Err(Error::MemoryLimitExceeded { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}
