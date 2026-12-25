//! `ARRAY_AGG` and `STRING_AGG`, which keep all values of a group until the end.
//!
//! The values are in a few large buffers. With an allocation for each value, freeing them would take
//! tens of milliseconds, and nothing can cancel that.

use arrow_array::{ListArray, StringViewArray, builder::make_view};
use arrow_buffer::{Buffer, OffsetBuffer};

use super::*;
use crate::types::MAX_ARRAY_ELEMENTS;

/// The values of a group in the order in which they arrived.
///
/// The format of a value is also that of a partial aggregate: if the aggregate has an order, the
/// length of the sort key as `u32` and the key, then what the aggregate itself writes.
#[derive(Default)]
struct Bag {
    /// Never grow, so nothing is copied and little is unused.
    chunks: Vec<Vec<u8>>,
    capacity: usize,
    /// The chunk of each value, and where it starts there.
    values: Vec<(u32, u32)>,
}

impl Bag {
    fn push(&mut self, value: &[u8]) -> Result<()> {
        let full = || Error::SqlExec("aggregate has too many values in a group".into());
        let last = self.chunks.last();
        if last.is_none_or(|last| last.capacity() - last.len() < value.len()) {
            let capacity = (self.capacity / 8).clamp(64, 1 << 20).max(value.len());
            // Most groups have few values.
            self.chunks.reserve_exact(usize::from(last.is_none()));
            self.chunks.push(Vec::with_capacity(capacity));
            self.capacity = self.capacity.saturating_add(capacity);
        }
        let chunk = u32::try_from(self.chunks.len() - 1).map_err(|_| full())?;
        let last = self.chunks.last_mut().expect("just added");
        let start = u32::try_from(last.len()).map_err(|_| full())?;
        last.extend_from_slice(value);
        self.values.push((chunk, start));
        Ok(())
    }

    fn append(&mut self, other: Self) -> Result<()> {
        let chunks = self.chunks.len() + other.chunks.len();
        checked_row_count_u32(chunks, "aggregate")?;
        let shift = self.chunks.len() as u32;
        let values = other.values.into_iter();
        self.values
            .extend(values.map(|(chunk, start)| (chunk + shift, start)));
        self.chunks.extend(other.chunks);
        self.capacity = self.capacity.saturating_add(other.capacity);
        Ok(())
    }

    fn value(&self, index: usize) -> &[u8] {
        let (chunk, start) = self.values[index];
        let bytes = &self.chunks[chunk as usize];
        let end = match self.values.get(index + 1) {
            Some(&(next, end)) if next == chunk => end as usize,
            _ => bytes.len(),
        };
        &bytes[start as usize..end]
    }

    /// The sort key of a value, and the rest.
    fn split(&self, index: usize) -> (&[u8], &[u8]) {
        let (length, rest) = self.value(index).split_at(size_of::<u32>());
        let length = u32::from_le_bytes(length.try_into().expect("4 bytes"));
        rest.split_at(length as usize)
    }

    /// The values without their sort keys, in their final order.
    fn sorted(&self, has_order: bool) -> Result<impl Iterator<Item = &[u8]>> {
        let count = checked_row_count_u32(self.values.len(), "ordered aggregate")?;
        let mut order: Vec<u32> = Vec::new();
        if has_order {
            order.extend(0..count);
            stop::sort(&mut order, self.capacity, |&a, &b| {
                self.split(a as usize).0.cmp(self.split(b as usize).0)
            })?;
        }
        Ok((0..count as usize).map(move |i| match has_order {
            true => self.split(order[i] as usize).1,
            false => self.value(i),
        }))
    }
}

/// What both aggregates have in common.
pub(super) struct Bags {
    order_specs: Vec<(bool, bool)>,
    groups: Vec<Option<Bag>>,
    group_bytes: Vec<usize>,
    total_bytes: usize,
    scratch: Vec<u8>,
}

impl Bags {
    fn new(spec: &VecAggSpec) -> Self {
        let order = spec.order_by.iter();
        Self {
            order_specs: order.map(|o| (o.asc, o.nulls_first)).collect(),
            groups: Vec::new(),
            group_bytes: Vec::new(),
            total_bytes: 0,
            scratch: Vec::new(),
        }
    }

    pub(super) fn has_order(&self) -> bool {
        !self.order_specs.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.groups.len()
    }

    pub(super) fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    pub(super) fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        let groups = self.group_bytes[start..end].iter();
        groups.fold(0, |total, bytes| total.saturating_add(*bytes))
    }

    pub(super) fn estimated_memory_bytes(&self) -> usize {
        let groups = self.groups.capacity() * size_of::<Option<Bag>>();
        groups
            .saturating_add(self.group_bytes.capacity() * size_of::<usize>())
            .saturating_add(self.total_bytes)
    }

    pub(super) fn push_empty(&mut self) {
        self.groups.push(None);
        self.group_bytes.push(0);
    }

    fn count(&self, gid: usize) -> usize {
        self.groups[gid].as_ref().map_or(0, |bag| bag.values.len())
    }

    fn charge(&mut self, gid: usize, bytes: usize) {
        self.group_bytes[gid] = self.group_bytes[gid].saturating_add(bytes);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
    }

    /// Add the value that `write` appends. It counts as `bytes` in addition to its sort key.
    fn push(
        &mut self,
        gid: usize,
        row: usize,
        order_vals: &[ColumnarValue],
        ties: &[Value],
        bytes: usize,
        write: impl FnOnce(&mut Vec<u8>),
    ) -> Result<()> {
        self.scratch.clear();
        let mut key_bytes = 0;
        if self.has_order() {
            self.scratch.extend_from_slice(&[0; size_of::<u32>()]);
            for (values, &(asc, nulls_first)) in order_vals.iter().zip(&self.order_specs) {
                let value = values.value_at(row)?;
                encode_value_ordered(&value, asc, nulls_first, &mut self.scratch);
            }
            // Equal values must not depend on the order in which they arrive.
            for tie in ties {
                encode_value_ordered(tie, true, false, &mut self.scratch);
            }
            key_bytes = self.scratch.len() - size_of::<u32>();
            let length = checked_row_count_u32(key_bytes, "ordered aggregate key")?;
            self.scratch[..size_of::<u32>()].copy_from_slice(&length.to_le_bytes());
        }
        write(&mut self.scratch);
        self.groups[gid]
            .get_or_insert_default()
            .push(&self.scratch)?;
        self.charge(gid, bytes.saturating_add(key_bytes));
        Ok(())
    }

    fn merge_slot(&mut self, dst_gid: usize, src: &mut Self, src_gid: usize) -> Result<()> {
        let Some(moved) = src.groups[src_gid].take() else {
            return Ok(());
        };
        let bytes = std::mem::take(&mut src.group_bytes[src_gid]);
        src.total_bytes = src.total_bytes.saturating_sub(bytes);
        match &mut self.groups[dst_gid] {
            Some(bag) => bag.append(moved)?,
            empty => *empty = Some(moved),
        }
        self.charge(dst_gid, bytes);
        Ok(())
    }

    /// Of each group: the number of values, their size, and the values.
    pub(super) fn partial_array_range(&self, start: usize, end: usize) -> Result<ArrayRef> {
        let mut out = TextBuilder::new(end - start);
        for (group, &bytes) in self.groups[start..end]
            .iter()
            .zip(&self.group_bytes[start..end])
        {
            let Some(bag) = group else {
                out.finish_null();
                continue;
            };
            let count = checked_row_count_u32(bag.values.len(), "partial aggregate")?;
            out.push(&count.to_le_bytes())?;
            out.push(&(bytes as u64).to_le_bytes())?;
            for chunk in &bag.chunks {
                out.push(chunk)?;
            }
            out.finish_value()?;
        }
        let (views, buffers, nulls) = out.finish();
        Ok(Arc::new(BinaryViewArray::try_new(views, buffers, nulls)?))
    }

    /// Add the groups of [`Self::partial_array_range`]. `skip` reads one value after its sort key
    /// and returns for how many bytes it counts, and `limit` is the most values of a group.
    fn merge_partial_column(
        &mut self,
        array: &dyn Array,
        gids: &[usize],
        limit: Option<usize>,
        skip: impl Fn(&mut &[u8]) -> Result<usize>,
    ) -> Result<()> {
        let mut poller = Poller::default();
        let bags = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for (row, &gid) in gids.iter().enumerate() {
            if bags.is_null(row) {
                continue;
            }
            let mut input = bags.value(row);
            let count = read_u32(&mut input)? as usize;
            let _stored_bytes = read_slice(&mut input, 8)?;
            if limit.is_some_and(|limit| self.count(gid).saturating_add(count) > limit) {
                return Err(too_many_elements());
            }
            for _ in 0..count {
                let value = input;
                let mut bytes = 0;
                if self.has_order() {
                    bytes = read_u32(&mut input)? as usize;
                    read_slice(&mut input, bytes)?;
                }
                bytes = bytes.saturating_add(skip(&mut input)?);
                let value = &value[..value.len() - input.len()];
                poller.spend(value.len())?;
                self.groups[gid].get_or_insert_default().push(value)?;
                self.charge(gid, bytes);
            }
            if !input.is_empty() {
                return Err(Error::InvalidSchema(
                    "trailing bytes in the partial state of an aggregate".into(),
                ));
            }
        }
        Ok(())
    }
}

fn too_many_elements() -> Error {
    Error::SqlExec(format!(
        "ARRAY_AGG element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
    ))
}

/// Builds texts or blobs from pieces, without a second copy.
struct TextBuilder {
    views: Vec<u128>,
    buffers: Vec<Buffer>,
    current: Vec<u8>,
    /// Where the unfinished value starts in `current`.
    start: usize,
    valid: Vec<bool>,
}

impl TextBuilder {
    fn new(rows: usize) -> Self {
        Self {
            views: Vec::with_capacity(rows),
            buffers: Vec::new(),
            current: Vec::new(),
            start: 0,
            valid: Vec::with_capacity(rows),
        }
    }

    fn push(&mut self, bytes: &[u8]) -> Result<()> {
        // About as much as is copied in a millisecond.
        for bytes in bytes.chunks(1 << 20) {
            stop::check()?;
            self.current.extend_from_slice(bytes);
        }
        Ok(())
    }

    fn finish_null(&mut self) {
        self.views.push(0);
        self.valid.push(false);
    }

    fn finish_value(&mut self) -> Result<()> {
        /// After this many bytes, the next value begins a new buffer.
        const BUFFER: usize = 1 << 26;
        let value = &self.current[self.start..];
        if i32::try_from(value.len()).is_err() {
            return Err(Error::SqlExec(
                "result of an aggregate is longer than 2 GiB".into(),
            ));
        }
        let buffer = checked_row_count_u32(self.buffers.len(), "aggregate")?;
        self.views.push(make_view(value, buffer, self.start as u32));
        self.valid.push(true);
        if value.len() <= 12 {
            // It is in the view itself.
            self.current.truncate(self.start);
        }
        self.start = self.current.len();
        if self.start >= BUFFER {
            self.buffers.push(std::mem::take(&mut self.current).into());
            self.start = 0;
        }
        Ok(())
    }

    fn finish(mut self) -> (ScalarBuffer<u128>, Vec<Buffer>, Option<NullBuffer>) {
        if !self.current.is_empty() {
            self.current.shrink_to_fit();
            self.buffers.push(self.current.into());
        }
        let nulls = NullBuffer::from(self.valid);
        let nulls = (nulls.null_count() > 0).then_some(nulls);
        (self.views.into(), self.buffers, nulls)
    }
}

pub(super) struct ArrayAggState {
    pub(super) bags: Bags,
    output_type: DataType,
    elem_type: DataType,
    distinct: bool,
}

impl ArrayAggState {
    /// What a value counts in addition to its text and its sort key.
    pub(super) const VALUE_BYTES: usize = size_of::<Value>() + size_of::<Vec<u8>>();

    pub(super) fn new(spec: &VecAggSpec) -> Self {
        Self {
            bags: Bags::new(spec),
            output_type: spec.output_type,
            elem_type: spec.output_type.element_type().unwrap_or(DataType::VarChar),
            distinct: spec.distinct,
        }
    }

    /// Without `DISTINCT`, all values are elements of the result.
    fn limit(&self) -> Option<usize> {
        (!self.distinct).then_some(MAX_ARRAY_ELEMENTS)
    }

    pub(super) fn update_batch(
        &mut self,
        arg_cv: ColumnarValue,
        order_vals: &[ColumnarValue],
        gids: &[usize],
        n_rows: usize,
    ) -> Result<()> {
        let arr = arg_cv.into_array(n_rows, self.elem_type)?;
        let reader = ColumnReader::from_array(arr.as_ref())?;
        for (row, &gid) in gids.iter().enumerate() {
            if self
                .limit()
                .is_some_and(|limit| self.bags.count(gid) >= limit)
            {
                return Err(too_many_elements());
            }
            let value = reader.get(row);
            let bytes = Self::VALUE_BYTES.saturating_add(crate::types::value_heap_bytes(&value));
            let ties = std::slice::from_ref(&value);
            self.bags
                .push(gid, row, order_vals, ties, bytes, |out| value.encode(out))?;
        }
        Ok(())
    }

    pub(super) fn merge_slot(
        &mut self,
        dst_gid: usize,
        src: &mut Self,
        src_gid: usize,
    ) -> Result<()> {
        let count = self.bags.count(dst_gid) + src.bags.count(src_gid);
        if self.limit().is_some_and(|limit| count > limit) {
            return Err(too_many_elements());
        }
        self.bags.merge_slot(dst_gid, &mut src.bags, src_gid)
    }

    pub(super) fn merge_partial_column(&mut self, array: &dyn Array, gids: &[usize]) -> Result<()> {
        let limit = self.limit();
        self.bags
            .merge_partial_column(array, gids, limit, |input: &mut &[u8]| {
                let value = Value::decode(input)?;
                Ok(Self::VALUE_BYTES.saturating_add(crate::types::value_heap_bytes(&value)))
            })
    }

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
        /// Values that become a part of the result together, unless they are long.
        const PART: usize = 1024;
        if self.output_type.list_parts().is_none() {
            return Err(Error::InvalidSchema(format!(
                "ARRAY_AGG output type must be List, got {}",
                self.output_type.name()
            )));
        }
        let mut poller = Poller::default();
        let mut parts: Vec<ArrayRef> = Vec::new();
        let mut part: Vec<Value> = Vec::with_capacity(PART);
        let mut part_bytes = 0;
        let mut lengths = Vec::with_capacity(self.bags.groups.len());
        let mut total = 0usize;
        let mut key = Vec::new();
        for bag in &self.bags.groups {
            let before = total;
            // Also those in nested arrays.
            let mut elements = 0usize;
            let mut seen = self.distinct.then(|| GroupIndex::new(KeyKind::Bytes));
            let bag = bag.as_ref();
            let values = bag
                .map(|bag| bag.sorted(self.bags.has_order()))
                .transpose()?;
            for mut encoded in values.into_iter().flatten() {
                poller.spend(encoded.len())?;
                let value = Value::decode(&mut encoded)?;
                if let Some(seen) = &mut seen {
                    key.clear();
                    crate::exec::join_core::encode_join_key_value(&value, true, &mut key, false);
                    if !seen.insert(KeyRef::Bytes(&key))?.1 {
                        continue;
                    }
                }
                let nested = std::slice::from_ref(&value);
                elements += crate::types::validate_list_element_count(nested)?;
                if elements > MAX_ARRAY_ELEMENTS {
                    return Err(Error::SqlExec(format!(
                        "array element count exceeds maximum of {MAX_ARRAY_ELEMENTS}"
                    )));
                }
                part_bytes += crate::types::value_heap_bytes(&value);
                part.push(value);
                total += 1;
                if part.len() == PART || part_bytes > 1 << 18 {
                    parts.push(crate::exec::batch::values_to_arrow_array(
                        &part,
                        self.elem_type,
                    )?);
                    part.clear();
                    part_bytes = 0;
                }
            }
            lengths.push(total - before);
        }
        if !part.is_empty() || parts.is_empty() {
            parts.push(crate::exec::batch::values_to_arrow_array(
                &part,
                self.elem_type,
            )?);
        }
        if i32::try_from(total).is_err() {
            return Err(Error::SqlExec(
                "ListArray total elements exceed i32::MAX".into(),
            ));
        }
        let values = stop::concat(&parts)?;
        let nulls = NullBuffer::from_iter(self.bags.groups.iter().map(Option::is_some));
        let nulls = (nulls.null_count() > 0).then_some(nulls);
        let field = Arc::new(Field::new("item", self.elem_type.to_arrow_type(), true));
        let offsets = OffsetBuffer::from_lengths(lengths);
        Ok(Arc::new(ListArray::try_new(field, offsets, values, nulls)?))
    }
}

pub(super) struct StringAggState {
    pub(super) bags: Bags,
    distinct: bool,
}

impl StringAggState {
    /// What a value counts in addition to its texts and its sort key.
    pub(super) const VALUE_BYTES: usize = 3 * size_of::<Vec<u8>>();

    pub(super) fn new(spec: &VecAggSpec) -> Self {
        Self {
            bags: Bags::new(spec),
            distinct: spec.distinct,
        }
    }

    pub(super) fn update_batch(
        &mut self,
        val_cv: ColumnarValue,
        sep_cv: ColumnarValue,
        order_vals: &[ColumnarValue],
        gids: &[usize],
        n_rows: usize,
    ) -> Result<()> {
        let val_arr = val_cv.into_array(n_rows, DataType::VarChar)?;
        let sep_arr = sep_cv.into_array(n_rows, DataType::VarChar)?;
        let vals = val_arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        let seps = sep_arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        for (row, &gid) in gids.iter().enumerate() {
            if vals.is_null(row) || seps.is_null(row) {
                continue;
            }
            let (val, sep) = (vals.value(row), seps.value(row));
            let bytes = Self::VALUE_BYTES
                .saturating_add(val.len())
                .saturating_add(sep.len());
            // Also the separator: equal values can have different ones.
            let ties = match self.bags.has_order() {
                true => vec![Value::VarChar(val.into()), Value::VarChar(sep.into())],
                false => Vec::new(),
            };
            self.bags.push(gid, row, order_vals, &ties, bytes, |out| {
                crate::types::encode_str(val, out);
                crate::types::encode_str(sep, out);
            })?;
        }
        Ok(())
    }

    pub(super) fn merge_slot(
        &mut self,
        dst_gid: usize,
        src: &mut Self,
        src_gid: usize,
    ) -> Result<()> {
        self.bags.merge_slot(dst_gid, &mut src.bags, src_gid)
    }

    pub(super) fn merge_partial_column(&mut self, array: &dyn Array, gids: &[usize]) -> Result<()> {
        self.bags
            .merge_partial_column(array, gids, None, |input: &mut &[u8]| {
                let mut bytes = Self::VALUE_BYTES;
                for _ in 0..2 {
                    bytes = bytes.saturating_add(read_text(input)?.len());
                }
                Ok(bytes)
            })
    }

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
        let mut poller = Poller::default();
        let mut out = TextBuilder::new(self.bags.groups.len());
        for bag in &self.bags.groups {
            let Some(bag) = bag else {
                out.finish_null();
                continue;
            };
            let mut seen = self.distinct.then(|| GroupIndex::new(KeyKind::Bytes));
            let mut first = true;
            for mut value in bag.sorted(self.bags.has_order())? {
                poller.spend(value.len())?;
                let (val, sep) = (read_text(&mut value)?, read_text(&mut value)?);
                if let Some(seen) = &mut seen
                    && !seen.insert(KeyRef::Bytes(val))?.1
                {
                    continue;
                }
                if !first {
                    out.push(sep)?;
                }
                out.push(val)?;
                first = false;
            }
            out.finish_value()?;
        }
        let (views, buffers, nulls) = out.finish();
        Ok(Arc::new(StringViewArray::try_new(views, buffers, nulls)?))
    }
}

/// The bytes that [`crate::types::encode_str`] wrote. The result as a whole is checked for UTF-8.
fn read_text<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let length = read_u32(input)? as usize;
    read_slice(input, length)
}
