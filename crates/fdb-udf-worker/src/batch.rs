//! Dense lanes in host order. The query adapter owns the mapping back to
//! sparse rows. There is deliberately no validity bitmap on the input side.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Bool,
    Int32,
    Int64,
    UInt64,
    Timestamp,
    Float32,
    Float64,
    Text,
    Bytes,
}

/// Fixed buffers use the V1 little-endian representation. Variable offsets
/// start at zero and end at the exact byte length. No borrowed Arrow tails.
#[derive(Clone, Copy, Debug)]
pub struct Input<'a> {
    pub kind: Kind,
    pub values: &'a [u8],
    pub offsets: &'a [u32],
}

/// Fixed values behind NULL are zero. Variable NULLs take no bytes.
/// Logical batches may span multiple 32-bit part offset spaces.
#[derive(Debug, PartialEq)]
pub struct Output {
    pub kind: Kind,
    pub values: Vec<u8>,
    pub offsets: Vec<usize>,
    pub nulls: Vec<u8>,
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod packed {
    use super::*;
    use crate::{Column, Error, Layout, MAX_BYTES, MAX_ENTRIES, MAX_ROWS, Result};

    impl Kind {
        pub(crate) fn width(self) -> usize {
            match self {
                Self::Bool => 1,
                Self::Int32 | Self::Float32 => 4,
                Self::Int64 | Self::UInt64 | Self::Timestamp | Self::Float64 => 8,
                Self::Text | Self::Bytes => 0,
            }
        }

        pub(crate) fn shape(self, bytes: usize) -> Column {
            match self.width() {
                1 => Column::Bool,
                4 => Column::Word32,
                8 => Column::Word64,
                _ => Column::Variable(bytes),
            }
        }
    }

    impl Input<'_> {
        fn range(&self, start: usize, end: usize) -> &[u8] {
            let width = self.kind.width();
            if width == 0 {
                &self.values[self.offsets[start] as usize..self.offsets[end] as usize]
            } else {
                &self.values[start * width..end * width]
            }
        }
    }

    /// Reject bad shapes and indivisible oversized rows before publishing
    /// any part, including when a later row is the first bad one.
    pub(crate) fn validate(
        rows: usize,
        args: &[Input<'_>],
        cancel: &dyn Fn() -> bool,
    ) -> Result<()> {
        let mut entries = 0;
        let mut variable = false;
        for arg in args {
            let width = arg.kind.width();
            entries += if width == 0 { 2 } else { 1 };
            if entries > MAX_ENTRIES {
                return Err(Error::InvalidInput);
            }
            if width == 0 {
                variable = true;
                if Some(arg.offsets.len()) != rows.checked_add(1)
                    || arg.offsets.first() != Some(&0)
                    || arg.offsets.last().copied().map(|n| n as usize) != Some(arg.values.len())
                {
                    return Err(Error::InvalidInput);
                }
            } else if !arg.offsets.is_empty()
                || Some(arg.values.len()) != rows.checked_mul(width)
                || (arg.kind == Kind::Bool && arg.values.iter().any(|&v| v > 1))
            {
                return Err(Error::InvalidInput);
            }
        }
        if variable {
            for i in 0..rows {
                if i % MAX_ROWS == 0 && cancel() {
                    return Err(Error::Cancelled);
                }
                let mut remaining = MAX_BYTES;
                for arg in args.iter().filter(|a| a.kind.width() == 0) {
                    let end = arg.offsets[i + 1] as usize;
                    let start = arg.offsets[i] as usize;
                    let data = arg.values.get(start..end).ok_or(Error::InvalidInput)?;
                    remaining = remaining
                        .checked_sub(data.len())
                        .ok_or(Error::InputTooLarge)?;
                    if arg.kind == Kind::Text && std::str::from_utf8(data).is_err() {
                        return Err(Error::InvalidInput);
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn part(start: usize, rows: usize, args: &[Input<'_>]) -> (usize, Layout) {
        let mut end = start + (rows - start).min(MAX_ROWS);
        let mut columns = [Column::Bool; MAX_ENTRIES];
        // Find the longest prefix with a legal combined byte length.
        let mut remaining = MAX_BYTES;
        for arg in args.iter().filter(|a| a.kind.width() == 0) {
            if let Some(left) = remaining.checked_sub(arg.range(start, end).len()) {
                remaining = left;
            } else {
                let mut lo = start + 1;
                while lo < end {
                    let mid = lo + (end - lo).div_ceil(2);
                    let size: usize = args
                        .iter()
                        .filter(|a| a.kind.width() == 0)
                        .map(|a| a.range(start, mid).len())
                        .sum();
                    if size <= MAX_BYTES {
                        lo = mid;
                    } else {
                        end = mid - 1;
                    }
                }
                break;
            }
        }
        for (c, a) in columns.iter_mut().zip(args) {
            *c = a.kind.shape(a.range(start, end).len());
        }
        (
            end,
            Layout::arguments(end - start, &columns[..args.len()]).expect("validated part"),
        )
    }

    pub(crate) fn pack(
        dst: &mut [u8],
        layout: &Layout,
        start: usize,
        end: usize,
        args: &[Input<'_>],
    ) {
        let mut offsets = layout.offsets().iter();
        for arg in args {
            if arg.kind.width() == 0 {
                let at = *offsets.next().unwrap() as usize;
                for (chunk, offset) in dst[at..]
                    .as_chunks_mut::<4>()
                    .0
                    .iter_mut()
                    .zip(&arg.offsets[start..=end])
                {
                    chunk.copy_from_slice(&(offset - arg.offsets[start]).to_le_bytes());
                }
            }
            let at = *offsets.next().unwrap() as usize;
            let src = arg.range(start, end);
            dst[at..at + src.len()].copy_from_slice(src);
        }
    }
}
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) use packed::*;
