//! Host-side contracts. No code loading or query engine dependencies.
use std::io;
use std::path::PathBuf;

pub use fdb_udf::{MAX_BYTES, MAX_ENTRIES, MAX_ROWS};

/// Install the matching worker beside the host executable. Never search PATH
/// or fall back to a binary relative to the current working directory.
pub fn worker_path() -> io::Result<PathBuf> {
    Ok(std::env::current_exe()?
        .with_file_name(format!("fdb-udf-worker{}", std::env::consts::EXE_SUFFIX)))
}

/// Decode a private copy of the signed V1 status using the host's own
/// part length. Invalid worker numbers must never reach diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    Success,
    Failed(usize),
    Invalid,
}

impl Status {
    pub fn checked(raw: i64, rows: usize) -> Self {
        if rows > MAX_ROWS {
            return Self::Invalid;
        }
        match raw {
            fdb_udf::OK => Self::Success,
            row if (0..rows as i64).contains(&row) => Self::Failed(row as usize),
            _ => Self::Invalid,
        }
    }
}

/// Buffer shapes after packing. Variable columns supply their actual byte
/// lengths on input and the reserved capacity on output.
#[derive(Clone, Copy, Debug)]
pub enum Column {
    Bool,
    Word32,
    Word64,
    Variable(usize),
}

/// Offsets from an eight-byte aligned payload base in one channel direction.
/// The slot header and row map are separate. Only the worker converts these
/// offsets into entries of an author descriptor.
#[derive(Debug)]
pub struct Layout {
    offsets: [u32; MAX_ENTRIES],
    entries: usize,
    /// Length including padding and, for results, one NULL byte per row.
    pub length: usize,
}

impl Layout {
    pub fn offsets(&self) -> &[u32] {
        &self.offsets[..self.entries]
    }

    /// None means the part must be split before publication or the signature
    /// rejected. A single oversized row cannot be split.
    pub fn arguments(rows: usize, columns: &[Column]) -> Option<Self> {
        if rows > MAX_ROWS {
            return None;
        }
        let mut layout = Self {
            offsets: [0; MAX_ENTRIES],
            entries: 0,
            length: 0,
        };
        let mut remaining = MAX_BYTES;
        for &column in columns {
            match column {
                Column::Bool => layout.append(1, rows)?,
                Column::Word32 => layout.append(4, rows * 4)?,
                Column::Word64 => layout.append(8, rows * 8)?,
                Column::Variable(bytes) => {
                    remaining = remaining.checked_sub(bytes)?;
                    layout.append(4, (rows + 1) * 4)?;
                    layout.append(1, bytes)?;
                }
            }
        }
        Some(layout)
    }

    /// The last entry is the NULL byte array. A zero-length byte payload
    /// can share its offset with the next entry.
    pub fn result(rows: usize, column: Column) -> Option<Self> {
        Self::arguments(rows, &[column, Column::Bool])
    }

    fn append(&mut self, alignment: usize, bytes: usize) -> Option<()> {
        // At most eight 512-row buffers plus MAX_BYTES, well within u32.
        let offset = self.length.next_multiple_of(alignment);
        *self.offsets.get_mut(self.entries)? = offset as u32;
        self.entries += 1;
        self.length = offset + bytes;
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::Column::*;
    use super::*;

    #[test]
    fn only_a_row_in_this_part_can_be_reported() {
        assert_eq!(Status::checked(-1, 0), Status::Success);
        assert_eq!(Status::checked(0, 0), Status::Invalid);
        assert_eq!(Status::checked(0, 1), Status::Failed(0));
        assert_eq!(Status::checked(511, 512), Status::Failed(511));
        for raw in [i64::MIN, -2, 512, i64::MAX] {
            assert_eq!(Status::checked(raw, 512), Status::Invalid);
        }
    }

    #[test]
    fn offsets_count_pointer_entries_and_align_each_column() {
        let layout =
            Layout::arguments(1, &[Bool, Variable(3), Word64, Word32, Variable(0), Bool]).unwrap();
        assert_eq!(layout.offsets(), [0, 4, 12, 16, 24, 28, 36, 36]);
        assert_eq!(layout.length, 37);
        assert!(Layout::arguments(1, &[Word64; 9]).is_none());
        assert!(Layout::arguments(1, &[Variable(0); 5]).is_none());
        assert_eq!(Layout::result(0, Variable(0)).unwrap().offsets(), [0, 4, 4]);
    }

    #[test]
    fn row_and_byte_limits_are_independent() {
        assert!(Layout::arguments(MAX_ROWS, &[Word64; 8]).is_some());
        assert!(Layout::arguments(MAX_ROWS + 1, &[]).is_none());
        assert!(Layout::arguments(1, &[Variable(MAX_BYTES)]).is_some());
        assert!(Layout::arguments(2, &[Variable(MAX_BYTES), Variable(1)]).is_none());
        assert_eq!(
            Layout::result(1, Variable(MAX_BYTES)).unwrap().length,
            MAX_BYTES + 9
        );
        assert!(Layout::result(1, Variable(usize::MAX)).is_none());
    }
}
