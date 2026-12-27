//! Host-side contracts. No code loading or query engine dependencies.
use std::io;
use std::path::PathBuf;
use std::time::Duration;

pub use fdb_udf::{MAX_BYTES, MAX_ENTRIES, MAX_ROWS};

pub const MAX_FILE: usize = 4 << 20;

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
        // Padding between alternating narrow and wide inputs can spill
        // a small single row into a second cache line. Keep the pointer
        // order but pack by decreasing alignment in that case.
        if rows == 1 && layout.length > 48 {
            layout.compact_one(columns);
        }
        Some(layout)
    }

    fn compact_one(&mut self, columns: &[Column]) {
        let mut at = 0;
        for alignment in [8, 4, 1] {
            let mut offsets = self.offsets.iter_mut();
            for &column in columns {
                let mut place = |align, size| {
                    let offset = offsets.next().unwrap(); // counted by append
                    if alignment == align {
                        *offset = at as u32;
                        at += size;
                    }
                };
                match column {
                    Column::Word64 => place(8, 8),
                    Column::Word32 => place(4, 4),
                    Column::Bool => place(1, 1),
                    Column::Variable(bytes) => {
                        place(4, 8);
                        place(1, bytes);
                    }
                }
            }
        }
        self.length = at;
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
    fn mixed_single_row_fits_48_bytes_without_alignment_holes() {
        let columns = [Bool, Word64, Variable(7), Word64, Word64, Word64];
        let layout = Layout::arguments(1, &columns).unwrap();
        assert_eq!(layout.offsets(), [40, 0, 32, 41, 8, 16, 24]);
        assert_eq!(layout.length, 48);
        let pair = Layout::arguments(1, &[Bool, Variable(39)]).unwrap();
        assert_eq!(pair.offsets(), [8, 0, 9]);
        assert_eq!(pair.length, 48);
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

mod batch;
pub use batch::{Input, Kind, Output};

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod linux;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub use linux::*;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[doc(hidden)]
pub mod wire;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    UdfUnavailable,
    Confinement,
    InvalidFunction,
    MissingExport,
    InvalidInput,
    InputTooLarge,
    InvalidOutput,
    Failed(usize),
    Crash,
    Timeout,
    Cancelled,
}

pub type Result<T> = std::result::Result<T, Error>;

/// Limits apply separately to startup and to each published part.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub startup_timeout: Duration,
    pub timeout: Duration,
    pub poll: Duration,
    pub memory: usize,
    pub output: Kind,
    pub capacity: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            startup_timeout: Duration::from_secs(2),
            timeout: Duration::from_millis(100),
            poll: Duration::from_micros(10),
            memory: 16 << 20,
            output: Kind::Int64,
            capacity: MAX_BYTES,
        }
    }
}

/// The launcher is trusted. It must return promptly and retain no writable
/// aliases. The launching thread must outlive the worker. The executable
/// expects the spawner's decimal PID and TID as its only arguments, with
/// arguments, results and code on descriptors 0, 1 and 2 respectively.
pub trait WorkerLauncher: Send + Sync {
    fn launch(&self, handles: WorkerHandles) -> Result<Box<dyn WorkerProcess>>;
}

/// Observation must be nonblocking. Reap only after exit or termination.
pub trait WorkerProcess: Send {
    fn exited(&mut self) -> bool;
    fn terminate(&mut self);
    fn reap(&mut self);
}

#[derive(Default)]
pub struct Launcher {
    /// Trusted absolute path override for deployments and integration tests.
    pub executable: Option<PathBuf>,
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
mod unsupported {
    use super::*;
    use std::time::Instant;
    pub const MAPPING_BYTES: usize = 0;
    pub enum WorkerHandles {}
    pub enum Worker {}
    impl WorkerLauncher for Launcher {
        fn launch(&self, _: WorkerHandles) -> Result<Box<dyn WorkerProcess>> {
            Err(Error::UdfUnavailable)
        }
    }
    impl Worker {
        pub fn start(
            _: &dyn WorkerLauncher,
            _: &[u8],
            _: &str,
            _: Config,
            _: &dyn Fn() -> bool,
        ) -> Result<Self> {
            Err(Error::UdfUnavailable)
        }
        pub fn start_until(
            _: &dyn WorkerLauncher,
            _: &[u8],
            _: &str,
            _: Config,
            _: Option<Instant>,
            _: &dyn Fn() -> bool,
        ) -> Result<Self> {
            Err(Error::UdfUnavailable)
        }
        pub fn validate(
            _: &dyn WorkerLauncher,
            _: &[u8],
            _: &str,
            _: Config,
            _: &dyn Fn() -> bool,
        ) -> Result<()> {
            Err(Error::UdfUnavailable)
        }
        pub fn validate_until(
            _: &dyn WorkerLauncher,
            _: &[u8],
            _: &str,
            _: Config,
            _: Option<Instant>,
            _: &dyn Fn() -> bool,
        ) -> Result<()> {
            Err(Error::UdfUnavailable)
        }
        pub fn is_alive(&mut self) -> bool {
            false
        }
        pub fn pre_wake(&mut self) -> Result<()> {
            Err(Error::UdfUnavailable)
        }
        pub fn call(
            &mut self,
            _: usize,
            _: &[Input<'_>],
            _: bool,
            _: &dyn Fn() -> bool,
        ) -> Result<Output> {
            Err(Error::UdfUnavailable)
        }
        pub fn call_until(
            &mut self,
            _: usize,
            _: &[Input<'_>],
            _: bool,
            _: Option<Instant>,
            _: &dyn Fn() -> bool,
        ) -> Result<Output> {
            Err(Error::UdfUnavailable)
        }
    }
}
#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
pub use unsupported::*;
