//! Who is asked before files of the spill layer grow.

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use crate::error::Result;

/// Counts the files that the spill layer writes, and may refuse them. A database counts them for its
/// size. Without one, nothing is counted.
pub trait SpillAccounting: Send + Sync + Debug {
    /// Whether a file can be refused at all.
    fn is_limited(&self) -> bool;

    /// Before temporary files grow by `bytes`.
    fn grow_temporary(&self, bytes: u64) -> Result<()>;

    /// `bytes` of temporary files are gone.
    fn shrink_temporary(&self, bytes: u64);

    /// Before a file that is kept, such as the saved state of a view, grows by `bytes`. The result
    /// is held until they are written.
    fn grow_kept(self: Arc<Self>, bytes: u64) -> Result<Box<dyn Any + Send>>;
}
