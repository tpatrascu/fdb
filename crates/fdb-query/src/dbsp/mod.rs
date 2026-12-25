//! DBSP (Database Stream Processor) Z-sets, Arrow columnar Z-set batches, incremental algebraic
//! operators, and the circuits of views. Views that belong to a database are in `fdb`.

pub mod circuit;
pub mod operator;
pub mod ops;
pub mod retire;
#[doc(hidden)]
pub mod view_plan;
pub mod zset;

pub use zset::AbelianGroup;
