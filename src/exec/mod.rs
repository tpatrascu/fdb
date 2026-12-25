//! Scans over PAX pages, and what a running query reads from the database. Batches, expressions,
//! pipelines and the spill layer are in `fdb-query`, and their names are public here too.

pub(crate) mod cursor;
#[cfg(test)]
mod database_tests;
pub(crate) mod storage;

pub use cursor::{PaxRangeCursor, scan_arrow_batches, scan_arrow_batches_streaming};
pub use fdb_query::exec::*;

pub mod pipeline {
    pub use crate::exec::storage::{IndexNestedLoopJoinOp, IndexScanSource, PaxMorselSource};
    pub use fdb_query::exec::pipeline::*;
}
