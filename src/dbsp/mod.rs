//! Live materialized views of a database, with their checkpoints. Z-sets, incremental operators and
//! circuits are in `fdb-query`, and their names are public here too.

pub(crate) mod checkpoint;
mod readers;
pub(crate) mod step;
pub(crate) mod usage;
pub mod view;

pub(crate) use fdb_query::dbsp::view_plan;
pub use fdb_query::dbsp::{AbelianGroup, circuit, operator, ops, retire, zset};
