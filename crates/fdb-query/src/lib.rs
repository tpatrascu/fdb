//! `fdb-query`: types, SQL queries with their optimizer, execution, and the circuits of incremental
//! views, without a database. `fdb` stores the data and uses this crate for everything else.
//!
//! A query gets its tables through traits: [`sql::binder::RelationCatalog`] to bind it,
//! [`sql::opt::stats::TableStatsProvider`] and [`sql::planner::PlanCatalog`] to plan it, and
//! [`exec::pipeline::TableAccess`] to run it.
//!
//! An app that has no database runs a view with [`local`], on rows that it passes.
//!
//! **Only [`local`], [`types`], [`error`] and [`exec::batch::ExecBatch`] are meant for others.**
//! Everything else is public because `fdb` needs it, and changes with it. What was internal before the
//! crates were separated is hidden in this documentation.

pub mod checksum;
pub mod dbsp;
pub mod error;
pub mod exec;
pub mod index;
pub mod local;
#[doc(hidden)]
pub mod panics;
#[doc(hidden)]
pub mod private_fs;
pub mod sql;
#[doc(hidden)]
pub mod stack;
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod test_alloc;
pub mod types;

#[cfg(test)]
#[global_allocator]
static TEST_ALLOC: test_alloc::CountingAlloc = test_alloc::CountingAlloc;
