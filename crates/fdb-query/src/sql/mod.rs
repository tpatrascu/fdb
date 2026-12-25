//! SQL queries: `sqlparser` AST -> [`binder`] -> [`ir`] -> [`opt`] -> [`planner`], which creates a
//! pipeline or, for a view, the graph of its circuit. All other statements, and sessions, are in
//! `fdb`.

pub mod binder;
pub mod expr;
pub mod ir;
pub mod opt;
pub mod planner;
pub mod settings;
pub mod types;
