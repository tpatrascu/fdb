//! DBSP (Database Stream Processor) Z-sets, Arrow columnar Z-set batches,
//! incremental algebraic operators, and live materialized views.

pub(crate) mod checkpoint;
pub mod circuit;
pub mod operator;
pub mod ops;
pub mod retire;
pub(crate) mod step;
pub(crate) mod usage;
pub mod view;
pub mod zset;

/// Abelian group interface required by DBSP stream operators (`Delay`, `Integrate`, `Differentiate`).
pub trait AbelianGroup: Clone + PartialEq {
    fn zero() -> Self;
    fn is_zero(&self) -> bool;
    fn add_assign(&mut self, rhs: &Self);
    fn neg(&self) -> Self;

    fn add(&self, rhs: &Self) -> Self {
        let mut out = self.clone();
        out.add_assign(rhs);
        out
    }

    fn sub(&self, rhs: &Self) -> Self {
        self.add(&rhs.neg())
    }
}
