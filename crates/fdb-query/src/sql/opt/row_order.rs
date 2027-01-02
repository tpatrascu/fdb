//! Where the values of those columns are that rise with the rows of a table, such as the time at
//! which a row was written (ST-15).
//!
//! The few leaves of a sample have hardly any of the newest rows. But if the values rise from leaf to
//! leaf, it is known where a value is between two of them, and how many rows come behind it.

use std::collections::{BTreeMap, BTreeSet};

use crate::sql::expr::{BinaryOp, BoundExpr, eval_expr};
use crate::sql::ir::{MirExpr, TableColRef};
use crate::sql::opt::sample::ScanFilters;
use crate::types::{DataType, Value};

/// Values that are kept for each leaf and column.
const POINTS: usize = 16;
/// Limits the memory for a table with very many columns.
const MAX_COLUMNS: usize = 64;

type Points = [f64; POINTS];

/// The values on the leaves of a sample while these are read, from the first to the last one.
#[derive(Debug)]
pub(super) struct LeafValues {
    leaves: Vec<LeafRows>,
    /// The `RowId`s on the current leaf.
    rows: Vec<u64>,
    columns: Vec<LeafColumn>,
    /// The next free `RowId` when the last leaf of the table was about to be read.
    next_row_id: Option<u64>,
    last_has_rows: bool,
}

#[derive(Debug, Default, Clone)]
struct LeafColumn {
    /// On the current leaf.
    values: Vec<f64>,
    /// Of each leaf before. `None` if it has no value.
    points: Vec<Option<Points>>,
    /// Has a value without a place in an order.
    is_unordered: bool,
}

impl LeafValues {
    pub(super) fn new(columns: usize) -> Self {
        Self {
            leaves: Vec::new(),
            rows: Vec::new(),
            columns: vec![LeafColumn::default(); columns],
            next_row_id: None,
            last_has_rows: false,
        }
    }

    pub(super) fn begin_leaf(&mut self) {
        self.end_leaf();
        self.last_has_rows = false;
    }

    /// If there is another leaf, it is the last one of the table. Otherwise, the one before was.
    pub(super) fn begin_last(&mut self, next_row_id: u64) {
        self.next_row_id = Some(next_row_id);
    }

    pub(super) fn is_at_last(&self) -> bool {
        self.next_row_id.is_some()
    }

    pub(super) fn add_row(&mut self, row_id: u64) {
        self.last_has_rows = true;
        self.rows.push(row_id);
    }

    pub(super) fn add_value(&mut self, column: usize, value: &Value) {
        if self.rows.is_empty() || matches!(value, Value::Null) {
            return;
        }
        let column = &mut self.columns[column];
        match number(value) {
            Some(number) => column.values.push(number),
            None => column.is_unordered = true,
        }
    }

    fn end_leaf(&mut self) {
        self.rows.sort_unstable();
        let (Some(first), Some(last)) = (self.rows.first(), self.rows.last()) else {
            return;
        };
        let density = self.rows.len() as f64 / (last - first + 1) as f64;
        let rows = spread(&self.rows).map(|row| row as f64);
        self.leaves.push(LeafRows { rows, density });
        self.rows.clear();
        for column in &mut self.columns {
            column.values.sort_unstable_by(f64::total_cmp);
            let points = (!column.values.is_empty()).then(|| spread(&column.values));
            column.points.push(points);
            column.values.clear();
        }
    }

    /// Those columns of a table with these `types` that follow the order of its rows. `present` is the
    /// share of the rows that have a value.
    pub(super) fn finish(
        mut self,
        types: &[DataType],
        present: impl Fn(usize) -> f64,
    ) -> Option<RowOrder> {
        self.end_leaf();
        let next_row_id = self.next_row_id?;
        if !self.last_has_rows || self.leaves.len() < 2 {
            return None;
        }
        // A number in a column of another type stands for a long value that was not read.
        let columns = (self.columns.into_iter().zip(types).enumerate())
            .filter(|(_, (column, data_type))| has_order(**data_type) && !column.is_unordered);
        let columns = columns.filter_map(|(at, (column, _))| {
            let points = column.points.into_iter().collect::<Option<Vec<_>>>()?;
            let present = present(at);
            let column = OrderedColumn { points, present };
            column.rises().then_some((at, column))
        });
        let columns: BTreeMap<_, _> = columns.take(MAX_COLUMNS).collect();
        (!columns.is_empty()).then_some(RowOrder {
            leaves: self.leaves,
            columns,
            next_row_id,
        })
    }
}

fn has_order(data_type: DataType) -> bool {
    use DataType::{Float32, Float64, Int32, Int64, Timestamp, UInt64};
    matches!(
        data_type,
        Int32 | Int64 | UInt64 | Float32 | Float64 | Timestamp
    )
}

/// Precise enough for an estimate. `None` for anything that has no place between two others.
fn number(value: &Value) -> Option<f64> {
    let number = match *value {
        Value::Int32(n) => n.into(),
        Value::Int64(n) | Value::Timestamp(n) => n as f64,
        Value::UInt64(n) => n as f64,
        Value::Float32(n) => n.into(),
        Value::Float64(n) => n,
        _ => return None,
    };
    number.is_finite().then_some(number)
}

/// Some of these at equal distances, with the first and the last one.
fn spread<T: Copy>(sorted: &[T]) -> [T; POINTS] {
    let last = sorted.len() - 1;
    std::array::from_fn(|i| sorted[(i * last + (POINTS - 1) / 2) / (POINTS - 1)])
}

#[derive(Debug, Clone, PartialEq)]
struct LeafRows {
    /// Some of its `RowId`s, at the same distances as the values.
    rows: Points,
    /// Live rows for each `RowId` from the first to the last one.
    density: f64,
}

impl LeafRows {
    fn middle(&self) -> f64 {
        f64::midpoint(self.rows[0], self.rows[POINTS - 1])
    }
}

#[derive(Debug, Clone, PartialEq)]
struct OrderedColumn {
    /// By leaf.
    points: Vec<Points>,
    /// The share of the rows that have a value.
    present: f64,
}

impl OrderedColumn {
    /// Whether no point falls from one leaf to the next, and the first leaf is all below the last one.
    /// A column with a few values that were updated later does not pass this.
    fn rises(&self) -> bool {
        let rises = |[left, right]: &[Points; 2]| left.iter().zip(right).all(|(l, r)| l <= r);
        let (first, last) = (self.points[0], self.points[self.points.len() - 1]);
        self.points.array_windows().all(rises) && first[POINTS - 1] < last[0]
    }
}

/// The values of those columns that rise from leaf to leaf.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct RowOrder {
    /// At least two. The last one was the last of the table.
    leaves: Vec<LeafRows>,
    columns: BTreeMap<usize, OrderedColumn>,
    /// The next free `RowId` when the sample was taken.
    next_row_id: u64,
}

impl RowOrder {
    pub(super) fn memory_bytes(&self) -> usize {
        let leaves = self.leaves.len();
        size_of::<Self>()
            + leaves * size_of::<LeafRows>()
            + self.columns.len() * (size_of::<OrderedColumn>() + leaves * size_of::<Points>())
    }

    pub(super) fn has(&self, column: usize) -> bool {
        self.columns.contains_key(&column)
    }

    /// How many integers there are from the first to the last value of an ordered column, and how many
    /// rows the table had then. `None` for a column of another type.
    pub(super) fn integers(&self, column: usize, data_type: DataType) -> Option<(f64, f64)> {
        use DataType::{Int32, Int64, UInt64};
        if !matches!(data_type, Int32 | Int64 | UInt64) {
            return None;
        }
        let points = &self.columns.get(&column)?.points;
        let values = points[points.len() - 1][POINTS - 1] - points[0][0] + 1.0;
        let (first, last) = self.ends();
        Some((values, self.rows_between(first, last + 1.0)))
    }

    /// The first and the last `RowId` of the sample.
    fn ends(&self) -> (f64, f64) {
        let last = &self.leaves[self.leaves.len() - 1];
        (self.leaves[0].rows[0], last.rows[POINTS - 1])
    }

    /// The comparisons with ordered columns that a filter of a scan consists of. `None` if it is
    /// anything else, or needs more than constants and parameters.
    pub(super) fn comparisons(
        &self,
        filter: &MirExpr,
        scan: &ScanFilters<'_>,
    ) -> Option<Vec<Comparison>> {
        let compare = |column: &MirExpr, op: BinaryOp, value: &MirExpr| {
            let MirExpr::Col(id) = column else {
                return None;
            };
            let column = scan.cols.iter().find_map(|&(column, of)| match column {
                TableColRef::User(column) if of == *id => Some(column),
                _ => None,
            })?;
            let is_fixed = !value.has_cols() && !value.has_udf() && !value.is_non_deterministic();
            (self.has(column) && is_fixed).then_some(())?;
            Some(Comparison {
                column,
                data_type: scan.col_infos.get(id.0 as usize)?.data_type,
                op,
                value: value.to_bound_expr(&BTreeMap::new(), scan.col_infos).ok()?,
            })
        };
        match filter {
            MirExpr::Binary { left, op, right } => {
                let turned = match op {
                    BinaryOp::Gt => BinaryOp::Lt,
                    BinaryOp::Ge => BinaryOp::Le,
                    BinaryOp::Lt => BinaryOp::Gt,
                    BinaryOp::Le => BinaryOp::Ge,
                    _ => return None,
                };
                let found = compare(left, *op, right).or_else(|| compare(right, turned, left));
                Some(vec![found?])
            }
            MirExpr::Between {
                expr,
                low,
                high,
                negated: false,
            } => Some(vec![
                compare(expr, BinaryOp::Ge, low)?,
                compare(expr, BinaryOp::Le, high)?,
            ]),
            _ => None,
        }
    }

    /// The share of the rows that pass all of `bounds`, by column. The table has given out the
    /// `RowId`s up to `next_row_id` meanwhile.
    pub(super) fn share(&self, bounds: &[(usize, Bound)], next_row_id: u64) -> f64 {
        let (first, last) = self.ends();
        // Rows that were deleted behind the last one have used up numbers too.
        let end = last + 1.0 + next_row_id.saturating_sub(self.next_row_id) as f64;
        let all = self.rows_between(first, end);
        let mut passing = 0.0;
        for point in 0..POINTS {
            let (mut from, mut to) = (first, end);
            for (column, bound) in bounds {
                let Some(column) = self.columns.get(column) else {
                    continue;
                };
                let at = self.position(&column.points, point, bound, (first, end));
                match bound.is_lower {
                    true => from = at.max(from),
                    false => to = at.min(to),
                }
            }
            passing += self.rows_between(from, to) / POINTS as f64;
        }
        let used: BTreeSet<_> = bounds.iter().map(|(column, _)| column).collect();
        let present = used.iter().filter_map(|column| self.columns.get(column));
        let present: f64 = present.map(|column| column.present).product();
        (passing / all * present).clamp(0.0, 1.0)
    }

    /// The `RowId` at which one of the points, as it goes from leaf to leaf, passes a bound. The values go
    /// on behind the last leaf like between the last two.
    fn position(
        &self,
        points: &[Points],
        point: usize,
        bound: &Bound,
        (first, end): (f64, f64),
    ) -> f64 {
        let at = |leaf: usize| (self.leaves[leaf].rows[point], points[leaf][point]);
        let leaves = self.leaves.len();
        let ((row, value), (next_row, next)) = (at(leaves - 2), at(leaves - 1));
        let behind = end.max(next_row + 1.0);
        let pace = (next - value) / (next_row - row);
        let goes_on = (behind, next + pace * (behind - next_row));

        let mut before: Option<(f64, f64)> = None;
        for (row, value) in (0..leaves).map(at).chain([goes_on]) {
            // The first value that `>` or `>=` lets pass, or the first that `<` or `<=` does not.
            let has_passed = match bound.is_lower == bound.or_equal {
                true => value >= bound.value,
                false => value > bound.value,
            };
            if has_passed {
                let Some((row_before, value_before)) = before else {
                    return first;
                };
                let share = (bound.value - value_before) / (value - value_before);
                return (row_before + (row - row_before) * share).clamp(first, end);
            }
            before = Some((row, value));
        }
        end
    }

    /// Live rows between two `RowId`s. How full the table is changes evenly between the middles of two
    /// leaves.
    fn rows_between(&self, from: f64, to: f64) -> f64 {
        if to <= from {
            return 0.0;
        }
        let density = |at: f64| {
            let next = self.leaves.iter().position(|leaf| leaf.middle() > at);
            match next {
                Some(0) => self.leaves[0].density,
                Some(next) => {
                    let (left, right) = (&self.leaves[next - 1], &self.leaves[next]);
                    let share = (at - left.middle()) / (right.middle() - left.middle());
                    left.density + (right.density - left.density) * share
                }
                None => self.leaves[self.leaves.len() - 1].density,
            }
        };
        let middles = self.leaves.iter().map(LeafRows::middle);
        let (mut rows, mut at) = (0.0, from);
        for next in middles.filter(|&m| m > from && m < to).chain([to]) {
            rows += (next - at) * f64::midpoint(density(at), density(next));
            at = next;
        }
        rows
    }
}

/// `column > value` or the like, for a column that follows the order of the rows.
#[derive(Debug)]
pub(super) struct Comparison {
    column: usize,
    data_type: DataType,
    op: BinaryOp,
    value: BoundExpr,
}

impl Comparison {
    /// The column, and what it lets pass with these parameters. `None` if the value has an error, which
    /// the execution then reports, or another type than the column.
    pub(super) fn bound(&self, params: &[Value]) -> Option<(usize, Bound)> {
        let (is_lower, or_equal) = match self.op {
            BinaryOp::Gt => (true, false),
            BinaryOp::Ge => (true, true),
            BinaryOp::Lt => (false, false),
            BinaryOp::Le => (false, true),
            _ => return None,
        };
        let value = eval_expr(&self.value, &[], params).ok()?;
        if matches!(value, Value::Null) {
            return Some((self.column, Bound::NOTHING));
        }
        let is_time = matches!(value, Value::Timestamp(_));
        if is_time != (self.data_type == DataType::Timestamp) {
            return None;
        }
        let bound = Bound {
            value: number(&value)?,
            is_lower,
            or_equal,
        };
        Some((self.column, bound))
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Bound {
    value: f64,
    /// `>` or `>=`, and not `<` or `<=`.
    is_lower: bool,
    or_equal: bool,
}

impl Bound {
    /// No value is above this.
    const NOTHING: Self = Self {
        value: f64::INFINITY,
        is_lower: true,
        or_equal: false,
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::xxh3::splitmix64_f64;
    use crate::sql::opt::stats::STATS_SAMPLE_LEAVES;

    const ROWS: u64 = 200_000;
    /// `RowId`s on a leaf.
    const LEAF: u64 = 320;

    /// A number below `limit`, always the same for the same row.
    fn random(row: u64, limit: u64) -> u64 {
        (splitmix64_f64(5, row) * limit as f64) as u64
    }

    /// A row each second, up to 2,000 rows out of order.
    fn time(row: u64) -> f64 {
        (row * 1000 + random(row, 2_000_000)) as f64
    }

    /// The order that a sample of these rows finds in their only column. They have rising `RowId`s.
    fn order_of(rows: &[(u64, Value)]) -> Option<RowOrder> {
        let leaves: Vec<_> = rows.chunk_by(|a, b| a.0 / LEAF == b.0 / LEAF).collect();
        let sampled = STATS_SAMPLE_LEAVES.min(leaves.len());
        let mut values = LeafValues::new(1);
        let mut read = |leaf: &[(u64, Value)]| {
            values.begin_leaf();
            for (row, value) in leaf {
                values.add_row(*row);
                values.add_value(0, value);
            }
        };
        (0..sampled).for_each(|i| read(leaves[i * leaves.len() / sampled]));
        read(leaves[leaves.len() - 1]);
        values.begin_last(rows[rows.len() - 1].0 + 1);
        let with_value = rows.iter().filter(|(_, value)| *value != Value::Null);
        let present = with_value.count() as f64 / rows.len() as f64;
        values.finish(&[DataType::Float64], |_| present)
    }

    fn times(rows: impl Iterator<Item = u64>) -> Vec<(u64, Value)> {
        rows.map(|row| (row, Value::Float64(time(row)))).collect()
    }

    fn above(value: f64) -> (usize, Bound) {
        let bound = Bound {
            value,
            is_lower: true,
            or_equal: false,
        };
        (0, bound)
    }

    fn below(value: f64) -> (usize, Bound) {
        let bound = Bound {
            value,
            is_lower: false,
            or_equal: false,
        };
        (0, bound)
    }

    /// Compares the estimate for the newest rows with the real number, after a sample of `sampled`. It
    /// can be `off` by some rows, and by 15 %.
    fn check(name: &str, sampled: &[(u64, Value)], now: &[(u64, Value)], off: f64) {
        let order = order_of(sampled).unwrap_or_else(|| panic!("{name} has no order"));
        let mut values: Vec<_> = now.iter().filter_map(|(_, value)| number(value)).collect();
        values.sort_unstable_by(f64::total_cmp);
        let next_row_id = now[now.len() - 1].0 + 1;
        for newest in [
            20,
            700,
            now.len() * 3 / 100,
            now.len() * 12 / 100,
            now.len() * 2 / 5,
        ] {
            let bound = values[values.len() - newest - 1];
            let real = values.iter().filter(|&&value| value > bound).count() as f64;
            let found = order.share(&[above(bound)], next_row_id) * now.len() as f64;
            assert!(
                (found - real).abs() <= real * 0.15 + off,
                "{name}: {found:.0} instead of {real}"
            );
            let others = order.share(&[below(bound)], next_row_id) * now.len() as f64;
            let all = now.len() as f64 * order.columns[&0].present;
            assert!(
                (found + others - all).abs() < 1.0,
                "{name}: {found} {others}"
            );
        }
    }

    #[test]
    fn the_newest_rows_are_found_in_the_order() {
        let all = times(0..ROWS);
        let regular = |row| (row, Value::Int64(row as i64 * 1000));
        let regular: Vec<_> = (0..ROWS).map(regular).collect();
        check("regular", &regular, &regular, 1.0);
        check("out of order", &all, &all, 20.0);
        let old_deleted = times((0..ROWS).filter(|&row| row > ROWS / 2 || random(row, 10) == 0));
        check("9 of 10 old rows deleted", &old_deleted, &old_deleted, 20.0);
        let half = times((0..ROWS).filter(|&row| random(row, 2) == 0));
        check("half of the rows deleted", &half, &half, 20.0);
        // Each of the 3 is up to 1,000 rows away from its place.
        let few_on_last = times(0..LEAF * 600 + 3);
        check("3 rows on the last leaf", &few_on_last, &few_on_last, 800.0);
        let with_null = |(row, value): &(u64, Value)| match row % 4 {
            0 => (*row, Value::Null),
            _ => (*row, value.clone()),
        };
        let with_null: Vec<_> = all.iter().map(with_null).collect();
        check("every fourth is NULL", &with_null, &with_null, 20.0);
        for (name, before) in [("a tenth", ROWS * 10 / 11), ("a third", ROWS * 3 / 4)] {
            let name = format!("{name} after the sample");
            check(&name, &all[..before as usize], &all, 60.0);
        }
    }

    /// Two bounds of a column are one range, and not two conditions that have nothing in common.
    #[test]
    fn several_bounds_give_one_range() {
        let order = order_of(&times(0..ROWS)).unwrap();
        let (from, to) = (time(ROWS / 2), time(ROWS / 2 + ROWS / 20));
        let found = order.share(&[above(from), below(to)], ROWS);
        assert!((found - 0.05).abs() < 0.015, "{found}");
        assert_eq!(order.share(&[above(to), below(from - 3e6)], ROWS), 0.0);
        assert_eq!(order.share(&[(0, Bound::NOTHING)], ROWS), 0.0);
        assert_eq!(order.share(&[above(-1.0)], ROWS), 1.0);
    }

    #[test]
    fn other_columns_have_no_order() {
        let has_order = |value: &dyn Fn(u64) -> Value| {
            let rows: Vec<_> = (0..ROWS).map(|row| (row, value(row))).collect();
            order_of(&rows).is_some()
        };
        let at = |row: u64| Value::Float64(time(row));
        assert!(has_order(&at));
        assert!(has_order(&|row| Value::Int64((row / 2000) as i64)));
        assert!(!has_order(&|row| Value::Int64(random(row, 1000) as i64)));
        assert!(!has_order(&|_| Value::Int64(7)));
        assert!(!has_order(&|_| Value::Null));
        assert!(!has_order(&|row| Value::Int64(-(row as i64))));
        // Falls once in the middle, but ends above its start.
        assert!(!has_order(&|row| Value::Int64(
            (row % (ROWS * 3 / 4)) as i64
        )));
        assert!(!has_order(&|row| match row < ROWS / 2 {
            true => Value::Null,
            false => at(row),
        }));
        assert!(!has_order(&|row| match row % 1000 {
            0 => Value::Float64(f64::NAN),
            _ => at(row),
        }));
        // 1 of 100 rows was updated later, and has the time of that.
        assert!(!has_order(&|row| match random(row, 100) {
            0 => Value::Float64(time(ROWS + row)),
            _ => at(row),
        }));
    }
}
