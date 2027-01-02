//! Rows of a table that are kept to try filters on (ST-12).

use crate::exec::stop;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Write as _};
use std::hash::{DefaultHasher, Hasher as _};
use std::sync::Arc;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{Field, Schema};

use crate::exec::batch::{compact_owned_byte_view_record_batch, rows_to_record_batch};
use crate::exec::vec_expr::VecExpr;
use crate::exec::xxh3::splitmix64_f64;
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{ColId, ColInfo, MirExpr, TableColRef};
use crate::sql::opt::access_path::filter_matches;
use crate::sql::opt::rewrite::is_infallible_pred;
use crate::sql::opt::row_order::{Comparison, RowOrder};
use crate::sql::opt::stats::{
    ColumnStats, TableStats, TableStatsProvider, estimate_filter_selectivity,
};
use crate::types::{DataType, Value};

/// More rows gave the same plans in the trials.
const MAX_ROWS: usize = 512;
/// Limits what a table with very many columns needs while it is sampled.
const MAX_VALUES: usize = 1 << 16;
/// A longer value is left out, and no filter on its column is tried.
const MAX_VALUE_BYTES: usize = 64;
/// Memory of the rows of one table.
const MAX_BYTES: usize = 256 << 10;

/// Chooses rows at random while the leaves are read, each with the same chance. Rows at regular
/// distances would miss values that appear regularly as well.
#[derive(Debug, Clone)]
pub(super) struct RowReservoir {
    seed: u64,
    capacity: usize,
    offered: u64,
    rows: Vec<Vec<Value>>,
    /// Where the current row goes. `None` if it was not chosen.
    current: Option<usize>,
}

impl RowReservoir {
    pub(super) fn new(columns: usize, seed: u64) -> Self {
        Self {
            seed,
            capacity: MAX_ROWS.min(MAX_VALUES / columns.max(1)),
            offered: 0,
            rows: Vec::new(),
            current: None,
        }
    }

    /// A number below `limit`.
    fn random(&self, index: u64, limit: u64) -> u64 {
        ((splitmix64_f64(self.seed, index) * limit as f64) as u64).min(limit - 1)
    }

    pub(super) fn begin_row(&mut self, columns: usize) {
        let place = self.random(self.offered, self.offered + 1);
        self.offered += 1;
        let empty = || vec![Value::Null; columns];
        self.current = if self.rows.len() < self.capacity {
            self.rows.push(empty());
            Some(self.rows.len() - 1)
        } else if place < self.capacity as u64 {
            self.rows[place as usize] = empty();
            Some(place as usize)
        } else {
            None
        };
    }

    pub(super) fn add_value(&mut self, column: usize, value: &Value) {
        if let Some(row) = self.current {
            // Longer ones are left out below. `UInt64` cannot be the value of such a column.
            self.rows[row][column] = match value_bytes(value) > MAX_VALUE_BYTES {
                true => Value::UInt64(0),
                false => value.clone(),
            };
        }
    }

    /// The rows for a table with these columns, as many as fit.
    pub(super) fn into_rows(mut self, types: &[DataType]) -> Option<SampleRows> {
        // The first places of the reservoir prefer the first rows, so mix them before taking some.
        for i in (1..self.rows.len()).rev() {
            let other = self.random(self.offered + i as u64, i as u64 + 1);
            self.rows.swap(i, other as usize);
        }
        let mut bytes = 0;
        let fitting = self.rows.iter().take_while(|row| {
            bytes += row
                .iter()
                .map(|value| 16 + value_bytes(value))
                .sum::<usize>();
            bytes <= MAX_BYTES
        });
        let fitting = fitting.count();
        self.rows.truncate(fitting);
        let mut is_known = vec![true; types.len()];
        for row in &mut self.rows {
            for (column, value) in row.iter_mut().enumerate() {
                // The number of a page, or a value that was too long.
                if types[column] != DataType::UInt64 && matches!(value, Value::UInt64(_)) {
                    is_known[column] = false;
                    *value = Value::Null;
                }
            }
        }
        let field = |(column, data_type): (usize, &DataType)| {
            Field::new(format!("c{column}"), data_type.to_arrow_type(), true)
        };
        let fields: Vec<_> = types.iter().enumerate().map(field).collect();
        // Few rows, and all sessions use them. So this does not stop with the statement that needs them
        // first.
        let _shield = stop::shield();
        let schema = Arc::new(Schema::new(fields));
        loop {
            let batch = rows_to_record_batch(&schema, &self.rows).ok()?;
            // Otherwise each column with texts keeps a buffer that is mostly empty.
            let batch = compact_owned_byte_view_record_batch(batch).ok()?;
            if batch.num_rows() == 0 {
                return None;
            }
            // The size above is an estimate, which can be too low for lists and for many columns.
            let bytes = batch.get_array_memory_size();
            if bytes <= MAX_BYTES {
                return Some(SampleRows { batch, is_known });
            }
            let fitting = self.rows.len() * MAX_BYTES / bytes;
            self.rows.truncate(fitting.min(self.rows.len() - 1));
        }
    }
}

fn value_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(text) => text.len(),
        Value::VarBytes(bytes) => bytes.len(),
        Value::List { values, .. } => values.iter().map(|value| 8 + value_bytes(value)).sum(),
        _ => 8,
    }
}

/// Some rows of a table, with all of its columns in their order.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct SampleRows {
    batch: RecordBatch,
    /// Whether no value of the column was left out.
    is_known: Vec<bool>,
}

impl SampleRows {
    pub(super) fn memory_bytes(&self) -> usize {
        self.batch.get_array_memory_size()
    }

    /// Which rows pass. `None` if that cannot be tried: it must not cause an error, call a native
    /// function, or need a value that is only known later.
    fn try_filter(&self, filter: &MirExpr, scan: &ScanFilters<'_>) -> Option<BooleanArray> {
        if filter.has_params() {
            return None;
        }
        let filter = self.compile(filter, scan)?;
        filter.eval_bool_mask(&self.batch, &[]).ok()
    }

    /// A filter that can be tried once its parameters are known, if they have the type of a column that
    /// the filter uses.
    fn compile(&self, filter: &MirExpr, scan: &ScanFilters<'_>) -> Option<VecExpr> {
        let can_be_tried = !filter.has_udf()
            && !filter.is_non_deterministic()
            && (is_infallible_pred(filter, scan.col_infos)
                || filter.has_params() && {
                    let mut used = BTreeSet::new();
                    filter.collect_cols(&mut used);
                    used.iter().any(|col| {
                        let data_type = scan.col_infos[col.0 as usize].data_type;
                        is_infallible_pred(&filter.with_param_type(data_type), scan.col_infos)
                    })
                });
        if !can_be_tried {
            return None;
        }
        let mut slots = BTreeMap::new();
        for &(column, id) in scan.cols {
            if let TableColRef::User(column) = column
                && self.is_known.get(column) == Some(&true)
            {
                slots.insert(id, column);
            }
        }
        let filter = filter.to_bound_expr(&slots, scan.col_infos).ok()?;
        Some(VecExpr::from_bound(&filter))
    }
}

/// Filters with parameters, ready to be tried on one sample before each execution of a statement.
#[derive(Debug)]
pub struct SampledFilters {
    /// On columns that follow the order of the rows.
    ordered: Vec<Comparison>,
    others: Vec<VecExpr>,
}

impl SampledFilters {
    /// Those of these filters that can be tried. `None` if there are none.
    pub(super) fn new(
        rows: &SampleRows,
        order: Option<&RowOrder>,
        scan: &ScanFilters<'_>,
    ) -> Option<Self> {
        let (mut ordered, mut others) = (Vec::new(), Vec::new());
        for filter in scan.filters {
            match order.and_then(|order| order.comparisons(filter, scan)) {
                Some(comparisons) => ordered.extend(comparisons),
                None => others.extend(rows.compile(filter, scan)),
            }
        }
        (!ordered.is_empty() || !others.is_empty()).then_some(Self { ordered, others })
    }

    /// The share of the rows that pass all of them. Those that are tried on rows pass at least half a
    /// row. `None` if they fail, for example because a parameter has the wrong type. The execution then
    /// returns that error.
    pub(super) fn share(
        &self,
        (rows, order): (&SampleRows, Option<&RowOrder>),
        params: &[Value],
        next_row_id: u64,
    ) -> Option<f64> {
        let mut share = 1.0;
        if !self.ordered.is_empty() {
            let bounds = self.ordered.iter().map(|filter| filter.bound(params));
            share = order?.share(&bounds.collect::<Option<Vec<_>>>()?, next_row_id);
        }
        let mut passing: Option<BooleanBuffer> = None;
        for filter in &self.others {
            let mask = filter.eval_bool_mask(&rows.batch, params).ok()?;
            // The masks have no NULL.
            passing = Some(match passing {
                Some(passing) => &passing & mask.values(),
                None => mask.values().clone(),
            });
        }
        if let Some(passing) = passing {
            share *= (passing.count_set_bits() as f64).max(0.5) / rows.batch.num_rows() as f64;
        }
        Some(share)
    }
}

/// The filters of a scan, with what they mean.
#[derive(Clone, Copy)]
pub struct ScanFilters<'a> {
    pub filters: &'a [MirExpr],
    /// The columns of the scan.
    pub cols: &'a [(TableColRef, ColId)],
    /// All columns of the plan.
    pub col_infos: &'a [ColInfo],
}

impl ScanFilters<'_> {
    /// Equal for scans of a table whose filters mean the same. Only a hash, because a filter can have a
    /// literal of several MB. Two filters with the same one would only get the same estimate.
    #[doc(hidden)]
    pub fn key(&self) -> u64 {
        struct Hashed(DefaultHasher);
        impl fmt::Write for Hashed {
            fn write_str(&mut self, text: &str) -> fmt::Result {
                self.0.write(text.as_bytes());
                Ok(())
            }
        }
        let mut used = BTreeSet::new();
        for filter in self.filters {
            filter.collect_cols(&mut used);
        }
        let columns = self.cols.iter().filter(|(_, id)| used.contains(id));
        let mut hashed = Hashed(DefaultHasher::new());
        // Writing to a hash cannot fail.
        let _ = write!(
            hashed,
            "{:?} {:?}",
            self.filters,
            columns.collect::<Vec<_>>()
        );
        hashed.0.finish()
    }
}

/// `column = value` with a value that is the same for all rows.
fn fixed_column(filter: &MirExpr) -> Option<ColId> {
    let MirExpr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    } = filter
    else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (MirExpr::Col(column), value) | (value, MirExpr::Col(column)) if !value.has_cols() => {
            Some(*column)
        }
        _ => None,
    }
}

/// What a sample says about a table as it is now.
pub(super) struct SampledTable<'a> {
    pub(super) rows: Option<&'a SampleRows>,
    pub(super) order: Option<&'a RowOrder>,
    /// The next free `RowId`.
    pub(super) next_row_id: u64,
    pub(super) columns: &'a [ColumnStats],
}

/// The share of the rows of a table that pass the filters of a scan (ST-12).
pub(super) fn filter_share(
    scan: &ScanFilters<'_>,
    sample: &SampledTable<'_>,
    table: &TableStats,
    provider: &dyn TableStatsProvider,
) -> f64 {
    let is_never_true =
        |filter: &MirExpr| matches!(filter, MirExpr::Literal(Value::Bool(false) | Value::Null));
    if scan.filters.iter().any(is_never_true) {
        return 0.0;
    }
    let table_columns: HashMap<ColId, usize> = (scan.cols.iter())
        .filter_map(|&(column, id)| match column {
            TableColRef::User(column) => Some((id, column)),
            TableColRef::RowId => None,
        })
        .collect();
    // One of the distinct values of the column, unless their number is unknown.
    let one_value = |filter: &MirExpr| {
        let column = (sample.columns).get(*table_columns.get(&fixed_column(filter)?)?)?;
        if column.has_unread {
            return None;
        }
        Some((1.0 - column.null_frac) / column.ndv?.max(1.0))
    };
    let fixed = |filter: &MirExpr| {
        estimate_filter_selectivity(std::slice::from_ref(filter), table.est_rows, &[])
    };

    // The place of a literal in the order of the rows. The sample has hardly any of the newest rows.
    let bounds_of = |order: &RowOrder, filter: &MirExpr| {
        if filter.has_params() {
            return None;
        }
        let comparisons = order.comparisons(filter, scan)?;
        let bounds = comparisons.iter().map(|comparison| comparison.bound(&[]));
        bounds.collect::<Option<Vec<_>>>()
    };

    let mut share = 1.0;
    let mut tried = Vec::new();
    let mut bounds = Vec::new();
    for filter in scan.filters {
        if let Some(found) = (sample.order).and_then(|order| bounds_of(order, filter)) {
            bounds.extend(found);
            continue;
        }
        match (sample.rows).and_then(|rows| rows.try_filter(filter, scan)) {
            Some(passing) => tried.push((filter, passing)),
            None => share *= one_value(filter).unwrap_or_else(|| fixed(filter)),
        }
    }
    if let Some(order) = sample.order
        && !bounds.is_empty()
    {
        share *= order.share(&bounds, sample.next_row_id);
    }
    if let Some((_, first)) = tried.first() {
        let sampled = first.len() as f64;
        // The masks have no NULL.
        let mut all = first.values().clone();
        for (_, passing) in &tried[1..] {
            all = &all & passing.values();
        }
        let passing = all.count_set_bits() as f64;
        share *= if passing > 0.0 {
            passing / sampled
        } else {
            // The sample has no such row, but the table may have some.
            let less_than_one = 0.5 / sampled;
            let single = tried
                .iter()
                .map(|(filter, passing)| match passing.true_count() {
                    0 => one_value(filter).unwrap_or(less_than_one),
                    n => n as f64 / sampled,
                });
            single.product::<f64>().min(less_than_one)
        };
    }
    // An index knows also those values that are too rare for the sample.
    let matches = filter_matches(
        table,
        &table_columns,
        scan.filters,
        scan.col_infos,
        provider,
    );
    for matches in matches {
        share = share.min(matches / table.est_rows.max(1.0));
    }
    share.clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::opt::stats::{SampleSummary, StaticStatsProvider, TableSample};

    /// `rows` rows: a number, a state that nine of ten have, a text that is NULL in every fourth
    /// row, and a note of which one is long.
    fn sample(rows: i64) -> TableSample {
        let mut sample = TableSample::new(4, 7);
        for i in 0..rows {
            sample.add_row();
            sample.add_value(0, &Value::Int64(i));
            sample.add_value(1, &Value::Int64(i64::from(i % 10 == 3)));
            if i % 4 != 0 {
                sample.add_value(2, &Value::VarChar(format!("name {}", i % 8)));
            }
            sample.add_value(3, &Value::VarChar("x".repeat(if i == 5 { 100 } else { 3 })));
        }
        sample
    }

    const TYPES: [DataType; 4] = [
        DataType::Int64,
        DataType::Int64,
        DataType::VarChar,
        DataType::VarChar,
    ];

    fn share(sampled: i64, table_rows: f64, filters: &[MirExpr]) -> f64 {
        share_of(&sample(sampled).summary(&TYPES), table_rows, filters)
    }

    fn share_of(summary: &SampleSummary, table_rows: f64, filters: &[MirExpr]) -> f64 {
        let cols: Vec<_> = (0..4)
            .map(|i| (TableColRef::User(i), ColId(i as u32)))
            .collect();
        let col_infos: Vec<_> = (0..4)
            .map(|i| ColInfo {
                name: format!("c{i}"),
                data_type: TYPES[i],
                nullable: true,
            })
            .collect();
        let table = TableStats {
            est_rows: table_rows,
            est_leaves: 10.0,
            cached_share: 1.0,
            avg_row_bytes: 64,
            indexes: vec![],
            col_types: TYPES.to_vec(),
            col_nullable: vec![true; 4],
        };
        let scan = ScanFilters {
            filters,
            cols: &cols,
            col_infos: &col_infos,
        };
        summary.filter_share(&scan, &table, 0, &StaticStatsProvider::default())
    }

    fn compare(column: u32, op: BinaryOp, value: MirExpr) -> MirExpr {
        MirExpr::Binary {
            left: Box::new(MirExpr::Col(ColId(column))),
            op,
            right: Box::new(value),
        }
    }

    fn number(n: i64) -> MirExpr {
        MirExpr::Literal(Value::Int64(n))
    }

    fn text(s: &str) -> MirExpr {
        MirExpr::Literal(Value::VarChar(s.into()))
    }

    const PARAM: MirExpr = MirExpr::Param {
        index: 0,
        data_type: Some(DataType::Int64),
    };

    /// What fails, calls a native function or needs a value that was left out has no answer.
    #[test]
    fn filters_that_cannot_be_tried_have_no_answer() {
        use crate::exec::udf::{FunctionId, ResolvedUdf, Signature, UdfCall, recording::Recorder};
        let recorder = Arc::new(Recorder::default());
        let native = MirExpr::Udf {
            func: UdfCall(Arc::new(ResolvedUdf {
                id: FunctionId(1),
                name: "native".into(),
                signature: Signature::new(&[DataType::Int64], DataType::Int64).unwrap(),
                immutable: true,
                implementation: recorder.clone(),
            })),
            args: vec![number(1)],
        };
        let quotient = MirExpr::Binary {
            left: Box::new(number(10)),
            op: BinaryOp::Div,
            right: Box::new(MirExpr::Col(ColId(0))),
        };
        let compare_with = |left: MirExpr| MirExpr::Binary {
            left: Box::new(left),
            op: BinaryOp::Gt,
            right: Box::new(number(3)),
        };
        let cols: Vec<_> = (0..4)
            .map(|i| (TableColRef::User(i), ColId(i as u32)))
            .collect();
        let col_infos = TYPES.map(|data_type| ColInfo {
            name: "c".into(),
            data_type,
            nullable: true,
        });
        // The text of one row is so long that it is on pages of its own. Only their number is read.
        let mut on_pages = sample(400);
        on_pages.add_row();
        on_pages.add_value(2, &Value::UInt64(17));
        for (sample, filter, is_tried) in [
            (sample(400), compare(0, BinaryOp::Gt, number(3)), true),
            (sample(400), compare_with(native), false),
            (sample(400), compare_with(quotient), false),
            (sample(400), compare(2, BinaryOp::Eq, text("name 1")), true),
            (on_pages, compare(2, BinaryOp::Eq, text("name 1")), false),
        ] {
            let scan = ScanFilters {
                filters: std::slice::from_ref(&filter),
                cols: &cols,
                col_infos: &col_infos,
            };
            let rows = sample.summary(&TYPES).values.unwrap();
            assert_eq!(
                rows.try_filter(&filter, &scan).is_some(),
                is_tried,
                "{filter:?}"
            );
        }
        assert!(recorder.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn filters_are_tried_on_the_sampled_rows() {
        let column = |c| Box::new(MirExpr::Col(ColId(c)));
        let cases = [
            (vec![compare(1, BinaryOp::Eq, number(1))], 0.1),
            (vec![compare(1, BinaryOp::Ne, number(1))], 0.9),
            (vec![compare(0, BinaryOp::Lt, number(100))], 0.25),
            (vec![MirExpr::IsNull(column(2))], 0.25),
            (
                vec![MirExpr::Like {
                    expr: column(2),
                    pattern: Box::new(text("name 1%")),
                    negated: false,
                    case_insensitive: false,
                }],
                0.125,
            ),
            (
                vec![MirExpr::InList {
                    expr: column(2),
                    list: vec![text("name 1"), text("name 2"), text("no")],
                    negated: false,
                }],
                0.25,
            ),
            // These belong together: all rows below 100 that are odd have a name.
            (
                vec![
                    compare(2, BinaryOp::Eq, text("name 1")),
                    MirExpr::IsNotNull(column(2)),
                ],
                0.125,
            ),
            // One of the two values, for a parameter.
            (vec![compare(1, BinaryOp::Eq, PARAM)], 0.5),
            (
                vec![
                    compare(1, BinaryOp::Eq, PARAM),
                    compare(0, BinaryOp::Lt, number(100)),
                ],
                0.125,
            ),
            (vec![MirExpr::Literal(Value::Bool(false))], 0.0),
        ];
        for (filters, expected) in cases {
            let found = share(400, 100_000.0, &filters);
            assert!((found - expected).abs() < 0.01, "{found}: {filters:?}");
        }
    }

    #[test]
    fn a_value_that_is_not_in_the_sample_counts_as_rare() {
        // About one of the distinct values, of which the table has many more than the sample.
        let found = share(400, 40_000.0, &[compare(0, BinaryOp::Eq, number(-1))]);
        assert!((found - 1.0 / 4000.0).abs() < 1e-6, "{found}");
        // At most half of a row in the sample.
        let found = share(400, 40_000.0, &[compare(1, BinaryOp::Eq, number(5))]);
        assert!((found - 0.5 / 400.0).abs() < 1e-9, "{found}");
        let found = share(400, 40_000.0, &[compare(0, BinaryOp::Lt, number(-1))]);
        assert!((found - 0.5 / 400.0).abs() < 1e-9, "{found}");
    }

    #[test]
    fn filters_that_cannot_be_tried_keep_their_fixed_share() {
        let fixed = |filter: &MirExpr| {
            estimate_filter_selectivity(std::slice::from_ref(filter), 100_000.0, &[])
        };
        let divide = |by: MirExpr| {
            let quotient = MirExpr::Binary {
                left: Box::new(number(10)),
                op: BinaryOp::Div,
                right: Box::new(by),
            };
            MirExpr::Binary {
                left: Box::new(quotient),
                op: BinaryOp::Gt,
                right: Box::new(number(1)),
            }
        };
        for filter in [
            // Fails for the row with a zero.
            divide(MirExpr::Col(ColId(0))),
            compare(0, BinaryOp::Gt, PARAM),
            // One of its values was too long to keep.
            compare(3, BinaryOp::Ne, text("xxx")),
        ] {
            let found = share(400, 100_000.0, std::slice::from_ref(&filter));
            assert_eq!(found, fixed(&filter), "{filter:?}");
        }
    }

    /// The sample has the numbers of their pages, which are all different.
    #[test]
    fn values_on_overflow_pages_do_not_count_as_different_ones() {
        let mut sample = TableSample::new(4, 7);
        for page in 0..4000 {
            sample.add_row();
            sample.add_value(0, &Value::Int64(page % 5));
            sample.add_value(2, &Value::UInt64(page as u64));
        }
        let mut summary = sample.summary(&TYPES);
        for value in [text("xxx"), PARAM] {
            let filter = compare(2, BinaryOp::Eq, value);
            let fixed = estimate_filter_selectivity(std::slice::from_ref(&filter), 1e5, &[]);
            let found = share_of(&summary, 1e5, std::slice::from_ref(&filter));
            assert_eq!(found, fixed, "{filter:?}");
        }
        // An index knows how many there are.
        summary.use_index(2, 4.0, 1e5);
        let found = share_of(&summary, 1e5, &[compare(2, BinaryOp::Eq, PARAM)]);
        assert!((found - 0.25).abs() < 1e-9, "{found}");
    }

    /// The last leaf only counts for the order of a column. That needs memory, and goes away together
    /// with the rows.
    #[test]
    fn the_last_leaf_only_counts_for_the_order() {
        let mut sample = TableSample::new(4, 7);
        for row in 0..900 {
            if row == 800 {
                sample.begin_last(900);
            }
            if row % 100 == 0 {
                sample.begin_leaf();
            }
            sample.add_row_at(row as u64);
            sample.add_value(0, &Value::Int64(row));
            sample.add_value(1, &Value::Int64(i64::from(row >= 800)));
        }
        let mut summary = sample.summary(&TYPES);
        assert_eq!(summary.rows(), 800);
        let newest = [compare(0, BinaryOp::Ge, number(800))];
        let open = [compare(1, BinaryOp::Eq, number(1))];
        let found = share_of(&summary, 900.0, &newest);
        assert!((found - 1.0 / 9.0).abs() < 0.005, "{found}");
        let found = share_of(&summary, 900.0, &open);
        assert!(found < 0.002, "{found}");
        let rows = summary.values.as_ref().unwrap().memory_bytes();
        // 16 numbers for each leaf.
        assert!(
            summary.values_bytes() >= rows + 9 * 16 * 8,
            "{} {rows}",
            summary.values_bytes()
        );
        summary.remove_values();
        assert_eq!(summary.values_bytes(), 0);
        let fixed = estimate_filter_selectivity(&newest, 900.0, &[]);
        assert_eq!(share_of(&summary, 900.0, &newest), fixed);
    }

    #[test]
    fn rows_are_chosen_at_random_and_fit_in_their_memory() {
        let rows = |sample: TableSample| sample.summary(&TYPES).values_bytes();
        assert_eq!(rows(sample(0)), 0);
        assert!(rows(sample(20_000)) <= MAX_BYTES);
        // Every tenth row has the state 1, which rows at regular distances could miss or prefer.
        let found = share(20_000, 1e6, &[compare(1, BinaryOp::Eq, number(1))]);
        assert!((0.05..0.16).contains(&found), "{found}");
        // Late rows have the same chance as early ones.
        let found = share(20_000, 1e6, &[compare(0, BinaryOp::Lt, number(10_000))]);
        assert!((0.42..0.58).contains(&found), "{found}");
        // Many columns with texts: fewer rows.
        let mut wide = TableSample::new(100, 7);
        for i in 0..1000 {
            wide.add_row();
            for column in 0..100 {
                wide.add_value(column, &Value::VarChar(format!("{i:060}")));
            }
        }
        let bytes = wide.summary(&[DataType::VarChar; 100]).values_bytes();
        assert!((1..=MAX_BYTES).contains(&bytes), "{bytes}");
        let list = || Value::List {
            elem: crate::types::ScalarType::VarChar,
            depth: std::num::NonZeroU8::MIN,
            values: vec![Value::VarChar(String::new()); 8],
        };
        let mut lists = TableSample::new(100, 7);
        for _ in 0..1000 {
            lists.add_row();
            (0..100).for_each(|column| lists.add_value(column, &list()));
        }
        let types = [DataType::list_of(DataType::VarChar).unwrap(); 100];
        let bytes = lists.summary(&types).values_bytes();
        assert!((1..=MAX_BYTES).contains(&bytes), "{bytes}");
    }
}
