use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::Ordering;

use arrow_array::Int64Array;

use super::*;
use crate::exec::pipeline::memory_tables::MemoryTables;
use crate::exec::pipeline::plan::execute_pipeline_plan_to_rows;
use crate::exec::pipeline::{ExecContext, ExecResources, ExecThreadPool};
use crate::exec::spill::memory::{
    act_at_nth_admission, record_admission_labels, refuse_nth_admission,
};
use crate::exec::spill::run_file::retain_shared_batch_reservation;
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::sql::binder::bind_view_definition;
use crate::sql::planner::plan_query;
use crate::types::DataType;

mod parameters;
mod types;
mod udf;

type Row = Vec<Value>;
type Change = Vec<(&'static str, ExecBatch)>;

const MIB: usize = 1 << 20;

/// One view for each kind of operator that a circuit can have.
const KINDS: &[(&str, &str)] = &[
    ("filter", "SELECT id, s FROM t WHERE s ILIKE '%b%'"),
    ("copy", "SELECT * FROM t"),
    (
        "project",
        "SELECT id + 1 AS next, UPPER(s) AS up, tags FROM t",
    ),
    (
        "sums",
        "SELECT g, COUNT(*) AS c, SUM(n) AS s, AVG(n) AS a FROM t GROUP BY g",
    ),
    (
        "extremes",
        "SELECT g, MIN(s) AS lo, MAX(n) AS hi, COUNT(DISTINCT n) AS d FROM t GROUP BY g",
    ),
    ("total", "SELECT COUNT(*) AS c, SUM(n) AS s FROM t"),
    ("join", "SELECT t.id, u.name FROM t JOIN u ON u.g = t.g"),
    (
        "outer join",
        "SELECT t.id, u.g, u.name FROM t LEFT JOIN u ON u.g = t.g",
    ),
    (
        "full join",
        "SELECT t.id, u.name FROM t FULL JOIN u ON u.g = t.g",
    ),
    ("semi join", "SELECT id FROM t WHERE g IN (SELECT g FROM u)"),
    (
        "anti join",
        "SELECT id, tags FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.g = t.g)",
    ),
    ("distinct", "SELECT DISTINCT g, n FROM t"),
    (
        "union",
        "SELECT g AS x FROM t UNION ALL SELECT g FROM u UNION ALL SELECT 7",
    ),
    ("except", "SELECT g FROM t EXCEPT SELECT g FROM u"),
    (
        "limit",
        "SELECT id, s FROM t ORDER BY id DESC LIMIT 5 OFFSET 2",
    ),
    (
        "distinct on",
        "SELECT DISTINCT ON (g) g, id, s FROM t ORDER BY g, id",
    ),
    (
        "window",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS r, \
         SUM(n) OVER (PARTITION BY g ORDER BY id) AS s FROM t",
    ),
    (
        "recursion",
        "WITH RECURSIVE r(x) AS (SELECT g FROM u UNION SELECT t.n FROM t JOIN r ON t.g = r.x) \
         SELECT x FROM r",
    ),
    ("arrays", "SELECT id, x FROM t, UNNEST(tags) AS a(x)"),
];

fn t() -> LocalTable {
    let texts = DataType::list_of(DataType::VarChar).unwrap();
    LocalTable::new(
        "t",
        vec![
            ColumnDef::new("id", DataType::Int64, false),
            ColumnDef::new("g", DataType::Int64, false),
            ColumnDef::new("n", DataType::Int64, true),
            ColumnDef::new("s", DataType::VarChar, true),
            ColumnDef::new("tags", texts, true),
        ],
    )
}

fn u() -> LocalTable {
    LocalTable::new(
        "u",
        vec![
            ColumnDef::new("g", DataType::Int64, false),
            ColumnDef::new("name", DataType::VarChar, true),
        ],
    )
}

fn int(value: i64) -> Value {
    Value::Int64(value)
}

fn text(value: impl Into<String>) -> Value {
    Value::VarChar(value.into())
}

fn query(sql: &str) -> LocalQuery {
    LocalQuery::new(&[t(), u()], &[], sql, None).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn sorted(rows: &LocalChanges) -> Vec<String> {
    let rows = rows.to_vec().unwrap();
    let mut rows: Vec<_> = rows.iter().map(|(r, w)| format!("{w} {r:?}")).collect();
    rows.sort();
    rows
}

fn weighted(table: &LocalTable, rows: &[(Row, i64)]) -> ExecBatch {
    let batch = table
        .batch(rows.iter().map(|(row, _)| row.clone()))
        .unwrap();
    let weights: Int64Array = rows.iter().map(|(_, w)| Some(*w)).collect();
    ExecBatch::with_weights(batch, weights).unwrap()
}

fn negated(change: &Change) -> Change {
    let negate = |(name, rows): &(_, ExecBatch)| (*name, rows.negate().unwrap());
    change.iter().map(negate).collect()
}

/// Rows of both tables that change at random.
struct Tables2 {
    seed: u64,
    next_id: i64,
    t: Vec<Row>,
    u: Vec<Row>,
}

impl Tables2 {
    fn new(seed: u64, rows: usize) -> Self {
        let mut this = Self {
            seed,
            next_id: 0,
            t: Vec::new(),
            u: Vec::new(),
        };
        this.t = (0..rows).map(|_| this.new_t()).collect();
        this.u = (0..4).map(|_| this.new_u()).collect();
        this
    }

    fn random(&mut self, below: usize) -> usize {
        self.seed ^= self.seed << 13;
        self.seed ^= self.seed >> 7;
        self.seed ^= self.seed << 17;
        (self.seed >> 11) as usize % below
    }

    fn text(&mut self) -> Value {
        match self.random(6) {
            0 => Value::Null,
            // Longer than what a view of Arrow has inline.
            1..=3 => text(format!("a longer text with number {}", self.random(9))),
            _ => text(["", "abc", "B"][self.random(3)]),
        }
    }

    fn new_t(&mut self) -> Row {
        self.next_id += 1;
        let n = match self.random(5) {
            0 => Value::Null,
            n => int(n as i64),
        };
        let tags = match self.random(4) {
            0 => Value::Null,
            count => Value::List {
                elem: crate::types::ScalarType::VarChar,
                depth: std::num::NonZeroU8::MIN,
                values: (0..count).map(|_| self.text()).collect(),
            },
        };
        let g = self.random(6) as i64;
        vec![int(self.next_id), int(g), n, self.text(), tags]
    }

    fn new_u(&mut self) -> Row {
        vec![int(self.random(8) as i64), self.text()]
    }

    /// Change up to `most` rows. Some are added and removed again in the same change.
    fn change(&mut self, most: usize) -> Change {
        let (mut t_rows, mut u_rows) = (Vec::new(), Vec::new());
        for _ in 0..1 + self.random(most) {
            match self.random(8) {
                0..=2 => {
                    let row = self.new_t();
                    t_rows.push((row.clone(), 1));
                    self.t.push(row);
                }
                3..=5 if !self.t.is_empty() => {
                    let at = self.random(self.t.len());
                    t_rows.push((self.t.swap_remove(at), -1));
                }
                6 => {
                    let row = self.new_u();
                    u_rows.push((row.clone(), 1));
                    self.u.push(row);
                }
                _ if !self.u.is_empty() => {
                    let at = self.random(self.u.len());
                    u_rows.push((self.u.swap_remove(at), -1));
                }
                _ => {}
            }
        }
        // In two parts, which the view has to add up.
        let (first, second) = t_rows.split_at(t_rows.len() / 2);
        vec![
            ("t", weighted(&t(), first)),
            ("u", weighted(&u(), &u_rows)),
            ("t", weighted(&t(), second)),
        ]
    }

    fn load(&self, sql: &str, limits: LocalLimits) -> Result<LocalView> {
        self.load_query(&query(sql), &[], limits)
    }

    fn load_query(
        &self,
        query: &LocalQuery,
        params: &[Value],
        limits: LocalLimits,
    ) -> Result<LocalView> {
        LocalView::create(query, params, limits, |name, add| {
            let (table, rows) = match name {
                "t" => (t(), &self.t),
                _ => (u(), &self.u),
            };
            // In several batches, also an empty one.
            add(table.batch([])?)?;
            for rows in rows.chunks(17) {
                add(table.batch(rows.iter().cloned())?)?;
            }
            Ok(())
        })
    }

    fn view(&self, sql: &str) -> LocalView {
        self.load(sql, LocalLimits::memory(8 * MIB))
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// The result of `sql` as an ordinary query, which shares no operator state with a view.
    fn run(&self, sql: &str) -> Vec<String> {
        self.try_run(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    fn try_run(&self, sql: &str) -> Result<Vec<String>> {
        let mut tables = MemoryTables::default();
        tables.add_table("t", t().columns, &self.t);
        tables.add_table("u", u().columns, &self.u);
        run_over(&tables, sql)
    }
}

/// The rows of an ordinary query and how often each occurs.
fn run_over(tables: &MemoryTables, sql: &str) -> Result<Vec<String>> {
    struct Resources(Arc<MemoryManager>, Arc<SpillManager>, Arc<ExecThreadPool>);
    impl ExecResources for Resources {
        fn memory_manager(&self) -> &Arc<MemoryManager> {
            &self.0
        }
        fn spill_manager(&self) -> &Arc<SpillManager> {
            &self.1
        }
        fn exec_pool(&self) -> &Arc<ExecThreadPool> {
            &self.2
        }
    }
    let query = bind_view_definition(tables, sql)?;
    let plan = plan_query(tables, &query, true)?.plan;
    let config = ExecutionConfig {
        worker_threads: 1,
        ..ExecutionConfig::default()
    };
    let resources = Resources(
        Arc::new(MemoryManager::from_config(&config)),
        Arc::new(SpillManager::ephemeral()),
        Arc::new(ExecThreadPool::new(1)),
    );
    let stats = AtomicExecutionStats::default();
    let cancelled = AtomicBool::new(false);
    let ctx = ExecContext::new(&resources, tables, &[], &config, &stats, &cancelled);
    let mut counts = std::collections::BTreeMap::<String, i64>::new();
    for row in execute_pipeline_plan_to_rows(&plan, &ctx, None)? {
        *counts.entry(format!("{row:?}")).or_default() += 1;
    }
    let mut rows: Vec<_> = counts.iter().map(|(r, w)| format!("{w} {r}")).collect();
    rows.sort();
    Ok(rows)
}

#[test]
fn every_kind_of_view_follows_its_query() {
    for (seed, (kind, sql)) in (1..).zip(KINDS) {
        let mut tables = Tables2::new(0x9e37_79b9 * seed, 60);
        let mut view = tables.view(sql);
        assert_eq!(sorted(&view.rows()), tables.run(sql), "{kind}");
        let mut sum = std::collections::HashMap::<String, i64>::new();
        let mut add = |changes: &LocalChanges| {
            for (row, weight) in changes.to_vec().unwrap() {
                *sum.entry(format!("{row:?}")).or_default() += weight;
            }
        };
        add(&view.rows());
        for step in 0..60 {
            let changes = view.apply(&tables.change(6)).unwrap();
            add(&changes);
            let expected = tables.run(sql);
            assert_eq!(sorted(&view.rows()), expected, "{kind}, step {step}");
        }
        let mut sum: Vec<_> = (sum.iter().filter(|(_, w)| **w != 0))
            .map(|(row, w)| format!("{w} {row}"))
            .collect();
        sum.sort();
        assert_eq!(sum, sorted(&view.rows()), "the changes of {kind} add up");
        assert_eq!(sorted(&tables.view(sql).rows()), sum, "{kind}, created");
        assert_eq!(view.circuit.files_refused(), 0, "{kind}");
        assert_eq!(view.readers.used_bytes(), 0, "{kind}");
    }
}

/// Checks that a view is not changed by whatever happens to a step, by comparing it with one to which
/// it does not happen.
struct Twins {
    kind: &'static str,
    view: LocalView,
    reference: LocalView,
    change: Change,
    before: Vec<String>,
    delta: Vec<String>,
    after: Vec<String>,
}

impl Twins {
    fn new(kind: &'static str, sql: &str, cancel: &Arc<AtomicBool>) -> Self {
        let mut tables = Tables2::new(0x51_7cc1, 40);
        let limits = LocalLimits::memory(8 * MIB).with_cancel(Arc::clone(cancel));
        let view = tables.load(sql, limits).unwrap();
        let mut reference = tables.view(sql);
        let change = tables.change(12);
        let before = sorted(&reference.rows());
        let delta = sorted(&reference.apply(&change).unwrap());
        let after = sorted(&reference.rows());
        assert_eq!(after, tables.run(sql), "{kind}");
        Self {
            kind,
            view,
            reference,
            change,
            before,
            delta,
            after,
        }
    }

    /// `result` is what the step returned that was disturbed.
    fn check(&mut self, result: Result<LocalChanges>, what: &str) {
        let what = format!("{}, {what}", self.kind);
        match result {
            Ok(changes) => assert_eq!(sorted(&changes), self.delta, "{what}"),
            Err(_) => {
                assert_eq!(sorted(&self.view.rows()), self.before, "{what}: contents");
                let changes = self.view.apply(&self.change).unwrap();
                assert_eq!(sorted(&changes), self.delta, "{what}: next step");
            }
        }
        assert_eq!(sorted(&self.view.rows()), self.after, "{what}: after");
        self.view.apply(&negated(&self.change)).unwrap();
        assert_eq!(sorted(&self.view.rows()), self.before, "{what}: undone");
    }

    /// The view goes on like the one that nothing happened to.
    fn finish(mut self) {
        self.reference.apply(&negated(&self.change)).unwrap();
        let mut tables = Tables2::new(77, 0);
        for _ in 0..5 {
            let change = tables.change(8);
            let changes = self.view.apply(&change).unwrap();
            let expected = self.reference.apply(&change).unwrap();
            assert_eq!(sorted(&changes), sorted(&expected), "{}", self.kind);
        }
    }
}

/// Run `disturb` on the views of each kind, on several threads, because there are many points.
fn for_every_kind(disturb: impl Fn(&mut Twins, &Arc<AtomicBool>) + Sync) {
    std::thread::scope(|scope| {
        for kinds in KINDS.chunks(KINDS.len().div_ceil(2)) {
            let disturb = &disturb;
            scope.spawn(move || {
                for (kind, sql) in kinds {
                    let cancel = Arc::default();
                    let mut twins = Twins::new(kind, sql, &cancel);
                    disturb(&mut twins, &cancel);
                    twins.finish();
                }
            });
        }
    });
}

/// Every admission of a step once, as if there was no memory left from then on.
#[test]
fn a_step_without_memory_changes_nothing() {
    for_every_kind(|twins, _| {
        let mut failed = 0;
        for nth in 0.. {
            let taken = Rc::new(RefCell::new(None));
            let (hold, pool) = (Rc::clone(&taken), Arc::clone(&twins.view.pool));
            let take_the_rest = move || {
                let mut rest = pool.reserve("test", None);
                rest.try_grow(pool.available_bytes()).unwrap();
                *hold.borrow_mut() = Some(rest);
            };
            let change = twins.change.clone();
            let (result, site) =
                act_at_nth_admission(nth, take_the_rest, || twins.view.apply(&change));
            drop(taken);
            let Some(site) = site else {
                assert!(nth > 5, "{}: only {nth} admissions", twins.kind);
                twins.check(result, "undisturbed");
                break;
            };
            if let Err(error) = &result {
                let is_memory = matches!(error, Error::MemoryLimitExceeded { .. });
                assert!(is_memory, "{} at {site}: {error}", twins.kind);
                failed += 1;
            }
            twins.check(result, &format!("no memory at {site}, {nth}"));
        }
        assert!(failed > 0, "{}", twins.kind);
    });
}

/// Every admission once, as if the memory was there again afterwards.
#[test]
fn a_step_is_tried_again_after_merging() {
    for_every_kind(|twins, _| {
        for nth in 0.. {
            let change = twins.change.clone();
            let (result, site) = refuse_nth_admission(nth, || twins.view.apply(&change));
            let what = format!("refused at {site:?}, {nth}");
            assert!(result.is_ok(), "{}, {what}: {:?}", twins.kind, result.err());
            twins.check(result, &what);
            if site.is_none() {
                break;
            }
        }
        // The state is merged without a change as well. That may fail halfway.
        for nth in 0.. {
            twins.view.apply(&twins.change).unwrap();
            let (_, site) = refuse_nth_admission(nth, || twins.view.merge());
            assert_eq!(sorted(&twins.view.rows()), twins.after, "{}", twins.kind);
            twins.view.apply(&negated(&twins.change)).unwrap();
            let rows = sorted(&twins.view.rows());
            assert_eq!(rows, twins.before, "{} merged, {site:?}", twins.kind);
            if site.is_none() {
                break;
            }
        }
    });
}

#[test]
fn a_cancelled_step_changes_nothing() {
    for_every_kind(|twins, cancel| {
        let mut failed = 0;
        for nth in 0.. {
            let flag = Arc::clone(cancel);
            let stop = move || flag.store(true, Ordering::Release);
            let change = twins.change.clone();
            let (result, site) = act_at_nth_admission(nth, stop, || twins.view.apply(&change));
            cancel.store(false, Ordering::Release);
            if let Err(error) = &result {
                let is_cancelled = matches!(error, Error::Cancelled);
                assert!(is_cancelled, "{} at {site:?}: {error}", twins.kind);
                failed += 1;
            }
            twins.check(result, &format!("cancelled at {site:?}, {nth}"));
            if site.is_none() {
                break;
            }
        }
        assert!(failed > 0, "{}", twins.kind);
        cancel.store(true, Ordering::Release);
        let result = twins.view.apply(&twins.change);
        assert!(matches!(result, Err(Error::Cancelled)), "{}", twins.kind);
        cancel.store(false, Ordering::Release);
        twins.check(result, "cancelled before");
        assert_eq!(twins.view.circuit.files_refused(), 0, "{}", twins.kind);
    });
}

#[test]
fn creating_a_view_without_memory_or_time_is_an_error() {
    let tables = Tables2::new(5, 40);
    for (kind, sql) in KINDS {
        let expected = sorted(&tables.view(sql).rows());
        let (_, sites) = record_admission_labels(|| tables.view(sql));
        // Many points are the same work for the next batch.
        for nth in (0..sites.len()).step_by(3) {
            let create = || tables.load(sql, LocalLimits::memory(8 * MIB));
            match refuse_nth_admission(nth, create).0 {
                Ok(view) => assert_eq!(sorted(&view.rows()), expected, "{kind}, {nth}"),
                Err(Error::MemoryLimitExceeded { .. }) => {}
                Err(error) => panic!("{kind} at {}: {error}", sites[nth]),
            }
            let cancel = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&cancel);
            let stop = move || flag.store(true, Ordering::Release);
            let limits = LocalLimits::memory(8 * MIB).with_cancel(cancel);
            match act_at_nth_admission(nth, stop, || tables.load(sql, limits)).0 {
                Ok(view) => assert_eq!(sorted(&view.rows()), expected, "{kind}, {nth}"),
                Err(Error::Cancelled) => {}
                Err(error) => panic!("{kind} at {}: {error}", sites[nth]),
            }
        }
    }
    // Without the hook: more rows than there is room for.
    let many = Tables2::new(6, 20_000);
    let error = many.load(KINDS[1].1, LocalLimits::memory(MIB)).err();
    assert!(matches!(error, Some(Error::MemoryLimitExceeded { .. })));
}

#[test]
fn a_failed_change_changes_nothing() {
    let row = |id, n: Value| vec![int(id), int(1), n, Value::Null, Value::Null];
    let change = |rows: &[(Row, i64)]| ("t", weighted(&t(), rows));
    let divide = "SELECT id, 10 / n AS q FROM t";
    let sum = "SELECT g, SUM(id * n) AS s FROM t GROUP BY g";
    let copy = "SELECT id, n FROM t";
    let wrong_type = LocalTable::new("t", vec![ColumnDef::new("id", DataType::Int32, false); 5]);
    let wrong_type = wrong_type.batch([vec![Value::Int32(1); 5]]).unwrap();
    let mut nullable = t();
    nullable.columns[1].nullable = true;
    let null = nullable.batch([vec![int(1), Value::Null, int(1), Value::Null, Value::Null]]);
    let mut no_weights = change(&[(row(1, int(1)), 1), (row(2, int(1)), 1)]).1;
    no_weights.weights = Some(vec![1].into());
    let good = change(&[(row(8, int(5)), 1)]);
    let cases = [
        (
            "division by zero",
            divide,
            vec![change(&[(row(9, int(0)), 1)])],
        ),
        (
            "overflow of a value",
            sum,
            vec![change(&[(row(i64::MAX, int(2)), 1)])],
        ),
        (
            "overflow of weights in one change",
            copy,
            vec![
                change(&[(row(9, int(1)), i64::MAX)]),
                change(&[(row(9, int(1)), 1)]),
            ],
        ),
        (
            "overflow of weights in the contents",
            copy,
            vec![change(&[(row(1, int(1)), i64::MAX)])],
        ),
        ("wrong type", copy, vec![("t", ExecBatch::new(wrong_type))]),
        (
            "wrong number of columns",
            copy,
            vec![("t", weighted(&u(), &[(vec![int(1), Value::Null], 1)]))],
        ),
        ("NULL", copy, vec![("t", ExecBatch::new(null.unwrap()))]),
        ("missing weights", copy, vec![("t", no_weights)]),
        (
            "unknown table",
            copy,
            vec![("x", weighted(&t(), &[(row(9, int(1)), 1)]))],
        ),
    ];
    for (what, sql, bad) in cases {
        let mut view = LocalView::create(&query(sql), &[], LocalLimits::memory(MIB), |_, add| {
            add(t().batch([row(1, int(1)), row(2, int(2))])?)
        })
        .unwrap();
        let before = sorted(&view.rows());
        let used = view.state_bytes();
        // A good change before the bad one is not used either.
        let bad = [vec![good.clone()], bad].concat();
        let error = view.apply(&bad).err().unwrap_or_else(|| panic!("{what}"));
        assert!(
            !matches!(error, Error::MemoryLimitExceeded { .. }),
            "{what}"
        );
        assert_eq!(sorted(&view.rows()), before, "{what}: {error}");
        assert_eq!(view.state_bytes(), used, "{what}");
        view.apply(std::slice::from_ref(&good)).unwrap();
        let mut fresh = LocalView::create(&query(sql), &[], LocalLimits::memory(MIB), |_, add| {
            add(t().batch([row(1, int(1)), row(2, int(2)), row(8, int(5))])?)
        })
        .unwrap();
        assert_eq!(sorted(&view.rows()), sorted(&fresh.rows()), "{what}");
        assert!(fresh.apply(&[]).unwrap().is_empty().unwrap());
    }
}

/// `rows` in buffers that belong to `owner`, like shared memory. A few rows of many, so that whoever
/// keeps a buffer keeps much more than the rows.
fn owned(rows: &ExecBatch, owner: &Arc<crate::exec::MemoryReservation>) -> ExecBatch {
    let rows = ExecBatch {
        ownership: crate::exec::batch::BatchOwnership::Uncharged,
        ..rows.clone()
    };
    let owned = retain_shared_batch_reservation(rows, Arc::clone(owner)).unwrap();
    ExecBatch {
        ownership: crate::exec::batch::BatchOwnership::Uncharged,
        ..owned
    }
}

#[test]
fn a_view_does_not_keep_the_buffers_of_the_caller() {
    let manager = Arc::new(MemoryManager::new(MIB, 1.0));
    for (kind, sql) in KINDS {
        let owner = Arc::new(manager.reserve("caller", None));
        let mut tables = Tables2::new(11, 30);
        let mut view = LocalView::create(
            &query(sql),
            &[],
            LocalLimits::memory(8 * MIB),
            |name, add| {
                let (table, rows) = match name {
                    "t" => (t(), &tables.t),
                    _ => (u(), &tables.u),
                };
                let batch = ExecBatch::new(table.batch(rows.iter().cloned())?);
                add(owned(&batch, &owner).batch)
            },
        )
        .unwrap();
        assert_eq!(Arc::strong_count(&owner), 1, "{kind}, created");
        for _ in 0..3 {
            let change = tables.change(10);
            let change: Change = (change.iter())
                .map(|(name, rows)| (*name, owned(rows, &owner)))
                .collect();
            assert!(Arc::strong_count(&owner) > 1);
            // The result does not share them either.
            let _changes = view.apply(&change).unwrap();
            drop(change);
            assert_eq!(Arc::strong_count(&owner), 1, "{kind}");
        }
        assert_eq!(sorted(&view.rows()), tables.run(sql), "{kind}");
    }
}

#[test]
fn a_few_rows_of_a_large_batch_need_little_memory() {
    let long = |i: i64| text(format!("{i} {}", "x".repeat(1000)));
    let list = |i| Value::List {
        elem: crate::types::ScalarType::VarChar,
        depth: std::num::NonZeroU8::MIN,
        values: vec![long(i)],
    };
    let rows = (0..4000).map(|i| vec![int(i), int(i), Value::Null, long(i), list(i)]);
    let batch = ExecBatch::new(t().batch(rows).unwrap());
    let sql = "SELECT s, tags FROM t WHERE id < 10";
    let mut view = LocalView::create(&query(sql), &[], LocalLimits::memory(16 * MIB), |_, _| {
        Ok(())
    });
    let view = view.as_mut().unwrap();
    view.apply(&[("t", batch)]).unwrap();
    assert_eq!(view.rows().to_vec().unwrap().len(), 10);
    assert!(view.state_bytes() < 100_000, "{}", view.state_bytes());
}

#[test]
fn the_changes_of_a_view_are_the_input_of_another() {
    let sums = "SELECT g, COUNT(*) AS c FROM t GROUP BY g";
    let over = "SELECT c, COUNT(*) AS groups FROM sums GROUP BY c";
    let both = format!("SELECT c, COUNT(*) AS groups FROM ({sums}) x GROUP BY c");
    let mut tables = Tables2::new(3, 50);
    let mut first = tables.view(sums);
    let columns = (first.columns().iter())
        .map(|c| ColumnDef::new(&c.name, c.data_type, c.nullable))
        .collect();
    let query = LocalQuery::new(&[LocalTable::new("sums", columns)], &[], over, None).unwrap();
    let mut second =
        LocalView::create(&query, &[], LocalLimits::memory(MIB), |_, _| Ok(())).unwrap();
    let mut pass_on = |changes: LocalChanges| {
        let batches = changes.batches().unwrap();
        let batches: Vec<_> = batches.map(|batch| ("sums", batch.unwrap())).collect();
        second.apply(&batches).unwrap();
        sorted(&second.rows())
    };
    assert_eq!(pass_on(first.rows()), tables.run(&both));
    for _ in 0..30 {
        let changes = first.apply(&tables.change(5)).unwrap();
        assert_eq!(pass_on(changes), tables.run(&both));
    }
}

#[test]
fn a_removed_row_that_did_not_exist_is_found_when_reading() {
    let row = |weight| ("u", weighted(&u(), &[(vec![int(1), text("a")], weight)]));
    let mut view = Tables2::new(1, 0).view("SELECT name FROM u WHERE g = 1 AND name = 'a'");
    assert!(view.rows().is_empty().unwrap());
    let removed = view.apply(&[row(-1)]).unwrap();
    assert_eq!(removed.to_vec().unwrap(), [(vec![text("a")], -1)]);
    let error = view.rows().to_vec().unwrap_err();
    assert!(error.to_string().contains("occurs -1 times"), "{error}");
    assert!(view.rows().is_empty().is_err());
    view.apply(&[row(3)]).unwrap();
    assert_eq!(view.rows().to_vec().unwrap(), [(vec![text("a")], 2)]);
}

#[test]
fn a_view_ignores_tables_that_it_does_not_read() {
    let sql = "SELECT id FROM t WHERE g = 1";
    let query = query(sql);
    assert_eq!(query.inputs().collect::<Vec<_>>(), ["t"]);
    let mut tables = Tables2::new(8, 10);
    let mut view = tables.view(sql);
    let row = vec![int(1), text("a")];
    let changes = view.apply(&[("u", weighted(&u(), &[(row, 1)]))]).unwrap();
    assert!(changes.is_empty().unwrap());
    // It is checked nevertheless, or whether it is an error would depend on the view.
    let wrong = weighted(&t(), &[(tables.new_t(), 1)]);
    assert!(view.apply(&[("u", wrong)]).is_err());
    // The optimizer removes the table.
    let none = LocalQuery::new(&[t(), u()], &[], "SELECT id FROM t LIMIT 0", None).unwrap();
    assert_eq!(none.inputs().count(), 0);
    let mut view = LocalView::create(&none, &[], LocalLimits::memory(MIB), |name, _| {
        panic!("nobody needs {name}")
    })
    .unwrap();
    assert!(view.apply(&tables.change(5)).unwrap().is_empty().unwrap());
}

#[test]
fn rows_that_were_refused_are_an_error_even_if_the_caller_goes_on() {
    let rows = |id: Value| {
        let mut table = u();
        table.columns[0].nullable = true;
        table.batch([vec![id, Value::Null]]).unwrap()
    };
    let result = LocalView::create(
        &query("SELECT g FROM u"),
        &[],
        LocalLimits::memory(MIB),
        |_, add| {
            add(rows(int(1)))?;
            assert!(add(rows(Value::Null)).is_err());
            assert!(add(rows(int(2))).is_err());
            Ok(())
        },
    );
    assert!(matches!(result.err(), Some(Error::NotNullViolation { .. })));
    // An error of the caller is returned as it is.
    let result = LocalView::create(
        &query("SELECT g FROM u"),
        &[],
        LocalLimits::memory(MIB),
        |_, _| Err(Error::TableNotFound("mine".into())),
    );
    assert!(matches!(result.err(), Some(Error::TableNotFound(name)) if name == "mine"));
}

#[test]
fn wrong_queries_tables_and_limits_are_errors() {
    for sql in [
        "SELECT missing FROM t",
        "SELECT id FROM missing",
        "SELECT _row_id FROM t",
        "SELECT id FROM t ORDER BY id",
        "SELECT id FROM t WHERE id = $1",
        "SELECT RANDOM() FROM t",
        "DELETE FROM t",
        "SELECT 1; SELECT 2",
        "",
    ] {
        assert!(LocalQuery::new(&[t()], &[], sql, None).is_err(), "{sql}");
    }
    let column = |name: &str| ColumnDef::new(name, DataType::Int64, false);
    let table = |columns| LocalTable::new("x", columns);
    for tables in [
        vec![t(), t()],
        vec![table(vec![])],
        vec![table(vec![column("a"), column("a")])],
        vec![table(vec![column("_row_id")])],
        vec![LocalTable::new("", vec![column("a")])],
    ] {
        assert!(
            LocalQuery::new(&tables, &[], "SELECT 1", None).is_err(),
            "{tables:?}"
        );
    }
    for bytes in [0, MIB - 1, u32::MAX as usize + 1] {
        let result = LocalView::create(
            &query("SELECT 1"),
            &[],
            LocalLimits::memory(bytes),
            |_, _| Ok(()),
        );
        assert!(matches!(result.err(), Some(Error::InvalidConfig(_))));
    }
    assert!(t().batch([vec![int(1)]]).is_err());
    assert!(u().batch([vec![Value::Null, Value::Null]]).is_err());
}

#[test]
fn a_view_works_on_a_thread_with_a_small_stack() {
    for bytes in [128 << 10, 768 << 10] {
        let work = || {
            let mut tables = Tables2::new(21, 30);
            for (kind, sql) in KINDS {
                let mut view = tables.view(sql);
                view.apply(&tables.change(5)).unwrap();
                assert_eq!(view.rows().is_empty().ok(), Some(false), "{kind}");
            }
        };
        let thread = std::thread::Builder::new().stack_size(bytes);
        thread.spawn(work).unwrap().join().unwrap();
    }
}

#[test]
fn removed_rows_give_their_memory_back() {
    let mut tables = Tables2::new(13, 3000);
    let mut view = tables.view("SELECT * FROM t");
    let full = view.state_bytes();
    let rows: Vec<_> = tables.t.drain(..).map(|row| (row, -1)).collect();
    view.apply(&[("t", weighted(&t(), &rows))]).unwrap();
    view.merge().unwrap();
    assert!(view.rows().is_empty().unwrap());
    let empty = view.state_bytes();
    assert!(empty * 20 < full, "{empty} of {full}");
}

#[test]
fn merging_makes_room_for_a_change() {
    let mut tables = Tables2::new(17, 0);
    let mut view = tables.view("SELECT id, s FROM t");
    // A large run is not merged with a smaller one right away, so the state still has the removed
    // rows. They are long, because merging needs memory for each row.
    let long = |id| {
        vec![
            int(id),
            int(1),
            Value::Null,
            text("x".repeat(4_000)),
            Value::Null,
        ]
    };
    let added: Vec<_> = (0..100).map(|id| (long(id), 1)).collect();
    view.apply(&[("t", weighted(&t(), &added))]).unwrap();
    view.apply(&[("t", weighted(&t(), &added[60..]).negate().unwrap())])
        .unwrap();
    assert!(view.state_bytes() > 135 * 4_000);
    let rows: Vec<_> = (0..5000).map(|_| (tables.new_t(), 1)).collect();
    let change = [("t", weighted(&t(), &rows))];
    let deltas = HashMap::from([(TableId(0), vec![change[0].1.clone()])]);
    // Leave just less than the change needs.
    let mut others = view.pool.reserve("test", None);
    others.try_grow(view.pool.available_bytes()).unwrap();
    while view.prepare(&deltas).is_err() {
        others.shrink(16 << 10);
    }
    others.try_grow(16 << 10).unwrap();
    let error = view.prepare(&deltas).err().unwrap();
    assert!(matches!(error, Error::MemoryLimitExceeded { .. }));
    assert_eq!(view.apply(&change).unwrap().to_vec().unwrap().len(), 5000);
    assert_eq!(view.rows().to_vec().unwrap().len(), 5060);
}

/// Sorting and copying know no flag, but look at that of their thread.
#[test]
fn deep_loops_of_a_step_see_that_it_was_cancelled() {
    let pool = Arc::new(MemoryManager::new(MIB, 1.0));
    let cancel = Arc::new(AtomicBool::new(false));
    working(&pool, &cancel, stop::check).unwrap();
    cancel.store(true, Ordering::Release);
    let stopped = working(&pool, &cancel, stop::check);
    assert!(matches!(stopped, Err(Error::Cancelled)));
}
