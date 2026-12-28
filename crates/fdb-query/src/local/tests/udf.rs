//! N7 tests: recording-provider observations for every NU-20 operator, fixed-width projection
//! sizing without row-0 probe (NU-21), state-carrying UDF keys in TopK and Window, NU-24
//! validation before optimization, and differential `LocalView` testing with weighted deltas,
//! narrow memory budgets, parameters, cancellation, and provider failures (NU-23).

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, BooleanArray, Int64Array, StringViewArray, TimestampMicrosecondArray};

use super::*;
use crate::error::UdfFailure;
use crate::exec::udf::{
    ActiveRows, FunctionId, ResolvedUdf, Signature, Udf, UdfBatch, UdfProvider,
};

#[derive(Clone, Debug, PartialEq)]
struct RecordedCall {
    function: String,
    rows: Vec<Vec<Value>>,
}

struct RecordingLog {
    calls: Mutex<Vec<RecordedCall>>,
    cancel_on_call: Mutex<Option<Arc<AtomicBool>>>,
}

impl RecordingLog {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            cancel_on_call: Mutex::new(None),
        })
    }

    fn clear(&self) {
        self.calls.lock().unwrap().clear();
    }

    fn snapshot(&self) -> Vec<RecordedCall> {
        self.calls.lock().unwrap().clone()
    }

    fn rows_for(&self, name: &str) -> Vec<Vec<Value>> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.function == name)
            .flat_map(|c| c.rows.iter().cloned())
            .collect()
    }

    fn call_count(&self, name: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.function == name)
            .count()
    }

    fn record(&self, name: &str, batch: &UdfBatch<'_>) -> Result<Vec<Vec<Value>>> {
        if let Some(flag) = self.cancel_on_call.lock().unwrap().as_ref() {
            flag.store(true, Ordering::Release);
            return Err(Error::Cancelled);
        }
        let mut rows = Vec::new();
        match batch.active {
            ActiveRows::All => {
                for r in 0..batch.rows {
                    let mut tuple = Vec::with_capacity(batch.arguments.len());
                    for arg in batch.arguments {
                        tuple.push(arg.value_at(r)?);
                    }
                    rows.push(tuple);
                }
            }
            ActiveRows::Selected(indices) => {
                for &idx in indices {
                    let mut tuple = Vec::with_capacity(batch.arguments.len());
                    for arg in batch.arguments {
                        tuple.push(arg.value_at(idx as usize)?);
                    }
                    rows.push(tuple);
                }
            }
        }
        self.calls.lock().unwrap().push(RecordedCall {
            function: name.to_string(),
            rows: rows.clone(),
        });
        Ok(rows)
    }
}

type EvalFn = Arc<dyn Fn(&[Vec<Value>], &str) -> Result<ArrayRef> + Send + Sync>;

struct RecordingUdf {
    name: String,
    log: Arc<RecordingLog>,
    eval: EvalFn,
}

impl Udf for RecordingUdf {
    fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
        let active_rows = self.log.record(&self.name, &batch)?;
        let active_arr = (self.eval)(&active_rows, &self.name)?;
        match batch.active {
            ActiveRows::All => Ok(active_arr),
            ActiveRows::Selected(indices) => {
                // Scatter active results back to full batch length (NULL for inactive lanes).
                let dt = batch.function.signature.result().to_data_type();
                let mut out_vals = vec![Value::Null; batch.rows];
                for (pos, &row_idx) in indices.iter().enumerate() {
                    out_vals[row_idx as usize] =
                        crate::exec::vec_expr::ColumnarValue::Array(Arc::clone(&active_arr))
                            .value_at(pos)?;
                }
                let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "out",
                    dt.to_arrow_type(),
                    true,
                )]);
                let rows: Vec<Vec<Value>> = out_vals.into_iter().map(|v| vec![v]).collect();
                let rb = rows_to_record_batch(&Arc::new(schema), &rows)?;
                Ok(Arc::clone(rb.column(0)))
            }
        }
    }
}

struct RecordingProvider {
    defs: BTreeMap<String, ResolvedUdf>,
}

impl RecordingProvider {
    fn new() -> (Arc<Self>, Arc<RecordingLog>) {
        Self::with_base_id(1)
    }

    fn with_base_id(base_id: u64) -> (Arc<Self>, Arc<RecordingLog>) {
        let log = RecordingLog::new();
        let mut defs = BTreeMap::new();
        let mut add = |offset: u64,
                       name: &str,
                       params: &[DataType],
                       ret: DataType,
                       immutable: bool,
                       eval: EvalFn| {
            let impl_arc: Arc<dyn Udf> = Arc::new(RecordingUdf {
                name: name.to_string(),
                log: Arc::clone(&log),
                eval,
            });
            defs.insert(
                name.to_string(),
                ResolvedUdf {
                    id: FunctionId(base_id + offset),
                    name: Arc::from(name),
                    signature: Signature::new(params, ret).unwrap(),
                    immutable,
                    implementation: impl_arc,
                },
            );
        };

        add(
            0,
            "double_i64",
            &[DataType::Int64],
            DataType::Int64,
            true,
            Arc::new(|rows, _| {
                let vals: Vec<i64> = rows
                    .iter()
                    .map(|r| match r[0] {
                        Value::Int64(v) => v.wrapping_mul(2),
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(Int64Array::from(vals)))
            }),
        );
        add(
            1,
            "bucket",
            &[DataType::Int64],
            DataType::Int64,
            true,
            Arc::new(|rows, _| {
                let vals: Vec<i64> = rows
                    .iter()
                    .map(|r| match r[0] {
                        Value::Int64(v) => v.rem_euclid(3),
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(Int64Array::from(vals)))
            }),
        );
        add(
            2,
            "add_i64",
            &[DataType::Int64, DataType::Int64],
            DataType::Int64,
            true,
            Arc::new(|rows, _| {
                let vals: Vec<i64> = rows
                    .iter()
                    .map(|r| match (&r[0], &r[1]) {
                        (Value::Int64(a), Value::Int64(b)) => a.wrapping_add(*b),
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(Int64Array::from(vals)))
            }),
        );
        add(
            3,
            "is_pos",
            &[DataType::Int64],
            DataType::Bool,
            true,
            Arc::new(|rows, _| {
                let vals: Vec<bool> = rows
                    .iter()
                    .map(|r| match r[0] {
                        Value::Int64(v) => v > 0,
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(BooleanArray::from(vals)))
            }),
        );
        add(
            4,
            "tag_str",
            &[DataType::VarChar],
            DataType::VarChar,
            true,
            Arc::new(|rows, _| {
                let vals: Vec<String> = rows
                    .iter()
                    .map(|r| match &r[0] {
                        Value::VarChar(s) => format!("[{s}]"),
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(StringViewArray::from(vals)))
            }),
        );
        add(
            5,
            "fail_on",
            &[DataType::Int64, DataType::Int64],
            DataType::Int64,
            true,
            Arc::new(|rows, name| {
                let mut vals = Vec::with_capacity(rows.len());
                for (i, r) in rows.iter().enumerate() {
                    match (&r[0], &r[1]) {
                        (Value::Int64(x), Value::Int64(bad)) if x == bad => {
                            return Err(Error::UdfFailed {
                                function: name.to_string(),
                                reason: UdfFailure::Row(i),
                            });
                        }
                        (Value::Int64(x), _) => vals.push(*x),
                        _ => unreachable!(),
                    }
                }
                Ok(Arc::new(Int64Array::from(vals)))
            }),
        );
        add(
            6,
            "ts_shift",
            &[DataType::Timestamp],
            DataType::Timestamp,
            true,
            Arc::new(|rows, _| {
                let vals: Vec<i64> = rows
                    .iter()
                    .map(|r| match r[0] {
                        Value::Timestamp(v) => v.wrapping_add(1_000_000),
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(TimestampMicrosecondArray::from(vals)))
            }),
        );
        add(
            7,
            "volatile_fn",
            &[DataType::Int64],
            DataType::Int64,
            false,
            Arc::new(|rows, _| {
                let vals: Vec<i64> = rows
                    .iter()
                    .map(|r| match r[0] {
                        Value::Int64(v) => v,
                        _ => unreachable!(),
                    })
                    .collect();
                Ok(Arc::new(Int64Array::from(vals)))
            }),
        );

        (Arc::new(Self { defs }), log)
    }
}

impl UdfProvider for RecordingProvider {
    fn lookup(&self, name: &str) -> Result<Option<ResolvedUdf>> {
        Ok(self.defs.get(name).cloned())
    }
}

fn run_oracle(
    tables: &[(&LocalTable, &[Row])],
    sql: &str,
    udfs: Arc<dyn UdfProvider>,
) -> Vec<String> {
    let mut mem = MemoryTables::default();
    mem.set_udfs(Some(udfs));
    for (table, rows) in tables {
        mem.add_table(table.name(), table.columns().to_vec(), rows);
    }
    let query = bind_view_definition(&mem, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let plan = plan_query(&mem, &query, true).unwrap().plan;
    let res = TestResources {
        mem: Arc::new(MemoryManager::from_config(&ExecutionConfig::default())),
        spill: Arc::new(SpillManager::ephemeral()),
        pool: Arc::new(ExecThreadPool::new(1)),
    };
    let stats = AtomicExecutionStats::default();
    let cancel = AtomicBool::new(false);
    let cfg = ExecutionConfig::default();
    let ctx = ExecContext::new(&res, &mem, &[], &cfg, &stats, &cancel);
    let rows = execute_pipeline_plan_to_rows(&plan, &ctx, None).unwrap();
    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
    for row in rows {
        *counts.entry(format!("{row:?}")).or_default() += 1;
    }
    let mut lines: Vec<String> = counts
        .into_iter()
        .filter(|(_, w)| *w != 0)
        .map(|(r, w)| format!("{w} {r}"))
        .collect();
    lines.sort();
    lines
}

struct TestResources {
    mem: Arc<MemoryManager>,
    spill: Arc<SpillManager>,
    pool: Arc<ExecThreadPool>,
}

impl ExecResources for TestResources {
    fn memory_manager(&self) -> &Arc<MemoryManager> {
        &self.mem
    }

    fn spill_manager(&self) -> &Arc<SpillManager> {
        &self.spill
    }

    fn exec_pool(&self) -> &Arc<ExecThreadPool> {
        &self.pool
    }
}

#[test]
fn n7_validation_rejects_non_immutable_even_in_dead_branches_and_without_provider_unknown() {
    let (provider, _) = RecordingProvider::new();
    let udfs: Arc<dyn UdfProvider> = provider;

    // Without a provider, native functions are unknown (NU-23).
    assert!(matches!(
        LocalQuery::new(&[t()], &[], "SELECT double_i64(n) FROM t", None),
        Err(Error::SqlPlan(_))
    ));

    // With a provider, non-immutable UDFs fail with ViewNotIncremental even in nested calls,
    // dead branches, and unused CTEs that optimization would otherwise erase (NU-24).
    for sql in [
        "SELECT volatile_fn(n) FROM t",
        "SELECT double_i64(volatile_fn(n)) FROM t",
        "SELECT CASE WHEN FALSE THEN volatile_fn(n) ELSE 1 END FROM t",
        "SELECT id FROM t WHERE FALSE AND volatile_fn(n) > 0",
        "WITH dead AS (SELECT volatile_fn(n) AS x FROM t) SELECT id FROM t",
    ] {
        let err = LocalQuery::new(&[t()], &[], sql, Some(Arc::clone(&udfs))).unwrap_err();
        assert!(
            matches!(err, Error::ViewNotIncremental(_)),
            "expected ViewNotIncremental for `{sql}`, got {err:?}"
        );
    }
}

#[test]
fn n7_filter_and_project_avoid_fixed_width_probe_and_bundle_updates() {
    let (provider, log) = RecordingProvider::new();
    let udfs: Arc<dyn UdfProvider> = provider;

    // 1. Pure fixed-width projection over 5 rows: exactly 1 call with 5 rows (NO row-0 probe!).
    let q = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, double_i64(n) AS d FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let rows: Vec<Row> = (1..=5)
        .map(|i| vec![int(i), int(0), int(i * 10), text("hi"), Value::Null])
        .collect();
    log.clear();
    let mut view = LocalView::create(&q, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(rows.clone())?)
    })
    .unwrap();
    assert_eq!(log.call_count("double_i64"), 1);
    assert_eq!(
        log.rows_for("double_i64"),
        vec![
            vec![int(10)],
            vec![int(20)],
            vec![int(30)],
            vec![int(40)],
            vec![int(50)],
        ]
    );

    // Simultaneous update (-1 old + +1 new in one ExecBatch) reaches UDF together in ONE call.
    log.clear();
    let upd = weighted(
        &t(),
        &[
            (rows[0].clone(), -1),
            (vec![int(1), int(0), int(99), text("hi"), Value::Null], 1),
        ],
    );
    let delta = view.apply(&[("t", upd)]).unwrap();
    assert_eq!(log.call_count("double_i64"), 1);
    assert_eq!(
        log.rows_for("double_i64"),
        vec![vec![int(10)], vec![int(99)]]
    );
    assert_eq!(
        sorted(&delta),
        vec!["-1 [Int64(1), Int64(20)]", "1 [Int64(1), Int64(198)]",]
    );

    // 2. Mixed projection (fixed-width UDF + variable-width computed expr) over 5 rows:
    //    fixed-width UDF MUST NOT be probed on row 0!
    let q_mix = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, double_i64(n) AS d, s || '!' AS sm FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    log.clear();
    let _mix = LocalView::create(&q_mix, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(rows.clone())?)
    })
    .unwrap();
    assert_eq!(log.call_count("double_i64"), 1);
    assert_eq!(log.rows_for("double_i64").len(), 5);

    // 3. Single-row variable-width UDF projection: evaluated ONCE (no double eval on n == 1!).
    let q_var = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, tag_str(s) AS ts FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    log.clear();
    let _var = LocalView::create(&q_var, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(vec![rows[0].clone()])?)
    })
    .unwrap();
    assert_eq!(log.call_count("tag_str"), 1);
    assert_eq!(log.rows_for("tag_str"), vec![vec![text("hi")]]);

    // 4. Filter + projection: only rows passing filter and with non-NULL args reach projection UDF!
    let q_flt = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, double_i64(n) AS d FROM t WHERE is_pos(n)",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mixed_rows = vec![
        vec![int(1), int(0), int(-5), text("a"), Value::Null],
        vec![int(2), int(0), Value::Null, text("b"), Value::Null],
        vec![int(3), int(0), int(7), text("c"), Value::Null],
        vec![int(4), int(0), int(0), text("d"), Value::Null],
        vec![int(5), int(0), int(9), text("e"), Value::Null],
    ];
    log.clear();
    let _flt = LocalView::create(&q_flt, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(mixed_rows.clone())?)
    })
    .unwrap();
    // NULL skipped by strictness; only non-NULL rows reach is_pos; only positive rows reach double_i64.
    assert_eq!(
        log.rows_for("is_pos"),
        vec![vec![int(-5)], vec![int(7)], vec![int(0)], vec![int(9)]]
    );
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(7)], vec![int(9)]]);
}

#[test]
fn n7_operator_recording_join_agg_distinct_topk_window_and_recursion() {
    let (provider, log) = RecordingProvider::new();
    let udfs: Arc<dyn UdfProvider> = provider;

    // 1. Join (UDF key + UDF residual): only changed keys and affected candidate pairs (incl. removals).
    let q_join = LocalQuery::new(
        &[t(), u()],
        &[],
        "SELECT t.id, u.g FROM t JOIN u ON bucket(t.n) = bucket(u.g) WHERE add_i64(t.n, u.g) > 10",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let seed_t: Vec<Row> = (1..=12)
        .map(|i| vec![int(i), int(i % 3), int(i), text("x"), Value::Null])
        .collect();
    let seed_u: Vec<Row> = vec![
        vec![int(0), text("u0")], // bucket 0
        vec![int(1), text("u1")], // bucket 1
        vec![int(4), text("u4")], // bucket 1
        vec![int(2), text("u2")], // bucket 2
    ];
    let mut v_join = LocalView::create(&q_join, &[], LocalLimits::memory(4 * MIB), |name, add| {
        if name == "t" {
            add(t().batch(seed_t.clone())?)
        } else {
            add(u().batch(seed_u.clone())?)
        }
    })
    .unwrap();
    // Insert 1 row in bucket 1 (n = 10 -> bucket 1, matches ONLY u.g in {1, 4}, NOT 0 or 2).
    let new_row = vec![int(99), int(1), int(10), text("new"), Value::Null];
    log.clear();
    v_join
        .apply(&[("t", weighted(&t(), &[(new_row.clone(), 1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(10)]]);
    let mut residual_pairs = log.rows_for("add_i64");
    residual_pairs.sort_by_key(|r| match (&r[0], &r[1]) {
        (Value::Int64(a), Value::Int64(b)) => (*a, *b),
        _ => unreachable!(),
    });
    assert_eq!(
        residual_pairs,
        vec![vec![int(10), int(1)], vec![int(10), int(4)]]
    );
    // Retract that exact row: residual sees ONLY those 2 candidate pairs again.
    log.clear();
    v_join
        .apply(&[("t", weighted(&t(), &[(new_row, -1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(10)]]);
    assert_eq!(log.rows_for("add_i64").len(), 2);

    // 2. Grouping, aggregates, and aggregate FILTER: zero reevaluation of unchanged group members!
    let q_agg = LocalQuery::new(
        &[t()],
        &[],
        "SELECT bucket(n) AS b, \
                SUM(double_i64(n)) AS s, \
                SUM(add_i64(n, 1)) FILTER (WHERE is_pos(n)) AS sf, \
                COUNT(DISTINCT double_i64(n)) AS cd \
         FROM t GROUP BY bucket(n)",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let agg_seed: Vec<Row> = (1..=30)
        .map(|i| vec![int(i), int(0), int(i), text("g"), Value::Null])
        .collect();
    let mut v_agg = LocalView::create(&q_agg, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(agg_seed.clone())?)
    })
    .unwrap();
    log.clear();
    v_agg
        .apply(&[(
            "t",
            weighted(
                &t(),
                &[
                    (vec![int(31), int(0), int(-5), text("neg"), Value::Null], 1),
                    (vec![int(32), int(0), int(7), text("pos"), Value::Null], 1),
                ],
            ),
        )])
        .unwrap();
    // Unchanged 30 rows MUST NOT appear in ANY UDF log!
    for call in log.snapshot() {
        for row in &call.rows {
            let v = match row[0] {
                Value::Int64(v) => v,
                _ => unreachable!(),
            };
            assert!(
                v == -5 || v == 7,
                "unchanged group member {v} reached {}",
                call.function
            );
        }
    }
    // Filtered aggregate argument `add_i64` must ONLY see n = 7, NEVER n = -5!
    assert_eq!(log.rows_for("add_i64"), vec![vec![int(7), int(1)]]);

    // 3. DISTINCT: only changed row reaches UDF.
    let q_dist = LocalQuery::new(
        &[t()],
        &[],
        "SELECT DISTINCT double_i64(n) AS d FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut v_dist = LocalView::create(&q_dist, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(agg_seed.clone())?)
    })
    .unwrap();
    log.clear();
    v_dist
        .apply(&[(
            "t",
            weighted(
                &t(),
                &[(vec![int(40), int(0), int(5), text("x"), Value::Null], 1)],
            ),
        )])
        .unwrap();
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(5)]]);

    // 4. TopK: computed UDF sort key carried through spine -> ZERO reevaluation of stored rows
    //    or window-end row!
    let q_topk = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, n FROM t ORDER BY double_i64(n) DESC LIMIT 3 OFFSET 1",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut v_topk = LocalView::create(&q_topk, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(agg_seed.clone())?)
    })
    .unwrap();
    log.clear();
    // Insert row entering top-3 (n = 100) AND row outside top-3 (n = -10).
    let top_row = vec![int(100), int(0), int(100), text("hi"), Value::Null];
    v_topk
        .apply(&[("t", weighted(&t(), &[(top_row.clone(), 1)]))])
        .unwrap();
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(100)]]);
    log.clear();
    v_topk
        .apply(&[("t", weighted(&t(), &[(top_row, -1)]))])
        .unwrap();
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(100)]]);

    // 5. Window: UDF in PARTITION BY, ORDER BY, and window func arg -> carried through spine so
    //    partition replay NEVER reruns UDFs on the 10 unchanged rows in the same partition!
    let q_win = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, SUM(double_i64(n)) OVER (PARTITION BY bucket(g) ORDER BY add_i64(n, id)) AS w \
         FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let win_seed: Vec<Row> = (1..=30)
        .map(|i| vec![int(i), int(i % 3), int(i), text("w"), Value::Null])
        .collect();
    let mut v_win = LocalView::create(&q_win, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(win_seed.clone())?)
    })
    .unwrap();
    let win_new = vec![int(101), int(0), int(50), text("new"), Value::Null];
    log.clear();
    v_win
        .apply(&[("t", weighted(&t(), &[(win_new.clone(), 1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(0)]]);
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(50)]]);
    assert_eq!(log.rows_for("add_i64"), vec![vec![int(50), int(101)]]);
    // Retract from partition 0: again ZERO calls on the 10 unchanged rows in partition 0!
    log.clear();
    v_win
        .apply(&[("t", weighted(&t(), &[(win_new, -1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(0)]]);
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(50)]]);
    assert_eq!(log.rows_for("add_i64"), vec![vec![int(50), int(101)]]);

    // 6. Recursion: only new inputs of each round (including retractions!).
    let q_rec = LocalQuery::new(
        &[t()],
        &[],
        "WITH RECURSIVE r(x, d) AS ( \
             SELECT n, 0 FROM t WHERE n IS NOT NULL \
             UNION ALL \
             SELECT double_i64(x), d + 1 FROM r WHERE d < 3 \
         ) SELECT x, d FROM r",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let rec_seed = vec![
        vec![int(1), int(0), int(1), text("a"), Value::Null],
        vec![int(2), int(0), int(2), text("b"), Value::Null],
    ];
    let mut v_rec = LocalView::create(&q_rec, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(rec_seed.clone())?)
    })
    .unwrap();
    let rec_new = vec![int(3), int(0), int(5), text("c"), Value::Null];
    log.clear();
    v_rec
        .apply(&[("t", weighted(&t(), &[(rec_new.clone(), 1)]))])
        .unwrap();
    assert_eq!(
        log.rows_for("double_i64"),
        vec![vec![int(5)], vec![int(10)], vec![int(20)]]
    );
    log.clear();
    v_rec
        .apply(&[("t", weighted(&t(), &[(rec_new, -1)]))])
        .unwrap();
    assert_eq!(
        log.rows_for("double_i64"),
        vec![vec![int(5)], vec![int(10)], vec![int(20)]]
    );
}

#[test]
fn n7_differential_local_views_all_operators_parameters_failure_and_cancellation() {
    let (provider, log) = RecordingProvider::new();
    let udfs: Arc<dyn UdfProvider> = provider;

    let queries = [
        (
            "filter_proj",
            "SELECT id, double_i64(n) AS d, tag_str(s) AS ts FROM t WHERE is_pos(n)",
        ),
        (
            "join",
            "SELECT t.id, u.g, add_i64(t.n, u.g) AS s FROM t JOIN u ON bucket(t.n) = bucket(u.g) WHERE add_i64(t.n, u.g) > 2",
        ),
        (
            "left_join",
            "SELECT t.id, u.g, double_i64(t.n) AS d FROM t LEFT JOIN u ON bucket(t.n) = bucket(u.g) AND add_i64(t.n, u.g) > 3",
        ),
        (
            "semi_join",
            "SELECT id, double_i64(n) AS d FROM t WHERE bucket(n) IN (SELECT bucket(g) FROM u)",
        ),
        (
            "agg",
            "SELECT bucket(n) AS b, SUM(double_i64(n)) AS s, COUNT(*) FILTER (WHERE is_pos(n)) AS c, MIN(double_i64(n)) AS mn, COUNT(DISTINCT double_i64(n)) AS cd FROM t GROUP BY bucket(n)",
        ),
        (
            "distinct",
            "SELECT DISTINCT bucket(n) AS b, tag_str(s) AS ts FROM t",
        ),
        (
            "topk",
            "SELECT id, n, s FROM t ORDER BY double_i64(n) DESC, id ASC LIMIT 4 OFFSET 1",
        ),
        (
            "window",
            "SELECT id, SUM(double_i64(n)) OVER (PARTITION BY bucket(g) ORDER BY add_i64(n, id)) AS w, ROW_NUMBER() OVER (PARTITION BY bucket(g) ORDER BY double_i64(n) DESC, id ASC) AS rn FROM t",
        ),
        (
            "recursive_all",
            "WITH RECURSIVE r(x, d) AS (SELECT n, 0 FROM t WHERE n IS NOT NULL AND n > 0 UNION ALL SELECT double_i64(x), d + 1 FROM r WHERE d < 2) SELECT x, d FROM r",
        ),
        (
            "recursive_distinct",
            "WITH RECURSIVE r(x, d) AS (SELECT bucket(n), 0 FROM t WHERE n IS NOT NULL UNION SELECT bucket(add_i64(x, 1)), d + 1 FROM r WHERE d < 2) SELECT x, d FROM r",
        ),
    ];

    for (idx, (label, sql)) in queries.iter().enumerate() {
        let mut tables = Tables2::new(0x7777_0001 + idx as u64 * 97, 25);
        let q = LocalQuery::new(&[t(), u()], &[], sql, Some(Arc::clone(&udfs)))
            .unwrap_or_else(|e| panic!("{label}: {e}"));
        let mut view = tables
            .load_query(&q, &[], LocalLimits::memory(8 * MIB))
            .unwrap_or_else(|e| panic!("{label} create: {e}"));

        // Track multiset from initial snapshot + incremental deltas.
        let mut tracked: BTreeMap<String, i64> = BTreeMap::new();
        for (r, w) in view.rows().to_vec().unwrap() {
            *tracked.entry(format!("{r:?}")).or_default() += w;
        }
        let expected = run_oracle(
            &[(&t(), &tables.t), (&u(), &tables.u)],
            sql,
            Arc::clone(&udfs),
        );
        assert_eq!(sorted(&view.rows()), expected, "{label}: initial");

        for step in 0..12 {
            let mut change = tables.change(6);
            // Include duplicate weight (+2 / -2) on even steps to verify weight-agnostic UDF eval.
            if step % 2 == 0 {
                let dup_row = tables.new_t();
                tables.t.push(dup_row.clone());
                tables.t.push(dup_row.clone());
                change.push(("t", weighted(&t(), &[(dup_row, 2)])));
            }
            let delta = view
                .apply(&change)
                .unwrap_or_else(|e| panic!("{label} step {step}: {e}"));
            for (r, w) in delta.to_vec().unwrap() {
                let e = tracked.entry(format!("{r:?}")).or_default();
                *e += w;
                if *e == 0 {
                    tracked.remove(&format!("{r:?}"));
                }
            }
            let expected = run_oracle(
                &[(&t(), &tables.t), (&u(), &tables.u)],
                sql,
                Arc::clone(&udfs),
            );
            assert_eq!(sorted(&view.rows()), expected, "{label}: step {step} rows");
            let mut from_deltas: Vec<String> =
                tracked.iter().map(|(r, w)| format!("{w} {r}")).collect();
            from_deltas.sort();
            assert_eq!(from_deltas, expected, "{label}: step {step} deltas");
        }
    }

    // Temporal ASOF + Band join with UDF projection/residual.
    let ts_tbl = |name: &str| {
        LocalTable::new(
            name,
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("k", DataType::Int64, false),
                ColumnDef::new("ts", DataType::Timestamp, false),
            ],
        )
    };
    let lt = ts_tbl("lt");
    let rt = ts_tbl("rt");
    let sql_band = "SELECT lt.id, rt.id AS rid, add_i64(lt.k, rt.k) AS s \
                    FROM lt JOIN rt ON bucket(lt.k) = bucket(rt.k) \
                    AND rt.ts BETWEEN lt.ts - INTERVAL '5' SECOND AND lt.ts \
                    WHERE add_i64(lt.k, rt.k) > 0";
    let q_band = LocalQuery::new(
        &[lt.clone(), rt.clone()],
        &[],
        sql_band,
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut l_rows = vec![
        vec![int(1), int(1), Value::Timestamp(10_000_000)],
        vec![int(2), int(2), Value::Timestamp(20_000_000)],
    ];
    let r_rows = vec![
        vec![int(10), int(4), Value::Timestamp(8_000_000)],
        vec![int(11), int(5), Value::Timestamp(18_000_000)],
    ];
    let mut v_band = LocalView::create(&q_band, &[], LocalLimits::memory(4 * MIB), |name, add| {
        if name == "lt" {
            add(lt.batch(l_rows.clone())?)
        } else {
            add(rt.batch(r_rows.clone())?)
        }
    })
    .unwrap();
    assert_eq!(
        sorted(&v_band.rows()),
        run_oracle(
            &[(&lt, &l_rows), (&rt, &r_rows)],
            sql_band,
            Arc::clone(&udfs)
        )
    );

    // ASOF join with UDF join key and UDF projection: only changed keys reach UDF and output matches oracle.
    let sql_asof = "SELECT lt.id, rt.id AS rid, double_i64(lt.k) AS dk \
                    FROM lt ASOF JOIN rt MATCH_CONDITION(lt.ts >= rt.ts) \
                    ON bucket(lt.k) = bucket(rt.k)";
    let q_asof = LocalQuery::new(
        &[lt.clone(), rt.clone()],
        &[],
        sql_asof,
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut v_asof = LocalView::create(&q_asof, &[], LocalLimits::memory(4 * MIB), |name, add| {
        if name == "lt" {
            add(lt.batch(l_rows.clone())?)
        } else {
            add(rt.batch(r_rows.clone())?)
        }
    })
    .unwrap();
    assert_eq!(
        sorted(&v_asof.rows()),
        run_oracle(
            &[(&lt, &l_rows), (&rt, &r_rows)],
            sql_asof,
            Arc::clone(&udfs)
        )
    );
    let new_l_asof = vec![int(4), int(10), Value::Timestamp(15_000_000)];
    l_rows.push(new_l_asof.clone());
    log.clear();
    v_asof
        .apply(&[("lt", weighted(&lt, &[(new_l_asof, 1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(10)]]);
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(10)]]);
    assert_eq!(
        sorted(&v_asof.rows()),
        run_oracle(
            &[(&lt, &l_rows), (&rt, &r_rows)],
            sql_asof,
            Arc::clone(&udfs)
        )
    );
    let new_l = vec![int(3), int(7), Value::Timestamp(11_000_000)];
    l_rows.push(new_l.clone());
    log.clear();
    v_band
        .apply(&[("lt", weighted(&lt, &[(new_l, 1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(7)]]);
    assert_eq!(
        sorted(&v_band.rows()),
        run_oracle(
            &[(&lt, &l_rows), (&rt, &r_rows)],
            sql_band,
            Arc::clone(&udfs)
        )
    );

    // ASOF join with UDF join key and UDF projection: only changed keys reach UDF and output matches oracle.
    let sql_asof = "SELECT lt.id, rt.id AS rid, double_i64(lt.k) AS dk \
                    FROM lt ASOF JOIN rt MATCH_CONDITION(lt.ts >= rt.ts) \
                    ON bucket(lt.k) = bucket(rt.k)";
    let q_asof = LocalQuery::new(
        &[lt.clone(), rt.clone()],
        &[],
        sql_asof,
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut v_asof = LocalView::create(&q_asof, &[], LocalLimits::memory(4 * MIB), |name, add| {
        if name == "lt" {
            add(lt.batch(l_rows.clone())?)
        } else {
            add(rt.batch(r_rows.clone())?)
        }
    })
    .unwrap();
    assert_eq!(
        sorted(&v_asof.rows()),
        run_oracle(
            &[(&lt, &l_rows), (&rt, &r_rows)],
            sql_asof,
            Arc::clone(&udfs)
        )
    );
    let new_l_asof = vec![int(4), int(10), Value::Timestamp(15_000_000)];
    l_rows.push(new_l_asof.clone());
    log.clear();
    v_asof
        .apply(&[("lt", weighted(&lt, &[(new_l_asof, 1)]))])
        .unwrap();
    assert_eq!(log.rows_for("bucket"), vec![vec![int(10)]]);
    assert_eq!(log.rows_for("double_i64"), vec![vec![int(10)]]);
    assert_eq!(
        sorted(&v_asof.rows()),
        run_oracle(
            &[(&lt, &l_rows), (&rt, &r_rows)],
            sql_asof,
            Arc::clone(&udfs)
        )
    );

    // Parameterized view retaining resolved UDF across multiple LocalView::create & apply calls.
    let q_param = LocalQuery::new(
        &[t()],
        &[DataType::Int64],
        "SELECT id, add_i64(n, $1) AS shifted FROM t WHERE add_i64(n, $1) > 0",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let base_rows = vec![
        vec![int(1), int(0), int(5), text("a"), Value::Null],
        vec![int(2), int(0), int(-3), text("b"), Value::Null],
    ];
    let mut vp1 = LocalView::create(
        &q_param,
        &[int(10)],
        LocalLimits::memory(4 * MIB),
        |_, add| add(t().batch(base_rows.clone())?),
    )
    .unwrap();
    let vp2 = LocalView::create(
        &q_param,
        &[int(1)],
        LocalLimits::memory(4 * MIB),
        |_, add| add(t().batch(base_rows.clone())?),
    )
    .unwrap();
    assert_eq!(
        sorted(&vp1.rows()),
        vec!["1 [Int64(1), Int64(15)]", "1 [Int64(2), Int64(7)]"]
    );
    assert_eq!(sorted(&vp2.rows()), vec!["1 [Int64(1), Int64(6)]"]);
    vp1.apply(&[(
        "t",
        weighted(
            &t(),
            &[(vec![int(3), int(0), int(-20), text("c"), Value::Null], 1)],
        ),
    )])
    .unwrap();
    assert_eq!(
        sorted(&vp1.rows()),
        vec!["1 [Int64(1), Int64(15)]", "1 [Int64(2), Int64(7)]"]
    );

    // Provider failure leaves prior LocalView state intact, and subsequent valid deltas succeed!
    let q_fail = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, fail_on(n, 42) AS ok FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut v_fail = LocalView::create(&q_fail, &[], LocalLimits::memory(4 * MIB), |_, add| {
        add(t().batch(vec![vec![int(1), int(0), int(10), text("ok"), Value::Null]])?)
    })
    .unwrap();
    let before = sorted(&v_fail.rows());
    let err = v_fail
        .apply(&[(
            "t",
            weighted(
                &t(),
                &[(vec![int(2), int(0), int(42), text("bad"), Value::Null], 1)],
            ),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        Error::UdfFailed {
            ref function,
            reason: UdfFailure::Row(0)
        } if function == "fail_on"
    ));
    assert_eq!(sorted(&v_fail.rows()), before);
    v_fail
        .apply(&[(
            "t",
            weighted(
                &t(),
                &[(vec![int(3), int(0), int(20), text("ok2"), Value::Null], 1)],
            ),
        )])
        .unwrap();
    assert_eq!(
        sorted(&v_fail.rows()),
        vec!["1 [Int64(1), Int64(10)]", "1 [Int64(3), Int64(20)]"]
    );

    // Cancellation during UDF call leaves prior LocalView state intact!
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let mut v_cancel = LocalView::create(
        &q_fail,
        &[],
        LocalLimits::memory(4 * MIB).with_cancel(Arc::clone(&cancel_flag)),
        |_, add| add(t().batch(vec![vec![int(1), int(0), int(10), text("ok"), Value::Null]])?),
    )
    .unwrap();
    let before_cancel = sorted(&v_cancel.rows());
    *log.cancel_on_call.lock().unwrap() = Some(Arc::clone(&cancel_flag));
    let cancel_err = v_cancel
        .apply(&[(
            "t",
            weighted(
                &t(),
                &[(vec![int(2), int(0), int(11), text("c"), Value::Null], 1)],
            ),
        )])
        .unwrap_err();
    *log.cancel_on_call.lock().unwrap() = None;
    assert!(matches!(cancel_err, Error::Cancelled), "{cancel_err:?}");
    assert_eq!(sorted(&v_cancel.rows()), before_cancel);

    // Narrow memory budget: refuses oversized batch without corrupting existing view state.
    let q_tight = LocalQuery::new(
        &[t()],
        &[],
        "SELECT id, double_i64(n) AS d, tag_str(s) AS ts FROM t",
        Some(Arc::clone(&udfs)),
    )
    .unwrap();
    let mut v_tight = LocalView::create(&q_tight, &[], LocalLimits::memory(MIB), |_, add| {
        add(t().batch(vec![vec![
            int(1),
            int(0),
            int(5),
            text("small"),
            Value::Null,
        ]])?)
    })
    .unwrap();
    let before_tight = sorted(&v_tight.rows());
    let huge = "x".repeat(2 * MIB);
    let oom = v_tight.apply(&[(
        "t",
        weighted(
            &t(),
            &[(vec![int(2), int(0), int(6), text(huge), Value::Null], 1)],
        ),
    )]);
    assert!(
        matches!(oom, Err(Error::MemoryLimitExceeded { .. })),
        "{oom:?}"
    );
    assert_eq!(sorted(&v_tight.rows()), before_tight);
}
