//! One random transaction stream, answered five ways after every commit: SQL with ample
//! memory, SQL that must spill, a synchronous view, an asynchronous view behind a barrier, and
//! plain Rust over tables rebuilt from the signed change log alone.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fdb::cdc::{CdcEntry, CdcSlotReader};
use fdb::{Database, DbConfig, Error, SqlResult, SqlSession, TableId, Value};

/// Rendered row -> multiplicity.
type Bag = BTreeMap<String, i64>;
/// `(k, v, s)` and `(k, w)` -> multiplicity, rebuilt from CDC deltas only.
type RowsA = BTreeMap<(Option<i64>, i64, Option<String>), i64>;
type RowsB = BTreeMap<(i64, i64), i64>;

struct Rng(u64);

impl Rng {
    /// xorshift64*
    fn below(&mut self, n: u64) -> i64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        ((self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n) as i64
    }
}

const QUERIES: [&str; 8] = [
    "SELECT k, v * 2 AS d, CASE WHEN v % 3 = 0 THEN s ELSE 'x' END AS t FROM a WHERE v % 5 <> 1",
    "SELECT k, COUNT(*) AS n, COUNT(s) AS ns, SUM(v) AS t, MIN(v) AS lo, MAX(v) AS hi FROM a GROUP BY k",
    "SELECT s, COUNT(*) AS n, SUM(v) AS t FROM a GROUP BY s",
    "SELECT a.k, a.v, b.w FROM a JOIN b ON a.k = b.k",
    "SELECT a.v, b.w FROM a LEFT JOIN b ON a.k = b.k AND b.w % 2 = 0",
    "SELECT DISTINCT k, s FROM a",
    "SELECT k FROM a EXCEPT SELECT k FROM b",
    "SELECT k, v AS x FROM a UNION ALL SELECT k, w AS x FROM b",
];

fn int(v: i64) -> Value {
    Value::Int64(v)
}

fn opt(v: Option<i64>) -> Value {
    v.map_or(Value::Null, int)
}

fn text(v: &Option<String>) -> Value {
    v.as_ref()
        .map_or(Value::Null, |s| Value::VarChar(s.clone()))
}

/// What `QUERIES[query]` must return, computed without any engine code.
fn expected(query: usize, a: &RowsA, b: &RowsB) -> Bag {
    let mut out = Bag::new();
    let mut add = |row: Vec<Value>, n: i64| *out.entry(format!("{row:?}")).or_default() += n;
    match query {
        0 => {
            for ((k, v, s), n) in a.iter().filter(|((_, v, _), _)| v % 5 != 1) {
                let t = if v % 3 == 0 {
                    text(s)
                } else {
                    Value::VarChar("x".into())
                };
                add(vec![opt(*k), int(v * 2), t], *n);
            }
        }
        1 => {
            let mut groups: BTreeMap<Option<i64>, (i64, i64, i64, i64, i64)> = BTreeMap::new();
            for ((k, v, s), n) in a {
                let g = groups.entry(*k).or_insert((0, 0, 0, i64::MAX, i64::MIN));
                *g = (
                    g.0 + n,
                    g.1 + if s.is_some() { *n } else { 0 },
                    g.2 + v * n,
                    g.3.min(*v),
                    g.4.max(*v),
                );
            }
            for (k, (n, ns, t, lo, hi)) in groups {
                add(vec![opt(k), int(n), int(ns), int(t), int(lo), int(hi)], 1);
            }
        }
        2 => {
            let mut groups: BTreeMap<Option<String>, (i64, i64)> = BTreeMap::new();
            for ((_, v, s), n) in a {
                let g = groups.entry(s.clone()).or_default();
                *g = (g.0 + n, g.1 + v * n);
            }
            for (s, (n, t)) in groups {
                add(vec![text(&s), int(n), int(t)], 1);
            }
        }
        3 | 4 => {
            for ((k, v, _), n) in a {
                let mut matched = false;
                for ((bk, w), m) in b {
                    if *k == Some(*bk) && (query == 3 || w % 2 == 0) {
                        matched = true;
                        let mut row = vec![int(*v), int(*w)];
                        if query == 3 {
                            row.insert(0, opt(*k));
                        }
                        add(row, n * m);
                    }
                }
                if query == 4 && !matched {
                    add(vec![int(*v), Value::Null], *n);
                }
            }
        }
        5 => {
            let rows: BTreeSet<_> = a.keys().map(|(k, _, s)| (*k, s.clone())).collect();
            for (k, s) in rows {
                add(vec![opt(k), text(&s)], 1);
            }
        }
        6 => {
            let keys: BTreeSet<_> = a.keys().map(|(k, _, _)| *k).collect();
            for k in keys {
                if !b.keys().any(|(bk, _)| k == Some(*bk)) {
                    add(vec![opt(k)], 1);
                }
            }
        }
        _ => {
            for ((k, v, _), n) in a {
                add(vec![opt(*k), int(*v)], *n);
            }
            for ((k, w), n) in b {
                add(vec![int(*k), int(*w)], *n);
            }
        }
    }
    out
}

fn bag(session: &mut SqlSession, sql: &str) -> Bag {
    let SqlResult::Query { rows, .. } = session
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    else {
        panic!("{sql} returned no rows result")
    };
    let mut out = Bag::new();
    for row in rows {
        *out.entry(format!("{row:?}")).or_default() += 1;
    }
    out
}

/// Apply every frame the log holds to the two tables and count those with a delta. Weights
/// may only cancel to zero.
fn replay(
    reader: &mut CdcSlotReader,
    ids: (TableId, TableId),
    a: &mut RowsA,
    b: &mut RowsB,
) -> usize {
    let mut frames = 0;
    while let Some(event) = reader.next_event().unwrap() {
        let fdb::CdcReadEvent::Batch(batch) = event else {
            continue;
        };
        frames += usize::from(
            batch
                .entries
                .iter()
                .any(|e| matches!(e, CdcEntry::ZSetDelta { .. })),
        );
        for entry in batch.entries {
            let CdcEntry::ZSetDelta {
                table_id, delta, ..
            } = entry
            else {
                continue;
            };
            let mut rows = Vec::new();
            delta.append_rows(&mut rows).unwrap();
            let weights = delta.weights_slice().expect("a CDC delta carries weights");
            for (row, weight) in rows.into_iter().zip(weights) {
                let key = match &row[0] {
                    Value::Int64(k) => Some(*k),
                    _ => None,
                };
                let Value::Int64(value) = row[1] else {
                    panic!("{row:?}")
                };
                if table_id == ids.0 {
                    let s = match &row[2] {
                        Value::VarChar(s) => Some(s.clone()),
                        _ => None,
                    };
                    *a.entry((key, value, s)).or_default() += weight;
                } else {
                    *b.entry((key.unwrap(), value)).or_default() += weight;
                }
            }
        }
        a.retain(|_, n| *n != 0);
        b.retain(|_, n| *n != 0);
        assert!(a.values().chain(b.values()).all(|n| *n > 0));
    }
    frames
}

fn open(label: &str, memory: usize) -> (PathBuf, Arc<Database>, SqlSession) {
    let dir = std::env::temp_dir().join(format!("fdb_diff_{label}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut config = DbConfig {
        sync_on_commit: false,
        ..DbConfig::default()
    };
    config.exec.memory_limit_bytes = memory;
    config.exec.worker_threads = 2;
    let db = Arc::new(Database::open(&dir, config).unwrap());
    db.update_cdc_config(|cdc| cdc.capture = fdb::CdcCaptureMode::AllTables)
        .unwrap();
    let mut session = SqlSession::new(Arc::clone(&db));
    for sql in [
        "CREATE TABLE a (k BIGINT, v BIGINT NOT NULL, s VARCHAR)",
        "CREATE TABLE b (k BIGINT NOT NULL, w BIGINT NOT NULL)",
    ] {
        session.execute(sql).unwrap();
    }
    (dir, db, session)
}

fn insert_a(rng: &mut Rng, rows: usize) -> String {
    let rows = (0..rows)
        .map(|_| {
            let k = match rng.below(12) {
                0 => "NULL".to_string(),
                _ => rng.below(400).to_string(),
            };
            let s = match rng.below(8) {
                0 => "NULL".to_string(),
                _ => format!("'{:05}{}'", rng.below(700), "s".repeat(90)),
            };
            format!("({k}, {}, {s})", rng.below(1_000))
        })
        .collect::<Vec<_>>();
    format!("INSERT INTO a VALUES {}", rows.join(", "))
}

fn insert_b(rng: &mut Rng, rows: usize) -> String {
    let rows = (0..rows)
        .map(|_| format!("({}, {})", rng.below(500), rng.below(50)))
        .collect::<Vec<_>>();
    format!("INSERT INTO b VALUES {}", rows.join(", "))
}

fn run(seed: u64) {
    const TRANSACTIONS: usize = 25;
    let mut rng = Rng(seed);
    let (ample_dir, ample, mut ample_sql) = open(&format!("{seed}_ample"), 1 << 30);
    let (tight_dir, tight, mut tight_sql) = open(&format!("{seed}_tight"), 512 * 1024);
    let ids = (ample.table_id("a").unwrap(), ample.table_id("b").unwrap());
    ample
        .create_cdc_slot("model", 1, fdb::CdcSubscription::AllTables)
        .unwrap();
    let mut reader = ample.open_cdc_slot("model").unwrap();
    let (mut a, mut b) = (RowsA::new(), RowsB::new());
    for _ in 0..8 {
        for sql in [insert_a(&mut rng, 250), insert_b(&mut rng, 40)] {
            ample_sql.execute(&sql).unwrap();
            tight_sql.execute(&sql).unwrap();
        }
    }
    for (i, sql) in QUERIES.iter().enumerate() {
        for mode in ["SYNC", "ASYNC"] {
            ample_sql
                .execute(&format!(
                    "CREATE MATERIALIZED VIEW {}_{i} REFRESH {mode} AS {sql}",
                    mode.to_lowercase()
                ))
                .unwrap();
        }
    }
    let mut spilled = 0;
    let mut rollbacks = 0;
    for step in 0..TRANSACTIONS {
        let mut statements = vec!["BEGIN".to_string()];
        for _ in 0..1 + rng.below(4) {
            let n = 1 + rng.below(20) as usize;
            let x = rng.below(1_000);
            statements.push(match rng.below(7) {
                0 | 1 => insert_a(&mut rng, n),
                2 => insert_b(&mut rng, n),
                3 => format!("DELETE FROM a WHERE v BETWEEN {x} AND {}", x + 15),
                4 => format!("DELETE FROM b WHERE k % 97 = {}", x % 97),
                5 => format!("UPDATE a SET v = v + 1, s = NULL WHERE k = {}", x % 400),
                _ => format!("UPDATE b SET w = w + 1 WHERE k % 50 = {}", x % 50),
            });
        }
        let rollback = rng.below(5) == 0;
        rollbacks += usize::from(rollback);
        statements.push(if rollback { "ROLLBACK" } else { "COMMIT" }.into());
        for sql in &statements {
            ample_sql.execute(sql).unwrap();
            tight_sql.execute(sql).unwrap();
        }
        let frames = replay(&mut reader, ids, &mut a, &mut b);
        assert!(
            frames
                <= if step == 0 {
                    17
                } else {
                    usize::from(!rollback)
                }
        );
        let target = ample.latest_commit_ts();
        for (i, sql) in QUERIES.iter().enumerate() {
            let context = format!("seed={seed} step={step} {sql}\n{statements:?}");
            let want = expected(i, &a, &b);
            assert_eq!(bag(&mut ample_sql, sql), want, "ample: {context}");
            assert_eq!(bag(&mut tight_sql, sql), want, "tight: {context}");
            spilled += tight_sql.last_exec_stats().bytes_spilled;
            let sync = bag(&mut ample_sql, &format!("SELECT * FROM sync_{i}"));
            assert_eq!(sync, want, "sync: {context}");
            assert!(
                ample
                    .wait_for_view_commit_ts(
                        &format!("async_{i}"),
                        target,
                        Some(Duration::from_secs(30))
                    )
                    .unwrap(),
                "async barrier: {context}"
            );
            let lagged = bag(&mut ample_sql, &format!("SELECT * FROM async_{i}"));
            assert_eq!(lagged, want, "async: {context}");
        }
        // Both budgets must also fail alike.
        for sql in [
            "SELECT v / (v - v) FROM a",
            "SELECT v * 9223372036854775807 FROM a WHERE v > 2",
        ] {
            let ample = ample_sql.execute(sql).unwrap_err();
            let tight = tight_sql.execute(sql).unwrap_err();
            assert!(!matches!(tight, Error::MemoryLimitExceeded { .. }), "{sql}");
            assert_eq!(
                std::mem::discriminant(&ample),
                std::mem::discriminant(&tight),
                "{sql}: {ample} / {tight}"
            );
        }
    }
    eprintln!("seed={seed} spilled={spilled} rollbacks={rollbacks}");
    assert!(spilled > 0, "the tight budget never spilled");
    drop((reader, ample_sql, tight_sql, ample, tight));
    for dir in [ample_dir, tight_dir] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn every_evaluation_agrees_after_each_transaction_seed_1() {
    run(0x1234_5678_9ABC_DEF1);
}

#[test]
fn every_evaluation_agrees_after_each_transaction_seed_2() {
    run(0x0F1E_2D3C_4B5A_6978);
}

#[test]
fn every_evaluation_agrees_after_each_transaction_seed_3() {
    run(0xA5A5_0000_5A5A_0003);
}
