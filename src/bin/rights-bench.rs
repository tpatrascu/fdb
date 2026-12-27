//! `rights-bench`: what users and rights cost. Runs the same calls as the host, as the host through
//! a view with a condition, as a user, and as a user whose right has that condition. Also measures
//! commits with a materialized view, a subscription, and a database with 100 users.
//!
//! Name any of `calls`, `views`, `events` and `many` as arguments to run only those parts. All parts
//! take about half a minute. Uses up to about 100 MiB in a directory of its own under `$TMPDIR`, which has
//! to be on a local disk.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::Int64Array;
use fdb::exec::batch::rows_to_record_batch;
use fdb::{
    Database, DatabaseSource, DbConfig, ExecBatch, IngestDelta, IngestRowsDelta, IngestTarget,
    PreparedStatement, ReplicationScope, ReplicationSource, Result, SourceEvent, SqlResult,
    SqlSession, Value,
};

mod bench_tmp;

/// What the largest part needs, about 100 MiB of files.
const DISK: u64 = 128 << 20;
const RAM: u64 = 512 << 20;
/// Rows of table `t`. Those with an odd `id` are in space 1.
const ROWS: i64 = 100_000;
/// Has no common factor with the number of rows, so multiples of it visit every row once.
const STRIDE: i64 = 61_803;
/// Every case runs once per round. The first rounds are not measured.
const ROUNDS: usize = 31;
const WARM_UP: usize = 3;

fn main() -> Result<()> {
    let dir =
        bench_tmp::local_tmp(DISK, RAM).join(format!("fdb_rights_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let result = run(&dir);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

fn run(dir: &Path) -> Result<()> {
    let parts: Vec<_> = std::env::args().skip(1).collect();
    let known = ["calls", "views", "events", "many"];
    if parts.iter().any(|part| !known.contains(&part.as_str())) {
        eprintln!("usage: rights-bench [calls] [views] [events] [many]");
        std::process::exit(2);
    }
    let wanted = |part: &str| parts.is_empty() || parts.iter().any(|p| p == part);
    if wanted("calls") {
        calls(&dir.join("calls"))?;
    }
    if wanted("views") {
        views(&dir.join("views"))?;
    }
    if wanted("events") {
        events(&dir.join("events"))?;
    }
    if wanted("many") {
        many(&dir.join("many"))?;
    }
    Ok(())
}

/// Commits are not synced, because the disk would hide everything else.
fn open(dir: &Path) -> Result<Arc<Database>> {
    let config = DbConfig {
        sync_on_commit: false,
        buffer_pool_pages: 4096,
        ..DbConfig::default()
    };
    Database::open(dir, config).map(Arc::new)
}

fn us(time: Duration) -> f64 {
    time.as_secs_f64() * 1e6
}

fn median(times: &mut [Duration]) -> Duration {
    times.sort_unstable();
    times[times.len() / 2]
}

/// Who makes a call.
#[derive(Clone, Copy, PartialEq)]
enum Who {
    Host,
    /// The host through the view `mine`, which has the condition of `Limited`.
    HostView,
    /// A user with all rights to the table.
    User,
    /// A user with the same rights to space 1.
    Limited,
}

impl Who {
    const ALL: [Self; 4] = [Self::Host, Self::HostView, Self::User, Self::Limited];

    fn relation(self) -> &'static str {
        match self {
            Self::HostView => "mine",
            _ => "t",
        }
    }

    fn session(self, db: &Arc<Database>) -> Result<SqlSession> {
        let mut session = SqlSession::new(Arc::clone(db));
        match self {
            Self::Host | Self::HostView => {}
            Self::User => session.set_user(Some("everything"))?,
            Self::Limited => session.set_user(Some("limited"))?,
        }
        Ok(session)
    }
}

fn row(id: i64, n: i64) -> Vec<Value> {
    vec![
        Value::Int64(id),
        Value::Int64(id % 2),
        Value::VarChar(format!("name of row {id}")),
        Value::Int64(n),
    ]
}

/// Table `t` with version 0 of every row, a small table to join, the view `mine` and the users.
fn load(dir: &Path) -> Result<Arc<Database>> {
    let db = open(dir)?;
    let mut host = SqlSession::new(Arc::clone(&db));
    host.execute_batch(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, name VARCHAR NOT NULL,
                         n BIGINT NOT NULL);
         CREATE TABLE picked (id BIGINT PRIMARY KEY, t_id BIGINT NOT NULL);
         CREATE VIEW mine AS SELECT id, space, name, n FROM t WHERE space = 1;",
    )?;
    let (t, picked) = (db.table_id("t")?, db.table_id("picked")?);
    for from in (0..ROWS).step_by(20_000) {
        let mut txn = db.begin_txn();
        for id in from..ROWS.min(from + 20_000) {
            txn.insert(t, row(id, 0))?;
        }
        txn.commit()?;
    }
    let mut txn = db.begin_txn();
    for id in 0..100 {
        txn.insert(picked, vec![Value::Int64(id), Value::Int64(key(id))])?;
    }
    txn.commit()?;
    db.change_rights(&[
        "CREATE USER everything",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON t TO everything",
        "GRANT SELECT ON picked TO everything",
        "CREATE USER limited",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON t TO limited WHERE space = 1",
        "GRANT SELECT ON picked TO limited",
        "GRANT CREATE VIEW ON DATABASE TO limited",
    ])?;
    // So that no case pays for writing these rows.
    db.checkpoint()?;
    Ok(db)
}

fn rows(result: SqlResult) -> Vec<Vec<Value>> {
    match result {
        SqlResult::Query { rows, .. } => rows,
        other => panic!("{other:?}"),
    }
}

/// The `i`-th ID of space 1, in a random order.
fn key(i: i64) -> i64 {
    (i * STRIDE % (ROWS / 2)) * 2 + 1
}

fn delta(target: &IngestTarget, id: i64, n: i64) -> Result<[IngestDelta; 1]> {
    let batch = rows_to_record_batch(target.schema(), &[row(id, n), row(id, n + 1)])?;
    Ok([IngestDelta {
        target: target.clone(),
        rows: ExecBatch::with_weights(batch, Int64Array::from(vec![-1, 1]))?,
    }])
}

#[derive(Clone, Copy)]
enum Call {
    /// Prepared once.
    Prepared(&'static str),
    /// Parsed, bound and planned each time.
    Text(&'static str),
    GetByKey,
    Zset,
    ZsetWithBuild,
    ZsetRows,
}

/// Runs one [`Call`] again and again.
struct Caller {
    db: Arc<Database>,
    who: Who,
    session: SqlSession,
    call: Call,
    prepared: Option<PreparedStatement>,
    target: IngestTarget,
}

impl Caller {
    fn new(db: &Arc<Database>, who: Who, call: Call) -> Result<Self> {
        let session = who.session(db)?;
        let prepared = match call {
            Call::Prepared(sql) => Some(session.prepare(&sql.replace("$t", who.relation()))?),
            _ => None,
        };
        let target = match who {
            Who::Host | Who::HostView => db.ingest_target(who.relation())?,
            Who::User | Who::Limited => session.ingest_target(who.relation())?,
        };
        Ok(Self {
            db: Arc::clone(db),
            who,
            session,
            call,
            prepared,
            target,
        })
    }

    /// Call it for the rows `keys` of [`key`], whose versions are given. Returns the time per call.
    fn run(&mut self, keys: std::ops::Range<i64>, versions: &mut [i64]) -> Result<Duration> {
        let count = (keys.end - keys.start) as u32;
        let ids: Vec<_> = keys.map(key).collect();
        if let Call::GetByKey = self.call {
            if self.who == Who::HostView {
                return Ok(Duration::ZERO);
            }
            let start = Instant::now();
            for &id in &ids {
                let row = self.session.get_by_key("t", &[Value::Int64(id)])?;
                assert!(row.is_some());
            }
            return Ok(start.elapsed() / count);
        }
        if let Call::Zset = self.call {
            let mut deltas = Vec::new();
            for &id in &ids {
                let n = &mut versions[id as usize];
                deltas.push(delta(&self.target, id, *n)?);
                *n += 1;
            }
            let start = Instant::now();
            for delta in &deltas {
                let counts = match self.who {
                    Who::Host | Who::HostView => {
                        let mut txn = self.db.begin_owned_txn();
                        let counts = txn.apply_zset(delta)?;
                        txn.commit()?;
                        counts
                    }
                    Who::User | Who::Limited => self.session.apply_zset(delta)?,
                };
                assert_eq!(counts.updated, 1);
            }
            return Ok(start.elapsed() / count);
        }
        if let Call::ZsetWithBuild = self.call {
            let mut inputs = Vec::with_capacity(ids.len());
            for &id in &ids {
                let n = &mut versions[id as usize];
                inputs.push([row(id, *n), row(id, *n + 1)]);
                *n += 1;
            }
            let start = Instant::now();
            for rows in &inputs {
                let batch = rows_to_record_batch(self.target.schema(), rows)?;
                let built = [IngestDelta {
                    target: self.target.clone(),
                    rows: ExecBatch::with_weights(batch, Int64Array::from(vec![-1, 1]))?,
                }];
                let counts = match self.who {
                    Who::Host | Who::HostView => {
                        let mut txn = self.db.begin_owned_txn();
                        let counts = txn.apply_zset(&built)?;
                        txn.commit()?;
                        counts
                    }
                    Who::User | Who::Limited => self.session.apply_zset(&built)?,
                };
                assert_eq!(counts.updated, 1);
            }
            return Ok(start.elapsed() / count);
        }
        if let Call::ZsetRows = self.call {
            let mut inputs = Vec::with_capacity(ids.len());
            for &id in &ids {
                let n = &mut versions[id as usize];
                inputs.push([(row(id, *n), -1), (row(id, *n + 1), 1)]);
                *n += 1;
            }
            let start = Instant::now();
            for rows in &inputs {
                let slice = [IngestRowsDelta {
                    target: &self.target,
                    rows,
                }];
                let counts = match self.who {
                    Who::Host | Who::HostView => {
                        let mut txn = self.db.begin_owned_txn();
                        let counts = txn.apply_zset_rows(&slice)?;
                        txn.commit()?;
                        counts
                    }
                    Who::User | Who::Limited => self.session.apply_zset_rows(&slice)?,
                };
                assert_eq!(counts.updated, 1);
            }
            return Ok(start.elapsed() / count);
        }
        let sql = match self.call {
            Call::Prepared(sql) | Call::Text(sql) => sql.replace("$t", self.who.relation()),
            Call::GetByKey | Call::Zset | Call::ZsetWithBuild | Call::ZsetRows => {
                unreachable!("handled above")
            }
        };
        let with_key = sql.contains("$1");
        let start = Instant::now();
        for &id in &ids {
            let result = match &self.prepared {
                Some(prepared) => {
                    let params = [Value::Int64(id)];
                    (self.session).execute_prepared(prepared, &params[..usize::from(with_key)])?
                }
                None => self.session.execute_params(&sql, &[Value::Int64(id)])?,
            };
            let found = match result {
                SqlResult::Query { rows, .. } => rows.len() as u64,
                SqlResult::Mutation { rows_affected } => rows_affected,
                SqlResult::CommandOk { .. } => 0,
            };
            assert_eq!(found, 1);
        }
        let time = start.elapsed() / count;
        if sql.starts_with("UPDATE") {
            for id in ids {
                versions[id as usize] += 1;
            }
        }
        Ok(time)
    }
}

/// The same calls by everybody. Rounds alternate, so that drift of the machine hits all alike.
fn calls(dir: &Path) -> Result<()> {
    let one = "SELECT id, name, n FROM $t WHERE id = $1";
    let calls = [
        (
            "`SELECT` by primary key, prepared",
            Call::Prepared(one),
            500,
        ),
        ("`get_by_key` by primary key", Call::GetByKey, 500),
        ("The same as text", Call::Text(one), 200),
        (
            "Join of 100 rows by primary key, prepared",
            Call::Prepared("SELECT SUM(n) FROM picked p JOIN $t AS t ON t.id = p.t_id"),
            20,
        ),
        (
            "`SUM` over 50,000 rows, prepared",
            Call::Prepared("SELECT SUM(n) FROM $t WHERE space = 1"),
            1,
        ),
        (
            "`UPDATE` by primary key, prepared",
            Call::Prepared("UPDATE $t SET n = n + 1 WHERE id = $1"),
            200,
        ),
        (
            "Z-set that updates one row (prebuilt Arrow)",
            Call::Zset,
            200,
        ),
        (
            "Z-set that updates one row (Arrow build + apply)",
            Call::ZsetWithBuild,
            200,
        ),
        (
            "Z-set rows that updates one row (`apply_zset_rows`)",
            Call::ZsetRows,
            200,
        ),
    ];
    let db = load(dir)?;
    println!(
        "\n## Calls on {ROWS} rows including the commit, median µs of {ROUNDS} rounds\n\n\
         | call | host | host, view with the condition | user | user with a condition |"
    );
    println!("|{}", " --- |".repeat(1 + Who::ALL.len()));
    let mut versions = vec![0; ROWS as usize];
    let mut next = 0;
    for (name, call, count) in calls {
        let mut callers = Vec::new();
        for who in Who::ALL {
            callers.push(Caller::new(&db, who, call)?);
        }
        print!("| {name}");
        for (i, time) in rounds(&mut callers, |caller| {
            let from = next;
            next = (next + count) % (ROWS / 2 - count);
            caller.run(from..from + count, &mut versions)
        })?
        .into_iter()
        .enumerate()
        {
            if matches!(call, Call::GetByKey) && Who::ALL[i] == Who::HostView {
                print!(" | -");
            } else {
                print!(" | {:.1}", us(time));
            }
        }
        println!(" |");
    }
    Ok(())
}

/// The median time of each case.
fn rounds<T>(
    cases: &mut [T],
    mut run: impl FnMut(&mut T) -> Result<Duration>,
) -> Result<Vec<Duration>> {
    let mut times = vec![Vec::new(); cases.len()];
    for round in 0..WARM_UP + ROUNDS {
        for i in 0..cases.len() {
            let case = (i + round) % cases.len();
            let time = run(&mut cases[case])?;
            if round >= WARM_UP {
                times[case].push(time);
            }
        }
    }
    Ok(times.iter_mut().map(|times| median(times)).collect())
}

/// A Z-set of one row while a synchronous materialized view follows the table.
fn views(dir: &Path) -> Result<()> {
    println!(
        "\n## A Z-set that updates one row, with a view that shows it, median µs of {ROUNDS} \
         rounds\n\n\
         | view | host | host, view with the condition | user | user with a condition |"
    );
    println!("|{}", " --- |".repeat(1 + Who::ALL.len()));
    let cases = [
        ("None", None),
        (
            "Of the host, `WHERE space = 1`",
            Some((Who::Host, "", "WHERE space = 1")),
        ),
        (
            "Of a user whose right has the condition",
            Some((Who::Limited, "", "")),
        ),
        (
            "Of the host, in memory, `WHERE space = 1`",
            Some((Who::Host, "IN MEMORY", "WHERE space = 1")),
        ),
        (
            "Of a user whose right has the condition, in memory",
            Some((Who::Limited, "IN MEMORY", "")),
        ),
    ];
    for (name, view) in cases {
        let db = load(dir)?;
        if let Some((creator, storage, filter)) = view {
            creator.session(&db)?.execute(&format!(
                "CREATE MATERIALIZED VIEW w {storage} AS SELECT id, name, n FROM t {filter}"
            ))?;
        }
        let mut callers = Vec::new();
        for who in Who::ALL {
            callers.push(Caller::new(&db, who, Call::Zset)?);
        }
        let mut versions = vec![0; ROWS as usize];
        let mut next = 0;
        print!("| {name}");
        for time in rounds(&mut callers, |caller| {
            next = (next + 200) % (ROWS / 2 - 200);
            caller.run(next..next + 200, &mut versions)
        })? {
            print!(" | {:.1}", us(time));
        }
        println!(" |");
        if view.is_some() {
            let mut host = SqlSession::new(Arc::clone(&db));
            let sum = rows(host.execute("SELECT SUM(n) FROM w")?);
            assert_eq!(sum, [[Value::Int64(versions.iter().sum())]]);
        }
        drop((callers, db));
        std::fs::remove_dir_all(dir)?;
    }
    Ok(())
}

/// Reading the changes of `t` that were committed before.
fn events(dir: &Path) -> Result<()> {
    const COMMITS: i64 = 5_000;
    println!(
        "\n## Reading {COMMITS} commits of one row from a slot, median µs per commit of {ROUNDS} \
         rounds\n\n| source | µs |\n| --- | --- |"
    );
    let db = load(dir)?;
    let scope = |predicate: Option<&str>| {
        ReplicationScope::Tables(vec![("t".into(), predicate.map(Into::into))])
    };
    let mut sources = [
        ("Host", None, None),
        ("Host, `space = 1`", None, Some("space = 1")),
        ("User", Some("everything"), None),
        ("User with a condition", Some("limited"), None),
    ]
    .map(|(name, user, predicate)| -> Result<_> {
        let mut source = match user {
            None => DatabaseSource::new(Arc::clone(&db)),
            Some(user) => DatabaseSource::with_user(Arc::clone(&db), user)?,
        };
        let slot = name.replace(' ', "_").to_lowercase();
        let slot: String = slot.chars().filter(|c| c.is_alphanumeric()).collect();
        source.snapshot(&slot, &scope(predicate), &mut |_| Ok(()))?;
        let generation = source.slot_state(&slot)?.expect("a slot").generation;
        source.complete_snapshot(&slot, generation)?;
        Ok((name, slot, generation, source))
    })
    .into_iter()
    .collect::<Result<Vec<_>>>()?;
    let mut writer = Caller::new(&db, Who::Host, Call::Zset)?;
    writer.run(0..COMMITS, &mut vec![0; ROWS as usize])?;
    let head = db.latest_commit_ts();
    let times = rounds(&mut sources, |(_, slot, generation, source)| {
        source.resume(slot, *generation)?;
        let start = Instant::now();
        let mut rows = 0;
        let mut at = 0;
        while at < head {
            match source.next(Duration::from_secs(1))? {
                Some(SourceEvent::CommitPart(part)) => {
                    rows += part.entries.len();
                    at = part.commit_ts;
                }
                Some(SourceEvent::Progress { through_commit_ts }) => at = through_commit_ts,
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(rows as i64, COMMITS);
        Ok(start.elapsed() / COMMITS as u32)
    })?;
    for ((name, ..), time) in sources.iter().zip(times) {
        println!("| {name} | {:.2} |", us(time));
    }
    Ok(())
}

/// What the number of users and rights changes.
fn many(dir: &Path) -> Result<()> {
    const RELATIONS: usize = 20;
    println!(
        "\n## Many users, each with a right to {RELATIONS} tables, median ms of {ROUNDS} rounds\n\n\
         | users | rights | all rights at once | open | one `GRANT` | the same with a materialized \
         view of each user | `SELECT` by primary key, prepared | the same as text |"
    );
    println!("|{}", " --- |".repeat(8));
    for users in [1, 10, 100] {
        let db = open(dir)?;
        let mut host = SqlSession::new(Arc::clone(&db));
        for i in 0..RELATIONS {
            host.execute(&format!(
                "CREATE TABLE t{i} (id BIGINT PRIMARY KEY, space BIGINT NOT NULL, n BIGINT)"
            ))?;
            host.execute(&format!("INSERT INTO t{i} VALUES (1, 1, 1), (2, 2, 2)"))?;
        }
        let mut rights = Vec::new();
        for user in 0..users {
            rights.push(format!("CREATE USER u{user}"));
            rights.push(format!("GRANT CREATE VIEW ON DATABASE TO u{user}"));
            rights
                .extend((0..RELATIONS).map(|i| {
                    format!("GRANT SELECT ON t{i} TO u{user} WHERE space IN (1, {user})")
                }));
        }
        let rights: Vec<_> = rights.iter().map(String::as_str).collect();
        let start = Instant::now();
        db.change_rights(&rights)?;
        let all = start.elapsed();
        drop((host, db));

        let mut times = Vec::new();
        for _ in 0..ROUNDS {
            let start = Instant::now();
            let db = open(dir)?;
            times.push(start.elapsed());
            assert_eq!(db.list_views().len(), 0);
        }
        let opened = median(&mut times);

        let db = open(dir)?;
        // The user of nobody else's rights, so that no view depends on the change.
        db.change_rights(&["CREATE USER other"])?;
        let grant = |rounds: usize| -> Result<Duration> {
            let mut times = Vec::new();
            for round in 0..rounds {
                let sql = format!("GRANT SELECT ON t0 TO other WHERE space = {round}");
                let start = Instant::now();
                db.change_rights(&[&sql])?;
                times.push(start.elapsed());
            }
            Ok(median(&mut times))
        };
        let one = grant(ROUNDS)?;
        let mut session = SqlSession::new(Arc::clone(&db));
        let last = format!("u{}", users - 1);
        session.set_user(Some(&last))?;
        let sql = "SELECT n FROM t7 WHERE id = $1";
        let prepared = session.prepare(sql)?;
        let mut cases = [Some(prepared), None];
        let reads = rounds(&mut cases, |prepared| {
            let start = Instant::now();
            for _ in 0..200 {
                let params = [Value::Int64(1)];
                let result = match prepared {
                    Some(prepared) => session.execute_prepared(prepared, &params)?,
                    None => session.execute_params(sql, &params)?,
                };
                assert_eq!(rows(result).len(), 1);
            }
            Ok(start.elapsed() / 200)
        })?;
        for user in 0..users {
            session.set_user(Some(&format!("u{user}")))?;
            session.execute(&format!(
                "CREATE MATERIALIZED VIEW w{user} IN MEMORY (limit_bytes = 1048576)
                 AS SELECT id, n FROM t3"
            ))?;
        }
        let with_views = grant(ROUNDS)?;
        assert_eq!(db.list_views().len(), users);
        println!(
            "| {users} | {} | {:.1} | {:.1} | {:.2} | {:.2} | {:.4} | {:.4} |",
            users * RELATIONS,
            us(all) / 1e3,
            us(opened) / 1e3,
            us(one) / 1e3,
            us(with_views) / 1e3,
            us(reads[0]) / 1e3,
            us(reads[1]) / 1e3,
        );
        drop((session, db));
        std::fs::remove_dir_all(dir)?;
    }
    Ok(())
}
