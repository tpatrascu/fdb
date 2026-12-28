//! The comparison of two databases (§12 of the specification for users and permissions).
//!
//! Every world has random tables, views and rights for a user. Its second database is a copy in
//! which only things differ that this user cannot read. Every random statement of the user must
//! then return the same rows or the same error in both, with and without the optimizer. So must
//! creating, reading and dropping a view of the statement. So must following such a view, for the user
//! and for another one with the same rights, while visible and hidden rows change. A host that allows
//! only some kinds of statements, or cancels one, must not change that either, nor may it matter
//! that the host maintains only the copy.
//!
//! The same holds for random writes with SQL and with Z-sets, for which the user also has rights to
//! write. Both databases must then have the same changes, whoever can read them. Another test
//! compares SQL with the Z-set that says the same.
//!
//! The last one has a single database, and views of several users over each other. While statements
//! are prepared and streams are open, it changes the rights. Whatever depended on them must end, and
//! everything else must go on and return the rows that a model expects.
//!
//! `FDB_PERMISSION_STATEMENTS` sets the number of queries, `FDB_PERMISSION_WRITES` that of the
//! pairs of writes, `FDB_PERMISSION_DELTAS` that of the Z-sets, `FDB_PERMISSION_CHANGES` that of the
//! changes of rights and `FDB_PERMISSION_SEED` the first seed. A failure names the seed of its world.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::sql::types::format_value;
use fdb::{CancelToken, SqlResult, SqlSession, StatementKind, Value, ViewRows};
use support::*;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod udf_support {
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::{Arc, OnceLock};

    use fdb::udf::{FunctionSpec, Launcher, WorkerLauncher};
    use fdb::{Database, DbConfig};

    fn worker_binary() -> PathBuf {
        let exe = std::env::current_exe().unwrap();
        let direct = exe.with_file_name("fdb-udf-worker");
        if direct.is_file() {
            return direct;
        }
        for dir in exe.ancestors().skip(1) {
            let candidate = dir.join("fdb-udf-worker");
            if candidate.is_file() {
                return candidate;
            }
        }
        panic!(
            "missing fdb-udf-worker binary beside or above {}",
            exe.display()
        );
    }

    pub fn launcher() -> Arc<dyn WorkerLauncher> {
        Arc::new(Launcher {
            executable: Some(worker_binary()),
        })
    }

    pub fn c_fixture() -> &'static [u8] {
        static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
        BYTES.get_or_init(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR"));
            let out = std::env::temp_dir().join(format!("fdb_perm_cmp_udf_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&out);
            let status = Command::new("sh")
                .arg(root.join("crates/fdb-udf/fixtures/build.sh"))
                .arg(&out)
                .arg("x86-64")
                .status()
                .unwrap();
            assert!(status.success());
            let bytes = std::fs::read(out.join("c.so")).unwrap();
            let _ = std::fs::remove_dir_all(&out);
            bytes
        })
    }

    pub fn enable(config: &mut DbConfig) {
        config.udf.enabled = true;
        config.udf.workers = 1;
        config.udf.launcher = Some(launcher());
    }

    pub fn register_reject_eq(db: &Database, name: &str) {
        let mut spec = FunctionSpec::new(
            name,
            vec![fdb::types::DataType::Int64, fdb::types::DataType::Int64],
            fdb::types::DataType::Int64,
        );
        spec.export = Some("reject_eq".into());
        spec.immutable = true;
        db.create_function(&spec, c_fixture()).unwrap();
    }
}

const STATEMENTS_PER_WORLD: u64 = 250;
const DELTAS_PER_WORLD: u64 = 100;
const THREADS: u64 = 4;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x5DEE_CE66_D1CE_4E5B)
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn percent(&mut self, p: usize) -> bool {
        self.below(100) < p
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Ty {
    Int,
    Text,
    Bool,
}

struct Relation {
    name: String,
    /// Creates it, `None` for tables.
    definition: Option<String>,
    materialized: bool,
    columns: Vec<(&'static str, Ty)>,
    access: Access,
    /// The rights to write, as `INSERT (id) ON t0 TO u WHERE a > 1`.
    writes: Vec<String>,
}

enum Access {
    Hidden,
    /// Some right, but not `SELECT`.
    Denied,
    Read {
        columns: Vec<usize>,
        condition: Option<String>,
    },
}

impl Relation {
    fn readable(&self) -> Option<(&[usize], Option<&str>)> {
        match &self.access {
            Access::Read { columns, condition } => Some((columns, condition.as_deref())),
            _ => None,
        }
    }

    /// What the user reads, written without any right. A materialized view is computed again, since
    /// it does not show changes of an open transaction.
    fn truth(&self) -> Option<String> {
        let (columns, condition) = self.readable()?;
        let columns: Vec<_> = columns.iter().map(|&c| self.columns[c].0).collect();
        let source = match &self.definition {
            Some(definition) => format!("({definition}) AS {}", self.name),
            None => self.name.clone(),
        };
        let mut sql = format!("SELECT {} FROM {source}", columns.join(", "));
        if let Some(condition) = condition {
            write!(sql, " WHERE {condition}").unwrap();
        }
        Some(sql)
    }

    fn filter(&self) -> &str {
        let definition = self.definition.as_deref().unwrap_or_default();
        definition.split_once(" WHERE ").map_or("", |(_, f)| f)
    }

    /// The relation that a table, or a view that only filters, reads directly.
    fn source(&self) -> &str {
        match &self.definition {
            None => &self.name,
            Some(definition) => {
                let (_, from) = definition.split_once(" FROM ").unwrap();
                from.split_once(' ').unwrap().0
            }
        }
    }
}

/// Relations that Z-sets can be written to, if they do not read another view than `v_filter`.
const TARGETS: [&str; 6] = ["t0", "t1", "t2", "v_filter", "v_nested", "m_filter"];

const TABLE: [(&str, Ty); 7] = [
    ("id", Ty::Int),
    ("a", Ty::Int),
    ("b", Ty::Int),
    ("c", Ty::Text),
    ("s", Ty::Text),
    ("f", Ty::Bool),
    ("h", Ty::Int),
];

/// Values that no row has at first. Changes put them where the user cannot read them.
const SECRETS: [i64; 5] = [777, 778, 779, 850, 900];

fn condition_atom(rng: &mut Rng, columns: &[(&'static str, Ty)], prefix: &str) -> String {
    let (name, ty) = *rng.pick(columns);
    let n = rng.below(10);
    let name = format!("{prefix}{name}");
    match (ty, rng.below(7)) {
        (Ty::Bool, 0..=3) => name,
        (Ty::Bool, _) => format!("NOT {name}"),
        (Ty::Text, 0..=2) => format!("{name} LIKE '{}%'", n % 4),
        (Ty::Text, 3) => format!("{name} IS NOT NULL"),
        (Ty::Text, _) => format!("{name} < '{n}'"),
        (Ty::Int, 0) => format!("{name} IS NOT NULL"),
        (Ty::Int, 1) => format!("{name} IN ({n}, {}, 3)", n + 2),
        (Ty::Int, 2) => format!("{name} BETWEEN {} AND {}", n / 2, n / 2 + 5),
        (Ty::Int, 3) => format!("{name} > {}", n / 2),
        (Ty::Int, 4) => format!("{name} <> {n}"),
        (Ty::Int, _) => format!("{name} < {}", n + 3),
    }
}

fn condition(rng: &mut Rng, columns: &[(&'static str, Ty)], prefix: &str) -> String {
    let mut sql = condition_atom(rng, columns, prefix);
    for _ in 0..rng.below(3) {
        let next = condition_atom(rng, columns, prefix);
        sql = match rng.below(3) {
            0 => format!("({sql} OR {next})"),
            _ => format!("{sql} AND {next}"),
        };
    }
    sql
}

fn relations(rng: &mut Rng) -> Vec<Relation> {
    let mut all = Vec::new();
    let mut add = |name: &str, definition: Option<String>, columns: &[(&'static str, Ty)]| {
        all.push(Relation {
            name: name.into(),
            definition,
            materialized: name.starts_with('m'),
            columns: columns.to_vec(),
            access: Access::Hidden,
            writes: Vec::new(),
        });
    };
    for name in ["t0", "t1", "t2"] {
        add(name, None, &TABLE);
    }
    use Ty::*;
    let ids = [("id", Int), ("a", Int), ("b", Int), ("c", Text)];
    let t = |rng: &mut Rng| format!("t{}", rng.below(3));
    let filter = condition(rng, &TABLE, "");
    let source = t(rng);
    let filtered = format!("SELECT id, a, b, c FROM {source} WHERE {filter}");
    add("v_filter", Some(filtered), &ids);
    let mut many = condition(rng, &TABLE, "");
    for i in 0..18 {
        write!(many, " AND h <> {}", 5000 + i).unwrap();
    }
    let source = t(rng);
    add(
        "v_many",
        Some(format!("SELECT id, a, b, c FROM {source} WHERE {many}")),
        &ids,
    );
    let (x, y) = (t(rng), t(rng));
    let inner = condition(rng, &TABLE, "y.");
    add(
        "v_lookup",
        Some(format!(
            "SELECT x.id, x.a, x.b, x.c FROM {x} x
             WHERE {}EXISTS (SELECT 1 FROM {y} y WHERE y.a = x.a AND {inner})",
            *rng.pick(&["", "NOT "])
        )),
        &ids,
    );
    let (x, y) = (t(rng), t(rng));
    let kind = *rng.pick(&["JOIN", "LEFT JOIN"]);
    let outer = condition(rng, &TABLE, "x.");
    add(
        "v_join",
        Some(format!(
            "SELECT x.id, x.a, y.b, y.c FROM {x} x {kind} {y} y ON x.a = y.id WHERE {outer}"
        )),
        &ids,
    );
    let source = t(rng);
    let having = *rng.pick(&["COUNT(*) > 2", "MAX(b) < 8", "MIN(a) > 1"]);
    let grouped = [("a", Int), ("n", Int), ("b", Int)];
    add(
        "v_having",
        Some(format!(
            "SELECT a, COUNT(*) AS n, MAX(b) AS b FROM {source} GROUP BY a HAVING {having}"
        )),
        &grouped,
    );
    let base = *rng.pick(&["v_filter", "v_lookup", "v_join"]);
    let nested = condition(rng, &ids, "");
    add(
        "v_nested",
        Some(format!("SELECT id, a, b, c FROM {base} WHERE {nested}")),
        &ids,
    );
    let (x, y) = (t(rng), t(rng));
    let (p, q) = (condition(rng, &TABLE, ""), condition(rng, &TABLE, ""));
    let op = *rng.pick(&["UNION ALL", "UNION", "EXCEPT"]);
    add(
        "v_union",
        Some(format!(
            "SELECT id, a, b, c FROM {x} WHERE {p} {op} SELECT id, a, b, c FROM {y} WHERE {q}"
        )),
        &ids,
    );
    let source = t(rng);
    let filter = condition(rng, &TABLE, "");
    add(
        "m_filter",
        Some(format!("SELECT id, a, b, c FROM {source} WHERE {filter}")),
        &ids,
    );
    let source = t(rng);
    add(
        "m_group",
        Some(format!(
            "SELECT a, COUNT(*) AS n, SUM(b) AS b FROM {source} GROUP BY a"
        )),
        &grouped,
    );

    for relation in &mut all {
        relation.access = match rng.below(20) {
            0..=2 => Access::Hidden,
            3 => Access::Denied,
            _ => {
                let mut columns: Vec<_> = (0..relation.columns.len()).collect();
                if rng.percent(75) {
                    columns.retain(|_| rng.percent(70));
                    if columns.is_empty() {
                        columns.push(rng.below(relation.columns.len()));
                    }
                }
                let condition = rng
                    .percent(75)
                    .then(|| condition(rng, &relation.columns, ""));
                Access::Read { columns, condition }
            }
        };
    }
    all
}

/// Let the user write to the relations that it reads.
fn grant_writes(rng: &mut Rng, relations: &mut [Relation]) {
    for relation in relations {
        let Access::Read { columns, .. } = &mut relation.access else {
            continue;
        };
        if !TARGETS.contains(&relation.name.as_str()) {
            continue;
        }
        if !columns.contains(&0) && rng.percent(90) {
            columns.insert(0, 0);
        }
        for action in ["INSERT", "UPDATE", "DELETE"] {
            if rng.percent(15) {
                continue;
            }
            let mut names: Vec<_> = relation.columns.iter().map(|c| c.0).collect();
            if rng.percent(40) {
                names.retain(|name| *name == "id" || rng.percent(70));
            }
            let columns = match action {
                "DELETE" => String::new(),
                _ => format!(" ({})", names.join(", ")),
            };
            let mut right = format!("{action}{columns} ON {} TO u", relation.name);
            if rng.percent(50) {
                write!(right, " WHERE {}", condition(rng, &relation.columns, "")).unwrap();
            }
            relation.writes.push(right);
        }
    }
}

fn literal(rng: &mut Rng, name: &str, ty: Ty, secrets: bool) -> String {
    match ty {
        Ty::Int if secrets && rng.percent(70) => rng.pick(&SECRETS).to_string(),
        Ty::Int if name != "a" && rng.percent(20) => "NULL".into(),
        Ty::Int => rng.below(10).to_string(),
        Ty::Text if name == "c" && secrets && rng.percent(60) => "'x7'".into(),
        Ty::Text if name == "s" && rng.percent(20) => "NULL".into(),
        Ty::Text => format!("'{}'", rng.below(40)),
        Ty::Bool => rng.pick(&["TRUE", "FALSE"]).to_string(),
    }
}

fn insert(rng: &mut Rng, table: &str, id: usize, secrets: bool) -> String {
    let mut sql = format!("INSERT INTO {table} VALUES ({id}");
    for (name, ty) in &TABLE[1..] {
        write!(sql, ", {}", literal(rng, name, *ty, secrets)).unwrap();
    }
    sql + ")"
}

fn text(result: fdb::Result<SqlResult>) -> Result<Vec<String>, String> {
    match result {
        Ok(SqlResult::Query { columns, rows }) => {
            let mut lines: Vec<_> = (rows.iter())
                .map(|row| row.iter().map(format_value).collect::<Vec<_>>().join("|"))
                .collect();
            // Row order may depend on the plan. Statements with a `LIMIT` sort by every column.
            lines.sort_unstable();
            let names: Vec<_> = columns.iter().map(|c| format!("{c:?}")).collect();
            lines.insert(0, names.join("|"));
            Ok(lines)
        }
        Ok(other) => Ok(vec![format!("{other:?}")]),
        Err(error) => Err(error.to_string()),
    }
}

/// Without the header, whose nullability depends on the query.
fn rows_only(result: fdb::Result<SqlResult>) -> Vec<String> {
    text(result).unwrap().split_off(1)
}

struct World {
    relations: Vec<Relation>,
    /// The database and the copy.
    dbs: [TestDb; 2],
    /// Secrets that no readable relation shows, so that an expression that fails for them shows a
    /// leak.
    invisible: Vec<i64>,
    /// Whether a text column that the user reads holds something that is not a number.
    bad_text: bool,
    /// Whether native UDF fixtures are active on this platform.
    udf_enabled: bool,
}

impl World {
    /// Also returns how many changes the copy has.
    /// `kind` names the test, since the tests of this file run at the same time.
    fn new(seed: u64, kind: &str) -> (Self, u64) {
        let writes = kind != "statements";
        let rng = &mut Rng::new(seed);
        let mut relations = relations(rng);
        if writes {
            grant_writes(rng, &mut relations);
        }
        let mut setup = String::from("CREATE USER u; GRANT CREATE VIEW ON DATABASE TO u;\n");
        for table in ["t0", "t1", "t2"] {
            write!(
                setup,
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, c VARCHAR,
                    s VARCHAR, f BOOLEAN, h BIGINT);"
            )
            .unwrap();
            if rng.percent(60) {
                let column = rng.pick(&["a", "b", "c"]);
                write!(setup, "CREATE INDEX i_{table} ON {table} ({column});").unwrap();
            }
            for id in 0..(5 + rng.below(25)) {
                setup += &insert(rng, table, id, false);
                setup.push(';');
            }
        }
        for relation in &relations {
            if let Some(definition) = &relation.definition {
                let kind = if relation.materialized {
                    "MATERIALIZED VIEW"
                } else {
                    "VIEW"
                };
                write!(setup, "CREATE {kind} {} AS {definition};", relation.name).unwrap();
            }
            match &relation.access {
                Access::Hidden => {}
                Access::Denied => {
                    write!(setup, "GRANT INSERT ON {} TO u;", relation.name).unwrap();
                }
                Access::Read { columns, condition } => {
                    let names: Vec<_> = columns.iter().map(|&c| relation.columns[c].0).collect();
                    let list = match names.len() == relation.columns.len() {
                        true => String::new(),
                        false => format!(" ({})", names.join(", ")),
                    };
                    write!(setup, "GRANT SELECT{list} ON {} TO u", relation.name).unwrap();
                    if let Some(condition) = condition {
                        write!(setup, " WHERE {condition}").unwrap();
                    }
                    setup.push(';');
                }
            }
            for right in &relation.writes {
                write!(setup, "GRANT {right};").unwrap();
            }
        }
        // Somebody who reads the same.
        let twin = setup.replace(" TO u", " TO twin");
        let twin = twin.split(';').filter(|sql| sql.contains(" TO twin"));
        let twin: String = twin.map(|sql| format!("{sql};")).collect();
        write!(setup, "CREATE USER twin; {twin}").unwrap();
        let dbs = ["a", "b"].map(|side| {
            // With the limits for the views of users, which nothing here comes close to.
            let mut config = config();
            config.exec.in_memory_view_user_budget_bytes = 64 << 20;
            config.exec.in_memory_view_default_limit_step_ms = 60_000;
            #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
            udf_support::enable(&mut config);
            let db = TestDb::with_config(&format!("compare_{kind}_{seed}_{side}"), config);
            db.sql(&setup);
            #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
            {
                udf_support::register_reject_eq(&db, "reject_eq");
                db.sql(
                    "GRANT EXECUTE ON FUNCTION reject_eq TO u; \
                     GRANT EXECUTE ON FUNCTION reject_eq TO twin;",
                );
            }
            db
        });
        let mut world = Self {
            relations,
            dbs,
            invisible: Vec::new(),
            bad_text: false,
            udf_enabled: cfg!(all(target_os = "linux", target_arch = "x86_64")),
        };
        let changes = world.change_what_is_hidden(rng);
        world.find_invisible();
        (world, changes)
    }

    fn visible(&self, host: &mut SqlSession) -> Vec<Vec<String>> {
        let truths = self.relations.iter().filter_map(Relation::truth);
        let decisive = self.relations.iter().filter_map(|r| self.decisive(r));
        let all = truths.chain(decisive);
        all.map(|sql| rows_only(host.execute(&sql))).collect()
    }

    fn relation(&self, name: &str) -> &Relation {
        self.relations.iter().find(|r| r.name == name).unwrap()
    }

    /// A query for a materialized view that shows most changes of a table.
    fn simple_query(&self, rng: &mut Rng) -> String {
        let readable = self.relations.iter().filter(|r| {
            matches!(r.access, Access::Read { .. }) && (r.definition.is_none() || r.materialized)
        });
        let readable: Vec<_> = readable.collect();
        if readable.is_empty() {
            return "SELECT 1 AS one".into();
        }
        let relation = &rng.pick(&readable).name;
        match rng.below(4) {
            0 => format!("SELECT COUNT(*) AS n FROM {relation}"),
            1 => format!("SELECT DISTINCT * FROM {relation}"),
            _ => format!("SELECT * FROM {relation}"),
        }
    }

    /// The number of the table that a target reads.
    fn table_below(&self, relation: &Relation) -> usize {
        let mut table = relation;
        while table.definition.is_some() {
            table = self.relation(table.source());
        }
        table.name[1..].parse().unwrap()
    }

    /// The keys that only one of the databases has, for each table. Whether a key exists is known
    /// to show (§13), so new rows only have keys for which they agree.
    fn differing_keys(&self) -> [Vec<i64>; 3] {
        ["t0", "t1", "t2"].map(|table| {
            let [a, b] = (self.dbs.each_ref()).map(|db| {
                let rows = query(db, &format!("SELECT id FROM {table}"));
                let ids = rows.iter().map(|row| match row[0] {
                    Value::Int64(id) => id,
                    _ => unreachable!(),
                });
                ids.collect::<BTreeSet<_>>()
            });
            a.symmetric_difference(&b).copied().collect()
        })
    }

    /// The columns of readable rows that decide what the user may write, also hidden ones. They
    /// may show in the result.
    fn decisive(&self, relation: &Relation) -> Option<String> {
        if relation.writes.is_empty() {
            return None;
        }
        let (_, condition) = relation.readable()?;
        let mut texts = vec![condition.unwrap_or_default()];
        let writes = relation.writes.iter();
        texts.extend(writes.filter_map(|w| w.split_once(" WHERE ")).map(|w| w.1));
        let mut table = relation;
        while table.definition.is_some() {
            texts.push(table.filter());
            table = self.relation(table.source());
            if !TARGETS.contains(&table.name.as_str()) {
                return None;
            }
        }
        let is_name = |c: char| c.is_ascii_alphanumeric() || c == '_';
        let words = texts.iter().flat_map(|t| t.split(move |c| !is_name(c)));
        let words: BTreeSet<_> = words.collect();
        let names = TABLE.iter().map(|c| c.0);
        let names: Vec<_> = names.filter(|n| *n == "id" || words.contains(n)).collect();
        let rows = match &relation.definition {
            Some(definition) => format!("({definition}) AS r"),
            None => relation.name.clone(),
        };
        Some(format!(
            "SELECT {} FROM {} WHERE id IN (SELECT id FROM {rows} WHERE {})",
            names.join(", "),
            table.name,
            condition.unwrap_or("TRUE")
        ))
    }

    /// What the user sees after the first of `changes`, after the second, and so on. They are rolled
    /// back. Also returns whether the first one changed something.
    fn visible_after(&self, side: usize, changes: &[&str]) -> (bool, Vec<Vec<Vec<String>>>) {
        let mut host = SqlSession::new(Arc::clone(&self.dbs[side]));
        host.execute("BEGIN").unwrap();
        let mut changed = None;
        let states = changes.iter().map(|sql| {
            let results = host.execute_batch(sql).unwrap();
            let nothing = SqlResult::Mutation { rows_affected: 0 };
            changed.get_or_insert(results.iter().any(|result| *result != nothing));
            self.visible(&mut host)
        });
        let states = states.collect();
        host.execute("ROLLBACK").unwrap();
        (changed.unwrap_or_default(), states)
    }

    /// Try random changes of the copy and keep those that the user cannot notice, now or after
    /// `later`. New rows have IDs from `new_ids`.
    fn change_hidden_rows(
        &self,
        rng: &mut Rng,
        tries: usize,
        new_ids: usize,
        later: &[&str],
    ) -> u64 {
        let mut host = SqlSession::new(Arc::clone(&self.dbs[1]));
        let nothing = "DELETE FROM t0 WHERE id = -1";
        let (_, expected) = self.visible_after(1, &[&[nothing], later].concat());
        let mut kept = 0;
        for i in 0..tries {
            let table = format!("t{}", rng.below(3));
            let sql = match rng.below(6) {
                0 => format!("DELETE FROM {table} WHERE id = {}", rng.below(30)),
                1 | 2 => insert(rng, &table, new_ids + i, true),
                _ => {
                    let (name, ty) = *rng.pick(&TABLE[1..]);
                    let value = literal(rng, name, ty, true);
                    let id = rng.below(30);
                    format!("UPDATE {table} SET {name} = {value} WHERE id = {id}")
                }
            };
            let (changed, found) = self.visible_after(1, &[&[sql.as_str()], later].concat());
            if changed && found == expected {
                host.execute(&sql).unwrap();
                kept += 1;
            }
        }
        kept
    }

    fn change_what_is_hidden(&self, rng: &mut Rng) -> u64 {
        let kept = self.change_hidden_rows(rng, 60, 100, &[]);
        // Relations, functions and indexes that the user does not see.
        let mut host = SqlSession::new(Arc::clone(&self.dbs[1]));
        host.execute_batch(
            "CREATE TABLE secret (x BIGINT); CREATE VIEW v_secret AS SELECT x FROM secret",
        )
        .unwrap();
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        udf_support::register_reject_eq(&self.dbs[1], "secret_fn");
        for relation in &self.relations {
            let hidden = match &relation.access {
                Access::Read { columns, .. } if relation.definition.is_none() => {
                    (1..TABLE.len()).find(|c| !columns.contains(c))
                }
                _ => None,
            };
            if let Some(column) = hidden {
                let (table, column) = (&relation.name, TABLE[column].0);
                host.execute(&format!("CREATE INDEX x_{table} ON {table} ({column})"))
                    .unwrap();
            }
        }
        kept
    }

    /// What a host does from time to time, only for the copy.
    fn maintain_copy(&self, rng: &mut Rng) {
        let db = &self.dbs[1];
        let table = *rng.pick(&["t0", "t1", "t2"]);
        match rng.below(4) {
            0 => db.sql("CHECKPOINT"),
            1 => db.sql(&format!("VACUUM {table}")),
            2 => _ = db.vacuum_step(db.table_id(table).unwrap(), 1).unwrap(),
            _ => db.sql(&format!(
                "CREATE INDEX x_again ON {table} (h, s); DROP INDEX x_again"
            )),
        }
    }

    fn find_invisible(&mut self) {
        let mut host = SqlSession::new(Arc::clone(&self.dbs[0]));
        let mut seen = BTreeSet::new();
        for relation in &self.relations {
            let Some(sql) = relation.truth() else {
                continue;
            };
            for row in rows_only(host.execute(&sql)) {
                seen.extend(row.split('|').map(str::to_owned));
            }
        }
        let shown = |n: &i64| seen.contains(&n.to_string());
        self.invisible = SECRETS.into_iter().filter(|n| !shown(n)).collect();
        self.bad_text = seen.contains("x7");
    }
}

/// Builds the statements of a user.
struct Queries<'a> {
    world: &'a World,
    rng: &'a mut Rng,
    aliases: usize,
    /// New rows have larger keys than those that a sum can take without an overflow.
    writes: bool,
}

/// A relation in `FROM`: its alias and columns.
type Source = (String, Vec<(&'static str, Ty)>);

impl Queries<'_> {
    fn source(&mut self) -> (String, Source) {
        let alias = format!("r{}", self.aliases);
        self.aliases += 1;
        let world = self.world;
        let relation = loop {
            let relation = self.rng.pick(&world.relations);
            // Now and then one that the user may not read.
            if relation.readable().is_some() || self.rng.percent(4) {
                break relation;
            }
        };
        let columns = match relation.readable() {
            Some((columns, _)) if !self.rng.percent(2) => {
                columns.iter().map(|&c| relation.columns[c]).collect()
            }
            _ => relation.columns.clone(),
        };
        let name = match self.rng.below(60) {
            0 => "secret",
            1 => "nothing",
            _ => &relation.name,
        };
        (format!("{name} AS {alias}"), (alias, columns))
    }

    fn column(&mut self, sources: &[Source], ty: Ty) -> Option<String> {
        let fitting: Vec<_> = (sources.iter())
            .flat_map(|(alias, columns)| {
                let columns = columns.iter().filter(|(_, t)| *t == ty);
                columns.map(move |(name, _)| format!("{alias}.{name}"))
            })
            .collect();
        (!fitting.is_empty()).then(|| self.rng.pick(&fitting).clone())
    }

    /// An integer expression that fails only for values that the user cannot read.
    fn risky(&mut self, sources: &[Source]) -> Option<String> {
        if self.rng.percent(25) && !self.world.bad_text {
            let column = self.column(sources, Ty::Text)?;
            return Some(format!("CAST({column} AS BIGINT)"));
        }
        let column = self.column(sources, Ty::Int)?;
        let world = self.world;
        if world.invisible.is_empty() {
            return Some(column);
        }
        let secret = *self.rng.pick(&world.invisible);
        Some(match self.rng.below(6) {
            // The columns of `w` can be such a sum already, which would overflow for visible rows.
            0 if world.invisible.len() == SECRETS.len()
                && !column.starts_with("w.")
                && !self.writes =>
            {
                format!("({column} + 9223372036854775030)")
            }
            1 => format!("(10 % ({column} - {secret}))"),
            2 if world.udf_enabled => format!("reject_eq({column}, {secret})"),
            _ => format!("(1000 / ({column} - {secret}))"),
        })
    }

    fn int(&mut self, sources: &[Source]) -> String {
        let column = match self.rng.percent(30) {
            true => self.risky(sources),
            false => self.column(sources, Ty::Int),
        };
        column.unwrap_or_else(|| self.rng.below(10).to_string())
    }

    fn predicate(&mut self, sources: &[Source], depth: usize) -> String {
        let n = self.rng.below(10);
        let mut sql = match self.rng.below(16) {
            0..=4 => format!("{} > -2000", self.risky(sources).unwrap_or("1".into())),
            5 => format!("{} IS NOT NULL", self.int(sources)),
            6 => match self.column(sources, Ty::Bool) {
                Some(column) => column,
                None => "TRUE".into(),
            },
            7 => match self.column(sources, Ty::Text) {
                Some(column) => format!("{column} LIKE '%{n}%'"),
                None => "TRUE".into(),
            },
            8 => format!("{} IN ({n}, 777, 5)", self.int(sources)),
            9 => format!(
                "CASE WHEN {} < {n} THEN {} > 0 ELSE TRUE END",
                self.int(sources),
                self.int(sources)
            ),
            10 | 11 if depth > 0 => {
                let (from, inner) = self.source();
                let not = *self.rng.pick(&["", "NOT "]);
                let link = format!(
                    "{} = {}",
                    self.int(std::slice::from_ref(&inner)),
                    self.int(sources)
                );
                let more = self.predicate(&[inner], depth - 1);
                format!("{not}EXISTS (SELECT 1 FROM {from} WHERE {link} AND {more})")
            }
            12 if depth > 0 => {
                let (from, inner) = self.source();
                let value = self.int(std::slice::from_ref(&inner));
                let more = self.predicate(&[inner], depth - 1);
                let outer = self.int(sources);
                format!("{outer} IN (SELECT {value} FROM {from} WHERE {more})")
            }
            13 if depth > 0 => {
                let (from, inner) = self.source();
                let value = self.int(std::slice::from_ref(&inner));
                let link = format!("{} = {}", self.int(&[inner]), self.int(sources));
                let outer = self.int(sources);
                format!("{outer} <= (SELECT MAX({value}) FROM {from} WHERE {link})")
            }
            _ => format!("{} < {}", self.int(sources), n + 2),
        };
        if self.rng.percent(30) {
            let next = self.predicate(sources, 0);
            let op = *self.rng.pick(&["AND", "AND", "OR"]);
            sql = format!("({sql} {op} {next})");
        }
        sql
    }

    fn from(&mut self) -> (String, Vec<Source>) {
        let (mut sql, first) = self.source();
        let mut sources = vec![first];
        let joins = [0, 0, 0, 1, 1, 1, 2][self.rng.below(7)];
        for _ in 0..joins {
            let (from, next) = self.source();
            let kind = *(self.rng).pick(&["JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
            let left = self.int(&sources);
            let right = self.int(std::slice::from_ref(&next));
            sources.push(next);
            write!(sql, " {kind} {from} ON {left} = {right}").unwrap();
            if self.rng.percent(30) {
                write!(sql, " AND {}", self.predicate(&sources, 0)).unwrap();
            }
        }
        (sql, sources)
    }

    fn filter(&mut self, sources: &[Source]) -> String {
        if self.rng.percent(15) {
            return String::new();
        }
        let mut sql = format!(" WHERE {}", self.predicate(sources, 1));
        if self.rng.percent(12) {
            for i in 0..*self.rng.pick(&[14, 15, 40]) {
                let column = self.int(sources);
                write!(sql, " AND {column} <> {}", 6000 + i).unwrap();
            }
        }
        sql
    }

    /// A `SELECT` with two integer columns.
    fn pair(&mut self) -> String {
        let (from, sources) = self.from();
        let (x, y) = (self.int(&sources), self.int(&sources));
        let filter = self.filter(&sources);
        format!("SELECT {x} AS p, {y} AS q FROM {from}{filter}")
    }

    fn statement(&mut self) -> String {
        self.aliases = 0;
        match self.rng.below(24) {
            0 => {
                let world = self.world;
                let relation = self.rng.pick(&world.relations);
                let name = *self
                    .rng
                    .pick(&[&relation.name, "secret", "v_secret", "nothing"]);
                match self.rng.below(7) {
                    0 => "SHOW TABLES".into(),
                    1 => "SHOW INDEXES".into(),
                    2 => format!("SHOW INDEXES ON {name}"),
                    3 => format!("DESCRIBE {}", relation.name),
                    4 => "SHOW FUNCTIONS".into(),
                    5 => format!(
                        "SELECT {}(1, 2)",
                        *self.rng.pick(&["secret_fn", "nothing_fn"])
                    ),
                    _ => format!("DESCRIBE {name}"),
                }
            }
            1 => {
                let (from, (alias, _)) = self.source();
                let relation = *self.rng.pick(&["_row_id", "h", "a", "x", "s"]);
                format!("SELECT {alias}.{relation} FROM {from}")
            }
            2 | 3 => {
                let (from, sources) = self.from();
                let filter = self.filter(&sources);
                format!("SELECT * FROM {from}{filter}")
            }
            4..=7 => {
                let (from, sources) = self.from();
                let filter = self.filter(&sources);
                let key = self.int(&sources);
                let value = self.int(&sources);
                let agg = *(self.rng).pick(&["SUM", "MAX", "MIN", "COUNT", "COUNT(DISTINCT"]);
                let close = if agg.contains('(') { "))" } else { ")" };
                let agg = format!("{}({value}{close}", agg.trim_end_matches("(DISTINCT"));
                let agg = match close {
                    "))" => format!("COUNT(DISTINCT {value})"),
                    _ => agg,
                };
                let part = match self.rng.percent(20) {
                    true => format!(" FILTER (WHERE {})", self.predicate(&sources, 0)),
                    false => String::new(),
                };
                if self.rng.percent(30) {
                    return format!("SELECT {agg}{part}, COUNT(*) FROM {from}{filter}");
                }
                let having = match self.rng.percent(40) {
                    true => format!(
                        " HAVING COUNT(*) > 1 AND MAX({}) > -9000",
                        self.int(&sources)
                    ),
                    false => String::new(),
                };
                format!(
                    "SELECT {key} AS k, {agg}{part} AS v FROM {from}{filter} GROUP BY {key}{having}"
                )
            }
            8 | 9 => {
                let (from, sources) = self.from();
                let filter = self.filter(&sources);
                let (x, y) = (self.int(&sources), self.int(&sources));
                let window = *self.rng.pick(&["RANK()", "COUNT(*)", "DENSE_RANK()"]);
                format!(
                    "SELECT {x} AS x, {window} OVER (PARTITION BY {y} ORDER BY {x}) AS w, SUM({y}) \
                     OVER (PARTITION BY {x}) AS z FROM {from}{filter}"
                )
            }
            10..=12 => {
                let (left, right) = (self.pair(), self.pair());
                let ops = ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"];
                format!("{left} {} {right}", self.rng.pick(&ops))
            }
            13 | 14 => {
                let pair = self.pair();
                let order = *self.rng.pick(&["p, q", "p DESC, q", "q, p DESC"]);
                let limit = 1 + self.rng.below(6);
                format!("SELECT * FROM ({pair}) AS o ORDER BY {order} LIMIT {limit}")
            }
            15 | 16 => {
                let pair = self.pair();
                let (from, source) = self.source();
                let key = self.int(std::slice::from_ref(&source));
                let all = [source, ("w".into(), vec![("p", Ty::Int), ("q", Ty::Int)])];
                let more = self.predicate(&all, 1);
                format!(
                    "WITH w AS ({pair}) SELECT w.p, w.q FROM {from} JOIN w ON w.p = {key} WHERE {more}"
                )
            }
            17 => {
                let (from, sources) = self.from();
                let start = self.int(&sources);
                let (step, source) = self.source();
                let (x, y) = (self.int(std::slice::from_ref(&source)), self.int(&[source]));
                format!(
                    "WITH RECURSIVE w (n) AS (SELECT {start} FROM {from} UNION SELECT {y} FROM w \
                     JOIN {step} ON w.n = {x} WHERE w.n < 12) SELECT n FROM w"
                )
            }
            18 => {
                let (from, sources) = self.from();
                let filter = self.filter(&sources);
                let x = self.int(&sources);
                format!("SELECT DISTINCT {x} AS x FROM {from}{filter}")
            }
            _ => {
                let mut pair = self.pair();
                if self.rng.percent(30) {
                    let (from, source) = self.source();
                    let (link, value) =
                        (self.int(std::slice::from_ref(&source)), self.int(&[source]));
                    pair = format!(
                        "SELECT o.p, (SELECT COUNT({value}) FROM {from} WHERE {link} = o.q) AS c \
                         FROM ({pair}) AS o"
                    );
                }
                pair
            }
        }
    }
}

/// Builds the writes of a user. Their conditions fail only for values that it cannot read.
impl Queries<'_> {
    /// `differing` are keys that no new row may have.
    fn write(&mut self, differing: &[Vec<i64>; 3]) -> String {
        self.aliases = 0;
        let world = self.world;
        let relation = loop {
            let relation = self.rng.pick(&world.relations);
            // Mostly one that such a statement can write to.
            let writable = !relation.writes.is_empty()
                && !relation.materialized
                && world.decisive(relation).is_some();
            if writable || self.rng.percent(4) {
                break relation;
            }
        };
        // Only the first statements can write to views.
        let kinds = match relation.definition.is_some() && self.rng.percent(90) {
            true => 11,
            false => 20,
        };
        let differing: &[i64] = match TARGETS.contains(&relation.name.as_str()) {
            true => match world.decisive(relation) {
                Some(_) => &differing[world.table_below(relation)],
                None => &[],
            },
            false => &[],
        };
        let name = &relation.name;
        let shown: Vec<_> = match relation.readable() {
            Some((columns, _)) => columns.iter().map(|&c| relation.columns[c]).collect(),
            None => relation.columns.clone(),
        };
        let target = [("r".to_string(), shown.clone())];
        // Now and then a column that it may not read or set.
        let shows = shown.clone();
        let names = |rng: &mut Rng, action: &str| -> Vec<(&'static str, Ty)> {
            let right = relation.writes.iter().find_map(|w| w.strip_prefix(action));
            let Some((list, _)) = right.and_then(|right| right.split_once(") ON ")) else {
                return shows.clone();
            };
            let set: Vec<_> = list.trim_start_matches(" (").split(", ").collect();
            let mut all = relation.columns.clone();
            match rng.percent(8) {
                true => all,
                false => {
                    all.retain(|c| set.contains(&c.0) && shows.contains(c));
                    if all.is_empty() { shows.clone() } else { all }
                }
            }
        };
        let returning = match self.rng.below(4) {
            0 => format!(" RETURNING {}", self.int(&target)),
            1 => " RETURNING *".into(),
            _ => String::new(),
        };
        match self.rng.below(kinds) {
            0..=3 => {
                let names = names(self.rng, "UPDATE");
                let set = self.assignments(&names, &target, differing);
                let filter = self.some_rows(&target, differing);
                format!("UPDATE {name} AS r SET {set} WHERE {filter}{returning}")
            }
            4..=6 => {
                let filter = self.some_rows(&target, differing);
                format!("DELETE FROM {name} AS r WHERE {filter}{returning}")
            }
            7..=9 => {
                let new = names(self.rng, "INSERT");
                let (columns, row) = self.new_row(&new, differing);
                let more = match self.rng.percent(30) {
                    true => {
                        let id = 3000 + self.rng.below(50);
                        let rest = row.split_once(", ").map(|(_, rest)| format!(", {rest}"));
                        format!(", ({id}{}", rest.unwrap_or(")".into()))
                    }
                    false => String::new(),
                };
                let returning = returning.replace("r.", "");
                format!("INSERT INTO {name} ({columns}) VALUES {row}{more}{returning}")
            }
            10 => {
                let (from, source) = self.source();
                let filter = self.predicate(std::slice::from_ref(&source), 1);
                let key = source.1.iter().any(|c| c.0 == "id");
                let alias = &source.0;
                match key {
                    true => format!(
                        "INSERT INTO {name} (id) SELECT DISTINCT {alias}.id + 5000 FROM {from} \
                         WHERE {filter}"
                    ),
                    false => format!("INSERT INTO {name} (id) SELECT 5000 FROM {from} WHERE FALSE"),
                }
            }
            11..=13 => {
                let new = names(self.rng, "INSERT");
                let (columns, row) = self.new_row(&new, differing);
                let to = *self.rng.pick(&["", " (id)", " (id)", " (id)"]);
                let old = [(name.clone(), shown)];
                let action = match self.rng.percent(65) && !to.is_empty() {
                    true => {
                        let names = names(self.rng, "UPDATE");
                        let set = self.assignments(&names, &old, differing);
                        let filter = self.predicate(&old, 0);
                        format!("UPDATE SET {set} WHERE {filter}")
                    }
                    false => "NOTHING".into(),
                };
                let returning = returning.replace("r.", "");
                format!(
                    "INSERT INTO {name} ({columns}) VALUES {row} ON CONFLICT{to} DO {action}{returning}"
                )
            }
            14 | 15 => {
                // At most one row matches, so that the plan does not decide which one it is.
                let pair = self.pair();
                let both = [target[0].clone(), ("s".into(), vec![("p", Ty::Int)])];
                let names = names(self.rng, "UPDATE");
                let set = self.assignments(&names, &both, differing);
                let own = self.column(&target, Ty::Int).unwrap_or("1".into());
                let filter = self.predicate(&both, 0);
                format!(
                    "UPDATE {name} AS r SET {set} FROM (SELECT DISTINCT p FROM ({pair}) AS o) AS s \
                     WHERE s.p = {own} AND {filter}{returning}"
                )
            }
            16 | 17 => {
                let (from, source) = self.source();
                let key = self.int(std::slice::from_ref(&source));
                let own = self.column(&target, Ty::Int).unwrap_or("1".into());
                let filter = self.predicate(&[target[0].clone(), source], 0);
                format!("DELETE FROM {name} AS r USING {from} WHERE {key} = {own} AND {filter}")
            }
            _ => {
                let pair = self.pair();
                let mut sql = format!(
                    "MERGE INTO {name} AS r USING (SELECT DISTINCT p FROM ({pair}) AS o) AS s \
                     ON r.id = s.p"
                );
                let both = [target[0].clone(), ("s".into(), vec![("p", Ty::Int)])];
                if self.rng.percent(60) {
                    let names = names(self.rng, "UPDATE");
                    let set = self.assignments(&names, &both, differing);
                    let filter = self.predicate(&both, 0);
                    write!(sql, " WHEN MATCHED AND {filter} THEN UPDATE SET {set}").unwrap();
                }
                if self.rng.percent(40) {
                    let filter = self.predicate(&both, 0);
                    write!(sql, " WHEN MATCHED AND {filter} THEN DELETE").unwrap();
                }
                write!(
                    sql,
                    " WHEN NOT MATCHED AND s.p < 12 THEN INSERT (id) VALUES (s.p + 5000)"
                )
                .unwrap();
                sql
            }
        }
    }

    /// Mostly few rows, since each can fail the statement.
    fn some_rows(&mut self, target: &[Source], differing: &[i64]) -> String {
        // Subqueries are not allowed here.
        let filter = self.predicate(target, 0);
        if self.rng.percent(25) || target[0].1[0].0 != "id" {
            return filter;
        }
        let id = match self.rng.percent(20) && !differing.is_empty() {
            true => *self.rng.pick(differing),
            false => self.rng.below(30) as i64,
        };
        match self.rng.below(3) {
            0 => format!("r.id = {id}"),
            1 => format!("{filter} AND r.id IN ({id}, {})", self.rng.below(30)),
            _ => format!("r.id = {id} AND {filter}"),
        }
    }

    fn key(&mut self, differing: &[i64]) -> i64 {
        loop {
            let id = *self.rng.pick(&[30, 200, 2000]);
            let id = self.rng.below(id) as i64;
            if !differing.contains(&id) && !SECRETS.contains(&id) {
                return id;
            }
        }
    }

    fn assignments(
        &mut self,
        names: &[(&'static str, Ty)],
        sources: &[Source],
        differing: &[i64],
    ) -> String {
        let mut set = BTreeMap::new();
        for _ in 0..1 + self.rng.below(2) {
            let (name, ty) = *self.rng.pick(names);
            let value = match ty {
                _ if name == "id" && self.rng.percent(80) => continue,
                _ if name == "id" => self.key(differing).to_string(),
                Ty::Int if self.rng.percent(40) => self.int(sources),
                _ => literal(self.rng, name, ty, false),
            };
            set.insert(name, value);
        }
        if set.is_empty() {
            return "a = 3".into();
        }
        let set: Vec<_> = set.iter().map(|(n, v)| format!("{n} = {v}")).collect();
        set.join(", ")
    }

    /// Columns and values of a new row, the key first.
    fn new_row(&mut self, names: &[(&'static str, Ty)], differing: &[i64]) -> (String, String) {
        let (mut columns, mut row) = (vec!["id"], vec![self.key(differing).to_string()]);
        let some = *self.rng.pick(&[0, 60, 100, 100]);
        for &(name, ty) in names {
            if name != "id" && self.rng.percent(some) {
                columns.push(name);
                row.push(literal(self.rng, name, ty, false));
            }
        }
        (columns.join(", "), format!("({})", row.join(", ")))
    }
}

/// The rows of the three tables by their row IDs.
type Tables = [BTreeMap<String, Vec<String>>; 3];

fn tables(host: &mut SqlSession) -> Tables {
    ["t0", "t1", "t2"].map(|table| {
        let SqlResult::Query { rows, .. } =
            (host.execute(&format!("SELECT _row_id, * FROM {table}"))).unwrap()
        else {
            unreachable!()
        };
        let line = |row: &Vec<Value>| row.iter().map(format_value).collect::<Vec<_>>();
        let rows = rows.iter().map(line);
        rows.map(|mut row| (row.remove(0), row)).collect()
    })
}

/// Which rows are new or gone, and which values of others changed.
fn changes(before: &Tables, after: &Tables) -> Vec<String> {
    let mut found = Vec::new();
    for (table, (before, after)) in before.iter().zip(after).enumerate() {
        for (row_id, old) in before {
            let id = &old[0];
            match after.get(row_id) {
                None => found.push(format!("t{table}: -{id}")),
                Some(new) => {
                    for (column, (old, new)) in old.iter().zip(new).enumerate() {
                        if old != new {
                            found.push(format!("t{table}: {id}.{column} = {new}"));
                        }
                    }
                }
            }
        }
        let new = after.iter().filter(|(id, _)| !before.contains_key(*id));
        found.extend(new.map(|(_, row)| format!("t{table}: +{row:?}")));
    }
    found.sort_unstable();
    found
}

/// What a write did in one of the databases.
struct Changed {
    before: Tables,
    after: Tables,
    changes: Vec<String>,
}

impl Changed {
    /// Whether both changed the same. If a value that the user cannot read already was what the
    /// write sets in one of them, only the other one has a change there.
    fn agrees(&self, other: &Self) -> bool {
        let covered = |x: &Self, y: &Self| {
            let missing = x.changes.iter().filter(|c| !y.changes.contains(c));
            let mut missing = missing.peekable();
            if missing.peek().is_none() {
                return true;
            }
            let mut kept = BTreeSet::new();
            for (table, (before, after)) in y.before.iter().zip(&y.after).enumerate() {
                for (row_id, old) in before {
                    let new = after.get(row_id).into_iter().flatten();
                    for (column, (old, new)) in old.iter().zip(new).enumerate() {
                        if old == new {
                            kept.insert(format!(
                                "t{table}: {}.{column} = {new}",
                                before[row_id][0]
                            ));
                        }
                    }
                }
            }
            missing.all(|change| kept.contains(change))
        };
        covered(self, other) && covered(other, self)
    }
}

/// Run `write` in a transaction, and return its results with everything that it changed, unless
/// the transaction can only be rolled back.
fn changed_by<T>(
    session: &mut SqlSession,
    before: &Tables,
    write: impl FnOnce(&mut SqlSession) -> T,
) -> (T, Option<Vec<String>>) {
    session.set_user(Some("u")).unwrap();
    session.execute("BEGIN").unwrap();
    let result = write(session);
    session.set_user(None).unwrap();
    let usable = session.execute("SELECT COUNT(*) FROM t0").is_ok();
    let changed = usable.then(|| changes(before, &tables(session)));
    session.execute("ROLLBACK").unwrap();
    (result, changed)
}

/// What the user may read of everything but materialized views, which do not show changes of an open
/// transaction. The host reads it without any right.
fn readable_rows(world: &World, host: &mut SqlSession) -> Vec<Vec<String>> {
    let relations = world.relations.iter().filter(|r| !r.materialized);
    let read = |sql: String| {
        let SqlResult::Query { rows, .. } = host.execute(&sql).unwrap() else {
            unreachable!()
        };
        let mut rows: Vec<_> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort_unstable();
        rows
    };
    relations.filter_map(Relation::truth).map(read).collect()
}

/// The result of a statement in a transaction, and unless the transaction can only be rolled back,
/// what was changed since its start and what the user may read now.
type Step = (
    Result<Vec<String>, String>,
    Option<(Changed, Vec<Vec<String>>)>,
);

fn write_steps(
    world: &World,
    session: &mut SqlSession,
    before: &Tables,
    initial: &[Vec<String>],
    statements: &[String],
    optimize: bool,
) -> Vec<Step> {
    session.execute("BEGIN").unwrap();
    let mut steps = Vec::new();
    for sql in statements {
        session.set_user(Some("u")).unwrap();
        let result = run(session, sql, optimize, false);
        session.set_user(None).unwrap();
        let usable = session.execute("SELECT COUNT(*) FROM t0").is_ok();
        let state = usable.then(|| {
            let after = tables(session);
            let changed = Changed {
                changes: changes(before, &after),
                before: before.clone(),
                after,
            };
            let readable = match changed.changes.is_empty() {
                true => initial.to_vec(),
                false => readable_rows(world, session),
            };
            (changed, readable)
        });
        steps.push((result, state));
    }
    session.execute("ROLLBACK").unwrap();
    steps
}

fn compare_writes(seed: u64, writes: u64, totals: &Totals) {
    let (world, hidden) = World::new(seed, "writes");
    totals.changes.fetch_add(hidden, Ordering::Relaxed);
    if world.relations.iter().all(|r| r.writes.is_empty()) {
        return;
    }
    let mut sessions = (world.dbs.each_ref()).map(|db| SqlSession::new(Arc::clone(db)));
    let before = sessions.each_mut().map(tables);
    let [initial, copy] = (sessions.each_mut()).map(|session| readable_rows(&world, session));
    assert_eq!(
        initial, copy,
        "seed {seed}: the user can tell them apart by reading"
    );
    let differing = world.differing_keys();
    let rng = &mut Rng::new(seed ^ 0x7777_1111);
    for i in 0..writes {
        // The second statement finds the changes of the first one.
        let statements = [(); 2].map(|()| {
            let mut queries = Queries {
                world: &world,
                rng,
                aliases: 0,
                writes: true,
            };
            queries.write(&differing)
        });
        let mut steps = |side: usize, optimize: bool| {
            let session: &mut SqlSession = &mut sessions[side];
            write_steps(
                &world,
                session,
                &before[side],
                &initial,
                &statements,
                optimize,
            )
        };
        let expected = steps(0, true);
        for (name, side, optimize) in [
            ("the copy", 1, true),
            ("the copy, not optimized", 1, false),
            ("the database, not optimized", 0, false),
        ] {
            let found = steps(side, optimize);
            for (step, (expected, found)) in expected.iter().zip(&found).enumerate() {
                let same = match (&expected.1, &found.1) {
                    (Some((expected, _)), Some((found, _))) => expected.agrees(found),
                    (expected, found) => expected.is_none() && found.is_none(),
                };
                let shown = |step: &Step| {
                    let changes = step.1.as_ref().map(|(changed, _)| &changed.changes);
                    format!("{:?} {changes:?}", step.0)
                };
                assert!(
                    same && found.0 == expected.0,
                    "seed {seed}, writes {i}, statement {step}: {name} differs\n{}\nexpected {}\n\
                     found    {}",
                    statements.join(";\n"),
                    shown(expected),
                    shown(found)
                );
                // Whoever may write a column that a view checks can show itself other rows of the
                // view. If they had different values, the next statement can have another result.
                let readable = |step: &Step| step.1.as_ref().map(|(_, rows)| rows.clone());
                if readable(expected) != readable(found) {
                    assert_ne!(side, 0, "seed {seed}, writes {i}: the plan matters");
                    totals.shown.fetch_add(1, Ordering::Relaxed);
                    break;
                }
            }
        }
        for (result, _) in &expected {
            let count = match result {
                Ok(_) => &totals.rows,
                Err(_) => &totals.errors,
            };
            count.fetch_add(1, Ordering::Relaxed);
        }
        let last = expected.last().and_then(|(_, state)| state.as_ref());
        if last.is_some_and(|(changed, _)| !changed.changes.is_empty()) {
            totals.changed.fetch_add(1, Ordering::Relaxed);
        }
        totals.statements.fetch_add(1, Ordering::Relaxed);
    }
}

fn sql_literal(value: &Value) -> String {
    match value {
        Value::VarChar(text) => format!("'{text}'"),
        value => format_value(value),
    }
}

/// SQL and the Z-set with the same changes both fail or change the same.
fn compare_sql_with_deltas(seed: u64, deltas: u64, totals: &Totals) {
    let (world, _) = World::new(seed, "equal");
    let mut session = SqlSession::new(Arc::clone(&world.dbs[0]));
    let before = tables(&mut session);
    session.set_user(Some("u")).unwrap();
    let mut targets = Vec::new();
    for relation in &world.relations {
        let keyed = relation.readable().is_some_and(|(shown, _)| shown[0] == 0);
        // SQL does not write to materialized views.
        if keyed && !relation.materialized {
            let target = session.ingest_target(&relation.name);
            targets.extend(target.map(|target| (relation, target)));
        }
    }
    if targets.is_empty() {
        return;
    }
    let rng = &mut Rng::new(seed ^ 0x3333_9999);
    for i in 0..deltas {
        let (relation, target) = rng.pick(&targets);
        let name = &relation.name;
        let (shown, _) = relation.readable().unwrap();
        let columns: Vec<_> = shown.iter().map(|&c| relation.columns[c]).collect();
        session.set_user(Some("u")).unwrap();
        let read = session.execute(&format!("SELECT * FROM {name}")).unwrap();
        let SqlResult::Query { rows: visible, .. } = read else {
            unreachable!()
        };
        let mut used = BTreeSet::new();
        let (mut delta, mut statements) = (Vec::new(), Vec::new());
        for _ in 0..1 + rng.below(3) {
            let value = |rng: &mut Rng, ty: Ty| match ty {
                _ if rng.percent(10) => Value::Null,
                Ty::Int => Value::Int64(rng.below(10) as i64),
                Ty::Text => Value::VarChar(rng.below(40).to_string()),
                Ty::Bool => Value::Bool(rng.percent(50)),
            };
            let kind = rng.below(10);
            if kind >= 6 || visible.is_empty() {
                let ids = *rng.pick(&[30, 200]);
                let id = rng.below(ids) as i64;
                if !used.insert(id) {
                    continue;
                }
                let some = *rng.pick(&[0, 50, 100]);
                let mut row = vec![Value::Int64(id)];
                for &(_, ty) in &columns[1..] {
                    row.push(match rng.percent(some) {
                        true => value(rng, ty),
                        false => Value::Null,
                    });
                }
                // `NULL` is the default. A delta may contain it without the right.
                let set = columns.iter().zip(&row).filter(|(_, v)| **v != Value::Null);
                let (names, values): (Vec<_>, Vec<_>) =
                    set.map(|((name, _), v)| (*name, sql_literal(v))).unzip();
                statements.push(format!(
                    "INSERT INTO {name} ({}) VALUES ({})",
                    names.join(", "),
                    values.join(", ")
                ));
                delta.push((row, 1));
                continue;
            }
            let old = rng.pick(&visible).clone();
            let Value::Int64(id) = old[0] else {
                unreachable!()
            };
            if !used.insert(id) {
                continue;
            }
            delta.push((old.clone(), -1));
            if kind < 2 || columns.len() == 1 {
                statements.push(format!("DELETE FROM {name} WHERE id = {id}"));
                continue;
            }
            let (mut new, mut set) = (old.clone(), Vec::new());
            for (column, &(name, ty)) in columns.iter().enumerate().skip(1) {
                let value = value(rng, ty);
                if value != old[column] && rng.percent(40) {
                    set.push(format!("{name} = {}", sql_literal(&value)));
                    new[column] = value;
                }
            }
            if set.is_empty() {
                delta.pop();
                continue;
            }
            delta.push((new, 1));
            let set = set.join(", ");
            statements.push(format!("UPDATE {name} SET {set} WHERE id = {id}"));
        }
        let delta = [delta_for(target, &delta)];
        let applied = changed_by(&mut session, &before, |s| s.apply_zset(&delta).map(|_| ()));
        let written = changed_by(&mut session, &before, |s| {
            let run = |sql: &String| match s.execute(sql) {
                Ok(SqlResult::Mutation { rows_affected: 1 }) => Ok(()),
                Ok(other) => panic!("seed {seed}, delta {i}: {sql}: {other:?}"),
                Err(error) => Err(error),
            };
            statements.iter().try_for_each(run)
        });
        let what = format!("seed {seed}, delta {i}\n{}", statements.join(";\n"));
        assert_eq!(
            applied.0.is_ok(),
            written.0.is_ok(),
            "{what}\nZ-set: {:?}\nSQL: {:?}",
            applied.0,
            written.0
        );
        let count = match applied.0 {
            Ok(()) => {
                assert_eq!(applied.1, written.1, "{what}");
                &totals.rows
            }
            Err(_) => &totals.errors,
        };
        count.fetch_add(1, Ordering::Relaxed);
        totals.statements.fetch_add(1, Ordering::Relaxed);
    }
}

fn run(
    session: &mut SqlSession,
    sql: &str,
    optimize: bool,
    stream: bool,
) -> Result<Vec<String>, String> {
    let prepared = match optimize {
        true => session.prepare(sql),
        false => session.prepare_unoptimized(sql),
    };
    let prepared = prepared.map_err(|e| e.to_string())?;
    if !stream {
        return text(session.execute_prepared(&prepared, &[]));
    }
    let mut stream =
        (session.execute_prepared_stream(&prepared, &[])).map_err(|e| e.to_string())?;
    let columns = stream.columns().to_vec();
    let mut rows: Vec<Vec<Value>> = Vec::new();
    while let Some(batch) = stream.next_batch() {
        let batch = batch.map_err(|e| e.to_string())?;
        batch.append_rows(&mut rows).unwrap();
    }
    text(Ok(SqlResult::Query { columns, rows }))
}

#[derive(Default)]
struct Totals {
    statements: AtomicU64,
    /// Statements that returned rows, nothing, or an error.
    rows: AtomicU64,
    empty: AtomicU64,
    errors: AtomicU64,
    changes: AtomicU64,
    /// Pairs of writes that changed something.
    changed: AtomicU64,
    /// Comparisons that ended early, because a write showed the user rows that differ.
    shown: AtomicU64,
    /// Views of the user that were read.
    views: AtomicU64,
    /// Changes of such views that its readers got.
    followed: AtomicU64,
    /// Statements that the host did not allow.
    refused: AtomicU64,
}

/// Random changes of rows that the user reads, claims about others, and new rows.
fn random_delta(
    rng: &mut Rng,
    columns: &[(String, Ty)],
    visible: &[Vec<Value>],
    differing: &[i64],
    free: &dyn Fn(&mut Rng) -> i64,
) -> Vec<(Vec<Value>, i64)> {
    let value = |rng: &mut Rng, name: &str, ty: Ty| match ty {
        _ if name == "id" => Value::Int64(free(rng)),
        _ if rng.percent(10) => Value::Null,
        Ty::Int => Value::Int64(rng.below(10) as i64),
        Ty::Text => Value::VarChar(rng.below(40).to_string()),
        Ty::Bool => Value::Bool(rng.percent(50)),
    };
    let new_row = |rng: &mut Rng, nulls: usize| -> Vec<Value> {
        let columns = columns.iter();
        let row = columns.map(|(name, ty)| match name != "id" && rng.percent(nulls) {
            true => Value::Null,
            false => value(rng, name, *ty),
        });
        row.collect()
    };
    let mut delta = Vec::new();
    for _ in 0..1 + rng.below(3) {
        let kind = rng.below(10);
        if kind >= 7 || visible.is_empty() {
            // Columns without a right have to be NULL, which is their default.
            let nulls = *rng.pick(&[0, 50, 100]);
            delta.push((new_row(rng, nulls), 1));
            continue;
        }
        let mut old = rng.pick(visible).clone();
        if rng.percent(20) {
            old = new_row(rng, 20);
            // Unlike for a new row, that a key exists must not show here.
            if columns[0].0 == "id" && !differing.is_empty() && rng.percent(70) {
                old[0] = Value::Int64(*rng.pick(differing));
            }
        }
        delta.push((old.clone(), -1));
        if kind < 5 {
            for _ in 0..1 + rng.below(2) {
                let column = rng.below(columns.len());
                let (name, ty) = &columns[column];
                if name != "id" || rng.percent(20) {
                    old[column] = value(rng, name, *ty);
                }
            }
            delta.push((old, 1));
        }
    }
    delta
}

fn compare_deltas(seed: u64, deltas: u64, totals: &Totals) {
    let (world, changes) = World::new(seed, "deltas");
    totals.changes.fetch_add(changes, Ordering::Relaxed);
    let mut sessions = world.dbs.each_ref().map(|db| {
        let mut session = SqlSession::new(Arc::clone(db));
        session.set_user(Some("u")).unwrap();
        session
    });
    let mut targets = Vec::new();
    let names = world.relations.iter().map(|r| r.name.as_str());
    for name in names.chain(["secret", "v_secret", "nothing"]) {
        let [found, copy] = [0, 1].map(|side| sessions[side].ingest_target(name));
        match (found, copy) {
            (Ok(found), Ok(copy)) => {
                assert_eq!(found.schema(), copy.schema(), "seed {seed}: {name}");
                targets.push((world.relation(name), [found, copy]));
            }
            (Err(found), Err(copy)) => {
                assert_eq!(found.to_string(), copy.to_string(), "seed {seed}: {name}");
            }
            other => panic!("seed {seed}: {name}: {other:?}"),
        }
    }
    if targets.is_empty() {
        return;
    }
    let differing = world.differing_keys();
    let rng = &mut Rng::new(seed ^ 0x1234_5678);
    for i in 0..deltas {
        let (relation, target) = rng.pick(&targets);
        let differing = &differing[world.table_below(relation)];
        let free = |rng: &mut Rng| loop {
            let id = *rng.pick(&[30, 200, 2000]);
            let id = rng.below(id) as i64;
            if !differing.contains(&id) {
                return id;
            }
        };
        let (shown, _) = relation.readable().unwrap();
        let columns = shown.iter().map(|&c| relation.columns[c]);
        let columns: Vec<_> = columns.map(|(name, ty)| (name.to_string(), ty)).collect();
        let read = format!("SELECT * FROM {}", relation.name);
        for session in &mut sessions {
            session.execute("BEGIN").unwrap();
        }
        if i % 10 == 0 {
            // Neither call may have an effect on those that follow.
            let kinds = StatementKind::ALL.map(|kind| match kind {
                StatementKind::Write => StatementKind::Query,
                kind => kind,
            });
            let token = CancelToken::new();
            token.cancel();
            for (session, target) in sessions.iter_mut().zip(target) {
                let row = columns.iter().map(|(name, _)| match name.as_str() {
                    "id" => Value::Int64(1),
                    _ => Value::Null,
                });
                let delta = [delta_for(target, &[(row.collect(), 1)])];
                for (kinds, token, expected) in [
                    (&kinds, None, "this session does not allow write statements"),
                    (&StatementKind::ALL, Some(&token), "query cancelled"),
                ] {
                    session.set_allowed(kinds);
                    session.set_cancel_token(token.cloned());
                    for result in [session.check_zset(&delta), session.apply_zset(&delta)] {
                        assert_eq!(result.unwrap_err().to_string(), expected, "seed {seed}");
                    }
                }
                session.set_cancel_token(None);
            }
        }
        // The second delta finds the changes of the first one.
        for part in 0..2 {
            let Ok(SqlResult::Query { rows, .. }) = sessions[0].execute(&read) else {
                panic!("seed {seed}: {read}");
            };
            let delta = random_delta(rng, &columns, &rows, differing, &free);
            let mut results = Vec::new();
            for (session, target) in sessions.iter_mut().zip(target) {
                let delta = [delta_for(target, &delta)];
                let checked = session.check_zset(&delta);
                let applied = session.apply_zset(&delta);
                let read = text(session.execute(&read));
                results.push((
                    format!("{checked:?}"),
                    format!("{applied:?}"),
                    applied.map_err(|e| e.to_string()),
                    read,
                ));
            }
            assert!(
                results[0] == results[1],
                "seed {seed}, delta {i}.{part}: the copy differs\n{}: {delta:?}\n{:?}\n\
                 expected {:?}\nfound    {:?}",
                relation.name,
                relation.writes,
                results[0],
                results[1]
            );
            assert_eq!(results[0].0, results[0].1, "seed {seed}, delta {i}.{part}");
            let count = match &results[0].2 {
                Ok(_) => &totals.rows,
                Err(_) => &totals.errors,
            };
            count.fetch_add(1, Ordering::Relaxed);
        }
        // Later, other relations could show which hidden values the changed rows have.
        for session in &mut sessions {
            session.execute("ROLLBACK").unwrap();
        }
        totals.statements.fetch_add(1, Ordering::Relaxed);
    }
}

fn compare(seed: u64, statements: u64, totals: &Totals) {
    let (mut world, changes) = World::new(seed, "statements");
    totals.changes.fetch_add(changes, Ordering::Relaxed);
    let mut sessions = world.dbs.each_ref().map(|db| {
        let mut session = SqlSession::new(Arc::clone(db));
        session.set_user(Some("u")).unwrap();
        session
    });
    // Not only the same, but also what the right says.
    let mut host = SqlSession::new(Arc::clone(&world.dbs[0]));
    for relation in &world.relations {
        for session in &mut sessions {
            let read = session.execute(&format!("SELECT * FROM {}", relation.name));
            match relation.truth() {
                Some(truth) => assert_eq!(
                    rows_only(read),
                    rows_only(host.execute(&truth)),
                    "seed {seed}: {} as {truth}",
                    relation.name
                ),
                None => assert!(read.is_err(), "seed {seed}: {}", relation.name),
            }
        }
    }
    let rng = &mut Rng::new(seed ^ 0xABCD_EF01);
    for i in 0..statements {
        let sql = Queries {
            world: &world,
            rng,
            aliases: 0,
            writes: false,
        }
        .statement();
        let expected = run(&mut sessions[0], &sql, true, false);
        for (name, side, optimize) in [
            ("the copy", 1, true),
            ("the copy, not optimized", 1, false),
            ("the database, not optimized", 0, false),
        ] {
            let found = run(&mut sessions[side], &sql, optimize, i % 4 == 0);
            assert!(
                found == expected,
                "seed {seed}, statement {i}: {name} differs\n{sql}\nexpected {expected:?}\nfound    {found:?}"
            );
        }
        let count = match &expected {
            Ok(rows) if rows.len() > 1 => &totals.rows,
            Ok(_) => &totals.empty,
            Err(_) => &totals.errors,
        };
        count.fetch_add(1, Ordering::Relaxed);
        totals.statements.fetch_add(1, Ordering::Relaxed);
        if i % 5 == 0 {
            let what = format!("seed {seed}, statement {i}");
            compare_views(&mut sessions, &sql, expected.as_ref().ok(), &what, totals);
        }
        if i % 10 == 0 {
            let what = format!("seed {seed}, statement {i}");
            // Of its own, so that a seed gives the same statements as before.
            let rng = &mut Rng::new(seed << 32 ^ i);
            compare_allowed(&world, &mut sessions, rng, &sql, &what, totals);
            assert!(
                run(&mut sessions[1], &sql, true, false) == expected,
                "{what}: a call that was refused or cancelled changed {sql}"
            );
            world.maintain_copy(rng);
        }
        if i % 20 == 0 {
            let what = format!("seed {seed}, statement {i}");
            let rng = &mut Rng::new(seed << 20 ^ i);
            // Many statements cannot be materialized, and most changes do not matter to them.
            let query = match rng.percent(30) {
                true => sql,
                false => world.simple_query(rng),
            };
            compare_readers(&world, &mut sessions, rng, &query, &what, totals);
            world.find_invisible();
        }
    }
}

/// The host allows only some kinds of statements. Whether a relation exists or is hidden must not
/// decide which error the user gets, and the kind of a statement must not depend on hidden data.
fn compare_allowed(
    world: &World,
    sessions: &mut [SqlSession; 2],
    rng: &mut Rng,
    query: &str,
    what: &str,
    totals: &Totals,
) {
    use StatementKind::*;
    let allowed: Vec<_> = (StatementKind::ALL.into_iter())
        .filter(|_| rng.percent(50))
        .collect();
    for session in sessions.iter_mut() {
        session.set_allowed(&allowed);
    }
    let names = world.relations.iter().map(|r| r.name.as_str());
    let names: Vec<_> = names.chain(["secret", "v_secret", "nothing"]).collect();
    let mut prepare = |sql: &str| {
        let [a, b] = (sessions.each_mut()).map(|s| match s.prepare(sql) {
            Ok(statement) => Ok(statement.kind()),
            Err(error) => Err(error.to_string()),
        });
        assert!(
            a == b,
            "{what}: {sql}, allowed {allowed:?}\none   {a:?}\nother {b:?}"
        );
        a
    };
    // This one may be wrong in itself.
    if let Ok(kind) = prepare(query) {
        assert!(
            allowed.contains(&kind) && matches!(kind, Query | Show),
            "{what}: {query} is {kind:?}, allowed {allowed:?}"
        );
    }
    for (kind, sql) in [
        (Query, "SELECT * FROM $r"),
        (Query, "EXPLAIN SELECT * FROM $r"),
        (Write, "INSERT INTO $r (id) VALUES (1)"),
        (Write, "UPDATE $r SET a = 1"),
        (Write, "DELETE FROM $r"),
        (Write, "TRUNCATE $r"),
        (Transaction, "COMMIT"),
        (Show, "DESCRIBE $r"),
        (Show, "SHOW INDEXES FROM $r"),
        (Schema, "DROP TABLE $r"),
        (Schema, "CREATE INDEX i ON $r (a)"),
        (Schema, "CREATE VIEW mine AS SELECT * FROM $r"),
        (Admin, "VACUUM $r"),
    ] {
        let sql = sql.replace("$r", rng.pick(&names));
        match prepare(&sql) {
            Ok(found) => assert!(
                found == kind && allowed.contains(&kind),
                "{what}: {sql} is {found:?}, allowed {allowed:?}"
            ),
            Err(error) if !allowed.contains(&kind) => {
                assert!(
                    // Some are refused for users whatever the host allows.
                    error.starts_with("this session does not allow")
                        || error.starts_with("access denied: a user cannot run"),
                    "{what}: {sql}: {error}"
                );
                totals.refused.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {}
        }
    }
    let token = CancelToken::new();
    token.cancel();
    for session in sessions.iter_mut() {
        session.set_allowed(&StatementKind::ALL);
        session.set_cancel_token(Some(token.clone()));
        let sql = format!("DELETE FROM {}", rng.pick(&names));
        for sql in [query, &sql] {
            let cancelled = session.execute(sql);
            assert!(
                matches!(cancelled, Err(fdb::Error::Cancelled)),
                "{what}: {sql}: {cancelled:?}"
            );
        }
        session.set_cancel_token(None);
    }
}

/// The user creates views of a query. Creating, reading and dropping them must not tell the
/// databases apart either, and the views show what the query returns.
fn compare_views(
    sessions: &mut [SqlSession; 2],
    query: &str,
    rows: Option<&Vec<String>>,
    what: &str,
    totals: &Totals,
) {
    for (kind, name) in [
        ("VIEW", "mine"),
        ("MATERIALIZED VIEW", "mine_m"),
        ("MATERIALIZED VIEW", "mine_a"),
    ] {
        let options = if name == "mine_a" { " IN MEMORY" } else { "" };
        let mut created = false;
        for sql in [
            format!("CREATE {kind} {name}{options} AS {query}"),
            format!("SELECT * FROM {name}"),
            format!("DROP {kind} {name}"),
        ] {
            let [a, b] = sessions.each_mut().map(|s| text(s.execute(&sql)));
            assert!(a == b, "{what}: {sql}\none   {a:?}\nother {b:?}");
            if sql.starts_with("CREATE") {
                created = a.is_ok();
            } else if let (true, true, Ok(found), Some(rows)) =
                (created, sql.starts_with("SELECT"), &a, rows)
            {
                assert_eq!(found[1..], rows[1..], "{what}: {sql} of {query}");
                totals.views.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// The rows of a snapshot or a change with their weights, by their text.
fn weighted(rows: &mut ViewRows) -> Result<BTreeMap<String, i64>, String> {
    let mut sum = BTreeMap::new();
    while let Some(batch) = rows.next_batch().map_err(|e| e.to_string())? {
        let mut values = Vec::new();
        batch.append_rows(&mut values).unwrap();
        for (i, row) in values.iter().enumerate() {
            let row: Vec<_> = row.iter().map(format_value).collect();
            let weight = batch.weights.as_ref().map_or(1, |w| w.value(i));
            *sum.entry(row.join("|")).or_default() += weight;
        }
    }
    sum.retain(|_, weight| *weight != 0);
    Ok(sum)
}

/// The user and its twin follow views of a query in both databases. All four readers must get the
/// same, and nothing if only hidden rows change.
fn compare_readers(
    world: &World,
    sessions: &mut [SqlSession; 2],
    rng: &mut Rng,
    query: &str,
    what: &str,
    totals: &Totals,
) {
    let mut views = Vec::new();
    for (name, options) in [
        ("r_m", ""),
        ("r_a", " IN MEMORY"),
        ("r_l", " REFRESH ASYNC"),
    ] {
        let sql = format!("CREATE MATERIALIZED VIEW {name}{options} AS {query}");
        let [a, b] = sessions.each_mut().map(|s| text(s.execute(&sql)));
        assert!(a == b, "{what}: {sql}\none   {a:?}\nother {b:?}");
        if a.is_ok() {
            views.push(name);
        }
    }
    let same = |found: Vec<Result<Vec<BTreeMap<String, i64>>, String>>, when: &str| {
        let equal = found.iter().all(|f| f == &found[0]);
        assert!(equal, "{what}: {when} of {query}\n{found:#?}");
        found.into_iter().next().unwrap()
    };
    let mut readers = Vec::new();
    for name in &views {
        let mut open = Vec::new();
        let mut rows = Vec::new();
        for db in &world.dbs {
            for user in ["u", "twin"] {
                let mut session = SqlSession::new(Arc::clone(db));
                session.set_user(Some(user)).unwrap();
                match session.open_view_cdc_reader_with_snapshot(name) {
                    Ok((reader, mut snapshot)) => {
                        open.push((db, reader));
                        rows.push(weighted(&mut snapshot).map(|rows| vec![rows]));
                    }
                    Err(error) => rows.push(Err(error.to_string())),
                }
            }
        }
        if let Ok(rows) = same(rows, "the snapshot") {
            readers.push((name, open, rows.into_iter().next().unwrap()));
        }
    }
    // The same in both databases, or a change of what is hidden in the copy. Each can uncover what was
    // hidden before: if a condition is `n < 5`, one row decides whether a group shows. Then the
    // databases may differ, so such changes are left out.
    enum Step {
        Insert(usize),
        Hidden,
        Delete(usize),
    }
    let delete = |id: usize| {
        let old = ["t0", "t1", "t2"].map(|table| format!("DELETE FROM {table} WHERE id = {id}"));
        old.join("; ")
    };
    let steps = [
        Step::Insert(7000),
        Step::Insert(7001),
        Step::Hidden,
        Step::Delete(7000),
        Step::Hidden,
        Step::Delete(7001),
    ];
    let later = [delete(7000), delete(7001)];
    let later = later.each_ref().map(String::as_str);
    for (step, change) in steps.iter().enumerate() {
        if readers.is_empty() {
            break;
        }
        let sql = match change {
            Step::Insert(id) => {
                let found = (0..20).find_map(|_| {
                    let new = ["t0", "t1", "t2"].map(|table| insert(rng, table, *id, false));
                    let sql = new.join("; ");
                    let changes = [&[sql.as_str()], &later[..]].concat();
                    let [a, b] = [0, 1].map(|side| world.visible_after(side, &changes));
                    (a == b).then_some(sql)
                });
                let Some(sql) = found else { continue };
                Some(sql)
            }
            Step::Hidden => None,
            Step::Delete(id) => Some(delete(*id)),
        };
        match &sql {
            Some(sql) => {
                let sql = format!("BEGIN; {sql}; COMMIT");
                let [a, b] = (world.dbs.each_ref())
                    .map(|db| SqlSession::new(Arc::clone(db)).execute_batch(&sql))
                    .map(|result| result.map(drop).map_err(|e| e.to_string()));
                assert!(a == b, "{what}: {sql}\none   {a:?}\nother {b:?}");
            }
            None => {
                // Every round needs other IDs.
                let ids = 10_000 + rng.below(1 << 40);
                world.change_hidden_rows(rng, 5, ids, &later);
            }
        }
        readers.retain_mut(|(name, open, sum)| {
            let changes = open.iter_mut().map(|(db, reader)| {
                let minute = Some(std::time::Duration::from_secs(60));
                // A view that has failed says so to its reader.
                let _ = db.wait_for_view_commit_ts(name, db.latest_commit_ts(), minute);
                let mut changes = Vec::new();
                while let Some(mut change) = reader.next_batch().map_err(|e| e.to_string())? {
                    changes.push(weighted(&mut change.rows)?);
                }
                Ok(changes)
            });
            let when = format!("step {step} for {name}");
            let Ok(changes) = same(changes.collect(), &when) else {
                return false;
            };
            assert!(
                sql.is_some() || changes.is_empty(),
                "{what}: {when}: {changes:?}"
            );
            totals
                .followed
                .fetch_add(changes.len() as u64, Ordering::Relaxed);
            for (row, weight) in changes.into_iter().flatten() {
                *sum.entry(row).or_default() += weight;
            }
            sum.retain(|_, weight| *weight != 0);
            true
        });
    }
    for (name, _, sum) in readers {
        let rows = rows_only(sessions[1].execute(&format!("SELECT * FROM {name}")));
        let sum = sum.into_iter();
        let mut sum: Vec<_> = sum
            .flat_map(|(row, weight)| std::iter::repeat_n(row, weight.try_into().unwrap()))
            .collect();
        sum.sort_unstable();
        assert_eq!(sum, rows, "{what}: {name} of {query}");
    }
    for name in views {
        for session in &mut *sessions {
            session
                .execute(&format!("DROP MATERIALIZED VIEW {name}"))
                .unwrap();
        }
    }
}

fn from_env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

/// Divide `all` among worlds and threads.
fn in_worlds(all: u64, per_world: u64, run: impl Fn(u64, u64, &Totals) + Sync) -> Totals {
    let next = AtomicU64::new(0);
    let totals = Totals::default();
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                loop {
                    let world = next.fetch_add(1, Ordering::Relaxed);
                    if world >= all.div_ceil(per_world) {
                        return;
                    }
                    run(world, per_world.min(all - world * per_world), &totals);
                }
            });
        }
    });
    totals
}

#[test]
fn a_user_cannot_tell_a_database_from_one_with_other_hidden_data() {
    let statements = from_env("FDB_PERMISSION_STATEMENTS", 3_000);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let worlds = statements.div_ceil(STATEMENTS_PER_WORLD);
    let totals = in_worlds(statements, STATEMENTS_PER_WORLD, |world, count, totals| {
        compare(first + world, count, totals)
    });
    let [
        count,
        rows,
        empty,
        errors,
        changes,
        views,
        followed,
        refused,
    ] = [
        &totals.statements,
        &totals.rows,
        &totals.empty,
        &totals.errors,
        &totals.changes,
        &totals.views,
        &totals.followed,
        &totals.refused,
    ]
    .map(|total| total.load(Ordering::Relaxed));
    println!(
        "seeds {first} to {}: {count} statements, {rows} with rows, {empty} without, {errors} \
         errors, {views} views, {followed} followed changes, {refused} refused, {changes} hidden \
         changes",
        first + worlds - 1
    );
    assert_eq!(count, statements);
    assert!(views * 10 > count, "too few views");
    assert!(followed * 10 > count, "too few changes of views");
    assert!(refused * 4 > count, "too few refused statements");
    // The comparison is worth nothing if there is nothing to find.
    assert!(rows * 3 > count, "too few statements return rows");
    assert!(changes > 5 * worlds, "too few hidden changes");
}

#[test]
fn a_user_cannot_tell_them_apart_with_deltas_either() {
    let deltas = from_env("FDB_PERMISSION_DELTAS", 3_000);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let worlds = deltas.div_ceil(DELTAS_PER_WORLD);
    let totals = in_worlds(deltas, DELTAS_PER_WORLD, |world, count, totals| {
        compare_deltas(first + world, count, totals)
    });
    let [count, applied, errors, changes] = [
        &totals.statements,
        &totals.rows,
        &totals.errors,
        &totals.changes,
    ]
    .map(|total| total.load(Ordering::Relaxed));
    println!(
        "seeds {first} to {}: {count} pairs of deltas, {applied} applied, {errors} errors, \
         {changes} hidden changes",
        first + worlds - 1
    );
    assert!(count * 10 > deltas * 9, "too few worlds with a target");
    assert!(applied * 8 > count, "too few deltas are applied");
    assert!(changes > 3 * worlds, "too few hidden changes");
}

#[test]
fn a_user_cannot_tell_them_apart_with_writes_either() {
    let writes = from_env("FDB_PERMISSION_WRITES", 2_000);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let worlds = writes.div_ceil(DELTAS_PER_WORLD);
    let totals = in_worlds(writes, DELTAS_PER_WORLD, |world, count, totals| {
        compare_writes(first + world, count, totals)
    });
    let [count, done, errors, changed, hidden, shown] = [
        &totals.statements,
        &totals.rows,
        &totals.errors,
        &totals.changed,
        &totals.changes,
        &totals.shown,
    ]
    .map(|total| total.load(Ordering::Relaxed));
    println!(
        "seeds {first} to {}: {count} pairs of writes, {done} statements done, {errors} errors, \
         {changed} pairs with changes, {hidden} hidden changes, {shown} comparisons ended early",
        first + worlds - 1
    );
    assert!(count * 10 > writes * 9, "too few worlds with a target");
    assert!(changed * 5 > count, "too few writes change something");
    assert!(hidden > 3 * worlds, "too few hidden changes");
    assert!(shown * 20 < count, "too many comparisons end early");
}

#[test]
fn sql_and_the_same_delta_agree() {
    let deltas = from_env("FDB_PERMISSION_DELTAS", 3_000);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let worlds = deltas.div_ceil(DELTAS_PER_WORLD);
    let totals = in_worlds(deltas, DELTAS_PER_WORLD, |world, count, totals| {
        compare_sql_with_deltas(first + world, count, totals)
    });
    let [count, applied, errors] = [&totals.statements, &totals.rows, &totals.errors]
        .map(|total| total.load(Ordering::Relaxed));
    println!(
        "seeds {first} to {}: {count} deltas, {applied} applied, {errors} errors",
        first + worlds - 1
    );
    assert!(count * 10 > deltas * 8, "too few worlds with a target");
    assert!(applied * 8 > count, "too few deltas are applied");
}

/// The columns that every relation of [`Shared`] has.
const SHARED: [(&str, Ty); 4] = [
    ("id", Ty::Int),
    ("a", Ty::Int),
    ("b", Ty::Int),
    ("c", Ty::Text),
];

/// Users with views over the views of others, and a model of who reads what.
struct Shared {
    db: TestDb,
    relations: Vec<SharedRelation>,
    /// The condition of each `SELECT` right, by user and relation.
    rights: BTreeMap<(&'static str, String), String>,
}

struct SharedRelation {
    name: String,
    materialized: bool,
    /// For a view: its creator, `None` for the host, what it reads, and its filter.
    view: Option<(Option<&'static str>, String, String)>,
}

/// The last one never creates anything, and the one before is dropped in the end.
const USERS: [&str; 4] = ["u", "maker", "deep", "guest"];

impl Shared {
    fn new(seed: u64, rng: &mut Rng) -> Self {
        let db = TestDb::new(&format!("compare_changes_{seed}"));
        for user in USERS {
            db.sql(&format!("CREATE USER {user}"));
        }
        let mut relations = Vec::new();
        for table in ["t0", "t1"] {
            db.sql(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, c VARCHAR)"
            ));
            for id in 0..20 {
                let row = SHARED[1..].iter().map(|c| literal(rng, c.0, c.1, false));
                let row: Vec<_> = row.collect();
                db.sql(&format!(
                    "INSERT INTO {table} VALUES ({id}, {})",
                    row.join(", ")
                ));
            }
            relations.push(SharedRelation {
                name: table.into(),
                materialized: false,
                view: None,
            });
        }
        for user in ["maker", "deep"] {
            db.sql(&format!("GRANT CREATE VIEW ON DATABASE TO {user}"));
        }
        let mut shared = Self {
            db,
            relations,
            rights: BTreeMap::new(),
        };
        for user in USERS {
            for table in ["t0", "t1"] {
                shared.grant(rng, user, table);
            }
        }
        for i in 0..7 {
            // Rather above the last ones, so that chains get long.
            let materialized = i == 6;
            // A materialized view cannot read an ordinary one.
            let usable = |r: &&SharedRelation| !materialized || r.view.is_none();
            let ordinary = shared.relations.iter().filter(usable);
            let sources: Vec<_> = ordinary.map(|r| r.name.clone()).collect();
            let from = rng.below(sources.len()).max(rng.below(sources.len()));
            let source = sources[from].clone();
            let creator = *rng.pick(&[None, Some("maker"), Some("deep")]);
            let filter = condition(rng, &SHARED, "");
            let name = format!("{}{i}", if materialized { "m" } else { "v" });
            if let Some(creator) = creator
                && !shared.rights.contains_key(&(creator, source.clone()))
            {
                shared.grant(rng, creator, &source);
            }
            let kind = if materialized {
                "MATERIALIZED VIEW"
            } else {
                "VIEW"
            };
            let mut session = shared.session(creator);
            let sql =
                format!("CREATE {kind} {name} AS SELECT id, a, b, c FROM {source} WHERE {filter}");
            session
                .execute(&sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            shared.relations.push(SharedRelation {
                name: name.clone(),
                materialized,
                view: Some((creator, source, filter)),
            });
            for user in USERS {
                if rng.percent(70) {
                    shared.grant(rng, user, &name);
                }
            }
        }
        shared
    }

    fn session(&self, user: Option<&str>) -> SqlSession {
        let mut session = SqlSession::new(Arc::clone(&self.db));
        session.set_user(user).unwrap();
        session
    }

    fn grant(&mut self, rng: &mut Rng, user: &'static str, relation: &str) {
        let condition = condition(rng, &SHARED, "");
        self.db.sql(&format!(
            "GRANT SELECT ON {relation} TO {user} WHERE {condition}"
        ));
        self.rights.insert((user, relation.into()), condition);
    }

    fn relation(&self, name: &str) -> &SharedRelation {
        self.relations.iter().find(|r| r.name == name).unwrap()
    }

    /// What `user` reads of a relation, as a query of the host over the tables. `None` if it or the
    /// creator of a view below has no right anymore.
    fn truth(&self, user: Option<&'static str>, name: &str) -> Option<String> {
        let relation = self.relation(name);
        let rows = match &relation.view {
            None => format!("SELECT id, a, b, c FROM {name}"),
            Some((creator, source, filter)) => {
                let below = self.truth(*creator, source)?;
                format!("SELECT id, a, b, c FROM ({below}) AS x WHERE {filter}")
            }
        };
        let creator = relation.view.as_ref().and_then(|view| view.0);
        match user {
            Some(user) if creator != Some(user) => {
                let right = self.rights.get(&(user, name.into()))?;
                Some(format!(
                    "SELECT id, a, b, c FROM ({rows}) AS y WHERE {right}"
                ))
            }
            _ => Some(rows),
        }
    }

    /// The users whose rights decide what `user` reads of a relation. A materialized view does not
    /// depend on those of its creator: if they change what it contains, it is dropped.
    fn users_of(&self, user: Option<&'static str>, name: &str) -> BTreeSet<&'static str> {
        let mut users = BTreeSet::from_iter(user);
        let relation = self.relation(name);
        if let Some((creator, source, _)) = &relation.view
            && !relation.materialized
        {
            users.extend(self.users_of(*creator, source));
        }
        users
    }

    /// Change the rights of one user to one relation, which are returned if something has really
    /// changed.
    fn change(&mut self, rng: &mut Rng) -> (String, Option<(&'static str, String)>) {
        let user = *rng.pick(&USERS);
        let relation = self.relations[rng.below(self.relations.len())].name.clone();
        let key = (user, relation.clone());
        let held = self.rights.get(&key).cloned();
        match (rng.below(6), held) {
            (0, Some(condition)) => {
                let same = format!("GRANT SELECT ON {relation} TO {user} WHERE {condition}");
                self.db.sql(&same);
                (same, None)
            }
            (1, Some(_)) => {
                self.db
                    .sql(&format!("REVOKE SELECT ON {relation} FROM {user}"));
                self.rights.remove(&key);
                (format!("REVOKE {relation} FROM {user}"), Some(key))
            }
            (2, _) => {
                self.db
                    .sql("CREATE USER new; GRANT SELECT ON t0 TO new; DROP USER new");
                ("a new user came and went".into(), None)
            }
            (_, held) => {
                self.grant(rng, user, &relation);
                let changed = held.as_ref() != self.rights.get(&key);
                (
                    format!("GRANT {relation} TO {user}"),
                    changed.then_some(key),
                )
            }
        }
    }

    /// Forget the materialized views that `changed` must have dropped.
    fn forget_dropped(&mut self, what: &str, changed: Option<&(&'static str, String)>) {
        let db = &self.db;
        self.relations.retain(|r| {
            let Some((creator, source, _)) = r.view.as_ref().filter(|_| r.materialized) else {
                return true;
            };
            let gone = changed
                .is_some_and(|(user, relation)| *creator == Some(*user) && relation == source);
            assert_eq!(gone, db.get_view(&r.name).is_none(), "{what}: {}", r.name);
            !gone
        });
        let left: BTreeSet<_> = self.relations.iter().map(|r| r.name.clone()).collect();
        self.rights
            .retain(|(_, relation), _| left.contains(relation));
    }
}

/// Returns how many statements and streams went on after a change, and how many ended.
fn compare_changes(seed: u64, changes: u64) -> [u64; 2] {
    let rng = &mut Rng::new(seed);
    let mut shared = Shared::new(seed, rng);
    let mut host = shared.session(None);
    let mut counts = [0; 2];
    // The last change drops a user.
    for i in 0..=changes {
        let mut open = Vec::new();
        for _ in 0..8 {
            let user = *rng.pick(&[None, Some("u"), Some("maker"), Some("deep"), Some("guest")]);
            let relation = shared.relations[rng.below(shared.relations.len())]
                .name
                .clone();
            let Some(truth) = shared.truth(user, &relation) else {
                let mut session = shared.session(user);
                let sql = format!("SELECT * FROM {relation}");
                assert!(
                    session.execute(&sql).is_err(),
                    "seed {seed}: {user:?}: {sql}"
                );
                continue;
            };
            let session = shared.session(user);
            let sql =
                format!("SELECT id, a, b, c, g FROM {relation}, generate_series(1, 200) AS g");
            let statement = session.prepare(&sql).unwrap();
            let rows = rows_only(host.execute(&truth)).len() * 200;
            let users = shared.users_of(user, &relation);
            open.push((session, statement, sql, rows, users, relation));
        }
        let mut streams = Vec::new();
        for (session, statement, _, _, _, _) in &open {
            let mut stream = session.execute_prepared_stream(statement, &[]).unwrap();
            let mut rows = 0;
            // Some have started.
            if rng.percent(50) {
                rows += stream.next().map_or(0, |b| b.unwrap().batch.num_rows());
            }
            streams.push((stream, rows));
        }
        let (what, changed) = match i == changes {
            false => shared.change(rng),
            true => {
                shared.db.sql("DROP USER guest");
                ("DROP USER guest".into(), Some(("guest", String::new())))
            }
        };
        let what = format!("seed {seed}, change {i}: {what}");
        shared.forget_dropped(&what, changed.as_ref());
        // Whether something for these users ends, which reads this relation.
        let ends = |users: &BTreeSet<&str>, relation: &str| {
            (changed.as_ref()).is_some_and(|(user, _)| users.contains(user))
                || !shared.relations.iter().any(|r| r.name == relation)
        };
        for ((stream, mut rows), (_, _, sql, all, users, relation)) in
            streams.into_iter().zip(&open)
        {
            let ends = ends(users, relation);
            let mut failed = false;
            for batch in stream {
                match batch {
                    // Whoever got everything before may still see the end.
                    Ok(batch) => {
                        assert!(!ends, "{what}: rows of {sql} after it");
                        rows += batch.batch.num_rows();
                    }
                    Err(error) => {
                        assert!(ends, "{what}: {sql}: {error}");
                        failed = true;
                    }
                }
            }
            assert!(
                failed || rows == *all,
                "{what}: {rows} of {all} rows of {sql}"
            );
            counts[usize::from(ends)] += 1;
        }
        for (session, statement, sql, all, users, relation) in &mut open {
            let ends = ends(users, relation);
            match session.execute_prepared(statement, &[]) {
                Ok(SqlResult::Query { rows, .. }) => {
                    assert!(!ends, "{what}: {sql} still runs");
                    assert_eq!(rows.len(), *all, "{what}: {sql}");
                }
                Ok(other) => panic!("{what}: {other:?}"),
                Err(error) => assert!(ends, "{what}: {sql}: {error}"),
            }
            counts[usize::from(ends)] += 1;
            // Prepared again, it shows exactly what the new rights say.
            if !shared.relations.iter().any(|r| r.name == *relation) {
                continue;
            }
            let user = USERS.into_iter().find(|user| session.user() == Some(user));
            let user = user.filter(|_| i < changes || session.user() != Some("guest"));
            if user.is_none() && session.user().is_some() {
                continue;
            }
            let found = text(session.execute(&format!("SELECT * FROM {relation}")));
            match shared.truth(user, relation) {
                Some(truth) => assert_eq!(
                    found.map(|mut lines| lines.split_off(1)),
                    Ok(rows_only(host.execute(&truth))),
                    "{what}: {user:?} reads {relation} as {truth}"
                ),
                None => assert!(found.is_err(), "{what}: {user:?} still reads {relation}"),
            }
        }
    }
    counts
}

#[test]
fn a_change_of_rights_ends_what_depends_on_them_and_nothing_else() {
    const PER_WORLD: u64 = 20;
    let changes = from_env("FDB_PERMISSION_CHANGES", 400);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let (went_on, ended) = (AtomicU64::new(0), AtomicU64::new(0));
    in_worlds(changes, PER_WORLD, |world, count, _| {
        let [on, end] = compare_changes(first + world, count);
        went_on.fetch_add(on, Ordering::Relaxed);
        ended.fetch_add(end, Ordering::Relaxed);
    });
    let (went_on, ended) = (went_on.into_inner(), ended.into_inner());
    println!("{changes} changes: {ended} statements and streams ended, {went_on} went on");
    assert!(ended > changes && went_on > changes, "too few statements");
}
