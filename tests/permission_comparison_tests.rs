//! The comparison of two databases (§12 of the specification for users and permissions).
//!
//! Every world has random tables, views and rights for a user. Its second database is a copy in
//! which only things differ that this user cannot read. Every random statement of the user must
//! then return the same rows or the same error in both, with and without the optimizer.
//!
//! `FDB_PERMISSION_STATEMENTS` sets the number of statements and `FDB_PERMISSION_SEED` the first
//! seed. A failure names the seed of its world.

mod support;

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use fdb::sql::types::format_value;
use fdb::{SqlResult, SqlSession, Value};
use support::*;

const STATEMENTS_PER_WORLD: u64 = 250;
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
}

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
}

impl World {
    /// Also returns how many changes the copy has.
    fn new(seed: u64) -> (Self, u64) {
        let rng = &mut Rng::new(seed);
        let relations = relations(rng);
        let mut setup = String::from("CREATE USER u;\n");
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
        }
        let dbs = ["a", "b"].map(|side| {
            let db = TestDb::new(&format!("compare_{seed}_{side}"));
            db.sql(&setup);
            db
        });
        let mut world = Self {
            relations,
            dbs,
            invisible: Vec::new(),
            bad_text: false,
        };
        let changes = world.change_what_is_hidden(rng);
        world.find_invisible();
        (world, changes)
    }

    fn visible(&self, host: &mut SqlSession) -> Vec<Vec<String>> {
        let truths = self.relations.iter().filter_map(Relation::truth);
        truths.map(|sql| rows_only(host.execute(&sql))).collect()
    }

    /// Try random changes of the copy and keep those that the user cannot notice.
    fn change_what_is_hidden(&self, rng: &mut Rng) -> u64 {
        let mut host = SqlSession::new(Arc::clone(&self.dbs[1]));
        let expected = self.visible(&mut host);
        let mut kept = 0;
        for i in 0..60 {
            let table = format!("t{}", rng.below(3));
            let sql = match rng.below(6) {
                0 => format!("DELETE FROM {table} WHERE id = {}", rng.below(30)),
                1 | 2 => insert(rng, &table, 100 + i, true),
                _ => {
                    let (name, ty) = *rng.pick(&TABLE[1..]);
                    let value = literal(rng, name, ty, true);
                    let id = rng.below(30);
                    format!("UPDATE {table} SET {name} = {value} WHERE id = {id}")
                }
            };
            host.execute("BEGIN").unwrap();
            let changed = host.execute(&sql).unwrap() != SqlResult::Mutation { rows_affected: 0 };
            if changed && self.visible(&mut host) == expected {
                host.execute("COMMIT").unwrap();
                kept += 1;
            } else {
                host.execute("ROLLBACK").unwrap();
            }
        }
        // Relations and indexes that the user does not see.
        host.execute_batch(
            "CREATE TABLE secret (x BIGINT); CREATE VIEW v_secret AS SELECT x FROM secret",
        )
        .unwrap();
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
            0 if world.invisible.len() == SECRETS.len() && !column.starts_with("w.") => {
                format!("({column} + 9223372036854775030)")
            }
            1 => format!("(10 % ({column} - {secret}))"),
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
                match self.rng.below(5) {
                    0 => "SHOW TABLES".into(),
                    1 => "SHOW INDEXES".into(),
                    2 => format!("SHOW INDEXES ON {name}"),
                    3 => format!("DESCRIBE {}", relation.name),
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
}

fn compare(seed: u64, statements: u64, totals: &Totals) {
    let (world, changes) = World::new(seed);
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
    }
}

fn from_env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

#[test]
fn a_user_cannot_tell_a_database_from_one_with_other_hidden_data() {
    let statements = from_env("FDB_PERMISSION_STATEMENTS", 3_000);
    let first = from_env("FDB_PERMISSION_SEED", 1);
    let worlds = statements.div_ceil(STATEMENTS_PER_WORLD);
    let next = AtomicU64::new(0);
    let totals = Totals::default();
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                loop {
                    let world = next.fetch_add(1, Ordering::Relaxed);
                    if world >= worlds {
                        return;
                    }
                    let count = STATEMENTS_PER_WORLD.min(statements - world * STATEMENTS_PER_WORLD);
                    compare(first + world, count, &totals);
                }
            });
        }
    });
    let [count, rows, empty, errors, changes] = [
        &totals.statements,
        &totals.rows,
        &totals.empty,
        &totals.errors,
        &totals.changes,
    ]
    .map(|total| total.load(Ordering::Relaxed));
    println!(
        "seeds {first} to {}: {count} statements, {rows} with rows, {empty} without, {errors} \
         errors, {changes} hidden changes",
        first + worlds - 1
    );
    assert_eq!(count, statements);
    // The comparison is worth nothing if there is nothing to find.
    assert!(rows * 3 > count, "too few statements return rows");
    assert!(changes > 5 * worlds, "too few hidden changes");
}
