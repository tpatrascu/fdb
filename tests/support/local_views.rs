//! Queries of every kind that a `LocalView` can keep up to date, and tables for them.

use std::collections::BTreeMap;
use std::sync::Arc;

use fdb::sql::types::append_record_batch_rows;
use fdb::{
    CdcEntry, CdcReader, ColumnDef, DataType, Database, ExecBatch, Result, RowTuple, SqlResult,
    SqlSession, TableId, Value, values_to_tuple,
};
use fdb_query::local::{LocalChanges, LocalLimits, LocalQuery, LocalTable, LocalView};

/// A query with `$1`, `$2` and so on.
pub struct Query {
    pub name: String,
    pub sql: String,
    pub parameters: Vec<(DataType, Value)>,
}

impl Query {
    pub fn plain(name: &str, sql: &str) -> Self {
        Self::with(name, sql, &[])
    }

    fn with(name: &str, sql: &str, parameters: &[(DataType, Value)]) -> Self {
        Self {
            name: name.into(),
            sql: sql.into(),
            parameters: parameters.to_vec(),
        }
    }

    pub fn types(&self) -> Vec<DataType> {
        self.parameters.iter().map(|(ty, _)| *ty).collect()
    }

    pub fn values(&self) -> Vec<Value> {
        self.parameters.iter().map(|(_, v)| v.clone()).collect()
    }

    /// The query with its values written into it, because views of `fdb` take no parameters.
    pub fn written(&self) -> String {
        let mut sql = self.sql.clone();
        for (number, (data_type, value)) in (1..).zip(&self.parameters) {
            let value = match value {
                Value::Null => "NULL".into(),
                Value::Int64(value) => value.to_string(),
                Value::Float64(value) => format!("'{value:?}'"),
                Value::VarChar(value) => format!("'{value}'"),
                other => panic!("{other:?}"),
            };
            let name = match data_type {
                DataType::Int64 => "BIGINT",
                DataType::Float64 => "DOUBLE",
                DataType::VarChar => "VARCHAR",
                other => panic!("{other:?}"),
            };
            sql = sql.replace(&format!("${number}"), &format!("CAST({value} AS {name})"));
        }
        sql
    }
}

pub const SCHEMA: &str = "CREATE TABLE t (id BIGINT NOT NULL, g BIGINT NOT NULL, n BIGINT, \
     x DOUBLE, s VARCHAR, tags VARCHAR[]); \
     CREATE TABLE u (g BIGINT NOT NULL, name VARCHAR)";

/// The tables of [`SCHEMA`].
pub fn tables() -> [LocalTable; 2] {
    let texts = DataType::list_of(DataType::VarChar).unwrap();
    [
        LocalTable::new(
            "t",
            vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("g", DataType::Int64, false),
                ColumnDef::new("n", DataType::Int64, true),
                ColumnDef::new("x", DataType::Float64, true),
                ColumnDef::new("s", DataType::VarChar, true),
                ColumnDef::new("tags", texts, true),
            ],
        ),
        LocalTable::new(
            "u",
            vec![
                ColumnDef::new("g", DataType::Int64, false),
                ColumnDef::new("name", DataType::VarChar, true),
            ],
        ),
    ]
}

/// One query for each kind of operator, and one for each place where a parameter can be.
pub fn kinds() -> Vec<Query> {
    let (plain, with) = (Query::plain, Query::with);
    let int = |value| (DataType::Int64, Value::Int64(value));
    let text = |value: &str| (DataType::VarChar, Value::VarChar(value.into()));
    vec![
        plain(
            "filter",
            "SELECT id, s FROM t WHERE s ILIKE '%b%' AND n > 1",
        ),
        plain("copy", "SELECT * FROM t"),
        plain(
            "expressions",
            "SELECT id + 1 AS next, UPPER(s) AS up, tags, COALESCE(n, -1) AS n, \
             CASE WHEN x > 0 THEN 'more' WHEN x IS NULL THEN 'none' ELSE 'less' END AS c FROM t",
        ),
        plain(
            "sums",
            "SELECT g, COUNT(*) AS c, SUM(n) AS s, AVG(x) AS a FROM t GROUP BY g",
        ),
        plain(
            "sums over NULL",
            "SELECT n, s, COUNT(x) AS c, SUM(x) AS x FROM t GROUP BY n, s HAVING COUNT(*) < 9",
        ),
        plain(
            "extremes",
            "SELECT g, MIN(s) AS lo, MAX(x) AS hi, COUNT(DISTINCT n) AS d FROM t GROUP BY g",
        ),
        plain("total", "SELECT COUNT(*) AS c, SUM(n) AS s FROM t"),
        plain("join", "SELECT t.id, u.name FROM t JOIN u ON u.g = t.g"),
        plain(
            "join over NULL",
            "SELECT t.id, u.g FROM t JOIN u ON u.name = t.s",
        ),
        plain(
            "outer join",
            "SELECT t.id, u.g, u.name FROM t LEFT JOIN u ON u.g = t.g AND t.n > 1",
        ),
        plain(
            "full join",
            "SELECT t.id, u.name FROM t FULL JOIN u ON u.g = t.n",
        ),
        plain("semi join", "SELECT id FROM t WHERE g IN (SELECT g FROM u)"),
        plain(
            "NOT IN",
            "SELECT id FROM t WHERE n NOT IN (SELECT g FROM u)",
        ),
        plain(
            "anti join",
            "SELECT id, tags FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.g = t.g)",
        ),
        plain("distinct", "SELECT DISTINCT g, n FROM t"),
        plain(
            "union",
            "SELECT g AS x FROM t UNION ALL SELECT g FROM u UNION ALL SELECT 7",
        ),
        plain("except", "SELECT n FROM t EXCEPT SELECT g FROM u"),
        plain(
            "intersect",
            "SELECT s FROM t INTERSECT ALL SELECT name FROM u",
        ),
        plain(
            "limit",
            "SELECT id, s FROM t ORDER BY n DESC, id LIMIT 5 OFFSET 2",
        ),
        plain(
            "limit per group",
            "SELECT u.g, q.id FROM u CROSS JOIN LATERAL \
             (SELECT id FROM t WHERE t.g = u.g ORDER BY x, id LIMIT 2) q",
        ),
        plain(
            "distinct on",
            "SELECT DISTINCT ON (g) g, id, s FROM t ORDER BY g, id DESC",
        ),
        plain(
            "window",
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS r, \
             SUM(n) OVER (PARTITION BY g ORDER BY id ROWS 2 PRECEDING) AS s, \
             LAG(s) OVER (ORDER BY id) AS l FROM t",
        ),
        plain(
            "recursion",
            "WITH RECURSIVE r(x) AS (SELECT g FROM u UNION \
             SELECT t.n FROM t JOIN r ON t.g = r.x) SELECT x FROM r",
        ),
        plain("arrays", "SELECT id, a.y FROM t, UNNEST(tags) AS a(y)"),
        with(
            "search",
            "SELECT id, s FROM t WHERE s ILIKE '%' || $1 || '%'",
            &[text("b")],
        ),
        with(
            "NULL as a parameter",
            "SELECT id, $1 AS p FROM t WHERE n = $1 OR $1 IS NULL AND g < $2",
            &[(DataType::Int64, Value::Null), int(4)],
        ),
        with(
            "sums with parameters",
            "SELECT g % $1 AS k, SUM(x * $2) AS s, COUNT(*) FILTER (WHERE n > $3) AS c \
             FROM t GROUP BY g % $1 HAVING COUNT(*) > $3",
            &[int(3), (DataType::Float64, Value::Float64(0.5)), int(1)],
        ),
        with(
            "join with parameters",
            "SELECT t.id, u.name FROM t LEFT JOIN u ON u.g = t.g + $1 AND u.name <> $2",
            &[int(1), text("B")],
        ),
        with(
            "limit with parameters",
            "SELECT id, n FROM t ORDER BY x DESC, id LIMIT $1 OFFSET $2",
            &[int(4), int(1)],
        ),
        with(
            "window with parameters",
            "SELECT id, LAG(n, 1, $1) OVER (PARTITION BY g % $2 ORDER BY id) AS l FROM t",
            &[int(-1), int(2)],
        ),
        with(
            "recursion with parameters",
            "WITH RECURSIVE r(x, d) AS (SELECT $1, 0 UNION SELECT t.n, r.d + 1 \
             FROM t JOIN r ON t.g = r.x WHERE r.d < $2) SELECT x, d FROM r",
            &[int(1), int(4)],
        ),
    ]
}

/// Numbers that look random and are the same in every run.
pub struct Random(pub u64);

impl Random {
    pub fn below(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % below
    }

    /// The values of a new row of `t`, as SQL.
    pub fn row_of_t(&mut self, id: u64) -> String {
        let g = self.below(6);
        let n = ["NULL", "0", "1", "2", "3", "4"][self.below(6) as usize];
        let x = ["NULL", "0.0", "'-0.0'", "'NaN'", "0.1", "-2.5", "1e300"][self.below(7) as usize];
        let s = self.text();
        let tags = match self.below(4) {
            0 => "NULL".to_owned(),
            1 => "CAST(ARRAY[] AS VARCHAR[])".into(),
            2 => format!("ARRAY[{}, 'a']", self.text()),
            _ => format!("ARRAY['x', {}, NULL]", self.text()),
        };
        format!("({id}, {g}, {n}, CAST({x} AS DOUBLE), {s}, {tags})")
    }

    pub fn row_of_u(&mut self) -> String {
        format!("({}, {})", self.below(8), self.text())
    }

    /// Some are longer than what a view of Arrow has inline.
    pub fn text(&mut self) -> String {
        match self.below(6) {
            0 => "NULL".into(),
            1..=2 => format!("'a longer text with number {}'", self.below(5)),
            _ => ["''", "'abc'", "'B'"][self.below(3) as usize].into(),
        }
    }
}

/// Call `add` for each row and its weight.
pub fn for_each_row(rows: &LocalChanges, mut add: impl FnMut(&[Value], i64)) -> Result<()> {
    for batch in rows.batches()? {
        for_each_weighted(&batch?, &mut add)?;
    }
    Ok(())
}

pub fn for_each_weighted(batch: &ExecBatch, add: &mut impl FnMut(&[Value], i64)) -> Result<()> {
    let mut rows = Vec::new();
    append_record_batch_rows(&batch.batch, &mut rows)?;
    let weights = batch.weights_slice();
    for (at, row) in rows.iter().enumerate() {
        add(row, weights.map_or(1, |weights| weights[at]));
    }
    Ok(())
}

/// Rows with the number of times that they occur.
pub type Bag = BTreeMap<RowTuple, i64>;

pub fn add(bag: &mut Bag, row: &[Value], weight: i64) {
    let key = values_to_tuple(row);
    let count = bag.entry(key.clone()).or_default();
    *count = count.checked_add(weight).unwrap();
    if *count == 0 {
        bag.remove(&key);
    }
}

/// The tables of a database, declared for views without one.
pub fn tables_of(db: &Database) -> Vec<LocalTable> {
    let names = db.list_tables().into_iter();
    let tables = names.map(|name| {
        let id = db.table_id(&name).unwrap();
        LocalTable::new(name, db.table_schema(id).unwrap().columns)
    });
    tables.collect()
}

/// The changes of the tables in each new commit of a database, as an app gets them.
pub struct Commits {
    reader: CdcReader,
    names: BTreeMap<TableId, String>,
}

/// The table and its changed rows with weights.
pub type Commit = Vec<(String, ExecBatch)>;

impl Commits {
    /// Begins after the present commit.
    pub fn new(db: &Database) -> Self {
        let names = db.list_tables().into_iter();
        let names: BTreeMap<_, _> = names
            .map(|name| (db.table_id(&name).unwrap(), name))
            .collect();
        let tables = names.keys().copied().collect();
        let from = db.latest_commit_ts() + 1;
        let reader = db.open_cdc_reader(from, Some(tables)).unwrap();
        Self { reader, names }
    }

    pub fn next(&mut self) -> Vec<Commit> {
        let mut commits = Vec::new();
        while let Some(batch) = self.reader.next_batch().unwrap() {
            let entries = batch.entries.into_iter().map(|entry| match entry {
                CdcEntry::ZSetDelta {
                    table_id, delta, ..
                } => (self.names[&table_id].clone(), delta),
                other => panic!("{other:?}"),
            });
            commits.push(entries.collect());
        }
        commits
    }
}

/// A view without a database that gets the commits of one.
pub struct Follower {
    view: LocalView,
    /// What the first contents and all changes that the view returned add up to.
    state: Bag,
}

impl Follower {
    /// Create the view from the present rows of `db`.
    pub fn create(db: &Arc<Database>, query: &Query, limits: LocalLimits) -> Result<Self> {
        let tables = tables_of(db);
        let checked = LocalQuery::new(&tables, &query.types(), &query.sql, None)?;
        let mut session = SqlSession::new(Arc::clone(db));
        let view = LocalView::create(&checked, &query.values(), limits, |name, add| {
            let table = tables.iter().find(|table| table.name() == name).unwrap();
            match session.execute(&format!("SELECT * FROM {name}"))? {
                SqlResult::Query { rows, .. } => add(table.batch(rows)?),
                other => panic!("{other:?}"),
            }
        })?;
        let mut state = Bag::new();
        for_each_row(&view.rows(), |row, weight| add(&mut state, row, weight))?;
        Ok(Self { view, state })
    }

    /// Returns whether the result changed.
    pub fn follow(&mut self, commit: &Commit) -> Result<bool> {
        let changes = commit.iter().map(|(name, rows)| (&**name, rows.clone()));
        let changes = self.view.apply(&changes.collect::<Vec<_>>())?;
        for_each_row(&changes, |row, weight| add(&mut self.state, row, weight))?;
        Ok(!changes.is_empty()?)
    }

    /// Both the contents and the sum of all changes are `expected`.
    pub fn check(&self, expected: &Bag, what: &str) {
        let mut contents = Bag::new();
        for_each_row(&self.view.rows(), |row, weight| {
            assert!(weight > 0, "{what}: {row:?} occurs {weight} times");
            add(&mut contents, row, weight);
        })
        .unwrap();
        assert!(contents == *expected, "contents of a local view, {what}");
        assert!(self.state == *expected, "changes of a local view, {what}");
    }
}
