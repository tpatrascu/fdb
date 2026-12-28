//! `$1` in a [`LocalQuery`].

use super::*;
use crate::types::ScalarType;

const LIMITS: LocalLimits = LocalLimits {
    memory_bytes: 8 * MIB,
    cancel: None,
};

fn list(elem: ScalarType, values: Vec<Value>) -> Value {
    Value::List {
        elem,
        depth: std::num::NonZeroU8::MIN,
        values,
    }
}

fn texts() -> DataType {
    DataType::list_of(DataType::VarChar).unwrap()
}

fn sql_type(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Bool => "BOOLEAN",
        DataType::Int32 => "INTEGER",
        DataType::Int64 => "BIGINT",
        DataType::Float64 => "DOUBLE",
        DataType::VarChar => "VARCHAR",
        other if other == texts() => "VARCHAR[]",
        other => panic!("{other:?}"),
    }
}

/// `sql` with the values written into it.
fn written(sql: &str, types: &[DataType], values: &[Value]) -> String {
    fn plain(value: &Value) -> String {
        match value {
            Value::Null => "NULL".into(),
            Value::Bool(value) => value.to_string(),
            Value::Int32(value) => value.to_string(),
            Value::Int64(value) => value.to_string(),
            Value::Float64(value) => format!("'{value:?}'"),
            Value::VarChar(value) => format!("'{value}'"),
            Value::List { values, .. } => {
                let values: Vec<_> = values.iter().map(plain).collect();
                format!("ARRAY[{}]", values.join(", "))
            }
            other => panic!("{other:?}"),
        }
    }
    let mut sql = sql.to_owned();
    for (number, (&data_type, value)) in (1..).zip(types.iter().zip(values)) {
        let value = format!("CAST({} AS {})", plain(value), sql_type(data_type));
        sql = sql.replace(&format!("${number}"), &value);
    }
    sql
}

#[test]
fn a_parameter_acts_like_its_value_at_every_place() {
    use DataType::{Bool, Float64, Int32, Int64, VarChar};
    let cases: &[(&str, Vec<DataType>, Vec<Row>)] = &[
        (
            "SELECT id, s FROM t WHERE s ILIKE '%' || $1 || '%'",
            vec![VarChar],
            vec![vec![text("b")], vec![text("")], vec![Value::Null]],
        ),
        (
            "SELECT id, $2 AS p, n + $1 AS m, $1 AS q FROM t WHERE $1 IS NULL OR g = $1",
            vec![Int64, Float64],
            vec![
                vec![int(3), Value::Float64(0.5)],
                vec![Value::Null, Value::Float64(f64::NAN)],
                vec![int(-1), Value::Null],
            ],
        ),
        (
            "SELECT id FROM t ORDER BY id DESC LIMIT $1 OFFSET $2",
            vec![Int64, Int32],
            vec![
                vec![int(5), Value::Int32(2)],
                vec![int(0), Value::Int32(0)],
                vec![int(1000), Value::Int32(1)],
            ],
        ),
        (
            "SELECT t.id, u.name FROM t LEFT JOIN u ON u.g = t.g AND u.name <> $1 WHERE t.g < $2",
            vec![VarChar, Int64],
            vec![vec![text("abc"), int(4)], vec![Value::Null, int(4)]],
        ),
        (
            "SELECT g % $1 AS k, COUNT(*) FILTER (WHERE n > $2) AS c, SUM(n * $2) AS s, \
             MAX($1) AS m FROM t GROUP BY g % $1 HAVING COUNT(*) > $2",
            vec![Int64, Int64],
            vec![vec![int(2), int(1)], vec![Value::Null, int(0)]],
        ),
        (
            "SELECT g, x FROM t, UNNEST(tags || $1) AS a(x) WHERE x = ANY($1) OR $2",
            vec![texts(), Bool],
            vec![
                vec![
                    list(ScalarType::VarChar, vec![text("abc"), Value::Null]),
                    Value::Bool(false),
                ],
                vec![list(ScalarType::VarChar, vec![]), Value::Bool(true)],
                vec![Value::Null, Value::Null],
            ],
        ),
        (
            "SELECT g AS x FROM t WHERE $1 UNION ALL SELECT $2 EXCEPT SELECT g FROM u WHERE g = $2",
            vec![Bool, Int64],
            vec![
                vec![Value::Bool(true), int(9)],
                vec![Value::Bool(false), int(2)],
                vec![Value::Null, Value::Null],
            ],
        ),
        (
            "SELECT g AS x FROM t UNION SELECT g FROM u ORDER BY (x + $1) % 3, x LIMIT 3",
            vec![Int64],
            vec![vec![int(1)], vec![int(2)], vec![Value::Null]],
        ),
        (
            "WITH RECURSIVE r(x, d) AS (SELECT $1, 0 UNION SELECT t.n, r.d + 1 FROM t \
             JOIN r ON t.g = r.x WHERE r.d < $2 AND ($3 OR t.n > 1)) SELECT x, d FROM r",
            vec![Int64, Int64, Bool],
            vec![
                vec![int(1), int(3), Value::Bool(true)],
                vec![int(1), int(3), Value::Bool(false)],
                vec![int(2), int(0), Value::Null],
                vec![Value::Null, int(3), Value::Bool(true)],
            ],
        ),
        (
            "SELECT id, SUM(n) OVER (PARTITION BY g ORDER BY $1 RANGE 1 PRECEDING) AS s, \
             COUNT(*) OVER (PARTITION BY $1 = g ORDER BY id) AS c, \
             LAG(n, 1, $1) OVER (ORDER BY id) AS l FROM t",
            vec![Int64],
            vec![vec![int(3)], vec![Value::Null]],
        ),
        (
            "SELECT DISTINCT ON (g % $1) g, id FROM t ORDER BY g % $1, id",
            vec![Int64],
            vec![vec![int(2)], vec![int(1)]],
        ),
        (
            "SELECT id FROM t WHERE g IN (SELECT g FROM u WHERE name = $1 OR $2 IS NULL) \
             AND NOT EXISTS (SELECT 1 FROM u WHERE u.g = t.g + $2)",
            vec![VarChar, Int64],
            vec![vec![text("abc"), int(1)], vec![text("abc"), Value::Null]],
        ),
        (
            "SELECT t.id, x.name FROM t CROSS JOIN LATERAL (SELECT name FROM u WHERE u.g = t.g \
             ORDER BY name LIMIT $1) x",
            vec![Int64],
            vec![vec![int(1)], vec![int(2)]],
        ),
        (
            "SELECT id, ARRAY[$1, n] AS a, CASE WHEN $2 THEN n ELSE $1 END AS c, x FROM t, \
             GENERATE_SERIES(CAST(1 AS BIGINT), $1) AS a(x) WHERE id IN ($1, 2, 3)",
            vec![Int64, Bool],
            vec![
                vec![int(4), Value::Bool(true)],
                vec![int(2), Value::Null],
                vec![int(0), Value::Bool(false)],
            ],
        ),
        // Parameters that nothing reads.
        ("SELECT id FROM t", vec![Int64], vec![vec![Value::Null]]),
    ];
    for (seed, (sql, types, values)) in (1..).zip(cases) {
        let query = LocalQuery::new(&[t(), u()], types, sql, None);
        // One query is enough for all values.
        let query = query.unwrap_or_else(|e| panic!("{sql}: {e}"));
        for values in values {
            let written = written(sql, types, values);
            let mut tables = Tables2::new(0x1234_5678 * seed, 30);
            let view = tables.load_query(&query, values, LIMITS);
            let mut view = view.unwrap_or_else(|e| panic!("{written}: {e}"));
            assert_eq!(sorted(&view.rows()), tables.run(&written), "{written}");
            for _ in 0..10 {
                view.apply(&tables.change(6)).unwrap();
                assert_eq!(sorted(&view.rows()), tables.run(&written), "{written}");
            }
            assert_eq!(view.columns(), query.columns());
        }
    }
}

#[test]
fn a_parameter_is_never_the_position_of_a_column() {
    let types = [DataType::Int64];
    let tables = Tables2::new(9, 40);
    let rows = |params: &[DataType], values: &[Value], sql: &str| {
        let query = LocalQuery::new(&[t(), u()], params, sql, None).unwrap();
        sorted(&tables.load_query(&query, values, LIMITS).unwrap().rows())
    };
    // The second column goes down when the first goes up, so the position decides which rows come.
    let sql = |by: &str| format!("SELECT id, -id AS m FROM t ORDER BY {by} LIMIT 3");
    let first = rows(&[], &[], &sql("1"));
    let second = rows(&[], &[], &sql("2"));
    assert_ne!(first, second);
    for value in [1, 2, 7] {
        // All rows are equal to it, so `id` decides.
        assert_eq!(rows(&types, &[int(value)], &sql("$1, id DESC")), second);
        assert_eq!(rows(&types, &[int(value)], &sql("$1, id")), first);
    }
    // One group, not one for each value of the first column.
    let sql = "SELECT COUNT(*) AS c FROM t GROUP BY $1";
    assert_eq!(rows(&types, &[int(1)], sql), ["1 [Int64(40)]"]);
    let sql = "SELECT DISTINCT ON ($1) id FROM t ORDER BY $1, id";
    assert_eq!(rows(&types, &[int(1)], sql), ["1 [Int64(1)]"]);
    let sql = "SELECT g, COUNT(*) AS c FROM t GROUP BY $1";
    let error = LocalQuery::new(&[t()], &types, sql, None).unwrap_err();
    assert!(error.to_string().contains("GROUP BY"), "{error}");
}

#[test]
fn a_query_with_wrong_parameters_is_an_error_without_rows() {
    use DataType::{Bool, Float64, Int64, Timestamp, VarChar};
    let cases: &[(&[DataType], &str, &str)] = &[
        (&[Int64], "SELECT missing FROM t WHERE id = $1", "missing"),
        (&[Int64], "SELECT id FROM missing WHERE id = $1", "missing"),
        (&[], "SELECT id FROM t WHERE id = $1", "not declared"),
        (&[Int64], "SELECT id + $1 FROM t WHERE id = $2", "$2"),
        (&[Int64], "SELECT id FROM t WHERE id = $0", "$0"),
        (&[Int64], "SELECT id FROM t WHERE id = ?", "?"),
        // Wrong types.
        (&[Int64], "SELECT id FROM t LIMIT 5 OFFSET $2", "$2"),
        (&[VarChar], "SELECT id FROM t LIMIT $1", "LIMIT"),
        (&[Float64], "SELECT id FROM t LIMIT $1", "LIMIT"),
        (&[Bool], "SELECT id FROM t LIMIT 5 OFFSET $1", "OFFSET"),
        (
            &[VarChar],
            "SELECT id FROM t, LATERAL (SELECT name FROM u WHERE u.g = t.g LIMIT $1) x",
            "LIMIT",
        ),
        (&[Int64], "SELECT id FROM t LIMIT LENGTH($1)", "LENGTH"),
        (&[Timestamp], "SELECT -$1 FROM t", "TIMESTAMP"),
        (&[Timestamp], "SELECT $1 + 1 FROM t", "TIMESTAMP"),
        (&[Int64], "SELECT x FROM UNNEST($1) AS a(x)", "unnest"),
        (&[Int64], "SELECT s FROM t UNION ALL SELECT $1", "UNION"),
        (&[Int64], "SELECT id FROM t WHERE s = $1", "cannot compare"),
        (
            &[VarChar],
            "SELECT id FROM t WHERE id IN (1, $1)",
            "cannot compare",
        ),
        (
            &[VarChar],
            "SELECT t.id FROM t JOIN u ON u.g = $1",
            "cannot compare",
        ),
        (
            &[VarChar],
            "SELECT t.id FROM t JOIN u ON t.id = u.g || $1",
            "cannot compare",
        ),
        (&[Int64], "SELECT id FROM t WHERE $1", "a condition"),
        (
            &[Int64],
            "SELECT id FROM t WHERE $1 OR g = 1",
            "a condition",
        ),
        (
            &[Int64],
            "SELECT t.id FROM t LEFT JOIN u ON $1",
            "a condition",
        ),
        (
            &[Int64],
            "SELECT CASE WHEN $1 THEN 1 END FROM t",
            "a condition",
        ),
        (&[Int64], "SELECT id FROM t WHERE s LIKE $1", "LIKE"),
        (&[VarChar], "SELECT -$1 FROM t", "Neg"),
        (&[Bool], "SELECT SUM($1) FROM t", "cannot convert"),
        (
            &[Bool],
            "SELECT LAG(n, $1) OVER (ORDER BY id) FROM t",
            "cannot convert",
        ),
        (
            &[Bool],
            "SELECT LAG(n, 1, $1) OVER (ORDER BY id) FROM t",
            "cannot convert",
        ),
        (&[VarChar], "SELECT SUM(n * $1) FROM t", "Mul"),
        (
            &[Int64],
            "SELECT s AS x FROM t UNION SELECT s FROM t ORDER BY LENGTH($1) LIMIT 1",
            "LENGTH",
        ),
        // Views cannot do this.
        (&[Int64], "SELECT RANDOM() < $1 FROM t", "random"),
        (&[Int64], "SELECT id FROM t ORDER BY id + $1", "LIMIT"),
        (&[Int64], "SELECT id FROM t OFFSET $1", "LIMIT"),
        (&[Int64], "SELECT _row_id FROM t WHERE id = $1", "_row_id"),
        // A constant is needed.
        (
            &[Int64],
            "SELECT SUM(n) OVER (ORDER BY id ROWS $1 PRECEDING) FROM t",
            "$1",
        ),
        (
            &[Int64],
            "WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM r WHERE x < 3) \
             CYCLE x SET c TO $1 DEFAULT 0 USING p SELECT x FROM r",
            "without parameters",
        ),
    ];
    for (types, sql, expected) in cases {
        let error = LocalQuery::new(&[t(), u()], types, sql, None).err();
        let error = error.unwrap_or_else(|| panic!("{sql}")).to_string();
        let found = error.to_lowercase().contains(&expected.to_lowercase());
        assert!(found, "{sql}: {error}");
    }
}

#[test]
fn wrong_values_are_errors_and_do_not_harm_the_query() {
    let tables = Tables2::new(4, 20);
    let sql = "SELECT id, 10 / $2 AS q FROM t WHERE s = ANY($3) ORDER BY id LIMIT $1";
    let types = [DataType::Int64, DataType::Int64, texts()];
    let query = LocalQuery::new(&[t(), u()], &types, sql, None).unwrap();
    let names = || list(ScalarType::VarChar, vec![text("abc"), text("B")]);
    let good = [int(3), int(5), names()];
    let expected = tables.run(&written(sql, &types, &good));
    let numbers = list(ScalarType::Int64, vec![int(1)]);
    let mixed = list(ScalarType::VarChar, vec![int(1)]);
    let cases = [
        (vec![], "3 parameters, got 0"),
        (vec![int(3), int(5)], "3 parameters, got 2"),
        ([&good[..], &[int(1)]].concat(), "3 parameters, got 4"),
        (vec![int(3), Value::Int32(5), names()], "$2"),
        (vec![text("3"), int(5), names()], "$1"),
        (vec![int(3), int(5), numbers], "$3"),
        (vec![int(3), int(5), mixed], "$3"),
        (vec![int(-1), int(5), names()], "non-negative"),
        (vec![Value::Null, int(5), names()], "LIMIT NULL"),
        (vec![int(3), int(0), names()], "division by zero"),
    ];
    for (values, message) in cases {
        let error = tables.load_query(&query, &values, LIMITS).err();
        let error = error.unwrap_or_else(|| panic!("{values:?}")).to_string();
        assert!(error.contains(message), "{values:?}: {error}");
        let view = tables.load_query(&query, &good, LIMITS).unwrap();
        assert_eq!(sorted(&view.rows()), expected, "after {values:?}");
    }
    // A query without parameters takes no values.
    let none = LocalQuery::new(&[t()], &[], "SELECT id FROM t", None).unwrap();
    assert!(tables.load_query(&none, &[int(1)], LIMITS).is_err());
}

#[test]
fn a_value_can_make_a_table_unnecessary() {
    let sql = "SELECT id FROM t UNION ALL SELECT g FROM u WHERE $1";
    let query = LocalQuery::new(&[t(), u()], &[DataType::Bool], sql, None).unwrap();
    assert_eq!(query.inputs().collect::<Vec<_>>(), ["t", "u"]);
    let mut asked = Vec::new();
    let mut tables = Tables2::new(2, 0);
    let values = [Value::Bool(false)];
    let mut view = LocalView::create(&query, &values, LIMITS, |name, _| {
        asked.push(name.to_owned());
        Ok(())
    })
    .unwrap();
    assert_eq!(asked, ["t"]);
    tables.u.clear();
    // Its changes are still accepted.
    for _ in 0..5 {
        view.apply(&tables.change(9)).unwrap();
    }
    assert_eq!(sorted(&view.rows()), tables.run("SELECT id FROM t"));
}

#[test]
fn a_nested_query_with_parameters_needs_little_stack() {
    let mut sql = "SELECT id FROM t WHERE id > $1".to_owned();
    for _ in 0..40 {
        sql = format!("SELECT id FROM t WHERE id + $1 IN ({sql})");
    }
    let work = move || {
        let query = LocalQuery::new(&[t()], &[DataType::Int64], &sql, None).unwrap();
        let tables = Tables2::new(6, 5);
        let view = tables.load_query(&query, &[int(0)], LIMITS).unwrap();
        assert_eq!(view.rows().to_vec().unwrap().len(), 5);
        drop(query);
    };
    let thread = std::thread::Builder::new().stack_size(128 << 10);
    thread.spawn(work).unwrap().join().unwrap();
}

/// Random queries over `t` and `u` with the parameters in [`Random::TYPES`].
struct Random<'a> {
    tables: &'a mut Tables2,
    aliases: usize,
}

/// Names of columns that an expression can use.
#[derive(Clone, Default)]
struct Names {
    ints: Vec<String>,
    texts: Vec<String>,
    /// The arrays of `t`.
    lists: Vec<String>,
}

impl Names {
    fn and(mut self, other: Names) -> Names {
        self.ints.extend(other.ints);
        self.texts.extend(other.texts);
        self.lists.extend(other.lists);
        self
    }
}

impl Random<'_> {
    const TYPES: [DataType; 6] = [
        DataType::Int64,
        DataType::VarChar,
        DataType::Bool,
        DataType::Int32,
        DataType::Float64,
        DataType::List {
            elem: ScalarType::VarChar,
            depth: std::num::NonZeroU8::MIN,
        },
    ];

    fn below(&mut self, below: usize) -> usize {
        self.tables.random(below)
    }

    fn pick(&mut self, from: &[String], otherwise: &str) -> String {
        match from.len() {
            0 => otherwise.into(),
            len => from[self.below(len)].clone(),
        }
    }

    fn alias(&mut self) -> String {
        self.aliases += 1;
        format!("a{}", self.aliases)
    }

    fn int(&mut self, names: &Names, depth: usize) -> String {
        if depth == 0 || self.below(3) == 0 {
            return match self.below(6) {
                0 | 1 => "$1".into(),
                2 => "$4".into(),
                3 => self.below(5).to_string(),
                _ => self.pick(&names.ints, "$1"),
            };
        }
        let (a, b) = (self.int(names, depth - 1), self.int(names, depth - 1));
        match self.below(9) {
            0 | 1 => format!("({a} + {b})"),
            2 => format!("({a} * {b})"),
            3 => format!("({a} % {b})"),
            4 => format!("COALESCE({a}, {b})"),
            5 => format!("NULLIF({a}, {b})"),
            6 => format!("LENGTH({})", self.text(names, depth - 1)),
            7 => format!("GREATEST({a}, {b}, $1)"),
            _ => {
                let condition = self.condition(names, depth - 1);
                format!("CASE WHEN {condition} THEN {a} ELSE {b} END")
            }
        }
    }

    fn text(&mut self, names: &Names, depth: usize) -> String {
        if depth == 0 || self.below(2) == 0 {
            return match self.below(4) {
                0 | 1 => "$2".into(),
                2 => "'b'".into(),
                _ => self.pick(&names.texts, "$2"),
            };
        }
        let (a, b) = (self.text(names, depth - 1), self.text(names, depth - 1));
        match self.below(4) {
            0 => format!("({a} || {b})"),
            1 => format!("UPPER({a})"),
            2 => format!("COALESCE({a}, {b})"),
            _ => format!("SUBSTRING({a}, 1, 3)"),
        }
    }

    fn condition(&mut self, names: &Names, depth: usize) -> String {
        if depth == 0 {
            return match self.below(3) {
                0 => "$3".into(),
                1 => format!("{} IS NULL", self.int(names, 0)),
                _ => format!("{} = {}", self.int(names, 0), self.int(names, 0)),
            };
        }
        let (a, b) = (self.int(names, depth - 1), self.int(names, depth - 1));
        match self.below(14) {
            0 => format!("({a} < {b})"),
            1 => format!("({a} IS DISTINCT FROM {b})"),
            2 => format!("({a} BETWEEN $1 AND {b})"),
            3 => format!("({a} IN ({b}, $1, 2))"),
            4 => format!("({a} * $5 > 1.5)"),
            5 => format!("(NOT {})", self.condition(names, depth - 1)),
            6 | 7 => {
                let op = ["AND", "OR"][self.below(2)];
                let (a, b) = (
                    self.condition(names, depth - 1),
                    self.condition(names, depth - 1),
                );
                format!("({a} {op} {b})")
            }
            8 => {
                let (a, b) = (self.text(names, depth - 1), self.text(names, depth - 1));
                format!("({a} ILIKE '%' || {b} || '%')")
            }
            9 => format!("({} = ANY($6))", self.text(names, depth - 1)),
            10 => format!("({} IS NOT NULL)", self.text(names, depth - 1)),
            _ => format!("({a} = {b})"),
        }
    }

    /// Conditions with subqueries, which views allow only directly in `WHERE`.
    fn filter(&mut self, names: &Names) -> String {
        let mut parts = vec![self.condition(names, 2)];
        if self.below(3) == 0 {
            let (source, inner) = self.table();
            let x = self.int(names, 1);
            let y = self.pick(&inner.ints, "1");
            let condition = self.condition(&inner.clone().and(names.clone()), 1);
            let limit = ["", " LIMIT $1"][self.below(2)];
            parts.push(match self.below(4) {
                0 => format!("{x} IN (SELECT {y} FROM {source} WHERE {condition})"),
                1 => format!("{x} NOT IN (SELECT {y} FROM {source})"),
                2 => format!("NOT EXISTS (SELECT 1 FROM {source} WHERE {y} = {x} AND {condition})"),
                _ => format!("EXISTS (SELECT 1 FROM {source} WHERE {y} = {x}{limit})"),
            });
        }
        parts.join(" AND ")
    }

    fn table(&mut self) -> (String, Names) {
        let alias = self.alias();
        let of = |columns: &[&str]| columns.iter().map(|c| format!("{alias}.{c}")).collect();
        match self.below(2) {
            0 => {
                let names = Names {
                    ints: of(&["id", "g", "n"]),
                    texts: of(&["s"]),
                    lists: of(&["tags"]),
                };
                (format!("t {alias}"), names)
            }
            _ => {
                let names = Names {
                    ints: of(&["g"]),
                    texts: of(&["name"]),
                    lists: Vec::new(),
                };
                (format!("u {alias}"), names)
            }
        }
    }

    fn source(&mut self, depth: usize) -> (String, Names) {
        match self.below(8) {
            0 | 1 if depth > 0 => {
                let ((left, l), (right, r)) = (self.source(depth - 1), self.table());
                let kind = ["JOIN", "LEFT JOIN", "FULL JOIN", "JOIN"][self.below(4)];
                let (a, b) = (self.pick(&l.ints, "1"), self.pick(&r.ints, "1"));
                let names = l.and(r);
                let more = match kind {
                    "FULL JOIN" => String::new(),
                    _ => format!(" AND {}", self.condition(&names, 1)),
                };
                (format!("{left} {kind} {right} ON {a} = {b}{more}"), names)
            }
            2 if depth > 0 => {
                let alias = self.alias();
                let query = self.query(depth - 1);
                let names = Names {
                    ints: vec![format!("{alias}.x"), format!("{alias}.y")],
                    texts: vec![format!("{alias}.z")],
                    lists: Vec::new(),
                };
                (format!("({query}) {alias}(x, y, z)"), names)
            }
            3 if depth > 0 => {
                let ((source, names), alias) = (self.table(), self.alias());
                let list = self.pick(&names.lists, "$6");
                let list = [list, "$6".into()][self.below(2)].clone();
                let names = names.and(Names {
                    texts: vec![format!("{alias}.e")],
                    ..Names::default()
                });
                (format!("{source}, UNNEST({list}) AS {alias}(e)"), names)
            }
            _ => self.table(),
        }
    }

    /// A query with two numbers and a text.
    fn query(&mut self, depth: usize) -> String {
        if depth > 0 && self.below(5) == 0 {
            let (a, b) = (self.query(depth - 1), self.query(depth - 1));
            let op = ["UNION ALL", "UNION", "EXCEPT", "INTERSECT"][self.below(4)];
            return format!("({a}) {op} ({b})");
        }
        if depth > 0 && self.below(8) == 0 {
            let (source, names) = self.table();
            let (start, next) = (self.int(&Names::default(), 1), self.int(&names, 1));
            let on = self.pick(&names.ints, "1");
            let condition = self.condition(&names, 1);
            let r = self.alias();
            return format!(
                "WITH RECURSIVE {r}(x, d, z) AS (SELECT CAST({start} AS BIGINT), 0, $2 UNION \
                 SELECT CAST({next} AS BIGINT), {r}.d + 1, {r}.z FROM {source} JOIN {r} \
                 ON {on} = {r}.x WHERE {r}.d < 3 AND {condition}) SELECT x, d, z FROM {r}"
            );
        }
        let (source, names) = self.source(depth);
        let filter = self.filter(&names);
        let (x, y, z) = (
            self.int(&names, 2),
            self.int(&names, 1),
            self.text(&names, 1),
        );
        // All columns decide the order, so that it is clear which rows a LIMIT leaves.
        let limit = match self.below(4) {
            0 => " ORDER BY 1, 2, 3 LIMIT $1 OFFSET 1",
            1 => " ORDER BY 1 DESC, 2, 3 LIMIT 4 + $4",
            _ => "",
        };
        match self.below(6) {
            0 | 1 => {
                let having = self.condition(&Names::default(), 1);
                format!(
                    "SELECT {x} AS x, COUNT({y}) AS y, MAX({z}) AS z FROM {source} WHERE {filter} \
                     GROUP BY {x} HAVING COUNT(*) > 1 OR {having}{limit}"
                )
            }
            2 => format!(
                "SELECT {x} AS x, COUNT(*) OVER (PARTITION BY {y} ORDER BY $1 RANGE 1 PRECEDING) \
                 AS y, {z} AS z FROM {source} WHERE {filter}{limit}"
            ),
            3 => format!(
                "SELECT DISTINCT {x} AS x, {y} AS y, {z} AS z FROM {source} WHERE {filter}{limit}"
            ),
            _ => format!("SELECT {x} AS x, {y} AS y, {z} AS z FROM {source} WHERE {filter}{limit}"),
        }
    }
}

/// Whether another value could have avoided the error.
fn depends_on_the_value(error: &Error) -> bool {
    let text = error.to_string();
    [
        "division by zero",
        "modulo by zero",
        "overflow",
        "out of range",
        "must be non-negative",
        "NULL is not supported",
    ]
    .iter()
    .any(|part| text.contains(part))
}

#[test]
fn creating_accepts_what_checking_accepted() {
    let values = |number: i64, name: &str, flag: bool, small, factor, names: &[&str]| {
        vec![
            int(number),
            text(name),
            Value::Bool(flag),
            Value::Int32(small),
            Value::Float64(factor),
            list(
                ScalarType::VarChar,
                names.iter().map(|s| text(*s)).collect(),
            ),
        ]
    };
    let mut nulls = vec![Value::Null; 6];
    let mut values = vec![
        values(2, "b", true, 1, 0.5, &["abc", "B"]),
        values(0, "", false, 0, -0.0, &[]),
        values(3, "abc", false, 2, f64::NAN, &["abc"]),
        nulls.clone(),
    ];
    // NULL is no LIMIT, so most queries need a number.
    (nulls[0], nulls[3]) = (int(1), Value::Int32(1));
    values.push(nulls);
    // Four threads, since it takes a while.
    let results = std::thread::scope(|scope| {
        let values = &values;
        let threads: Vec<_> = (0..4)
            .map(|first| scope.spawn(move || compare_random((first..1000).step_by(4), values)))
            .collect();
        let results = threads.into_iter().map(|thread| thread.join().unwrap());
        results.collect::<Vec<_>>()
    });
    let accepted: usize = results.iter().map(|(accepted, ..)| accepted).sum();
    let compared: usize = results.iter().map(|(_, compared, _)| compared).sum();
    let refused = results.iter().flat_map(|(.., refused)| refused);
    let first: Vec<_> = refused.take(20).collect();
    assert!(accepted > 800, "{accepted} accepted, not: {first:#?}");
    assert!(compared > 2000, "{compared} compared");
}

/// How many queries were accepted, how many views were compared, and the refused queries.
fn compare_random(
    seeds: impl Iterator<Item = u64>,
    values: &[Vec<Value>],
) -> (usize, usize, Vec<String>) {
    let (mut accepted, mut compared, mut refused) = (0, 0, Vec::new());
    for seed in seeds {
        let mut tables = Tables2::new(0x5eed_0001 + seed * 0x9e37_79b9, 12);
        let sql = Random {
            tables: &mut tables,
            aliases: 0,
        }
        .query(2);
        let query = match LocalQuery::new(&[t(), u()], &Random::TYPES, &sql, None) {
            Ok(query) => query,
            Err(error) => {
                refused.push(format!("{error}: {sql}"));
                continue;
            }
        };
        accepted += 1;
        let inputs: Vec<_> = query.inputs().collect();
        for values in values {
            let written = written(&sql, &Random::TYPES, values);
            let mut asked = Vec::new();
            let created = tables.load_query(&query, values, LIMITS);
            // Without rows, only the plan can fail.
            let empty = LocalView::create(&query, values, LIMITS, |name, _| {
                asked.push(name.to_owned());
                Ok(())
            });
            if let Err(error) = &empty {
                assert!(depends_on_the_value(error), "{seed}: {error}: {written}");
            }
            assert!(asked.iter().all(|name| inputs.contains(&&**name)));
            match (created, tables.try_run(&written)) {
                (Ok(mut view), Ok(rows)) => {
                    assert_eq!(sorted(&view.rows()), rows, "{seed}: {written}");
                    compared += 1;
                    let mut later = Tables2::new(1, 0);
                    (later.t, later.u) = (tables.t.clone(), tables.u.clone());
                    (later.seed, later.next_id) = (seed + 1, 100);
                    let change = later.change(8);
                    if let (Ok(_), Ok(rows)) = (view.apply(&change), later.try_run(&written)) {
                        assert_eq!(sorted(&view.rows()), rows, "{seed}, later: {written}");
                    }
                }
                (Err(error), _) => {
                    assert!(depends_on_the_value(&error), "{seed}: {error}: {written}");
                }
                (Ok(_), Err(error)) => {
                    assert!(depends_on_the_value(&error), "{seed}: {error}: {written}");
                }
            }
        }
    }
    (accepted, compared, refused)
}
