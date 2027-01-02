//! `plan-bench`: how good the plans of joins are. Runs each query with the plan that the planner
//! chooses, and with each method forced on all of its joins: a hash join, or looking up the rows of
//! one side in an index. Prints how many times longer the chosen plan takes than the fastest one.
//! A better plan with another order of the joins may exist.
//!
//! A second table has queries that read one table through an index, only the first rows, or only a few
//! groups. Each one also runs as somebody would write it by hand, to get the best plan that fdb can execute.
//!
//! ```text
//! cargo run --release --bin plan-bench -- [--orders 100000] [--only TEXT] [--reads] [--explain]
//! ```
//!
//! `--only` runs the queries whose name contains the text, `--reads` only those of the second table,
//! and `--explain` also prints their plans. With 100,000 orders it takes about 100 seconds, and up
//! to 700 MiB in a directory of its own under `$TMPDIR`, which has to be on a local disk.
//!
//! The database is closed and opened again before the queries, like one that is in use. Until then it
//! knows things about its tables that it only learns while it writes them.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fdb::sql::opt::stats::ForcedJoin;
use fdb::{Database, DbConfig, PreparedStatement, Result, RowId, SqlResult, SqlSession, Value};

mod bench_tmp;

/// Files and memory for each order, with its items and its share of the other tables.
const DISK_PER_ORDER: u64 = 8 << 10;
const RAM_PER_ORDER: u64 = 4 << 10;

/// The first 20 customers have a quarter of all orders.
const LARGE_CUSTOMERS: i64 = 20;
const SPACES: i64 = 20;
/// Orders are created before this.
const NEWEST: i64 = 1 << 40;
/// Between two events. Each one is up to 2,000 rows away from its place in the order of time.
const EVENT_STEP: i64 = 1000;
const EVENT_DISORDER: i64 = 2000 * EVENT_STEP;
const COUNTRIES: [&str; 8] = ["at", "ch", "es", "fr", "it", "nl", "pl", "se"];

const INT: fn(i64) -> Value = Value::Int64;

const TABLES: [&str; 8] = [
    "customers",
    "products",
    "orders",
    "items",
    "lists",
    "tasks",
    "events",
    "sessions",
];

fn rows_of(table: &str, orders: i64) -> i64 {
    match table {
        "customers" => orders / 5,
        "products" => orders / 50,
        "orders" | "tasks" => orders,
        "items" | "events" | "sessions" => orders * 3,
        "lists" => orders / 20 / SPACES * SPACES,
        _ => panic!("no table {table}"),
    }
}

/// A time that about this many of 1,000 events exceed.
fn time_of_newest_events(of_1000: i64, orders: i64) -> i64 {
    let events = rows_of("events", orders);
    (events - events * of_1000 / 1000) * EVENT_STEP + EVENT_DISORDER / 2
}

/// Replace the names in braces by values that fit the size of the tables.
fn fill(sql: &str, orders: i64) -> String {
    // About 60 orders are newer, and about 250 of the tasks of a small space have a larger number.
    let newest = NEWEST - NEWEST / orders * 60;
    let tasks = (orders * 2 / 3 / SPACES - 250).max(0);
    let mut sql = sql.to_string();
    for (name, value) in [
        ("{newest}", newest),
        ("{tasks}", tasks),
        ("{events 0.3 %}", time_of_newest_events(3, orders)),
        ("{events 3 %}", time_of_newest_events(30, orders)),
        ("{events 12 %}", time_of_newest_events(120, orders)),
    ] {
        sql = sql.replace(name, &value.to_string());
    }
    sql
}

/// Name, SQL and parameters. Numbers in the names are those for 100,000 orders. See [`fill`].
fn queries(orders: i64) -> Vec<(&'static str, &'static str, Vec<Value>)> {
    let text = |s: &str| Value::VarChar(s.into());
    vec![
        // Two tables, and a filter on one of them.
        ("done orders (95 %) with customers",
         "SELECT COUNT(c.name), SUM(o.total) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'done'", vec![]),
        ("sent orders (2 %) with customers",
         "SELECT COUNT(c.name), SUM(o.total) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'sent'", vec![]),
        ("open orders (3 %) with customers",
         "SELECT COUNT(c.name), SUM(o.total) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'open'", vec![]),
        ("failed orders (0.1 %) with customers",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'failed'", vec![]),
        ("orders that are not done, with customers",
         "SELECT COUNT(c.name), SUM(o.total) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status <> 'done'", vec![]),
        ("expensive orders (1 %) with customers",
         "SELECT COUNT(c.name), SUM(o.total) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.total > 990", vec![]),
        ("orders of customers in a rare country",
         "SELECT o.id, o.total FROM customers c JOIN orders o ON o.customer = c.id WHERE c.country = 'is'", vec![]),
        ("orders of customers in a frequent country",
         "SELECT COUNT(*), SUM(o.total) FROM customers c JOIN orders o ON o.customer = c.id WHERE c.country = 'de'", vec![]),
        ("orders of customers by the start of a name",
         "SELECT COUNT(*), SUM(o.total) FROM customers c JOIN orders o ON o.customer = c.id WHERE c.name LIKE 'customer 777%'", vec![]),
        ("all orders with customers",
         "SELECT COUNT(c.name), SUM(o.total) FROM orders o JOIN customers c ON c.id = o.customer", vec![]),
        ("all items with products",
         "SELECT SUM(i.quantity * p.price) FROM items i JOIN products p ON p.id = i.product", vec![]),
        // Filters on both sides.
        ("orders $1 of a rare country $2",
         "SELECT o.id FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = $1 AND c.country = $2",
         vec![text("done"), text("is")]),
        ("open orders of a frequent country",
         "SELECT COUNT(*) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'open' AND c.country = 'de'", vec![]),
        ("done orders of gold customers",
         "SELECT COUNT(*) FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'done' AND c.tier = 'gold'", vec![]),
        ("customers by country and language, both alike",
         "SELECT COUNT(*) FROM customers c JOIN orders o ON o.customer = c.id WHERE c.country = 'fr' AND c.language = 'fr'", vec![]),
        // One key.
        ("orders of a small customer",
         "SELECT o.id, c.name FROM customers c JOIN orders o ON o.customer = c.id WHERE c.id = $1", vec![INT(7_000)]),
        ("orders of a large customer",
         "SELECT o.id, c.name FROM customers c JOIN orders o ON o.customer = c.id WHERE c.id = $1", vec![INT(3)]),
        ("a customer and its orders with a status",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE c.id = $1 AND o.status = $2",
         vec![INT(7_000), text("done")]),
        ("one order with its customer",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE o.id = $1", vec![INT(4_321)]),
        ("items of a small customer",
         "SELECT i.id, i.quantity FROM orders o JOIN items i ON i.order_id = o.id WHERE o.customer = $1", vec![INT(7_000)]),
        ("items of a large customer",
         "SELECT i.id, i.quantity FROM orders o JOIN items i ON i.order_id = o.id WHERE o.customer = $1", vec![INT(3)]),
        ("20 items of a large customer",
         "SELECT i.id, i.quantity FROM orders o JOIN items i ON i.order_id = o.id WHERE o.customer = $1 LIMIT 20", vec![INT(3)]),
        // Three and four tables.
        ("a customer, its orders, items and products",
         "SELECT o.id, p.name, i.quantity FROM customers c JOIN orders o ON o.customer = c.id
          JOIN items i ON i.order_id = o.id JOIN products p ON p.id = i.product WHERE c.id = $1", vec![INT(7_000)]),
        ("sum for each category",
         "SELECT p.category, SUM(i.quantity * p.price) FROM items i JOIN products p ON p.id = i.product GROUP BY p.category", vec![]),
        ("sum of a category for each status",
         "SELECT o.status, SUM(i.quantity) FROM products p JOIN items i ON i.product = p.id
          JOIN orders o ON o.id = i.order_id WHERE p.category = 7 GROUP BY o.status", vec![]),
        ("products in a rare country",
         "SELECT p.name, SUM(i.quantity) FROM customers c JOIN orders o ON o.customer = c.id
          JOIN items i ON i.order_id = o.id JOIN products p ON p.id = i.product WHERE c.country = 'is' GROUP BY p.name", vec![]),
        ("customers of one product",
         "SELECT c.name, i.quantity FROM products p JOIN items i ON i.product = p.id JOIN orders o ON o.id = i.order_id
          JOIN customers c ON c.id = o.customer WHERE p.id = $1", vec![INT(77)]),
        // Not only inner joins.
        ("gold customers and their open orders, if any",
         "SELECT c.id, o.id FROM customers c LEFT JOIN orders o ON o.customer = c.id AND o.status = 'open' WHERE c.tier = 'gold'", vec![]),
        ("all customers and their orders, if any",
         "SELECT COUNT(*), COUNT(o.id) FROM customers c LEFT JOIN orders o ON o.customer = c.id", vec![]),
        ("customers with a failed order",
         "SELECT COUNT(*) FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id AND o.status = 'failed')", vec![]),
        ("customers in a rare country without orders",
         "SELECT COUNT(*) FROM customers c WHERE c.country = 'is' AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer = c.id)", vec![]),
        // A few rows of many.
        ("the newest 20 orders with customers",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer ORDER BY o.created DESC, o.id LIMIT 20", vec![]),
        ("any 20 done orders with customers",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE o.status = 'done' LIMIT 20", vec![]),
        // A view, and keys of two columns.
        ("a view with all customers",
         "SELECT COUNT(c.name), SUM(s.total) FROM spent s JOIN customers c ON c.id = s.customer", vec![]),
        ("a view with customers of a rare country",
         "SELECT c.name, s.total FROM customers c JOIN spent s ON s.customer = c.id WHERE c.country = 'is'", vec![]),
        ("tasks of a small space with their lists",
         "SELECT t.id, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list WHERE t.space = $1", vec![INT(18)]),
        ("open tasks of a large space with active lists",
         "SELECT t.id, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list
          WHERE t.space = $1 AND l.space = $1 AND t.done = 0 AND l.active = 1", vec![INT(0)]),
        ("tasks of one list",
         "SELECT t.id, l.name FROM lists l JOIN tasks t ON t.space = l.space AND t.list = l.id WHERE l.space = $1 AND l.id = $2",
         vec![INT(3), INT(5)]),
        // The estimates have to know where the newest rows of a table are (ST-15). No index has the time
        // of an event, or begins with the number of a task.
        ("the newest 0.3 % of the events with their sessions",
         "SELECT COUNT(s.device), SUM(e.id) FROM events e JOIN sessions s ON s.id = e.session WHERE e.created > {events 0.3 %}", vec![]),
        ("the newest 3 % of the events with their sessions",
         "SELECT COUNT(s.device), SUM(e.id) FROM events e JOIN sessions s ON s.id = e.session WHERE e.created > {events 3 %}", vec![]),
        ("the newest 12 % of the events with their sessions",
         "SELECT COUNT(s.device), SUM(e.id) FROM events e JOIN sessions s ON s.id = e.session WHERE e.created > {events 12 %}", vec![]),
        ("the newest 3 % of the events from $1 on with their sessions",
         "SELECT COUNT(s.device), SUM(e.id) FROM events e JOIN sessions s ON s.id = e.session WHERE e.created > $1",
         vec![INT(time_of_newest_events(30, orders))]),
        ("3,000 tasks from $1 on, joined to themselves",
         "SELECT a.id, b.title FROM tasks a JOIN tasks b ON b.space = a.space AND b.id = a.id WHERE a.id >= $1", vec![INT(33300)]),
        // How many numbers there are (ST-16), and how many sessions (ST-17).
        ("40,000 numbers with their events",
         "SELECT COUNT(*), SUM(e.session) FROM generate_series(1, 40000) AS g(n) JOIN events e ON e.id = g.n", vec![]),
        ("sessions with their number of events",
         "SELECT COUNT(s.device), SUM(e.n) FROM (SELECT session, COUNT(*) AS n FROM events GROUP BY session) AS e
          JOIN sessions s ON s.id = e.session", vec![]),
    ]
}

/// Name, SQL, the same query by hand, and parameters. See [`fill`].
///
/// The version by hand must not depend on the same estimate, or both are slow and look fine.
fn reads() -> Vec<(&'static str, &'static str, &'static str, Vec<Value>)> {
    let text = |s: &str| Value::VarChar(s.into());
    vec![
        // Several ranges of an index.
        ("orders of three customers",
         "SELECT id, total FROM orders WHERE customer IN (777, 888, 999)",
         "SELECT id, total FROM orders WHERE customer = 777 UNION ALL SELECT id, total FROM orders WHERE customer = 888
          UNION ALL SELECT id, total FROM orders WHERE customer = 999", vec![]),
        ("orders of the customers $1, $2 and $3",
         "SELECT id, total FROM orders WHERE customer IN ($1, $2, $3)",
         "SELECT id, total FROM orders WHERE customer = $1 UNION ALL SELECT id, total FROM orders WHERE customer = $2
          UNION ALL SELECT id, total FROM orders WHERE customer = $3", vec![INT(777), INT(888), INT(999)]),
        ("a list in two spaces",
         "SELECT id, title FROM tasks WHERE space IN (3, 4) AND list = 3",
         "SELECT id, title FROM tasks WHERE space = 3 AND list = 3 UNION ALL SELECT id, title FROM tasks WHERE space = 4 AND list = 3", vec![]),
        // Several indexes, and conditions that are ranges.
        ("orders of a customer or of a time",
         "SELECT id, total FROM orders WHERE customer = 777 OR created = 5000",
         "SELECT id, total FROM orders WHERE customer = 777 UNION SELECT id, total FROM orders WHERE created = 5000", vec![]),
        ("two kinds of orders of a customer",
         "SELECT id, total FROM orders WHERE (customer = 777 AND status = 'done') OR (customer = 777 AND total > 500)",
         "SELECT id, total FROM orders WHERE customer = 777 AND (status = 'done' OR total > 500)", vec![]),
        ("customers by the start $1 of a name",
         "SELECT id, name FROM customers WHERE name LIKE $1",
         "SELECT id, name FROM customers WHERE name >= 'customer 777' AND name < 'customer 778'", vec![text("customer 777%")]),
        ("the page after an order",
         "SELECT id, created FROM orders WHERE (created, id) > ({newest}, 5) ORDER BY created, id LIMIT 20",
         "SELECT id, created FROM orders WHERE created >= {newest} AND (created > {newest} OR id > 5) ORDER BY created, id LIMIT 20", vec![]),
        // The first rows, and one row.
        ("the newest 20 orders",
         "SELECT id, created FROM orders ORDER BY created DESC LIMIT 20",
         "SELECT id, created FROM orders WHERE created > {newest} ORDER BY created DESC LIMIT 20", vec![]),
        ("the newest 20 orders, then by id",
         "SELECT id, created FROM orders ORDER BY created DESC, id DESC LIMIT 20",
         "SELECT id, created FROM orders WHERE created > {newest} ORDER BY created DESC, id DESC LIMIT 20", vec![]),
        ("the last 20 tasks of two spaces",
         "SELECT space, id, title FROM tasks WHERE space IN (3, 4) ORDER BY id DESC LIMIT 20",
         "SELECT * FROM (SELECT space, id, title FROM tasks WHERE space = 3 AND id > {tasks}
          UNION ALL SELECT space, id, title FROM tasks WHERE space = 4 AND id > {tasks}) AS t ORDER BY id DESC LIMIT 20", vec![]),
        ("the newest 20 failed orders, spread evenly",
         "SELECT id, created FROM orders WHERE status = 'failed' ORDER BY created DESC LIMIT 20",
         "SELECT id, created FROM (SELECT id, created, status FROM orders) AS o WHERE status = 'failed' ORDER BY 0 - created LIMIT 20", vec![]),
        ("the newest 20 of the oldest orders",
         "SELECT id, created FROM orders WHERE note = 'old' ORDER BY created DESC LIMIT 20",
         "SELECT id, created FROM orders WHERE note = 'old' ORDER BY 0 - created LIMIT 20", vec![]),
        ("the time of the newest order",
         "SELECT MAX(created) FROM orders",
         "SELECT MAX(created) FROM orders WHERE created > {newest}", vec![]),
        ("the first and the last task of a space",
         "SELECT MIN(id), MAX(id) FROM tasks WHERE space = 3",
         "SELECT (SELECT id FROM tasks WHERE space = 3 AND id = 1), (SELECT MAX(id) FROM tasks WHERE space = 3 AND id > {tasks})", vec![]),
        // No index begins with the number of a task, so only the sample knows that these are few (ST-13).
        ("the newest tasks from $1 on, joined to themselves",
         "SELECT a.id, b.title FROM tasks a JOIN tasks b ON b.space = a.space AND b.id = a.id WHERE a.id >= $1",
         "SELECT a.id, b.title FROM tasks a JOIN tasks b ON b.space = a.space AND b.id = a.id WHERE a.id >= 36600 AND $1 > 0", vec![INT(36600)]),
        // So few that the sample hardly knows how many.
        ("1 % of the tasks of a large space with their lists",
         "SELECT t.id, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list WHERE t.space = 0 AND t.id % 100 = $1",
         "SELECT t.id, l.name FROM tasks t JOIN lists l ON l.space = t.space AND l.id = t.list WHERE t.space = 0 AND t.id % 100 = 7 AND $1 > 0", vec![INT(7)]),
        ("all spaces with tasks",
         "SELECT DISTINCT space FROM tasks",
         "SELECT s FROM generate_series(0, 19) AS g(s) WHERE EXISTS (SELECT 1 FROM tasks WHERE space = s AND id = 1)", vec![]),
        // Views and unions.
        ("the newest 20 rows of a view with customers",
         "SELECT id, name FROM named ORDER BY created DESC LIMIT 20",
         "SELECT o.id, c.name FROM (SELECT id, customer, created FROM orders WHERE created > {newest} ORDER BY created DESC LIMIT 20) AS o
          LEFT JOIN customers c ON c.id = o.customer ORDER BY o.created DESC", vec![]),
        ("the newest 20 orders with an inner join",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer ORDER BY o.created DESC LIMIT 20",
         "SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer WHERE o.created > {newest} ORDER BY o.created DESC LIMIT 20", vec![]),
        ("the newest 20 of two kinds",
         "SELECT * FROM (SELECT id, created FROM orders UNION ALL SELECT id, created + 1 FROM orders) AS o ORDER BY created DESC LIMIT 20",
         "SELECT * FROM (SELECT id, created FROM orders WHERE created > {newest} UNION ALL
          SELECT id, created + 1 FROM orders WHERE created > {newest}) AS o ORDER BY created DESC LIMIT 20", vec![]),
        // `spent` has one row for each customer (ST-18).
        ("customers with a view that nobody needs",
         "SELECT COUNT(c.name) FROM customers c LEFT JOIN spent s ON s.customer = c.id",
         "SELECT COUNT(name) FROM customers", vec![]),
        ("the key of a view, each once",
         "SELECT COUNT(*) FROM (SELECT DISTINCT customer FROM spent) AS s",
         "SELECT COUNT(customer) FROM spent", vec![]),
        ("customers of a rare country, a view and their items",
         "SELECT c.name, s.total, i.id FROM customers c JOIN spent s ON s.customer = c.id JOIN orders o ON o.customer = s.customer
          JOIN items i ON i.order_id = o.id WHERE c.country = 'is'",
         "WITH few AS MATERIALIZED (SELECT c.id, c.name, s.total FROM customers c JOIN spent s ON s.customer = c.id WHERE c.country = 'is')
          SELECT f.name, f.total, i.id FROM few f JOIN orders o ON o.customer = f.id JOIN items i ON i.order_id = o.id", vec![]),
        // The first rows of each group.
        ("the newest order of each customer",
         "SELECT customer, id, created FROM (SELECT customer, id, created, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY created DESC) AS r
          FROM orders) AS o WHERE r = 1",
         "SELECT o.customer, o.id, o.created FROM (SELECT customer, MAX(created) AS newest FROM orders GROUP BY customer) AS n
          JOIN orders o ON o.customer = n.customer AND o.created = n.newest", vec![]),
        ("the newest order of each status",
         "SELECT status, id, created FROM (SELECT status, id, created, ROW_NUMBER() OVER (PARTITION BY status ORDER BY created DESC) AS r
          FROM orders) AS o WHERE r = 1",
         "SELECT o.status, o.id, o.created FROM (SELECT status, MAX(created) AS newest FROM orders GROUP BY status) AS n
          JOIN orders o ON o.status = n.status AND o.created = n.newest", vec![]),
        ("all customers with their newest order",
         "SELECT c.name, o.id FROM customers c, LATERAL (SELECT id FROM orders WHERE customer = c.id ORDER BY created DESC LIMIT 1) AS o",
         "SELECT c.name, o.id FROM (SELECT customer, MAX(created) AS newest FROM orders GROUP BY customer) AS n
          JOIN orders o ON o.customer = n.customer AND o.created = n.newest JOIN customers c ON c.id = o.customer", vec![]),
        // Left joins and conditions between inner joins.
        ("orders of a product, written with a left join first",
         "SELECT o.id, c.name, i.quantity FROM orders o LEFT JOIN customers c ON c.id = o.customer JOIN items i ON i.order_id = o.id WHERE i.product = 77",
         "SELECT o.id, c.name, i.quantity FROM items i JOIN orders o ON o.id = i.order_id LEFT JOIN customers c ON c.id = o.customer WHERE i.product = 77", vec![]),
        ("customers and orders that contain a product",
         "SELECT c.name, o.id FROM customers c JOIN orders o ON o.customer = c.id WHERE EXISTS (SELECT 1 FROM items i WHERE i.order_id = o.id AND i.product = 77)",
         "SELECT c.name, o.id FROM (SELECT DISTINCT order_id FROM items WHERE product = 77) AS i JOIN orders o ON o.id = i.order_id JOIN customers c ON c.id = o.customer", vec![]),
        ("names of customers with a failed order",
         "SELECT name FROM customers WHERE id IN (SELECT customer FROM orders WHERE status = 'failed')",
         "SELECT c.name FROM (SELECT DISTINCT customer FROM orders WHERE status = 'failed') AS o JOIN customers c ON c.id = o.customer", vec![]),
        ("orders of a rare country, with EXISTS",
         "SELECT o.id FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer AND c.country = 'is')",
         "SELECT o.id FROM customers c JOIN orders o ON o.customer = c.id WHERE c.country = 'is'", vec![]),
        // Groups of which a join needs only a few.
        ("customers of a rare country with their number of orders",
         "SELECT c.name, o.n FROM customers c JOIN (SELECT customer, COUNT(*) AS n FROM orders GROUP BY customer) AS o ON o.customer = c.id WHERE c.country = 'is'",
         "SELECT c.name, COUNT(*) FROM customers c JOIN orders o ON o.customer = c.id WHERE c.country = 'is' GROUP BY c.id, c.name", vec![]),
        ("the same, also without orders",
         "SELECT c.name, COALESCE(o.n, 0) FROM customers c LEFT JOIN (SELECT customer, COUNT(*) AS n FROM orders GROUP BY customer) AS o ON o.customer = c.id WHERE c.country = 'is'",
         "SELECT c.name, COUNT(o.id) FROM customers c LEFT JOIN orders o ON o.customer = c.id WHERE c.country = 'is' GROUP BY c.id, c.name", vec![]),
        ("the newest order of each customer of a rare country",
         "SELECT c.name, o.id FROM customers c JOIN (SELECT customer, id, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY created DESC) AS r
          FROM orders) AS o ON o.customer = c.id WHERE c.country = 'is' AND o.r = 1",
         "SELECT c.name, o.id FROM (SELECT c.id, c.name, MAX(o.created) AS newest FROM customers c JOIN orders o ON o.customer = c.id WHERE c.country = 'is'
          GROUP BY c.id, c.name) AS c JOIN orders o ON o.customer = c.id AND o.created = c.newest", vec![]),
        ("all customers with their number of orders",
         "SELECT c.name, o.n FROM customers c JOIN (SELECT customer, COUNT(*) AS n FROM orders GROUP BY customer) AS o ON o.customer = c.id",
         "SELECT c.name, o.n FROM (SELECT customer, COUNT(*) AS n FROM orders GROUP BY customer) AS o JOIN customers c ON c.id = o.customer", vec![]),
    ]
}

struct Options {
    orders: i64,
    only: String,
    reads: bool,
    explain: bool,
}

fn options() -> std::result::Result<Options, String> {
    let mut options = Options {
        orders: 100_000,
        only: String::new(),
        reads: false,
        explain: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--orders" => {
                options.orders = value()?.parse().map_err(|e| format!("--orders: {e}"))?
            }
            "--only" => options.only = value()?,
            "--reads" => options.reads = true,
            "--explain" => options.explain = true,
            _ => return Err(format!("unknown argument {arg}")),
        }
    }
    if options.orders < 1_000 {
        return Err("--orders must be at least 1000".into());
    }
    Ok(options)
}

fn main() -> Result<()> {
    let options = options().unwrap_or_else(|error| {
        eprintln!("{error}\nusage: plan-bench [--orders N] [--only TEXT] [--reads] [--explain]");
        std::process::exit(2);
    });
    let orders = options.orders as u64;
    let tmp = bench_tmp::local_tmp(
        orders.saturating_mul(DISK_PER_ORDER),
        (512u64 << 20).saturating_add(orders.saturating_mul(RAM_PER_ORDER)),
    );
    let dir = tmp.join(format!("fdb_plan_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let result = run(&dir, &options);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

/// A splitmix64 generator. The data is the same in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: i64) -> i64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as i64
    }
}

fn load(db: &Arc<Database>, orders: i64) -> Result<()> {
    let mut s = SqlSession::new(Arc::clone(db));
    for sql in [
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, country VARCHAR NOT NULL, language VARCHAR NOT NULL, tier VARCHAR NOT NULL)",
        "CREATE TABLE products (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, category BIGINT NOT NULL, price DOUBLE NOT NULL)",
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, status VARCHAR NOT NULL, created BIGINT NOT NULL, total DOUBLE NOT NULL, note VARCHAR)",
        "CREATE TABLE items (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, product BIGINT NOT NULL, quantity BIGINT NOT NULL)",
        "CREATE TABLE lists (space BIGINT NOT NULL, id BIGINT NOT NULL, name VARCHAR NOT NULL, active BIGINT NOT NULL)",
        "CREATE TABLE tasks (space BIGINT NOT NULL, id BIGINT NOT NULL, list BIGINT NOT NULL, title VARCHAR NOT NULL, done BIGINT NOT NULL)",
        "CREATE TABLE events (id BIGINT PRIMARY KEY, created BIGINT NOT NULL, session BIGINT NOT NULL)",
        "CREATE TABLE sessions (id BIGINT PRIMARY KEY, device VARCHAR NOT NULL)",
        "CREATE INDEX orders_customer ON orders (customer)",
        "CREATE INDEX orders_created ON orders (created)",
        "CREATE INDEX customers_name ON customers (name)",
        "CREATE INDEX items_order ON items (order_id)",
        "CREATE INDEX items_product ON items (product)",
        "CREATE UNIQUE INDEX lists_key ON lists (space, id)",
        "CREATE UNIQUE INDEX tasks_key ON tasks (space, id)",
        "CREATE INDEX tasks_list ON tasks (space, list)",
    ] {
        s.execute(sql)?;
    }
    let mut random = Random(1);
    let text = |s: String| Value::VarChar(s);
    let (customers, products) = (rows_of("customers", orders), rows_of("products", orders));
    let insert = |table: &str, row: &mut dyn FnMut(i64) -> Vec<Value>| -> Result<()> {
        let rows = rows_of(table, orders);
        let table = db.table_id(table)?;
        for first in (0..rows).step_by(10_000) {
            let mut txn = db.begin_txn();
            for id in first..(first + 10_000).min(rows) {
                txn.insert(table, row(id))?;
            }
            txn.commit()?;
        }
        Ok(())
    };
    insert("customers", &mut |id| {
        let country = match random.below(1000) {
            0..600 => "de",
            600 => "is",
            _ => COUNTRIES[random.below(8) as usize],
        };
        let tier = if random.below(20) == 0 {
            "gold"
        } else {
            "basic"
        };
        vec![
            INT(id),
            text(format!("customer {id}")),
            text(country.into()),
            text(country.into()),
            text(tier.into()),
        ]
    })?;
    insert("products", &mut |id| {
        vec![
            INT(id),
            text(format!("product {id}")),
            INT(random.below(20)),
            Value::Float64(random.below(100) as f64),
        ]
    })?;
    insert("orders", &mut |id| {
        let customer = match random.below(4) {
            0 => random.below(LARGE_CUSTOMERS),
            _ => random.below(customers),
        };
        let status = match random.below(1000) {
            0 => "failed",
            1..20 => "sent",
            20..50 => "open",
            _ => "done",
        };
        let created = random.below(NEWEST);
        // So many that the planner expects to find 20 of them soon.
        let note = match created < NEWEST / 10 {
            true => text("old".into()),
            false => Value::Null,
        };
        vec![
            INT(id),
            INT(customer),
            text(status.into()),
            INT(created),
            Value::Float64(random.below(1000) as f64),
            note,
        ]
    })?;
    insert("items", &mut |id| {
        vec![
            INT(id),
            INT(random.below(orders)),
            INT(random.below(products)),
            INT(1 + random.below(9)),
        ]
    })?;
    let lists = rows_of("lists", orders) / SPACES;
    insert("lists", &mut |i| {
        vec![
            INT(i % SPACES),
            INT(i / SPACES),
            text(format!("list {i}")),
            INT((random.below(10) == 0) as i64),
        ]
    })?;
    // A third of the tasks is in the first space.
    let mut ids = [0; SPACES as usize];
    insert("tasks", &mut |i| {
        let space = if i % 3 == 0 { 0 } else { random.below(SPACES) };
        let id = &mut ids[space as usize];
        *id += 1;
        vec![
            INT(space),
            INT(*id),
            INT(random.below(lists)),
            text(format!("task {i}")),
            INT((random.below(10) != 0) as i64),
        ]
    })?;
    insert("events", &mut |id| {
        vec![
            INT(id),
            INT(id * EVENT_STEP + random.below(EVENT_DISORDER)),
            // Four events each. Three of four sessions have none.
            INT(id / 4 * 4),
        ]
    })?;
    insert("sessions", &mut |id| {
        let device = if random.below(3) == 0 {
            "phone"
        } else {
            "laptop"
        };
        vec![INT(id), text(device.into())]
    })?;
    s.execute("CREATE VIEW named AS SELECT o.id, o.created, c.name FROM orders o LEFT JOIN customers c ON c.id = o.customer")?;
    s.execute("CREATE MATERIALIZED VIEW spent AS SELECT customer, SUM(total) AS total, COUNT(*) AS n FROM orders GROUP BY customer")?;
    Ok(())
}

const METHODS: [ForcedJoin; 4] = [
    ForcedJoin::No,
    ForcedJoin::Hash,
    ForcedJoin::LookUpLeft,
    ForcedJoin::LookUpRight,
];

/// The median of several runs of each plan. The plans take turns, so that a pause of the computer
/// hits all alike. A plan that is far slower than the fastest one runs only a few times.
fn measure(
    db: &Database,
    s: &mut SqlSession,
    plans: &[(ForcedJoin, PreparedStatement)],
    params: &[Value],
) -> Result<Vec<Duration>> {
    let mut times = vec![Vec::new(); plans.len()];
    let mut expected = None;
    for (method, plan) in plans {
        // If the parameters match far more or fewer rows than usual, the first execution makes
        // another plan for them, which needs the same method.
        db.set_join_method_for_tests(*method);
        // Fills the buffer pool. A plan that loses rows must not count as a fast one.
        let SqlResult::Query { rows, .. } = s.execute_prepared(plan, params)? else {
            panic!("a query has no rows")
        };
        let expected = *expected.get_or_insert(rows.len());
        assert_eq!(rows.len(), expected, "{}", plan.plan().explain());
    }
    db.set_join_method_for_tests(ForcedJoin::No);
    let start = Instant::now();
    for round in 0.. {
        let fastest: Option<Duration> = times.iter().flatten().min().copied();
        for (times, (_, plan)) in times.iter_mut().zip(plans) {
            // Once it is clear that a plan is much slower, a few runs are enough.
            if times.len() >= 5 && times.iter().min() > fastest.map(|f| f * 4).as_ref() {
                continue;
            }
            let start = Instant::now();
            s.execute_prepared(plan, params)?;
            times.push(start.elapsed());
        }
        if round >= 4 && start.elapsed() > Duration::from_millis(250) || round >= 2_000 {
            break;
        }
    }
    let median = |mut times: Vec<Duration>| {
        times.sort();
        times[times.len() / 2]
    };
    Ok(times.into_iter().map(median).collect())
}

/// The plans that are executed: those for the parameters, if they match far more or fewer rows than
/// usual.
fn explain(statement: &PreparedStatement) -> String {
    let mut plans = statement.plans_for_other_values();
    if plans.is_empty() {
        plans.push(statement.plan());
    }
    let plans: Vec<_> = plans.iter().map(|plan| plan.explain()).collect();
    plans.join("\n\n")
}

fn open(dir: &Path) -> Result<Arc<Database>> {
    let config = DbConfig {
        sync_on_commit: false,
        buffer_pool_pages: 8192,
        ..DbConfig::default()
    };
    Ok(Arc::new(Database::open(dir, config)?))
}

/// What the planner takes for the size of each table. Nothing may read them before, because that
/// can correct it.
fn print_sizes(db: &Database, orders: i64) -> Result<()> {
    println!("| Table | Rows, estimated after opening | Real |");
    println!("| --- | --- | --- |");
    for table in TABLES {
        let all = RowId(0)..RowId(u64::MAX);
        let estimated = db.split_table_morsels(db.table_id(table)?, all, 1)?;
        let rows = rows_of(table, orders);
        println!("| {table} | {} | {rows} |", estimated.est_row_count);
    }
    println!();
    Ok(())
}

fn run(dir: &Path, options: &Options) -> Result<()> {
    let db = open(dir)?;
    let start = Instant::now();
    load(&db, options.orders)?;
    println!(
        "loaded {} orders in {:.1} s\n",
        options.orders,
        start.elapsed().as_secs_f64()
    );
    // While it writes them, the database learns things about its tables that it does not know later.
    db.checkpoint()?;
    drop(db);
    let db = open(dir)?;
    print_sizes(&db, options.orders)?;
    let mut s = SqlSession::new(Arc::clone(&db));
    let ms = |time: Duration| time.as_secs_f64() * 1e3;
    println!("Milliseconds, medians. `Ratio` is the chosen plan over the fastest one.\n");
    println!("| Query | Chosen | Hash join | Look up left | Look up right | Ratio | Prepare |");
    println!("| --- | --- | --- | --- | --- | --- | --- |");
    let (mut logarithms, mut over, mut worst) = (0.0, 0, 0.0f64);
    let queries: Vec<_> = (queries(options.orders).into_iter())
        .filter(|(name, ..)| !options.reads && name.contains(&options.only))
        .collect();
    let mut explained = String::new();
    for (name, sql, params) in &queries {
        let sql = &fill(sql, options.orders);
        let mut plans = Vec::new();
        for method in METHODS {
            db.set_join_method_for_tests(method);
            plans.push((method, s.prepare(sql)?));
        }
        db.set_join_method_for_tests(ForcedJoin::No);
        let mut prepare = Vec::new();
        for _ in 0..21 {
            let start = Instant::now();
            s.prepare(sql)?;
            prepare.push(start.elapsed());
        }
        prepare.sort();
        let times = measure(&db, &mut s, &plans, params)?;
        let ratio = ms(times[0]) / ms(*times.iter().min().unwrap());
        logarithms += ratio.ln();
        over += (ratio > 1.5) as usize;
        worst = worst.max(ratio);
        let cells: Vec<_> = times
            .iter()
            .map(|&time| format!("{:.3}", ms(time)))
            .collect();
        println!(
            "| {name} | {} | {ratio:.2} | {:.3} |",
            cells.join(" | "),
            ms(prepare[10])
        );
        if options.explain {
            explained += &format!("\n## {name}\n\n{}\n", explain(&plans[0].1));
        }
    }
    if !queries.is_empty() {
        println!(
            "\nOver the fastest plan: {:.2} times on average (geometric), {worst:.2} times at worst, more than 1.5 times for {over} of {} queries",
            (logarithms / queries.len() as f64).exp(),
            queries.len()
        );
    }
    compare_reads(&db, &mut s, options, &mut explained)?;
    println!("{explained}");
    Ok(())
}

/// Each query of [`reads`] against its version by hand.
fn compare_reads(
    db: &Database,
    s: &mut SqlSession,
    options: &Options,
    explained: &mut String,
) -> Result<()> {
    println!("\n| Query | As written | By hand | Ratio | Prepare |");
    println!("| --- | --- | --- | --- | --- |");
    let ms = |time: Duration| time.as_secs_f64() * 1e3;
    let (mut count, mut over) = (0, 0);
    for (name, sql, by_hand, params) in reads() {
        if !name.contains(&options.only) {
            continue;
        }
        let (sql, by_hand) = (fill(sql, options.orders), fill(by_hand, options.orders));
        let plans = [&sql, &by_hand].map(|sql| Ok((ForcedJoin::No, s.prepare(sql)?)));
        let plans = plans.into_iter().collect::<Result<Vec<_>>>()?;
        let mut rows = Vec::new();
        for (_, plan) in &plans {
            let SqlResult::Query { rows: found, .. } = s.execute_prepared(plan, &params)? else {
                panic!("{name} returns no rows")
            };
            let mut found: Vec<_> = found.iter().map(|row| format!("{row:?}")).collect();
            found.sort();
            rows.push(found);
        }
        assert_eq!(rows[0], rows[1], "{name}");
        let mut prepare = Vec::new();
        for _ in 0..21 {
            let start = Instant::now();
            s.prepare(&sql)?;
            prepare.push(start.elapsed());
        }
        prepare.sort();
        let times = measure(db, s, &plans, &params)?;
        let ratio = ms(times[0]) / ms(times[1]);
        count += 1;
        // The goal of the planner's specification.
        over += (ratio > 2.0 && ms(times[0]) >= 0.1) as usize;
        println!(
            "| {name} | {:.3} | {:.3} | {ratio:.2} | {:.3} |",
            ms(times[0]),
            ms(times[1]),
            ms(prepare[10])
        );
        if options.explain {
            *explained += &format!("\n## {name}\n\n{}\n", explain(&plans[0].1));
        }
    }
    println!("\nMore than twice the time by hand, and more than 0.1 ms: {over} of {count} queries");
    Ok(())
}
