//! `plan-bench`: how good the plans of joins are. Runs each query with the plan that the planner
//! chooses, and with each method forced on all of its joins: a hash join, or looking up the rows of
//! one side in an index. Prints how many times longer the chosen plan takes than the fastest one.
//! A better plan with another order of the joins may exist.
//!
//! ```text
//! cargo run --release --bin plan-bench -- [--orders 100000] [--only TEXT] [--explain]
//! ```
//!
//! `--only` runs the queries whose name contains the text, and `--explain` also prints their plans.
//! With 100,000 orders it takes about a minute, and about 300 MiB in a directory of its own under
//! `$TMPDIR`, which has to be on a local disk.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fdb::sql::opt::stats::ForcedJoin;
use fdb::{Database, DbConfig, PreparedStatement, Result, SqlSession, Value};

mod bench_tmp;

/// Files and memory for each order, with its items and its share of the other tables.
const DISK_PER_ORDER: u64 = 4 << 10;
const RAM_PER_ORDER: u64 = 4 << 10;

/// The first 20 customers have a quarter of all orders.
const LARGE_CUSTOMERS: i64 = 20;
const SPACES: i64 = 20;
const COUNTRIES: [&str; 8] = ["at", "ch", "es", "fr", "it", "nl", "pl", "se"];

const INT: fn(i64) -> Value = Value::Int64;

/// Name, SQL and parameters. Numbers in the names are those for 100,000 orders.
fn queries() -> Vec<(&'static str, &'static str, Vec<Value>)> {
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
    ]
}

struct Options {
    orders: i64,
    only: String,
    explain: bool,
}

fn options() -> std::result::Result<Options, String> {
    let mut options = Options {
        orders: 100_000,
        only: String::new(),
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
        eprintln!("{error}\nusage: plan-bench [--orders N] [--only TEXT] [--explain]");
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
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer BIGINT NOT NULL, status VARCHAR NOT NULL, created BIGINT NOT NULL, total DOUBLE NOT NULL)",
        "CREATE TABLE items (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, product BIGINT NOT NULL, quantity BIGINT NOT NULL)",
        "CREATE TABLE lists (space BIGINT NOT NULL, id BIGINT NOT NULL, name VARCHAR NOT NULL, active BIGINT NOT NULL)",
        "CREATE TABLE tasks (space BIGINT NOT NULL, id BIGINT NOT NULL, list BIGINT NOT NULL, title VARCHAR NOT NULL, done BIGINT NOT NULL)",
        "CREATE INDEX orders_customer ON orders (customer)",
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
    let (customers, products) = (orders / 5, orders / 50);
    let insert = |table: &str, rows: i64, row: &mut dyn FnMut(i64) -> Vec<Value>| -> Result<()> {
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
    insert("customers", customers, &mut |id| {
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
    insert("products", products, &mut |id| {
        vec![
            INT(id),
            text(format!("product {id}")),
            INT(random.below(20)),
            Value::Float64(random.below(100) as f64),
        ]
    })?;
    insert("orders", orders, &mut |id| {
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
        vec![
            INT(id),
            INT(customer),
            text(status.into()),
            INT(random.below(1 << 40)),
            Value::Float64(random.below(1000) as f64),
        ]
    })?;
    insert("items", orders * 3, &mut |id| {
        vec![
            INT(id),
            INT(random.below(orders)),
            INT(random.below(products)),
            INT(1 + random.below(9)),
        ]
    })?;
    let lists = orders / 20 / SPACES;
    insert("lists", lists * SPACES, &mut |i| {
        vec![
            INT(i % SPACES),
            INT(i / SPACES),
            text(format!("list {i}")),
            INT((random.below(10) == 0) as i64),
        ]
    })?;
    // A third of the tasks is in the first space.
    let mut ids = [0; SPACES as usize];
    insert("tasks", orders, &mut |i| {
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
/// hits all alike. A plan that is far slower than the fastest one runs only once.
fn measure(
    s: &mut SqlSession,
    plans: &[PreparedStatement],
    params: &[Value],
) -> Result<Vec<Duration>> {
    let mut times = vec![Vec::new(); plans.len()];
    for plan in plans {
        // Fills the buffer pool.
        s.execute_prepared(plan, params)?;
    }
    let start = Instant::now();
    for round in 0.. {
        let fastest: Option<Duration> = times.iter().flatten().min().copied();
        for (times, plan) in times.iter_mut().zip(plans) {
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

fn run(dir: &Path, options: &Options) -> Result<()> {
    let config = DbConfig {
        sync_on_commit: false,
        buffer_pool_pages: 8192,
        ..DbConfig::default()
    };
    let db = Arc::new(Database::open(dir, config)?);
    let start = Instant::now();
    load(&db, options.orders)?;
    println!(
        "loaded {} orders in {:.1} s\n",
        options.orders,
        start.elapsed().as_secs_f64()
    );
    let mut s = SqlSession::new(Arc::clone(&db));
    let ms = |time: Duration| time.as_secs_f64() * 1e3;
    println!("Milliseconds, medians. `Ratio` is the chosen plan over the fastest one.\n");
    println!("| Query | Chosen | Hash join | Look up left | Look up right | Ratio | Prepare |");
    println!("| --- | --- | --- | --- | --- | --- | --- |");
    let (mut logarithms, mut over, mut worst) = (0.0, 0, 0.0f64);
    let queries: Vec<_> = (queries().into_iter())
        .filter(|(name, ..)| name.contains(&options.only))
        .collect();
    let mut explained = String::new();
    for (name, sql, params) in &queries {
        let mut plans = Vec::new();
        for method in METHODS {
            db.set_join_method_for_tests(method);
            plans.push(s.prepare(sql)?);
        }
        db.set_join_method_for_tests(ForcedJoin::No);
        let mut prepare = Vec::new();
        for _ in 0..21 {
            let start = Instant::now();
            s.prepare(sql)?;
            prepare.push(start.elapsed());
        }
        prepare.sort();
        let times = measure(&mut s, &plans, params)?;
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
            explained += &format!("\n## {name}\n\n{}\n", plans[0].plan().explain());
        }
    }
    if !queries.is_empty() {
        println!(
            "\nOver the fastest plan: {:.2} times on average (geometric), {worst:.2} times at worst, more than 1.5 times for {over} of {} queries",
            (logarithms / queries.len() as f64).exp(),
            queries.len()
        );
    }
    println!("{explained}");
    Ok(())
}
