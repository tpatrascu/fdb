//! Interactive SQL REPL and script runner for `fdb`.
//!
//! Usage:
//!   fdb-sql <db_dir> [--page-size <bytes>] [-c "<sql>"]

use std::env;
use std::io::{self, BufRead, IsTerminal, Write};
use std::process;
use std::sync::Arc;
use std::time::Instant;

use fdb::sql::binder::parse_sql_statements;
use fdb::{DEFAULT_PAGE_SIZE, Database, DbConfig, SqlSession};

fn usage() {
    eprintln!(
        "Usage: fdb-sql <db_dir> [--page-size <8192|16384|32768|65536>] [-c \"<sql>\"]\n\
         \n\
         Opens (or creates) an fdb database directory and starts an interactive SQL REPL,\n\
         or executes SQL statements from -c or piped stdin."
    );
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() || args.iter().any(|a| a == "-h" || a == "--help") {
        usage();
        process::exit(if args.is_empty() { 2 } else { 0 });
    }

    let mut db_dir: Option<String> = None;
    let mut page_size: usize = DEFAULT_PAGE_SIZE;
    let mut command_sql: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-c" | "--command" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("Error: -c requires a SQL string argument");
                    process::exit(2);
                }
                command_sql = Some(args[i].clone());
            }
            "--page-size" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("Error: --page-size requires a byte size");
                    process::exit(2);
                }
                page_size = args[i].parse().unwrap_or_else(|_| {
                    eprintln!("Error: invalid --page-size '{}'", args[i]);
                    process::exit(2);
                });
            }
            other if other.starts_with('-') => {
                eprintln!("Error: unknown flag '{other}'");
                usage();
                process::exit(2);
            }
            dir => {
                if db_dir.is_some() {
                    eprintln!("Error: unexpected positional argument '{dir}'");
                    process::exit(2);
                }
                db_dir = Some(dir.to_string());
            }
        }
        i += 1;
    }

    let Some(dir) = db_dir else {
        usage();
        process::exit(2);
    };

    let config = DbConfig {
        page_size,
        ..DbConfig::default()
    };
    let db = match Database::open(&dir, config) {
        Ok(db) => Arc::new(db),
        Err(e) => {
            eprintln!("Failed to open database '{dir}': {e}");
            process::exit(1);
        }
    };

    let mut session = SqlSession::new(Arc::clone(&db));

    if let Some(sql) = command_sql {
        if !run_sql_chunk(&mut session, &sql, false) {
            process::exit(1);
        }
        return;
    }

    let stdin = io::stdin();
    let interactive = stdin.is_terminal();
    let mut show_timing = false;

    if interactive {
        let st = db.stats();
        println!(
            "fdb-sql ({} KiB pages, {} table(s)) — type .help for commands, .quit to exit",
            st.page_size / 1024,
            st.table_count
        );
    }

    let mut buffer = String::new();
    let mut reader = stdin.lock();
    let mut line = String::new();

    loop {
        if interactive {
            let prompt = if !buffer.is_empty() {
                "...> "
            } else if session.in_transaction() {
                "fdb*> "
            } else {
                "fdb> "
            };
            print!("{prompt}");
            let _ = io::stdout().flush();
        }

        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => {
                // EOF: execute any trailing buffered SQL without semicolon.
                let tail = buffer.trim();
                if !tail.is_empty() {
                    let ok = run_sql_chunk(&mut session, tail, show_timing);
                    if !interactive && !ok {
                        process::exit(1);
                    }
                }
                if interactive {
                    println!();
                }
                break;
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("I/O error: {e}");
                process::exit(1);
            }
        }

        let trimmed = line.trim();
        if buffer.is_empty() && trimmed.is_empty() {
            continue;
        }
        if buffer.is_empty() && trimmed.starts_with('.') {
            if handle_dot_command(&mut session, trimmed, &mut show_timing) {
                break;
            }
            continue;
        }

        buffer.push_str(&line);
        if statement_buffer_complete(&buffer) {
            let chunk = std::mem::take(&mut buffer);
            let ok = run_sql_chunk(&mut session, &chunk, show_timing);
            if !interactive && !ok {
                process::exit(1);
            }
        }
    }
}

fn run_sql_chunk(session: &mut SqlSession, sql: &str, show_timing: bool) -> bool {
    let stmts = match parse_sql_statements(sql) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Error: {e}");
            return false;
        }
    };
    for stmt in stmts {
        let t0 = Instant::now();
        match session.execute(&stmt) {
            Ok(res) => {
                let elapsed = t0.elapsed();
                println!("{}", res.format_pretty());
                if show_timing {
                    if elapsed.as_micros() < 1_000 {
                        println!("Time: {} µs", elapsed.as_micros());
                    } else {
                        println!("Time: {:.3} ms", elapsed.as_secs_f64() * 1_000.0);
                    }
                }
            }
            Err(e) => {
                eprintln!("Error: {e}");
                return false;
            }
        }
    }
    true
}

/// Returns `true` when the REPL should exit.
fn handle_dot_command(session: &mut SqlSession, cmd: &str, show_timing: &mut bool) -> bool {
    let parts: Vec<&str> = cmd.split_whitespace().collect();
    match parts[0] {
        ".quit" | ".exit" | ".q" => return true,
        ".help" | ".h" => {
            println!(
                "Commands:\n\
                 \x20 .tables           List tables and live DBSP materialized views\n\
                 \x20 .schema [name]    Describe one table/view or all tables\n\
                 \x20 .stats            Show database & buffer pool statistics\n\
                 \x20 .timing           Toggle per-query timing display\n\
                 \x20 .checkpoint       Run durable WAL checkpoint\n\
                 \x20 .quit / .exit     Exit REPL\n\
                 \n\
                 SQL statements end with ';'. Supports CREATE/ALTER/DROP TABLE,\n\
                 CREATE/DROP MATERIALIZED VIEW (DBSP), INSERT/UPDATE/DELETE [RETURNING],\n\
                 SELECT (JOIN, GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET, DISTINCT),\n\
                 BEGIN/COMMIT/ROLLBACK, EXPLAIN, SHOW TABLES, DESCRIBE, VACUUM, CHECKPOINT."
            );
        }
        ".tables" => {
            let _ = run_sql_chunk(session, "SHOW TABLES", *show_timing);
        }
        ".schema" => {
            if parts.len() >= 2 {
                let sql = format!("DESCRIBE {}", parts[1]);
                let _ = run_sql_chunk(session, &sql, *show_timing);
            } else {
                let tables = session.db().list_tables();
                let views = session.db().list_views();
                if tables.is_empty() && views.is_empty() {
                    println!("(no tables or materialized views)");
                }
                for t in tables {
                    println!("-- TABLE {t}");
                    let _ = run_sql_chunk(session, &format!("DESCRIBE {t}"), false);
                }
                for v in views {
                    println!("-- MATERIALIZED VIEW {v}");
                    let _ = run_sql_chunk(session, &format!("DESCRIBE {v}"), false);
                }
            }
        }
        ".stats" => {
            let st = session.db().stats();
            println!(
                "page_size: {} B | pages_allocated: {} | tables: {} | commit_ts: {} | lsn: {}\n\
                 buffer_pool: resident={}/{} hits={} misses={} inplace_mutations={} cow_clones={} evictions={}",
                st.page_size,
                st.total_pages_allocated,
                st.table_count,
                st.latest_commit_ts,
                st.current_lsn.0,
                st.buffer_pool.resident_pages,
                st.buffer_pool.capacity_pages,
                st.buffer_pool.hits,
                st.buffer_pool.misses,
                st.buffer_pool.inplace_mutations,
                st.buffer_pool.cow_clones,
                st.buffer_pool.evictions,
            );
        }
        ".timing" => {
            *show_timing = !*show_timing;
            println!("Timing is {}", if *show_timing { "on" } else { "off" });
        }
        ".checkpoint" => {
            let _ = run_sql_chunk(session, "CHECKPOINT", *show_timing);
        }
        other => {
            eprintln!("Unknown command '{other}'. Type .help for available commands.");
        }
    }
    false
}

/// Returns true once `buf` ends with a semicolon outside quotes and `--` comments.
fn statement_buffer_complete(buf: &str) -> bool {
    let mut in_single = false;
    let mut in_double = false;
    let mut last_non_ws = None;
    let mut chars = buf.chars().peekable();
    while let Some(c) = chars.next() {
        if !in_single && !in_double && c == '-' && chars.peek() == Some(&'-') {
            chars.next();
            for nc in chars.by_ref() {
                if nc == '\n' {
                    break;
                }
            }
            continue;
        }
        if c == '\'' && !in_double {
            if in_single && chars.peek() == Some(&'\'') {
                chars.next();
                continue;
            }
            in_single = !in_single;
            last_non_ws = Some(c);
            continue;
        }
        if c == '"' && !in_single {
            in_double = !in_double;
            last_non_ws = Some(c);
            continue;
        }
        if !c.is_whitespace() {
            last_non_ws = Some(c);
        }
    }
    !in_single && !in_double && last_non_ws == Some(';')
}
