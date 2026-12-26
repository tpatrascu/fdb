//! Interactive SQL REPL and script runner for `fdb`.
//!
//! Usage:
//!   fdb-sql <db_dir> [--page-size <bytes>] [--user <name>] [-c "<sql>"]

use std::env;
use std::io::{self, BufRead, IsTerminal, Write};
use std::process;
use std::sync::Arc;
use std::time::Instant;

use fdb::sql::binder::{parse_sql_statements, statement_buffer_complete};
use fdb::{DEFAULT_PAGE_SIZE, Database, DbConfig, SqlSession};

fn usage() {
    eprintln!(
        "Usage: fdb-sql <db_dir> [--page-size <8192|16384|32768|65536>] [--user <name>] [-c \"<sql>\"]\n\
         \n\
         Opens (or creates) an fdb database directory and starts an interactive SQL REPL,\n\
         or executes SQL statements from -c or piped stdin.\n\
         \n\
         With --user, SQL runs with the rights of this database user."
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
    let mut user: Option<String> = None;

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
            "--user" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("Error: --user requires the name of a database user");
                    process::exit(2);
                }
                user = Some(args[i].clone());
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
    if let Err(e) = session.set_user(user.as_deref()) {
        eprintln!("Error: {e}");
        process::exit(1);
    }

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
                 \x20 .tables           List tables and views\n\
                 \x20 .indexes [table]  List secondary, UNIQUE, and PRIMARY KEY indexes\n\
                 \x20 .schema [name]    Describe one or all tables and views\n\
                 \x20 .stats            Show database & buffer pool statistics\n\
                 \x20 .timing           Toggle per-query timing display\n\
                 \x20 .checkpoint       Run durable WAL checkpoint\n\
                 \x20 .quit / .exit     Exit REPL\n\
                 \n\
                 SQL statements end with ';'. Supports CREATE/ALTER/DROP TABLE (PRIMARY KEY, UNIQUE),\n\
                 ALTER DATABASE SET/RESET CDC, ALTER TABLE ... ENABLE/DISABLE CDC | SET/RESET CDC RETENTION,\n\
                 ALTER MATERIALIZED VIEW ... SET/RESET CDC RETENTION, SHOW CDC CONFIG/OBJECTS,\n\
                 CREATE [UNIQUE] INDEX, DROP INDEX,\n\
                 CREATE VIEW [IF NOT EXISTS] name [(columns)] AS query\n\
                     [WITH [LOCAL | CASCADED] CHECK OPTION],\n\
                 CREATE TRIGGER name INSTEAD OF INSERT | UPDATE | DELETE ON view\n\
                     FOR EACH ROW [WHEN (condition)] BEGIN statement; ... END,\n\
                 DROP TRIGGER [IF EXISTS] name ON view, SHOW TRIGGERS [ON view],\n\
                 CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [REFRESH SYNC | REFRESH ASYNC] AS query,\n\
                 DROP [MATERIALIZED] VIEW [IF EXISTS] name,\n\
                 INSERT [... ON CONFLICT DO NOTHING/UPDATE] / UPDATE / DELETE [RETURNING],\n\
                 SELECT (JOIN, GROUP BY, HAVING, WINDOW, CTE, SET OPS, ORDER BY, LIMIT/OFFSET, DISTINCT),\n\
                 BEGIN/COMMIT/ROLLBACK, EXPLAIN [LOGICAL | DBSP], SHOW TABLES/INDEXES,\n\
                 DESCRIBE, VACUUM, CHECKPOINT."
            );
        }
        ".tables" => {
            let _ = run_sql_chunk(session, "SHOW TABLES", *show_timing);
        }
        ".indexes" => {
            let sql = if parts.len() >= 2 {
                format!("SHOW INDEXES ON {}", parts[1])
            } else {
                "SHOW INDEXES".to_string()
            };
            let _ = run_sql_chunk(session, &sql, *show_timing);
        }
        ".schema" => {
            if parts.len() >= 2 {
                // A quoted name may contain spaces.
                let name = cmd.trim().strip_prefix(parts[0]).unwrap_or(parts[1]);
                let sql = format!("DESCRIBE {}", name.trim());
                let _ = run_sql_chunk(session, &sql, *show_timing);
            } else {
                match session.execute("SHOW TABLES") {
                    Ok(fdb::SqlResult::Query { rows, .. }) => {
                        if rows.is_empty() {
                            println!("(no tables or views)");
                        }
                        for row in rows {
                            if let [fdb::Value::VarChar(name), fdb::Value::VarChar(kind)] =
                                row.as_slice()
                            {
                                println!("-- {kind} {name}");
                                let quoted = name.replace('"', "\"\"");
                                let _ = run_sql_chunk(
                                    session,
                                    &format!("DESCRIBE \"{quoted}\""),
                                    false,
                                );
                            }
                        }
                    }
                    Ok(_) => unreachable!("SHOW TABLES returns rows"),
                    Err(e) => eprintln!("{e}"),
                }
            }
        }
        ".stats" => {
            let st = session.db().stats();
            println!(
                "page_size: {} B | pages_allocated: {} | tables: {} | commit_ts: {} | lsn: {}\n\
                 buffer_pool: resident={}/{} hits={} misses={} inplace_mutations={} cow_clones={} evictions={}\n\
                 data_written: {} B",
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
                st.data_bytes_written,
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
