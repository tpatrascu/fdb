//! A `LocalView` works in a process that may not open files or start threads, as an app in a sandbox.
//!
//! This program has its own `main`, because the usual one runs tests on other threads. On the main
//! thread, the C library has to open `/proc/self/maps` to find the end of the stack, and cannot.

#[cfg(target_os = "linux")]
mod support;

#[cfg(not(target_os = "linux"))]
fn main() {
    println!("limits of a process are only tested on Linux");
}

#[cfg(target_os = "linux")]
fn main() {
    linux::main();
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fmt::Write;
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::process::Command;

    use fdb::{ExecBatch, Result, Value};
    use fdb_query::local::{LocalChanges, LocalLimits, LocalQuery, LocalTable, LocalView};

    use crate::support::local_views::{Query, Random, kinds, tables};

    const NAME: &str = "every_kind_of_view_works_without_files_and_threads";
    const CHILD: &str = "FDB_LOCAL_VIEW_SANDBOX";

    pub fn main() {
        if std::env::var_os(CHILD).is_some() {
            forbid_files_and_threads();
            print!("{}", run_all());
            return;
        }
        // What `cargo test` and other tools pass to a test program.
        let mut wanted = true;
        let mut list = false;
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--list" => list = true,
                "--ignored" => wanted = false,
                "--skip" => wanted &= !args.next().is_some_and(|name| NAME.contains(&name)),
                "--test-threads" | "--format" | "--color" | "-Z" => _ = args.next(),
                arg if arg.starts_with('-') => {}
                filter => wanted &= NAME.contains(filter),
            }
        }
        if list {
            if wanted {
                println!("{NAME}: test");
            }
            return;
        }
        if wanted {
            compare_with_a_child();
            println!("test {NAME} ... ok");
        }
        let (passed, filtered) = (u8::from(wanted), u8::from(!wanted));
        println!(
            "\ntest result: ok. {passed} passed; 0 failed; 0 ignored; 0 measured; \
             {filtered} filtered out\n"
        );
    }

    fn compare_with_a_child() {
        let program = std::env::current_exe().unwrap();
        let child = Command::new(program).env(CHILD, "1").output().unwrap();
        let errors = String::from_utf8_lossy(&child.stderr);
        assert!(child.status.success(), "{}: {errors}", child.status);
        let expected = run_all();
        assert!(expected.lines().count() > 10 * kinds().len());
        let found = String::from_utf8(child.stdout).unwrap();
        for (found, expected) in found.lines().zip(expected.lines()) {
            assert_eq!(found, expected);
        }
        assert_eq!(found.len(), expected.len());
    }

    /// From here on, this process cannot open anything or start a thread.
    fn forbid_files_and_threads() {
        // SAFETY: both only return a number.
        let (process, thread) = unsafe { (libc::getpid(), libc::gettid()) };
        assert_eq!(process, thread, "this must be the main thread");
        // The lowest number that is free. A new file would get it or a higher one.
        let free = File::open("/dev/null").unwrap().as_raw_fd();
        limit(libc::RLIMIT_NOFILE, free as libc::rlim_t);
        limit(libc::RLIMIT_NPROC, 0);
        let error = File::open("/proc/self/maps").unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EMFILE), "{error}");
        assert!(
            std::thread::Builder::new().spawn(|| {}).is_err(),
            "a thread could start. The limit does not apply to root, so run this test as another user"
        );
    }

    fn limit(resource: libc::__rlimit_resource_t, value: libc::rlim_t) {
        let limit = libc::rlimit {
            rlim_cur: value,
            rlim_max: value,
        };
        // SAFETY: `limit` is valid for the call, which only reads it.
        let result = unsafe { libc::setrlimit(resource, &limit) };
        assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
    }

    /// What each view contains and how it changes, as text.
    fn run_all() -> String {
        let mut shown = String::new();
        for query in kinds() {
            writeln!(shown, "{}", query.name).unwrap();
            run(&query, &mut shown).unwrap_or_else(|e| panic!("{}: {e}", query.name));
        }
        shown
    }

    fn run(kind: &Query, shown: &mut String) -> Result<()> {
        let tables = tables();
        let query = LocalQuery::new(&tables, &kind.types(), &kind.sql, None)?;
        let mut rows = Rows::new();
        for _ in 0..200 {
            rows.change(1);
        }
        let limits = LocalLimits::memory(8 << 20);
        let mut view = LocalView::create(&query, &kind.values(), limits.clone(), |name, add| {
            add(rows.all(&tables, name)?)
        })?;
        show(shown, "created", &view.rows())?;
        for _ in 0..10 {
            let (t, u) = rows.change(8);
            let changes = [
                ("t", weighted(&tables[0], &t)?),
                ("u", weighted(&tables[1], &u)?),
            ];
            show(shown, "change", &view.apply(&changes)?)?;
        }
        // The same as a view that is created now.
        let again = LocalView::create(&query, &kind.values(), limits, |name, add| {
            add(rows.all(&tables, name)?)
        })?;
        let (mut kept, mut created) = (String::new(), String::new());
        show(&mut kept, "rows", &view.rows())?;
        show(&mut created, "rows", &again.rows())?;
        assert_eq!(kept, created, "{}", kind.name);
        shown.push_str(&kept);
        Ok(())
    }

    fn show(shown: &mut String, what: &str, rows: &LocalChanges) -> Result<()> {
        let rows = rows.to_vec()?;
        let mut rows: Vec<_> = rows.iter().map(|(row, w)| format!("{w} {row:?}")).collect();
        rows.sort();
        writeln!(shown, "{what}: {}", rows.join(", ")).unwrap();
        Ok(())
    }

    fn weighted(table: &LocalTable, rows: &[(Vec<Value>, i64)]) -> Result<ExecBatch> {
        let batch = table.batch(rows.iter().map(|(row, _)| row.clone()))?;
        let weights: Vec<_> = rows.iter().map(|(_, weight)| *weight).collect();
        ExecBatch::with_weights(batch, weights.into())
    }

    type Changes = Vec<(Vec<Value>, i64)>;

    /// The present rows of both tables.
    struct Rows {
        random: Random,
        next: i64,
        t: Vec<Vec<Value>>,
        u: Vec<Vec<Value>>,
    }

    impl Rows {
        fn new() -> Self {
            Self {
                random: Random(0x5a_4db0),
                next: 0,
                t: Vec::new(),
                u: Vec::new(),
            }
        }

        fn all(&self, tables: &[LocalTable; 2], name: &str) -> Result<arrow_array::RecordBatch> {
            match name {
                "t" => tables[0].batch(self.t.iter().cloned()),
                _ => tables[1].batch(self.u.iter().cloned()),
            }
        }

        fn text(&mut self) -> Value {
            match self.random.below(6) {
                0 => Value::Null,
                1..=2 => {
                    let number = self.random.below(5);
                    Value::VarChar(format!("a longer text with number {number}"))
                }
                _ => Value::VarChar(["", "abc", "B"][self.random.below(3) as usize].into()),
            }
        }

        fn change(&mut self, rows: usize) -> (Changes, Changes) {
            let (mut t, mut u) = (Vec::new(), Vec::new());
            for _ in 0..rows {
                match self.random.below(10) {
                    0..=5 => {
                        self.next += 1;
                        let n = match self.random.below(5) {
                            0 => Value::Null,
                            n => Value::Int64(n as i64),
                        };
                        let x = match self.random.below(4) {
                            0 => Value::Null,
                            x => Value::Float64(x as f64 - 1.5),
                        };
                        let tags = match self.random.below(3) {
                            0 => Value::Null,
                            count => Value::List {
                                elem: fdb_query::types::ScalarType::VarChar,
                                depth: std::num::NonZeroU8::MIN,
                                values: (0..count).map(|_| self.text()).collect(),
                            },
                        };
                        let g = Value::Int64(self.random.below(6) as i64);
                        let row = vec![Value::Int64(self.next), g, n, x, self.text(), tags];
                        t.push((row.clone(), 1));
                        self.t.push(row);
                    }
                    6..=7 if !self.t.is_empty() => {
                        let at = self.random.below(self.t.len() as u64) as usize;
                        t.push((self.t.swap_remove(at), -1));
                    }
                    8 if self.u.len() > 5 => {
                        let at = self.random.below(self.u.len() as u64) as usize;
                        u.push((self.u.swap_remove(at), -1));
                    }
                    _ => {
                        let row = vec![Value::Int64(self.random.below(8) as i64), self.text()];
                        u.push((row.clone(), 1));
                        self.u.push(row);
                    }
                }
            }
            (t, u)
        }
    }
}
