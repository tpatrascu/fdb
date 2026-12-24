//! SQL, execution and DBSP must work without storage, see `specs/crates.md`. Until their files are
//! a crate of their own, this test does what the compiler will do then: it fails if a file that
//! will move uses something that stays.
//!
//! It resolves names like the compiler does, through `use`, `super::*` and `pub use`, because many
//! files get their names from their parent. It does not know types. A method that returns something
//! of the storage is only found where its type is named.
//!
//! The exceptions are what is left to do. One that is no longer needed fails the test as well, so
//! the lists only get shorter.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

/// What moves to the crate `fdb-query`. A folder stands for all files in it.
const MOVES: &[&str] = &[
    "checksum.rs",
    "dbsp/circuit/",
    "dbsp/operator.rs",
    "dbsp/ops/",
    "dbsp/retire.rs",
    "dbsp/zset.rs",
    "error.rs",
    "exec/batch.rs",
    "exec/block.rs",
    "exec/group_index.rs",
    "exec/join_core.rs",
    "exec/keys.rs",
    "exec/mod.rs",
    "exec/pipeline/agg/",
    "exec/pipeline/join/build.rs",
    "exec/pipeline/join/evaluator.rs",
    "exec/pipeline/join/grace.rs",
    "exec/pipeline/join/keyed.rs",
    "exec/pipeline/join/mod.rs",
    "exec/pipeline/join/nlj.rs",
    "exec/pipeline/join/probe.rs",
    "exec/pipeline/join/repartition.rs",
    "exec/pipeline/join/sip.rs",
    "exec/pipeline/join/skew.rs",
    "exec/pipeline/join/table.rs",
    "exec/pipeline/join/temporal.rs",
    "exec/pipeline/join/tests.rs",
    "exec/pipeline/keyed_state.rs",
    "exec/pipeline/mod.rs",
    "exec/pipeline/multiway_join.rs",
    "exec/pipeline/plan.rs",
    "exec/pipeline/pool.rs",
    "exec/pipeline/pressure.rs",
    "exec/pipeline/read_sweep_tests.rs",
    "exec/pipeline/recursive.rs",
    "exec/pipeline/recursive_group.rs",
    "exec/pipeline/scan.rs",
    "exec/pipeline/scheduler/",
    "exec/pipeline/sort/",
    "exec/pipeline/spool.rs",
    "exec/pipeline/table_func.rs",
    "exec/pipeline/window/",
    "exec/selection.rs",
    "exec/spill/",
    "exec/stop.rs",
    "exec/telemetry.rs",
    "exec/vec_expr/",
    "exec/xxh3.rs",
    "index/key.rs",
    "private_fs.rs",
    "sql/binder/aggregate.rs",
    "sql/binder/budget.rs",
    "sql/binder/catalog.rs",
    "sql/binder/expr.rs",
    "sql/binder/hir.rs",
    "sql/binder/mod.rs",
    "sql/binder/preprocess.rs",
    "sql/binder/query.rs",
    "sql/binder/row.rs",
    "sql/binder/scope.rs",
    "sql/binder/window.rs",
    "sql/expr.rs",
    "sql/expr/",
    "sql/ir/",
    "sql/opt/",
    "sql/planner.rs",
    "sql/settings.rs",
    "sql/types.rs",
    "stack.rs",
    "types.rs",
];

/// What stays in `fdb`.
const STAYS: &[&str] = &[
    "bin/",
    "btree/",
    "cdc/",
    "db/",
    "dbsp/checkpoint.rs",
    "dbsp/mod.rs",
    "dbsp/step.rs",
    "dbsp/usage.rs",
    "dbsp/view.rs",
    "exec/cursor.rs",
    "exec/pipeline/join/inlj.rs",
    "exec/profile.rs",
    "index/mod.rs",
    "ingest/",
    "lib.rs",
    "mvcc/",
    "page/",
    "rights/",
    "sql/binder/ddl.rs",
    "sql/binder/dml.rs",
    "sql/binder/kind.rs",
    "sql/binder/merge.rs",
    "sql/binder/ordinary.rs",
    "sql/binder/rights.rs",
    "sql/binder/trigger.rs",
    "sql/binder/user.rs",
    "sql/binder/user_dml.rs",
    "sql/binder/view_dml.rs",
    "sql/executor.rs",
    "sql/mod.rs",
    "sql/stats.rs",
    "sql/temp_store.rs",
    "sql/view_reader.rs",
    "sql/view_write.rs",
    "sql/views.rs",
    "storage/",
    "wal/",
];

/// `file: names` that the file uses although they stay.
const USES: &[(&str, &str)] = &[
    ("exec/pipeline/mod.rs", "Database OwnedTransaction"),
    (
        "exec/pipeline/plan.rs",
        "IndexNestedLoopJoinOp SessionCatalog",
    ),
    ("exec/pipeline/pool.rs", "Reserve"),
    ("exec/pipeline/recursive.rs", "SessionCatalog"),
    (
        "exec/pipeline/scan.rs",
        "LeafFilter OwnedIndexScan OwnedPaxCursor prepared_view",
    ),
    ("exec/spill/manager.rs", "DiskUsage"),
    ("exec/spill/memory.rs", "AllocScope thread_alloc_count"),
    ("exec/spill/run_file/fd_pool.rs", "DiskUsage Growth Kind"),
    ("exec/spill/run_file/mod.rs", "DiskUsage Growth Kind"),
    (
        "sql/binder/catalog.rs",
        "Caller Creator Database MaterializedView ReadAccess SessionCatalog \
         ViewCatalogEntry has_limit_all is_plain_select view_columns",
    ),
    (
        "sql/binder/hir.rs",
        "ExpandedView OrdinaryViewEntry QueryBindings RightsStatement TriggerEvent \
         ViewOptions ViewTrigger WritePolicies WritePolicy Written",
    ),
    (
        "sql/binder/mod.rs",
        "Database OrdinaryViewEntry RequestedStorage RightsStatement SessionCatalog \
         TriggerEvent ViewCatalogEntry ViewCheckOption ViewDefinition ViewOptions \
         ViewTrigger bind_alter_table bind_create_index bind_create_table bind_create_view \
         bind_delete bind_insert bind_merge bind_select_into bind_truncate bind_update \
         check_user_statement factor_view_target take_select_into view_columns view_target",
    ),
    (
        "sql/binder/preprocess.rs",
        "Database RequestedStorage SessionCatalog StatementScanner ViewCheckOption \
         ViewDefinition ViewOptions ast_kind bind_create_trigger check_user_command \
         command_kind is_create_trigger is_rights_command parse_create_trigger \
         parse_rights_command refused_statement",
    ),
    ("sql/binder/query.rs", "ViewExpansion"),
    (
        "sql/binder/scope.rs",
        "QueryBindings ReadAccess ViewExpansion expand_view rights_changed",
    ),
    (
        "sql/planner.rs",
        "Database OrdinaryViewEntry RequestedStorage RightsStamp RightsStatement \
         SessionCatalog TriggerEvent ViewOptions ViewTrigger WritePolicies WritePolicy \
         Written explain_dbsp_query view_columns",
    ),
];

/// The same in tests.
const TEST_USES: &[(&str, &str)] = &[
    ("dbsp/ops/join.rs", "AllocScope"),
    ("dbsp/ops/mod.rs", "AllocScope"),
    ("dbsp/retire.rs", "Probe"),
    (
        "exec/pipeline/join/tests.rs",
        "Database DbConfig IndexNestedLoopJoinOp",
    ),
    (
        "exec/pipeline/read_sweep_tests.rs",
        "Database DbConfig SqlResult SqlSession",
    ),
    (
        "exec/pipeline/recursive.rs",
        "Database DbConfig SqlResult SqlSession",
    ),
    ("exec/pipeline/scan.rs", "Database DbConfig"),
    ("exec/pipeline/sort/tests.rs", "AllocScope"),
    ("exec/spill/spine/tests.rs", "AllocScope"),
    ("sql/opt/stats.rs", "Database DbConfig SqlSession"),
];

/// Files with probes for tests, which are in `exec/profile.rs`.
const PROBED: &[&str] = &[
    "dbsp/circuit/linear.rs",
    "dbsp/circuit/tests.rs",
    "dbsp/ops/fixed_point.rs",
    "dbsp/ops/temporal.rs",
    "dbsp/ops/window.rs",
    "exec/batch.rs",
    "exec/group_index.rs",
    "exec/join_core.rs",
    "exec/keys.rs",
    "exec/mod.rs",
    "exec/pipeline/agg/acc.rs",
    "exec/pipeline/join/build.rs",
    "exec/pipeline/join/keyed.rs",
    "exec/pipeline/join/mod.rs",
    "exec/pipeline/join/probe.rs",
    "exec/pipeline/join/sip.rs",
    "exec/pipeline/join/table.rs",
    "exec/pipeline/join/temporal.rs",
    "exec/pipeline/plan.rs",
    "exec/pipeline/recursive.rs",
    "exec/pipeline/scan.rs",
    "exec/pipeline/scheduler/mod.rs",
    "exec/pipeline/sort/tests.rs",
    "exec/pipeline/spool.rs",
    "exec/pipeline/window/range.rs",
    "exec/selection.rs",
    "exec/spill/memory.rs",
    "exec/spill/merge/cursor.rs",
    "exec/spill/merge/reverse.rs",
    "exec/spill/merge/tests.rs",
    "exec/spill/run_file/reader.rs",
    "exec/spill/spine/probe.rs",
    "exec/spill/spine/retain.rs",
    "exec/spill/workspace.rs",
    "exec/vec_expr/binary.rs",
    "exec/vec_expr/mod.rs",
    "exec/vec_expr/tests/differential.rs",
    "sql/types.rs",
];

/// Lines that hold both parts of a module together: `mod` and `pub use` of something that stays, and
/// `use` of all its names. They only disappear when the files move.
const JOINTS: &[(&str, &str)] = &[
    (
        "exec/mod.rs",
        "PaxRangeCursor mod::cursor mod::profile scan_arrow_batches \
         scan_arrow_batches_streaming",
    ),
    ("exec/pipeline/join/mod.rs", "inlj::* mod::inlj"),
    ("exec/pipeline/mod.rs", "IndexNestedLoopJoinOp"),
    (
        "sql/binder/mod.rs",
        "AllowedKinds ViewChain ViewIdentity ddl::* dml::* kind::* merge::* mod::ddl \
         mod::dml mod::kind mod::merge mod::ordinary mod::rights mod::trigger mod::user \
         mod::user_dml mod::view_dml ordinary::* parse_rights_statement resolve_view_chain \
         rights::* trigger::* user::* user_dml::* validate_ordinary_view validate_trigger \
         view_dml::*",
    ),
    ("sql/opt/stats.rs", "CatalogStats"),
];

/// `impl` blocks of files that stay which the compiler does not allow for a type of another crate.
const IMPLS: &[(&str, &str)] = &[
    ("sql/binder/kind.rs", "BoundStatement"),
    ("sql/binder/ordinary.rs", "BoundQuery BoundStatement"),
    ("sql/binder/user.rs", "BoundStatement"),
];

#[test]
fn query_code_does_not_use_storage() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = BTreeMap::new();
    read_files(&root, &root, &mut files);
    assert!(files.len() > 200, "only {} files in src/", files.len());

    let found = Tree::new(&files).check(MOVES, STAYS);
    let mut errors = found.errors.clone();
    let of = |list: &[(&str, &str)]| {
        let names = |(file, names): &(&str, &str)| {
            let names = names.split_whitespace();
            names
                .map(|name| (file.to_string(), name.to_string()))
                .collect::<Vec<_>>()
        };
        list.iter().flat_map(names).collect::<Set>()
    };
    let probed = PROBED.iter().map(|f| (f.to_string(), "probe".to_string()));
    compare("USES", &found.uses, &of(USES), &mut errors);
    compare("TEST_USES", &found.test_uses, &of(TEST_USES), &mut errors);
    compare("PROBED", &found.probed, &probed.collect(), &mut errors);
    compare("JOINTS", &found.joints, &of(JOINTS), &mut errors);
    compare("IMPLS", &found.impls, &of(IMPLS), &mut errors);
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

fn read_files(root: &Path, dir: &Path, files: &mut BTreeMap<String, String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            read_files(root, &path, files);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            files.insert(name.to_string(), std::fs::read_to_string(&path).unwrap());
        }
    }
}

/// Prints new entries in the form that the lists have.
fn compare(list: &str, found: &Set, allowed: &Set, errors: &mut Vec<String>) {
    let mut new = BTreeMap::<_, Vec<_>>::new();
    for (file, name) in found.difference(allowed) {
        new.entry(file).or_default().push(name.as_str());
    }
    for (file, names) in new {
        errors.push(format!(
            "not in {list}: (\"{file}\", \"{}\"),",
            names.join(" ")
        ));
    }
    for (file, name) in allowed.difference(found) {
        errors.push(format!("no longer needed in {list}: {file} {name}"));
    }
}

// ============================================================================
// Rules
// ============================================================================

/// Pairs of a file and a name.
type Set = BTreeSet<(String, String)>;

#[derive(Debug, Default)]
struct Found {
    uses: Set,
    test_uses: Set,
    probed: Set,
    joints: Set,
    impls: Set,
    /// Files that the lists do not cover.
    errors: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Moves,
    Stays,
}

/// The side of a file. A folder must not contain a file of the other side, so that a new file in a
/// folder with both needs a decision.
fn side(file: &str, moves: &[&str], stays: &[&str]) -> Result<Side, String> {
    let covers = |list: &[&str]| {
        list.iter()
            .any(|e| *e == file || e.ends_with('/') && file.starts_with(e))
    };
    match (covers(moves), covers(stays)) {
        (true, false) => Ok(Side::Moves),
        (false, true) => Ok(Side::Stays),
        (true, true) => Err(format!("{file} is in MOVES and in STAYS")),
        (false, false) => Err(format!("{file} is neither in MOVES nor in STAYS")),
    }
}

impl Tree {
    fn check(&self, moves: &[&str], stays: &[&str]) -> Found {
        let mut found = Found::default();
        let mut sides = HashMap::new();
        for file in self.files.keys() {
            match side(file, moves, stays) {
                Ok(side) => _ = sides.insert(file.as_str(), side),
                Err(error) => found.errors.push(error),
            }
        }
        for entry in moves.iter().chain(stays) {
            if !self.files.keys().any(|f| f.starts_with(entry)) {
                found.errors.push(format!("{entry} does not exist"));
            }
        }
        let side_of = |file: &str| sides.get(file).copied().unwrap_or(Side::Moves);
        for (id, module) in self.modules.iter().enumerate() {
            let file = &module.file;
            if side_of(file) == Side::Stays {
                for imp in &module.impls {
                    self.check_impl(id, imp, &side_of, &mut found.impls);
                }
                continue;
            }
            // A child in a file of its own.
            for (name, child) in &module.children {
                let of_child = &self.modules[*child].file;
                if of_child != file && side_of(of_child) == Side::Stays {
                    found.joints.insert((file.clone(), format!("mod::{name}")));
                }
            }
            for used in &module.paths {
                for target in self.resolve(id, &used.path) {
                    let (of_target, name) = match &target {
                        Target::Item(file, name) => (file, name.clone()),
                        Target::Module(m) => {
                            let m = &self.modules[*m];
                            (&m.file, m.name.clone())
                        }
                    };
                    if side_of(of_target) == Side::Moves {
                        continue;
                    }
                    let entry = (file.clone(), name.clone());
                    if used.glob {
                        found.joints.insert((file.clone(), format!("{name}::*")));
                    } else if of_target == "exec/profile.rs" {
                        found.probed.insert((file.clone(), "probe".to_string()));
                    } else if used.exported {
                        found.joints.insert(entry);
                    } else if module.test {
                        found.test_uses.insert(entry);
                    } else {
                        found.uses.insert(entry);
                    }
                }
            }
        }
        found
    }

    /// An `impl` without a trait must be in the crate of its type. With a trait, the trait, the type
    /// or one of its parameters must belong to the crate.
    fn check_impl(&self, id: usize, imp: &Impl, side_of: &dyn Fn(&str) -> Side, found: &mut Set) {
        let sides = |path: &Vec<String>| {
            let targets = self.resolve(id, path).into_iter();
            targets
                .filter_map(|target| match target {
                    Target::Item(file, _) => Some(side_of(&file)),
                    Target::Module(_) => None,
                })
                .collect::<Vec<_>>()
        };
        let allowed = if imp.of_trait {
            imp.paths.iter().any(|p| sides(p).contains(&Side::Stays))
        } else {
            imp.paths
                .first()
                .is_none_or(|p| !sides(p).contains(&Side::Moves))
        };
        if !allowed {
            let path = if imp.of_trait {
                imp.paths.last()
            } else {
                imp.paths.first()
            };
            let name = path.and_then(|p| p.last()).cloned().unwrap_or_default();
            found.insert((self.modules[id].file.clone(), name));
        }
    }
}

// ============================================================================
// Names
// ============================================================================

struct Tree {
    files: BTreeMap<String, String>,
    modules: Vec<Module>,
}

#[derive(Default)]
struct Module {
    name: String,
    file: String,
    parent: usize,
    /// Only compiled for tests.
    test: bool,
    children: BTreeMap<String, usize>,
    items: BTreeSet<String>,
    /// Names from `use`, with their path.
    imports: Vec<(String, Vec<String>)>,
    /// Modules and enums of `use ...::*`.
    globs: Vec<Vec<String>>,
    paths: Vec<Used>,
    impls: Vec<Impl>,
}

struct Used {
    path: Vec<String>,
    exported: bool,
    glob: bool,
}

struct Impl {
    of_trait: bool,
    /// The type, or the trait, its parameters and the type.
    paths: Vec<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Module(usize),
    /// The file that defines it, and its name.
    Item(String, String),
}

impl Tree {
    fn new(files: &BTreeMap<String, String>) -> Self {
        let mut tree = Self {
            files: files.clone(),
            modules: Vec::new(),
        };
        // Parents first: `a/mod.rs` and `a.rs` before `a/b.rs`.
        let mut order: Vec<(Vec<String>, &String)> = files
            .keys()
            .filter(|f| !f.starts_with("bin/"))
            .map(|f| (module_path(f), f))
            .collect();
        order.sort();
        let mut by_path = HashMap::new();
        for (path, file) in order {
            let id = tree.modules.len();
            let parent = path.split_last().map_or(0, |(_, up)| by_path[up]);
            let name = path.last().cloned().unwrap_or_default();
            // `mod tests;` is only compiled for tests, and so is everything below it.
            let test = name == "tests" || name.ends_with("_tests");
            let test = test || id > 0 && tree.modules[parent].test;
            tree.modules.push(Module {
                name: name.clone(),
                file: file.clone(),
                parent,
                test,
                ..Module::default()
            });
            if id > 0 {
                tree.modules[parent].children.insert(name, id);
            }
            by_path.insert(path, id);
            let tokens = lex(&files[file]);
            Parser { tokens, at: 0 }.module(&mut tree, id);
        }
        tree
    }

    fn resolve(&self, module: usize, path: &[String]) -> BTreeSet<Target> {
        let mut found = BTreeSet::new();
        self.resolve_path(module, path, &mut BTreeSet::new(), &mut found);
        found
    }

    fn resolve_path(
        &self,
        mut module: usize,
        path: &[String],
        seen: &mut BTreeSet<(usize, String)>,
        found: &mut BTreeSet<Target>,
    ) {
        let mut rest = path;
        while let Some((first, more)) = rest.split_first() {
            match first.as_str() {
                "crate" => module = 0,
                "self" => {}
                "super" => module = self.modules[module].parent,
                _ => break,
            }
            rest = more;
        }
        let Some((first, more)) = rest.split_first() else {
            found.insert(Target::Module(module));
            return;
        };
        let mut targets = BTreeSet::new();
        self.resolve_name(module, first, seen, &mut targets);
        for target in targets {
            match target {
                Target::Module(m) if !more.is_empty() => {
                    self.resolve_path(m, more, &mut seen.clone(), found);
                }
                // A name after a type is a variant or a function of it.
                target => _ = found.insert(target),
            }
        }
    }

    fn resolve_name(
        &self,
        module: usize,
        name: &str,
        seen: &mut BTreeSet<(usize, String)>,
        found: &mut BTreeSet<Target>,
    ) {
        if !seen.insert((module, name.to_string())) {
            return;
        }
        let m = &self.modules[module];
        if let Some(child) = m.children.get(name) {
            found.insert(Target::Module(*child));
        }
        if m.items.contains(name) {
            found.insert(Target::Item(m.file.clone(), name.to_string()));
        }
        for (_, path) in m.imports.iter().filter(|(n, _)| n == name) {
            self.resolve_path(module, path, seen, found);
        }
        // What a module names itself hides what it gets from a glob.
        if !found.is_empty() {
            return;
        }
        for glob in &m.globs {
            let mut from = BTreeSet::new();
            self.resolve_path(module, glob, &mut seen.clone(), &mut from);
            for target in from {
                if let Target::Module(from) = target {
                    self.resolve_name(from, name, seen, found);
                }
            }
        }
    }
}

fn module_path(file: &str) -> Vec<String> {
    let mut path: Vec<_> = file
        .trim_end_matches(".rs")
        .split('/')
        .map(String::from)
        .collect();
    if ["mod", "lib"].contains(&path.last().unwrap().as_str()) {
        path.pop();
    }
    path
}

// ============================================================================
// Source text
// ============================================================================

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Name(String),
    /// `::`
    Path,
    Mark(char),
    Literal,
}

/// Without comments. The contents of strings do not matter.
fn lex(text: &str) -> Vec<Token> {
    let b = text.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
    let starts = |i: usize, s: &str| b[i..].starts_with(s.as_bytes());
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if starts(i, "//") {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
        } else if starts(i, "/*") {
            let mut depth = 0;
            loop {
                if starts(i, "/*") {
                    depth += 1;
                    i += 2;
                } else if starts(i, "*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
                if depth == 0 || i >= b.len() {
                    break;
                }
            }
        } else if let Some(end) = string_end(b, i) {
            tokens.push(Token::Literal);
            i = end;
        } else if c == b'\'' {
            // A character, or a lifetime.
            let escaped = b.get(i + 1) == Some(&b'\\');
            let width = text[i + 1..].chars().next().map_or(1, char::len_utf8);
            if escaped {
                i += 3;
                while b[i] != b'\'' {
                    i += 1;
                }
                i += 1;
                tokens.push(Token::Literal);
            } else if b.get(i + 1 + width) == Some(&b'\'') {
                i += 2 + width;
                tokens.push(Token::Literal);
            } else {
                i += 1;
                while i < b.len() && word(b[i]) {
                    i += 1;
                }
            }
        } else if c.is_ascii_digit() {
            while i < b.len() && word(b[i]) {
                i += 1;
            }
            tokens.push(Token::Literal);
        } else if word(c) {
            let start = i;
            while i < b.len() && word(b[i]) {
                i += 1;
            }
            tokens.push(Token::Name(text[start..i].to_string()));
        } else if starts(i, "::") {
            tokens.push(Token::Path);
            i += 2;
        } else {
            tokens.push(Token::Mark(c as char));
            i += 1;
        }
    }
    tokens
}

/// The end of a string that starts at `i`: `"..."`, `b"..."`, `r#"..."#` and so on.
fn string_end(b: &[u8], start: usize) -> Option<usize> {
    let mut i = start;
    if matches!(b[i], b'b' | b'c') && matches!(b.get(i + 1), Some(b'"' | b'r')) {
        i += 1;
    }
    let raw = b[i] == b'r' && matches!(b.get(i + 1), Some(b'"' | b'#'));
    let mut hashes = 0;
    if raw {
        i += 1;
        while b.get(i) == Some(&b'#') {
            hashes += 1;
            i += 1;
        }
    }
    if b.get(i) != Some(&b'"') {
        return None;
    }
    i += 1;
    while i < b.len() {
        match b[i] {
            b'\\' if !raw => i += 1,
            b'"' if b[i + 1..].iter().take_while(|c| **c == b'#').count() >= hashes => {
                return Some(i + 1 + hashes);
            }
            _ => {}
        }
        i += 1;
    }
    Some(i)
}

struct Parser {
    tokens: Vec<Token>,
    at: usize,
}

impl Parser {
    fn peek(&self, ahead: usize) -> Option<&Token> {
        self.tokens.get(self.at + ahead)
    }

    fn name(&self, ahead: usize) -> Option<&str> {
        match self.peek(ahead) {
            Some(Token::Name(name)) => Some(name),
            _ => None,
        }
    }

    fn mark(&self, ahead: usize, c: char) -> bool {
        self.peek(ahead) == Some(&Token::Mark(c))
    }

    /// Everything up to the end of the file, or the `}` of the module.
    fn module(&mut self, tree: &mut Tree, id: usize) {
        let mut depth = 0;
        // Whether `pub` precedes, and an attribute for tests.
        let (mut public, mut for_tests) = (false, false);
        while let Some(token) = self.peek(0).cloned() {
            let Token::Name(name) = &token else {
                match token {
                    Token::Mark('{') => depth += 1,
                    Token::Mark('}') if depth == 0 => return,
                    Token::Mark('}') => depth -= 1,
                    _ => {}
                }
                if matches!(token, Token::Mark('{' | '}' | ';')) {
                    (public, for_tests) = (false, false);
                }
                self.at += 1;
                continue;
            };
            match name.as_str() {
                "cfg" if self.name(2) == Some("test") => {
                    for_tests = true;
                    self.at += 3;
                }
                "pub" => {
                    public = true;
                    self.at += 1;
                }
                "use" => {
                    self.at += 1;
                    self.import(tree, id, Vec::new(), public, depth == 0);
                }
                "mod" if self.name(1).is_some() && self.mark(2, '{') => {
                    let name = self.name(1).unwrap().to_string();
                    self.at += 3;
                    let child = tree.modules.len();
                    tree.modules.push(Module {
                        name: name.clone(),
                        file: tree.modules[id].file.clone(),
                        parent: id,
                        test: tree.modules[id].test || for_tests,
                        ..Module::default()
                    });
                    tree.modules[id].children.insert(name, child);
                    self.module(tree, child);
                    self.at += 1;
                    (public, for_tests) = (false, false);
                }
                "struct" | "enum" | "trait" | "type" | "fn" | "const" | "static" | "union" => {
                    self.at += 1;
                    while matches!(self.name(0), Some("fn" | "mut" | "unsafe")) {
                        self.at += 1;
                    }
                    if depth == 0
                        && let Some(name) = self.name(0).map(String::from)
                    {
                        tree.modules[id].items.insert(name);
                        self.at += 1;
                    }
                }
                "impl" if depth == 0 => {
                    self.at += 1;
                    let imp = self.implementation();
                    tree.modules[id].impls.extend(imp);
                }
                _ => self.path(tree, id),
            }
        }
    }

    /// One tree of a `use`.
    fn import(
        &mut self,
        tree: &mut Tree,
        id: usize,
        mut path: Vec<String>,
        exported: bool,
        binds: bool,
    ) {
        if self.peek(0) == Some(&Token::Path) {
            self.at += 1;
        }
        while let Some(name) = self.name(0).map(String::from) {
            path.push(name);
            self.at += 1;
            if self.peek(0) != Some(&Token::Path) {
                break;
            }
            self.at += 1;
        }
        if self.mark(0, '{') {
            self.at += 1;
            while !self.mark(0, '}') {
                self.import(tree, id, path.clone(), exported, binds);
                if self.mark(0, ',') {
                    self.at += 1;
                }
            }
            self.at += 1;
            return;
        }
        let module = &mut tree.modules[id];
        let glob = self.mark(0, '*');
        if glob {
            self.at += 1;
            if binds {
                module.globs.push(path.clone());
            }
        } else {
            if path.last().is_some_and(|last| last == "self") {
                path.pop();
            }
            let mut bound = path.last().cloned().unwrap_or_default();
            if self.name(0) == Some("as") {
                bound = self.name(1).unwrap().to_string();
                self.at += 2;
            }
            if binds {
                module.imports.push((bound, path.clone()));
            }
        }
        module.paths.push(Used {
            path,
            exported,
            glob,
        });
    }

    /// A name or path in code.
    fn path(&mut self, tree: &mut Tree, id: usize) {
        let member = self.at > 0 && self.tokens[self.at - 1] == Token::Mark('.');
        let path = self.segments();
        let single = path.len() == 1;
        let lower = path[0].starts_with(|c: char| c.is_lowercase() || c == '_');
        // Alone, a small name is a variable or a field, unless it is called.
        if member || single && lower && !self.mark(0, '(') {
            return;
        }
        tree.modules[id].paths.push(Used {
            path,
            exported: false,
            glob: false,
        });
    }

    fn segments(&mut self) -> Vec<String> {
        let mut path = vec![self.name(0).unwrap().to_string()];
        self.at += 1;
        while self.peek(0) == Some(&Token::Path)
            && let Some(name) = self.name(1).map(String::from)
        {
            path.push(name);
            self.at += 2;
        }
        path
    }

    /// The header of an `impl`. The body follows as ordinary code.
    fn implementation(&mut self) -> Option<Impl> {
        // Parameters of the `impl` itself.
        if self.mark(0, '<') {
            let mut depth = 0;
            loop {
                match self.peek(0)? {
                    Token::Mark('<') => depth += 1,
                    Token::Mark('>') if self.tokens[self.at - 1] != Token::Mark('-') => depth -= 1,
                    _ => {}
                }
                self.at += 1;
                if depth == 0 {
                    break;
                }
            }
        }
        let start = self.at;
        let mut imp = Impl {
            of_trait: false,
            paths: Vec::new(),
        };
        while !self.mark(0, '{') {
            match self.name(0) {
                Some("for") => {
                    imp.of_trait = true;
                    self.at += 1;
                }
                Some("where") => break,
                Some(_) => imp.paths.push(self.segments()),
                None if self.peek(0).is_none() => return None,
                None => self.at += 1,
            }
        }
        // The names in the header count as used too.
        self.at = start;
        Some(imp)
    }
}

// ============================================================================
// Tests of the rules
// ============================================================================

fn check(files: &[(&str, &str)]) -> Found {
    let files = files
        .iter()
        .map(|(name, text)| (name.to_string(), text.to_string()))
        .collect();
    Tree::new(&files).check(
        &["query/a.rs", "query/mod.rs"],
        &["lib.rs", "query/page.rs", "store.rs"],
    )
}

fn names(set: &Set) -> Vec<String> {
    set.iter().map(|(f, n)| format!("{f} {n}")).collect()
}

const LIB: (&str, &str) = ("lib.rs", "pub mod query; mod store; pub use store::Db;");
const STORE: (&str, &str) = (
    "store.rs",
    "pub struct Db; pub fn open() {} pub trait Disk {}",
);
const PAGE: (&str, &str) = ("query/page.rs", "pub struct Page;");

#[test]
fn a_dependency_is_found_however_it_is_written() {
    let mod_rs = ("query/mod.rs", "mod a; mod page; use crate::store::Db;");
    for (text, expected) in [
        ("use crate::store::Db;", "Db"),
        ("use crate::{query, store::{Db as Other}};", "Db"),
        ("use crate::Db;", "Db"),
        ("fn f(db: &crate::Db) {}", "Db"),
        ("use super::super::store; fn f() { store::open() }", "open"),
        // Through the parent, which only imports it for itself.
        ("use super::*; fn f(db: &Db) {}", "Db"),
        ("use super::Db;", "Db"),
        (
            "mod inner { use super::super::*; fn f() -> Db { Db } }",
            "Db",
        ),
        ("fn f() { use crate::store::open; open() }", "open"),
        ("use super::page::Page;", "Page"),
    ] {
        let found = check(&[LIB, STORE, PAGE, mod_rs, ("query/a.rs", text)]);
        let uses = names(&found.uses);
        assert!(
            uses.contains(&format!("query/a.rs {expected}")),
            "{text}: {uses:?}"
        );
    }
    for text in [
        "// use crate::store::Db;\n/* crate::Db /* nested */ crate::Db */",
        r##"const A: &str = "crate::Db \" crate::Db"; const B: &str = r#"crate::Db " crate::Db"#;"##,
        "struct Db; fn f(db: Db, c: char) -> bool { c == '\"' || c == '\\'' } // crate::Db",
        "use super::*; fn f(x: &X) { x.open(); let open = x.db; }",
        "use std::fs::File as Db; fn f<'a>(db: &'a Db) {}",
    ] {
        let found = check(&[LIB, STORE, PAGE, mod_rs, ("query/a.rs", text)]);
        let uses: Vec<_> = found.uses.iter().filter(|u| u.0 == "query/a.rs").collect();
        assert!(uses.is_empty(), "{text}: {uses:?}");
    }
}

#[test]
fn tests_and_joints_are_listed_separately() {
    let found = check(&[
        LIB,
        STORE,
        PAGE,
        (
            "query/mod.rs",
            "mod a; pub mod page; pub use page::Page; use page::*;",
        ),
        (
            "query/a.rs",
            "fn f() {} #[cfg(test)] mod tests { use super::*; fn g(p: crate::query::Page, d: crate::Db) {} }",
        ),
    ]);
    assert_eq!(names(&found.uses), [""; 0]);
    assert_eq!(
        names(&found.test_uses),
        ["query/a.rs Db", "query/a.rs Page"]
    );
    assert_eq!(
        names(&found.joints),
        [
            "query/mod.rs Page",
            "query/mod.rs mod::page",
            "query/mod.rs page::*"
        ]
    );
}

#[test]
fn an_impl_must_be_possible_in_another_crate() {
    let a = ("query/a.rs", "pub struct Batch; pub trait Source {}");
    let mod_rs = ("query/mod.rs", "pub mod a; mod page;");
    for (text, refused) in [
        ("impl Batch { fn f() {} }", true),
        ("impl<T: Fn() -> u8> crate::query::a::Batch {}", true),
        ("impl std::fmt::Display for Batch {}", true),
        ("impl Source for Vec<Batch> {}", true),
        ("impl Source for Db {}", false),
        ("impl Disk for Batch {}", false),
        ("impl From<Db> for Batch {}", false),
        ("impl Db { fn f(b: Batch) {} }", false),
    ] {
        let store = format!("use crate::query::a::*; {} {text}", STORE.1);
        let found = check(&[LIB, ("store.rs", &store), PAGE, mod_rs, a]);
        assert_eq!(
            !found.impls.is_empty(),
            refused,
            "{text}: {:?}",
            found.impls
        );
    }
}

#[test]
fn a_new_file_needs_a_decision() {
    let found = check(&[LIB, STORE, PAGE, ("query/mod.rs", ""), ("query/b.rs", "")]);
    assert_eq!(
        found.errors,
        [
            "query/b.rs is neither in MOVES nor in STAYS",
            "query/a.rs does not exist"
        ]
    );
    assert!(side("a/b.rs", &["a/"], &["a/b.rs"]).is_err());
}

#[test]
fn an_exception_that_is_not_needed_is_an_error() {
    let entry = |name: &str| (String::from("a.rs"), String::from(name));
    let mut errors = Vec::new();
    let found = Set::from([entry("New"), entry("Old")]);
    compare(
        "USES",
        &found,
        &Set::from([entry("Old"), entry("Gone")]),
        &mut errors,
    );
    assert_eq!(
        errors,
        [
            r#"not in USES: ("a.rs", "New"),"#,
            "no longer needed in USES: a.rs Gone"
        ]
    );
}
