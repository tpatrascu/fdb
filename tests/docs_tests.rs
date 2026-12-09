//! Guards `docs/*.md` against identifiers that no longer exist anywhere in `src/`.
//!
//! Phase 4A removed the weighted-storage API: a PAX leaf no longer carries a Z-set weight
//! column, and Z-set weights travel out of band in the logical CDC log instead. The docs went
//! on asserting the old design long after the code changed (audit finding F-025), so this test
//! is the in-repo equivalent of the CI grep gate that finding asked for: this repository has no
//! CI configuration, so the gate has to run as part of the test suite.
//!
//! To extend it: add a `(identifier, why_it_is_forbidden)` pair to `FORBIDDEN_IDENTIFIERS` when
//! a name disappears from `src/`, then fix every `docs/*.md` site the failure message names.
//! Entries match as plain substrings, so use the exact spelling the code used. Remove an entry
//! only when the identifier is genuinely reintroduced into `src/`.

use std::fs;
use std::path::Path;

/// Identifiers deleted from `src/` that must not reappear in `docs/*.md` — not even as a
/// historical aside, because a greppable name reads as a live API to both humans and tooling.
/// Describe a removed design in prose instead (see the banner in `docs/IMPLEMENTATION_PLAN.md`).
const FORBIDDEN_IDENTIFIERS: &[(&str, &str)] = &[
    (
        "diff_zset",
        "removed in Phase 4A: there is no storage-level MVCC Z-set differencing API; \
         historical deltas come from the commit-ordered CDC log in src/cdc/",
    ),
    (
        "snapshot_zset",
        "removed in Phase 4A: a snapshot is a plain relational scan, and its Z-set weights are \
         supplied by the reader (ArrowZSetBatch::from_unweighted), not by storage",
    ),
    (
        "insert_weighted",
        "removed in Phase 4A: Transaction::insert takes no weight, because a PAX leaf has no \
         weight column to put one in",
    ),
    (
        "add_weight",
        "removed in Phase 4A: per-row weight accumulation lived in the deleted weighted-storage \
         API; weights are now consolidated per commit into CDC Z-set deltas",
    ),
    (
        "UpdateWeight",
        "removed in Phase 4A: no such WAL record type exists; see docs/STORAGE_FORMAT.md §7 for \
         the authoritative record list",
    ),
];

#[test]
fn docs_do_not_mention_identifiers_removed_from_src() {
    let docs_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs");
    let entries = fs::read_dir(&docs_dir)
        .unwrap_or_else(|err| panic!("cannot read {}: {err}", docs_dir.display()));

    let mut markdown_files = Vec::new();
    for entry in entries {
        let path = entry
            .unwrap_or_else(|err| panic!("cannot read an entry of {}: {err}", docs_dir.display()))
            .path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("md") {
            markdown_files.push(path);
        }
    }
    markdown_files.sort();

    // Without this the gate would pass vacuously if `docs/` were moved or renamed.
    assert!(
        !markdown_files.is_empty(),
        "no *.md files found in {}",
        docs_dir.display()
    );

    let mut violations = Vec::new();
    for path in &markdown_files {
        let file_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("<non-utf8 name>")
            .to_string();
        let text = fs::read_to_string(path)
            .unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()));
        for (index, line) in text.lines().enumerate() {
            for (identifier, reason) in FORBIDDEN_IDENTIFIERS {
                if line.contains(identifier) {
                    let line_number = index + 1;
                    violations.push(format!(
                        "docs/{file_name}:{line_number}: `{identifier}` -- {reason}"
                    ));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "{} documentation reference(s) to identifiers removed from src/:\n{}",
        violations.len(),
        violations.join("\n")
    );
}
