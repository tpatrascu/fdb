//! Guards the repository's Markdown against identifiers that no longer exist anywhere in `src/`.
//!
//! Scope is `docs/*.md` plus the repo-root `README.md` and `AGENTS.md`. The root files matter as
//! much as `docs/`: they are the first thing a reader sees, and when this gate covered `docs/`
//! alone the README went on naming a deleted differencing API long after every other mention had
//! been fixed, because nothing checked it.
//!
//! Phase 4A removed the weighted-storage API: a PAX leaf no longer carries a Z-set weight
//! column, and Z-set weights travel out of band in the logical CDC log instead. The docs went
//! on asserting the old design long after the code changed (audit finding F-025), so this test
//! is the in-repo equivalent of the CI grep gate that finding asked for: this repository has no
//! CI configuration, so the gate has to run as part of the test suite.
//!
//! To extend it: add a `(identifier, why_it_is_forbidden)` pair to `FORBIDDEN_IDENTIFIERS` when
//! a name disappears from `src/`, then fix every site the failure message names.
//! Entries match as plain substrings, so use the exact spelling the code used. Remove an entry
//! only when the identifier is genuinely reintroduced into `src/`.

use std::fs;
use std::path::Path;

/// Identifiers deleted from `src/` that must not reappear in `docs/*.md` — not even as a
/// historical aside, because a greppable name reads as a live API to both humans and tooling.
/// Describe a removed design in prose instead (see the banner in `docs/IMPLEMENTATION_PLAN.md`).
const FORBIDDEN_IDENTIFIERS: &[(&str, &str)] = &[
    (
        "full_view",
        "Error::ViewEvicted has `cause`, the view where it started, and `reason`",
    ),
    (
        "compact_scan_filters",
        "scan filters stay flat and in their written order",
    ),
    (
        "MAX_FLAT_SCAN_FILTERS",
        "scan filters stay flat and in their written order",
    ),
    (
        "RecursiveCte`",
        "replaced by RelNode::RecursiveGroup and RelNode::RecursiveOutput",
    ),
    ("with_max_recursion_rounds", "use session settings"),
    ("current_max_recursion_rounds", "use session settings"),
    ("TEST_MAX_RECURSION_ROUNDS", "use session settings"),
    ("self_leaf", "use self_leaves"),
    (
        "remove_view_watermark",
        "a view's history is released by DROP MATERIALIZED VIEW alone",
    ),
    (
        "view_watermarks",
        "seeds, worker positions and checkpoints pin the log separately",
    ),
    (
        "ack_cdc_slot",
        "durable acknowledgement requires CdcSlotReader::ack",
    ),
    (
        "CdcLog::create_slot",
        "enroll subscriptions through Database",
    ),
    (
        "CdcLog::ack_slot",
        "acknowledgements require a generation-bound reader",
    ),
    (
        "CdcLog::drop_slot",
        "remove slots through Database with the generation",
    ),
    (
        "scan_arrow_streaming_with_limit",
        "both transaction handles stream through TxnState",
    ),
    (
        "concat_table_deltas",
        "seed replay uses admitted CDC bursts",
    ),
    (
        "I256",
        "A3 uses arrow_buffer::i256 for exact integer accumulation",
    ),
    (
        "left_cast_to_ts",
        "A3 defers timestamp parsing to eligible pairs",
    ),
    (
        "right_cast_to_ts",
        "A3 defers timestamp parsing to eligible pairs",
    ),
    ("initialize_empty_state", "A3 lowers the graph structurally"),
    (
        "seed_batch",
        "A3 bootstraps the complete snapshot in one step",
    ),
    (
        "wait_for_release",
        "removed in A1.3: query workers use generation-based relief",
    ),
    (
        "grow_after_releases",
        "removed in A1.3: query workers use generation-based relief",
    ),
    (
        "DIRECT_FLUSH_RELEASE_WAITS",
        "removed in A1.3: query workers use generation-based relief",
    ),
    (
        ".index_entries()",
        "removed in A1.2.5: a run's sparse index may be paged, so readers expose \
         block_location(idx) and the fallible block_index_entry(idx) instead of a resident slice",
    ),
    (
        "try_stage_into",
        "removed in A1.1: retaining sinks stage batches with StagedBatch::prepare, which keeps \
         the exact reservation with each staged batch",
    ),
    (
        "StageOutcome",
        "removed in A1.1: replaced by PrepareStage, returned by StagedBatch::prepare",
    ),
    (
        "unstage_for_spill",
        "removed in A1.1: a refused StagedBatch hands back the batch with its original ownership",
    ),
    (
        "attach_batch_charges",
        "removed in A1.1: derived batches carry their charges through ExecBatch::from_derived",
    ),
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
    (
        "DistinctView",
        "removed in Phase 5: replaced by the unified spine-backed MaterializedView and DbspCircuit",
    ),
    (
        "GroupByView",
        "removed in Phase 5: replaced by the unified spine-backed MaterializedView and DbspCircuit",
    ),
    (
        "JoinView",
        "removed in Phase 5: replaced by the unified spine-backed MaterializedView and DbspCircuit",
    ),
    (
        "RegisteredView",
        "removed in Phase 5: replaced by Arc<MaterializedView> returned directly from Database::get_view",
    ),
    (
        "ViewScanSource",
        "removed in Phase 5: replaced by the lock-free streaming SpineScanSource",
    ),
    (
        "register_distinct_view",
        "removed in Phase 5: use Database::create_materialized_view instead",
    ),
    (
        "register_group_by_view",
        "removed in Phase 5: use Database::create_materialized_view instead",
    ),
    (
        "register_join_view",
        "removed in Phase 5: use Database::create_materialized_view instead",
    ),
    (
        "view_fallback_lock",
        "A4 replaced the global Tier-2 lock with per-view MaterializedView::fallback_lock",
    ),
    (
        "prepare_step_cancellable",
        "A4: DbspCircuit::prepare_step polls the circuit's own cancellation token",
    ),
    (
        "recording_complete_since",
        "removed in A4/Phase 6D: replaced by per-table table_complete_from and all_tables_complete_from",
    ),
    (
        "recording_complete_from",
        "removed in Phase 6D: replaced by CdcManifest::all_tables_complete_from and CdcManifest::table_complete_from",
    ),
    (
        "CdcConfig::enabled",
        "removed in Phase 6D: replaced by CdcConfig::capture (CdcCaptureMode::{Auto, AllTables, Tables}) persisted in CatalogData",
    ),
    (
        "DbConfig::cdc",
        "removed in Phase 6D: CdcConfig is an internal database catalog object persisted in CatalogData, configured via Database::set_cdc_config / SQL ALTER DATABASE SET CDC",
    ),
    (
        "delta_recording_armed",
        "removed in Phase 6D: replaced by per-table Arc<RecordingPolicy> (CdcRecordingScope) refreshed dynamically on scope changes and DROP MATERIALIZED VIEW",
    ),
    (
        "DataType::from_u8",
        "removed in Phase G3.1: DataType now encodes as 1 byte (scalars 1..=9) or 2 bytes (List tags 10..=13 + elem); use DataType::decode",
    ),
];

/// Repo-root Markdown files that are part of the gate alongside `docs/*.md`.
const ROOT_MARKDOWN_FILES: &[&str] = &["README.md", "AGENTS.md"];

#[test]
fn docs_do_not_mention_identifiers_removed_from_src() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let docs_dir = root.join("docs");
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

    // Named explicitly rather than globbed, so deleting or renaming one of them fails the gate
    // instead of silently shrinking its scope.
    for name in ROOT_MARKDOWN_FILES {
        let path = root.join(name);
        assert!(
            path.is_file(),
            "{} is part of this gate but is missing",
            path.display()
        );
        markdown_files.push(path);
    }

    let mut violations = Vec::new();
    for path in &markdown_files {
        let label = path
            .strip_prefix(root)
            .unwrap_or(path)
            .to_str()
            .unwrap_or("<non-utf8 path>")
            .replace('\\', "/");
        let text = fs::read_to_string(path)
            .unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()));
        for (index, line) in text.lines().enumerate() {
            for (identifier, reason) in FORBIDDEN_IDENTIFIERS {
                if line.contains(identifier) {
                    let line_number = index + 1;
                    violations.push(format!("{label}:{line_number}: `{identifier}` -- {reason}"));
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
