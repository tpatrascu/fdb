//! `pax-inspect`: On-disk inspection and integrity verification CLI for `fdb` databases.
//!
//! Usage:
//!   pax-inspect <db_dir> summary
//!   pax-inspect <db_dir> verify
//!   pax-inspect <db_dir> tree <table_name>
//!   pax-inspect <db_dir> page <page_id>
//!   pax-inspect <db_dir> wal

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs::OpenOptions;
use std::io::Read;
use std::path::Path;
use std::process;

use fdb::index::key::decode_entry_row_id;
use fdb::page::btree_internal::BTreeInternalRef;
use fdb::page::index_page::{IndexInternalRef, IndexLeafRef, index_page_owner};
use fdb::page::meta::{CatalogData, MetaPageData};
use fdb::page::pax_leaf::{NoOverflowReader, PaxLeafRef};
use fdb::page::varlen::{VarKind, read_overflow_page};
use fdb::page::{PageHeader, PageType, read_free_page_next, verify_page_checksum};
use fdb::storage::disk::DiskManager;
use fdb::types::{IndexId, PageId, RowId, TableId};
use fdb::wal::manager::WalManager;

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        print_usage(&args[0]);
        process::exit(1);
    }
    let db_dir = Path::new(&args[1]);
    let cmd = args[2].as_str();

    if let Err(e) = run(db_dir, cmd, &args[3..]) {
        eprintln!("error: {e}");
        process::exit(1);
    }
}

fn print_usage(prog: &str) {
    eprintln!("Usage:");
    eprintln!("  {prog} <db_dir> summary");
    eprintln!("  {prog} <db_dir> verify");
    eprintln!("  {prog} <db_dir> tree <table_name>");
    eprintln!("  {prog} <db_dir> page <page_id>");
    eprintln!("  {prog} <db_dir> wal");
}

fn open_disk_and_meta(db_dir: &Path) -> fdb::Result<(DiskManager, MetaPageData, CatalogData)> {
    let data_path = db_dir.join("data.pax");
    let mut f = OpenOptions::new().read(true).open(&data_path)?;
    let mut hdr = [0u8; 88];
    f.read_exact(&mut hdr)?;
    let page_size = u32::from_le_bytes(hdr[44..48].try_into().unwrap()) as usize;
    let disk = DiskManager::open_readonly(&data_path, page_size)?;
    let meta = MetaPageData::read_from(&disk.read_page(PageId::META)?)?;
    let catalog = CatalogData::read_from(&disk.read_page(PageId::CATALOG)?)?;
    Ok((disk, meta, catalog))
}

fn run(db_dir: &Path, cmd: &str, rest: &[String]) -> fdb::Result<()> {
    match cmd {
        "summary" => cmd_summary(db_dir),
        "verify" => cmd_verify(db_dir),
        "tree" => {
            let table_name = rest.first().map(|s| s.as_str()).unwrap_or("");
            cmd_tree(db_dir, table_name)
        }
        "page" => {
            let pid: u32 = rest
                .first()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            cmd_page(db_dir, PageId(pid))
        }
        "wal" => cmd_wal(db_dir),
        other => {
            eprintln!("unknown subcommand '{other}'");
            process::exit(1);
        }
    }
}

fn cmd_summary(db_dir: &Path) -> fdb::Result<()> {
    let (disk, meta, catalog) = open_disk_and_meta(db_dir)?;
    let total_pages = disk.num_pages_on_disk()?;
    println!("=== fdb Database Summary: {} ===", db_dir.display());
    // Printed so an operator can tell which build can open a file before swapping binaries;
    // `MetaPageData::read_from` only accepts an exact match, so reaching here proves equality.
    println!(
        "Format Version   : {}",
        fdb::page::meta::FORMAT_VERSION
    );
    println!("Page Size        : {} bytes", meta.page_size);
    println!("Pages on Disk    : {} (next_page_id={})", total_pages, meta.next_page_id);
    println!("Free List Head   : {}", meta.free_list_head.0);
    println!("Checkpoint LSN   : {}", meta.checkpoint_lsn.0);
    println!("Next TxnId       : {}", meta.next_txn_id.0);
    println!("Next Commit TS   : {}", meta.next_commit_ts);
    println!("Tables           : {}", catalog.tables.len());
    println!("Indexes          : {}", catalog.indexes.len());

    for entry in &catalog.tables {
        let mut leaf_count = 0usize;
        let mut internal_count = 0usize;
        let mut total_slots = 0usize;
        let mut total_cap = 0usize;
        let mut height = 1usize;
        walk_tree_stats(
            &disk,
            entry.root_page_id,
            1,
            &mut height,
            &mut leaf_count,
            &mut internal_count,
            &mut total_slots,
            &mut total_cap,
        )?;
        let fill = if total_cap > 0 {
            (total_slots as f64 / total_cap as f64) * 100.0
        } else {
            0.0
        };
        println!(
            "\n  Table '{}' (id={}, schema_v={}, root=Page {}, height={})",
            entry.schema.name,
            entry.schema.table_id.0,
            entry.schema.version,
            entry.root_page_id.0,
            height
        );
        println!(
            "    Nodes: {} internal, {} PAX leaves | Occupied slots: {}/{} ({:.1}% fill)",
            internal_count, leaf_count, total_slots, total_cap, fill
        );
        for (i, col) in entry.schema.columns.iter().enumerate() {
            println!(
                "    col[{i}]: {} {} {}",
                col.name,
                col.data_type.name(),
                if col.nullable { "NULL" } else { "NOT NULL" }
            );
        }
        for idx in catalog
            .indexes
            .iter()
            .filter(|i| i.def.table_id == entry.schema.table_id)
        {
            let mut idx_leaves = 0usize;
            let mut idx_internals = 0usize;
            let mut idx_entries = 0usize;
            let mut idx_height = 1usize;
            walk_index_stats(
                &disk,
                idx.root_page_id,
                1,
                &mut idx_height,
                &mut idx_leaves,
                &mut idx_internals,
                &mut idx_entries,
            )?;
            let cols: Vec<&str> = idx
                .def
                .column_indices
                .iter()
                .filter_map(|&c| entry.schema.columns.get(c).map(|col| col.name.as_str()))
                .collect();
            let kind = if idx.def.is_primary {
                "PRIMARY KEY"
            } else if idx.def.unique {
                "UNIQUE"
            } else {
                "INDEX"
            };
            println!(
                "    index '{}' ({kind}, id={}, cols=({}), root=Page {}, height={}, internal={}, leaves={}, entries={})",
                idx.def.name,
                idx.def.index_id.0,
                cols.join(", "),
                idx.root_page_id.0,
                idx_height,
                idx_internals,
                idx_leaves,
                idx_entries
            );
        }
    }
    Ok(())
}

fn walk_index_stats(
    disk: &DiskManager,
    page_id: PageId,
    depth: usize,
    max_depth: &mut usize,
    leaf_count: &mut usize,
    internal_count: &mut usize,
    total_entries: &mut usize,
) -> fdb::Result<()> {
    *max_depth = (*max_depth).max(depth);
    let buf = disk.read_page(page_id)?;
    let hdr = PageHeader::read_from(&buf, Some(page_id))?;
    match hdr.page_type {
        PageType::IndexLeaf => {
            let leaf = IndexLeafRef::new(&buf)?;
            *leaf_count += 1;
            *total_entries += leaf.entry_count();
        }
        PageType::IndexInternal => {
            let internal = IndexInternalRef::new(&buf)?;
            *internal_count += 1;
            walk_index_stats(
                disk,
                internal.leftmost_child(),
                depth + 1,
                max_depth,
                leaf_count,
                internal_count,
                total_entries,
            )?;
            for i in 0..internal.entry_count() {
                walk_index_stats(
                    disk,
                    internal.child_at(i),
                    depth + 1,
                    max_depth,
                    leaf_count,
                    internal_count,
                    total_entries,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn walk_tree_stats(
    disk: &DiskManager,
    page_id: PageId,
    depth: usize,
    max_depth: &mut usize,
    leaf_count: &mut usize,
    internal_count: &mut usize,
    total_slots: &mut usize,
    total_cap: &mut usize,
) -> fdb::Result<()> {
    *max_depth = (*max_depth).max(depth);
    let buf = disk.read_page(page_id)?;
    let hdr = PageHeader::read_from(&buf, Some(page_id))?;
    match hdr.page_type {
        PageType::PaxLeaf => {
            let leaf = PaxLeafRef::new(&buf)?;
            *leaf_count += 1;
            *total_slots += leaf.occupied_count();
            *total_cap += leaf.slot_capacity();
        }
        PageType::BTreeInternal => {
            let internal = BTreeInternalRef::new(&buf)?;
            *internal_count += 1;
            walk_tree_stats(
                disk,
                internal.leftmost_child(),
                depth + 1,
                max_depth,
                leaf_count,
                internal_count,
                total_slots,
                total_cap,
            )?;
            for e in internal.entries() {
                walk_tree_stats(
                    disk,
                    PageId(e.child),
                    depth + 1,
                    max_depth,
                    leaf_count,
                    internal_count,
                    total_slots,
                    total_cap,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn cmd_tree(db_dir: &Path, target_name: &str) -> fdb::Result<()> {
    let (disk, _meta, catalog) = open_disk_and_meta(db_dir)?;
    if let Some(entry) = catalog.tables.iter().find(|t| t.schema.name == target_name) {
        println!(
            "=== B+ Tree for table '{}' (root=Page {}) ===",
            entry.schema.name, entry.root_page_id.0
        );
        return print_tree_node(&disk, entry.root_page_id, 0);
    }
    if let Some(idx) = catalog.indexes.iter().find(|i| i.def.name == target_name) {
        println!(
            "=== Secondary Index B+ Tree for '{}' (root=Page {}) ===",
            idx.def.name, idx.root_page_id.0
        );
        return print_index_tree_node(&disk, idx.root_page_id, 0);
    }
    Err(fdb::Error::TableNotFound(target_name.to_string()))
}

fn print_index_tree_node(disk: &DiskManager, page_id: PageId, indent: usize) -> fdb::Result<()> {
    let pad = "  ".repeat(indent);
    let buf = disk.read_page(page_id)?;
    let hdr = PageHeader::read_from(&buf, Some(page_id))?;
    match hdr.page_type {
        PageType::IndexInternal => {
            let internal = IndexInternalRef::new(&buf)?;
            println!(
                "{pad}[IndexInternal Page {} | index_id={} | level={} | keys={} | free={}B]",
                page_id.0,
                internal.index_id().0,
                internal.level(),
                internal.entry_count(),
                internal.free_bytes()
            );
            print_index_tree_node(disk, internal.leftmost_child(), indent + 1)?;
            for i in 0..internal.entry_count() {
                println!(
                    "{pad}  -- sep[{i}] ({}B) -->",
                    internal.key_at(i).len()
                );
                print_index_tree_node(disk, internal.child_at(i), indent + 1)?;
            }
        }
        PageType::IndexLeaf => {
            let leaf = IndexLeafRef::new(&buf)?;
            println!(
                "{pad}[IndexLeaf Page {} | index_id={} | entries={} | free={}B dead={}B | prev={} next={} | high_key={}]",
                page_id.0,
                leaf.index_id().0,
                leaf.entry_count(),
                leaf.free_bytes(),
                leaf.dead_bytes(),
                leaf.prev_leaf().0,
                leaf.next_leaf().0,
                leaf.high_key().map_or_else(|| "+inf".to_string(), |hk| format!("{}B", hk.len()))
            );
        }
        other => println!("{pad}[Unexpected {:?} Page {}]", other, page_id.0),
    }
    Ok(())
}

fn print_tree_node(disk: &DiskManager, page_id: PageId, indent: usize) -> fdb::Result<()> {
    let pad = "  ".repeat(indent);
    let buf = disk.read_page(page_id)?;
    let hdr = PageHeader::read_from(&buf, Some(page_id))?;
    match hdr.page_type {
        PageType::BTreeInternal => {
            let internal = BTreeInternalRef::new(&buf)?;
            println!(
                "{pad}[Internal Page {} | level={} | keys={} | fence=[{}, {}]]",
                page_id.0,
                internal.level(),
                internal.key_count(),
                internal.min_key().0,
                internal.max_key().0
            );
            print_tree_node(disk, internal.leftmost_child(), indent + 1)?;
            for e in internal.entries() {
                println!("{pad}  -- key >= {} -->", e.key);
                print_tree_node(disk, PageId(e.child), indent + 1)?;
            }
        }
        PageType::PaxLeaf => {
            let leaf = PaxLeafRef::new(&buf)?;
            println!(
                "{pad}[PaxLeaf Page {} | slots={}/{} | heap_used={}B free={}B dead={}B | fence=[{}, {}) | prev={} next={}]",
                page_id.0,
                leaf.occupied_count(),
                leaf.slot_capacity(),
                leaf.used_heap_bytes(),
                leaf.free_heap_bytes(),
                leaf.heap_dead_bytes(),
                leaf.min_key().0,
                leaf.max_key().0,
                leaf.prev_leaf().0,
                leaf.next_leaf().0
            );
        }
        other => println!("{pad}[Unexpected {:?} Page {}]", other, page_id.0),
    }
    Ok(())
}

fn cmd_page(db_dir: &Path, page_id: PageId) -> fdb::Result<()> {
    let (disk, _meta, catalog) = open_disk_and_meta(db_dir)?;
    let buf = disk.read_page_raw(page_id)?;
    let crc_status = match verify_page_checksum(&buf, Some(page_id)) {
        Ok(_) => "OK",
        Err(_) => "INVALID CRC32C",
    };
    let hdr = PageHeader::read_from(&buf, None)?;
    println!("=== Page {} ({:?}) | CRC32C: {} ===", page_id.0, hdr.page_type, crc_status);
    println!(
        "LSN={} | table_id={} | schema_version={} | flags=0x{:04x}",
        hdr.lsn.0, hdr.table_id.0, hdr.schema_version, hdr.flags
    );

    match hdr.page_type {
        PageType::PaxLeaf => {
            let leaf = PaxLeafRef::new(&buf)?;
            println!("┌──────────────────────────────────────────────────────────┐");
            println!(
                "│ PAX Leaf: N={:<5} occupied={:<5} cols={:<3} weights_off={:<5} │",
                leaf.slot_capacity(),
                leaf.occupied_count(),
                leaf.num_columns(),
                leaf.weights_offset()
            );
            println!(
                "│ Fence: [{}, {}) | prev={} next={}  │",
                leaf.min_key().0,
                leaf.max_key().0,
                leaf.prev_leaf().0,
                leaf.next_leaf().0
            );
            println!(
                "│ Heap: lower={} upper={} free={}B used={}B dead={}B ovf_refs={} │",
                leaf.heap_lower(),
                leaf.heap_upper(),
                leaf.free_heap_bytes(),
                leaf.used_heap_bytes(),
                leaf.heap_dead_bytes(),
                leaf.overflow_ref_count()
            );
            println!(
                "│ MVCC: active_deletes={} max_commit_ts={} xmin_hinted={}/{} │",
                leaf.active_delete_count(),
                leaf.max_commit_ts(),
                leaf.hinted_xmin_count(),
                leaf.occupied_count()
            );
            println!("├──────────────────────────────────────────────────────────┤");
            println!("│ Column Directory (16-byte Arrow aligned):                │");
            let schema_opt = catalog
                .tables
                .iter()
                .find(|t| t.schema.table_id == hdr.table_id)
                .map(|t| &t.schema);

            for (i, entry) in leaf.col_dir().iter().enumerate() {
                let col_label = schema_opt
                    .and_then(|s| s.columns.get(i))
                    .map(|c| format!("{} ({})", c.name, c.data_type.name()))
                    .unwrap_or_else(|| format!("col_{i}"));
                println!(
                    "│   [{i}] {:<24} val_off={:<6} valid_bm_off={:<6} │",
                    col_label, entry.value_offset, entry.validity_bitmap_offset
                );
            }
            println!("└──────────────────────────────────────────────────────────┘");

            if let Some(schema) = schema_opt {
                // Varlen tier breakdown
                let mut inline_cnt = 0usize;
                let mut heap_cnt = 0usize;
                let mut ovf_cnt = 0usize;
                for (c, col) in schema.columns.iter().enumerate().take(leaf.num_columns()) {
                    if !col.data_type.is_varlen() {
                        continue;
                    }
                    let vs = leaf.var_slots(c);
                    for s in 0..leaf.slot_capacity() {
                        if leaf.is_occupied(s) && !leaf.is_null(c, s) {
                            match vs[s].kind() {
                                VarKind::Inline => inline_cnt += 1,
                                VarKind::Heap => heap_cnt += 1,
                                VarKind::Overflow => ovf_cnt += 1,
                            }
                        }
                    }
                }
                if inline_cnt + heap_cnt + ovf_cnt > 0 {
                    println!(
                        "Arrow ByteView Breakdown: inline(<=12B)={}, heap(buf0)={}, overflow={}",
                        inline_cnt, heap_cnt, ovf_cnt
                    );
                }

                println!("Sample occupied slots (up to 10):");
                let mut shown = 0;
                for s in 0..leaf.slot_capacity() {
                    if !leaf.is_occupied(s) {
                        continue;
                    }
                    let rid = leaf.row_ids()[s];
                    let xmin = leaf.xmins()[s];
                    let xmax = leaf.xmaxs()[s];
                    let w = leaf.weight_at(s);
                    let vals = leaf
                        .read_row(schema, s, None, &NoOverflowReader)
                        .map(|v| format!("{v:?}"))
                        .unwrap_or_else(|_| "<contains overflow>".into());
                    println!("  slot[{s}]: row_id={rid} xmin={xmin} xmax={xmax} w={w} => {vals}");
                    shown += 1;
                    if shown >= 10 {
                        break;
                    }
                }
            }
        }
        PageType::BTreeInternal => {
            let internal = BTreeInternalRef::new(&buf)?;
            println!(
                "Internal: level={} keys={} leftmost={} fence=[{}, {})",
                internal.level(),
                internal.key_count(),
                internal.leftmost_child().0,
                internal.min_key().0,
                internal.max_key().0
            );
            for (i, e) in internal.entries().iter().take(16).enumerate() {
                println!("  entry[{i}]: key={} -> child=Page {}", e.key, e.child);
            }
        }
        PageType::IndexInternal => {
            let internal = IndexInternalRef::new(&buf)?;
            println!(
                "IndexInternal: index_id={} level={} keys={} leftmost={} free={}B high_key={}",
                internal.index_id().0,
                internal.level(),
                internal.entry_count(),
                internal.leftmost_child().0,
                internal.free_bytes(),
                internal
                    .high_key()
                    .map_or_else(|| "+inf".to_string(), |hk| format!("{}B", hk.len()))
            );
            for i in 0..internal.entry_count().min(16) {
                println!(
                    "  entry[{i}]: key_len={}B -> child=Page {}",
                    internal.key_at(i).len(),
                    internal.child_at(i).0
                );
            }
        }
        PageType::IndexLeaf => {
            let leaf = IndexLeafRef::new(&buf)?;
            println!(
                "IndexLeaf: index_id={} entries={} prev={} next={} free={}B dead={}B high_key={}",
                leaf.index_id().0,
                leaf.entry_count(),
                leaf.prev_leaf().0,
                leaf.next_leaf().0,
                leaf.free_bytes(),
                leaf.dead_bytes(),
                leaf.high_key()
                    .map_or_else(|| "+inf".to_string(), |hk| format!("{}B", hk.len()))
            );
            for i in 0..leaf.entry_count().min(16) {
                let k = leaf.key_at(i);
                let rid = decode_entry_row_id(k).map(|r| r.0).unwrap_or(0);
                println!("  entry[{i}]: key_len={}B row_id={rid}", k.len());
            }
        }
        PageType::Overflow => {
            let (next, data) = read_overflow_page(&buf, page_id)?;
            println!("Overflow: next_page={} data_len={} bytes", next.0, data.len());
        }
        PageType::Free => {
            println!("Free page -> next_free=Page {}", read_free_page_next(&buf).0);
        }
        _ => {}
    }
    Ok(())
}

fn cmd_wal(db_dir: &Path) -> fdb::Result<()> {
    let wal_path = db_dir.join("wal.log");
    let (frames, tail_err) = WalManager::inspect_file(&wal_path)?;
    println!("=== WAL Dump: {} ({} valid frames) ===", wal_path.display(), frames.len());
    for f in &frames {
        println!("  LSN={:<6} txn={:<5} type={}", f.lsn.0, f.txn_id.0, f.record.type_name());
    }
    if let Some((off, msg)) = tail_err {
        println!("  [TAIL WARNING] offset {off}: {msg}");
    }
    Ok(())
}

fn cmd_verify(db_dir: &Path) -> fdb::Result<()> {
    let (disk, meta, catalog) = open_disk_and_meta(db_dir)?;
    let num_pages = disk.num_pages_on_disk()?;
    println!("Verifying {} pages in {}...", num_pages, db_dir.display());

    // 1. Verify CRC32C of every page on disk.
    for pid in 0..num_pages {
        disk.read_page(PageId(pid))?;
    }
    println!("  [OK] All {} pages passed CRC32C verification.", num_pages);

    // 2. Verify B+ tree fence keys, sorted order, and leaf sibling doubly-linked chain per table.
    for entry in &catalog.tables {
        let mut leaves = Vec::new();
        verify_tree_node(
            &disk,
            entry.root_page_id,
            RowId(0),
            RowId(u64::MAX),
            &mut leaves,
        )?;
        for i in 0..leaves.len() {
            let (pid, prev, next, min_k, max_k) = leaves[i];
            if i == 0 {
                assert!(prev.is_none(), "first leaf {} has non-zero prev {}", pid.0, prev.0);
            } else {
                let (prev_pid, _, _, _, prev_max) = leaves[i - 1];
                assert_eq!(prev, prev_pid, "broken prev_leaf pointer at leaf {}", pid.0);
                assert_eq!(min_k, prev_max, "gap/overlap between leaves {} and {}", prev_pid.0, pid.0);
            }
            if i + 1 < leaves.len() {
                assert_eq!(next, leaves[i + 1].0, "broken next_leaf pointer at leaf {}", pid.0);
            } else {
                assert!(next.is_none(), "last leaf {} has non-zero next {}", pid.0, next.0);
                assert_eq!(max_k, RowId(u64::MAX));
            }
        }
        println!(
            "  [OK] Table '{}' B+ tree verified ({} leaves, fence keys & sibling links intact).",
            entry.schema.name,
            leaves.len()
        );
    }

    // 2b. Verify every secondary index B+ tree's key bounds, sorted order, and leaf sibling chain.
    let mut index_page_owners: HashMap<PageId, (TableId, IndexId)> = HashMap::new();
    for idx in &catalog.indexes {
        let mut walk = IndexWalk::default();
        verify_index_tree_node(
            &disk,
            idx.root_page_id,
            idx.def.table_id,
            idx.def.index_id,
            None,
            None,
            &mut walk,
        )?;
        let IndexWalk { leaves, visited } = walk;
        for page_id in visited {
            if let Some(previous) =
                index_page_owners.insert(page_id, (idx.def.table_id, idx.def.index_id))
            {
                return Err(fdb::Error::CorruptPage {
                    page_id,
                    reason: format!(
                        "page is reachable from two indexes: {:?} and index {}",
                        previous, idx.def.index_id.0
                    ),
                });
            }
        }
        for i in 0..leaves.len() {
            let (pid, prev, next, high_key) = &leaves[i];
            if i == 0 {
                assert!(prev.is_none(), "first index leaf {} has non-zero prev {}", pid.0, prev.0);
            } else {
                let (prev_pid, _, _, _) = &leaves[i - 1];
                assert_eq!(prev, prev_pid, "broken prev_leaf pointer at index leaf {}", pid.0);
            }
            if i + 1 < leaves.len() {
                assert_eq!(*next, leaves[i + 1].0, "broken next_leaf pointer at index leaf {}", pid.0);
                assert!(high_key.is_some(), "non-rightmost index leaf {} missing high_key", pid.0);
            } else {
                assert!(next.is_none(), "last index leaf {} has non-zero next {}", pid.0, next.0);
                assert!(high_key.is_none(), "last index leaf {} has unexpected high_key", pid.0);
            }
        }
        println!(
            "  [OK] Index '{}' B+ tree verified ({} leaves, key bounds & sibling links intact).",
            idx.def.name,
            leaves.len()
        );
    }

    // 3. Verify free list chain has no cycles.
    let mut cur = meta.free_list_head;
    let mut free_count = 0usize;
    while !cur.is_none() {
        free_count += 1;
        if free_count > num_pages as usize {
            return Err(fdb::Error::CorruptPage {
                page_id: cur,
                reason: "cycle detected in free list".into(),
            });
        }
        let buf = disk.read_page(cur)?;
        let hdr = PageHeader::read_from(&buf, Some(cur))?;
        if hdr.page_type != PageType::Free {
            return Err(fdb::Error::CorruptPage {
                page_id: cur,
                reason: format!("non-Free page {:?} in free list", hdr.page_type),
            });
        }
        cur = read_free_page_next(&buf);
    }
    println!("  [OK] Free list verified ({} free pages).", free_count);

    // 4. Verify WAL frames. Read before the ownership accounting below, which needs to know
    // whether the on-disk catalog is authoritative.
    let wal_path = db_dir.join("wal.log");
    let mut unreplayed_frames = 0usize;
    if wal_path.exists() {
        let (frames, tail_err) = WalManager::inspect_file(&wal_path)?;
        unreplayed_frames = frames.iter().filter(|f| f.lsn > meta.lsn).count();
        if let Some((off, err)) = tail_err {
            println!("  [WARN] WAL has {} valid frames + corrupt tail at {}: {}", frames.len(), off, err);
        } else {
            println!("  [OK] WAL verified ({} frames, all CRC32C valid).", frames.len());
        }
    }

    // 5. Account for every secondary index page on disk. A page that is structurally valid
    // but belongs to no cataloged index is storage nothing can read, vacuum or drop -- the
    // signature of an index build that was interrupted before it published its catalog entry.
    //
    // This is only decidable when the disk catalog is authoritative. With frames newer than
    // the checkpointed meta page, the catalog page may simply not have been flushed yet while
    // one of its index pages was evicted, which is a healthy unclean-shutdown state; recovery
    // resolves it. Report that case rather than calling it corruption.
    let mut orphans = Vec::new();
    for pid in 0..num_pages {
        let page_id = PageId(pid);
        let buf = disk.read_page(page_id)?;
        let Some(owner) = index_page_owner(&buf) else {
            continue;
        };
        match index_page_owners.get(&page_id) {
            Some(expected) if *expected == owner => {}
            _ => orphans.push((page_id, owner)),
        }
    }
    if !orphans.is_empty() {
        let (page_id, (table_id, index_id)) = orphans[0];
        if unreplayed_frames > 0 {
            println!(
                "  [WARN] {} index page(s) are not owned by any cataloged index (first: page {} \
                 claiming table {} index {}), but {} WAL frame(s) are newer than the \
                 checkpointed catalog. Open the database to run recovery, then re-verify.",
                orphans.len(),
                page_id.0,
                table_id.0,
                index_id.0,
                unreplayed_frames
            );
        } else {
            return Err(fdb::Error::CorruptPage {
                page_id,
                reason: format!(
                    "{} index page(s) are owned by no cataloged index \
                     (first: page {} claiming table {} index {})",
                    orphans.len(),
                    page_id.0,
                    table_id.0,
                    index_id.0
                ),
            });
        }
    } else {
        println!(
            "  [OK] Index page ownership verified ({} pages across {} indexes, no orphans).",
            index_page_owners.len(),
            catalog.indexes.len()
        );
    }

    println!("Verification PASSED.");
    Ok(())
}

fn verify_tree_node(
    disk: &DiskManager,
    page_id: PageId,
    expected_min: RowId,
    expected_max: RowId,
    leaves: &mut Vec<(PageId, PageId, PageId, RowId, RowId)>,
) -> fdb::Result<()> {
    let buf = disk.read_page(page_id)?;
    let hdr = PageHeader::read_from(&buf, Some(page_id))?;
    match hdr.page_type {
        PageType::PaxLeaf => {
            let leaf = PaxLeafRef::new(&buf)?;
            if leaf.min_key() != expected_min || leaf.max_key() != expected_max {
                return Err(fdb::Error::CorruptPage {
                    page_id,
                    reason: format!(
                        "leaf fence mismatch: expected [{}, {}), got [{}, {})",
                        expected_min.0,
                        expected_max.0,
                        leaf.min_key().0,
                        leaf.max_key().0
                    ),
                });
            }
            let rids = leaf.row_ids();
            for s in 0..leaf.slot_capacity() {
                if leaf.is_occupied(s) {
                    let k = RowId(rids[s]);
                    if k < expected_min || k >= expected_max {
                        return Err(fdb::Error::CorruptPage {
                            page_id,
                            reason: format!(
                                "slot {s} row_id {} outside fence [{}, {})",
                                k.0, expected_min.0, expected_max.0
                            ),
                        });
                    }
                }
            }
            leaves.push((
                page_id,
                leaf.prev_leaf(),
                leaf.next_leaf(),
                leaf.min_key(),
                leaf.max_key(),
            ));
        }
        PageType::BTreeInternal => {
            let internal = BTreeInternalRef::new(&buf)?;
            let entries = internal.entries();
            for w in entries.windows(2) {
                if w[0].key >= w[1].key {
                    return Err(fdb::Error::CorruptPage {
                        page_id,
                        reason: "unsorted separator keys in BTreeInternal".into(),
                    });
                }
            }
            let first_upper = entries.first().map(|e| RowId(e.key)).unwrap_or(expected_max);
            verify_tree_node(disk, internal.leftmost_child(), expected_min, first_upper, leaves)?;
            for (i, e) in entries.iter().enumerate() {
                let upper = entries
                    .get(i + 1)
                    .map(|n| RowId(n.key))
                    .unwrap_or(expected_max);
                verify_tree_node(disk, PageId(e.child), RowId(e.key), upper, leaves)?;
            }
        }
        other => {
            return Err(fdb::Error::CorruptPage {
                page_id,
                reason: format!("unexpected page type {:?} in B+ tree", other),
            });
        }
    }
    Ok(())
}

type IndexLeafMeta = (PageId, PageId, PageId, Option<Vec<u8>>);

/// Accumulated state of one secondary index tree walk: the leaves in traversal order and
/// every page reached, which both detects cycles and records the index's page ownership.
#[derive(Default)]
struct IndexWalk {
    leaves: Vec<IndexLeafMeta>,
    visited: HashSet<PageId>,
}

fn verify_index_tree_node(
    disk: &DiskManager,
    page_id: PageId,
    expected_table: TableId,
    expected_index: IndexId,
    expected_min: Option<&[u8]>,
    expected_max: Option<&[u8]>,
    walk: &mut IndexWalk,
) -> fdb::Result<()> {
    // A checksummed-but-cyclic child pointer would otherwise recurse until the stack
    // overflows instead of reporting a corrupt tree.
    if !walk.visited.insert(page_id) {
        return Err(fdb::Error::CorruptPage {
            page_id,
            reason: "page reached twice in secondary index B+ tree (cycle)".into(),
        });
    }
    let buf = disk.read_page(page_id)?;
    let hdr = PageHeader::read_from(&buf, Some(page_id))?;
    if hdr.table_id != expected_table {
        return Err(fdb::Error::CorruptPage {
            page_id,
            reason: format!(
                "index page table_id mismatch: expected {}, got {}",
                expected_table.0, hdr.table_id.0
            ),
        });
    }
    match hdr.page_type {
        PageType::IndexLeaf => {
            let leaf = IndexLeafRef::new(&buf)?;
            if leaf.index_id() != expected_index {
                return Err(fdb::Error::CorruptPage {
                    page_id,
                    reason: format!(
                        "index leaf index_id mismatch: expected {}, got {}",
                        expected_index.0,
                        leaf.index_id().0
                    ),
                });
            }
            if leaf.high_key() != expected_max {
                return Err(fdb::Error::CorruptPage {
                    page_id,
                    reason: "index leaf high_key does not match parent upper bound".into(),
                });
            }
            for i in 0..leaf.entry_count() {
                let k = leaf.key_at(i);
                if i > 0 && leaf.key_at(i - 1) >= k {
                    return Err(fdb::Error::CorruptPage {
                        page_id,
                        reason: "unsorted or duplicate keys in IndexLeaf".into(),
                    });
                }
                if let Some(lo) = expected_min
                    && k < lo
                {
                    return Err(fdb::Error::CorruptPage {
                        page_id,
                        reason: "IndexLeaf key below parent lower bound".into(),
                    });
                }
                if let Some(hi) = expected_max
                    && k >= hi
                {
                    return Err(fdb::Error::CorruptPage {
                        page_id,
                        reason: "IndexLeaf key >= high_key upper bound".into(),
                    });
                }
            }
            walk.leaves.push((
                page_id,
                leaf.prev_leaf(),
                leaf.next_leaf(),
                leaf.high_key().map(|h| h.to_vec()),
            ));
        }
        PageType::IndexInternal => {
            let internal = IndexInternalRef::new(&buf)?;
            if internal.index_id() != expected_index {
                return Err(fdb::Error::CorruptPage {
                    page_id,
                    reason: format!(
                        "index internal index_id mismatch: expected {}, got {}",
                        expected_index.0,
                        internal.index_id().0
                    ),
                });
            }
            if internal.high_key() != expected_max {
                return Err(fdb::Error::CorruptPage {
                    page_id,
                    reason: "IndexInternal high_key does not match parent upper bound".into(),
                });
            }
            let count = internal.entry_count();
            for i in 1..count {
                if internal.key_at(i - 1) >= internal.key_at(i) {
                    return Err(fdb::Error::CorruptPage {
                        page_id,
                        reason: "unsorted separator keys in IndexInternal".into(),
                    });
                }
            }
            let first_upper = if count > 0 {
                Some(internal.key_at(0))
            } else {
                expected_max
            };
            verify_index_tree_node(
                disk,
                internal.leftmost_child(),
                expected_table,
                expected_index,
                expected_min,
                first_upper,
                walk,
            )?;
            for i in 0..count {
                let lower = Some(internal.key_at(i));
                let upper = if i + 1 < count {
                    Some(internal.key_at(i + 1))
                } else {
                    expected_max
                };
                verify_index_tree_node(
                    disk,
                    internal.child_at(i),
                    expected_table,
                    expected_index,
                    lower,
                    upper,
                    walk,
                )?;
            }
        }
        other => {
            return Err(fdb::Error::CorruptPage {
                page_id,
                reason: format!("unexpected page type {:?} in secondary index B+ tree", other),
            });
        }
    }
    Ok(())
}
