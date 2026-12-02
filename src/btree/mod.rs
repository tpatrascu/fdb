//! Clustered B+ tree keyed directly by monotonic `u64` `RowId` over Arrow-native PAX leaf pages.
//!
//! Concurrency protocol:
//! - Optimistic latch coupling: reads and non-splitting writes acquire `smo_lock.read()` +
//!   page-level `RwLock` latches, allowing concurrent readers/writers across distinct leaves.
//! - Structural modifications (compaction, leaf split, internal node split) acquire
//!   `smo_lock.write()`, completely eliminating B+ tree latch deadlocks.

use std::ops::Range;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::error::{Error, Result};
use crate::mvcc::txn::{Snapshot, TxnManager};
use crate::page::btree_internal::{BTreeInternalMut, BTreeInternalRef};
use crate::page::pax_leaf::{PaxLayout, PaxLeafMut, PaxLeafRef};
use crate::page::varlen::overflow_threshold;
use crate::page::{PageBuf, PageHeader, PageType, stamp_page_checksum};
use crate::storage::buffer_pool::BufferPool;
use crate::types::{Lsn, PageId, Row, RowId, TableId, TableSchema, TxnId, Value, Weight};
use crate::wal::record::WalRecord;

/// Live in-memory handle for a table's clustered B+ tree.
pub struct TableHandle {
    pub table_id: TableId,
    pub schema: RwLock<TableSchema>,
    pub root_page_id: AtomicU32,
    pub next_row_id: AtomicU64,
    pub avg_varlen_budget: u32,
    pub smo_lock: RwLock<()>,
}

impl TableHandle {
    pub fn new(
        schema: TableSchema,
        root_page_id: PageId,
        next_row_id: RowId,
        avg_varlen_budget: u32,
    ) -> Self {
        let table_id = schema.table_id;
        Self {
            table_id,
            schema: RwLock::new(schema),
            root_page_id: AtomicU32::new(root_page_id.0),
            next_row_id: AtomicU64::new(next_row_id.0.max(1)),
            avg_varlen_budget,
            smo_lock: RwLock::new(()),
        }
    }

    #[inline]
    pub fn root_page(&self) -> PageId {
        PageId(self.root_page_id.load(Ordering::Acquire))
    }

    #[inline]
    pub fn allocate_row_id(&self) -> RowId {
        RowId(self.next_row_id.fetch_add(1, Ordering::AcqRel))
    }

    pub fn schema_snapshot(&self) -> TableSchema {
        self.schema.read().unwrap().clone()
    }
}

/// Undo action recorded by an active `Transaction` so `abort()` cleans up immediately.
#[derive(Debug, Clone)]
pub enum UndoAction {
    ClearInsertedSlot {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
    },
    ClearXmax {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
    },
    RestoreInPlace {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
        old_values: Vec<Value>,
    },
    RestoreWeight {
        table_id: TableId,
        page_id: PageId,
        slot: u16,
        old_weight: Weight,
    },
}

#[derive(Debug, Clone)]
pub struct InsertOutcome {
    pub page_id: PageId,
    pub slot: u16,
    pub root_changed: bool,
}

#[derive(Debug, Clone)]
pub struct UpdateOutcome {
    pub old_values: Vec<Value>,
    pub new_values: Vec<Value>,
    pub weight: Weight,
    pub in_place: bool,
    pub undo_actions: Vec<UndoAction>,
    pub root_changed: bool,
}

#[derive(Debug, Clone)]
pub struct WeightUpdateOutcome {
    pub values: Vec<Value>,
    pub old_weight: Weight,
    pub new_weight: Weight,
    pub undo_actions: Vec<UndoAction>,
    pub root_changed: bool,
}

#[derive(Debug, Clone)]
pub struct DeleteOutcome {
    pub old_values: Vec<Value>,
    pub old_weight: Weight,
    pub undo_action: UndoAction,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct VacuumStats {
    pub pages_scanned: usize,
    pub slots_reclaimed: usize,
    pub pages_compacted: usize,
    pub overflow_chains_freed: usize,
}

/// Create and persist an initial empty `PaxLeaf` root page for a new table.
pub fn init_empty_table_root(
    bp: &BufferPool,
    schema: &TableSchema,
    avg_varlen_budget: u32,
) -> Result<PageId> {
    let root_id = bp.disk().allocate_page()?;
    let layout = PaxLayout::compute(bp.page_size(), schema, avg_varlen_budget)?;
    let mut buf = PageBuf::new(bp.page_size());
    buf.with_mut(|b| {
        PaxLeafMut::init(
            b,
            root_id,
            schema,
            &layout,
            PageId::NONE,
            PageId::NONE,
            RowId(0),
            RowId(u64::MAX),
            Lsn::ZERO,
        );
        stamp_page_checksum(b);
    });
    let lsn = bp.wal().append(
        TxnId::NONE,
        WalRecord::PageImage {
            page_id: root_id,
            image: buf.as_slice().to_vec(),
        },
    )?;
    buf.with_mut(|b| {
        PageHeader::write_lsn(b, lsn);
        stamp_page_checksum(b);
    });
    bp.replace_page(root_id, buf, lsn)?;
    Ok(root_id)
}

/// Descend from `root` to the leaf `PageId` responsible for `row_id`, recording the internal path.
fn descend_to_leaf(bp: &BufferPool, root: PageId, row_id: RowId) -> Result<(PageId, Vec<PageId>)> {
    let mut cur = root;
    let mut path = Vec::new();
    loop {
        let guard = bp.fetch_read(cur)?;
        let hdr = PageHeader::read_from(&guard, Some(cur))?;
        match hdr.page_type {
            PageType::PaxLeaf => return Ok((cur, path)),
            PageType::BTreeInternal => {
                let internal = BTreeInternalRef::new(&guard)?;
                let next = internal.find_child(row_id);
                path.push(cur);
                drop(guard);
                cur = next;
            }
            other => {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: format!("unexpected page type {:?} in B+ tree descent", other),
                });
            }
        }
    }
}

/// Collect all leaf `PageId`s overlapping `range` (`start..end`), following `next_leaf` pointers.
pub fn collect_leaves_in_range(
    bp: &BufferPool,
    table: &TableHandle,
    range: Range<RowId>,
) -> Result<Vec<PageId>> {
    let _smo = table.smo_lock.read().unwrap();
    collect_leaves_locked(bp, table, range)
}

/// Caller holds the table's structure lock for reading or writing.
pub(crate) fn collect_leaves_locked(
    bp: &BufferPool,
    table: &TableHandle,
    range: Range<RowId>,
) -> Result<Vec<PageId>> {
    if range.start >= range.end {
        return Ok(Vec::new());
    }
    let (start_leaf, _) = descend_to_leaf(bp, table.root_page(), range.start)?;
    let mut leaves = Vec::new();
    let mut cur = start_leaf;
    let mut hops = 0usize;
    while !cur.is_none() {
        hops += 1;
        if hops > 10_000_000 {
            return Err(Error::CorruptPage {
                page_id: cur,
                reason: "cycle detected in PAX leaf sibling chain".into(),
            });
        }
        let guard = bp.fetch_read(cur)?;
        let leaf = PaxLeafRef::new(&guard)?;
        if leaf.min_key() >= range.end {
            break;
        }
        leaves.push(cur);
        cur = leaf.next_leaf();
    }
    Ok(leaves)
}

/// Point read by `RowId` with optional column projection.
pub fn point_get(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    projection: Option<&[usize]>,
    snap: &Snapshot,
) -> Result<Option<Row>> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table.root_page(), row_id)?;
    let guard = bp.fetch_read(leaf_id)?;
    let leaf = PaxLeafRef::new(&guard)?;

    let mut matches = Vec::new();
    leaf.find_slots_for_row_id(row_id, &mut matches);

    let ovf_reader = bp.overflow_store();
    for slot in matches {
        let s = slot as usize;
        let xmin = TxnId(leaf.xmins()[s]);
        let xmax = TxnId(leaf.xmaxs()[s]);
        if txn_mgr.is_visible(xmin, xmax, snap) {
            let values = leaf.read_row(&schema, s, projection, &ovf_reader)?;
            let weight = leaf.weight_at(s);
            return Ok(Some(Row {
                row_id,
                values,
                weight,
            }));
        }
    }
    Ok(None)
}

fn row_has_overflow(page_size: usize, schema: &TableSchema, values: &[Value]) -> bool {
    let ovf = overflow_threshold(page_size);
    schema.columns.iter().zip(values.iter()).any(|(col, val)| {
        if !col.data_type.is_varlen() {
            return false;
        }
        match val {
            Value::VarChar(s) => s.len() > ovf,
            Value::VarBytes(b) => b.len() > ovf,
            _ => false,
        }
    })
}

/// Insert a new row version `(row_id, weight, values)` under `txn_id`.
/// Automatically performs vacuum/compaction or B+ tree leaf splitting when the target page is full.
pub fn insert_row(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    weight: Weight,
    values: &[Value],
    txn_id: TxnId,
) -> Result<InsertOutcome> {
    let schema = table.schema_snapshot();
    schema.validate_row(values)?;

    // Fast path: optimistic shared SMO lock + exclusive leaf latch.
    {
        let _smo = table.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, table.root_page(), row_id)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let can_fit = {
            let leaf = PaxLeafRef::new(&guard)?;
            let free_slot = leaf.occupied_count() < leaf.slot_capacity();
            let schema_ok = leaf.num_columns() >= schema.columns.len();
            free_slot && schema_ok
        };
        if can_fit {
            let mut ovf = bp.overflow_store();
            let res = guard.with_mut(|b| -> Result<u16> {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.insert_row(&schema, row_id, txn_id, weight, values, &mut ovf)
            });
            match res {
                Ok(slot) => {
                    log_inserted_slot(bp, &mut guard, table.table_id, leaf_id, slot, row_id, weight, &schema, values, txn_id)?;
                    return Ok(InsertOutcome {
                        page_id: leaf_id,
                        slot,
                        root_changed: false,
                    });
                }
                Err(Error::PageFull { .. }) => {
                    // Fall through to SMO write-locked vacuum / compaction / split path.
                }
                Err(e) => return Err(e),
            }
        }
    }

    // Slow path: exclusive SMO lock for compaction and/or B+ tree leaf split.
    let _smo = table.smo_lock.write().unwrap();
    insert_row_under_smo_write(bp, txn_mgr, table, &schema, row_id, weight, values, txn_id)
}

#[allow(clippy::too_many_arguments)]
fn log_inserted_slot(
    bp: &BufferPool,
    guard: &mut crate::storage::buffer_pool::PageWriteGuard<'_>,
    table_id: TableId,
    page_id: PageId,
    slot: u16,
    row_id: RowId,
    weight: Weight,
    schema: &TableSchema,
    values: &[Value],
    txn_id: TxnId,
) -> Result<()> {
    if row_has_overflow(bp.page_size(), schema, values) {
        // Log undo anchor with txn_id first, then full page image with exact overflow VarSlot pointers.
        let _undo_lsn = bp.wal().append(
            txn_id,
            WalRecord::InsertSlot {
                table_id,
                page_id,
                slot,
                row_id,
                weight,
                values: Vec::new(),
            },
        )?;
        let img_lsn = bp.wal().append(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id,
                image: guard.to_vec(),
            },
        )?;
        guard.set_lsn(img_lsn);
    } else {
        let lsn = bp.wal().append(
            txn_id,
            WalRecord::InsertSlot {
                table_id,
                page_id,
                slot,
                row_id,
                weight,
                values: values.to_vec(),
            },
        )?;
        guard.set_lsn(lsn);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_row_under_smo_write(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    schema: &TableSchema,
    row_id: RowId,
    weight: Weight,
    values: &[Value],
    txn_id: TxnId,
) -> Result<InsertOutcome> {
    let mut root_changed = false;

    for _attempt in 0..8 {
        let (leaf_id, path) = descend_to_leaf(bp, table.root_page(), row_id)?;

        // Try direct insert first (another thread may have just split before we got SMO lock).
        {
            let mut guard = bp.fetch_write(leaf_id)?;
            let mut ovf = bp.overflow_store();
            let direct = guard.with_mut(|b| -> Result<u16> {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.insert_row(schema, row_id, txn_id, weight, values, &mut ovf)
            });
            if let Ok(slot) = direct {
                log_inserted_slot(bp, &mut guard, table.table_id, leaf_id, slot, row_id, weight, schema, values, txn_id)?;
                return Ok(InsertOutcome {
                    page_id: leaf_id,
                    slot,
                    root_changed,
                });
            }

            // Step 1: Vacuum dead MVCC versions + compact heap & upgrade schema if needed.
            let gc_horizon = txn_mgr.oldest_active_read_ts();
            let mut freed_ovfs = Vec::new();
            let reclaimed = guard.with_mut(|b| -> Result<usize> {
                let mut leaf = PaxLeafMut::open(b)?;
                Ok(leaf.vacuum_dead_slots(
                    schema,
                    txn_mgr.dead_slot_predicate(gc_horizon),
                    &mut freed_ovfs,
                ))
            })?;
            let needs_compact = reclaimed > 0
                || PaxLeafRef::new(&guard)?.heap_dead_bytes() > 0
                || PaxLeafRef::new(&guard)?.num_columns() < schema.columns.len();

            if needs_compact {
                let compacted = PaxLeafRef::new(&guard)?.build_compacted(
                    schema,
                    table.avg_varlen_budget,
                    true,
                    Lsn::ZERO,
                )?;
                let compact_lsn = bp.wal().append(
                    TxnId::NONE,
                    WalRecord::PageImage {
                        page_id: leaf_id,
                        image: compacted.as_slice().to_vec(),
                    },
                )?;
                let mut compacted = compacted;
                compacted.with_mut(|b| {
                    PageHeader::write_lsn(b, compact_lsn);
                    stamp_page_checksum(b);
                });
                guard.replace_buf(compacted, compact_lsn);

                for ovf_pid in freed_ovfs {
                    let _ = bp.free_overflow_chain(ovf_pid, compact_lsn);
                }

                // Retry insert after compaction!
                let mut ovf = bp.overflow_store();
                let after_compact = guard.with_mut(|b| -> Result<u16> {
                    let mut leaf = PaxLeafMut::open(b)?;
                    leaf.insert_row(schema, row_id, txn_id, weight, values, &mut ovf)
                });
                if let Ok(slot) = after_compact {
                    log_inserted_slot(bp, &mut guard, table.table_id, leaf_id, slot, row_id, weight, schema, values, txn_id)?;
                    return Ok(InsertOutcome {
                        page_id: leaf_id,
                        slot,
                        root_changed,
                    });
                }
            }
        }

        // Step 2: Leaf is still full after vacuum/compaction -> split the PAX leaf page!
        let right_page_id = bp.disk().allocate_page()?;
        let (split_key, mut left_buf, mut right_buf, old_next_leaf) = {
            let guard = bp.fetch_read(leaf_id)?;
            let leaf = PaxLeafRef::new(&guard)?;
            let old_next = leaf.next_leaf();
            let (sk, lb, rb) =
                leaf.split(schema, right_page_id, table.avg_varlen_budget, row_id, Lsn::ZERO)?;
            (sk, lb, rb, old_next)
        };

        let split_lsn = bp.wal().append(
            TxnId::NONE,
            WalRecord::LeafSplit {
                left_page_id: leaf_id,
                right_page_id,
                left_image: left_buf.as_slice().to_vec(),
                right_image: right_buf.as_slice().to_vec(),
            },
        )?;
        left_buf.with_mut(|b| {
            PageHeader::write_lsn(b, split_lsn);
            stamp_page_checksum(b);
        });
        right_buf.with_mut(|b| {
            PageHeader::write_lsn(b, split_lsn);
            stamp_page_checksum(b);
        });

        bp.replace_page(leaf_id, left_buf, split_lsn)?;
        bp.replace_page(right_page_id, right_buf, split_lsn)?;

        // Update old right sibling's `prev_leaf` pointer to `right_page_id`.
        if !old_next_leaf.is_none() {
            let mut next_guard = bp.fetch_write(old_next_leaf)?;
            next_guard.with_mut(|b| -> Result<()> {
                let mut nl = PaxLeafMut::open(b)?;
                nl.set_prev_leaf(right_page_id);
                stamp_page_checksum(b);
                Ok(())
            })?;
            let nl_lsn = bp.wal().append(
                TxnId::NONE,
                WalRecord::PageImage {
                    page_id: old_next_leaf,
                    image: next_guard.to_vec(),
                },
            )?;
            next_guard.set_lsn(nl_lsn);
        }

        // Propagate `(split_key, right_page_id)` up internal nodes (creating new root if needed).
        if insert_into_parent(bp, table, &path, leaf_id, split_key, right_page_id)? {
            root_changed = true;
        }
    }

    Err(Error::PageFull {
        page_id: table.root_page(),
    })
}

/// Insert `(key, right_child)` into the parent internal node, splitting recursively to root if full.
/// Returns `Ok(true)` iff the table's `root_page_id` changed.
fn insert_into_parent(
    bp: &BufferPool,
    table: &TableHandle,
    path: &[PageId],
    mut left_child: PageId,
    mut key: RowId,
    mut right_child: PageId,
) -> Result<bool> {
    let mut level = 1u16;
    for &parent_id in path.iter().rev() {
        let mut guard = bp.fetch_write(parent_id)?;
        let is_full = BTreeInternalRef::new(&guard)?.is_full();
        if !is_full {
            guard.with_mut(|b| -> Result<()> {
                let mut internal = BTreeInternalMut::open(b)?;
                internal.insert_separator(key, right_child)?;
                stamp_page_checksum(b);
                Ok(())
            })?;
            let lsn = bp.wal().append(
                TxnId::NONE,
                WalRecord::PageImage {
                    page_id: parent_id,
                    image: guard.to_vec(),
                },
            )?;
            guard.set_lsn(lsn);
            return Ok(false);
        }

        // Internal node is full -> split it and continue climbing!
        let new_right_id = bp.disk().allocate_page()?;
        let (promoted_key, mut left_buf, mut right_buf) = {
            let internal = BTreeInternalRef::new(&guard)?;
            internal.split_with_insert(new_right_id, key, right_child, Lsn::ZERO)?
        };
        drop(guard);

        let l_lsn = bp.wal().append(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id: parent_id,
                image: left_buf.as_slice().to_vec(),
            },
        )?;
        left_buf.with_mut(|b| {
            PageHeader::write_lsn(b, l_lsn);
            stamp_page_checksum(b);
        });
        let r_lsn = bp.wal().append(
            TxnId::NONE,
            WalRecord::PageImage {
                page_id: new_right_id,
                image: right_buf.as_slice().to_vec(),
            },
        )?;
        right_buf.with_mut(|b| {
            PageHeader::write_lsn(b, r_lsn);
            stamp_page_checksum(b);
        });

        bp.replace_page(parent_id, left_buf, l_lsn)?;
        bp.replace_page(new_right_id, right_buf, r_lsn)?;

        left_child = parent_id;
        key = promoted_key;
        right_child = new_right_id;
        level += 1;
    }

    // Reached above the old root -> allocate a brand-new root internal page!
    let new_root_id = bp.disk().allocate_page()?;
    let mut root_buf = PageBuf::new(bp.page_size());
    root_buf.with_mut(|b| -> Result<()> {
        let mut root = BTreeInternalMut::init(
            b,
            new_root_id,
            table.table_id,
            level,
            left_child,
            RowId(0),
            RowId(u64::MAX),
            Lsn::ZERO,
        );
        root.insert_separator(key, right_child)?;
        stamp_page_checksum(b);
        Ok(())
    })?;
    let root_lsn = bp.wal().append(
        TxnId::NONE,
        WalRecord::PageImage {
            page_id: new_root_id,
            image: root_buf.as_slice().to_vec(),
        },
    )?;
    root_buf.with_mut(|b| {
        PageHeader::write_lsn(b, root_lsn);
        stamp_page_checksum(b);
    });
    bp.replace_page(new_root_id, root_buf, root_lsn)?;
    table.root_page_id.store(new_root_id.0, Ordering::Release);
    Ok(true)
}

/// Point update of one or more columns on `row_id`.
/// - Same-transaction row (`xmin == own_txn_id && xmax == 0`): updates in place if space fits.
/// - Cross-transaction row: enforces First-Updater-Wins conflict check, sets `xmax` on old version,
///   and appends a new MVCC version slot.
pub fn update_row(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    updates: &[(usize, Value)],
    snap: &Snapshot,
) -> Result<Option<UpdateOutcome>> {
    let schema = table.schema_snapshot();
    for &(col_idx, ref val) in updates {
        if col_idx >= schema.columns.len() {
            return Err(Error::InvalidSchema(format!(
                "column index {col_idx} out of bounds"
            )));
        }
        val.validate_for_column(&schema.columns[col_idx])?;
    }

    let (old_page_id, old_slot, old_values, new_values, weight, is_same_txn) = {
        let _smo = table.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, table.root_page(), row_id)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let ovf_reader = bp.overflow_store();

        let (found_slot, old_vals, old_w, same_txn) = {
            let leaf = PaxLeafRef::new(&guard)?;
            let mut matches = Vec::new();
            leaf.find_slots_for_row_id(row_id, &mut matches);
            let mut target = None;
            for slot in matches {
                let s = slot as usize;
                let xmin = TxnId(leaf.xmins()[s]);
                let xmax = TxnId(leaf.xmaxs()[s]);
                if txn_mgr.check_modifiable(row_id.0, xmin, xmax, snap)? {
                    let vals = leaf.read_row(&schema, s, None, &ovf_reader)?;
                    let w = leaf.weight_at(s);
                    target = Some((slot, vals, w, xmin == snap.own_txn_id && xmax.is_none()));
                    break;
                }
            }
            match target {
                Some(t) => t,
                None => return Ok(None),
            }
        };

        let mut new_vals = old_vals.clone();
        for &(col_idx, ref val) in updates {
            new_vals[col_idx] = val.clone();
        }

        // Fast path A: Same-transaction in-place update!
        if same_txn && !row_has_overflow(bp.page_size(), &schema, &new_vals) {
            let mut ovf_writer = bp.overflow_store();
            let inplace_res = guard.with_mut(|b| -> Result<()> {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.update_in_place(&schema, found_slot, updates, &mut ovf_writer)
            });
            if inplace_res.is_ok() {
                let lsn = bp.wal().append(
                    snap.own_txn_id,
                    WalRecord::UpdateInPlace {
                        table_id: table.table_id,
                        page_id: leaf_id,
                        slot: found_slot,
                        old_values: old_vals.clone(),
                        new_values: new_vals.clone(),
                    },
                )?;
                guard.set_lsn(lsn);
                return Ok(Some(UpdateOutcome {
                    old_values: old_vals.clone(),
                    new_values: new_vals,
                    weight: old_w,
                    in_place: true,
                    undo_actions: vec![UndoAction::RestoreInPlace {
                        table_id: table.table_id,
                        page_id: leaf_id,
                        slot: found_slot,
                        old_values: old_vals,
                    }],
                    root_changed: false,
                }));
            }
        }

        // Cross-transaction MVCC path (or same-txn that needs compaction/split):
        // Mark old version deleted under exclusive leaf latch first so no concurrent writer races.
        guard.with_mut(|b| -> Result<()> {
            let mut leaf = PaxLeafMut::open(b)?;
            leaf.mark_deleted(found_slot, snap.own_txn_id);
            Ok(())
        })?;
        let del_lsn = bp.wal().append(
            snap.own_txn_id,
            WalRecord::MarkDeleted {
                table_id: table.table_id,
                page_id: leaf_id,
                slot: found_slot,
                xmax: snap.own_txn_id,
            },
        )?;
        guard.set_lsn(del_lsn);

        // Fast path B: Try inserting the new MVCC version into the SAME leaf while still latched!
        let mut ovf_writer = bp.overflow_store();
        let same_page_ins = guard.with_mut(|b| -> Result<u16> {
            let mut leaf = PaxLeafMut::open(b)?;
            leaf.insert_row(&schema, row_id, snap.own_txn_id, old_w, &new_vals, &mut ovf_writer)
        });
        if let Ok(new_slot) = same_page_ins {
            log_inserted_slot(
                bp,
                &mut guard,
                table.table_id,
                leaf_id,
                new_slot,
                row_id,
                old_w,
                &schema,
                &new_vals,
                snap.own_txn_id,
            )?;
            return Ok(Some(UpdateOutcome {
                old_values: old_vals,
                new_values: new_vals,
                weight: old_w,
                in_place: false,
                undo_actions: vec![
                    UndoAction::ClearXmax {
                        table_id: table.table_id,
                        page_id: leaf_id,
                        slot: found_slot,
                    },
                    UndoAction::ClearInsertedSlot {
                        table_id: table.table_id,
                        page_id: leaf_id,
                        slot: new_slot,
                    },
                ],
                root_changed: false,
            }));
        }

        (leaf_id, found_slot, old_vals, new_vals, old_w, same_txn)
    };

    let _ = is_same_txn;
    // Slow path: leaf was full -> insert new MVCC version via compaction/split.
    let ins = insert_row(bp, txn_mgr, table, row_id, weight, &new_values, snap.own_txn_id)?;
    Ok(Some(UpdateOutcome {
        old_values,
        new_values,
        weight,
        in_place: false,
        undo_actions: vec![
            UndoAction::ClearXmax {
                table_id: table.table_id,
                page_id: old_page_id,
                slot: old_slot,
            },
            UndoAction::ClearInsertedSlot {
                table_id: table.table_id,
                page_id: ins.page_id,
                slot: ins.slot,
            },
        ],
        root_changed: ins.root_changed,
    }))
}

/// Adjust a row's DBSP Z-set multiplicity weight by `delta_w`.
/// If `old_weight + delta_w == 0`, the row is automatically deleted (zero-weight elimination).
pub fn add_weight(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    delta_w: Weight,
    snap: &Snapshot,
) -> Result<Option<WeightUpdateOutcome>> {
    let schema = table.schema_snapshot();
    if delta_w == 0 {
        return Ok(None);
    }

    let (old_page_id, old_slot, values, old_weight, new_weight) = {
        let _smo = table.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, table.root_page(), row_id)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let ovf_reader = bp.overflow_store();

        let (found_slot, vals, old_w, same_txn) = {
            let leaf = PaxLeafRef::new(&guard)?;
            let mut matches = Vec::new();
            leaf.find_slots_for_row_id(row_id, &mut matches);
            let mut target = None;
            for slot in matches {
                let s = slot as usize;
                let xmin = TxnId(leaf.xmins()[s]);
                let xmax = TxnId(leaf.xmaxs()[s]);
                if txn_mgr.check_modifiable(row_id.0, xmin, xmax, snap)? {
                    let vals = leaf.read_row(&schema, s, None, &ovf_reader)?;
                    let w = leaf.weight_at(s);
                    target = Some((slot, vals, w, xmin == snap.own_txn_id && xmax.is_none()));
                    break;
                }
            }
            match target {
                Some(t) => t,
                None => return Ok(None),
            }
        };

        let new_w = old_w + delta_w;

        // Case 1: Net weight becomes 0 -> mark slot deleted (zero-weight elimination!).
        if new_w == 0 {
            guard.with_mut(|b| -> Result<()> {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.mark_deleted(found_slot, snap.own_txn_id);
                Ok(())
            })?;
            let lsn = bp.wal().append(
                snap.own_txn_id,
                WalRecord::MarkDeleted {
                    table_id: table.table_id,
                    page_id: leaf_id,
                    slot: found_slot,
                    xmax: snap.own_txn_id,
                },
            )?;
            guard.set_lsn(lsn);
            return Ok(Some(WeightUpdateOutcome {
                values: vals,
                old_weight: old_w,
                new_weight: 0,
                undo_actions: vec![UndoAction::ClearXmax {
                    table_id: table.table_id,
                    page_id: leaf_id,
                    slot: found_slot,
                }],
                root_changed: false,
            }));
        }

        // Case 2: Same-txn in-place weight update!
        if same_txn {
            guard.with_mut(|b| -> Result<()> {
                let mut leaf = PaxLeafMut::open(b)?;
                leaf.set_weight(found_slot, new_w);
                Ok(())
            })?;
            let lsn = bp.wal().append(
                snap.own_txn_id,
                WalRecord::UpdateWeight {
                    table_id: table.table_id,
                    page_id: leaf_id,
                    slot: found_slot,
                    old_weight: old_w,
                    new_weight: new_w,
                },
            )?;
            guard.set_lsn(lsn);
            return Ok(Some(WeightUpdateOutcome {
                values: vals,
                old_weight: old_w,
                new_weight: new_w,
                undo_actions: vec![UndoAction::RestoreWeight {
                    table_id: table.table_id,
                    page_id: leaf_id,
                    slot: found_slot,
                    old_weight: old_w,
                }],
                root_changed: false,
            }));
        }

        // Case 3: Cross-txn MVCC weight update -> mark old deleted, insert new version with `new_w`.
        guard.with_mut(|b| -> Result<()> {
            let mut leaf = PaxLeafMut::open(b)?;
            leaf.mark_deleted(found_slot, snap.own_txn_id);
            Ok(())
        })?;
        let del_lsn = bp.wal().append(
            snap.own_txn_id,
            WalRecord::MarkDeleted {
                table_id: table.table_id,
                page_id: leaf_id,
                slot: found_slot,
                xmax: snap.own_txn_id,
            },
        )?;
        guard.set_lsn(del_lsn);

        let mut ovf_writer = bp.overflow_store();
        let same_page = guard.with_mut(|b| -> Result<u16> {
            let mut leaf = PaxLeafMut::open(b)?;
            leaf.insert_row(&schema, row_id, snap.own_txn_id, new_w, &vals, &mut ovf_writer)
        });
        if let Ok(new_slot) = same_page {
            log_inserted_slot(
                bp,
                &mut guard,
                table.table_id,
                leaf_id,
                new_slot,
                row_id,
                new_w,
                &schema,
                &vals,
                snap.own_txn_id,
            )?;
            return Ok(Some(WeightUpdateOutcome {
                values: vals,
                old_weight: old_w,
                new_weight: new_w,
                undo_actions: vec![
                    UndoAction::ClearXmax {
                        table_id: table.table_id,
                        page_id: leaf_id,
                        slot: found_slot,
                    },
                    UndoAction::ClearInsertedSlot {
                        table_id: table.table_id,
                        page_id: leaf_id,
                        slot: new_slot,
                    },
                ],
                root_changed: false,
            }));
        }

        (leaf_id, found_slot, vals, old_w, new_w)
    };

    let ins = insert_row(bp, txn_mgr, table, row_id, new_weight, &values, snap.own_txn_id)?;
    Ok(Some(WeightUpdateOutcome {
        values,
        old_weight,
        new_weight,
        undo_actions: vec![
            UndoAction::ClearXmax {
                table_id: table.table_id,
                page_id: old_page_id,
                slot: old_slot,
            },
            UndoAction::ClearInsertedSlot {
                table_id: table.table_id,
                page_id: ins.page_id,
                slot: ins.slot,
            },
        ],
        root_changed: ins.root_changed,
    }))
}

/// Logical MVCC delete of `row_id` without moving data.
pub fn delete_row(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
    row_id: RowId,
    snap: &Snapshot,
) -> Result<Option<DeleteOutcome>> {
    let _smo = table.smo_lock.read().unwrap();
    let schema = table.schema_snapshot();
    let (leaf_id, _) = descend_to_leaf(bp, table.root_page(), row_id)?;
    let mut guard = bp.fetch_write(leaf_id)?;
    let ovf_reader = bp.overflow_store();

    let (found_slot, old_vals, old_w) = {
        let leaf = PaxLeafRef::new(&guard)?;
        let mut matches = Vec::new();
        leaf.find_slots_for_row_id(row_id, &mut matches);
        let mut target = None;
        for slot in matches {
            let s = slot as usize;
            let xmin = TxnId(leaf.xmins()[s]);
            let xmax = TxnId(leaf.xmaxs()[s]);
            if txn_mgr.check_modifiable(row_id.0, xmin, xmax, snap)? {
                let vals = leaf.read_row(&schema, s, None, &ovf_reader)?;
                let w = leaf.weight_at(s);
                target = Some((slot, vals, w));
                break;
            }
        }
        match target {
            Some(t) => t,
            None => return Ok(None),
        }
    };

    guard.with_mut(|b| -> Result<()> {
        let mut leaf = PaxLeafMut::open(b)?;
        leaf.mark_deleted(found_slot, snap.own_txn_id);
        Ok(())
    })?;
    let lsn = bp.wal().append(
        snap.own_txn_id,
        WalRecord::MarkDeleted {
            table_id: table.table_id,
            page_id: leaf_id,
            slot: found_slot,
            xmax: snap.own_txn_id,
        },
    )?;
    guard.set_lsn(lsn);

    Ok(Some(DeleteOutcome {
        old_values: old_vals,
        old_weight: old_w,
        undo_action: UndoAction::ClearXmax {
            table_id: table.table_id,
            page_id: leaf_id,
            slot: found_slot,
        },
    }))
}

/// Immediately undo an aborted transaction's in-page modifications (in reverse order).
pub fn apply_undo_actions(
    bp: &BufferPool,
    get_schema: impl Fn(TableId) -> Option<TableSchema>,
    actions: &[UndoAction],
    txn_id: TxnId,
) -> Result<()> {
    for action in actions.iter().rev() {
        match action {
            UndoAction::ClearInsertedSlot {
                table_id,
                page_id,
                slot,
            } => {
                let Some(schema) = get_schema(*table_id) else {
                    continue;
                };
                if let Ok(mut guard) = bp.fetch_write(*page_id) {
                    let mut freed_ovfs = Vec::new();
                    let cleared = guard.with_mut(|b| -> Result<bool> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        let s = *slot as usize;
                        if s < leaf.as_ref().slot_capacity()
                            && leaf.as_ref().is_occupied(s)
                            && leaf.as_ref().xmins()[s] == txn_id.0
                        {
                            leaf.clear_slot(&schema, *slot, &mut freed_ovfs);
                            Ok(true)
                        } else {
                            Ok(false)
                        }
                    })?;
                    if cleared {
                        let lsn = bp.wal().append(
                            TxnId::NONE,
                            WalRecord::ClearSlot {
                                table_id: *table_id,
                                page_id: *page_id,
                                slot: *slot,
                            },
                        )?;
                        guard.set_lsn(lsn);
                        drop(guard);
                        for ovf in freed_ovfs {
                            let _ = bp.free_overflow_chain(ovf, lsn);
                        }
                    }
                }
            }
            UndoAction::ClearXmax { page_id, slot, .. } => {
                if let Ok(mut guard) = bp.fetch_write(*page_id) {
                    let cleared = guard.with_mut(|b| -> Result<bool> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        let s = *slot as usize;
                        if s < leaf.as_ref().slot_capacity()
                            && leaf.as_ref().is_occupied(s)
                            && leaf.as_ref().xmaxs()[s] == txn_id.0
                        {
                            leaf.clear_xmax(*slot);
                            Ok(true)
                        } else {
                            Ok(false)
                        }
                    })?;
                    if cleared {
                        let lsn = bp.wal().append(
                            TxnId::NONE,
                            WalRecord::PageImage {
                                page_id: *page_id,
                                image: guard.to_vec(),
                            },
                        )?;
                        guard.set_lsn(lsn);
                    }
                }
            }
            UndoAction::RestoreInPlace {
                table_id,
                page_id,
                slot,
                old_values,
            } => {
                let Some(schema) = get_schema(*table_id) else {
                    continue;
                };
                if let Ok(mut guard) = bp.fetch_write(*page_id) {
                    let updates: Vec<(usize, Value)> =
                        old_values.iter().cloned().enumerate().collect();
                    let mut ovf = bp.overflow_store();
                    let _ = guard.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        leaf.update_in_place(&schema, *slot, &updates, &mut ovf)
                    });
                    let lsn = bp.wal().append(
                        TxnId::NONE,
                        WalRecord::PageImage {
                            page_id: *page_id,
                            image: guard.to_vec(),
                        },
                    )?;
                    guard.set_lsn(lsn);
                }
            }
            UndoAction::RestoreWeight {
                page_id,
                slot,
                old_weight,
                ..
            } => {
                if let Ok(mut guard) = bp.fetch_write(*page_id) {
                    let _ = guard.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        leaf.set_weight(*slot, *old_weight);
                        Ok(())
                    });
                    let lsn = bp.wal().append(
                        TxnId::NONE,
                        WalRecord::PageImage {
                            page_id: *page_id,
                            image: guard.to_vec(),
                        },
                    )?;
                    guard.set_lsn(lsn);
                }
            }
        }
    }
    Ok(())
}

/// Vacuum all dead MVCC versions below `gc_horizon`, reclaim overflow chains, and compact
/// fragmented or older-schema-version PAX leaf pages across a table.
pub fn vacuum_table(
    bp: &BufferPool,
    txn_mgr: &TxnManager,
    table: &TableHandle,
) -> Result<VacuumStats> {
    let _smo = table.smo_lock.write().unwrap();
    let schema = table.schema_snapshot();
    let gc_horizon = txn_mgr.oldest_active_read_ts();

    let (mut cur, _) = descend_to_leaf(bp, table.root_page(), RowId(0))?;
    let mut stats = VacuumStats::default();

    while !cur.is_none() {
        stats.pages_scanned += 1;
        let mut guard = bp.fetch_write(cur)?;
        let next_leaf = PaxLeafRef::new(&guard)?.next_leaf();

        let mut freed_ovfs = Vec::new();
        let reclaimed = guard.with_mut(|b| -> Result<usize> {
            let mut leaf = PaxLeafMut::open(b)?;
            Ok(leaf.vacuum_dead_slots(
                &schema,
                txn_mgr.dead_slot_predicate(gc_horizon),
                &mut freed_ovfs,
            ))
        })?;
        stats.slots_reclaimed += reclaimed;
        stats.overflow_chains_freed += freed_ovfs.len();

        let (dead_bytes, old_schema) = {
            let r = PaxLeafRef::new(&guard)?;
            (r.heap_dead_bytes(), r.num_columns() < schema.columns.len())
        };

        if reclaimed > 0 || dead_bytes >= bp.page_size() / 8 || old_schema {
            let mut compacted = PaxLeafRef::new(&guard)?.build_compacted(
                &schema,
                table.avg_varlen_budget,
                true,
                Lsn::ZERO,
            )?;
            let lsn = bp.wal().append(
                TxnId::NONE,
                WalRecord::PageImage {
                    page_id: cur,
                    image: compacted.as_slice().to_vec(),
                },
            )?;
            compacted.with_mut(|b| {
                PageHeader::write_lsn(b, lsn);
                stamp_page_checksum(b);
            });
            guard.replace_buf(compacted, lsn);
            drop(guard);

            for ovf in freed_ovfs {
                let _ = bp.free_overflow_chain(ovf, lsn);
            }
            stats.pages_compacted += 1;
        }

        cur = next_leaf;
    }

    Ok(stats)
}
