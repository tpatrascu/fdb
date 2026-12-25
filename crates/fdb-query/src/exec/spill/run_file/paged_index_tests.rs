use arrow_array::Int64Array;
use arrow_schema::{DataType as ArrowDataType, Field, Schema};

use super::*;
use crate::exec::spill::MemoryManager;

const MIB: usize = 1024 * 1024;

/// Key `i` with `width` bytes: eight ASCII digits, then zero bytes (embedded zeros), then a
/// trailing marker so equal-prefix keys still compare by their digits.
fn key(i: usize, width: usize) -> Vec<u8> {
    let mut k = format!("{i:08}").into_bytes();
    if width > 9 {
        k.resize(width - 1, 0);
        k.push(b'x');
    }
    k
}

fn keyed_block(schema: &SchemaRef, keys: &[Vec<u8>]) -> (ExecBatch, EncodedKeys) {
    let n = keys.len();
    let rb = RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(Int64Array::from_iter_values(0..n as i64))],
    )
    .unwrap();
    let batch = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; n])).unwrap();
    let mut encoded = EncodedKeys::with_capacity(n, keys.iter().map(Vec::len).sum());
    for k in keys {
        encoded.push_key(k).unwrap();
    }
    (batch, encoded)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "v",
        ArrowDataType::Int64,
        false,
    )]))
}

fn index_spool_files(mgr: &SpillManager) -> usize {
    std::fs::read_dir(mgr.dir()).map_or(0, |dir| {
        dir.filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("x_"))
            .count()
    })
}

/// Blocks `b` hold keys `[K(b), K(b + 1)]`, so every interior fence is duplicated across
/// adjacent blocks. The first `narrow` blocks use 8-byte keys and the rest `width`-byte keys,
/// forcing the in-memory to paged transition on a later block.
fn fences(blocks: usize, narrow: usize, width: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..blocks)
        .map(|b| {
            let w = if b < narrow { 8 } else { width };
            let w_next = if b + 1 < narrow { 8 } else { width };
            (key(b, w), key(b + 1, w_next))
        })
        .collect()
}

fn expected_seek(fences: &[(Vec<u8>, Vec<u8>)], target: &[u8]) -> Option<usize> {
    fences.iter().position(|(_, max)| max.as_slice() >= target)
}

#[test]
fn one_fd_pages_sorted_locations_without_anchors_and_reuses_writer() {
    let pool = Arc::new(RunFdPool::new(1));
    let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = schema();
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(vec![], true),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    writer.anchor_budget = 0;
    let reference = fences(1024, 110, 128);
    for (i, (min, max)) in reference.iter().enumerate() {
        let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
        if i == 99 {
            assert_eq!(pool.stats().reopens, 0);
            assert!(pool.stats().hits >= 100);
        }
    }
    assert!(writer.paged.as_ref().unwrap().locs.on_disk());
    let reader = writer.finish(Some(&stats)).unwrap();
    assert_eq!(index_spool_files(&spill), 1);
    let reopened =
        RunFileReader::open_managed(reader.path().to_path_buf(), &memory, &pool).unwrap();
    for (min, max) in reference.iter().rev() {
        for target in [min, max] {
            let expected = expected_seek(&reference, target);
            assert_eq!(reader.seek_block(target).unwrap(), expected);
            assert_eq!(reopened.seek_block(target).unwrap(), expected);
        }
    }
    assert!(pool.stats().evictions > 1024);
    drop(reopened);
    // Evict the location lease with a data read and remove its file.
    // An out-of-range block stays absent, a missing page must fail.
    reader.read_block(0).unwrap();
    let loc = std::fs::read_dir(spill.dir())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "idx"))
        .unwrap();
    std::fs::remove_file(loc).unwrap();
    assert!(reader.block_location(1024).unwrap().is_none());
    assert!(reader.block_location(1023).is_err());
    drop(reader);
    assert_eq!(pool.open_count(), 0);
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn wide_sorted_run_pages_its_index_bounds_metadata_and_seeks_exactly() {
    for enable_bloom in [false, true] {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let mut options = RunWriteOptions::sorted(vec![], true);
        options.enable_bloom = enable_bloom;
        options.expected_rows = 400;
        let width = 2 * 1024;
        let blocks = 200;
        let fences = fences(blocks, 10, width);
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            options,
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let base = writer.reservation.as_ref().unwrap().reserved();
        let mut peak_index = 0usize;
        for (b, (min, max)) in fences.iter().enumerate() {
            let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
            writer
                .append_block(&batch, Some(&keys), Some(&stats))
                .unwrap();
            peak_index = peak_index.max(writer.reservation.as_ref().unwrap().reserved() - base);
            if b == 9 {
                assert!(writer.paged.is_none(), "narrow fences should stay resident");
            }
        }
        assert!(writer.paged.is_some(), "wide fences must page the index");
        assert_eq!(index_spool_files(&spill), 1);
        // Full fences would hold ~800 KiB; the paged writer keeps locations, the previous
        // maximum and at most the anchor budget.
        let total_fences: usize = fences.iter().map(|(a, b)| a.len() + b.len()).sum();
        assert!(total_fences > 700 * 1024);
        let bound = resident_index_budget(Some(MIB))
            + anchor_budget(Some(MIB))
            + 2 * blocks * size_of::<PagedLoc>()
            + 2 * width;
        assert!(peak_index <= bound, "peak {peak_index} > bound {bound}");
        let reader = writer.finish(Some(&stats)).unwrap();
        assert_eq!(
            index_spool_files(&spill),
            0,
            "seal must discard the index spool"
        );
        assert!(reader.has_paged_index());
        assert!(reader.reserved_metadata_bytes() <= bound);
        assert_eq!(reader.block_count(), blocks);

        let reopened =
            RunFileReader::open_managed(reader.path().to_path_buf(), &memory, spill.fd_pool())
                .unwrap();
        assert!(reopened.has_paged_index());
        assert!(reopened.reserved_metadata_bytes() <= bound);
        for r in [&reader, &reopened] {
            for (b, (min, max)) in fences.iter().enumerate() {
                let entry = r.block_index_entry(b).unwrap().unwrap();
                assert_eq!((&entry.min_key, &entry.max_key), (min, max));
                let (batch, keys) = r.read_block(b).unwrap();
                assert_eq!(batch.num_rows(), 2);
                assert_eq!(keys.unwrap().key_at(1), max.as_slice());
            }
            // Exact seeks: every fence, keys between fences, before all and after all.
            let mut targets: Vec<Vec<u8>> = fences
                .iter()
                .flat_map(|(min, max)| [min.clone(), max.clone()])
                .collect();
            targets.extend((0..=blocks + 1).map(|i| {
                let mut k = key(i, width);
                k.push(1);
                k
            }));
            targets.push(Vec::new());
            targets.push(vec![0xFF; 16]);
            for t in &targets {
                assert_eq!(r.seek_block(t).unwrap(), expected_seek(&fences, t), "{t:?}");
                if let Some(b) = expected_seek(&fences, t) {
                    assert_eq!(
                        r.block_min_key_gt(b, t),
                        fences[b].0.as_slice() > t.as_slice()
                    );
                    assert_eq!(
                        r.block_min_key_ge(b, t),
                        fences[b].0.as_slice() >= t.as_slice()
                    );
                }
            }
            for (min, max) in &fences {
                assert!(r.may_contain_key(min) && r.may_contain_key(max));
            }
        }
        drop((reader, reopened));
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }
}

#[test]
fn dropping_a_paged_writer_removes_its_index_spool_and_releases_memory() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = schema();
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(vec![], true),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    for (min, max) in fences(40, 0, 4 * 1024) {
        let (batch, keys) = keyed_block(&schema, &[min, max]);
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
    }
    assert!(writer.paged.is_some());
    assert_eq!(index_spool_files(&spill), 1);
    drop(writer);
    assert_eq!(index_spool_files(&spill), 0);
    assert_eq!(spill.active_file_count(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn unmanaged_writer_pages_beside_its_file_and_reopens_standalone() {
    let dir = std::env::temp_dir().join(format!("fdb_paged_unmanaged_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("standalone.run");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    let schema = schema();
    let mut writer = RunFileWriter::create_file(
        path.clone(),
        file,
        Arc::clone(&schema),
        RunWriteOptions::sorted(vec![], true),
    )
    .unwrap();
    // The unmanaged budget is 1 MiB of full entries: 300 blocks of 4 KiB fences exceed it.
    let fences = fences(300, 0, 2 * 1024);
    for (min, max) in &fences {
        let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
        writer.append_block(&batch, Some(&keys), None).unwrap();
    }
    assert!(writer.paged.is_some());
    let reader = writer.finish(None).unwrap();
    let names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names,
        ["standalone.run"],
        "no side files may outlive the seal"
    );
    drop(reader);
    let reopened = RunFileReader::open_path(path.clone()).unwrap();
    assert!(reopened.has_paged_index());
    for b in [0, 1, 150, 299] {
        assert_eq!(reopened.seek_block(&fences[b].1).unwrap(), Some(b));
    }
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn paged_index_reopen_rejects_damaged_lengths_order_and_truncation() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = schema();
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(vec![], true),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    let fences = fences(30, 0, 4 * 1024);
    for (min, max) in &fences {
        let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
        writer
            .append_block(&batch, Some(&keys), Some(&stats))
            .unwrap();
    }
    let reader = writer.finish(Some(&stats)).unwrap();
    assert!(reader.has_paged_index());
    let orig = std::fs::read(reader.path()).unwrap();
    let index_offset = u64::from_le_bytes(orig[24..32].try_into().unwrap()) as usize;
    let footer_start = orig.len() - RUN_FOOTER_LEN;
    let crc_at = footer_start - 4;
    let reseal = |bytes: &mut Vec<u8>| {
        let crc = crc32c(&bytes[index_offset..crc_at]);
        bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
    };
    let reopen = |bytes: &[u8]| {
        let (handle, file) = spill.create_spill_file(1, &stats).unwrap();
        drop(file);
        std::fs::write(handle.path(), bytes).unwrap();
        let result =
            RunFileReader::open_managed(handle.path().to_path_buf(), &memory, spill.fd_pool());
        (handle, result.map(|_| ()))
    };
    let first_entry = index_offset + 4;
    let second_entry = first_entry + run_index::serialized_entry_len(4 * 1024, 4 * 1024);
    let mut cases: Vec<(Vec<u8>, &str)> = Vec::new();
    let mut flipped = orig.clone();
    flipped[second_entry + 40] ^= 1;
    cases.push((flipped, "sparse block index CRC32C mismatch"));
    let mut long_len = orig.clone();
    long_len[first_entry + 16..first_entry + 20].copy_from_slice(&u32::MAX.to_le_bytes());
    reseal(&mut long_len);
    cases.push((long_len, "exceeds section bounds"));
    let mut disordered = orig.clone();
    // Lower the second block's minimum below the first block's maximum.
    disordered[second_entry + run_index::ENTRY_PREFIX_LEN] = b'/';
    reseal(&mut disordered);
    cases.push((disordered, "out of order"));
    let mut truncated = orig.clone();
    truncated.truncate(index_offset + 100);
    cases.push((truncated, ""));
    for (bytes, message) in cases {
        let (_handle, result) = reopen(&bytes);
        match result {
            Err(Error::SpillCorrupt { reason, .. }) => {
                assert!(reason.contains(message), "{message}: {reason}")
            }
            other => panic!("expected corruption ({message}), got {other:?}"),
        }
        assert_eq!(memory.used_bytes(), reader.reserved_metadata_bytes());
    }
    drop(reader);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn unsorted_location_index_pages_past_its_budget() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = schema();
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::unsorted(true),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    let blocks = 3 * resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 10;
    for _ in 0..blocks {
        let (batch, _) = keyed_block(&schema, &[Vec::new()]);
        writer.append_block(&batch, None, Some(&stats)).unwrap();
    }
    assert!(writer.paged.as_ref().unwrap().locs.on_disk());
    assert!(writer.index_charge <= Locations::PAGE_CHARGE);
    assert!(writer.paged.is_some());
    let reader = writer.finish(Some(&stats)).unwrap();
    assert!(reader.has_paged_index());
    assert_eq!(reader.resident_anchor_count(), 0);
    assert_eq!(reader.row_count(), blocks as u64);
    for b in [0, blocks / 2, blocks - 1] {
        assert_eq!(reader.read_block(b).unwrap().0.num_rows(), 1);
    }
    let reopened =
        RunFileReader::open_managed(reader.path().to_path_buf(), &memory, spill.fd_pool()).unwrap();
    assert!(reopened.has_paged_index());
    assert_eq!(reopened.block_count(), blocks);
    for b in (0..blocks).rev() {
        assert_eq!(
            reader.block_location(b).unwrap(),
            reopened.block_location(b).unwrap()
        );
    }
    assert_eq!(reader.block_location(blocks).unwrap(), None);
    drop((reader, reopened));
    assert_eq!(memory.used_bytes(), 0);
}

/// Budget-sized run with `blocks` one-row blocks, enough to page its location directory.
fn location_run(
    spill: &Arc<SpillManager>,
    memory: &Arc<MemoryManager>,
    blocks: usize,
) -> Result<Arc<RunFileReader>> {
    let stats = AtomicExecutionStats::default();
    let schema = schema();
    let mut writer = RunFileWriter::create_budgeted_spill(
        spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(vec![], true),
        &stats,
        memory.reserve("test_index", None),
    )?;
    for (min, max) in fences(blocks, blocks, 8) {
        let (batch, keys) = keyed_block(&schema, &[min, max]);
        writer.append_block(&batch, Some(&keys), Some(&stats))?;
    }
    writer.finish(Some(&stats))
}

/// Handles this process really has open on files below `dir`, from two scans that agree. A
/// single scan is not a snapshot and could count a handle closed before the next one opened.
#[cfg(target_os = "linux")]
fn open_run_handles(dir: &Path) -> Option<usize> {
    let scan = || -> Vec<(std::ffi::OsString, PathBuf)> {
        let mut open: Vec<_> = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .flatten()
            .filter_map(|fd| Some((fd.file_name(), std::fs::read_link(fd.path()).ok()?)))
            .filter(|(_, path)| path.starts_with(dir) && !path.to_string_lossy().contains(".lock"))
            .collect();
        open.sort();
        open
    };
    let first = scan();
    (first == scan()).then_some(first.len())
}

/// Threads create, page, seal, reopen and read runs through a pool far smaller than the
/// files they touch. Every handle needs a permit, so the kernel never sees more than the
/// pool allows, and no thread can wait for a second handle while it holds one.
#[cfg(target_os = "linux")]
#[test]
fn creating_sealing_and_reopening_stay_within_the_handle_pool() {
    const THREADS: usize = 4;
    for capacity in [1, 2] {
        let pool = Arc::new(RunFdPool::new(capacity));
        let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
        let blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
        let (done, finished) = std::sync::mpsc::channel();
        for _ in 0..THREADS {
            let spill = Arc::clone(&spill);
            let done = done.clone();
            std::thread::spawn(move || {
                let memory = Arc::new(MemoryManager::new(MIB, 0.75));
                let reader = location_run(&spill, &memory, blocks).unwrap();
                let path = reader.path().to_path_buf();
                let again = RunFileReader::open_managed(path, &memory, spill.fd_pool()).unwrap();
                for block in [0, blocks / 2, blocks - 1] {
                    let (a, _) = reader.read_block(block).unwrap();
                    let (b, _) = again.read_block(block).unwrap();
                    assert_eq!(a.batch, b.batch);
                }
                drop((reader, again));
                assert_eq!(memory.used_bytes(), 0);
                done.send(()).unwrap();
            });
        }
        drop(done);
        let started = std::time::Instant::now();
        let (mut peak, mut samples, mut completed) = (0, 0, 0);
        while completed < THREADS {
            if let Some(open) = open_run_handles(spill.dir()) {
                peak = peak.max(open);
                samples += 1;
            }
            match finished.try_recv() {
                Ok(()) => completed += 1,
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
                Err(error) => panic!("a worker failed: {error}"),
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(90),
                "stuck with {completed} of {THREADS} threads done"
            );
        }
        eprintln!("capacity={capacity} peak={peak} samples={samples}");
        assert!(peak <= capacity, "{peak} handles for a pool of {capacity}");
        assert!(samples > 0);
        assert_eq!(open_run_handles(spill.dir()), Some(0));
        assert_eq!(*pool.budget.live.lock().unwrap(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }
}

/// Damage one field of one entry at a time and recompute the index CRC, so only the
/// structural checks can catch it. Reopening streams locations to a temporary file.
#[test]
fn disk_location_reopen_rejects_resealed_entries_and_removes_its_file() {
    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
    let reader = location_run(&spill, &memory, blocks).unwrap();
    let retained = memory.used_bytes();
    let reopen =
        |path: &Path| RunFileReader::open_managed(path.to_path_buf(), &memory, spill.fd_pool());
    let reopened = reopen(reader.path()).unwrap();
    let RunIndex::Paged { locs, .. } = &reopened.index else {
        panic!("the reopened index must page")
    };
    let side_file = locs.path().unwrap().to_path_buf();
    assert!(side_file.exists());
    drop(reopened);
    assert!(!side_file.exists());

    let orig = std::fs::read(reader.path()).unwrap();
    let index_offset = u64::from_le_bytes(orig[24..32].try_into().unwrap()) as usize;
    let crc_at = orig.len() - RUN_FOOTER_LEN - 4;
    let entry = |block: usize| index_offset + 4 + block * run_index::serialized_entry_len(8, 8);
    let stats = AtomicExecutionStats::default();
    for block in [0, blocks / 2, blocks - 1] {
        // file_offset, block_len, row_count, then the key lengths' low bytes.
        for (field, at) in [("offset", 0), ("length", 8), ("rows", 12), ("min key", 16)] {
            let mut bytes = orig.clone();
            let at = entry(block) + at;
            bytes[at] = bytes[at].wrapping_add(1);
            let crc = crc32c(&bytes[index_offset..crc_at]);
            bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_le_bytes());
            let (handle, file) = spill.create_spill_file(1, &stats).unwrap();
            drop(file);
            std::fs::write(handle.path(), bytes).unwrap();
            match reopen(handle.path()) {
                Err(Error::SpillCorrupt { .. }) => {}
                other => panic!("{field} of block {block}: {:?}", other.map(|_| ())),
            }
            assert_eq!(memory.used_bytes(), retained, "{field} of block {block}");
        }
    }
    drop(reader);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}

/// Fail sampled writes across the run, its temporary index and its location file. No
/// charge, managed file or descriptor survives, and the pool still serves a later run.
#[test]
fn failed_index_and_location_writes_leave_nothing_behind() {
    let pool = Arc::new(RunFdPool::new(2));
    let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(Arc::clone(&pool)));
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
    let (reader, writes) = count_run_writes(|| location_run(&spill, &memory, blocks).unwrap());
    drop(reader);
    // A block, its index entry and its location are separate writes once paged.
    assert!(writes > 2 * blocks, "{writes} writes for {blocks} blocks");
    for step in 0..24 {
        let nth = step * (writes - 1) / 23;
        let result = fail_run_write_after(nth, || location_run(&spill, &memory, blocks));
        let error = result.map(|_| ()).unwrap_err().to_string();
        assert!(
            error.contains("injected run write failure"),
            "{nth}: {error}"
        );
        assert_eq!(memory.used_bytes(), 0, "write {nth}");
        assert_eq!(spill.active_file_count(), 0, "write {nth}");
        assert_eq!(index_spool_files(&spill), 0, "write {nth}");
        assert_eq!(pool.open_count(), 0, "write {nth}");
    }
    assert!(location_run(&spill, &memory, blocks).is_ok());
}

/// Moving an index to disk only saves memory. While other workers hold the memory it takes to
/// move, the writer keeps the index it already paid for and tries again at the next block.
#[test]
fn refused_index_paging_is_postponed_without_losing_entries() {
    use crate::exec::spill::memory::refuse_nth_labelled;

    const REFUSALS: usize = 5;
    let location_blocks = resident_index_budget(Some(MIB)) / size_of::<PagedLoc>() + 40;
    for (label, sorted, blocks, width) in [
        // Full entries move to disk and leave their locations in memory.
        ("spill_index_paging", true, 200, 2 * 1024),
        // The locations of a paged index move as well.
        ("spill_location_page", true, location_blocks, 64),
        // Unsorted runs only hold locations.
        ("spill_location_page", false, 2 * location_blocks, 0),
    ] {
        let spill = Arc::new(SpillManager::ephemeral());
        let memory = Arc::new(MemoryManager::new(MIB, 0.75));
        let stats = AtomicExecutionStats::default();
        let schema = schema();
        let options = if sorted {
            RunWriteOptions::sorted(vec![], true)
        } else {
            RunWriteOptions::unsorted(true)
        };
        let mut writer = RunFileWriter::create_budgeted_spill(
            &spill,
            1,
            Arc::clone(&schema),
            options,
            &stats,
            memory.reserve("test_index", None),
        )
        .unwrap();
        let fences = fences(blocks, 0, width.max(8));
        let mut refused = Vec::new();
        for (block, (min, max)) in fences.iter().enumerate() {
            let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
            let mut append = || writer.append_block(&batch, sorted.then_some(&keys), Some(&stats));
            if refused.len() == REFUSALS {
                append().unwrap();
                continue;
            }
            let (appended, fired) = refuse_nth_labelled(label, 0, append);
            appended.unwrap_or_else(|error| panic!("{label}, block {block}: {error}"));
            if fired {
                refused.push(block);
            }
        }
        // Every block retried, and the first one without a refusal succeeded.
        assert_eq!(refused.len(), REFUSALS, "{label}");
        assert_eq!(refused[REFUSALS - 1] - refused[0], REFUSALS - 1, "{label}");
        let paged = writer
            .paged
            .as_ref()
            .expect("the index is paged in the end");
        assert_eq!(paged.locs.on_disk(), label == "spill_location_page");
        assert_eq!(paged.locs.len(), blocks);

        let reader = writer.finish(Some(&stats)).unwrap();
        let reopened =
            RunFileReader::open_managed(reader.path().to_path_buf(), &memory, spill.fd_pool())
                .unwrap();
        for r in [&reader, &reopened] {
            assert_eq!(r.block_count(), blocks);
            for (block, (min, max)) in fences.iter().enumerate() {
                let (batch, keys) = r.read_block(block).unwrap();
                assert_eq!(batch.num_rows(), 2);
                if sorted {
                    let entry = r.block_index_entry(block).unwrap().unwrap();
                    assert_eq!((&entry.min_key, &entry.max_key), (min, max));
                    assert_eq!(keys.unwrap().key_at(1), max.as_slice());
                    assert_eq!(r.seek_block(max).unwrap(), expected_seek(&fences, max));
                }
            }
        }
        drop((reader, reopened));
        assert_eq!(memory.used_bytes(), 0, "{label}");
        assert_eq!(spill.active_file_count(), 0, "{label}");
    }
}

/// An index that stays resident past its budget until the run is sealed is still complete.
#[test]
fn a_run_sealed_while_paging_is_refused_keeps_its_whole_index() {
    use crate::exec::spill::memory::refuse_nth_labelled;

    let spill = Arc::new(SpillManager::ephemeral());
    let memory = Arc::new(MemoryManager::new(MIB, 0.75));
    let stats = AtomicExecutionStats::default();
    let schema = schema();
    let mut writer = RunFileWriter::create_budgeted_spill(
        &spill,
        1,
        Arc::clone(&schema),
        RunWriteOptions::sorted(vec![], true),
        &stats,
        memory.reserve("test_index", None),
    )
    .unwrap();
    let fences = fences(60, 0, 1024);
    for (min, max) in &fences {
        let (batch, keys) = keyed_block(&schema, &[min.clone(), max.clone()]);
        let (appended, _) = refuse_nth_labelled("spill_index_paging", 0, || {
            writer.append_block(&batch, Some(&keys), Some(&stats))
        });
        appended.unwrap();
    }
    assert!(writer.paged.is_none());
    assert_eq!(writer.index.len(), fences.len());
    let reader = writer.finish(Some(&stats)).unwrap();
    for (block, (min, max)) in fences.iter().enumerate() {
        let entry = reader.block_index_entry(block).unwrap().unwrap();
        assert_eq!((&entry.min_key, &entry.max_key), (min, max));
        assert_eq!(reader.seek_block(max).unwrap(), expected_seek(&fences, max));
    }
    drop(reader);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.active_file_count(), 0);
}
