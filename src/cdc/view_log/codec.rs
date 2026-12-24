use super::*;
use crate::cdc::codec::decoded_columnar_block_bound;
use crate::exec::block::{decode_exec_batch, encode_exec_batch, keyed_exec_batch_len};

const MAX_BLOCK: usize = 256 * 1024 * 1024;
/// Identity, commit timestamp, transaction, wall time, total length and a checksum of those.
const HEADER: usize = 60;
/// Block count, total length and a checksum of everything before it.
const TRAILER: usize = 16;
const MIN_COMMIT: u64 = (HEADER + 4 + 24 + TRAILER) as u64;

pub(super) struct CommitHeader {
    pub ts: u64,
    pub wall_time_ms: u64,
    pub total: u64,
}
const WRITE_BUFFER: usize = 256 * 1024;
const READ_BUFFER: usize = 64 * 1024;

impl Binding {
    /// Small budgets must not be spent on buffers.
    fn buffer(&self, most: usize) -> usize {
        (self.memory.limit_bytes() / 64).clamp(4096, most)
    }
}

fn weighted(batch: &ExecBatch) -> bool {
    batch.num_rows() > 0
        && batch
            .weights_slice()
            .is_some_and(|w| w.len() == batch.num_rows() && !w.contains(&0))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

/// Appends to one segment past its committed extent. Descriptors are released between
/// writes, because scanning the next batch can itself need the last permit of the pool.
pub(super) struct Sink<'a> {
    binding: &'a Binding,
    path: PathBuf,
    /// File offset of `buf[0]`.
    at: u64,
    buf: Vec<u8>,
    size: usize,
    charge: MemoryReservation,
}

impl<'a> Sink<'a> {
    pub fn new(binding: &'a Binding, path: PathBuf, at: u64) -> Result<Self> {
        let size = binding.buffer(WRITE_BUFFER);
        Ok(Self {
            charge: binding.charge(size)?,
            buf: Vec::with_capacity(size),
            size,
            binding,
            path,
            at,
        })
    }

    fn end(&self) -> u64 {
        self.at + self.buf.len() as u64
    }

    fn write_at(&self, at: u64, bytes: &[u8]) -> Result<()> {
        reached(&self.path, Step::Write)?;
        // Also what overwrites the rest of a failed attempt.
        let _growth = self.binding.pool.grow_view_file(bytes.len() as u64)?;
        self.binding.pool.with_permit(|| {
            let mut f = crate::private_fs::open_or_create(&self.path)?;
            f.seek(SeekFrom::Start(at))?;
            f.write_all(bytes)?;
            Ok(())
        })
    }

    fn flush(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            self.write_at(self.at, &self.buf)?;
            self.at = self.end();
            self.buf.clear();
            if self.buf.capacity() > self.size {
                self.buf.shrink_to(self.size);
                self.charge.resize(self.size)?;
            }
        }
        Ok(())
    }

    /// Make room for `n` more bytes in the buffer.
    fn reserve(&mut self, n: usize) -> Result<()> {
        if self.buf.len() + n > self.size {
            self.flush()?;
        }
        if n > self.size {
            self.charge.resize(n)?;
            self.buf.reserve_exact(n);
        }
        Ok(())
    }

    /// Forget everything from `at` on. Flushed bytes are overwritten or cut off later.
    pub fn rewind(&mut self, at: u64) {
        if at >= self.at {
            self.buf.truncate((at - self.at) as usize);
        } else {
            self.buf.clear();
            self.at = at;
        }
    }

    /// Flush and sync the file with nothing after the last commit.
    pub fn finish(mut self) -> Result<()> {
        self.flush()?;
        reached(&self.path, Step::SegmentSync)?;
        self.binding.pool.with_permit(|| {
            let f = OpenOptions::new().write(true).open(&self.path)?;
            f.set_len(self.at)?;
            f.sync_all()?;
            Ok(())
        })
    }

    /// Append one commit and return its length, zero if the delta is logically empty. `None`
    /// if it needs more than `cap` bytes. The caller rewinds in that case and after an error.
    pub fn commit(
        &mut self,
        item: &Output,
        wall_time_ms: u64,
        cap: u64,
        stop: &AtomicBool,
    ) -> Result<Option<u64>> {
        let start = self.end();
        let mut header = [0; HEADER];
        header[..24].copy_from_slice(&self.binding.identity(b"FVCM"));
        header[24..32].copy_from_slice(&item.ts.to_le_bytes());
        header[32..40].copy_from_slice(&item.txn.0.to_le_bytes());
        header[40..48].copy_from_slice(&wall_time_ms.to_le_bytes());
        let mut crc = 0;
        let mut blocks = 0u32;
        let mut scan = item.delta.scan_all(stop)?;
        while let Some(batch) = scan.next_payload_batch()? {
            if !weighted(&batch) || batch.batch.schema_ref() != &self.binding.schema {
                return Err(corrupt(
                    &self.path,
                    start,
                    "invalid view output schema or weights",
                ));
            }
            let n = keyed_exec_batch_len(&batch, None)?;
            let len = u32::try_from(n)
                .ok()
                .filter(|_| n <= MAX_BLOCK)
                .ok_or_else(|| Error::Unsupported("view CDC block too large".into()))?;
            let used = (self.end() - start).max(HEADER as u64);
            if used.saturating_add((n + 4 + TRAILER) as u64) > cap {
                return Ok(None);
            }
            if blocks == 0 {
                // The length is only known at the end. Until then the header is all zero.
                self.reserve(HEADER)?;
                self.buf.resize(self.buf.len() + HEADER, 0);
            }
            self.reserve(n + 4)?;
            let from = self.buf.len();
            self.buf.extend(len.to_le_bytes());
            encode_exec_batch(&batch, &mut self.buf)?;
            if self.buf.len() - from != n + 4 {
                return Err(corrupt(&self.path, start, "view CDC block length mismatch"));
            }
            crc = crc32c_update(crc, &self.buf[from..]);
            blocks = blocks
                .checked_add(1)
                .ok_or_else(|| corrupt(&self.path, start, "block count overflow"))?;
        }
        if blocks == 0 {
            return Ok(Some(0));
        }
        let total = self.end() - start + TRAILER as u64;
        header[48..56].copy_from_slice(&total.to_le_bytes());
        let sum = crc32c(&header[..56]);
        header[56..].copy_from_slice(&sum.to_le_bytes());
        self.reserve(TRAILER)?;
        let from = self.buf.len();
        self.buf.extend(blocks.to_le_bytes());
        self.buf.extend(total.to_le_bytes());
        crc = crc32c_update(crc, &self.buf[from..]);
        crc = crc32c_update(crc, &header);
        self.buf.extend(crc.to_le_bytes());
        if start >= self.at {
            let at = (start - self.at) as usize;
            self.buf[at..at + HEADER].copy_from_slice(&header);
        } else {
            self.write_at(start, &header)?;
        }
        Ok(Some(total))
    }
}

/// A read window over one segment, never past its committed extent. Committed bytes do not
/// change, so the window stays valid while the segment grows.
pub(super) struct Window<'a> {
    pub binding: &'a Binding,
    pub path: &'a Path,
    /// Committed bytes of the segment.
    pub len: u64,
    pub buf: &'a mut Buffer,
}

#[derive(Default)]
pub(super) struct Buffer {
    at: u64,
    bytes: Vec<u8>,
    charge: Option<MemoryReservation>,
}

impl Buffer {
    pub fn clear(&mut self) {
        self.bytes.clear();
    }
}

impl Window<'_> {
    fn get(&mut self, at: u64, n: usize) -> Result<&[u8]> {
        if at.checked_add(n as u64).is_none_or(|end| end > self.len) {
            return Err(corrupt(self.path, at, "view commit exceeds its segment"));
        }
        let held = self.buf.at..self.buf.at + self.buf.bytes.len() as u64;
        if at < held.start || at + n as u64 > held.end {
            let size = self.binding.buffer(READ_BUFFER);
            let want = n.max((self.len - at).min(size as u64) as usize);
            self.buf.bytes.clear();
            let charge = match &mut self.buf.charge {
                Some(charge) => charge,
                none => none.insert(self.binding.charge(0)?),
            };
            let keep = want.max(size);
            if self.buf.bytes.capacity() > keep {
                self.buf.bytes.shrink_to(keep);
            }
            charge.resize(keep)?;
            self.buf.bytes.reserve_exact(keep);
            reached(self.path, Step::Read)?;
            let read = self.binding.pool.with_permit(|| {
                let mut f = File::open(self.path)?;
                f.seek(SeekFrom::Start(at))?;
                self.buf.bytes.resize(want, 0);
                f.read_exact(&mut self.buf.bytes)?;
                Ok(())
            });
            if let Err(e) = read {
                self.buf.bytes.clear();
                return Err(match e {
                    Error::Io(ref io)
                        if matches!(
                            io.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
                        ) =>
                    {
                        corrupt(self.path, at, e)
                    }
                    e => e,
                });
            }
            self.buf.at = at;
        }
        let from = (at - self.buf.at) as usize;
        Ok(&self.buf.bytes[from..from + n])
    }

    /// Commit timestamp, wall clock timestamp, and total length of the commit at `at`.
    pub fn header(&mut self, at: u64) -> Result<CommitHeader> {
        let identity = self.binding.identity(b"FVCM");
        let h = self.get(at, HEADER)?;
        let valid = h[..24] == identity && crc32c(&h[..56]).to_le_bytes() == h[56..];
        let (ts, txn, wall_time_ms, total) =
            (u64_at(h, 24), u64_at(h, 32), u64_at(h, 40), u64_at(h, 48));
        if !valid || txn == TxnId::NONE.0 {
            return Err(corrupt(self.path, at, "view commit identity mismatch"));
        }
        if total < MIN_COMMIT || total > self.len - at {
            return Err(corrupt(self.path, at, "invalid view commit length"));
        }
        Ok(CommitHeader {
            ts,
            wall_time_ms,
            total,
        })
    }

    /// Verify one commit and hand each of its batches to `visit`, if there is one. The caller
    /// must not use any of them before this returns, since the checksum comes last.
    pub fn commit(
        &mut self,
        at: u64,
        mut visit: Option<&mut dyn FnMut(ExecBatch) -> Result<()>>,
    ) -> Result<TxnId> {
        let total = self.header(at)?.total;
        let path = self.path;
        let header: [u8; HEADER] = self.get(at, HEADER)?.try_into().unwrap();
        let end = at + total - TRAILER as u64;
        let mut crc = 0;
        let mut blocks = 0u32;
        let mut pos = at + HEADER as u64;
        while pos < end {
            if end - pos < 4 {
                return Err(corrupt(path, pos, "invalid view block extent"));
            }
            let len: [u8; 4] = self.get(pos, 4)?.try_into().unwrap();
            let n = u32::from_le_bytes(len) as usize;
            if !(24..=MAX_BLOCK).contains(&n) || n as u64 > end - pos - 4 {
                return Err(corrupt(path, pos, "invalid view block extent"));
            }
            let binding = self.binding;
            let bytes = self.get(pos + 4, n)?;
            crc = crc32c_update(crc32c_update(crc, &len), bytes);
            let (total, bound) =
                decoded_columnar_block_bound(bytes).map_err(|e| corrupt(path, pos, e))?;
            if total != n
                || u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize
                    != binding.schema.fields().len()
                // Every row has a weight, which bounds what the row count can claim.
                || u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize > n / 8
            {
                return Err(corrupt(path, pos, "invalid weighted block dimensions"));
            }
            if let Some(visit) = &mut visit {
                let _decoded = binding.charge(bound)?;
                let mut input = bytes;
                let batch = decode_exec_batch(&mut input, Some(&binding.schema))
                    .map_err(|e| corrupt(path, pos, e))?;
                if !input.is_empty() || !weighted(&batch) {
                    return Err(corrupt(path, pos, "missing or zero weights"));
                }
                visit(batch)?;
            }
            pos += 4 + n as u64;
            blocks += 1;
        }
        let trailer = self.get(end, TRAILER)?;
        crc = crc32c_update(crc32c_update(crc, &trailer[..12]), &header);
        if blocks == 0
            || trailer[..4] != blocks.to_le_bytes()
            || trailer[4..12] != total.to_le_bytes()
            || trailer[12..] != crc.to_le_bytes()
        {
            return Err(corrupt(
                path,
                end,
                "view commit checksum or trailer mismatch",
            ));
        }
        Ok(TxnId(u64_at(&header, 32)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::spill::SpillManager;
    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};

    struct Dir(PathBuf);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn setup(name: &str, memory: usize) -> (Dir, Binding, SpineFactory) {
        let dir = std::env::temp_dir().join(format!("fdb_vclog_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let memory = Arc::new(MemoryManager::new(memory, 0.75));
        // A single descriptor, so that every file has to give way to the next.
        let pool = Arc::new(RunFdPool::new(1));
        let spill = Arc::new(SpillManager::ephemeral_with_fd_pool(pool.clone()));
        let binding = Binding {
            dir: dir.clone(),
            id: ViewId(3),
            epoch: 7,
            fingerprint: 99,
            schema: Arc::new(Schema::new(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("s", DataType::Utf8View, true),
            ])),
            memory: memory.clone(),
            pool,
            leased: Arc::default(),
        };
        let factory = SpineFactory::ephemeral(memory, spill, 64 * 1024, 100, None);
        (Dir(dir), binding, factory)
    }

    fn rows(schema: &arrow_schema::SchemaRef, ids: std::ops::Range<i64>) -> RecordBatch {
        let s: StringViewArray = ids
            .clone()
            .map(|i| (i % 3 != 0).then(|| format!("a string that is not inlined {i}")))
            .collect();
        let x: Int64Array = ids.map(|i| (i % 5 != 0).then_some(i)).collect();
        RecordBatch::try_new(schema.clone(), vec![Arc::new(x), Arc::new(s)]).unwrap()
    }

    fn output(factory: &SpineFactory, schema: &arrow_schema::SchemaRef, ts: u64, n: i64) -> Output {
        let mut delta = factory.create_temp_consolidator(schema.clone());
        for from in (0..n).step_by(100) {
            let ids = from..n.min(from + 100);
            let weights = ids.clone().map(|i| if i % 2 == 0 { -1 } else { i + 1 });
            let weights: Int64Array = weights.collect::<Vec<_>>().into();
            delta
                .push_batch(&ExecBatch::with_weights(rows(schema, ids), weights).unwrap())
                .unwrap();
        }
        Output {
            ts,
            txn: TxnId(ts + 1000),
            delta: delta.finish().unwrap(),
        }
    }

    fn read(binding: &Binding, path: &Path, at: u64, len: u64) -> Result<(TxnId, usize, i64)> {
        let mut buf = Buffer::default();
        let mut window = Window {
            binding,
            path,
            len,
            buf: &mut buf,
        };
        let (mut count, mut weight) = (0, 0);
        let txn = window.commit(
            at,
            Some(&mut |b: ExecBatch| {
                count += b.num_rows();
                weight += b.weights_slice().unwrap().iter().sum::<i64>();
                Ok(())
            }),
        )?;
        Ok((txn, count, weight))
    }

    fn is_corrupt(result: Result<(TxnId, usize, i64)>) -> bool {
        matches!(result, Err(Error::CdcCorrupt { .. }))
    }

    /// A commit of arbitrary blocks whose checksums are all correct.
    fn craft(binding: &Binding, ts: u64, txn: u64, blocks: &[Vec<u8>]) -> Vec<u8> {
        let body: Vec<u8> = blocks
            .iter()
            .flat_map(|b| [&(b.len() as u32).to_le_bytes()[..], b].concat())
            .collect();
        let total = (HEADER + body.len() + TRAILER) as u64;
        let mut out = binding.identity(b"FVCM").to_vec();
        out.extend(ts.to_le_bytes());
        out.extend(txn.to_le_bytes());
        out.extend(1_700_000_000_000u64.to_le_bytes());
        out.extend(total.to_le_bytes());
        out.extend(crc32c(&out).to_le_bytes());
        let header = out.clone();
        let mut tail = body;
        tail.extend((blocks.len() as u32).to_le_bytes());
        tail.extend(total.to_le_bytes());
        let crc = crc32c_update(crc32c(&tail), &header);
        out.extend(tail);
        out.extend(crc.to_le_bytes());
        out
    }

    /// Several blocks, spilled input, less memory than the delta and a single descriptor.
    #[test]
    fn a_spilled_delta_round_trips_in_blocks() {
        let (dir, binding, factory) = setup("round_trip", 2 << 20);
        let path = dir.0.join("seg_5.vclog");
        let stop = AtomicBool::new(false);
        let big = output(&factory, &binding.schema, 5, 60_000);
        assert!(big.delta.total_bytes_estimate() > 2 << 20);
        let small = output(&factory, &binding.schema, 6, 10);
        let none = Output {
            ts: 7,
            txn: TxnId(1),
            delta: factory.empty_snapshot(binding.schema.clone()),
        };
        let mut sink = Sink::new(&binding, path.clone(), 0).unwrap();
        let a = sink.commit(&big, 1_000, u64::MAX, &stop).unwrap().unwrap();
        assert_eq!(sink.commit(&none, 1_000, u64::MAX, &stop).unwrap(), Some(0));
        // Too large by a byte, then exactly large enough.
        let b = sink
            .commit(&small, 2_000, u64::MAX, &stop)
            .unwrap()
            .unwrap();
        sink.rewind(a);
        assert_eq!(sink.commit(&small, 2_000, b - 1, &stop).unwrap(), None);
        sink.rewind(a);
        assert_eq!(sink.commit(&small, 2_000, b, &stop).unwrap(), Some(b));
        sink.finish().unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), a + b);
        let weight = |n: i64| {
            (0..n)
                .map(|i| if i % 2 == 0 { -1 } else { i + 1 })
                .sum::<i64>()
        };
        assert_eq!(
            read(&binding, &path, 0, a + b).unwrap(),
            // Every 15th row is all NULL, and those are one row to SQL and to a Z-set.
            (TxnId(1005), 56_001, weight(60_000))
        );
        assert_eq!(
            read(&binding, &path, a, a + b).unwrap(),
            (TxnId(1006), 10, weight(10))
        );
        // A commit that is abandoned after it reached the file leaves no trace.
        let mut sink = Sink::new(&binding, path.clone(), a).unwrap();
        assert_eq!(sink.commit(&big, 2_000, 1 << 20, &stop).unwrap(), None);
        sink.rewind(a);
        sink.commit(&small, 2_000, u64::MAX, &stop)
            .unwrap()
            .unwrap();
        sink.finish().unwrap();
        assert_eq!(fs::metadata(&path).unwrap().len(), a + b);
        assert_eq!(read(&binding, &path, a, a + b).unwrap().1, 10);
        drop((big, small, none));
        assert!(binding.memory.used_bytes() < 64 * 1024);
    }

    #[test]
    fn any_damaged_byte_or_missing_tail_is_corruption() {
        let (dir, binding, factory) = setup("damage", 64 << 20);
        let path = dir.0.join("seg_5.vclog");
        let stop = AtomicBool::new(false);
        let mut sink = Sink::new(&binding, path.clone(), 0).unwrap();
        let len = sink
            .commit(
                &output(&factory, &binding.schema, 5, 9),
                5_000,
                u64::MAX,
                &stop,
            )
            .unwrap()
            .unwrap();
        sink.finish().unwrap();
        let good = fs::read(&path).unwrap();
        read(&binding, &path, 0, len).unwrap();
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x10;
            fs::write(&path, &bad).unwrap();
            assert!(is_corrupt(read(&binding, &path, 0, len)), "byte {i}");
        }
        for n in 0..good.len() {
            fs::write(&path, &good[..n]).unwrap();
            assert!(is_corrupt(read(&binding, &path, 0, len)), "file of {n}");
            assert!(is_corrupt(read(&binding, &path, 0, n as u64)), "extent {n}");
        }
        fs::remove_file(&path).unwrap();
        assert!(is_corrupt(read(&binding, &path, 0, len)));
    }

    /// Checksums only prove that the bytes are the ones written. What they say is checked too.
    #[test]
    fn well_formed_commits_with_impossible_content_are_rejected() {
        let (dir, binding, _factory) = setup("content", 64 << 20);
        let path = dir.0.join("seg_5.vclog");
        let encode = |batch: RecordBatch, weights: Option<Vec<i64>>| {
            let batch = ExecBatch {
                weights: weights.map(Int64Array::from),
                ..ExecBatch::new(batch)
            };
            let mut out = Vec::new();
            encode_exec_batch(&batch, &mut out).unwrap();
            out
        };
        let three = rows(&binding.schema, 0..3);
        let good = encode(three.clone(), Some(vec![1, -2, 3]));
        let check = |bytes: Vec<u8>| {
            fs::write(&path, &bytes).unwrap();
            read(&binding, &path, 0, bytes.len() as u64)
        };
        let valid = craft(&binding, 5, 9, std::slice::from_ref(&good));
        assert_eq!(check(valid.clone()).unwrap(), (TxnId(9), 3, 2));
        let mut huge = good.clone();
        huge[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        let mut longer = good.clone();
        longer.push(0);
        let cases = [
            ("no weights", vec![encode(three.clone(), None)]),
            (
                "a zero weight",
                vec![encode(three.clone(), Some(vec![1, 0, 3]))],
            ),
            ("no rows", vec![encode(three.slice(0, 0), Some(vec![]))]),
            (
                "other columns",
                vec![encode(three.project(&[0]).unwrap(), Some(vec![1, 1, 1]))],
            ),
            ("an absurd row count", vec![huge]),
            ("bytes after the block", vec![longer]),
            ("a bad second block", vec![good.clone(), vec![0; 40]]),
            ("no block", vec![]),
        ];
        for (what, blocks) in cases {
            assert!(is_corrupt(check(craft(&binding, 5, 9, &blocks))), "{what}");
        }
        assert!(is_corrupt(check(craft(
            &binding,
            5,
            0,
            std::slice::from_ref(&good)
        ))));
        // The same view in another epoch, and another view.
        for (id, epoch) in [(3, 8), (4, 7)] {
            let other = Binding {
                dir: binding.dir.clone(),
                id: ViewId(id),
                epoch,
                fingerprint: binding.fingerprint,
                schema: binding.schema.clone(),
                memory: binding.memory.clone(),
                pool: binding.pool.clone(),
                leased: Arc::default(),
            };
            assert!(is_corrupt(check(craft(
                &other,
                5,
                9,
                std::slice::from_ref(&good)
            ))));
        }
    }

    /// The manifest and the segments it names have to agree, commit by commit.
    #[test]
    fn a_manifest_is_only_accepted_with_exactly_its_commits() {
        let (_dir, binding, factory) = setup("manifest", 64 << 20);
        let stop = AtomicBool::new(false);
        let mut seg = Segment::new(&binding, 5);
        seg.file.keep();
        let mut sink = Sink::new(&binding, seg.file.path.clone(), 0).unwrap();
        for ts in [5, 8] {
            let item = output(&factory, &binding.schema, ts, 4);
            let wall_ms = ts * 1_000;
            let len = sink
                .commit(&item, wall_ms, u64::MAX, &stop)
                .unwrap()
                .unwrap();
            seg.push(ts, wall_ms, len);
        }
        sink.finish().unwrap();
        let good = Manifest {
            initial: 2,
            floor: 3,
            durable: 9,
            segments: vec![seg],
        };
        binding.publish(&good).unwrap();
        let loaded = binding.load(true).unwrap();
        assert_eq!((loaded.initial, loaded.floor, loaded.durable), (2, 3, 9));
        assert_eq!(
            (loaded.segments[0].commits, loaded.segments[0].last),
            (2, 8)
        );
        let bytes = fs::read(binding.current()).unwrap();
        for i in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[i] ^= 1;
            fs::write(binding.current(), &bad).unwrap();
            assert!(
                matches!(binding.load(false), Err(Error::CdcCorrupt { .. })),
                "{i}"
            );
            fs::write(binding.current(), &bytes[..i]).unwrap();
            assert!(
                matches!(binding.load(false), Err(Error::CdcCorrupt { .. })),
                "{i}"
            );
        }
        let change = |f: &dyn Fn(&mut Manifest)| {
            let mut m = good.clone();
            f(&mut m);
            binding.publish(&m).unwrap();
            matches!(binding.load(false), Err(Error::CdcCorrupt { .. }))
        };
        assert!(!change(&|_| {}));
        assert!(change(&|m| m.durable = 7));
        assert!(change(&|m| m.initial = 10));
        assert!(change(&|m| m.floor = 2));
        assert!(change(&|m| m.floor = 11));
        assert!(change(&|m| m.floor = 6));
        assert!(change(&|m| m.segments[0].commits = 1));
        assert!(change(&|m| m.segments[0].last = 9));
        assert!(change(&|m| m.segments[0].bytes -= 1));
        assert!(change(&|m| m.segments[0].bytes += 1));
        assert!(change(&|m| m.segments.push(m.segments[0].clone())));
    }
}
