use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};

use crate::{Error, Kind, Layout, Output, Result, Status, wire::*};

pub(super) fn file(len: usize) -> Result<OwnedFd> {
    // SAFETY: static name and new descriptor, positive bounded size.
    unsafe {
        let fd = libc::memfd_create(
            c"fdb-udf".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        );
        if fd < 0 {
            return Err(Error::UdfUnavailable);
        }
        let fd = OwnedFd::from_raw_fd(fd);
        if libc::ftruncate(fd.as_raw_fd(), len as i64) != 0 {
            return Err(Error::UdfUnavailable);
        }
        Ok(fd)
    }
}

pub(super) fn seal(fd: &OwnedFd, extra: i32) -> Result<()> {
    let seals = libc::F_SEAL_SEAL | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | extra;
    // SAFETY: fd is a live memfd owned by the caller.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
        return Err(Error::Confinement);
    }
    Ok(())
}

pub(super) struct Mapping(NonNull<Ring>);

// SAFETY: exclusive host ownership moves with Mapping. Peer accesses only
// follow the one-writer protocol and NU-12 reads below.
unsafe impl Send for Mapping {}

impl Mapping {
    pub(super) fn new(extra: i32) -> Result<(Self, OwnedFd)> {
        let fd = file(size_of::<Ring>())?;
        let mapping = Self::map(&fd, libc::PROT_READ | libc::PROT_WRITE)?;
        seal(&fd, extra)?;
        Ok((mapping, fd))
    }

    pub(super) fn map(fd: &OwnedFd, prot: i32) -> Result<Self> {
        // SAFETY: the freshly sized ring is zeroed and page-aligned. Only
        // integers, atomics and UnsafeCell byte storage inhabit it.
        unsafe {
            let addr = libc::mmap(
                std::ptr::null_mut(),
                size_of::<Ring>(),
                prot,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            );
            if addr == libc::MAP_FAILED {
                return Err(Error::UdfUnavailable);
            }
            Ok(Self(
                NonNull::new(addr.cast()).ok_or(Error::UdfUnavailable)?,
            ))
        }
    }
}

impl std::ops::Deref for Mapping {
    type Target = Ring;
    fn deref(&self) -> &Ring {
        // SAFETY: sealed extent and alignment last until Drop. All shared
        // fields are interior mutable. No normal reference to payload bytes.
        unsafe { self.0.as_ref() }
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: this is the base and extent returned by mmap, exclusively owned.
        unsafe {
            libc::munmap(self.0.as_ptr().cast(), size_of::<Ring>());
        }
    }
}

/// NU-12: read each requested byte once into private memory, without ever
/// constructing a slice of worker-writable bytes. Leading/trailing bytes
/// use byte loads so disjoint ranges never sample each other's contents.
fn copy(slot: &Slot, at: usize, dst: &mut [u8]) {
    assert!(at <= PAYLOAD && dst.len() <= PAYLOAD - at);
    let base = slot.data.get().cast::<u8>();
    let mut i = 0;
    // SAFETY: Slot is 64-aligned, data starts at 16, and the mapping
    // remains live and size-sealed for the borrow. All loads are atomic,
    // aligned and wholly within the checked range. No values are trusted.
    unsafe {
        while i < dst.len() && !(at + i).is_multiple_of(8) {
            dst[i] = AtomicU8::from_ptr(base.add(at + i)).load(Relaxed);
            i += 1;
        }
        while dst.len() - i >= 8 {
            let word = AtomicU64::from_ptr(base.add(at + i).cast()).load(Relaxed);
            dst[i..i + 8].copy_from_slice(&word.to_le_bytes());
            i += 8;
        }
        while i < dst.len() {
            dst[i] = AtomicU8::from_ptr(base.add(at + i)).load(Relaxed);
            i += 1;
        }
    }
}

/// NU-12: atomic single-load copy directly into uninitialized private `Vec`
/// spare capacity, avoiding a redundant zeroing pass before overwriting.
fn append_from_slot<'a>(slot: &Slot, at: usize, len: usize, dst: &'a mut Vec<u8>) -> &'a mut [u8] {
    assert!(at <= PAYLOAD && len <= PAYLOAD - at);
    let old_len = dst.len();
    dst.reserve(len);
    let base = slot.data.get().cast::<u8>();
    let spare = dst.spare_capacity_mut();
    let out = spare.as_mut_ptr().cast::<u8>();
    let mut i = 0;
    // SAFETY: `dst.reserve(len)` ensures at least `len` writable spare bytes.
    // Slot is 64-aligned, data starts at 16, and the mapping remains live and
    // size-sealed for the borrow. Every byte in `0..len` is initialized once
    // from an aligned atomic load (NU-12) before `set_len(old_len + len)`.
    unsafe {
        while i < len && !(at + i).is_multiple_of(8) {
            out.add(i)
                .write(AtomicU8::from_ptr(base.add(at + i)).load(Relaxed));
            i += 1;
        }
        while len - i >= 8 {
            let word = AtomicU64::from_ptr(base.add(at + i).cast()).load(Relaxed);
            out.add(i).cast::<u64>().write_unaligned(word.to_le());
            i += 8;
        }
        while i < len {
            out.add(i)
                .write(AtomicU8::from_ptr(base.add(at + i)).load(Relaxed));
            i += 1;
        }
        dst.set_len(old_len + len);
    }
    &mut dst[old_len..old_len + len]
}

#[inline]
fn scan_nulls(nulls: &[u8]) -> (bool, bool) {
    if nulls.len() == 1 {
        let v = nulls[0];
        return (v > 1, v == 1);
    }
    let mut has_null = false;
    let (chunks, rem) = nulls.as_chunks::<8>();
    for &chunk in chunks {
        let word = u64::from_ne_bytes(chunk);
        if word != 0 {
            if word & 0xfe_fe_fe_fe_fe_fe_fe_fe != 0 {
                return (true, true);
            }
            has_null = true;
        }
    }
    for &v in rem {
        if v > 1 {
            return (true, true);
        }
        if v == 1 {
            has_null = true;
        }
    }
    (false, has_null)
}

pub(super) fn collect(slot: &Slot, rows: usize, capacity: usize, out: &mut Output) -> Result<()> {
    match Status::checked(slot.header.load(Relaxed) as i64, rows) {
        Status::Success => (),
        Status::Failed(i) => return Err(Error::Failed(out.nulls.len() + i)),
        Status::Invalid => return Err(Error::InvalidOutput),
    }
    let layout = Layout::result(rows, out.kind.shape(capacity)).ok_or(Error::InvalidOutput)?;
    let nulls = append_from_slot(
        slot,
        *layout.offsets().last().unwrap() as usize,
        rows,
        &mut out.nulls,
    );
    let (has_invalid, has_null) = scan_nulls(nulls);
    if has_invalid {
        return Err(Error::InvalidOutput);
    }
    let width = out.kind.width();
    if width == 0 {
        let mut offsets = [0u8; (crate::MAX_ROWS + 1) * 4];
        copy(slot, 0, &mut offsets[..(rows + 1) * 4]);
        let mut prev = 0;
        for (i, word) in offsets.as_chunks::<4>().0.iter().take(rows + 1).enumerate() {
            let end = u32::from_le_bytes(*word) as usize;
            if end > capacity || end < prev || (i == 0 && end != 0) {
                return Err(Error::InvalidOutput);
            }
            if i > 0 {
                if nulls[i - 1] == 0 {
                    out.values
                        .try_reserve(end - prev)
                        .map_err(|_| Error::InvalidOutput)?;
                    let bytes = append_from_slot(
                        slot,
                        layout.offsets()[1] as usize + prev,
                        end - prev,
                        &mut out.values,
                    );
                    if out.kind == Kind::Text && std::str::from_utf8(bytes).is_err() {
                        return Err(Error::InvalidOutput);
                    }
                }
                out.offsets.push(out.values.len());
            }
            prev = end;
        }
    } else {
        let values = append_from_slot(slot, 0, rows * width, &mut out.values);
        if !matches!(out.kind, Kind::Bool | Kind::Float32 | Kind::Float64) && !has_null {
            return Ok(());
        }
        for (&null, value) in nulls.iter().zip(values.chunks_exact_mut(width)) {
            if null == 1 {
                value.fill(0);
                continue;
            }
            match out.kind {
                Kind::Bool if value[0] > 1 => return Err(Error::InvalidOutput),
                Kind::Float32 if f32::from_le_bytes((*value).try_into().unwrap()).is_nan() => {
                    value.copy_from_slice(&f32::NAN.to_le_bytes())
                }
                Kind::Float64 if f64::from_le_bytes((*value).try_into().unwrap()).is_nan() => {
                    value.copy_from_slice(&f64::NAN.to_le_bytes())
                }
                _ => (),
            }
        }
    }
    Ok(())
}
