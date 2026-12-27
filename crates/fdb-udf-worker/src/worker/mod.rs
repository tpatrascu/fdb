mod elf;
mod sandbox;

use fdb_udf_worker::{Column, Layout, MAX_BYTES, MAX_ENTRIES, MAX_FILE, MAX_ROWS, wire::*};
use libc as c;
use std::os::fd::RawFd;
use std::ptr;
use std::sync::atomic::Ordering;

fn map(
    fd: RawFd,
    size: std::ops::RangeInclusive<usize>,
    seal: i32,
    prot: i32,
) -> Option<(*mut u8, usize)> {
    // SAFETY: non-owning inspection of the three inherited descriptors.
    // Verify seals before size so no backing file can shrink under us.
    unsafe {
        let needed = c::F_SEAL_GROW | c::F_SEAL_SHRINK | c::F_SEAL_SEAL | seal;
        let seals = c::fcntl(fd, c::F_GET_SEALS);
        let mut stat: c::stat = std::mem::zeroed();
        if seals < 0 || seals & needed != needed || c::fstat(fd, &mut stat) != 0 {
            return None;
        }
        let len = usize::try_from(stat.st_size).ok()?;
        if !size.contains(&len) {
            return None;
        }
        let p = c::mmap(ptr::null_mut(), len, prot, c::MAP_SHARED, fd, 0);
        (p != c::MAP_FAILED && !p.is_null()).then_some((p.cast(), len))
    }
}

fn report(results: &Ring, status: u32) {
    results.state.store(status, Ordering::Release);
    wake(&results.state);
}

fn stop(results: &Ring, status: u32) -> ! {
    report(results, status);
    // Validation and refusal never enter the call loop. Host reaps the
    // process. No exit syscall is needed after confinement.
    loop {
        wait(&results.state, status, None);
    }
}

fn launcher_ids() -> Option<(i32, i32)> {
    let mut args = std::env::args_os().skip(1);
    let parent = args.next()?.to_str()?.parse().ok()?;
    let thread = args.next()?.to_str()?.parse().ok()?;
    args.next().is_none().then_some((parent, thread))
}

pub(super) fn run() {
    let Some((parent, thread)) = launcher_ids() else {
        return;
    };
    let size = size_of::<Ring>();
    let Some((args, _)) = map(0, size..=size, c::F_SEAL_FUTURE_WRITE, c::PROT_READ) else {
        return;
    };
    let Some((results, _)) = map(1, size..=size, 0, c::PROT_READ | c::PROT_WRITE) else {
        return;
    };
    let Some((code, len)) = map(2, 1..=MAX_FILE, c::F_SEAL_WRITE, c::PROT_READ) else {
        return;
    };
    // SAFETY: all three mappings are page-aligned with sealed extents and
    // remain live until process death. The trusted launcher passes no other
    // handles. close_range also clears any runtime-opened descriptors.
    let (args, results) = unsafe {
        if c::syscall(c::SYS_close_range, 0u32, u32::MAX, 0u32) != 0 {
            return;
        }
        (&*args.cast::<Ring>(), &*results.cast::<Ring>())
    };
    if args.state.load(Ordering::Acquire) != MAGIC {
        return;
    }
    // SAFETY: immutable startup data was published by the host before spawn.
    let start = unsafe { &*args.startup.get() };
    if start.magic != MAGIC
        || start.name_len as usize > MAX_EXPORT
        || start.capacity as usize > MAX_BYTES
        || start.pauses > 4096
        || start.memory > isize::MAX as u64
        || !sandbox::restrict(parent, thread)
    {
        // The parent could already be gone, or arming PDEATHSIG could
        // itself have failed. Never park on this path.
        report(results, DENIED);
        return;
    }
    // SAFETY: first filter active, file sealed against writes and resizing,
    // read-only mapping checked above for the full file length.
    let file = unsafe { std::slice::from_raw_parts(code, len) };
    let image = match elf::load(
        file,
        &start.name[..start.name_len as usize],
        start.memory as usize,
    ) {
        Ok(image) => image,
        Err(status) => stop(results, status),
    };
    if !sandbox::filter(false) {
        stop(results, DENIED);
    }
    if start.validate != 0 {
        stop(results, READY);
    }
    if let Some(init) = image.init {
        results.state.store(INITIALIZING, Ordering::Release);
        // SAFETY: defined executable export and exclusive live arena.
        // Foreign code runs only here and below under the final filter.
        unsafe {
            init(image.scratch, image.length);
        }
    }
    report(results, READY);
    let mut ticket = start.first;
    let mut immediate = true;
    loop {
        let request = args.slot(ticket);
        let response = results.slot(ticket);
        if !immediate {
            poll(&request.sequence, ticket, start.pauses);
        }
        while !request.ready(ticket) {
            request.sleep(ticket, response, None);
        }
        let header = request.header.load(Ordering::Relaxed);
        immediate = sleep_immediately(header);
        let rows = (header & ROW_MASK) as usize;
        let status = if rows == 0 {
            fdb_udf::OK
        } else {
            invoke(start, request, response, rows, header, image.function)
        };
        response.header.store(status as u64, Ordering::Relaxed);
        response.publish(ticket, request);
        ticket = ticket.wrapping_add(1);
    }
}

fn invoke(
    start: &Startup,
    request: &Slot,
    response: &Slot,
    rows: usize,
    header: u64,
    function: fdb_udf::Function,
) -> i64 {
    let count = ((header >> 12) & 15) as usize;
    if rows > MAX_ROWS || count > MAX_ENTRIES {
        return -2;
    }
    let mut args = [ptr::null(); MAX_ENTRIES];
    for (i, p) in args.iter_mut().take(count).enumerate() {
        let mut offset = ((header >> (16 + 6 * i)) & 63) as u32;
        // SAFETY: host-published slot, bounded table index. Only worker
        // constructs pointers, relative to the live read-only payload.
        unsafe {
            if offset == EXTENDED {
                offset = (*request.extended.get())[i];
            }
            if offset as usize >= PAYLOAD {
                return -2;
            }
            *p = request.data.get().cast::<u8>().add(offset as usize).cast();
        }
    }
    let capacity = start.capacity as usize;
    let column = match start.width {
        0 => Column::Variable(capacity),
        1 => Column::Bool,
        4 => Column::Word32,
        8 => Column::Word64,
        _ => return -2,
    };
    let Some(layout) = Layout::result(rows, column) else {
        return -2;
    };
    let out = response.data.get().cast::<u8>();
    // SAFETY: exclusive worker output, aligned to eight bytes. The local
    // layout bounds all writes within the slot and the pointers live for
    // this call. No trust in foreign code extends across the process
    // boundary. NU-12 is enforced independently by the host.
    unsafe {
        out.write_bytes(0, layout.length);
        let offsets = layout.offsets();
        function(&fdb_udf::Batch {
            rows,
            args,
            out: out.cast(),
            nulls: out.add(*offsets.last().unwrap() as usize),
            out_bytes: if start.width == 0 {
                out.add(offsets[1] as usize)
            } else {
                ptr::null_mut()
            },
            capacity: if start.width == 0 { capacity } else { 0 },
        })
    }
}

fn sleep_immediately(header: u64) -> bool {
    header & (FINAL_PART | LAST_USE) == (FINAL_PART | LAST_USE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_final_part_with_last_use_skips_polling() {
        for header in [0, 1, 1 | FINAL_PART, 1 | LAST_USE] {
            assert!(!sleep_immediately(header));
        }
        assert!(sleep_immediately(1 | FINAL_PART | LAST_USE));
    }
}
