mod memory;
mod process;

use std::fs::File;
use std::io::Write;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use crate::{
    Config, Error, Input, MAX_FILE, Output, Result, WorkerLauncher, WorkerProcess, batch, wire::*,
};
use memory::Mapping;
pub use process::WorkerHandles;

/// Page-rounded charge for the two rings, excluding code and function memory.
pub const MAPPING_BYTES: usize = size_of::<Ring>().next_multiple_of(4096) * 2;
const RECHECK: Duration = Duration::from_millis(1);

/// Calibrate the exact loop before disabling worker clock reads. Allow a
/// factor of four for frequency variation. Scheduling can still interrupt
/// any loop, so only the host clock enforces elapsed time.
fn calibrate(interval: Duration) -> u32 {
    if interval.is_zero() {
        return 0;
    }
    let word = AtomicU32::new(0);
    let mut samples = [0; 9];
    for ns in &mut samples {
        let start = Instant::now();
        poll(&word, 1, 256);
        *ns = start.elapsed().as_nanos();
    }
    // A single deschedule must not disable polling for the worker's life.
    samples.sort_unstable();
    ((interval.as_nanos() * 64 / samples[6].max(1)).min(4096)) as u32
}

struct Process(Box<dyn WorkerProcess>);
impl Drop for Process {
    fn drop(&mut self) {
        self.0.terminate();
        self.0.reap();
    }
}

/// One exclusive, synchronous channel. A failed in-flight operation
/// retires the process before any more work can be submitted.
pub struct Worker {
    process: Option<Process>,
    requests: Mapping,
    responses: Mapping,
    config: Config,
    next: u32,
    pauses: u32,
    wake_pending: bool,
}

impl Worker {
    pub fn start(
        launcher: &dyn WorkerLauncher,
        code: &[u8],
        export: &str,
        config: Config,
        cancel: &dyn Fn() -> bool,
    ) -> Result<Self> {
        Self::open(launcher, code, export, config, None, cancel, false)
    }

    pub fn start_until(
        launcher: &dyn WorkerLauncher,
        code: &[u8],
        export: &str,
        config: Config,
        overall_deadline: Option<Instant>,
        cancel: &dyn Fn() -> bool,
    ) -> Result<Self> {
        Self::open(
            launcher,
            code,
            export,
            config,
            overall_deadline,
            cancel,
            false,
        )
    }

    /// Check the file and requested export without invoking even the
    /// optional startup export. The disposable worker is always reaped.
    pub fn validate(
        launcher: &dyn WorkerLauncher,
        code: &[u8],
        export: &str,
        config: Config,
        cancel: &dyn Fn() -> bool,
    ) -> Result<()> {
        Self::open(launcher, code, export, config, None, cancel, true).map(drop)
    }

    pub fn validate_until(
        launcher: &dyn WorkerLauncher,
        code: &[u8],
        export: &str,
        config: Config,
        overall_deadline: Option<Instant>,
        cancel: &dyn Fn() -> bool,
    ) -> Result<()> {
        Self::open(
            launcher,
            code,
            export,
            config,
            overall_deadline,
            cancel,
            true,
        )
        .map(drop)
    }

    /// Nonblocking host-side OS liveness check, independent of shared memory.
    pub fn is_alive(&mut self) -> bool {
        self.process.as_mut().is_some_and(|p| !p.0.exited())
    }

    fn open(
        launcher: &dyn WorkerLauncher,
        code: &[u8],
        export: &str,
        config: Config,
        overall_deadline: Option<Instant>,
        cancel: &dyn Fn() -> bool,
        validate: bool,
    ) -> Result<Self> {
        let now = Instant::now();
        let mut deadline = now
            .checked_add(config.startup_timeout)
            .ok_or(Error::InvalidInput)?;
        if let Some(limit) = overall_deadline {
            deadline = deadline.min(limit);
        }
        if cancel() {
            return Err(Error::Cancelled);
        }
        if code.is_empty()
            || code.len() > MAX_FILE
            || export.is_empty()
            || export.len() > MAX_EXPORT
            || export.contains('\0')
            || export == "fdb_udf_init"
        {
            return Err(Error::InvalidFunction);
        }
        if config.poll > Duration::from_micros(10)
            || config.capacity > crate::MAX_BYTES
            || config.memory == 0
            || config.memory > isize::MAX as usize
            || now.checked_add(config.timeout).is_none()
        {
            return Err(Error::InvalidInput);
        }
        let (requests, arguments) = Mapping::new(libc::F_SEAL_FUTURE_WRITE)?;
        let (responses, results) = Mapping::new(0)?;
        let mut file = File::from(memory::file(code.len())?);
        file.write_all(code).map_err(|_| Error::UdfUnavailable)?;
        let code = file.into();
        memory::seal(&code, libc::F_SEAL_WRITE)?;
        let mut name = [0; MAX_EXPORT];
        name[..export.len()].copy_from_slice(export.as_bytes());
        let pauses = calibrate(config.poll);
        for i in 0..SLOTS as u32 {
            let ticket = FIRST.wrapping_add(i);
            for ring in [&requests, &responses] {
                ring.slot(ticket)
                    .sequence
                    .store(ticket.wrapping_sub(SLOTS as u32), Ordering::Relaxed);
            }
        }
        // SAFETY: sole host mapping before spawn. The aligned control
        // block is immutable after publication.
        unsafe {
            requests.startup.get().write(Startup {
                magic: MAGIC,
                first: FIRST,
                pauses,
                width: config.output.width() as u32,
                capacity: config.capacity as u32,
                validate: validate as u32,
                memory: config.memory as u64,
                name_len: export.len() as u32,
                name,
            });
        }
        requests.state.store(MAGIC, Ordering::Release);
        if cancel() {
            return Err(Error::Cancelled);
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let mut process = Process(launcher.launch(WorkerHandles {
            arguments,
            results,
            code,
        })?);
        let mut exited = false;
        loop {
            if cancel() {
                return Err(Error::Cancelled);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::Timeout);
            }
            match responses.state.load(Ordering::Acquire) {
                READY => break,
                INVALID => return Err(Error::InvalidFunction),
                MISSING => return Err(Error::MissingExport),
                DENIED => return Err(Error::Confinement),
                state @ (0 | INITIALIZING) if !exited => {
                    // After observing exit, collect the final status once
                    // more in case initialization raced the first load.
                    exited = process.0.exited();
                    if !exited {
                        wait(&responses.state, state, Some(left.min(RECHECK)));
                    }
                }
                INITIALIZING => return Err(Error::Crash),
                _ => return Err(Error::UdfUnavailable),
            }
        }
        Ok(Self {
            process: Some(process),
            requests,
            responses,
            config,
            next: FIRST,
            pauses,
            wake_pending: false,
        })
    }

    /// A zero-row command has no author invocation. A hint that the worker has
    /// not answered yet is enough. If it has, it may sleep again, so it gets
    /// another one. The next actual call retires the last acknowledgement first.
    pub fn pre_wake(&mut self) -> Result<()> {
        if self.process.is_none() {
            return Err(Error::Crash);
        }
        if self.wake_pending {
            if !self.responses.slot(self.next).ready(self.next) {
                return Ok(());
            }
            self.retire_wake()?;
        }
        let slot = self.requests.slot(self.next);
        slot.header.store(0, Ordering::Relaxed);
        slot.publish(self.next, self.responses.slot(self.next));
        self.wake_pending = true;
        Ok(())
    }

    /// Check the answer to the pending hint, which has to be there.
    fn retire_wake(&mut self) -> Result<()> {
        let response = self.responses.slot(self.next);
        if response.header.load(Ordering::Relaxed) as i64 != fdb_udf::OK {
            return Err(Error::InvalidOutput);
        }
        self.wake_pending = false;
        self.next = self.next.wrapping_add(1);
        Ok(())
    }

    /// Poll for an answer before [`Self::receive`], which only sleeps. Once for
    /// each ticket, so that it takes no longer than configured (NU-5).
    fn poll_once(&self, ticket: u32) {
        #[cfg(test)]
        tests::POLLS.with(|polls| polls.set(polls.get() + 1));
        let response = self.responses.slot(ticket);
        if !response.ready(ticket) {
            poll(&response.sequence, ticket, self.pauses);
        }
    }

    fn receive(
        &self,
        process: &mut Process,
        ticket: u32,
        deadline: Instant,
        strict_deadline: bool,
        cancel: &dyn Fn() -> bool,
    ) -> Result<()> {
        let response = self.responses.slot(ticket);
        loop {
            if cancel() {
                return Err(Error::Cancelled);
            }
            if !strict_deadline && response.ready(ticket) {
                return Ok(());
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::Timeout);
            }
            if response.ready(ticket) {
                return Ok(());
            }
            if process.0.exited() {
                return Err(Error::Crash);
            }
            response.sleep(ticket, self.requests.slot(ticket), Some(left.min(RECHECK)));
        }
    }

    pub fn call(
        &mut self,
        rows: usize,
        inputs: &[Input<'_>],
        last_use: bool,
        cancel: &dyn Fn() -> bool,
    ) -> Result<Output> {
        self.call_until(rows, inputs, last_use, None, cancel)
    }

    pub fn call_until(
        &mut self,
        rows: usize,
        inputs: &[Input<'_>],
        last_use: bool,
        overall_deadline: Option<Instant>,
        cancel: &dyn Fn() -> bool,
    ) -> Result<Output> {
        if self.process.is_none() {
            return Err(Error::Crash);
        }
        if cancel() {
            return Err(Error::Cancelled);
        }
        batch::validate(rows, inputs, cancel)?;
        // The local guard terminates and reaps on every error, even
        // unwinding out of a host callback with requests outstanding.
        let mut process = self.process.take().unwrap();
        let mut clean_error = false;
        let out = self.run(
            &mut process,
            rows,
            inputs,
            last_use,
            overall_deadline,
            cancel,
            &mut clean_error,
        );
        match out {
            Ok(output) => {
                self.process = Some(process);
                Ok(output)
            }
            Err(err) => {
                if clean_error {
                    self.process = Some(process);
                }
                Err(err)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run(
        &mut self,
        process: &mut Process,
        rows: usize,
        inputs: &[Input<'_>],
        last_use: bool,
        overall_deadline: Option<Instant>,
        cancel: &dyn Fn() -> bool,
        clean_error: &mut bool,
    ) -> Result<Output> {
        let clamp = |d: Instant| overall_deadline.map_or(d, |limit| d.min(limit));
        let kind = self.config.output;
        let mut out = Output {
            kind,
            values: Vec::new(),
            nulls: Vec::new(),
            offsets: Vec::new(),
        };
        out.nulls
            .try_reserve_exact(rows)
            .map_err(|_| Error::InputTooLarge)?;
        if kind.width() == 0 {
            out.offsets
                .try_reserve_exact(rows.checked_add(1).ok_or(Error::InputTooLarge)?)
                .map_err(|_| Error::InputTooLarge)?;
            out.offsets.push(0);
        } else {
            out.values
                .try_reserve_exact(rows.checked_mul(kind.width()).ok_or(Error::InputTooLarge)?)
                .map_err(|_| Error::InputTooLarge)?;
        }
        let strict_deadline =
            overall_deadline.is_some() || self.config.timeout < Duration::from_millis(1);
        // Fast path for a single-part call without a tight external deadline:
        // pipelines the real request behind any pending `pre_wake` ticket so the worker
        // processes both in one wakeup instead of sleeping between them.
        if rows > 0 && rows <= crate::MAX_ROWS && !strict_deadline {
            let (end, layout) = batch::part(0, rows, inputs);
            if end == rows {
                let wake_ticket = if self.wake_pending {
                    let t = self.next;
                    self.wake_pending = false;
                    self.next = t.wrapping_add(1);
                    Some(t)
                } else {
                    None
                };
                let ticket = self.next;
                let slot = self.requests.slot(ticket);
                let mut header = rows as u64 | (layout.offsets().len() as u64) << 12 | FINAL_PART;
                if last_use {
                    header |= LAST_USE;
                }
                // SAFETY: the host is the sole writer. Layout bounds a
                // disjoint payload and offset table. This slot's previous
                // ticket has retired (SLOTS == 4, at most 2 tickets in flight).
                // No worker-writable memory is borrowed.
                unsafe {
                    batch::pack(&mut *slot.data.get(), &layout, 0, rows, inputs);
                    for (i, &offset) in layout.offsets().iter().enumerate() {
                        if offset >= EXTENDED {
                            (*slot.extended.get())[i] = offset;
                        }
                        header |= (offset.min(EXTENDED) as u64) << (16 + 6 * i);
                    }
                }
                slot.header.store(header, Ordering::Relaxed);
                let response = self.responses.slot(ticket);
                slot.publish(ticket, response);
                self.next = ticket.wrapping_add(1);

                // Wait for the real response directly (strictly ordered after `wake_ticket` by
                // the single-threaded worker), then verify the pre-wake acknowledgement and
                // collect the real result.
                self.poll_once(ticket);
                if cancel() {
                    return Err(Error::Cancelled);
                }
                if !response.ready(ticket) {
                    let deadline = Instant::now()
                        .checked_add(self.config.timeout)
                        .ok_or(Error::InvalidInput)?;
                    self.receive(process, ticket, deadline, false, cancel)?;
                }
                if let Some(wt) = wake_ticket {
                    let wresp = self.responses.slot(wt);
                    if !wresp.ready(wt)
                        || wresp.header.load(Ordering::Relaxed) as i64 != fdb_udf::OK
                    {
                        return Err(Error::InvalidOutput);
                    }
                }
                return match memory::collect(response, rows, self.config.capacity, &mut out) {
                    Ok(()) => Ok(out),
                    Err(err @ Error::Failed(_)) => {
                        *clean_error = true;
                        Err(err)
                    }
                    Err(err) => Err(err),
                };
            }
        }
        if self.wake_pending {
            self.poll_once(self.next);
            if !self.responses.slot(self.next).ready(self.next) {
                self.receive(
                    process,
                    self.next,
                    clamp(
                        Instant::now()
                            .checked_add(self.config.timeout)
                            .ok_or(Error::InvalidInput)?,
                    ),
                    strict_deadline,
                    cancel,
                )?;
            }
            self.retire_wake()?;
        }
        // Only these private notes determine ticket, row map and deadline.
        // Equal time budgets and publication order make the oldest the
        // earliest deadline, even when later responses are visible first.
        let mut queue = [None; SLOTS];
        let mut pending = 0;
        let mut start = 0;
        while start < rows || pending != 0 {
            while pending < SLOTS && start < rows {
                if cancel() {
                    return Err(Error::Cancelled);
                }
                let (end, layout) = batch::part(start, rows, inputs);
                let slot = self.requests.slot(self.next);
                let mut header = (end - start) as u64 | (layout.offsets().len() as u64) << 12;
                if end == rows {
                    header |= FINAL_PART;
                    if last_use {
                        header |= LAST_USE;
                    }
                }
                // SAFETY: the host is the sole writer. Layout bounds a
                // disjoint payload and offset table. This slot's previous
                // ticket has retired. No worker-writable memory is borrowed.
                unsafe {
                    batch::pack(&mut *slot.data.get(), &layout, start, end, inputs);
                    for (i, &offset) in layout.offsets().iter().enumerate() {
                        if offset >= EXTENDED {
                            (*slot.extended.get())[i] = offset;
                        }
                        header |= (offset.min(EXTENDED) as u64) << (16 + 6 * i);
                    }
                }
                slot.header.store(header, Ordering::Relaxed);
                let now = Instant::now();
                if let Some((_, deadline)) =
                    queue[self.next.wrapping_sub(pending as u32) as usize % SLOTS]
                    && now >= deadline
                {
                    return Err(Error::Timeout);
                }
                if overall_deadline.is_some_and(|limit| now >= limit) {
                    return Err(Error::Timeout);
                }
                queue[self.next as usize % SLOTS] = Some((
                    end - start,
                    clamp(
                        now.checked_add(self.config.timeout)
                            .ok_or(Error::InvalidInput)?,
                    ),
                ));
                slot.publish(self.next, self.responses.slot(self.next));
                start = end;
                self.next = self.next.wrapping_add(1);
                pending += 1;
            }
            let oldest = self.next.wrapping_sub(pending as u32);
            let (len, deadline) = queue[oldest as usize % SLOTS].take().unwrap();
            self.poll_once(oldest);
            self.receive(process, oldest, deadline, strict_deadline, cancel)?;
            match memory::collect(
                self.responses.slot(oldest),
                len,
                self.config.capacity,
                &mut out,
            ) {
                Ok(()) => {}
                Err(err @ Error::Failed(_)) if pending == 1 && start == rows => {
                    *clean_error = true;
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
            pending -= 1;
        }
        if cancel() {
            return Err(Error::Cancelled);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
