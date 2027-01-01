//! A deterministic peer driven at the process-observation boundary. No
//! thread scheduling, no execution or interpretation of the supplied file.
use super::*;
use crate::{Kind, MAX_ROWS};
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

thread_local! {
    /// How often the host polled for an answer.
    pub(super) static POLLS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy)]
enum Behavior {
    Reverse,
    Fail,
    /// The function fails for the first row of a call that has a single one.
    FailOneRow,
    /// The answer to a hint is not the one that hints have.
    BadWake,
    Silent,
    Crash,
    NoStartup,
    InvalidStatus,
}

struct TestLauncher(Behavior, Arc<AtomicU32>);
struct Peer {
    behavior: Behavior,
    args: Mapping,
    results: Mapping,
    next: u32,
    lifecycle: Arc<AtomicU32>,
}

impl WorkerLauncher for TestLauncher {
    fn launch(&self, h: WorkerHandles) -> Result<Box<dyn WorkerProcess>> {
        // A second writable mapping is impossible after FUTURE_WRITE.
        assert!(Mapping::map(&h.arguments, libc::PROT_READ | libc::PROT_WRITE).is_err());
        let args = Mapping::map(&h.arguments, libc::PROT_READ)?;
        let results = Mapping::map(&h.results, libc::PROT_READ | libc::PROT_WRITE)?;
        assert_eq!(args.state.load(Acquire), MAGIC);
        // SAFETY: immutable startup header after host release.
        let next = unsafe { (*args.startup.get()).first };
        if !matches!(self.0, Behavior::NoStartup) {
            results.state.store(READY, Release);
        }
        Ok(Box::new(Peer {
            behavior: self.0,
            args,
            results,
            next,
            lifecycle: self.1.clone(),
        }))
    }
}

impl WorkerProcess for Peer {
    fn exited(&mut self) -> bool {
        match self.behavior {
            Behavior::Silent | Behavior::NoStartup => return false,
            Behavior::Crash => return true,
            _ => (),
        }
        let count = (0..SLOTS as u32)
            .take_while(|i| {
                let ticket = self.next.wrapping_add(*i);
                self.args.slot(ticket).ready(ticket)
            })
            .count() as u32;
        assert!(count != 0);
        // Publish later slots first. Deliberately omit every wake.
        for i in (0..count).rev() {
            let n = self.next.wrapping_add(i);
            let request = self.args.slot(n);
            let response = self.results.slot(n);
            let header = request.header.load(Relaxed);
            let rows = (header & ROW_MASK) as usize;
            if rows != 0 {
                assert!(header & LAST_USE == 0 || header & FINAL_PART != 0);
                // SAFETY: prevalidated single fixed column. This peer is the
                // only writer and runs synchronously outside host decoding.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        request.data.get().cast::<u8>(),
                        response.data.get().cast::<u8>(),
                        rows * 8,
                    );
                }
            }
            let status = match self.behavior {
                Behavior::Fail if i == 1 => {
                    assert_eq!(count, 4);
                    17
                }
                Behavior::FailOneRow if rows == 1 => 0,
                Behavior::BadWake if rows == 0 => 0,
                Behavior::InvalidStatus => rows as u64,
                _ => u64::MAX,
            };
            response.header.store(status, Relaxed);
            response.waiting.store(u32::MAX, Relaxed);
            response.sequence.store(n, Release);
        }
        self.next = self.next.wrapping_add(count);
        false
    }
    fn terminate(&mut self) {
        assert_eq!(self.lifecycle.fetch_add(1, Relaxed), 0);
    }
    fn reap(&mut self) {
        assert_eq!(self.lifecycle.fetch_add(1, Relaxed), 1);
    }
}

fn peer(behavior: Behavior) -> (Result<Worker>, Arc<AtomicU32>) {
    let state = Arc::new(AtomicU32::new(0));
    let config = Config {
        poll: Duration::ZERO,
        timeout: Duration::from_millis(30),
        startup_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let worker = Worker::start(
        &TestLauncher(behavior, state.clone()),
        b"not an ELF",
        "opaque",
        config,
        &|| false,
    );
    (worker, state)
}

fn numbers(data: &[u8]) -> Input<'_> {
    Input {
        kind: Kind::Int64,
        values: data,
        offsets: &[],
    }
}

#[test]
fn reverse_publication_wrap_no_wakes_and_owned_results() {
    let (worker, state) = peer(Behavior::Reverse);
    let mut w = worker.unwrap();
    assert_eq!(w.pauses, 0);
    w.pre_wake().unwrap();
    let data: Vec<_> = (0..4096u64).flat_map(u64::to_le_bytes).collect();
    let first = w.call(4096, &[numbers(&data)], true, &|| false).unwrap();
    let replacement = vec![42u8; data.len()];
    let second = w
        .call(4096, &[numbers(&replacement)], false, &|| false)
        .unwrap();
    assert_eq!(first.values, data);
    assert_eq!(second.values, replacement);
    drop(w);
    assert_eq!(state.load(Relaxed), 2);
}

/// Once it has answered, the worker may sleep again. The numbers of the tickets wrap around meanwhile.
#[test]
fn a_hint_after_an_answered_one_wakes_again() {
    let (worker, _) = peer(Behavior::Reverse);
    let mut w = worker.unwrap();
    let data = 7u64.to_le_bytes();
    for _ in 0..3 {
        for _ in 0..3 {
            w.pre_wake().unwrap();
            let ticket = w.next;
            assert!(w.requests.slot(ticket).ready(ticket));
            // Not answered yet, so this one is enough.
            w.pre_wake().unwrap();
            assert_eq!(w.next, ticket);
            // The peer answers when it is observed.
            assert!(w.is_alive());
            w.pre_wake().unwrap();
            assert_eq!(w.next, ticket.wrapping_add(1));
            assert!(w.requests.slot(w.next).ready(w.next));
            assert!(w.is_alive());
        }
        let out = w.call(1, &[numbers(&data)], false, &|| false).unwrap();
        assert_eq!(out.values, data);
    }
}

#[test]
fn faults_while_a_hint_is_pending() {
    let data = vec![0; 8 * MAX_ROWS];
    for rows in [1, MAX_ROWS] {
        for (behavior, reason) in [
            (Behavior::BadWake, Error::InvalidOutput),
            (Behavior::InvalidStatus, Error::InvalidOutput),
            (Behavior::Crash, Error::Crash),
            (Behavior::Silent, Error::Timeout),
        ] {
            let (worker, state) = peer(behavior);
            let mut w = worker.unwrap();
            w.pre_wake().unwrap();
            let input = [numbers(&data[..8 * rows])];
            assert_eq!(w.call(rows, &input, false, &|| false), Err(reason));
            assert_eq!(state.load(Relaxed), 2);
            assert_eq!(w.pre_wake(), Err(Error::Crash));
        }
    }
    // A wrong answer to a hint is also noticed by the next one.
    let (worker, _) = peer(Behavior::BadWake);
    let mut w = worker.unwrap();
    w.pre_wake().unwrap();
    assert!(w.is_alive());
    assert_eq!(w.pre_wake(), Err(Error::InvalidOutput));
}

/// The next call must not get the answer of the failed one.
#[test]
fn a_worker_goes_on_after_a_failed_row_behind_a_hint() {
    let (worker, state) = peer(Behavior::FailOneRow);
    let mut w = worker.unwrap();
    for n in 1..6u64 {
        w.pre_wake().unwrap();
        let data = n.to_le_bytes();
        let failed = w.call(1, &[numbers(&data)], false, &|| false);
        assert_eq!(failed, Err(Error::Failed(0)));
        if n % 2 == 0 {
            w.pre_wake().unwrap();
        }
        let data: Vec<_> = [n, n + 1].into_iter().flat_map(u64::to_le_bytes).collect();
        let out = w.call(2, &[numbers(&data)], false, &|| false).unwrap();
        assert_eq!(out.values, data);
    }
    assert_eq!(state.load(Relaxed), 0);
}

#[test]
fn a_call_with_one_part_can_be_cancelled_and_polls_once() {
    for hint in [false, true] {
        let (worker, state) = peer(Behavior::Silent);
        let mut w = worker.unwrap();
        w.config.timeout = Duration::from_secs(20);
        if hint {
            w.pre_wake().unwrap();
        }
        POLLS.set(0);
        let start = Instant::now();
        let cancel = || start.elapsed() > Duration::from_millis(5);
        let result = w.call(1, &[numbers(&[0; 8])], false, &cancel);
        assert_eq!(result, Err(Error::Cancelled));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert_eq!(POLLS.get(), 1);
        assert_eq!(state.load(Relaxed), 2);
    }
}

/// NULL flags are checked in blocks of 8 and then one by one.
#[test]
fn every_null_flag_is_checked() {
    let (mapping, _) = Mapping::new(0).unwrap();
    let slot = mapping.slot(0);
    slot.header.store(u64::MAX, Relaxed);
    let rows = 19;
    let decode = |flags: &[u8]| {
        // SAFETY: isolated test mapping with no other writers. The flags follow the numbers.
        unsafe { (&mut *slot.data.get())[rows * 8..][..rows].copy_from_slice(flags) };
        let mut out = Output {
            kind: Kind::Int64,
            values: vec![],
            offsets: vec![],
            nulls: vec![],
        };
        memory::collect(slot, rows, 0, &mut out).map(|()| out.nulls)
    };
    for at in 0..rows {
        for bad in [2, 128, 255] {
            let mut flags = vec![0; rows];
            flags[at] = bad;
            assert_eq!(decode(&flags), Err(Error::InvalidOutput), "{at} {bad}");
        }
        let mut flags = vec![0; rows];
        flags[at] = 1;
        assert_eq!(decode(&flags).unwrap(), flags);
    }
}

#[test]
fn four_in_flight_discarded_on_error_and_reaped_once() {
    let data = vec![0; 4 * MAX_ROWS * 8];
    for (behavior, reason) in [
        (Behavior::Fail, Error::Failed(MAX_ROWS + 17)),
        (Behavior::InvalidStatus, Error::InvalidOutput),
        (Behavior::Crash, Error::Crash),
        (Behavior::Silent, Error::Timeout),
    ] {
        let (worker, state) = peer(behavior);
        let mut w = worker.unwrap();
        let start = Instant::now();
        assert_eq!(
            w.call(4 * MAX_ROWS, &[numbers(&data)], true, &|| false),
            Err(reason)
        );
        assert!(start.elapsed() < Duration::from_secs(2));
        assert_eq!(state.load(Relaxed), 2);
        drop(w);
        assert_eq!(state.load(Relaxed), 2);
    }
    let (worker, state) = peer(Behavior::NoStartup);
    assert!(matches!(worker, Err(Error::Timeout)));
    assert_eq!(state.load(Relaxed), 2);
}

#[test]
fn cancellation_with_no_response_does_not_wait_for_timeout() {
    let (worker, state) = peer(Behavior::Silent);
    let mut w = worker.unwrap();
    w.config.timeout = Duration::from_secs(20);
    let start = Instant::now();
    let data = vec![0; 4 * MAX_ROWS * 8];
    assert_eq!(
        w.call(4 * MAX_ROWS, &[numbers(&data)], true, &|| start.elapsed()
            > Duration::from_millis(5)),
        Err(Error::Cancelled)
    );
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(state.load(Relaxed), 2);
}

#[test]
fn private_decoding_rejects_malformed_copies_and_discards_null_payloads() {
    let (mapping, _) = Mapping::new(0).unwrap();
    let slot = mapping.slot(0);
    slot.header.store(u64::MAX, Relaxed);
    let decode = |offsets: [u32; 3], nulls: [u8; 2]| {
        // SAFETY: isolated test mapping with no other writers. The
        // eight-byte capacity leaves bytes 20 and 21 for NULL flags.
        unsafe {
            let data = &mut *slot.data.get();
            for (dst, n) in data.as_chunks_mut::<4>().0.iter_mut().zip(offsets) {
                *dst = n.to_le_bytes();
            }
            data[12..14].copy_from_slice(&[0xff, b'x']);
            data[20..22].copy_from_slice(&nulls);
        }
        let mut out = Output {
            kind: Kind::Text,
            values: vec![],
            offsets: vec![0],
            nulls: vec![],
        };
        memory::collect(slot, 2, 8, &mut out)?;
        Ok(out)
    };
    for offsets in [[1, 1, 2], [0, 2, 1], [0, 1, 9], [0, u32::MAX, u32::MAX]] {
        assert_eq!(decode(offsets, [1, 0]), Err(Error::InvalidOutput));
    }
    assert_eq!(decode([0, 1, 2], [2, 0]), Err(Error::InvalidOutput));
    assert_eq!(decode([0, 1, 2], [0, 0]), Err(Error::InvalidOutput));
    let out = decode([0, 1, 2], [1, 0]).unwrap();
    assert_eq!(out.values, b"x");
    assert_eq!(out.offsets, [0, 0, 1]);
}

#[test]
#[ignore = "local release measurement of the worker poll loop"]
fn poll_measurement() {
    let pauses = calibrate(Duration::from_micros(10));
    let word = AtomicU32::new(0);
    // Measure the exact loop outside confinement. Report elapsed time and
    // thread CPU time separately. The CPU sample includes clock overhead.
    fn thread_ns() -> i64 {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: the kernel fills the live, aligned timespec.
        assert_eq!(
            unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) },
            0
        );
        ts.tv_sec * 1_000_000_000 + ts.tv_nsec
    }
    let mut wall = Vec::with_capacity(10000);
    let mut cpu = Vec::with_capacity(10000);
    for _ in 0..10000 {
        let before = thread_ns();
        let start = Instant::now();
        poll(&word, 1, pauses);
        let ns = start.elapsed().as_nanos() as i64;
        cpu.push(thread_ns() - before);
        wall.push(ns);
    }
    for (clock, mut ns) in [("wall", wall), ("cpu", cpu)] {
        ns.sort_unstable();
        println!(
            "{clock} pauses={pauses} min={} median={} p99={} max={} ns over_10us={}",
            ns[0],
            ns[5000],
            ns[9900],
            ns[9999],
            ns.iter().filter(|&&n| n > 10000).count()
        );
    }
}

#[test]
fn invalid_inputs_never_publish_a_prefix() {
    let (worker, _) = peer(Behavior::Reverse);
    let mut w = worker.unwrap();
    let first = w.next;
    let slot = w.requests.slot(first);
    assert!(!slot.ready(first));
    for args in [
        vec![numbers(&[0; 8]); 9],
        vec![numbers(&[0; 7])],
        vec![Input {
            kind: Kind::Bool,
            values: &[2],
            offsets: &[],
        }],
        vec![Input {
            kind: Kind::Text,
            values: &[255],
            offsets: &[0, 1],
        }],
        vec![Input {
            kind: Kind::Bytes,
            values: &[0],
            offsets: &[0, 2],
        }],
        vec![Input {
            kind: Kind::Bytes,
            values: &[0],
            offsets: &[1, 1],
        }],
    ] {
        assert_eq!(w.call(1, &args, true, &|| false), Err(Error::InvalidInput));
    }
    let bytes = vec![0; crate::MAX_BYTES / 2 + 1];
    let mut offsets = vec![0; 514];
    offsets[513] = bytes.len() as u32;
    let large = Input {
        kind: Kind::Bytes,
        values: &bytes,
        offsets: &offsets,
    };
    assert_eq!(
        w.call(513, &[large, large], true, &|| false),
        Err(Error::InputTooLarge)
    );
    assert_eq!(w.next, first);
    assert!(!w.requests.slot(first).ready(first));
}

#[test]
fn cancelled_host_unwind_reaps_in_flight_work() {
    let (worker, state) = peer(Behavior::Silent);
    let mut w = worker.unwrap();
    let data = vec![0; 4 * MAX_ROWS * 8];
    let checks = AtomicU32::new(0);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        w.call(4 * MAX_ROWS, &[numbers(&data)], true, &|| {
            assert!(checks.fetch_add(1, Relaxed) < 5, "host callback panic");
            false
        })
    }));
    assert!(result.is_err());
    assert_eq!(state.load(Relaxed), 2);
}

#[test]
fn final_use_is_only_sent_on_the_last_part() {
    let (worker, _) = peer(Behavior::Reverse);
    let mut w = worker.unwrap();
    let data = vec![0; 2 * MAX_ROWS * 8];
    for last_use in [false, true] {
        let n = w.next;
        w.call(2 * MAX_ROWS, &[numbers(&data)], last_use, &|| false)
            .unwrap();
        let hints = |ticket| w.requests.slot(ticket).header.load(Relaxed) & (FINAL_PART | LAST_USE);
        assert_eq!(hints(n), 0);
        assert_eq!(
            hints(n.wrapping_add(1)),
            if last_use {
                FINAL_PART | LAST_USE
            } else {
                FINAL_PART
            }
        );
    }
}

#[test]
fn spurious_wake_then_silent_publication() {
    // Use the real host wait path with a second view of each ring.
    let (worker, _) = peer(Behavior::Silent);
    let mut worker = worker.unwrap();
    let (requests, args) = Mapping::new(libc::F_SEAL_FUTURE_WRITE).unwrap();
    let (responses, results) = Mapping::new(0).unwrap();
    worker.requests = requests;
    worker.responses = responses;
    let mut process = worker.process.take().unwrap();
    let ticket = worker.next;
    let deadline = Instant::now() + Duration::from_secs(2);
    let publisher = std::thread::spawn(move || {
        let args = Mapping::map(&args, libc::PROT_READ).unwrap();
        let results = Mapping::map(&results, libc::PROT_READ | libc::PROT_WRITE).unwrap();
        let waiting = &args.slot(ticket).waiting;
        let sequence = &results.slot(ticket).sequence;
        while waiting.load(Acquire) == 0 {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        wake(sequence);
        std::thread::sleep(Duration::from_millis(5));
        sequence.store(ticket, Release);
        // No wake. A bounded recheck must eventually find this ticket.
    });
    worker
        .receive(&mut process, ticket, deadline, true, &|| false)
        .unwrap();
    assert!(worker.responses.slot(ticket).ready(ticket));
    publisher.join().unwrap();
}
