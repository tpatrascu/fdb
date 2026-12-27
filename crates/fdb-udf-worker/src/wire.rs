//! V1 shared layout, used by the host and the separate executable.
//!
//! Each ring has one writer. The host writes requests and the worker writes
//! responses. Ticket n uses slot n % 4, initialized to n - 4 (wrapping u32).
//! The host reuses it only after retiring n in order. At most four tickets
//! are outstanding so even zero after wrap differs from the previous ticket.
//! Publication is release, observation acquire. This orders cooperative peers,
//! but never licenses normal host reads of response memory (NU-12).
//!
//! A waiter announces itself in its OWN ring, fences and checks the other
//! sequence again before FUTEX_WAIT. The publisher fences after publication
//! before inspecting that flag. Thus either the waiter sees the ticket or
//! the publisher wakes it. A forged flag can at most cost a wake or delay a
//! host until its bounded recheck. Neither flag is evidence of progress.

use crate::{MAX_BYTES, MAX_ENTRIES, MAX_ROWS};
use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};
use std::time::Duration;

pub const SLOTS: usize = 4;
/// Exercise wraparound including ticket zero on every long-lived channel.
pub const FIRST: u32 = u32::MAX - 1;
pub const PAYLOAD: usize = MAX_BYTES + MAX_ROWS * MAX_ENTRIES * 8 + 64;
pub const MAGIC: u32 = u32::from_le_bytes(*b"UDF1");
pub const MAX_EXPORT: usize = 255;
pub const READY: u32 = 1;
pub const INVALID: u32 = 2;
pub const MISSING: u32 = 3;
pub const DENIED: u32 = 4;
pub const INITIALIZING: u32 = 5;
pub const FINAL_PART: u64 = 1 << 10;
pub const LAST_USE: u64 = 1 << 11;
pub const ROW_MASK: u64 = 1023;
pub const EXTENDED: u32 = 63;

#[repr(C)]
pub struct Startup {
    pub magic: u32,
    pub first: u32,
    pub pauses: u32,
    pub width: u32,
    pub capacity: u32,
    pub validate: u32,
    pub memory: u64,
    pub name_len: u32,
    pub name: [u8; MAX_EXPORT],
}

#[repr(C, align(64))]
pub struct Ring {
    pub state: AtomicU32,
    pub startup: UnsafeCell<Startup>,
    pub slots: [Slot; SLOTS],
}

impl Ring {
    pub fn slot(&self, ticket: u32) -> &Slot {
        &self.slots[ticket as usize % SLOTS]
    }
}

#[repr(C, align(64))]
pub struct Slot {
    pub sequence: AtomicU32,
    pub waiting: AtomicU32,
    /// Request: 10 row bits, two hints, four entry-count bits and eight
    /// six-bit byte offsets. Larger offsets use an out-of-line table.
    /// Response: signed V1 status. The payload starts in this cache line.
    pub header: AtomicU64,
    pub data: UnsafeCell<[u8; PAYLOAD]>,
    pub extended: UnsafeCell<[u32; MAX_ENTRIES]>,
}

const _: () = {
    assert!(std::mem::offset_of!(Slot, data) == 16);
    assert!(align_of::<Slot>() == 64);
};

impl Slot {
    pub fn publish(&self, ticket: u32, other: &Self) {
        self.sequence.store(ticket, Ordering::Release);
        fence(Ordering::SeqCst);
        if other.waiting.load(Ordering::Relaxed) != 0 {
            wake(&self.sequence);
        }
    }

    pub fn ready(&self, ticket: u32) -> bool {
        self.sequence.load(Ordering::Acquire) == ticket
    }

    /// The caller checks its deadline and cancellation between waits.
    pub fn sleep(&self, ticket: u32, own: &Self, timeout: Option<Duration>) {
        own.waiting.store(1, Ordering::SeqCst);
        let seen = self.sequence.load(Ordering::Acquire);
        if seen != ticket {
            wait(&self.sequence, seen, timeout);
        }
        own.waiting.store(0, Ordering::Relaxed);
    }
}

pub fn wait(word: &AtomicU32, expected: u32, timeout: Option<Duration>) {
    let ts = timeout.map(|d| libc::timespec {
        tv_sec: d.as_secs() as i64,
        tv_nsec: d.subsec_nanos() as i64,
    });
    // SAFETY: word is naturally aligned in a live shared mapping. The kernel
    // only compares it, and the optional timespec lives through the syscall.
    unsafe {
        libc::syscall(
            libc::SYS_futex,
            word.as_ptr(),
            libc::FUTEX_WAIT,
            expected,
            ts.as_ref().map_or(std::ptr::null(), std::ptr::from_ref),
            0,
            0,
        );
    }
}

pub fn wake(word: &AtomicU32) {
    // SAFETY: only the aligned live word identifies the shared futex.
    unsafe {
        libc::syscall(libc::SYS_futex, word.as_ptr(), libc::FUTEX_WAKE, 1, 0, 0, 0);
    }
}

pub fn poll(word: &AtomicU32, expected: u32, pauses: u32) {
    for _ in 0..pauses {
        if word.load(Ordering::Acquire) == expected {
            break;
        }
        std::hint::spin_loop();
    }
}
