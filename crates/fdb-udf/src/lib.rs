#![no_std]
#![doc = include_str!("../README.md")]

use core::{ffi::c_void, mem::offset_of, slice};

#[doc(hidden)]
pub mod runtime;

/// Limits on one part of a logical batch.
pub const MAX_ROWS: usize = 512;
pub const MAX_ENTRIES: usize = 8;
pub const MAX_BYTES: usize = 4 * 1024 * 1024;
pub const OK: i64 = -1;

/// V1 worker-local descriptor. See `include/fdb_udf.h` for the buffer
/// invariants. No pointers are passed between processes.
#[repr(C)]
pub struct Batch {
    pub rows: usize,
    pub args: [*const c_void; MAX_ENTRIES],
    pub out: *mut c_void,
    pub nulls: *mut u8,
    pub out_bytes: *mut u8,
    pub capacity: usize,
}

pub type Function = unsafe extern "C" fn(*const Batch) -> i64;
pub type Init = unsafe extern "C" fn(*mut u8, usize);

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(size_of::<Batch>() == 104);
    assert!(align_of::<Batch>() == 8);
    assert!(offset_of!(Batch, rows) == 0);
    assert!(offset_of!(Batch, args) == 8);
    assert!(offset_of!(Batch, out) == 72);
    assert!(offset_of!(Batch, nulls) == 80);
    assert!(offset_of!(Batch, out_bytes) == 88);
    assert!(offset_of!(Batch, capacity) == 96);
};

/// A zero-based row in this part.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Failed(pub usize);

/// Borrowed BYTES or UTF-8 TEXT input for a batch function.
pub struct VarColumn<'a> {
    offsets: &'a [u32],
    bytes: &'a [u8],
}

impl<'a> VarColumn<'a> {
    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, row: usize) -> &'a [u8] {
        &self.bytes[self.offsets[row] as usize..self.offsets[row + 1] as usize]
    }

    pub fn text(&self, row: usize) -> &'a str {
        core::str::from_utf8(self.get(row)).unwrap()
    }
}

/// Append one result per row in order. A capacity failure is final.
pub struct VarOutput<'a> {
    offsets: &'a mut [u32],
    bytes: &'a mut [u8],
    nulls: &'a mut [u8],
    row: usize,
}

impl VarOutput<'_> {
    pub fn push(&mut self, value: Option<&[u8]>) -> Result<(), Failed> {
        let start = self.offsets[self.row] as usize;
        let bytes = value.unwrap_or_default();
        if bytes.len() > self.bytes.len() - start {
            return Err(Failed(self.row));
        }
        let end = start + bytes.len();
        self.bytes[start..end].copy_from_slice(bytes);
        self.nulls[self.row] = value.is_none() as u8;
        self.row += 1;
        self.offsets[self.row] = end as u32;
        Ok(())
    }
}

/// Fixed-width result with explicit NULL bytes.
pub struct Nullable<'a, T> {
    pub values: &'a mut [T],
    pub nulls: &'a mut [u8],
}

#[doc(hidden)]
pub mod glue {
    use super::*;

    /// # Safety
    /// Implementations must describe exactly their V1 pointer consumption.
    pub unsafe trait Argument<'a>: Sized {
        const ENTRIES: usize;
        const OUTPUT: bool = false;
        const SCALAR: bool = false;

        /// # Safety
        /// The descriptor must match the declared signature. Buffers must
        /// satisfy the V1 contract for 'a. Construct each output only once.
        unsafe fn read(b: &'a Batch, index: usize, row: usize) -> Self;
    }

    pub trait Return {
        /// # Safety
        /// The worker must provide a matching V1 result for this row.
        unsafe fn write(self, b: &Batch, row: usize) -> Result<(), Failed>;
    }

    macro_rules! fixed {
        ($($ty:ty),*) => {$(
            // SAFETY: one naturally aligned value array, BOOL is 0 or 1.
            unsafe impl<'a> Argument<'a> for &'a [$ty] {
                const ENTRIES: usize = 1;
                unsafe fn read(b: &'a Batch, index: usize, _: usize) -> Self {
                    // SAFETY: one initialized value per row, live for 'a.
                    unsafe { slice::from_raw_parts(b.args[index].cast(), b.rows) }
                }
            }

            // SAFETY: the same array as above, indexed at the current row.
            unsafe impl<'a> Argument<'a> for $ty {
                const SCALAR: bool = true;
                const ENTRIES: usize = 1;
                unsafe fn read(b: &'a Batch, index: usize, row: usize) -> Self {
                    // SAFETY: the wrapper iterates only over valid rows.
                    unsafe { <&[$ty]>::read(b, index, row)[row] }
                }
            }

            // SAFETY: the single output consumes no input entries.
            unsafe impl<'a> Argument<'a> for &'a mut [$ty] {
                const ENTRIES: usize = 0;
                const OUTPUT: bool = true;
                unsafe fn read(b: &'a Batch, _: usize, _: usize) -> Self {
                    // SAFETY: exclusive aligned zeroed result for 'a.
                    unsafe { slice::from_raw_parts_mut(b.out.cast(), b.rows) }
                }
            }

            // SAFETY: a single output with a separate validity array.
            unsafe impl<'a> Argument<'a> for Nullable<'a, $ty> {
                const ENTRIES: usize = 0;
                const OUTPUT: bool = true;
                unsafe fn read(b: &'a Batch, index: usize, row: usize) -> Self {
                    // SAFETY: output and null bytes are disjoint and exclusive.
                    unsafe {
                        Self {
                            values: <&mut [$ty]>::read(b, index, row),
                            nulls: slice::from_raw_parts_mut(b.nulls, b.rows),
                        }
                    }
                }
            }

            impl Return for $ty {
                unsafe fn write(self, b: &Batch, row: usize) -> Result<(), Failed> {
                    // SAFETY: the wrapper writes one aligned slot per row.
                    unsafe { b.out.cast::<Self>().add(row).write(self) };
                    Ok(())
                }
            }
        )*};
    }
    fixed!(bool, i32, i64, u64, f32, f64);

    // SAFETY: V1 offsets followed by the corresponding bytes.
    unsafe impl<'a> Argument<'a> for VarColumn<'a> {
        const ENTRIES: usize = 2;
        unsafe fn read(b: &'a Batch, index: usize, _: usize) -> Self {
            // SAFETY: valid offsets include the terminal byte length.
            unsafe {
                let offsets: &[u32] = slice::from_raw_parts(b.args[index].cast(), b.rows + 1);
                Self {
                    offsets,
                    bytes: slice::from_raw_parts(
                        b.args[index + 1].cast(),
                        offsets[b.rows] as usize,
                    ),
                }
            }
        }
    }

    // SAFETY: two entries exactly as for VarColumn.
    unsafe impl<'a> Argument<'a> for &'a [u8] {
        const SCALAR: bool = true;
        const ENTRIES: usize = 2;
        unsafe fn read(b: &'a Batch, index: usize, row: usize) -> Self {
            // SAFETY: the input lives for 'a and row is in bounds.
            unsafe { VarColumn::read(b, index, row).get(row) }
        }
    }

    // SAFETY: UTF-8 checked by the author wrapper.
    unsafe impl<'a> Argument<'a> for &'a str {
        const SCALAR: bool = true;
        const ENTRIES: usize = 2;
        unsafe fn read(b: &'a Batch, index: usize, row: usize) -> Self {
            // SAFETY: the input lives for 'a and row is in bounds.
            unsafe { VarColumn::read(b, index, row).text(row) }
        }
    }

    // SAFETY: the sole output uses three distinct writable arrays.
    unsafe impl<'a> Argument<'a> for VarOutput<'a> {
        const ENTRIES: usize = 0;
        const OUTPUT: bool = true;
        unsafe fn read(b: &'a Batch, _: usize, row: usize) -> Self {
            // SAFETY: V1 supplies initialized exclusive output buffers of
            // these lengths. The worker zeros the initial offset.
            unsafe {
                Self {
                    offsets: slice::from_raw_parts_mut(b.out.cast(), b.rows + 1),
                    bytes: slice::from_raw_parts_mut(b.out_bytes, b.capacity),
                    nulls: slice::from_raw_parts_mut(b.nulls, b.rows),
                    row,
                }
            }
        }
    }

    impl Return for &[u8] {
        unsafe fn write(self, b: &Batch, row: usize) -> Result<(), Failed> {
            // SAFETY: scalar outputs are written once in row order.
            unsafe { VarOutput::read(b, 0, row).push(Some(self)) }
        }
    }

    impl Return for &str {
        unsafe fn write(self, b: &Batch, row: usize) -> Result<(), Failed> {
            // SAFETY: TEXT shares the BYTES output layout.
            unsafe { self.as_bytes().write(b, row) }
        }
    }

    impl<T: Return> Return for Option<T> {
        unsafe fn write(self, b: &Batch, row: usize) -> Result<(), Failed> {
            // SAFETY: same output layout as T. V1 uses a non-null byte
            // base even for a zero-capacity variable output.
            unsafe {
                if let Some(value) = self {
                    value.write(b, row)
                } else if b.out_bytes.is_null() {
                    b.nulls.add(row).write(1);
                    Ok(())
                } else {
                    VarOutput::read(b, 0, row).push(None)
                }
            }
        }
    }

    impl<T: Return> Return for Result<T, ()> {
        unsafe fn write(self, b: &Batch, row: usize) -> Result<(), Failed> {
            // SAFETY: success has T's layout. Failure writes nothing.
            unsafe { self.map_err(|()| Failed(row))?.write(b, row) }
        }
    }
}

/// Define one exported function for a whole part. Use slice inputs and
/// one writable output. Return `Err(Failed(row))` on failure.
#[macro_export]
macro_rules! batch {
    ($name:ident($($arg:ident: $ty:ty),* $(,)?) -> $ret:ty $body:block) => {
        /// # Safety
        /// Requires a matching V1 batch and exclusive worker scratch.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(raw: *const $crate::Batch) -> i64 {
            use $crate::glue::Argument;
            const {
                assert!(0 $(+ <$ty>::ENTRIES)* <= $crate::MAX_ENTRIES);
                assert!(0 $(+ <$ty>::OUTPUT as usize)* == 1);
                $(assert!(!<$ty>::SCALAR);)*
            }
            fn run($($arg: $ty),*) -> $ret $body
            // SAFETY: single-threaded entry, no live allocations from a
            // previous call. The signature has exactly one output.
            let b = unsafe { $crate::runtime::SCRATCH.reset(); &*raw };
            let mut index = 0;
            $(
                // SAFETY: advance by the declared V1 width of each parameter.
                let $arg: $ty = unsafe { <$ty>::read(b, index, 0) };
                index += <$ty>::ENTRIES;
            )*
            let _ = index;
            match run($($arg),*) {
                Ok(()) => $crate::OK,
                Err($crate::Failed(row)) => {
                    assert!(row < b.rows);
                    row as i64
                }
            }
        }
    };
}

/// Define one exported scalar function. Return `Option<T>` for nullable
/// output or `Result<T, ()>` to report the current row.
#[macro_export]
macro_rules! scalar {
    ($name:ident($($arg:ident: $ty:ty),* $(,)?) -> $ret:ty $body:block) => {
        /// # Safety
        /// Requires a matching V1 batch and exclusive worker scratch.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(raw: *const $crate::Batch) -> i64 {
            use $crate::glue::Argument;
            const {
                assert!(0 $(+ <$ty>::ENTRIES)* <= $crate::MAX_ENTRIES);
                $(assert!(<$ty>::SCALAR && !<$ty>::OUTPUT);)*
            }
            // SAFETY: the worker calls serially with valid buffers. All
            // allocations of the previous call have expired.
            let b = unsafe { $crate::runtime::SCRATCH.reset(); &*raw };
            for row in 0..b.rows {
                let mut index = 0;
                $(
                    // SAFETY: in-bounds row of the next matching V1 column.
                    let $arg: $ty = unsafe { <$ty>::read(b, index, row) };
                    index += <$ty>::ENTRIES;
                )*
                let _ = index;
                let value = (|| -> $ret { $body })();
                // SAFETY: one write per row, in order, of the declared type.
                if unsafe { $crate::glue::Return::write(value, b, row) }.is_err() {
                    return row as i64;
                }
            }
            $crate::OK
        }
    };
}
