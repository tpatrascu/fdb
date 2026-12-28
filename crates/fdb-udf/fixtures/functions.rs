#![no_std]

extern crate alloc;

use alloc::vec::Vec;
use fdb_udf::{Failed, VarColumn, VarOutput};

fdb_udf::runtime!();

fdb_udf::scalar!(gross(net: i64, percent: i64) -> i64 {
    net.wrapping_add(net.wrapping_mul(percent) / 100)
});

fdb_udf::batch!(scale(values: &[f64], factor: &[f64], out: &mut [f64]) -> Result<(), Failed> {
    for i in 0..out.len() {
        out[i] = values[i] * factor[i];
    }
    Ok(())
});

fdb_udf::scalar!(label(s: &str, keep: bool) -> Option<&str> {
    keep.then_some(s)
});

fdb_udf::batch!(copy_bytes(input: VarColumn, output: VarOutput) -> Result<(), Failed> {
    let mut output = output;
    for i in 0..input.len() {
        output.push(Some(input.get(i)))?;
    }
    Ok(())
});

fdb_udf::scalar!(checked(x: i32) -> Result<i32, ()> {
    if x < 0 { Err(()) } else { Ok(x) }
});

fdb_udf::scalar!(reserve(n: u64) -> bool {
    let mut v = Vec::<u8>::new();
    v.try_reserve_exact(n as usize).is_ok()
});

// Eight entries including two offset/byte pairs.
fdb_udf::scalar!(mixed(
    n: i32, text: &str, x: f32, bytes: &[u8], t: i64, keep: bool
) -> Option<i64> {
    keep.then_some(n as i64 + text.len() as i64 + x as i64 + bytes.len() as i64 + t)
});

fdb_udf::batch!(nonnegative(values: &[i32], out: fdb_udf::Nullable<i32>) -> Result<(), Failed> {
    for (row, &value) in values.iter().enumerate() {
        if value == i32::MIN {
            return Err(Failed(row));
        }
        if value < 0 {
            out.nulls[row] = 1;
        } else {
            out.values[row] = value;
        }
    }
    Ok(())
});

// Bit-preserving identity functions for the remaining V1 column widths.
fdb_udf::scalar!(copy_bool(x: bool) -> bool { x });
fdb_udf::scalar!(copy_i32(x: i32) -> i32 { x });
fdb_udf::scalar!(copy_f32(x: f32) -> f32 { x });
