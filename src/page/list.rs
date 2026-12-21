//! Schema-directed V1 payload of a PAX list slot. Only valid elements occupy data bytes.
use crate::error::{Error, Result};
use crate::types::{
    DataType, MAX_ARRAY_ELEMENTS, Value, decode_bytes, decode_str, encode_bytes, read_exact,
    read_slice, read_u8, read_u32,
};

pub(crate) fn packed_len(values: &[Value]) -> usize {
    let mut bytes = 5;
    let mut bools = 0usize;
    let mut nulls = false;
    for v in values {
        bytes += match v {
            Value::Null => {
                nulls = true;
                0
            }
            Value::Bool(_) => {
                bools += 1;
                0
            }
            Value::Int32(_) | Value::Float32(_) => 4,
            Value::Int64(_) | Value::UInt64(_) | Value::Timestamp(_) | Value::Float64(_) => 8,
            Value::VarChar(s) => 4 + s.len(),
            Value::VarBytes(b) => 4 + b.len(),
            Value::List { values, .. } => 4 + packed_len(values),
        };
    }
    bytes + bools.div_ceil(8) + if nulls { values.len().div_ceil(8) } else { 0 }
}

pub(super) fn encode_pax_list(values: &[Value]) -> Result<Vec<u8>> {
    let n = packed_len(values);
    if n > u32::MAX as usize {
        return Err(Error::InvalidSchema(
            "array exceeds PAX slot capacity".into(),
        ));
    }
    let mut out = Vec::with_capacity(n);
    encode(values, &mut out);
    debug_assert_eq!(out.len(), n);
    Ok(out)
}

fn encode(values: &[Value], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    let nulls = values.contains(&Value::Null);
    out.push(u8::from(nulls));
    let bitmap = out.len();
    if nulls {
        out.resize(bitmap + values.len().div_ceil(8), 0);
    }
    let mut bit = 0;
    for (i, v) in values.iter().enumerate() {
        if matches!(v, Value::Null) {
            continue;
        }
        if nulls {
            out[bitmap + i / 8] |= 1 << (i % 8);
        }
        match v {
            Value::Null => unreachable!(),
            Value::Bool(x) => {
                if bit == 0 {
                    out.push(0);
                }
                *out.last_mut().unwrap() |= u8::from(*x) << bit;
                bit = (bit + 1) % 8;
            }
            Value::Int32(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::Int64(x) | Value::Timestamp(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::UInt64(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::Float32(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::Float64(x) => out.extend_from_slice(&x.to_le_bytes()),
            Value::VarChar(s) => encode_bytes(s.as_bytes(), out),
            Value::VarBytes(b) => encode_bytes(b, out),
            Value::List { values, .. } => {
                let pos = out.len();
                out.extend_from_slice(&[0; 4]);
                encode(values, out);
                let len = (out.len() - pos - 4) as u32;
                out[pos..pos + 4].copy_from_slice(&len.to_le_bytes());
            }
        }
    }
}

pub(super) fn decode_pax_list(dt: DataType, bytes: &[u8]) -> Result<Value> {
    let mut remaining = MAX_ARRAY_ELEMENTS;
    decode(dt, bytes, &mut remaining)
}

fn decode(dt: DataType, mut input: &[u8], remaining: &mut usize) -> Result<Value> {
    let DataType::List { elem, depth } = dt else {
        unreachable!()
    };
    let child = dt.element_type().unwrap();
    let len = read_u32(&mut input)? as usize;
    *remaining = remaining
        .checked_sub(len)
        .ok_or_else(|| Error::InvalidSchema("too many array elements".into()))?;
    let validity = match read_u8(&mut input)? {
        0 => None,
        1 => Some(read_slice(&mut input, len.div_ceil(8))?),
        _ => return Err(Error::InvalidSchema("invalid array flags".into())),
    };
    // A corrupt large count with a truncated payload must not trigger a full allocation.
    let mut values = Vec::with_capacity(len.min(4096));
    let mut bits = 0;
    let mut bit = 0;
    for i in 0..len {
        if validity.is_some_and(|b| b[i / 8] & (1 << (i % 8)) == 0) {
            values.push(Value::Null);
            continue;
        }
        values.push(match child {
            DataType::Bool => {
                if bit == 0 {
                    bits = read_u8(&mut input)?;
                }
                let v = bits & (1 << bit) != 0;
                bit = (bit + 1) % 8;
                Value::Bool(v)
            }
            DataType::Int32 => Value::Int32(i32::from_le_bytes(read_exact(&mut input)?)),
            DataType::Int64 => Value::Int64(i64::from_le_bytes(read_exact(&mut input)?)),
            DataType::UInt64 => Value::UInt64(u64::from_le_bytes(read_exact(&mut input)?)),
            DataType::Timestamp => Value::Timestamp(i64::from_le_bytes(read_exact(&mut input)?)),
            DataType::Float32 => Value::Float32(f32::from_le_bytes(read_exact(&mut input)?)),
            DataType::Float64 => Value::Float64(f64::from_le_bytes(read_exact(&mut input)?)),
            DataType::VarChar => Value::VarChar(decode_str(&mut input)?),
            DataType::VarBytes => Value::VarBytes(decode_bytes(&mut input)?),
            DataType::List { .. } => {
                let n = read_u32(&mut input)? as usize;
                decode(child, read_slice(&mut input, n)?, remaining)?
            }
        });
    }
    if !input.is_empty() {
        return Err(Error::InvalidSchema("trailing bytes in PAX array".into()));
    }
    Ok(Value::List {
        elem,
        depth,
        values,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ScalarType;

    #[test]
    fn packed_bools_skip_nulls_and_check_lengths_and_flags() {
        let elem = ScalarType::Bool;
        let dt = DataType::List {
            elem,
            depth: std::num::NonZeroU8::MIN,
        };
        let mut values = vec![Value::Bool(true); 10];
        values[2] = Value::Null;
        values[4] = Value::Bool(false);
        let mut bytes = encode_pax_list(&values).unwrap();
        assert_eq!(bytes, [10, 0, 0, 0, 1, 0xfb, 3, 0xf7, 1]);
        assert_eq!(
            decode_pax_list(dt, &bytes).unwrap(),
            Value::List {
                elem,
                depth: std::num::NonZeroU8::MIN,
                values
            }
        );
        for i in 0..bytes.len() {
            assert!(decode_pax_list(dt, &bytes[..i]).is_err());
        }
        bytes[4] = 3;
        assert!(decode_pax_list(dt, &bytes).is_err());
        bytes[4] = 1;
        bytes.push(0);
        assert!(decode_pax_list(dt, &bytes).is_err());
        bytes[..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_pax_list(dt, &bytes).is_err());
    }
}
