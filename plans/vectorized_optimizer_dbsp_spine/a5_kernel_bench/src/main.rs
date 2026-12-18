//! Single-threaded kernel comparisons for A5. Prints the best of 15 samples in ns per input row.
//! Every pair of variants checks that it computes the same result.

use std::hint::black_box;
use std::time::Instant;

use arrow_arith::aggregate::{max, sum};
use arrow_array::{Array, BooleanArray, Int64Array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_select::filter::FilterBuilder;

const ROWS: usize = 2_048;

fn time<R>(name: &str, rows: usize, mut f: impl FnMut() -> R) {
    let mut best = f64::MAX;
    for _ in 0..15 {
        let started = Instant::now();
        let mut done = 0;
        while done < 2_000_000 {
            black_box(f());
            done += rows;
        }
        best = best.min(started.elapsed().as_secs_f64() * 1e9 / done as f64);
    }
    println!("{name:<48}{best:>9.3}");
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

type Views = (Vec<u128>, Option<NullBuffer>);

/// The A1.1 row loop: add whole rows until one does not fit.
fn chunk_by_row(cols: &[Views], at: usize, max_rows: usize, max_bytes: usize) -> (usize, usize) {
    let row = |r: usize| {
        cols.iter().fold(64usize, |bytes, (views, nulls)| {
            let len = views[r] as u32 as usize;
            let valid = nulls.as_ref().is_none_or(|n| n.is_valid(r));
            bytes + if valid && len > 12 { len } else { 0 }
        })
    };
    let (mut count, mut bytes) = (1, row(at));
    while count < max_rows {
        let next = row(at + count);
        if bytes + next > max_bytes {
            break;
        }
        bytes += next;
        count += 1;
    }
    (count, bytes)
}

/// Sum each column's lengths first. A range that fits needs no row loop.
fn chunk_by_column(cols: &[Views], at: usize, max_rows: usize, max_bytes: usize) -> (usize, usize) {
    let mut total = 64 * max_rows;
    for (views, nulls) in cols {
        let long = |v: &u128| {
            let len = *v as u32;
            u64::from(if len > 12 { len } else { 0 })
        };
        let views = &views[at..at + max_rows];
        total += match nulls {
            None => views.iter().map(long).sum::<u64>() as usize,
            Some(n) => (views.iter().enumerate())
                .map(|(i, v)| if n.is_valid(at + i) { long(v) } else { 0 })
                .sum::<u64>() as usize,
        };
    }
    if total <= max_bytes {
        return (max_rows, total);
    }
    chunk_by_row(cols, at, max_rows, max_bytes)
}

/// Column sums over blocks of 64 rows, then rows inside the first block that does not fit.
fn chunk_by_block(cols: &[Views], at: usize, max_rows: usize, max_bytes: usize) -> (usize, usize) {
    const BLOCK: usize = 64;
    let (mut count, mut bytes) = (0, 0);
    while max_rows - count >= BLOCK {
        let (rows, next) = chunk_by_column(cols, at + count, BLOCK, max_bytes - bytes);
        if rows < BLOCK || bytes + next > max_bytes {
            break;
        }
        bytes += next;
        count += BLOCK;
    }
    if count < max_rows {
        let (rows, next) = chunk_by_row(cols, at + count, max_rows - count, max_bytes - bytes);
        if count == 0 || bytes + next <= max_bytes {
            return (count + rows, bytes + next);
        }
    }
    (count, bytes)
}

fn chunker() {
    println!("\n# chunk sizing, {ROWS} rows, 1 MiB limit");
    for width in [1usize, 4] {
        for (shape, wide_every) in [("narrow", usize::MAX), ("skewed", 64)] {
            for nullable in [false, true] {
                let column = |c: usize| {
                    let views = (0..ROWS).map(|i| match (i + c) % wide_every {
                        0 if wide_every != usize::MAX => 16_384u128,
                        _ => 8 + (i as u128 % 24),
                    });
                    let nulls = NullBuffer::from_iter((0..ROWS).map(|i| i % 7 != 0));
                    (views.collect(), nullable.then_some(nulls))
                };
                let cols: Vec<Views> = (0..width).map(column).collect();
                let walk = |f: fn(&[Views], usize, usize, usize) -> (usize, usize)| {
                    let (mut at, mut out) = (0, Vec::new());
                    while at < ROWS {
                        let (rows, bytes) = f(&cols, at, ROWS - at, 1 << 20);
                        out.push((rows, bytes));
                        at += rows;
                    }
                    out
                };
                assert_eq!(walk(chunk_by_row), walk(chunk_by_column));
                assert_eq!(walk(chunk_by_row), walk(chunk_by_block));
                let tag = format!(
                    "{width} col {shape}{}",
                    if nullable { " nullable" } else { "" }
                );
                time(&format!("{tag}: rows"), ROWS, || walk(chunk_by_row));
                time(&format!("{tag}: columns"), ROWS, || walk(chunk_by_column));
                time(&format!("{tag}: blocks"), ROWS, || walk(chunk_by_block));
            }
        }
    }
}

/// Group lookup plus one SUM update, over keys that are all present.
fn direct_index() {
    println!("\n# Int64 group lookup + SUM update");
    for groups in [100usize, 1_000, 65_536] {
        let keys: Vec<i64> = (0..ROWS * 64)
            .map(|i| (mix(i as u64) % groups as u64) as i64)
            .collect();
        let slots = groups.next_power_of_two() * 2;
        let mask = slots - 1;
        let mut table = vec![0u32; slots];
        let ids: Vec<u64> = (0..groups as u64).collect();
        for &key in &ids {
            let mut slot = mix(key ^ 77) as usize & mask;
            while table[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            table[slot] = key as u32 + 1;
        }
        let dense: Vec<u32> = (1..=groups as u32).collect();
        let mut hashed_sums = vec![0i64; groups];
        let mut dense_sums = vec![0i64; groups];
        let mut batch = 0;
        time(&format!("{groups} groups: hash"), ROWS, || {
            for &key in &keys[batch * ROWS..][..ROWS] {
                let mut slot = mix(key as u64 ^ 77) as usize & mask;
                let id = loop {
                    let id = table[slot];
                    if id != 0 && ids[id as usize - 1] == key as u64 {
                        break id;
                    }
                    slot = (slot + 1) & mask;
                };
                hashed_sums[id as usize - 1] = hashed_sums[id as usize - 1].wrapping_add(key);
            }
            batch = (batch + 1) % 64;
        });
        batch = 0;
        time(&format!("{groups} groups: direct"), ROWS, || {
            for &key in &keys[batch * ROWS..][..ROWS] {
                let at = key.wrapping_sub(black_box(0)) as u64 as usize;
                let id = dense.get(at).copied().filter(|&id| id != 0).unwrap();
                dense_sums[id as usize - 1] = dense_sums[id as usize - 1].wrapping_add(key);
            }
            batch = (batch + 1) % 64;
        });
        assert_eq!(hashed_sums, dense_sums);
    }
}

/// SUM and MAX of the rows a filter selects: gather them first, or mask them out as NULLs.
fn selected_aggregates() {
    println!("\n# SUM + MAX per Int64 column under a filter");
    for cols in [1usize, 4] {
        for percent in [1u64, 10, 25, 50, 90] {
            let mask = BooleanBuffer::collect_bool(ROWS, |i| mix(i as u64) % 100 < percent);
            let columns: Vec<Int64Array> = (0..cols)
                .map(|c| {
                    let nulls = NullBuffer::from_iter((0..ROWS).map(|i| i % 11 != c));
                    let values = (0..ROWS).map(|i| (i * 31 + c) as i64).collect::<Vec<_>>();
                    Int64Array::new(values.into(), Some(nulls))
                })
                .collect();
            let gathered = || {
                let filter = BooleanArray::new(mask.clone(), None);
                let filter = FilterBuilder::new(&filter).optimize().build();
                let mut out = Vec::with_capacity(cols);
                for column in &columns {
                    let rows = filter.filter(column).unwrap();
                    let rows = rows.as_any().downcast_ref::<Int64Array>().unwrap();
                    out.push((sum(rows), max(rows)));
                }
                out
            };
            let masked = || {
                let selected = Some(NullBuffer::new(mask.clone()));
                let mut out = Vec::with_capacity(cols);
                for column in &columns {
                    let nulls = NullBuffer::union(column.nulls(), selected.as_ref());
                    let rows = Int64Array::new(column.values().clone(), nulls);
                    out.push((sum(&rows), max(&rows)));
                }
                out
            };
            assert_eq!(gathered(), masked());
            time(&format!("{cols} col {percent}%: gather"), ROWS, gathered);
            time(&format!("{cols} col {percent}%: mask"), ROWS, masked);
        }
    }
}

fn main() {
    println!("{:<48}{:>9}", "variant", "ns/row");
    chunker();
    direct_index();
    selected_aggregates();
}
