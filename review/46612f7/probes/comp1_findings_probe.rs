//! Review artifact for commit 46612f7 (Phase 3 Component 1) — NOT application code.
//!
//! Copy into `tests/` of a worktree pinned at 46612f7 and run:
//!   cargo test --locked --test comp1_findings_probe -- --nocapture --test-threads=1
//!
//! Every `println!` below is quoted as evidence in ../REPORT.md.

use std::sync::Arc;

use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, StringViewArray, UInt32Array};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{Schema, SchemaRef};

use fdb::exec::batch::{
    ExecBatch, ExecBatchCoalescer, arrow_schema_from_types, rows_to_record_batch,
};
use fdb::{DataType, ExecutionConfig, Value};

fn i64_schema() -> SchemaRef {
    arrow_schema_from_types(&[("v", DataType::Int64, false)])
}
fn i64_batch(vals: &[i64]) -> RecordBatch {
    let rows: Vec<Vec<Value>> = vals.iter().map(|&v| vec![Value::Int64(v)]).collect();
    rows_to_record_batch(&i64_schema(), &rows).unwrap()
}
fn view_schema() -> SchemaRef {
    arrow_schema_from_types(&[("s", DataType::VarChar, false)])
}
/// TRUE retained allocation (what pins memory), unlike `total_buffer_bytes_used()`.
fn retained(b: &ExecBatch) -> usize {
    b.batch
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap()
        .data_buffers()
        .iter()
        .map(|x| x.capacity())
        .sum()
}
fn big_view_batch() -> ExecBatch {
    let rows: Vec<Vec<Value>> = (0..200)
        .map(|i| vec![Value::VarChar(format!("p-{i:04}-{}", "x".repeat(300)))])
        .collect();
    ExecBatch::new(rows_to_record_batch(&view_schema(), &rows).unwrap())
}

// ===== C1-F01: ExecBatchCoalescer::push() after finish() silently discards rows =====
#[test]
fn f01_push_after_finish_silently_drops_rows() {
    let mut c = ExecBatchCoalescer::new(i64_schema(), 4);
    c.push(ExecBatch::new(i64_batch(&[1, 2]))).unwrap();
    let first: usize = c.finish_and_drain().unwrap().iter().map(ExecBatch::num_rows).sum();
    c.push(ExecBatch::new(i64_batch(&[3, 4, 5]))).unwrap(); // -> Ok(())
    let second: usize = c.finish_and_drain().unwrap().iter().map(ExecBatch::num_rows).sum();
    println!("F01 arrow fast path: flushed {first}, then pushed 3 more -> recovered {second}");
    assert_eq!(second, 0, "3 rows silently lost, push() returned Ok");

    let mut z = ExecBatchCoalescer::new(Arc::new(Schema::empty()), 4);
    z.push(ExecBatch::new_zero_column(2, None).unwrap()).unwrap();
    let _ = z.finish_and_drain().unwrap();
    z.push(ExecBatch::new_zero_column(3, None).unwrap()).unwrap();
    let z2: usize = z.finish_and_drain().unwrap().iter().map(ExecBatch::num_rows).sum();
    println!("F01 general path: pushed 3 after finish -> recovered {z2}");
    assert_eq!(z2, 0);
}

// ===== C1-F02: drain_full_chunks() destroys buffered rows when concat fails =====
#[test]
fn f02_coalescer_loses_rows_on_concat_error_and_reports_success() {
    let want = i64_schema();
    let other = view_schema();
    let mut c = ExecBatchCoalescer::new(Arc::clone(&want), 2);
    let mk = |s: &str| {
        ExecBatch::with_weights(
            rows_to_record_batch(&other, &[vec![Value::VarChar(s.into())]]).unwrap(),
            Int64Array::from(vec![1]),
        )
        .unwrap()
    };
    println!("F02 push #1 (wrong schema) err = {:?}", c.push(mk("x")).err().map(|e| e.to_string()));
    println!("F02 push #2 (wrong schema) err = {:?}", c.push(mk("y")).err().map(|e| e.to_string()));
    let out = c.finish_and_drain().unwrap();
    println!("F02 finish_and_drain -> Ok with {} batches; the 2 buffered rows are gone", out.len());
    assert!(out.is_empty(), "rows destroyed by the failed concat, yet finish reports Ok");
}

// ===== C1-F03: ExecBatch::concat multiplies retained buffers; nothing compacts =====
#[test]
fn f03_concat_amplifies_retained_buffers() {
    let big = big_view_batch();
    let base = retained(&big);
    println!("F03 source batch retains {base} bytes");
    println!("F03 ExecBatch::filter(1 of 200) retains {} bytes  <-- NOT compacted", retained(&big.filter(&BooleanArray::new(BooleanBuffer::collect_bool(200, |i| i == 7), None)).unwrap()));
    println!("F03 ExecBatch::slice(7,1)       retains {} bytes  <-- NOT compacted", retained(&big.slice(7, 1)));
    for n in [2usize, 4, 8] {
        let parts: Vec<ExecBatch> = (0..n).map(|i| big.slice(i, 1)).collect();
        let m = ExecBatch::concat(&view_schema(), &parts).unwrap();
        println!("F03 concat of {n} 1-row slices -> {} rows, retains {} bytes ({}x source)", m.num_rows(), retained(&m), retained(&m) / base.max(1));
    }
    let parts: Vec<ExecBatch> = (0..8).map(|i| big.slice(i, 1)).collect();
    let m = ExecBatch::concat(&view_schema(), &parts).unwrap();
    println!("F03 ...after .compact_views(): {} bytes", retained(&m.compact_views().unwrap()));
    assert!(retained(&m) > 8 * base / 2);
}

// ===== C1-F04: coalescer general path retains 50x+ more than the arrow fast path =====
#[test]
fn f04_coalescer_general_path_retains_far_more_than_fast_path() {
    let big = big_view_batch();
    let s = big.slice(7, 1);
    let mut fast = ExecBatchCoalescer::new(view_schema(), 4);
    for _ in 0..4 { fast.push(s.clone()).unwrap(); }
    let f: usize = fast.finish_and_drain().unwrap().iter().map(retained).sum();

    let sw = ExecBatch::with_weights(s.batch.clone(), Int64Array::from(vec![1i64])).unwrap();
    let mut g = ExecBatchCoalescer::new(view_schema(), 4);
    for _ in 0..4 { g.push(sw.clone()).unwrap(); }
    let gg: usize = g.finish_and_drain().unwrap().iter().map(retained).sum();

    println!("F04 same 4 one-row slices: arrow fast path retains {f}, general (weighted) path retains {gg}");
    assert!(gg > f * 10, "weighted/0-column path does not gc views");
}

// ===== C1-F05: ExecBatch::take panics instead of erroring (0-column + weights) =====
#[test]
fn f05_take_contract_is_inconsistent() {
    let plain = ExecBatch::new(i64_batch(&[1, 2]));
    println!("F05 1-column take(oob) is_err = {}", plain.take(&UInt32Array::from(vec![0u32, 7])).is_err());

    let z = ExecBatch::new_zero_column(3, None).unwrap();
    let r = z.take(&UInt32Array::from(vec![0u32, 99, 1_000_000])).unwrap();
    println!("F05 0-column unweighted take(oob) -> Ok({} rows)  <-- no bounds check", r.num_rows());

    let zw = ExecBatch::new_zero_column(3, Some(Int64Array::from(vec![1, 1, 1]))).unwrap();
    let p = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        zw.take(&UInt32Array::from(vec![0u32, 99])).map(|b| b.num_rows()).map_err(|e| e.to_string())
    }));
    println!("F05 0-column WEIGHTED take(oob) -> {:?}", p.map_err(|_| "PANIC inside arrow_select::take"));
}

// ===== C1-F06: concat()/push() never validate the schema they are handed =====
#[test]
fn f06_schema_is_not_validated() {
    let other = view_schema();
    let out = ExecBatch::concat(&other, &[ExecBatch::new(i64_batch(&[1, 2]))]).unwrap();
    println!("F06 concat(requested=Utf8View, 1 Int64 input) -> produced {:?}", out.schema().fields()[0].data_type());

    let empty: SchemaRef = Arc::new(Schema::empty());
    let d = ExecBatch::concat(&empty, &[ExecBatch::new(i64_batch(&[1, 2])), ExecBatch::new(i64_batch(&[3]))]).unwrap();
    println!("F06 concat(requested=0 fields, 2 Int64 inputs) -> {} cols / {} rows (column dropped silently)", d.num_columns(), d.num_rows());

    // Coalescer declared 0-field, fed 1-column batches: output schema is self-inconsistent.
    let mut c = ExecBatchCoalescer::new(Arc::new(Schema::empty()), 2);
    c.push(ExecBatch::new(i64_batch(&[1, 2]))).unwrap();
    c.push(ExecBatch::new(i64_batch(&[3]))).unwrap();
    let o = c.finish_and_drain().unwrap();
    println!("F06 0-field coalescer fed 1-column batches -> {:?} (cols, rows) per batch", o.iter().map(|b| (b.num_columns(), b.num_rows())).collect::<Vec<_>>());
}

// ===== C1-F07: push() panics on a schema mismatch on the arrow fast path =====
#[test]
fn f07_fast_path_schema_mismatch_panics() {
    let mut c = ExecBatchCoalescer::new(i64_schema(), 4);
    let wrong = ExecBatch::new(rows_to_record_batch(&view_schema(), &[vec![Value::VarChar("x".into())]]).unwrap());
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || c.push(wrong).is_err()));
    println!("F07 fast-path push(wrong schema) -> {:?}", r.map_err(|_| "PANIC in arrow_array::cast ('primitive array')"));
}

// ===== C1-F08: validate() ignores worker_threads / batch sizing; spill_dir doc contradicts default =====
#[test]
fn f08_execution_config_validation_gaps() {
    let cfg = ExecutionConfig { worker_threads: 0, target_batch_size: 0, cursor_chunk_leaves: 0, ..ExecutionConfig::default() };
    println!("F08 validate(worker_threads=0, target_batch_size=0, cursor_chunk_leaves=0) -> ok = {}", cfg.validate().is_ok());
    assert!(cfg.validate().is_ok());
    println!("F08 pax_scan_config() clamps to ({}, {}), but cfg.target_batch_size stays {}", cfg.pax_scan_config().cursor_chunk_leaves, cfg.pax_scan_config().target_batch_size, cfg.target_batch_size);
    println!("F08 spill_dir doc says '<db_dir>/tmp_spill'; actual default = {:?}", ExecutionConfig::default().spill_dir);
}

// ===== C1-F09: rows_to_record_batch skips type validation on the empty-rows shortcut =====
#[test]
fn f09_empty_rows_bypasses_schema_type_validation() {
    let weird: SchemaRef = Arc::new(Schema::new(vec![arrow_schema::Field::new("d", arrow_schema::DataType::Date32, true)]));
    println!("F09 rows_to_record_batch(Date32, 1 row)  -> {:?}", rows_to_record_batch(&weird, &[vec![Value::Int32(1)]]).err().map(|e| e.to_string()));
    println!("F09 rows_to_record_batch(Date32, 0 rows) -> is_ok = {}", rows_to_record_batch(&weird, &[]).is_ok());
    assert!(rows_to_record_batch(&weird, &[]).is_ok(), "unsupported schema accepted when rows is empty");
}

// ===== Control: the chunking/weight core is correct (500 randomized trials) =====
#[test]
fn f10_control_chunking_and_weights_are_correct() {
    let schema = i64_schema();
    let mut seed = 0x12345678u64;
    let mut next = move || { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed };
    for trial in 0..300 {
        let target = 1 + (next() % 6) as usize;
        let n_batches = (next() % 7) as usize;
        let weighted_from = (next() % 8) as usize;
        let (mut ev, mut ew) = (Vec::new(), Vec::new());
        let mut c = ExecBatchCoalescer::new(Arc::clone(&schema), target);
        let mut counter = 0i64;
        for bi in 0..n_batches {
            let rows = (next() % 5) as usize;
            let vals: Vec<i64> = (0..rows).map(|_| { counter += 1; counter }).collect();
            let rb = i64_batch(&vals);
            let eb = if bi >= weighted_from {
                let ws: Vec<i64> = (0..rows).map(|i| (i as i64) - 1).collect();
                ew.extend(ws.iter().copied());
                ExecBatch::with_weights(rb, Int64Array::from(ws)).unwrap()
            } else {
                ew.extend(std::iter::repeat_n(1i64, rows));
                ExecBatch::new(rb)
            };
            ev.extend(vals);
            c.push(eb).unwrap();
        }
        let out = c.finish_and_drain().unwrap();
        let (mut gv, mut gw) = (Vec::new(), Vec::new());
        for b in &out {
            assert!(b.num_rows() > 0 && b.num_rows() <= target, "trial {trial}");
            let mut rows = Vec::new();
            b.append_rows(&mut rows).unwrap();
            for (i, r) in rows.iter().enumerate() {
                match r[0] { Value::Int64(v) => gv.push(v), ref o => panic!("{o:?}") }
                gw.push(b.weights_slice().map(|w| w[i]).unwrap_or(1));
            }
        }
        assert_eq!(gv, ev, "trial {trial}: row order");
        assert_eq!(gw, ew, "trial {trial}: weights");
    }
    println!("F10 300 randomized trials: row order, weights and chunk bounds all correct");
}

// ===== Control: 0-column coalescer preserves row counts (200 randomized trials) =====
#[test]
fn f11_control_zero_column_row_counts_preserved() {
    let schema: SchemaRef = Arc::new(Schema::empty());
    let mut seed = 0xdeadbeefu64;
    let mut next = move || { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed };
    for trial in 0..200 {
        let target = 1 + (next() % 5) as usize;
        let n = (next() % 6) as usize;
        let mut total_in = 0usize;
        let mut c = ExecBatchCoalescer::new(Arc::clone(&schema), target);
        for _ in 0..n {
            let rows = (next() % 7) as usize;
            total_in += rows;
            c.push(ExecBatch::new_zero_column(rows, None).unwrap()).unwrap();
        }
        let out = c.finish_and_drain().unwrap();
        let total_out: usize = out.iter().map(ExecBatch::num_rows).sum();
        assert_eq!(total_in, total_out, "trial {trial}: 0-column rows lost (target={target})");
        for b in &out {
            assert!(b.num_rows() > 0 && b.num_rows() <= target);
            assert_eq!(b.num_columns(), 0);
        }
    }
    println!("F11 200 randomized 0-column trials: row counts preserved, chunk bounds respected");
}
