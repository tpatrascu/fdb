//! Test-only probes. Parallel stages merge scoped helper counters after joining.
//! Unrelated queries and asynchronous jobs cannot contribute to this query.
use std::cell::RefCell;
use std::collections::BTreeMap;

use arrow_array::{Array, Int64Array, RecordBatch};

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct Profile {
    pub calls: BTreeMap<&'static str, usize>,
    pub bytes: BTreeMap<&'static str, usize>,
    pub input: usize,
    pub active: usize,
    pub reused: usize,
    pub overflow_reads: usize,
    pub encoded_rows: usize,
    pub typed_rows: usize,
    pub reservations: usize,
    pub peak: usize,
    pub protected: usize,
    pub spilled: u64,
}

thread_local! {
    static PROFILE: RefCell<Option<Profile>> = const { RefCell::new(None) };
    static REFERENCE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[doc(hidden)]
pub fn reference() -> bool {
    REFERENCE.get()
}

#[doc(hidden)]
pub fn measure<T>(reference: bool, f: impl FnOnce() -> T) -> (T, Profile) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            REFERENCE.set(false);
            PROFILE.take();
        }
    }
    assert!(PROFILE.replace(Some(Profile::default())).is_none());
    let _reset = Reset;
    REFERENCE.set(reference);
    (f(), PROFILE.take().unwrap())
}

/// A query's caller is already profiled. Only pooled helpers need a fresh scope.
pub(crate) struct HelperProfiles {
    mode: Option<bool>,
    samples: std::sync::Mutex<Vec<Profile>>,
}

impl HelperProfiles {
    pub fn capture() -> Self {
        Self {
            mode: PROFILE.with_borrow(|p| p.is_some().then(reference)),
            samples: Default::default(),
        }
    }

    pub fn run<T>(&self, f: impl FnOnce() -> T) -> T {
        let Some(mode) = self.mode else { return f() };
        let (output, sample) = measure(mode, f);
        self.samples.lock().unwrap().push(sample);
        output
    }

    pub fn finish(self) {
        observe(|p| {
            for sample in self.samples.into_inner().unwrap() {
                for (key, n) in sample.calls {
                    *p.calls.entry(key).or_default() += n;
                }
                for (key, n) in sample.bytes {
                    *p.bytes.entry(key).or_default() += n;
                }
                p.input += sample.input;
                p.active += sample.active;
                p.reused += sample.reused;
                p.overflow_reads += sample.overflow_reads;
                p.encoded_rows += sample.encoded_rows;
                p.typed_rows += sample.typed_rows;
                p.reservations += sample.reservations;
                // Shared query high-water marks must not be summed.
                p.peak = p.peak.max(sample.peak);
                p.protected = p.protected.max(sample.protected);
                p.spilled = p.spilled.max(sample.spilled);
            }
        });
    }
}

#[test]
fn pooled_query_profiles_are_scoped_and_count_each_worker_once() {
    let pool = crate::exec::pipeline::ExecThreadPool::new(2);
    for (mode, bytes) in [(true, 73), (false, 13)] {
        let (_, profile) = measure(mode, || {
            let helpers = HelperProfiles::capture();
            let (_, jobs) = pool.scope(
                std::iter::once(|| {
                    helpers.run(|| {
                        assert_eq!(reference(), mode);
                        event("copy", bytes);
                        observe(|p| {
                            p.reservations += 3;
                            p.typed_rows += 2;
                        });
                    })
                }),
                || event("copy", 10),
            );
            jobs.into_iter().next().unwrap().unwrap();
            helpers.finish();
        });
        assert_eq!(profile.calls["copy"], 2);
        assert_eq!(profile.bytes["copy"], bytes + 10);
        assert_eq!((profile.reservations, profile.typed_rows), (3, 2));
    }
}

pub(crate) fn count(name: &'static str, n: usize) {
    observe(|p| *p.calls.entry(name).or_default() += n);
}

#[doc(hidden)]
pub fn observe(f: impl FnOnce(&mut Profile)) {
    PROFILE.with_borrow_mut(|probe| {
        if let Some(p) = probe {
            f(p);
        }
    });
}

#[doc(hidden)]
pub fn event(reason: &'static str, bytes: usize) {
    observe(|p| {
        *p.calls.entry(reason).or_default() += 1;
        *p.bytes.entry(reason).or_default() += bytes;
    });
}

// Compare live backing ranges, independently of BatchOwnership's own accounting.
// Offsets include the bit offset of a BooleanArray or validity slice.
#[derive(Debug, PartialEq, Eq)]
struct Span {
    base: usize,
    offset_bits: usize,
    len_bits: usize,
}

fn spans(rb: &RecordBatch, weights: Option<&Int64Array>) -> Vec<Span> {
    fn visit_array(a: &dyn Array, spans: &mut Vec<Span>) {
        let data = a.to_data();
        let boolean = a.data_type() == &arrow_schema::DataType::Boolean;
        for b in data.buffers().iter().filter(|b| !b.is_empty()) {
            spans.push(Span {
                base: b.data_ptr().as_ptr() as usize,
                offset_bits: b.ptr_offset() * 8 + if boolean { data.offset() } else { 0 },
                len_bits: if boolean { a.len() } else { b.len() * 8 },
            });
        }
        if let Some(n) = a.nulls().filter(|n| !n.is_empty()) {
            let b = n.buffer();
            spans.push(Span {
                base: b.data_ptr().as_ptr() as usize,
                offset_bits: b.ptr_offset() * 8 + n.offset(),
                len_bits: n.len(),
            });
        }
        for child in data.child_data() {
            visit_array(arrow_array::make_array(child.clone()).as_ref(), spans);
        }
    }
    let mut spans = vec![];
    for a in rb
        .columns()
        .iter()
        .map(|a| a.as_ref())
        .chain(weights.map(|w| w as &dyn Array))
    {
        visit_array(a, &mut spans);
    }
    spans
}

#[doc(hidden)]
pub fn transfer(
    reason: &'static str,
    input: &RecordBatch,
    weights: Option<&Int64Array>,
    output: &RecordBatch,
    out_weights: Option<&Int64Array>,
) {
    observe(|p| {
        let src = spans(input, weights);
        let mut seen = std::collections::BTreeSet::new();
        let mut bytes = 0;
        for out in spans(output, out_weights) {
            if seen.insert(out.base) {
                if src.iter().any(|b| b.base == out.base) {
                    p.reused += 1;
                } else {
                    bytes += out.len_bits.div_ceil(8);
                }
            }
        }
        *p.calls.entry(reason).or_default() += 1;
        *p.bytes.entry(reason).or_default() += bytes;
    });
}

#[test]
fn vector_profile_backing_and_gather_control() {
    use super::ExecBatch;
    use arrow_array::{BooleanArray, StringViewArray, UInt32Array};
    let batch = RecordBatch::try_from_iter([
        (
            "v",
            std::sync::Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])) as _,
        ),
        (
            "s",
            std::sync::Arc::new(StringViewArray::from(vec![
                "inline",
                "a very long string",
                "b",
                "c",
            ])) as _,
        ),
    ])
    .unwrap();
    let input = ExecBatch::with_weights(batch, Int64Array::from(vec![1, -2, 3, 4])).unwrap();
    let before = spans(&input.batch, input.weights.as_ref());
    let slice = input.slice(1, 3);
    let after = spans(&slice.batch, slice.weights.as_ref());
    assert_eq!(before.len(), 5);
    assert!(before.iter().zip(&after).all(|(a, b)| a.base == b.base));
    assert_eq!(
        after.iter().map(|s| s.offset_bits).collect::<Vec<_>>(),
        [64, 1, 128, 0, 64]
    );
    assert_eq!(after[1].len_bits, 3);
    let selected = input.take(&UInt32Array::from(vec![0, 2])).unwrap();
    let (_, p) = measure(false, || {
        transfer(
            "range",
            &input.batch,
            input.weights.as_ref(),
            &slice.batch,
            slice.weights.as_ref(),
        );
        transfer(
            "negative_control",
            &input.batch,
            input.weights.as_ref(),
            &selected.batch,
            selected.weights.as_ref(),
        );
    });
    assert_eq!(p.bytes["range"], 0);
    assert!(p.bytes["negative_control"] >= 32);
    assert_ne!(before[0].base, spans(&selected.batch, None)[0].base);
    let empty = input.filter(&BooleanArray::from(vec![false; 4])).unwrap();
    assert!(spans(&empty.batch, empty.weights.as_ref()).is_empty());
    assert!(
        spans(
            &super::zero_col_record_batch(arrow_schema::Schema::empty().into(), 5).unwrap(),
            None
        )
        .is_empty()
    );
}

#[test]
fn vector_profile_dense_weighted_filter_and_projection() {
    use super::pipeline::{FilterOp, ProjectOp};
    use super::{
        AtomicExecutionStats, ExecBatch, ExecContext, ExecutionConfig, VecExpr, VectorizedOp,
    };
    use crate::sql::expr::BinaryOp;
    use crate::types::{DataType, Value};
    let input = ExecBatch::with_weights(
        RecordBatch::try_from_iter([
            (
                "k",
                std::sync::Arc::new(Int64Array::from_iter_values(0..32)) as _,
            ),
            (
                "discard",
                std::sync::Arc::new(Int64Array::from_iter_values(32..64)) as _,
            ),
        ])
        .unwrap(),
        Int64Array::from_iter_values((0..32).map(|i| if i % 2 == 0 { 1 } else { -1 })),
    )
    .unwrap();
    let column = VecExpr::Column {
        index: 0,
        name: "k".into(),
        data_type: DataType::Int64,
    };
    let op = FilterOp::new(
        VecExpr::Binary {
            left: Box::new(column.clone()),
            op: BinaryOp::Lt,
            right: Box::new(VecExpr::Literal(Value::Int64(8))),
        }
        .compile(),
    );
    let proj = ProjectOp::new(
        vec![column],
        input.batch.project(&[0]).unwrap().schema(),
        vec![DataType::Int64],
    );
    let config = ExecutionConfig::default();
    let stats = AtomicExecutionStats::default();
    let cancel = std::sync::atomic::AtomicBool::new(false);
    let ctx = ExecContext::for_test(&[], &config, &stats, &cancel);
    let (_, p) = measure(true, || {
        op.process(input, &mut (), &ctx, &mut |b| {
            proj.process(b, &mut (), &ctx, &mut |out| {
                assert_eq!(out.num_rows(), 8);
                assert_eq!(out.weights.unwrap().values(), &[1, -1, 1, -1, 1, -1, 1, -1]);
                Ok(true)
            })
        })
        .unwrap()
    });
    eprintln!("filter {p:?}");
    assert_eq!(p.calls["arrow_cmp"], 1);
    assert_eq!(p.bytes["output_filter"], 8 * 3 * 8);
    assert_eq!(p.bytes["project"], 0);
    assert_eq!(p.reused, 2);
}
