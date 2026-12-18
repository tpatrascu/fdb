use super::*;
use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
use crate::sql::expr::eval_expr;
use crate::types::OrdValue;

mod differential;

#[test]
fn predicate_apis_preserve_three_valued_logic_and_filter_nulls() {
    let schema = arrow_schema_from_types(&[
        ("nullable", DataType::Bool, true),
        ("required", DataType::Bool, false),
    ]);
    let batch = rows_to_record_batch(
        &schema,
        &[
            vec![Value::Bool(true), Value::Bool(true)],
            vec![Value::Null, Value::Bool(false)],
            vec![Value::Bool(false), Value::Bool(true)],
        ],
    )
    .unwrap();

    for (predicate, expected_3vl, expected_mask) in [
        (
            VecExpr::from_bound(&col(0, "nullable", DataType::Bool)),
            [Some(true), None, Some(false)],
            [true, false, false],
        ),
        (
            VecExpr::from_bound(&col(1, "required", DataType::Bool)),
            [Some(true), Some(false), Some(true)],
            [true, false, true],
        ),
        (VecExpr::Literal(Value::Null), [None; 3], [false; 3]),
    ] {
        let values = predicate.eval_bool_3vl(&batch, &[]).unwrap();
        assert_eq!(values, BooleanArray::from(expected_3vl.to_vec()));
        let mask = predicate.eval_bool_mask(&batch, &[]).unwrap();
        assert_eq!(mask, BooleanArray::from(expected_mask.to_vec()));
        assert_eq!(mask.null_count(), 0);
    }
}

#[test]
fn predicate_apis_skip_evaluation_on_empty_batches() {
    let empty = zero_col_record_batch(arrow_schema_from_types(&[]), 0).unwrap();
    let predicate = VecExpr::Param { index: 0 };
    assert!(predicate.eval_bool_3vl(&empty, &[]).unwrap().is_empty());
    assert!(predicate.eval_bool_mask(&empty, &[]).unwrap().is_empty());
}

#[test]
fn inferred_array_preserves_exact_dynamic_numeric_values() {
    let integers = ColumnarValue::Dynamic(vec![
        Value::UInt64(7),
        Value::Int32(-1),
        Value::Int64(i64::MAX),
        Value::Null,
    ]);
    let integers = integers.into_array_inferred(4).unwrap();
    assert_eq!(
        integers.as_primitive::<Int64Type>(),
        &Int64Array::from(vec![Some(7), Some(-1), Some(i64::MAX), None])
    );

    let exact_u64 = 1_u64 << 63;
    let floats = ColumnarValue::Dynamic(vec![
        Value::Int64(i64::MIN),
        Value::UInt64(exact_u64),
        Value::Float32(-0.0),
        Value::Float64(1.5),
        Value::Null,
    ]);
    let floats = floats.into_array_inferred(5).unwrap();
    let floats = floats.as_primitive::<Float64Type>();
    assert_eq!(
        floats,
        &Float64Array::from(vec![
            Some(i64::MIN as f64),
            Some(exact_u64 as f64),
            Some(-0.0),
            Some(1.5),
            None,
        ])
    );
    assert_eq!(floats.value(2).to_bits(), (-0.0f64).to_bits());
}

#[test]
fn inferred_array_materializes_untyped_nulls() {
    for (value, len) in [
        (ColumnarValue::Scalar(Value::Null), 2),
        (ColumnarValue::Dynamic(vec![Value::Null; 3]), 3),
        (ColumnarValue::Dynamic(Vec::new()), 0),
    ] {
        let array = value.into_array_inferred(len).unwrap();
        assert_eq!(array.data_type(), &ArrowDataType::Null);
        assert_eq!(array.len(), len);
    }
}

#[test]
fn inferred_array_rejects_incompatible_dynamic_values() {
    for values in [
        vec![Value::Int32(1), Value::VarChar("2".into())],
        vec![Value::VarChar("2".into()), Value::Int32(1)],
        vec![Value::Int32(1), Value::VarChar("2".into()), Value::Int32(3)],
    ] {
        let len = values.len();
        assert!(matches!(
            ColumnarValue::Dynamic(values).into_array_inferred(len),
            Err(Error::SqlExec(_))
        ));
    }
}

#[test]
fn inferred_array_rejects_numeric_rounding_but_explicit_cast_allows_it() {
    let values = vec![Value::UInt64(u64::MAX), Value::Float64(1.5)];
    let dynamic = ColumnarValue::Dynamic(values);
    let explicit = dynamic.clone().into_array(2, DataType::Float64).unwrap();
    let explicit = explicit.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(explicit.values().as_ref(), &[u64::MAX as f64, 1.5]);
    assert!(matches!(
        dynamic.into_array_inferred(2),
        Err(Error::SqlExec(_))
    ));
}

/// Assert bit-exact equivalence between scalar `eval_expr` row-by-row and `VecExpr::eval`
/// over a `RecordBatch`, including `-0.0` vs `+0.0`, `NaN`/`-NaN`, NULLs, and error cases.
fn assert_scalar_vec_equiv(
    expr: &BoundExpr,
    schema_cols: &[(&str, DataType, bool)],
    rows: &[Vec<Value>],
    params: &[Value],
) {
    let schema = arrow_schema_from_types(schema_cols);
    let batch = rows_to_record_batch(&schema, rows).unwrap();
    assert_scalar_vec_batch_equiv(expr, &VecExpr::from_bound(expr), &batch, rows, params);
}

fn assert_scalar_vec_batch_equiv(
    expr: &BoundExpr,
    vec_expr: &VecExpr,
    batch: &RecordBatch,
    rows: &[Vec<Value>],
    params: &[Value],
) {
    assert_eq!(batch.num_rows(), rows.len(), "{expr}");
    let scalar: Vec<_> = rows
        .iter()
        .map(|row| eval_expr(expr, row, params))
        .collect();
    let successes: Vec<_> = scalar
        .iter()
        .enumerate()
        .filter_map(|(i, result)| result.as_ref().ok().map(|value| (i, value)))
        .collect();
    if successes.len() == rows.len() {
        assert_vector_values(vec_expr, batch, params, &successes);
        return;
    }

    let signature = |error: &Error| (std::mem::discriminant(error), error.to_string());
    let batch_error = vec_expr
        .eval(batch, params)
        .expect_err("failing scalar rows");
    let failures: Vec<_> = scalar
        .iter()
        .enumerate()
        .filter_map(|(i, result)| result.as_ref().err().map(|error| (i, signature(error))))
        .collect();
    let batch_error = signature(&batch_error);
    // Kernels may report any failing row first. Check each failure independently as well.
    assert!(
        failures
            .iter()
            .any(|(_, expected)| *expected == batch_error),
        "{expr}: vector error {batch_error:?} did not match scalar errors {failures:?}"
    );
    if rows.len() > 1 {
        for (i, expected) in failures {
            let error = vec_expr.eval(&batch.slice(i, 1), params).unwrap_err();
            assert_eq!(
                signature(&error),
                expected,
                "{expr}, row {i}: {:?}",
                rows[i]
            );
        }
    }
    if !successes.is_empty() {
        let successful_rows: Vec<_> = successes.iter().map(|(i, _)| rows[*i].clone()).collect();
        let subset = rows_to_record_batch(&batch.schema(), &successful_rows).unwrap();
        assert_vector_values(vec_expr, &subset, params, &successes);
    }
}

fn assert_vector_values(
    expr: &VecExpr,
    batch: &RecordBatch,
    params: &[Value],
    expected: &[(usize, &Value)],
) {
    let result = expr
        .eval(batch, params)
        .unwrap_or_else(|error| panic!("{expr}: scalar succeeded, vector returned {error}"));
    let len = match &result {
        ColumnarValue::Array(array) => array.len(),
        ColumnarValue::Dynamic(values) => values.len(),
        ColumnarValue::Scalar(_) => batch.num_rows(),
    };
    assert_eq!(len, expected.len(), "{expr}");
    for (i, (row, value)) in expected.iter().enumerate() {
        let actual = result.value_at(i).unwrap();
        assert_eq!(value.as_ord(), OrdValue(actual), "{expr}, row {row}");
    }
}

fn col(index: usize, name: &str, data_type: DataType) -> BoundExpr {
    BoundExpr::ColumnRef {
        index,
        name: name.into(),
        data_type,
    }
}

fn assert_sliced_scalar_vec_equiv(
    expr: &BoundExpr,
    schema_cols: &[(&str, DataType, bool)],
    rows: &[Vec<Value>],
) {
    let schema = arrow_schema_from_types(schema_cols);
    let batch = rows_to_record_batch(&schema, rows)
        .unwrap()
        .slice(1, rows.len() - 1);
    assert_scalar_vec_batch_equiv(expr, &VecExpr::from_bound(expr), &batch, &rows[1..], &[]);
}

#[test]
fn arithmetic_narrowing_uses_only_non_null_pairs() {
    for (dt, signed) in [
        (DataType::Int32, Value::Int32(2)),
        (DataType::Int64, Value::Int64(2)),
    ] {
        let schema = [("u", DataType::UInt64, true), ("i", dt, true)];
        let u = col(0, "u", DataType::UInt64);
        let i = col(1, "i", dt);
        let wide = Value::UInt64(u64::MAX);
        let rows = [
            vec![wide.clone(), signed.clone()],
            vec![wide.clone(), Value::Null],
            vec![Value::Null, signed.clone()],
            vec![Value::UInt64(2), signed.clone()],
        ];
        let active = [rows[1].clone(), rows[0].clone()];
        let null_signed = [rows[0].clone(), rows[1].clone()];
        for op in [
            BinaryOp::Add,
            BinaryOp::Sub,
            BinaryOp::Mul,
            BinaryOp::Div,
            BinaryOp::Mod,
        ] {
            for (left, right) in [(u.clone(), i.clone()), (i.clone(), u.clone())] {
                let expr = BoundExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
                assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
            }
            for (left, right) in [
                (BoundExpr::Literal(wide.clone()), i.clone()),
                (i.clone(), BoundExpr::Literal(wide.clone())),
            ] {
                let expr = BoundExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, &null_signed);
                assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
            }
        }
    }
}

#[test]
fn unsupported_arithmetic_requires_a_non_null_pair() {
    let schema = [("b", DataType::Bool, true), ("u", DataType::UInt64, true)];
    let b = col(0, "b", DataType::Bool);
    let u = col(1, "u", DataType::UInt64);
    let rows = [
        vec![Value::Bool(true), Value::UInt64(2)],
        vec![Value::Bool(true), Value::Null],
        vec![Value::Null, Value::UInt64(2)],
    ];
    let active = [rows[1].clone(), rows[2].clone(), rows[0].clone()];
    for op in [
        BinaryOp::Add,
        BinaryOp::Sub,
        BinaryOp::Mul,
        BinaryOp::Div,
        BinaryOp::Mod,
    ] {
        for (left, right, inactive) in [
            (b.clone(), u.clone(), rows.as_slice()),
            (u.clone(), b.clone(), rows.as_slice()),
            (BoundExpr::Literal(Value::Bool(true)), u.clone(), &rows[..2]),
            (u.clone(), BoundExpr::Literal(Value::Bool(true)), &rows[..2]),
        ] {
            let expr = BoundExpr::Binary {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
            assert_sliced_scalar_vec_equiv(&expr, &schema, inactive);
            assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
        }
    }
}

#[test]
fn scalar_arithmetic_preserves_operand_order_and_nulls() {
    for (lhs, rhs) in [
        (Value::Int32(7), Value::Int32(2)),
        (Value::Int64(7), Value::Int64(2)),
        (Value::UInt64(7), Value::UInt64(2)),
        (Value::Float32(7.0), Value::Float32(2.0)),
        (Value::Float64(7.0), Value::Float64(2.0)),
    ] {
        let dt = value_data_type(&lhs).unwrap();
        let schema = [("l", dt, true), ("r", dt, true)];
        let l = col(0, "l", dt);
        let r = col(1, "r", dt);
        let rows = [
            vec![Value::Null, Value::Null],
            vec![Value::Null, rhs.clone()],
            vec![lhs.clone(), Value::Null],
            vec![lhs.clone(), rhs.clone()],
        ];
        for op in [
            BinaryOp::Add,
            BinaryOp::Sub,
            BinaryOp::Mul,
            BinaryOp::Div,
            BinaryOp::Mod,
        ] {
            for (left, right) in [
                (l.clone(), BoundExpr::Literal(rhs.clone())),
                (BoundExpr::Literal(lhs.clone()), r.clone()),
            ] {
                let expr = BoundExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
            }
        }
    }
}

#[test]
fn checked_arithmetic_errors_require_an_active_lane() {
    let div_rem = [BinaryOp::Div, BinaryOp::Mod];
    for (lhs, rhs, ops) in [
        (Value::Int32(i32::MIN), Value::Int32(-1), div_rem.as_slice()),
        (Value::Int64(i64::MIN), Value::Int64(-1), &div_rem),
        (Value::Int64(1), Value::Int64(0), &div_rem),
        (Value::UInt64(1), Value::UInt64(0), &div_rem),
        (Value::Float32(1.0), Value::Float32(-0.0), &div_rem),
        (Value::Float64(1.0), Value::Float64(0.0), &div_rem),
        (Value::Float64(1.0), Value::Float64(-0.0), &div_rem),
        (
            Value::Int32(i32::MAX),
            Value::Int32(2),
            &[BinaryOp::Add, BinaryOp::Mul],
        ),
        (Value::UInt64(0), Value::UInt64(1), &[BinaryOp::Sub]),
    ] {
        let dt = value_data_type(&lhs).unwrap();
        let schema = [("l", dt, true), ("r", dt, true)];
        let l = col(0, "l", dt);
        let r = col(1, "r", dt);
        let active = vec![lhs.clone(), rhs.clone()];
        let inactive_left = vec![Value::Null, rhs.clone()];
        let inactive_right = vec![lhs.clone(), Value::Null];
        for &op in ops {
            for (left, right, inactive) in [
                (l.clone(), r.clone(), inactive_left.clone()),
                (
                    l.clone(),
                    BoundExpr::Literal(rhs.clone()),
                    inactive_left.clone(),
                ),
                (
                    BoundExpr::Literal(lhs.clone()),
                    r.clone(),
                    inactive_right.clone(),
                ),
            ] {
                let expr = BoundExpr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
                assert_sliced_scalar_vec_equiv(&expr, &schema, &[active.clone(), inactive.clone()]);
                assert_sliced_scalar_vec_equiv(
                    &expr,
                    &schema,
                    &[active.clone(), inactive, active.clone()],
                );
            }
        }
    }
}

#[test]
fn typed_nulls_propagate_before_unary_and_function_dispatch() {
    for value in [
        Value::Bool(true),
        Value::Int32(1),
        Value::Int64(1),
        Value::UInt64(1),
        Value::Float32(1.0),
        Value::Float64(1.0),
        Value::Timestamp(1),
        Value::VarChar("text".into()),
        Value::VarBytes(vec![1]),
    ] {
        let dt = value_data_type(&value).unwrap();
        let schema = [("v", dt, true)];
        let arg = col(0, "v", dt);
        let rows = [vec![value.clone()], vec![Value::Null], vec![Value::Null]];
        let active = [rows[1].clone(), rows[1].clone(), vec![value]];
        for op in [UnaryOp::Not, UnaryOp::Pos, UnaryOp::Neg] {
            let expr = BoundExpr::Unary {
                op,
                expr: Box::new(arg.clone()),
            };
            assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
            assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
        }
        for func in [
            ScalarFunc::Lower,
            ScalarFunc::Upper,
            ScalarFunc::Trim,
            ScalarFunc::Length,
            ScalarFunc::Abs,
        ] {
            let expr = BoundExpr::ScalarFunc {
                func,
                args: vec![arg.clone()],
            };
            assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
            assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
        }
        let substring = BoundExpr::ScalarFunc {
            func: ScalarFunc::Substring,
            args: vec![arg.clone(), BoundExpr::Literal(Value::Int64(1))],
        };
        assert_sliced_scalar_vec_equiv(&substring, &schema, &rows);
        assert_sliced_scalar_vec_equiv(&substring, &schema, &active);
        let expr = BoundExpr::Binary {
            left: Box::new(arg),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Literal(Value::Bool(true))),
        };
        assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
        assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
    }
}

#[test]
fn substring_checks_non_null_input_before_start_and_length() {
    let schema = [("s", DataType::Int32, true)];
    let rows = [vec![Value::Int32(1)], vec![Value::Null]];
    let active = [rows[1].clone(), rows[1].clone(), rows[0].clone()];
    let div_zero = BoundExpr::Binary {
        left: Box::new(BoundExpr::Literal(Value::Int64(1))),
        op: BinaryOp::Div,
        right: Box::new(BoundExpr::Literal(Value::Int64(0))),
    };
    for start in [
        BoundExpr::Literal(Value::Null),
        BoundExpr::Literal(Value::VarChar("invalid start".into())),
        div_zero.clone(),
        BoundExpr::Literal(Value::Int64(1)),
    ] {
        let expr = BoundExpr::ScalarFunc {
            func: ScalarFunc::Substring,
            args: vec![col(0, "s", DataType::Int32), start, div_zero.clone()],
        };
        assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
        assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
    }
    let s = col(0, "s", DataType::Int32);
    let mixed = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            BoundExpr::IsNull(Box::new(s.clone())),
            BoundExpr::Literal(Value::VarChar("text".into())),
        )],
        else_expr: Some(Box::new(s)),
    };
    let expr = BoundExpr::ScalarFunc {
        func: ScalarFunc::Substring,
        args: vec![mixed, BoundExpr::Literal(Value::Null), div_zero],
    };
    assert_sliced_scalar_vec_equiv(&expr, &schema, &active);
}

#[test]
fn differential_total_cmp_floats_and_cross_numeric() {
    let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
    let pos_nan1 = f64::from_bits(0x7FF8_0000_0000_0001);
    let pos_nan2 = f64::from_bits(0x7FF8_0000_0000_0002);
    let schema = [
        ("f64", DataType::Float64, true),
        ("f32", DataType::Float32, true),
        ("i64", DataType::Int64, true),
        ("u64", DataType::UInt64, true),
        ("i32", DataType::Int32, true),
    ];
    let rows = vec![
        vec![
            Value::Float64(-0.0),
            Value::Float32(-0.0),
            Value::Int64(0),
            Value::UInt64(0),
            Value::Int32(0),
        ],
        vec![
            Value::Float64(0.0),
            Value::Float32(0.0),
            Value::Int64(0),
            Value::UInt64(0),
            Value::Int32(0),
        ],
        vec![
            Value::Float64(pos_nan1),
            Value::Float32(f32::NAN),
            Value::Int64(i64::MAX),
            Value::UInt64(u64::MAX),
            Value::Int32(i32::MAX),
        ],
        vec![
            Value::Float64(neg_nan),
            Value::Float32(-f32::INFINITY),
            Value::Int64(i64::MIN),
            Value::UInt64(1),
            Value::Int32(i32::MIN),
        ],
        vec![
            Value::Float64(pos_nan2),
            Value::Float32(1.0),
            Value::Int64(-1),
            Value::UInt64(i64::MAX as u64 + 1),
            Value::Int32(1),
        ],
        vec![Value::Null; 5],
    ];

    for op in [
        BinaryOp::Eq,
        BinaryOp::Ne,
        BinaryOp::Lt,
        BinaryOp::Le,
        BinaryOp::Gt,
        BinaryOp::Ge,
        BinaryOp::IsDistinctFrom,
        BinaryOp::IsNotDistinctFrom,
    ] {
        // -0.0 vs +0.0 scalar and column
        let e1 = BoundExpr::Binary {
            left: Box::new(col(0, "f64", DataType::Float64)),
            op,
            right: Box::new(BoundExpr::Literal(Value::Float64(0.0))),
        };
        assert_scalar_vec_equiv(&e1, &schema, &rows, &[]);

        let e2 = BoundExpr::Binary {
            left: Box::new(col(0, "f64", DataType::Float64)),
            op,
            right: Box::new(BoundExpr::Literal(Value::Float64(-0.0))),
        };
        assert_scalar_vec_equiv(&e2, &schema, &rows, &[]);

        let e3 = BoundExpr::Binary {
            left: Box::new(col(0, "f64", DataType::Float64)),
            op,
            right: Box::new(BoundExpr::Literal(Value::Float64(pos_nan1))),
        };
        assert_scalar_vec_equiv(&e3, &schema, &rows, &[]);

        // Cross-numeric: f64 vs f32, i64 vs u64, f64 vs i64, i32 vs u64
        for (l_idx, l_dt, r_idx, r_dt) in [
            (0, DataType::Float64, 1, DataType::Float32),
            (2, DataType::Int64, 3, DataType::UInt64),
            (0, DataType::Float64, 2, DataType::Int64),
            (4, DataType::Int32, 3, DataType::UInt64),
            (4, DataType::Int32, 2, DataType::Int64),
        ] {
            let ec = BoundExpr::Binary {
                left: Box::new(col(l_idx, "l", l_dt)),
                op,
                right: Box::new(col(r_idx, "r", r_dt)),
            };
            assert_scalar_vec_equiv(&ec, &schema, &rows, &[]);
        }
    }
}

#[test]
fn differential_checked_arithmetic_overflow_div_zero_and_short_circuit() {
    let schema = [
        ("a", DataType::Int64, true),
        ("b", DataType::Int64, true),
        ("f", DataType::Float64, true),
        ("u", DataType::UInt64, true),
    ];

    // Overflow on i64::MAX + 1
    let add_ovf = BoundExpr::Binary {
        left: Box::new(col(0, "a", DataType::Int64)),
        op: BinaryOp::Add,
        right: Box::new(BoundExpr::Literal(Value::Int64(1))),
    };
    assert_scalar_vec_equiv(
        &add_ovf,
        &schema,
        &[vec![
            Value::Int64(i64::MAX),
            Value::Int64(1),
            Value::Float64(1.0),
            Value::UInt64(1),
        ]],
        &[],
    );

    // NULL lane with 0 divisor must NOT error; non-null 0 divisor MUST error
    let div_e = BoundExpr::Binary {
        left: Box::new(col(0, "a", DataType::Int64)),
        op: BinaryOp::Div,
        right: Box::new(col(1, "b", DataType::Int64)),
    };
    assert_scalar_vec_equiv(
        &div_e,
        &schema,
        &[
            vec![Value::Int64(10), Value::Null, Value::Null, Value::Null],
            vec![Value::Null, Value::Int64(0), Value::Null, Value::Null],
            vec![Value::Int64(10), Value::Int64(2), Value::Null, Value::Null],
        ],
        &[],
    );
    // i64::MIN / -1 and i64::MIN % -1 overflow
    for op in [BinaryOp::Div, BinaryOp::Mod] {
        let e = BoundExpr::Binary {
            left: Box::new(col(0, "a", DataType::Int64)),
            op,
            right: Box::new(col(1, "b", DataType::Int64)),
        };
        assert_scalar_vec_equiv(
            &e,
            &schema,
            &[vec![
                Value::Int64(i64::MIN),
                Value::Int64(-1),
                Value::Null,
                Value::Null,
            ]],
            &[],
        );
    }

    // Float division by -0.0 must error
    let fdiv = BoundExpr::Binary {
        left: Box::new(col(2, "f", DataType::Float64)),
        op: BinaryOp::Div,
        right: Box::new(BoundExpr::Literal(Value::Float64(-0.0))),
    };
    assert_scalar_vec_equiv(
        &fdiv,
        &schema,
        &[vec![
            Value::Null,
            Value::Null,
            Value::Float64(1.0),
            Value::Null,
        ]],
        &[],
    );

    // Short-circuiting: `b != 0 AND a / b > 2` must NOT error when b = 0!
    let sc_and = BoundExpr::Binary {
        left: Box::new(BoundExpr::Binary {
            left: Box::new(col(1, "b", DataType::Int64)),
            op: BinaryOp::Ne,
            right: Box::new(BoundExpr::Literal(Value::Int64(0))),
        }),
        op: BinaryOp::And,
        right: Box::new(BoundExpr::Binary {
            left: Box::new(div_e.clone()),
            op: BinaryOp::Gt,
            right: Box::new(BoundExpr::Literal(Value::Int64(2))),
        }),
    };
    let sc_rows = vec![
        vec![Value::Int64(10), Value::Int64(0), Value::Null, Value::Null],
        vec![Value::Int64(10), Value::Int64(2), Value::Null, Value::Null],
        vec![Value::Int64(10), Value::Null, Value::Null, Value::Null],
        vec![Value::Int64(1), Value::Int64(5), Value::Null, Value::Null],
    ];
    assert_scalar_vec_equiv(&sc_and, &schema, &sc_rows, &[]);

    // Short-circuiting: `b = 0 OR a / b > 2` must NOT error when b = 0!
    let sc_or = BoundExpr::Binary {
        left: Box::new(BoundExpr::Binary {
            left: Box::new(col(1, "b", DataType::Int64)),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::Literal(Value::Int64(0))),
        }),
        op: BinaryOp::Or,
        right: Box::new(BoundExpr::Binary {
            left: Box::new(div_e.clone()),
            op: BinaryOp::Gt,
            right: Box::new(BoundExpr::Literal(Value::Int64(2))),
        }),
    };
    assert_scalar_vec_equiv(&sc_or, &schema, &sc_rows, &[]);

    // Short-circuiting CASE: `CASE WHEN b != 0 THEN a / b ELSE -1 END`
    let sc_case = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            BoundExpr::Binary {
                left: Box::new(col(1, "b", DataType::Int64)),
                op: BinaryOp::Ne,
                right: Box::new(BoundExpr::Literal(Value::Int64(0))),
            },
            div_e,
        )],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(-1)))),
    };
    assert_scalar_vec_equiv(&sc_case, &schema, &sc_rows, &[]);

    // Short-circuiting COALESCE: `COALESCE(a, 1 / 0)` when a is non-null
    let sc_coal = BoundExpr::ScalarFunc {
        func: ScalarFunc::Coalesce,
        args: vec![
            col(0, "a", DataType::Int64),
            BoundExpr::Binary {
                left: Box::new(BoundExpr::Literal(Value::Int64(1))),
                op: BinaryOp::Div,
                right: Box::new(BoundExpr::Literal(Value::Int64(0))),
            },
        ],
    };
    assert_scalar_vec_equiv(&sc_coal, &schema, &sc_rows, &[]);

    // Unary negation on UInt64 -> Int64 (and overflow for > i64::MAX)
    let neg_u = BoundExpr::Unary {
        op: UnaryOp::Neg,
        expr: Box::new(col(3, "u", DataType::UInt64)),
    };
    assert_scalar_vec_equiv(
        &neg_u,
        &schema,
        &[
            vec![Value::Null, Value::Null, Value::Null, Value::UInt64(0)],
            vec![Value::Null, Value::Null, Value::Null, Value::UInt64(42)],
            vec![Value::Null, Value::Null, Value::Null, Value::Null],
        ],
        &[],
    );
    assert_scalar_vec_equiv(
        &neg_u,
        &schema,
        &[vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::UInt64(u64::MAX),
        ]],
        &[],
    );

    // Empty batch with fallible expression must NOT error
    assert_scalar_vec_equiv(&add_ovf, &schema, &[], &[]);
}

#[test]
fn ilike_unicode_across_pattern_sources_and_string_views() {
    let schema = arrow_schema_from_types(&[
        ("text", DataType::VarChar, true),
        ("pattern", DataType::VarChar, true),
    ]);
    let overflow = "x".repeat(32);
    for (text, pattern, matched) in [
        ("K", "k", true),
        ("K", "K", true),
        ("Kelvin", "K%", true),
        ("İx", "i%", true),
        ("xK", "%K", true),
        (&format!("{overflow}K{overflow}"), "%K%", true),
        ("İ", "_", false),
        ("İ", "__", true),
        ("ΟΣ", "%ς", true),
        ("ΟΣΑ", "%_σ_", true),
        ("AAABaAc", "%aABaA%", true),
        ("ababaXc", "%aBa_c%", true),
        ("K_%\\", r"k\_\%\", true),
        ("ſ", "s", false),
        ("ẞ", "ss", false),
    ] {
        let text = Value::VarChar(text.into());
        let pattern = Value::VarChar(pattern.into());
        let rows = [
            vec![text.clone(), pattern.clone()],
            vec![Value::Null, pattern.clone()],
            vec![text.clone(), Value::Null],
        ];
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        for negated in [false, true] {
            let expected = Value::Bool(matched ^ negated);
            for (expr, pat, null_row) in [
                (
                    col(0, "text", DataType::VarChar),
                    BoundExpr::Literal(pattern.clone()),
                    1,
                ),
                (
                    col(0, "text", DataType::VarChar),
                    BoundExpr::Param { index: 0 },
                    1,
                ),
                (
                    col(0, "text", DataType::VarChar),
                    col(1, "pattern", DataType::VarChar),
                    1,
                ),
                (
                    BoundExpr::Literal(text.clone()),
                    col(1, "pattern", DataType::VarChar),
                    2,
                ),
            ] {
                let expr = BoundExpr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pat),
                    negated,
                    case_insensitive: true,
                };
                let params = std::slice::from_ref(&pattern);
                let vector = VecExpr::from_bound(&expr).eval(&batch, params).unwrap();
                for (i, expected) in [(0, &expected), (null_row, &Value::Null)] {
                    assert_eq!(&eval_expr(&expr, &rows[i], params).unwrap(), expected);
                    assert_eq!(&vector.value_at(i).unwrap(), expected, "{expr}, row {i}");
                }
            }
        }
    }
}

#[test]
fn shared_lowering_preserves_negation_type_and_spelling() {
    let expr = BoundExpr::Unary {
        op: UnaryOp::Neg,
        expr: Box::new(BoundExpr::Literal(Value::UInt64(5))),
    };
    let mir = MirExpr::from_bound_expr_no_cols(&expr).unwrap();
    let schema = arrow_schema_from_types(&[]);
    let batch = zero_col_record_batch(schema, 1).unwrap();
    assert_eq!(expr.inferred_type(), Some(DataType::Int64));
    assert_eq!(mir.inferred_type(&[]), Some(DataType::Int64));
    assert_eq!(eval_expr(&expr, &[], &[]).unwrap(), Value::Int64(-5));
    for vector in [
        VecExpr::from_bound(&expr),
        VecExpr::from_mir(&mir, &BTreeMap::new(), &[]).unwrap(),
    ] {
        assert_eq!(vector.to_string(), "-(5)");
        assert_eq!(vector.inferred_type(), Some(DataType::Int64));
        assert_eq!(
            vector.eval(&batch, &[]).unwrap().value_at(0).unwrap(),
            Value::Int64(-5)
        );
    }
}

#[test]
fn from_mir_reports_missing_column_metadata_and_unresolved_slot() {
    let cols = [ColInfo {
        name: "x".into(),
        data_type: DataType::Int64,
        nullable: false,
    }];
    let slots = BTreeMap::from([(ColId(1), 0)]);

    let error = VecExpr::from_mir(&MirExpr::Col(ColId(1)), &slots, &cols).unwrap_err();
    assert!(matches!(
        error,
        Error::SqlPlan(message) if message.contains("missing column metadata for ColId c1")
    ));

    let error = VecExpr::from_mir(&MirExpr::Col(ColId(0)), &slots, &cols).unwrap_err();
    assert!(matches!(
        error,
        Error::SqlPlan(message)
            if message == "internal error: unresolved ColId c0 during VecExpr lowering"
    ));
}

#[test]
fn binary_concat_broadcasts_strings_over_sliced_views() {
    let schema = arrow_schema_from_types(&[("text", DataType::VarChar, true)]);
    let input = [
        Some("excluded"),
        Some(""),
        Some("hello"),
        None,
        Some("café"),
        Some("a long UTF-8 string with 日本語"),
    ];
    let views = StringViewArray::from(input.to_vec());
    let batch = RecordBatch::try_new(schema, vec![Arc::new(views)])
        .unwrap()
        .slice(1, input.len() - 1);

    for literal in ["", "|", "🧪"] {
        let column = col(0, "text", DataType::VarChar);
        let scalar = BoundExpr::Literal(Value::VarChar(literal.into()));
        for (left, right, scalar_first) in [
            (column.clone(), scalar.clone(), false),
            (scalar, column, true),
        ] {
            let expr = BoundExpr::Binary {
                left: Box::new(left),
                op: BinaryOp::Concat,
                right: Box::new(right),
            };
            let value = VecExpr::from_bound(&expr).eval(&batch, &[]).unwrap();
            let actual = string_views(&value).expect("concatenation yields string views");
            let expected: Vec<_> = input[1..]
                .iter()
                .map(|value| {
                    value.map(|text| {
                        if scalar_first {
                            format!("{literal}{text}")
                        } else {
                            format!("{text}{literal}")
                        }
                    })
                })
                .collect();
            assert!(
                actual.iter().eq(expected.iter().map(Option::as_deref)),
                "{expr}: expected {expected:?}, got {actual:?}"
            );
        }
    }
}

#[test]
fn differential_strings_like_overflow_views_in_between_cast_and_funcs() {
    let long_s = format!("prefix-héllo-{}-suffix", "z".repeat(1200));
    let schema = [
        ("s", DataType::VarChar, true),
        ("n", DataType::Int64, true),
        ("b", DataType::Bool, true),
        ("bin", DataType::VarBytes, true),
    ];
    let rows = vec![
        vec![
            Value::VarChar(long_s.clone()),
            Value::Int64(10),
            Value::Bool(true),
            Value::VarBytes(b"abc".to_vec()),
        ],
        vec![
            Value::VarChar("  Alice_100%  ".into()),
            Value::Int64(20),
            Value::Bool(false),
            Value::VarBytes(vec![0u8; 50]),
        ],
        vec![
            Value::VarChar("héllo".into()),
            Value::Int64(30),
            Value::Null,
            Value::Null,
        ],
        vec![Value::Null; 4],
    ];

    // LIKE / ILIKE patterns (exact, prefix, suffix, contains, escaped, wildcard)
    for (pat, ci, neg) in [
        ("prefix-%", false, false),
        ("%suffix", false, false),
        ("%HÉLLO%", true, false),
        ("%ALICE\\_100\\%%", true, false),
        ("h_llo", false, true),
        ("héllo", false, false),
    ] {
        let e = BoundExpr::Like {
            expr: Box::new(col(0, "s", DataType::VarChar)),
            pattern: Box::new(BoundExpr::Literal(Value::VarChar(pat.into()))),
            negated: neg,
            case_insensitive: ci,
        };
        assert_scalar_vec_equiv(&e, &schema, &rows, &[]);
    }

    // IN list (constant fast path + NULL-containing 3VL path)
    for (list, neg) in [
        (
            vec![
                BoundExpr::Literal(Value::Int64(10)),
                BoundExpr::Literal(Value::Int64(30)),
            ],
            false,
        ),
        (
            vec![
                BoundExpr::Literal(Value::Int64(10)),
                BoundExpr::Literal(Value::Null),
            ],
            true,
        ),
    ] {
        let e = BoundExpr::InList {
            expr: Box::new(col(1, "n", DataType::Int64)),
            list,
            negated: neg,
        };
        assert_scalar_vec_equiv(&e, &schema, &rows, &[]);
    }

    // BETWEEN with NULL bound (`10 BETWEEN NULL AND 5` -> FALSE!)
    let bet = BoundExpr::Between {
        expr: Box::new(col(1, "n", DataType::Int64)),
        low: Box::new(BoundExpr::Literal(Value::Null)),
        high: Box::new(BoundExpr::Literal(Value::Int64(15))),
        negated: false,
    };
    assert_scalar_vec_equiv(&bet, &schema, &rows, &[]);

    // Scalar functions: LOWER, UPPER, TRIM, LENGTH, SUBSTRING, CONCAT, NULLIF, ABS
    for expr in [
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Lower,
            args: vec![col(0, "s", DataType::VarChar)],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Upper,
            args: vec![col(0, "s", DataType::VarChar)],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Trim,
            args: vec![col(0, "s", DataType::VarChar)],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Length,
            args: vec![col(0, "s", DataType::VarChar)],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Length,
            args: vec![col(3, "bin", DataType::VarBytes)],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Substring,
            args: vec![
                col(0, "s", DataType::VarChar),
                BoundExpr::Literal(Value::Int64(-1)),
                BoundExpr::Literal(Value::Int64(4)),
            ],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Concat,
            args: vec![
                col(0, "s", DataType::VarChar),
                BoundExpr::Literal(Value::VarChar(":".into())),
                col(1, "n", DataType::Int64),
            ],
        },
        BoundExpr::Binary {
            left: Box::new(col(0, "s", DataType::VarChar)),
            op: BinaryOp::Concat,
            right: Box::new(col(1, "n", DataType::Int64)),
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::NullIf,
            args: vec![
                col(1, "n", DataType::Int64),
                BoundExpr::Literal(Value::Int64(20)),
            ],
        },
        BoundExpr::ScalarFunc {
            func: ScalarFunc::Abs,
            args: vec![BoundExpr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(col(1, "n", DataType::Int64)),
            }],
        },
        BoundExpr::Cast {
            expr: Box::new(col(1, "n", DataType::Int64)),
            target: DataType::VarChar,
        },
    ] {
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
    }

    // Dynamic mixed-type CASE: `CASE WHEN b THEN CAST($1 AS UINT64) ELSE $2 END`
    let dyn_case = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            col(2, "b", DataType::Bool),
            BoundExpr::Cast {
                expr: Box::new(BoundExpr::Param { index: 0 }),
                target: DataType::UInt64,
            },
        )],
        else_expr: Some(Box::new(BoundExpr::Param { index: 1 })),
    };
    assert_scalar_vec_equiv(
        &dyn_case,
        &schema,
        &rows,
        &[Value::UInt64(u64::MAX), Value::Float64(8.5)],
    );
}

#[test]
fn in_comparison_uses_only_unmatched_rows() {
    let schema = [
        ("ts", DataType::Timestamp, true),
        ("s", DataType::VarChar, true),
    ];
    let epoch = Value::VarChar("1970-01-01 00:00:00".into());
    let rows = [
        vec![Value::Timestamp(1), Value::VarChar("unavailable".into())],
        vec![Value::Timestamp(0), epoch.clone()],
        vec![Value::Timestamp(2), epoch.clone()],
        vec![Value::Null, Value::Null],
    ];
    let ts = col(0, "ts", DataType::Timestamp);
    let s = col(1, "s", DataType::VarChar);

    for (lhs, first, second) in [
        (ts.clone(), Value::Timestamp(1), s.clone()),
        (s, Value::VarChar("unavailable".into()), ts),
    ] {
        for negated in [false, true] {
            let expr = BoundExpr::InList {
                expr: Box::new(lhs.clone()),
                list: vec![BoundExpr::Literal(first.clone()), second.clone()],
                negated,
            };
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }
    }
}

#[test]
fn boolean_short_circuit_masks_runtime_case_conversion() {
    let schema = arrow_schema_from_types(&[("b", DataType::Bool, false)]);
    let rows = [vec![Value::Bool(false)], vec![Value::Bool(true)]];
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    let b = col(0, "b", DataType::Bool);
    let rhs = BoundExpr::Case {
        operand: None,
        when_then: vec![(b.clone(), BoundExpr::Literal(Value::Bool(true)))],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(8)))),
    };

    for (op, lhs, expected) in [
        (BinaryOp::And, b.clone(), [Some(false), Some(true)]),
        (
            BinaryOp::Or,
            BoundExpr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(b.clone()),
            },
            [Some(true), Some(true)],
        ),
    ] {
        let bound = BoundExpr::Binary {
            left: Box::new(lhs.clone()),
            op,
            right: Box::new(rhs.clone()),
        };
        let direct = VecExpr::Binary {
            left: Box::new(VecExpr::from_bound(&lhs)),
            op,
            right: Box::new(VecExpr::from_bound(&rhs)),
        };
        for expr in [VecExpr::from_bound(&bound), direct] {
            let actual = expr.eval_bool_3vl(&batch, &[]).unwrap();
            assert_eq!(actual.iter().collect::<Vec<_>>(), expected);
        }
    }
}

#[test]
fn and_short_circuit_masks_nested_case_comparison() {
    let schema = [
        ("b", DataType::Bool, false),
        ("ts", DataType::Timestamp, false),
        ("s", DataType::VarChar, false),
    ];
    let rows = [
        vec![
            Value::Bool(false),
            Value::Timestamp(0),
            Value::VarChar("unavailable".into()),
        ],
        vec![
            Value::Bool(true),
            Value::Timestamp(0),
            Value::VarChar("1970-01-01 00:00:00".into()),
        ],
    ];
    let expr = BoundExpr::Binary {
        left: Box::new(col(0, "b", DataType::Bool)),
        op: BinaryOp::And,
        right: Box::new(BoundExpr::Case {
            operand: Some(Box::new(col(1, "ts", DataType::Timestamp))),
            when_then: vec![(
                col(2, "s", DataType::VarChar),
                BoundExpr::Literal(Value::Bool(true)),
            )],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Bool(false)))),
        }),
    };
    assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
}

#[test]
fn searched_case_masks_fallible_predicate_conversion() {
    let schema = [("b", DataType::Bool, false)];
    let b = col(0, "b", DataType::Bool);
    let condition = BoundExpr::Case {
        operand: None,
        when_then: vec![(b.clone(), BoundExpr::Literal(Value::Bool(true)))],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(8)))),
    };
    let expr = BoundExpr::Case {
        operand: None,
        when_then: vec![
            (
                BoundExpr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(b),
                },
                BoundExpr::Literal(Value::Int64(1)),
            ),
            (condition.clone(), BoundExpr::Literal(Value::Int64(2))),
        ],
        else_expr: None,
    };
    let rows = [vec![Value::Bool(false)], vec![Value::Bool(true)]];
    assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);

    let nested = VecExpr::from_bound(&BoundExpr::Case {
        operand: None,
        when_then: vec![(condition, BoundExpr::Literal(Value::Bool(true)))],
        else_expr: None,
    });
    assert!(nested.is_fallible());
    let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
    let error = nested.eval(&batch, &[]).unwrap_err();
    assert!(
        matches!(error, Error::SqlExec(message) if message == "expected boolean expression, got INT64")
    );
}

#[test]
fn case_and_coalesce_select_full_width_branch_results() {
    let schema = [
        ("b", DataType::Bool, false),
        ("first", DataType::Int64, true),
        ("second", DataType::Int64, true),
    ];
    let rows = [
        vec![Value::Bool(true), Value::Null, Value::Int64(11)],
        vec![Value::Bool(false), Value::Int64(5), Value::Int64(12)],
        vec![Value::Bool(false), Value::Null, Value::Null],
        vec![Value::Bool(true), Value::Int64(7), Value::Int64(14)],
    ];
    let first = col(1, "first", DataType::Int64);
    let second = col(2, "second", DataType::Int64);
    let searched = BoundExpr::Case {
        operand: None,
        when_then: vec![
            (col(0, "b", DataType::Bool), first.clone()),
            (
                BoundExpr::IsNotNull(Box::new(first.clone())),
                second.clone(),
            ),
        ],
        else_expr: Some(Box::new(second.clone())),
    };
    let coalesce = BoundExpr::ScalarFunc {
        func: ScalarFunc::Coalesce,
        args: vec![first, second, BoundExpr::Literal(Value::Int64(99))],
    };
    for expr in [searched, coalesce] {
        assert!(!VecExpr::from_bound(&expr).is_fallible());
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
    }
}

#[test]
fn heterogeneous_branches_preserve_active_row_types() {
    let schema = [("b", DataType::Bool, false), ("n", DataType::Int32, true)];
    let rows = [
        vec![Value::Bool(true), Value::Null],
        vec![Value::Bool(false), Value::Int32(6)],
    ];
    let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
    let b = col(0, "b", DataType::Bool);
    let mixed = BoundExpr::Case {
        operand: None,
        when_then: vec![(b.clone(), BoundExpr::Literal(Value::Int32(5)))],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(7)))),
    };
    let narrowed_case = BoundExpr::Case {
        operand: None,
        when_then: vec![(b, mixed.clone())],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Int32(6)))),
    };
    let narrowed_coalesce = BoundExpr::ScalarFunc {
        func: ScalarFunc::Coalesce,
        args: vec![col(1, "n", DataType::Int32), mixed],
    };
    for expr in [narrowed_case, narrowed_coalesce] {
        let expr = VecExpr::from_bound(&expr);
        assert!(!expr.is_fallible());
        let result = expr.eval(&batch, &[]).unwrap();
        assert!(matches!(result.value_at(0).unwrap(), Value::Int32(5)));
        assert!(matches!(result.value_at(1).unwrap(), Value::Int32(6)));
    }
}

#[test]
fn mixed_integer_branches_preserve_checked_arithmetic() {
    let schema = [("b", DataType::Bool, false), ("n", DataType::Int32, true)];
    let rows = [
        vec![Value::Bool(true), Value::Int32(i32::MAX)],
        vec![Value::Bool(false), Value::Null],
    ];
    let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
    let narrow = col(1, "n", DataType::Int32);
    let wide = BoundExpr::Literal(Value::Int64(i64::MAX - 1));
    let case = BoundExpr::Case {
        operand: None,
        when_then: vec![(col(0, "b", DataType::Bool), narrow.clone())],
        else_expr: Some(Box::new(wide.clone())),
    };
    let coalesce = BoundExpr::ScalarFunc {
        func: ScalarFunc::Coalesce,
        args: vec![narrow, wide],
    };
    let expected = Error::SqlExec("INT32 arithmetic overflow".into()).to_string();
    let mixed_errors = [case, coalesce].map(|branch| {
        let root = VecExpr::from_bound(&branch).eval(&batch, &[]).unwrap();
        assert_eq!(root.data_type(), Some(DataType::Int64));
        assert_eq!(root.value_at(0).unwrap(), Value::Int64(i64::from(i32::MAX)));
        assert_eq!(root.value_at(1).unwrap(), Value::Int64(i64::MAX - 1));

        let expr = BoundExpr::Binary {
            left: Box::new(branch),
            op: BinaryOp::Add,
            right: Box::new(BoundExpr::Literal(Value::Int32(1))),
        };
        let scalar = eval_expr(&expr, &rows[0], &[]).unwrap_err();
        assert_eq!(scalar.to_string(), expected);
        let vector = VecExpr::from_bound(&expr);
        let narrow = vector.eval(&batch.slice(0, 1), &[]).unwrap_err();
        assert_eq!(narrow.to_string(), expected);
        let wide = vector.eval(&batch.slice(1, 1), &[]).unwrap();
        assert_eq!(wide.value_at(0).unwrap(), Value::Int64(i64::MAX));

        vector.eval(&batch, &[]).err().map(|e| e.to_string())
    });
    assert_eq!(mixed_errors, [Some(expected.clone()), Some(expected)]);
}

#[test]
fn nested_float_branches_keep_row_precision_until_projection() {
    let schema = [("b", DataType::Bool, false)];
    let rows = [vec![Value::Bool(true)], vec![Value::Bool(false)]];
    let batch = rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
    let b = col(0, "b", DataType::Bool);
    let case = BoundExpr::Case {
        operand: None,
        when_then: vec![(b.clone(), BoundExpr::Literal(Value::Float32(16_777_216.0)))],
        else_expr: None,
    };
    let branch = BoundExpr::ScalarFunc {
        func: ScalarFunc::Coalesce,
        args: vec![case, BoundExpr::Literal(Value::Float64(16_777_216.0))],
    };
    let branch = BoundExpr::Case {
        operand: None,
        when_then: vec![(BoundExpr::Literal(Value::Bool(true)), branch)],
        else_expr: None,
    };
    let root = VecExpr::from_bound(&branch).eval(&batch, &[]).unwrap();
    assert_eq!(root.data_type(), Some(DataType::Float64));
    assert_eq!(root.value_at(0).unwrap(), Value::Float64(16_777_216.0));
    assert_eq!(root.value_at(1).unwrap(), Value::Float64(16_777_216.0));

    let expr = BoundExpr::Binary {
        left: Box::new(branch),
        op: BinaryOp::Add,
        right: Box::new(BoundExpr::Literal(Value::Float32(1.0))),
    };
    assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
    let output = VecExpr::from_bound(&expr)
        .eval_array(&batch, &[], DataType::Float64)
        .unwrap();
    let output = output.as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(output.values().as_ref(), &[16_777_216.0, 16_777_217.0]);

    let incompatible = VecExpr::from_bound(&BoundExpr::Case {
        operand: None,
        when_then: vec![(b, BoundExpr::Literal(Value::UInt64(u64::MAX)))],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Float64(0.5)))),
    });
    let ColumnarValue::Dynamic(values) = incompatible.eval(&batch, &[]).unwrap() else {
        panic!("mixed UINT64 and FLOAT64 must retain their exact values");
    };
    assert_eq!(values, [Value::UInt64(u64::MAX), Value::Float64(0.5)]);
}

#[test]
fn compiled_metadata_is_shared_and_checks_function_arity() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<VecExpr>();

    let expr = VecExpr::ScalarFunc {
        func: ScalarFunc::Lower,
        args: Vec::new(),
    }
    .compile();
    let VecExpr::Compiled(first) = &expr else {
        panic!("function must be compiled")
    };
    let VecExpr::Compiled(second) = expr.clone().compile() else {
        panic!("function must stay compiled")
    };
    assert!(Arc::ptr_eq(first, &second));
    assert_eq!(expr.inferred_type(), Some(DataType::VarChar));
    assert!(expr.is_fallible());

    let rows = [vec![Value::Bool(true)], vec![Value::Bool(false)]];
    let schema = arrow_schema_from_types(&[("b", DataType::Bool, false)]);
    let batch = rows_to_record_batch(&schema, &rows).unwrap();
    assert!(matches!(expr.eval(&batch, &[]), Err(Error::SqlExec(_))));

    let skipped = VecExpr::AndChain(vec![VecExpr::Literal(Value::Bool(false)), expr]).compile();
    let actual = skipped.eval_bool_3vl(&batch, &[]).unwrap();
    assert_eq!(
        actual.iter().collect::<Vec<_>>(),
        [Some(false), Some(false)]
    );
}

#[test]
fn long_and_or_chains_are_stack_safe() {
    let schema = [("x", DataType::Int64, false)];
    let rows = vec![vec![Value::Int64(1)], vec![Value::Int64(2)]];
    let mut expr = BoundExpr::Binary {
        left: Box::new(col(0, "x", DataType::Int64)),
        op: BinaryOp::Gt,
        right: Box::new(BoundExpr::Literal(Value::Int64(0))),
    };
    for _ in 0..2000 {
        expr = BoundExpr::Binary {
            left: Box::new(expr),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Literal(Value::Bool(true))),
        };
    }
    let ve = VecExpr::from_bound(&expr);
    assert!(matches!(ve, VecExpr::Compiled(compiled)
        if matches!(&compiled.expr, VecExpr::AndChain(terms) if terms.len() == 2001)));
    assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
}

#[test]
fn differential_casts_timestamps_operand_case_in_short_circuit_and_null_lane_arith() {
    let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
    let schema = [
        ("ts", DataType::Timestamp, true),
        ("s", DataType::VarChar, true),
        ("i64", DataType::Int64, true),
        ("f64", DataType::Float64, true),
        ("bin", DataType::VarBytes, true),
    ];
    let rows = vec![
        vec![
            Value::Timestamp(1_700_000_000_000_000),
            Value::VarChar("2023-11-14 22:13:20".into()),
            Value::Int64(10),
            Value::Float64(neg_nan),
            Value::VarBytes(b"hello".to_vec()),
        ],
        vec![
            Value::Timestamp(0),
            Value::VarChar("1970-01-01 00:00:00".into()),
            Value::Int64(20),
            Value::Float64(-0.0),
            Value::VarBytes(b"world".to_vec()),
        ],
        vec![Value::Null; 5],
    ];

    // Timestamp <-> VarChar comparisons in both directions (including IS [NOT] DISTINCT FROM)
    for op in [
        BinaryOp::Eq,
        BinaryOp::Lt,
        BinaryOp::Ge,
        BinaryOp::IsDistinctFrom,
        BinaryOp::IsNotDistinctFrom,
    ] {
        let e1 = BoundExpr::Binary {
            left: Box::new(col(0, "ts", DataType::Timestamp)),
            op,
            right: Box::new(col(1, "s", DataType::VarChar)),
        };
        assert_scalar_vec_equiv(&e1, &schema, &rows, &[]);
        let e2 = BoundExpr::Binary {
            left: Box::new(col(1, "s", DataType::VarChar)),
            op,
            right: Box::new(col(0, "ts", DataType::Timestamp)),
        };
        assert_scalar_vec_equiv(&e2, &schema, &rows, &[]);
    }

    // Casts: Float64(-NaN) -> VarChar, Timestamp <-> Int64/VarChar, VarBytes <-> VarChar, VarChar -> Bool
    for expr in [
        BoundExpr::Cast {
            expr: Box::new(col(3, "f64", DataType::Float64)),
            target: DataType::VarChar,
        },
        BoundExpr::Cast {
            expr: Box::new(col(0, "ts", DataType::Timestamp)),
            target: DataType::Int64,
        },
        BoundExpr::Cast {
            expr: Box::new(col(0, "ts", DataType::Timestamp)),
            target: DataType::VarChar,
        },
        BoundExpr::Cast {
            expr: Box::new(col(1, "s", DataType::VarChar)),
            target: DataType::Timestamp,
        },
        BoundExpr::Cast {
            expr: Box::new(col(4, "bin", DataType::VarBytes)),
            target: DataType::VarChar,
        },
        BoundExpr::Cast {
            expr: Box::new(col(1, "s", DataType::VarChar)),
            target: DataType::VarBytes,
        },
        BoundExpr::Cast {
            expr: Box::new(col(2, "i64", DataType::Int64)),
            target: DataType::Int32,
        },
        BoundExpr::Cast {
            expr: Box::new(col(2, "i64", DataType::Int64)),
            target: DataType::UInt64,
        },
        BoundExpr::Cast {
            expr: Box::new(col(2, "i64", DataType::Int64)),
            target: DataType::Float32,
        },
    ] {
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
    }

    // Operand CASE with NULL WHEN (must never match NULL = NULL) and short-circuiting WHEN
    let op_case = BoundExpr::Case {
        operand: Some(Box::new(col(2, "i64", DataType::Int64))),
        when_then: vec![
            (
                BoundExpr::Literal(Value::Null),
                BoundExpr::Literal(Value::VarChar("never".into())),
            ),
            (
                BoundExpr::Literal(Value::Int64(10)),
                BoundExpr::Literal(Value::VarChar("ten".into())),
            ),
            (
                BoundExpr::Literal(Value::Int64(20)),
                BoundExpr::Literal(Value::VarChar("twenty".into())),
            ),
        ],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::VarChar("other".into())))),
    };
    assert_scalar_vec_equiv(&op_case, &schema, &rows, &[]);

    // Short-circuiting IN: `i64 IN (10, 20, 1/0)` on rows {10, 20, NULL} must NOT error!
    let sc_in = BoundExpr::InList {
        expr: Box::new(col(2, "i64", DataType::Int64)),
        list: vec![
            BoundExpr::Literal(Value::Int64(10)),
            BoundExpr::Literal(Value::Int64(20)),
            BoundExpr::Binary {
                left: Box::new(BoundExpr::Literal(Value::Int64(1))),
                op: BinaryOp::Div,
                right: Box::new(BoundExpr::Literal(Value::Int64(0))),
            },
        ],
        negated: false,
    };
    assert_scalar_vec_equiv(&sc_in, &schema, &rows, &[]);

    // SUBSTRING with negative length skipped on NULL text row
    let sub_null_only = BoundExpr::ScalarFunc {
        func: ScalarFunc::Substring,
        args: vec![
            col(1, "s", DataType::VarChar),
            BoundExpr::Literal(Value::Int64(1)),
            BoundExpr::Literal(Value::Int64(-5)),
        ],
    };
    assert_scalar_vec_equiv(&sub_null_only, &schema, &[vec![Value::Null; 5]], &[]);
    // Non-null text with negative length MUST error
    assert_scalar_vec_equiv(&sub_null_only, &schema, &rows, &[]);

    // Null lane containing `i64::MAX` in raw Arrow buffer must NOT trigger overflow in `add`!
    let dirty_l = Int64Array::new(
        ScalarBuffer::from(vec![i64::MAX, 5]),
        Some(NullBuffer::from(vec![false, true])),
    );
    let dirty_r = Int64Array::new(ScalarBuffer::from(vec![1, 7]), None);
    let dirty_schema =
        arrow_schema_from_types(&[("l", DataType::Int64, true), ("r", DataType::Int64, false)]);
    let dirty_batch =
        RecordBatch::try_new(dirty_schema, vec![Arc::new(dirty_l), Arc::new(dirty_r)]).unwrap();
    let add_ve = VecExpr::from_bound(&BoundExpr::Binary {
        left: Box::new(col(0, "l", DataType::Int64)),
        op: BinaryOp::Add,
        right: Box::new(col(1, "r", DataType::Int64)),
    });
    let res = add_ve
        .eval_array(&dirty_batch, &[], DataType::Int64)
        .unwrap();
    let out = res.as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(out.is_null(0));
    assert_eq!(out.value(1), 12);

    // Verify `VecExpr::from_mir` lowering and Display formatting
    let mut slots = BTreeMap::new();
    slots.insert(ColId(0), 0);
    let col_infos = vec![ColInfo {
        name: "x".into(),
        data_type: DataType::Int64,
        nullable: true,
    }];
    let mir = MirExpr::Binary {
        left: Box::new(MirExpr::Col(ColId(0))),
        op: BinaryOp::Gt,
        right: Box::new(MirExpr::Literal(Value::Int64(5))),
    };
    let ve = VecExpr::from_mir(&mir, &slots, &col_infos).unwrap();
    assert_eq!(ve.to_string(), "(x > 5)");
    assert!(!ve.is_fallible());
    assert!(matches!(ve, VecExpr::Compiled(compiled) if !compiled.properties.fallible));
}
