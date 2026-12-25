use super::*;
use crate::sql::types::bitwise_result_type;

const TYPES: [DataType; 9] = [
    DataType::Bool,
    DataType::Int32,
    DataType::Int64,
    DataType::UInt64,
    DataType::Float32,
    DataType::Float64,
    DataType::Timestamp,
    DataType::VarChar,
    DataType::VarBytes,
];

const COMPARISONS: [BinaryOp; 8] = [
    BinaryOp::Eq,
    BinaryOp::Ne,
    BinaryOp::Lt,
    BinaryOp::Le,
    BinaryOp::Gt,
    BinaryOp::Ge,
    BinaryOp::IsDistinctFrom,
    BinaryOp::IsNotDistinctFrom,
];

const OTHER_BINARY_OPS: [BinaryOp; 16] = [
    BinaryOp::Add,
    BinaryOp::Sub,
    BinaryOp::Mul,
    BinaryOp::Div,
    BinaryOp::Mod,
    BinaryOp::TsAdd,
    BinaryOp::TsSub,
    BinaryOp::TsDiff,
    BinaryOp::And,
    BinaryOp::Or,
    BinaryOp::Concat,
    BinaryOp::BitwiseAnd,
    BinaryOp::BitwiseOr,
    BinaryOp::BitwiseXor,
    BinaryOp::ShiftLeft,
    BinaryOp::ShiftRight,
];

fn samples(data_type: DataType) -> Vec<Value> {
    let mut values: Vec<_> = match data_type {
        DataType::Bool => [false, true].into_iter().map(Value::Bool).collect(),
        DataType::Int32 => [i32::MIN, -1, 0, 1, 2, i32::MAX]
            .into_iter()
            .map(Value::Int32)
            .collect(),
        DataType::Int64 => [i64::MIN, -1, 0, 1, 9_007_199_254_740_993, i64::MAX]
            .into_iter()
            .map(Value::Int64)
            .collect(),
        DataType::UInt64 => [0, 1, 9_007_199_254_740_993, 1 << 63, u64::MAX]
            .into_iter()
            .map(Value::UInt64)
            .collect(),
        // Keep the arithmetic inputs finite. The ordering test below covers NaN payloads.
        DataType::Float32 => [-16_777_216.0, -1.5, -0.0, 0.0, 1.0, 16_777_216.0]
            .into_iter()
            .map(Value::Float32)
            .collect(),
        DataType::Float64 => [
            -9_007_199_254_740_992.0,
            -1.5,
            -0.0,
            0.0,
            1.0,
            9_007_199_254_740_992.0,
        ]
        .into_iter()
        .map(Value::Float64)
        .collect(),
        DataType::Timestamp => [
            i64::MIN,
            -1_234_567,
            -1,
            0,
            1,
            1_700_000_000_000_000,
            i64::MAX,
        ]
        .into_iter()
        .map(Value::Timestamp)
        .collect(),
        DataType::VarChar => [
            "",
            "0",
            "Ab",
            "  HéLlO — storage  ",
            "1970-01-01 00:00:00.000001",
        ]
        .into_iter()
        .map(|s| Value::VarChar(s.into()))
        .collect(),
        DataType::VarBytes => [b"".as_slice(), b"a", b"long byte value", b"\xff"]
            .into_iter()
            .map(|b| Value::VarBytes(b.to_vec()))
            .collect(),
        DataType::List { elem, depth } => vec![
            Value::List {
                elem,
                depth,
                values: Vec::new(),
            },
            Value::List {
                elem,
                depth,
                values: vec![Value::Null],
            },
        ],
    };
    values.push(Value::Null);
    values
}

fn binary(left: BoundExpr, op: BinaryOp, right: BoundExpr) -> BoundExpr {
    BoundExpr::Binary {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

fn function(func: ScalarFunc, args: Vec<BoundExpr>) -> BoundExpr {
    BoundExpr::ScalarFunc { func, args }
}

fn paired_rows(lhs: &[Value], rhs: &[Value]) -> Vec<Vec<Value>> {
    lhs.iter()
        .flat_map(|left| rhs.iter().map(|right| vec![left.clone(), right.clone()]))
        .collect()
}

#[test]
fn binary_operators_across_all_column_types_and_null_combinations() {
    let null_rows = [vec![Value::Null; 2], vec![Value::Null; 2]];
    for lhs_type in TYPES {
        let lhs = samples(lhs_type);
        for rhs_type in TYPES {
            let rows = paired_rows(&lhs, &samples(rhs_type));
            let schema =
                arrow_schema_from_types(&[("lhs", lhs_type, true), ("rhs", rhs_type, true)]);
            let batch = rows_to_record_batch(&schema, &rows).unwrap();
            let null_batch = rows_to_record_batch(&schema, &null_rows).unwrap();
            for op in COMPARISONS.into_iter().chain(OTHER_BINARY_OPS) {
                let expr = binary(col(0, "lhs", lhs_type), op, col(1, "rhs", rhs_type));
                let vector = VecExpr::from_bound(&expr);
                assert_scalar_vec_batch_equiv(&expr, &vector, &batch, &rows, &[]);
                assert_scalar_vec_batch_equiv(&expr, &vector, &null_batch, &null_rows, &[]);
            }
        }
    }
}

/// FN-4: every in-range shift amount and every bitwise operator over all integer type pairs,
/// with NULLs, both evaluators, column and literal operands. Out-of-range amounts and
/// negative signed operands mixed with `UINT64` must fail in both evaluators.
#[test]
fn bitwise_operators_match_across_integer_types_and_shift_amounts() {
    let ints = [DataType::Int32, DataType::Int64, DataType::UInt64];
    let values = |dt: DataType| -> Vec<Value> {
        let mut v: Vec<Value> = match dt {
            DataType::Int32 => [i32::MIN, -6, -1, 0, 1, 0x5a5a, i32::MAX]
                .into_iter()
                .map(Value::Int32)
                .collect(),
            DataType::Int64 => [i64::MIN, -6, -1, 0, 1, 0x5a5a_5a5a_5a5a, i64::MAX]
                .into_iter()
                .map(Value::Int64)
                .collect(),
            _ => [0, 1, 6, 0x5a5a_5a5a_5a5a, 1 << 63, u64::MAX]
                .into_iter()
                .map(Value::UInt64)
                .collect(),
        };
        v.push(Value::Null);
        v
    };
    for lhs_type in ints {
        for rhs_type in ints {
            for op in [
                BinaryOp::BitwiseAnd,
                BinaryOp::BitwiseOr,
                BinaryOp::BitwiseXor,
            ] {
                let mixed_sign = (lhs_type == DataType::UInt64) != (rhs_type == DataType::UInt64);
                // Non-negative values only when a signed operand meets `UINT64`.
                let keep = |v: &Value| {
                    !mixed_sign
                        || !matches!(v, Value::Int32(x) if *x < 0)
                            && !matches!(v, Value::Int64(x) if *x < 0)
                };
                let lhs: Vec<Value> = values(lhs_type).into_iter().filter(keep).collect();
                let rhs: Vec<Value> = values(rhs_type).into_iter().filter(keep).collect();
                let rows = paired_rows(&lhs, &rhs);
                let schema = [("lhs", lhs_type, true), ("rhs", rhs_type, true)];
                let expr = binary(col(0, "lhs", lhs_type), op, col(1, "rhs", rhs_type));
                assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
                for row in &rows {
                    let got = eval_expr(&expr, row, &[]).unwrap();
                    if row.iter().any(|v| matches!(v, Value::Null)) {
                        assert_eq!(got, Value::Null);
                    } else {
                        assert_eq!(
                            value_data_type(&got),
                            bitwise_result_type(op, lhs_type, rhs_type)
                        );
                    }
                }
                for literal in &rhs {
                    let lit = BoundExpr::Literal(literal.clone());
                    let expr = binary(col(0, "lhs", lhs_type), op, lit);
                    let rows: Vec<_> = lhs.iter().map(|v| vec![v.clone()]).collect();
                    assert_scalar_vec_equiv(&expr, &[("lhs", lhs_type, true)], &rows, &[]);
                }
            }
            for op in [BinaryOp::ShiftLeft, BinaryOp::ShiftRight] {
                let bits = if lhs_type == DataType::Int32 { 32 } else { 64 };
                let amounts: Vec<Value> = (0..bits)
                    .map(|n| match rhs_type {
                        DataType::Int32 => Value::Int32(n),
                        DataType::Int64 => Value::Int64(i64::from(n)),
                        _ => Value::UInt64(n as u64),
                    })
                    .chain([Value::Null])
                    .collect();
                let rows = paired_rows(&values(lhs_type), &amounts);
                let schema = [("lhs", lhs_type, true), ("rhs", rhs_type, true)];
                let expr = binary(col(0, "lhs", lhs_type), op, col(1, "rhs", rhs_type));
                assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
                let bad = match rhs_type {
                    DataType::Int32 => vec![Value::Int32(-1), Value::Int32(bits)],
                    DataType::Int64 => vec![Value::Int64(-1), Value::Int64(i64::from(bits))],
                    _ => vec![Value::UInt64(bits as u64), Value::UInt64(u64::MAX)],
                };
                for amount in bad {
                    let rows = vec![vec![values(lhs_type)[1].clone(), amount]];
                    let scalar = eval_expr(&expr, &rows[0], &[]).unwrap_err();
                    assert!(scalar.to_string().contains("shift amount"), "{scalar}");
                    let batch =
                        rows_to_record_batch(&arrow_schema_from_types(&schema), &rows).unwrap();
                    let vector = VecExpr::from_bound(&expr).eval(&batch, &[]).unwrap_err();
                    assert_eq!(vector.to_string(), scalar.to_string());
                }
            }
        }
    }
    // Arithmetic right shift for signed types, logical for UINT64; left shifts drop high bits.
    for (lhs, op, rhs, want) in [
        (
            Value::Int32(-16),
            BinaryOp::ShiftRight,
            Value::Int64(2),
            Value::Int32(-4),
        ),
        (
            Value::Int64(-1),
            BinaryOp::ShiftRight,
            Value::Int64(63),
            Value::Int64(-1),
        ),
        (
            Value::UInt64(u64::MAX),
            BinaryOp::ShiftRight,
            Value::Int64(63),
            Value::UInt64(1),
        ),
        (
            Value::Int64(1),
            BinaryOp::ShiftLeft,
            Value::Int64(63),
            Value::Int64(i64::MIN),
        ),
        (
            Value::Int32(3),
            BinaryOp::ShiftLeft,
            Value::Int32(31),
            Value::Int32(i32::MIN),
        ),
        (
            Value::Int32(-1),
            BinaryOp::BitwiseAnd,
            Value::Int64(0xff),
            Value::Int64(0xff),
        ),
        (
            Value::UInt64(1 << 63),
            BinaryOp::BitwiseOr,
            Value::Int64(1),
            Value::UInt64((1 << 63) | 1),
        ),
        (
            Value::Int64(6),
            BinaryOp::BitwiseXor,
            Value::Int64(3),
            Value::Int64(5),
        ),
    ] {
        let expr = binary(BoundExpr::Literal(lhs), op, BoundExpr::Literal(rhs));
        assert_eq!(eval_expr(&expr, &[], &[]).unwrap(), want);
    }
    let err = eval_expr(
        &binary(
            BoundExpr::Literal(Value::UInt64(1)),
            BinaryOp::BitwiseAnd,
            BoundExpr::Literal(Value::Int64(-1)),
        ),
        &[],
        &[],
    )
    .unwrap_err();
    assert!(err.to_string().contains("out of range for UINT64"), "{err}");
    for (v, want) in [
        (Value::Int32(-1), 32),
        (Value::Int64(-1), 64),
        (Value::UInt64(u64::MAX), 64),
        (Value::Int64(0b1011), 3),
    ] {
        let expr = function(ScalarFunc::BitCount, vec![BoundExpr::Literal(v)]);
        assert_eq!(eval_expr(&expr, &[], &[]).unwrap(), Value::Int64(want));
    }
}

#[test]
fn float32_nan_sign_and_payload_ordering_across_float_widths() {
    let narrow_bits = [
        0xffc0_0002,
        0xffc0_0001,
        0xff80_0001,
        f32::NEG_INFINITY.to_bits(),
        (-0.0f32).to_bits(),
        0,
        f32::INFINITY.to_bits(),
        0x7f80_0001,
        0x7fc0_0001,
        0x7fc0_0002,
    ];
    let wide_bits = [
        0xfff8_0000_4000_0000,
        0xfff8_0000_2000_0000,
        0xfff0_0000_2000_0000,
        f64::NEG_INFINITY.to_bits(),
        (-0.0f64).to_bits(),
        0,
        f64::INFINITY.to_bits(),
        0x7ff0_0000_2000_0000,
        0x7ff8_0000_2000_0000,
        0x7ff8_0000_2000_0001,
        0x7ff8_0000_4000_0000,
    ];
    let narrow = narrow_bits.map(|bits| Value::Float32(f32::from_bits(bits)));
    let wide = wide_bits.map(|bits| Value::Float64(f64::from_bits(bits)));
    for (dt, values) in [
        (DataType::Float32, narrow.as_slice()),
        (DataType::Float64, wide.as_slice()),
    ] {
        let mut rows: Vec<_> = values.iter().map(|x| vec![x.clone()]).collect();
        rows.push(vec![Value::Null]);
        for literal in values {
            let col = col(0, "v", dt);
            let lit = BoundExpr::Literal(literal.clone());
            for op in COMPARISONS {
                for expr in [
                    binary(col.clone(), op, lit.clone()),
                    binary(lit.clone(), op, col.clone()),
                ] {
                    assert_scalar_vec_equiv(&expr, &[("v", dt, true)], &rows, &[]);
                }
            }
        }
    }
    for (lhs_type, lhs, rhs_type, rhs) in [
        (
            DataType::Float64,
            wide.as_slice(),
            DataType::Float64,
            wide.as_slice(),
        ),
        (
            DataType::Float32,
            narrow.as_slice(),
            DataType::Float32,
            narrow.as_slice(),
        ),
        (
            DataType::Float32,
            narrow.as_slice(),
            DataType::Float64,
            wide.as_slice(),
        ),
        (
            DataType::Float64,
            wide.as_slice(),
            DataType::Float32,
            narrow.as_slice(),
        ),
    ] {
        let rows = paired_rows(lhs, rhs);
        let schema = [("lhs", lhs_type, true), ("rhs", rhs_type, true)];
        for op in COMPARISONS {
            let expr = binary(col(0, "lhs", lhs_type), op, col(1, "rhs", rhs_type));
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }
    }
}

#[test]
fn null_safe_comparisons_against_an_untyped_null_literal() {
    for data_type in TYPES {
        let schema = [("value", data_type, true)];
        let rows: Vec<_> = samples(data_type)
            .into_iter()
            .map(|value| vec![value])
            .collect();
        let column = col(0, "value", data_type);
        let null = BoundExpr::Literal(Value::Null);
        for op in [BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom] {
            for (lhs, rhs) in [
                (column.clone(), null.clone()),
                (null.clone(), column.clone()),
                (null.clone(), null.clone()),
            ] {
                assert_scalar_vec_equiv(&binary(lhs, op, rhs), &schema, &rows, &[]);
            }
        }
    }
}

#[test]
fn unary_operators_and_scalar_functions_across_all_column_types() {
    for data_type in TYPES {
        let schema = [("value", data_type, true)];
        let values = samples(data_type);
        let first = BoundExpr::Literal(values[0].clone());
        let rows: Vec<_> = values.into_iter().map(|value| vec![value]).collect();
        let column = col(0, "value", data_type);
        for op in [
            UnaryOp::Neg,
            UnaryOp::Pos,
            UnaryOp::Not,
            UnaryOp::BitwiseNot,
        ] {
            let expr = BoundExpr::Unary {
                op,
                expr: Box::new(column.clone()),
            };
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }
        for expr in [
            BoundExpr::IsNull(Box::new(column.clone())),
            BoundExpr::IsNotNull(Box::new(column.clone())),
            function(ScalarFunc::Lower, vec![column.clone()]),
            function(ScalarFunc::Upper, vec![column.clone()]),
            function(ScalarFunc::Trim, vec![column.clone()]),
            function(ScalarFunc::Length, vec![column.clone()]),
            function(ScalarFunc::Abs, vec![column.clone()]),
            function(ScalarFunc::BitCount, vec![column.clone()]),
            function(
                ScalarFunc::Substring,
                vec![column.clone(), BoundExpr::Literal(Value::Int64(2))],
            ),
            function(ScalarFunc::Concat, vec![column.clone(), first.clone()]),
            function(ScalarFunc::Coalesce, vec![column.clone(), first.clone()]),
            function(ScalarFunc::NullIf, vec![column, first]),
        ] {
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }
    }
}

#[test]
fn casts_across_all_column_types_and_conversion_boundaries() {
    for source in TYPES {
        let schema = [("value", source, true)];
        let mut values = samples(source);
        match source {
            DataType::Float32 => values.extend(
                [f32::NEG_INFINITY, f32::INFINITY, f32::NAN, f32::MAX]
                    .into_iter()
                    .map(Value::Float32),
            ),
            DataType::Float64 => {
                let i64_end = -(i64::MIN as f64);
                let u64_end = 18_446_744_073_709_551_616.0f64;
                values.extend(
                    [
                        f64::NEG_INFINITY,
                        f64::INFINITY,
                        f64::NAN,
                        f64::MAX,
                        -0.5,
                        -2_147_483_649.0,
                        -2_147_483_648.75,
                        2_147_483_647.75,
                        2_147_483_648.0,
                        -i64_end,
                        f64::from_bits(i64_end.to_bits() - 1),
                        i64_end,
                        f64::from_bits(u64_end.to_bits() - 1),
                        u64_end,
                    ]
                    .into_iter()
                    .map(Value::Float64),
                );
            }
            DataType::Timestamp => {
                values.extend([Value::Timestamp(i64::MIN), Value::Timestamp(i64::MAX)])
            }
            DataType::VarChar => values.extend(
                [
                    " yEs ",
                    " -42 ",
                    "2147483648",
                    "18446744073709551615",
                    "18446744073709551616",
                ]
                .into_iter()
                .map(|s| Value::VarChar(s.into())),
            ),
            _ => {}
        }
        let rows: Vec<_> = values.into_iter().map(|value| vec![value]).collect();
        for target in TYPES {
            let expr = BoundExpr::Cast {
                expr: Box::new(col(0, "value", source)),
                target,
            };
            assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        }
    }
}

#[test]
fn substring_boundaries_on_sliced_unicode_views() {
    let schema = [
        ("text", DataType::VarChar, true),
        ("start", DataType::Int64, true),
        ("length", DataType::Int64, true),
    ];
    let rows = [
        vec![
            Value::VarChar("padding".into()),
            Value::Int64(3),
            Value::Int64(-1),
        ],
        vec![
            Value::VarChar("é🙂xyz".into()),
            Value::Int64(2),
            Value::Int64(1),
        ],
        vec![
            Value::VarChar("é🙂xyz".into()),
            Value::Int64(0),
            Value::Int64(2),
        ],
        vec![
            Value::VarChar("overflow view é🙂xyz".into()),
            Value::Int64(-2),
            Value::Int64(5),
        ],
        vec![
            Value::VarChar("xyz".into()),
            Value::Int64(i64::MIN),
            Value::Int64(i64::MAX),
        ],
        vec![
            Value::VarChar("xyz".into()),
            Value::Int64(i64::MAX),
            Value::Int64(i64::MAX),
        ],
        vec![
            Value::VarChar("xyz".into()),
            Value::Int64(1),
            Value::Int64(0),
        ],
        vec![Value::VarChar("".into()), Value::Int64(1), Value::Int64(2)],
        vec![Value::VarChar("xyz".into()), Value::Int64(2), Value::Null],
        vec![Value::VarChar("xyz".into()), Value::Null, Value::Int64(-1)],
        vec![Value::Null, Value::Int64(2), Value::Int64(-1)],
        vec![
            Value::VarChar("xyz".into()),
            Value::Int64(2),
            Value::Int64(-1),
        ],
    ];
    let mut args = vec![
        col(0, "text", DataType::VarChar),
        col(1, "start", DataType::Int64),
    ];
    assert_sliced_scalar_vec_equiv(
        &function(ScalarFunc::Substring, args.clone()),
        &schema,
        &rows,
    );
    args.push(col(2, "length", DataType::Int64));
    assert_sliced_scalar_vec_equiv(&function(ScalarFunc::Substring, args), &schema, &rows);
}

#[test]
fn mir_boolean_chains_lower_membership_and_patterns_on_sliced_batches() {
    let schema = arrow_schema_from_types(&[
        ("ready", DataType::Bool, true),
        ("n", DataType::Int64, true),
        ("text", DataType::VarChar, true),
    ]);
    let slots = BTreeMap::from([(ColId(0), 2), (ColId(1), 0), (ColId(2), 1)]);
    let cols = [
        ColInfo {
            name: "text".into(),
            data_type: DataType::VarChar,
            nullable: true,
        },
        ColInfo {
            name: "ready".into(),
            data_type: DataType::Bool,
            nullable: true,
        },
        ColInfo {
            name: "n".into(),
            data_type: DataType::Int64,
            nullable: true,
        },
    ];
    let rows = [
        vec![Value::Null; 3],
        vec![
            Value::Bool(true),
            Value::Int64(10),
            Value::VarChar("prefixAlpha!".into()),
        ],
        vec![
            Value::Bool(true),
            Value::Int64(20),
            Value::VarChar("PREFIXlonger!".into()),
        ],
        vec![
            Value::Bool(false),
            Value::Int64(30),
            Value::VarChar("other".into()),
        ],
        vec![
            Value::Null,
            Value::Int64(10),
            Value::VarChar("prefixAlpha!".into()),
        ],
        vec![
            Value::Bool(true),
            Value::Null,
            Value::VarChar("PREFIXlonger!".into()),
        ],
        vec![Value::Bool(true), Value::Int64(30), Value::Null],
        vec![
            Value::Bool(false),
            Value::Int64(10),
            Value::VarChar("prefixIgnored".into()),
        ],
    ];
    let rows_in_slice = 1..rows.len() - 1;
    let batch = rows_to_record_batch(&schema, &rows)
        .unwrap()
        .slice(rows_in_slice.start, rows_in_slice.len());
    let rows = &rows[rows_in_slice];
    let ready = MirExpr::Col(ColId(1));
    let pattern = MirExpr::Like {
        expr: Box::new(MirExpr::Col(ColId(0))),
        pattern: Box::new(MirExpr::Literal(Value::VarChar("prefix%".into()))),
        negated: false,
        case_insensitive: true,
    };
    let compiled = VecExpr::from_mir(&pattern, &slots, &cols).unwrap();
    assert!(matches!(
        compiled,
        VecExpr::Compiled(node) if matches!(&node.expr, VecExpr::Like { const_pattern: Some(_), .. })
    ));

    let combine = |left, op, right| MirExpr::Binary {
        left: Box::new(left),
        op,
        right: Box::new(right),
    };
    for (items, negated, expect_const_set) in [
        ([Value::Int64(10), Value::Int64(20)], false, true),
        ([Value::Int64(10), Value::Null], true, false),
    ] {
        let membership = MirExpr::InList {
            expr: Box::new(MirExpr::Col(ColId(2))),
            list: items.into_iter().map(MirExpr::Literal).collect(),
            negated,
        };
        let compiled = VecExpr::from_mir(&membership, &slots, &cols).unwrap();
        let VecExpr::Compiled(node) = compiled else {
            panic!("expected compiled IN list");
        };
        let VecExpr::InList { const_set, .. } = &node.expr else {
            panic!("expected lowered IN list");
        };
        assert_eq!(const_set.is_some(), expect_const_set);

        for op in [BinaryOp::And, BinaryOp::Or] {
            let mir = combine(
                ready.clone(),
                op,
                combine(membership.clone(), op, pattern.clone()),
            );
            let bound = mir.to_bound_expr(&slots, &cols).unwrap();
            let vector = VecExpr::from_mir(&mir, &slots, &cols).unwrap();
            let VecExpr::Compiled(node) = &vector else {
                panic!("expected compiled boolean chain");
            };
            match (&node.expr, op) {
                (VecExpr::AndChain(terms), BinaryOp::And)
                | (VecExpr::OrChain(terms), BinaryOp::Or) => assert_eq!(terms.len(), 3),
                _ => panic!("expected lowered {op:?} chain"),
            }
            assert_scalar_vec_batch_equiv(&bound, &vector, &batch, rows, &[]);
        }
    }
}

#[test]
fn evaluation_preserves_row_count_on_zero_column_batches() {
    let schema = arrow_schema_from_types(&[]);
    let rows = vec![vec![]; 4];
    let batch = rows_to_record_batch(&schema, &rows).unwrap().slice(1, 3);
    assert_eq!(batch.num_columns(), 0);
    let params = [Value::Int64(8)];
    let first = BoundExpr::Param { index: 0 };
    let missing = BoundExpr::Param { index: 1 };
    let expr = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            binary(
                first.clone(),
                BinaryOp::Eq,
                BoundExpr::Literal(Value::Int64(8)),
            ),
            first,
        )],
        else_expr: Some(Box::new(missing.clone())),
    };
    let vector = VecExpr::from_bound(&expr);
    assert_scalar_vec_batch_equiv(&expr, &vector, &batch, &rows[1..], &params);
    let materialized = vector.eval_array(&batch, &params, DataType::Int64).unwrap();
    assert_eq!(
        materialized.as_primitive::<Int64Type>().values().as_ref(),
        &[8, 8, 8]
    );

    let empty = batch.slice(0, 0);
    let vector = VecExpr::from_bound(&missing);
    assert_scalar_vec_batch_equiv(&missing, &vector, &empty, &[], &params);
    assert_scalar_vec_batch_equiv(&missing, &vector, &batch, &rows[1..], &params);
}

#[test]
fn nested_case_and_coalesce_short_circuit_inside_boolean_chains() {
    let schema = [
        ("enabled", DataType::Bool, true),
        ("choose", DataType::Bool, true),
        ("n", DataType::Int64, true),
        ("d", DataType::Int64, true),
    ];
    let mut rows = Vec::new();
    let bools = [Value::Bool(false), Value::Bool(true), Value::Null];
    for enabled in &bools {
        for choose in &bools {
            for n in [Value::Int64(8), Value::Int64(i64::MIN), Value::Null] {
                for d in [
                    Value::Int64(-1),
                    Value::Int64(0),
                    Value::Int64(2),
                    Value::Null,
                ] {
                    rows.push(vec![enabled.clone(), choose.clone(), n.clone(), d]);
                }
            }
        }
    }
    let divisor = col(3, "d", DataType::Int64);
    let quotient = binary(col(2, "n", DataType::Int64), BinaryOp::Div, divisor.clone());
    let branch = BoundExpr::Case {
        operand: None,
        when_then: vec![(col(1, "choose", DataType::Bool), quotient)],
        else_expr: None,
    };
    let fallback = binary(
        BoundExpr::Literal(Value::Int64(1)),
        BinaryOp::Div,
        divisor.clone(),
    );
    let comparison = binary(
        function(ScalarFunc::Coalesce, vec![branch, fallback]),
        BinaryOp::Gt,
        BoundExpr::Literal(Value::Int64(2)),
    );
    let zero = binary(divisor, BinaryOp::Eq, BoundExpr::Literal(Value::Int64(0)));
    let enabled = col(0, "enabled", DataType::Bool);
    let expr = binary(
        enabled,
        BinaryOp::And,
        binary(zero, BinaryOp::Or, comparison),
    );
    assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
}

#[test]
fn timestamp_duration_arithmetic_buffer_reuse_offsets_and_short_circuit() {
    let schema = [
        ("ok", DataType::Bool, true),
        ("ts", DataType::Timestamp, true),
        ("ts2", DataType::Timestamp, true),
        ("dur", DataType::Int64, true),
        ("note", DataType::VarChar, true),
    ];
    let rows = vec![
        vec![
            Value::Bool(false),
            Value::Timestamp(i64::MAX),
            Value::Timestamp(i64::MIN),
            Value::Int64(1),
            Value::VarChar("dropped prefix row".into()),
        ],
        vec![
            Value::Bool(true),
            Value::Timestamp(-1),
            Value::Timestamp(0),
            Value::Int64(i64::MIN),
            Value::VarChar("long payload string that stays out of line in StringView".into()),
        ],
        vec![
            Value::Bool(true),
            Value::Timestamp(i64::MIN),
            Value::Timestamp(i64::MIN),
            Value::Int64(i64::MIN),
            Value::VarChar("another long payload string kept unchanged".into()),
        ],
        vec![
            Value::Bool(true),
            Value::Null,
            Value::Timestamp(i64::MIN),
            Value::Int64(i64::MAX),
            Value::Null,
        ],
        vec![
            Value::Bool(false),
            Value::Timestamp(i64::MAX),
            Value::Timestamp(i64::MIN),
            Value::Int64(10),
            Value::VarChar("overflowing inactive row".into()),
        ],
    ];
    let arrow_schema = arrow_schema_from_types(&schema);
    let full = rows_to_record_batch(&arrow_schema, &rows).unwrap();
    // Slice at non-zero offset to test Arrow buffer/null-bitmap offset preservation.
    let sliced = full.slice(1, 3);
    let sliced_rows = &rows[1..4];

    // Direct subtraction handles dur = i64::MIN without negating it (-1 - i64::MIN == i64::MAX,
    // i64::MIN - i64::MIN == 0).
    let ts_sub_col = binary(
        col(1, "ts", DataType::Timestamp),
        BinaryOp::TsSub,
        col(3, "dur", DataType::Int64),
    );
    let ts_sub_vec = VecExpr::from_bound(&ts_sub_col);
    assert!(ts_sub_vec.is_fallible());
    let (res, prof) =
        crate::exec::profile::measure(false, || ts_sub_vec.eval(&sliced, &[]).unwrap());
    assert!(
        prof.calls.get("arrow_arith").copied().unwrap_or(0) > 0,
        "expected Arrow arithmetic kernel dispatch"
    );
    assert_scalar_vec_batch_equiv(&ts_sub_col, &ts_sub_vec, &sliced, sliced_rows, &[]);
    let ColumnarValue::Array(out_arr) = res else {
        panic!("expected array result");
    };
    assert_eq!(
        extract_value_at(out_arr.as_ref(), 0).unwrap(),
        Value::Timestamp(i64::MAX)
    );
    assert_eq!(
        extract_value_at(out_arr.as_ref(), 1).unwrap(),
        Value::Timestamp(0)
    );
    assert_eq!(extract_value_at(out_arr.as_ref(), 2).unwrap(), Value::Null);

    // Scalar/array permutations (array + scalar, scalar + array, array - scalar, array - array).
    for expr in [
        binary(
            col(1, "ts", DataType::Timestamp),
            BinaryOp::TsAdd,
            BoundExpr::Literal(Value::Int64(1_000_000)),
        ),
        binary(
            BoundExpr::Literal(Value::Int64(1_000_000)),
            BinaryOp::TsAdd,
            col(1, "ts", DataType::Timestamp),
        ),
        binary(
            col(1, "ts", DataType::Timestamp),
            BinaryOp::TsSub,
            BoundExpr::Literal(Value::Int64(i64::MIN)),
        ),
        binary(
            col(2, "ts2", DataType::Timestamp),
            BinaryOp::TsDiff,
            col(1, "ts", DataType::Timestamp),
        ),
        binary(
            BoundExpr::Literal(Value::Timestamp(0)),
            BinaryOp::TsDiff,
            col(1, "ts", DataType::Timestamp),
        ),
    ] {
        let vec_expr = VecExpr::from_bound(&expr);
        assert_scalar_vec_batch_equiv(&expr, &vec_expr, &sliced, sliced_rows, &[]);
    }

    // Selected-out overflow in AND, OR, CASE, and COALESCE on the full batch (rows 0 and 4 overflow).
    let overflow_add = binary(
        col(1, "ts", DataType::Timestamp),
        BinaryOp::TsAdd,
        BoundExpr::Literal(Value::Int64(1)),
    );
    let overflow_cmp = binary(
        overflow_add.clone(),
        BinaryOp::Gt,
        BoundExpr::Literal(Value::Timestamp(i64::MIN)),
    );
    let and_guarded = binary(
        col(0, "ok", DataType::Bool),
        BinaryOp::And,
        overflow_cmp.clone(),
    );
    let or_guarded = binary(
        BoundExpr::Unary {
            op: UnaryOp::Not,
            expr: Box::new(col(0, "ok", DataType::Bool)),
        },
        BinaryOp::Or,
        overflow_cmp,
    );
    let case_guarded = BoundExpr::Case {
        operand: None,
        when_then: vec![(col(0, "ok", DataType::Bool), overflow_add.clone())],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Timestamp(0)))),
    };
    let coalesce_guarded = function(
        ScalarFunc::Coalesce,
        vec![
            BoundExpr::Case {
                operand: None,
                when_then: vec![(
                    col(0, "ok", DataType::Bool),
                    BoundExpr::Literal(Value::Null),
                )],
                else_expr: Some(Box::new(BoundExpr::Literal(Value::Timestamp(42)))),
            },
            overflow_add,
        ],
    );
    for guarded in [and_guarded, or_guarded, case_guarded, coalesce_guarded] {
        let vec_expr = VecExpr::from_bound(&guarded);
        assert_scalar_vec_batch_equiv(&guarded, &vec_expr, &full, &rows, &[]);
    }

    // Untouched payload column retains identical Arrow StringView data buffer pointers.
    let note_col = VecExpr::from_bound(&col(4, "note", DataType::VarChar));
    let ColumnarValue::Array(note_out) = note_col.eval(&sliced, &[]).unwrap() else {
        panic!("expected array");
    };
    let orig_sv = sliced
        .column(4)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let out_sv = note_out.as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(orig_sv.data_buffers().len(), out_sv.data_buffers().len());
    for (a, b) in orig_sv
        .data_buffers()
        .iter()
        .zip(out_sv.data_buffers().iter())
    {
        assert_eq!(a.as_ptr(), b.as_ptr());
    }

    // Dynamic fallback equivalence for TsAdd / TsSub / TsDiff (including pairwise NULLs).
    let dynamic_lhs = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            col(0, "ok", DataType::Bool),
            col(1, "ts", DataType::Timestamp),
        )],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Null))),
    };
    let dynamic_rhs = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            col(0, "ok", DataType::Bool),
            BoundExpr::Literal(Value::Int64(500)),
        )],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::VarChar(
            "ignored".into(),
        )))),
    };
    for op in [BinaryOp::TsAdd, BinaryOp::TsSub] {
        let dyn_expr = binary(dynamic_lhs.clone(), op, dynamic_rhs.clone());
        let dyn_vec = VecExpr::from_bound(&dyn_expr);
        assert_scalar_vec_batch_equiv(&dyn_expr, &dyn_vec, &full, &rows, &[]);
    }
}

#[test]
fn math_functions_and_greatest_least_scalar_vector_parity() {
    let unary_math = [
        ScalarFunc::Sqrt,
        ScalarFunc::Cbrt,
        ScalarFunc::Exp,
        ScalarFunc::Ln,
        ScalarFunc::Log10,
        ScalarFunc::Log2,
        ScalarFunc::Floor,
        ScalarFunc::Ceil,
        ScalarFunc::Round,
        ScalarFunc::Trunc,
        ScalarFunc::Sign,
        ScalarFunc::Degrees,
        ScalarFunc::Radians,
    ];

    // All 9 DataTypes (including non-numeric errors, NULLs, extremes).
    for dt in TYPES {
        let schema = [("x", dt, true)];
        let mut values = samples(dt);
        if dt == DataType::Float64 {
            values.extend([
                Value::Float64(f64::NAN),
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NEG_INFINITY),
                Value::Float64(-2.5),
                Value::Float64(2.5),
                Value::Float64(3.5),
                Value::Float64(123.456),
            ]);
        } else if dt == DataType::Float32 {
            values.extend([
                Value::Float32(f32::NAN),
                Value::Float32(f32::INFINITY),
                Value::Float32(f32::NEG_INFINITY),
                Value::Float32(-2.5),
                Value::Float32(2.5),
            ]);
        }
        let rows: Vec<_> = values.into_iter().map(|v| vec![v]).collect();
        let x = col(0, "x", dt);
        for func in unary_math {
            assert_scalar_vec_equiv(&function(func, vec![x.clone()]), &schema, &rows, &[]);
        }
        // PI() zero-arg
        assert_scalar_vec_equiv(&function(ScalarFunc::Pi, vec![]), &schema, &rows, &[]);
    }

    // Binary math functions (Power, LogBase, Mod) and 2-arg Round / Trunc across numeric pairs.
    let num_types = [
        DataType::Int32,
        DataType::Int64,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
    ];
    for ta in num_types {
        let lhs_vals = match ta {
            DataType::Int32 => vec![
                Value::Int32(i32::MIN),
                Value::Int32(-25),
                Value::Int32(-1),
                Value::Int32(0),
                Value::Int32(2),
                Value::Int32(25),
                Value::Int32(i32::MAX),
                Value::Null,
            ],
            DataType::Int64 => vec![
                Value::Int64(i64::MIN),
                Value::Int64(-25),
                Value::Int64(-1),
                Value::Int64(0),
                Value::Int64(2),
                Value::Int64(25),
                Value::Int64(i64::MAX),
                Value::Null,
            ],
            DataType::UInt64 => vec![
                Value::UInt64(0),
                Value::UInt64(1),
                Value::UInt64(25),
                Value::UInt64(u64::MAX),
                Value::Null,
            ],
            DataType::Float32 => vec![
                Value::Float32(-2.5),
                Value::Float32(-0.0),
                Value::Float32(0.0),
                Value::Float32(1.0),
                Value::Float32(2.5),
                Value::Float32(f32::NAN),
                Value::Float32(f32::INFINITY),
                Value::Null,
            ],
            DataType::Float64 => vec![
                Value::Float64(-2.5),
                Value::Float64(-0.0),
                Value::Float64(0.0),
                Value::Float64(1.0),
                Value::Float64(2.5),
                Value::Float64(123.456),
                Value::Float64(f64::NAN),
                Value::Float64(f64::INFINITY),
                Value::Null,
            ],
            _ => unreachable!(),
        };
        for tb in num_types {
            let rhs_vals = match tb {
                DataType::Int32 => vec![
                    Value::Int32(-2),
                    Value::Int32(-1),
                    Value::Int32(0),
                    Value::Int32(1),
                    Value::Int32(2),
                    Value::Null,
                ],
                DataType::Int64 => vec![
                    Value::Int64(-20),
                    Value::Int64(-1),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(2),
                    Value::Null,
                ],
                DataType::UInt64 => vec![
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::UInt64(2),
                    Value::UInt64(u64::MAX),
                    Value::Null,
                ],
                DataType::Float32 => vec![
                    Value::Float32(-1.5),
                    Value::Float32(0.0),
                    Value::Float32(1.0),
                    Value::Float32(2.0),
                    Value::Null,
                ],
                DataType::Float64 => vec![
                    Value::Float64(-1.5),
                    Value::Float64(0.0),
                    Value::Float64(1.0),
                    Value::Float64(2.0),
                    Value::Float64(f64::NAN),
                    Value::Null,
                ],
                _ => unreachable!(),
            };
            let rows = paired_rows(&lhs_vals, &rhs_vals);
            let schema = [("a", ta, true), ("b", tb, true)];
            let a = col(0, "a", ta);
            let b = col(1, "b", tb);
            for func in [
                ScalarFunc::Power,
                ScalarFunc::LogBase,
                ScalarFunc::Mod,
                ScalarFunc::Round,
                ScalarFunc::Trunc,
            ] {
                assert_scalar_vec_equiv(
                    &function(func, vec![a.clone(), b.clone()]),
                    &schema,
                    &rows,
                    &[],
                );
            }
        }
    }

    // GREATEST and LEAST across homogeneous, mixed numeric, NULL-only, and NaN/signed-zero inputs.
    for dt in TYPES {
        let vals = samples(dt);
        let first = BoundExpr::Literal(vals[0].clone());
        let last = BoundExpr::Literal(vals[vals.len() - 1].clone()); // NULL
        let rows = paired_rows(&vals, &vals);
        let schema = [("a", dt, true), ("b", dt, true)];
        let a = col(0, "a", dt);
        let b = col(1, "b", dt);
        for func in [ScalarFunc::Greatest, ScalarFunc::Least] {
            assert_scalar_vec_equiv(
                &function(
                    func,
                    vec![a.clone(), b.clone(), first.clone(), last.clone()],
                ),
                &schema,
                &rows,
                &[],
            );
        }
    }

    // Mixed numeric GREATEST / LEAST + CASE active-row guarding over domain-invalid math inputs.
    let guard_schema = [("x", DataType::Float64, true), ("n", DataType::Int32, true)];
    let guard_rows = vec![
        vec![Value::Float64(-4.0), Value::Int32(10)],
        vec![Value::Float64(0.0), Value::Int32(0)],
        vec![Value::Float64(9.0), Value::Int32(2)],
        vec![Value::Float64(-0.0), Value::Null],
        vec![Value::Float64(f64::NAN), Value::Int32(5)],
        vec![Value::Null, Value::Null],
    ];
    let guarded_sqrt = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            binary(
                col(0, "x", DataType::Float64),
                BinaryOp::Ge,
                BoundExpr::Literal(Value::Float64(0.0)),
            ),
            function(ScalarFunc::Sqrt, vec![col(0, "x", DataType::Float64)]),
        )],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Null))),
    };
    let guarded_ln = BoundExpr::Case {
        operand: None,
        when_then: vec![(
            binary(
                col(0, "x", DataType::Float64),
                BinaryOp::Gt,
                BoundExpr::Literal(Value::Float64(0.0)),
            ),
            function(ScalarFunc::Ln, vec![col(0, "x", DataType::Float64)]),
        )],
        else_expr: Some(Box::new(BoundExpr::Literal(Value::Null))),
    };
    let mixed_greatest = function(
        ScalarFunc::Greatest,
        vec![
            col(0, "x", DataType::Float64),
            col(1, "n", DataType::Int32),
            BoundExpr::Literal(Value::Null),
        ],
    );
    let mixed_least = function(
        ScalarFunc::Least,
        vec![
            col(0, "x", DataType::Float64),
            col(1, "n", DataType::Int32),
            BoundExpr::Literal(Value::Null),
        ],
    );
    for expr in [guarded_sqrt, guarded_ln] {
        assert_scalar_vec_equiv(&expr, &guard_schema, &guard_rows, &[]);
    }
    // Mixed lossless-unifiable GREATEST / LEAST (`Float64` + `Int32` -> unified `Float64` at top-level
    // projection, exact row types inside nested expressions just like `CASE` / `COALESCE`).
    let guard_batch =
        rows_to_record_batch(&arrow_schema_from_types(&guard_schema), &guard_rows).unwrap();
    for expr in [mixed_greatest, mixed_least] {
        let vec_expr = VecExpr::from_bound(&expr);
        let projected = vec_expr.eval(&guard_batch, &[]).unwrap();
        let exact = vec_expr.eval_non_empty(&guard_batch, &[]).unwrap();
        for (i, row) in guard_rows.iter().enumerate() {
            let scalar = eval_expr(&expr, row, &[]).unwrap();
            assert_eq!(scalar.as_ord(), OrdValue(exact.value_at(i).unwrap()));
            let coerced = coerce_value(scalar, DataType::Float64).unwrap();
            assert_eq!(coerced.as_ord(), OrdValue(projected.value_at(i).unwrap()));
        }
    }
    // Non-lossless mixed numeric (`Int64` + `UInt64`) preserves exact row values in both paths.
    let i64_u64_schema = [("a", DataType::Int64, true), ("b", DataType::UInt64, true)];
    let i64_u64_rows = vec![
        vec![Value::Int64(-5), Value::UInt64(10)],
        vec![Value::Int64(i64::MAX), Value::UInt64(u64::MAX)],
        vec![Value::Int64(42), Value::Null],
        vec![Value::Null, Value::UInt64(0)],
        vec![Value::Null, Value::Null],
    ];
    for func in [ScalarFunc::Greatest, ScalarFunc::Least] {
        assert_scalar_vec_equiv(
            &function(
                func,
                vec![col(0, "a", DataType::Int64), col(1, "b", DataType::UInt64)],
            ),
            &i64_u64_schema,
            &i64_u64_rows,
            &[],
        );
    }
}

#[test]
fn array_operators_functions_casts_and_quantified_3vl_scalar_vector_parity() {
    use crate::types::ScalarType;
    use std::num::NonZeroU8;

    let list_i64 = DataType::list(ScalarType::Int64, 1).unwrap();
    let list_i32 = DataType::list(ScalarType::Int32, 1).unwrap();
    let list_f64 = DataType::list(ScalarType::Float64, 1).unwrap();
    let list_str = DataType::list(ScalarType::VarChar, 1).unwrap();
    let list_i64_2d = DataType::list(ScalarType::Int64, 2).unwrap();

    let mk_i64 = |vals: Vec<Option<i64>>| Value::List {
        elem: ScalarType::Int64,
        depth: NonZeroU8::new(1).unwrap(),
        values: vals
            .into_iter()
            .map(|o| o.map_or(Value::Null, Value::Int64))
            .collect(),
    };
    let mk_i32 = |vals: Vec<Option<i32>>| Value::List {
        elem: ScalarType::Int32,
        depth: NonZeroU8::new(1).unwrap(),
        values: vals
            .into_iter()
            .map(|o| o.map_or(Value::Null, Value::Int32))
            .collect(),
    };
    let mk_str = |vals: Vec<Option<&str>>| Value::List {
        elem: ScalarType::VarChar,
        depth: NonZeroU8::new(1).unwrap(),
        values: vals
            .into_iter()
            .map(|o| o.map_or(Value::Null, |s| Value::VarChar(s.to_string())))
            .collect(),
    };
    let mk_2d = |rows: Vec<Option<Vec<Option<i64>>>>| Value::List {
        elem: ScalarType::Int64,
        depth: NonZeroU8::new(2).unwrap(),
        values: rows
            .into_iter()
            .map(|r| r.map_or(Value::Null, &mk_i64))
            .collect(),
    };

    // 1. 1-D Int64 array comparisons, concat/append/prepend, index/slice, search, set ops, ANY/ALL.
    let schema = [
        ("a", list_i64, true),
        ("b", list_i64, true),
        ("x", DataType::Int64, true),
        ("i", DataType::Int64, true),
        ("j", DataType::Int64, true),
        ("c", list_i32, true),
    ];
    let rows = vec![
        vec![
            mk_i64(vec![Some(1), Some(2), Some(3)]),
            mk_i64(vec![Some(2), Some(3)]),
            Value::Int64(2),
            Value::Int64(1),
            Value::Int64(2),
            mk_i32(vec![Some(10), Some(20)]),
        ],
        vec![
            mk_i64(vec![Some(1), None, Some(3)]),
            mk_i64(vec![Some(1), None, Some(3)]),
            Value::Int64(2),
            Value::Int64(2),
            Value::Int64(5),
            mk_i32(vec![Some(1), None]),
        ],
        vec![
            mk_i64(vec![]),
            mk_i64(vec![Some(1)]),
            Value::Int64(1),
            Value::Int64(0),
            Value::Int64(1),
            mk_i32(vec![]),
        ],
        vec![
            mk_i64(vec![Some(1), None]),
            mk_i64(vec![None]),
            Value::Null,
            Value::Int64(-1),
            Value::Int64(2),
            Value::Null,
        ],
        vec![
            Value::Null,
            mk_i64(vec![Some(1), Some(2)]),
            Value::Int64(1),
            Value::Int64(2),
            Value::Null,
            mk_i32(vec![Some(5)]),
        ],
        vec![
            mk_i64(vec![Some(5), Some(5), Some(1)]),
            Value::Null,
            Value::Int64(5),
            Value::Null,
            Value::Int64(3),
            mk_i32(vec![Some(5)]),
        ],
    ];

    let ca = col(0, "a", list_i64);
    let cb = col(1, "b", list_i64);
    let cx = col(2, "x", DataType::Int64);
    let ci = col(3, "i", DataType::Int64);
    let cj = col(4, "j", DataType::Int64);
    let cc = col(5, "c", list_i32);

    // Comparisons across List<Int64> x List<Int64> and List<Int64> x List<Int32>
    for op in COMPARISONS {
        assert_scalar_vec_equiv(&binary(ca.clone(), op, cb.clone()), &schema, &rows, &[]);
        assert_scalar_vec_equiv(&binary(ca.clone(), op, cc.clone()), &schema, &rows, &[]);
    }

    // MakeArray, ArrayCat, ArrayAppend, ArrayPrepend, Index, Slice, Cardinality, Length, Position, Contains, Set ops
    let array_exprs = vec![
        function(
            ScalarFunc::MakeArray(list_i64),
            vec![cx.clone(), ci.clone(), cj.clone()],
        ),
        function(ScalarFunc::ArrayCat, vec![ca.clone(), cb.clone()]),
        function(ScalarFunc::ArrayCat, vec![ca.clone(), cc.clone()]),
        function(ScalarFunc::ArrayAppend, vec![ca.clone(), cx.clone()]),
        function(ScalarFunc::ArrayPrepend, vec![cx.clone(), ca.clone()]),
        function(ScalarFunc::ArrayIndex, vec![ca.clone(), ci.clone()]),
        function(
            ScalarFunc::ArraySlice,
            vec![ca.clone(), ci.clone(), cj.clone()],
        ),
        function(ScalarFunc::Cardinality, vec![ca.clone()]),
        function(ScalarFunc::ArrayLength, vec![ca.clone(), ci.clone()]),
        function(ScalarFunc::ArrayPosition, vec![ca.clone(), cx.clone()]),
        function(ScalarFunc::ArrayContains, vec![ca.clone(), cx.clone()]),
        function(ScalarFunc::ArrayContainsAll, vec![ca.clone(), cb.clone()]),
        function(ScalarFunc::ArrayContainedBy, vec![ca.clone(), cb.clone()]),
        function(ScalarFunc::ArrayOverlap, vec![ca.clone(), cb.clone()]),
        BoundExpr::Cast {
            expr: Box::new(ca.clone()),
            target: list_f64,
        },
        BoundExpr::Cast {
            expr: Box::new(cc.clone()),
            target: list_i64,
        },
    ];
    for expr in &array_exprs {
        assert_scalar_vec_equiv(expr, &schema, &rows, &[]);
    }

    // Quantified ANY / ALL across all 6 relational operators (both scalar & column LHS, plus empty & NULL elements).
    for op in [
        BinaryOp::Eq,
        BinaryOp::Ne,
        BinaryOp::Lt,
        BinaryOp::Le,
        BinaryOp::Gt,
        BinaryOp::Ge,
    ] {
        for q in [ScalarFunc::ArrayAny(op), ScalarFunc::ArrayAll(op)] {
            assert_scalar_vec_equiv(
                &function(q, vec![cx.clone(), ca.clone()]),
                &schema,
                &rows,
                &[],
            );
            assert_scalar_vec_equiv(
                &function(q, vec![BoundExpr::Literal(Value::Int64(2)), ca.clone()]),
                &schema,
                &rows,
                &[],
            );
            assert_scalar_vec_equiv(
                &function(q, vec![BoundExpr::Literal(Value::Null), ca.clone()]),
                &schema,
                &rows,
                &[],
            );
            assert_scalar_vec_equiv(
                &function(q, vec![cx.clone(), cc.clone()]),
                &schema,
                &rows,
                &[],
            );
        }
    }

    // 2. VarChar arrays & nested 2-D arrays (chained subscript, cardinality, array_length dim 1/2, append/prepend/cat).
    let nested_schema = [
        ("m", list_i64_2d, true),
        ("row_arr", list_i64, true),
        ("s", list_str, true),
        ("sv", DataType::VarChar, true),
        ("raw", DataType::VarChar, true),
    ];
    let nested_rows = vec![
        vec![
            mk_2d(vec![
                Some(vec![Some(1), Some(2)]),
                Some(vec![Some(3), None]),
            ]),
            mk_i64(vec![Some(9), Some(10)]),
            mk_str(vec![Some("alpha"), None, Some("gamma")]),
            Value::VarChar("alpha".into()),
            Value::VarChar("{{1,2},{3,NULL}}".into()),
        ],
        vec![
            mk_2d(vec![None, Some(vec![])]),
            Value::Null,
            mk_str(vec![]),
            Value::VarChar("zzz".into()),
            Value::VarChar("{}".into()),
        ],
        vec![
            Value::Null,
            mk_i64(vec![Some(42)]),
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    ];
    let cm = col(0, "m", list_i64_2d);
    let cr = col(1, "row_arr", list_i64);
    let cs = col(2, "s", list_str);
    let csv = col(3, "sv", DataType::VarChar);
    let craw = col(4, "raw", DataType::VarChar);

    let nested_exprs = vec![
        function(ScalarFunc::Cardinality, vec![cm.clone()]),
        function(
            ScalarFunc::ArrayLength,
            vec![cm.clone(), BoundExpr::Literal(Value::Int64(1))],
        ),
        function(
            ScalarFunc::ArrayLength,
            vec![cm.clone(), BoundExpr::Literal(Value::Int64(2))],
        ),
        function(
            ScalarFunc::ArrayIndex,
            vec![
                function(
                    ScalarFunc::ArrayIndex,
                    vec![cm.clone(), BoundExpr::Literal(Value::Int64(1))],
                ),
                BoundExpr::Literal(Value::Int64(2)),
            ],
        ),
        function(ScalarFunc::ArrayAppend, vec![cm.clone(), cr.clone()]),
        function(ScalarFunc::ArrayPrepend, vec![cr.clone(), cm.clone()]),
        function(ScalarFunc::ArrayCat, vec![cm.clone(), cm.clone()]),
        function(ScalarFunc::ArrayAppend, vec![cs.clone(), csv.clone()]),
        function(
            ScalarFunc::ArrayAny(BinaryOp::Eq),
            vec![csv.clone(), cs.clone()],
        ),
        function(
            ScalarFunc::ArrayAll(BinaryOp::Ne),
            vec![csv.clone(), cs.clone()],
        ),
        BoundExpr::Cast {
            expr: Box::new(craw),
            target: list_i64_2d,
        },
    ];
    for expr in &nested_exprs {
        assert_scalar_vec_equiv(expr, &nested_schema, &nested_rows, &[]);
    }
}

#[test]
fn hash64_scalar_vector_parity_across_numeric_string_list_and_null_types() {
    use crate::types::ScalarType;

    let list_i64 = DataType::list(ScalarType::Int64, 1).unwrap();
    let list_f64 = DataType::list(ScalarType::Float64, 1).unwrap();
    let mk_i64 = |xs: Vec<Option<i64>>| Value::List {
        elem: ScalarType::Int64,
        depth: std::num::NonZeroU8::new(1).unwrap(),
        values: xs
            .into_iter()
            .map(|x| x.map_or(Value::Null, Value::Int64))
            .collect(),
    };
    let mk_f64 = |xs: Vec<Option<f64>>| Value::List {
        elem: ScalarType::Float64,
        depth: std::num::NonZeroU8::new(1).unwrap(),
        values: xs
            .into_iter()
            .map(|x| x.map_or(Value::Null, Value::Float64))
            .collect(),
    };

    let schema = [
        ("i32", DataType::Int32, true),
        ("i64", DataType::Int64, true),
        ("u64", DataType::UInt64, true),
        ("f32", DataType::Float32, true),
        ("f64", DataType::Float64, true),
        ("s", DataType::VarChar, true),
        ("b", DataType::Bool, true),
        ("li", list_i64, true),
        ("lf", list_f64, true),
    ];
    let rows = vec![
        vec![
            Value::Int32(0),
            Value::Int64(0),
            Value::UInt64(0),
            Value::Float32(0.0),
            Value::Float64(-0.0),
            Value::VarChar("".into()),
            Value::Bool(false),
            mk_i64(vec![]),
            mk_f64(vec![]),
        ],
        vec![
            Value::Int32(3),
            Value::Int64(3),
            Value::UInt64(3),
            Value::Float32(3.0),
            Value::Float64(3.0),
            Value::VarChar("3".into()),
            Value::Bool(true),
            mk_i64(vec![Some(3), None]),
            mk_f64(vec![Some(3.0), None]),
        ],
        vec![
            Value::Int32(i32::MIN),
            Value::Int64(i64::MAX),
            Value::UInt64(u64::MAX),
            Value::Float32(f32::NAN),
            Value::Float64(f64::INFINITY),
            Value::VarChar("hello world! long string > 12 bytes".into()),
            Value::Null,
            mk_i64(vec![Some(-1), Some(42)]),
            mk_f64(vec![Some(-1.0), Some(f64::NAN)]),
        ],
        vec![
            Value::Null,
            Value::Null,
            Value::UInt64((i64::MAX as u64) + 1),
            Value::Float32(f32::NEG_INFINITY),
            Value::Float64(f64::NAN),
            Value::Null,
            Value::Bool(false),
            Value::Null,
            Value::Null,
        ],
    ];

    // Single-arg across every column type (including sliced batches)
    for (idx, (name, dt, _)) in schema.iter().enumerate() {
        let expr = function(ScalarFunc::Hash64, vec![col(idx, name, *dt)]);
        assert_scalar_vec_equiv(&expr, &schema, &rows, &[]);
        assert_sliced_scalar_vec_equiv(&expr, &schema, &rows);
    }

    // Multi-arg combinations mixing scalar literals, integer fast-lanes, floats, strings, lists, NULLs
    let multi_exprs = [
        function(
            ScalarFunc::Hash64,
            vec![
                BoundExpr::Literal(Value::Int64(12345)),
                col(1, "i64", DataType::Int64),
                col(2, "u64", DataType::UInt64),
                col(0, "i32", DataType::Int32),
            ],
        ),
        function(
            ScalarFunc::Hash64,
            vec![
                col(1, "i64", DataType::Int64),
                col(4, "f64", DataType::Float64),
                col(5, "s", DataType::VarChar),
                col(7, "li", list_i64),
            ],
        ),
        function(
            ScalarFunc::Hash64,
            vec![
                BoundExpr::Literal(Value::Null),
                col(3, "f32", DataType::Float32),
                col(6, "b", DataType::Bool),
                col(8, "lf", list_f64),
            ],
        ),
    ];
    for expr in &multi_exprs {
        assert_scalar_vec_equiv(expr, &schema, &rows, &[]);
        assert_sliced_scalar_vec_equiv(expr, &schema, &rows);
    }
}
