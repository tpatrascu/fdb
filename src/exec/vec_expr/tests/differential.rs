use super::*;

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

const OTHER_BINARY_OPS: [BinaryOp; 11] = [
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
        for op in [UnaryOp::Neg, UnaryOp::Pos, UnaryOp::Not] {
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
