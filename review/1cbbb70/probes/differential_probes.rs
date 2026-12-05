#[cfg(test)]
mod probe3 {
    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::sql::expr::eval_expr;

    const ALL: [DataType; 9] = [
        DataType::Bool, DataType::Int32, DataType::Int64, DataType::UInt64,
        DataType::Float32, DataType::Float64, DataType::Timestamp,
        DataType::VarChar, DataType::VarBytes,
    ];

    fn samples(dt: DataType) -> Vec<Value> {
        match dt {
            DataType::Bool => vec![Value::Bool(true), Value::Bool(false)],
            DataType::Int32 => vec![Value::Int32(0), Value::Int32(-7), Value::Int32(i32::MIN), Value::Int32(i32::MAX)],
            DataType::Int64 => vec![Value::Int64(0), Value::Int64(-7), Value::Int64(i64::MIN), Value::Int64(i64::MAX)],
            DataType::UInt64 => vec![Value::UInt64(0), Value::UInt64(7), Value::UInt64(u64::MAX), Value::UInt64(i64::MAX as u64 + 1)],
            DataType::Float32 => vec![Value::Float32(0.0), Value::Float32(-0.0), Value::Float32(1.5), Value::Float32(f32::NAN), Value::Float32(-f32::NAN), Value::Float32(f32::INFINITY)],
            DataType::Float64 => vec![Value::Float64(0.0), Value::Float64(-0.0), Value::Float64(1.5), Value::Float64(f64::NAN), Value::Float64(-f64::NAN), Value::Float64(9.3e18)],
            DataType::Timestamp => vec![Value::Timestamp(0), Value::Timestamp(-1), Value::Timestamp(1_700_000_000_000_000)],
            DataType::VarChar => vec![Value::VarChar("".into()), Value::VarChar(" 42 ".into()), Value::VarChar("abc".into()), Value::VarChar("1970-01-02 00:00:00".into()), Value::VarChar("a-very-long-string-beyond-twelve-bytes".into())],
            DataType::VarBytes => vec![Value::VarBytes(b"abc".to_vec()), Value::VarBytes(vec![0xff, 0xfe])],
        }
    }

    /// Batch-level semantics: Err if ANY row errors, else the row values.
    fn scalar_batch(e: &BoundExpr, rows: &[Vec<Value>], params: &[Value]) -> std::result::Result<Vec<String>, String> {
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            match eval_expr(e, r, params) {
                Ok(v) => out.push(format!("{v:?}")),
                Err(er) => return Err(er.to_string()),
            }
        }
        Ok(out)
    }

    fn vec_batch(e: &BoundExpr, rows: &[Vec<Value>], cols: &[(&str, DataType, bool)], params: &[Value]) -> std::result::Result<Vec<String>, String> {
        let schema = arrow_schema_from_types(cols);
        let batch = rows_to_record_batch(&schema, rows).unwrap();
        let ve = VecExpr::from_bound(e);
        match ve.eval(&batch, params) {
            Err(er) => Err(er.to_string()),
            Ok(cv) => {
                let mut out = Vec::with_capacity(rows.len());
                for i in 0..rows.len() {
                    match cv.value_at(i) {
                        Ok(v) => out.push(format!("{v:?}")),
                        Err(er) => return Err(er.to_string()),
                    }
                }
                Ok(out)
            }
        }
    }

    fn check(tag: &str, e: &BoundExpr, rows: &[Vec<Value>], cols: &[(&str, DataType, bool)], params: &[Value], diffs: &mut usize, msgdiffs: &mut usize) {
        let s = scalar_batch(e, rows, params);
        let v = vec_batch(e, rows, cols, params);
        match (&s, &v) {
            (Ok(a), Ok(b)) if a == b => {}
            (Err(a), Err(b)) if a == b => {}
            (Err(a), Err(b)) => {
                *msgdiffs += 1;
                if *msgdiffs < 25 {
                    println!("MSGDIFF[{tag}] `{e}`\n   scalar={a}\n   vec   ={b}");
                }
            }
            _ => {
                *diffs += 1;
                if *diffs < 40 {
                    println!("DIFF[{tag}] `{e}` rows={rows:?}\n   scalar={s:?}\n   vec   ={v:?}");
                }
            }
        }
    }

    /// Every row of the batch non-null-single-value, so batch-wide vs row-wise errors cannot alias.
    #[test]
    fn probe_binop_single_row_batches() {
        let ops = [BinaryOp::Eq, BinaryOp::Ne, BinaryOp::Lt, BinaryOp::Le, BinaryOp::Gt, BinaryOp::Ge,
                   BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom,
                   BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul, BinaryOp::Div, BinaryOp::Mod, BinaryOp::Concat];
        let (mut d, mut m) = (0usize, 0usize);
        for lt in ALL {
            for rt in ALL {
                let cols = [("l", lt, true), ("r", rt, true)];
                for a in samples(lt) {
                    for b in samples(rt) {
                        for v in [vec![vec![a.clone(), b.clone()]],
                                  vec![vec![Value::Null, b.clone()]],
                                  vec![vec![a.clone(), Value::Null]],
                                  vec![vec![Value::Null, Value::Null]]] {
                            for op in ops {
                                let e = BoundExpr::Binary {
                                    left: Box::new(BoundExpr::ColumnRef { index: 0, name: "l".into(), data_type: lt }),
                                    op,
                                    right: Box::new(BoundExpr::ColumnRef { index: 1, name: "r".into(), data_type: rt }),
                                };
                                check("bin1", &e, &v, &cols, &[], &mut d, &mut m);
                            }
                        }
                    }
                }
            }
        }
        println!("BIN SINGLE-ROW: value/outcome diffs={d} message-only diffs={m}");
    }

    /// All-NULL batches: scalar is lenient about types for NULL, is the evaluator?
    #[test]
    fn probe_all_null_batches() {
        let (mut d, mut m) = (0usize, 0usize);
        for dt in ALL {
            let cols = [("c", dt, true)];
            let rows = vec![vec![Value::Null], vec![Value::Null]];
            let c = BoundExpr::ColumnRef { index: 0, name: "c".into(), data_type: dt };
            let mut exprs: Vec<BoundExpr> = vec![
                BoundExpr::ScalarFunc { func: ScalarFunc::Lower, args: vec![c.clone()] },
                BoundExpr::ScalarFunc { func: ScalarFunc::Upper, args: vec![c.clone()] },
                BoundExpr::ScalarFunc { func: ScalarFunc::Trim, args: vec![c.clone()] },
                BoundExpr::ScalarFunc { func: ScalarFunc::Length, args: vec![c.clone()] },
                BoundExpr::ScalarFunc { func: ScalarFunc::Abs, args: vec![c.clone()] },
                BoundExpr::ScalarFunc { func: ScalarFunc::Substring, args: vec![c.clone(), BoundExpr::Literal(Value::Int64(1))] },
                BoundExpr::Unary { op: UnaryOp::Neg, expr: Box::new(c.clone()) },
                BoundExpr::Unary { op: UnaryOp::Pos, expr: Box::new(c.clone()) },
                BoundExpr::Unary { op: UnaryOp::Not, expr: Box::new(c.clone()) },
                BoundExpr::Like { expr: Box::new(c.clone()), pattern: Box::new(BoundExpr::Literal(Value::VarChar("a%".into()))), negated: false, case_insensitive: false },
            ];
            for other in ALL {
                exprs.push(BoundExpr::Binary {
                    left: Box::new(c.clone()),
                    op: BinaryOp::Lt,
                    right: Box::new(BoundExpr::Literal(match other {
                        DataType::Bool => Value::Bool(true),
                        DataType::Int32 => Value::Int32(1),
                        DataType::Int64 => Value::Int64(1),
                        DataType::UInt64 => Value::UInt64(1),
                        DataType::Float32 => Value::Float32(1.0),
                        DataType::Float64 => Value::Float64(1.0),
                        DataType::Timestamp => Value::Timestamp(1),
                        DataType::VarChar => Value::VarChar("x".into()),
                        DataType::VarBytes => Value::VarBytes(vec![1]),
                    })),
                });
                exprs.push(BoundExpr::Binary {
                    left: Box::new(c.clone()),
                    op: BinaryOp::Add,
                    right: Box::new(BoundExpr::Literal(match other {
                        DataType::Int64 => Value::Int64(1),
                        _ => Value::Int32(1),
                    })),
                });
            }
            for e in exprs {
                check(&format!("allnull/{dt:?}"), &e, &rows, &cols, &[], &mut d, &mut m);
            }
        }
        println!("ALL-NULL: value/outcome diffs={d} message-only diffs={m}");
    }

    /// Mixed-type IN lists and comparability-dependent short-circuiting.
    #[test]
    fn probe_inlist_and_shortcircuit() {
        let (mut d, mut m) = (0usize, 0usize);
        let cols = [("n", DataType::Int64, true), ("s", DataType::VarChar, true)];
        let n = BoundExpr::ColumnRef { index: 0, name: "n".into(), data_type: DataType::Int64 };
        let rows = vec![
            vec![Value::Int64(10), Value::VarChar("a".into())],
            vec![Value::Int64(99), Value::VarChar("b".into())],
        ];
        let rows_all_match = vec![
            vec![Value::Int64(10), Value::VarChar("a".into())],
            vec![Value::Int64(10), Value::VarChar("b".into())],
        ];
        for (tag, r) in [("mixed/partial", &rows), ("mixed/all-match", &rows_all_match)] {
            let e = BoundExpr::InList {
                expr: Box::new(n.clone()),
                list: vec![BoundExpr::Literal(Value::Int64(10)), BoundExpr::Literal(Value::VarChar("abc".into()))],
                negated: false,
            };
            check(tag, &e, r, &cols, &[], &mut d, &mut m);
        }
        // BETWEEN with an incomparable bound, guarded by a preceding AND term
        let e2 = BoundExpr::Binary {
            left: Box::new(BoundExpr::Literal(Value::Bool(false))),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Between {
                expr: Box::new(n.clone()),
                low: Box::new(BoundExpr::Literal(Value::VarChar("a".into()))),
                high: Box::new(BoundExpr::Literal(Value::Int64(100))),
                negated: false,
            }),
        };
        check("false-and-bad-between", &e2, &rows, &cols, &[], &mut d, &mut m);
        // Partially-false AND guard
        let e3 = BoundExpr::Binary {
            left: Box::new(BoundExpr::Binary {
                left: Box::new(n.clone()), op: BinaryOp::Lt, right: Box::new(BoundExpr::Literal(Value::Int64(50))),
            }),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::InList {
                expr: Box::new(n.clone()),
                list: vec![BoundExpr::Literal(Value::Int64(10)), BoundExpr::Literal(Value::VarChar("abc".into()))],
                negated: false,
            }),
        };
        check("and-guard-mixed-in", &e3, &rows, &cols, &[], &mut d, &mut m);
        println!("INLIST/SHORTCIRCUIT: diffs={d} msgdiffs={m}");
    }

    #[test]
    fn probe_ilike_unicode() {
        let (mut d, mut m) = (0usize, 0usize);
        let cols = [("s", DataType::VarChar, true)];
        let texts = ["\u{212A}", "\u{212A}elvin", "K", "k", "\u{130}x", "stra\u{df}e", "I\u{307}x"];
        let pats = ["k", "k%", "%k", "%k%", "i%", "%x", "_elvin", "\u{212A}"];
        for t in texts {
            for p in pats {
                for ci in [false, true] {
                    let rows = vec![vec![Value::VarChar(t.into())]];
                    let e = BoundExpr::Like {
                        expr: Box::new(BoundExpr::ColumnRef { index: 0, name: "s".into(), data_type: DataType::VarChar }),
                        pattern: Box::new(BoundExpr::Literal(Value::VarChar(p.into()))),
                        negated: false,
                        case_insensitive: ci,
                    };
                    check(&format!("ilike t={t:?} p={p:?} ci={ci}"), &e, &rows, &cols, &[], &mut d, &mut m);
                }
            }
        }
        println!("ILIKE: diffs={d} msgdiffs={m}");
    }

    #[test]
    fn probe_u64_arith_null_other_side() {
        let (mut d, mut m) = (0usize, 0usize);
        let cols = [("u", DataType::UInt64, true), ("i", DataType::Int64, true), ("j", DataType::Int32, true)];
        for (ri, rdt) in [(1usize, DataType::Int64), (2usize, DataType::Int32)] {
            for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul, BinaryOp::Div, BinaryOp::Mod] {
                let e = BoundExpr::Binary {
                    left: Box::new(BoundExpr::ColumnRef { index: 0, name: "u".into(), data_type: DataType::UInt64 }),
                    op,
                    right: Box::new(BoundExpr::ColumnRef { index: ri, name: "x".into(), data_type: rdt }),
                };
                let rows = vec![vec![Value::UInt64(u64::MAX), Value::Null, Value::Null]];
                check("u64+null", &e, &rows, &cols, &[], &mut d, &mut m);
            }
        }
        println!("U64-NULL-ARITH: diffs={d} msgdiffs={m}");
    }

    #[test]
    fn probe_case_coalesce_matrix() {
        let (mut d, mut m) = (0usize, 0usize);
        let cols = [("b", DataType::Bool, true), ("i", DataType::Int64, true),
                    ("f", DataType::Float64, true), ("s", DataType::VarChar, true),
                    ("u", DataType::UInt64, true)];
        let rows = vec![
            vec![Value::Bool(true), Value::Int64(1), Value::Float64(1.5), Value::VarChar("a".into()), Value::UInt64(u64::MAX)],
            vec![Value::Bool(false), Value::Int64(-2), Value::Float64(-0.0), Value::VarChar("bb".into()), Value::UInt64(0)],
            vec![Value::Null, Value::Null, Value::Null, Value::Null, Value::Null],
            vec![Value::Bool(true), Value::Int64(i64::MAX), Value::Float64(f64::NAN), Value::VarChar("".into()), Value::UInt64(7)],
        ];
        let b = BoundExpr::ColumnRef { index: 0, name: "b".into(), data_type: DataType::Bool };
        let i = BoundExpr::ColumnRef { index: 1, name: "i".into(), data_type: DataType::Int64 };
        let f = BoundExpr::ColumnRef { index: 2, name: "f".into(), data_type: DataType::Float64 };
        let s = BoundExpr::ColumnRef { index: 3, name: "s".into(), data_type: DataType::VarChar };
        let u = BoundExpr::ColumnRef { index: 4, name: "u".into(), data_type: DataType::UInt64 };
        let branches = [i.clone(), f.clone(), s.clone(), u.clone(),
                        BoundExpr::Literal(Value::Null), BoundExpr::Literal(Value::Int32(3))];
        for t in &branches {
            for el in &branches {
                let e = BoundExpr::Case {
                    operand: None,
                    when_then: vec![(b.clone(), t.clone())],
                    else_expr: Some(Box::new(el.clone())),
                };
                check("case", &e, &rows, &cols, &[], &mut d, &mut m);
                let e2 = BoundExpr::ScalarFunc { func: ScalarFunc::Coalesce, args: vec![t.clone(), el.clone()] };
                check("coalesce", &e2, &rows, &cols, &[], &mut d, &mut m);
                let e3 = BoundExpr::ScalarFunc { func: ScalarFunc::NullIf, args: vec![t.clone(), el.clone()] };
                check("nullif", &e3, &rows, &cols, &[], &mut d, &mut m);
            }
        }
        // operand form
        for t in &branches {
            let e = BoundExpr::Case {
                operand: Some(Box::new(i.clone())),
                when_then: vec![
                    (BoundExpr::Literal(Value::Null), BoundExpr::Literal(Value::VarChar("nope".into()))),
                    (BoundExpr::Literal(Value::Int64(1)), t.clone()),
                ],
                else_expr: None,
            };
            check("case-operand", &e, &rows, &cols, &[], &mut d, &mut m);
        }
        println!("CASE/COALESCE/NULLIF: diffs={d} msgdiffs={m}");
    }
}

#[cfg(test)]
mod probe4 {
    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::sql::expr::eval_expr;
    use std::collections::BTreeMap;

    const ALL: [DataType; 9] = [
        DataType::Bool, DataType::Int32, DataType::Int64, DataType::UInt64,
        DataType::Float32, DataType::Float64, DataType::Timestamp,
        DataType::VarChar, DataType::VarBytes,
    ];

    fn samples(dt: DataType) -> Vec<Value> {
        match dt {
            DataType::Bool => vec![Value::Bool(true), Value::Bool(false)],
            DataType::Int32 => vec![Value::Int32(0), Value::Int32(-7), Value::Int32(i32::MIN), Value::Int32(i32::MAX)],
            DataType::Int64 => vec![Value::Int64(0), Value::Int64(-7), Value::Int64(i64::MIN), Value::Int64(i64::MAX)],
            DataType::UInt64 => vec![Value::UInt64(0), Value::UInt64(7), Value::UInt64(u64::MAX), Value::UInt64(i64::MAX as u64 + 1)],
            DataType::Float32 => vec![Value::Float32(0.0), Value::Float32(-0.0), Value::Float32(1.5), Value::Float32(f32::NAN), Value::Float32(-f32::NAN), Value::Float32(f32::INFINITY)],
            DataType::Float64 => vec![Value::Float64(0.0), Value::Float64(-0.0), Value::Float64(1.5), Value::Float64(f64::NAN), Value::Float64(-f64::NAN), Value::Float64(9.3e18)],
            DataType::Timestamp => vec![Value::Timestamp(0), Value::Timestamp(-1), Value::Timestamp(1_700_000_000_000_000)],
            DataType::VarChar => vec![Value::VarChar("".into()), Value::VarChar(" 42 ".into()), Value::VarChar("abc".into()), Value::VarChar("1970-01-02 00:00:00".into()), Value::VarChar("a-very-long-string-beyond-twelve-bytes".into())],
            DataType::VarBytes => vec![Value::VarBytes(b"abc".to_vec()), Value::VarBytes(vec![0xff, 0xfe])],
        }
    }

    fn scalar_batch(e: &BoundExpr, rows: &[Vec<Value>], params: &[Value]) -> std::result::Result<Vec<String>, String> {
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            match eval_expr(e, r, params) {
                Ok(v) => out.push(format!("{v:?}")),
                Err(er) => return Err(er.to_string()),
            }
        }
        Ok(out)
    }

    fn vec_batch(e: &BoundExpr, rows: &[Vec<Value>], cols: &[(&str, DataType, bool)], params: &[Value]) -> std::result::Result<Vec<String>, String> {
        let schema = arrow_schema_from_types(cols);
        let batch = rows_to_record_batch(&schema, rows).unwrap();
        let ve = VecExpr::from_bound(e);
        match ve.eval(&batch, params) {
            Err(er) => Err(er.to_string()),
            Ok(cv) => {
                let mut out = Vec::with_capacity(rows.len());
                for i in 0..rows.len() {
                    match cv.value_at(i) {
                        Ok(v) => out.push(format!("{v:?}")),
                        Err(er) => return Err(er.to_string()),
                    }
                }
                Ok(out)
            }
        }
    }

    /// Categorise every batch-level divergence across the whole binary-op matrix.
    #[test]
    fn probe_categorise_binop_diffs() {
        let ops = [BinaryOp::Eq, BinaryOp::Ne, BinaryOp::Lt, BinaryOp::Le, BinaryOp::Gt, BinaryOp::Ge,
                   BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom,
                   BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul, BinaryOp::Div, BinaryOp::Mod, BinaryOp::Concat];
        let mut cats: BTreeMap<String, usize> = BTreeMap::new();
        let mut examples: BTreeMap<String, String> = BTreeMap::new();
        for lt in ALL {
            for rt in ALL {
                let cols = [("l", lt, true), ("r", rt, true)];
                for a in samples(lt) {
                    for b in samples(rt) {
                        for rows in [vec![vec![a.clone(), b.clone()]],
                                     vec![vec![Value::Null, b.clone()]],
                                     vec![vec![a.clone(), Value::Null]],
                                     vec![vec![Value::Null, Value::Null]]] {
                            for op in ops {
                                let e = BoundExpr::Binary {
                                    left: Box::new(BoundExpr::ColumnRef { index: 0, name: "l".into(), data_type: lt }),
                                    op,
                                    right: Box::new(BoundExpr::ColumnRef { index: 1, name: "r".into(), data_type: rt }),
                                };
                                let s = scalar_batch(&e, &rows, &[]);
                                let v = vec_batch(&e, &rows, &cols, &[]);
                                let cat = match (&s, &v) {
                                    (Ok(x), Ok(y)) if x == y => continue,
                                    (Err(x), Err(y)) if x == y => continue,
                                    (Ok(_), Err(y)) => format!("SCALAR-OK/VEC-ERR :: {op:?} :: {y}"),
                                    (Err(x), Ok(_)) => format!("SCALAR-ERR/VEC-OK :: {op:?} :: {x}"),
                                    (Err(x), Err(y)) => format!("MSG :: {op:?} :: {x} ||| {y}"),
                                    (Ok(_), Ok(_)) => format!("VALUE :: {lt:?} {op:?} {rt:?}"),
                                };
                                *cats.entry(cat.clone()).or_default() += 1;
                                examples.entry(cat).or_insert_with(|| format!("{lt:?} {op:?} {rt:?} rows={rows:?} scalar={s:?} vec={v:?}"));
                            }
                        }
                    }
                }
            }
        }
        println!("=== {} divergence categories ===", cats.len());
        for (k, n) in &cats {
            println!("[{n:5}] {k}\n        e.g. {}", examples[k]);
        }
    }

    /// `IN` list leak: an item that `is_fallible()` calls infallible but whose comparison
    /// with the LHS is row-dependent fallible (Timestamp vs VarChar parsing).
    #[test]
    fn probe_in_list_timestamp_varchar_leak() {
        let cols = [("ts", DataType::Timestamp, true), ("s", DataType::VarChar, true)];
        let rows = vec![
            // row 0 matches the first (literal) item, so the scalar engine never parses "garbage"
            vec![Value::Timestamp(1_000_000), Value::VarChar("garbage".into())],
            // row 1 does not match, and its own string parses fine
            vec![Value::Timestamp(0), Value::VarChar("1970-01-01 00:00:00".into())],
        ];
        let e = BoundExpr::InList {
            expr: Box::new(BoundExpr::ColumnRef { index: 0, name: "ts".into(), data_type: DataType::Timestamp }),
            list: vec![
                BoundExpr::Literal(Value::Timestamp(1_000_000)),
                BoundExpr::ColumnRef { index: 1, name: "s".into(), data_type: DataType::VarChar },
            ],
            negated: false,
        };
        println!("IN-LEAK scalar={:?}", scalar_batch(&e, &rows, &[]));
        println!("IN-LEAK vec   ={:?}", vec_batch(&e, &rows, &cols, &[]));
        let item = VecExpr::from_bound(&BoundExpr::ColumnRef { index: 1, name: "s".into(), data_type: DataType::VarChar });
        println!("IN-LEAK item.is_fallible() = {}", item.is_fallible());
    }

    /// Same leak shape for CASE operand form (control: should be restricted).
    #[test]
    fn probe_case_operand_timestamp_leak() {
        let cols = [("ts", DataType::Timestamp, true), ("s", DataType::VarChar, true)];
        let rows = vec![
            vec![Value::Timestamp(1_000_000), Value::VarChar("garbage".into())],
            vec![Value::Timestamp(0), Value::VarChar("1970-01-01 00:00:00".into())],
        ];
        let e = BoundExpr::Case {
            operand: Some(Box::new(BoundExpr::ColumnRef { index: 0, name: "ts".into(), data_type: DataType::Timestamp })),
            when_then: vec![
                (BoundExpr::Literal(Value::Timestamp(1_000_000)), BoundExpr::Literal(Value::Int32(1))),
                (BoundExpr::ColumnRef { index: 1, name: "s".into(), data_type: DataType::VarChar }, BoundExpr::Literal(Value::Int32(2))),
            ],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int32(3)))),
        };
        println!("CASE-LEAK scalar={:?}", scalar_batch(&e, &rows, &[]));
        println!("CASE-LEAK vec   ={:?}", vec_batch(&e, &rows, &cols, &[]));
    }

    /// AND-chain leak probe with the same shape.
    #[test]
    fn probe_and_chain_leak() {
        let cols = [("ts", DataType::Timestamp, true), ("s", DataType::VarChar, true), ("b", DataType::Bool, true)];
        let rows = vec![
            vec![Value::Timestamp(1_000_000), Value::VarChar("garbage".into()), Value::Bool(false)],
            vec![Value::Timestamp(0), Value::VarChar("1970-01-01 00:00:00".into()), Value::Bool(true)],
        ];
        let e = BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef { index: 2, name: "b".into(), data_type: DataType::Bool }),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef { index: 0, name: "ts".into(), data_type: DataType::Timestamp }),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::ColumnRef { index: 1, name: "s".into(), data_type: DataType::VarChar }),
            }),
        };
        println!("AND-LEAK scalar={:?}", scalar_batch(&e, &rows, &[]));
        println!("AND-LEAK vec   ={:?}", vec_batch(&e, &rows, &cols, &[]));
    }

    /// `eval_bool_3vl` surface (plan: used for `Mark { is_in: true }`).
    #[test]
    fn probe_bool_3vl_surface() {
        let cols = [("b", DataType::Bool, true), ("i", DataType::Int64, true)];
        let rows = vec![
            vec![Value::Bool(true), Value::Int64(1)],
            vec![Value::Bool(false), Value::Int64(2)],
            vec![Value::Null, Value::Null],
        ];
        let schema = arrow_schema_from_types(&cols);
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        for e in [
            BoundExpr::ColumnRef { index: 0, name: "b".into(), data_type: DataType::Bool },
            BoundExpr::InList {
                expr: Box::new(BoundExpr::ColumnRef { index: 1, name: "i".into(), data_type: DataType::Int64 }),
                list: vec![BoundExpr::Literal(Value::Int64(1)), BoundExpr::Literal(Value::Null)],
                negated: false,
            },
            BoundExpr::Literal(Value::Null),
            BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef { index: 1, name: "i".into(), data_type: DataType::Int64 }),
                op: BinaryOp::Gt,
                right: Box::new(BoundExpr::Literal(Value::Int64(1))),
            },
        ] {
            let ve = VecExpr::from_bound(&e);
            let b3 = ve.eval_bool_3vl(&batch, &[]);
            let bm = ve.eval_bool_mask(&batch, &[]);
            println!("3VL `{e}` 3vl={:?} mask={:?}", b3.map(|a| (0..3).map(|i| if a.is_null(i) { None } else { Some(a.value(i)) }).collect::<Vec<_>>()),
                     bm.map(|a| (0..3).map(|i| a.value(i)).collect::<Vec<_>>()));
        }
        // empty batch
        let empty = rows_to_record_batch(&arrow_schema_from_types(&cols), &[]).unwrap();
        let ve = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef { index: 1, name: "i".into(), data_type: DataType::Int64 }),
            op: BinaryOp::Div,
            right: Box::new(BoundExpr::Literal(Value::Int64(0))),
        });
        println!("EMPTY eval={:?}", ve.eval(&empty, &[]).map(|cv| match cv {
            ColumnarValue::Array(a) => format!("Array({:?}, len={})", a.data_type(), a.len()),
            ColumnarValue::Scalar(v) => format!("Scalar({v:?})"),
            ColumnarValue::Dynamic(v) => format!("Dynamic(len={})", v.len()),
        }));
        println!("EMPTY eval_array={:?}", ve.eval_array(&empty, &[], DataType::Int64).map(|a| a.len()));
        println!("EMPTY bool_mask={:?}", ve.eval_bool_mask(&empty, &[]).map(|a| a.len()));
    }

    /// Missing / extra parameters.
    #[test]
    fn probe_param_errors() {
        let cols = [("i", DataType::Int64, true)];
        let rows = vec![vec![Value::Int64(1)]];
        let e = BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef { index: 0, name: "i".into(), data_type: DataType::Int64 }),
            op: BinaryOp::Gt,
            right: Box::new(BoundExpr::Param { index: 3 }),
        };
        println!("PARAM-OOB scalar={:?}", scalar_batch(&e, &rows, &[]));
        println!("PARAM-OOB vec   ={:?}", vec_batch(&e, &rows, &cols, &[]));
        // out-of-range column index
        let e2 = BoundExpr::ColumnRef { index: 9, name: "zz".into(), data_type: DataType::Int64 };
        println!("COL-OOB scalar={:?}", scalar_batch(&e2, &rows, &[]));
        println!("COL-OOB vec   ={:?}", vec_batch(&e2, &rows, &cols, &[]));
        // empty batch + missing param (early-return path skips the error)
        let empty = rows_to_record_batch(&arrow_schema_from_types(&cols), &[]).unwrap();
        let ve = VecExpr::from_bound(&e);
        println!("EMPTY+PARAM-OOB vec={:?}", ve.eval(&empty, &[]).map(|_| "Ok"));
    }
}
