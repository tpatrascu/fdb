#[cfg(test)]
mod probe {
    use super::*;
    use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
    use crate::sql::expr::eval_expr;

    fn col(index: usize, name: &str, data_type: DataType) -> BoundExpr {
        BoundExpr::ColumnRef {
            index,
            name: name.into(),
            data_type,
        }
    }

    fn run(
        expr: &BoundExpr,
        schema_cols: &[(&str, DataType, bool)],
        rows: &[Vec<Value>],
        params: &[Value],
    ) -> (Vec<String>, Vec<String>) {
        let schema = arrow_schema_from_types(schema_cols);
        let batch = rows_to_record_batch(&schema, rows).unwrap();
        let ve = VecExpr::from_bound(expr);
        let scalar: Vec<String> = rows
            .iter()
            .map(|r| match eval_expr(expr, r, params) {
                Ok(v) => format!("{v:?}"),
                Err(e) => format!("ERR[{e:?}]: {e}"),
            })
            .collect();
        let vec_out: Vec<String> = match ve.eval(&batch, params) {
            Ok(cv) => (0..rows.len())
                .map(|i| match cv.value_at(i) {
                    Ok(v) => format!("{v:?}"),
                    Err(e) => format!("ERR[{e:?}]: {e}"),
                })
                .collect(),
            Err(e) => vec![format!("ERR[{e:?}]: {e}"); rows.len()],
        };
        (scalar, vec_out)
    }

    #[test]
    fn probe_p1_overflow_error_kind() {
        let schema = [("a", DataType::Int64, true), ("b", DataType::Int64, true)];
        let e = BoundExpr::Binary {
            left: Box::new(col(0, "a", DataType::Int64)),
            op: BinaryOp::Add,
            right: Box::new(col(1, "b", DataType::Int64)),
        };
        let rows = vec![vec![Value::Int64(i64::MAX), Value::Int64(1)]];
        let (s, v) = run(&e, &schema, &rows, &[]);
        println!("P1 add-overflow scalar={s:?}");
        println!("P1 add-overflow vec   ={v:?}");

        // mul / sub too
        for op in [BinaryOp::Sub, BinaryOp::Mul] {
            let e = BoundExpr::Binary {
                left: Box::new(col(0, "a", DataType::Int64)),
                op,
                right: Box::new(col(1, "b", DataType::Int64)),
            };
            let rows = vec![vec![Value::Int64(i64::MIN), Value::Int64(3)]];
            let (s, v) = run(&e, &schema, &rows, &[]);
            println!("P1 {op:?} scalar={s:?}");
            println!("P1 {op:?} vec   ={v:?}");
        }
    }

    #[test]
    fn probe_p2_u64_with_null_other_side() {
        let schema = [("u", DataType::UInt64, true), ("i", DataType::Int64, true)];
        let e = BoundExpr::Binary {
            left: Box::new(col(0, "u", DataType::UInt64)),
            op: BinaryOp::Add,
            right: Box::new(col(1, "i", DataType::Int64)),
        };
        let rows = vec![
            vec![Value::UInt64(u64::MAX), Value::Null],
            vec![Value::UInt64(1), Value::Int64(2)],
        ];
        let (s, v) = run(&e, &schema, &rows, &[]);
        println!("P2 scalar={s:?}");
        println!("P2 vec   ={v:?}");
    }

    #[test]
    fn probe_p3_ilike_unicode_ascii_ci() {
        let schema = [("s", DataType::VarChar, true)];
        // U+212A KELVIN SIGN lowercases (Unicode) to ASCII 'k'
        let rows = vec![
            vec![Value::VarChar("\u{212A}".into())],
            vec![Value::VarChar("\u{212A}elvin".into())],
            vec![Value::VarChar("stra\u{1E9E}e".into())],
        ];
        for pat in ["k", "k%", "%k", "%k%", "stra%"] {
            let e = BoundExpr::Like {
                expr: Box::new(col(0, "s", DataType::VarChar)),
                pattern: Box::new(BoundExpr::Literal(Value::VarChar(pat.into()))),
                negated: false,
                case_insensitive: true,
            };
            let (s, v) = run(&e, &schema, &rows, &[]);
            println!("P3 pat={pat:?} scalar={s:?}");
            println!("P3 pat={pat:?} vec   ={v:?}");
        }
    }

    #[test]
    fn probe_p4_in_list_mixed_types() {
        let schema = [("n", DataType::Int64, true)];
        let e = BoundExpr::InList {
            expr: Box::new(col(0, "n", DataType::Int64)),
            list: vec![
                BoundExpr::Literal(Value::Int64(10)),
                BoundExpr::Literal(Value::VarChar("abc".into())),
            ],
            negated: false,
        };
        let rows = vec![vec![Value::Int64(10)], vec![Value::Int64(99)]];
        let (s, v) = run(&e, &schema, &rows, &[]);
        println!("P4 scalar={s:?}");
        println!("P4 vec   ={v:?}");

        // only matching rows -> scalar never reaches 'abc'
        let rows2 = vec![vec![Value::Int64(10)], vec![Value::Int64(10)]];
        let (s2, v2) = run(&e, &schema, &rows2, &[]);
        println!("P4b scalar={s2:?}");
        println!("P4b vec   ={v2:?}");
    }

    #[test]
    fn probe_p5_case_when_non_bool_under_false_and() {
        let schema = [("x", DataType::Int64, true)];
        let case = BoundExpr::Case {
            operand: None,
            when_then: vec![(
                BoundExpr::Literal(Value::Int64(1)),
                BoundExpr::Literal(Value::Int64(7)),
            )],
            else_expr: Some(Box::new(BoundExpr::Literal(Value::Int64(8)))),
        };
        let e = BoundExpr::Binary {
            left: Box::new(BoundExpr::Literal(Value::Bool(false))),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Binary {
                left: Box::new(case),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::Literal(Value::Int64(7))),
            }),
        };
        let rows = vec![vec![Value::Int64(1)]];
        let (s, v) = run(&e, &schema, &rows, &[]);
        println!("P5 scalar={s:?}");
        println!("P5 vec   ={v:?}");
    }

    #[test]
    fn probe_p6_misc_divergences() {
        // (a) LIKE with non-varchar text under FALSE AND
        let schema = [("n", DataType::Int64, true), ("s", DataType::VarChar, true)];
        // (b) Concat scalar-scalar vs array
        let e = BoundExpr::Binary {
            left: Box::new(BoundExpr::Literal(Value::Bool(false))),
            op: BinaryOp::And,
            right: Box::new(BoundExpr::Like {
                expr: Box::new(BoundExpr::Cast {
                    expr: Box::new(col(0, "n", DataType::Int64)),
                    target: DataType::VarChar,
                }),
                pattern: Box::new(BoundExpr::Literal(Value::VarChar("1%".into()))),
                negated: false,
                case_insensitive: false,
            }),
        };
        let rows = vec![vec![Value::Int64(10), Value::VarChar("x".into())]];
        let (s, v) = run(&e, &schema, &rows, &[]);
        println!("P6a scalar={s:?}");
        println!("P6a vec   ={v:?}");

        // (c) NOT on non-boolean under OR TRUE
        let e2 = BoundExpr::Binary {
            left: Box::new(BoundExpr::Literal(Value::Bool(true))),
            op: BinaryOp::Or,
            right: Box::new(BoundExpr::Binary {
                left: Box::new(col(1, "s", DataType::VarChar)),
                op: BinaryOp::Lt,
                right: Box::new(col(0, "n", DataType::Int64)),
            }),
        };
        let (s2, v2) = run(&e2, &schema, &rows, &[]);
        println!("P6c scalar={s2:?}");
        println!("P6c vec   ={v2:?}");
    }

    #[test]
    fn probe_p7_between_substring_coalesce_edge() {
        let schema = [("s", DataType::VarChar, true), ("n", DataType::Int64, true)];
        // SUBSTRING with huge start to probe overflow handling
        for (start, l) in [(i64::MIN, 5i64), (1, i64::MAX), (i64::MAX, 1)] {
            let e = BoundExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args: vec![
                    col(0, "s", DataType::VarChar),
                    BoundExpr::Literal(Value::Int64(start)),
                    BoundExpr::Literal(Value::Int64(l)),
                ],
            };
            let rows = vec![vec![Value::VarChar("hello".into()), Value::Int64(1)]];
            let (s, v) = run(&e, &schema, &rows, &[]);
            println!("P7 start={start} len={l} scalar={s:?}");
            println!("P7 start={start} len={l} vec   ={v:?}");
        }
        // COALESCE with mixed types
        let e = BoundExpr::ScalarFunc {
            func: ScalarFunc::Coalesce,
            args: vec![
                col(1, "n", DataType::Int64),
                BoundExpr::Literal(Value::VarChar("fallback".into())),
            ],
        };
        let rows = vec![
            vec![Value::VarChar("a".into()), Value::Int64(5)],
            vec![Value::VarChar("b".into()), Value::Null],
        ];
        let (s, v) = run(&e, &schema, &rows, &[]);
        println!("P7-coalesce scalar={s:?}");
        println!("P7-coalesce vec   ={v:?}");
    }
}
