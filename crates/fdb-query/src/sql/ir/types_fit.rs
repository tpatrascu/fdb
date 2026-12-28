//! Whether the types of an expression can fit, before there are any rows.
//!
//! Most operators look at the types of their operands when they run, so `id = 'a'` is an error of the
//! first row. An app has no rows yet while it is compiled. So each operator runs here on values that
//! stand for all others of their types. If it fails on all of them, it is the types that do not fit.

use super::{ColInfo, MirAggExpr, MirExpr, MirWindowExpr, collect_mir_chain};
use crate::error::{Error, Result};
use crate::sql::binder::{AggKind, WindowFuncKind};
use crate::sql::expr::{BinaryOp, BoundExpr, eval_expr};
use crate::sql::types::coerce_value;
use crate::types::{DataType, Value};

/// Texts that can be read as a number, a condition, a time and an array.
const TEXTS: [&str; 4] = ["1", "true", "2000-01-02 03:04:05", "{}"];

/// Fails if an operator in `expr` fails for all values that are not NULL.
pub(crate) fn check_types(expr: &MirExpr, cols: &[ColInfo]) -> Result<()> {
    let mut result = Ok(());
    expr.any(|e| {
        result = check_operator(e, cols);
        result.is_err()
    });
    result
}

/// [`check_types`] for an expression that must be a condition.
pub(crate) fn check_condition(expr: &MirExpr, cols: &[ColInfo]) -> Result<()> {
    check_types(expr, cols)?;
    is_condition(expr, cols)
}

pub(crate) fn check_comparison(left: &MirExpr, right: &MirExpr, cols: &[ColInfo]) -> Result<()> {
    try_values([left, right], cols, |[left, right]| BoundExpr::Binary {
        left,
        op: BinaryOp::Eq,
        right,
    })
}

/// Whether an aggregate can read its arguments. The binder has checked those that are not here.
pub(crate) fn check_aggregate(aggregate: &MirAggExpr, cols: &[ColInfo]) -> Result<()> {
    let target = match aggregate.kind {
        AggKind::Sum => aggregate.output_type,
        AggKind::Avg | AggKind::Variance { .. } => DataType::Float64,
        _ => return Ok(()),
    };
    check_conversion(aggregate.args.first(), target, cols)
}

/// [`check_aggregate`] for a window function.
pub(crate) fn check_window_func(func: &MirWindowExpr, cols: &[ColInfo]) -> Result<()> {
    let argument = |index: usize, target| check_conversion(func.args.get(index), target, cols);
    match func.func {
        WindowFuncKind::Sum => argument(0, func.output_type),
        WindowFuncKind::Avg => argument(0, DataType::Float64),
        WindowFuncKind::Lag | WindowFuncKind::Lead => {
            argument(1, DataType::Int64)?;
            argument(2, func.output_type)
        }
        WindowFuncKind::NthValue => argument(1, DataType::Int64),
        _ => Ok(()),
    }
}

fn check_conversion(expr: Option<&MirExpr>, target: DataType, cols: &[ColInfo]) -> Result<()> {
    let Some(data_type) = expr.and_then(|expr| expr.inferred_type(cols)) else {
        return Ok(());
    };
    any_attempt(|attempt| coerce_value(stands_for(data_type, attempt), target))
}

fn is_condition(expr: &MirExpr, cols: &[ColInfo]) -> Result<()> {
    match expr.inferred_type(cols) {
        None | Some(DataType::Bool) => Ok(()),
        Some(other) => Err(Error::SqlPlan(format!(
            "expected a condition, got {} of type {}",
            expr.fmt_with_cols(cols),
            other.name()
        ))),
    }
}

/// Look at `expr` alone, not at what is inside its operands.
fn check_operator(expr: &MirExpr, cols: &[ColInfo]) -> Result<()> {
    match expr {
        MirExpr::Col(_)
        | MirExpr::Param { .. }
        | MirExpr::Literal(_)
        | MirExpr::Duration(_)
        | MirExpr::IsNull(_)
        | MirExpr::Udf { .. }
        | MirExpr::IsNotNull(_) => Ok(()),
        MirExpr::Unary { op, expr } => {
            try_values([&**expr], cols, |[expr]| BoundExpr::Unary { op: *op, expr })
        }
        MirExpr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => (collect_mir_chain(left, right, *op).into_iter())
            .try_for_each(|operand| is_condition(operand, cols)),
        MirExpr::Binary { left, op, right } => {
            try_values([&**left, &**right], cols, |[left, right]| {
                BoundExpr::Binary {
                    left,
                    op: *op,
                    right,
                }
            })
        }
        MirExpr::Between {
            expr, low, high, ..
        } => {
            check_comparison(expr, low, cols)?;
            check_comparison(expr, high, cols)
        }
        MirExpr::InList { expr, list, .. } => {
            (list.iter()).try_for_each(|item| check_comparison(expr, item, cols))
        }
        MirExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => try_values([&**expr, &**pattern], cols, |[expr, pattern]| {
            BoundExpr::Like {
                expr,
                pattern,
                negated: *negated,
                case_insensitive: *case_insensitive,
            }
        }),
        MirExpr::Case {
            operand, when_then, ..
        } => when_then.iter().try_for_each(|(when, _)| match operand {
            Some(operand) => check_comparison(operand, when, cols),
            None => is_condition(when, cols),
        }),
        MirExpr::Cast { expr, target } => try_values([&**expr], cols, |[expr]| BoundExpr::Cast {
            expr,
            target: *target,
        }),
        MirExpr::ScalarFunc { func, args } => {
            let types: Vec<_> = args.iter().map(|arg| arg.inferred_type(cols)).collect();
            try_types(&types, |args| BoundExpr::ScalarFunc { func: *func, args })
        }
    }
}

fn try_values<const N: usize>(
    operands: [&MirExpr; N],
    cols: &[ColInfo],
    operator: impl Fn([Box<BoundExpr>; N]) -> BoundExpr,
) -> Result<()> {
    let types = operands.map(|operand| operand.inferred_type(cols));
    try_types(&types, |values| {
        let mut values = values.into_iter().map(Box::new);
        operator(std::array::from_fn(|_| {
            values.next().expect("one for each type")
        }))
    })
}

/// Run an operator on operands of `types`. An unknown type is that of NULL.
fn try_types(
    types: &[Option<DataType>],
    operator: impl Fn(Vec<BoundExpr>) -> BoundExpr,
) -> Result<()> {
    any_attempt(|attempt| {
        let value = |ty: &Option<DataType>| ty.map_or(Value::Null, |ty| stands_for(ty, attempt));
        let values = types.iter().map(|ty| BoundExpr::Literal(value(ty)));
        eval_expr(&operator(values.collect()), &[], &[])
    })
}

/// Fails with the first error if all attempts fail.
fn any_attempt(run: impl Fn(usize) -> Result<Value>) -> Result<()> {
    let mut first = None;
    for attempt in 0..TEXTS.len() {
        match run(attempt) {
            Ok(_) => return Ok(()),
            Err(error) => first = first.or(Some(error)),
        }
    }
    Err(match first {
        Some(Error::SqlExec(message)) => Error::SqlPlan(message),
        Some(error) => error,
        None => unreachable!("there are several attempts"),
    })
}

/// A value on which an operator works if it works on any of this type. Several attempts, because 1
/// is no base of a logarithm, and a text can be anything.
fn stands_for(data_type: DataType, attempt: usize) -> Value {
    let number = 1 + attempt as u8;
    match data_type {
        DataType::Bool => Value::Bool(true),
        DataType::Int32 => Value::Int32(number.into()),
        DataType::Int64 => Value::Int64(number.into()),
        DataType::UInt64 => Value::UInt64(number.into()),
        DataType::Float32 => Value::Float32(number.into()),
        DataType::Float64 => Value::Float64(number.into()),
        DataType::Timestamp => Value::Timestamp(number.into()),
        DataType::VarChar => Value::VarChar(TEXTS[attempt].into()),
        DataType::VarBytes => Value::VarBytes(vec![number]),
        DataType::List { elem, depth } => {
            let inner = data_type.element_type().expect("a list has elements");
            Value::List {
                elem,
                depth,
                values: vec![stands_for(inner, attempt)],
            }
        }
    }
}
