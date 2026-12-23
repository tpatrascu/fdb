use super::Condition;
use crate::error::{Error, Result};
use crate::sql::binder::bind_row_predicate;
use crate::sql::ir::{ColInfo, MirExpr};
use crate::sql::opt::rewrite::is_infallible_pred;
use crate::sql::types::ColumnMeta;

/// Bind `condition` over rows with these columns. Column `i` becomes `ColId(i)`.
///
/// It must not be able to fail either: an error for a hidden row would show that the row exists.
/// The optimizer decides that, as for the filters of a query, but before it simplifies anything:
/// `false AND 1 / a = 1` is refused as well.
pub(super) fn bind(condition: &Condition, columns: &[ColumnMeta]) -> Result<MirExpr> {
    const ROLE: &str = "the condition of a right";
    let Condition {
        sql, relation_name, ..
    } = condition;
    bind_row_predicate(relation_name, columns.iter().cloned(), sql, ROLE, |expr| {
        let columns: Vec<_> = columns
            .iter()
            .map(|c| ColInfo {
                name: c.name.clone(),
                data_type: c.data_type,
                nullable: c.nullable,
            })
            .collect();
        let expr = MirExpr::from_bound_expr(&expr)?;
        if is_infallible_pred(&expr, &columns) {
            return Ok(expr);
        }
        Err(Error::SqlPlan(format!(
            "{ROLE} must not be able to fail: use only comparisons, BETWEEN, IN lists of literals, \
             LIKE and IS NULL on columns and literals of matching types, combined with AND, OR and \
             NOT"
        )))
    })
}
