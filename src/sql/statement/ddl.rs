use super::*;

struct InlineColumnConstraint {
    name: Option<String>,
    unique: bool,
    is_primary: bool,
}

fn bind_column_def(c: ast::ColumnDef) -> Result<(ColumnDef, Vec<InlineColumnConstraint>)> {
    let name = normalize_ident(&c.name);
    if RESERVED_COLUMN_NAMES.contains(&name.as_str()) {
        return Err(Error::SqlPlan(format!(
            "column name '{name}' is reserved for fdb system columns"
        )));
    }
    let data_type = sql_data_type_to_fdb(&c.data_type)?;
    let mut nullable = true;
    let mut default = None;
    let mut col_constraints = Vec::new();
    for opt in c.options {
        let opt_name = opt.name.as_ref().map(normalize_ident);
        match opt.option {
            ast::ColumnOption::NotNull => nullable = false,
            ast::ColumnOption::Null => nullable = true,
            ast::ColumnOption::Default(expr) => {
                let bound = bind_expr_no_scope(&expr)?;
                let mut non_det = false;
                bound.visit_nodes(&mut |node| {
                    if let crate::sql::expr::BoundExpr::ScalarFunc { func, .. } = node
                        && func.is_non_deterministic()
                    {
                        non_det = true;
                    }
                });
                if non_det {
                    return Err(Error::SqlPlan(
                        "non-deterministic functions are not allowed in column DEFAULT expressions"
                            .into(),
                    ));
                }
                let raw = eval_expr(&bound, &[], &[])?;
                default = Some(coerce_value(raw, data_type)?);
            }
            ast::ColumnOption::PrimaryKey(pk) => {
                check_constraint_characteristics("PRIMARY KEY", pk.characteristics.as_ref())?;
                check_index_type(pk.index_type.as_ref(), &pk.index_options)?;
                check_constraint_include("PRIMARY KEY", &pk.include)?;
                nullable = false;
                let cname = opt_name.or_else(|| pk.name.as_ref().map(normalize_ident));
                col_constraints.push(InlineColumnConstraint {
                    name: cname,
                    unique: true,
                    is_primary: true,
                });
            }
            ast::ColumnOption::Unique(u) => {
                if matches!(u.nulls_distinct, ast::NullsDistinctOption::NotDistinct) {
                    return Err(Error::SqlPlan(
                        "UNIQUE NULLS NOT DISTINCT is not supported".into(),
                    ));
                }
                check_constraint_characteristics("UNIQUE", u.characteristics.as_ref())?;
                check_index_type(u.index_type.as_ref(), &u.index_options)?;
                check_constraint_include("UNIQUE", &u.include)?;
                let cname = opt_name.or_else(|| u.name.as_ref().map(normalize_ident));
                col_constraints.push(InlineColumnConstraint {
                    name: cname,
                    unique: true,
                    is_primary: false,
                });
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "column '{name}': {other} is not supported"
                )));
            }
        }
    }
    let mut def = ColumnDef::new(name, data_type, nullable);
    if let Some(v) = default {
        def = def.with_default(v);
    }
    Ok((def, col_constraints))
}

/// Reject `PRIMARY KEY` / `UNIQUE` clauses that `sqlparser` accepts but this engine does not
/// implement, instead of parsing them and silently building something else.
///
/// Constraint validation here is immediate on every write, so reporting success for
/// `DEFERRABLE INITIALLY DEFERRED` (or `NOT ENFORCED`) would promise a guarantee the engine
/// never provides. `NOT DEFERRABLE` and `INITIALLY IMMEDIATE` describe what the engine already
/// does and are accepted.
fn check_constraint_characteristics(
    kind: &str,
    characteristics: Option<&ast::ConstraintCharacteristics>,
) -> Result<()> {
    let Some(characteristics) = characteristics else {
        return Ok(());
    };
    if characteristics.deferrable == Some(true)
        || matches!(
            characteristics.initially,
            Some(ast::DeferrableInitial::Deferred)
        )
    {
        return Err(Error::SqlPlan(format!(
            "deferred {kind} constraints are not supported: {kind} is validated immediately on \
             every write"
        )));
    }
    if characteristics.enforced == Some(false) {
        return Err(Error::SqlPlan(format!(
            "NOT ENFORCED {kind} constraints are not supported"
        )));
    }
    Ok(())
}

/// Reject index access methods other than the B+ tree, which is the only structure `fdb`
/// builds. Accepting `USING HASH` would create a B+ tree under a name that promises otherwise.
///
/// `sqlparser` records `USING` in *two* places depending on where it appears in the statement:
/// the dedicated `index_type` / `using` field when it precedes the column list, and
/// `index_options` when it follows. Both have to be checked, or the trailing spelling
/// (`CREATE INDEX i ON t (a) USING HASH`) slips through.
fn check_index_type(
    index_type: Option<&ast::IndexType>,
    index_options: &[ast::IndexOption],
) -> Result<()> {
    let trailing = index_options.iter().filter_map(|opt| match opt {
        ast::IndexOption::Using(index_type) => Some(index_type),
        _ => None,
    });
    for index_type in index_type.into_iter().chain(trailing) {
        if !matches!(index_type, ast::IndexType::BTree) {
            return Err(Error::SqlPlan(format!(
                "index method {index_type} is not supported: every fdb index is a B+ tree"
            )));
        }
    }
    Ok(())
}

/// Reject an `INCLUDE` list on a `PRIMARY KEY` / `UNIQUE` constraint. `CREATE INDEX ... INCLUDE`
/// is already rejected, and silently dropping the covered columns here would be the same defect.
fn check_constraint_include(kind: &str, include: &[ast::Ident]) -> Result<()> {
    if include.is_empty() {
        return Ok(());
    }
    Err(Error::SqlPlan(format!(
        "{kind} ... INCLUDE is not supported"
    )))
}

fn extract_index_column_name(ic: &ast::IndexColumn) -> Result<String> {
    if matches!(ic.column.options.sort, Some(ast::OrderBySort::Desc)) {
        return Err(Error::SqlPlan(
            "DESC index key ordering is not yet supported".into(),
        ));
    }
    if ic.column.options.nulls_first == Some(true) {
        return Err(Error::SqlPlan(
            "NULLS FIRST index ordering is not supported (indexes use NULLS LAST)".into(),
        ));
    }
    if ic.operator_class.is_some() {
        return Err(Error::SqlPlan(
            "index operator classes are not supported".into(),
        ));
    }
    match &ic.column.expr {
        AstExpr::Identifier(ident) => Ok(normalize_ident(ident)),
        other => Err(Error::SqlPlan(format!(
            "expression index '{other}' is not supported; specify plain column names"
        ))),
    }
}

struct CtasTarget {
    temporary: Option<ast::OnCommit>,
    name: String,
    if_not_exists: bool,
    with_data: bool,
}

/// Bind `CREATE TABLE ... AS query` or `SELECT ... INTO`.
fn bind_ctas(
    db: &SessionCatalog<'_>,
    target: CtasTarget,
    query: &ast::Query,
    ctas_aliases: Option<Vec<String>>,
    keys: &CteExtensions,
) -> Result<BoundStatement> {
    let query = bind_query(db, query, keys)?;
    if query.output_columns.is_empty() {
        return Err(Error::SqlPlan(
            "CREATE TABLE ... AS query must return at least one column".into(),
        ));
    }
    if let Some(ref aliases) = ctas_aliases
        && aliases.len() != query.output_columns.len()
    {
        return Err(Error::SqlPlan(format!(
            "CREATE TABLE ... AS specifies {} column aliases, but query returns {} columns",
            aliases.len(),
            query.output_columns.len()
        )));
    }
    let untyped = set_expr_untyped_nulls(&query.body);
    let mut columns = Vec::with_capacity(query.output_columns.len());
    let mut seen = std::collections::HashSet::with_capacity(query.output_columns.len());
    for (i, col_meta) in query.output_columns.iter().enumerate() {
        let col_name = match &ctas_aliases {
            Some(aliases) => aliases[i].clone(),
            None => col_meta.name.clone(),
        };
        if RESERVED_COLUMN_NAMES.contains(&col_name.as_str()) {
            return Err(Error::SqlPlan(format!(
                "column name '{col_name}' is reserved for fdb system columns"
            )));
        }
        if !seen.insert(col_name.clone()) {
            return Err(Error::SqlPlan(format!(
                "duplicate column name '{col_name}' in CREATE TABLE ... AS"
            )));
        }
        if untyped.get(i).copied().unwrap_or(false) {
            return Err(Error::SqlPlan(format!(
                "CREATE TABLE ... AS column {} ('{col_name}') has an untyped NULL or parameter; add an explicit CAST",
                i + 1
            )));
        }
        columns.push(ColumnDef::new(col_name, col_meta.data_type, true));
    }
    Ok(BoundStatement::CreateTableAs {
        temporary: target.temporary,
        name: target.name,
        columns,
        query: Box::new(query),
        if_not_exists: target.if_not_exists,
        with_data: target.with_data,
    })
}

/// Remove the `INTO` clause from the first `SELECT` of `query`.
pub(super) fn take_select_into(query: &mut ast::Query) -> Option<ast::SelectInto> {
    let mut body = query.body.as_mut();
    loop {
        match body {
            ast::SetExpr::Select(select) => return select.into.take(),
            ast::SetExpr::SetOperation { left, .. } => body = left,
            _ => return None,
        }
    }
}

/// Bind `SELECT ... INTO [TEMP] [TABLE] name` as `CREATE TABLE name AS SELECT ...`.
pub(super) fn bind_select_into(
    db: &SessionCatalog<'_>,
    into: ast::SelectInto,
    query: &ast::Query,
    keys: &CteExtensions,
) -> Result<BoundStatement> {
    if let Some(caller) = &db.caller {
        if into.temporary {
            return Err(refused_statement("SELECT INTO TEMP"));
        }
        caller.check_create_table()?;
    }
    if into.unlogged {
        return Err(Error::SqlPlan("UNLOGGED tables are not supported".into()));
    }
    let name = match into.targets.as_slice() {
        [AstExpr::Identifier(name)] => ast::ObjectName::from(vec![name.clone()]),
        [AstExpr::CompoundIdentifier(parts)] => ast::ObjectName::from(parts.clone()),
        _ => {
            return Err(Error::SqlPlan(
                "SELECT ... INTO requires one table name".into(),
            ));
        }
    };
    let target = CtasTarget {
        temporary: into.temporary.then_some(ast::OnCommit::PreserveRows),
        name: normalize_object_name(&name)?,
        if_not_exists: false,
        with_data: true,
    };
    bind_ctas(db, target, query, None, keys)
}

/// Refuse each clause of `CREATE TABLE` that is not one of those which are read here.
fn refuse_ignored_table_clauses(ct: &ast::CreateTable) -> Result<()> {
    let mut rest = ct.clone();
    rest.columns.clear();
    rest.constraints.clear();
    rest.query = None;
    rest.with_data = None;
    rest.on_commit = None;
    rest.if_not_exists = false;
    rest.temporary = false;
    // Both mean nothing for a temporary table, as in PostgreSQL.
    rest.global = None;
    let plain = ast::helpers::stmt_create_table::CreateTableBuilder::new(ct.name.clone()).build();
    if rest == plain {
        return Ok(());
    }
    Err(Error::SqlPlan(format!(
        "CREATE TABLE has a clause that is not supported: {}",
        // Without line breaks.
        rest.to_string()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    )))
}

pub(super) fn bind_create_table(
    db: &SessionCatalog<'_>,
    ct: ast::CreateTable,
    ctas_aliases: Option<Vec<String>>,
    keys: &CteExtensions,
) -> Result<BoundStatement> {
    if let Some(caller) = &db.caller {
        caller.check_create_table()?;
    }
    if !ct.temporary && ct.on_commit.is_some() {
        return Err(Error::SqlPlan(
            "ON COMMIT requires a temporary table".into(),
        ));
    }
    let temporary = ct
        .temporary
        .then_some(ct.on_commit.unwrap_or(ast::OnCommit::PreserveRows));
    if ct.or_replace {
        return Err(Error::SqlPlan(
            "CREATE OR REPLACE TABLE is not supported".into(),
        ));
    }
    let name = normalize_object_name(&ct.name)?;
    refuse_ignored_table_clauses(&ct)?;

    if let Some(query_ast) = ct.query {
        if !ct.columns.is_empty() || !ct.constraints.is_empty() {
            return Err(Error::SqlPlan(
                "CREATE TABLE ... AS does not support explicit column types or constraints; use (col1, col2) aliases".into(),
            ));
        }
        if let Some(wd) = ct.with_data
            && wd.statistics.is_some()
        {
            return Err(Error::SqlPlan(
                "CREATE TABLE ... AS WITH [NO] DATA AND [NO] STATISTICS is not supported".into(),
            ));
        }
        let with_data = ct.with_data.is_none_or(|wd| wd.data);
        let target = CtasTarget {
            temporary,
            name,
            if_not_exists: ct.if_not_exists,
            with_data,
        };
        return bind_ctas(db, target, &query_ast, ctas_aliases, keys);
    }

    let mut columns = Vec::with_capacity(ct.columns.len());
    let mut indexes: Vec<BoundTableIndexSpec> = Vec::new();
    let mut has_primary = false;

    for col in ct.columns {
        let col_idx = columns.len();
        let (col_def, col_constraints) = bind_column_def(col)?;
        let col_name = col_def.name.clone();
        columns.push(col_def);
        for InlineColumnConstraint {
            name: opt_name,
            unique,
            is_primary,
        } in col_constraints
        {
            if is_primary {
                if has_primary {
                    return Err(Error::SqlPlan(format!(
                        "multiple primary keys are not allowed on table '{name}'"
                    )));
                }
                has_primary = true;
            }
            let idx_name = opt_name.unwrap_or_else(|| {
                if is_primary {
                    format!("{name}_pkey")
                } else {
                    format!("{name}_{col_name}_key")
                }
            });
            indexes.push(BoundTableIndexSpec {
                name: idx_name,
                column_indices: vec![col_idx],
                unique,
                is_primary,
            });
        }
    }

    for constraint in ct.constraints {
        match constraint {
            ast::TableConstraint::PrimaryKey(pk) => {
                check_constraint_characteristics("PRIMARY KEY", pk.characteristics.as_ref())?;
                check_index_type(pk.index_type.as_ref(), &pk.index_options)?;
                check_constraint_include("PRIMARY KEY", &pk.include)?;
                if has_primary {
                    return Err(Error::SqlPlan(format!(
                        "multiple primary keys are not allowed on table '{name}'"
                    )));
                }
                has_primary = true;
                if pk.columns.is_empty() {
                    return Err(Error::SqlPlan(
                        "PRIMARY KEY constraint must specify at least one column".into(),
                    ));
                }
                let mut col_indices = Vec::with_capacity(pk.columns.len());
                for ic in &pk.columns {
                    let cname = extract_index_column_name(ic)?;
                    let idx = columns
                        .iter()
                        .position(|c| c.name == cname)
                        .ok_or_else(|| {
                            Error::SqlPlan(format!(
                                "PRIMARY KEY references unknown column '{cname}' in table '{name}'"
                            ))
                        })?;
                    if col_indices.contains(&idx) {
                        return Err(Error::SqlPlan(format!(
                            "duplicate column '{cname}' in PRIMARY KEY"
                        )));
                    }
                    columns[idx].nullable = false;
                    col_indices.push(idx);
                }
                let idx_name = pk
                    .name
                    .as_ref()
                    .or(pk.index_name.as_ref())
                    .map(normalize_ident)
                    .unwrap_or_else(|| format!("{name}_pkey"));
                indexes.push(BoundTableIndexSpec {
                    name: idx_name,
                    column_indices: col_indices,
                    unique: true,
                    is_primary: true,
                });
            }
            ast::TableConstraint::Unique(u) => {
                if matches!(u.nulls_distinct, ast::NullsDistinctOption::NotDistinct) {
                    return Err(Error::SqlPlan(
                        "UNIQUE NULLS NOT DISTINCT is not supported".into(),
                    ));
                }
                check_constraint_characteristics("UNIQUE", u.characteristics.as_ref())?;
                check_index_type(u.index_type.as_ref(), &u.index_options)?;
                check_constraint_include("UNIQUE", &u.include)?;
                if u.columns.is_empty() {
                    return Err(Error::SqlPlan(
                        "UNIQUE constraint must specify at least one column".into(),
                    ));
                }
                let mut col_indices = Vec::with_capacity(u.columns.len());
                let mut col_names = Vec::with_capacity(u.columns.len());
                for ic in &u.columns {
                    let cname = extract_index_column_name(ic)?;
                    let idx = columns
                        .iter()
                        .position(|c| c.name == cname)
                        .ok_or_else(|| {
                            Error::SqlPlan(format!(
                                "UNIQUE references unknown column '{cname}' in table '{name}'"
                            ))
                        })?;
                    if col_indices.contains(&idx) {
                        return Err(Error::SqlPlan(format!(
                            "duplicate column '{cname}' in UNIQUE constraint"
                        )));
                    }
                    col_indices.push(idx);
                    col_names.push(cname);
                }
                let idx_name = u
                    .name
                    .as_ref()
                    .or(u.index_name.as_ref())
                    .map(normalize_ident)
                    .unwrap_or_else(|| format!("{name}_{}_key", col_names.join("_")));
                indexes.push(BoundTableIndexSpec {
                    name: idx_name,
                    column_indices: col_indices,
                    unique: true,
                    is_primary: false,
                });
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported table constraint: {other}"
                )));
            }
        }
    }

    Ok(BoundStatement::CreateTable {
        temporary,
        name,
        columns,
        indexes,
        if_not_exists: ct.if_not_exists,
    })
}

/// The table `name`, whose schema `action` changes. For that, a user must have created it.
fn changed_table(db: &SessionCatalog<'_>, name: &str, action: &str) -> Result<TableId> {
    match &db.caller {
        Some(caller) => caller.own_table(db.db, name, action),
        None => db.table_id(name),
    }
}

pub(super) fn bind_create_index(
    db: &SessionCatalog<'_>,
    ci: ast::CreateIndex,
) -> Result<BoundStatement> {
    if ci.predicate.is_some() {
        return Err(Error::SqlPlan(
            "partial indexes (CREATE INDEX ... WHERE) are not supported".into(),
        ));
    }
    if !ci.include.is_empty() {
        return Err(Error::SqlPlan(
            "CREATE INDEX ... INCLUDE is not supported".into(),
        ));
    }
    if ci.nulls_distinct == Some(false) {
        return Err(Error::SqlPlan(
            "NULLS NOT DISTINCT indexes are not supported".into(),
        ));
    }
    check_index_type(ci.using.as_ref(), &ci.index_options)?;
    if ci.concurrently {
        return Err(Error::SqlPlan(
            "CREATE INDEX CONCURRENTLY is not supported: CREATE INDEX never blocks writers, so \
             leave out CONCURRENTLY"
                .into(),
        ));
    }
    let table_name = normalize_object_name(&ci.table_name)?;
    let table_id = changed_table(db, &table_name, "CREATE INDEX")?;
    if ci.unique {
        db.check_local_write(table_id)?;
    }
    let schema = db.table_schema(table_id)?;
    if ci.columns.is_empty() {
        return Err(Error::SqlPlan(
            "CREATE INDEX must specify at least one column".into(),
        ));
    }
    let mut column_indices = Vec::with_capacity(ci.columns.len());
    let mut col_names = Vec::with_capacity(ci.columns.len());
    for ic in &ci.columns {
        let cname = extract_index_column_name(ic)?;
        if cname == "_row_id" {
            return Err(Error::SqlPlan(format!(
                "cannot create secondary index on system column '{cname}'"
            )));
        }
        let idx = schema.column_index(&cname).ok_or_else(|| {
            Error::SqlPlan(format!(
                "unknown column '{cname}' in table '{}'",
                schema.name
            ))
        })?;
        if column_indices.contains(&idx) {
            return Err(Error::SqlPlan(format!(
                "duplicate column '{cname}' in CREATE INDEX"
            )));
        }
        column_indices.push(idx);
        col_names.push(cname);
    }
    let name = match ci.name {
        Some(obj) => normalize_object_name(&obj)?,
        None => format!("{table_name}_{}_idx", col_names.join("_")),
    };
    Ok(BoundStatement::CreateIndex {
        name,
        table_name,
        table_id,
        schema_version: schema.version,
        column_indices,
        unique: ci.unique,
        if_not_exists: ci.if_not_exists,
    })
}

pub(super) fn bind_alter_table(
    db: &SessionCatalog<'_>,
    at: ast::AlterTable,
) -> Result<BoundStatement> {
    let table_name = normalize_object_name(&at.name)?;
    let table_id = changed_table(db, &table_name, "ALTER TABLE")?;
    db.check_local_write(table_id)?;
    let schema_version = db.table_schema(table_id)?.version;
    if at.operations.len() != 1 {
        return Err(Error::SqlPlan(
            "ALTER TABLE supports one operation per statement".into(),
        ));
    }
    match at.operations.into_iter().next().unwrap() {
        ast::AlterTableOperation::RenameTable {
            table_name: ast::RenameTableNameKind::To(target),
        } => {
            let new_name = normalize_object_name(&target)?;
            Ok(BoundStatement::RenameTable {
                table_id,
                schema_version,
                new_name,
            })
        }
        ast::AlterTableOperation::AddColumn { column_def, .. } => {
            if table_id.is_temp() {
                return Err(Error::SqlPlan(
                    "ADD COLUMN on temporary tables is not supported".into(),
                ));
            }
            let (column, col_constraints) = bind_column_def(column_def)?;
            if !col_constraints.is_empty() {
                return Err(Error::SqlPlan(
                    "PRIMARY KEY / UNIQUE constraints in ALTER TABLE ADD COLUMN are not supported; use CREATE UNIQUE INDEX".into(),
                ));
            }
            Ok(BoundStatement::AlterTableAddColumn {
                table_name,
                table_id,
                schema_version,
                column,
            })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported ALTER TABLE operation: {other}"
        ))),
    }
}

pub(super) fn bind_truncate(db: &SessionCatalog<'_>, tr: ast::Truncate) -> Result<BoundStatement> {
    if tr.partitions.is_some() {
        return Err(Error::SqlPlan(
            "TRUNCATE ... PARTITION is not supported".into(),
        ));
    }
    if tr.on_cluster.is_some() {
        return Err(Error::SqlPlan(
            "TRUNCATE ... ON CLUSTER is not supported".into(),
        ));
    }
    if tr.if_exists {
        return Err(Error::SqlPlan(
            "TRUNCATE ... IF EXISTS is not supported".into(),
        ));
    }
    if let Some(identity) = tr.identity {
        return Err(Error::SqlPlan(format!(
            "TRUNCATE ... {identity:?} IDENTITY is not supported"
        )));
    }
    if let Some(cascade) = tr.cascade {
        return Err(Error::SqlPlan(format!(
            "TRUNCATE ... {cascade} is not supported"
        )));
    }
    if tr.table_names.is_empty() {
        return Err(Error::SqlPlan(
            "TRUNCATE requires at least one table name".into(),
        ));
    }
    let mut tables = Vec::with_capacity(tr.table_names.len());
    for target in tr.table_names {
        if target.only {
            return Err(Error::SqlPlan("TRUNCATE ONLY is not supported".into()));
        }
        if target.has_asterisk {
            return Err(Error::SqlPlan(
                "TRUNCATE ... * inheritance modifier is not supported".into(),
            ));
        }
        let name = normalize_object_name(&target.name)?;
        if db.caller.is_some() {
            changed_table(db, &name, "TRUNCATE")?;
        }
        if !db.table_exists(&name) {
            if db.get_view(&name).is_some() {
                return Err(Error::SqlPlan(format!(
                    "cannot TRUNCATE materialized view '{name}'"
                )));
            }
            // Reports an ordinary view as the wrong kind of object.
            db.table_id(&name)?;
        }
        db.check_local_write(db.table_id(&name)?)?;
        tables.push(name);
    }
    Ok(BoundStatement::Truncate { tables })
}

fn single_quoted_literal<'a>(expr: &'a AstExpr, what: &str) -> Result<&'a str> {
    match expr {
        AstExpr::Value(val) => match &val.value {
            ast::Value::SingleQuotedString(s) => Ok(s.as_str()),
            _ => Err(Error::SqlPlan(format!(
                "{what} must be a single-quoted string literal"
            ))),
        },
        _ => Err(Error::SqlPlan(format!(
            "{what} must be a single-quoted string literal"
        ))),
    }
}

fn decode_function_hex(function: &str, hex: &str) -> Result<Vec<u8>> {
    use crate::error::InvalidFunctionReason;
    let invalid = || Error::InvalidFunction {
        function: function.to_string(),
        reason: InvalidFunctionReason::InvalidFile,
    };
    let bytes = hex.as_bytes();
    if bytes.is_empty()
        || !bytes.len().is_multiple_of(2)
        || bytes.len() / 2 > crate::udf::MAX_UDF_FILE
    {
        return Err(invalid());
    }
    let hex_val = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for &[hi_b, lo_b] in bytes.as_chunks::<2>().0 {
        let hi = hex_val(hi_b).ok_or_else(invalid)?;
        let lo = hex_val(lo_b).ok_or_else(invalid)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

pub(super) fn bind_create_function(
    db: &SessionCatalog<'_>,
    cf: ast::CreateFunction,
) -> Result<BoundStatement> {
    if db.caller.is_some() {
        return Err(refused_statement("CREATE FUNCTION"));
    }
    if cf.or_alter || cf.or_replace {
        return Err(Error::SqlPlan(
            "CREATE OR REPLACE FUNCTION is not supported".into(),
        ));
    }
    if cf.temporary {
        return Err(Error::SqlPlan(
            "CREATE TEMPORARY FUNCTION is not supported".into(),
        ));
    }
    if cf.if_not_exists {
        return Err(Error::SqlPlan(
            "CREATE FUNCTION IF NOT EXISTS is not supported".into(),
        ));
    }
    if cf.name.0.len() != 1 {
        return Err(Error::SqlPlan(
            "schema-qualified function names are not supported".into(),
        ));
    }
    let name = normalize_object_name(&cf.name)?;
    if name.is_empty() {
        return Err(Error::SqlPlan("function name cannot be empty".into()));
    }
    if crate::sql::binder::is_builtin_function_name(&name) {
        return Err(Error::SqlPlan(format!(
            "function name '{name}' conflicts with a built-in function"
        )));
    }
    if cf.called_on_null.is_some()
        || cf.parallel.is_some()
        || cf.security.is_some()
        || !cf.set_params.is_empty()
        || cf.using.is_some()
        || cf.determinism_specifier.is_some()
        || cf.options.is_some()
        || cf.remote_connection.is_some()
    {
        return Err(Error::SqlPlan(
            "unsupported option in CREATE FUNCTION".into(),
        ));
    }
    let Some(lang) = cf.language else {
        return Err(Error::SqlPlan(
            "CREATE FUNCTION requires LANGUAGE native".into(),
        ));
    };
    if lang.quote_style.is_some() || !lang.value.eq_ignore_ascii_case("native") {
        return Err(Error::SqlPlan(format!(
            "unsupported function language '{lang}'; only LANGUAGE native is supported"
        )));
    }
    let immutable = match cf.behavior {
        None => false,
        Some(ast::FunctionBehavior::Immutable) => true,
        Some(other) => {
            return Err(Error::SqlPlan(format!(
                "unsupported CREATE FUNCTION attribute '{other}'; only IMMUTABLE is supported"
            )));
        }
    };
    let raw_args = cf
        .args
        .ok_or_else(|| Error::SqlPlan("CREATE FUNCTION requires a parameter list".into()))?;
    let mut parameters = Vec::with_capacity(raw_args.len());
    for arg in raw_args {
        if arg.mode.is_some() {
            return Err(Error::SqlPlan(
                "parameter modes (IN/OUT/INOUT) are not supported in CREATE FUNCTION".into(),
            ));
        }
        if arg.default_expr.is_some() {
            return Err(Error::SqlPlan(
                "DEFAULT parameter values are not supported in CREATE FUNCTION".into(),
            ));
        }
        parameters.push(sql_data_type_to_fdb(&arg.data_type)?);
    }
    let return_type = match cf.return_type {
        Some(ast::FunctionReturnType::DataType(dt)) => sql_data_type_to_fdb(&dt)?,
        Some(ast::FunctionReturnType::SetOf(_)) => {
            return Err(Error::SqlPlan(
                "set-returning functions are not supported".into(),
            ));
        }
        None => {
            return Err(Error::SqlPlan(
                "CREATE FUNCTION requires a RETURNS type".into(),
            ));
        }
    };
    let (body_expr, link_symbol) = match cf.function_body {
        Some(ast::CreateFunctionBody::AsBeforeOptions { body, link_symbol }) => (body, link_symbol),
        _ => {
            return Err(Error::SqlPlan(
                "CREATE FUNCTION requires AS '<hex>' [, '<export>']".into(),
            ));
        }
    };
    let hex = single_quoted_literal(&body_expr, "CREATE FUNCTION AS payload")?;
    let export = match link_symbol {
        Some(sym) => Some(single_quoted_literal(&sym, "CREATE FUNCTION export name")?.to_string()),
        None => None,
    };
    let spec = crate::udf::FunctionSpec {
        name: name.clone(),
        parameters,
        return_type,
        export,
        immutable,
        memory: None,
        timeout: None,
    };
    spec.validate_signature()?;
    let bytes = decode_function_hex(&name, hex)?;
    Ok(BoundStatement::CreateFunction {
        spec,
        file: crate::udf::OpaqueBytes(std::sync::Arc::from(bytes)),
    })
}

pub(super) fn bind_drop_function(
    db: &SessionCatalog<'_>,
    df: ast::DropFunction,
) -> Result<BoundStatement> {
    if db.caller.is_some() {
        return Err(refused_statement("DROP FUNCTION"));
    }
    if df.drop_behavior.is_some() {
        return Err(Error::SqlPlan(
            "DROP FUNCTION CASCADE/RESTRICT is not supported".into(),
        ));
    }
    if df.func_desc.len() != 1 {
        return Err(Error::SqlPlan(
            "DROP FUNCTION supports exactly one function name at a time".into(),
        ));
    }
    let desc = &df.func_desc[0];
    if desc.args.is_some() {
        return Err(Error::SqlPlan(
            "function overloading is not supported; omit parameter types in DROP FUNCTION".into(),
        ));
    }
    if desc.name.0.len() != 1 {
        return Err(Error::SqlPlan(
            "schema-qualified function names are not supported".into(),
        ));
    }
    let name = normalize_object_name(&desc.name)?;
    Ok(BoundStatement::DropFunction {
        name,
        if_exists: df.if_exists,
    })
}
