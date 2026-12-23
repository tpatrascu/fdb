//! Which statements a session with a user accepts (UP-8). Everything else is refused, also
//! statements added later.
//!
//! The decision falls twice. [`check_user_command`] and [`check_user_statement`] refuse a statement
//! before any name in it is looked up, because an error for a missing relation would show which
//! relations exist. [`BoundStatement::refused_for_users`] then looks at what the statement really
//! is.

use super::*;

pub(super) fn refused_statement(name: &str) -> Error {
    Error::AccessDenied {
        action: name.into(),
        relation: None,
    }
}

/// Refuse a statement by its first words, which covers the syntax that the parser does not know.
pub(super) fn check_user_command(sig: &[&Token]) -> Result<()> {
    let word = |i: usize, allowed: &[&str]| {
        (sig.get(i)).is_some_and(|token| allowed.iter().any(|kw| is_unquoted_kw(token, kw)))
    };
    const QUERY: [&str; 4] = ["select", "with", "values", "table"];
    const TRANSACTION: [&str; 5] = ["begin", "start", "commit", "end", "rollback"];
    let allowed = match sig.first() {
        // An empty statement is a syntax error.
        None | Some(Token::LParen) => true,
        Some(_) if word(0, &["show"]) => word(1, &["tables", "indexes"]),
        Some(_) if word(0, &["create", "drop"]) => {
            word(1, &["view"]) || word(1, &["materialized"]) && word(2, &["view"])
        }
        Some(_) => word(0, &QUERY) || word(0, &TRANSACTION) || word(0, &["describe", "desc"]),
    };
    if allowed {
        return Ok(());
    }
    let mut name = sig[0].to_string().to_uppercase();
    if let (true, Some(Token::Word(object))) =
        (word(0, &["show", "create", "drop", "alter"]), sig.get(1))
    {
        name += " ";
        name += &object.value.to_uppercase();
    }
    Err(refused_statement(&name))
}

/// Refuse a parsed statement, also one inside another such as in `DESCRIBE DROP TABLE t`.
pub(super) fn check_user_statement(stmt: &AstStmt) -> Result<()> {
    match stmt {
        AstStmt::Query(_)
        | AstStmt::StartTransaction { .. }
        | AstStmt::Commit { .. }
        | AstStmt::Rollback { .. }
        | AstStmt::ShowTables { .. }
        | AstStmt::ExplainTable { .. }
        | AstStmt::CreateView(_)
        | AstStmt::Drop {
            object_type: ast::ObjectType::View | ast::ObjectType::MaterializedView,
            ..
        } => Ok(()),
        AstStmt::Explain { .. } => Err(refused_statement("EXPLAIN")),
        _ => Err(refused_statement("this statement")),
    }
}

impl BoundStatement {
    /// `None` if users may run the statement, otherwise its name. There is no wildcard, so that a
    /// new statement does not compile until someone decides.
    ///
    /// What is allowed here still has to be checked: queries and new views while they are bound,
    /// `SHOW`, `DESCRIBE` and `DROP` while they run.
    pub(crate) fn refused_for_users(&self) -> Option<&'static str> {
        match self {
            Self::Query(_)
            | Self::BeginTxn
            | Self::CommitTxn
            | Self::RollbackTxn
            | Self::ShowTables
            | Self::ShowIndexes { .. }
            | Self::DescribeTable { .. }
            | Self::CreateView { .. }
            | Self::CreateMaterializedView { .. }
            | Self::DropView { .. }
            | Self::DropMaterializedView { .. } => None,

            // U6 checks these.
            Self::Insert(_) => Some("INSERT"),
            Self::Update(_) => Some("UPDATE"),
            Self::Delete(_) => Some("DELETE"),
            Self::Merge(_) => Some("MERGE"),
            Self::ViewWrite(_) => Some("a write to a view"),
            Self::CreateTable { .. } | Self::CreateTableAs { .. } => Some("CREATE TABLE"),
            Self::RenameTable { .. } | Self::AlterTableAddColumn { .. } => Some("ALTER TABLE"),
            Self::DropTable { .. } => Some("DROP TABLE"),
            Self::Truncate { .. } => Some("TRUNCATE"),
            Self::CreateIndex { .. } => Some("CREATE INDEX"),
            Self::DropIndex { .. } => Some("DROP INDEX"),

            // Only for the host. Plans and row counts reveal hidden rows, and settings are limits
            // that the host chose.
            Self::Explain { .. } => Some("EXPLAIN"),
            Self::SetSetting { .. } => Some("SET"),
            Self::ResetSetting { .. } => Some("RESET"),
            Self::ShowSetting { .. } => Some("SHOW"),
            Self::ChangeRights(_) => Some("a change of rights"),
            Self::ShowUsers => Some("SHOW USERS"),
            Self::ShowGrants { .. } => Some("SHOW GRANTS"),
            Self::CreateTrigger { .. } => Some("CREATE TRIGGER"),
            Self::DropTrigger { .. } => Some("DROP TRIGGER"),
            Self::ShowTriggers { .. } => Some("SHOW TRIGGERS"),
            Self::AlterDatabaseSetCdc { .. } => Some("ALTER DATABASE"),
            Self::AlterTableSetCdc { .. } | Self::AlterTableSetCdcRetention { .. } => {
                Some("ALTER TABLE")
            }
            Self::AlterViewSetTtl { .. } | Self::AlterViewSetCdcRetention { .. } => {
                Some("ALTER MATERIALIZED VIEW")
            }
            Self::ShowCdcConfig | Self::ShowCdcObjects => Some("SHOW CDC"),
            Self::ShowIngestStreams => Some("SHOW INGEST STREAMS"),
            Self::ShowSubscriptions => Some("SHOW SUBSCRIPTIONS"),
            Self::Vacuum { .. } => Some("VACUUM"),
            Self::Checkpoint => Some("CHECKPOINT"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The checks before binding already refuse all of these, so no statement shows whether the
    /// last one works.
    #[test]
    fn a_bound_statement_is_refused_unless_it_is_on_the_list() {
        let dir = std::env::temp_dir().join(format!("fdb_user_gate_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = std::sync::Arc::new(Database::open(&dir, crate::DbConfig::default()).unwrap());
        let mut session = crate::SqlSession::new(std::sync::Arc::clone(&db));
        session.execute("CREATE TABLE t (a BIGINT)").unwrap();
        for sql in [
            "SELECT a FROM t",
            "BEGIN",
            "SHOW TABLES",
            "DESCRIBE t",
            "CREATE VIEW v AS SELECT a FROM t",
            "CREATE MATERIALIZED VIEW v AS SELECT a FROM t",
            "DROP VIEW v",
            "DROP MATERIALIZED VIEW v",
        ] {
            let bound = parse_and_bind(&db, sql).unwrap();
            assert_eq!(bound.refused_for_users(), None, "{sql}");
        }
        for (sql, name) in [
            ("INSERT INTO t VALUES (1)", "INSERT"),
            ("UPDATE t SET a = 1", "UPDATE"),
            ("DELETE FROM t", "DELETE"),
            ("DROP TABLE t", "DROP TABLE"),
            ("SELECT a INTO n FROM t", "CREATE TABLE"),
            ("GRANT SELECT ON t TO u", "a change of rights"),
            ("SET worker_threads = 1", "SET"),
            ("EXPLAIN SELECT a FROM t", "EXPLAIN"),
        ] {
            let bound = parse_and_bind(&db, sql).unwrap();
            assert_eq!(bound.refused_for_users(), Some(name), "{sql}");
        }
        drop((session, db));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
