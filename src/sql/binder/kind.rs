//! The kinds of statements, for a host that allows only some of them.
//!
//! Like the check for users in `user.rs`, the decision falls twice. [`command_kind`] and
//! [`ast_kind`] judge a statement before any name in it is looked up, because an error for a missing
//! relation would show which relations exist. [`BoundStatement::kind`] then says what the statement
//! really is.

use super::*;

/// What a statement does, see [`SqlSession::set_allowed`](crate::SqlSession::set_allowed).
/// `EXPLAIN` has the kind of the statement that it explains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StatementKind {
    /// `SELECT`, `VALUES` and `TABLE`.
    Query,
    /// `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `TRUNCATE`.
    Write,
    /// `BEGIN`, `COMMIT` and `ROLLBACK`.
    Transaction,
    /// `SHOW` and `DESCRIBE`.
    Show,
    /// Creates, changes or drops a table, a view, an index or a trigger, also with the result of a
    /// query.
    Schema,
    /// Everything about the operation of the database: settings, users and rights, what the CDC log
    /// keeps, how long a view lives, `VACUUM` and `CHECKPOINT`.
    Admin,
}

impl StatementKind {
    pub const ALL: [Self; 6] = [
        Self::Query,
        Self::Write,
        Self::Transaction,
        Self::Show,
        Self::Schema,
        Self::Admin,
    ];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Write => "write",
            Self::Transaction => "transaction",
            Self::Show => "show",
            Self::Schema => "schema",
            Self::Admin => "admin",
        }
    }
}

/// A set of kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AllowedKinds(u8);

impl AllowedKinds {
    pub(crate) const ALL: Self = Self(u8::MAX);

    pub(crate) fn new(kinds: &[StatementKind]) -> Self {
        Self(kinds.iter().fold(0, |set, kind| set | 1 << *kind as u8))
    }

    pub(crate) fn check(self, kind: StatementKind) -> Result<()> {
        if self.0 & (1 << kind as u8) != 0 {
            return Ok(());
        }
        Err(Error::StatementNotAllowed(kind))
    }
}

/// The kind of a statement that is not parsed by `sqlparser`, by its first words. Some of these look
/// up names while they are parsed. `None` if [`ast_kind`] has to decide.
pub(super) fn command_kind(sig: &[&Token]) -> Option<StatementKind> {
    let first = |word| sig.first().is_some_and(|token| is_unquoted_kw(token, word));
    if first("show") {
        Some(StatementKind::Show)
    } else if is_create_trigger(sig) || super::preprocess::is_trigger_command(sig) {
        Some(StatementKind::Schema)
    } else if super::rights::is_rights_command(sig)
        || first("checkpoint")
        // `CREATE MATERIALIZED VIEW` is one of the custom statements as well.
        || first("alter") && super::preprocess::starts_with_custom_statement(sig)
    {
        Some(StatementKind::Admin)
    } else {
        None
    }
}

/// `None` if binding refuses the statement in any case, without looking up a name.
pub(super) fn ast_kind(stmt: &AstStmt) -> Option<StatementKind> {
    Some(match stmt {
        AstStmt::Query(query) if selects_into(query) => StatementKind::Schema,
        AstStmt::Query(_) => StatementKind::Query,
        AstStmt::Insert(_)
        | AstStmt::Update(_)
        | AstStmt::Delete(_)
        | AstStmt::Merge(_)
        | AstStmt::Truncate(_) => StatementKind::Write,
        AstStmt::StartTransaction { .. } | AstStmt::Commit { .. } | AstStmt::Rollback { .. } => {
            StatementKind::Transaction
        }
        AstStmt::ShowTables { .. }
        | AstStmt::ShowVariable { .. }
        | AstStmt::ExplainTable { .. } => StatementKind::Show,
        AstStmt::CreateTable(_)
        | AstStmt::CreateView(_)
        | AstStmt::CreateIndex(_)
        | AstStmt::AlterTable(_)
        | AstStmt::Drop { .. } => StatementKind::Schema,
        AstStmt::Set(_) | AstStmt::Reset(_) | AstStmt::Vacuum(_) => StatementKind::Admin,
        AstStmt::Explain { statement, .. } => return ast_kind(statement),
        _ => return None,
    })
}

/// Whether [`take_select_into`] finds something.
fn selects_into(query: &ast::Query) -> bool {
    let mut body = query.body.as_ref();
    loop {
        match body {
            ast::SetExpr::Select(select) => return select.into.is_some(),
            ast::SetExpr::SetOperation { left, .. } => body = left,
            _ => return false,
        }
    }
}

impl BoundStatement {
    /// There is no wildcard, so that a new statement does not compile until someone decides.
    pub(crate) fn kind(&self) -> StatementKind {
        match self {
            Self::Query(_) => StatementKind::Query,

            Self::Insert(_)
            | Self::Update(_)
            | Self::Delete(_)
            | Self::Merge(_)
            | Self::ViewWrite(_)
            | Self::Truncate { .. } => StatementKind::Write,

            Self::BeginTxn | Self::CommitTxn | Self::RollbackTxn => StatementKind::Transaction,

            Self::ShowTables
            | Self::ShowIndexes { .. }
            | Self::ShowTriggers { .. }
            | Self::ShowUsers
            | Self::ShowGrants { .. }
            | Self::ShowCdcConfig
            | Self::ShowCdcObjects
            | Self::ShowIngestStreams
            | Self::ShowSubscriptions
            | Self::ShowSetting { .. }
            | Self::DescribeTable { .. } => StatementKind::Show,

            Self::CreateTable { .. }
            | Self::CreateTableAs { .. }
            | Self::RenameTable { .. }
            | Self::AlterTableAddColumn { .. }
            | Self::DropTable { .. }
            | Self::CreateIndex { .. }
            | Self::DropIndex { .. }
            | Self::CreateView { .. }
            | Self::DropView { .. }
            | Self::CreateMaterializedView { .. }
            | Self::DropMaterializedView { .. }
            | Self::CreateTrigger { .. }
            | Self::DropTrigger { .. } => StatementKind::Schema,

            Self::AlterDatabaseSetCdc { .. }
            | Self::AlterTableSetCdc { .. }
            | Self::AlterTableSetCdcRetention { .. }
            | Self::AlterViewSetTtl { .. }
            | Self::AlterViewSetCdcRetention { .. }
            | Self::ChangeRights(_)
            | Self::SetSetting { .. }
            | Self::ResetSetting { .. }
            | Self::Vacuum { .. }
            | Self::Checkpoint => StatementKind::Admin,

            Self::Explain { statement, .. } => statement.kind(),
        }
    }
}
