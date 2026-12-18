//! SQL transaction statements and session error policy.
use crate::query_context::QueryContext;
use crate::{database::Shared, query::parse_statements, result::QueryResult};
use brew_common::{Error, Result};
use brew_logical_planner::bind::Parameters;
use brew_parser::ast;
use brew_parser::statement::{SqlStatement, StatementKind, single_statement};
use brew_txn::Transaction;
use std::sync::atomic::Ordering;

impl Shared {
    /// Applies the session's public error rendering mode at the API boundary.
    pub(crate) fn process_error(&self, error: Error) -> Error {
        if self.session().semantics().errors_as_json() { error.into_json() } else { error }
    }

    /// Runs a statement under whatever transaction is open, a prepared one as much as one given as
    /// text.
    ///
    /// A transaction a statement failed in is aborted, and until it is closed every statement but
    /// the one closing it is refused with the pin's sentence. A statement that did not parse leaves
    /// the transaction as it was, because on the pin it never reached one.
    pub(crate) fn in_transaction(
        &self,
        sql: &str,
        run: impl Fn() -> Result<QueryResult>,
    ) -> Result<QueryResult> {
        self.check_catalog_available()?;
        let aborted = self.conn.txn.start_statement() == Transaction::Aborted;
        if aborted && crate::syntax::statement_kind(sql) != Some("TransactionStatement") {
            // The pin binds before it looks at the transaction, so a statement that would not bind
            // anyway says why rather than that the transaction is aborted.
            let session = self.session();
            let stmts = parse_statements(&session, sql)?;
            let state = self.checked_read()?;
            let bound = single_statement(&stmts).and_then(|stmt| {
                self.bind_sql_statement(stmt, &state, &Parameters::default(), &session)
            });
            if let Err(error) = bound
                && matches!(
                    error.code(),
                    brew_common::ErrorCode::Binder | brew_common::ErrorCode::Catalog
                )
            {
                return Err(error);
            }
            return Err(Error::transaction("Current transaction is aborted (please ROLLBACK)"));
        }
        let result = self.conn.txn.run_statement(self.config_snapshot().lock_timeout(), run);
        if result.as_ref().err().is_some_and(|error| self.aborts(error)) {
            self.conn.txn.abort_block();
        }
        result
    }

    /// Whether `error` from a statement aborts the transaction it ran in.
    ///
    /// A statement brew does not run yet leaves the transaction open. The pin would have run it,
    /// so aborting here would turn one gap into a refusal of everything after it. Under
    /// `SYNTACTIC_ERRORS_DO_NOT_INVALIDATE` a binder or catalog error leaves it open too, and on
    /// the pin that goes by the kind of error rather than by where it was raised, so a `CREATE
    /// TABLE` of a name that is taken leaves it open and a failed cast does not.
    pub(crate) fn aborts(&self, error: &Error) -> bool {
        let keeps = self
            .config_snapshot()
            .config
            .text("default_transaction_invalidation_policy")
            .is_ok_and(|value| value.eq_ignore_ascii_case("SYNTACTIC_ERRORS_DO_NOT_INVALIDATE"));
        match error.code() {
            brew_common::ErrorCode::Parser | brew_common::ErrorCode::NotImplemented => false,
            brew_common::ErrorCode::Binder | brew_common::ErrorCode::Catalog => !keeps,
            _ => true,
        }
    }

    /// `BEGIN`, `COMMIT` or `ROLLBACK`, with the pin's refusals for the ones that do not fit.
    ///
    /// Called without the catalog held, because a commit takes the committed catalog to put the
    /// transaction's into it.
    pub(crate) fn transaction(
        &self,
        kind: ast::Transaction,
        query_context: &QueryContext<'_>,
    ) -> Result<QueryResult> {
        let txn = &self.conn.txn;
        match kind {
            ast::Transaction::Begin { read_only, serializable } => {
                txn.begin(read_only, serializable, query_context.statement_start())?
            }
            ast::Transaction::Commit => txn.finish(true, self.budget().pool.threads())?,
            ast::Transaction::Rollback => txn.finish(false, self.budget().pool.threads())?,
        }
        Ok(QueryResult::empty())
    }

    /// Whether a trigger was ever made here. A write that can fire one goes the long way, which
    /// runs the triggers.
    pub(crate) fn triggered(&self) -> bool {
        self.instance.triggered.load(Ordering::Acquire)
    }

    /// Whether `ast` touches only the open transaction's own catalog and log, and so runs without
    /// the writer lock, beside the statements of other connections rather than behind them. That
    /// is a query, an insert, an update or a delete inside a transaction. Neither streams into the
    /// file there, and what they did reaches the committed catalog at `COMMIT`, which takes the
    /// lock. Everything else still takes it: a schema change, which the committed catalog will
    /// have to hold, and anything that writes the file or ends the transaction.
    pub(crate) fn private_statement(&self, stmts: &[Box<dyn SqlStatement>]) -> bool {
        self.conn.txn.transacting()
            && stmts.iter().all(|statement| {
                matches!(
                    statement.kind(),
                    StatementKind::Select
                        | StatementKind::Insert
                        | StatementKind::Update
                        | StatementKind::Delete
                )
            })
    }

    /// Whether `stmts` is a statement outside a transaction that runs as a transaction of its own,
    /// so it finds and changes its rows without the writer lock: an update or a delete, which can
    /// scan a whole table and would keep every other writer waiting for that long.
    pub(crate) fn implicit_statement(&self, stmts: &[Box<dyn SqlStatement>]) -> bool {
        // An insert stays on the writer lock: appends under it are cheaper than a snapshot each,
        // and they never hold the lock long enough to keep a reader waiting.
        let [statement] = stmts else { return false };
        matches!(statement.kind(), StatementKind::Update | StatementKind::Delete)
            && self.instance.writable
            && !self.conn.txn.transacting()
    }

    /// Whether `stmts` is one query outside a transaction, which reads its rows under the catalog
    /// and changes none, so it needs no writer lock while it runs. A `WITH` that changes rows, a
    /// pivot and a trigger take their own paths before this is asked.
    pub(crate) fn reading_statement(&self, stmts: &[Box<dyn SqlStatement>]) -> bool {
        matches!(stmts, [statement] if statement.kind() == StatementKind::Select)
            && !self.conn.txn.transacting()
    }
}
