//! Statement context for ordinary, prepared and nested execution.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use brew_common::{Cancel, Session};
use brew_logical_planner::Plan;
use brew_physical_planner::planner::{ReadPurpose, plan_reads};
use brew_pipeline::{Budget, Execution};
use brew_storage::engine::{TableResolver, TableStorage, TxnContext};
use brew_storage::{RowAccess, SystemTableProvider};
use brew_txn::{Coordinator, ReadSet};

use crate::database::Shared;
use crate::persistence::Flight;
use crate::state::DatabaseState;

/// One borrowed capability per resolved storage object, including negative lookups.
/// Each occurrence still owns its own projection, filters, scanner and cursor.
#[derive(Debug)]
struct TableAccess<'a> {
    table: &'a dyn TableStorage,
    rows: Option<&'a dyn RowAccess>,
}

#[derive(Debug)]
pub(crate) struct StatementTableResolver<'a> {
    state: &'a DatabaseState,
    scan_context: TxnContext,
    access: Mutex<Vec<TableAccess<'a>>>,
}

impl<'a> TableResolver<'a> for StatementTableResolver<'a> {
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> brew_common::Result<&'a dyn TableStorage> {
        self.state.resolve_table(catalog, schema, table)
    }

    fn row_access(&self, table: &'a dyn TableStorage) -> Option<&'a dyn RowAccess> {
        let mut access = self.access.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(found) = access.iter().find(|entry| std::ptr::eq(entry.table, table)) {
            return found.rows;
        }
        let rows = table.row_access();
        access.push(TableAccess { table, rows });
        rows
    }

    fn scan_context(&self) -> TxnContext {
        self.scan_context
    }

    fn system_tables(&self) -> Option<&dyn SystemTableProvider> {
        self.state.system_tables()
    }

    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
        Arc::new(Self {
            state: self.state,
            scan_context: self.scan_context,
            access: Mutex::default(),
        })
    }
}

/// State shared by a statement's execution paths. Retries and nested work keep the
/// caller's cancellation flag and the connection's read set. Only the outer context
/// owns the output binding.
pub(crate) struct QueryContext<'a> {
    pub(crate) query_id: u64,
    external_output: bool,
    output_bound: bool,
    pub(crate) cancel: Cancel,
    txn: &'a Coordinator<DatabaseState, Flight>,
    statement: i64,
    transaction: i64,
}

static NEXT: AtomicU64 = AtomicU64::new(1);

impl Shared {
    /// A statement without a connection handle still observes the configured deadline.
    pub(crate) fn default_query_context<'a>(&'a self, sql: &'a str) -> QueryContext<'a> {
        self.query_context(sql, self.restart(&Cancel::new()))
    }

    pub(crate) fn query_context<'a>(&'a self, sql: &'a str, cancel: Cancel) -> QueryContext<'a> {
        let statement = self.conn.received.load(Ordering::Acquire);
        let statement =
            if statement == 0 { brew_logical_planner::bind::micros_now() } else { statement };
        let transaction = self.conn.txn.begun();
        let query_id = NEXT.fetch_add(1, Ordering::Relaxed);
        QueryContext {
            query_id,
            external_output: true,
            output_bound: crate::stream::bind(sql, query_id),
            cancel,
            txn: &self.conn.txn,
            statement,
            transaction: if transaction == 0 { statement } else { transaction },
        }
    }
}

impl QueryContext<'_> {
    pub(crate) fn internal(&self) -> QueryContext<'_> {
        QueryContext {
            query_id: self.query_id,
            external_output: false,
            output_bound: false,
            cancel: self.cancel.clone(),
            txn: self.txn,
            statement: self.statement,
            transaction: self.transaction,
        }
    }

    /// Nested plans can carry the outer statement's SQL for diagnostics. Only the outer
    /// statement owns the cache entry for that text.
    pub(crate) fn is_top_level(&self) -> bool {
        self.external_output
    }

    pub(crate) fn document(&self, sql: &str) -> brew_common::metrics::Document {
        let mut document = brew_common::metrics::Document::new(sql);
        document.query.query_id = Some(self.query_id);
        document
    }

    pub(crate) fn waits(&self) -> bool {
        self.external_output && crate::stream::waits(self.query_id)
    }

    pub(crate) fn output(&self) -> Option<Box<dyn crate::stream::RowSink>> {
        self.external_output.then(|| crate::stream::take(self.query_id)).flatten()
    }

    pub(crate) fn session(&self, mut session: Session) -> Session {
        session.set_statement_start(Some(self.statement));
        session.set_begun(Some(self.transaction));
        session
    }

    pub(crate) fn execution<'a>(
        &'a self,
        budget: Budget<'a>,
        session: &'a Session,
    ) -> Execution<'a> {
        Execution { query_id: self.query_id, cancel: &self.cancel, budget, session }
    }

    pub(crate) fn statement_start(&self) -> i64 {
        self.statement
    }

    pub(crate) fn transaction_start(&self) -> i64 {
        self.transaction
    }

    pub(crate) fn reads(&self) -> &ReadSet {
        self.txn.reads()
    }

    fn table_resolver<'a>(&self, state: &'a DatabaseState) -> StatementTableResolver<'a> {
        StatementTableResolver {
            state,
            scan_context: self.txn.scan_context(),
            access: Mutex::default(),
        }
    }

    /// Register the plan's dependencies and capture the scan view under the same state
    /// guard. Reuse this resolver on compiler refusal, but never across transaction retries.
    pub(crate) fn tables_for_read<'a>(
        &self,
        state: &'a DatabaseState,
        plan: &Plan,
        session: &Session,
        purpose: ReadPurpose,
    ) -> StatementTableResolver<'a> {
        let reads = self.reads();
        if reads.active() {
            for read in plan_reads(plan, &state.catalog, session, purpose) {
                reads.record(read);
            }
        }
        self.table_resolver(state)
    }

    /// EXPLAIN (CODEGEN) needs table metadata only. Keep its unrecorded resolver local.
    pub(crate) fn codegen_text(
        &self,
        state: &DatabaseState,
        plan: &Plan,
        options: brew_exec_compiled::Options,
    ) -> String {
        let tables = self.table_resolver(state);
        let driver = brew_physical_planner::scan_driver(plan, &tables);
        match crate::execution::compile_plan(plan, Some(&driver), &self.cancel, options) {
            Ok(compiled) => compiled.explain(),
            Err(refusal) => format!("refused: {refusal}"),
        }
    }
}

impl Drop for QueryContext<'_> {
    fn drop(&mut self) {
        if self.output_bound {
            crate::stream::unbind(self.query_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use brew_common::{Cancel, Value};

    use crate::Database;

    #[test]
    fn received_and_transaction_time_survive_prepared_and_named_execution() {
        let db = Database::new();
        let on = db.connect();
        on.set_statement_start(1_000_000);
        on.execute("BEGIN").expect("begins");
        on.execute("CREATE TABLE stamps (id BIGINT, stamp TIMESTAMPTZ DEFAULT now())")
            .expect("table");
        let insert = on.prepare("INSERT INTO stamps (id) VALUES (?)").expect("prepares");
        assert_ne!(insert.explain(), "PIPELINE", "keep the borrowed fast path");
        on.set_statement_start(2_000_000);
        insert.execute(&[Value::BigInt(1)]).expect("fast insert");
        let read = on.prepare("SELECT now(), $1::BIGINT").expect("prepares");
        let answer = read.execute(&[Value::BigInt(2)]).expect("prepared query");
        assert_eq!(answer.value_at(0, 0), Value::TimestampTz(1_000_000));
        on.execute("PREPARE stamp AS SELECT now(), $1::BIGINT").expect("names");
        let named = on.execute("EXECUTE stamp(3)").expect("named query");
        assert_eq!(named.value_at(0, 0), Value::TimestampTz(1_000_000));
        let stored = on.query("SELECT stamp FROM stamps").expect("stored default");
        assert_eq!(stored.value_at(0, 0), Value::TimestampTz(1_000_000));
        on.execute("COMMIT").expect("commits");
        on.set_statement_start(3_000_000);
        assert_eq!(
            read.execute(&[Value::BigInt(4)]).expect("runs again").value_at(0, 0),
            Value::TimestampTz(3_000_000)
        );
    }

    #[test]
    fn nested_context_keeps_identity_deadline_and_session_cache_equivalence() {
        let db = Database::new();
        let context = db.shared.query_context("outer", Cancel::after(Duration::ZERO));
        let nested = context.internal();
        assert_eq!(context.query_id, nested.query_id);
        assert!(nested.cancel.check().is_err(), "nested execution must not restart the timeout");
        let first = context.session(db.shared.session());
        assert_eq!(first, db.shared.session(), "execution time is not a plan cache key");
        assert_eq!(first.statement_start(), Some(context.statement_start()));
        assert_eq!(first.begun(), Some(context.transaction_start()));
    }

    #[test]
    fn nested_execution_observes_cancellation_after_it_starts() {
        let db = Database::new();
        let outer = db.shared.default_query_context("outer");
        let nested = outer.internal();
        nested.cancel.check().expect("starts active");
        outer.cancel.cancel();
        assert_eq!(nested.cancel.check().unwrap_err().code(), brew_common::ErrorCode::Interrupt);
        let next = db.shared.default_query_context("next");
        next.cancel.check().expect("a fresh statement has its own flag");
    }

    #[test]
    fn cancelled_fast_write_changes_nothing_and_next_execution_can_run() {
        let db = Database::new();
        db.execute("CREATE TABLE cancelled (id BIGINT)").expect("table");
        let prepared = db.prepare("INSERT INTO cancelled VALUES (?)").expect("prepares");
        let context = db.shared.query_context(prepared.sql(), Cancel::after(Duration::ZERO));
        let given = [Value::BigInt(1)];
        let stmts = brew_parser::statement::from_ast(
            brew_parser_duckdb::parse_ast(prepared.sql()).expect("parses"),
        );
        let short = brew_logical_planner::direct::Short::of(&stmts, Default::default());
        let failed = db
            .shared
            .run_short(
                &short,
                brew_logical_planner::direct::Given::Positional(&given),
                prepared.sql(),
                &context,
            )
            .expect("shortcut")
            .expect_err("expired");
        assert_eq!(failed.code(), brew_common::ErrorCode::Interrupt);
        assert_eq!(db.table_len("cancelled").expect("length"), 0);
        prepared.execute(&given).expect("fresh execution");
        assert_eq!(db.table_len("cancelled").expect("length"), 1);
    }

    #[test]
    fn diagnostics_share_identity_across_nested_execute_on_both_backends() {
        for backend in ["vectorized", "compiled"] {
            let db = Database::new();
            db.execute(&format!("SET engine = '{backend}'")).expect("backend");
            db.execute("PREPARE scoped AS SELECT $1::BIGINT + 100239").expect("names");
            let result = db.execute("EXECUTE scoped(4)").expect("executes");
            let query_id = result.metrics().expect("metrics").query.query_id.expect("identity");
            let rows = brew_common::metrics::recent_statements();
            let nested: Vec<_> = rows.iter().filter(|row| row.query_id == Some(query_id)).collect();
            assert!(nested.len() >= 2, "parameter expression and prepared query share identity");
            let next = db.query("SELECT 100239").expect("next");
            assert_ne!(next.metrics().expect("metrics").query.query_id, Some(query_id));
        }
    }
}
