//! Reusable binding dependencies and the statement binder entry point.

use std::sync::Arc;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::session::IdentifierCase;
use brew_common::{Error, Result, Session};
use brew_functions::common::FunctionView;
use brew_functions::table::ReplacementScan;
use brew_parser::ast::{self, Ast};
use brew_parser::dialect::{ParseMode, SqlDialect};
use brew_parser::statement::{ScopedStatementDispatcher, SqlStatement};
use brew_storage::engine::TableStorage;

use crate::bind::binder::Binder;
use crate::bind::expr_dispatcher::{ExprBinderDispatcher, default_expr_dispatcher};
use crate::bind::parameters::Parameters;
use crate::bind::statement::{
    BindDispatchContext, Bound, StatementContext, bind_statement_with_visitor,
    default_statement_dispatcher,
};
use crate::plan::Plan;

#[cfg(test)]
fn ensure_test_defaults() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        brew_parser::dialect::register_default_dialect(Arc::new(
            brew_parser_duckdb::DuckDbDialect::new(),
        ));
    });
}

/// Returns the registered process-wide default [`SqlDialect`].
#[must_use]
pub fn default_dialect() -> &'static dyn SqlDialect {
    #[cfg(test)]
    ensure_test_defaults();
    brew_parser::dialect::default_dialect()
}

/// Parses SQL text using the active default [`SqlDialect`].
pub(crate) fn parse_sql(sql: &str) -> Result<Ast> {
    Ok(default_dialect().parse(sql, ParseMode::Strict)?.ast)
}

/// Parses SQL text with an explicit identifier case using the active default [`SqlDialect`].
pub(crate) fn parse_sql_with_case(sql: &str, case: IdentifierCase) -> Result<Ast> {
    Ok(default_dialect().parse_with_case(sql, ParseMode::Strict, case)?.ast)
}

// Binding only borrows a table for the duration of a lookup. Keep the
// resolver's transaction lifetime independent of short-lived SQL parameters.
trait TableLookup: std::fmt::Debug + Send + Sync {
    fn lookup(&self, name: &QualifiedName) -> Option<&dyn TableStorage>;
}

impl<T: std::fmt::Debug + Send + Sync> TableLookup for T
where
    for<'s> &'s T: brew_storage::TableResolver<'s>,
{
    fn lookup(&self, name: &QualifiedName) -> Option<&dyn TableStorage> {
        brew_storage::TableResolver::resolve_table(&self, &name.catalog, &name.schema, &name.table)
            .ok()
    }
}

/// Reusable inputs for binding SQL against one catalog and session.
/// Supply a function snapshot and any extensions before binding statements.
#[derive(Debug)]
pub struct BindContext<'a> {
    /// Catalog snapshot used for name resolution.
    pub catalog: &'a Catalog,
    /// Session semantics and effective settings.
    pub session: &'a Session,
    pub(super) functions: Option<FunctionView>,
    pub(super) replacement_scans: Vec<Arc<dyn ReplacementScan>>,
    dialect: Option<&'a dyn SqlDialect>,
    dispatcher: Option<&'a ScopedStatementDispatcher<BindDispatchContext, Bound>>,
    expr_dispatcher: Option<&'a ExprBinderDispatcher>,
    pub(super) outlined: bool,
    table_lookup: Option<&'a dyn TableLookup>,
}

impl<'a> BindContext<'a> {
    /// Creates a bind environment backed by `catalog` and `session` with built-in table functions
    /// and an empty exact-function view (call [`Self::with_functions`] to attach an instance's
    /// [`FunctionView`]).
    #[must_use]
    pub fn new(catalog: &'a Catalog, session: &'a Session) -> Self {
        Self::with_snapshot(catalog, session, Some(super::expansion::standalone()))
    }

    pub(super) fn with_snapshot(
        catalog: &'a Catalog,
        session: &'a Session,
        functions: Option<FunctionView>,
    ) -> Self {
        Self {
            catalog,
            session,
            functions,
            replacement_scans: Vec::new(),
            dialect: None,
            dispatcher: None,
            expr_dispatcher: None,
            outlined: false,
            table_lookup: None,
        }
    }

    /// Attaches an explicit [`FunctionView`] snapshot.
    #[must_use]
    pub fn with_functions(mut self, functions: FunctionView) -> Self {
        self.functions = Some(functions);
        self
    }

    /// Attaches registered [`ReplacementScan`] hooks checked before built-in file scans.
    #[must_use]
    pub fn with_replacement_scans(
        mut self,
        replacement_scans: Vec<Arc<dyn ReplacementScan>>,
    ) -> Self {
        self.replacement_scans = replacement_scans;
        self
    }

    /// Overrides the [`SqlDialect`] used when parsing SQL text.
    #[must_use]
    pub fn with_dialect(mut self, dialect: &'a dyn SqlDialect) -> Self {
        self.dialect = Some(dialect);
        self
    }

    /// Overrides the statement dispatcher used to bind open [`SqlStatement`] values.
    #[must_use]
    pub fn with_dispatcher(
        mut self,
        dispatcher: &'a ScopedStatementDispatcher<BindDispatchContext, Bound>,
    ) -> Self {
        self.dispatcher = Some(dispatcher);
        self
    }

    /// Overrides the expression dispatcher used to bind open [`brew_parser::ParsedExpression`] nodes.
    #[must_use]
    pub fn with_expr_dispatcher(mut self, expr_dispatcher: &'a ExprBinderDispatcher) -> Self {
        self.expr_dispatcher = Some(expr_dispatcher);
        self
    }

    /// Controls whether Parquet scans may bind from file outlines before mirrors are constructed.
    #[must_use]
    pub fn with_outlined(mut self, outlined: bool) -> Self {
        self.outlined = outlined;
        self
    }

    /// Attaches a [`brew_storage::TableResolver`] for bind-time statistics and storage capability
    /// lookup.
    #[must_use]
    pub fn with_table_resolver<T: std::fmt::Debug + Send + Sync>(mut self, resolver: &'a T) -> Self
    where
        for<'s> &'s T: brew_storage::TableResolver<'s>,
    {
        self.table_lookup = Some(resolver);
        self
    }

    /// Function snapshot used by statements bound against this context.
    #[must_use]
    pub fn functions(&self) -> &FunctionView {
        static EMPTY: std::sync::OnceLock<FunctionView> = std::sync::OnceLock::new();
        self.functions.as_ref().unwrap_or_else(|| EMPTY.get_or_init(Default::default))
    }

    /// SQL dialect used for statements and stored expressions.
    #[must_use]
    pub fn dialect(&self) -> &'a dyn SqlDialect {
        self.dialect.unwrap_or_else(|| default_dialect())
    }

    fn statement_dispatcher(&self) -> &ScopedStatementDispatcher<BindDispatchContext, Bound> {
        self.dispatcher.unwrap_or_else(|| default_statement_dispatcher())
    }

    pub(super) fn expr_dispatcher(&self) -> &'a ExprBinderDispatcher {
        self.expr_dispatcher.unwrap_or_else(|| default_expr_dispatcher())
    }

    pub(super) fn table_storage(&self, name: &QualifiedName) -> Option<&dyn TableStorage> {
        self.table_lookup?.lookup(name)
    }
}

/// Unified binder facade operating strictly against a [`BindContext`].
#[derive(Debug, Clone, Copy)]
pub struct StatementBinder<'a> {
    context: &'a BindContext<'a>,
}

impl<'a> StatementBinder<'a> {
    /// Creates a statement binder over `context`.
    #[must_use]
    pub fn new(context: &'a BindContext<'a>) -> Self {
        Self { context }
    }

    /// Returns the underlying bind environment.
    #[must_use]
    pub fn context(&self) -> &'a BindContext<'a> {
        self.context
    }

    /// Binds one open [`SqlStatement`] through the context's statement dispatcher.
    ///
    /// # Errors
    ///
    /// Returns any binding error or `NotImplemented` if no statement handler is registered.
    pub fn bind_statement(
        &self,
        stmt: &dyn SqlStatement,
        parameters: &Parameters,
    ) -> Result<Bound> {
        let mut ctx = StatementContext::new(self.context, parameters);
        bind_statement_with_visitor(stmt, &mut ctx, Some(self.context.statement_dispatcher()))
    }

    /// Parses one SQL statement using the context's [`SqlDialect`] and binds it.
    ///
    /// # Errors
    ///
    /// Returns a parse error if SQL parsing fails, a binder error if the script is empty, or
    /// `NotImplemented` if more than one statement is present.
    pub fn bind_sql(&self, sql: &str, parameters: &Parameters) -> Result<Bound> {
        let parsed = self.context.dialect().parse_statements(sql, ParseMode::Strict)?;
        match parsed.statements.as_slice() {
            [] => Err(Error::binder("no statement to bind")),
            [only] => self.bind_statement(only.as_ref(), parameters),
            _ => Err(Error::not_implemented("a script of more than one statement")),
        }
    }

    /// Binds a single query [`Ast`] directly into a validated logical [`Plan`].
    ///
    /// # Errors
    ///
    /// Returns a binder error if `ast` is not a single query or if binding/validation fails.
    pub fn bind_query(&self, ast: &Ast, parameters: &Parameters) -> Result<Plan> {
        let query = match ast.statements.as_slice() {
            [ast::Statement::Query(query)] => *query,
            [] => return Err(Error::binder("no statement to bind")),
            [_] => return Err(Error::not_implemented("a statement that is not a query")),
            _ => return Err(Error::not_implemented("a script of more than one statement")),
        };
        let ctx = StatementContext::new(self.context, parameters);
        let mut binder = Binder::for_query(&ctx);
        let (root, _) = binder.bind_query(ast, query)?;
        let mut plan = binder.into_plan();
        plan.set_root(root);
        plan.validate()?;
        Ok(plan)
    }
}
