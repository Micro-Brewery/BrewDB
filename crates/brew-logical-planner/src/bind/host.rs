//! Abstract bind-time environment contract ([`BindContext`]), default borrowed implementation
//! ([`BindEnv`]), and unified [`StatementBinder`] entry point.
//!
//! Decouples SQL binding from concrete database/engine structs by exposing every read-only
//! dependency of the binder layer — catalog, session, scalar/aggregate/window [`FunctionView`],
//! [`TableFunctionView`], [`SqlDialect`], and [`ScopedStatementDispatcher`] — behind one cohesive
//! trait boundary.

use std::fmt::Debug;
use std::sync::Arc;

use brew_catalog::Catalog;
use brew_common::{Error, Result, Session};
use brew_common::session::IdentifierCase;
use brew_expr::function::FunctionView;
use brew_storage::format::FormatInspector;
use brew_storage::table_function::{ReplacementScan, TableFunctionView};
use brew_parser::ast::{self, Ast};
use brew_parser::dialect::{LexToken, ParseMode, SqlDialect};
use brew_parser::statement::{ScopedStatementDispatcher, SqlStatement};

use crate::bind::binder::Binder;
use crate::bind::expr_dispatcher::{ExprBinderDispatcher, default_expr_dispatcher};
use crate::bind::parameters::{BindingContext, Parameters};
use crate::bind::statement::{
    BindDispatchContext, BindRequest, Bound, bind_statement_with_visitor,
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
        brew_storage::format::register_default_format_inspector(Arc::new(
            brew_formats::DefaultFormatInspector,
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

/// Returns the registered process-wide default [`FormatInspector`].
#[must_use]
pub fn default_format_inspector() -> &'static dyn FormatInspector {
    #[cfg(test)]
    ensure_test_defaults();
    brew_storage::format::default_format_inspector()
}

/// Parses SQL text using the active default [`SqlDialect`].
pub(crate) fn parse_sql(sql: &str) -> Result<Ast> {
    Ok(default_dialect().parse(sql, ParseMode::Strict)?.ast)
}

/// Parses SQL text with an explicit identifier case using the active default [`SqlDialect`].
pub(crate) fn parse_sql_with_case(sql: &str, case: IdentifierCase) -> Result<Ast> {
    Ok(default_dialect().parse_with_case(sql, ParseMode::Strict, case)?.ast)
}

/// Tokenizes SQL text using the active default [`SqlDialect`].
pub(crate) fn tokenize_sql(sql: &str) -> Result<Vec<LexToken>> {
    default_dialect().tokenize(sql)
}

/// Read-only bind-time environment required by SQL name, type, and overload resolution.
///
/// Implementations supply read-only snapshots of catalog metadata, function and table-function
/// registries, active session settings, SQL dialect parsing, and statement dispatch without
/// coupling the binder to engine internals.
pub trait BindContext: Debug + Send + Sync {
    /// Catalog snapshot used for table, view, schema, macro, type, and sequence resolution.
    fn catalog(&self) -> &Catalog;

    /// Active session settings and language semantics.
    fn session(&self) -> &Session;

    /// Lock-free snapshot of registered scalar, aggregate, and window functions.
    fn functions(&self) -> FunctionView;

    /// Lock-free snapshot of registered table functions and external format readers.
    fn table_functions(&self) -> TableFunctionView {
        brew_functions::builtin_table_function_view()
    }

    /// Registered replacement-scan hooks mapping unresolved table names to table functions.
    fn replacement_scans(&self) -> Vec<Arc<dyn ReplacementScan>> {
        Vec::new()
    }

    /// SQL dialect parser used for raw SQL text, view definitions, and macro bodies.
    fn dialect(&self) -> &dyn SqlDialect {
        default_dialect()
    }

    /// External format inspector used for bind-time Parquet, CSV, Hive, and JSON schema discovery.
    fn format_inspector(&self) -> &dyn FormatInspector {
        default_format_inspector()
    }

    /// Extensible statement dispatcher mapping open [`SqlStatement`] nodes to [`Bound`].
    fn statement_dispatcher(&self) -> &ScopedStatementDispatcher<BindDispatchContext, Bound> {
        default_statement_dispatcher()
    }

    /// Extensible expression dispatcher mapping open [`brew_parser::ParsedExpression`] nodes
    /// to bound expressions.
    fn expr_dispatcher(&self) -> &ExprBinderDispatcher {
        default_expr_dispatcher()
    }

    /// Whether Parquet scans may bind from file outlines before native mirrors are built.
    fn outlined(&self) -> bool {
        false
    }

    /// Optional bind-time lookup for a table's [`brew_storage::engine::TableStorage`] used to
    /// attach table statistics and inspect storage capabilities (such as masked deletes).
    fn table_storage(
        &self,
        _catalog: &str,
        _schema: &str,
        _table: &str,
    ) -> Option<&dyn brew_storage::engine::TableStorage> {
        None
    }
}

/// Zero-overhead borrowed [`BindContext`] bundling a catalog, session, and optional registry,
/// dialect, or dispatcher overrides.
#[derive(Debug)]
pub struct BindEnv<'a> {
    catalog: &'a Catalog,
    session: &'a Session,
    functions: FunctionView,
    table_functions: TableFunctionView,
    replacement_scans: Vec<Arc<dyn ReplacementScan>>,
    dialect: Option<&'a dyn SqlDialect>,
    dispatcher: Option<&'a ScopedStatementDispatcher<BindDispatchContext, Bound>>,
    expr_dispatcher: Option<&'a ExprBinderDispatcher>,
    outlined: bool,
    table_resolver: Option<&'a dyn brew_storage::TableResolver<'a>>,
}

impl<'a> BindEnv<'a> {
    /// Creates a bind environment backed by `catalog` and `session` with built-in table functions
    /// and an empty exact-function view (call [`Self::with_functions`] to attach an instance's
    /// [`FunctionView`]).
    #[must_use]
    pub fn new(catalog: &'a Catalog, session: &'a Session) -> Self {
        Self {
            catalog,
            session,
            functions: FunctionView::default(),
            table_functions: brew_functions::builtin_table_function_view(),
            replacement_scans: Vec::new(),
            dialect: None,
            dispatcher: None,
            expr_dispatcher: None,
            outlined: false,
            table_resolver: None,
        }
    }

    /// Attaches an explicit scalar/aggregate/window [`FunctionView`] snapshot.
    #[must_use]
    pub fn with_functions(mut self, functions: FunctionView) -> Self {
        self.functions = functions;
        self
    }

    /// Attaches an explicit [`TableFunctionView`] snapshot.
    #[must_use]
    pub fn with_table_functions(mut self, table_functions: TableFunctionView) -> Self {
        self.table_functions = table_functions;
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
    pub fn with_table_resolver(
        mut self,
        resolver: &'a dyn brew_storage::TableResolver<'a>,
    ) -> Self {
        self.table_resolver = Some(resolver);
        self
    }
}

impl BindContext for BindEnv<'_> {
    fn catalog(&self) -> &Catalog {
        self.catalog
    }

    fn session(&self) -> &Session {
        self.session
    }

    fn functions(&self) -> FunctionView {
        self.functions.clone()
    }

    fn table_functions(&self) -> TableFunctionView {
        self.table_functions.clone()
    }

    fn replacement_scans(&self) -> Vec<Arc<dyn ReplacementScan>> {
        self.replacement_scans.clone()
    }

    fn dialect(&self) -> &dyn SqlDialect {
        match self.dialect {
            Some(dialect) => dialect,
            None => default_dialect(),
        }
    }

    fn statement_dispatcher(&self) -> &ScopedStatementDispatcher<BindDispatchContext, Bound> {
        match self.dispatcher {
            Some(dispatcher) => dispatcher,
            None => default_statement_dispatcher(),
        }
    }

    fn expr_dispatcher(&self) -> &ExprBinderDispatcher {
        match self.expr_dispatcher {
            Some(dispatcher) => dispatcher,
            None => default_expr_dispatcher(),
        }
    }

    fn outlined(&self) -> bool {
        self.outlined
    }

    fn table_storage(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Option<&dyn brew_storage::engine::TableStorage> {
        self.table_resolver.and_then(|resolver| resolver.resolve_table(catalog, schema, table).ok())
    }
}

/// Unified binder facade operating strictly against a [`BindContext`].
#[derive(Debug, Clone, Copy)]
pub struct StatementBinder<'a> {
    context: &'a dyn BindContext,
}

impl<'a> StatementBinder<'a> {
    /// Creates a statement binder over `context`.
    #[must_use]
    pub fn new(context: &'a dyn BindContext) -> Self {
        Self { context }
    }

    /// Returns the underlying bind environment.
    #[must_use]
    pub fn context(&self) -> &'a dyn BindContext {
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
        let context = BindingContext::with_tables(
            parameters,
            self.context.functions(),
            self.context.table_functions(),
        )
        .with_replacement_scans(self.context.replacement_scans())
        .with_expr_dispatcher(self.context.expr_dispatcher())
        .with_bind_context(Some(self.context));
        let mut req = BindRequest {
            catalog: self.context.catalog(),
            parameters: &context,
            session: self.context.session(),
            outlined: self.context.outlined(),
        };
        bind_statement_with_visitor(stmt, &mut req, Some(self.context.statement_dispatcher()))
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
        let context = BindingContext::with_tables(
            parameters,
            self.context.functions(),
            self.context.table_functions(),
        )
        .with_replacement_scans(self.context.replacement_scans())
        .with_expr_dispatcher(self.context.expr_dispatcher())
        .with_bind_context(Some(self.context));
        let mut binder =
            Binder::with_context(self.context.catalog(), &context, self.context.session());
        binder.outlined = self.context.outlined();
        let (root, _) = binder.bind_query(ast, query)?;
        let mut plan = binder.into_plan();
        plan.set_root(root);
        plan.validate()?;
        Ok(plan)
    }
}
