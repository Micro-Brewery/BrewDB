//! Open, DuckDB-style [`SqlStatement`] abstraction over compact arena-backed AST payloads.
//!
//! Instead of forcing every downstream layer (binder, catalog, engine, extensions) to switch on a
//! closed monolithic `enum Statement`, each SQL statement kind is an independent concrete type
//! implementing [`SqlStatement`]. Statements carry [`StatementProperties`] (read-only, catalog
//! mutation, transaction requirements, streaming eligibility) and retain compact arena-backed
//! query/expression pools internally to preserve front-end parsing throughput.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use brew_common::{Error, Result, Span};

use crate::ast::{
    AlterRef, Ast, AttachRef, CopyToRef, CreateTableRef, CreateViewRef, DropTableRef, IndexRef,
    InsertRef, MacroRef, NONE, QueryRef, SchemaRef, SequenceRef, SettingRef, Slice, Statement,
    Transaction, TriggerRef, TypeRef, VacuumRef,
};

/// High-level statement classification open to dialect and extension statements via [`Self::Custom`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StatementKind {
    /// Query (`SELECT`, `VALUES`, set operations, CTEs).
    Select,
    /// `INSERT INTO`.
    Insert,
    /// `UPDATE`.
    Update,
    /// `DELETE` / `TRUNCATE`.
    Delete,
    /// `CREATE TABLE` / `CREATE VIEW` / `CREATE SCHEMA` / `CREATE SEQUENCE` / `CREATE TYPE` / `CREATE TRIGGER` / `CREATE MACRO` / `CREATE INDEX`.
    Create,
    /// `DROP ...`.
    Drop,
    /// `ALTER ...`.
    Alter,
    /// `COPY ... TO / FROM`.
    Copy,
    /// `ATTACH`.
    Attach,
    /// `DETACH`.
    Detach,
    /// `BEGIN` / `COMMIT` / `ROLLBACK` / `SAVEPOINT`.
    Transaction,
    /// `SET`.
    Set,
    /// `RESET`.
    Reset,
    /// `EXPLAIN`.
    Explain,
    /// `PREPARE`.
    Prepare,
    /// `EXECUTE`.
    Execute,
    /// `DEALLOCATE`.
    Deallocate,
    /// `CHECKPOINT`.
    Checkpoint,
    /// `VACUUM` / `ANALYZE`.
    Vacuum,
    /// Open extension or dialect-specific statement kind (for example `"create_secret"`, `"merge"`).
    Custom(&'static str),
}

/// Execution and transaction metadata declared by every [`SqlStatement`] (aligned with DuckDB's
/// `StatementProperties`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatementProperties {
    /// Whether executing this statement returns a tabular result set.
    pub returns_rows: bool,
    /// Whether this statement mutates table data.
    pub modifies_data: bool,
    /// Whether this statement mutates catalog metadata.
    pub modifies_catalog: bool,
    /// Whether this statement requires an active non-aborted transaction.
    pub requires_valid_transaction: bool,
    /// Whether results may be streamed lazily chunk-by-chunk.
    pub allow_stream_result: bool,
}

impl StatementProperties {
    /// Properties for a read-only query statement.
    #[must_use]
    pub const fn query() -> Self {
        Self {
            returns_rows: true,
            modifies_data: false,
            modifies_catalog: false,
            requires_valid_transaction: true,
            allow_stream_result: true,
        }
    }

    /// Properties for a DML write statement (`INSERT`, `UPDATE`, `DELETE`).
    #[must_use]
    pub const fn dml() -> Self {
        Self {
            returns_rows: false,
            modifies_data: true,
            modifies_catalog: false,
            requires_valid_transaction: true,
            allow_stream_result: false,
        }
    }

    /// Properties for a DDL statement modifying catalog metadata.
    #[must_use]
    pub const fn ddl() -> Self {
        Self {
            returns_rows: false,
            modifies_data: false,
            modifies_catalog: true,
            requires_valid_transaction: true,
            allow_stream_result: false,
        }
    }

    /// Properties for a session or transaction control statement (`SET`, `RESET`, `BEGIN`, `ROLLBACK`).
    #[must_use]
    pub const fn session_control() -> Self {
        Self {
            returns_rows: false,
            modifies_data: false,
            modifies_catalog: false,
            requires_valid_transaction: false,
            allow_stream_result: false,
        }
    }

    /// Returns `true` if the statement mutates neither table rows nor catalog metadata.
    #[must_use]
    pub const fn is_read_only(self) -> bool {
        !self.modifies_data && !self.modifies_catalog
    }
}

/// Open contract implemented by every parsed SQL statement across all dialects and extensions.
pub trait SqlStatement: Any + Debug + Send + Sync {
    /// Statement category.
    fn kind(&self) -> StatementKind;

    /// Byte span in the original SQL text.
    fn span(&self) -> Span;

    /// Execution and transactional properties.
    fn properties(&self) -> StatementProperties;

    /// Original source text this statement was parsed from.
    fn source_text(&self) -> &str;

    /// Clones this statement behind an owned trait object.
    fn clone_statement(&self) -> Box<dyn SqlStatement>;

    /// Formats this statement back into canonical SQL text.
    fn deparse(&self) -> String;

    /// Returns the shared compact AST arena backing this statement, if any.
    ///
    /// Built-in dialect statements share their arena without copying; custom extension statements
    /// may return `None`.
    fn ast(&self) -> Option<&Ast> {
        None
    }

    /// Returns the parameter placeholder names referenced by this statement, in written order.
    fn parameters(&self) -> Vec<&str> {
        self.ast().map_or_else(Vec::new, Ast::parameters)
    }
}

impl dyn SqlStatement {
    /// Returns `true` if this statement has concrete type `T`.
    #[must_use]
    pub fn is<T: SqlStatement>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Downcasts this statement to concrete type `T`.
    #[must_use]
    pub fn downcast_ref<T: SqlStatement>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

impl Clone for Box<dyn SqlStatement> {
    fn clone(&self) -> Self {
        self.clone_statement()
    }
}

/// Type-indexed extensible statement handler contract used by binders and command executors to
/// dispatch [`SqlStatement`] implementations without a closed monolithic `match`.
pub trait StatementHandler<Ctx, Out>: Debug + Send + Sync {
    /// Handles a statement dynamically, downcasting to its concrete type internally.
    ///
    /// # Errors
    /// Returns an error if handling fails or the statement type does not match.
    fn handle(&self, stmt: &dyn SqlStatement, ctx: &mut Ctx) -> Result<Out>;
}

/// Extensible registry dispatching [`SqlStatement`] values by concrete [`TypeId`].
pub struct StatementDispatcher<Ctx, Out> {
    handlers: HashMap<TypeId, Arc<dyn StatementHandler<Ctx, Out>>>,
}

impl<Ctx, Out> Debug for StatementDispatcher<Ctx, Out> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementDispatcher").field("count", &self.handlers.len()).finish()
    }
}

impl<Ctx, Out> Default for StatementDispatcher<Ctx, Out> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Ctx, Out> StatementDispatcher<Ctx, Out> {
    /// Creates an empty statement dispatcher.
    #[must_use]
    pub fn new() -> Self {
        Self { handlers: HashMap::new() }
    }

    /// Registers a handler for concrete statement type `T`.
    pub fn register<T: SqlStatement>(&mut self, handler: Arc<dyn StatementHandler<Ctx, Out>>) {
        self.handlers.insert(TypeId::of::<T>(), handler);
    }

    /// Dispatches `stmt` to the handler registered for its concrete type.
    ///
    /// # Errors
    /// Returns `NotImplemented` if no handler is registered for `stmt`'s concrete type.
    pub fn dispatch(&self, stmt: &dyn SqlStatement, ctx: &mut Ctx) -> Result<Out> {
        let type_id = (stmt as &dyn Any).type_id();
        let handler = self.handlers.get(&type_id).ok_or_else(|| {
            Error::not_implemented(format!(
                "no statement handler registered for {:?}",
                stmt.kind()
            ))
        })?;
        handler.handle(stmt, ctx)
    }
}

/// Lifetime-indexed context marker for [`ScopedStatementDispatcher`], allowing a `'static`
/// dispatcher registry (such as the binder's default statement registry) to accept borrowed
/// per-call contexts without allocating.
pub trait DispatchContext: 'static {
    /// Borrowed per-call context type passed into each handler.
    type Input<'a>;
}

/// Extensible statement handler accepting a borrowed per-call [`DispatchContext::Input`].
pub trait ScopedStatementHandler<C: DispatchContext, Out>: Debug + Send + Sync {
    /// Handles a statement dynamically, downcasting to its concrete type internally.
    ///
    /// # Errors
    /// Returns an error if handling fails or the statement type does not match.
    fn handle(&self, stmt: &dyn SqlStatement, ctx: &mut C::Input<'_>) -> Result<Out>;
}

/// `'static` type-indexed registry dispatching [`SqlStatement`] values with a borrowed per-call
/// context.
pub struct ScopedStatementDispatcher<C: DispatchContext, Out> {
    handlers: HashMap<TypeId, Arc<dyn ScopedStatementHandler<C, Out>>>,
}

impl<C: DispatchContext, Out> Debug for ScopedStatementDispatcher<C, Out> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopedStatementDispatcher")
            .field("count", &self.handlers.len())
            .finish()
    }
}

impl<C: DispatchContext, Out> Default for ScopedStatementDispatcher<C, Out> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: DispatchContext, Out> Clone for ScopedStatementDispatcher<C, Out> {
    fn clone(&self) -> Self {
        Self { handlers: self.handlers.clone() }
    }
}

impl<C: DispatchContext, Out> ScopedStatementDispatcher<C, Out> {
    /// Creates an empty scoped statement dispatcher.
    #[must_use]
    pub fn new() -> Self {
        Self { handlers: HashMap::new() }
    }

    /// Registers a handler for concrete statement type `T`.
    pub fn register<T: SqlStatement>(
        &mut self,
        handler: Arc<dyn ScopedStatementHandler<C, Out>>,
    ) {
        self.handlers.insert(TypeId::of::<T>(), handler);
    }

    /// Returns `true` if a handler is registered for `stmt`'s concrete type.
    #[must_use]
    pub fn supports(&self, stmt: &dyn SqlStatement) -> bool {
        self.handlers.contains_key(&(stmt as &dyn Any).type_id())
    }

    /// Dispatches `stmt` to the handler registered for its concrete type.
    ///
    /// # Errors
    /// Returns `NotImplemented` if no handler is registered for `stmt`'s concrete type.
    pub fn dispatch(&self, stmt: &dyn SqlStatement, ctx: &mut C::Input<'_>) -> Result<Out> {
        let type_id = (stmt as &dyn Any).type_id();
        let handler = self.handlers.get(&type_id).ok_or_else(|| {
            Error::not_implemented(format!(
                "no statement handler registered for {:?}",
                stmt.kind()
            ))
        })?;
        handler.handle(stmt, ctx)
    }
}

macro_rules! define_arena_statement {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            field: $field:ident : $fty:ty,
            kind: $kind:expr,
            props: $props:expr,
            span: |$s_self:ident| $span_expr:expr,
            deparse: |$d_self:ident| $deparse_expr:expr $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone)]
        pub struct $name {
            /// Backing compact arena shared by expressions and subqueries inside this statement.
            pub ast: Arc<Ast>,
            /// Typed reference into [`Self::ast`].
            pub $field: $fty,
        }

        impl SqlStatement for $name {
            fn kind(&self) -> StatementKind {
                $kind
            }

            fn span(&self) -> Span {
                let $s_self = self;
                $span_expr
            }

            fn properties(&self) -> StatementProperties {
                $props
            }

            fn source_text(&self) -> &str {
                &self.ast.source
            }

            fn clone_statement(&self) -> Box<dyn SqlStatement> {
                Box::new(self.clone())
            }

            fn deparse(&self) -> String {
                let $d_self = self;
                $deparse_expr
            }

            fn ast(&self) -> Option<&Ast> {
                Some(&self.ast)
            }
        }
    };
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            field: $field:ident : $fty:ty,
            kind: $kind:expr,
            props_fn: |$p_self:ident| $props_expr:expr,
            span: |$s_self:ident| $span_expr:expr,
            deparse: |$d_self:ident| $deparse_expr:expr $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone)]
        pub struct $name {
            /// Backing compact arena shared by expressions and subqueries inside this statement.
            pub ast: Arc<Ast>,
            /// Typed reference into [`Self::ast`].
            pub $field: $fty,
        }

        impl SqlStatement for $name {
            fn kind(&self) -> StatementKind {
                $kind
            }

            fn span(&self) -> Span {
                let $s_self = self;
                $span_expr
            }

            fn properties(&self) -> StatementProperties {
                let $p_self = self;
                $props_expr
            }

            fn source_text(&self) -> &str {
                &self.ast.source
            }

            fn clone_statement(&self) -> Box<dyn SqlStatement> {
                Box::new(self.clone())
            }

            fn deparse(&self) -> String {
                let $d_self = self;
                $deparse_expr
            }

            fn ast(&self) -> Option<&Ast> {
                Some(&self.ast)
            }
        }
    };
}

fn full_source_span(ast: &Ast) -> Span {
    let end = u32::try_from(ast.source.len()).unwrap_or(u32::MAX);
    Span::new(0, end)
}

define_arena_statement! {
    /// A `SELECT`, `VALUES`, or set-operation query statement.
    pub struct SelectStatement {
        field: query: QueryRef,
        kind: StatementKind::Select,
        props: StatementProperties::query(),
        span: |s| s.ast.query_span(s.query),
        deparse: |s| crate::deparse::query(&s.ast, s.query),
    }
}

define_arena_statement! {
    /// An `INSERT INTO` statement.
    pub struct InsertStatement {
        field: insert: InsertRef,
        kind: StatementKind::Insert,
        props_fn: |s| StatementProperties {
            returns_rows: s.has_returning(),
            ..StatementProperties::dml()
        },
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// An `UPDATE` statement.
    pub struct UpdateStatement {
        field: update: InsertRef,
        kind: StatementKind::Update,
        props_fn: |s| StatementProperties {
            returns_rows: s.has_returning(),
            ..StatementProperties::dml()
        },
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `DELETE` or `TRUNCATE` statement.
    pub struct DeleteStatement {
        field: delete: InsertRef,
        kind: StatementKind::Delete,
        props_fn: |s| StatementProperties {
            returns_rows: s.has_returning(),
            ..StatementProperties::dml()
        },
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

impl InsertStatement {
    /// Returns `true` if this `INSERT` carries a `RETURNING` clause.
    #[must_use]
    pub fn has_returning(&self) -> bool {
        self.ast.inserts[self.insert as usize].returning.is_some()
    }
}

impl UpdateStatement {
    /// Returns `true` if this `UPDATE` carries a `RETURNING` clause.
    #[must_use]
    pub fn has_returning(&self) -> bool {
        self.ast.inserts[self.update as usize].returning.is_some()
    }
}

impl DeleteStatement {
    /// Returns `true` if this `DELETE` carries a `RETURNING` clause.
    #[must_use]
    pub fn has_returning(&self) -> bool {
        self.ast.inserts[self.delete as usize].returning.is_some()
    }

    /// Returns the `TRUNCATE` options if this delete originated from a `TRUNCATE` statement.
    #[must_use]
    pub fn truncate_options(&self) -> Option<crate::ast::Truncate> {
        self.ast.inserts[self.delete as usize].truncate
    }
}

define_arena_statement! {
    /// A `CREATE TABLE` statement.
    pub struct CreateTableStatement {
        field: create_table: CreateTableRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE VIEW` statement.
    pub struct CreateViewStatement {
        field: create_view: CreateViewRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `DROP TABLE` or `DROP VIEW` statement.
    pub struct DropStatement {
        field: drop_table: DropTableRef,
        kind: StatementKind::Drop,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE SCHEMA` or `DROP SCHEMA` statement.
    pub struct SchemaStatement {
        field: schema: SchemaRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE SEQUENCE` or `DROP SEQUENCE` statement.
    pub struct SequenceStatement {
        field: sequence: SequenceRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE TYPE` or `DROP TYPE` statement.
    pub struct TypeStatement {
        field: user_type: TypeRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE TRIGGER` or `DROP TRIGGER` statement.
    pub struct TriggerStatement {
        field: trigger: TriggerRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE/DROP MACRO` or `CREATE/DROP FUNCTION` statement.
    pub struct MacroStatement {
        field: macro_def: MacroRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// An `ALTER TABLE` or `ALTER VIEW` statement.
    pub struct AlterStatement {
        field: alter: AlterRef,
        kind: StatementKind::Alter,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `CREATE INDEX` or `DROP INDEX` statement.
    pub struct IndexStatement {
        field: index: IndexRef,
        kind: StatementKind::Create,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `SET` statement.
    pub struct SetStatement {
        field: setting: SettingRef,
        kind: StatementKind::Set,
        props: StatementProperties::session_control(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `RESET` statement.
    pub struct ResetStatement {
        field: setting: SettingRef,
        kind: StatementKind::Reset,
        props: StatementProperties::session_control(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// An `ATTACH` statement.
    pub struct AttachStatement {
        field: attach: AttachRef,
        kind: StatementKind::Attach,
        props: StatementProperties::ddl(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `COPY ... TO` statement.
    pub struct CopyStatement {
        field: copy_to: CopyToRef,
        kind: StatementKind::Copy,
        props: StatementProperties {
            returns_rows: true,
            modifies_data: false,
            modifies_catalog: false,
            requires_valid_transaction: true,
            allow_stream_result: false,
        },
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

define_arena_statement! {
    /// A `VACUUM` or `ANALYZE` maintenance statement.
    pub struct VacuumStatement {
        field: vacuum: VacuumRef,
        kind: StatementKind::Vacuum,
        props: StatementProperties::dml(),
        span: |s| full_source_span(&s.ast),
        deparse: |s| crate::deparse::prepared(&s.ast, &s.ast.source),
    }
}

/// A `CHECKPOINT` or `FORCE CHECKPOINT` statement.
#[derive(Debug, Clone)]
pub struct CheckpointStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Optional target database name (`None` means the default attached database).
    pub database: Option<String>,
}

impl SqlStatement for CheckpointStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Checkpoint
    }

    fn span(&self) -> Span {
        full_source_span(&self.ast)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::dml()
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// A `DETACH` statement.
#[derive(Debug, Clone)]
pub struct DetachStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Target database name to detach.
    pub name: String,
    /// Whether `IF EXISTS` was specified.
    pub if_exists: bool,
}

impl SqlStatement for DetachStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Detach
    }

    fn span(&self) -> Span {
        full_source_span(&self.ast)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::ddl()
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// A `BEGIN`, `COMMIT`, or `ROLLBACK` transaction control statement.
#[derive(Debug, Clone)]
pub struct TransactionStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Transaction operation.
    pub action: Transaction,
}

impl SqlStatement for TransactionStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Transaction
    }

    fn span(&self) -> Span {
        full_source_span(&self.ast)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::session_control()
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// An `EXPLAIN` statement.
#[derive(Debug, Clone)]
pub struct ExplainStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Explained query root in [`Self::ast`].
    pub query: QueryRef,
    /// Whether `ANALYZE` executes the query and reports runtime metrics.
    pub analyze: bool,
    /// Whether `STATISTICS` prints planner statistics.
    pub statistics: bool,
    /// Whether `CODEGEN` prints compiled backend IR / refusal diagnostics.
    pub codegen: bool,
    /// Optional PostgreSQL utility option slice in [`Self::ast`].
    pub options: Slice,
}

impl SqlStatement for ExplainStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Explain
    }

    fn span(&self) -> Span {
        self.ast.query_span(self.query)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties {
            returns_rows: true,
            modifies_data: self.analyze,
            modifies_catalog: false,
            requires_valid_transaction: true,
            allow_stream_result: false,
        }
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// A `PREPARE name AS sql` statement.
#[derive(Debug, Clone)]
pub struct PrepareStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Prepared statement name.
    pub name: String,
    /// Statement text to parse and bind when prepared.
    pub text: String,
}

impl SqlStatement for PrepareStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Prepare
    }

    fn span(&self) -> Span {
        full_source_span(&self.ast)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::session_control()
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// An `EXECUTE name(args...)` statement.
#[derive(Debug, Clone)]
pub struct ExecuteStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Target prepared statement name.
    pub name: String,
    /// Optional parameter-values query (`NONE` when no arguments were provided).
    pub values: QueryRef,
}

impl SqlStatement for ExecuteStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Execute
    }

    fn span(&self) -> Span {
        full_source_span(&self.ast)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::query()
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// A `DEALLOCATE name` statement.
#[derive(Debug, Clone)]
pub struct DeallocateStatement {
    /// Backing parsed AST.
    pub ast: Arc<Ast>,
    /// Prepared statement name to release.
    pub name: String,
}

impl SqlStatement for DeallocateStatement {
    fn kind(&self) -> StatementKind {
        StatementKind::Deallocate
    }

    fn span(&self) -> Span {
        full_source_span(&self.ast)
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::session_control()
    }

    fn source_text(&self) -> &str {
        &self.ast.source
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        crate::deparse::prepared(&self.ast, &self.ast.source)
    }

    fn ast(&self) -> Option<&Ast> {
        Some(&self.ast)
    }
}

/// Converts a parsed [`Ast`] into open [`SqlStatement`] trait objects without copying the internal
/// expression and query pools.
#[must_use]
pub fn from_ast(ast: Ast) -> Vec<Box<dyn SqlStatement>> {
    from_arc_ast(Arc::new(ast))
}

/// Converts a shared [`Arc<Ast>`] into open [`SqlStatement`] trait objects without copying the
/// internal expression and query pools.
#[must_use]
pub fn from_arc_ast(ast: Arc<Ast>) -> Vec<Box<dyn SqlStatement>> {
    let mut out: Vec<Box<dyn SqlStatement>> = Vec::with_capacity(ast.statements.len());
    for &stmt in &ast.statements {
        let boxed: Box<dyn SqlStatement> = match stmt {
            Statement::Query(query) => Box::new(SelectStatement { ast: ast.clone(), query }),
            Statement::CreateTable(create_table) => {
                Box::new(CreateTableStatement { ast: ast.clone(), create_table })
            }
            Statement::CreateView(create_view) => {
                Box::new(CreateViewStatement { ast: ast.clone(), create_view })
            }
            Statement::DropTable(drop_table) => {
                Box::new(DropStatement { ast: ast.clone(), drop_table })
            }
            Statement::Schema(schema) => Box::new(SchemaStatement { ast: ast.clone(), schema }),
            Statement::Sequence(sequence) => {
                Box::new(SequenceStatement { ast: ast.clone(), sequence })
            }
            Statement::Type(user_type) => Box::new(TypeStatement { ast: ast.clone(), user_type }),
            Statement::Trigger(trigger) => Box::new(TriggerStatement { ast: ast.clone(), trigger }),
            Statement::Macro(macro_def) => {
                Box::new(MacroStatement { ast: ast.clone(), macro_def })
            }
            Statement::Alter(alter) => Box::new(AlterStatement { ast: ast.clone(), alter }),
            Statement::Index(index) => Box::new(IndexStatement { ast: ast.clone(), index }),
            Statement::Insert(insert) => Box::new(InsertStatement { ast: ast.clone(), insert }),
            Statement::Update(update) => Box::new(UpdateStatement { ast: ast.clone(), update }),
            Statement::Delete(delete) => Box::new(DeleteStatement { ast: ast.clone(), delete }),
            Statement::Set(setting) => Box::new(SetStatement { ast: ast.clone(), setting }),
            Statement::Reset(setting) => Box::new(ResetStatement { ast: ast.clone(), setting }),
            Statement::Checkpoint(db) => Box::new(CheckpointStatement {
                database: (db != NONE).then(|| ast.string(db).to_owned()),
                ast: ast.clone(),
            }),
            Statement::Attach(attach) => Box::new(AttachStatement { ast: ast.clone(), attach }),
            Statement::Detach { name, if_exists } => Box::new(DetachStatement {
                name: ast.string(name).to_owned(),
                if_exists,
                ast: ast.clone(),
            }),
            Statement::Transaction(action) => {
                Box::new(TransactionStatement { ast: ast.clone(), action })
            }
            Statement::Explain { query, analyze, statistics, codegen, options } => {
                Box::new(ExplainStatement {
                    ast: ast.clone(),
                    query,
                    analyze,
                    statistics,
                    codegen,
                    options,
                })
            }
            Statement::CopyTo(copy_to) => Box::new(CopyStatement { ast: ast.clone(), copy_to }),
            Statement::Prepare { name, text } => Box::new(PrepareStatement {
                name: ast.string(name).to_owned(),
                text: ast.string(text).to_owned(),
                ast: ast.clone(),
            }),
            Statement::Execute { name, values } => Box::new(ExecuteStatement {
                name: ast.string(name).to_owned(),
                values,
                ast: ast.clone(),
            }),
            Statement::Deallocate(name) => Box::new(DeallocateStatement {
                name: ast.string(name).to_owned(),
                ast: ast.clone(),
            }),
            Statement::Vacuum(vacuum) => Box::new(VacuumStatement { ast: ast.clone(), vacuum }),
        };
        out.push(boxed);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct SelectKindHandler;

    impl StatementHandler<Vec<StatementKind>, &'static str> for SelectKindHandler {
        fn handle(
            &self,
            stmt: &dyn SqlStatement,
            ctx: &mut Vec<StatementKind>,
        ) -> Result<&'static str> {
            let select = stmt
                .downcast_ref::<SelectStatement>()
                .ok_or_else(|| Error::internal("expected SelectStatement"))?;
            ctx.push(select.kind());
            Ok("select")
        }
    }

    #[test]
    fn converts_ast_into_typed_sql_statements_with_properties() {
        let mut ast = Ast::default();
        ast.source = Arc::from("SELECT 1; CREATE TABLE t (a INT); SET threads = 4;");
        ast.statements.push(Statement::Query(0));
        ast.statements.push(Statement::CreateTable(0));
        ast.statements.push(Statement::Set(0));
        let stmts = from_ast(ast);
        assert_eq!(stmts.len(), 3);

        assert_eq!(stmts[0].kind(), StatementKind::Select);
        assert!(stmts[0].properties().returns_rows);
        assert!(stmts[0].properties().is_read_only());
        assert!(stmts[0].is::<SelectStatement>());

        assert_eq!(stmts[1].kind(), StatementKind::Create);
        assert!(stmts[1].properties().modifies_catalog);
        assert!(stmts[1].is::<CreateTableStatement>());

        assert_eq!(stmts[2].kind(), StatementKind::Set);
        assert!(!stmts[2].properties().requires_valid_transaction);
        assert!(stmts[2].is::<SetStatement>());

        let mut dispatcher = StatementDispatcher::new();
        dispatcher.register::<SelectStatement>(Arc::new(SelectKindHandler));
        let mut seen = Vec::new();
        assert_eq!(dispatcher.dispatch(stmts[0].as_ref(), &mut seen).expect("dispatch"), "select");
        assert_eq!(seen, vec![StatementKind::Select]);
    }
}
