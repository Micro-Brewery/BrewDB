//! SQL table function registration, binding and execution contracts.
//!
//! The binder resolves a declaration once. A bound `TableFunctionStorage`
//! exposes its immutable schema and capabilities before opening a scanner.

mod registry;

pub use registry::{TableDispatch, TableFunctionRegistry, TableFunctionView, TableRegistration};

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use brew_common::{Error, Field, LogicalType, Result, Value};

use brew_storage::engine::{TableStorage, TxnContext};
use brew_storage::table_scanner::{ScanCapabilities, ScanRequest, TableScanner, TableStatistics};

/// Evaluated positional and named arguments supplied to [`TableFunction::bind`].
#[derive(Debug, Clone, Default)]
pub struct TableFunctionArgs {
    /// Positional argument values.
    pub positional: Vec<Value>,
    /// Named keyword argument values (`name => value`).
    pub named: BTreeMap<String, Value>,
}

/// Catalog services available to a reader while resolving named types.
pub trait ReadCatalog: Debug {
    /// # Errors
    /// Reports type names absent from this catalog.
    fn read_type(&self, text: &str) -> Result<LogicalType>;

    /// Reuse the schema of a current catalog mirror before opening a file footer.
    fn mirror_schema(&self, _paths: &[String], _binary_as_string: bool) -> Option<&[Field]> {
        None
    }
}

/// Arguments for binding a relation without opening its scanner.
#[derive(Debug, Clone, Copy)]
pub struct ReadBindArgs<'a> {
    /// Evaluated arguments for the table function.
    pub arguments: &'a TableFunctionArgs,
    pub context: TableFunctionBindContext<'a>,
    /// Destination schema for COPY FROM, when the reader can use type hints.
    pub target: Option<&'a [Field]>,
    /// Normalized SQL options in source order. Direct callers may use `arguments.named`.
    pub options: &'a [(&'static str, Value)],
    /// Session catalog, when invoked from the SQL binder.
    pub catalog: Option<&'a dyn ReadCatalog>,
    /// Allow a lightweight outline for a possible mirror rebind.
    pub outlined: bool,
}

impl<'a> ReadBindArgs<'a> {
    #[must_use]
    pub fn new(arguments: &'a TableFunctionArgs, context: TableFunctionBindContext<'a>) -> Self {
        Self { arguments, context, target: None, options: &[], catalog: None, outlined: false }
    }
}

/// Type and constant value of a COPY option before format-specific validation.
#[derive(Debug, Clone)]
pub struct Written {
    pub ty: LogicalType,
    pub value: Option<Value>,
    /// A deferred expression error for options that require a constant.
    pub failed: Option<Error>,
}

impl Written {
    /// Whether the option was written as a NULL of any type.
    #[must_use]
    pub fn null(&self) -> bool {
        self.value.as_ref().is_some_and(Value::is_null)
    }
}

/// One COPY option with both its original spelling and any folded value.
#[derive(Debug, Clone)]
pub struct WriteOption {
    pub name: String,
    /// A bare option has no value text.
    pub text: Option<String>,
    pub written: Option<Written>,
}

/// Borrowed inputs for validating a COPY TO target before execution.
#[derive(Debug, Clone, Copy)]
pub struct WriteBindArgs<'a> {
    pub path: &'a str,
    /// The format key selected by explicit option or inferred from the path.
    pub format: &'a str,
    /// Query output in column order.
    pub schema: &'a [Field],
    /// Options in source order, including any duplicates.
    pub options: &'a [WriteOption],
    pub context: TableFunctionBindContext<'a>,
}

/// Argument types presented to an extension before evaluation.
#[derive(Debug, Clone, Default)]
pub struct TableFunctionTypes {
    pub positional: Vec<LogicalType>,
    pub named: BTreeMap<String, LogicalType>,
}

/// A fixed output schema and the argument types selected by overload resolution.
/// The binder inserts casts to these types before execution.
#[derive(Debug, Clone)]
pub struct TableFunctionSignature {
    pub arguments: TableFunctionTypes,
    pub fields: Vec<Field>,
}

/// Bind-time context supplied to [`TableFunction::bind_with_context`].
///
/// Carries session settings and an optional caller-supplied opaque host context (for example a
/// catalog snapshot for metadata table functions) without coupling `brew-expr` to higher crates.
#[derive(Debug, Clone, Copy)]
pub struct TableFunctionBindContext<'a> {
    /// Active session state (timezone, search path, settings).
    pub session: &'a brew_common::Session,
    /// Optional opaque host context provided by the caller.
    pub host: Option<&'a (dyn Any + Send + Sync)>,
}

impl<'a> TableFunctionBindContext<'a> {
    /// Creates a bind context carrying only the active session.
    #[must_use]
    pub fn new(session: &'a brew_common::Session) -> Self {
        Self { session, host: None }
    }

    /// Attaches an opaque host reference for metadata-aware table functions.
    #[must_use]
    pub fn with_host(mut self, host: &'a (dyn Any + Send + Sync)) -> Self {
        self.host = Some(host);
        self
    }

    /// Downcasts the attached host context to `T`, if present and matching.
    #[must_use]
    pub fn host<T: Any + Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.host.and_then(|h| h.downcast_ref::<T>())
    }
}

/// Immutable bound state returned by [`TableFunction::bind`] and passed into scan creation.
pub trait TableFunctionBindData: Any + Debug + Send + Sync {
    /// Output columns produced by this table function invocation.
    fn schema(&self) -> &[Field];

    /// A reader that already bound a relation can return it directly. Other extensions
    /// use the default read-only adapter around their bind data and [`TableFunction::create_scanner`].
    fn storage(&self) -> Option<Arc<dyn TableStorage>> {
        None
    }

    /// Resolved inputs retained for plan serialization.
    fn paths(&self) -> Option<&[String]> {
        None
    }

    /// Optional statistics discovered at bind time (for example from Parquet footers).
    fn statistics(&self) -> Option<&dyn TableStatistics> {
        None
    }
}

impl dyn TableFunctionBindData {
    /// Downcasts to a concrete bind data type inside the owning [`TableFunction`].
    #[must_use]
    pub fn downcast_ref<T: TableFunctionBindData>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

/// Contract for any table-valued function or external format reader.
pub trait TableFunction: Debug + Send + Sync {
    /// Canonical lowercase function name.
    fn name(&self) -> &str;

    /// Additional lowercase SQL aliases registered alongside [`Self::name`].
    fn aliases(&self) -> &[&str] {
        &[]
    }

    /// Formats for which this implementation is the default. These keys are
    /// independent of the SQL names and aliases of the function.
    fn format_keys(&self) -> &[&str] {
        &[]
    }

    /// Optional human-readable description exposed to metadata table functions.
    fn description(&self) -> &str {
        ""
    }

    /// Whether scans created by this table function honor column projection pushdown.
    fn supports_projection_pushdown(&self) -> bool {
        false
    }

    /// Whether scans created by this table function honor filter pushdown.
    fn supports_filter_pushdown(&self) -> bool {
        false
    }

    /// Classify a comparison without opening a scanner. Legacy pruning is always advisory.
    fn filter_pushdown(
        &self,
        _test: &brew_common::bounds::Test,
    ) -> brew_storage::table_scanner::FilterPushdown {
        if self.supports_filter_pushdown() {
            brew_storage::table_scanner::FilterPushdown::Inexact
        } else {
            brew_storage::table_scanner::FilterPushdown::Unsupported
        }
    }

    /// Whether a scanner can stop after a specified number of matching rows.
    fn supports_limit_pushdown(&self) -> bool {
        false
    }

    /// Opt into execution-time arguments when types alone determine the schema.
    /// Returning None keeps value-dependent binding, e.g. for file discovery.
    ///
    /// # Errors
    /// Rejects unsupported argument types, names or arity.
    fn signature(&self, _given: &TableFunctionTypes) -> Result<Option<TableFunctionSignature>> {
        Ok(None)
    }

    /// Normalize a constant in the order in which the caller wrote the options.
    ///
    /// # Errors
    /// Returns an error if the value is invalid for this declaration.
    fn normalize_option(
        &self,
        _parameter: crate::table::NamedParameter,
        value: Value,
        _given: &LogicalType,
        _copy: bool,
        _read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Value> {
        Ok(value)
    }

    /// Restore a serialized read from already expanded arguments and settled settings.
    ///
    /// # Errors
    /// Rejects a malformed plan or an implementation without a replay contract.
    fn restore_read(
        self: Arc<Self>,
        _args: &[Value],
        _fields: &[Field],
        _settings: &[(&str, Value)],
        _zone: brew_common::SessionTimeZone,
    ) -> Result<Arc<dyn TableStorage>> {
        Err(Error::binder(format!("cannot restore a read of {}", self.name())))
    }

    /// Bind a read into immutable storage. Extensions that supply bind data
    /// and a scanner retain their chosen implementation in a read-only adapter.
    ///
    /// # Errors
    /// Rejects invalid arguments or inaccessible metadata.
    fn bind_read(self: Arc<Self>, args: &ReadBindArgs<'_>) -> Result<Arc<dyn TableStorage>>
    where
        Self: 'static,
    {
        let data = self.bind_with_context(args.arguments, args.context)?;
        if let Some(storage) = data.storage() {
            return Ok(storage);
        }
        Ok(Arc::new(TableFunctionStorage { function: self, binding: Invocation::Constant(data) }))
    }

    /// Bind a writer target without creating or modifying output files.
    /// Each execution obtains its writer from [`TableStorage::create_writer`].
    ///
    /// # Errors
    /// Read-only functions reject writes during binding.
    fn bind_write(&self, args: &WriteBindArgs<'_>) -> Result<Arc<dyn TableStorage>> {
        Err(Error::binder(format!("format {} does not support COPY TO", args.format)))
    }

    /// Resolves schema, file lists, and bind-time metadata from arguments.
    ///
    /// # Errors
    /// Returns an error if arguments are invalid or external metadata cannot be read.
    fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Err(Error::binder(format!("{} does not support reading", self.name())))
    }

    /// Context-aware bind hook for table functions that inspect session or catalog state.
    ///
    /// Defaults to forwarding to [`Self::bind`].
    ///
    /// # Errors
    /// Returns an error if arguments are invalid or external metadata cannot be read.
    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        _context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        self.bind(args)
    }

    /// Builds a [`TableScanner`] for executing the bound table function with optional pushdowns.
    ///
    /// # Errors
    /// Returns an error if scan initialization fails.
    fn create_scanner(
        &self,
        _bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        Err(Error::binder(format!("{} does not supply a standalone scanner", self.name())))
    }
}

/// A bound invocation is a read-only relation. It holds no per-execution cursor or work queue.
#[derive(Debug)]
pub struct TableFunctionStorage<F: TableFunction + ?Sized = dyn TableFunction> {
    function: Arc<F>,
    binding: Invocation,
}

#[derive(Debug)]
enum Invocation {
    Constant(Arc<dyn TableFunctionBindData>),
    Deferred(Vec<Field>),
}

impl TableFunctionStorage {
    /// Retain the chosen implementation and the schema it bound for this call.
    #[must_use]
    pub fn new(function: Arc<dyn TableFunction>, data: Arc<dyn TableFunctionBindData>) -> Self {
        Self { function, binding: Invocation::Constant(data) }
    }

    #[must_use]
    pub fn deferred(function: Arc<dyn TableFunction>, fields: Vec<Field>) -> Self {
        Self { function, binding: Invocation::Deferred(fields) }
    }

    #[must_use]
    pub fn needs_arguments(&self) -> bool {
        matches!(self.binding, Invocation::Deferred(_))
    }

    /// Materialize this execution's invocation. The declared schema and the
    /// function's pushdown guarantees must hold for every argument value.
    ///
    /// # Errors
    /// Returns the extension's bind error or a schema mismatch.
    pub fn instantiate(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Self> {
        let data = self.function.bind_with_context(args, context)?;
        if self.schema() != data.schema() {
            return Err(Error::binder(format!(
                "{} returned a different schema at execution",
                self.function.name()
            )));
        }
        Ok(Self::new(Arc::clone(&self.function), data))
    }
}

#[derive(Debug)]
struct UnknownStatistics;
impl TableStatistics for UnknownStatistics {}

impl<F: TableFunction + ?Sized + 'static> TableStorage for TableFunctionStorage<F> {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn input_paths(&self) -> Option<&[String]> {
        match &self.binding {
            Invocation::Constant(data) => data.paths(),
            Invocation::Deferred(_) => None,
        }
    }

    fn backend_name(&self) -> &'static str {
        "table_function"
    }

    fn table_name(&self) -> &str {
        self.function.name()
    }

    fn schema(&self) -> &[Field] {
        match &self.binding {
            Invocation::Constant(data) => data.schema(),
            Invocation::Deferred(fields) => fields,
        }
    }

    fn revision(&self) -> u64 {
        // This immutable invocation has no catalog revision. It cannot validate a cached table.
        0
    }

    fn statistics(&self) -> &dyn TableStatistics {
        match &self.binding {
            Invocation::Constant(data) => data.statistics().unwrap_or(&UnknownStatistics),
            Invocation::Deferred(_) => &UnknownStatistics,
        }
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: self.function.supports_projection_pushdown(),
            filter_pushdown: self.function.supports_filter_pushdown(),
            limit_pushdown: self.function.supports_limit_pushdown(),
            ..ScanCapabilities::default()
        }
    }

    fn filter_pushdown(
        &self,
        test: &brew_common::bounds::Test,
    ) -> brew_storage::table_scanner::FilterPushdown {
        self.function.filter_pushdown(test)
    }

    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let Invocation::Constant(data) = &self.binding else {
            return Err(Error::internal("deferred table function needs execution arguments"));
        };
        self.function.create_scanner(data, request)
    }
}

/// Extensible replacement-scan hook mapping an unresolved table name (such as a file path,
/// URI, or custom namespace) into a registered [`TableFunction`] call.
pub trait ReplacementScan: Debug + Send + Sync {
    /// Canonical diagnostic name of this replacement-scan hook.
    fn name(&self) -> &str;

    /// Attempts to rewrite an unresolved single-part `table_name` into
    /// `(table_function_name, positional_arguments)`.
    fn resolve(&self, table_name: &str) -> Option<(String, Vec<Value>)>;
}
