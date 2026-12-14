//! Adapt an already bound or parameterized table function to read-only storage.
use super::{TableFunction, TableFunctionArgs, TableFunctionBindContext, TableFunctionBindData};
use brew_common::{Error, Field, Result};
use brew_storage::engine::{TableStorage, TxnContext};
use brew_storage::table_scanner::{ScanCapabilities, ScanRequest, TableScanner, TableStatistics};
use std::any::Any;
use std::sync::Arc;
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

impl<F: TableFunction + ?Sized> TableFunctionStorage<F> {
    pub(super) fn bound(function: Arc<F>, data: Arc<dyn TableFunctionBindData>) -> Self {
        Self { function, binding: Invocation::Constant(data) }
    }
}

impl TableFunctionStorage {
    /// Retain the chosen implementation and the schema it bound for this call.
    #[must_use]
    pub fn new(function: Arc<dyn TableFunction>, data: Arc<dyn TableFunctionBindData>) -> Self {
        Self::bound(function, data)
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
