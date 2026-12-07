//! Extensible table function contracts (aligned with DuckDB's `TableFunction`).
//!
//! External file readers (`read_parquet`, `read_csv`), table generators (`generate_series`),
//! and system metadata views (`duckdb_tables`, `pg_catalog.*`) implement [`TableFunction`] so
//! planning and execution treat them uniformly.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_common::{Field, Result, Value};

use crate::datasource::{DataSource, ScanRequest, TableStatistics};

/// Evaluated positional and named arguments supplied to [`TableFunction::bind`].
#[derive(Debug, Clone, Default)]
pub struct TableFunctionArgs {
    /// Positional argument values.
    pub positional: Vec<Value>,
    /// Named keyword argument values (`name => value`).
    pub named: BTreeMap<String, Value>,
}

/// Immutable bound state returned by [`TableFunction::bind`] and passed into scan creation.
pub trait TableFunctionBindData: Any + Debug + Send + Sync {
    /// Output columns produced by this table function invocation.
    fn schema(&self) -> &[Field];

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

    /// Resolves schema, file lists, and bind-time metadata from arguments.
    ///
    /// # Errors
    /// Returns an error if arguments are invalid or external metadata cannot be read.
    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>>;

    /// Builds a [`DataSource`] for executing the bound table function with optional pushdowns.
    ///
    /// # Errors
    /// Returns an error if scan initialization fails.
    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>>;
}

/// Thread-safe registry mapping lowercase names to [`TableFunction`] implementations.
#[derive(Debug, Default)]
pub struct TableFunctionRegistry {
    entries: RwLock<BTreeMap<String, Arc<dyn TableFunction>>>,
}

impl TableFunctionRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a table function under its lowercase canonical name.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    pub fn register(&self, function: Arc<dyn TableFunction>) {
        let mut guard = self.entries.write().expect("table function registry lock poisoned");
        guard.insert(function.name().to_ascii_lowercase(), function);
    }

    /// Looks up a table function case-insensitively.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn TableFunction>> {
        let guard = self.entries.read().expect("table function registry lock poisoned");
        guard.get(&name.to_ascii_lowercase()).cloned()
    }

    /// Lists all registered table function names in sorted order.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let guard = self.entries.read().expect("table function registry lock poisoned");
        guard.keys().cloned().collect()
    }
}
