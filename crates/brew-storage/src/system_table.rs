//! Independent contract for virtual system metadata tables (`duckdb_*`, `pragma_*`, `brew_links`,
//! `pg_catalog.*`, `information_schema.*`).
//!
//! Subsystems (`brew-catalog`, `brew-engine`, plugins) implement [`SystemTableProvider`] so
//! planning and execution can query virtual system tables without coupling core execution crates
//! to `brew-catalog`.

use std::fmt::Debug;

use brew_common::{Field, Memory, Result, Session, Value};

/// Read-only directory of table functions visible to a bound statement.
/// System tables need SQL spellings and aliases, without access to callable implementations.
pub trait TableFunctionMetadata: Debug + Send + Sync {
    /// Visit built-in SQL overloads in the same snapshot as extensions.
    fn visit_signatures(&self, visit: &mut dyn FnMut(&'static str, Vec<String>, Vec<String>));
    /// Visits each extension name and its canonical name in sorted order.
    fn visit_extensions(&self, visit: &mut dyn FnMut(&str, &str));
}

/// Runtime context supplied to [`SystemTableProvider::query_rows`].
#[derive(Debug, Clone, Copy)]
pub struct SystemTableContext<'a> {
    /// Implementation selected by the SQL registry. Only its provider knows the concrete type.
    pub implementation: Option<&'a (dyn std::any::Any + Send + Sync)>,
    /// Constant arguments evaluated for this call.
    pub arguments: &'a [&'a Value],
    /// Active session state (settings, search path, declared graph links).
    pub session: &'a Session,
    /// Active query memory tracker (for diagnostics such as `pragma_database_size`).
    pub memory: &'a Memory,
    /// Registrations visible when this statement was bound.
    pub table_functions: Option<&'a dyn TableFunctionMetadata>,
    /// Registered operator seam strategies for `brew_strategies()`.
    pub strategies: &'a [brew_common::seam::StrategyRow],
    /// Optimizer pass names exposed by `duckdb_optimizers()`.
    pub optimizers: &'a [&'a str],
}

impl<'a> SystemTableContext<'a> {
    /// Creates a minimal [`SystemTableContext`] with empty strategy and optimizer slices.
    #[must_use]
    pub const fn new(session: &'a Session, memory: &'a Memory) -> Self {
        Self {
            implementation: None,
            arguments: &[],
            session,
            memory,
            strategies: &[],
            optimizers: &[],
            table_functions: None,
        }
    }

    /// Attaches registered operator seam strategies for `brew_strategies()`.
    #[must_use]
    pub const fn with_strategies(
        mut self,
        strategies: &'a [brew_common::seam::StrategyRow],
    ) -> Self {
        self.strategies = strategies;
        self
    }

    /// Attaches optimizer pass names exposed by `duckdb_optimizers()`.
    #[must_use]
    pub const fn with_optimizers(mut self, optimizers: &'a [&'a str]) -> Self {
        self.optimizers = optimizers;
        self
    }
}

/// Column definitions and materialized rows returned by a system table.
pub type SystemTableRows = (Vec<Field>, Vec<Vec<Value>>);

/// Pluggable provider for virtual system metadata tables.
pub trait SystemTableProvider: Debug + Send + Sync {
    /// Target schema name when registering a single virtual table (default `"main"`).
    fn schema_name(&self) -> &str {
        "main"
    }

    /// Virtual table or table-function name when registering a single virtual table.
    fn table_name(&self) -> &str {
        ""
    }

    /// Materializes the schema and rows of system table `name`, with an optional scalar argument
    /// (for example the table name passed to `pragma_storage_info(name)`).
    ///
    /// Returns `Ok(None)` when this provider does not handle `name`.
    ///
    /// # Errors
    /// Returns an error if the target catalog object is missing or metadata reading fails.
    fn query_rows(
        &self,
        name: &str,
        arg: Option<&str>,
        context: SystemTableContext<'_>,
    ) -> Result<Option<SystemTableRows>> {
        let _ = (name, arg, context);
        Ok(None)
    }
}
