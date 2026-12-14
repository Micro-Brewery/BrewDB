//! Unified built-in function and table-function registry assembly.
//!
//! Single canonical entry point for assembling all four function families (scalar, nested,
//! aggregate, window) into a [`FunctionRegistry`] and all pure built-in table functions into a
//! [`TableFunctionRegistry`].

use std::sync::{Arc, OnceLock};

use crate::table_function::{TableFunctionRegistry, TableFunctionView, TableRegistration};
use brew_common::Result;
mod declaration;
mod expression;
mod factory;

pub use declaration::{
    Arity, DeclarationRule, FunctionDefinition, SignatureRule, function_aliases, function_names,
};
pub use expression::{FunctionRegistry, FunctionView, Registry, RegistryView};
pub use factory::{
    AggregateFunctionBinding, AggregateFunctionFactory, AggregateOptions, FunctionBindArgs,
    ResolvedSignature, ScalarBindContext, ScalarFunctionBinding, ScalarFunctionFactory,
    WindowFunctionBinding, WindowFunctionFactory,
};

/// One publication boundary for all SQL function families, protected by the instance mutex.
#[derive(Debug)]
pub struct FunctionSet {
    expressions: FunctionRegistry,
    tables: TableFunctionRegistry,
}

/// Captured once for the entire statement, including nested binders.
#[derive(Clone, Debug)]
pub struct FunctionSnapshot {
    pub expressions: FunctionView,
    pub tables: TableFunctionView,
}

impl FunctionSet {
    /// # Errors
    /// Returns a registration error if the builtins conflict.
    pub fn builtins(formats: fn(&TableFunctionRegistry) -> Result<()>) -> Result<Self> {
        let mut tables = TableFunctionRegistry::new();
        register_builtin_table_functions(&tables)?;
        formats(&tables)?;
        declare_tables(&mut tables)?;
        Self::with_tables(tables)
    }

    /// Create an isolated instance with the caller's table implementations and identities.
    ///
    /// # Errors
    /// Returns a registration error if built-in expression functions conflict.
    pub fn with_table_snapshot(snapshot: TableFunctionView) -> Result<Self> {
        Self::with_tables(TableFunctionRegistry::from_snapshot(snapshot))
    }

    fn with_tables(tables: TableFunctionRegistry) -> Result<Self> {
        let mut expressions = FunctionRegistry::default();
        register_all_functions(&mut expressions)?;
        Ok(Self { expressions, tables })
    }

    #[must_use]
    pub fn snapshot(&self) -> FunctionSnapshot {
        FunctionSnapshot { expressions: self.expressions.view(), tables: self.tables.snapshot() }
    }

    pub fn expressions(&mut self) -> &mut FunctionRegistry {
        &mut self.expressions
    }

    /// # Errors
    /// A failed registration changes neither the table snapshot nor the plan-cache version.
    pub fn register_table(
        &mut self,
        registration: TableRegistration,
    ) -> Result<brew_expr::function::FunctionId> {
        self.expressions.register_family(|| self.tables.install(registration))
    }
}

use crate::table_functions::{
    DuckdbFunctionsTableFunction, DuckdbKeywordsTableFunction, DuckdbTypesTableFunction,
    GenerateSeriesTableFunction, RangeTableFunction,
};

/// Registers all built-in scalar, nested, aggregate, and window functions into `registry`,
/// resolving text/nested overload ownership and supplying collection aggregate support.
///
/// # Errors
///
/// Returns an error if any built-in registration conflicts.
pub fn register_all_functions(registry: &mut FunctionRegistry) -> Result<()> {
    crate::aggregate::register_all(registry)?;
    crate::window::register_all(registry)?;
    let mut text = Vec::new();
    crate::scalar::register_with_text(registry, |name, factory| {
        if crate::nested::takes_text_overload(name) {
            text.push((name, factory));
            None
        } else {
            Some(factory)
        }
    })?;
    crate::nested::register_with(
        registry,
        text,
        Some(Arc::new(crate::aggregate::list_aggregate::CollectionAggregate)),
    )?;
    Ok(())
}

/// Returns a cached, lock-free [`FunctionView`] containing all built-in functions.
///
/// # Errors
///
/// Returns an error if built-in function assembly fails.
pub fn builtin_function_view() -> Result<FunctionView> {
    static BUILTIN: OnceLock<FunctionView> = OnceLock::new();
    FunctionView::builtin(&BUILTIN, register_all_functions)
}

/// Registers all pure in-memory built-in [`crate::table_function::TableFunction`]
/// implementations (`range`, `generate_series`, `duckdb_keywords`, `duckdb_functions`,
/// `duckdb_types`) into `registry`.
///
/// External file-format table functions (`read_parquet`, `read_csv`) are registered separately by
/// `brew-formats::register_builtins`.
///
/// # Errors
/// Returns a registration error on a conflicting builtin.
pub fn register_builtin_table_functions(registry: &TableFunctionRegistry) -> Result<()> {
    registry.register(Arc::new(RangeTableFunction))?;
    registry.register(Arc::new(GenerateSeriesTableFunction))?;
    registry.register(Arc::new(DuckdbKeywordsTableFunction))?;
    registry.register(Arc::new(DuckdbFunctionsTableFunction))?;
    registry.register(Arc::new(DuckdbTypesTableFunction))?;
    Ok(())
}

/// Returns a cached, lock-free [`TableFunctionView`] containing all pure built-in table functions.
///
/// # Panics
/// Panics if built-in SQL declarations contain conflicting names or aliases.
#[must_use]
pub fn builtin_table_function_view() -> TableFunctionView {
    static BUILTIN: OnceLock<TableFunctionView> = OnceLock::new();
    BUILTIN
        .get_or_init(|| {
            let mut registry = TableFunctionRegistry::new();
            register_builtin_table_functions(&registry).expect("valid builtin table functions");
            declare_tables(&mut registry).expect("valid SQL table declarations");
            registry.snapshot()
        })
        .clone()
}

fn declare_tables(registry: &mut TableFunctionRegistry) -> Result<()> {
    for (slot, function) in crate::TableFunction::ALL.iter().enumerate() {
        registry.declare_builtin(slot, function.name(), function.aliases())?;
    }
    Ok(())
}
