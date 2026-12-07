//! Installed SQL dialects registered into [`brew_parser::dialect::DialectRegistry`].

use std::sync::{Arc, OnceLock};

use brew_common::Session;
use brew_parser::dialect::{DialectRegistry, SqlDialect};
use brew_parser_duckdb::DuckDbDialect;
use brew_parser_pg::PostgresDialect;

/// Returns the default engine [`DialectRegistry`] with DuckDB and PostgreSQL dialects installed.
pub(crate) fn registry() -> &'static DialectRegistry {
    static REGISTRY: OnceLock<DialectRegistry> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        let registry = DialectRegistry::new();
        registry.register(Arc::new(DuckDbDialect::new()));
        registry.register(Arc::new(PostgresDialect::new()));
        registry
    })
}

/// Returns the registered DuckDB SQL dialect.
pub(crate) fn duckdb() -> Arc<dyn SqlDialect> {
    registry().get("duckdb").expect("duckdb dialect is registered")
}

/// Returns the registered PostgreSQL SQL dialect.
pub(crate) fn postgres() -> Arc<dyn SqlDialect> {
    registry().get("postgres").expect("postgres dialect is registered")
}

/// Resolves the active [`SqlDialect`] for `session`.
pub(crate) fn for_session(session: &Session) -> Arc<dyn SqlDialect> {
    if session.postgres().is_some() { postgres() } else { duckdb() }
}
