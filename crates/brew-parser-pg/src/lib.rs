//! PostgreSQL SQL dialect implementation of [`brew_parser::dialect::SqlDialect`].
//!
//! During the `codex/arch-v2` migration, this crate establishes the dedicated PostgreSQL dialect
//! boundary before the generated grammar in `brew-pgparser` and PG type mappings move into it.

#![forbid(unsafe_code)]

use brew_common::Result;
use brew_parser::dialect::{IdentifierRules, ParseMode, ParseOutput, SqlDialect, StatementSpan};

/// PostgreSQL SQL dialect parser.
#[derive(Debug, Default, Clone, Copy)]
pub struct PostgresDialect;

impl PostgresDialect {
    /// Creates a new PostgreSQL dialect parser instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl SqlDialect for PostgresDialect {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn identifier_rules(&self) -> IdentifierRules {
        IdentifierRules { fold_unquoted_to_lowercase: true, case_insensitive_lookup: false }
    }

    fn parse(&self, sql: &str, _mode: ParseMode) -> Result<ParseOutput> {
        let (ast, notices) = brew_pgparser::transform::parse_ast(sql)?;
        Ok(ParseOutput { ast, notices })
    }

    fn split_statements(&self, script: &str) -> Result<Vec<StatementSpan>> {
        let ranges = brew_pgparser::transform::statements(script)?;
        Ok(ranges
            .into_iter()
            .map(|range| StatementSpan { start: range.start, end: range.end })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_parser::dialect::DialectRegistry;
    use brew_parser::statement::{SelectStatement, StatementKind};

    use super::*;

    #[test]
    fn registers_and_parses_postgres_sql() {
        let registry = DialectRegistry::new();
        registry.register(Arc::new(PostgresDialect::new()));

        let dialect = registry.get("postgres").expect("postgres dialect registered");
        let batch =
            dialect.parse_statements("SELECT 1::int4 AS n", ParseMode::Strict).expect("parse");
        assert_eq!(batch.statements.len(), 1);
        assert_eq!(batch.statements[0].kind(), StatementKind::Select);
        assert!(batch.statements[0].is::<SelectStatement>());
        assert!(batch.statements[0].properties().is_read_only());

        let spans = dialect.split_statements("SELECT 1; SELECT 2;").expect("split");
        assert_eq!(spans.len(), 2);
    }
}
