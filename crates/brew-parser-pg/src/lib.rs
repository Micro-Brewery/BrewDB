//! PostgreSQL SQL dialect parser implementing [`brew_parser::dialect::SqlDialect`].
//!
//! Rank 3 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! The grammar is not written by hand. `cargo xtask pg-vendor` copies `gram.y`, `scan.l`,
//! `parser.c` and `kwlist.h` from PostgreSQL at the pin into `vendor/`, and makes the LALR(1)
//! tables in `src/generated/` from them, with the state numbers that `bison -v` gives for the same
//! grammar.

#![forbid(unsafe_code)]

mod actions;
mod error;
mod filter;
mod generated;
mod lexer;
pub mod nodes;
mod parser;
pub mod transform;

use brew_common::Result;
use brew_parser::dialect::{IdentifierRules, ParseMode, ParseOutput, SqlDialect, StatementSpan};

pub use error::{Error, Notice, Severity};
pub use filter::Tokens;
pub use generated::keywords::{Category, Keyword};
pub use generated::tables::{RULES, STATES, TOKENS, token};
pub use lexer::{Lexer, Token, Value};
pub use parser::{
    SyntaxError, character, check, keyword, parse, recognize, rule_name, symbol_name,
};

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
        let (ast, notices) = transform::parse_ast(sql)?;
        Ok(ParseOutput { ast, notices })
    }

    fn split_statements(&self, script: &str) -> Result<Vec<StatementSpan>> {
        let ranges = transform::statements(script)?;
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
