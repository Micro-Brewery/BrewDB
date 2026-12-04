//! DuckDB SQL dialect implementation of [`brew_parser::dialect::SqlDialect`].
//!
//! During the `codex/arch-v2` migration, this crate establishes the dedicated DuckDB dialect
//! boundary before the vendored DuckDB PEG grammar and transformer move out of `brew-parser`.

#![forbid(unsafe_code)]

use brew_common::Result;
use brew_parser::dialect::{IdentifierRules, ParseMode, ParseOutput, SqlDialect, StatementSpan};
use brew_parser::token::Kind;

/// DuckDB SQL dialect parser.
#[derive(Debug, Default, Clone, Copy)]
pub struct DuckDbDialect;

impl DuckDbDialect {
    /// Creates a new DuckDB dialect parser instance.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl SqlDialect for DuckDbDialect {
    fn name(&self) -> &'static str {
        "duckdb"
    }

    fn identifier_rules(&self) -> IdentifierRules {
        IdentifierRules { fold_unquoted_to_lowercase: false, case_insensitive_lookup: true }
    }

    fn parse(&self, sql: &str, _mode: ParseMode) -> Result<ParseOutput> {
        let ast = brew_parser::parse_ast(sql)?;
        Ok(ParseOutput { ast, notices: Vec::new() })
    }

    fn split_statements(&self, script: &str) -> Result<Vec<StatementSpan>> {
        let tokens = brew_parser::tokenize(script)?;
        let mut spans = Vec::new();
        let mut start: Option<usize> = None;
        let mut last_end = 0usize;

        for token in &tokens {
            if matches!(token.kind, Kind::EndOfInput) {
                break;
            }
            if matches!(token.kind, Kind::Terminator) {
                if let Some(stmt_start) = start.take() {
                    spans.push(StatementSpan { start: stmt_start, end: last_end });
                }
            } else {
                let span = token.span();
                let tok_start = usize::try_from(span.start).unwrap_or(0);
                let tok_end = usize::try_from(span.end).unwrap_or(tok_start);
                if start.is_none() {
                    start = Some(tok_start);
                }
                last_end = tok_end;
            }
        }
        if let Some(stmt_start) = start {
            spans.push(StatementSpan { start: stmt_start, end: last_end });
        }
        Ok(spans)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_parser::dialect::DialectRegistry;
    use brew_parser::statement::{SelectStatement, StatementKind};

    use super::*;

    #[test]
    fn registers_and_parses_duckdb_sql() {
        let registry = DialectRegistry::new();
        registry.register(Arc::new(DuckDbDialect::new()));

        let dialect = registry.get("DuckDB").expect("duckdb dialect registered");
        let batch =
            dialect.parse_statements("SELECT 1 + 2 AS total", ParseMode::Strict).expect("parse");
        assert_eq!(batch.statements.len(), 1);
        assert_eq!(batch.statements[0].kind(), StatementKind::Select);
        assert!(batch.statements[0].is::<SelectStatement>());
        assert!(batch.statements[0].properties().is_read_only());

        let spans = dialect.split_statements("SELECT 1; SELECT 2;").expect("split");
        assert_eq!(spans.len(), 2);
    }
}
