//! DuckDB SQL dialect parser implementing [`brew_parser::dialect::SqlDialect`].
//!
//! Rank 2 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! The grammar under `grammar/` is DuckDB's own PEG grammar, vendored verbatim and checked by
//! `cargo xtask grammar`. Everything derived from it lands in `generated` and is written by
//! `cargo xtask gen-grammar`.

#![forbid(unsafe_code)]

#[cfg(test)]
mod corpus;
pub mod generate;
pub mod generated;
pub mod matcher;
pub mod pg_compat;
mod reloptions;
pub mod rules;
pub mod token;
pub mod tokenize;
pub mod transform;

use brew_common::Result;
use brew_common::session::IdentifierCase;
use brew_parser::dialect::{
    IdentifierRules, LexKind, LexToken, ParseMode, ParseOutput, SqlDialect, StatementSpan,
};

pub use brew_parser::Ast;
pub use brew_parser::identifier::{NOT_A_KEYWORD, classes, identifier_parts, lookup, quoted};
pub use generate::{Catalog, Generator, Table};
pub use generated::keywords::{
    COLUMN_NAME, FUNC_NAME, KEYWORDS, LONGEST, RESERVED, TYPE_NAME, UNRESERVED,
};
pub use matcher::{NONE, ParseNode, Tree, parse, parse_from, parse_tokens};
pub use rules::{Node, Op, Rule, Suggestion, alternatives, rule, token_key};
pub use token::{Flags, Kind, Token};
pub use tokenize::{hints, tokenize};
pub use transform::{
    parse_ast, parse_ast_postgres, parse_ast_with_case, transform, transform_with_case,
};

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
        let ast = parse_ast(sql)?;
        Ok(ParseOutput { ast, notices: Vec::new() })
    }

    fn parse_with_case(
        &self,
        sql: &str,
        _mode: ParseMode,
        case: IdentifierCase,
    ) -> Result<ParseOutput> {
        let ast = parse_ast_with_case(sql, case)?;
        Ok(ParseOutput { ast, notices: Vec::new() })
    }

    fn parse_postgres_compat(&self, sql: &str, case: IdentifierCase) -> Result<ParseOutput> {
        let ast = parse_ast_postgres(sql, case)?;
        Ok(ParseOutput { ast, notices: Vec::new() })
    }

    fn split_statements(&self, script: &str) -> Result<Vec<StatementSpan>> {
        let tokens = tokenize(script)?;
        let mut spans = Vec::new();
        let mut start: Option<usize> = None;
        let mut last_end = 0usize;

        for token in &tokens {
            if matches!(token.kind, Kind::Terminator | Kind::EndOfInput) {
                if let Some(stmt_start) = start.take() {
                    spans.push(StatementSpan { start: stmt_start, end: last_end });
                }
            } else {
                let tok_start = token.start as usize;
                let tok_end = token.end as usize;
                if start.is_none() {
                    start = Some(tok_start);
                }
                last_end = tok_end;
            }
        }
        Ok(spans)
    }

    fn is_complete(&self, script: &str) -> bool {
        let Ok(tokens) = tokenize(script) else {
            return false;
        };
        tokens
            .iter()
            .rev()
            .find(|token| !matches!(token.kind, Kind::EndOfInput))
            .is_none_or(|token| matches!(token.kind, Kind::Terminator))
    }

    fn hints<'a>(&self, sql: &'a str) -> Result<Vec<&'a str>> {
        hints(sql)
    }

    fn tokenize(&self, sql: &str) -> Result<Vec<LexToken>> {
        let tokens = tokenize(sql)?;
        Ok(tokens
            .into_iter()
            .map(|token| LexToken {
                kind: match token.kind {
                    Kind::Identifier => LexKind::Identifier,
                    Kind::QuotedIdentifier => LexKind::QuotedIdentifier,
                    Kind::Keyword => LexKind::Keyword,
                    Kind::Number | Kind::String => LexKind::Literal,
                    Kind::Operator => LexKind::Operator,
                    Kind::Terminator => LexKind::Terminator,
                    Kind::EndOfInput => LexKind::EndOfInput,
                },
                start: token.start,
                end: token.end,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_parser::dialect::DialectRegistry;
    use brew_parser::statement::{
        CreateTableStatement, SelectStatement, SetStatement, StatementKind,
    };

    use super::*;

    #[test]
    fn registers_and_parses_duckdb_sql() {
        let registry = DialectRegistry::new();
        registry.register(Arc::new(DuckDbDialect::new()));

        let dialect = registry.get("DuckDB").expect("duckdb dialect registered");
        let batch = dialect
            .parse_statements(
                "SELECT 1 + 2 AS total; CREATE TABLE t (a INT); SET threads = 4;",
                ParseMode::Strict,
            )
            .expect("parse");
        assert_eq!(batch.statements.len(), 3);
        assert_eq!(batch.statements[0].kind(), StatementKind::Select);
        assert!(batch.statements[0].is::<SelectStatement>());
        assert!(batch.statements[0].properties().is_read_only());
        assert_eq!(batch.statements[1].kind(), StatementKind::Create);
        assert!(batch.statements[1].is::<CreateTableStatement>());
        assert!(batch.statements[1].properties().modifies_catalog);
        assert_eq!(batch.statements[2].kind(), StatementKind::Set);
        assert!(batch.statements[2].is::<SetStatement>());
        assert!(!batch.statements[2].properties().requires_valid_transaction);

        let spans = dialect.split_statements("SELECT 1; SELECT 2;").expect("split");
        assert_eq!(spans.len(), 2);
        assert!(dialect.is_complete("SELECT 1;"));
        assert!(!dialect.is_complete("SELECT 1"));
    }
}
