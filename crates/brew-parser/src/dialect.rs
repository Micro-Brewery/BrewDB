//! SQL parser dialects installed in this build and the dialect-neutral [`SqlDialect`] contract.
//!
//! Concrete dialect crates (`brew-parser-duckdb`, `brew-parser-pg`) implement [`SqlDialect`] and
//! register into [`DialectRegistry`], allowing planning and engine layers to remain independent of
//! concrete grammars.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, OnceLock, RwLock};

use brew_common::{Error, Result};
use brew_common::notice::Notice;
use brew_common::session::IdentifierCase;

use crate::Ast;
use crate::statement::{SqlStatement, from_ast};

/// Coarse token class returned by [`SqlDialect::tokenize`] for dialect-neutral SQL scanning
/// (macro substitution, CHECK constraint column extraction, and script splitting).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LexKind {
    /// Unquoted identifier.
    Identifier,
    /// Double-quoted identifier.
    QuotedIdentifier,
    /// SQL keyword.
    Keyword,
    /// Numeric or string literal.
    Literal,
    /// Punctuation or operator run.
    Operator,
    /// Statement terminator (`;`).
    Terminator,
    /// End of input sentinel.
    EndOfInput,
}

impl LexKind {
    /// Whether this token is an identifier (unquoted or double-quoted).
    #[must_use]
    pub const fn is_identifier(self) -> bool {
        matches!(self, Self::Identifier | Self::QuotedIdentifier)
    }
}

/// Dialect-neutral token span returned by [`SqlDialect::tokenize`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LexToken {
    /// Coarse token classification.
    pub kind: LexKind,
    /// Start byte offset in the source SQL string.
    pub start: u32,
    /// Exclusive end byte offset in the source SQL string.
    pub end: u32,
}

impl LexToken {
    /// Slice of `source` covered by this token.
    #[must_use]
    pub fn text<'a>(self, source: &'a str) -> &'a str {
        &source[self.start as usize..self.end as usize]
    }
}

/// Parsing strictness mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseMode {
    /// Strict query execution parsing: fails at the first syntax error.
    Strict,
    /// Editor/tooling parsing: may recover to collect diagnostics.
    Tooling,
}

/// Byte offset range of a single top-level SQL statement within a script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatementSpan {
    /// Inclusive start byte offset in the original script.
    pub start: usize,
    /// Exclusive end byte offset in the original script.
    pub end: usize,
}

/// Identifier case folding and matching rules owned by a SQL dialect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdentifierRules {
    /// Whether unquoted identifiers fold to lowercase (true in PostgreSQL, false in DuckDB).
    pub fold_unquoted_to_lowercase: bool,
    /// Whether identifier lookup is case-insensitive (true in DuckDB, false in PostgreSQL).
    pub case_insensitive_lookup: bool,
}

/// Result of parsing SQL text into the dialect-neutral [`Ast`].
#[derive(Debug, Clone)]
pub struct ParseOutput {
    /// Dialect-neutral syntax tree.
    pub ast: Ast,
    /// Non-fatal notices emitted during parsing.
    pub notices: Vec<Notice>,
}

/// Result of parsing SQL text into open [`SqlStatement`] trait objects.
#[derive(Debug)]
pub struct ParsedBatch {
    /// Parsed SQL statements implementing [`SqlStatement`].
    pub statements: Vec<Box<dyn SqlStatement>>,
    /// Non-fatal notices emitted during parsing.
    pub notices: Vec<Notice>,
}

/// Pluggable SQL dialect parser contract implemented by `brew-parser-duckdb` and `brew-parser-pg`.
pub trait SqlDialect: Debug + Send + Sync {
    /// Canonical lowercase dialect identifier (for example `"duckdb"` or `"postgres"`).
    fn name(&self) -> &'static str;

    /// Identifier folding and comparison rules for this dialect.
    fn identifier_rules(&self) -> IdentifierRules;

    /// Parses one SQL statement or script into the dialect-neutral [`Ast`].
    ///
    /// # Errors
    /// Returns a parser error with dialect-appropriate message, SQLSTATE, and span.
    fn parse(&self, sql: &str, mode: ParseMode) -> Result<ParseOutput>;

    /// Parses SQL text using an explicit session [`IdentifierCase`] override when the dialect
    /// supports configurable case folding (defaults to [`Self::parse`]).
    ///
    /// # Errors
    /// Returns a parser error with dialect-appropriate message, SQLSTATE, and span.
    fn parse_with_case(
        &self,
        sql: &str,
        mode: ParseMode,
        _case: IdentifierCase,
    ) -> Result<ParseOutput> {
        self.parse(sql, mode)
    }

    /// Parses PostgreSQL-dialect SQL through a compatibility fallback parser when a statement is
    /// not yet directly lowered by `brew-parser-pg`.
    ///
    /// # Errors
    /// Returns a parser error with dialect-appropriate message, SQLSTATE, and span.
    fn parse_postgres_compat(&self, sql: &str, case: IdentifierCase) -> Result<ParseOutput> {
        self.parse_with_case(sql, ParseMode::Strict, case)
    }

    /// Parses SQL text into open [`SqlStatement`] trait objects with
    /// [`crate::statement::StatementProperties`].
    ///
    /// # Errors
    /// Returns a parser error with dialect-appropriate message, SQLSTATE, and span.
    fn parse_statements(&self, sql: &str, mode: ParseMode) -> Result<ParsedBatch> {
        let output = self.parse(sql, mode)?;
        Ok(ParsedBatch { statements: from_ast(output.ast), notices: output.notices })
    }

    /// Parses SQL text with an explicit session [`IdentifierCase`] into open [`SqlStatement`]
    /// trait objects.
    ///
    /// # Errors
    /// Returns a parser error with dialect-appropriate message, SQLSTATE, and span.
    fn parse_statements_with_case(
        &self,
        sql: &str,
        mode: ParseMode,
        case: IdentifierCase,
    ) -> Result<ParsedBatch> {
        let output = self.parse_with_case(sql, mode, case)?;
        Ok(ParsedBatch { statements: from_ast(output.ast), notices: output.notices })
    }

    /// Splits a multi-statement SQL script into top-level statement byte spans.
    ///
    /// # Errors
    /// Returns a parser error if lexing or script scanning fails.
    fn split_statements(&self, script: &str) -> Result<Vec<StatementSpan>>;

    /// Reports whether `script` ends on a complete statement boundary (or contains only whitespace
    /// and comments).
    fn is_complete(&self, script: &str) -> bool {
        self.split_statements(script).is_ok() && script.trim_end().ends_with(';')
    }

    /// Extracts `/*+ ... */` optimizer/execution hints embedded in `sql`.
    ///
    /// # Errors
    /// Returns a parser error if lexing fails on unterminated tokens.
    fn hints<'a>(&self, _sql: &'a str) -> Result<Vec<&'a str>> {
        Ok(Vec::new())
    }

    /// Formats an [`Ast`] back into SQL text in this dialect.
    fn deparse(&self, ast: &Ast) -> String {
        crate::deparse::prepared(ast, &ast.source)
    }

    /// Tokenizes SQL text into dialect-neutral [`LexToken`] spans.
    ///
    /// # Errors
    /// Returns a parser error if lexing fails on malformed tokens.
    fn tokenize(&self, _sql: &str) -> Result<Vec<LexToken>> {
        Err(Error::not_implemented(format!(
            "SQL dialect '{}' does not implement tokenize",
            self.name()
        )))
    }
}

/// Fallback dialect returned by [`default_dialect`] before an assembly crate registers one.
#[derive(Debug)]
struct UnregisteredDialect;

impl SqlDialect for UnregisteredDialect {
    fn name(&self) -> &'static str {
        "unregistered"
    }

    fn identifier_rules(&self) -> IdentifierRules {
        IdentifierRules { fold_unquoted_to_lowercase: false, case_insensitive_lookup: true }
    }

    fn parse(&self, _sql: &str, _mode: ParseMode) -> Result<ParseOutput> {
        Err(Error::internal(
            "no default SQL dialect registered; initialize brew-engine or call \
             brew_parser::dialect::register_default_dialect",
        ))
    }

    fn split_statements(&self, _script: &str) -> Result<Vec<StatementSpan>> {
        Err(Error::internal(
            "no default SQL dialect registered; initialize brew-engine or call \
             brew_parser::dialect::register_default_dialect",
        ))
    }
}

static DEFAULT_DIALECT: OnceLock<Arc<dyn SqlDialect>> = OnceLock::new();
static UNREGISTERED_DIALECT: UnregisteredDialect = UnregisteredDialect;

/// Registers the process-wide default [`SqlDialect`] (typically called once by `brew-engine`).
///
/// Subsequent calls are ignored once a default dialect has been registered.
pub fn register_default_dialect(dialect: Arc<dyn SqlDialect>) {
    let _ = DEFAULT_DIALECT.set(dialect);
}

/// Returns the process-wide default [`SqlDialect`], or a fallback that reports a clear error if
/// no dialect has been registered yet.
#[must_use]
pub fn default_dialect() -> &'static dyn SqlDialect {
    DEFAULT_DIALECT.get().map_or(&UNREGISTERED_DIALECT as &'static dyn SqlDialect, Arc::as_ref)
}

/// Thread-safe registry of installed [`SqlDialect`] implementations.
#[derive(Debug, Default)]
pub struct DialectRegistry {
    dialects: RwLock<BTreeMap<String, Arc<dyn SqlDialect>>>,
}

impl DialectRegistry {
    /// Creates an empty dialect registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a SQL dialect under its canonical lowercase name.
    ///
    /// # Panics
    /// Panics if the internal registry lock is poisoned.
    pub fn register(&self, dialect: Arc<dyn SqlDialect>) {
        let mut guard = self.dialects.write().expect("dialect registry lock poisoned");
        guard.insert(dialect.name().to_ascii_lowercase(), dialect);
    }

    /// Looks up a registered dialect case-insensitively.
    ///
    /// # Panics
    /// Panics if the internal registry lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn SqlDialect>> {
        let guard = self.dialects.read().expect("dialect registry lock poisoned");
        guard.get(&name.to_ascii_lowercase()).cloned()
    }

    /// Returns all registered dialect names in sorted order.
    ///
    /// # Panics
    /// Panics if the internal registry lock is poisoned.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let guard = self.dialects.read().expect("dialect registry lock poisoned");
        guard.keys().cloned().collect()
    }
}

/// One installed SQL parser dialect reported by `duckdb_dialects()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dialect {
    name: &'static str,
}

impl Dialect {
    /// The name accepted by `SET current_dialect` and listed by `duckdb_dialects()`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        self.name
    }
}

/// Every DuckDB-visible SQL parser dialect reported by `duckdb_dialects()`.
pub const DIALECTS: &[Dialect] = &[Dialect { name: "duckdb" }];

/// Finds an installed DuckDB-visible dialect without regard to identifier case.
#[must_use]
pub fn dialect_named(name: &str) -> Option<Dialect> {
    DIALECTS.iter().copied().find(|dialect| dialect.name.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::{DIALECTS, dialect_named};

    #[test]
    fn the_vendored_grammar_is_the_one_registered_dialect() {
        assert_eq!(DIALECTS.len(), 1);
        assert_eq!(dialect_named("DUCKDB").map(|dialect| dialect.name()), Some("duckdb"));
        assert_eq!(dialect_named("cypher"), None);
    }
}
