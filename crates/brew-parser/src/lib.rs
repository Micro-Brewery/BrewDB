//! Dialect-neutral SQL abstract syntax tree, open [`statement::SqlStatement`] contract,
//! [`dialect::SqlDialect`] registry, deparser and identifier utilities.
//!
//! Rank 1 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! Concrete SQL grammars live in dedicated dialect crates (`brew-parser-duckdb` for DuckDB's PEG
//! grammar and `brew-parser-pg` for PostgreSQL's LALR grammar), both of which target the shared
//! [`Ast`] and [`statement::SqlStatement`] types here and register via [`dialect::DialectRegistry`].

#![forbid(unsafe_code)]

pub mod ast;
pub mod build;
pub mod deparse;
pub mod dialect;
pub mod expression;
pub mod identifier;
pub mod parameters;
pub mod shape;
pub mod statement;

pub use ast::{Ast, NONE};
pub use brew_common::generated::keywords::{
    COLUMN_NAME, FUNC_NAME, KEYWORDS, LONGEST, RESERVED, TYPE_NAME, UNRESERVED,
};
pub use expression::{
    CloneParsedExpression, InsertParsedExpression, ParsedExprPool, ParsedExprVisitor,
    ParsedExpression,
};
pub use identifier::{NOT_A_KEYWORD, classes, identifier_parts, lookup, quoted};
pub use statement::StatementVisitor;

/// The name a row trigger's body reads the rows that fired it under. It is quoted where the parser
/// writes it into the body, and the space in it keeps it apart from the names people give tables.
pub const TRIGGER_ROWS: &str = "brew trigger rows";

/// The name a column of [`TRIGGER_ROWS`] goes by. A body reads it only through `NEW.` or `OLD.`,
/// which the parser rewrites to this, so a name the body leaves unqualified still finds the table
/// the body writes rather than the rows that fired it.
#[must_use]
pub fn trigger_column(name: &str) -> String {
    format!("brew row {name}")
}

/// Configuration owned by this module.
pub mod config;
