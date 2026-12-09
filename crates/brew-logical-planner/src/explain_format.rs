//! Pluggable `EXPLAIN` formatting contract ([`ExplainFormatter`]) and the default BrewDB formatter.
//!
//! Dialect-specific explain renderers (such as [`crate::pgexplain::PgExplainFormatter`] for
//! PostgreSQL `explain.c` output) implement [`ExplainFormatter`] alongside [`BrewExplainFormatter`]
//! so callers in `brew-engine` dispatch through one unified abstraction.

use std::fmt::Debug;

use brew_common::metrics::Document;
use brew_common::{DeclaredType, LogicalType};

use crate::optimizer::explain::{Seams, Statistics, analyzed, explain_with};
use crate::optimizer::pass::Context;
use crate::plan::Plan;

/// Lookup returning full table column types by `(catalog, schema, table)`.
pub type TableColumns<'a> = dyn Fn(&str, &str, &str) -> Option<Vec<LogicalType>> + 'a;

/// Execution measurements supplied to an [`ExplainFormatter`] for `EXPLAIN ANALYZE`.
#[derive(Debug, Clone, Copy)]
pub struct ExplainRun<'a> {
    /// Operator row counts and timings captured during execution.
    pub document: &'a Document,
    /// Total execution elapsed time in nanoseconds.
    pub execution_ns: u64,
    /// Serialized output size in bytes (for `EXPLAIN (ANALYZE, SERIALIZE)`).
    pub output_bytes: u64,
}

/// Read-only inputs passed to an [`ExplainFormatter`] to render a logical plan.
pub struct ExplainInput<'a> {
    /// Bound and optimized logical plan to render.
    pub plan: &'a Plan,
    /// Optimizer pass context holding cardinality facts and pass decisions.
    pub context: &'a Context,
    /// Lookup returning full table column types by `(catalog, schema, table)`.
    pub table_columns: &'a TableColumns<'a>,
    /// Total planning time in nanoseconds (parse + bind + rewrite + optimize).
    pub planning_ns: u64,
    /// Optional execution measurements when `EXPLAIN ANALYZE` ran the query.
    pub run: Option<ExplainRun<'a>>,
    /// Optional backend physical-plan explanation appended by text formatters.
    pub physical_plan: Option<&'a str>,
}

impl Debug for ExplainInput<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExplainInput")
            .field("planning_ns", &self.planning_ns)
            .field("has_run", &self.run.is_some())
            .field("has_physical_plan", &self.physical_plan.is_some())
            .finish()
    }
}

/// Result-set layout produced by an [`ExplainFormatter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExplainColumns {
    /// Two-column `(explain_key, explain_value)` row (DuckDB/BrewDB default layout).
    KeyValue {
        /// Key cell value (for example `"logical_plan"` or `"analyzed_plan"`).
        key: &'static str,
    },
    /// Single-column output (for example PostgreSQL's `QUERY PLAN` column).
    SingleColumn {
        /// Column header name.
        column_name: &'static str,
        /// Logical column type (`Varchar` for text/YAML/XML, `Json` for JSON).
        ty: LogicalType,
        /// Optional declared wire type metadata (for example XML OID).
        declared: Option<DeclaredType>,
        /// Whether each output line becomes a separate result row (`true` for text/YAML).
        split_lines: bool,
    },
}

/// Formatted `EXPLAIN` output ready for the runtime to wrap into a query result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainOutput {
    /// Rendered text, JSON, XML, or YAML payload.
    pub text: String,
    /// Result-set column layout and type metadata.
    pub columns: ExplainColumns,
}

/// Pluggable formatter turning an optimized logical [`Plan`] and optional [`ExplainRun`] metrics
/// into dialect- or client-specific `EXPLAIN` output.
pub trait ExplainFormatter: Debug + Send + Sync {
    /// Canonical formatter identifier (for example `"brew"` or `"postgres"`).
    fn name(&self) -> &'static str;

    /// Renders `input` into formatted [`ExplainOutput`].
    fn format(&self, input: &ExplainInput<'_>) -> ExplainOutput;
}

/// Default BrewDB/DuckDB `EXPLAIN` formatter producing `(explain_key, explain_value)` output.
#[derive(Debug, Clone, Copy)]
pub struct BrewExplainFormatter<'a> {
    seams: Seams<'a>,
    statistics: Statistics,
}

impl<'a> BrewExplainFormatter<'a> {
    /// Creates a formatter using the active seam configuration and statistics flag.
    #[must_use]
    pub const fn new(seams: Seams<'a>, statistics: Statistics) -> Self {
        Self { seams, statistics }
    }
}

impl ExplainFormatter for BrewExplainFormatter<'_> {
    fn name(&self) -> &'static str {
        "brew"
    }

    fn format(&self, input: &ExplainInput<'_>) -> ExplainOutput {
        if let Some(run) = input.run {
            let text =
                analyzed(input.plan, input.context, self.seams, run.document, self.statistics);
            return ExplainOutput {
                text,
                columns: ExplainColumns::KeyValue { key: "analyzed_plan" },
            };
        }
        let mut text = explain_with(input.plan, input.context, self.seams, self.statistics);
        if let Some(physical) = input.physical_plan {
            text.push('\n');
            text.push_str(physical);
        }
        ExplainOutput { text, columns: ExplainColumns::KeyValue { key: "logical_plan" } }
    }
}
