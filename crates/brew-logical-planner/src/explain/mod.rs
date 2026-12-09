//! Unified `EXPLAIN` options, formatting contract, and renderers for bound logical plans.
//!
//! This module consolidates:
//! - PostgreSQL `EXPLAIN` options ([`Format`], [`Serialize`], [`Options`]).
//! - The pluggable [`ExplainFormatter`] contract ([`ExplainInput`], [`ExplainRun`],
//!   [`ExplainColumns`], [`ExplainOutput`], [`TableColumns`]).
//! - BrewDB's default renderer ([`brew`], [`BrewExplainFormatter`]) and PostgreSQL's `explain.c`
//!   renderer ([`pg`], [`PgExplainFormatter`]).
//! - The unified [`format_explain`] dispatch entry point so callers do not branch on formatters.

pub mod brew;
pub mod pg;
mod pg_deparse;
mod pg_writer;

use std::fmt::Debug;

use brew_common::metrics::Document;
use brew_common::{DeclaredType, LogicalType};

use crate::optimizer::pass::Context;
use crate::plan::Plan;

pub use brew::{
    BrewExplainFormatter, Seams, Statistics, analyzed, explain, explain_with, record_estimates,
};
pub use pg::{Explain as PgExplain, PgExplainFormatter, Run as PgExplainRun, xml_declared_type};

/// The format of the output, which is the `FORMAT` option.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Format {
    /// One row for each line, indented by the depth of the node.
    #[default]
    Text,
    /// One row of XML in the namespace `http://www.postgresql.org/2009/explain`.
    Xml,
    /// One row of JSON.
    Json,
    /// One row of YAML.
    Yaml,
}

/// What `SERIALIZE` asks for, which is how the result is turned into the bytes a client is sent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Serialize {
    /// The rows are not serialized, which is the default.
    #[default]
    None,
    /// The rows are serialized in the text format.
    Text,
    /// The rows are serialized in the binary format.
    Binary,
}

/// The options of one `EXPLAIN`, after the defaults that depend on `ANALYZE` are applied.
///
/// The fields are the fields of PostgreSQL's `ExplainState` that an option sets, with the same
/// names, so a reader of `explain.c` finds each one here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(clippy::struct_excessive_bools, reason = "one flag for each option of the statement")]
pub struct Options {
    /// The output format.
    pub format: Format,
    /// Run the query and print what happened.
    pub analyze: bool,
    /// Print the output columns of each node and qualify the names.
    pub verbose: bool,
    /// Print the estimated costs, rows and width of each node.
    pub costs: bool,
    /// Print the buffer counts.
    pub buffers: bool,
    /// Print the WAL counts.
    pub wal: bool,
    /// Print the settings that differ from their defaults.
    pub settings: bool,
    /// Plan the query with its parameters left unknown.
    pub generic: bool,
    /// Print the time each node took.
    pub timing: bool,
    /// Print the planning and execution times.
    pub summary: bool,
    /// Print the memory the planner used.
    pub memory: bool,
    /// Serialize the result and print what that cost.
    pub serialize: Serialize,
    /// Print the I/O counts.
    pub io: bool,
}

impl Default for Options {
    /// What `EXPLAIN` with no options means: the plan with its costs, as text.
    fn default() -> Self {
        Self {
            format: Format::Text,
            analyze: false,
            verbose: false,
            costs: true,
            buffers: false,
            wal: false,
            settings: false,
            generic: false,
            timing: false,
            summary: false,
            memory: false,
            serialize: Serialize::None,
            io: false,
        }
    }
}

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

/// Renders an optimized logical plan using either PostgreSQL `EXPLAIN` formatting (when
/// `postgres` options are active) or BrewDB's default [`BrewExplainFormatter`].
#[must_use]
pub fn format_explain(
    input: &ExplainInput<'_>,
    postgres: Option<Options>,
    seams: Seams<'_>,
    statistics: Statistics,
) -> ExplainOutput {
    match postgres {
        Some(options) => PgExplainFormatter::new(options).format(input),
        None => BrewExplainFormatter::new(seams, statistics).format(input),
    }
}

#[cfg(test)]
mod tests {
    use brew_common::LogicalType;
    use brew_common::seam::{Registries, Settings};

    use super::{
        ExplainColumns, ExplainInput, Format, Options, Seams, Statistics, format_explain,
        xml_declared_type,
    };
    use crate::optimizer::pass::Context;
    use crate::plan::Plan;

    #[test]
    fn format_explain_dispatches_to_brew_and_postgres_formatters() {
        let plan = Plan::parse("Get memory.main.t AS t #0 [a::INTEGER]\n").expect("valid plan");
        let context = Context::new();
        let settings = Settings::new();
        let registries = Registries::new();
        let table_columns = |_: &str, _: &str, _: &str| None;
        let input = ExplainInput {
            plan: &plan,
            context: &context,
            table_columns: &table_columns,
            planning_ns: 0,
            run: None,
            physical_plan: None,
        };

        let brew = format_explain(
            &input,
            None,
            Seams::new(&settings, &registries),
            Statistics::NotAsked,
        );
        assert_eq!(brew.columns, ExplainColumns::KeyValue { key: "logical_plan" });
        assert!(brew.text.contains("Get memory.main.t"), "{}", brew.text);

        let pg_xml = format_explain(
            &input,
            Some(Options { format: Format::Xml, ..Options::default() }),
            Seams::new(&settings, &registries),
            Statistics::NotAsked,
        );
        assert_eq!(
            pg_xml.columns,
            ExplainColumns::SingleColumn {
                column_name: "QUERY PLAN",
                ty: LogicalType::Varchar,
                declared: Some(xml_declared_type()),
                split_lines: false,
            }
        );
        assert!(pg_xml.text.contains("<explain "), "{}", pg_xml.text);
    }
}
