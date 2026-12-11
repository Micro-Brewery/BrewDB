//! The logical `Explain` operator.

use crate::explain::{Format, Options, Serialize, xml_declared_type};
use crate::operators::logical_operator::LogicalOperator;
use crate::plan::{ColumnBinding, NodeRef};
use brew_common::{Error, Field, LogicalType, Origin, Result};

/// `EXPLAIN` over a query plan.
///
/// Wraps the bound query plan so `EXPLAIN`, `EXPLAIN ANALYZE`, `EXPLAIN (STATISTICS)`,
/// `EXPLAIN (CODEGEN)`, and PostgreSQL `EXPLAIN (...)` flow through the standard query planning
/// and execution pipeline rather than a separate statement side-channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Explain {
    /// The query plan being explained.
    pub input: NodeRef,
    /// Table index introducing the explain output columns.
    pub index: u32,
    /// Whether to run the input plan and include execution measurements.
    pub analyze: bool,
    /// Whether to include planner statistics provenance and usage.
    pub statistics: bool,
    /// Whether to print compiled-engine codegen details.
    pub codegen: bool,
    /// PostgreSQL `EXPLAIN` options when operating under PostgreSQL explain semantics.
    pub postgres: Option<Options>,
}

impl Explain {
    /// Output fields produced by this explain operator.
    #[must_use]
    pub fn output_fields(&self) -> Vec<Field> {
        match self.postgres {
            Some(options) => {
                let ty = match options.format {
                    Format::Json => LogicalType::Json,
                    Format::Text | Format::Xml | Format::Yaml => LogicalType::Varchar,
                };
                vec![Field::new("QUERY PLAN", ty)]
            }
            None => vec![
                Field::new("explain_key", LogicalType::Varchar),
                Field::new("explain_value", LogicalType::Varchar),
            ],
        }
    }

    /// Column origins (carrying the PostgreSQL XML declared type for `FORMAT XML`).
    #[must_use]
    pub fn output_origins(&self) -> Vec<Option<Origin>> {
        match self.postgres {
            Some(options) if matches!(options.format, Format::Xml) => {
                vec![Some(Origin::column(0, 0, Some(xml_declared_type())))]
            }
            Some(_) => vec![None],
            None => vec![None, None],
        }
    }

    /// Whether this explain configuration always produces a single output row.
    #[must_use]
    pub const fn is_single_row(&self) -> bool {
        match self.postgres {
            Some(options) => matches!(options.format, Format::Json | Format::Xml),
            None => true,
        }
    }
}

impl LogicalOperator for Explain {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_explain(self);
    }

    fn keyword(&self) -> &'static str {
        "Explain"
    }

    fn arity(&self) -> usize {
        1
    }

    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.input),
            _ => None,
        }
    }

    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }

    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }

    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 1 {
            return Err(Error::internal("Explain received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, _plan: &crate::plan::Plan, _reference: NodeRef) -> Result<()> {
        Ok(())
    }

    fn print(&self, _plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        write!(out, " #{}", self.index)?;
        if self.postgres.is_none() && self.analyze {
            out.write_str(" analyze")?;
        }
        if self.statistics {
            out.write_str(" statistics")?;
        }
        if self.codegen {
            out.write_str(" codegen")?;
        }
        if let Some(pg) = self.postgres {
            out.write_str(" pg(format=")?;
            out.write_str(match pg.format {
                Format::Text => "text",
                Format::Xml => "xml",
                Format::Json => "json",
                Format::Yaml => "yaml",
            })?;
            if pg.analyze {
                out.write_str(", analyze")?;
            }
            if pg.verbose {
                out.write_str(", verbose")?;
            }
            if !pg.costs {
                out.write_str(", costs=false")?;
            }
            if pg.buffers {
                out.write_str(", buffers")?;
            }
            if pg.wal {
                out.write_str(", wal")?;
            }
            if pg.settings {
                out.write_str(", settings")?;
            }
            if pg.generic {
                out.write_str(", generic")?;
            }
            if pg.timing {
                out.write_str(", timing")?;
            }
            if pg.summary {
                out.write_str(", summary")?;
            }
            if pg.memory {
                out.write_str(", memory")?;
            }
            match pg.serialize {
                Serialize::None => {}
                Serialize::Text => out.write_str(", serialize=text")?,
                Serialize::Binary => out.write_str(", serialize=binary")?,
            }
            if pg.io {
                out.write_str(", io")?;
            }
            out.write_char(')')?;
        }
        Ok(())
    }

    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        _visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
    }

    fn rewrite_expressions(
        &mut self,
        _plan: &mut crate::plan::Plan,
        _rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
    }

    fn output_columns(&self, _plan: &crate::plan::Plan) -> Vec<(ColumnBinding, LogicalType)> {
        self.output_fields()
            .into_iter()
            .enumerate()
            .map(|(position, field)| {
                (
                    ColumnBinding::new(
                        self.index,
                        u32::try_from(position).expect("explain output width fits u32"),
                    ),
                    field.ty,
                )
            })
            .collect()
    }
}
