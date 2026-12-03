//! The logical MaterializedCte operator.

use crate::operator::LogicalOperator;
use crate::print::{write_identifier, write_schema};
use crate::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A `WITH name AS MATERIALIZED (...)`, which is run once and read wherever it is named.
///
/// The left input is the definition and the right input is the query that reads it. They are
/// in that order because that is the order they run in: the definition is a pipeline breaker
/// whichever operators are in it, since nothing above may start until the rows are all there.
///
/// A plain `WITH` is not this. The reference binary inlines one at every use whatever its
/// shape and however many times it is named, and the only decision left is whether the rows
/// are needed at all, which is why an unused one is dropped rather than run for nothing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MaterializedCte {
    /// The query whose rows are held.
    pub definition: NodeRef,
    /// The query that reads them, which is where every [`crate::CteScan`] for this one is.
    pub body: NodeRef,
    /// The name it was written with, which is what the printer and an error message say.
    pub name: StrRef,
    /// Which materialisation this is, matching the `cte` of the scans that read it.
    ///
    /// A number of its own rather than the table index, because a scan binds against its own
    /// index and two scans of one materialisation have two of those.
    pub cte: u32,
    /// The held columns with their types, into the field pool.
    pub columns: Slice,
}

impl LogicalOperator for MaterializedCte {
    fn keyword(&self) -> &'static str {
        "MaterializedCte"
    }
    fn arity(&self) -> usize {
        2
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.definition),
            1 => Some(self.body),
            _ => None,
        }
    }
    fn table_index(&self) -> Option<u32> {
        None
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 2 {
            return Err(Error::internal("MaterializedCte received an invalid input count"));
        }
        self.definition = inputs[0];
        self.body = inputs[1];
        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        let Self { name, columns, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        if name as usize >= plan.string_count() {
            return fail("names a string that is not in the table");
        }
        plan.checked_field_list(columns, reference)?;

        Ok(())
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        let Self { name, cte, columns, .. } = *self;

        out.write_char(' ')?;
        write_identifier(out, plan.string(name))?;
        write!(out, " @{cte} ")?;
        write_schema(plan, out, columns)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::Plan,
        _visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
    }
    fn rewrite_expressions(
        &mut self,
        _plan: &mut crate::Plan,
        _rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let MaterializedCte { body, .. } = *self;
        crate::schema::outputs(plan, body)
    }
}
