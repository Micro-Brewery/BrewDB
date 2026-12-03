//! The logical Get operator.

use crate::operator::LogicalOperator;
use crate::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A base table scan.
///
/// The projection is in `columns`, so a scan of two columns of a 105-column table is a two
/// column scan in the plan and not a filter over a wide one. `docs/specs/09-optimizer.md` section
/// 9.2 calls projection pushdown the difference between 20 GB and 200 MB on ClickBench, and
/// this is the field it pushes into.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Get {
    /// The catalog name.
    pub catalog: StrRef,
    /// The schema name.
    pub schema: StrRef,
    /// The table name.
    pub table: StrRef,
    /// The alias the query used, which is what an error message should say.
    pub alias: StrRef,
    /// The table index that this scan's columns bind against.
    pub index: u32,
    /// The projected columns with their types, into the field pool.
    pub columns: Slice,
}

impl LogicalOperator for Get {
    fn keyword(&self) -> &'static str {
        "Get"
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _position: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("Get received an invalid input count"));
        }

        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_get(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::get(plan, out, self)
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
        let Get { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| (crate::schema::binding(index, position), field.ty.clone()))
            .collect()
    }
    fn seams(&self) -> &'static [brew_seam::SeamId] {
        use brew_seam::SeamId;
        &[SeamId::VectorForm, SeamId::ScanMaterialisation]
    }
}
