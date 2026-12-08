//! Logical leaf scan bound against a registered [`brew_storage::table_function::TableFunction`].

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_storage::table_function::{TableFunction, TableFunctionBindData};

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_identifier, write_schema};
use crate::plan::{NodeRef, Slice};

/// A bound logical leaf scan backed by an extensible [`TableFunction`] and its
/// [`TableFunctionBindData`].
///
/// Dispatches through [`crate::operators::LogicalOperatorVisitor::visit_extension`] and lowers
/// directly to [`brew_physical_planner::DataSourceScan`] without requiring hardcoded enum entries.
#[derive(Debug, Clone)]
pub struct DataSourceScan {
    /// The table index that this scan's columns bind against.
    pub index: u32,
    /// Canonical lowercase name of the invoked table function.
    pub name: String,
    /// Registered table function that creates the physical [`brew_storage::datasource::DataSource`].
    pub function: Arc<dyn TableFunction>,
    /// Immutable bind data produced at bind time.
    pub bind_data: Arc<dyn TableFunctionBindData>,
    /// Produced output columns stored in the plan's field pool.
    pub columns: Slice,
}

impl LogicalOperator for DataSourceScan {
    fn keyword(&self) -> &'static str {
        "DataSourceScan"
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
        other.downcast_ref::<Self>().is_some_and(|other| {
            self.index == other.index
                && self.name == other.name
                && self.columns == other.columns
                && Arc::ptr_eq(&self.bind_data, &other.bind_data)
        })
    }

    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("DataSourceScan received an invalid input count"));
        }
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        plan.checked_field_list(self.columns, reference)?;
        Ok(())
    }

    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        out.write_char(' ')?;
        write_identifier(out, &self.name)?;
        write!(out, " #{} ", self.index)?;
        write_schema(plan, out, self.columns)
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
        _rewrite: &mut dyn FnMut(&mut crate::plan::Plan, crate::plan::ExprRef) -> crate::plan::ExprRef,
    ) {
    }

    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        plan.field_list(self.columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(self.index, position), field.ty.clone())
            })
            .collect()
    }
}
