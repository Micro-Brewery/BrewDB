//! The logical Fetch operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr, write_expr_list, write_schema};
use crate::plan::{ExprRef, NodeRef, Slice};
use brew_common::{Error, LogicalType, Result};

/// The columns of rows something below already picked out, read back from the file by ordinal.
///
/// This is the top half of late materialisation. A `SELECT * FROM hits ORDER BY EventTime LIMIT
/// 10` over a hundred and five columns needs one column to decide which ten rows win and all
/// hundred and five of those ten rows afterwards, and a plan that carries the wide rows through
/// the top N reads the whole file to throw almost all of it away. The rewrite in
/// `brew-optimizer`'s `late` module narrows the scan under the top N to the ordering columns plus the
/// row's ordinal inside its file, and puts this above it to read the rest for the rows that
/// survived.
///
/// The ordinals come out of the input rather than being counted here, because the operator that
/// counted them is the scan and everything between the scan and here may have dropped rows. The
/// column that holds them is [`Self::row`], and the scan produced it because the rewrite
/// turned `file_row_number` on.
///
/// The produced columns are the whole row and not only the deferred part, so the answer is one
/// read of the file at the ordinals rather than a stitch of what was carried with what was
/// fetched. That costs the ordering column a second read of a few pages and saves the plan above
/// this from having any idea the rewrite happened.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fetch {
    /// The input, which carries each row's ordinal inside the file.
    pub input: NodeRef,
    /// The table index the produced columns bind against, which is the one the node this
    /// replaced produced, so that nothing above has to be rebound.
    pub index: u32,
    /// The file, into the expression list pool. One constant path, because a row ordinal only
    /// says which row when there is one file it could be in.
    pub args: Slice,
    /// The produced columns with their types, into the field pool.
    pub columns: Slice,
    /// The input column holding the ordinal, which has to be `BIGINT`.
    pub row: ExprRef,
}

impl LogicalOperator for Fetch {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_fetch(self);
    }
    fn keyword(&self) -> &'static str {
        "Fetch"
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
            return Err(Error::internal("Fetch received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { args, columns, row, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        plan.checked_field_list(columns, reference)?;
        if plan.checked_expr_list(args, reference)?.len() != 1 {
            return fail("reads other than exactly one file, which no ordinal identifies");
        }
        plan.checked_expr(row, reference)?;
        if *plan.expr_type(row) != LogicalType::BigInt {
            return fail("takes its ordinals from an expression that is not BIGINT");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, args, columns, row, .. } = *self;

        out.write_str(" args=")?;
        write_expr_list(plan, out, args)?;
        out.write_str(" row=")?;
        write_expr(plan, out, row)?;
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.args) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
        visit(self.row, crate::plan::ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(&mut crate::plan::Plan, ExprRef) -> ExprRef,
    ) {
        self.args = crate::plan::expressions::list(plan, self.args, rewrite);
        self.row = rewrite(plan, self.row);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, LogicalType)> {
        let Fetch { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            })
            .collect()
    }
}
