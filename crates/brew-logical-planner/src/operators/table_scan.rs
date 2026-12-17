//! The logical TableScan operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_identifier, write_schema};
use crate::plan::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A base table scan.
///
/// The projection is in `columns`, so a scan of two columns of a 105-column table is a two
/// column scan in the plan and not a filter over a wide one. `docs/specs/history/09-optimizer.md` section
/// 9.2 calls projection pushdown the difference between 20 GB and 200 MB on ClickBench, and
/// this is the field it pushes into.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CatalogScan {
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

/// One logical scan operator. Only a catalog source has a persistent table identity.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TableScan {
    Catalog(CatalogScan),
    Function(super::TableFunction),
}

impl TableScan {
    #[must_use]
    pub fn index(&self) -> u32 {
        match self {
            Self::Catalog(scan) => scan.index,
            Self::Function(scan) => scan.index,
        }
    }

    #[must_use]
    pub fn columns(&self) -> Slice {
        match self {
            Self::Catalog(scan) => scan.columns,
            Self::Function(scan) => scan.columns,
        }
    }

    pub fn set_columns(&mut self, columns: Slice) {
        match self {
            Self::Catalog(scan) => scan.columns = columns,
            Self::Function(scan) => scan.columns = columns,
        }
    }
}

impl LogicalOperator for TableScan {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_table_scan(self);
    }
    fn keyword(&self) -> &'static str {
        // Keep the function spelling so textual plans continue to carry arguments and options.
        match self {
            Self::Catalog(_) => "TableScan",
            Self::Function(_) => "TableFunction",
        }
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _position: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index())
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("TableScan received an invalid input count"));
        }

        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let scan = match self {
            Self::Function(call) => return call.validate(plan, reference),
            Self::Catalog(scan) => scan,
        };
        let CatalogScan { catalog, schema, table, alias, columns, .. } = *scan;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        for name in [catalog, schema, table, alias] {
            if name as usize >= plan.string_count() {
                return fail("names a string that is not in the table");
            }
        }
        plan.checked_field_list(columns, reference)?;

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let scan = match self {
            Self::Function(call) => return call.print(plan, out),
            Self::Catalog(scan) => scan,
        };
        let CatalogScan { catalog, schema, table, alias, index, columns } = *scan;

        out.write_char(' ')?;
        write_identifier(out, plan.string(catalog))?;
        out.write_char('.')?;
        write_identifier(out, plan.string(schema))?;
        out.write_char('.')?;
        write_identifier(out, plan.string(table))?;
        out.write_str(" AS ")?;
        write_identifier(out, plan.string(alias))?;
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        if let Self::Function(call) = self {
            call.visit_expressions(plan, visit);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
        if let Self::Function(call) = self {
            call.rewrite_expressions(plan, rewrite);
        }
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let (index, columns) = (self.index(), self.columns());

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            })
            .collect()
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        match self {
            Self::Catalog(_) => &[SeamId::VectorForm, SeamId::ScanMaterialisation],
            Self::Function(_) => &[],
        }
    }
    fn supports_filter_pushdown(&self) -> bool {
        matches!(self, Self::Catalog(_))
    }
}
