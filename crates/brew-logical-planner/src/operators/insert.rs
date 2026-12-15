//! A bound, terminal table write. Only its input can be optimized as a query.
use crate::{
    ColumnBinding, ExprRef, ExpressionScope, LogicalOperator, LogicalOperatorVisitor, NodeRef, Plan,
};
use brew_catalog::QualifiedName;
use brew_common::{Error, Field, LogicalType, Result};
use std::sync::Arc;

/// Resolved table identity and expected input layout. Checked again under the writer lock.
#[derive(Debug, Clone, PartialEq)]
pub struct InsertTarget {
    pub name: QualifiedName,
    pub oid: i64,
    pub fields: Arc<[Field]>,
}

/// A write consumes all input columns even when only a row count is returned.
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    pub input: NodeRef,
    pub target: InsertTarget,
    pub output: Arc<[Field]>,
    pub index: u32,
}

impl Plan {
    /// Close the input relation with its statement's write. Result expressions retain their
    /// own arena in the bound statement.
    pub fn insert_into(&mut self, target: InsertTarget, returning: Option<&[Field]>) {
        let output = match returning {
            Some(fields) => Arc::from(fields),
            None => Arc::from([Field::new("Count", LogicalType::BigInt)]),
        };
        let index = (0..self.node_count() as u32)
            .filter_map(|i| self.node(i).table_index())
            .max()
            .map_or(0, |i| i.saturating_add(1));
        let root = self.add_node(Insert { input: self.root(), target, output, index });
        self.set_root(root);
    }
}

impl LogicalOperator for Insert {
    fn accept(&self, v: &mut dyn LogicalOperatorVisitor) {
        v.visit_insert(self);
    }
    fn keyword(&self) -> &'static str {
        "Insert"
    }
    fn arity(&self) -> usize {
        1
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        (position == 0).then_some(self.input)
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>() == Some(self)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        let [input] = inputs else {
            return Err(Error::internal("Insert expects one input"));
        };
        self.input = *input;
        Ok(())
    }
    fn validate(&self, plan: &Plan, _: NodeRef) -> Result<()> {
        let columns = plan.node(self.input).output_columns(plan);
        if !columns.iter().map(|(_, ty)| ty).eq(self.target.fields.iter().map(|f| &f.ty)) {
            return Err(Error::internal("Insert input does not match the bound table"));
        }
        Ok(())
    }
    fn print(&self, _: &Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let name = &self.target.name;
        write!(out, " {}.{}.{}", name.catalog, name.schema, name.table)
    }
    fn visit_expressions(&self, _: &Plan, _: &mut dyn FnMut(ExprRef, ExpressionScope)) {}
    fn rewrite_expressions(
        &mut self,
        _: &mut Plan,
        _: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
    ) {
    }
    fn output_columns(&self, _: &Plan) -> Vec<(ColumnBinding, LogicalType)> {
        self.output
            .iter()
            .enumerate()
            .map(|(i, f)| (ColumnBinding::new(self.index, i as u32), f.ty.clone()))
            .collect()
    }
}
