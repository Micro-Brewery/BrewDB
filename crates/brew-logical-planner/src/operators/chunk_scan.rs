//! A relation of already evaluated batches, used by the embedding and COPY interfaces.
use crate::{
    ColumnBinding, ExprRef, ExpressionScope, LogicalOperator, LogicalOperatorVisitor, NodeRef, Plan,
};
use brew_common::{Error, Field, LogicalType, Result};
use brew_vector::Chunk;
use std::sync::Arc;

/// Immutable, in-memory relation. Re-executing the plan creates a new cursor.
#[derive(Debug, Clone)]
pub struct ChunkScan {
    pub fields: Arc<[Field]>,
    pub chunks: Arc<[Chunk]>,
    pub index: u32,
}

impl LogicalOperator for ChunkScan {
    fn accept(&self, v: &mut dyn LogicalOperatorVisitor) {
        v.visit_chunk_scan(self);
    }
    fn keyword(&self) -> &'static str {
        "ChunkScan"
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|o| {
            self.index == o.index && self.fields == o.fields && Arc::ptr_eq(&self.chunks, &o.chunks)
        })
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("ChunkScan received inputs"));
        }
        Ok(())
    }
    fn validate(&self, _: &Plan, _: NodeRef) -> Result<()> {
        for chunk in self.chunks.iter() {
            if !chunk.types().iter().eq(self.fields.iter().map(|f| &f.ty)) {
                return Err(Error::invalid_input("input batch does not match the table"));
            }
        }
        Ok(())
    }
    fn print(&self, _: &Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        write!(out, " #{} batches={}", self.index, self.chunks.len())
    }
    fn visit_expressions(&self, _: &Plan, _: &mut dyn FnMut(ExprRef, ExpressionScope)) {}
    fn rewrite_expressions(
        &mut self,
        _: &mut Plan,
        _: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
    ) {
    }
    fn output_columns(&self, _: &Plan) -> Vec<(ColumnBinding, LogicalType)> {
        self.fields
            .iter()
            .enumerate()
            .map(|(i, f)| (ColumnBinding::new(self.index, i as u32), f.ty.clone()))
            .collect()
    }
}
