//! Named materialization and its producer.
use super::Buffered;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, StrRef};

use std::sync::Arc;

/// Physical materialized CTE coordinator (`MaterializedCte`).
#[derive(Debug, Clone)]
pub struct MaterializedCte {
    /// Pair of `[definition, body]` physical input indices.
    pub inputs: [usize; 2],
    /// CTE name token.
    pub name: StrRef,
    /// CTE identifier matched by [`crate::CteScan`].
    pub cte: u32,
    /// Materialized column definitions slice.
    pub columns: Slice,
    /// Output layout (inherited from `body`).
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for MaterializedCte {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::Materialize)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_materialized_cte(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "MaterializedCte"
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
    }

    fn schema(&self) -> &BoundSchema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &[]
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let definition = context.input(self.inputs[0])?;
        let body = context.input(self.inputs[1])?;
        if self.provided
            != Properties::combine(definition.node.properties(), body.node.properties())
        {
            return Err(Error::internal("physical properties disagree with inputs"));
        }
        if body.output() != &self.output {
            return Err(Error::internal("physical MaterializedCte schema disagrees with its body"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [definition, body] = *inputs else {
            return Err(Error::internal("physical MaterializedCte requires two inputs"));
        };
        let definition_node = context.input(definition)?;
        let body_node = context.input(body)?;
        let mut updated = self.clone();
        updated.provided =
            Properties::combine(definition_node.node.properties(), body_node.node.properties());
        updated.inputs = [definition, body];
        updated.output = body_node.output().clone();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical MaterializedCte owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

impl MaterializedCte {
    /// Collect the definition once, keeping a separate cursor for each scan of the body.
    #[must_use]
    pub fn prepare_definition<'q>(
        &self,
        memory: &brew_common::Memory,
    ) -> (Arc<dyn brew_pipeline::GlobalSinkState + 'q>, Buffered) {
        let (sink, chunks) = super::common::gather::Keep::new(memory);
        // Reserve replay before the binding escapes, even when its first scan
        // will only be opened later by a recursive round. Only Keep can publish.
        (Arc::new(sink), chunks.reader())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{ErrorCode, LogicalType, Memory, Value};
    use brew_pipeline::{GlobalSourceState, Lease};
    use brew_vector::{Chunk, Data, Vector};

    fn definition() -> MaterializedCte {
        MaterializedCte {
            inputs: [0, 1],
            name: 0,
            cte: 1,
            columns: Slice { start: 0, len: 1 },
            output: BoundSchema::empty(),
            provided: Properties { boundedness: crate::Boundedness::Finite },
        }
    }

    fn chunk(i: i32) -> Chunk {
        let column = Vector::flat(LogicalType::Integer, Data::Int32(vec![i].into())).unwrap();
        Chunk::new(vec![column]).unwrap()
    }

    #[test]
    fn only_the_sink_publishes_and_only_readers_retain_the_result() -> Result<()> {
        let memory = Memory::unlimited();
        let (sink, binding) = definition().prepare_definition(&memory);
        assert!(binding.fill(vec![]).is_err());
        let mut local = sink.local_state();
        let mut input = chunk(1);
        let bytes = input.footprint() as u64;
        sink.sink_taking_state(&mut input, &mut local)?;
        assert!(input.is_empty());
        sink.combine_state(local)?;
        assert!(binding.at(0).is_err());
        sink.finalize_state(&Lease::alone())?;
        assert!(binding.take().is_err());
        assert!(sink.finalize_state(&Lease::alone()).is_err());
        assert!(sink.combine_state(sink.local_state()).is_err());

        let first = binding.reader();
        let last = binding.reader();
        drop(binding);
        drop(first);
        assert_eq!(memory.used(), bytes);
        assert_eq!(last.at(0)?.unwrap().value_at(0, 0), Value::Integer(1));
        drop(last);
        assert_eq!(memory.used(), 0);
        drop(sink);
        Ok(())
    }

    #[test]
    fn concurrent_scans_replay_each_chunk_in_order() -> Result<()> {
        let (sink, binding) = definition().prepare_definition(&Memory::unlimited());
        let readers = [binding.reader(), binding.reader()];
        let mut local = sink.local_state();
        for i in 0..64 {
            sink.sink_state(&chunk(i), &mut local)?;
        }
        sink.combine_state(local)?;
        sink.finalize_state(&Lease::alone())?;
        let start = &std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for reader in readers {
                scope.spawn(move || {
                    start.wait();
                    let mut out = Chunk::empty(&[]);
                    for i in 0..64 {
                        reader.read(&mut reader.morsel().unwrap(), &mut out).unwrap();
                        assert_eq!(out.value_at(0, 0), Value::Integer(i));
                    }
                    assert!(reader.morsel().is_none());
                });
            }
        });
        Ok(())
    }

    #[test]
    fn abort_discards_combined_chunks_without_publishing_a_prefix() -> Result<()> {
        let mut input = chunk(1);
        let memory = Memory::with_limit(input.footprint() as u64);
        let (sink, binding) = definition().prepare_definition(&memory);
        let mut local = sink.local_state();
        sink.sink_state(&input, &mut local)?;
        sink.combine_state(local)?;
        let error = sink.sink_taking_state(&mut input, &mut sink.local_state()).unwrap_err();
        assert_eq!(error.code(), ErrorCode::OutOfMemory);
        assert_eq!(input.len(), 1);
        sink.abort_state(&error);
        assert_eq!(memory.used(), 0);
        assert_eq!(sink.finalize_state(&Lease::alone()).unwrap_err(), error);
        assert!(binding.at(0).is_err());
        Ok(())
    }
}
