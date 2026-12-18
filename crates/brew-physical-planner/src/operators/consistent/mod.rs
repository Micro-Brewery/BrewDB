//! Full reduction over a join tree.
mod reduction;
use super::join::sideways::Sideways;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Memory, Result};
use brew_expr::{BoundSchema, ExprRef, Slice};
use brew_logical_planner::{NodeRef, Plan};
use brew_pipeline::{GlobalSinkState, GlobalSourceState};
use reduction::{ConsistentSink, ConsistentSource, Reduction};
use std::sync::Arc;

/// Physical Yannakakis full-reducer extreme-over-join operator (`Consistent`).
#[derive(Debug, Clone)]
pub struct Consistent {
    /// Output table index.
    pub index: u32,
    /// Output columns slice in the logical plan's field pool.
    pub columns: Slice,
    /// Index into `Plan::reducers`.
    pub reducer: u32,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties of the reduction over its hidden inputs.
    pub provided: Properties,
}

impl PhysicalOperator for Consistent {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::SOURCE)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_consistent(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "Consistent"
    }

    fn inputs(&self) -> &[usize] {
        &[]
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

    fn validate(&self, _context: &OperatorContext<'_>) -> Result<()> {
        if self.provided.boundedness != crate::Boundedness::Unknown {
            return Err(Error::internal("physical Consistent input termination is unproven"));
        }
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal("physical Consistent schema width disagrees with columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical Consistent takes no direct inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical Consistent owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// One reducer input, including the row filters supplied by earlier inputs.
#[derive(Debug)]
pub struct ReductionInput<'q> {
    /// Logical plan root of the relation.
    pub logical: NodeRef,
    /// Positions of the input stages that must have finished first.
    pub after: Vec<usize>,
    /// Bindings to attach to this relation's scan before it is opened.
    pub filters: Vec<(u32, Arc<Sideways<'q>>)>,
    /// Collect rows for this relation.
    pub sink: Arc<dyn GlobalSinkState + 'q>,
}

/// A reduction shares one set of keys and extremes across all its leaf collectors.
#[derive(Debug)]
pub struct ReductionPlan<'q> {
    /// Leaf stages in dependency order.
    pub inputs: Vec<ReductionInput<'q>>,
    /// Read the answer after all collectors have finished.
    pub source: Arc<dyn GlobalSourceState + 'q>,
}

impl Consistent {
    /// Build one independent reducer and wire the forward and backward passes.
    ///
    /// # Errors
    /// Returns an error for invalid reducer edges or incompatible storage bindings.
    pub fn prepare_reduction<'q>(
        &self,
        plan: &Plan,
        memory: &Memory,
        fetches: Vec<Option<(&'q dyn brew_storage::engine::TableStorage, usize)>>,
        counters: Arc<brew_common::metrics::Counters>,
    ) -> Result<ReductionPlan<'q>> {
        let tree = plan.reducer(self.reducer);
        if fetches.len() != tree.extremes.len() {
            return Err(Error::internal("missing bindings for reducer extremes"));
        }
        let shared = Arc::new(Reduction::new(tree, self.output.types(), memory)?);
        let mut inputs = Vec::with_capacity(tree.leaves.len());
        let mut filters = vec![Vec::new(); tree.leaves.len()];
        let mut dependencies = vec![Vec::new(); tree.leaves.len()];
        for (at, leaf) in tree.leaves.iter().enumerate() {
            let position =
                u32::try_from(at).map_err(|_| Error::internal("too many reducer leaves"))?;
            let after = &mut dependencies[at];
            after.extend(
                tree.children(position)
                    .filter(|&(child, _)| child < position)
                    .map(|(child, _)| child as usize),
            );
            if let Some(edge) = leaf.parent.filter(|_| tree.trailing(position)) {
                after.push(edge.leaf as usize);
            }
            after.sort_unstable();
            after.dedup();
            if after.iter().any(|&source| source >= at) {
                return Err(Error::internal("forward dependency in reducer"));
            }
            let after = std::mem::take(after);
            let mut feeds = Vec::new();
            for (reader, column) in shared.readers(at) {
                if reader <= at || reader >= tree.leaves.len() {
                    return Err(Error::internal("invalid reducer reader"));
                }
                let feed = Sideways::new();
                filters[reader].push((column, Arc::clone(&feed)));
                dependencies[reader].push(at);
                feeds.push(feed);
            }
            inputs.push(ReductionInput {
                logical: leaf.input,
                after,
                filters: std::mem::take(&mut filters[at]),
                sink: Arc::new(ConsistentSink::new(
                    Arc::clone(&shared),
                    at,
                    feeds,
                    fetches.clone(),
                )),
            });
        }
        Ok(ReductionPlan {
            inputs,
            source: Arc::new(ConsistentSource::new(shared, fetches).watched(counters)),
        })
    }
}
