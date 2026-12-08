//! Streaming filters and markers for predicates evaluated by a selected scan.

use crate::plan::validation::single_input;
use crate::{FilterMode, TableScan};
use crate::{InputBindings, OperatorContext, PhysicalOperator, Properties, Schema};
use brew_common::{Error, LogicalType, Result};
use brew_expr::ExprRef;
use std::sync::Arc;

/// A filter with fixed placement, scoped executable inputs and an inherited layout.
#[derive(Debug, Clone)]
pub struct Filter {
    /// Child physical node.
    pub input: usize,
    /// Original predicate, retained for source mapping even when the scan evaluates it.
    pub predicate: ExprRef,
    /// Executable predicate bindings for this input.
    pub bindings: InputBindings,
    /// Selected evaluation placement.
    pub mode: FilterMode,
    /// Actual input-preserving output layout.
    pub output: Schema,
    /// Provided properties inherited from the input.
    pub provided: Properties,
}

impl PhysicalOperator for Filter {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_filter(self);
    }

    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(if self.mode == FilterMode::Scan {
            crate::ExecutionCapabilities::PASS_THROUGH
        } else {
            crate::ExecutionCapabilities::STREAM
        })
    }
    fn create_state<'a>(
        self: Arc<Self>,
        context: &crate::PrepareContext<'_>,
    ) -> Result<crate::OperatorStates<'a>> {
        if self.mode == FilterMode::Scan {
            return Ok(crate::OperatorStates::pass_through());
        }
        let input = context
            .input
            .ok_or_else(|| Error::internal("physical filter has no execution input"))?;
        let expressions = self.bindings.expressions(context.plan);
        let predicate = Prepared::one(&expressions, self.predicate, input)?;
        Ok(crate::OperatorStates::stream(self.prepare_state(context, predicate)?))
    }

    fn name(&self) -> &str {
        if self.mode == FilterMode::Scan { "Filter (in Scan)" } else { "Filter" }
    }
    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }
    fn schema(&self) -> &Schema {
        &self.output
    }
    fn properties(&self) -> Properties {
        self.provided
    }
    fn expressions(&self) -> &[ExprRef] {
        // The scan owns fused predicate evaluation and rewrites it exactly once.
        if self.mode == FilterMode::Scan { &[] } else { std::slice::from_ref(&self.predicate) }
    }
    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.input)?;
        if self.output != *child.output()
            || self.provided != child.node.properties()
            || context.expressions.expr_type(self.predicate) != &LogicalType::Boolean
        {
            return Err(Error::internal(
                "physical filter schema, properties or predicate type is invalid",
            ));
        }
        context.expressions.validate(&[self.predicate], child.output(), &self.bindings)?;
        if self.mode == FilterMode::Scan {
            let predicate =
                child.node.downcast_ref::<TableScan>().and_then(|s| s.predicate.as_ref());
            if !predicate
                .is_some_and(|p| p.logical == context.logical && p.predicate == self.predicate)
            {
                return Err(Error::internal("physical filter placement disagrees with its scan"));
            }
        }
        Ok(())
    }
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut filter = self.clone();
        filter.input = input;
        filter.output = child.output().clone();
        filter.provided = child.node.properties();
        if filter.mode == FilterMode::Scan {
            filter.predicate = child
                .node
                .downcast_ref::<TableScan>()
                .and_then(|s| s.predicate.as_ref())
                .ok_or_else(|| Error::internal("fused filter lost its scan predicate"))?
                .predicate;
        }
        filter.bindings = context.expressions.bind(&[filter.predicate], &filter.output)?;
        filter.validate(context)?;
        Ok(Arc::new(filter))
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if self.mode == FilterMode::Scan {
            if !roots.is_empty() {
                return Err(Error::internal("a fused predicate must be rewritten on its scan"));
            }
            return self.with_new_inputs(self.inputs(), context);
        }
        let [predicate] = roots else {
            return Err(Error::internal("physical filter requires one predicate"));
        };
        let mut filter = self.clone();
        filter.predicate = *predicate;
        filter.bindings = context.expressions.bind(roots, context.input(self.input)?.output())?;
        filter.validate(context)?;
        Ok(Arc::new(filter))
    }
}

use crate::planner::compaction_policy::{later_passes, marking_pays};
use crate::{Prepared, Scratch};
use brew_common::seam::{Context, SeamId};
use brew_pipeline::{Compaction, Gauge, Progress, narrow};
use brew_vector::Chunk;

/// Shared predicate program and policy for one execution of the original filter.
#[derive(Debug)]
pub struct FilterState {
    operator: Arc<Filter>,
    predicate: Prepared,
    compaction: &'static dyn Compaction,
    passes: u32,
    /// Whether the aggregate this feeds reads a marked chunk. See [`Chunk::marked`].
    marks: bool,
}

/// Everything one instance of a filter mutates, which is the predicate's scratch and the seam's.
#[derive(Debug)]
pub struct Filtering {
    scratch: Scratch,
    gauge: Gauge,
}

impl Filter {
    /// Create shared state for one execution of this physical filter.
    ///
    /// Also used by the explicit legacy-family adapter until those families own physical plans.
    ///
    /// # Errors
    /// Returns invalid compaction seam settings.
    pub fn prepare_state(
        self: Arc<Self>,
        context: &crate::PrepareContext<'_>,
        predicate: Prepared,
    ) -> Result<Arc<FilterState>> {
        let types = self.output.types();
        let compaction_context =
            Context::new(SeamId::ChunkCompaction, context.seams).with_types(&types);
        let compaction =
            brew_pipeline::compaction_registry().choose(&compaction_context)?.strategy();
        let state = FilterState {
            operator: self,
            predicate: predicate.in_session(context.session),
            compaction,
            passes: later_passes(context.plan, context.logical),
            marks: context.marking,
        };
        Ok(Arc::new(state))
    }
}
impl Filter {
    fn create_local_state(&self, state: &FilterState) -> Filtering {
        Filtering { scratch: state.predicate.scratch(), gauge: Gauge::new(state.passes) }
    }

    fn execute(
        &self,
        state: &FilterState,
        chunk: &mut Chunk,
        local: &mut Filtering,
    ) -> Result<Progress> {
        let kept = state.predicate.evaluate_filter(chunk, &mut local.scratch)?;
        if kept.len() != chunk.len() {
            if state.marks && marking_pays(kept.len(), chunk.len()) {
                let whole = std::mem::replace(chunk, Chunk::empty(&[]));
                *chunk = whole.marked(kept);
            } else {
                narrow(state.compaction, chunk, &kept, &mut local.gauge)?;
            }
        }
        Ok(Progress::More)
    }

    /// A pass over the rows for every step of the predicate that does anything to one.
    ///
    /// A comparison against a literal is one, and a filter of five of them under an `AND` is six.
    /// See [`Prepared::passes`].
    fn weight(&self, state: &FilterState) -> usize {
        state.predicate.passes()
    }
}

impl brew_pipeline::GlobalOperatorState for FilterState {
    fn local_state(&self) -> brew_pipeline::OperatorState {
        brew_pipeline::OperatorState::new(self.operator.create_local_state(self))
    }
    fn parallel(&self) -> bool {
        true
    }
    fn prepare_once(&self, _: &brew_pipeline::Lease<'_>) -> Result<()> {
        Ok(())
    }
    fn drains_once(&self) -> bool {
        false
    }
    fn may_stop(&self) -> bool {
        false
    }
    fn drain_once(&self, _: &mut dyn FnMut(&mut Chunk) -> Result<Progress>) -> Result<()> {
        Ok(())
    }
    fn push_state(
        &self,
        chunk: &mut Chunk,
        local: &mut brew_pipeline::OperatorState,
    ) -> Result<Progress> {
        self.operator.execute(self, chunk, local.downcast_mut::<Filtering>()?)
    }
    fn row_weight(&self) -> usize {
        self.operator.weight(self)
    }
}
