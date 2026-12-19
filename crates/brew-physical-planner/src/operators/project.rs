//! Streaming projection nodes with scoped executable bindings.

use crate::plan::validation::single_input;
use crate::{InputBindings, OperatorContext, PhysicalOperator, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ColumnBinding, ExprRef};
use std::sync::Arc;

/// A selected projection; expressions and logical output identities retain their original owners.
#[derive(Debug, Clone)]
pub struct Project {
    /// Child physical node.
    pub input: usize,
    /// Expression roots in output order.
    pub exprs: Vec<ExprRef>,
    /// Executable bindings for the child's layout.
    pub bindings: InputBindings,
    /// Output fields and logical identities.
    pub output: BoundSchema,
    /// Finite-input proof inherited from its child.
    pub provided: Properties,
}
impl PhysicalOperator for Project {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_project(self);
    }

    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }
    fn create_state<'a>(
        self: Arc<Self>,
        context: &crate::PrepareContext<'_, '_>,
    ) -> Result<crate::OperatorStates<'a>> {
        let input = context.input(0)?;
        let expressions = self.bindings.expressions(context.plan);
        let prepared = ExpressionExecutor::new(&expressions, &self.exprs, input)?;
        Ok(crate::OperatorStates::stream(self.prepare_state(context, prepared)))
    }

    fn name(&self) -> &str {
        "Project"
    }
    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }
    fn schema(&self) -> &BoundSchema {
        &self.output
    }
    fn properties(&self) -> Properties {
        self.provided
    }
    fn expressions(&self) -> &[ExprRef] {
        &self.exprs
    }
    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.input)?;
        if self.exprs.len() != self.output.width()
            || self
                .exprs
                .iter()
                .zip(self.output.fields())
                .any(|(&expr, field)| context.expressions.expr_type(expr) != &field.ty)
        {
            return Err(Error::internal(
                "physical projection schema does not match its expressions",
            ));
        }
        if self.provided != child.node.properties() {
            return Err(Error::internal("physical projection properties disagree with its input"));
        }
        context.expressions.validate(&self.exprs, child.output(), &self.bindings)
    }
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut project = self.clone();
        project.input = input;
        project.provided = child.node.properties();
        project.bindings = context.expressions.bind(&project.exprs, child.output())?;
        project.validate(context)?;
        Ok(Arc::new(project))
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.output.width() {
            return Err(Error::internal("physical projection rewrite changed its output arity"));
        }
        let mut project = self.clone();
        project.exprs = roots.to_vec();
        let mut fields = self.output.fields().to_vec();
        for (field, &expr) in fields.iter_mut().zip(roots) {
            field.ty = context.expressions.expr_type(expr).clone();
        }
        project.output = BoundSchema::new(fields, self.output.bindings().to_vec())?;
        project.bindings = context.expressions.bind(roots, context.input(self.input)?.output())?;
        project.validate(context)?;
        Ok(Arc::new(project))
    }
}

use brew_expr::{ExpressionExecutor, ExpressionState};
use brew_pipeline::Progress;
use brew_vector::{Chunk, Selection};

/// Shared projection program and error policy for one execution of the original operator.
#[derive(Debug)]
pub struct ProjectState {
    operator: Arc<Project>,
    exprs: ExpressionExecutor,
    /// Whether a chunk with a row that fails hands on the rows before that row, as PostgreSQL
    /// sends the rows it made before an error.
    before: bool,
    /// A PostgreSQL projection with observable calls must respect downstream demand.
    volatile: bool,
    /// All prepared steps can run ahead when the root orders errors.
    read_ahead: bool,
}

/// What one instance of a projection holds between two chunks.
#[derive(Debug, Default)]
pub struct Projecting {
    scratch: ExpressionState,
    /// The error of a row, held while the rows before it go on.
    failed: Option<Error>,
    /// Unconsumed input and the next row, only while the driver is resuming this projection.
    pending: Option<(Chunk, usize)>,
}

impl Project {
    /// Current input expression for an output binding, using the same slot as execution.
    pub(crate) fn expression_for(&self, binding: ColumnBinding) -> Option<ExprRef> {
        self.exprs.get(self.output.position_of(binding)?).copied()
    }

    /// Create shared state for one execution of this physical projection.
    #[must_use]
    pub fn prepare_state(
        self: Arc<Self>,
        context: &crate::PrepareContext<'_, '_>,
        exprs: ExpressionExecutor,
    ) -> Arc<ProjectState> {
        let before = context.session.postgres().is_some()
            && self.exprs.iter().any(|&expr| context.plan.bound_expr(expr).can_throw());
        let volatile = before
            && self
                .exprs
                .iter()
                .any(|&expr| brew_functions::scalar::evaluation::volatile(context.plan, expr));
        let read_ahead = before && !volatile && exprs.supports_read_ahead();
        let state = ProjectState {
            operator: self,
            exprs: exprs.in_session(context.session),
            before,
            volatile,
            read_ahead,
        };
        Arc::new(state)
    }
}
impl ProjectState {
    /// The rows of `chunk` before the first row that fails, and the error of that row.
    ///
    /// The steps run over longer and longer starts of the chunk, cut in half each time, so a chunk
    /// of a thousand rows runs them about ten times. This is only done after a step failed.
    fn before(
        &self,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        mut error: Error,
    ) -> Result<(Option<Chunk>, Error)> {
        let start = |rows: usize| chunk.clone().select(&Selection::identity(rows));
        // The first `good` rows run, and the first `bad` rows do not.
        let (mut good, mut bad) = (0, chunk.len());
        while bad - good > 1 {
            let middle = good + (bad - good) / 2;
            match self.exprs.project(&mut start(middle)?, scratch) {
                Ok(_) => good = middle,
                Err(failed) => (bad, error) = (middle, failed),
            }
        }
        if good == 0 {
            return Ok((None, error));
        }
        let mut columns = Vec::with_capacity(self.exprs.len());
        self.exprs.evaluate(&start(good)?, scratch, &mut columns)?;
        Ok((Some(Chunk::with_rows(columns, good)?), error))
    }
}

impl Project {
    fn create_local_state(&self, state: &ProjectState) -> Projecting {
        Projecting { scratch: state.exprs.scratch(), ..Projecting::default() }
    }

    fn execute(
        &self,
        state: &ProjectState,
        chunk: &mut Chunk,
        row_at_a_time: bool,
        local: &mut Projecting,
    ) -> Result<Progress> {
        if let Some(error) = local.failed.take() {
            return Err(error);
        }
        // A skipped row can fail, and a downstream limit can finish before the next row.
        // Deliver each volatile result once, without speculating past either boundary.
        let mut progress = Progress::More;
        if row_at_a_time && (local.pending.is_some() || chunk.len() > 1) {
            let (input, row) = match local.pending.take() {
                Some(pending) => pending,
                None => (std::mem::replace(chunk, Chunk::empty(&[])).settled()?, 0),
            };
            if input.is_empty() {
                *chunk = input;
            } else {
                let columns =
                    input.columns().iter().map(|v| v.slice(row, 1)).collect::<Result<Vec<_>>>()?;
                *chunk = Chunk::with_rows(columns, 1)?;
                if row + 1 < input.len() {
                    local.pending = Some((input, row + 1));
                    progress = Progress::Again;
                }
            }
        }
        let mut columns = Vec::with_capacity(state.exprs.len());
        let rows = chunk.len();
        match state.exprs.project(chunk, &mut local.scratch) {
            Ok(result) => result.finish(&mut columns)?,
            Err(error) => {
                if !state.before || row_at_a_time || chunk.kept().is_some() {
                    return Err(error);
                }
                // The rows before the error go on, and the error comes at the next call, which is
                // after those rows went through everything below. A limit below that has its rows by
                // then stops the query, and the error is not seen, as in PostgreSQL.
                let (rows, error) = state.before(chunk, &mut local.scratch, error)?;
                let Some(rows) = rows else {
                    return Err(error);
                };
                *chunk = rows;
                local.failed = Some(error);
                return Ok(Progress::Again);
            }
        }
        *chunk = Chunk::with_rows(columns, rows)?;
        Ok(progress)
    }

    /// A pass over the rows for every step that does anything to one. See [`ExpressionExecutor::passes`].
    ///
    /// A projection that only names columns answers zero, which is what most of them are and what
    /// the rule above the scan was calibrated against.
    fn weight(&self, state: &ProjectState) -> usize {
        state.exprs.passes()
    }
}

impl brew_pipeline::GlobalOperatorState for ProjectState {
    fn local_state(&self) -> brew_pipeline::OperatorState {
        brew_pipeline::OperatorState::new(self.operator.create_local_state(self))
    }
    fn parallel(&self) -> bool {
        // Without an ordered error path, a later failure would truncate the prefix.
        !self.before
    }
    fn parallel_with_ordered_errors(&self) -> bool {
        self.read_ahead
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
        let row_at_a_time = self.volatile && local.downstream_may_stop();
        self.operator.execute(self, chunk, row_at_a_time, local.downcast_mut::<Projecting>()?)
    }
    fn row_weight(&self) -> usize {
        self.operator.weight(self)
    }
}
