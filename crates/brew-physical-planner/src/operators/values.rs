//! Physical literal-row source (`Values`).

use brew_pipeline::{GlobalSourceState, Morsel, Progress};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};

use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Physical `VALUES` leaf source producing evaluated expression rows.
#[derive(Debug, Clone)]
pub struct Values {
    /// Table index introduced by this `VALUES` clause.
    pub index: u32,
    /// Output field slice in the logical plan's field pool.
    pub columns: Slice,
    /// Row slice in the logical plan's row pool.
    pub rows: Slice,
    /// Flattened cell expression roots in row-major order.
    pub exprs: Vec<ExprRef>,
    /// Output layout with column bindings.
    pub output: Schema,
    /// Finite-output proof.
    pub provided: Properties,
}

impl Values {
    fn evaluate_rows<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, '_>,
        cancel: &brew_common::Cancel,
    ) -> Result<crate::OperatorStates<'q>> {
        let one = Chunk::with_rows(Vec::new(), 1)?;
        let source = Schema::empty();
        let types = self.output.types();
        let zone = ctx.session.session_time_zone();
        let rows = self.rows.len as usize;
        let mut chunks = Vec::with_capacity(rows.div_ceil(VECTOR_SIZE));
        // row at a time: each VALUES cell owns a different expression, including
        // volatile calls. Evaluate in SQL row order before packing each column.
        for start in (0..rows).step_by(VECTOR_SIZE) {
            cancel.check()?;
            let len = (rows - start).min(VECTOR_SIZE);
            let mut columns = vec![Vec::with_capacity(len); types.len()];
            for row in start..start + len {
                let at = row * types.len();
                let exprs = &self.exprs[at..at + types.len()];
                let cells = crate::evaluate_all_in_time_zone(ctx.plan, exprs, &source, &one, zone)?;
                for (column, cell) in columns.iter_mut().zip(cells) {
                    column.push(cell.value_at(0));
                }
            }
            let vectors = types
                .iter()
                .zip(columns)
                .map(|(ty, column)| Vector::from_values(ty.clone(), &column))
                .collect::<Result<Vec<_>>>()?;
            chunks.push(Chunk::with_rows(vectors, len)?);
        }
        Ok(crate::OperatorStates::source(Arc::new(LiteralRows::new(chunks))))
    }
}

impl PhysicalOperator for Values {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::SOURCE)
    }

    fn create_state<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, '_>,
    ) -> Result<crate::OperatorStates<'q>> {
        self.evaluate_rows(ctx, &brew_common::Cancel::new())
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        self.evaluate_rows(ctx, resources.cancel)
    }

    fn reads_storage(&self) -> bool {
        false
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_values(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "Values"
    }

    fn inputs(&self) -> &[usize] {
        &[]
    }

    fn schema(&self) -> &Schema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &self.exprs
    }

    fn validate(&self, _context: &OperatorContext<'_>) -> Result<()> {
        if self.output.width().checked_mul(self.rows.len as usize) != Some(self.exprs.len()) {
            return Err(Error::internal("physical Values expression count disagrees with rows"));
        }
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal("physical Values schema width disagrees with columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical Values takes no inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Values expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Prepared constants. Row counts remain explicit even when a row has no columns.
#[derive(Debug)]
pub(super) struct LiteralRows {
    next: AtomicU64,
    chunks: Vec<Chunk>,
}

impl LiteralRows {
    pub(super) fn new(chunks: Vec<Chunk>) -> Self {
        Self { next: AtomicU64::new(0), chunks }
    }
}

impl GlobalSourceState for LiteralRows {
    fn morsel(&self) -> Option<Morsel> {
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        (index < self.chunks.len() as u64).then(|| Morsel::new(index, index, index + 1))
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(self.chunks.len())
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        *out = self
            .chunks
            .get(morsel.cursor() as usize)
            .ok_or_else(|| Error::internal("literal row chunk out of range"))?
            .clone();
        morsel.advance(1);
        Ok(Progress::Done)
    }
}
