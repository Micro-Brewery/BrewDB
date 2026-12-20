//! LIMIT with ties on the ordering keys.
use super::limit::{edge, state::LimitStream};
use crate::plan::{ordering::satisfies_ties, validation::single_input};
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprAccess, ExprRef, ExpressionExecutor, Slice, SortKey};
use brew_logical_planner::Bound;
use std::sync::Arc;

/// Streaming limit over sorted rows preserving ties on `keys` (`FETCH FIRST n ROWS WITH TIES`).
#[derive(Debug, Clone)]
pub struct LimitTies {
    /// Child physical node.
    pub input: usize,
    /// Sort keys slice defining tie equivalence.
    pub keys: Slice,
    /// Row count bound before ties.
    pub count: Bound,
    /// Offset bound.
    pub offset: Bound,
    /// Expressions owned by this operator (key expressions and any dynamic bounds).
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl LimitTies {
    fn split_expressions(&self) -> Result<(&[ExprRef], &[ExprRef])> {
        self.exprs
            .split_at_checked(self.keys.len as usize)
            .ok_or_else(|| Error::internal("missing limit tie expressions"))
    }

    pub(crate) fn effective_keys<'a>(
        &'a self,
        source: &'a dyn ExprAccess,
    ) -> Result<impl ExactSizeIterator<Item = SortKey> + 'a> {
        let (keys, _) = self.split_expressions()?;
        super::common::order::sort_keys(source, self.keys, keys)
    }
}

impl PhysicalOperator for LimitTies {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }

    fn create_state<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, '_>,
    ) -> Result<crate::OperatorStates<'q>> {
        let input = ctx.input(0)?;
        let (keys, _) = self.split_expressions()?;
        let limit = LimitStream::new(
            edge(ctx.plan, self.count, input)?,
            edge(ctx.plan, self.offset, input)?,
        )
        .with_ties(ExpressionExecutor::new(ctx.plan, keys, input)?)
        .in_session(ctx.session);
        Ok(crate::OperatorStates::stream(Arc::new(limit)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit_ties(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "LimitTies"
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
        if child.output() != &self.output || self.provided != child.node.properties() {
            return Err(Error::internal("physical LimitTies schema disagrees with its input"));
        }
        let (keys, bounds) = self.split_expressions()?;
        if self.count == Bound::All {
            return Err(Error::internal("physical LimitTies requires a count"));
        }
        context.expressions.bind(keys, child.output())?;
        // WITH TIES stops at the first different row. A changed equality key is
        // safe only when the sort supplying that order changed with it.
        let source = context.expressions.source()?;
        // Sort and LimitTies evaluate keys separately. Only allow replacing a
        // key with an already materialized column or literal. Computed keys
        // may be volatile and need a projection below both operators.
        let original = source.sort_key_list(self.keys);
        let previous = context.original().and_then(|node| node.downcast_ref::<Self>());
        // A replacement can supply a new options slice as well as new roots.
        // Its arena expressions alone cannot establish that a key is unchanged.
        if original.iter().zip(keys).enumerate().any(|(i, (key, &root))| {
            !source.is_column(root)
                && !source.expression(root).is::<brew_expr::ConstantExpr>()
                && (root != key.expr
                    || previous.is_some_and(|old| old.exprs.get(i) != Some(&root))
                    || source.bound_expr(root).is_volatile())
        }) {
            return Err(Error::not_implemented("computed LimitTies keys require replanning"));
        }
        if !satisfies_ties(context, self)? {
            return Err(Error::not_implemented(
                "physical LimitTies keys require a matching sort or replanning",
            ));
        }
        super::limit::validate_bounds(
            context,
            child.output(),
            bounds,
            self.count.read(),
            self.offset,
        )
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut updated = self.clone();
        updated.input = input;
        updated.output = child.output().clone();
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LimitTies expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        super::limit::check_bound_types(context, &self.exprs, roots)?;
        let mut bounds = roots.iter().rev();
        if self.offset.read().is_some() {
            updated.offset =
                Bound::Read(*bounds.next().ok_or_else(|| Error::internal("missing offset"))?);
        }
        if self.count.read().is_some() {
            updated.count =
                Bound::Read(*bounds.next().ok_or_else(|| Error::internal("missing limit"))?);
        }
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
