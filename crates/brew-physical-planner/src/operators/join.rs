//! Physical join operators (`Join`, `CrossProduct`, `LinkJoin`, `DependentJoin`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};
use brew_logical_planner::{BuildSide, JoinKind};

use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

fn pair_inputs(inputs: &[usize], name: &str) -> Result<[usize; 2]> {
    let [left, right] = *inputs else {
        return Err(Error::internal(format!("physical {name} requires exactly two inputs")));
    };
    Ok([left, right])
}

fn join_output(kind: JoinKind, left: &Schema, right: &Schema) -> Schema {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        left.clone()
    } else {
        Schema::concat(left, right)
    }
}

/// Physical hash / nested-loop / positional / mark join (`Join`).
#[derive(Debug, Clone)]
pub struct Join {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Join semantics (`INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI`, `ANTI`, `SINGLE`, `MARK`, `POSITIONAL`).
    pub kind: JoinKind,
    /// Join condition expressions slice.
    pub conditions: Slice,
    /// Chosen build side (`Right` or `Left`).
    pub build: BuildSide,
    /// Condition expressions owned by this join.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for Join {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::BuildProbe(self.build))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_join(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "Join"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(format!("{} build={}", self.kind.keyword(), self.build.keyword()))
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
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

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let left = context.input(self.inputs[0])?;
        let right = context.input(self.inputs[1])?;
        let expected = join_output(self.kind, left.output(), right.output());
        if expected != self.output {
            return Err(Error::internal("physical Join schema disagrees with its inputs"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "Join")?;
        let left = context.input(pair[0])?;
        let right = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.inputs = pair;
        updated.output = join_output(self.kind, left.output(), right.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Join expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Physical unconditional cross product (`CrossProduct`).
#[derive(Debug, Clone)]
pub struct CrossProduct {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for CrossProduct {
    fn prepare_pair<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        memory: &brew_common::Memory,
    ) -> Result<super::runtime::join::BinaryStates<'q>> {
        use super::runtime::join::{BinaryStates, gather, hash_join};
        let (keep, kept) = gather::Keep::new(memory);
        let cross = hash_join::CrossProduct::new(ctx.input(0)?, ctx.input(1)?, kept);
        Ok(BinaryStates {
            build: Arc::new(keep),
            build_name: "Keep",
            schema: cross.schema().clone(),
            probe: crate::OperatorStates::stream(Arc::new(cross)),
        })
    }

    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::BuildProbe(BuildSide::Right))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_cross_product(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "CrossProduct"
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
    }

    fn schema(&self) -> &Schema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &[]
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let left = context.input(self.inputs[0])?;
        let right = context.input(self.inputs[1])?;
        if Schema::concat(left.output(), right.output()) != self.output {
            return Err(Error::internal("physical CrossProduct schema disagrees with its inputs"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "CrossProduct")?;
        let left = context.input(pair[0])?;
        let right = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.inputs = pair;
        updated.output = Schema::concat(left.output(), right.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical CrossProduct owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// Physical forward-link gather join (`LinkJoin`).
#[derive(Debug, Clone)]
pub struct LinkJoin {
    /// Pair of `[child, parent]` physical input indices (`parent` is read via link gather).
    pub inputs: [usize; 2],
    /// Join semantics (`INNER`, `LEFT`, `SEMI`, `ANTI`).
    pub kind: JoinKind,
    /// Equality condition expressions slice.
    pub conditions: Slice,
    /// Row-id or key expression on the child side.
    pub rid: ExprRef,
    /// Whether `rid` is a direct parent key rather than a child row id.
    pub keyed: bool,
    /// Combined condition + rid expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for LinkJoin {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::Lookup)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_link_join(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "LinkJoin"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(self.kind.keyword().to_owned())
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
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

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.inputs[0])?;
        let parent = context.input(self.inputs[1])?;
        let expected = join_output(self.kind, child.output(), parent.output());
        if expected != self.output {
            return Err(Error::internal("physical LinkJoin schema disagrees with its inputs"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "LinkJoin")?;
        let child = context.input(pair[0])?;
        let parent = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.inputs = pair;
        updated.output = join_output(self.kind, child.output(), parent.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LinkJoin expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Physical representation of an unlowered `DependentJoin` (rejected at execution if unnesting was
/// disabled, matching DuckDB).
#[derive(Debug, Clone)]
pub struct DependentJoin {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Join kind.
    pub kind: JoinKind,
    /// Condition expressions slice.
    pub conditions: Slice,
    /// Condition expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for DependentJoin {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_dependent_join(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "DependentJoin"
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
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

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let left = context.input(self.inputs[0])?;
        let right = context.input(self.inputs[1])?;
        let expected = join_output(self.kind, left.output(), right.output());
        if expected != self.output {
            return Err(Error::internal("physical DependentJoin schema disagrees with its inputs"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "DependentJoin")?;
        let left = context.input(pair[0])?;
        let right = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.inputs = pair;
        updated.output = join_output(self.kind, left.output(), right.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical DependentJoin expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
