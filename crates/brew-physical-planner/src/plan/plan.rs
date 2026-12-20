//! Topologically ordered plans over the open physical operator contract.

use super::validation::Expressions;
use crate::{Operator, OperatorContext};
use brew_common::{Error, Result};
use brew_expr::ExprAccess;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

/// A position in one immutable physical plan. Clones share the same identity.
/// Independently planned subtrees and rewrites always have distinct IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PhysicalNodeId {
    pub(super) scope: PlanId,
    pub(crate) index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct PlanId(u64);

impl PlanId {
    pub(super) fn new() -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map(Self)
            .map_err(|_| Error::internal("exhausted physical plan IDs"))
    }

    pub(super) fn node(self, index: usize) -> PhysicalNodeId {
        PhysicalNodeId { scope: self, index }
    }
}

/// Shared physical descriptions in child-before-parent order; the last node is the root.
#[derive(Debug, Clone)]
pub struct PhysicalPlan {
    scope: PlanId,
    operators: Vec<Operator>,
    rewritten_joins: bool,
    rewritten_aggregates: bool,
}

impl PhysicalPlan {
    /// Construct a plan, checking topology and each node's own invariants.
    ///
    /// # Errors
    /// If the plan is empty, has unreachable/forward inputs, or any node fails validation.
    pub fn new(operators: Vec<Operator>, expressions: &impl ExprAccess) -> Result<Self> {
        Self::from_parts(PlanId::new()?, operators, expressions)
    }

    pub(super) fn from_parts(
        scope: PlanId,
        operators: Vec<Operator>,
        expressions: &impl ExprAccess,
    ) -> Result<Self> {
        let rewritten_joins = operators.iter().any(|op| {
            op.node
                .downcast_ref::<crate::Join>()
                .is_some_and(|join| join.exprs != expressions.expr_list(join.conditions))
        });
        let rewritten_aggregates = operators.iter().any(|op| {
            op.node
                .downcast_ref::<crate::Aggregate>()
                .is_some_and(|agg| !agg.can_use_logical_statistics(expressions))
        });
        let plan = Self { scope, operators, rewritten_joins, rewritten_aggregates };
        plan.validate(expressions)?;
        Ok(plan)
    }
    /// Whether any join roots changed, including equivalent replacements.
    /// Execution uses per-occurrence [`Self::join_dependencies`] instead.
    #[must_use]
    pub fn has_rewritten_joins(&self) -> bool {
        self.rewritten_joins
    }

    /// Whether an aggregate or its input no longer matches the logical statistics.
    #[must_use]
    pub fn has_rewritten_aggregates(&self) -> bool {
        self.rewritten_aggregates
    }

    /// Conservative summary for callers without an individual physical occurrence.
    #[must_use]
    pub fn preserve_columns(&self) -> bool {
        self.rewritten_joins || self.rewritten_aggregates
    }

    /// Physical occurrences in preparation order, including fused and synthetic nodes.
    pub fn nodes(&self) -> impl ExactSizeIterator<Item = (PhysicalNodeId, &Operator)> {
        self.operators.iter().enumerate().map(|(index, op)| (self.scope.node(index), op))
    }

    /// The final output of this plan.
    #[must_use]
    pub fn root_id(&self) -> PhysicalNodeId {
        self.scope.node(self.operators.len() - 1)
    }

    /// Translate an operator's plan-local input slot at the storage boundary.
    pub(crate) fn node_id(&self, index: usize) -> PhysicalNodeId {
        self.scope.node(index)
    }

    /// Resolve a physical occurrence in its owning plan.
    ///
    /// # Errors
    /// The ID belongs to another plan or is outside the operator array.
    pub fn operator(&self, id: PhysicalNodeId) -> Result<&Operator> {
        if id.scope != self.scope {
            return Err(Error::internal("physical node belongs to a different plan"));
        }
        self.operators.get(id.index).ok_or_else(|| Error::internal("absent physical node"))
    }

    /// Resolve a semantic input port, independent of build or execution order.
    ///
    /// # Errors
    /// The node or port does not belong to this plan.
    pub fn input_id(&self, id: PhysicalNodeId, port: usize) -> Result<PhysicalNodeId> {
        self.operator(id)?
            .node
            .inputs()
            .get(port)
            .map(|&input| self.scope.node(input))
            .ok_or_else(|| Error::internal("absent physical input port"))
    }

    /// Nodes in preparation order, accessed through PhysicalOperator.
    #[must_use]
    pub fn operators(&self) -> &[Operator] {
        &self.operators
    }
    /// Root operator of this validated physical plan (always the last entry in topological order).
    ///
    /// # Panics
    ///
    /// Never panics on a constructed `PhysicalPlan` because `PhysicalPlan::new` rejects empty plans.
    #[must_use]
    pub fn root(&self) -> &Operator {
        self.operators.last().expect("validated physical plan is non-empty")
    }
    /// Check the whole graph before opening sources or evaluating expressions.
    /// Returns whether the root consumes its input and any extra breaker occurrences
    /// declared by executable extensions on streaming operators.
    ///
    /// # Errors
    /// Reject unresolved joins and illegal role combinations.
    pub fn admit_execution(&self, allow_terminal: bool) -> Result<(bool, Vec<PhysicalNodeId>)> {
        let root = self.root_id();
        let mut terminal = false;
        let mut breakers = Vec::new();
        for (id, operator) in self.nodes() {
            let node = operator.node.as_ref();
            if node.downcast_ref::<crate::DependentJoin>().is_some() {
                return Err(Error::internal(
                    "a dependent join reached execution before subquery unnesting",
                ));
            }
            if let Some(order) = node.input_order() {
                order.ordered(node.inputs())?;
            } else {
                let kind = node.execution_capabilities()?;
                kind.validate_inputs(node.inputs().len(), id == root && allow_terminal)?;
                terminal |= kind == crate::ExecutionCapabilities::SINK;
                if kind == crate::ExecutionCapabilities::BREAKER
                    && node.role() != crate::PhysicalRole::Breaker
                {
                    breakers.push(id);
                }
            }
        }
        Ok((terminal, breakers))
    }

    /// Validate generic topology and dispatch semantic checks to every node implementation.
    ///
    /// # Errors
    /// If topology, layouts, executable bindings or node-specific invariants are invalid.
    pub fn validate(&self, source: &impl ExprAccess) -> Result<()> {
        if self.operators.is_empty() {
            return Err(Error::internal("an empty physical plan"));
        }
        let expressions = Expressions(source);
        for (at, operator) in self.operators.iter().enumerate() {
            for &input in operator.node.inputs() {
                if input >= at {
                    return Err(Error::internal("physical input is absent or points forwards"));
                }
            }
            if operator.node.role() == crate::PhysicalRole::Terminal
                && at + 1 != self.operators.len()
            {
                return Err(Error::internal("a terminal sink cannot feed another operator"));
            }
            if let Some(order) = operator.node.input_order() {
                order.ordered(operator.node.inputs())?;
            }
            operator.node.validate(&OperatorContext::new(
                operator.logical,
                &expressions,
                &self.operators[..at],
            ))?;
        }
        if self.reachable(self.root_id().index)?.contains(&false) {
            return Err(Error::internal("physical plan has an unreachable operator"));
        }
        Ok(())
    }

    fn reachable(&self, root: usize) -> Result<Vec<bool>> {
        let mut reached = vec![false; root + 1];
        reached[root] = true;
        for at in (0..=root).rev() {
            if reached[at] {
                for &input in self.operators[at].node.inputs() {
                    if reached[input] {
                        return Err(Error::not_implemented(
                            "shared physical inputs require a materialization operator",
                        ));
                    }
                    reached[input] = true;
                }
            }
        }
        Ok(reached)
    }

    /// Isolate a physical occurrence and its inputs in a fresh plan scope.
    /// Input slots are local to the new plan, while expression roots keep their owner.
    ///
    /// # Errors
    /// Reject a foreign root or an operator that cannot preserve its bindings.
    pub fn subplan(&self, root: PhysicalNodeId, source: &impl ExprAccess) -> Result<Self> {
        self.operator(root)?;
        // Topological order does not require the subtree to be contiguous.
        let reached = self.reachable(root.index)?;
        let mut mapped = vec![0; reached.len()];
        let mut operators = Vec::with_capacity(reached.iter().filter(|&&used| used).count());
        let expressions = Expressions(source);
        let mut inputs = Vec::new();
        for (at, included) in reached.into_iter().enumerate() {
            if !included {
                continue;
            }
            let Operator { logical, node } = &self.operators[at];
            mapped[at] = operators.len();
            inputs.clear();
            inputs.extend(node.inputs().iter().map(|&input| mapped[input]));
            let rebound =
                if inputs == node.inputs() {
                    node.clone()
                } else {
                    // Renumbering alone does not invalidate input-dependent proofs.
                    let context = OperatorContext::new(*logical, &expressions, &operators)
                        .for_rewrite(node.as_ref(), &inputs, false);
                    node.with_new_inputs(&inputs, &context)?
                };
            if rebound.inputs() != inputs
                || rebound.schema() != node.schema()
                || rebound.expressions() != node.expressions()
                || rebound.properties() != node.properties()
                || rebound.fused_predicate() != node.fused_predicate()
            {
                return Err(Error::internal("physical subplan changed an operator binding"));
            }
            operators.push(Operator { logical: *logical, node: rebound });
        }
        Self::new(operators, source)
    }

    /// Explain each node from `0..=root` using the common contract and stable physical/logical
    /// source mapping, treating `self.operators[root]` as the logical root.
    #[must_use]
    pub fn explain_from(&self, root: usize) -> String {
        let mut out = String::new();
        let Some(slice) = self.operators.get(..=root) else {
            return out;
        };
        let Some(root_op) = slice.last() else {
            return out;
        };
        for (id, operator) in slice.iter().enumerate().rev() {
            match operator.node.explain_detail() {
                Some(detail) => {
                    let _ = writeln!(
                        out,
                        "{} ({detail}) [logical_root={}, physical={id}, logical={}, columns={}]",
                        operator.node.name(),
                        root_op.logical_output(),
                        operator.logical,
                        operator.output().width()
                    );
                }
                None => {
                    let _ = writeln!(
                        out,
                        "{} [logical_root={}, physical={id}, logical={}, columns={}]",
                        operator.node.name(),
                        root_op.logical_output(),
                        operator.logical,
                        operator.output().width()
                    );
                }
            }
        }
        out
    }
    /// Explain each node using the common contract and stable physical/logical source mapping.
    #[must_use]
    pub fn explain(&self) -> String {
        let Some(last) = self.operators.len().checked_sub(1) else {
            return String::new();
        };
        self.explain_from(last)
    }
}
