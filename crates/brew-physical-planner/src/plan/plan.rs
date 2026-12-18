//! Topologically ordered plans over the open physical operator contract.

use super::validation::Expressions;
use crate::{Operator, OperatorContext, PhysicalOperator};
use brew_common::{Error, Result};
use brew_expr::ExprAccess;
use std::fmt::Write;
use std::sync::Arc;

/// Shared physical descriptions in child-before-parent order; the last node is the root.
#[derive(Debug, Clone)]
pub struct PhysicalPlan {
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
        let plan = Self { operators, rewritten_joins, rewritten_aggregates };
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
    /// Returns whether the root consumes its input, and any extra boundaries declared
    /// by executable extensions on logical streaming nodes.
    ///
    /// # Errors
    /// Reject unresolved joins, illegal role combinations and implicit fan-out.
    pub fn admit_execution(&self, allow_terminal: bool) -> Result<(bool, Vec<crate::NodeRef>)> {
        let root_idx = self.operators().len() - 1;
        let mut terminal = false;
        let mut extra_breakers = Vec::new();
        let mut consumers = vec![0_usize; self.operators().len()];
        for (at, operator) in self.operators().iter().enumerate() {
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
                kind.validate_inputs(node.inputs().len(), at == root_idx && allow_terminal)?;
                terminal |= kind == crate::ExecutionCapabilities::SINK;
                if kind == crate::ExecutionCapabilities::BREAKER
                    && node.role() != crate::PhysicalRole::Breaker
                {
                    extra_breakers.push(operator.logical);
                }
            }
            for &input in operator.node.inputs() {
                consumers[input] += 1;
                if consumers[input] > 1 {
                    return Err(Error::not_implemented(
                        "shared physical inputs require a materialization operator",
                    ));
                }
            }
        }
        Ok((terminal, extra_breakers))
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
            operator.node.validate(&OperatorContext::new(
                operator.logical,
                &expressions,
                &self.operators[..at],
            ))?;
        }
        let mut reached = vec![false; self.operators.len()];
        reached[self.operators.len() - 1] = true;
        for at in (0..self.operators.len()).rev() {
            if reached[at] {
                for &input in self.operators[at].node.inputs() {
                    reached[input] = true;
                }
            }
        }
        if reached.iter().any(|&seen| !seen) {
            return Err(Error::internal("physical plan has an unreachable operator"));
        }
        Ok(())
    }
    /// Rebuild children before their parents, rebinding inputs before invoking the node rewrite.
    ///
    /// # Errors
    /// If a rewrite introduces an invalid layout, type, topology or stale executable binding.
    pub fn rewrite(
        &self,
        source: &impl ExprAccess,
        rewrite: &mut impl FnMut(
            &dyn PhysicalOperator,
            &OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>>,
    ) -> Result<Self> {
        let expressions = Expressions(source);
        let mut operators = Vec::with_capacity(self.operators.len());
        let mut changed = Vec::with_capacity(self.operators.len());
        for operator in &self.operators {
            let context = OperatorContext::new(operator.logical, &expressions, &operators)
                .for_rewrite(operator.node.inputs(), &changed);
            let rebound = operator.node.with_new_inputs(operator.node.inputs(), &context)?;
            let node = rewrite(rebound.as_ref(), &context)?;
            node.validate(&context)?;
            // A parent can retain every root but see a different key distribution
            // or ordering after a replacement below it. Track physical occurrences.
            let rewritten = context.inputs_changed(node.inputs())
                || node.as_ref().type_id() != operator.node.as_ref().type_id()
                || node.expressions() != operator.node.expressions()
                || node.schema() != operator.output();
            changed.push(rewritten);
            operators.push(Operator { logical: operator.logical, node });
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
