//! Initial physical family. Remaining relation and lambda scopes stay on explicit R20 adapters.

use crate::Operator;
use crate::{PhysicalPlan, SourceBinding, TableReference};
use brew_common::{Field, Result};
use brew_expr::{Expr, ExprRef};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

use super::{plan_filter::plan_filter, plan_get::plan_get, plan_project::plan_project};

/// The narrow source lookup needed by initial physical planning.
///
/// The concrete catalog/Rows adapter lives outside this crate and retains table resources in its
/// own preparation context. R12 replaces it with source/provider snapshot contracts.
pub trait SourceResolver {
    /// Resolve the source and its stored projection once.
    ///
    /// # Errors
    /// If the table or a projected column no longer exists.
    fn resolve(&mut self, table: &TableReference, projection: &[Field]) -> Result<SourceBinding>;
}

/// Explicit temporary routes; neither represents a completed common physical implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyReason {
    /// Another relation family; R20B-R20E progressively replace this adapter.
    Relation,
    /// Lambda/correlated expression scope; scope lowering is completed in R20E.
    ExpressionScope,
}

/// Planning is either a physical plan or a named, scoped migration adapter.
#[derive(Debug)]
pub enum PlanAttempt {
    /// Selected operations ready for backend preparation.
    Planned(PhysicalPlan),
    /// The logical root and reason handed to the existing family-specific builder.
    Legacy {
        /// Root that the legacy builder must handle.
        root: NodeRef,
        /// Why it is still an adapter.
        reason: LegacyReason,
    },
}

/// Plan a logical subtree whose source is a stored table.
///
/// # Errors
/// If source resolution, input binding or output layout verification fails. Those failures are
/// errors, never reasons to quietly retry through the legacy builder.
pub fn plan_physical(
    plan: &Plan,
    root: NodeRef,
    resolver: &mut impl SourceResolver,
) -> Result<PlanAttempt> {
    plan.validate_logical_expressions()?;
    let mut chain = Vec::new();
    let mut at = root;
    'plan_loop: loop {
        chain.push(at);
        {
            let matched_relation = plan.node(at);

            if matched_relation.is::<logical::Get>() {
                break 'plan_loop;
            } else if let Some(logical::Filter { input, predicate }) =
                matched_relation.downcast_ref::<logical::Filter>().copied()
            {
                {
                    if !scalar_scope(plan, predicate) {
                        return Ok(PlanAttempt::Legacy {
                            root,
                            reason: LegacyReason::ExpressionScope,
                        });
                    }
                    at = input;
                }
            } else if let Some(logical::Project { input, exprs, .. }) =
                matched_relation.downcast_ref::<logical::Project>().copied()
            {
                {
                    if !plan.expr_list(exprs).iter().all(|&expr| scalar_scope(plan, expr)) {
                        return Ok(PlanAttempt::Legacy {
                            root,
                            reason: LegacyReason::ExpressionScope,
                        });
                    }
                    at = input;
                }
            } else {
                return Ok(PlanAttempt::Legacy { root, reason: LegacyReason::Relation });
            }
        }
    }
    let mut operators = Vec::with_capacity(chain.len());
    for &reference in chain.iter().rev() {
        let node = {
            let matched_relation = plan.node(reference);

            if matched_relation.is::<logical::Get>() {
                plan_get(plan, reference, resolver)?
            } else if matched_relation.is::<logical::Filter>() {
                plan_filter(plan, reference, &mut operators)?
            } else if matched_relation.is::<logical::Project>() {
                plan_project(plan, reference, &operators)?
            } else {
                unreachable!("the logical subtree was checked before source resolution")
            }
        };
        operators.push(Operator { logical: reference, node });
    }
    Ok(PlanAttempt::Planned(PhysicalPlan::new(operators, plan)?))
}

fn scalar_scope(plan: &Plan, expr: ExprRef) -> bool {
    let mut scalar = true;
    brew_expr::visit_expr(plan, expr, &mut |reference| {
        if matches!(
            plan.expr(reference),
            Expr::Lambda { .. }
                | Expr::LambdaParam(_)
                | Expr::Aggregate { .. }
                | Expr::Window { .. }
        ) {
            scalar = false;
            brew_expr::VisitControl::Stop
        } else {
            brew_expr::VisitControl::Continue
        }
    });
    scalar
}
