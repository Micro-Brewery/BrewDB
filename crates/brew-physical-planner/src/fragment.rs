//! Initial physical family. Remaining relation and lambda scopes stay on explicit R20 adapters.

use brew_common::{Error, Field, Result};
use brew_expr::{Expr, ExprRef};
use brew_physical_plan::{
    Filter, FilterMode, InputBindings, Operator, PhysicalNode, PhysicalPlan, Project, Scan,
    ScanPredicate, Schema, SourceBinding, TableReference,
};
use brew_plan::{Node, NodeRef, Plan};
use std::sync::Arc;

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

/// Planning is either a real physical fragment or a named, scoped migration adapter.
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

/// Plan a complete linear fragment whose source is a stored table.
///
/// # Errors
/// If source resolution, input binding or output layout verification fails. Those failures are
/// errors, never reasons to quietly retry through the legacy builder.
pub fn plan_fragment(
    plan: &Plan,
    root: NodeRef,
    resolver: &mut impl SourceResolver,
) -> Result<PlanAttempt> {
    plan.validate_logical_expressions()?;
    let mut chain = Vec::new();
    let mut at = root;
    loop {
        chain.push(at);
        match *plan.node(at) {
            Node::Get { .. } => break,
            Node::Filter { input, predicate } => {
                if !scalar_scope(plan, predicate) {
                    return Ok(PlanAttempt::Legacy { root, reason: LegacyReason::ExpressionScope });
                }
                at = input;
            }
            Node::Project { input, exprs, .. } => {
                if !plan.expr_list(exprs).iter().all(|&expr| scalar_scope(plan, expr)) {
                    return Ok(PlanAttempt::Legacy { root, reason: LegacyReason::ExpressionScope });
                }
                at = input;
            }
            _ => return Ok(PlanAttempt::Legacy { root, reason: LegacyReason::Relation }),
        }
    }
    let mut operators: Vec<Operator> = Vec::with_capacity(chain.len());
    for &reference in chain.iter().rev() {
        let input = operators.len().checked_sub(1);
        let node: PhysicalNode = match *plan.node(reference) {
            Node::Get { catalog, schema, table, index, columns, .. } => {
                let table = TableReference {
                    catalog: plan.string(catalog).to_owned(),
                    schema: plan.string(schema).to_owned(),
                    table: plan.string(table).to_owned(),
                };
                let fields = plan.field_list(columns).to_vec();
                let binding = resolver.resolve(&table, &fields)?;
                let output = Schema::numbered(fields, index);
                Arc::new(Scan {
                    binding,
                    table,
                    index,
                    pruning: Vec::new(),
                    needles: Vec::new(),
                    predicate: None,
                    output,
                })
            }
            Node::Filter { input: logical_input, predicate } => {
                let input = input.ok_or_else(|| Error::internal("physical filter has no input"))?;
                let output = operators[input].output().clone();
                let inputs = InputBindings::resolve(plan, &[predicate], &output)?;
                let moved = brew_optimizer::bounds::into_scan(plan, reference);
                let mode = if let (Some(scan), Some(moved)) =
                    (operators[input].node.downcast_ref::<Scan>(), moved)
                {
                    let mut scan = scan.clone();
                    scan.pruning = brew_optimizer::bounds::of(plan, logical_input, predicate);
                    scan.needles = brew_optimizer::bounds::needles(plan, logical_input, predicate);
                    scan.predicate = Some(ScanPredicate {
                        logical: reference,
                        predicate,
                        inputs: inputs.clone(),
                        tests: moved.tests,
                        whole: moved.whole,
                        conjuncts: moved.conjuncts,
                    });
                    operators[input].node = Arc::new(scan);
                    FilterMode::Scan
                } else {
                    FilterMode::Stream
                };
                Arc::new(Filter {
                    input,
                    predicate,
                    bindings: inputs,
                    mode,
                    output,
                    provided: operators[input].node.properties(),
                })
            }
            Node::Project { index, exprs, names, .. } => {
                let input =
                    input.ok_or_else(|| Error::internal("physical projection has no input"))?;
                let exprs = plan.expr_list(exprs).to_vec();
                let names = plan.name_list(names);
                if exprs.len() != names.len() {
                    return Err(Error::internal(
                        "physical projection has different expression and name counts",
                    ));
                }
                let inputs = InputBindings::resolve(plan, &exprs, operators[input].output())?;
                let fields = exprs
                    .iter()
                    .zip(names)
                    .map(|(&expr, &name)| {
                        Field::new(plan.string(name), plan.expr_type(expr).clone())
                    })
                    .collect();
                Arc::new(Project {
                    input,
                    exprs,
                    bindings: inputs,
                    output: Schema::numbered(fields, index),
                    provided: operators[input].node.properties(),
                })
            }
            _ => unreachable!("the complete fragment was checked before source resolution"),
        };
        operators.push(Operator { logical: reference, node });
    }
    Ok(PlanAttempt::Planned(PhysicalPlan::new(operators, plan)?))
}

fn scalar_scope(plan: &Plan, expr: ExprRef) -> bool {
    if matches!(
        plan.expr(expr),
        Expr::Lambda { .. } | Expr::LambdaParam(_) | Expr::Aggregate { .. } | Expr::Window { .. }
    ) {
        return false;
    }
    let mut scalar = true;
    plan.for_each_operand(expr, &mut |child| scalar &= scalar_scope(plan, child));
    scalar
}
