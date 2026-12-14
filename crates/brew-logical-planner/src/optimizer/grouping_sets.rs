//! Pre-aggregate exact integer sums by the full key before combining states for subtotals.

use super::walk;
use crate::plan::{
    self as logical, AggregateExpr, ColumnBinding, ColumnExpr, ExprRef, FunctionExpr, NodeRef, Plan,
};
use brew_common::LogicalType;
use brew_expr::function::Signature;
use brew_functions::registry::AggregateOptions;

pub(super) fn cascade(plan: &mut Plan, at: NodeRef) -> Option<NodeRef> {
    let group = plan.node(at).downcast_ref::<logical::GroupingSets>()?.clone();
    if group.groups.is_empty() || group.sets.len() < 2 || group.aggregates.is_empty() {
        return None;
    }
    let keys = plan.expr_list(group.groups).to_vec();
    if !group.sets.iter().any(|set| set.len() == keys.len())
        || !group.sets.iter().any(|set| set.len() < keys.len())
    {
        return None;
    }
    let calls = plan.expr_list(group.aggregates).to_vec();
    // Reusing a subtotal is exact for these inputs. DISTINCT needs the original rows,
    // and a floating sum can change its answer when its additions are regrouped.
    let mut sums = Vec::with_capacity(calls.len());
    for &call in &calls {
        let agg = *plan.expr_as::<AggregateExpr>(call)?;
        let [arg] = *plan.expr_list(agg.args) else { return None };
        if plan.function(agg.name)?.aggregate().ok()?.builtin_lowering() != Some("sum")
            || agg.distinct
            || agg.filter.is_some()
            || !matches!(
                plan.expr_type(arg),
                LogicalType::TinyInt
                    | LogicalType::SmallInt
                    | LogicalType::Integer
                    | LogicalType::BigInt
            )
            || plan.expr_type(call) != &LogicalType::HugeInt
        {
            return None;
        }
        sums.push((agg, plan.expr_type(arg).clone()));
    }
    let builtins = brew_functions::aggregate::builtin_functions().ok()?;
    let lower = walk::fresh_index(plan);
    let upper = lower + 1;
    let mut partial = Vec::new();
    let mut combine = Vec::new();
    let mut output = Vec::new();
    let mut outer_keys = Vec::new();
    for (i, &key) in keys.iter().enumerate() {
        let ty = plan.expr_type(key).clone();
        outer_keys.push(column(plan, lower, i, ty.clone()));
        output.push(column(plan, upper, i, ty));
    }
    output.push(column(plan, upper, keys.len(), LogicalType::BigInt));
    for (i, (agg, arg_type)) in sums.into_iter().enumerate() {
        let arguments = vec![arg_type];
        let layout =
            brew_functions::aggregate::state_layout("sum", &arguments, &LogicalType::HugeInt)
                .ok()?;
        let ty = LogicalType::aggregate_state(
            "sum",
            arguments.clone(),
            LogicalType::HugeInt,
            layout,
            vec![None],
            vec![],
        );
        let LogicalType::AggregateState(state) = &ty else { unreachable!() };
        let finish = plan.intern(&brew_functions::aggregate::finalize_name(state));
        let partial_call = builtins
            .bind_aggregate(
                "sum_no_overflow",
                &Signature { arguments, returns: ty.clone() },
                &AggregateOptions { export_state: true, ..AggregateOptions::plain(1) },
            )
            .ok()??;
        let name = plan.bind_function(partial_call);
        partial.push(plan.add_expression(AggregateExpr { name, ..agg }, ty.clone()));
        let input = column(plan, lower, keys.len() + i, ty.clone());
        let args = plan.add_expr_list(&[input]);
        let merger = builtins
            .bind_aggregate(
                "combine_aggr",
                &Signature { arguments: vec![ty.clone()], returns: ty.clone() },
                &AggregateOptions::plain(1),
            )
            .ok()??;
        let name = plan.bind_function(merger);
        combine.push(plan.add_expression(
            AggregateExpr { name, args, distinct: false, filter: None },
            ty.clone(),
        ));
        let merged = column(plan, upper, keys.len() + 1 + i, ty);
        let args = plan.add_expr_list(&[merged]);
        output.push(plan.add_expression(FunctionExpr { name: finish, args }, LogicalType::HugeInt));
    }
    let aggregates = plan.add_expr_list(&partial);
    let input = plan.add_node(logical::Aggregate {
        input: group.input,
        index: lower,
        groups: group.groups,
        aggregates,
    });
    let aggregates = plan.add_expr_list(&combine);
    let groups = plan.add_expr_list(&outer_keys);
    let input = plan.add_node(logical::GroupingSets {
        input,
        index: upper,
        groups,
        aggregates,
        sets: group.sets,
    });
    let names: Vec<_> = (0..output.len()).map(|i| plan.intern(&format!("column{i}"))).collect();
    let names = plan.add_name_list(&names);
    let exprs = plan.add_expr_list(&output);
    Some(plan.add_node(logical::Project { input, index: group.index, exprs, names }))
}

fn column(plan: &mut Plan, index: u32, slot: usize, ty: LogicalType) -> ExprRef {
    plan.add_expression(
        ColumnExpr::new(ColumnBinding::new(
            index,
            u32::try_from(slot).expect("bound aggregate column index fits u32"),
        )),
        ty,
    )
}
