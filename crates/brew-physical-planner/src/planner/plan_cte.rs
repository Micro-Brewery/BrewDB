//! Physical planning for logical `MaterializedCte`, `CteScan`, and `RecursiveCte`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;
use brew_logical_planner::Plan;

use crate::{
    Boundedness, CteScan, MaterializedCte, Operator, PhysicalOperator, Properties, RecursiveCte,
};
use brew_expr::BoundSchema;

pub(super) fn plan_materialized_cte(
    op: &logical::MaterializedCte,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::MaterializedCte { name, cte, columns, .. } = *op;
    let [definition, body] = *inputs else {
        return Err(Error::internal("materialized_cte missing two inputs"));
    };
    Ok(Arc::new(MaterializedCte {
        inputs: [definition, body],
        name,
        cte,
        columns,
        output: operators[body].output().clone(),
        provided: Properties::combine(
            operators[body].node.properties(),
            operators[definition].node.properties(),
        ),
    }))
}

pub(super) fn plan_cte_scan(
    plan: &Plan,
    op: &logical::CteScan,
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::CteScan { index, cte, name, columns } = *op;
    let fields = plan.field_list(columns).to_vec();
    Ok(Arc::new(CteScan {
        index,
        cte,
        name,
        columns,
        output: BoundSchema::numbered(fields, index),
        provided: Properties { boundedness: Boundedness::Finite },
    }))
}

pub(super) fn plan_recursive_cte(
    plan: &Plan,
    op: &logical::RecursiveCte,
    inputs: &[usize],
) -> Result<Arc<dyn PhysicalOperator>> {
    let logical::RecursiveCte {
        index,
        cte,
        name,
        all,
        columns,
        recurring,
        key,
        aggregates,
        folds,
        wanted,
        ..
    } = *op;
    let [anchor, recursive] = *inputs else {
        return Err(Error::internal("recursive_cte missing two inputs"));
    };
    let fields = plan.field_list(columns).to_vec();
    Ok(Arc::new(RecursiveCte {
        inputs: [anchor, recursive],
        index,
        cte,
        name,
        all,
        columns,
        recurring,
        key,
        aggregates,
        folds,
        wanted,
        output: BoundSchema::numbered(fields, index),
        provided: Properties { boundedness: Boundedness::Unknown },
    }))
}
