//! Physical planning for logical `Explain`.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_logical_planner as logical;

use crate::{Boundedness, Explain, Operator, PhysicalOperator, Properties};
use brew_expr::BoundSchema;

pub(super) fn plan_explain(
    op: &logical::Explain,
    inputs: &[usize],
    operators: &[Operator],
) -> Result<Arc<dyn PhysicalOperator>> {
    let &[input] = inputs else {
        return Err(Error::internal("Explain requires one physical input"));
    };
    let child = operators
        .get(input)
        .ok_or_else(|| Error::internal("Explain physical input is out of range"))?;
    let logical::Explain { index, analyze, statistics, codegen, postgres, .. } = *op;
    let fields = op.output_fields();
    let mut explain = Explain {
        input,
        logical_input: child.logical_output(),
        index,
        analyze,
        statistics,
        codegen,
        postgres,
        output: BoundSchema::numbered(fields, index),
        provided: Properties { boundedness: Boundedness::Finite },
    };
    if explain.measures_input() {
        explain.provided = child.node.properties();
    }
    Ok(Arc::new(explain))
}
