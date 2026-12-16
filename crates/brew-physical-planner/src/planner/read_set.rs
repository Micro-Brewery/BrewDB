//! Build commit-time read scopes while the statement's bound inputs are available.
use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Field, Session};
use brew_expr::{BoundSchema, ExprRef, ExpressionExecutor, FunctionExpr};
use brew_logical_planner::{self as logical, NodeRef, Plan};
use brew_txn::{ReadScope, ReadSetEntry, ReadStep};

/// UPDATE and DELETE protect the rows identified by their final flag column.
#[derive(Clone, Copy, Debug)]
pub enum ReadPurpose {
    Query,
    Change,
}

/// References into the statement arena live only during preparation.
#[derive(Clone, Copy)]
enum Step {
    Filter(ExprRef),
    Project { index: u32, exprs: brew_expr::Slice },
}

/// Resolve table identities and capture session-dependent expression state once per execution.
pub fn plan_reads(
    plan: &Plan,
    catalog: &Catalog,
    session: &Session,
    purpose: ReadPurpose,
) -> Vec<ReadSetEntry> {
    let mut scans = Vec::new();
    if let Some(explain) = plan.node(plan.root()).downcast_ref::<logical::Explain>() {
        if !explain.analyze {
            return Vec::new();
        }
        scans_of(plan, explain.input, Vec::new(), &mut scans);
    } else if matches!(purpose, ReadPurpose::Change)
        && let Some(project) = plan.node(plan.root()).downcast_ref::<logical::Project>()
    {
        let flag = plan.expr_list(project.exprs).last().copied().map(Step::Filter);
        scans_of(plan, project.input, flag.into_iter().collect(), &mut scans);
    } else {
        scans_of(plan, plan.root(), Vec::new(), &mut scans);
    }
    scans
        .into_iter()
        .filter_map(|(scan, mut above)| {
            let node = plan.node(scan);
            let (catalog_name, schema, table, layout) = if let Some(scan) = node.catalog_scan() {
                (scan.catalog, scan.schema, scan.table, Some((scan.index, scan.columns)))
            } else {
                let fetch = node.downcast_ref::<logical::TableFetch>()?;
                (fetch.catalog, fetch.schema, fetch.table, None)
            };
            let name = QualifiedName::new(
                plan.string(catalog_name),
                plan.string(schema),
                plan.string(table),
            );
            // Virtual tables have no stored versions that another commit could modify.
            let oid = catalog.table(&name).ok()?.oid();
            above.reverse();
            let scope = layout
                .and_then(|(index, columns)| {
                    prepare_scope(plan, index, plan.field_list(columns), &above, session)
                })
                .unwrap_or(ReadScope::Table);
            Some(ReadSetEntry { oid, scope })
        })
        .collect()
}

// Never invoke a volatile function or an extension callback while validating under the
// commit lock. An untrusted step may widen the read, but cannot remove a dependency.
fn replayable(plan: &Plan, expr: ExprRef) -> bool {
    if logical::optimizer::volatile(plan, expr) {
        return false;
    }
    let mut safe = true;
    brew_expr::visit_expr(plan, expr, &mut |at| {
        if let Some(call) = plan.expr_as::<FunctionExpr>(at)
            && let Some(function) = plan.function(call.name)
            && (!function.descriptor().retry_safe
                || function.scalar().ok().and_then(|f| f.builtin_lowering()).is_none())
        {
            safe = false;
        }
        brew_expr::VisitControl::Continue
    });
    safe
}

fn prepare_scope(
    plan: &Plan,
    index: u32,
    fields: &[Field],
    path: &[Step],
    session: &Session,
) -> Option<ReadScope> {
    // A final projection only changes presentation. Intermediate projections establish
    // the column layout for the filters above them, including computed aliases.
    let last = path.iter().rposition(|step| matches!(step, Step::Filter(_)))?;
    let mut schema = BoundSchema::numbered(fields.to_vec(), index);
    let mut steps = Vec::with_capacity(last + 1);
    let mut safe_end = 0;
    for step in &path[..=last] {
        match step {
            Step::Filter(expr) => {
                if !replayable(plan, *expr) {
                    break;
                }
                let Ok(program) = ExpressionExecutor::one(plan, *expr, &schema) else { break };
                steps.push(ReadStep::Filter(program.in_session(session)));
                safe_end = steps.len();
            }
            Step::Project { index, exprs } => {
                let exprs = plan.expr_list(*exprs);
                if !exprs.iter().all(|&expr| replayable(plan, expr)) {
                    break;
                }
                let Ok(program) = ExpressionExecutor::new(plan, exprs, &schema) else { break };
                steps.push(ReadStep::Project(program.in_session(session)));
                let fields = exprs
                    .iter()
                    .map(|&expr| Field::new(String::new(), plan.expr_type(expr).clone()))
                    .collect();
                schema = BoundSchema::numbered(fields, *index);
            }
        }
    }
    if safe_end == 0 {
        return None;
    }
    steps.truncate(safe_end);
    Some(ReadScope::Filtered { fields: fields.to_vec(), steps })
}

/// Finds the scans under `node`, each with the filters and projects straight over it, outermost
/// first, in `above`.
fn scans_of(
    plan: &Plan,
    node: NodeRef,
    mut above: Vec<Step>,
    scans: &mut Vec<(NodeRef, Vec<Step>)>,
) {
    let relation = plan.node(node);
    if relation.catalog_scan().is_some() {
        scans.push((node, above));
    } else if let Some(logical::Filter { input, predicate }) =
        relation.downcast_ref::<logical::Filter>().copied()
    {
        above.push(Step::Filter(predicate));
        scans_of(plan, input, above, scans);
    } else if let Some(logical::Project { input, index, exprs, .. }) =
        relation.downcast_ref::<logical::Project>().copied()
    {
        above.push(Step::Project { index, exprs });
        scans_of(plan, input, above, scans);
    } else if let Some(logical::TableFetch { input, .. }) =
        relation.downcast_ref::<logical::TableFetch>().copied()
    {
        // Row identifiers alone cannot narrow the predicate on the fetched table.
        scans.push((node, Vec::new()));
        scans_of(plan, input, Vec::new(), scans);
    } else if let Some(logical::Consistent { reducer, .. }) =
        relation.downcast_ref::<logical::Consistent>().copied()
    {
        for leaf in &plan.reducer(reducer).leaves {
            scans_of(plan, leaf.input, Vec::new(), scans);
        }
    } else {
        for child in relation.inputs() {
            scans_of(plan, child, Vec::new(), scans);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{LogicalType, Value};
    use brew_expr::{ColumnBinding, ColumnExpr, CompareExpr, CompareOp};
    use brew_vector::{Chunk, Vector};

    fn column(plan: &mut Plan, table: u32, index: u32) -> ExprRef {
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(table, index)), LogicalType::Integer)
    }

    fn positive(plan: &mut Plan, left: ExprRef) -> ExprRef {
        let right = plan.add_constant(Value::Integer(0));
        plan.add_expression(
            CompareExpr { op: CompareOp::Greater, left, right },
            LogicalType::Boolean,
        )
    }

    #[test]
    fn projections_bind_filters_after_the_original_plan_is_gone() {
        let scope = {
            let mut plan = Plan::new();
            let a = column(&mut plan, 0, 0);
            let b = column(&mut plan, 0, 1);
            let projected = column(&mut plan, 1, 0);
            let path = [
                Step::Filter(positive(&mut plan, a)),
                Step::Project { index: 1, exprs: plan.add_expr_list(&[b, a]) },
                Step::Filter(positive(&mut plan, projected)),
                Step::Project { index: 2, exprs: plan.add_expr_list(&[projected]) },
            ];
            let fields =
                [Field::new("a", LogicalType::Integer), Field::new("b", LogicalType::Integer)];
            prepare_scope(&plan, 0, &fields, &path, &Session::default()).unwrap()
        };
        let ReadScope::Filtered { steps, .. } = scope else { panic!("filtered read") };
        let [ReadStep::Filter(first), ReadStep::Project(project), ReadStep::Filter(last)] =
            steps.as_slice()
        else {
            panic!("only the prefix through the final filter is replayed")
        };
        let vector = |values: &[i32]| {
            Vector::from_values(
                LogicalType::Integer,
                &values.iter().copied().map(Value::Integer).collect::<Vec<_>>(),
            )
            .unwrap()
        };
        let data = Chunk::new(vec![vector(&[-1, 2, 3, 3]), vector(&[1, -1, 4, 4])]).unwrap();
        let selection = first.evaluate_filter(&data, &mut first.scratch()).unwrap();
        let mut output = Vec::new();
        project
            .evaluate_taking(data.compact(&selection).unwrap(), &mut project.scratch(), &mut output)
            .unwrap();
        let data = Chunk::new(output).unwrap();
        assert_eq!(last.evaluate_filter(&data, &mut last.scratch()).unwrap().indices(), &[1, 2]);
    }

    #[test]
    fn volatile_projection_stops_replay_at_the_last_safe_filter() {
        let mut plan = Plan::new();
        let a = column(&mut plan, 0, 0);
        let name = plan.intern("random");
        let args = plan.add_expr_list(&[]);
        let random = plan.add_expression(FunctionExpr { name, args }, LogicalType::Double);
        let path = [
            Step::Filter(positive(&mut plan, a)),
            Step::Project { index: 1, exprs: plan.add_expr_list(&[random]) },
            Step::Filter(plan.add_constant(Value::Boolean(true))),
        ];
        let fields = [Field::new("a", LogicalType::Integer)];
        let session = Session::default();
        let ReadScope::Filtered { steps, .. } =
            prepare_scope(&plan, 0, &fields, &path, &session).unwrap()
        else {
            panic!("safe prefix")
        };
        assert!(matches!(steps.as_slice(), [ReadStep::Filter(_)]));
        assert!(prepare_scope(&plan, 0, &fields, &path[1..], &session).is_none());
    }
}
