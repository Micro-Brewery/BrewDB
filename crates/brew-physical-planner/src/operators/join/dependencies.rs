//! Per-occurrence probe keys and proofs for shortcuts based on the logical plan.
use super::{
    bindings::walk_conditions,
    probe::{Equalities, equalities},
    siblings::Walk,
};
use crate::{
    ExecutionCapabilities, Join, Operator, PhysicalNodeId, PhysicalPlan, TableScan, TableScanSource,
};
use brew_expr::BoundSchema;
use brew_logical_planner::{
    self as logical, ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ExprRef, Plan,
};
use brew_storage::TableResolver;

/// Facts indexed by physical occurrence, computed before opening any scans.
#[derive(Clone, Debug, Default)]
pub struct JoinDependencies {
    original: bool,
    walk: Option<PhysicalNodeId>,
    link_lookup: bool,
    preserve: bool,
    pub(super) probe: Option<Box<PlannedProbe>>,
}

/// The same key split drives topology admission and probe construction.
/// Unvisited joins (including hidden plans) still select their kernel at binding.
#[derive(Clone, Debug)]
pub(super) struct PlannedProbe {
    pub node: PhysicalNodeId,
    /// A checked condition without usable keys requires a nested loop.
    pub keys: Option<Equalities>,
}

impl PhysicalPlan {
    /// Check the actual inputs and expressions against the logical origins used
    /// by graph lookup and column pruning. No storage handles survive execution.
    #[must_use]
    pub fn join_dependencies(&self, plan: &Plan) -> Vec<JoinDependencies> {
        let nodes = self.operators();
        let mut facts = vec![JoinDependencies::default(); nodes.len()];
        for (at, (id, op)) in self.nodes().enumerate() {
            if !op.has_origin(plan) {
                facts[at].preserve = true;
                preserve_inputs(plan, nodes, op, &mut facts);
                continue;
            }
            let source = plan.node(op.logical);
            let input = |i: usize| nodes[i].logical_output();
            let same = if let Some(join) = op.node.downcast_ref::<Join>() {
                let [left, right] = join.inputs;
                let original = source.downcast_ref::<logical::Join>().filter(|old| {
                    old.kind == join.kind && old.left == input(left) && old.right == input(right)
                });
                // read_above follows the logical input's table bindings. A reused
                // origin can name another alias and hide a required build column.
                facts[at].preserve |= original.is_none();
                let matched = original.is_some_and(|old| {
                    old.build == join.build
                        && same_conditions(plan, plan.expr_list(old.conditions), join, nodes)
                });
                // The left input still runs. Only the right subtree is replaced.
                // Fusing two walks requires a separate proof for each.
                if matched
                    && facts[right].original
                    && matches!(join.kind, logical::JoinKind::Semi | logical::JoinKind::Anti)
                {
                    facts[at].walk = Some(id);
                }
                matched
            } else if let Some(scan) = op.node.downcast_ref::<TableScan>() {
                original_scan(plan, op, scan)
            } else if let Some(filter) = op.node.downcast_ref::<crate::Filter>() {
                source.downcast_ref::<logical::Filter>().is_some_and(|old| {
                    old.input == input(filter.input) && old.predicate == filter.predicate
                })
            } else if let Some(project) = op.node.downcast_ref::<crate::Project>() {
                source.downcast_ref::<logical::Project>().is_some_and(|old| {
                    old.input == input(project.input) && plan.expr_list(old.exprs) == project.exprs
                })
            } else if let Some(link) = op.node.downcast_ref::<crate::LinkJoin>() {
                let matched = source.downcast_ref::<logical::LinkJoin>().is_some_and(|old| {
                    old.child == input(link.inputs[0])
                        && old.parent == input(link.inputs[1])
                        && old.kind == link.kind
                        && old.keyed == link.keyed
                        && old.rid == link.rid
                        && link
                            .exprs
                            .split_last()
                            .is_some_and(|(_, roots)| roots == plan.expr_list(old.conditions))
                });
                // A keyed lookup evaluates the actual key on each arriving row.
                // A rid lookup additionally requires its original scan path.
                facts[at].link_lookup = matched
                    && facts[link.inputs[1]].original
                    && (link.keyed
                        || plan.expr_as::<ColumnExpr>(link.rid).is_some_and(|rid| {
                            carries_row_id(nodes, &facts, plan, link.inputs[0], rid.binding)
                        }));
                matched
            } else {
                // Other consumers cannot prove a stored relation, but a rewrite
                // can add reads through a join or scan (including call operands).
                if !op.node.inputs().is_empty() && !op.node.expressions().is_empty() {
                    let mut current = op.node.expressions().iter();
                    let mut changed = false;
                    source.visit_expressions(plan, &mut |expr, _| {
                        changed |= current.next() != Some(&expr);
                    });
                    if changed || current.next().is_some() {
                        preserve_inputs(plan, nodes, op, &mut facts);
                    }
                }
                continue;
            };
            if !same {
                preserve_inputs(plan, nodes, op, &mut facts);
            }
            facts[at].original = same && op.node.inputs().iter().all(|&i| facts[i].original);
        }
        facts
    }
}

impl JoinDependencies {
    pub(crate) fn plan_probe(
        &mut self,
        plan: &Plan,
        node: PhysicalNodeId,
        join: &Join,
        build: &BoundSchema,
        probe: &BoundSchema,
    ) -> Option<ExecutionCapabilities> {
        use logical::JoinKind;
        if !matches!(join.kind, JoinKind::Inner | JoinKind::Semi | JoinKind::Anti) {
            return None;
        }
        let keys = equalities(plan, &join.exprs, probe, build);
        // A left build holds the subject of a semi or anti join. Only after all
        // probe rows have marked it can a dependent source emit its rows.
        let role = keys.as_ref().map(|_| {
            if join.marks_build() {
                ExecutionCapabilities::BREAKER
            } else {
                ExecutionCapabilities::STREAM
            }
        });
        self.probe = Some(Box::new(PlannedProbe { node, keys }));
        role
    }

    /// Both stored relations and the conditions still match the logical lookup.
    #[must_use]
    pub fn original_relation(&self) -> bool {
        self.original
    }

    /// A LinkJoin can still address the stored parent from its child.
    #[must_use]
    pub fn can_lookup_link(&self) -> bool {
        self.link_lookup
    }

    /// A changed consumer reads a column through this scan or build.
    #[must_use]
    pub fn preserve_columns(&self) -> bool {
        self.preserve
    }

    /// Bind the current roots against the statement's stored links, degrees and key maps.
    #[must_use]
    pub fn sibling_walk(
        &self,
        plan: &Plan,
        catalog: &dyn TableResolver<'_>,
        physical: &PhysicalPlan,
    ) -> Option<Walk> {
        let nodes = physical.operators();
        let join = physical.operator(self.walk?).ok()?.node.downcast_ref::<Join>()?;
        let right = nodes[join.inputs[1]].logical_output();
        walk_conditions(plan, catalog, join.kind, right, &join.exprs)
    }
}

// Only inspect the input carrying the row ID. A separate build relation
// cannot change its origin. Follow the same operators as the logical link rule.
fn carries_row_id(
    nodes: &[Operator],
    facts: &[JoinDependencies],
    plan: &Plan,
    at: usize,
    rid: ColumnBinding,
) -> bool {
    let op = &nodes[at];
    if !op.has_origin(plan) || op.output().position_of(rid).is_none() {
        return false;
    }
    if let Some(scan) = op.node.downcast_ref::<TableScan>() {
        return scan.index == rid.table && facts[at].original;
    }
    let source = plan.node(op.logical);
    if let Some(filter) = op.node.downcast_ref::<crate::Filter>() {
        return source
            .downcast_ref::<logical::Filter>()
            .is_some_and(|old| old.input == nodes[filter.input].logical_output())
            && carries_row_id(nodes, facts, plan, filter.input, rid);
    }
    if let Some(link) = op.node.downcast_ref::<crate::LinkJoin>() {
        return facts[at].link_lookup && carries_row_id(nodes, facts, plan, link.inputs[0], rid);
    }
    if let Some(join) = op.node.downcast_ref::<Join>() {
        return source.downcast_ref::<logical::Join>().is_some_and(|old| {
            old.kind == join.kind
                && [old.left, old.right] == join.inputs.map(|i| nodes[i].logical_output())
        }) && join.inputs.iter().any(|&i| carries_row_id(nodes, facts, plan, i, rid));
    }
    false
}

// Retain columns only below the rewritten consumer and only on paths
// carrying the requested binding. A projection introduces new identities.
fn preserve_inputs(
    plan: &Plan,
    nodes: &[Operator],
    consumer: &Operator,
    facts: &mut [JoinDependencies],
) {
    fn retain(
        nodes: &[Operator],
        facts: &mut [JoinDependencies],
        at: usize,
        binding: ColumnBinding,
    ) {
        let op = &nodes[at];
        if op.output().position_of(binding).is_none() {
            return;
        }
        if let Some(join) = op.node.downcast_ref::<Join>() {
            let held = join.inputs[usize::from(join.build == logical::BuildSide::Right)];
            facts[at].preserve |= nodes[held].output().position_of(binding).is_some();
        } else if op.node.downcast_ref::<TableScan>().is_some() {
            facts[at].preserve = true;
        }
        for &child in op.node.inputs() {
            retain(nodes, facts, child, binding);
        }
    }
    for &root in consumer.node.expressions() {
        plan.read_columns(root, &mut |_, binding| {
            for &child in consumer.node.inputs() {
                retain(nodes, facts, child, binding);
            }
        });
    }
}

pub(crate) fn original_scan(plan: &Plan, op: &Operator, scan: &TableScan) -> bool {
    if !op.has_origin(plan) {
        return false;
    }
    let Some(old) = plan.node(op.logical).catalog_scan() else { return false };
    let TableScanSource::Catalog { table, request } = &scan.source else { return false };
    scan.index == old.index
        && table.catalog == plan.string(old.catalog)
        && table.schema == plan.string(old.schema)
        && table.table == plan.string(old.table)
        && scan.output.fields() == plan.field_list(old.columns)
        && scan
            .output
            .bindings()
            .iter()
            .enumerate()
            .all(|(i, b)| b.table == old.index && b.column as usize == i)
        && scan.predicate.as_ref().is_none_or(|p| {
            p.is_original(plan)
                && plan
                    .node(p.logical)
                    .downcast_ref::<logical::Filter>()
                    .is_some_and(|f| f.input == op.logical)
        })
        && match (request.as_deref(), plan.catalog_request(old.index)) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.limit.is_none()
                    && b.limit.is_none()
                    && a.filters == b.filters
                    && a.columns == b.columns
                    && a.count_only == b.count_only
                    && a.emit_row_ids == b.emit_row_ids
            }
            _ => false,
        }
}

// Preserve residuals by identity. Only ordinary equality between two
// direct, like-typed columns on opposite inputs admits a different root.
fn same_conditions(plan: &Plan, old: &[ExprRef], join: &Join, nodes: &[Operator]) -> bool {
    let [left, right] = join.inputs.map(|i| nodes[i].output());
    let key = |root| {
        let &CompareExpr { op: CompareOp::Equal, left: a, right: b } =
            plan.expr_as::<CompareExpr>(root)?
        else {
            return None;
        };
        let ty = plan.expr_type(a);
        if ty != plan.expr_type(b) {
            return None;
        }
        let a = plan.expr_as::<ColumnExpr>(a)?.binding;
        let b = plan.expr_as::<ColumnExpr>(b)?.binding;
        let pair = match (
            left.position_of(a),
            right.position_of(a),
            left.position_of(b),
            right.position_of(b),
        ) {
            (Some(l), None, None, Some(r)) | (None, Some(r), Some(l), None) => (l, r),
            _ => return None,
        };
        (left.fields()[pair.0].ty == *ty && right.fields()[pair.1].ty == *ty).then_some(pair)
    };
    old.len() == join.exprs.len()
        && old
            .iter()
            .zip(&join.exprs)
            .all(|(&a, &b)| a == b || key(a).is_some_and(|pair| key(b) == Some(pair)))
}
