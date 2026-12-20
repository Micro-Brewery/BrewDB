//! Bind build and probe phases, preserving the semantic input order after a build-side swap.
use super::{
    JoinDependencies,
    probe::{Broadcast, Gathered, JoinSink, Marking, Padding, Probe},
    sideways::{Exact, Keyed, Sideways},
};
use crate::operators::Buffered;
use crate::operators::common::gather::Keep;
use crate::{InputOrder, OperatorStates, PrepareContext};
use brew_common::{Error, Memory, Result, Value, metrics::Counters};
use brew_expr::BoundSchema;
use brew_logical_planner::{
    self as logical, ColumnBinding, ConstantExpr, ExprRef, JoinKind, NodeRef, Plan,
};
use brew_pipeline::GlobalSinkState;
use std::sync::Arc;

/// Per-execution hash or nested loop build. Its filter is attached while binding the probe input.
#[derive(Debug)]
pub struct JoinBuild<'q> {
    /// Sink collecting the held relation.
    pub sink: Arc<dyn GlobalSinkState + 'q>,
    /// Filter shared by the build phase and its dependent scan.
    pub filter: Arc<Sideways<'q>>,
    chunks: Buffered,
}

/// References to runtime filters for the selected driving relation.
pub struct JoinFilters<'s, 'q> {
    /// Physical inputs used to trace runtime keys through projections.
    pub physical: &'s crate::PhysicalPlan,
    /// Filters already attached to operators below this join.
    pub below: &'s [Arc<Sideways<'q>>],
    /// Storage-specific exact lookup, when available.
    pub exact: &'s dyn Fn(ExprRef, ColumnBinding) -> Option<Exact>,
}

impl std::fmt::Debug for JoinFilters<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinFilters").field("filters", &self.below.len()).finish_non_exhaustive()
    }
}

impl crate::Join {
    pub(super) fn marks_build(&self) -> bool {
        self.build == logical::BuildSide::Left
            && matches!(self.kind, JoinKind::Semi | JoinKind::Anti)
    }

    /// Prepare the build sink before binding scans on the driving side.
    #[must_use]
    pub fn prepare_build<'q>(&self, memory: &Memory) -> JoinBuild<'q> {
        let filter = Sideways::new();
        let (sink, chunks) =
            Keep::watching(memory, Some(Arc::clone(&filter)), self.kind == JoinKind::Positional);
        JoinBuild { sink: Arc::new(sink), filter, chunks }
    }

    /// Bind the selected probe and runtime filters after preparing the lower stages.
    /// Plans without a preselected probe choose their kernel here.
    ///
    /// # Errors
    /// Rejects incompatible build sides or missing bindings.
    pub fn prepare_probe<'q>(
        &self,
        ctx: &PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
        built: JoinBuild<'q>,
        dependencies: JoinDependencies,
        filters: JoinFilters<'_, 'q>,
        watch: impl Fn(&str) -> Arc<Counters>,
    ) -> Result<(OperatorStates<'q>, BoundSchema, Arc<Counters>)> {
        let plan = ctx.plan;
        let reference = ctx.logical;
        let memory = resources.memory;
        let below = filters.below;
        let [build_port, probe_port] = InputOrder::BuildProbe(self.build).ports();
        let swapped = build_port == 0;
        let kind = self.kind;
        let conditions = &self.exprs;
        let held_schema = ctx.input(build_port)?;
        let driving = ctx.input(probe_port)?;
        let logical_inputs = self.inputs.map(|i| filters.physical.operators()[i].logical_output());
        let parent = logical_inputs[build_port];
        let marker = mark_binding(plan, logical_inputs[1], kind);
        let sideways = built.filter;
        let gathered = built.chunks;
        let marking = self.marks_build();
        let kind = if swapped && !marking {
            kind.mirrored().ok_or_else(|| {
                Error::internal(format!(
                    "a {} join was given a build side it has no mirror for",
                    kind.keyword()
                ))
            })?
        } else {
            kind
        };
        let side = Gathered { schema: held_schema, chunks: gathered, marker, swapped };
        let zone = ctx.session.session_time_zone();
        let preserve_columns = dependencies.preserve_columns();
        let read_above = || {
            if kind != JoinKind::Inner || preserve_columns {
                return None;
            }
            brew_logical_planner::optimizer::eliminate::read_above(plan, reference, parent)
        };
        let beneath = |binding| {
            crate::operators::top_n::cutoff::driving_column(
                filters.physical,
                self.inputs[probe_port],
                binding,
                |expr| Some(plan.expr_as::<logical::ColumnExpr>(expr)?.binding),
            )
        };
        let arm = |keyed: Vec<(ExprRef, ColumnBinding)>| {
            let Some((key, binding)) = keyed.into_iter().find_map(|(key, binding)| {
                let (scan, binding) = beneath(binding)?;
                (sideways.scan() == Some(scan)).then_some((key, binding))
            }) else {
                return;
            };
            if let Some(exact) = (filters.exact)(key, binding) {
                sideways.exactly(exact);
            }
            sideways.keying(Keyed::new(plan, key, held_schema.clone(), zone));
            sideways.about(binding);
        };
        if let Some(pad) =
            Padding::new(plan, driving, &side, kind, conditions, resources.cancel, memory)
        {
            let pad = pad.in_session(ctx.session);
            arm(pad.sideways());
            let schema = pad.schema().clone();
            let counters = watch("Pad");
            let pad = pad.watched(Arc::clone(&counters));
            return Ok((OperatorStates::stream(Arc::new(pad)), schema, counters));
        }
        if kind == JoinKind::Single && conditions.is_empty() && !swapped {
            let broadcast = Broadcast::new(driving, side.schema, side.chunks.clone());
            let schema = broadcast.schema().clone();
            let counters = watch("Broadcast");
            return Ok((OperatorStates::stream(Arc::new(broadcast)), schema, counters));
        }
        let probe = if let Some(selected) = dependencies.probe {
            // Inputs uniquely identify the consumer inside a single-consumer plan.
            if filters.physical.operator(selected.node)?.node.inputs() != self.inputs {
                return Err(Error::internal("probe belongs to a different physical join"));
            }
            selected
                .keys
                .map(|keys| {
                    Probe::with_equalities(
                        plan,
                        driving,
                        &side,
                        kind,
                        keys,
                        resources.cancel,
                        memory,
                    )
                    .ok_or_else(|| Error::internal("planned hash probe changed during binding"))
                })
                .transpose()?
        } else {
            Probe::new(plan, driving, &side, kind, conditions, resources.cancel, memory)
        };
        if marking {
            let Some((mark, out)) = probe.and_then(|probe| Marking::new(probe, memory)) else {
                return Err(Error::internal(format!(
                    "a {} join was given a build side no lookup can answer it from",
                    kind.keyword()
                )));
            };
            let mark = mark.in_session(ctx.session).with_sideways(Arc::clone(&sideways));
            arm(mark.sideways());
            let schema = mark.schema().clone();
            let counters = watch("Mark");
            let mark = mark.watched(Arc::clone(&counters));
            return Ok((OperatorStates::breaker(Arc::new(mark), Arc::new(out)), schema, counters));
        }
        if let Some(probe) = probe {
            let probe = probe.in_session(ctx.session).with_sideways(Arc::clone(&sideways));
            arm(probe.sideways());
            let narrowing = probe
                .driving_columns()
                .into_iter()
                .filter_map(|(at, binding)| {
                    // The driving subtree also built other joins. Only filters
                    // on this very cursor constrain the rows that can reach us.
                    let (scan, binding) = beneath(binding)?;
                    let found = below.iter().find(|below| {
                        below.scan() == Some(scan) && below.binding() == Some(binding)
                    })?;
                    found.wanted();
                    Some((at, Arc::clone(found)))
                })
                .collect();
            let probe = probe.narrowed_by(narrowing);
            let probe = match read_above() {
                Some(read) => {
                    let flags = held_schema.bindings().iter().map(|at| read.contains(at)).collect();
                    let probe = probe.read_above(flags);
                    if read.is_empty() { probe.settled_by(Arc::clone(&sideways)) } else { probe }
                }
                None => probe,
            };
            let schema = probe.schema().clone();
            let counters = watch("Probe");
            let probe = probe.watched(Arc::clone(&counters));
            return Ok((OperatorStates::stream(Arc::new(probe)), schema, counters));
        }
        let (join, out) =
            JoinSink::new(plan, driving, side, kind, conditions, resources.cancel, memory);
        let join = join.in_session(ctx.session);
        let schema = join.schema().clone();
        let counters = watch("Join");
        let join = join.watched(Arc::clone(&counters));
        Ok((OperatorStates::breaker(Arc::new(join), Arc::new(out)), schema, counters))
    }
}

fn mark_binding(plan: &Plan, right: NodeRef, kind: JoinKind) -> Option<usize> {
    if kind != JoinKind::Mark {
        return None;
    }
    let logical::Project { exprs, names, .. } =
        (plan.node(right)).downcast_ref::<logical::Project>().copied()?;
    let positions: Vec<usize> = plan
        .expr_list(exprs)
        .iter()
        .enumerate()
        .filter_map(|(position, &expr)| {
            let &ConstantExpr { value } = plan.expr_as::<ConstantExpr>(expr)?;
            (*plan.value(value) == Value::Boolean(true)).then_some(position)
        })
        .collect();
    let position = match positions.as_slice() {
        [position] => *position,
        _ => plan
            .name_list(names)
            .iter()
            .enumerate()
            .rev()
            .find_map(|(position, &name)| (plan.string(name) == "mark").then_some(position))?,
    };
    Some(position)
}
