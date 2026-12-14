//! Bind build and probe phases, preserving the semantic input order after a build-side swap.
use super::{
    Resolve, Tested,
    gather::Keep,
    hash_join::{Broadcast, Gathered, Join, Marking, Padding, Probe},
    linkjoin::LinkJoin,
    sideways::{self, Exact, Keyed, Sideways},
};
use crate::operators::Buffered;
use crate::{OperatorStates, PrepareContext, Schema};
use brew_common::{Error, LogicalType, Memory, Result, Value, metrics::Counters};
use brew_logical_planner::{
    self as logical, BuildSide, ColumnBinding, ConstantExpr, ExprRef, JoinKind, NodeRef, Plan,
};
use brew_pipeline::GlobalSinkState;
use brew_storage::Parent;
use std::sync::Arc;

/// State for a pair whose build and probe can be bound together.
#[derive(Debug)]
pub struct BinaryStates<'q> {
    /// Consume the held input.
    pub build: Arc<dyn GlobalSinkState + 'q>,
    /// Label for the build operator's metrics.
    pub build_name: &'static str,
    /// Drive the other input after the build completes.
    pub probe: OperatorStates<'q>,
    /// Output layout of the probe stage.
    pub schema: Schema,
}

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
    /// Build and probe relations in execution order.
    pub relations: [NodeRef; 2],
    /// Filters already attached to operators below this join.
    pub below: &'s [Arc<Sideways<'q>>],
    /// Storage-specific exact lookup, when available.
    pub exact: &'s dyn Fn(ExprRef, ColumnBinding) -> Option<Exact>,
}

impl std::fmt::Debug for JoinFilters<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinFilters")
            .field("relations", &self.relations)
            .field("filters", &self.below.len())
            .finish_non_exhaustive()
    }
}

impl crate::Join {
    /// Prepare the build sink before binding scans on the driving side.
    #[must_use]
    pub fn prepare_build<'q>(&self, memory: &Memory) -> JoinBuild<'q> {
        let filter = Sideways::new();
        let (sink, chunks) =
            Keep::watching(memory, Some(Arc::clone(&filter)), self.kind == JoinKind::Positional);
        JoinBuild { sink: Arc::new(sink), filter, chunks }
    }

    /// Select the probe kernel and bind runtime filters after the lower stages have been prepared.
    ///
    /// # Errors
    /// Rejects incompatible build sides or missing bindings.
    pub fn prepare_probe<'q>(
        &self,
        ctx: &PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
        built: JoinBuild<'q>,
        filters: JoinFilters<'_, 'q>,
        watch: impl Fn(&str) -> Arc<Counters>,
    ) -> Result<(OperatorStates<'q>, Schema, Arc<Counters>)> {
        let plan = ctx.plan;
        let reference = ctx.logical;
        let memory = resources.memory;
        let [parent, driving_logical] = filters.relations;
        let below = filters.below;
        let swapped = self.build == BuildSide::Left;
        let kind = self.kind;
        let conditions = self.conditions;
        let held_schema = ctx.input(usize::from(!swapped))?;
        let driving = ctx.input(usize::from(swapped))?;
        let right_logical = if swapped { driving_logical } else { parent };
        let marker = mark_binding(plan, right_logical, kind);
        let sideways = built.filter;
        let gathered = built.chunks;
        let marking = swapped && matches!(kind, JoinKind::Semi | JoinKind::Anti);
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
        let arm = |keyed: Vec<(ExprRef, ColumnBinding)>| {
            let Some((key, binding)) = keyed.into_iter().find_map(|(key, binding)| {
                sideways::beneath(plan, driving_logical, binding).map(|binding| (key, binding))
            }) else {
                return;
            };
            if let Some(exact) = (filters.exact)(key, binding) {
                sideways.exactly(exact);
            }
            sideways.keying(Keyed::new(plan, key, held_schema.clone(), zone));
            sideways.about(binding);
        };
        if marking {
            let made =
                Marking::new(plan, driving, &side, kind, conditions, resources.cancel, memory);
            let Some((mark, out)) = made else {
                return Err(Error::internal(format!(
                    "a {} join was given a build side no lookup can answer it from",
                    kind.keyword()
                )));
            };
            let mark = mark.in_session(ctx.session).with_sideways(Arc::clone(&sideways));
            let mark = match brew_logical_planner::optimizer::eliminate::read_above(
                plan, reference, parent,
            ) {
                Some(read) => {
                    let flags = held_schema.bindings().iter().map(|at| read.contains(at)).collect();
                    mark.read_above(flags)
                }
                None => mark,
            };
            arm(mark.sideways());
            let schema = mark.schema().clone();
            let counters = watch("Mark");
            let mark = mark.watched(Arc::clone(&counters));
            return Ok((OperatorStates::breaker(Arc::new(mark), Arc::new(out)), schema, counters));
        }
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
        if let Some(probe) =
            Probe::new(plan, driving, &side, kind, conditions, resources.cancel, memory)
        {
            let probe = probe.in_session(ctx.session).with_sideways(Arc::clone(&sideways));
            arm(probe.sideways());
            let narrowing = probe
                .driving_columns()
                .into_iter()
                .filter_map(|(at, binding)| {
                    let binding = sideways::beneath(plan, driving_logical, binding)?;
                    let found = below.iter().find(|below| below.binding() == Some(binding))?;
                    found.wanted();
                    Some((at, Arc::clone(found)))
                })
                .collect();
            let probe = probe.narrowed_by(narrowing);
            let read =
                brew_logical_planner::optimizer::eliminate::read_above(plan, reference, parent);
            let probe = match read {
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
            Join::new(plan, driving, side, kind, conditions, resources.cancel, memory);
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

/// Snapshot-specific resources for one physical link lookup.
#[derive(Debug)]
pub struct Linked {
    pub by: Resolve,
    pub parent: Arc<Parent>,
    /// The stored position and the type of each parent column the join projects, in output order.
    pub projected: Vec<(usize, LogicalType)>,
    /// Those same columns as the schema the bindings above this join resolve against.
    pub parent_schema: Schema,
    /// The equalities the join is on, each as the child's column and the parent's.
    pub keys: Vec<(ColumnBinding, ColumnBinding)>,
    /// The filters the parent's scan was under, when there were any.
    pub tested: Option<Tested>,
}

impl crate::LinkJoin {
    /// Bind the stored parent lookup, pushed predicates and projected columns.
    ///
    /// # Errors
    /// Propagates invalid row ids and storage layout errors.
    pub fn prepare_lookup<'q>(
        &self,
        ctx: &PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
        found: Linked,
    ) -> Result<(OperatorStates<'q>, Schema)> {
        let plan = ctx.plan;
        let child = ctx.input(0)?;
        let child_types = child.types();
        let parent_types = found.parent_schema.types();
        let keys: Vec<(usize, usize)> = found
            .keys
            .iter()
            .filter_map(|&(child_key, parent_key)| {
                let at = child.position_of(child_key)?;
                let taken = found.parent_schema.position_of(parent_key)?;
                (child_types.get(at)? == parent_types.get(taken)?).then_some((taken, at))
            })
            .collect();
        let operator = LinkJoin::new(
            plan,
            self.kind,
            found.by,
            found.parent,
            found.projected,
            self.rid,
            child,
            &found.parent_schema,
            ctx.seams,
            resources.memory,
            resources.cancel.clone(),
        )?
        .taking_keys(&keys)
        .testing(found.tested)
        .in_session(ctx.session);
        let schema = operator.schema().clone();
        Ok((OperatorStates::stream(Arc::new(operator)), schema))
    }
}
