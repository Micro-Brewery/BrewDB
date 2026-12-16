//! Prepare a snapshot-specific parent lookup.
use super::stream::{LinkJoinStream, Resolve, Tested};
use crate::{OperatorStates, PrepareContext};
use brew_common::{LogicalType, Result};
use brew_expr::BoundSchema;
use brew_logical_planner::ColumnBinding;
use brew_storage::Parent;
use std::sync::Arc;
/// Snapshot-specific resources for one physical link lookup.
#[derive(Debug)]
pub struct Linked {
    pub by: Resolve,
    pub parent: Arc<Parent>,
    /// The stored position and the type of each parent column the join projects, in output order.
    pub projected: Vec<(usize, LogicalType)>,
    /// Those same columns as the schema the bindings above this join resolve against.
    pub parent_schema: BoundSchema,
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
    ) -> Result<(OperatorStates<'q>, BoundSchema)> {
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
        let operator = LinkJoinStream::new(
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
