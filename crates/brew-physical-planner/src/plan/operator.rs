//! Reusable physical operators and their per-execution preparation contract.

use crate::{ExecutionCapabilities, OperatorContext, OperatorStates, PrepareContext, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::NodeRef;
use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// Pipeline-topology classification of a physical plan node, independent of backend runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalRole {
    /// Leaf scan or table/values generator that starts a pipeline.
    Source,
    /// A single input consumed at the statement root.
    Terminal,
    /// Streaming unary operator (`Filter`, `Project`, `Limit`, `LimitTies`).
    Streaming,
    /// Unary pipeline breaker (`Sort`, `TopN`, `Distinct`, `LimitPercent`, `Aggregate`, `Window`).
    Breaker,
    /// Multi-input operator (`Join`, `CrossProduct`, `SetOp`, `MaterializedCte`).
    MultiInput,
}

/// Trait-object coercion helper enabling default [`PhysicalOperator::accept`] dispatch for
/// out-of-crate custom physical operators.
#[doc(hidden)]
pub trait AsPhysicalOperator {
    /// Coerces `&self` to `&dyn PhysicalOperator` for default visitor dispatch.
    fn as_physical_operator(&self) -> &dyn PhysicalOperator;
}

impl<T: PhysicalOperator> AsPhysicalOperator for T {
    fn as_physical_operator(&self) -> &dyn PhysicalOperator {
        self
    }
}

/// Compile-time exhaustive visitor over all 26 built-in [`PhysicalOperator`] types plus open
/// extensions.
///
/// Built-in physical operators dispatch statically to their typed `visit_*` method via
/// [`PhysicalOperator::accept`] without `Any::downcast_ref` ladders. Custom out-of-crate
/// physical operators inherit the default [`PhysicalOperator::accept`] and route directly to
/// [`Self::visit_extension`].
pub trait PhysicalOperatorVisitor {
    fn visit_table_scan(&mut self, op: &crate::TableScan);
    fn visit_filter(&mut self, op: &crate::Filter);
    fn visit_project(&mut self, op: &crate::Project);
    fn visit_dummy(&mut self, op: &crate::Dummy);
    fn visit_explain(&mut self, op: &crate::Explain);
    fn visit_values(&mut self, op: &crate::Values);
    fn visit_insert(&mut self, op: &crate::Insert);
    fn visit_limit(&mut self, op: &crate::Limit);
    fn visit_limit_percent(&mut self, op: &crate::LimitPercent);
    fn visit_limit_ties(&mut self, op: &crate::LimitTies);
    fn visit_sort(&mut self, op: &crate::Sort);
    fn visit_top_n(&mut self, op: &crate::TopN);
    fn visit_distinct(&mut self, op: &crate::Distinct);
    fn visit_aggregate(&mut self, op: &crate::Aggregate);
    /// Visits a multi-set aggregation; unsupported consumers decline it as an extension.
    fn visit_grouping_sets(&mut self, op: &crate::GroupingSets) {
        self.visit_extension(op);
    }
    fn visit_consistent(&mut self, op: &crate::Consistent);
    fn visit_join(&mut self, op: &crate::Join);
    fn visit_cross_product(&mut self, op: &crate::CrossProduct);
    fn visit_link_join(&mut self, op: &crate::LinkJoin);
    fn visit_dependent_join(&mut self, op: &crate::DependentJoin);
    fn visit_window(&mut self, op: &crate::Window);
    fn visit_set_op(&mut self, op: &crate::SetOp);
    fn visit_lateral_function(&mut self, op: &crate::LateralFunction);
    fn visit_materialized_cte(&mut self, op: &crate::MaterializedCte);
    fn visit_cte_scan(&mut self, op: &crate::CteScan);
    fn visit_recursive_cte(&mut self, op: &crate::RecursiveCte);
    fn visit_fetch(&mut self, op: &crate::Fetch);
    fn visit_extension(&mut self, op: &dyn PhysicalOperator);
}

/// Common contract for every physical operator, including locally defined extensions.
///
/// Inputs are indices into the containing plan, always preceding their consumer. Expressions
/// remain in the original owner's pools. Replacements must rebind their operator-scoped slots.
pub trait PhysicalOperator: Any + Debug + Send + Sync + AsPhysicalOperator {
    /// Dispatches this physical operator to a [`PhysicalOperatorVisitor`].
    ///
    /// Built-in operators override this to call their typed `visit_*` method; custom out-of-crate
    /// operators inherit this default and route directly to
    /// [`PhysicalOperatorVisitor::visit_extension`].
    fn accept(&self, visitor: &mut dyn PhysicalOperatorVisitor) {
        visitor.visit_extension(self.as_physical_operator());
    }
    /// Pipeline-topology classification of this operator.
    fn role(&self) -> PhysicalRole {
        match self.inputs().len() {
            0 => PhysicalRole::Source,
            1 => PhysicalRole::Streaming,
            _ => PhysicalRole::MultiInput,
        }
    }
    /// Optional detail string printed on this operator's `EXPLAIN` line.
    fn explain_detail(&self) -> Option<String> {
        None
    }
    /// Declare an executable role before the builder opens any source resources.
    ///
    /// # Errors
    /// An operator without an implementation is rejected before execution preparation.
    fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
        Err(Error::not_implemented(format!("physical operator {} is not executable", self.name())))
    }
    /// Create fresh state for one execution of this same operator.
    ///
    /// # Errors
    /// Returns preparation errors, or rejects an unsupported execution role.
    fn create_state<'a>(
        self: Arc<Self>,
        _context: &PrepareContext<'_, '_>,
    ) -> Result<OperatorStates<'a>> {
        Err(Error::not_implemented(format!("physical operator {} is not executable", self.name())))
    }
    /// Prepare execution state that can retain references to query-owned resources.
    ///
    /// # Errors
    /// Propagates storage, resource and state binding errors.
    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        context: &PrepareContext<'_, 'q>,
        _resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<OperatorStates<'q>> {
        self.create_state(context)
    }
    /// Ordering of multi-input phases. Unary operators use their capabilities directly.
    fn input_order(&self) -> Option<crate::InputOrder> {
        None
    }
    /// Bind a pair of inputs that do not require runtime filter feedback.
    ///
    /// # Errors
    /// Rejects unsupported operators and invalid input layouts.
    fn prepare_pair<'q>(
        &self,
        _context: &PrepareContext<'_, 'q>,
        _memory: &brew_common::Memory,
    ) -> Result<crate::operators::common::BinaryStates<'q>> {
        Err(Error::not_implemented(format!("{} has no paired execution", self.name())))
    }
    /// Logical predicate evaluated inside this operator, if any, for fused metrics.
    fn fused_predicate(&self) -> Option<NodeRef> {
        None
    }
    /// Whether this source reads a stored relation or file. External sources default to reads.
    fn reads_storage(&self) -> bool {
        true
    }
    /// Optional source label used by diagnostics.
    fn source_name(&self) -> Option<&str> {
        None
    }
    /// Label for a selected execution kernel in the operator report.
    fn execution_name(&self) -> &str {
        self.name()
    }
    /// Diagnostic name of this operator.
    fn name(&self) -> &str;
    /// Child node indices, in semantic input order.
    fn inputs(&self) -> &[usize];
    /// Actual output layout, including logical identities used by downstream binding.
    fn schema(&self) -> &BoundSchema;
    /// Properties supported by the node's current proofs.
    fn properties(&self) -> Properties;
    /// Expression roots evaluated by this node; fused marker nodes do not own the evaluation.
    fn expressions(&self) -> &[ExprRef];
    /// Check this node against its source expressions and already validated predecessors.
    ///
    /// # Errors
    /// If input layouts, expressions, properties or selected placement disagree.
    fn validate(&self, context: &OperatorContext<'_>) -> Result<()>;
    /// Replace inputs and recompute dependent layouts, bindings and properties.
    ///
    /// # Errors
    /// If arity, input identity or expression scope cannot be satisfied.
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>>;
    /// Replace owned expression roots and rebind them; invalidate proofs affected by the change.
    ///
    /// # Errors
    /// If arity, types or expression scope cannot be satisfied.
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>>;
}

impl dyn PhysicalOperator {
    /// Inspect a concrete node at a typed backend preparation boundary.
    #[must_use]
    pub fn downcast_ref<T: PhysicalOperator>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

/// One node's source identity and shared physical description.
#[derive(Debug, Clone)]
pub struct Operator {
    /// Original logical identity, retained for diagnostics and execution metrics.
    pub logical: NodeRef,
    /// Open physical node implementation.
    pub node: Arc<dyn PhysicalOperator>,
}

impl Operator {
    /// Logical root of the output subtree, including a filter evaluated by a scan.
    #[must_use]
    pub fn logical_output(&self) -> NodeRef {
        self.node.fused_predicate().unwrap_or(self.logical)
    }

    // Raw operator descriptions can also be built against a standalone
    // expression arena. Check provenance before consulting a logical plan.
    pub(crate) fn has_origin(&self, plan: &brew_logical_planner::Plan) -> bool {
        (self.logical as usize) < plan.node_count()
            && (self.logical_output() as usize) < plan.node_count()
    }

    /// The output layout provided by this node.
    #[must_use]
    pub fn output(&self) -> &BoundSchema {
        self.node.schema()
    }
}
