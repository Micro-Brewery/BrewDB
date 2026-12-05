//! Pure immutable physical plan descriptions and the extensible [`PhysicalPlanner`].
//!
//! `brew-physical-plan` intentionally contains zero execution runtime state, thread pools, or
//! chunk scheduling. It sits strictly below both `brew-exec-vectorized` and `brew-exec-compiled`,
//! ensuring both backends share one canonical [`PhysicalPlan`] for lowering, `EXPLAIN`, physical
//! rewrites, plan caching, and future Substrait serialization.

#![forbid(unsafe_code)]

use std::any::Any;
use std::fmt::{Debug, Write};
use std::sync::Arc;

use brew_catalog::manager::CatalogManager;
use brew_common::{Error, Field, Result, Stat};
use brew_expr::datasource::DataSource;
use brew_expr::table_function::TableFunctionRegistry;
use brew_plan::{NodeRef, Plan};
use brew_storage::engine::TxnContext;

/// Pipeline-topology classification of a physical plan node, independent of backend runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalRole {
    /// Leaf scan or table function that starts a pipeline.
    Source,
    /// Streaming unary operator (Filter, Project, Limit, Unnest).
    Streaming,
    /// Unary pipeline breaker that collects input and later serves rows downstream (HashAgg, Sort, TopN, Window).
    Breaker,
    /// Multi-input operator whose children feed distinct build/probe or set pipelines (HashJoin, SetOp).
    MultiInput,
}

/// Physical properties known for a [`PhysicalOperator`] node.
#[derive(Debug, Clone, Default)]
pub struct PhysicalProperties {
    /// Estimated or certified output row count.
    pub estimated_rows: Option<Stat<u64>>,
    /// Whether this operator preserves or establishes input ordering.
    pub preserves_order: bool,
    /// Optional concurrency bound for this operator.
    pub max_threads: Option<usize>,
}

/// Pure, immutable physical plan node shared by `brew-exec-vectorized` and `brew-exec-compiled`.
pub trait PhysicalOperator: Any + Debug + Send + Sync {
    /// Diagnostic operator name shown in `EXPLAIN` and metrics.
    fn name(&self) -> &'static str;

    /// Pipeline-topology role of this operator.
    fn role(&self) -> PhysicalRole;

    /// Child physical operators in input order.
    fn children(&self) -> &[Arc<dyn PhysicalOperator>];

    /// Output column schema produced by this operator.
    fn output_schema(&self) -> &[Field];

    /// Physical properties (cardinality, ordering, concurrency hints).
    fn properties(&self) -> &PhysicalProperties;

    /// Optional extra detail string printed on this node's `EXPLAIN` line.
    fn explain_detail(&self) -> Option<String> {
        None
    }

    /// Validates local operator invariants against its children.
    ///
    /// # Errors
    /// Returns an error if arity, schemas, or physical invariants are violated.
    fn validate(&self) -> Result<()> {
        Ok(())
    }
}

impl dyn PhysicalOperator {
    /// Downcasts a physical plan node to a concrete physical operator descriptor.
    #[must_use]
    pub fn downcast_ref<T: PhysicalOperator>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

/// Built-in physical scan descriptor wrapping any [`DataSource`] (Native, Memory, Parquet, CSV, System).
#[derive(Debug, Clone)]
pub struct PhysicalScan {
    source: Arc<dyn DataSource>,
    properties: PhysicalProperties,
}

impl PhysicalScan {
    /// Creates a physical scan node backed by `source`.
    #[must_use]
    pub fn new(source: Arc<dyn DataSource>, properties: PhysicalProperties) -> Self {
        Self { source, properties }
    }

    /// Returns the underlying [`DataSource`] consumed directly by any execution backend.
    #[must_use]
    pub fn source(&self) -> &Arc<dyn DataSource> {
        &self.source
    }
}

impl PhysicalOperator for PhysicalScan {
    fn name(&self) -> &'static str {
        "PhysicalScan"
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn children(&self) -> &[Arc<dyn PhysicalOperator>] {
        &[]
    }

    fn output_schema(&self) -> &[Field] {
        self.source.schema()
    }

    fn properties(&self) -> &PhysicalProperties {
        &self.properties
    }

    fn explain_detail(&self) -> Option<String> {
        Some(self.source.name().to_owned())
    }
}

/// Complete, validated physical plan tree produced by [`PhysicalPlanner`].
#[derive(Debug, Clone)]
pub struct PhysicalPlan {
    root: Arc<dyn PhysicalOperator>,
}

impl PhysicalPlan {
    /// Wraps and validates a physical operator tree.
    ///
    /// # Errors
    /// Returns an error if any node fails validation.
    pub fn new(root: Arc<dyn PhysicalOperator>) -> Result<Self> {
        fn validate_tree(node: &dyn PhysicalOperator) -> Result<()> {
            for child in node.children() {
                validate_tree(child.as_ref())?;
            }
            node.validate()
        }
        validate_tree(root.as_ref())?;
        Ok(Self { root })
    }

    /// Returns the root physical operator.
    #[must_use]
    pub fn root(&self) -> &Arc<dyn PhysicalOperator> {
        &self.root
    }

    /// Renders an indented textual `EXPLAIN` representation of this physical plan.
    #[must_use]
    pub fn explain(&self) -> String {
        fn write_node(op: &dyn PhysicalOperator, depth: usize, out: &mut String) {
            for _ in 0..depth {
                out.push_str("  ");
            }
            match op.explain_detail() {
                Some(detail) => {
                    let _ = writeln!(
                        out,
                        "{} ({detail}) [columns={}]",
                        op.name(),
                        op.output_schema().len()
                    );
                }
                None => {
                    let _ = writeln!(out, "{} [columns={}]", op.name(), op.output_schema().len());
                }
            }
            for child in op.children() {
                write_node(child.as_ref(), depth + 1, out);
            }
        }
        let mut out = String::new();
        write_node(self.root.as_ref(), 0, &mut out);
        out
    }
}

/// Read-only context supplied to [`PhysicalPlannerRule`] during logical-to-physical planning.
#[derive(Debug)]
pub struct PhysicalPlannerContext<'a> {
    /// Active transaction snapshot for catalog/storage scan creation.
    pub txn: TxnContext,
    /// Attached catalog registry.
    pub catalogs: &'a CatalogManager,
    /// Registered table functions (Parquet, CSV, series, system views).
    pub table_functions: &'a TableFunctionRegistry,
}

/// Extensible rule translating one logical operator node into a [`PhysicalOperator`].
pub trait PhysicalPlannerRule: Debug + Send + Sync {
    /// Canonical lowercase rule name.
    fn name(&self) -> &'static str;

    /// Attempts to plan `node` given its already-planned physical `children`.
    ///
    /// Returns `Ok(None)` if this rule does not apply to `node`.
    ///
    /// # Errors
    /// Returns an error if the rule matches `node` but planning fails.
    fn try_plan(
        &self,
        plan: &Plan,
        node: NodeRef,
        children: &[Arc<dyn PhysicalOperator>],
        ctx: &PhysicalPlannerContext<'_>,
    ) -> Result<Option<Arc<dyn PhysicalOperator>>>;
}

/// Rule-driven logical-to-physical planner producing a pure [`PhysicalPlan`].
#[derive(Debug, Default, Clone)]
pub struct PhysicalPlanner {
    rules: Vec<Arc<dyn PhysicalPlannerRule>>,
}

impl PhysicalPlanner {
    /// Creates an empty physical planner.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a planning rule (later rules take precedence for overriding or extensions).
    pub fn register_rule(&mut self, rule: Arc<dyn PhysicalPlannerRule>) {
        self.rules.push(rule);
    }

    /// Plans a bound logical [`Plan`] into a validated [`PhysicalPlan`].
    ///
    /// # Errors
    /// Returns an error if no registered rule handles a logical operator in `plan`.
    pub fn plan(
        &self,
        logical: &Plan,
        ctx: &PhysicalPlannerContext<'_>,
    ) -> Result<PhysicalPlan> {
        let root = self.plan_node(logical, logical.root(), ctx)?;
        PhysicalPlan::new(root)
    }

    fn plan_node(
        &self,
        logical: &Plan,
        node: NodeRef,
        ctx: &PhysicalPlannerContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let op = logical.node(node);
        let child_refs: Vec<NodeRef> = op.inputs().collect();
        let mut children = Vec::with_capacity(child_refs.len());
        for child_ref in child_refs {
            children.push(self.plan_node(logical, child_ref, ctx)?);
        }
        for rule in self.rules.iter().rev() {
            if let Some(physical) = rule.try_plan(logical, node, &children, ctx)? {
                return Ok(physical);
            }
        }
        Err(Error::not_implemented(format!(
            "no PhysicalPlannerRule registered for logical operator `{}`",
            op.keyword()
        )))
    }
}
