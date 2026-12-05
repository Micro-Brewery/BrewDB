//! Pure relational planning and optimizer rule contracts.
//!
//! This module defines the extensible [`LogicalOptimizerRule`] and [`NodeProperties`] contracts
//! that decouple logical optimization from concrete physical operators and pipeline shapes.

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::sync::Arc;

use brew_common::{Result, Stat};
use brew_expr::datasource::TableStatistics;

pub use crate::plan::operator::{ExpressionRoot, ExpressionScope, LogicalOperator};
use crate::plan::Plan;

/// Logical statistics and ordering properties attached to a relational node.
#[derive(Debug, Clone, Default)]
pub struct NodeProperties {
    /// Estimated or certified output cardinality.
    pub estimated_rows: Option<Stat<u64>>,
    /// Read-only statistics handle propagated from leaf scans.
    pub statistics: Option<Arc<dyn TableStatistics>>,
    /// Whether this node preserves input ordering.
    pub preserves_order: bool,
}

/// Context passed into each [`LogicalOptimizerRule`], supporting per-pass disabling and bisection.
#[derive(Debug, Clone, Default)]
pub struct OptimizeContext {
    disabled_rules: BTreeSet<String>,
}

impl OptimizeContext {
    /// Creates an optimization context with all rules enabled.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Disables a named rule (for `SET disabled_optimizers` and differential pass bisection).
    pub fn disable_rule(&mut self, name: impl Into<String>) {
        self.disabled_rules.insert(name.into().to_ascii_lowercase());
    }

    /// Returns `true` if `rule_name` is active in this optimization run.
    #[must_use]
    pub fn is_enabled(&self, rule_name: &str) -> bool {
        !self.disabled_rules.contains(&rule_name.to_ascii_lowercase())
    }
}

/// Pure relational rewrite pass over a bound [`Plan`].
pub trait LogicalOptimizerRule: Debug + Send + Sync {
    /// Canonical lowercase rule name used by `disabled_optimizers` and `duckdb_optimizers()`.
    fn name(&self) -> &'static str;

    /// Applies the rewrite pass in place, returning `true` if the plan changed.
    ///
    /// # Errors
    /// Returns an error if validation or rewrite invariants fail.
    fn apply(&self, plan: &mut Plan, ctx: &OptimizeContext) -> Result<bool>;
}

/// Ordered sequence of [`LogicalOptimizerRule`] passes.
#[derive(Debug, Default, Clone)]
pub struct OptimizerPipeline {
    rules: Vec<Arc<dyn LogicalOptimizerRule>>,
}

impl OptimizerPipeline {
    /// Creates an empty optimizer pipeline.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an optimization rule to the pipeline.
    pub fn push(&mut self, rule: Arc<dyn LogicalOptimizerRule>) {
        self.rules.push(rule);
    }

    /// Lists registered rule names in execution order.
    #[must_use]
    pub fn rule_names(&self) -> Vec<&'static str> {
        self.rules.iter().map(|rule| rule.name()).collect()
    }

    /// Executes every enabled rule in sequence and validates the plan after changes.
    ///
    /// # Errors
    /// Returns an error if any rule fails or leaves the plan invalid.
    pub fn run(&self, plan: &mut Plan, ctx: &OptimizeContext) -> Result<bool> {
        let mut any_changed = false;
        for rule in &self.rules {
            if !ctx.is_enabled(rule.name()) {
                continue;
            }
            if rule.apply(plan, ctx)? {
                any_changed = true;
            }
        }
        Ok(any_changed)
    }
}
