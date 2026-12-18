//! Execution preparation for the same physical operators held by a plan.

use brew_common::seam::Settings;
use brew_common::{Error, Result, Session};
use brew_expr::BoundSchema;
use brew_logical_planner::{NodeRef, Plan};
use brew_pipeline::{GlobalOperatorState, GlobalSinkState, GlobalSourceState, Morsel, Progress};
use brew_vector::Chunk;
use std::{fmt::Debug, sync::Arc};

/// Execution capabilities, checked before acquiring resources. One operator may combine roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionCapabilities(u8);

impl ExecutionCapabilities {
    /// Produce chunks.
    pub const SOURCE: Self = Self(1);
    /// Transform input chunks.
    pub const STREAM: Self = Self(2);
    /// Consume chunks and finalize shared output.
    pub const SINK: Self = Self(4);
    /// A marker whose work is already performed by its input.
    pub const PASS_THROUGH: Self = Self(8);

    /// Format a plan without opening or executing its child.
    pub const STATIC: Self = Self(16);

    /// A unary sink whose finalized output starts a dependent pipeline.
    pub const BREAKER: Self = Self(Self::SINK.0 | Self::SOURCE.0);

    /// Check a single-stage operator before binding any execution resources.
    ///
    /// # Errors
    /// Reject incompatible roles, input counts and sinks with downstream consumers.
    pub fn validate_inputs(self, inputs: usize, terminal: bool) -> Result<()> {
        let arity = match self {
            Self::SOURCE => 0,
            Self::STREAM | Self::PASS_THROUGH | Self::BREAKER | Self::STATIC => 1,
            Self::SINK if terminal => 1,
            Self::SINK => {
                return Err(Error::internal("a terminal sink cannot feed another operator"));
            }
            _ => return Err(Error::not_implemented("unsupported physical execution capabilities")),
        };
        if arity != inputs {
            return Err(Error::internal("physical execution role has incompatible input arity"));
        }
        Ok(())
    }

    /// Whether all requested capabilities are available.
    #[must_use]
    pub const fn contains(self, requested: Self) -> bool {
        self.0 & requested.0 == requested.0
    }
}

impl std::ops::BitOr for ExecutionCapabilities {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Fresh execution state of the same physical operator, exposing any supported combination.
#[derive(Debug, Default)]
pub struct OperatorStates<'a> {
    /// Shared source progress and read resources.
    pub source: Option<Arc<dyn GlobalSourceState + 'a>>,
    /// Shared streaming preparation; worker scratch is created from it.
    pub stream: Option<Arc<dyn GlobalOperatorState + 'a>>,
    /// Shared sink output and finalization state.
    pub sink: Option<Arc<dyn GlobalSinkState + 'a>>,
    /// No additional execution, for a fused predicate marker.
    pub pass_through: bool,
}

impl<'a> OperatorStates<'a> {
    /// State for a source capability.
    #[must_use]
    pub fn source(source: Arc<dyn GlobalSourceState + 'a>) -> Self {
        Self { source: Some(source), ..Self::default() }
    }

    /// State for a streaming capability.
    #[must_use]
    pub fn stream(stream: Arc<dyn GlobalOperatorState + 'a>) -> Self {
        Self { stream: Some(stream), ..Self::default() }
    }

    /// Terminal state. Its owner retrieves the result after the pipeline finishes.
    #[must_use]
    pub fn sink(sink: Arc<dyn GlobalSinkState + 'a>) -> Self {
        Self { sink: Some(sink), ..Self::default() }
    }

    /// The sink and reader share a fresh result buffer for this execution.
    #[must_use]
    pub fn breaker(
        sink: Arc<dyn GlobalSinkState + 'a>,
        source: Arc<dyn GlobalSourceState + 'a>,
    ) -> Self {
        Self { sink: Some(sink), source: Some(source), ..Self::default() }
    }

    /// A fused marker with no independent evaluation.
    #[must_use]
    pub fn pass_through() -> Self {
        Self { pass_through: true, ..Self::default() }
    }

    /// Capabilities actually prepared; checked against the operator's declaration.
    #[must_use]
    pub fn capabilities(&self) -> ExecutionCapabilities {
        ExecutionCapabilities(
            u8::from(self.source.is_some())
                | (u8::from(self.stream.is_some()) << 1)
                | (u8::from(self.sink.is_some()) << 2)
                | (u8::from(self.pass_through) << 3),
        )
    }
}

/// Ordering of the two semantic inputs of a physical operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputOrder {
    /// Finish the selected build side before probing from the other side.
    BuildProbe(brew_logical_planner::BuildSide),
    /// Drive the child and look up matching parent rows directly.
    Lookup,
    /// Fill the definition once. Only scans of this CTE depend on its completion.
    Materialize,
    /// Finish the anchor once and run the recursive term once per delta.
    Iterate,
}

impl InputOrder {
    /// Semantic ports in phase order. Lookup only drives the first port.
    #[must_use]
    pub fn ports(self) -> [usize; 2] {
        match self {
            Self::BuildProbe(brew_logical_planner::BuildSide::Right) => [1, 0],
            _ => [0, 1],
        }
    }

    /// Return the two physical indices in execution order, apart from direct lookups.
    ///
    /// # Errors
    /// The declared stages must each have their own input.
    pub fn ordered(self, inputs: &[usize]) -> Result<[usize; 2]> {
        let [left, right] = inputs else {
            return Err(Error::internal("expected two physical inputs"));
        };
        if left == right {
            return Err(Error::internal("shared inputs require explicit materialization"));
        }
        Ok(self.ports().map(|port| inputs[port]))
    }
}

/// Query-owned storage may outlive the short borrow used for preparation.
#[derive(Debug)]
pub struct ExecutionResources<'s, 'q> {
    /// Per-statement handle for a terminal Insert.
    pub insert: Option<&'s Arc<crate::InsertGlobalState>>,
    /// Tables resolved against the execution's snapshot.
    pub tables: &'s dyn brew_storage::TableResolver<'q>,
    /// Reservations for this execution.
    pub memory: &'s brew_common::Memory,
    /// Cancellation shared with the executor.
    pub cancel: &'s brew_common::Cancel,
    /// Current definition or recursive delta for a CTE scan.
    pub materialized: Option<&'s crate::operators::Buffered>,
    /// Optional ordered scan feedback channel for TopN.
    pub cutoff: Option<Arc<crate::operators::top_n::cutoff::Cutoff>>,
    /// Operator metrics, when a distinct operator is recorded.
    pub counters: Option<&'s Arc<brew_common::metrics::Counters>>,
}

/// Borrowed preparation inputs; none of these are retained by a reusable operator.
#[derive(Debug)]
pub struct PrepareContext<'a, 'q> {
    /// Original expression owner.
    pub plan: &'q Plan,
    /// Logical identity for metrics and existing compaction policy.
    pub logical: NodeRef,
    /// Layouts in semantic input order, even when the right side executes first.
    pub inputs: &'a [&'a BoundSchema],
    /// Session seam choices.
    pub seams: &'a Settings,
    /// Session expression semantics.
    pub session: &'a Session,
    /// Whether this filter may mark rows for a compatible aggregate.
    pub marking: bool,
}

impl<'a> PrepareContext<'a, '_> {
    /// Layout at the requested semantic input position.
    ///
    /// # Errors
    /// The operator requested an absent input.
    pub fn input(&self, index: usize) -> Result<&'a BoundSchema> {
        self.inputs
            .get(index)
            .copied()
            .ok_or_else(|| Error::internal("missing physical input layout"))
    }
}

/// Storage-specific access for one scan execution, without plan nodes or pipeline roles.
///
/// Format decoding, stripe selection and cursor progress remain with the provider. A cursor is
/// opened once per execution; lazy data-dependent setup occurs when its pipeline is driven.
pub trait ScanCursor: Debug + Send + Sync {
    /// Whether reads can run ahead in consecutive morsel order from zero.
    fn ordered_morsels(&self) -> bool {
        false
    }
    /// Take the next storage work unit.
    fn morsel(&self) -> Option<Morsel>;
    /// Choose storage work units after dependencies have completed.
    fn morsels(&self, threads: usize, weight: usize) -> Option<usize>;
    /// Honor the consumer's preferred batch size, when supported.
    fn gather(&self, _rows: usize) {}
    /// Read a selected storage work unit.
    ///
    /// # Errors
    /// Returns storage, decoding or fused predicate errors.
    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress>;
    /// Cost of fused processing beyond the storage read.
    fn weight(&self) -> usize;
}

#[cfg(test)]
mod tests {
    use super::{ExecutionCapabilities as Roles, InputOrder};
    use brew_logical_planner::BuildSide;

    #[test]
    fn terminal_sinks_cannot_feed_a_parent_or_take_a_second_input() {
        assert!(Roles::SINK.validate_inputs(1, false).is_err());
        assert!(Roles::SINK.validate_inputs(2, true).is_err());
        assert!(Roles::BREAKER.validate_inputs(0, false).is_err());
    }

    #[test]
    fn build_order_does_not_change_semantic_input_positions() {
        let inputs = [4, 9];
        let right = InputOrder::BuildProbe(BuildSide::Right);
        let left = InputOrder::BuildProbe(BuildSide::Left);
        assert_eq!(right.ordered(&inputs).unwrap(), [9, 4]);
        assert_eq!(left.ordered(&inputs).unwrap(), [4, 9]);
        assert!(left.ordered(&[4, 4]).is_err());
        assert!(left.ordered(&[4]).is_err());
    }
}
