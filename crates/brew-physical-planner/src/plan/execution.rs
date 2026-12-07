//! Execution preparation for the same physical operators held by a plan.

use crate::Schema;
use brew_common::seam::Settings;
use brew_common::{Result, Session};
use brew_pipeline::{GlobalOperatorState, GlobalSinkState, GlobalSourceState, Morsel, Progress};
use brew_logical_planner::{NodeRef, Plan};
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

/// Borrowed preparation inputs; none of these are retained by a reusable operator.
#[derive(Debug)]
pub struct PrepareContext<'a> {
    /// Original expression owner.
    pub plan: &'a Plan,
    /// Logical identity for metrics and existing compaction policy.
    pub logical: NodeRef,
    /// Already selected input layout, absent for sources.
    pub input: Option<&'a Schema>,
    /// Session seam choices.
    pub seams: &'a Settings,
    /// Session expression semantics.
    pub session: &'a Session,
    /// Whether this filter may mark rows for a compatible aggregate.
    pub marking: bool,
}

/// Storage-specific access for one scan execution, without plan nodes or pipeline roles.
///
/// Native decoding, stripe selection and cursor progress remain with the provider. A cursor is
/// opened once per execution; lazy data-dependent setup occurs when its pipeline is driven.
pub trait ScanCursor: Debug + Send + Sync {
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
