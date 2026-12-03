//! Execution preparation for the same physical operators held by a plan.

use crate::{Scan, Schema};
use brew_common::{Result, Session};
use brew_pipeline::{DynStream, Morsel, Progress, Source};
use brew_plan::{NodeRef, Plan};
use brew_seam::Settings;
use brew_vector::Chunk;
use std::{fmt::Debug, sync::Arc};

/// The pipeline role of an operator, checked before opening any execution resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionKind {
    /// Starts a pipeline by producing chunks.
    Source,
    /// Transforms one input's chunks.
    Stream,
    /// A marker whose work is already performed by its input.
    PassThrough,
}

/// Prepared driver access to one physical operator and its fresh execution state.
#[derive(Debug)]
pub enum ExecutionRole<'a> {
    /// A bound source role.
    Source(Arc<dyn Source + 'a>),
    /// A bound streaming role.
    Stream(Arc<dyn DynStream + 'a>),
    /// No additional execution, for a fused predicate marker.
    PassThrough,
}

/// Borrowed preparation inputs; none of these are retained by a reusable operator.
#[derive(Debug)]
pub struct ExecutionContext<'a> {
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

/// Supplies the storage cursor for a resolved physical scan.
pub trait ScanProvider<'a> {
    /// Open one execution's cursor using the selected source and layout.
    ///
    /// # Errors
    /// Returns source availability, layout or preparation errors.
    fn open(&mut self, scan: &Scan) -> Result<Box<dyn ScanCursor + 'a>>;
}
