//! State owned by one execution and its worker-local instances.
//!
//! The shared state interfaces are the driver's object-safe calls. Concrete physical states
//! forward those calls to their original physical operator. They do not describe another plan.
use crate::{Lease, Morsel, Progress};
use brew_common::{Error, Result};
use brew_vector::Chunk;
use std::{any::Any, fmt};

/// Mutable state belonging to one worker, never shared with another execution.
pub struct OperatorState {
    inner: Box<dyn Any + Send>,
    /// Metrics must not charge resumed output as fresh input.
    resuming: bool,
    pub(crate) downstream_may_stop: bool,
}

impl OperatorState {
    /// Whether a later stream in this pipeline can stop before consuming the whole input.
    /// A streaming sink's backpressure or disconnect does not impose a SQL row bound.
    #[must_use]
    pub const fn downstream_may_stop(&self) -> bool {
        self.downstream_may_stop
    }

    /// Whether the previous call still owes output from the same input chunk.
    #[must_use]
    pub const fn resuming(&self) -> bool {
        self.resuming
    }

    /// Record a successful batch call, so metrics distinguish resumed output from fresh input.
    pub fn advanced(&mut self, progress: Progress) {
        self.resuming = matches!(progress, Progress::Again);
    }
    /// Wrap some state.
    #[must_use]
    pub fn new<T: Send + 'static>(state: T) -> Self {
        Self { inner: Box::new(state), resuming: false, downstream_may_stop: false }
    }

    /// Inspect the worker's current position without consuming a blocked delivery.
    pub(crate) fn downcast_ref<T: Send + 'static>(&self) -> Result<&T> {
        self.inner.downcast_ref::<T>().ok_or_else(|| {
            Error::internal("operator was handed local state belonging to another operator")
        })
    }

    /// Borrow it back as what it was.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) when the state belongs to a
    /// different operator. That is a driver bug rather than anything a query can cause, and it is
    /// an error rather than a panic because an engine that aborts on its own bug takes the user's
    /// session with it.
    pub fn downcast_mut<T: Send + 'static>(&mut self) -> Result<&mut T> {
        self.inner.downcast_mut::<T>().ok_or_else(|| {
            Error::internal("operator was handed local state belonging to another operator")
        })
    }

    /// Take it back as what it was.
    ///
    /// # Errors
    ///
    /// The same as [`OperatorState::downcast_mut`].
    pub fn downcast<T: Send + 'static>(self) -> Result<T> {
        match self.inner.downcast::<T>() {
            Ok(state) => Ok(*state),
            Err(_) => Err(Error::internal(
                "operator was handed local state belonging to another operator",
            )),
        }
    }
}

impl fmt::Debug for OperatorState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OperatorState")
    }
}

/// Produces chunks. One instance, many concurrent readers.
///
/// A source is shared. Every thread running an instance of the pipeline calls the same object, so
/// [`GlobalSourceState::morsel`] has to be internally synchronised and has to be cheap, because it is called
/// once per unit of work by every thread and a lock held across a read would serialise the scan.
pub trait GlobalSourceState: Send + Sync + fmt::Debug {
    /// Morsels are assigned consecutive indices from zero, in order, and reads
    /// can safely run ahead. A failed worker may wait for every lower index.
    fn ordered_morsels(&self) -> bool {
        false
    }

    /// A unit of work, or `None` when there is no more.
    ///
    /// Called concurrently from every thread running this pipeline.
    fn morsel(&self) -> Option<Morsel>;

    /// How many morsels there are in total, when the source knows before it starts.
    ///
    /// This is how a small query stays on one thread. A scheduler that spins up thirty two
    /// instances to read one chunk has spent more on starting them than the query was ever going to
    /// cost, and the per query floor is one of the four axes the project is measured on. A source
    /// that already knows how much work it has is the honest place to ask, because there is no
    /// estimate involved: a table scan has a chunk count, a Parquet file has row groups, and a
    /// finished operator's buffer has however many chunks it built.
    ///
    /// An answer that is a little wrong costs a little. Too high and an instance starts, asks for a
    /// morsel, is told there are none and stops. Too low and some of the work runs on fewer threads
    /// than it could have. So a source with several files may count the first one and assume the
    /// rest look like it rather than opening all of them to be sure.
    ///
    /// `None` means the source does not know, and the scheduler takes that as permission to use
    /// every thread it has, because a source that cannot count its work is not thereby small.
    ///
    /// `threads` is what the scheduler would lend if the answer came back large enough to want it.
    /// Most sources have a fixed amount of work and ignore it. A source that can choose how finely
    /// to cut its work needs it, because cutting finer than there are threads to run the pieces
    /// costs the cutting and buys nothing.
    ///
    /// `weight` is what the rest of the pipeline spends on a row, counted the way
    /// [`crate::Stream::weight`] counts it, with the source's own reading already in it. A source that
    /// cuts its work by the rows it has needs it, because rows are not what an instance is worth
    /// and were only ever standing in for it. Ordinary work is 1.
    fn morsels(&self, threads: usize, weight: usize) -> Option<usize> {
        let _ = (threads, weight);
        None
    }

    /// Told that the sink wants morsels of about `rows` rows where the source has smaller units.
    ///
    /// Asked once, before [`GlobalSourceState::morsels`], with what [`crate::Sink::gather`] answered. A source whose
    /// units are small and adjacent may hand several out as one morsel up to that many rows, and
    /// anything else ignores it, which is what the default does. Zero means the sink has no wish.
    fn gather(&self, rows: usize) {
        let _ = rows;
    }

    /// Fill `out` from `morsel`, overwriting whatever was in it.
    ///
    /// May be called many times for one morsel, returning [`Progress::More`] until the morsel is
    /// drained and [`Progress::Done`] on the call that drains it. That is what lets a morsel be
    /// larger than a chunk, which the storage format needs, because a block of a wide string
    /// column does not fit in a chunk.
    ///
    /// The contract is overwrite and not append. A source that adds to what was already in `out`
    /// will produce a chunk that grows every call and a driver has no way to notice.
    ///
    /// # Errors
    ///
    /// Whatever reading, decoding or casting reports, carrying the message the user sees.
    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress>;

    /// How much more than reading a row this source does to one. See [`crate::Stream::weight`].
    ///
    /// Zero is a source that only reads, which is what a source usually is, and the pipeline counts
    /// its reading as the 1 that everything else is measured against. This is for the source that
    /// took work off an operator above it: a table scan applying a filter that would otherwise be a
    /// [`crate::Stream`] is doing that stream's work, and if it does not say so then moving the filter down
    /// makes the pipeline look cheaper than it was and the source cuts fewer instances than it needs.
    /// ClickBench 40 is the case, and it went from eight instances to six the moment its filter
    /// moved, which cost more than the move saved.
    fn weight(&self) -> usize {
        0
    }
}

/// Shared execution state used by the driver to invoke a physical streaming operator.
pub trait GlobalOperatorState: Send + Sync + fmt::Debug {
    /// May run ahead as the only stream if errors follow the morsel order.
    /// The operator must deliver its own prefix and have no observable effects.
    fn parallel_with_ordered_errors(&self) -> bool {
        false
    }

    /// Fresh local state for one instance.
    fn local_state(&self) -> OperatorState;

    /// Whether more than one instance of this operator may run at once.
    fn parallel(&self) -> bool;

    /// Do whatever this operator needs doing once, before any instance of it runs.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports.
    fn prepare_once(&self, threads: &Lease<'_>) -> Result<()>;

    /// Whether this operator owes chunks once every instance has finished reading.
    fn drains_once(&self) -> bool;

    /// Whether the typed operator can stop early. See [`crate::Stream::stops_early`].
    fn may_stop(&self) -> bool;

    /// The chunks this operator owes after the last instance finishes reading.
    /// Skip this drain if a downstream operator already returned [`Progress::Done`].
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports, and whatever `out` reports from below it.
    fn drain_once(&self, out: &mut dyn FnMut(&mut Chunk) -> Result<Progress>) -> Result<()>;

    /// Transform `chunk` in place.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports, plus an internal error if the state is the wrong one.
    fn push_state(&self, chunk: &mut Chunk, local: &mut OperatorState) -> Result<Progress>;

    /// How much more than an ordinary operator the typed one spends on a row. See
    /// [`crate::Stream::weight`].
    fn row_weight(&self) -> usize;
}

/// Shared execution state used by the driver to invoke a physical sink.
pub trait GlobalSinkState: Send + Sync + fmt::Debug {
    /// The bounded streaming root that can order failures along with rows.
    fn ordered_root(&self) -> Option<&crate::RootSink> {
        None
    }

    /// Wake pending deliveries after a driver error. See [`crate::Sink::abort`].
    fn abort_state(&self, error: &Error);

    /// Wait for a blocked sink. See [`crate::Sink::wait_ready`].
    ///
    /// # Errors
    /// Propagates cancellation or a missing wake-up mechanism.
    fn wait_ready_state(
        &self,
        blocked: crate::Blocked,
        local: &OperatorState,
        cancel: &brew_common::Cancel,
    ) -> Result<()>;

    /// Fresh local state for one instance.
    fn local_state(&self) -> OperatorState;

    /// Whether more than one instance of this operator may run at once.
    fn parallel(&self) -> bool;

    /// Do whatever this operator needs doing once, before any instance of it runs.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports.
    fn prepare_once(&self, threads: &Lease<'_>) -> Result<()>;

    /// Told which morsel the chunks that come next were read from.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports, plus an internal error if the state is the wrong one.
    fn at_state(&self, morsel: &Morsel, local: &mut OperatorState) -> Result<()>;

    /// Whether rows have to arrive under their own morsel. See [`crate::Sink::keeps_morsels`].
    fn keeps_order(&self) -> bool;

    /// Whether the typed operator can stop early. See [`crate::Sink::stops_early`].
    fn may_stop(&self) -> bool;

    /// Whether the typed operator wants sparse chunks laid out. See [`crate::Sink::wants_full`].
    fn wants_full_chunks(&self) -> bool;

    /// Take one chunk into the local state.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports, plus an internal error if the state is the wrong one.
    fn sink_state(&self, chunk: &Chunk, local: &mut OperatorState) -> Result<Progress>;

    /// Take one chunk that nothing will read again. See [`crate::Sink::sink_taking`].
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports, plus an internal error if the state is the wrong one.
    fn sink_taking_state(&self, chunk: &mut Chunk, local: &mut OperatorState) -> Result<Progress>;

    /// Merge one instance's local state into the global state.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports, plus an internal error if the state is the wrong one.
    fn combine_state(&self, local: OperatorState) -> Result<()>;

    /// Called once, after every merge.
    ///
    /// # Errors
    ///
    /// Whatever the typed operator reports.
    fn finalize_state(&self, threads: &Lease<'_>) -> Result<()>;

    /// How many threads the typed operator could finish on. See [`crate::Sink::finalize_degree`].
    fn finalize_width(&self, ceiling: usize) -> usize;

    /// How many rows the typed operator would like a morsel to hold. See [`crate::Sink::gather`].
    fn gather_rows(&self) -> usize;

    /// How much more than an ordinary operator the typed one spends on a row. See
    /// [`crate::Sink::weight`].
    fn row_weight(&self) -> usize;
}
