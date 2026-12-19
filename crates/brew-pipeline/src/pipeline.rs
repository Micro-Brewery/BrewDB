//! One source, zero or more streams, one sink.

use std::sync::Arc;

use crate::GlobalSourceState;
use crate::PipelineId;
use crate::hold::Held;
use crate::{GlobalOperatorState, GlobalSinkState, OperatorState};

/// A pipeline.
///
/// A query is a directed acyclic graph of these. The cuts are at pipeline breakers, which are the
/// operators that cannot emit anything until they have consumed everything: a hash join's build
/// side, a hash aggregate, a sort, a top n, a window, a distinct and the set operations. An edge
/// is a dependency, so a join's probe pipeline cannot start until its build pipeline's finalize
/// has returned.
///
/// The operators are behind `Arc` because a pipeline is instantiated once per thread and every
/// instance shares the operator objects while having its own local state. At F0 there is one
/// instance and the `Arc` costs nothing, and at F4 the count changes and nothing else does.
///
/// # The lifetime
///
/// An operator may borrow from the plan and the catalog the query was built against. A scan reads
/// its rows out of the catalog's table rather than copying them, and an expression reads its
/// constants and its types out of the plan's arena, so the pipeline lives as long as the plan does
/// and no longer. That is what `'a` is, and it is why the trait objects carry it rather than being
/// the `'static` they default to. A pipeline built from operators that own everything they touch
/// is a `Pipeline<'static>` and nobody has to say so.
#[derive(Debug, Clone)]
pub struct Pipeline<'a> {
    id: PipelineId,
    source: Arc<dyn GlobalSourceState + 'a>,
    streams: Vec<Arc<dyn GlobalOperatorState + 'a>>,
    sink: Arc<dyn GlobalSinkState + 'a>,
    depends_on: Vec<PipelineId>,
}

impl<'a> Pipeline<'a> {
    /// A pipeline with no streaming operators between the source and the sink.
    #[must_use]
    pub fn new(
        id: PipelineId,
        source: Arc<dyn GlobalSourceState + 'a>,
        sink: Arc<dyn GlobalSinkState + 'a>,
    ) -> Self {
        Self { id, source, streams: Vec::new(), sink, depends_on: Vec::new() }
    }

    /// Append a streaming operator. They run in the order they were added.
    #[must_use]
    pub fn then(mut self, stream: Arc<dyn GlobalOperatorState + 'a>) -> Self {
        self.streams.push(stream);
        self
    }

    /// Record that this pipeline cannot start until another has finalised.
    #[must_use]
    pub fn after(mut self, other: PipelineId) -> Self {
        self.depends_on.push(other);
        self
    }

    /// Which pipeline this is, within one query.
    #[must_use]
    pub fn id(&self) -> PipelineId {
        self.id
    }

    /// The source.
    #[must_use]
    pub fn source(&self) -> &dyn GlobalSourceState {
        self.source.as_ref()
    }

    /// The streaming operators, in the order they run.
    #[must_use]
    pub fn streams(&self) -> &[Arc<dyn GlobalOperatorState + 'a>] {
        &self.streams
    }

    /// The sink.
    #[must_use]
    pub fn sink(&self) -> &dyn GlobalSinkState {
        self.sink.as_ref()
    }

    /// The pipelines that have to finish first.
    #[must_use]
    pub fn depends_on(&self) -> &[PipelineId] {
        &self.depends_on
    }

    /// Whether every operator in this pipeline will run as more than one instance.
    ///
    /// One operator that says no is enough, because the instances of a pipeline are instances of
    /// all of it. There is no arrangement where a `LIMIT` runs once and the scan under it runs
    /// sixteen times, since the rows have to go through the limit on the thread that read them.
    #[must_use]
    pub fn parallel(&self) -> bool {
        self.sink.parallel()
            && (self.streams.iter().all(|stream| stream.parallel())
                || self.ordered_errors().is_some())
    }

    pub(crate) fn ordered_errors(&self) -> Option<&crate::RootSink> {
        let [stream] = self.streams.as_slice() else { return None };
        if stream.parallel_with_ordered_errors() && self.source.ordered_morsels() {
            self.sink.ordered_root()
        } else {
            None
        }
    }

    /// How many instances of this pipeline to run, given the most that may run at once.
    ///
    /// Three things bound it and the smallest wins. The ceiling, which is what the pool will lend.
    /// Whether the operators can be instanced at all. And how much work the source says it has,
    /// because an instance with no morsel to read is a thread that was started, told there is
    /// nothing for it and stopped, and on a query that was going to take two milliseconds that is
    /// the whole query.
    ///
    /// That last bound is the floor F4 asks for, arrived at by counting rather than by estimating.
    /// A scan of one stored chunk is one morsel and stays on one thread whatever the machine has,
    /// and a Parquet file of nine row groups uses nine threads and not the sixteen it was offered.
    /// The source is asked however few workers are coming for it, including when that is one. What
    /// it answers is a count, but asking is also how it is told what is about to happen, and a
    /// source that cuts its work differently for one worker than for eight cannot do that if the
    /// one worker case never reaches it. A scan of a stored table cuts a morsel per stripe rather
    /// than a morsel per part, and a morsel per part is one a scan cannot walk ruled out parts
    /// inside of, so a single threaded selective query used to pay for every part it had already
    /// proved held nothing.
    #[must_use]
    pub fn degree(&self, ceiling: usize) -> usize {
        let ceiling = if self.parallel() { ceiling.max(1) } else { 1 };
        self.source.gather(self.sink.gather_rows());
        match self.source.morsels(ceiling, self.weight()) {
            Some(work) => work.clamp(1, ceiling),
            None => ceiling,
        }
    }

    /// What one row costs this pipeline, counted in what the source spends reading it.
    ///
    /// One for the source, plus whatever each operator says it spends beyond an ordinary one. See
    /// [`Stream::weight`](crate::Stream::weight). The source is the only caller, and it is the
    /// caller because the source is what decides how many instances to run and the row count it
    /// used to decide on was only ever standing in for the work behind those rows.
    ///
    /// The source is asked as well as counted, because a source that took an operator's work off it
    /// is doing work this would otherwise have counted twice over or not at all. See
    /// [`GlobalSourceState::weight`](crate::GlobalSourceState::weight).
    #[must_use]
    pub fn weight(&self) -> usize {
        let streams = self.streams.iter().map(|stream| stream.row_weight()).sum::<usize>();
        1_usize
            .saturating_add(self.source.weight())
            .saturating_add(streams)
            .saturating_add(self.sink.row_weight())
    }

    /// How many threads to borrow for this pipeline, which is not always how many instances to run.
    ///
    /// The instances are what [`Pipeline::degree`] says, and that is decided by the source. What
    /// happens after them is the sink's finish, and it runs on the same borrowed threads with every
    /// instance already joined, so it is bounded by a number that was chosen for the scan. On a
    /// thirty two thread machine a million row scan cuts sixteen morsels and a hash aggregate then
    /// merged a million groups on sixteen threads with the other half of the machine parked.
    ///
    /// So the borrow is the larger of the two and the instance count stays the smaller. A thread
    /// borrowed and not used is parked in the pool and is never woken, which is what makes asking
    /// for the wider of the two cheap enough to do on every pipeline.
    #[must_use]
    pub fn lease_degree(&self, ceiling: usize) -> usize {
        self.widths(ceiling).1
    }

    /// The instance count and the borrow width, from one question to the source.
    ///
    /// Both numbers at once because [`Pipeline::degree`] is not a getter. Asking it is how the source
    /// is told what is about to happen, so a scan of a stored table reads its zone maps in there,
    /// drops the parts they rule out and cuts its morsels out of what is left. Asking twice does all
    /// of that twice and keeps the first answer, since the morsels are set once, so the second pass
    /// over the statistics is read and thrown away.
    ///
    /// The caller wants both, because it borrows the wider and runs the narrower, and it had been
    /// getting them from two calls. On TPC-H 12 that was every one of lineitem's 733 parts tested
    /// against the filter twice before a row was read. It also made the ruled out parts count double,
    /// which is how this was found: a scan that could reach nothing reported 1466 parts pruned out of
    /// a table that has 733.
    #[must_use]
    pub fn widths(&self, ceiling: usize) -> (usize, usize) {
        let degree = self.degree(ceiling);
        let ceiling = ceiling.max(1);
        (degree, degree.max(self.sink.finalize_width(ceiling)).clamp(1, ceiling))
    }

    /// Fresh local state for one instance of this pipeline.
    #[must_use]
    pub fn locals(&self) -> Locals {
        let last_stop = self.streams.iter().rposition(|stream| stream.may_stop());
        Locals {
            streams: self
                .streams
                .iter()
                .enumerate()
                .map(|(at, stream)| {
                    let mut local = stream.local_state();
                    local.downstream_may_stop = last_stop.is_some_and(|stop| at < stop);
                    local
                })
                .collect(),
            sink: self.sink.local_state(),
            drain_from: 0,
            held: (0..=self.streams.len()).map(|_| Held::default()).collect(),
            holds_from: if self.sink.may_stop() {
                self.streams.len() + 1
            } else {
                last_stop.map_or(0, |at| at + 1)
            },
            holds_to: self.streams.len() + usize::from(self.sink.wants_full_chunks()),
        }
    }
}

/// One instance's worth of local state, one entry per operator that has any.
#[derive(Debug)]
pub struct Locals {
    /// One per streaming operator, in the same order.
    pub streams: Vec<OperatorState>,
    /// The sink's.
    pub sink: OperatorState,
    /// Drains above the last stream that stopped would feed it unwanted input.
    pub(crate) drain_from: usize,
    /// The sparse chunks held back in front of each operator, and last in front of the sink.
    pub(crate) held: Vec<Held>,
    /// The first boundary anything is held at, which is below the last operator that can stop
    /// early.
    pub(crate) holds_from: usize,
    /// The boundary past the last one anything is held at, which leaves out the one in front of
    /// a sink that does not want full chunks.
    pub(crate) holds_to: usize,
}
