//! Worker-state erasure for typed push-operator families.
use crate::{GlobalOperatorState, GlobalSinkState, OperatorState, Sink, Stream};
use crate::{Lease, Morsel, Progress};
use brew_common::Result;
use brew_vector::Chunk;

impl<S: Stream> GlobalOperatorState for S {
    fn local_state(&self) -> OperatorState {
        OperatorState::new(self.local())
    }

    fn parallel(&self) -> bool {
        Stream::parallel(self)
    }

    fn prepare_once(&self, threads: &Lease<'_>) -> Result<()> {
        self.prepare(threads)
    }

    fn may_stop(&self) -> bool {
        self.stops_early()
    }

    fn drains_once(&self) -> bool {
        self.drains()
    }

    fn drain_once(&self, out: &mut dyn FnMut(&mut Chunk) -> Result<Progress>) -> Result<()> {
        self.drain(out)
    }

    fn push_state(&self, chunk: &mut Chunk, local: &mut OperatorState) -> Result<Progress> {
        self.push(chunk, local.downcast_mut::<S::Local>()?)
    }

    fn row_weight(&self) -> usize {
        Stream::weight(self)
    }
}

impl<S: Sink> GlobalSinkState for S {
    fn ordered_root(&self) -> Option<&crate::RootSink> {
        Sink::ordered_root(self)
    }

    fn abort_state(&self, error: &brew_common::Error) {
        self.abort(error);
    }

    fn wait_ready_state(
        &self,
        blocked: crate::Blocked,
        local: &OperatorState,
        cancel: &brew_common::Cancel,
    ) -> Result<()> {
        self.wait_ready(blocked, local.downcast_ref::<S::Local>()?, cancel)
    }

    fn local_state(&self) -> OperatorState {
        OperatorState::new(self.local())
    }

    fn parallel(&self) -> bool {
        Sink::parallel(self)
    }

    fn prepare_once(&self, threads: &Lease<'_>) -> Result<()> {
        self.prepare(threads)
    }

    fn at_state(&self, morsel: &Morsel, local: &mut OperatorState) -> Result<()> {
        self.at(morsel, local.downcast_mut::<S::Local>()?)
    }

    fn keeps_order(&self) -> bool {
        self.keeps_morsels()
    }

    fn may_stop(&self) -> bool {
        self.stops_early()
    }

    fn wants_full_chunks(&self) -> bool {
        self.wants_full()
    }

    fn sink_state(&self, chunk: &Chunk, local: &mut OperatorState) -> Result<Progress> {
        self.sink(chunk, local.downcast_mut::<S::Local>()?)
    }

    fn sink_taking_state(&self, chunk: &mut Chunk, local: &mut OperatorState) -> Result<Progress> {
        self.sink_taking(chunk, local.downcast_mut::<S::Local>()?)
    }

    fn combine_state(&self, local: OperatorState) -> Result<()> {
        self.combine(local.downcast::<S::Local>()?)
    }

    fn finalize_state(&self, threads: &Lease<'_>) -> Result<()> {
        self.finalize(threads)
    }

    fn finalize_width(&self, ceiling: usize) -> usize {
        self.finalize_degree(ceiling)
    }

    fn gather_rows(&self) -> usize {
        Sink::gather(self)
    }

    fn row_weight(&self) -> usize {
        Sink::weight(self)
    }
}
