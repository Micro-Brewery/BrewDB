//! The same terminal consumer for vectorized pipelines and compiled output.
use super::{InsertBatch, InsertGlobalState, InsertLocalState, state::Phase};
use brew_common::{Error, Result};
use brew_pipeline::{Lease, Morsel, Progress, Sink};
use brew_vector::Chunk;

impl InsertGlobalState {
    fn receive(&self, local: &mut InsertLocalState, chunk: Chunk) -> Result<Progress> {
        let chunk = chunk.settled()?;
        if chunk.is_empty() {
            return Ok(Progress::More);
        }
        self.received.fetch_add(chunk.len() as u64, std::sync::atomic::Ordering::Relaxed);
        match local {
            InsertLocalState::Buffered(batch) => {
                batch.rows += chunk.len();
                if !self.defer
                    && let Some(writer) = &mut batch.pending
                {
                    writer.push(chunk)?;
                    return Ok(Progress::More);
                }
                batch.held.grow(chunk.footprint() as u64)?;
                batch.chunks.push(chunk.into_pages());
            }
            InsertLocalState::Streaming(lane) => {
                let native =
                    self.native.as_ref().ok_or_else(|| Error::internal("missing Insert stream"))?;
                native.check(self.target(), &chunk)?;
                lane.push(chunk)?;
            }
        }
        Ok(Progress::More)
    }
}

impl Sink for InsertGlobalState {
    type Local = InsertLocalState;
    fn parallel(&self) -> bool {
        self.native.is_some()
    }
    fn keeps_morsels(&self) -> bool {
        self.native.is_some()
    }
    fn gather(&self) -> usize {
        self.native.as_ref().map_or(0, |n| n.stream.gather_rows())
    }
    fn prepare(&self, _: &Lease<'_>) -> Result<()> {
        let mut phase = self.lock()?;
        if !matches!(*phase, Phase::Created) {
            return Err(Error::internal("Insert prepared twice"));
        }
        *phase = Phase::Receiving;
        Ok(())
    }
    fn local(&self) -> Self::Local {
        match &self.native {
            Some(n) => InsertLocalState::Streaming(n.stream.new_lane()),
            None => InsertLocalState::Buffered(InsertBatch {
                chunks: Vec::new(),
                held: self.memory.reservation(),
                rows: 0,
                pending: self
                    .writer
                    .as_ref()
                    .map(|(storage, txn)| super::write::PendingWriter::new(storage.clone(), *txn)),
            }),
        }
    }
    fn at(&self, morsel: &Morsel, local: &mut Self::Local) -> Result<()> {
        if let InsertLocalState::Streaming(lane) = local {
            lane.start_morsel(morsel.index())?;
        }
        Ok(())
    }
    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.receive(local, chunk.clone())
    }
    fn sink_taking(&self, chunk: &mut Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.receive(local, std::mem::replace(chunk, Chunk::empty(&[])))
    }
    fn combine(&self, local: Self::Local) -> Result<()> {
        match local {
            InsertLocalState::Streaming(lane) => lane.finish(),
            InsertLocalState::Buffered(batch) => {
                let mut phase = self.lock()?;
                if !matches!(*phase, Phase::Receiving) {
                    return Err(Error::internal("unexpected Insert worker"));
                }
                *phase = Phase::Combined(batch);
                Ok(())
            }
        }
    }
    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        let mut phase = self.lock()?;
        *phase = match std::mem::replace(&mut *phase, Phase::Taken) {
            Phase::Receiving if self.native.is_some() => Phase::StreamReady,
            Phase::Combined(batch) => Phase::Sealed(batch),
            _ => return Err(Error::internal("Insert finalized without a combined input")),
        };
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{Field, LogicalType, Memory, Value};
    use brew_logical_planner::InsertTarget;
    use brew_vector::Vector;

    fn target() -> InsertTarget {
        InsertTarget {
            name: brew_catalog::QualifiedName::new("memory", "main", "d"),
            oid: 1,
            fields: vec![Field::new("i", LogicalType::Integer)].into(),
        }
    }

    fn chunk(i: i32) -> Chunk {
        Chunk::new(vec![Vector::from_values(LogicalType::Integer, &[Value::Integer(i)]).unwrap()])
            .unwrap()
    }

    #[test]
    fn concurrent_executions_seal_and_release_only_their_own_rows() {
        let target = target();
        let memory = Memory::unlimited();
        std::thread::scope(|threads| {
            for value in 0..4 {
                let memory = &memory;
                let target = target.clone();
                threads.spawn(move || {
                    let state = InsertGlobalState::new(target, memory);
                    let lease = Lease::alone();
                    state.prepare(&lease).unwrap();
                    assert!(state.prepare(&lease).is_err());
                    let mut local = state.local();
                    state.sink(&chunk(value), &mut local).unwrap();
                    state.combine(local).unwrap();
                    assert!(state.take().is_err());
                    state.finalize(&lease).unwrap();
                    let batch = state.take().unwrap();
                    assert_eq!(batch.chunks[0].value_at(0, 0), Value::Integer(value));
                    assert!(state.take().is_err());
                    assert!(state.finalize(&lease).is_err());
                });
            }
        });
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn exceeding_the_budget_releases_the_unpublished_prefix() {
        let first = chunk(1);
        let memory = Memory::with_limit(first.footprint() as u64);
        let state = InsertGlobalState::new(target(), &memory);
        state.prepare(&Lease::alone()).unwrap();
        let mut local = state.local();
        state.sink(&first, &mut local).unwrap();
        assert!(state.sink(&chunk(2), &mut local).is_err());
        drop(local);
        assert_eq!(memory.used(), 0);
        assert!(state.take().is_err());
    }
}
