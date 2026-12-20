//! The source every pipeline breaker finalises into.
//!
//! An operator that cannot answer until it has seen all of its input finishes by building a list of
//! chunks, and something has to read that list back out. [`brew_pipeline::Sink::finalize`] is deliberately not the
//! thing that does it, for the reason its documentation gives: a hash aggregate finalises into a
//! structure and a separate source reads that structure out in parallel, and fusing the two would
//! make the parallel read impossible.
//!
//! So this is that separate source, and there is one of it rather than one per operator. A morsel
//! here is one chunk, which is the right granule when the chunks were built by the operator that
//! filled it rather than read off a disk, because they are already the size everything downstream
//! wants.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use brew_common::{Error, Reservation, Result};
use brew_pipeline::GlobalSourceState;
use brew_pipeline::{Morsel, Progress};
use brew_vector::Chunk;

/// Opening a reader or handing out a shared morsel commits the whole result to that use.
/// Readers may be opened while building the pipelines, before the producer runs.
#[derive(Debug, Default, PartialEq, Eq)]
enum Access {
    #[default]
    Unclaimed,
    Drain,
    Replay,
    Taken,
}

#[derive(Debug, Default)]
struct Shared {
    /// None until publication. Only a draining cursor leaves holes in the published list.
    chunks: Option<Vec<Option<Chunk>>>,
    charged: Vec<Reservation>,
    access: Access,
}

/// Chunks somebody else built, read back out one at a time.
///
/// Cloning one gives another handle on the same list and the same cursor, which is how the sink
/// half and the source half of a pipeline breaker end up looking at the same thing. Reading the
/// list a second time from the start is [`Buffered::reader`] instead.
///
/// The shared cursor hands each chunk out once, so a read through it takes the chunk out of the
/// list rather than copying it, and the rows go when whatever read them is done with them. Kept,
/// they stayed until the query ended: ClickBench q29 counts 8.7 million rows into 2.7 million
/// groups and hands them to a second aggregate, and those 32 MB were still held at the peak of
/// the second one, which only ever read each of them once.
#[derive(Debug, Clone)]
pub struct Buffered {
    shared: Arc<Mutex<Shared>>,
    handed: Arc<AtomicU64>,
    /// Whether a read takes its chunk, which is the shared cursor's way. A [`Buffered::reader`]
    /// leaves the chunks for the other readers of the same list.
    takes: bool,
}

impl Default for Buffered {
    fn default() -> Self {
        Self { shared: Arc::default(), handed: Arc::default(), takes: true }
    }
}

impl Buffered {
    /// Nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The same chunks with a cursor of its own, so this handle sees all of them.
    ///
    /// A pipeline breaker wants the shared cursor, because the rows go past once and the threads
    /// reading them are splitting one pass between them. A materialised `WITH` is the other case:
    /// the rows are held so that every read of the name gets the whole list, and a read that only
    /// saw the chunks another read had not taken yet would be a wrong answer rather than a slower
    /// one. Opening a reader rules out drain and transfer, including before publication.
    /// After a drain or transfer has started, the new reader reports an error on access.
    #[must_use]
    pub fn reader(&self) -> Self {
        if let Ok(mut shared) = self.shared.lock()
            && shared.access == Access::Unclaimed
        {
            shared.access = Access::Replay;
        }
        Self { shared: Arc::clone(&self.shared), handed: Arc::new(AtomicU64::new(0)), takes: false }
    }

    /// Publish the finished chunks once, including an empty result.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a poisoned lock, a reader, or a second publication.
    pub fn fill(&self, chunks: Vec<Chunk>) -> Result<()> {
        self.fill_charged(chunks, Vec::new())
    }

    pub(crate) fn fill_charged(&self, chunks: Vec<Chunk>, charged: Vec<Reservation>) -> Result<()> {
        let mut shared = self.shared.lock().map_err(poisoned)?;
        if !self.takes || shared.chunks.is_some() {
            return Err(Error::internal(
                "cannot publish finished chunks twice or through a reader",
            ));
        }
        shared.charged.extend(charged);
        shared.chunks = Some(chunks.into_iter().map(Some).collect());
        Ok(())
    }

    /// Stage reservations before publication. They stay with the result until transfer or
    /// the last handle drops, even if the shared cursor has already handed out every chunk.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a poisoned lock, a reader, or an already published result.
    pub fn charge(&self, charged: Vec<Reservation>) -> Result<()> {
        let mut shared = self.shared.lock().map_err(poisoned)?;
        if !self.takes || shared.chunks.is_some() {
            return Err(Error::internal(
                "cannot charge finished chunks after publication or through a reader",
            ));
        }
        shared.charged.extend(charged);
        Ok(())
    }

    /// How many chunks are in there.
    ///
    /// # Errors
    ///
    /// Fails on a poisoned lock or a reader opened after consumption started.
    pub fn len(&self) -> Result<usize> {
        let shared = self.shared.lock().map_err(poisoned)?;
        if !self.takes && shared.access != Access::Replay {
            return Err(Error::internal("cannot replay a consumed buffer"));
        }
        Ok(shared.chunks.as_ref().map_or(0, Vec::len))
    }

    /// Whether there are no chunks.
    ///
    /// # Errors
    /// The same as [`Buffered::len`].
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Every chunk, leaving nothing behind for any handle on the same list.
    ///
    /// For the one reader that turns the whole list into something else and never reads it again,
    /// so that the list and what it was turned into are not both held. What the chunks are charged
    /// comes with them, for the caller to drop when it drops them.
    ///
    /// # Errors
    ///
    /// Fails without removing anything unless the entire published result is unclaimed.
    pub fn take(&self) -> Result<(Vec<Chunk>, Vec<Reservation>)> {
        let mut shared = self.shared.lock().map_err(poisoned)?;
        if !self.takes || shared.access != Access::Unclaimed {
            return Err(Error::internal("finished chunks already claimed"));
        }
        let chunks = shared.chunks.as_mut().ok_or_else(unfilled)?;
        // Check before moving anything. A hole must never turn into a shorter result.
        if chunks.iter().any(Option::is_none) {
            return Err(Error::internal("a finished chunk was read already"));
        }
        let chunks = std::mem::take(chunks).into_iter().flatten().collect();
        shared.access = Access::Taken;
        Ok((chunks, std::mem::take(&mut shared.charged)))
    }

    /// Inspect a chunk by position without advancing a cursor.
    ///
    /// # Errors
    ///
    /// Rejects missing publications, conflicting readers and already consumed chunks.
    pub fn at(&self, index: usize) -> Result<Option<Chunk>> {
        let shared = self.shared.lock().map_err(poisoned)?;
        if shared.access == Access::Taken || (!self.takes && shared.access != Access::Replay) {
            return Err(Error::internal("cannot replay a consumed buffer"));
        }
        match shared.chunks.as_ref().ok_or_else(unfilled)?.get(index) {
            Some(Some(chunk)) => Ok(Some(chunk.clone())),
            Some(None) => Err(Error::internal("a finished chunk was read already")),
            None => Ok(None),
        }
    }

    fn take_at(&self, index: usize) -> Result<Option<Chunk>> {
        let mut shared = self.shared.lock().map_err(poisoned)?;
        if !matches!(shared.access, Access::Unclaimed | Access::Drain) {
            return Err(Error::internal("cannot drain a replayed or transferred buffer"));
        }
        let Some(slot) = shared.chunks.as_mut().ok_or_else(unfilled)?.get_mut(index) else {
            return Ok(None);
        };
        let chunk =
            slot.take().ok_or_else(|| Error::internal("a finished chunk was read already"))?;
        // Grouping sets issue their own morsels and call read directly.
        shared.access = Access::Drain;
        Ok(Some(chunk))
    }
}

fn unfilled() -> Error {
    Error::internal("finished chunks have not been published")
}

impl GlobalSourceState for Buffered {
    fn morsel(&self) -> Option<Morsel> {
        // The trait reports errors through read. On a conflicting cursor or a poisoned lock,
        // give it one opportunity to do so instead of reporting a successful empty scan.
        let count = match self.shared.lock() {
            Ok(mut shared) => {
                let len = shared.chunks.as_ref()?.len();
                match (&shared.access, self.takes) {
                    (Access::Unclaimed, true) => {
                        shared.access = Access::Drain;
                        len
                    }
                    (Access::Drain, true) | (Access::Replay, false) => len,
                    _ => 1,
                }
            }
            Err(_) => 1,
        };
        let index = self.handed.fetch_add(1, Ordering::Relaxed);
        (index < count as u64).then(|| Morsel::new(index, index, index + 1))
    }

    fn morsels(&self, threads: usize, _weight: usize) -> Option<usize> {
        let shared = self.shared.lock().ok()?;
        let chunks = shared.chunks.as_deref().unwrap_or_default();
        let rows = chunks.iter().flatten().map(Chunk::len).sum::<usize>();
        // Finished chunks can feed another expensive pipeline, not only a small result drain.
        // A fixed four-worker ceiling also limited regexp projection and regrouping over millions
        // of distinct strings. Keep the row threshold for small results, and let the caller's
        // thread budget bound large ones.
        let useful = rows.div_ceil(50_000).max(1);
        Some(chunks.len().min(threads).min(useful))
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        if morsel.is_drained() {
            return Err(Error::internal("a finished morsel was read already"));
        }
        let index = morsel.cursor() as usize;
        let chunk = if self.takes { self.take_at(index)? } else { self.at(index)? };
        match chunk {
            Some(chunk) => {
                *out = chunk;
                morsel.advance(1);
                Ok(Progress::Done)
            }
            None => Err(Error::internal(format!("{morsel} asks for a chunk nobody built"))),
        }
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding an operator's finished chunks")
}

impl fmt::Display for Buffered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.len() {
            Ok(chunks) => write!(f, "{chunks} finished chunks"),
            Err(_) => write!(f, "finished chunks nobody can read"),
        }
    }
}

#[cfg(test)]
mod tests {
    use brew_common::{LogicalType, Value};
    use brew_vector::{Data, Vector};

    use super::{Buffered, Chunk, GlobalSourceState, Morsel, Progress};

    fn chunk(values: &[i32]) -> Chunk {
        let column = Vector::flat(LogicalType::Integer, Data::Int32(values.to_vec().into()))
            .expect("integers are an i32 layout");
        Chunk::new(vec![column]).expect("one column is one length")
    }

    #[test]
    fn a_morsel_is_one_chunk_and_they_run_out() {
        let buffered = Buffered::new();
        buffered.fill(vec![chunk(&[1]), chunk(&[2])]).expect("two chunks");

        let first = buffered.morsel().expect("a first chunk");
        assert_eq!(first.len(), 1);
        assert!(buffered.morsel().is_some(), "a second chunk");
        assert!(buffered.morsel().is_none(), "and no third");
    }

    #[test]
    fn a_large_materialized_source_can_use_the_callers_threads() {
        let buffered = Buffered::new();
        let values = vec![0_i32; 6_250];
        buffered.fill((0..128).map(|_| chunk(&values)).collect()).expect("128 chunks");
        assert_eq!(buffered.morsels(16, 1), Some(16));
        assert_eq!(buffered.morsels(8, 1), Some(8));
        assert_eq!(buffered.morsels(32, 1), Some(16));
    }

    #[test]
    fn reading_a_morsel_drains_it_in_one_call() {
        let buffered = Buffered::new();
        buffered.fill(vec![chunk(&[7, 8])]).expect("one chunk");

        let mut morsel = buffered.morsel().expect("the one chunk");
        let mut out = Chunk::empty(&[]);
        assert_eq!(buffered.read(&mut morsel, &mut out).expect("it is there"), Progress::Done);
        assert!(morsel.is_drained());
        assert_eq!(out.value_at(0, 0), Value::Integer(7));
        assert_eq!(out.value_at(1, 0), Value::Integer(8));
    }

    /// Nothing hands out a morsel for a chunk that does not exist, so this is a bug in a source
    /// rather than anything a query can cause, and it says so rather than answering with no rows.
    #[test]
    fn a_morsel_for_a_chunk_nobody_built_is_an_error() {
        let buffered = Buffered::new();
        buffered.fill(vec![chunk(&[1])]).expect("one chunk");

        let mut invented = Morsel::new(4, 4, 5);
        let mut out = Chunk::empty(&[]);
        let why = buffered.read(&mut invented, &mut out).expect_err("there is no chunk four");
        assert!(why.to_string().contains("a chunk nobody built"), "{why}");
    }

    /// Two reads of a materialised `WITH` both get the whole list, and a clone is still the same
    /// reader as the one it was cloned from.
    #[test]
    fn a_reader_starts_again_and_a_clone_carries_on() {
        let buffered = Buffered::new();
        buffered.fill(vec![chunk(&[1]), chunk(&[2])]).expect("two chunks");

        let one = buffered.reader();
        let two = buffered.reader();
        assert!(one.morsel().is_some(), "the first reader takes the first chunk");
        assert_eq!(two.morsel().expect("the second reader starts again").cursor(), 0);

        let along = one.clone();
        assert_eq!(along.morsel().expect("the clone carries on").cursor(), 1);
        assert!(one.morsel().is_none(), "and the pair of them have taken both");
    }

    /// The shared cursor takes what it reads, so the list stops holding it, and a reader of its own
    /// leaves the chunks where they are for the next one.
    #[test]
    fn the_shared_cursor_takes_its_chunks_and_a_reader_does_not() {
        let buffered = Buffered::new();
        buffered.fill(vec![chunk(&[1]), chunk(&[2])]).expect("two chunks");

        let reader = buffered.reader();
        let mut morsel = reader.morsel().expect("the first chunk");
        let mut out = Chunk::empty(&[]);
        reader.read(&mut morsel, &mut out).expect("it is there");
        assert_eq!(out.value_at(0, 0), Value::Integer(1));
        assert!(buffered.at(0).expect("still there").is_some(), "a reader leaves it");

        let buffered = Buffered::new();
        buffered.fill(vec![chunk(&[1]), chunk(&[2])]).expect("two chunks");
        let mut morsel = buffered.morsel().expect("the first chunk");
        buffered.read(&mut morsel, &mut out).expect("it is there");
        assert_eq!(out.value_at(0, 0), Value::Integer(1));
        assert_eq!(buffered.len().expect("readable"), 2, "the list keeps its length");
        let why = buffered.at(0).expect_err("the shared cursor took it");
        assert!(why.to_string().contains("read already"), "{why}");
        assert!(buffered.at(1).expect("readable").is_some(), "and nothing else");
    }

    #[test]
    fn an_empty_buffer_hands_out_nothing() {
        let buffered = Buffered::new();
        assert_eq!(buffered.len().expect("readable"), 0);
        assert!(buffered.morsel().is_none());
    }

    #[test]
    fn polling_before_fill_does_not_skip_the_first_chunk() -> brew_common::Result<()> {
        let out = Buffered::new();
        let reader = out.reader();
        assert!(reader.morsel().is_none());
        out.fill(vec![chunk(&[1])])?;
        assert_eq!(reader.morsel().unwrap().cursor(), 0);
        Ok(())
    }

    #[test]
    fn only_a_published_result_can_be_transferred_once() -> brew_common::Result<()> {
        let out = Buffered::new();
        assert!(out.take().is_err());
        assert!(out.at(0).is_err());
        out.fill(vec![])?;
        assert!(out.take()?.0.is_empty());
        assert!(out.take().is_err());
        assert!(out.fill(vec![]).is_err());
        Ok(())
    }

    #[test]
    fn a_second_publication_cannot_replace_chunks_or_extend_the_charge() -> brew_common::Result<()>
    {
        let memory = brew_common::Memory::unlimited();
        let out = Buffered::new();
        out.charge(vec![memory.reserve(10)?])?;
        out.fill(vec![chunk(&[1])])?;
        assert!(out.fill(vec![]).is_err());
        assert!(out.charge(vec![memory.reserve(20)?]).is_err());
        let (chunks, held) = out.take()?;
        assert_eq!(chunks.len(), 1);
        assert_eq!(held[0].bytes(), 10);
        assert_eq!(memory.used(), 10);
        drop((chunks, held));
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn failed_transfer_preserves_the_remaining_chunks() -> brew_common::Result<()> {
        let out = Buffered::new();
        out.fill(vec![chunk(&[1]), chunk(&[2])])?;
        let mut batch = Chunk::empty(&[]);
        out.read(&mut out.morsel().unwrap(), &mut batch)?;
        assert!(out.take().is_err());
        out.read(&mut out.morsel().unwrap(), &mut batch)?;
        assert_eq!(batch.value_at(0, 0), Value::Integer(2));
        Ok(())
    }

    #[test]
    fn an_outstanding_morsel_excludes_transfer_and_replay() -> brew_common::Result<()> {
        let out = Buffered::new();
        out.fill(vec![chunk(&[1])])?;
        let mut issued = out.morsel().unwrap();
        assert!(out.take().is_err());
        let reader = out.reader();
        assert!(reader.at(0).is_err());
        let mut batch = Chunk::empty(&[]);
        assert!(reader.read(&mut reader.morsel().unwrap(), &mut batch).is_err());
        out.read(&mut issued, &mut batch)?;
        assert!(out.read(&mut issued, &mut batch).is_err());
        Ok(())
    }

    #[test]
    fn replay_excludes_transfer_and_drain_until_the_last_handle_drops() -> brew_common::Result<()> {
        let memory = brew_common::Memory::unlimited();
        let out = Buffered::new();
        let first = out.reader();
        out.charge(vec![memory.reserve(42)?])?;
        out.fill(vec![chunk(&[1])])?;
        let second = out.reader();
        assert!(out.take().is_err());
        assert!(first.take().is_err());
        let mut batch = Chunk::empty(&[]);
        assert!(out.read(&mut out.morsel().unwrap(), &mut batch).is_err());
        drop(out);
        for reader in [first, second] {
            reader.read(&mut reader.morsel().unwrap(), &mut batch)?;
            assert_eq!(batch.value_at(0, 0), Value::Integer(1));
            assert_eq!(memory.used(), 42);
        }
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn concurrent_transfers_cannot_split_the_chunks_and_reservations() -> brew_common::Result<()> {
        let memory = brew_common::Memory::unlimited();
        let out = Buffered::new();
        out.fill_charged(vec![chunk(&[1])], vec![memory.reserve(42)?])?;
        let start = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let take = || {
                start.wait();
                out.take()
            };
            let other = scope.spawn(take);
            [take(), other.join().unwrap()]
        });
        let mut winners = results.into_iter().filter_map(Result::ok);
        let (chunks, charged) = winners.next().unwrap();
        assert!(winners.next().is_none());
        assert_eq!(chunks.len(), 1);
        assert_eq!(charged[0].bytes(), 42);
        drop((chunks, charged));
        assert_eq!(memory.used(), 0);
        Ok(())
    }
}
