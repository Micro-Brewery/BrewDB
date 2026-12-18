//! The one pull left in the engine.
//!
//! Everything inside the engine pushes. The C API, the shell and the Arrow interface all pull,
//! because a caller that owns the loop is what an embedded library is. So there is exactly one
//! adapter, it sits at the root of the query, and this is it.
//!
//! # Order
//!
//! The root comes in two forms. [`root`] hands chunks out in whatever order they arrive, which is
//! what a query with an `ORDER BY` in it wants, because the operator below has already decided the
//! order and the root would only be getting in its way. [`root_in_order`] puts them back in the
//! order the source cut its morsels, which is what a query with no `ORDER BY` needs the moment more
//! than one thread reads the same file.
//!
//! Without that second form, running a scan on sixteen threads changes the answer to a query that
//! did not ask for an order. SQL does not promise one, so it is not wrong, but every engine people
//! actually use returns the file order for a plain `SELECT` and a user who gets a different order
//! on every run reports it as a bug. The point of having both is that the order becomes something
//! the planner picks, so the scheduler is free to hand morsels out however it likes and the choice
//! never turns into an answer change nobody meant to make.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use brew_common::{Cancel, Error, ErrorCode, Memory, Reservation, Result};
use brew_vector::Chunk;

use crate::Lease;
use crate::Morsel;
use crate::Sink;
use crate::{Blocked, BufferId, Progress};

/// The queue between the last operator and whoever is pulling.
#[derive(Debug)]
struct Shared {
    queue: Mutex<Queue>,
    finished: AtomicBool,
    capacity: Option<usize>,
    buffer: BufferId,
    /// Whether this root restores the source order, kept out here so that asking costs no lock.
    ordered: bool,
    /// Earliest failing morsel. Higher indices can stop before the next read.
    failed_at: AtomicU64,
    /// Whether a chunk is flattened on its way into the queue, which is [`RootReader::flattening`].
    ///
    /// An atomic because the reader is the one that knows the answer and it is handed back after
    /// the sink is built. It is written once, before the query runs, and read once per chunk, so
    /// relaxed ordering is all it needs: there is no second thing whose visibility depends on it.
    flatten: AtomicBool,
    /// Nanoseconds spent flattening, summed over every thread that queued a chunk.
    ///
    /// Here rather than in a stage, because the root is not an operator and no operator's reading
    /// would see it. It is the last copy a query makes, and on a query with a large answer it is a
    /// real part of the time.
    flattened: AtomicU64,
    /// How many ready rows make a worker wait in the sink, or zero when no worker waits. See
    /// [`RootReader::streaming`].
    bound: AtomicUsize,
    /// Wakes the reader when half the bound is ready or the run ends.
    filled: Condvar,
    /// Wakes the workers that wait for room when the reader takes the ready rows or goes away.
    room: Condvar,
    readers: AtomicUsize,
    #[cfg(test)]
    waiting: Mutex<Option<std::sync::mpsc::Sender<()>>>,
}

// Cancel is an atomic flag with an optional deadline and has no wake registration.
// Data, room and terminal transitions always signal their condition variables.
const CHECK_CANCEL: Duration = Duration::from_millis(10);

#[derive(Debug)]
enum State {
    Open,
    Finished,
    Closed,
    Failed(Error),
}

#[derive(Debug)]
struct BufferedChunk {
    chunk: Chunk,
    // Only the streaming queue owns this charge. MaterializedResult charges its own batches.
    _held: Option<Reservation>,
}

/// Everything the root holds under one lock.
#[derive(Debug)]
struct Queue {
    state: State,
    memory: Option<Memory>,
    /// Chunks the reader may take, in the order it will get them.
    ready: VecDeque<BufferedChunk>,
    /// The rows in `ready`, counted only on a streaming root.
    rows: usize,
    /// The rows that wait in the order for the morsels in front of them, counted only on a
    /// streaming root.
    held: usize,
    /// Set when this root restores the source order, `None` when it hands chunks on as they come.
    order: Option<Order>,
}

/// What an order restoring root holds while it waits for the morsels in front of a chunk.
///
/// This is DuckDB's minimum batch index scheme under another name. A chunk is keyed by the morsel it
/// came from and its place within that morsel, which totally orders the output in source order,
/// because every streaming operator transforms a chunk in place and none of them merges chunks
/// across morsels, so a chunk arriving at the sink came from exactly one morsel.
///
/// A streaming reader can consume the current morsel in order as each chunk arrives.
/// Later morsels stay private until the earlier ones have finished.
#[derive(Debug, Default)]
struct Order {
    /// Chunks that have arrived and cannot go yet, by morsel and place within it.
    waiting: BTreeMap<(u64, u64), BufferedChunk>,
    /// Morsels that have finished but have an earlier morsel still in flight.
    finished: BTreeSet<u64>,
    /// The first morsel that has not finished yet.
    next: u64,
}

impl Order {
    /// Records one completed morsel and advances across every contiguous completion.
    fn finish(&mut self, morsel: u64) {
        self.finished.insert(morsel);
        while self.finished.remove(&self.next) {
            self.next += 1;
        }
    }

    /// A streaming reader can take the prefix of the current morsel immediately.
    /// This also lets one large morsel make progress with a one-chunk queue.
    fn release(&mut self, ready: &mut VecDeque<BufferedChunk>, include_current: bool) {
        while let Some((&(morsel, _), _)) = self.waiting.first_key_value() {
            if morsel > self.next || (morsel == self.next && !include_current) {
                break;
            }
            if let Some((_, chunk)) = self.waiting.pop_first() {
                ready.push_back(chunk);
            }
        }
    }

    /// Move everything still waiting onto the ready queue, in key order.
    ///
    /// For the end of a run, once every instance has combined and nothing is being read, so there
    /// is nothing left that could still arrive before any of it. [`Order::release`] cannot do this
    /// on its own because it stops at the first morsel that has not finished, and a chunk that came
    /// out of a drain rather than a morsel is keyed after every morsel a source will ever hand out.
    /// See `crate::serial::drain`.
    fn rest(&mut self, ready: &mut VecDeque<BufferedChunk>) {
        ready.extend(std::mem::take(&mut self.waiting).into_values());
    }
}

/// A sink that hands finished chunks to a caller outside the engine.
///
/// Taking the lock once per chunk at the root of the query is not a cost worth avoiding. The root
/// is the last operator, a chunk is a hundred and twenty thousand rows, and the alternative is a
/// per instance buffer that holds the entire result until the query ends, which is the thing an
/// adapter like this exists to avoid.
#[derive(Debug, Clone)]
pub struct RootSink {
    shared: Arc<Shared>,
}

/// Where one instance of the root has got to.
///
/// An order restoring root needs this and a plain one ignores it. It is the same type either way
/// because a sink has one local state type and two roots that differ in a `bool` are not worth two.
#[derive(Debug, Default)]
pub struct RootPlace {
    /// The morsel this instance is reading, `None` before it has been given one.
    morsel: Option<u64>,
    /// How many chunks of that morsel have gone by, which is the second half of the key.
    at: u64,
}

/// The pulling half.
#[derive(Debug)]
pub struct RootReader {
    shared: Arc<Shared>,
}

/// A sink and the reader that drains it, handing chunks on as they arrive.
///
/// `capacity` is how many chunks may sit in the queue before the sink reports
/// [`Blocked::Downstream`], which is how backpressure from a slow consumer reaches the scheduler
/// through the same four reasons everything else uses. `None` is unbounded, and `None` is what the
/// serial driver needs, because the serial driver has nothing to run while a task is parked and
/// the caller does not start pulling until it returns. A consumer on another thread
/// enables waiting with [`RootReader::streaming`]. A zero capacity has no space for
/// even one batch and returns a missing-waiter error.
#[must_use]
pub fn root(buffer: BufferId, capacity: Option<usize>) -> (RootSink, RootReader) {
    build(buffer, capacity, None)
}

/// A sink and the reader that drains it, putting chunks back in the order the morsels were cut.
///
/// For a query that did not ask for an order of its own and would notice losing the one the file
/// has. `capacity` means the same thing it does on [`root`], with one addition: an instance is told
/// to wait on chunks being held for ordering only when a morsel cut before its own is still being
/// read. The earliest worker can fill the ready queue even if the separate read-ahead
/// buffer is full. Releasing that buffer moves existing batches without copying them.
#[must_use]
pub fn root_in_order(buffer: BufferId, capacity: Option<usize>) -> (RootSink, RootReader) {
    build(buffer, capacity, Some(Order::default()))
}

fn build(
    buffer: BufferId,
    capacity: Option<usize>,
    order: Option<Order>,
) -> (RootSink, RootReader) {
    let shared = Arc::new(Shared {
        finished: AtomicBool::new(false),
        capacity,
        buffer,
        ordered: order.is_some(),
        failed_at: AtomicU64::new(u64::MAX),
        flatten: AtomicBool::new(false),
        flattened: AtomicU64::new(0),
        bound: AtomicUsize::new(0),
        filled: Condvar::new(),
        room: Condvar::new(),
        readers: AtomicUsize::new(1),
        #[cfg(test)]
        waiting: Mutex::new(None),
        queue: Mutex::new(Queue {
            state: State::Open,
            memory: None,
            ready: VecDeque::new(),
            rows: 0,
            held: 0,
            order,
        }),
    });
    (RootSink { shared: Arc::clone(&shared) }, RootReader { shared })
}

impl RootSink {
    pub(crate) fn past_failure(&self, index: u64) -> bool {
        index > self.shared.failed_at.load(Ordering::Relaxed)
    }

    /// A failed worker keeps its morsel open. All lower indices have already
    /// been assigned, so one of them can always advance the queue. The first
    /// failure in source order wakes all peers with the same terminal error.
    pub(crate) fn fail_at(&self, index: u64, error: Error, cancel: &Cancel) -> Result<()> {
        if error.code() == ErrorCode::Interrupt {
            return Err(error);
        }
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        if !queue.open()? {
            return Ok(());
        }
        let previous = self.shared.failed_at.fetch_min(index, Ordering::Relaxed);
        if index < previous
            && let Some(order) = &mut queue.order
        {
            let discarded = order.waiting.split_off(&(index + 1, 0));
            queue.held -= discarded.values().map(|batch| batch.chunk.len()).sum::<usize>();
            drop(discarded);
            self.shared.room.notify_all();
        }
        while queue.open()? {
            cancel.check()?;
            if queue.order.as_ref().is_none_or(|order| order.next == index) {
                self.shared.fail(&mut queue, &error, true);
                return Err(error);
            }
            queue = self.shared.wait(&self.shared.room, queue)?;
        }
        Ok(())
    }

    /// The chunk as it goes into the queue.
    ///
    /// A copy of the handle either way, because the sink is handed a borrow and the queue holds a
    /// chunk of its own. A flattening root spends that copy on the flatten rather than on a clone
    /// of whatever form the chunk arrived in, so the caller outside the engine gets flat columns
    /// and the decode that produces them happens on the worker that produced the chunk instead of
    /// on the single thread that drains the queue afterwards.
    fn taken(&self, chunk: &Chunk) -> Result<Chunk> {
        if self.shared.flatten.load(Ordering::Relaxed) {
            let started = Instant::now();
            let flat = chunk.clone().into_flat();
            let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.shared.flattened.fetch_add(nanos, Ordering::Relaxed);
            return flat;
        }
        Ok(chunk.clone())
    }
}

impl Shared {
    fn full(&self, queue: &Queue, place: &RootPlace) -> bool {
        let bound = self.bound.load(Ordering::Relaxed);
        let full = |chunks| self.capacity.is_some_and(|limit| chunks >= limit);
        if full(queue.ready.len()) || bound > 0 && queue.rows >= bound {
            return true;
        }
        // Later morsels must leave the first one a way to advance, even if it was
        // taken but hasn't reached the sink yet. The drain follows all workers.
        queue.order.as_ref().is_some_and(|order| {
            place.morsel != Some(order.next)
                && place.morsel != Some(u64::MAX)
                && (full(order.waiting.len()) || bound > 0 && queue.rows + queue.held >= bound)
        })
    }

    fn readable(&self, queue: &Queue) -> bool {
        !queue.ready.is_empty()
            && (!matches!(queue.state, State::Open)
                || queue.rows >= self.bound.load(Ordering::Relaxed) / 2
                || self.capacity.is_some_and(|limit| queue.ready.len() >= limit))
    }

    fn advance(&self, queue: &mut Queue, done: Option<u64>, drain: bool) {
        let Some(order) = &mut queue.order else { return };
        if let Some(done) = done {
            order.finish(done);
        }
        let before = queue.ready.len();
        let streaming = self.bound.load(Ordering::Relaxed) > 0;
        if drain {
            order.rest(&mut queue.ready);
        } else {
            order.release(&mut queue.ready, streaming);
        }
        if streaming {
            let added: usize = queue.ready.range(before..).map(|batch| batch.chunk.len()).sum();
            queue.rows += added;
            queue.held -= added;
            if self.readable(queue) {
                self.filled.notify_one();
            }
            self.room.notify_all();
        }
    }

    fn wait<'a>(
        &self,
        condition: &Condvar,
        queue: MutexGuard<'a, Queue>,
    ) -> Result<MutexGuard<'a, Queue>> {
        #[cfg(test)]
        if let Some(signal) = self.waiting.lock().unwrap().take() {
            let _ = signal.send(());
        }
        condition.wait_timeout(queue, CHECK_CANCEL).map(|(guard, _)| guard).map_err(poisoned)
    }

    fn wake_all(&self) {
        self.filled.notify_all();
        self.room.notify_all();
    }

    fn fail(&self, queue: &mut Queue, error: &Error, keep_prefix: bool) {
        if matches!(queue.state, State::Open) {
            queue.state = State::Failed(error.clone());
            if keep_prefix {
                queue.release_prefix();
            }
        }
        if !keep_prefix {
            queue.discard();
        }
        self.wake_all();
    }
}

impl Queue {
    fn discard(&mut self) {
        self.ready.clear();
        self.order = None;
        self.held = 0;
        self.rows = 0;
    }

    // A failed producer can still owe the prefix up to the first gap. Nothing
    // past that gap can be handed out, even after another worker combines.
    fn release_prefix(&mut self) {
        if let Some(mut order) = self.order.take() {
            order.release(&mut self.ready, true);
        }
        self.held = 0;
    }

    fn open(&self) -> Result<bool> {
        match &self.state {
            State::Open => Ok(true),
            State::Failed(error) => Err(error.clone()),
            State::Closed | State::Finished => Ok(false),
        }
    }
}

impl Sink for RootSink {
    type Local = RootPlace;

    fn ordered_root(&self) -> Option<&Self> {
        (self.shared.ordered && self.shared.bound.load(Ordering::Relaxed) > 0).then_some(self)
    }

    fn local(&self) -> RootPlace {
        RootPlace::default()
    }

    /// Only the form that restores the source order.
    ///
    /// A plain root hands chunks on as they arrive, which on one thread is the order the morsels
    /// were cut and on several is the order the threads happened to finish. The engine reaches for
    /// the plain form when the operator below has already decided the order, and that operator is a
    /// sort or a top n whose finished rows are read back out of a buffer. Reading that buffer on
    /// four threads and handing the chunks on as they land would take the order the sort just
    /// produced and shuffle it, which is a wrong answer arrived at by going faster.
    fn parallel(&self) -> bool {
        self.shared.ordered
    }

    fn at(&self, morsel: &Morsel, place: &mut RootPlace) -> Result<()> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        if queue.open()? {
            self.shared.advance(&mut queue, place.morsel, morsel.index() == u64::MAX);
        }
        place.morsel = Some(morsel.index());
        place.at = 0;
        Ok(())
    }

    fn keeps_morsels(&self) -> bool {
        self.shared.ordered
    }

    fn stops_early(&self) -> bool {
        self.shared.bound.load(Ordering::Relaxed) > 0
    }

    fn sink(&self, chunk: &Chunk, place: &mut RootPlace) -> Result<Progress> {
        // Decode on the producer, outside the queue lock. A rejected delivery
        // must leave the input and local position intact for the retry.
        if chunk.is_empty() {
            let queue = self.shared.queue.lock().map_err(poisoned)?;
            return Ok(if queue.open()? { Progress::More } else { Progress::Done });
        }
        let taken = self.taken(chunk)?;
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        if !queue.open()? {
            return Ok(Progress::Done);
        }
        // A later worker already inside the projection can drop its output.
        // Done would stop the earlier workers as well.
        if place.morsel.is_some_and(|index| self.past_failure(index)) {
            return Ok(Progress::More);
        }
        if self.shared.ordered && place.morsel.is_none() {
            return Err(Error::internal(
                "the root was told to keep the source order by a driver that does not say which morsel a chunk came from",
            ));
        }
        if self.shared.full(&queue, place) {
            return Ok(Progress::Blocked(Blocked::Downstream(self.shared.buffer)));
        }
        let held = queue
            .memory
            .as_ref()
            .map(|memory| memory.reserve(taken.footprint() as u64))
            .transpose()?;
        let rows = taken.len();
        let batch = BufferedChunk { chunk: taken, _held: held };
        let streaming = self.shared.bound.load(Ordering::Relaxed) > 0;
        if let (Some(order), Some(morsel)) = (&mut queue.order, place.morsel)
            && !(streaming && (order.next == morsel || morsel == u64::MAX))
        {
            order.waiting.insert((morsel, place.at), batch);
            place.at += 1;
            if streaming {
                queue.held += rows;
            }
        } else {
            queue.ready.push_back(batch);
            if streaming {
                queue.rows += rows;
                if self.shared.readable(&queue) {
                    self.shared.filled.notify_one();
                }
            }
        }
        Ok(Progress::More)
    }

    fn wait_ready(&self, blocked: Blocked, place: &RootPlace, cancel: &Cancel) -> Result<()> {
        // Only a streaming root has a reader on another thread. Waiting for
        // the next pipeline on this lease would deadlock a serial execution.
        if self.shared.bound.load(Ordering::Relaxed) == 0
            || self.shared.capacity == Some(0)
            || blocked != Blocked::Downstream(self.shared.buffer)
        {
            return Err(Error::not_implemented(format!(
                "sink blocked without a waiter: {blocked}"
            )));
        }
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        while queue.open()?
            && !place.morsel.is_some_and(|index| self.past_failure(index))
            && self.shared.full(&queue, place)
        {
            if let Err(error) = cancel.check() {
                self.shared.fail(&mut queue, &error, false);
                return Err(error);
            }
            queue = self.shared.wait(&self.shared.room, queue)?;
        }
        Ok(())
    }

    fn abort(&self, error: &Error) {
        let mut queue = self.shared.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.shared.fail(&mut queue, error, error.code() != ErrorCode::Interrupt);
    }

    fn combine(&self, place: RootPlace) -> Result<()> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        if queue.open()? {
            self.shared.advance(&mut queue, place.morsel, false);
        }
        Ok(())
    }

    fn finalize(&self, _threads: &Lease<'_>) -> Result<()> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        if queue.open()? {
            self.shared.advance(&mut queue, None, true);
            queue.state = State::Finished;
        }
        self.shared.finished.store(true, Ordering::Release);
        self.shared.wake_all();
        Ok(())
    }
}

impl Clone for RootReader {
    fn clone(&self) -> Self {
        self.shared.readers.fetch_add(1, Ordering::Relaxed);
        Self { shared: Arc::clone(&self.shared) }
    }
}

impl Drop for RootReader {
    fn drop(&mut self) {
        if self.shared.readers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.close();
        }
    }
}

impl RootReader {
    /// Ask for every chunk to be in flat form by the time it is queued.
    ///
    /// For the caller outside the engine, which reads a value at a time and would otherwise have to
    /// understand a dictionary and a packed run to read a row. It is asked for here, on the reader,
    /// because the reader is the half the caller holds and the sink is already inside the query by
    /// the time there is anybody to ask.
    ///
    /// Call it before the query runs. Setting it while chunks are arriving is not unsafe and the
    /// answer is not wrong, it is just a result where the first chunks are in whatever form they
    /// were produced in and the rest are flat, which is not a thing any caller wants.
    pub fn flattening(&self) {
        self.shared.flatten.store(true, Ordering::Relaxed);
    }

    /// How long the flattening [`RootReader::flattening`] asked for took, summed over threads.
    ///
    /// Zero for a root nobody asked to flatten.
    #[must_use]
    pub fn flattened_ns(&self) -> u64 {
        self.shared.flattened.load(Ordering::Relaxed)
    }

    /// Ask the workers to wait in the sink while `bound` rows are ready and nobody took them.
    ///
    /// For a caller that reads with [`RootReader::wait_chunks`] on its own thread while the query
    /// runs on another, and sends the rows on before it takes more. Without the bound the query
    /// runs ahead of a slow caller and the queue holds the whole result. Call it before the query
    /// runs. A bound of zero is no bound, which is the default.
    pub fn streaming(&self, bound: usize) {
        self.shared.bound.store(bound, Ordering::Relaxed);
    }

    /// Charge streaming chunks against this budget from admission through delivery.
    /// Configure it before starting producers.
    pub fn set_memory(&self, memory: &Memory) {
        let mut queue = self.shared.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.memory = Some(memory.clone());
    }

    fn wait(&self, into: &mut VecDeque<BufferedChunk>, cancel: Option<&Cancel>) -> Result<bool> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        loop {
            if let Some(cancel) = cancel
                && let Err(error) = cancel.check()
            {
                self.shared.fail(&mut queue, &error, false);
                return Err(match &queue.state {
                    State::Failed(first) => first.clone(),
                    _ => error,
                });
            }
            if self.shared.readable(&queue) {
                std::mem::swap(&mut queue.ready, into);
                queue.rows = 0;
                self.shared.room.notify_all();
                return Ok(true);
            }
            if !queue.open()? {
                return Ok(false);
            }
            queue = if cancel.is_some() {
                self.shared.wait(&self.shared.filled, queue)?
            } else {
                self.shared.filled.wait(queue).map_err(poisoned)?
            };
        }
    }

    /// Take ready chunks, ending the queue's charge as each leaves the reader.
    /// Returns false after the producer finishes and the buffer drains.
    ///
    /// # Errors
    /// Propagates producer errors after their ordered prefix.
    pub fn wait_chunks(&self, into: &mut VecDeque<Chunk>) -> Result<bool> {
        let mut batches = VecDeque::new();
        let more = self.wait(&mut batches, None)?;
        into.extend(batches.into_iter().map(|batch| batch.chunk));
        Ok(more)
    }

    /// Deliver the result on this thread. The charge travels with each batch
    /// through the callback. The callback owns any data it retains afterwards.
    ///
    /// # Errors
    /// Cancellation and callback errors stop the producers and release buffered rows.
    pub fn consume(
        &self,
        cancel: &Cancel,
        each: &mut dyn FnMut(Chunk) -> Result<()>,
    ) -> Result<()> {
        // A scoped producer thread will be joined during unwinding. It must
        // be free to leave a full queue if the callback panics.
        struct CloseOnPanic<'a>(&'a RootReader);
        impl Drop for CloseOnPanic<'_> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    self.0.close();
                }
            }
        }
        let _guard = CloseOnPanic(self);
        let mut batches = VecDeque::new();
        while self.wait(&mut batches, Some(cancel))? {
            for batch in batches.drain(..) {
                // A callback can close another handle while this batch of
                // chunks is detached from the shared queue.
                if matches!(self.shared.queue.lock().map_err(poisoned)?.state, State::Closed) {
                    return Ok(());
                }
                let result = cancel
                    .check()
                    .and_then(|()| batch.chunk.validate_external())
                    .and_then(|()| each(batch.chunk));
                if let Err(error) = result {
                    self.abort(&error);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn abort(&self, error: &Error) {
        let mut queue = self.shared.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.shared.fail(&mut queue, error, false);
    }

    /// The query thread returned. An earlier failure or close stays terminal.
    pub fn end(&self) {
        let mut queue = self.shared.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(queue.state, State::Open) {
            queue.state = State::Finished;
        }
        self.shared.wake_all();
    }

    /// Stop delivery, discard unread chunks and wake both sides. A producer
    /// retrying a blocked delivery now sees [`Progress::Done`].
    pub fn close(&self) {
        let mut queue = self.shared.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !matches!(queue.state, State::Failed(_)) {
            queue.state = State::Closed;
        }
        queue.discard();
        self.shared.wake_all();
    }

    /// The next chunk, or `None` when there is nothing queued right now.
    ///
    /// `None` does not mean the query is over. Ask [`RootReader::is_finished`] for that. The two
    /// questions are separate because with the parallel driver they have different answers, and a
    /// caller written against the serial driver that treats them as one would start silently
    /// truncating results at F4. An order restoring root widens that gap, because it answers `None`
    /// while it holds chunks whose turn has not come.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a thread panicked while
    /// holding the queue.
    pub fn next_chunk(&self) -> Result<Option<Chunk>> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        let Some(batch) = queue.ready.pop_front() else { return Ok(None) };
        if self.shared.bound.load(Ordering::Relaxed) > 0 {
            queue.rows = queue.rows.saturating_sub(batch.chunk.len());
            self.shared.room.notify_all();
        }
        Ok(Some(batch.chunk))
    }

    /// Release the ordered prefix after a failure and discard chunks after the first gap.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a thread panicked while
    /// holding the queue.
    pub fn failed(&self) -> Result<()> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        queue.release_prefix();
        if matches!(queue.state, State::Open) {
            queue.state = State::Finished;
        }
        self.shared.wake_all();
        Ok(())
    }

    /// Whether the pipeline that feeds this has finalised.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.shared.finished.load(Ordering::Acquire)
    }

    /// How many chunks the reader may take right now.
    ///
    /// Not how many the root is holding. An order restoring root that is waiting on an earlier
    /// morsel has chunks it cannot hand over, and they are not counted here because a caller asks
    /// this to size its next pull.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a thread panicked while
    /// holding the queue.
    pub fn queued(&self) -> Result<usize> {
        let queue = self.shared.queue.lock().map_err(poisoned)?;
        Ok(queue.ready.len())
    }

    /// Everything queued, which is what a caller that does not want to write a loop uses.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a thread panicked while
    /// holding the queue.
    pub fn drain(&self) -> Result<Vec<Chunk>> {
        let mut queue = self.shared.queue.lock().map_err(poisoned)?;
        queue.rows = 0;
        self.shared.room.notify_all();
        Ok(queue.ready.drain(..).map(|batch| batch.chunk).collect())
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding the query result queue")
}

#[cfg(test)]
mod tests;
