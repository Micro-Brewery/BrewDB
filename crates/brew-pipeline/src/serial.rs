//! The single threaded driver, and the instance loop both drivers share.
//!
//! Written out in full because the claim that a push interface costs nothing on one thread should
//! be checkable by reading rather than believed. [`instance`] is the whole of it. The parallel
//! driver in `parallel` runs the same function on several threads and does the combining
//! afterwards, so what is written here is what a thread does either way and there is no second copy
//! of it to get wrong.

use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{Cancel, Error, Result};
use brew_vector::Chunk;

use crate::Lease;
use crate::Morsel;
use crate::OperatorState;
use crate::hold::Held;
use crate::pipeline::{Locals, Pipeline};
use crate::{Blocked, Progress};

/// Set when an instance has had everything it wants, so that the others stop taking morsels.
///
/// A `LIMIT` that has filled up and an operator that failed both mean the same thing to every other
/// instance, including one that still has chunks left in its current morsel.
#[derive(Debug, Default)]
pub(crate) struct Stop(AtomicUsize);

impl Stop {
    /// Whether somebody has said to stop.
    pub(crate) fn asked(&self) -> bool {
        self.0.load(Ordering::Relaxed) != 0
    }

    /// Keep the furthest downstream stop across instances. Zero means still reading.
    pub(crate) fn ask(&self, at: usize) {
        self.0.fetch_max(at + 1, Ordering::Relaxed);
    }

    /// A stream that stopped accepting input can still owe output of its own.
    pub(crate) fn drain_from(&self) -> usize {
        self.0.load(Ordering::Relaxed).saturating_sub(1)
    }
}

/// Run a pipeline to completion on this thread.
///
/// One instance, one morsel at a time, in the order the source hands them out.
///
/// # Errors
///
/// Whatever any operator reports, including a blocked source, stream or sink without a waiter.
pub fn run_serial(pipeline: &Pipeline<'_>, cancel: &Cancel) -> Result<()> {
    drive(pipeline, cancel).inspect_err(|error| pipeline.sink().abort_state(error))
}

fn drive(pipeline: &Pipeline<'_>, cancel: &Cancel) -> Result<()> {
    let stop = Stop::default();
    let alone = Lease::alone();
    for stream in pipeline.streams() {
        stream.prepare_once(&alone)?;
    }
    pipeline.sink().prepare_once(&alone)?;
    let mut locals = pipeline.locals();
    instance(pipeline, cancel, &stop, &mut locals)?;
    cancel.check()?;
    pipeline.sink().combine_state(locals.sink)?;
    drain(pipeline, cancel, stop.drain_from(), Some(locals.streams))?;
    cancel.check()?;
    pipeline.sink().finalize_state(&alone)
}

/// One instance of a pipeline, reading morsels until there are none left or somebody says stop.
///
/// It does not combine and it does not finalise, because with several instances those happen once
/// after all of them have finished rather than once each. The state it filled is left in `locals`
/// for whoever called it to hand over.
pub(crate) fn instance(
    pipeline: &Pipeline<'_>,
    cancel: &Cancel,
    stop: &Stop,
    locals: &mut Locals,
) -> Result<()> {
    let mut chunk = Chunk::empty(&[]);
    let keeps = pipeline.sink().keeps_order();
    let ordered = pipeline.ordered_errors();

    'morsels: while let Some(mut morsel) = taken(pipeline, stop) {
        // The rows held back from the morsel before, while the sink still counts them as its.
        if keeps && released(pipeline, cancel, locals)? == Progress::Done {
            stop.ask(locals.drain_from);
            break;
        }
        // Before the first read of it rather than after the last, because a sink that puts chunks
        // back in the order the morsels were cut has to know where a chunk came from at the moment
        // it arrives, not once the morsel it came from is finished with.
        pipeline.sink().at_state(&morsel, &mut locals.sink)?;
        loop {
            cancel.check()?;
            if stop.asked() || ordered.is_some_and(|root| root.past_failure(morsel.index())) {
                break 'morsels;
            }

            let result = pipeline.source().read(&mut morsel, &mut chunk).and_then(|progress| {
                if let Progress::Blocked(blocked) = progress {
                    return Err(parked(pipeline, blocked));
                }
                Ok((progress, through(pipeline, cancel, 0, &mut chunk, locals)?))
            });
            let (progress, pushed) = match result {
                Ok(pair) => pair,
                Err(error) => {
                    return match ordered {
                        Some(root) => root.fail_at(morsel.index(), error, cancel),
                        None => Err(error),
                    };
                }
            };

            if pushed == Progress::Done {
                stop.ask(locals.drain_from);
                break 'morsels;
            }
            if progress == Progress::Done {
                break;
            }
        }
    }

    // After a stop as well, since what is held below the operator that had enough is still owed
    // to the ones there.
    if released(pipeline, cancel, locals)? == Progress::Done {
        stop.ask(locals.drain_from);
    }
    Ok(())
}

/// Push one chunk through the operators from `start` downwards and into the sink.
///
/// [`Progress::Done`] means somebody below wanted no more input at all, which a caller reading
/// morsels should take as leave to stop reading them. The chunk that came with it has already been
/// delivered, which is what [`Stream::push`](crate::Stream::push) promises.
///
/// `start` is where to begin, and it is not always zero. A chunk that came out of a drain enters
/// the pipeline below the operator that drained it rather than at the top, because the operators
/// above that one have already seen everything they were going to see.
///
/// A chunk too sparse to be worth a push of its own is held in front of the operator it reached
/// and goes on with the ones held after it, which is what `hold` is about. It is taken out of
/// `chunk`, so the caller is left an empty one either way.
pub(crate) fn through(
    pipeline: &Pipeline<'_>,
    cancel: &Cancel,
    start: usize,
    chunk: &mut Chunk,
    locals: &mut Locals,
) -> Result<Progress> {
    pushed(pipeline, cancel, start, None, chunk, locals)
}

/// [`through`], with the boundary a held chunk is being let go from.
///
/// That one does not hold what it lets go, or a merge that still came out sparse would go round
/// for ever.
fn pushed(
    pipeline: &Pipeline<'_>,
    cancel: &Cancel,
    start: usize,
    mut open: Option<usize>,
    chunk: &mut Chunk,
    locals: &mut Locals,
) -> Result<Progress> {
    let streams = pipeline.streams();
    let mut finished = false;
    // Resumes are stacked in increasing stream order. A limit can discard the entire stack
    // when it stops, since all those entries precede it. Later streams may still need several
    // calls to finish the final chunk, or one more call to report a deferred error.
    let mut again: Vec<usize> = Vec::new();
    let mut from = start;
    loop {
        for at in from..=streams.len() {
            if open != Some(at) {
                // Deliver each output of a resuming operator before asking it for the next one.
                if again.is_empty()
                    && (locals.holds_from..locals.holds_to).contains(&at)
                    && Held::wants(chunk)
                {
                    let Some(full) = locals.held[at].take(chunk)? else {
                        return Ok(settled(finished));
                    };
                    let progress = let_go(pipeline, cancel, at, full, locals)?;
                    return Ok(settled(finished || progress == Progress::Done));
                }
                // Anything held here arrived first, so it goes first.
                if !locals.held[at].is_empty() {
                    let before = locals.held[at].out()?;
                    if let_go(pipeline, cancel, at, before, locals)? == Progress::Done {
                        return Ok(Progress::Done);
                    }
                }
            }
            let Some(stream) = streams.get(at) else { break };
            match stream.push_state(chunk, &mut locals.streams[at])? {
                Progress::Blocked(blocked) => return Err(parked(pipeline, blocked)),
                Progress::Done => {
                    finished = true;
                    again.clear();
                    stop_at(locals, at);
                }
                Progress::Again => again.push(at),
                Progress::More => {}
            }
        }

        // With nothing above owed another look at the chunk it is the sink's to keep, and a sink that
        // holds its chunks, like a load's, keeps it rather than copying every column of it.
        if deliver(pipeline.sink(), cancel, chunk, &mut locals.sink, again.is_empty())?
            == Progress::Done
        {
            stop_at(locals, streams.len());
            return Ok(Progress::Done);
        }

        // The last one to ask is the one nearest the sink, and it goes first because the operators
        // above it have already seen what it produced. Going the other way round would hand them a
        // second chunk built from an input they were half way through.
        let Some(at) = again.pop() else { break };
        cancel.check()?;
        // A resume is not a new input chunk. Never hold it or let held rows precede it.
        from = at;
        open = Some(at);
    }
    Ok(settled(finished))
}

/// An ordered producer that owns its input chunks can drive a single sink
/// directly. Each successful push consumes one morsel. Dropping an unfinished
/// delivery discards its local state without combining or finalizing it.
#[derive(Debug)]
pub struct OrderedDelivery<'a> {
    sink: &'a dyn crate::GlobalSinkState,
    cancel: &'a Cancel,
    local: OperatorState,
    next: u64,
}

impl<'a> OrderedDelivery<'a> {
    /// Prepare the global sink and its only worker.
    ///
    /// # Errors
    /// Cancellation or sink initialization failure.
    pub fn prepare(sink: &'a dyn crate::GlobalSinkState, cancel: &'a Cancel) -> Result<Self> {
        cancel.check()?;
        sink.prepare_once(&Lease::alone())?;
        Ok(Self { sink, cancel, local: sink.local_state(), next: 0 })
    }

    /// Deliver one batch and wait through backpressure without replaying the producer.
    ///
    /// # Errors
    /// Cancellation or a failure in the consumer.
    pub fn push(&mut self, mut chunk: Chunk) -> Result<Progress> {
        self.cancel.check()?;
        self.sink.at_state(&Morsel::new(self.next, 0, chunk.len() as u64), &mut self.local)?;
        self.next += 1;
        let progress = deliver(self.sink, self.cancel, &mut chunk, &mut self.local, true)?;
        self.cancel.check()?;
        Ok(progress)
    }

    /// Finish the worker and seal the global result once.
    ///
    /// # Errors
    /// Cancellation, combine or finalization failure.
    pub fn finish(self) -> Result<()> {
        self.cancel.check()?;
        self.sink.combine_state(self.local)?;
        self.cancel.check()?;
        self.sink.finalize_state(&Lease::alone())
    }
}

/// Deliver a batch, retrying only the unaccepted sink call after a wake-up.
/// Set `taking` if upstream no longer needs the contents of this chunk.
///
/// # Errors
/// Propagates sink, wait and cancellation errors without rerunning upstream work.
pub fn deliver(
    sink: &dyn crate::GlobalSinkState,
    cancel: &Cancel,
    chunk: &mut Chunk,
    local: &mut OperatorState,
    taking: bool,
) -> Result<Progress> {
    loop {
        let progress = if taking {
            sink.sink_taking_state(chunk, local)?
        } else {
            sink.sink_state(chunk, local)?
        };
        let Progress::Blocked(blocked) = progress else { return Ok(progress) };
        cancel.check()?;
        sink.wait_ready_state(blocked, local, cancel)?;
        cancel.check()?;
    }
}

/// What a push that may have been told to stop answers.
fn settled(finished: bool) -> Progress {
    if finished { Progress::Done } else { Progress::More }
}

/// Push chunks let go from the boundary `at` on from there, stopping when told to.
///
/// Whoever said stop is at `at` or below it, so the chunks not pushed yet were headed for it.
fn let_go(
    pipeline: &Pipeline<'_>,
    cancel: &Cancel,
    at: usize,
    chunks: Vec<Chunk>,
    locals: &mut Locals,
) -> Result<Progress> {
    for mut chunk in chunks {
        cancel.check()?;
        if pushed(pipeline, cancel, at, Some(at), &mut chunk, locals)? == Progress::Done {
            return Ok(Progress::Done);
        }
    }
    Ok(Progress::More)
}

/// Push on everything held, from the top down.
///
/// Every boundary gets its turn even after somebody says stop, because rows held below the one
/// that said it already went through it and are owed to what is below. The ones above it were
/// dropped when it said so.
fn released(pipeline: &Pipeline<'_>, cancel: &Cancel, locals: &mut Locals) -> Result<Progress> {
    let mut finished = false;
    for at in 0..locals.held.len() {
        if locals.held[at].is_empty() {
            continue;
        }
        let chunks = locals.held[at].out()?;
        finished |= let_go(pipeline, cancel, at, chunks, locals)? == Progress::Done;
    }
    Ok(settled(finished))
}

/// Discard input up to the stopping operator and retain its own drain and all later drains.
fn stop_at(locals: &mut Locals, at: usize) {
    locals.drain_from = at;
    for held in &mut locals.held[..=at] {
        *held = Held::default();
    }
}

/// Take from every operator that owes chunks, once every instance has finished reading.
///
/// One thread, after the last instance and before the sink is finalised. It is a separate pass
/// rather than something the last instance out does, because what an operator owes at the end is
/// usually a fact about every instance put together and no instance knows it is the last.
///
/// The state it fills is a fresh set of locals combined into the sink like any other instance's,
/// which is what makes this additive: the instances that already ran have already handed theirs
/// over, and a sink that can merge two of them can merge three. Nothing is allocated at all on a
/// pipeline where no operator owes anything, which is every pipeline but the ones ending in an
/// outer join that gathered the side it keeps.
///
/// Top down, because an operator's drain goes to whatever is below it and an operator below may
/// owe chunks of its own once it has seen them.
///
/// `alone` is the operators' state from the one instance that ran, when only one did. The drain
/// then carries on with it rather than with fresh state, because an operator that cannot run twice
/// counts across everything it is given. A `LIMIT 2` over a `RIGHT JOIN` is the case: it had
/// already let two pairs through, and with fresh state it let two padded rows through as well.
pub(crate) fn drain(
    pipeline: &Pipeline<'_>,
    cancel: &Cancel,
    from: usize,
    alone: Option<Vec<OperatorState>>,
) -> Result<()> {
    if !pipeline.streams()[from..].iter().any(|stream| stream.drains_once()) {
        return Ok(());
    }
    let mut locals = pipeline.locals();
    if let Some(streams) = alone {
        locals.streams = streams;
    }
    // A drained chunk came from no morsel, and a root putting chunks back into the order the
    // morsels were cut in needs somewhere to put it. After the last of them is where it goes, and
    // that is not a choice: these are the rows an operator could only produce once every morsel
    // had been read. A morsel number no source will ever hand out says so, and a root that is not
    // restoring any order ignores this the way it ignores every other morsel.
    pipeline.sink().at_state(&Morsel::new(u64::MAX, 0, 0), &mut locals.sink)?;
    for at in from..pipeline.streams().len() {
        // An earlier drain can itself satisfy a downstream limit.
        if at < locals.drain_from || !pipeline.streams()[at].drains_once() {
            continue;
        }
        let taking = &mut locals;
        pipeline.streams()[at].drain_once(&mut |chunk| {
            cancel.check()?;
            through(pipeline, cancel, at + 1, chunk, taking)
        })?;
        // Before the next operator drains, since what it drains comes after what this one did.
        released(pipeline, cancel, &mut locals)?;
        // The last delivery can cancel without another callback before combine.
        cancel.check()?;
    }
    pipeline.sink().combine_state(locals.sink)
}

/// The next morsel, or nothing once somebody has said to stop.
fn taken(pipeline: &Pipeline<'_>, stop: &Stop) -> Option<Morsel> {
    if stop.asked() {
        return None;
    }
    pipeline.source().morsel()
}

/// The error a blocked operator gets on the serial driver.
///
/// It names the pipeline and the reason rather than saying that something is unimplemented,
/// because the useful half of the report is which of the four reasons it was.
fn parked(pipeline: &Pipeline<'_>, blocked: Blocked) -> Error {
    Error::not_implemented(format!(
        "{} blocked {} and the driver has nothing else to run, which is the scheduler's job",
        pipeline.id(),
        blocked
    ))
}
