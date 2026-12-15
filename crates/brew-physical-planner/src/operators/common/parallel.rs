//! Lease-scoped work shared by sort, join and aggregate finalization.
use brew_common::{Error, Result, Spent, stage};
use brew_pipeline::Lease;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

/// Runs `count` pieces of work across the lease's threads and hands back what they made, in order.
///
/// The pieces are taken off one counter rather than dealt out in advance, because they are not the
/// same size and a thread that draws a cheap one should pick up the next piece instead of finishing
/// early. The calling thread takes a share too.
///
/// `what` only ever reaches an error message, and reads as "nothing the operator name 3".
///
/// # Errors
///
/// Whatever `run` reported for the first piece that failed, in piece order rather than in the order
/// the threads finished, so that the same input reports the same error.
pub(crate) fn in_parallel<T: Send>(
    threads: &Lease<'_>,
    count: usize,
    degree: usize,
    what: &str,
    run: impl Fn(usize) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let workers = degree.min(count).min(threads.degree()).max(1);
    if workers <= 1 {
        let mut out = Vec::with_capacity(count);
        for at in 0..count {
            out.push(run(at)?);
        }
        return Ok(out);
    }
    // Coarsen large task counts into at most `4 * workers` contiguous chunks so 40 cores do not
    // contend on thousands of per-item Mutexes and `fetch_add(1)` cache-line bounces.
    let chunks = count.min(workers.saturating_mul(4));
    let step = count.div_ceil(chunks);
    let chunks = count.div_ceil(step);
    let next = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<Result<Vec<T>>>>> = (0..chunks).map(|_| Mutex::new(None)).collect();
    let step_fn = || {
        loop {
            let chunk = next.fetch_add(1, Ordering::Relaxed);
            if chunk >= chunks {
                return;
            }
            let start = chunk * step;
            let end = (start + step).min(count);
            let mut local = Vec::with_capacity(end - start);
            let mut err = None;
            for at in start..end {
                match run(at) {
                    Ok(v) => local.push(v),
                    Err(e) => {
                        err = Some(e);
                        break;
                    }
                }
            }
            let done = match err {
                Some(e) => Err(e),
                None => Ok(local),
            };
            if let Ok(mut slot) = slots[chunk].lock() {
                *slot = Some(done);
            }
        }
    };
    together(threads, workers, &step_fn)?;
    let mut out = Vec::with_capacity(count);
    for (chunk, slot) in slots.iter().enumerate() {
        let part = slot
            .lock()
            .map_err(poisoned)?
            .take()
            .unwrap_or_else(|| Err(Error::internal(format!("nothing {what} {chunk}"))))?;
        out.extend(part);
    }
    Ok(out)
}

/// Runs `0..count` across `threads` without allocating per-item `Mutex` result slots.
pub(crate) fn in_parallel_void(
    threads: &Lease<'_>,
    count: usize,
    degree: usize,
    run: impl Fn(usize) -> Result<()> + Sync,
) -> Result<()> {
    if count == 0 {
        return Ok(());
    }
    let workers = degree.min(count).min(threads.degree()).max(1);
    if workers <= 1 {
        for at in 0..count {
            run(at)?;
        }
        return Ok(());
    }
    let chunks = count.min(workers.saturating_mul(4));
    let step = count.div_ceil(chunks);
    let chunks = count.div_ceil(step);
    let next = AtomicUsize::new(0);
    let failure: Mutex<Option<Error>> = Mutex::new(None);
    let step_fn = || {
        loop {
            let chunk = next.fetch_add(1, Ordering::Relaxed);
            if chunk >= chunks {
                return;
            }
            let start = chunk * step;
            let end = (start + step).min(count);
            for at in start..end {
                if let Err(err) = run(at) {
                    if let Ok(mut held) = failure.lock()
                        && held.is_none()
                    {
                        *held = Some(err);
                    }
                    return;
                }
            }
        }
    };
    together(threads, workers, &step_fn)?;
    if let Some(err) = failure.into_inner().map_err(poisoned)? {
        return Err(err);
    }
    Ok(())
}

/// Run `work` on the lease's threads and on this one, and collect what the borrowed ones measured.
///
/// Every finishing path an aggregate has looks the same from far enough away. There is a counter, a
/// slot per partition, and a function that takes whichever partition is next until there are none
/// left, so the only thing that differs between them is that function. What they also share is the
/// two things that are easy to get wrong: a borrowed thread's stage clock has to come back as a
/// difference rather than as a whole reading, because a pool worker carries what the queries before
/// this one spent, and a thread that panicked has to fail the query rather than leave a partition
/// looking like it was never reached.
///
/// What a caller gives up by using the lease is a finish wider than the lease. A pipeline's lease
/// is sized by the morsels its source has, so a scan of one morsel leases one thread and finishes
/// its aggregate on one thread even when the machine has thirty two and the aggregate has a hundred
/// thousand groups. That is the right answer for a session that asked for one thread and a
/// pessimistic one for a small table with a large group by, and the fix when it matters is for the
/// lease to be sized by the whole pipeline rather than by its source. On ClickBench it does not
/// come up, because a Cask scan of a hundred thousand rows already has five morsels.
///
/// # Errors
///
/// When a borrowed thread panicked, which is a bug in this engine rather than anything a query can
/// ask for.
pub(crate) fn together(threads: &Lease<'_>, degree: usize, work: &(dyn Fn() + Sync)) -> Result<()> {
    let theirs = Mutex::new(Spent::none());
    let task = || {
        let before = stage::here();
        work();
        let mine = stage::here().since(before);
        if let Ok(mut held) = theirs.lock() {
            held.add(mine);
        }
    };
    // The thread that asked takes partitions too rather than waiting on the ones it woke, for the
    // reason the parallel driver gives for doing the same. Its own reading needs no difference and
    // no adding, because it is already the clock the instrumentation shim reads.
    let (_, panicked) = threads.scatter_at_most(degree, &task, work);
    stage::gained(theirs.into_inner().map_err(poisoned)?);
    if panicked {
        return Err(Error::internal("a thread finishing an operator panicked"));
    }
    Ok(())
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a parallel task lock was poisoned")
}
