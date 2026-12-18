use std::sync::mpsc::{self, Receiver};

use brew_common::metrics::Counters;
use brew_common::{LogicalType, Value};
use brew_vector::Vector;

use super::*;
use crate::{
    GlobalSinkState, GlobalSourceState, Pipeline, PipelineId, Pool, deliver, run_parallel,
    run_serial, watch_sink,
};

// The signal is sent under the queue lock immediately before Condvar::wait.
// The timeout only bounds a broken test. No transition depends on thread timing.
const TIMEOUT: Duration = Duration::from_secs(5);

fn waiting(reader: &RootReader) -> Receiver<()> {
    let (send, receive) = mpsc::channel();
    *reader.shared.waiting.lock().unwrap() = Some(send);
    receive
}

fn background<T: Send + 'static>(run: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
    let (send, receive) = mpsc::channel();
    std::thread::spawn(move || send.send(run()).unwrap());
    receive
}

fn batch(i: i64) -> Chunk {
    Chunk::new(vec![Vector::constant(LogicalType::BigInt, Value::BigInt(i), 1)]).unwrap()
}

#[derive(Debug, Default)]
struct Source {
    taken: AtomicBool,
    reads: AtomicUsize,
}

impl GlobalSourceState for Source {
    fn morsel(&self) -> Option<Morsel> {
        (!self.taken.swap(true, Ordering::Relaxed)).then(|| Morsel::new(0, 0, 3))
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        *out = batch(morsel.cursor() as i64);
        morsel.advance(1);
        Ok(if morsel.is_drained() { Progress::Done } else { Progress::More })
    }
}

#[test]
fn a_blocked_producer_stops_without_reading_again() {
    enum Stop {
        Done,
        Cancel,
        Drop,
        Failure,
    }
    for action in [Stop::Done, Stop::Cancel, Stop::Drop, Stop::Failure] {
        let (sink, reader) = root(BufferId(4), Some(1));
        let memory = Memory::unlimited();
        let _other = memory.reserve(17).unwrap();
        reader.set_memory(&memory);
        reader.streaming(100);
        let blocked = waiting(&reader);
        let source = Arc::new(Source::default());
        let sink = watch_sink(Arc::new(sink), Arc::new(Counters::new(0, 0, "Root")));
        let pipeline = Pipeline::new(PipelineId(0), source.clone(), sink);
        let cancel = Cancel::new();
        let worker = cancel.clone();
        let result = background(move || run_serial(&pipeline, &worker));
        blocked.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(memory.used(), 17 + batch(0).footprint() as u64);
        assert_eq!(source.reads.load(Ordering::Relaxed), 2);
        let expected = match action {
            Stop::Done => {
                reader.close();
                reader.close();
                assert!(reader.next_chunk().unwrap().is_none());
                Ok(())
            }
            Stop::Cancel => {
                cancel.cancel();
                cancel.check()
            }
            Stop::Drop => {
                drop(reader);
                Ok(())
            }
            Stop::Failure => {
                let error = Error::internal("reader failed");
                reader.abort(&error);
                Err(error)
            }
        };
        assert_eq!(result.recv_timeout(TIMEOUT).unwrap(), expected);
        assert_eq!(source.reads.load(Ordering::Relaxed), 2);
        assert_eq!(memory.used(), 17);
    }
}

#[test]
fn an_empty_reader_observes_every_terminal_transition() {
    for action in ["finish", "close", "cancel", "failure"] {
        let (sink, reader) = root_in_order(BufferId(2), Some(1));
        reader.streaming(1);
        let blocked = waiting(&reader);
        let cancel = Cancel::new();
        let worker = cancel.clone();
        let handle = reader.clone();
        let result = background(move || handle.consume(&worker, &mut |_| panic!("empty")));
        blocked.recv_timeout(TIMEOUT).unwrap();
        let expected = match action {
            "finish" => sink.finalize(&Lease::alone()),
            "close" => {
                reader.close();
                Ok(())
            }
            "cancel" => {
                cancel.cancel();
                cancel.check()
            }
            _ => {
                let first = Error::internal("producer failed");
                sink.abort(&first);
                sink.abort(&Error::internal("later error"));
                reader.end();
                Err(first)
            }
        };
        assert_eq!(result.recv_timeout(TIMEOUT).unwrap(), expected);
    }
}

#[test]
fn a_slow_or_empty_first_morsel_releases_the_next_worker_in_order() {
    for empty in [false, true] {
        let (sink, reader) = root_in_order(BufferId(9), Some(1));
        let memory = Memory::unlimited();
        reader.set_memory(&memory);
        reader.streaming(1);
        let mut late = sink.local_state();
        sink.at_state(&Morsel::new(1, 0, 2), &mut late).unwrap();
        sink.sink_state(&batch(2), &mut late).unwrap();
        let blocked = waiting(&reader);
        let producer = sink.clone();
        let result = background(move || {
            let mut next = batch(3);
            assert_eq!(
                deliver(&producer, &Cancel::new(), &mut next, &mut late, true)?,
                Progress::More
            );
            producer.combine_state(late)?;
            producer.finalize(&Lease::alone())
        });
        blocked.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(reader.queued().unwrap(), 0);
        let mut first = sink.local();
        sink.at(&Morsel::new(0, 0, 1), &mut first).unwrap();
        if !empty {
            assert_eq!(sink.sink(&batch(1), &mut first).unwrap(), Progress::More);
            assert_eq!(reader.next_chunk().unwrap().unwrap(), batch(1));
        }
        sink.combine(first).unwrap();
        assert_eq!(reader.drain().unwrap(), [batch(2)]);
        result.recv_timeout(TIMEOUT).unwrap().unwrap();
        assert_eq!(memory.used(), batch(3).footprint() as u64);
        reader
            .consume(&Cancel::new(), &mut |chunk| {
                assert_eq!(chunk, batch(3));
                assert_eq!(memory.used(), chunk.footprint() as u64);
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn ready_before_wait_and_a_tail_after_all_morsels_do_not_lose_a_wakeup() {
    let (sink, reader) = root_in_order(BufferId(0), Some(1));
    reader.streaming(1);
    let mut place = sink.local();
    sink.at(&Morsel::new(u64::MAX, 0, 0), &mut place).unwrap();
    assert_eq!(sink.sink(&batch(1), &mut place).unwrap(), Progress::More);
    let Progress::Blocked(reason) = sink.sink(&batch(2), &mut place).unwrap() else {
        panic!("full")
    };
    assert_eq!(reader.next_chunk().unwrap().unwrap(), batch(1));
    let result = background(move || {
        sink.wait_ready(reason, &place, &Cancel::new())?;
        sink.sink(&batch(2), &mut place)
    });
    assert_eq!(result.recv_timeout(TIMEOUT).unwrap().unwrap(), Progress::More);
    reader.end();
    reader.end();
    let mut chunks = VecDeque::new();
    assert!(reader.wait_chunks(&mut chunks).unwrap());
    assert_eq!(chunks.pop_front().unwrap(), batch(2));
    assert!(!reader.wait_chunks(&mut chunks).unwrap());
}

#[test]
fn a_rejected_reservation_does_not_publish_the_batch_or_lose_the_prefix() {
    let (sink, reader) = root(BufferId(0), None);
    let memory = Memory::with_limit(batch(0).footprint() as u64);
    reader.streaming(10);
    reader.set_memory(&memory);
    let pipeline = Pipeline::new(PipelineId(1), Arc::new(Source::default()), Arc::new(sink));
    let error = run_serial(&pipeline, &Cancel::new()).unwrap_err();
    assert_eq!(error.code(), ErrorCode::OutOfMemory);
    let mut seen = Vec::new();
    assert_eq!(
        reader.consume(&Cancel::new(), &mut |chunk| {
            seen.push(chunk);
            Ok(())
        }),
        Err(error)
    );
    assert_eq!(seen, [batch(0)]);
    assert_eq!(memory.used(), 0);
}

#[derive(Debug)]
struct FailingSource {
    panic: bool,
    next: AtomicU64,
    waiting: Mutex<Receiver<()>>,
}

impl GlobalSourceState for FailingSource {
    fn morsel(&self) -> Option<Morsel> {
        let i = self.next.fetch_add(1, Ordering::Relaxed);
        (i < 2).then(|| Morsel::new(i, 0, 2))
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        if morsel.index() == 0 {
            self.waiting.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
            assert!(!self.panic, "first morsel panicked");
            return Err(Error::internal("first morsel failed"));
        }
        *out = batch(9);
        morsel.advance(1);
        Ok(if morsel.is_drained() { Progress::Done } else { Progress::More })
    }
}

#[test]
fn a_failed_worker_wakes_the_peer_waiting_for_its_morsel_before_join() {
    let (sink, reader) = root_in_order(BufferId(1), Some(1));
    reader.streaming(1);
    let memory = Memory::unlimited();
    reader.set_memory(&memory);
    let source = FailingSource {
        panic: false,
        next: AtomicU64::new(0),
        waiting: Mutex::new(waiting(&reader)),
    };
    let pipeline = Pipeline::new(PipelineId(0), Arc::new(source), Arc::new(sink));
    let result =
        background(move || run_parallel(&pipeline, &Cancel::new(), &Pool::new(2).lease_all(2), 2));
    let error = result.recv_timeout(TIMEOUT).unwrap().unwrap_err();
    assert_eq!(error.message(), "first morsel failed");
    assert_eq!(reader.queued().unwrap(), 0);
    assert_eq!(memory.used(), 0);
}

#[test]
fn ordered_failure_waits_for_the_prefix_and_discards_later_output() {
    for earlier_error in [false, true] {
        let (sink, reader) = root_in_order(BufferId(0), Some(2));
        let memory = Memory::unlimited();
        reader.set_memory(&memory);
        reader.streaming(2);
        let start = |index| {
            let mut place = sink.local();
            sink.at(&Morsel::new(index, 0, 2), &mut place).unwrap();
            place
        };
        let mut first = start(0);
        let mut second = start(1);
        let mut third = start(2);
        let bytes = batch(0).footprint() as u64;
        sink.sink(&batch(3), &mut third).unwrap();
        sink.sink(&batch(2), &mut second).unwrap();
        assert_eq!(memory.used(), 2 * bytes);
        let blocked = waiting(&reader);
        let worker = sink.clone();
        let late = Error::invalid_input("second morsel");
        let failure = late.clone();
        let result = background(move || worker.fail_at(1, failure, &Cancel::new()));
        blocked.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(memory.used(), bytes);
        assert!(sink.past_failure(2));
        assert_eq!(sink.sink(&batch(4), &mut third).unwrap(), Progress::More);
        assert_eq!(memory.used(), bytes);
        assert_eq!(sink.sink(&batch(0), &mut first).unwrap(), Progress::More);
        assert_eq!(reader.next_chunk().unwrap().unwrap(), batch(0));
        assert_eq!(sink.sink(&batch(1), &mut first).unwrap(), Progress::More);
        let expected = if earlier_error {
            let error = Error::invalid_input("first morsel");
            assert_eq!(sink.fail_at(0, error.clone(), &Cancel::new()), Err(error.clone()));
            error
        } else {
            sink.combine(first).unwrap();
            late
        };
        assert_eq!(result.recv_timeout(TIMEOUT).unwrap(), Err(expected.clone()));
        let mut seen = Vec::new();
        assert_eq!(
            reader.consume(&Cancel::new(), &mut |chunk| {
                seen.push(chunk);
                Ok(())
            }),
            Err(expected)
        );
        assert_eq!(seen, if earlier_error { vec![batch(1)] } else { vec![batch(1), batch(2)] });
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn ordered_failure_stops_waiting_on_cancel_or_close() {
    for close in [false, true] {
        let (sink, reader) = root_in_order(BufferId(0), None);
        assert!(Sink::ordered_root(&sink).is_none());
        reader.streaming(1);
        assert!(Sink::ordered_root(&sink).is_some());
        let cancel = Cancel::new();
        let worker = cancel.clone();
        let blocked = waiting(&reader);
        let result = background(move || sink.fail_at(1, Error::invalid_input("late"), &worker));
        blocked.recv_timeout(TIMEOUT).unwrap();
        if close {
            reader.close();
        } else {
            cancel.cancel();
        }
        assert_eq!(result.recv_timeout(TIMEOUT).unwrap(), cancel.check());
    }
}

#[test]
fn callback_failure_releases_every_detached_and_queued_batch() {
    let (sink, reader) = root(BufferId(0), None);
    let memory = Memory::unlimited();
    reader.streaming(4);
    reader.set_memory(&memory);
    let mut place = sink.local();
    for i in 0..2 {
        sink.sink(&batch(i), &mut place).unwrap();
    }
    let error = Error::internal("disconnected");
    let result = reader.consume(&Cancel::new(), &mut |chunk| {
        assert_eq!(chunk, batch(0));
        sink.sink(&batch(2), &mut place)?;
        assert_eq!(memory.used(), 3 * batch(0).footprint() as u64);
        Err(error.clone())
    });
    assert_eq!(result, Err(error.clone()));
    assert_eq!(memory.used(), 0);
    assert_eq!(sink.sink(&batch(3), &mut place), Err(error));
}

#[test]
fn closing_in_a_callback_stops_the_detached_batch_and_releases_its_charge() {
    let (sink, reader) = root(BufferId(0), None);
    let memory = Memory::unlimited();
    reader.streaming(4);
    reader.set_memory(&memory);
    let pipeline = Pipeline::new(PipelineId(0), Arc::new(Source::default()), Arc::new(sink));
    run_serial(&pipeline, &Cancel::new()).unwrap();
    let mut seen = Vec::new();
    reader
        .consume(&Cancel::new(), &mut |chunk| {
            seen.push(chunk);
            reader.close();
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, [batch(0)]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn draining_a_one_chunk_stream_delivers_every_batch_once() {
    for ordered in [true, false] {
        let (sink, reader) =
            if ordered { root_in_order(BufferId(1), Some(1)) } else { root(BufferId(1), Some(1)) };
        let memory = Memory::unlimited();
        reader.streaming(128);
        reader.set_memory(&memory);
        let source = Arc::new(Source::default());
        let pipeline = Pipeline::new(PipelineId(0), source.clone(), Arc::new(sink));
        let result = background(move || run_serial(&pipeline, &Cancel::new()));
        let handle = reader.clone();
        let consumer = background(move || {
            let mut seen = Vec::new();
            handle
                .consume(&Cancel::new(), &mut |chunk| {
                    seen.push(chunk);
                    Ok(())
                })
                .unwrap();
            seen
        });
        let seen = consumer.recv_timeout(TIMEOUT).unwrap();
        result.recv_timeout(TIMEOUT).unwrap().unwrap();
        assert_eq!(seen, [batch(0), batch(1), batch(2)]);
        assert_eq!(source.reads.load(Ordering::Relaxed), 3);
        assert!(reader.is_finished());
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn an_unwinding_callback_wakes_the_next_blocked_delivery() {
    let (sink, reader) = root(BufferId(0), Some(1));
    let memory = Memory::unlimited();
    reader.set_memory(&memory);
    reader.streaming(1);
    let mut place = sink.local();
    sink.sink(&batch(0), &mut place).unwrap();
    let producer = sink.clone();
    let mut result = None;
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut producer = Some(producer);
        reader.consume(&Cancel::new(), &mut |_| {
            let blocked = waiting(&reader);
            let sink = producer.take().unwrap();
            result = Some(background(move || {
                let mut worker = sink.local_state();
                deliver(&sink, &Cancel::new(), &mut batch(1), &mut worker, true)?;
                deliver(&sink, &Cancel::new(), &mut batch(2), &mut worker, true)
            }));
            blocked.recv_timeout(TIMEOUT).unwrap();
            panic!("callback unwound")
        })
    }));
    assert!(panicked.is_err());
    assert_eq!(result.unwrap().recv_timeout(TIMEOUT).unwrap().unwrap(), Progress::Done);
    assert_eq!(memory.used(), 0);
}

#[test]
fn unwinding_before_combine_also_releases_an_ordered_peer() {
    let (sink, reader) = root_in_order(BufferId(1), Some(1));
    reader.streaming(1);
    let source = FailingSource {
        panic: true,
        next: AtomicU64::new(0),
        waiting: Mutex::new(waiting(&reader)),
    };
    let pipeline = Pipeline::new(PipelineId(0), Arc::new(source), Arc::new(sink));
    let result = background(move || {
        // A panic on the caller unwinds. A borrowed worker reports it through the pool.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_parallel(&pipeline, &Cancel::new(), &Pool::new(2).lease_all(2), 2)
        }))
    });
    if let Ok(outcome) = result.recv_timeout(TIMEOUT).unwrap() {
        assert_eq!(outcome.unwrap_err().message(), "a thread running part of this query panicked");
    }
    let error = reader.wait_chunks(&mut VecDeque::new()).unwrap_err();
    assert_eq!(error.message(), "a thread running part of this query panicked");
}
