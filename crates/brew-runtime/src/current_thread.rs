//! Diagnostic identity of the synchronous work executing on this OS thread.
//! Resource ownership and cancellation always follow their explicit tokens.

use std::{cell::Cell, marker::PhantomData, rc::Rc};

use brew_common::QueryId;

/// Task number within one execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskId(pub usize);

/// Zero-based worker number within one pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerId(pub usize);

/// A detached snapshot. Missing fields never inherit an outer scope's values.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ThreadStatus {
    pub query_id: Option<QueryId>,
    pub task_id: Option<TaskId>,
    pub worker_id: Option<WorkerId>,
}

thread_local! {
    static STATUS: Cell<ThreadStatus> = const { Cell::new(ThreadStatus {
        query_id: None, task_id: None, worker_id: None,
    }) };
    #[cfg(test)]
    static READS: Cell<usize> = const { Cell::new(0) };
}

/// Access to the current synchronous execution scope.
#[derive(Debug)]
pub struct CurrentThread;

impl CurrentThread {
    #[inline]
    pub fn status() -> ThreadStatus {
        #[cfg(test)]
        READS.set(READS.get() + 1);
        STATUS.get()
    }

    /// Replace the whole status only for the synchronous call to `run`.
    /// Do not run a nested executor here. A returned future is polled outside
    /// this scope and does not inherit the identity.
    #[inline(always)]
    pub fn scope<R>(next: ThreadStatus, run: impl FnOnce() -> R) -> R {
        struct Restore(ThreadStatus, PhantomData<Rc<()>>);
        impl Drop for Restore {
            #[inline(always)]
            fn drop(&mut self) {
                STATUS.set(self.0);
            }
        }
        let _restore = Restore(STATUS.get(), PhantomData);
        STATUS.set(next);
        run()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::{LogConfig, RuntimeLogger};
    use brew_common::{ConfigOptions, MetricsRegistry, debug, info};
    use std::task::{Context, Poll, Waker};

    #[test]
    fn restores_whole_status_on_return_error_and_unwind() {
        let empty = ThreadStatus::default();
        let a = ThreadStatus {
            query_id: Some(QueryId::new_v7()),
            task_id: Some(TaskId(7)),
            worker_id: Some(WorkerId(1)),
        };
        let b = ThreadStatus {
            query_id: Some(QueryId::new_v7()),
            ..empty
        };
        assert_eq!(CurrentThread::status(), empty);
        let future = CurrentThread::scope(a, || {
            assert_eq!(CurrentThread::scope(b, CurrentThread::status), b);
            assert_eq!(CurrentThread::status(), a);
            let result: Result<(), _> = CurrentThread::scope(b, || Err(CurrentThread::status()));
            assert_eq!(result, Err(b));
            assert_eq!(CurrentThread::status(), a);
            assert!(
                std::panic::catch_unwind(|| CurrentThread::scope(b, || panic!("test"))).is_err()
            );
            assert_eq!(CurrentThread::status(), a);
            assert_eq!(
                std::thread::spawn(CurrentThread::status).join().unwrap(),
                empty
            );
            async { CurrentThread::status() }
        });
        assert_eq!(CurrentThread::status(), empty);
        let mut future = std::pin::pin!(future);
        assert_eq!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(empty)
        );
    }

    #[test]
    fn only_enabled_events_read_once() {
        let mut options = ConfigOptions::new();
        LogConfig::register(&mut options).unwrap();
        options.set("log.filter", "quiet=off").unwrap();
        let logger =
            RuntimeLogger::start(&options, &mut MetricsRegistry::new(), std::io::sink()).unwrap();
        let start = READS.get();
        CurrentThread::scope(ThreadStatus::default(), || {
            // Exercise both initial and cached rejections at each site.
            for _ in 0..2 {
                debug!("disabled");
                info!(target: "quiet::read", "also disabled");
                assert_eq!(READS.get(), start);
            }
            info!("first");
            info!("second");
            assert_eq!(READS.get(), start + 2);
        });
        CurrentThread::scope(ThreadStatus::default(), || {});
        assert_eq!(READS.get(), start + 2);
        logger.shutdown().unwrap();
    }
}
