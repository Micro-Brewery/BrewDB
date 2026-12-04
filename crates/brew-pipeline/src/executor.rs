//! Executes an already ordered pipeline dependency graph on the existing worker leases.

use crate::{Pipeline, run_parallel};
use brew_common::{Cancel, Error, Result};
use brew_execution::{Lease, Pool};
use brew_metrics::Driver;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// One query execution's pipelines and driver measurements.
///
/// The builder supplies dependency order. This executor preserves the existing serial order
/// between pipelines and borrows workers only for the pipeline currently being driven.
#[derive(Debug)]
pub struct Executor<'a> {
    pipelines: Vec<Pipeline<'a>>,
    drivers: Vec<Arc<Driver>>,
    worker_cpu_ns: AtomicU64,
    widest: AtomicUsize,
}

impl<'a> Executor<'a> {
    /// Accept pipelines in dependency order, each with its driver counters.
    ///
    /// # Errors
    /// If a dependency does not precede its consumer or a driver counter is missing.
    pub fn new(pipelines: Vec<Pipeline<'a>>, drivers: Vec<Arc<Driver>>) -> Result<Self> {
        if pipelines.len() != drivers.len() {
            return Err(Error::internal("each pipeline needs one driver counter"));
        }

        for (at, pipeline) in pipelines.iter().enumerate() {
            for waited in pipeline.depends_on() {
                let before = pipelines[..at].iter().any(|earlier| earlier.id() == *waited);
                if !before {
                    return Err(Error::internal(format!(
                        "{} waits for {waited}, which the builder did not put before it",
                        pipeline.id()
                    )));
                }
            }
        }
        Ok(Self {
            pipelines,
            drivers,
            worker_cpu_ns: AtomicU64::new(0),
            widest: AtomicUsize::new(0),
        })
    }

    /// Number of pipelines in this execution.
    #[must_use]
    pub fn pipelines(&self) -> usize {
        self.pipelines.len()
    }

    /// Run using the worker budget currently available to this query.
    ///
    /// # Errors
    /// The first pipeline error or cancellation; successors are not started after a failure.
    pub fn run(&self, cancel: &Cancel, pool: &Pool) -> Result<()> {
        self.drive(cancel, pool, true)
    }

    /// Run loading work using the existing non-yielding worker lease policy.
    ///
    /// # Errors
    /// As for [`Self::run`].
    pub fn run_loading(&self, cancel: &Cancel, pool: &Pool) -> Result<()> {
        self.drive(cancel, pool, false)
    }

    fn drive(&self, cancel: &Cancel, pool: &Pool, yielding: bool) -> Result<()> {
        for (pipeline, driver) in self.pipelines.iter().zip(&self.drivers) {
            // Both numbers out of one call, because asking is what makes the source read its
            // statistics and cut its morsels. See [`Pipeline::widths`]. The ceiling and not the
            // setting, so a scan on a busy machine does not plan for threads it will not get. See
            // [`Pool::ceiling`].
            let ceiling = if yielding { pool.ceiling() } else { pool.threads() };
            let (wanted, width) = pipeline.widths(ceiling);
            let lease = if yielding { pool.lease(width) } else { pool.lease_all(width) };
            let degree = wanted.min(lease.degree());
            let spread = {
                let _running = driver.running();
                run_parallel(pipeline, cancel, &lease, degree)?
            };
            driver.ran(degree, spread.worker_cpu_ns);
            driver.waited(
                spread.slowest_ns,
                spread.slowest_cpu_ns,
                spread.finalize_ns,
                spread.stagger_ns,
            );
            self.worker_cpu_ns.fetch_add(spread.worker_cpu_ns, Ordering::Relaxed);
            self.widest.fetch_max(degree, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Run nested work on an existing lease without borrowing the same workers again.
    ///
    /// # Errors
    /// As for [`Self::run`].
    pub fn run_on(&self, cancel: &Cancel, lease: &Lease<'_>) -> Result<()> {
        for pipeline in &self.pipelines {
            let (wanted, _) = pipeline.widths(lease.degree());
            let degree = wanted.min(lease.degree());
            let spread = run_parallel(pipeline, cancel, lease, degree)?;
            self.worker_cpu_ns.fetch_add(spread.worker_cpu_ns, Ordering::Relaxed);
            self.widest.fetch_max(degree, Ordering::Relaxed);
        }
        Ok(())
    }

    /// CPU nanoseconds accumulated on other worker threads.
    #[must_use]
    pub fn worker_cpu_ns(&self) -> u64 {
        self.worker_cpu_ns.load(Ordering::Relaxed)
    }

    /// Largest number of instances used by a completed pipeline.
    #[must_use]
    pub fn widest(&self) -> usize {
        self.widest.load(Ordering::Relaxed)
    }

    /// Add CPU time from an outer execution thread, such as the thread of a streamed query.
    pub fn account_worker_cpu(&self, nanoseconds: u64) {
        self.worker_cpu_ns.fetch_add(nanoseconds, Ordering::Relaxed);
    }
}
