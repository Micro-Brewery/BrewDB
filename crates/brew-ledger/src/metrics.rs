//! Fixed-cardinality observations shared by Ledger implementations.
//! Only completed operations contribute. A dropped waiter does not cancel
//! an already submitted background transaction, so its task records the outcome.
use crate::Decision;
use brew_common::{
    BrewResult,
    metrics::{
        Counter, Gauge, Histogram, MetricDescriptor as Descriptor, MetricKind as Kind,
        MetricUnit as Unit, MetricValue as Value, MetricsRegistry,
    },
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

const LIMIT_US: u64 = 60_000_000;

#[derive(Clone, Copy, Debug)]
pub enum Operation {
    Get,
    Scan,
    Begin,
    Commit,
    Decision,
    Snapshot,
    Revision,
    Rollback,
}
const OPERATIONS: [&str; 8] = [
    "get", "scan", "begin", "commit", "decision", "snapshot", "revision", "rollback",
];
const RESULTS: [&str; 4] = ["committed", "conflict", "replay", "error"];

#[derive(Debug)]
struct Stats {
    operations: [(Counter, Counter, Histogram); OPERATIONS.len()],
    outcomes: [Counter; RESULTS.len()],
    transactions: Gauge,
    snapshots: Gauge,
    fenced: AtomicBool,
    durable: Histogram,
}

/// A disabled handle has no counters, histograms or clock reads.
#[derive(Clone, Default, Debug)]
pub struct LedgerMetrics(Option<Arc<Stats>>);

/// Returns the active handle count on drop, including cancelled transactions.
#[derive(Debug)]
pub struct ActiveView(Option<Gauge>);
impl Drop for ActiveView {
    fn drop(&mut self) {
        if let Some(gauge) = &self.0 {
            gauge.add(-1);
        }
    }
}

impl LedgerMetrics {
    /// Register one backend atomically. The registry retains the last counters
    /// so short-lived ledgers can still be sampled after closing.
    pub fn register_persistent(
        registry: &mut MetricsRegistry,
        backend: &'static str,
    ) -> BrewResult<Self> {
        Self::register(registry, backend, true)
    }

    pub(crate) fn register(
        registry: &mut MetricsRegistry,
        backend: &'static str,
        persistent: bool,
    ) -> BrewResult<Self> {
        let stats = Arc::new(Stats {
            operations: OPERATIONS.map(|_| {
                (
                    Counter::default(),
                    Counter::default(),
                    Histogram::new(LIMIT_US),
                )
            }),
            outcomes: Default::default(),
            transactions: Gauge::default(),
            snapshots: Gauge::default(),
            fenced: AtomicBool::new(false),
            durable: Histogram::new(LIMIT_US),
        });
        let counter = |name, help| {
            Descriptor::new(name, help, Kind::Counter, Unit::Count).with_label("backend", backend)
        };
        let duration = |name, help| {
            Descriptor::new(
                name,
                help,
                Kind::Histogram { limit: LIMIT_US },
                Unit::Microseconds,
            )
            .with_label("backend", backend)
        };
        let mut descriptors = Vec::new();
        for op in OPERATIONS {
            for descriptor in [
                counter("ledger.operations", "Completed Ledger operations"),
                counter("ledger.errors", "Failed Ledger operations"),
                duration("ledger.duration", "Completed operation latency"),
            ] {
                descriptors.push(descriptor.with_label("operation", op));
            }
        }
        for result in RESULTS {
            descriptors.push(
                counter("ledger.transactions", "Completed commit outcomes")
                    .with_label("result", result),
            );
        }
        for (name, help) in [
            ("ledger.active_transactions", "Live transaction handles"),
            ("ledger.active_snapshots", "Live snapshot handles"),
        ] {
            descriptors.push(
                Descriptor::new(name, help, Kind::Gauge, Unit::Count)
                    .with_label("backend", backend),
            );
        }

        if persistent {
            descriptors.extend([
                counter(
                    "ledger.fenced",
                    "Writer handles observed fenced by the storage engine",
                ),
                duration("ledger.durable_wait", "Transaction durability wait"),
            ]);
        }
        let s = stats.clone();
        registry.register_batch(descriptors, move || {
            let mut values = Vec::new();
            for (count, errors, latency) in &s.operations {
                values.extend([
                    Value::Counter(count.get()),
                    Value::Counter(errors.get()),
                    Value::Histogram(latency.snapshot()),
                ]);
            }
            values.extend(s.outcomes.iter().map(|count| Value::Counter(count.get())));
            values.push(Value::Gauge(s.transactions.get().into()));
            values.push(Value::Gauge(s.snapshots.get().into()));
            if persistent {
                values.extend([
                    Value::Counter(u64::from(s.fenced.load(Ordering::Relaxed))),
                    Value::Histogram(s.durable.snapshot()),
                ]);
            }
            Some(values)
        })?;
        Ok(Self(Some(stats)))
    }

    pub fn active(&self, transaction: bool) -> ActiveView {
        ActiveView(self.0.as_ref().map(|s| {
            let gauge = if transaction {
                &s.transactions
            } else {
                &s.snapshots
            };
            gauge.add(1);
            gauge.clone()
        }))
    }

    pub async fn observe<T>(
        &self,
        op: Operation,
        work: impl Future<Output = BrewResult<T>>,
    ) -> BrewResult<T> {
        let Some(s) = &self.0 else { return work.await };
        let start = Instant::now();
        let result = work.await;
        let (count, errors, latency) = &s.operations[op as usize];
        latency.record(start.elapsed().as_micros() as u64);
        count.add(1);
        if result.is_err() {
            errors.add(1);
        }
        result
    }

    /// A replay is a verified prior decision, including a prior conflict.
    pub async fn commit(
        &self,
        work: impl Future<Output = BrewResult<(Decision, bool)>>,
    ) -> BrewResult<Decision> {
        let result = self.observe(Operation::Commit, work).await;
        if let Some(s) = &self.0 {
            let index = match &result {
                Ok((_, true)) => 2,
                Ok((Decision::Committed(_), false)) => 0,
                Ok((Decision::Conflict, false)) => 1,
                Err(_) => 3,
            };
            s.outcomes[index].add(1);
        }
        result.map(|(decision, _)| decision)
    }

    /// A handle can be fenced only once, even if multiple callers observe it.
    pub fn fenced(&self) {
        if let Some(s) = &self.0 {
            s.fenced.store(true, Ordering::Relaxed);
        }
    }
    pub async fn durable<T>(&self, work: impl Future<Output = T>) -> T {
        let Some(s) = &self.0 else { return work.await };
        let start = Instant::now();
        let result = work.await;
        s.durable.record(start.elapsed().as_micros() as u64);
        result
    }
}
