//! Optional key-operation metrics. Composite defaults count the underlying
//! primitives. Durations include errors and exclude abandoned futures.
//! Bytes count successful payloads, independently of HTTP retries.
use brew_common::{
    BrewResult, Counter, Histogram, MetricDescriptor, MetricKind, MetricUnit, MetricValue,
    MetricsRegistry,
};
use std::{io, sync::Arc, time::Instant};

const LIMIT_NS: u64 = 600_000_000_000;

#[derive(Clone, Copy)]
pub(super) enum Op {
    Get,
    RangeRead,
    Head,
    Put,
    Overwrite,
    Cas,
    List,
    Delete,
    Rename,
}

const OPERATIONS: [&str; 9] = [
    "get",
    "range_read",
    "head",
    "put",
    "overwrite",
    "cas",
    "list",
    "delete",
    "rename",
];

#[derive(Debug)]
struct Series {
    operations: Counter,
    errors: Counter,
    duration: Histogram,
}

#[derive(Debug)]
struct Stats {
    series: [Series; OPERATIONS.len()],
    read: Counter,
    written: Counter,
}

#[derive(Default, Clone, Debug)]
pub(super) struct KeyMetrics(Option<Arc<Stats>>);

impl KeyMetrics {
    pub(super) fn register(
        registry: &mut MetricsRegistry,
        backend: &'static str,
        http: Option<Box<dyn Fn() -> u64 + Send + Sync>>,
    ) -> BrewResult<Self> {
        use MetricKind::Counter as Count;
        use MetricUnit::{Bytes, Nanoseconds};
        let metric = |name, help, kind, unit| {
            MetricDescriptor::new(name, help, kind, unit).with_label("backend", backend)
        };
        let mut descriptors = vec![
            metric("filesystem.read_bytes", "Read payload bytes", Count, Bytes),
            metric(
                "filesystem.write_bytes",
                "Published payload bytes",
                Count,
                Bytes,
            ),
        ];
        if http.is_some() {
            descriptors.push(metric(
                "filesystem.http.attempts",
                "HTTP attempts including startup probes and retries",
                Count,
                MetricUnit::Count,
            ));
        }
        for op in OPERATIONS {
            for descriptor in [
                metric(
                    "filesystem.operations",
                    "Completed key operations",
                    Count,
                    MetricUnit::Count,
                ),
                metric(
                    "filesystem.errors",
                    "Failed key operations",
                    Count,
                    MetricUnit::Count,
                ),
                metric(
                    "filesystem.duration",
                    "Key operation latency",
                    MetricKind::Histogram { limit: LIMIT_NS },
                    Nanoseconds,
                ),
            ] {
                descriptors.push(descriptor.with_label("operation", op));
            }
        }
        let stats = Arc::new(Stats {
            series: std::array::from_fn(|_| Series {
                operations: Counter::default(),
                errors: Counter::default(),
                duration: Histogram::new(LIMIT_NS),
            }),
            read: Counter::default(),
            written: Counter::default(),
        });
        let owner = Arc::downgrade(&stats);
        registry.register_batch(descriptors, move || {
            let stats = owner.upgrade()?;
            let mut values = vec![
                MetricValue::Counter(stats.read.get()),
                MetricValue::Counter(stats.written.get()),
            ];
            if let Some(attempts) = &http {
                values.push(MetricValue::Counter(attempts()));
            }
            for s in &stats.series {
                values.extend([
                    MetricValue::Counter(s.operations.get()),
                    MetricValue::Counter(s.errors.get()),
                    MetricValue::Histogram(s.duration.snapshot()),
                ]);
            }
            Some(values)
        })?;
        Ok(Self(Some(stats)))
    }

    pub(super) async fn measure<T>(
        &self,
        op: Op,
        bytes: impl FnOnce(&T) -> usize,
        work: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        let Some(stats) = &self.0 else {
            return work.await;
        };
        let started = Instant::now();
        let result = work.await;
        let series = &stats.series[op as usize];
        series.duration.record(started.elapsed().as_nanos() as u64);
        series.operations.add(1);
        match &result {
            Err(_) => series.errors.add(1),
            Ok(value) => match op {
                Op::Get | Op::RangeRead => stats.read.add(bytes(value) as u64),
                Op::Put | Op::Overwrite | Op::Cas => stats.written.add(bytes(value) as u64),
                _ => {}
            },
        }
        result
    }
}
