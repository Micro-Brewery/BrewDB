//! Shared metrics for the service process.
//!
//! Bind static series at startup. Cloned handles share storage,
//! while every collection produces independent values.
//!
//! ```
//! use brew_common::metrics::{Counter, MetricDescriptor, MetricKind, MetricUnit,
//!                            MetricValue, MetricsRegistry};
//!
//! let mut registry = MetricsRegistry::new();
//! let requests = Counter::default();
//! registry.register_counter(
//!     MetricDescriptor::new("io.requests_total", "Completed requests",
//!         MetricKind::Counter, MetricUnit::Count).with_label("operation", "read"),
//!     &requests,
//! )?;
//! requests.add(3);
//! assert_eq!(registry.collect()?.samples[0].value, MetricValue::Counter(3));
//! # Ok::<(), brew_common::BrewError>(())
//! ```
mod histogram;
pub use histogram::{Histogram, HistogramSnapshot};

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::SystemTime;

use crate::{BrewError, BrewResult};

/// Nondecreasing event or byte count. Clones share the same cell.
#[derive(Debug, Clone, Default)]
pub struct Counter(Arc<AtomicU64>);

impl Counter {
    pub fn add(&self, delta: u64) {
        let _ = self
            .0
            .fetch_update(Relaxed, Relaxed, |n| Some(n.saturating_add(delta)));
    }

    pub fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

/// Signed current value. Arithmetic saturates at the i64 endpoints.
#[derive(Debug, Clone, Default)]
pub struct Gauge(Arc<AtomicI64>);

impl Gauge {
    pub fn set(&self, value: i64) {
        self.0.store(value, Relaxed);
    }

    pub fn add(&self, delta: i64) {
        let _ = self
            .0
            .fetch_update(Relaxed, Relaxed, |n| Some(n.saturating_add(delta)));
    }

    pub fn get(&self) -> i64 {
        self.0.load(Relaxed)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram { limit: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricUnit {
    Count,
    Bytes,
    Microseconds,
    Nanoseconds,
}

/// A series is identified by its dotted name and canonical label pairs.
/// All series with the same name must agree on the rest of the descriptor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricDescriptor {
    pub name: &'static str,
    pub description: &'static str,
    pub kind: MetricKind,
    pub unit: MetricUnit,
    pub labels: Vec<(&'static str, &'static str)>,
}

impl MetricDescriptor {
    pub fn new(
        name: &'static str,
        description: &'static str,
        kind: MetricKind,
        unit: MetricUnit,
    ) -> Self {
        Self {
            name,
            description,
            kind,
            unit,
            labels: Vec::new(),
        }
    }

    pub fn with_label(mut self, key: &'static str, value: &'static str) -> Self {
        self.labels.push((key, value));
        self
    }

    fn validate(&mut self) -> BrewResult<()> {
        fn identifier(s: &str) -> bool {
            s.starts_with(|c: char| c.is_ascii_lowercase())
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        }
        self.labels.sort_unstable();
        if !self.name.contains('.')
            || !self.name.split('.').all(identifier)
            || self.description.trim().is_empty()
            || self.labels.len() > 8
            || self.labels.iter().any(|&(key, value)| {
                !identifier(key)
                    || value.trim().is_empty()
                    || matches!(
                        key,
                        "query_id"
                            | "task_id"
                            | "session_id"
                            | "request_id"
                            | "trace_id"
                            | "pipeline_id"
                            | "operator_id"
                            | "file_id"
                            | "os_tid"
                            | "path"
                            | "sql"
                            | "error_message"
                    )
            })
            || self.labels.windows(2).any(|pair| pair[0].0 == pair[1].0)
        {
            return Err(BrewError::invalid_input(format!(
                "invalid metric descriptor {}",
                self.name
            )));
        }
        Ok(())
    }

    fn check_family(&self, other: &Self) -> BrewResult<()> {
        if self.name == other.name
            && (self.kind != other.kind
                || self.unit != other.unit
                || self.description != other.description
                || self.labels == other.labels
                || !self
                    .labels
                    .iter()
                    .map(|l| l.0)
                    .eq(other.labels.iter().map(|l| l.0)))
        {
            return Err(BrewError::invalid_input(format!(
                "duplicate or incompatible metric {}",
                self.name
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetricValue {
    Counter(u64),
    /// Widening accommodates both signed gauges and unsigned byte ledgers.
    Gauge(i128),
    Histogram(HistogramSnapshot),
}

impl MetricValue {
    fn kind(&self) -> MetricKind {
        match self {
            Self::Counter(_) => MetricKind::Counter,
            Self::Gauge(_) => MetricKind::Gauge,
            Self::Histogram(h) => MetricKind::Histogram { limit: h.limit() },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricSample {
    pub descriptor: MetricDescriptor,
    pub value: MetricValue,
}

/// Detached samples in registration order. Independent sources can change
/// during collection. The timestamp marks the start of the pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricsSnapshot {
    pub sampled_at: SystemTime,
    pub samples: Vec<MetricSample>,
}

struct Batch {
    descriptors: Vec<MetricDescriptor>,
    read: Box<dyn Fn() -> Option<Vec<MetricValue>> + Send + Sync>,
}

/// Service startup builds one registry for the shared Runtime and all attached
/// databases, then shares it for concurrent collection. Registries are ordinary
/// values. Updates need no lookup or registry lock.
#[derive(Default)]
pub struct MetricsRegistry {
    batches: Vec<Batch>,
}

impl fmt::Debug for MetricsRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.descriptors()).finish()
    }
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn descriptors(&self) -> impl Iterator<Item = &MetricDescriptor> {
        self.batches.iter().flat_map(|b| &b.descriptors)
    }

    pub fn register_counter(
        &mut self,
        descriptor: MetricDescriptor,
        counter: &Counter,
    ) -> BrewResult<()> {
        let counter = counter.clone();
        self.register_handle(descriptor, MetricKind::Counter, move || {
            MetricValue::Counter(counter.get())
        })
    }

    pub fn register_gauge(
        &mut self,
        descriptor: MetricDescriptor,
        gauge: &Gauge,
    ) -> BrewResult<()> {
        let gauge = gauge.clone();
        self.register_handle(descriptor, MetricKind::Gauge, move || {
            MetricValue::Gauge(gauge.get().into())
        })
    }

    pub fn register_histogram(
        &mut self,
        descriptor: MetricDescriptor,
        histogram: &Histogram,
    ) -> BrewResult<()> {
        let h = histogram.clone();
        self.register_handle(
            descriptor,
            MetricKind::Histogram { limit: h.limit() },
            move || MetricValue::Histogram(h.snapshot()),
        )
    }

    fn register_handle(
        &mut self,
        descriptor: MetricDescriptor,
        kind: MetricKind,
        read: impl Fn() -> MetricValue + Send + Sync + 'static,
    ) -> BrewResult<()> {
        if descriptor.kind != kind {
            return Err(BrewError::invalid_input(
                "metric handle does not match descriptor",
            ));
        }
        self.register_reader(descriptor, move || Some(read()))
    }

    /// Sample live state on demand. A dropped owner may return None.
    pub fn register_reader(
        &mut self,
        descriptor: MetricDescriptor,
        read: impl Fn() -> Option<MetricValue> + Send + Sync + 'static,
    ) -> BrewResult<()> {
        self.register_batch(vec![descriptor], move || read().map(|v| vec![v]))
    }

    /// Validate the entire group before publishing it. The callback runs
    /// once per collection and returns values in descriptor order. Use a
    /// weak owner and return None to omit an expired component as a unit.
    pub fn register_batch(
        &mut self,
        mut descriptors: Vec<MetricDescriptor>,
        read: impl Fn() -> Option<Vec<MetricValue>> + Send + Sync + 'static,
    ) -> BrewResult<()> {
        if descriptors.is_empty() {
            return Err(BrewError::invalid_input("empty metrics batch"));
        }
        for descriptor in &mut descriptors {
            descriptor.validate()?;
        }
        for (i, descriptor) in descriptors.iter().enumerate() {
            for prior in self.descriptors().chain(&descriptors[..i]) {
                descriptor.check_family(prior)?;
            }
        }
        self.batches.push(Batch {
            descriptors,
            read: Box::new(read),
        });
        Ok(())
    }

    /// Validate a group before starting a fallible component. Call the returned
    /// closure only on success. Errors and cancellation leave this registry
    /// untouched, so a retry can register the same series.
    pub fn prepare_merge(&mut self, group: Self) -> BrewResult<impl FnOnce() + '_> {
        for descriptor in group.descriptors() {
            for existing in self.descriptors() {
                descriptor.check_family(existing)?;
            }
        }
        Ok(move || self.batches.extend(group.batches))
    }

    pub fn collect(&self) -> BrewResult<MetricsSnapshot> {
        let sampled_at = SystemTime::now();
        let mut samples = Vec::new();
        for batch in &self.batches {
            let Some(values) = (batch.read)() else {
                continue;
            };
            if values.len() != batch.descriptors.len() {
                return Err(BrewError::invalid_input(format!(
                    "wrong sample count for {}",
                    batch.descriptors[0].name
                )));
            }
            for (descriptor, value) in batch.descriptors.iter().zip(values) {
                if descriptor.kind != value.kind() {
                    return Err(BrewError::invalid_input(format!(
                        "wrong sample kind for {}",
                        descriptor.name
                    )));
                }
                samples.push(MetricSample {
                    descriptor: descriptor.clone(),
                    value,
                });
            }
        }
        Ok(MetricsSnapshot {
            sampled_at,
            samples,
        })
    }
}
