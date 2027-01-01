use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use brew_common::metrics::{
    Counter, Gauge, Histogram, MetricDescriptor, MetricKind, MetricUnit, MetricValue,
    MetricsRegistry,
};

fn events(name: &'static str) -> MetricDescriptor {
    MetricDescriptor::new(
        name,
        "Completed calls",
        MetricKind::Counter,
        MetricUnit::Count,
    )
}

#[test]
fn registered_handles_share_storage_and_snapshots_detach() {
    let mut registry = MetricsRegistry::new();
    let counter = Counter::default();
    let gauge = Gauge::default();
    let histogram = Histogram::new(100);
    registry
        .register_counter(events("test.calls"), &counter)
        .unwrap();
    registry
        .register_gauge(
            MetricDescriptor::new(
                "test.delta",
                "Current delta",
                MetricKind::Gauge,
                MetricUnit::Bytes,
            ),
            &gauge,
        )
        .unwrap();
    registry
        .register_histogram(
            MetricDescriptor::new(
                "test.time",
                "Elapsed time",
                MetricKind::Histogram { limit: 100 },
                MetricUnit::Microseconds,
            ),
            &histogram,
        )
        .unwrap();
    let before = registry.collect().unwrap();
    gauge.set(-1);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let c = counter.clone();
            let g = gauge.clone();
            let h = histogram.clone();
            scope.spawn(move || {
                for _ in 0..10000 {
                    c.add(1);
                    g.add(2);
                    g.add(-1);
                    h.record(101);
                }
            });
        }
        for _ in 0..2 {
            scope.spawn(|| {
                for _ in 0..50 {
                    let samples = registry.collect().unwrap().samples;
                    assert_eq!(samples.len(), 3);
                    assert!(matches!(samples[0].value, MetricValue::Counter(n) if n<=80_000));
                }
            });
        }
    });
    assert_eq!(before.samples[0].value, MetricValue::Counter(0));
    let after = registry.collect().unwrap();
    assert!(
        after
            .sampled_at
            .duration_since(std::time::UNIX_EPOCH)
            .is_ok()
    );
    assert_eq!(after.samples[0].value, MetricValue::Counter(80000));
    assert_eq!(after.samples[1].value, MetricValue::Gauge(79999));
    assert_eq!(
        after.samples[2].value,
        MetricValue::Histogram(histogram.snapshot())
    );
    assert_eq!(histogram.snapshot().clamped(), 80000);
    counter.add(u64::MAX);
    assert_eq!(counter.get(), u64::MAX);
    gauge.set(i64::MIN);
    gauge.add(-1);
    assert_eq!(gauge.get(), i64::MIN);
    gauge.set(i64::MAX);
    gauge.add(1);
    assert_eq!(gauge.get(), i64::MAX);
}

#[test]
fn registration_checks_series_and_rolls_back_the_entire_group() {
    let mut registry = MetricsRegistry::new();
    let c = Counter::default();
    for name in [
        "", "single", "missing.", ".missing", "a..b", "a.1b", "a.x-y", "a.B", "a.组",
    ] {
        assert!(registry.register_counter(events(name), &c).is_err());
    }
    for label in ["query_id", "task_id", "path", "session_id", "bad.key", ""] {
        assert!(
            registry
                .register_counter(events("test.calls").with_label(label, "v"), &c)
                .is_err()
        );
    }
    let d = events("test.calls")
        .with_label("stage", "read")
        .with_label("class", "fast");
    assert!(
        registry
            .register_counter(d.clone().with_label("stage", "read"), &c)
            .is_err()
    );
    assert!(
        registry
            .register_gauge(d.clone(), &Gauge::default())
            .is_err()
    );
    assert!(
        registry
            .register_histogram(
                MetricDescriptor::new(
                    "test.time",
                    "Time",
                    MetricKind::Histogram { limit: 12 },
                    MetricUnit::Microseconds
                ),
                &Histogram::new(13)
            )
            .is_err()
    );
    assert!(registry.register_batch(vec![], || None).is_err());
    assert!(
        registry
            .register_batch(vec![d.clone(), d.clone()], || None)
            .is_err()
    );
    assert_eq!(registry.descriptors().count(), 0);
    registry.register_counter(d.clone(), &c).unwrap();
    let reversed = events("test.calls")
        .with_label("class", "fast")
        .with_label("stage", "read");
    assert!(
        registry
            .register_batch(vec![events("other.counter"), reversed], || None)
            .is_err()
    );
    let other = events("test.calls")
        .with_label("stage", "write")
        .with_label("class", "fast");
    for bad in [
        MetricDescriptor {
            kind: MetricKind::Gauge,
            ..other.clone()
        },
        MetricDescriptor {
            unit: MetricUnit::Bytes,
            ..other.clone()
        },
        MetricDescriptor {
            description: "Other",
            ..other.clone()
        },
        events("test.calls").with_label("unknown", "v"),
    ] {
        assert!(registry.register_reader(bad, || None).is_err());
    }
    assert_eq!(registry.descriptors().count(), 1);
    assert_eq!(registry.descriptors().next().unwrap().labels[0].0, "class");
    registry
        .register_counter(other, &Counter::default())
        .unwrap();
    assert_eq!(registry.collect().unwrap().samples.len(), 2);
}

#[test]
fn one_read_per_group_and_no_partial_output_on_callback_errors() {
    let mut registry = MetricsRegistry::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let reader = Arc::downgrade(&calls);
    registry
        .register_batch(vec![events("test.one"), events("test.two")], move || {
            let i = reader.upgrade()?.fetch_add(1, Relaxed) as u64;
            Some(vec![MetricValue::Counter(i), MetricValue::Counter(i)])
        })
        .unwrap();
    assert_eq!(registry.descriptors().count(), 2);
    assert_eq!(calls.load(Relaxed), 0);
    for i in 0..4 {
        let snapshot = registry.collect().unwrap();
        assert_eq!(snapshot.samples.len(), 2);
        assert!(
            snapshot
                .samples
                .iter()
                .all(|s| s.value == MetricValue::Counter(i))
        );
    }
    assert_eq!(calls.load(Relaxed), 4);
    drop(calls);
    assert!(registry.collect().unwrap().samples.is_empty());
    for values in [
        vec![],
        vec![MetricValue::Gauge(0)],
        vec![MetricValue::Counter(1); 2],
    ] {
        let mut r = MetricsRegistry::new();
        r.register_counter(events("test.valid"), &Counter::default())
            .unwrap();
        r.register_batch(vec![events("test.invalid")], move || Some(values.clone()))
            .unwrap();
        assert!(r.collect().is_err());
    }
}

#[test]
fn prepared_group_is_atomic_and_can_be_abandoned() {
    let mut registry = MetricsRegistry::new();
    registry
        .register_counter(events("test.existing"), &Counter::default())
        .unwrap();
    let group = || {
        let mut group = MetricsRegistry::new();
        group
            .register_counter(events("test.new"), &Counter::default())
            .unwrap();
        group
    };
    let mut conflict = group();
    conflict
        .register_counter(events("test.existing"), &Counter::default())
        .unwrap();
    assert!(registry.prepare_merge(conflict).is_err());
    drop(registry.prepare_merge(group()).unwrap());
    assert_eq!(registry.descriptors().count(), 1);
    registry.prepare_merge(group()).unwrap()();
    assert_eq!(registry.collect().unwrap().samples.len(), 2);
}
