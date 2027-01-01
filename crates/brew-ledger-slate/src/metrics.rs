//! Project a fixed subset of SlateDB's native observations in a single scrape.
//! Native labels such as worker IDs never enter the service registry.
use brew_common::{
    BrewResult,
    metrics::{MetricDescriptor, MetricKind, MetricUnit, MetricValue, MetricsRegistry},
};
use slatedb::{db_stats as db, wal_buffer_stats as wal};
use slatedb_common::metrics::{DefaultMetricsRecorder, MetricValue as Native};
use std::sync::Arc;

pub(super) fn register(registry: &mut MetricsRegistry) -> BrewResult<Arc<DefaultMetricsRecorder>> {
    use MetricKind::{Counter, Gauge};
    use MetricUnit::{Bytes, Count};
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let mut series = vec![
        MetricDescriptor::new(
            wal::WAL_BUFFER_FLUSHES,
            "WAL buffer flushes",
            Counter,
            Count,
        ),
        MetricDescriptor::new(wal::WAL_FLUSH_BYTES, "WAL bytes flushed", Counter, Bytes),
        MetricDescriptor::new(
            db::IMMUTABLE_MEMTABLE_FLUSHES,
            "Immutable memtable flushes",
            Counter,
            Count,
        ),
        MetricDescriptor::new(
            db::TOTAL_MEM_SIZE_BYTES,
            "SlateDB memory size",
            Gauge,
            Bytes,
        ),
        MetricDescriptor::new(db::L0_SST_COUNT, "Level zero SSTs", Gauge, Count),
        MetricDescriptor::new(db::SST_COUNT, "SSTs", Gauge, Count),
        MetricDescriptor::new(
            "slatedb.compactor.bytes_compacted",
            "Compacted bytes",
            Counter,
            Bytes,
        ),
        MetricDescriptor::new(
            "slatedb.compactor.ssts_written",
            "SSTs written during compaction",
            Counter,
            Count,
        ),
        MetricDescriptor::new("slatedb.gc.count", "GC runs", Counter, Count),
    ];
    for resource in ["manifest", "compactions", "wal", "wal_fence", "compacted"] {
        series.push(
            MetricDescriptor::new(
                "slatedb.gc.deleted_count",
                "Objects deleted by GC",
                Counter,
                Count,
            )
            .with_label("resource", resource),
        );
    }
    for resource in ["manifest", "compactions"] {
        series.push(
            MetricDescriptor::new(
                "slatedb.gc.version_count",
                "Metadata versions observed by GC",
                Gauge,
                Count,
            )
            .with_label("resource", resource),
        );
    }
    for kind in ["data_block", "index", "filter", "stats"] {
        for result in ["hit", "miss"] {
            series.push(
                MetricDescriptor::new(
                    "slatedb.db_cache.access_count",
                    "Cache lookups",
                    Counter,
                    Count,
                )
                .with_label("entry_kind", kind)
                .with_label("result", result),
            );
        }
    }
    let source = recorder.clone();
    registry.register_batch(series.clone(), move || {
        let snapshot = source.snapshot();
        series
            .iter()
            .map(|s| {
                // These two native counters are per worker. Aggregate across
                // the recorder lifetime instead of exporting ephemeral IDs.
                if s.name.starts_with("slatedb.compactor.") {
                    let total =
                        snapshot
                            .by_name(s.name)
                            .iter()
                            .try_fold(0u64, |n, m| match m.value {
                                Native::Counter(v) => Some(n.saturating_add(v)),
                                _ => None,
                            })?;
                    return Some(MetricValue::Counter(total));
                }
                let metric = snapshot.by_name_and_labels(s.name, &s.labels)?;
                match metric.value {
                    Native::Counter(v) => Some(MetricValue::Counter(v)),
                    Native::Gauge(v) => Some(MetricValue::Gauge(v.into())),
                    _ => None,
                }
            })
            .collect()
    })?;
    Ok(recorder)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SlateLedger;
    use brew_filesystem::MemoryFileSystem;

    #[test]
    fn native_metrics_and_failed_open() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let fs = Arc::new(MemoryFileSystem::new().await.unwrap());
            let mut registry = MetricsRegistry::new();
            assert!(
                SlateLedger::open_with_metrics(fs.clone(), "test", &mut registry)
                    .await
                    .is_err()
            );
            assert_eq!(registry.descriptors().count(), 0);
            let db = SlateLedger::create_with_metrics(fs.clone(), "test", &mut registry)
                .await
                .unwrap();
            let snapshot = registry.collect().unwrap();
            assert_eq!(snapshot.samples.len(), registry.descriptors().count());
            assert!(
                snapshot
                    .samples
                    .iter()
                    .any(|s| s.descriptor.name == wal::WAL_FLUSH_BYTES
                        && matches!(s.value,MetricValue::Counter(n) if n > 0))
            );
            assert!(
                SlateLedger::create_with_metrics(fs.clone(), "other", &mut registry)
                    .await
                    .is_err()
            );
            SlateLedger::create(fs, "other")
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
            db.close().await.unwrap();
        });
    }
}
