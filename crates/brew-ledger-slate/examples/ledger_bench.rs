//! Release driver for docs/perf/6-ledger.md. Only use disposable storage.
use brew_common::{
    AttemptId,
    metrics::{MetricValue, MetricsRegistry},
};
use brew_filesystem::{FileId, FileSystem, LocalFileSystem, MemoryFileSystem};
use brew_ledger::{
    Decision, Key, Ledger, LedgerRead, MemoryLedger, Namespace, ScanOptions, WriteOp,
};
use brew_ledger_slate::SlateLedger;
use std::{env, sync::Arc, time::Instant};
use tokio::task::JoinSet;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct Run {
    backend: String,
    workload: String,
    concurrency: usize,
    iterations: usize,
    warmup: usize,
    metrics: String,
}

fn main() -> Result {
    let [backend, workload, c, n, w, metrics]: [String; 6] = env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .expect("backend workload concurrency iterations warmup on|off");
    let run = Run {
        backend,
        workload,
        concurrency: c.parse()?,
        iterations: n.parse()?,
        warmup: w.parse()?,
        metrics,
    };
    assert!(
        run.concurrency > 0 && run.iterations > 0 && matches!(run.metrics.as_str(), "on" | "off")
    );
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(run.execute())
}

fn key(i: usize) -> Key {
    Key {
        namespace: Namespace::System,
        key: i.to_be_bytes().to_vec(),
    }
}
fn id(i: usize) -> AttemptId {
    AttemptId::from_u128(i as u128 + 1)
}

async fn seed(db: &dyn Ledger) -> Result {
    let mut tx = db.begin(id(0)).await?;
    for i in 0..64 {
        tx.apply(
            key(i),
            WriteOp::Put {
                expected: None,
                value: vec![42; 128],
            },
        )?;
    }
    assert!(matches!(tx.commit().await?, Decision::Committed(_)));
    Ok(())
}

async fn operation(db: &dyn Ledger, work: &str, worker: usize, index: usize) -> Result<bool> {
    let point = key(index % 64);
    match work {
        "snapshot" => assert_eq!(
            db.snapshot().await?.get(&point).await?.unwrap().value,
            [42; 128]
        ),
        "scan" => {
            let page = db
                .scan(&ScanOptions {
                    namespace: Namespace::System,
                    prefix: vec![],
                    after: None,
                    limit: 32,
                })
                .await?;
            assert_eq!(page.entries.len(), 32);
            assert_eq!(page.entries[31].0, key(31));
        }
        "get" => assert_eq!(db.get(&point).await?.unwrap().value, [42; 128]),
        "put" | "mixed" | "conflict" | "batch10" | "batch100" | "batch1000" => {
            let mut tx = db.begin(id(index + 1)).await?;
            if let Some(size) = work.strip_prefix("batch") {
                let size = size.parse::<usize>()?;
                for j in 0..size {
                    tx.apply(
                        key(64 + index * size + j),
                        WriteOp::Put {
                            expected: None,
                            value: vec![42; 128],
                        },
                    )?;
                }
            } else {
                let k = key(if work == "conflict" { 64 } else { 64 + worker });
                let expected = tx.get(&k).await?.and_then(|r| r.revision);
                tx.apply(
                    k,
                    WriteOp::Put {
                        expected,
                        value: vec![index as u8; 128],
                    },
                )?;
            }
            if tx.commit().await? == Decision::Conflict {
                assert_eq!(work, "conflict");
                return Ok(true);
            }
        }
        _ => return Err("unknown workload".into()),
    }
    Ok(false)
}

#[derive(Default)]
struct Samples {
    elapsed: u128,
    latency: Vec<u128>,
    conflicts: usize,
    counts: [u64; 6],
}

fn counts(registry: &MetricsRegistry, http: &dyn Fn() -> u64) -> Result<[u64; 6]> {
    let mut values = [http(), 0, 0, 0, 0, 0];
    for sample in registry.collect()?.samples {
        let d = sample.descriptor;
        match (d.name, sample.value) {
            ("filesystem.operations", MetricValue::Counter(n)) => {
                values[1] += n;
                if d.labels.contains(&("operation", "head")) {
                    values[2] += n
                }
            }
            ("filesystem.read_bytes", MetricValue::Counter(n)) => values[3] += n,
            ("filesystem.write_bytes", MetricValue::Counter(n)) => values[4] += n,
            ("ledger.durable_wait", MetricValue::Histogram(h)) => values[5] += h.sum() as u64,
            _ => {}
        }
    }
    Ok(values)
}

impl Samples {
    fn add(&mut self, before: [u64; 6], after: [u64; 6]) {
        for (total, (a, b)) in self.counts.iter_mut().zip(before.into_iter().zip(after)) {
            *total += b - a;
        }
    }
    fn print(mut self, r: &Run) {
        self.latency.sort_unstable();
        let n = self.latency.len();
        let percentile = |q: usize| self.latency[(q * n).div_ceil(1000) - 1];
        println!(
            "{},{},{},{},{},{},{n},{},{:.3},{},{},{},{},{},{},{},{},{},{},{}",
            r.backend,
            r.workload,
            r.concurrency,
            r.iterations,
            r.warmup,
            r.metrics,
            self.elapsed,
            n as f64 * 1e9 / self.elapsed as f64,
            percentile(500),
            percentile(950),
            percentile(990),
            percentile(999),
            self.conflicts,
            self.counts[0],
            self.counts[1],
            self.counts[2],
            self.counts[3],
            self.counts[4],
            self.counts[5],
        );
    }
}

impl Run {
    async fn phase(&self, db: Arc<dyn Ledger>, offset: usize, n: usize) -> Result<Samples> {
        let mut jobs = JoinSet::new();
        let start = Instant::now();
        for worker in 0..self.concurrency {
            let db = db.clone();
            let work = self.workload.clone();
            jobs.spawn(async move {
                let mut times = Vec::with_capacity(n);
                let mut conflicts = 0;
                for j in 0..n {
                    let op = if work == "mixed" && !(j + worker).is_multiple_of(20) {
                        "get"
                    } else {
                        &work
                    };
                    let begin = Instant::now();
                    conflicts +=
                        usize::from(operation(&*db, op, worker, offset + worker * n + j).await?);
                    times.push(begin.elapsed().as_nanos());
                }
                Result::Ok((times, conflicts))
            });
        }
        let mut samples = Samples::default();
        while let Some(job) = jobs.join_next().await {
            let (times, conflicts) = job??;
            samples.latency.extend(times);
            samples.conflicts += conflicts;
        }
        samples.elapsed = start.elapsed().as_nanos();
        Ok(samples)
    }

    async fn execute(&self) -> Result {
        let recovery = matches!(self.workload.as_str(), "recover" | "prepare");
        let lifecycle = matches!(self.workload.as_str(), "reopen" | "takeover" | "recover");
        if lifecycle || recovery {
            assert_eq!(self.concurrency, 1);
            assert_ne!(self.backend, "memory");
        }
        if recovery {
            assert!(matches!(self.backend.as_str(), "local" | "s3"));
            assert_eq!((self.iterations, self.warmup), (1, 0));
        }
        if self.workload == "takeover" {
            assert_eq!(self.backend, "s3");
        }
        let root = if recovery {
            env::var("LEDGER_BENCH_ROOT")?
        } else {
            format!("bench-{}", FileId::new_v7())
        };
        let dir = if recovery {
            std::path::PathBuf::from(&root)
        } else {
            env::temp_dir().join(&root)
        };
        let prefix = if self.backend == "s3" {
            &root
        } else {
            "ledger"
        };
        let mut registry = MetricsRegistry::new();
        let enabled = self.metrics == "on";
        let http: Box<dyn Fn() -> u64>;
        let fs: Arc<dyn FileSystem> = match self.backend.as_str() {
            "memory" | "ram" => {
                let fs = MemoryFileSystem::new().await?;
                // BEGIN METRICS
                let fs = if enabled && self.backend == "ram" {
                    fs.with_metrics(&mut registry)?
                } else {
                    fs
                };
                // END METRICS
                http = Box::new(|| 0);
                Arc::new(fs)
            }
            "local" => {
                let fs = LocalFileSystem::at(&dir).await?;
                // BEGIN METRICS
                let fs = if enabled {
                    fs.with_metrics(&mut registry)?
                } else {
                    fs
                };
                // END METRICS
                http = Box::new(|| 0);
                Arc::new(fs)
            }
            #[cfg(feature = "s3")]
            "s3" => {
                let fs =
                    brew_filesystem::S3FileSystem::from_env(&env::var("BREW_TEST_BUCKET")?).await?;
                // BEGIN METRICS
                let fs = if enabled {
                    fs.with_metrics(&mut registry)?
                } else {
                    fs
                };
                // END METRICS
                let fs = Arc::new(fs);
                let monitor = fs.clone();
                http = Box::new(move || monitor.http_attempts());
                fs
            }
            _ => return Err("unknown backend or missing s3 feature".into()),
        };
        let mut slate = None;
        if self.backend != "memory" && self.workload != "recover" {
            let db =
                // BEGIN METRICS
                if enabled && !lifecycle {
                    SlateLedger::create_with_metrics(fs.clone(), prefix, &mut registry).await?
                } else
                // END METRICS
                { SlateLedger::create(fs.clone(), prefix).await? };
            seed(&db).await?;
            slate = Some(Arc::new(db));
        }
        if self.workload == "prepare" {
            println!("READY");
            std::io::Write::flush(&mut std::io::stdout())?;
            std::future::pending::<()>().await;
        }
        if lifecycle {
            let takeover = self.workload == "takeover" || (recovery && self.backend == "s3");
            let mut samples = Samples::default();
            for i in 0..self.warmup + self.iterations {
                let prev = slate.take();
                if !takeover && let Some(db) = &prev {
                    db.close().await?;
                }
                let before = counts(&registry, &http)?;
                let mut next = MetricsRegistry::new();
                let begin = Instant::now();
                let db =
                    // BEGIN METRICS
                    if enabled && takeover {
                        SlateLedger::takeover_with_metrics(fs.clone(), prefix, &mut next).await?
                    } else if enabled {
                        SlateLedger::open_with_metrics(fs.clone(), prefix, &mut next).await?
                    } else
                    // END METRICS
                    if takeover {
                        SlateLedger::takeover(fs.clone(), prefix).await?
                    } else {
                        SlateLedger::open(fs.clone(), prefix).await?
                    };
                let record = db.get(&key(0)).await?.unwrap();
                let elapsed = begin.elapsed().as_nanos();
                if i >= self.warmup {
                    samples.latency.push(elapsed);
                    samples.elapsed += elapsed;
                    samples.add(before, counts(&registry, &http)?);
                }
                assert_eq!(record.value, [42; 128]);
                assert_eq!(
                    db.decision(id(0)).await?,
                    record.revision.map(Decision::Committed)
                );
                if takeover && let Some(old) = prev {
                    // Detection is asynchronous. Keep it outside takeover latency.
                    tokio::time::timeout(std::time::Duration::from_secs(15), async {
                        while old.get(&key(0)).await.is_ok() {
                            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        }
                    })
                    .await?;
                    let _ = old.close().await;
                }
                slate = Some(Arc::new(db));
            }
            samples.print(self);
        } else {
            let db: Arc<dyn Ledger> = if let Some(db) = &slate {
                db.clone()
            } else {
                let db = MemoryLedger::new();
                // BEGIN METRICS
                let db = if enabled {
                    db.with_metrics(&mut registry)?
                } else {
                    db
                };
                // END METRICS
                seed(&db).await?;
                Arc::new(db)
            };
            self.phase(db.clone(), 0, self.warmup).await?;
            let before = counts(&registry, &http)?;
            let mut samples = self
                .phase(db, self.warmup * self.concurrency, self.iterations)
                .await?;
            samples.add(before, counts(&registry, &http)?);
            samples.print(self);
        }
        if let Some(db) = slate {
            db.close().await?;
        }
        if self.backend == "local" && !recovery {
            std::fs::remove_dir_all(dir)?;
        }
        Ok(())
    }
}
