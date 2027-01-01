//! Ledger contract checks through the production filesystem and SlateDB adapter.
use brew_common::{AttemptId, DatabaseId, ErrorKind};
use brew_filesystem::{LocalFileSystem, MemoryFileSystem};
use brew_ledger::{
    Decision, Key, Ledger, LedgerRead, LedgerTransaction, MemoryLedger, Namespace, Record,
    Revision, ScanOptions, WriteOp,
};
use brew_ledger_slate::SlateLedger;
use std::{
    env, fs,
    process::{self, Command},
    sync::Arc,
    time::Duration,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn run(task: impl Future<Output = Result>) -> Result {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), task).await? })
}

async fn memory() -> Result<SlateLedger> {
    Ok(SlateLedger::create(Arc::new(MemoryFileSystem::new().await?), "ledger").await?)
}

fn key(bytes: &[u8]) -> Key {
    Key {
        namespace: Namespace::System,
        key: bytes.to_vec(),
    }
}

fn managed() -> Key {
    Key {
        namespace: Namespace::Database(DatabaseId::from_u128(1)),
        ..key(b"table")
    }
}

fn put(expected: Option<Revision>, value: u8) -> WriteOp {
    WriteOp::Put {
        expected,
        value: vec![value],
    }
}

fn committed(decision: Decision) -> Revision {
    let Decision::Committed(rev) = decision else {
        panic!("unexpected conflict")
    };
    rev
}

async fn stage(
    db: &dyn Ledger,
    id: u128,
    ops: impl IntoIterator<Item = (Key, WriteOp)>,
) -> Result<Box<dyn LedgerTransaction>> {
    let mut tx = db.begin(AttemptId::from_u128(id)).await?;
    for (key, op) in ops {
        tx.apply(key, op)?;
    }
    Ok(tx)
}

#[test]
fn restart_resolves_lost_replies_without_republishing() -> Result {
    const CHILD: &str = "BREW_SLATE_LEDGER_WRITER";

    let table = key(b"table");
    let seed = [(table.clone(), put(None, 1)), (managed(), put(None, 2))];
    let conflict = [
        (table.clone(), WriteOp::Check(None)),
        (key(b"partial"), put(None, 3)),
    ];
    if env::var_os(CHILD).is_some() {
        return run(async {
            let local = Arc::new(LocalFileSystem::at(env::current_dir()?).await?);
            let db = SlateLedger::create(local, "ledger").await?;
            committed(stage(&db, 1, seed).await?.commit().await?);
            assert_eq!(
                stage(&db, 2, conflict).await?.commit().await?,
                Decision::Conflict
            );
            // Signal readiness without returning either decision. Hold the lock
            // until killed, or stop if the parent disappears.
            fs::write("ready", [])?;
            std::io::Read::read_exact(&mut std::io::stdin(), &mut [0])?;
            Err("unexpected release".into())
        });
    }

    let dir = env::temp_dir().join(format!("brew-ledger-restart-{}", process::id()));
    fs::create_dir(&dir)?;
    let mut child = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "restart_resolves_lost_replies_without_republishing",
            "--nocapture",
        ])
        .current_dir(&dir)
        .env(CHILD, "1")
        .stdin(process::Stdio::piped())
        .spawn()?;
    let exclusive = run(async {
        while !dir.join("ready").try_exists()? {
            if let Some(status) = child.try_wait()? {
                return Err(format!("writer terminated before acquiring lock: {status}").into());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let contender = Arc::new(LocalFileSystem::at(&dir).await?);
        assert!(
            SlateLedger::open(contender.clone(), "ledger")
                .await
                .is_err()
        );
        assert!(SlateLedger::takeover(contender, "ledger").await.is_err());
        Ok(())
    });
    child.kill()?;
    let status = child.wait()?;
    exclusive?;
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9)
    );
    #[cfg(not(unix))]
    assert!(!status.success());
    let result = run(async {
        let local = Arc::new(LocalFileSystem::at(&dir).await?);
        let db = SlateLedger::open(local.clone(), "ledger").await?;
        let first = db.decision(AttemptId::from_u128(1)).await?.unwrap();
        let rev = committed(first);
        assert_eq!(db.revision().await?, Some(rev));
        assert_eq!(
            db.get(&table).await?,
            Some(Record {
                revision: Some(rev),
                value: vec![1]
            })
        );
        assert_eq!(
            db.get(&managed()).await?,
            Some(Record {
                revision: Some(rev),
                value: vec![2]
            })
        );
        assert_eq!(
            db.decision(AttemptId::from_u128(2)).await?,
            Some(Decision::Conflict)
        );
        assert!(db.get(&key(b"partial")).await?.is_none());

        let deleted = committed(
            stage(&db, 3, [(table.clone(), WriteOp::Delete(rev))])
                .await?
                .commit()
                .await?,
        );
        assert!(deleted > rev);
        // The failed absence check now passes. Its original decision must still win.
        assert_eq!(
            stage(&db, 2, conflict).await?.commit().await?,
            Decision::Conflict
        );
        assert_eq!(
            stage(&db, 1, seed.into_iter().rev())
                .await?
                .commit()
                .await?,
            first
        );
        assert!(
            stage(
                &db,
                1,
                [(managed(), put(None, 9)), (table.clone(), put(None, 1))]
            )
            .await?
            .commit()
            .await
            .is_err()
        );
        assert_eq!(db.revision().await?, Some(deleted));
        db.close().await?;
        drop(db);
        let db = SlateLedger::open(local, "ledger").await?;
        assert_eq!(db.revision().await?, Some(deleted));
        assert!(db.get(&table).await?.is_none());
        assert!(db.get(&key(b"partial")).await?.is_none());
        assert_eq!(db.decision(AttemptId::from_u128(1)).await?, Some(first));
        db.close().await?;
        Ok(())
    });
    fs::remove_dir_all(dir)?;
    result
}

#[test]
fn concurrent_independent_commits_and_same_revision_race() -> Result {
    run(async {
        let db = memory().await?;
        let a = stage(&db, 1, [(key(b"a"), put(None, 1))]).await?;
        let b = stage(&db, 2, [(key(b"b"), put(None, 2))]).await?;
        let empty = db.snapshot().await?;
        assert_eq!(a.revision(), None);
        assert_eq!(b.revision(), None);
        let left = tokio::spawn(a.commit());
        let right = tokio::spawn(b.commit());
        let (ra, rb) = (committed(left.await??), committed(right.await??));
        assert_ne!(ra, rb);
        assert_eq!(db.revision().await?, Some(ra.max(rb)));
        assert_eq!(db.get(&key(b"a")).await?.unwrap().revision, Some(ra));
        assert_eq!(db.get(&key(b"b")).await?.unwrap().revision, Some(rb));
        assert!(empty.get(&key(b"a")).await?.is_none());
        drop(empty);

        let c = stage(&db, 3, [(key(b"a"), put(Some(ra), 3))]).await?;
        let d = stage(&db, 4, [(key(b"a"), put(Some(ra), 4))]).await?;
        let left = tokio::spawn(c.commit());
        let right = tokio::spawn(d.commit());
        let (x, y) = (left.await??, right.await??);
        assert_eq!(db.decision(AttemptId::from_u128(3)).await?, Some(x));
        assert_eq!(db.decision(AttemptId::from_u128(4)).await?, Some(y));
        let (rev, value) = match (x, y) {
            (Decision::Committed(r), Decision::Conflict) => (r, 3),
            (Decision::Conflict, Decision::Committed(r)) => (r, 4),
            _ => panic!("expected a single winner, got {x:?}, {y:?}"),
        };
        assert!(rev > ra.max(rb));
        assert_eq!(
            db.get(&key(b"a")).await?,
            Some(Record {
                revision: Some(rev),
                value: vec![value]
            })
        );
        assert_eq!(db.revision().await?, Some(rev));
        db.close().await?;
        Ok(())
    })
}

#[test]
fn prefix_pages_pin_the_view_and_protect_unread_keys() -> Result {
    run(async {
        let db = memory().await?;
        let a = key(b"\xff\0");
        let b = key(b"\xff\x01");
        let c = key(b"\xff\xff");
        let rev = committed(
            stage(
                &db,
                1,
                [
                    (a.clone(), put(None, 1)),
                    (b.clone(), put(None, 2)),
                    (managed(), put(None, 3)),
                ],
            )
            .await?
            .commit()
            .await?,
        );
        let opts = ScanOptions {
            namespace: Namespace::System,
            prefix: vec![0xff],
            after: None,
            limit: 1,
        };
        let snapshot = db.snapshot().await?;
        let first = snapshot.scan(&opts).await?;
        assert_eq!(first.entries[0].0, a);
        assert_eq!(first.next_after, Some(a.key.clone()));
        let tx = stage(&db, 2, [(managed(), put(Some(rev), 4))]).await?;
        assert_eq!(tx.scan(&opts).await?, first);
        let after = ScanOptions {
            after: first.next_after,
            ..opts.clone()
        };
        assert!(db.scan(&after).await.is_err());
        // The inserted key comes after the lookahead row on page one.
        let next = committed(
            stage(&db, 3, [(c.clone(), put(None, 5))])
                .await?
                .commit()
                .await?,
        );
        assert_eq!(tx.commit().await?, Decision::Conflict);
        assert_eq!(db.get(&managed()).await?.unwrap().revision, Some(rev));
        let retry = stage(&db, 2, [(managed(), put(Some(rev), 4))]).await?;
        retry.scan(&opts).await?;
        assert_eq!(retry.commit().await?, Decision::Conflict);
        let changed = stage(&db, 2, [(managed(), put(Some(rev), 4))]).await?;
        changed.get(&a).await?;
        assert!(changed.commit().await.is_err());

        let page = snapshot.scan(&after).await?;
        assert_eq!(page.revision, Some(rev));
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].0, b);
        assert_eq!(page.next_after, None);
        assert!(snapshot.get(&c).await?.is_none());
        drop(snapshot);

        let draft = key(b"\xff\x02");
        let overlay = stage(
            &db,
            4,
            [
                (a.clone(), WriteOp::Delete(rev)),
                (draft.clone(), put(None, 6)),
            ],
        )
        .await?;
        assert!(overlay.get(&a).await?.is_none());
        let page = overlay.scan(&ScanOptions { limit: 4, ..opts }).await?;
        assert_eq!(page.revision, Some(next));
        assert_eq!(
            page.entries.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            [&b, &draft, &c]
        );
        assert_eq!(
            page.entries[1].1,
            Record {
                revision: None,
                value: vec![6]
            }
        );
        overlay.rollback().await?;
        assert_eq!(db.decision(AttemptId::from_u128(4)).await?, None);
        assert!(db.get(&draft).await?.is_none());
        assert!(db.get(&a).await?.is_some());
        db.close().await?;
        Ok(())
    })
}

#[test]
fn transient_insert_conflicts_with_missing_point_and_empty_prefix() -> Result {
    run(async {
        let db = memory().await?;
        let phantom = key(b"cat/1");
        let point = stage(&db, 1, [(key(b"a"), put(None, 1))]).await?;
        let range = stage(&db, 2, [(key(b"b"), put(None, 2))]).await?;
        let independent = stage(&db, 3, [(key(b"c"), put(None, 3))]).await?;
        assert!(point.get(&phantom).await?.is_none());
        let opts = ScanOptions {
            namespace: Namespace::System,
            prefix: b"cat/".to_vec(),
            after: None,
            limit: 1,
        };
        assert!(range.scan(&opts).await?.entries.is_empty());
        independent
            .scan(&ScanOptions {
                prefix: b"catalog/".to_vec(),
                ..opts
            })
            .await?;
        let rev = committed(
            stage(&db, 4, [(phantom.clone(), put(None, 4))])
                .await?
                .commit()
                .await?,
        );
        committed(
            stage(&db, 5, [(phantom.clone(), WriteOp::Delete(rev))])
                .await?
                .commit()
                .await?,
        );
        assert!(db.get(&phantom).await?.is_none());
        assert_eq!(point.commit().await?, Decision::Conflict);
        assert_eq!(range.commit().await?, Decision::Conflict);
        committed(independent.commit().await?);
        db.close().await?;
        Ok(())
    })
}

#[test]
fn concurrent_retries_share_the_same_durable_decision() -> Result {
    run(async {
        let db = memory().await?;
        for (id, expected) in [(1, true), (2, false)] {
            let ops = [(managed(), put(None, 1))];
            let a = stage(&db, id, ops.clone()).await?;
            let b = stage(&db, id, ops).await?;
            let left = tokio::spawn(a.commit());
            let right = tokio::spawn(b.commit());
            let decision = left.await??;
            assert_eq!(decision, right.await??);
            assert_eq!(matches!(decision, Decision::Committed(_)), expected);
            assert_eq!(db.decision(AttemptId::from_u128(id)).await?, Some(decision));
        }
        assert_eq!(
            db.revision().await?,
            db.get(&managed()).await?.unwrap().revision
        );
        db.close().await?;
        Ok(())
    })
}

// Run the very same operations against both backends. Revisions may have gaps.
async fn mixed_attempts(db: &dyn Ledger) -> Result {
    let guard = key(b"guard");
    let source = key(b"source");
    let seed = [
        (guard.clone(), put(None, 1)),
        (source.clone(), put(None, 2)),
    ];
    let a = stage(db, 1, seed.clone()).await?;
    let b = stage(db, 1, seed.into_iter().rev()).await?;
    let left = tokio::spawn(a.commit());
    let right = tokio::spawn(b.commit());
    let first = committed(left.await??);
    assert_eq!(right.await??, Decision::Committed(first));

    let transfer = |byte| {
        [
            (guard.clone(), WriteOp::Check(None)),
            (source.clone(), WriteOp::Delete(first)),
            (managed(), put(None, byte)),
        ]
    };
    let dependency = key(b"missing");
    let opts = ScanOptions {
        namespace: Namespace::System,
        prefix: b"absent/".to_vec(),
        after: None,
        limit: 1,
    };
    let tx = stage(db, 2, transfer(3)).await?;
    assert!(tx.get(&dependency).await?.is_none());
    assert!(tx.scan(&opts).await?.entries.is_empty());
    let rejected = tx.commit().await?;
    assert_eq!(rejected, Decision::Conflict);
    assert_eq!(db.get(&source).await?.unwrap().revision, Some(first));
    assert_eq!(db.get(&managed()).await?, None);
    assert_eq!(db.revision().await?, Some(first));

    // Make every condition true. Only a fresh attempt may now publish.
    let removed = committed(
        stage(db, 3, [(guard.clone(), WriteOp::Delete(first))])
            .await?
            .commit()
            .await?,
    );
    // Point and prefix dependencies are sets, including negative reads.
    for (point, range) in [(true, false), (false, true), (true, true)] {
        let retry = stage(db, 2, transfer(3)).await?;
        if range {
            retry.scan(&opts).await?;
        }
        if point {
            retry.get(&dependency).await?;
            retry.get(&dependency).await?;
        }
        let result = retry.commit().await;
        if point && range {
            assert_eq!(result?, rejected);
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
        }
    }
    assert_eq!(db.decision(AttemptId::from_u128(2)).await?, Some(rejected));
    assert_eq!(db.revision().await?, Some(removed));

    // Same attempt ID and overlapping views, different payloads. A competing
    // caller must not receive the winning decision for the wrong operation.
    let a = stage(db, 4, transfer(3)).await?;
    let b = stage(db, 4, transfer(4)).await?;
    let left = tokio::spawn(a.commit());
    let right = tokio::spawn(b.commit());
    let (decision, byte, error) = match (left.await?, right.await?) {
        (Ok(d), Err(e)) => (d, 3, e),
        (Err(e), Ok(d)) => (d, 4, e),
        pair => panic!("expected one decision and one intent mismatch: {pair:?}"),
    };
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    let last = committed(decision);
    assert!(last > removed);
    assert_eq!(db.decision(AttemptId::from_u128(4)).await?, Some(decision));
    assert_eq!(db.get(&source).await?, None);
    assert_eq!(
        db.get(&managed()).await?,
        Some(Record {
            revision: Some(last),
            value: vec![byte]
        })
    );
    assert_eq!(db.revision().await?, Some(last));
    Ok(())
}

#[test]
fn mixed_attempts_match_memory_and_local_slate() -> Result {
    let dir = env::temp_dir().join(AttemptId::new_v7().to_string());
    fs::create_dir(&dir)?;
    let result = run(async {
        mixed_attempts(&MemoryLedger::new()).await?;
        let local = Arc::new(LocalFileSystem::at(&dir).await?);
        let db = SlateLedger::create(local, "ledger").await?;
        mixed_attempts(&db).await?;
        db.close().await?;
        Ok(())
    });
    fs::remove_dir_all(dir)?;
    result
}

#[test]
fn invalid_and_unpolled_writes_leave_no_decision() -> Result {
    run(async {
        let fs = Arc::new(MemoryFileSystem::new().await?);
        assert!(SlateLedger::open(fs.clone(), "missing").await.is_err());
        let db = SlateLedger::create(fs.clone(), "ledger").await?;
        assert!(SlateLedger::create(fs, "ledger").await.is_err());
        assert!(db.begin(AttemptId::from_u128(0)).await.is_err());
        let mut tx = stage(&db, 1, [(managed(), put(None, 1))]).await?;
        assert!(tx.apply(managed(), put(None, 2)).is_err());
        assert!(tx.commit().await.is_err());
        let only_check = stage(&db, 2, [(managed(), WriteOp::Check(None))]).await?;
        assert!(only_check.commit().await.is_err());
        drop(stage(&db, 3, [(managed(), put(None, 3))]).await?.commit());
        for id in 1..=3 {
            assert_eq!(db.decision(AttemptId::from_u128(id)).await?, None);
        }
        assert_eq!(db.revision().await?, None);
        assert!(db.get(&managed()).await?.is_none());
        db.close().await?;
        assert!(db.revision().await.is_err());
        Ok(())
    })
}

#[test]
fn invalid_identity_or_missing_manifest_cannot_reinitialize_a_ledger() -> Result {
    use brew_filesystem::FileSystem;
    run(async {
        let fs = Arc::new(MemoryFileSystem::new().await?);
        SlateLedger::create(fs.clone(), "a").await?.close().await?;
        let identity = fs.get("a/IDENTITY").await?.bytes;
        fs.overwrite("a/IDENTITY", b"bad format").await?;
        assert!(SlateLedger::open(fs.clone(), "a").await.is_err());
        fs.overwrite("a/IDENTITY", &identity).await?;
        fs.put_immutable("b/IDENTITY", &identity).await?;
        assert!(SlateLedger::open(fs.clone(), "b").await.is_err());
        assert_eq!(fs.list("b").await?, ["b/IDENTITY"]);
        let mut mismatched = identity;
        *mismatched.last_mut().unwrap() ^= 1;
        fs.overwrite("a/IDENTITY", &mismatched).await?;
        assert!(SlateLedger::open(fs, "a").await.is_err());
        Ok(())
    })
}

#[test]
fn object_writer_requires_explicit_takeover_and_fences_stale_views() -> Result {
    run(async {
        let fs = Arc::new(MemoryFileSystem::new().await?);
        let mut registry = brew_common::metrics::MetricsRegistry::new();
        let first = SlateLedger::create_with_metrics(fs.clone(), "ledger", &mut registry).await?;
        assert!(SlateLedger::open(fs.clone(), "ledger").await.is_err());
        // A failed ordinary open must leave the current writer operational.
        let rev = committed(
            stage(&first, 1, [(managed(), put(None, 1))])
                .await?
                .commit()
                .await?,
        );
        let stale = stage(&first, 2, [(managed(), put(Some(rev), 2))]).await?;
        let snapshot = first.snapshot().await?;
        let second = SlateLedger::takeover(fs.clone(), "ledger").await?;
        assert_eq!(second.revision().await?, Some(rev));
        // Ownership changes at takeover. Previously pinned handles can serve
        // stale reads until native epoch refresh closes the original writer.
        while let Ok(value) = stale.get(&managed()).await {
            assert_eq!(value.unwrap().value, [2]);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(first.get(&managed()).await.is_err());
        assert!(first.revision().await.is_err());
        assert!(first.decision(AttemptId::from_u128(1)).await.is_err());
        assert!(first.begin(AttemptId::from_u128(3)).await.is_err());
        assert!(first.snapshot().await.is_err());
        let empty = ScanOptions {
            namespace: Namespace::System,
            prefix: b"missing".to_vec(),
            after: None,
            limit: 1,
        };
        assert!(snapshot.scan(&empty).await.is_err());
        assert!(stale.scan(&empty).await.is_err());
        assert!(snapshot.get(&managed()).await.is_err());
        assert!(stale.get(&managed()).await.is_err());
        assert!(stale.commit().await.is_err());
        assert_eq!(
            registry
                .collect()?
                .samples
                .into_iter()
                .find(|s| s.descriptor.name == "ledger.fenced")
                .unwrap()
                .value,
            brew_common::metrics::MetricValue::Counter(1)
        );
        let _ = first.close().await;
        assert!(SlateLedger::open(fs.clone(), "ledger").await.is_err());
        let next = committed(
            stage(&second, 4, [(managed(), put(Some(rev), 4))])
                .await?
                .commit()
                .await?,
        );
        assert!(next > rev);
        second.close().await?;
        let third = SlateLedger::open(fs, "ledger").await?;
        assert_eq!(third.decision(AttemptId::from_u128(2)).await?, None);
        assert_eq!(
            third.get(&managed()).await?,
            Some(Record {
                revision: Some(next),
                value: vec![4]
            })
        );
        third.close().await?;
        Ok(())
    })
}

#[test]
fn competing_opens_have_one_winner_and_abandonment_requires_takeover() -> Result {
    run(async {
        let fs = Arc::new(MemoryFileSystem::new().await?);
        SlateLedger::create(fs.clone(), "ledger")
            .await?
            .close()
            .await?;
        let (a, b) = futures_util::future::join(
            SlateLedger::open(fs.clone(), "ledger"),
            SlateLedger::open(fs.clone(), "ledger"),
        )
        .await;
        let winner = match (a, b) {
            (Ok(db), Err(_)) | (Err(_), Ok(db)) => db,
            results => panic!("expected one successful open: {results:?}"),
        };
        let rev = committed(
            stage(&winner, 1, [(managed(), put(None, 1))])
                .await?
                .commit()
                .await?,
        );
        drop(winner);
        assert!(SlateLedger::open(fs.clone(), "ledger").await.is_err());
        let recovered = SlateLedger::takeover(fs, "ledger").await?;
        assert_eq!(recovered.revision().await?, Some(rev));
        recovered.close().await?;
        Ok(())
    })
}

#[test]
fn legacy_prefix_needs_explicit_takeover_and_corruption_fails_closed() -> Result {
    use brew_filesystem::FileSystem;
    run(async {
        let fs = Arc::new(MemoryFileSystem::new().await?);
        let db = SlateLedger::create(fs.clone(), "ledger").await?;
        let revision = committed(
            stage(&db, 1, [(managed(), put(None, 1))])
                .await?
                .commit()
                .await?,
        );
        db.close().await?;
        // A pre-fencing Ledger has IDENTITY and db/ but no OWNER.
        let owner = "ledger/OWNER";
        fs.delete(owner).await?;
        assert!(SlateLedger::open(fs.clone(), "ledger").await.is_err());
        assert_eq!(
            fs.get(owner).await.unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        let migrated = SlateLedger::takeover(fs.clone(), "ledger").await?;
        assert_eq!(migrated.revision().await?, Some(revision));
        assert_eq!(migrated.get(&managed()).await?.unwrap().value, [1]);
        migrated.close().await?;
        SlateLedger::open(fs.clone(), "ledger")
            .await?
            .close()
            .await?;

        let damaged = b"truncated";
        let version = fs.overwrite(owner, damaged).await?;
        assert!(SlateLedger::open(fs.clone(), "ledger").await.is_err());
        assert!(SlateLedger::takeover(fs.clone(), "ledger").await.is_err());
        let unchanged = fs.get(owner).await?;
        assert_eq!(unchanged.bytes, damaged);
        assert_eq!(unchanged.meta.version, version);
        Ok(())
    })
}

#[test]
fn ledger_metrics_cover_each_completed_operation_once() -> Result {
    use brew_common::metrics::{MetricValue, MetricsRegistry};
    use brew_ledger::MemoryLedger;
    run(async {
        let mut registry = MetricsRegistry::new();
        let memory = MemoryLedger::new().with_metrics(&mut registry)?;
        assert!(MemoryLedger::new().with_metrics(&mut registry).is_err());
        let fs = Arc::new(MemoryFileSystem::new().await?);
        let slate = SlateLedger::create_with_metrics(fs.clone(), "metrics", &mut registry).await?;
        assert!(
            SlateLedger::create_with_metrics(fs.clone(), "unused", &mut registry)
                .await
                .is_err()
        );
        SlateLedger::create(fs, "unused").await?.close().await?;
        for (backend, db) in [
            ("memory", &memory as &dyn Ledger),
            ("slate", &slate as &dyn Ledger),
        ] {
            let count = |name: &str, label: &str| {
                let sample = registry
                    .collect()
                    .unwrap()
                    .samples
                    .into_iter()
                    .find(|s| {
                        let labels = &s.descriptor.labels;
                        s.descriptor.name == name
                            && labels.contains(&("backend", backend))
                            && (label.is_empty() || labels.iter().any(|(_, v)| *v == label))
                    })
                    .unwrap();
                match sample.value {
                    MetricValue::Counter(n) => n,
                    MetricValue::Gauge(n) => n.try_into().unwrap(),
                    MetricValue::Histogram(h) => h.count(),
                }
            };
            drop(db.get(&managed()));
            let view = db.snapshot().await?;
            let pending = db.begin(AttemptId::from_u128(5)).await?.commit();
            assert_eq!(count("ledger.active_transactions", ""), 1);
            assert_eq!(count("ledger.active_snapshots", ""), 1);
            drop(pending);
            assert_eq!(count("ledger.active_transactions", ""), 0);
            assert_eq!(count("ledger.operations", "commit"), 0);
            assert!(view.get(&managed()).await?.is_none());
            drop(view);
            assert_eq!(count("ledger.active_snapshots", ""), 0);
            assert!(db.get(&key(b"")).await.is_err());
            db.scan(&ScanOptions {
                namespace: Namespace::System,
                prefix: vec![],
                after: None,
                limit: 1,
            })
            .await?;
            for (id, value) in [(1, 1), (1, 1), (2, 2), (2, 2), (1, 3)] {
                let result = stage(db, id, [(managed(), put(None, value))])
                    .await?
                    .commit()
                    .await;
                assert_eq!(result.is_err(), value == 3);
            }
            for (operation, n) in [("get", 2), ("scan", 1), ("begin", 6), ("commit", 5)] {
                assert_eq!(count("ledger.operations", operation), n);
                assert_eq!(count("ledger.duration", operation), n);
            }
            assert_eq!(count("ledger.errors", "get"), 1);
            assert_eq!(count("ledger.errors", "commit"), 1);
            for (result, n) in [
                ("committed", 1),
                ("conflict", 1),
                ("replay", 2),
                ("error", 1),
            ] {
                assert_eq!(count("ledger.transactions", result), n);
            }
            if backend == "slate" {
                assert_eq!(count("ledger.durable_wait", ""), 2);
            }
        }
        slate.close().await?;
        Ok(())
    })
}
