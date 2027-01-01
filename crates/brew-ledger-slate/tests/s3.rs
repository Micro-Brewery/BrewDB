//! End-to-end adapter check. Use a disposable BREW_TEST_BUCKET.
#![cfg(feature = "s3")]

use brew_common::{AttemptId, BrewResult, DatabaseId, ErrorKind};
use brew_filesystem::{FileId, FileSystem, S3FileSystem};
use brew_ledger::{Decision, Key, Ledger, LedgerRead, Namespace, WriteOp};
use brew_ledger_slate::SlateLedger;
use std::{sync::Arc, time::Duration};

fn run(task: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(90), task)
                .await
                .unwrap();
        });
}

#[test]
fn reopen_through_brew_filesystem() {
    run(round_trip());
}

async fn round_trip() {
    let bucket =
        std::env::var("BREW_TEST_BUCKET").expect("set BREW_TEST_BUCKET to a disposable bucket");
    let fs = Arc::new(S3FileSystem::from_env(&bucket).await.unwrap());
    let prefix = format!("ledger-{}", FileId::new_v7());
    let sibling = format!("{prefix}-other/control");
    fs.put_immutable(&sibling, b"untouched").await.unwrap();
    let before = fs.http_attempts();
    let db = SlateLedger::create(fs.clone(), &prefix).await.unwrap();
    // An independent client must observe the same ownership state.
    let contender = Arc::new(S3FileSystem::from_env(&bucket).await.unwrap());
    assert!(SlateLedger::open(contender.clone(), &prefix).await.is_err());
    let key = Key {
        namespace: Namespace::System,
        key: vec![0, 255],
    };
    let id = AttemptId::from_u128(1);
    let mut txn = db.begin(id).await.unwrap();
    let value = vec![42; 65536];
    txn.apply(
        key.clone(),
        WriteOp::Put {
            expected: None,
            value: value.clone(),
        },
    )
    .unwrap();
    let Decision::Committed(revision) = txn.commit().await.unwrap() else {
        panic!("unexpected conflict")
    };
    let mut stale = db.begin(AttemptId::from_u128(2)).await.unwrap();
    stale.apply(key.clone(), WriteOp::Delete(revision)).unwrap();
    let second = SlateLedger::takeover(contender, &prefix).await.unwrap();
    // An old reader can briefly serve its snapshot until SlateDB observes
    // the new epoch. The stale mutation must fail and close admission.
    assert!(stale.commit().await.is_err());
    assert!(db.get(&key).await.is_err());
    let fenced = AttemptId::new_v7();
    assert!(db.begin(fenced).await.is_err());
    assert_eq!(second.decision(fenced).await.unwrap(), None);
    let surviving = second.get(&key).await.unwrap().unwrap();
    assert_eq!(surviving.revision, Some(revision));
    assert_eq!(surviving.value, value);
    let _ = db.close().await;
    assert!(SlateLedger::open(fs.clone(), &prefix).await.is_err());
    assert_eq!(second.revision().await.unwrap(), Some(revision));
    assert_eq!(
        second.decision(AttemptId::from_u128(2)).await.unwrap(),
        None
    );
    let mut update = second.begin(AttemptId::from_u128(3)).await.unwrap();
    update
        .apply(
            key.clone(),
            WriteOp::Put {
                expected: Some(revision),
                value: value.clone(),
            },
        )
        .unwrap();
    let Decision::Committed(latest) = update.commit().await.unwrap() else {
        panic!("new owner cannot publish");
    };
    assert!(latest > revision);
    second.close().await.unwrap();
    assert!(fs.http_attempts() > before);
    let db = SlateLedger::open(fs.clone(), &prefix).await.unwrap();
    assert_eq!(db.revision().await.unwrap(), Some(latest));
    assert_eq!(db.decision(AttemptId::from_u128(2)).await.unwrap(), None);
    let record = db.get(&key).await.unwrap().unwrap();
    assert_eq!(record.value, value);
    assert_eq!(record.revision, Some(latest));
    assert_eq!(
        db.decision(id).await.unwrap(),
        Some(Decision::Committed(revision))
    );
    db.close().await.unwrap();
    assert_eq!(fs.get(&sibling).await.unwrap().bytes, b"untouched");
}

async fn commit(db: &SlateLedger, id: AttemptId, ops: [(Key, WriteOp); 2]) -> BrewResult<Decision> {
    let mut tx = db.begin(id).await?;
    for (key, op) in ops {
        tx.apply(key, op)?;
    }
    tx.commit().await
}

#[test]
fn takeover_preserves_atomic_decisions() {
    run(async {
        let bucket =
            std::env::var("BREW_TEST_BUCKET").expect("set BREW_TEST_BUCKET to a disposable bucket");
        let prefix = format!("ledger-{}", FileId::new_v7());
        let first = Arc::new(S3FileSystem::from_env(&bucket).await.unwrap());
        let db = SlateLedger::create(first, &prefix).await.unwrap();
        let name = Key {
            namespace: Namespace::System,
            key: b"name".to_vec(),
        };
        let data = Key {
            namespace: Namespace::Database(DatabaseId::new_v7()),
            key: b"data".to_vec(),
        };
        let create = |v| WriteOp::Put {
            expected: None,
            value: vec![v],
        };
        let pair = |v| [(name.clone(), create(1)), (data.clone(), create(v))];
        let success = AttemptId::new_v7();
        let conflict = AttemptId::new_v7();
        let Decision::Committed(rev) = commit(&db, success, pair(2)).await.unwrap() else {
            panic!("initial registration failed")
        };
        // The delete alone is valid, but the data key already exists.
        let rejected = [
            (name.clone(), WriteOp::Delete(rev)),
            (data.clone(), create(3)),
        ];
        assert_eq!(
            commit(&db, conflict, rejected.clone()).await.unwrap(),
            Decision::Conflict
        );
        let next = Arc::new(S3FileSystem::from_env(&bucket).await.unwrap());
        let owner = SlateLedger::takeover(next, &prefix).await.unwrap();
        for (id, decision) in [
            (success, Decision::Committed(rev)),
            (conflict, Decision::Conflict),
        ] {
            assert_eq!(owner.decision(id).await.unwrap(), Some(decision));
        }
        for (key, v) in [(&name, 1), (&data, 2)] {
            let row = owner.get(key).await.unwrap().unwrap();
            assert_eq!(row.revision, Some(rev));
            assert_eq!(row.value, [v]);
        }

        // Make the rejected transaction valid. Its original decision must still win.
        let mut remove = owner.begin(AttemptId::new_v7()).await.unwrap();
        remove.apply(data.clone(), WriteOp::Delete(rev)).unwrap();
        let Decision::Committed(latest) = remove.commit().await.unwrap() else {
            panic!("delete failed")
        };
        assert_eq!(
            commit(&owner, conflict, rejected).await.unwrap(),
            Decision::Conflict
        );
        assert_eq!(
            commit(&owner, success, pair(2)).await.unwrap(),
            Decision::Committed(rev)
        );
        assert_eq!(
            commit(&owner, success, pair(4)).await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(owner.revision().await.unwrap(), Some(latest));
        assert_eq!(owner.get(&name).await.unwrap().unwrap().revision, Some(rev));
        assert_eq!(owner.get(&data).await.unwrap(), None);
        let _ = db.close().await;
        owner.close().await.unwrap();
    });
}
