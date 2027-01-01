//! Database mounts survive a real SlateDB close and a fresh local mount.
use brew_catalog::{DatabaseEntry, DatabaseRegistry};
use brew_common::AttemptId;
use brew_filesystem::{FileId, LocalFileSystem};
use brew_ledger::{Decision, Ledger};
use brew_ledger_slate::SlateLedger;
use std::{path::Path, sync::Arc, time::Duration};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

#[test]
fn local_registry_reopens_with_the_winning_revision() -> Result {
    let root = std::env::temp_dir().join(FileId::new_v7().to_string());
    let result = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), exercise(&root)).await });
    std::fs::remove_dir_all(root)?;
    result?
}

async fn exercise(root: &Path) -> Result {
    let db = SlateLedger::create(Arc::new(LocalFileSystem::at(root).await?), "ledger").await?;
    let registry = DatabaseRegistry::initialize(&db, AttemptId::new_v7()).await?;
    let a = DatabaseEntry::new("sales", "cellar");
    let b = DatabaseEntry::new("sales", "cellar");
    let left = AttemptId::new_v7();
    let right = AttemptId::new_v7();
    let (first, second) =
        futures_util::future::join(registry.put(left, &a, None), registry.put(right, &b, None))
            .await;
    let (winner, loser, revision) = match (first?, second?) {
        (Decision::Committed(r), Decision::Conflict) => (a, b, r),
        (Decision::Conflict, Decision::Committed(r)) => (b, a, r),
        results => panic!("expected one durable registration, got {results:?}"),
    };
    let remove = AttemptId::new_v7();
    let Decision::Committed(deleted) = registry
        .delete(remove, winner.id, &winner.name, revision)
        .await?
    else {
        panic!("current revision must be deletable")
    };
    let mut replacement = DatabaseEntry::new("sales", "cellar");
    replacement
        .properties
        .insert("region".into(), "west".into());
    let create = AttemptId::new_v7();
    let Decision::Committed(latest) = registry.put(create, &replacement, None).await? else {
        panic!("released name must be reusable")
    };
    assert!(latest > deleted && deleted > revision);
    db.close().await?;
    drop(db);

    let db = SlateLedger::open(Arc::new(LocalFileSystem::at(root).await?), "ledger").await?;
    let registry = DatabaseRegistry::open(&db).await?;
    assert_eq!(registry.get_by_id(winner.id).await?, None);
    assert_eq!(registry.get_by_id(loser.id).await?, None);
    let mut retired = winner.clone();
    retired.name = "available".into();
    assert_eq!(
        registry.put(AttemptId::new_v7(), &retired, None).await?,
        Decision::Conflict
    );
    assert_eq!(
        registry
            .delete(remove, winner.id, &winner.name, revision)
            .await?,
        Decision::Committed(deleted)
    );
    assert_eq!(
        registry.put(create, &replacement, None).await?,
        Decision::Committed(latest)
    );
    assert_eq!(db.revision().await?, Some(latest));
    let expected = (replacement.clone(), latest);
    assert_eq!(registry.get("sales").await?.unwrap(), expected);
    assert_eq!(registry.get_by_id(replacement.id).await?.unwrap(), expected);
    assert_eq!(registry.list().await?, [expected]);
    db.close().await?;
    Ok(())
}
