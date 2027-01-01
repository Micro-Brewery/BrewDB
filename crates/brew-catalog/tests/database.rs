//! Registry invariants through the public in-memory Ledger API.
use brew_catalog::{DatabaseEntry, DatabaseRegistry};
use brew_common::{AttemptId, BrewResult};
use brew_ledger::{Decision, Key, Ledger, LedgerRead, MemoryLedger, Namespace, Revision, WriteOp};
use std::{
    sync::Barrier,
    task::{Context, Poll, Waker},
    thread,
};

fn ready<T>(f: impl Future<Output = T>) -> T {
    let Poll::Ready(value) = std::pin::pin!(f).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("in-memory operation suspended")
    };
    value
}

fn entry(name: &str) -> DatabaseEntry {
    DatabaseEntry::new(name, "cellar")
}

fn committed(result: Decision) -> Revision {
    let Decision::Committed(rev) = result else {
        panic!("unexpected conflict")
    };
    rev
}

#[test]
fn competing_registrations_publish_both_indexes_or_neither() {
    for same_name in [true, false] {
        let db = MemoryLedger::new();
        let registry = ready(DatabaseRegistry::initialize(&db, AttemptId::new_v7())).unwrap();
        let a = entry("orders");
        let mut b = entry("orders");
        if !same_name {
            b.id = a.id;
            b.name = "archives".into();
        }
        let barrier = Barrier::new(2);
        let register = |e: &DatabaseEntry| {
            barrier.wait();
            ready(registry.put(AttemptId::new_v7(), e, None)).unwrap()
        };
        let results = thread::scope(|scope| {
            let other = scope.spawn(|| register(&b));
            (register(&a), other.join().unwrap())
        });
        let (winner, loser, rev) = match results {
            (Decision::Committed(r), Decision::Conflict) => (a, b, r),
            (Decision::Conflict, Decision::Committed(r)) => (b, a, r),
            _ => panic!("expected a single winner, got {results:?}"),
        };
        if same_name {
            assert_eq!(ready(registry.get_by_id(loser.id)).unwrap(), None);
        } else {
            assert_eq!(ready(registry.get(&loser.name)).unwrap(), None);
        }
        let expected = (winner.clone(), rev);
        assert_eq!(
            ready(registry.get(&winner.name)).unwrap().unwrap(),
            expected
        );
        assert_eq!(
            ready(registry.get_by_id(winner.id)).unwrap().unwrap(),
            expected
        );
        assert_eq!(ready(registry.list()).unwrap(), [expected]);
    }
}

#[test]
fn stale_updates_and_replays_cannot_mutate_a_recreated_database() -> BrewResult<()> {
    ready(async {
        let db = MemoryLedger::new();
        let init = AttemptId::new_v7();
        let registry = DatabaseRegistry::initialize(&db, init).await?;
        let create = AttemptId::new_v7();
        let original = entry("sales");
        let r1 = committed(registry.put(create, &original, None).await?);
        let mut updated = original.clone();
        updated.properties.insert("region".into(), "eu".into());
        assert!(registry.put(create, &updated, None).await.is_err());
        let r2 = committed(
            registry
                .put(AttemptId::new_v7(), &updated, Some(r1))
                .await?,
        );
        assert!(r2 > r1);
        assert_eq!(registry.get("sales").await?, Some((updated.clone(), r2)));
        assert_eq!(
            registry
                .put(AttemptId::new_v7(), &original, Some(r1))
                .await?,
            Decision::Conflict
        );
        assert_eq!(
            registry
                .delete(AttemptId::new_v7(), original.id, "sales", r1)
                .await?,
            Decision::Conflict
        );

        let key = Key {
            namespace: Namespace::Database(original.id),
            key: b"table".to_vec(),
        };
        let mut tx = db.begin(AttemptId::new_v7()).await?;
        tx.apply(
            key.clone(),
            WriteOp::Put {
                expected: None,
                value: vec![1],
            },
        )?;
        let data_rev = committed(tx.commit().await?);

        let new = entry("sales");
        let conflict = AttemptId::new_v7();
        assert_eq!(
            registry.put(conflict, &new, None).await?,
            Decision::Conflict
        );
        let delete = AttemptId::new_v7();
        let r3 = committed(registry.delete(delete, original.id, "sales", r2).await?);
        assert_eq!(registry.get("sales").await?, None);
        assert_eq!(registry.get_by_id(original.id).await?, None);
        assert!(registry.list().await?.is_empty());
        assert_eq!(
            registry.put(AttemptId::new_v7(), &original, None).await?,
            Decision::Conflict
        );
        // The name is free now, but the same attempt must still return its original conflict.
        assert_eq!(
            registry.put(conflict, &new, None).await?,
            Decision::Conflict
        );
        let r4 = committed(registry.put(AttemptId::new_v7(), &new, None).await?);
        assert!(r4 > r3);
        DatabaseRegistry::initialize(&db, init).await?;
        assert_eq!(
            registry.put(create, &original, None).await?,
            Decision::Committed(r1)
        );
        assert_eq!(
            registry.delete(delete, original.id, "sales", r2).await?,
            Decision::Committed(r3)
        );
        assert_eq!(db.revision().await?, Some(r4));
        assert_eq!(registry.list().await?, [(new.clone(), r4)]);
        assert_eq!(db.get(&key).await?.unwrap().revision, Some(data_rev));
        assert_eq!(
            db.get(&Key {
                namespace: Namespace::Database(new.id),
                ..key
            })
            .await?,
            None
        );
        Ok(())
    })
}

#[test]
fn missing_or_invalid_format_never_opens_or_overwrites_metadata() -> BrewResult<()> {
    ready(async {
        for (key, value) in [
            ("database/format", b"broken".as_slice()),
            ("database/format", b"BrewDB-Database-Registry\x02"),
            ("database/name/stray", &[0; 16]),
        ] {
            let db = MemoryLedger::new();
            assert!(DatabaseRegistry::open(&db).await.is_err());
            assert_eq!(db.revision().await?, None);
            let mut tx = db.begin(AttemptId::new_v7()).await?;
            let key = Key {
                namespace: Namespace::System,
                key: key.as_bytes().to_vec(),
            };
            tx.apply(
                key.clone(),
                WriteOp::Put {
                    expected: None,
                    value: value.to_vec(),
                },
            )?;
            let rev = committed(tx.commit().await?);
            assert!(DatabaseRegistry::open(&db).await.is_err());
            assert!(
                DatabaseRegistry::initialize(&db, AttemptId::new_v7())
                    .await
                    .is_err()
            );
            assert_eq!(db.revision().await?, Some(rev));
            assert_eq!(db.get(&key).await?.unwrap().value, value);
        }
        Ok(())
    })
}

#[test]
fn multi_page_list_preserves_name_order_and_detects_a_split_revision() -> BrewResult<()> {
    ready(async {
        let db = MemoryLedger::new();
        let bindings = DatabaseRegistry::initialize(&db, AttemptId::new_v7()).await?;
        // The ID and name ranges each exceed a single scan page.
        let mut expected = Vec::new();
        for i in (0..129).rev() {
            let e = entry(&format!("tenant-{i:03}"));
            let rev = committed(bindings.put(AttemptId::new_v7(), &e, None).await?);
            expected.push((e, rev));
        }
        expected.reverse();
        let registry = DatabaseRegistry::open(&db).await?;
        assert_eq!(registry.list().await?, expected);

        // Rewrite only the last name row with identical bytes but a different revision.
        let (e, rev) = expected.last().unwrap();
        let mut tx = db.begin(AttemptId::new_v7()).await?;
        tx.apply(
            Key {
                namespace: Namespace::System,
                key: format!("database/name/{}", e.name).into_bytes(),
            },
            WriteOp::Put {
                expected: Some(*rev),
                value: e.id.to_bytes().to_vec(),
            },
        )?;
        committed(tx.commit().await?);
        assert!(registry.get(&e.name).await.is_err());
        assert!(registry.get_by_id(e.id).await.is_err());
        assert!(registry.list().await.is_err());
        assert!(DatabaseRegistry::open(&db).await.is_err());
        Ok(())
    })
}
