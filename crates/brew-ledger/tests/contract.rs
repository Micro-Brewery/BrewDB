//! Exercise the public Ledger API against independent in-memory instances.
use brew_common::{AttemptId, DatabaseId};
use brew_ledger::{
    Decision, Key, Ledger, LedgerRead, LedgerTransaction, MemoryLedger, Namespace, Record,
    RecordId, Revision, ScanOptions, ScanResult, Version, WriteOp,
};
use std::{
    num::NonZeroU64,
    sync::Arc,
    task::{Context, Poll, Waker},
};

/// The in-memory implementation completes in one poll on any thread.
fn ready<T>(future: impl Future<Output = T> + Send) -> T {
    let Poll::Ready(value) = std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("memory operation suspended");
    };
    value
}

#[test]
fn cancellation_and_lost_reply_through_dyn_ledger() {
    let db: Arc<dyn Ledger> = Arc::new(MemoryLedger::new());
    let batch = seed();
    drop(stage(db.as_ref(), &batch).commit());
    assert_eq!(ready(db.revision()).unwrap(), None);
    assert_eq!(ready(db.decision(batch.0)).unwrap(), None);

    // Suspend delivery after publication and cancel the caller before it gets the reply.
    {
        let mut call = std::pin::pin!(async {
            let outcome = stage(db.as_ref(), &batch).commit().await.unwrap();
            std::future::pending::<()>().await;
            outcome
        });
        assert!(
            call.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    let committed = Decision::Committed(version(1, 1).revision);
    assert_eq!(ready(db.decision(batch.0)).unwrap(), Some(committed));
    assert_eq!(
        ready(stage(db.as_ref(), &batch).commit()).unwrap(),
        committed
    );
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(1, 1, 1));
    assert_eq!(
        ready(db.scan(&scan(Namespace::System))).unwrap().revision,
        Some(version(1, 1).revision)
    );
}

type Input = (AttemptId, Vec<(Key, WriteOp)>);
fn batch(id: u128, ops: Vec<(Key, WriteOp)>) -> Input {
    (AttemptId::from_u128(id), ops)
}
fn begin(db: &dyn Ledger, id: u128) -> Box<dyn LedgerTransaction> {
    ready(db.begin(AttemptId::from_u128(id))).unwrap()
}
fn stage(db: &dyn Ledger, input: &Input) -> Box<dyn LedgerTransaction> {
    let mut txn = ready(db.begin(input.0)).unwrap();
    for (k, v) in &input.1 {
        txn.apply(k.clone(), v.clone()).unwrap()
    }
    txn
}
fn write(db: &dyn Ledger, input: &Input) -> brew_common::BrewResult<Decision> {
    ready(stage(db, input).commit())
}
fn create(id: u128) -> WriteOp {
    WriteOp::Create {
        id: RecordId::from_u128(id),
        value: vec![1; 256],
    }
}
fn version(id: u128, r: u64) -> Version {
    Version {
        id: RecordId::from_u128(id),
        revision: Revision(NonZeroU64::new(r).unwrap()),
    }
}
fn replace(expected: Version, v: u8) -> WriteOp {
    WriteOp::Replace {
        expected,
        value: vec![v; 256],
    }
}
fn key(namespace: Namespace, bytes: &[u8]) -> Key {
    Key {
        namespace,
        key: bytes.to_vec(),
    }
}
fn catalog() -> Key {
    key(Namespace::System, b"catalog/warehouse")
}
fn managed() -> Key {
    key(Namespace::Database(DatabaseId::from_u128(1)), b"orders")
}
fn seed() -> Input {
    batch(1, vec![(catalog(), create(1)), (managed(), create(2))])
}
fn update() -> Input {
    batch(
        2,
        vec![
            (catalog(), replace(version(1, 1), 2)),
            (managed(), replace(version(2, 1), 3)),
        ],
    )
}

#[test]
fn canonical_batches_reject_ambiguous_writes() {
    let db = MemoryLedger::new();
    for ops in [
        vec![],
        vec![(catalog(), WriteOp::Check(None))],
        vec![(catalog(), create(1)), (catalog(), create(2))],
        vec![(catalog(), create(1)), (managed(), create(1))],
        vec![(managed(), create(0))],
    ] {
        let mut txn = begin(&db, 1);
        for (k, v) in ops {
            let _ = txn.apply(k, v);
        }
        assert!(ready(txn.commit()).is_err());
        assert_eq!(ready(db.revision()).unwrap(), None);
    }
    assert!(ready(db.begin(AttemptId::nil())).is_err());
    let first = write(&db, &seed()).unwrap();
    assert_eq!(
        write(&db, &batch(1, seed().1.into_iter().rev().collect())).unwrap(),
        first
    );
}

fn record(id: u128, revision: u64, byte: u8) -> Option<Record> {
    Some(Record {
        id: RecordId::from_u128(id),
        revision: Some(version(id, revision).revision),
        value: vec![byte; 256],
    })
}

#[test]
fn batches_publish_both_values_or_neither() {
    let db = MemoryLedger::default();
    assert_eq!(ready(db.decision(seed().0)).unwrap(), None);
    let first = write(&db, &seed()).unwrap();
    assert_eq!(first, Decision::Committed(version(1, 1).revision));
    let stale = batch(
        3,
        vec![
            (catalog(), replace(version(1, 1), 9)),
            (managed(), WriteOp::Check(Some(version(2, 2)))),
        ],
    );
    assert_eq!(write(&db, &stale).unwrap(), Decision::Conflict);
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(1, 1, 1));
    assert_eq!(ready(db.get(&managed())).unwrap(), record(2, 1, 1));
    let second = write(&db, &update()).unwrap();
    assert_eq!(second, Decision::Committed(version(1, 2).revision));
    assert_eq!(write(&db, &seed()).unwrap(), first);
    assert_eq!(write(&db, &update()).unwrap(), second);
    let changed = batch(
        2,
        vec![
            (catalog(), replace(version(1, 1), 8)),
            (managed(), replace(version(2, 1), 3)),
        ],
    );
    assert!(write(&db, &changed).is_err());
    for (key, id, byte) in [(catalog(), 1, 2), (managed(), 2, 3)] {
        assert_eq!(ready(db.get(&key)).unwrap(), record(id, 2, byte));
        assert_eq!(
            ready(
                ready(db.snapshot(Some(version(id, 1).revision)))
                    .unwrap()
                    .get(&key)
            )
            .unwrap(),
            record(id, 1, 1)
        );
    }
}

#[test]
fn recreation_preserves_history_and_retires_identity() {
    let db = MemoryLedger::default();
    write(&db, &seed()).unwrap();
    write(&db, &update()).unwrap();
    assert_eq!(
        write(
            &db,
            &batch(4, vec![(catalog(), WriteOp::Delete(version(1, 2)))])
        )
        .unwrap(),
        Decision::Committed(version(1, 3).revision)
    );
    assert_eq!(
        write(&db, &batch(5, vec![(catalog(), create(1))])).unwrap(),
        Decision::Conflict
    );
    assert_eq!(ready(db.get(&catalog())).unwrap(), None);
    assert_eq!(
        write(&db, &batch(6, vec![(catalog(), create(3))])).unwrap(),
        Decision::Committed(version(3, 4).revision)
    );
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(3, 4, 1));
    assert_eq!(
        ready(
            ready(db.snapshot(Some(version(1, 2).revision)))
                .unwrap()
                .get(&catalog())
        )
        .unwrap(),
        record(1, 2, 2)
    );
    assert_eq!(
        ready(
            ready(db.snapshot(Some(version(1, 3).revision)))
                .unwrap()
                .get(&catalog())
        )
        .unwrap(),
        None
    );
    assert!(ready(db.snapshot(Some(version(3, 5).revision))).is_err());
}

#[test]
fn rejected_attempt_stays_rejected_when_precondition_becomes_true() {
    let db = MemoryLedger::default();
    let ops = vec![
        (catalog(), WriteOp::Check(Some(version(1, 1)))),
        (key(Namespace::System, b"mount/db"), create(3)),
    ];
    let before = batch(3, ops.clone());
    assert_eq!(write(&db, &before).unwrap(), Decision::Conflict);
    write(&db, &seed()).unwrap();

    assert_eq!(write(&db, &before).unwrap(), Decision::Conflict);
    assert_eq!(
        ready(db.get(&key(Namespace::System, b"mount/db"))).unwrap(),
        None
    );
    assert_eq!(
        write(&db, &batch(4, ops)).unwrap(),
        Decision::Committed(version(3, 2).revision)
    );
    assert_eq!(
        ready(db.get(&catalog()))
            .unwrap()
            .unwrap()
            .version()
            .unwrap(),
        version(1, 1)
    );
}

#[test]
fn one_winner_per_version() {
    let db = MemoryLedger::default();
    write(&db, &seed()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let run = |id| {
        let candidate = batch(id, vec![(managed(), replace(version(2, 1), id as u8))]);
        let txn = stage(&db, &candidate);
        barrier.wait();
        ready(txn.commit()).unwrap()
    };
    let results = std::thread::scope(|s| {
        let other = s.spawn(|| run(3));
        [run(2), other.join().unwrap()]
    });
    assert_eq!(
        results.iter().filter(|d| **d == Decision::Conflict).count(),
        1
    );

    for (id, d) in (2..=3).zip(results) {
        if let Decision::Committed(revision) = d {
            assert_eq!(revision, version(2, 2).revision);
            assert_eq!(ready(db.get(&managed())).unwrap(), record(2, 2, id as u8));
        }
        assert_eq!(
            ready(db.decision(AttemptId::from_u128(id))).unwrap(),
            Some(d)
        );
    }
}

fn scan(namespace: Namespace) -> ScanOptions {
    ScanOptions {
        namespace,
        prefix: vec![],
        after: None,
        limit: usize::MAX,
    }
}

#[test]
fn empty_store_and_invalid_inputs() {
    let db = MemoryLedger::default();
    let all = scan(Namespace::System);
    let future = Some(version(1, 1).revision);
    assert_eq!(ready(db.revision()).unwrap(), None);
    assert_eq!(
        ready(db.scan(&all)).unwrap(),
        ScanResult {
            revision: None,
            entries: vec![],
            next_after: None
        }
    );
    assert!(ready(db.snapshot(future)).is_err());
    let nil = Namespace::Database(DatabaseId::nil());
    for k in [
        key(nil, b"x"),
        key(Namespace::System, b""),
        key(Namespace::Database(DatabaseId::from_u128(1)), b""),
    ] {
        assert!(ready(db.get(&k)).is_err());
        assert!(begin(&db, 1).apply(k, create(1)).is_err());
    }
    write(&db, &seed()).unwrap();
    for options in [
        scan(nil),
        ScanOptions {
            limit: 0,
            ..all.clone()
        },
        ScanOptions {
            after: Some(vec![1]),
            ..all.clone()
        },
        ScanOptions {
            after: Some(vec![]),
            ..all.clone()
        },
        ScanOptions {
            after: Some(vec![1]),
            prefix: vec![2],
            ..all
        },
    ] {
        assert!(ready(db.scan(&options)).is_err());
    }
}

#[test]
fn identical_bytes_are_isolated_by_namespace() {
    let db = MemoryLedger::default();
    let scopes = [
        Namespace::System,
        Namespace::Database(DatabaseId::from_u128(1)),
        Namespace::Database(DatabaseId::from_u128(2)),
    ];
    let ops = scopes
        .iter()
        .enumerate()
        .map(|(i, ns)| (key(*ns, &[255]), create(i as u128 + 1)))
        .collect();
    write(&db, &batch(1, ops)).unwrap();
    for (i, ns) in scopes.into_iter().enumerate() {
        let k = key(ns, &[255]);
        let expected = record(i as u128 + 1, 1, 1).unwrap();
        assert_eq!(ready(db.get(&k)).unwrap(), Some(expected.clone()));
        let page = ready(db.scan(&scan(ns))).unwrap();
        assert_eq!(page.entries, vec![(k, expected)]);
        assert_eq!(page.next_after, None);
    }
}

#[test]
fn prefix_pages_keep_the_first_revision_across_writes() {
    let db = MemoryLedger::default();
    let system = Namespace::System;
    let a = key(system, &[255]);
    let b = key(system, &[255, 0]);
    let c = key(system, &[255, 255]);
    write(
        &db,
        &batch(
            1,
            vec![
                (c.clone(), create(3)),
                (a.clone(), create(1)),
                (b.clone(), create(2)),
                (key(system, &[254]), create(4)),
            ],
        ),
    )
    .unwrap();
    let mut options = ScanOptions {
        prefix: vec![255],
        limit: 1,
        ..scan(system)
    };
    let page = ready(db.scan(&options)).unwrap();
    assert_eq!(page.entries, vec![(a.clone(), record(1, 1, 1).unwrap())]);
    assert_eq!(page.revision, Some(version(1, 1).revision));
    assert_eq!(page.next_after, Some(a.key.clone()));
    options.after = page.next_after;
    let snapshot = ready(db.snapshot(page.revision)).unwrap();
    options.limit = 2;
    let added = key(system, &[255, 1]);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            write(
                &db,
                &batch(
                    2,
                    vec![
                        (a.clone(), WriteOp::Delete(version(1, 1))),
                        (b.clone(), WriteOp::Delete(version(2, 1))),
                        (c.clone(), replace(version(3, 1), 9)),
                        (added.clone(), create(5)),
                    ],
                ),
            )
            .unwrap()
        });
    });
    assert_eq!(ready(db.revision()).unwrap(), Some(version(1, 2).revision));
    let second = ready(snapshot.scan(&options)).unwrap();
    assert_eq!(second.revision, page.revision);
    assert_eq!(
        second.entries,
        vec![
            (b, record(2, 1, 1).unwrap()),
            (c.clone(), record(3, 1, 1).unwrap())
        ]
    );
    assert_eq!(second.next_after, None);
    let latest = ready(db.scan(&ScanOptions {
        after: None,
        ..options
    }))
    .unwrap();
    assert_eq!(
        latest.entries,
        vec![
            (added, record(5, 2, 1).unwrap()),
            (c, record(3, 2, 9).unwrap())
        ]
    );
    assert_eq!(latest.next_after, None);
}

#[test]
fn instances_own_their_records_identities_and_decisions() {
    let a = MemoryLedger::new();
    let b = MemoryLedger::default();
    let first = Decision::Committed(version(1, 1).revision);
    assert_eq!(write(&a, &seed()).unwrap(), first);
    assert_eq!(ready(b.revision()).unwrap(), None);
    assert_eq!(ready(b.get(&catalog())).unwrap(), None);
    assert_eq!(ready(b.decision(seed().0)).unwrap(), None);
    // Reuse the attempt and identity with different contents in another instance.
    let other = batch(1, vec![(managed(), create(1))]);
    assert_eq!(write(&b, &other).unwrap(), first);
    assert_eq!(ready(a.get(&managed())).unwrap(), record(2, 1, 1));
    assert_eq!(ready(b.get(&managed())).unwrap(), record(1, 1, 1));
    drop(a);

    let fresh = MemoryLedger::new();
    assert_eq!(ready(fresh.revision()).unwrap(), None);
    assert_eq!(ready(fresh.decision(seed().0)).unwrap(), None);
    assert_eq!(ready(fresh.get(&managed())).unwrap(), None);
    assert_eq!(write(&fresh, &seed()).unwrap(), first);
    assert_eq!(write(&b, &other).unwrap(), first);
}

#[test]
fn page_lookahead_skips_tombstones_and_stops_at_prefix_end() {
    let store = MemoryLedger::new();
    let a = key(Namespace::System, b"a");
    let hidden = key(Namespace::System, b"aa");
    let b = key(Namespace::System, b"b");
    write(
        &store,
        &batch(
            1,
            vec![
                (a.clone(), create(1)),
                (hidden.clone(), create(2)),
                (b, create(3)),
            ],
        ),
    )
    .unwrap();
    write(
        &store,
        &batch(2, vec![(hidden, WriteOp::Delete(version(2, 1)))]),
    )
    .unwrap();
    let options = ScanOptions {
        prefix: b"a".to_vec(),
        limit: 1,
        ..scan(Namespace::System)
    };
    let page = ready(store.scan(&options)).unwrap();
    assert_eq!(page.entries, vec![(a.clone(), record(1, 1, 1).unwrap())]);
    assert_eq!(page.next_after, None);
    let empty = ready(
        ready(store.snapshot(page.revision))
            .unwrap()
            .scan(&ScanOptions {
                after: Some(a.key),
                ..options
            }),
    )
    .unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(empty.next_after, None);
}

#[test]
fn empty_snapshot_and_transaction_remain_empty_after_publish() {
    let db = MemoryLedger::new();
    let view = ready(db.snapshot(None)).unwrap();
    let txn = begin(&db, 2);
    write(&db, &seed()).unwrap();
    assert_eq!(txn.revision(), None);
    assert_eq!(ready(txn.get(&catalog())).unwrap(), None);
    let later = ready(db.snapshot(None)).unwrap();
    drop(db);
    assert!(
        ready(view.scan(&scan(Namespace::System)))
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(ready(later.get(&catalog())).unwrap(), record(1, 1, 1));
    ready(txn.rollback()).unwrap();
}

#[test]
fn overlay_merge_is_ordered_and_rollback_discards_everything() {
    let db = MemoryLedger::new();
    let ns = Namespace::System;
    let [a, b, c, d] = (*b"abcd").map(|byte| key(ns, &[byte]));
    write(
        &db,
        &batch(
            1,
            vec![
                (b.clone(), create(1)),
                (c.clone(), create(2)),
                (d.clone(), create(3)),
            ],
        ),
    )
    .unwrap();
    let mut txn = begin(&db, 2);
    txn.apply(a.clone(), create(4)).unwrap();
    txn.apply(b.clone(), replace(version(1, 1), 9)).unwrap();
    txn.apply(c.clone(), WriteOp::Delete(version(2, 1)))
        .unwrap();
    assert_eq!(ready(txn.get(&c)).unwrap(), None);
    let pending = ready(txn.get(&b)).unwrap().unwrap();
    assert_eq!(pending.version(), None);
    assert_eq!(pending.value, vec![9; 256]);
    let mut options = scan(ns);
    options.limit = 2;
    let first = ready(txn.scan(&options)).unwrap();
    assert_eq!(
        first.entries,
        vec![
            (a.clone(), ready(txn.get(&a)).unwrap().unwrap()),
            (b.clone(), pending)
        ]
    );
    options.after = first.next_after;
    assert_eq!(
        ready(txn.scan(&options)).unwrap().entries,
        vec![(d, record(3, 1, 1).unwrap())]
    );
    assert_eq!(ready(db.get(&a)).unwrap(), None);
    ready(txn.rollback()).unwrap();
    assert_eq!(ready(db.decision(AttemptId::from_u128(2))).unwrap(), None);
    assert_eq!(ready(db.get(&b)).unwrap(), record(1, 1, 1));
    assert_eq!(ready(db.get(&c)).unwrap(), record(2, 1, 1));
}

#[test]
fn skew_and_changed_retry_dependencies() {
    let db = MemoryLedger::new();
    write(&db, &seed()).unwrap();
    let mut a = begin(&db, 2);
    let mut b = begin(&db, 3);
    ready(a.get(&catalog())).unwrap();
    ready(b.get(&managed())).unwrap();
    a.apply(managed(), replace(version(2, 1), 3)).unwrap();
    b.apply(catalog(), replace(version(1, 1), 3)).unwrap();
    assert!(matches!(ready(a.commit()), Ok(Decision::Committed(_))));
    assert_eq!(ready(b.commit()).unwrap(), Decision::Conflict);
    let retry = |read: Key| {
        let mut t = begin(&db, 3);
        ready(t.get(&read)).unwrap();
        t.apply(catalog(), replace(version(1, 1), 3)).unwrap();
        ready(t.commit())
    };
    assert_eq!(retry(managed()).unwrap(), Decision::Conflict);
    assert!(retry(catalog()).is_err());
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(1, 1, 1));
}

#[test]
fn missing_keys_and_empty_prefix_track_phantoms_even_after_delete() {
    let db = MemoryLedger::new();
    let mut point = begin(&db, 1);
    let mut range = begin(&db, 2);
    let mut unrelated = begin(&db, 3);
    assert!(ready(point.get(&catalog())).unwrap().is_none());
    let mut opts = scan(Namespace::System);
    assert!(ready(range.scan(&opts)).unwrap().entries.is_empty());
    opts.prefix = b"other/".to_vec();
    ready(unrelated.scan(&opts)).unwrap();
    for txn in [&mut point, &mut range, &mut unrelated] {
        txn.apply(managed(), create(2)).unwrap();
    }
    write(&db, &batch(4, vec![(catalog(), create(1))])).unwrap();
    write(
        &db,
        &batch(5, vec![(catalog(), WriteOp::Delete(version(1, 1)))]),
    )
    .unwrap();
    assert_eq!(ready(point.commit()).unwrap(), Decision::Conflict);
    assert_eq!(ready(range.commit()).unwrap(), Decision::Conflict);
    assert!(matches!(
        ready(unrelated.commit()),
        Ok(Decision::Committed(_))
    ));
}

#[test]
fn paginated_read_protects_the_whole_prefix() {
    let db = MemoryLedger::new();
    write(&db, &seed()).unwrap();
    let mut t = begin(&db, 2);
    let opts = ScanOptions {
        prefix: b"cat".to_vec(),
        limit: 1,
        ..scan(Namespace::System)
    };
    ready(t.scan(&opts)).unwrap();
    write(
        &db,
        &batch(3, vec![(key(Namespace::System, b"catz"), create(3))]),
    )
    .unwrap();
    t.apply(managed(), replace(version(2, 1), 5)).unwrap();
    assert_eq!(ready(t.commit()).unwrap(), Decision::Conflict);
}
