//! Exercise the public Ledger API against independent in-memory instances.
use brew_common::{AttemptId, DatabaseId};
use brew_ledger::{
    Decision, Key, Ledger, LedgerRead, LedgerTransaction, MemoryLedger, Namespace, Record,
    Revision, ScanOptions, ScanResult, WriteOp,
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
    let committed = Decision::Committed(rev(1));
    assert_eq!(ready(db.decision(batch.0)).unwrap(), Some(committed));
    assert_eq!(
        ready(stage(db.as_ref(), &batch).commit()).unwrap(),
        committed
    );
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(1, 1));
    assert_eq!(
        ready(db.scan(&scan(Namespace::System))).unwrap().revision,
        Some(rev(1))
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
fn insert() -> WriteOp {
    WriteOp::Put {
        expected: None,
        value: vec![1; 256],
    }
}
fn rev(r: u64) -> Revision {
    Revision(NonZeroU64::new(r).unwrap())
}
fn update_at(expected: Revision, v: u8) -> WriteOp {
    WriteOp::Put {
        expected: Some(expected),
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
    batch(1, vec![(catalog(), insert()), (managed(), insert())])
}
fn update() -> Input {
    batch(
        2,
        vec![
            (catalog(), update_at(rev(1), 2)),
            (managed(), update_at(rev(1), 3)),
        ],
    )
}

#[test]
fn canonical_batches_reject_ambiguous_writes() {
    let db = MemoryLedger::new();
    for ops in [
        vec![],
        vec![(catalog(), WriteOp::Check(None))],
        vec![(catalog(), insert()), (catalog(), insert())],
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

fn record(revision: u64, byte: u8) -> Option<Record> {
    Some(Record {
        revision: Some(rev(revision)),
        value: vec![byte; 256],
    })
}

#[test]
fn batches_publish_both_values_or_neither() {
    let db = MemoryLedger::default();
    assert_eq!(ready(db.decision(seed().0)).unwrap(), None);
    let first = write(&db, &seed()).unwrap();
    assert_eq!(first, Decision::Committed(rev(1)));
    let stale = batch(
        3,
        vec![
            (catalog(), update_at(rev(1), 9)),
            (managed(), WriteOp::Check(Some(rev(2)))),
        ],
    );
    assert_eq!(write(&db, &stale).unwrap(), Decision::Conflict);
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(1, 1));
    assert_eq!(ready(db.get(&managed())).unwrap(), record(1, 1));
    let snapshot = ready(db.snapshot()).unwrap();
    let second = write(&db, &update()).unwrap();
    assert_eq!(second, Decision::Committed(rev(2)));
    assert_eq!(write(&db, &seed()).unwrap(), first);
    assert_eq!(write(&db, &update()).unwrap(), second);
    let changed = batch(
        2,
        vec![
            (catalog(), update_at(rev(1), 8)),
            (managed(), update_at(rev(1), 3)),
        ],
    );
    assert!(write(&db, &changed).is_err());
    for (key, byte) in [(catalog(), 2), (managed(), 3)] {
        assert_eq!(ready(db.get(&key)).unwrap(), record(2, byte));
        assert_eq!(ready(snapshot.get(&key)).unwrap(), record(1, 1));
    }
}

#[test]
fn stale_put_and_delete_cannot_target_a_recreated_key() {
    let db = MemoryLedger::new();
    write(&db, &seed()).unwrap();
    let old = ready(db.snapshot()).unwrap();
    for (attempt, op, expected) in [
        (2, insert(), Decision::Conflict),
        (3, WriteOp::Delete(rev(1)), Decision::Committed(rev(2))),
        (4, update_at(rev(1), 9), Decision::Conflict),
        (5, insert(), Decision::Committed(rev(3))),
        (6, update_at(rev(1), 9), Decision::Conflict),
        (7, WriteOp::Delete(rev(1)), Decision::Conflict),
    ] {
        assert_eq!(
            write(&db, &batch(attempt, vec![(catalog(), op)])).unwrap(),
            expected
        );
    }
    assert_eq!(ready(old.get(&catalog())).unwrap(), record(1, 1));
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(3, 1));
}

#[test]
fn rejected_attempt_stays_rejected_when_precondition_becomes_true() {
    let db = MemoryLedger::default();
    let ops = vec![
        (catalog(), WriteOp::Check(Some(rev(1)))),
        (key(Namespace::System, b"mount/db"), insert()),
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
        Decision::Committed(rev(2))
    );
    assert_eq!(
        ready(db.get(&catalog()))
            .unwrap()
            .unwrap()
            .revision
            .unwrap(),
        rev(1)
    );
}

#[test]
fn one_winner_per_revision() {
    let db = MemoryLedger::default();
    write(&db, &seed()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let run = |id| {
        let candidate = batch(id, vec![(managed(), update_at(rev(1), id as u8))]);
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
            assert_eq!(revision, rev(2));
            assert_eq!(ready(db.get(&managed())).unwrap(), record(2, id as u8));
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
    assert_eq!(ready(db.revision()).unwrap(), None);
    assert_eq!(
        ready(db.scan(&all)).unwrap(),
        ScanResult {
            revision: None,
            entries: vec![],
            next_after: None
        }
    );
    let nil = Namespace::Database(DatabaseId::nil());
    for k in [
        key(nil, b"x"),
        key(Namespace::System, b""),
        key(Namespace::Database(DatabaseId::from_u128(1)), b""),
    ] {
        assert!(ready(db.get(&k)).is_err());
        assert!(begin(&db, 1).apply(k, insert()).is_err());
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
        .map(|(i, ns)| {
            (
                key(*ns, &[255]),
                WriteOp::Put {
                    expected: None,
                    value: vec![i as u8; 256],
                },
            )
        })
        .collect();
    write(&db, &batch(1, ops)).unwrap();
    for (i, ns) in scopes.into_iter().enumerate() {
        let k = key(ns, &[255]);
        let expected = record(1, i as u8).unwrap();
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
                (c.clone(), insert()),
                (a.clone(), insert()),
                (b.clone(), insert()),
                (key(system, &[254]), insert()),
            ],
        ),
    )
    .unwrap();
    let mut options = ScanOptions {
        prefix: vec![255],
        limit: 1,
        ..scan(system)
    };
    let snapshot = ready(db.snapshot()).unwrap();
    let page = ready(snapshot.scan(&options)).unwrap();
    assert_eq!(page.entries, vec![(a.clone(), record(1, 1).unwrap())]);
    assert_eq!(page.revision, Some(rev(1)));
    assert_eq!(page.next_after, Some(a.key.clone()));
    options.after = page.next_after;

    options.limit = 2;
    let added = key(system, &[255, 1]);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            write(
                &db,
                &batch(
                    2,
                    vec![
                        (a.clone(), WriteOp::Delete(rev(1))),
                        (b.clone(), WriteOp::Delete(rev(1))),
                        (c.clone(), update_at(rev(1), 9)),
                        (added.clone(), insert()),
                    ],
                ),
            )
            .unwrap()
        });
    });
    assert_eq!(ready(db.revision()).unwrap(), Some(rev(2)));
    let second = ready(snapshot.scan(&options)).unwrap();
    assert_eq!(second.revision, page.revision);
    assert_eq!(
        second.entries,
        vec![
            (b, record(1, 1).unwrap()),
            (c.clone(), record(1, 1).unwrap())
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
        vec![(added, record(2, 1).unwrap()), (c, record(2, 9).unwrap())]
    );
    assert_eq!(latest.next_after, None);
}

#[test]
fn instances_own_their_records_and_decisions() {
    let a = MemoryLedger::new();
    let b = MemoryLedger::default();
    let first = Decision::Committed(rev(1));
    assert_eq!(write(&a, &seed()).unwrap(), first);
    assert_eq!(ready(b.revision()).unwrap(), None);
    assert_eq!(ready(b.get(&catalog())).unwrap(), None);
    assert_eq!(ready(b.decision(seed().0)).unwrap(), None);
    // Reuse the attempt with different contents in another instance.
    let other = batch(1, vec![(managed(), insert())]);
    assert_eq!(write(&b, &other).unwrap(), first);
    assert_eq!(ready(a.get(&managed())).unwrap(), record(1, 1));
    assert_eq!(ready(b.get(&managed())).unwrap(), record(1, 1));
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
                (a.clone(), insert()),
                (hidden.clone(), insert()),
                (b, insert()),
            ],
        ),
    )
    .unwrap();
    write(&store, &batch(2, vec![(hidden, WriteOp::Delete(rev(1)))])).unwrap();
    let options = ScanOptions {
        prefix: b"a".to_vec(),
        limit: 1,
        ..scan(Namespace::System)
    };
    let page = ready(store.scan(&options)).unwrap();
    assert_eq!(page.entries, vec![(a.clone(), record(1, 1).unwrap())]);
    assert_eq!(page.next_after, None);
    let empty = ready(ready(store.snapshot()).unwrap().scan(&ScanOptions {
        after: Some(a.key),
        ..options
    }))
    .unwrap();
    assert!(empty.entries.is_empty());
    assert_eq!(empty.next_after, None);
}

#[test]
fn empty_snapshot_and_transaction_remain_empty_after_publish() {
    let db = MemoryLedger::new();
    let view = ready(db.snapshot()).unwrap();
    let txn = begin(&db, 2);
    write(&db, &seed()).unwrap();
    assert_eq!(txn.revision(), None);
    assert_eq!(ready(txn.get(&catalog())).unwrap(), None);
    let later = ready(db.snapshot()).unwrap();
    drop(db);
    assert!(
        ready(view.scan(&scan(Namespace::System)))
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(ready(later.get(&catalog())).unwrap(), record(1, 1));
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
                (b.clone(), insert()),
                (c.clone(), insert()),
                (d.clone(), insert()),
            ],
        ),
    )
    .unwrap();
    let mut txn = begin(&db, 2);
    txn.apply(a.clone(), insert()).unwrap();
    txn.apply(b.clone(), update_at(rev(1), 9)).unwrap();
    txn.apply(c.clone(), WriteOp::Delete(rev(1))).unwrap();
    assert_eq!(ready(txn.get(&c)).unwrap(), None);
    let pending = ready(txn.get(&b)).unwrap().unwrap();
    assert_eq!(pending.revision, None);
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
        vec![(d, record(1, 1).unwrap())]
    );
    assert_eq!(ready(db.get(&a)).unwrap(), None);
    ready(txn.rollback()).unwrap();
    assert_eq!(ready(db.decision(AttemptId::from_u128(2))).unwrap(), None);
    assert_eq!(ready(db.get(&b)).unwrap(), record(1, 1));
    assert_eq!(ready(db.get(&c)).unwrap(), record(1, 1));
}

#[test]
fn skew_and_changed_retry_dependencies() {
    let db = MemoryLedger::new();
    write(&db, &seed()).unwrap();
    let mut a = begin(&db, 2);
    let mut b = begin(&db, 3);
    ready(a.get(&catalog())).unwrap();
    ready(b.get(&managed())).unwrap();
    a.apply(managed(), update_at(rev(1), 3)).unwrap();
    b.apply(catalog(), update_at(rev(1), 3)).unwrap();
    assert!(matches!(ready(a.commit()), Ok(Decision::Committed(_))));
    assert_eq!(ready(b.commit()).unwrap(), Decision::Conflict);
    let retry = |read: Key| {
        let mut t = begin(&db, 3);
        ready(t.get(&read)).unwrap();
        t.apply(catalog(), update_at(rev(1), 3)).unwrap();
        ready(t.commit())
    };
    assert_eq!(retry(managed()).unwrap(), Decision::Conflict);
    assert!(retry(catalog()).is_err());
    assert_eq!(ready(db.get(&catalog())).unwrap(), record(1, 1));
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
        txn.apply(managed(), insert()).unwrap();
    }
    write(&db, &batch(4, vec![(catalog(), insert())])).unwrap();
    write(&db, &batch(5, vec![(catalog(), WriteOp::Delete(rev(1)))])).unwrap();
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
        &batch(3, vec![(key(Namespace::System, b"catz"), insert())]),
    )
    .unwrap();
    t.apply(managed(), update_at(rev(1), 5)).unwrap();
    assert_eq!(ready(t.commit()).unwrap(), Decision::Conflict);
}
