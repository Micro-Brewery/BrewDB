//! In-process contract fixture. One mutex models the atomic publication point.
use brew_cellar::*;
use brew_common::{AttemptId, BrewError, BrewResult, ErrorKind, Field, LogicalType};
use std::collections::{BTreeSet, HashMap};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

fn run<F: Future>(future: F) -> F::Output {
    use std::task::{Context, Poll, Waker};
    let Poll::Ready(output) = std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("the test adapter never blocks a future")
    };
    output
}

fn snapshot(state: &Arc<TableState>) -> BrewResult<Snapshot> {
    type Clock = Arc<dyn Fn() -> BrewResult<Duration> + Send + Sync>;
    static NOW: LazyLock<Clock> = LazyLock::new(|| Arc::new(|| Ok(Duration::ZERO)));
    let pin = CommitPinGuard::new(state.metadata().table_id(), state.commit(), || {});
    Snapshot::with_clock(
        state.clone(),
        pin,
        Duration::ZERO,
        Duration::from_secs(60),
        Duration::ZERO,
        Duration::ZERO,
        NOW.clone(),
    )
}

#[derive(Debug, PartialEq)]
enum Change {
    Namespace(Option<NamespaceIdent>, Option<NamespaceIdent>),
    Table(
        Option<TableIdent>,
        Option<TableIdent>,
        TableId,
        Option<Arc<TableMetadata>>,
    ),
    Data(Vec<Commit>),
}

#[derive(Default)]
struct Store {
    namespaces: BTreeSet<NamespaceIdent>,
    names: HashMap<TableIdent, TableId>,
    versions: HashMap<TableId, Vec<Arc<TableState>>>,
    water: HashMap<TableId, u64>,
    fail_lookup: bool,
    decisions: HashMap<AttemptId, (Change, CommitStatus)>,
}

fn conflict() -> BrewError {
    BrewError::write_conflict("stale name or version")
}

impl Store {
    fn change(&mut self, attempt: AttemptId, change: Change) -> BrewResult<()> {
        if attempt.is_nil() {
            return Err(BrewError::invalid_input("nil attempt"));
        }
        if let Some((original, result)) = self.decisions.get(&attempt) {
            if *original != change {
                return Err(BrewError::invalid_input("attempt reused"));
            }
            return match result {
                CommitStatus::Committed => Ok(()),
                CommitStatus::Aborted => Err(conflict()),
                CommitStatus::Unknown => unreachable!("only final decisions are stored"),
            };
        }
        let outcome = self.apply(&change);
        let decision = if outcome.is_ok() {
            CommitStatus::Committed
        } else {
            CommitStatus::Aborted
        };
        self.decisions.insert(attempt, (change, decision));
        outcome
    }

    fn apply(&mut self, change: &Change) -> BrewResult<()> {
        match change {
            Change::Namespace(from, to) => {
                if let Some(src) = from
                    && (!self.namespaces.contains(src)
                        || self.names.keys().any(|t| t.namespace() == src)
                        || self
                            .namespaces
                            .iter()
                            .any(|n| n.parent().as_ref() == Some(src)))
                {
                    return Err(conflict());
                }
                if let Some(dst) = to {
                    if self.namespaces.contains(dst)
                        || dst.parent().is_some_and(|p| {
                            !self.namespaces.contains(&p) || Some(&p) == from.as_ref()
                        })
                    {
                        return Err(conflict());
                    }
                    self.namespaces.insert(dst.clone());
                }
                if let Some(src) = from {
                    self.namespaces.remove(src);
                }
            }
            Change::Table(from, to, id, metadata) => {
                if from.as_ref().is_some_and(|n| self.names.get(n) != Some(id))
                    || to.as_ref().is_some_and(|n| {
                        self.names.contains_key(n) || !self.namespaces.contains(n.namespace())
                    })
                {
                    return Err(conflict());
                }
                if let Some(m) = metadata {
                    if self.versions.contains_key(id) {
                        return Err(conflict());
                    }
                    m.validate_write()?;
                    let initial = TableState::new(
                        m.clone(),
                        GenerationId(NonZeroU64::MIN),
                        NonZeroUsize::MIN,
                    );
                    self.versions.insert(*id, vec![Arc::new(initial)]);
                }
                if let Some(src) = from {
                    self.names.remove(src);
                }
                if let Some(dst) = to {
                    self.names.insert(dst.clone(), *id);
                }
            }
            Change::Data(commits) => {
                let mut candidates = HashMap::new();
                for c in commits {
                    if !self.names.values().any(|id| *id == c.table_id)
                        || candidates.contains_key(&c.table_id)
                    {
                        return Err(conflict());
                    }
                    let state = self.versions[&c.table_id].last().unwrap();
                    if state.commit().next_checked() != Some(c.number) {
                        return Err(conflict());
                    }
                    candidates.insert(c.table_id, Arc::new(state.apply_for_write(c)?));
                }
                for (id, state) in candidates {
                    self.versions.get_mut(&id).unwrap().push(state);
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Fixture(Mutex<Store>, std::sync::atomic::AtomicBool);

impl Fixture {
    fn ddl(&self, attempt: AttemptId, change: Change) -> CatalogFuture<'_, ()> {
        Box::pin(async move { self.0.lock().unwrap().change(attempt, change) })
    }
}

impl CellarCatalog for Fixture {
    fn create_namespace(&self, ident: NamespaceIdent, a: AttemptId) -> CatalogFuture<'_, ()> {
        self.ddl(a, Change::Namespace(None, Some(ident)))
    }
    fn rename_namespace(
        &self,
        from: NamespaceIdent,
        to: NamespaceIdent,
        a: AttemptId,
    ) -> CatalogFuture<'_, ()> {
        self.ddl(a, Change::Namespace(Some(from), Some(to)))
    }
    fn drop_namespace(&self, ident: NamespaceIdent, a: AttemptId) -> CatalogFuture<'_, ()> {
        self.ddl(a, Change::Namespace(Some(ident), None))
    }
    fn get_namespace(&self, ident: NamespaceIdent) -> CatalogFuture<'_, NamespaceIdent> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .namespaces
                .get(&ident)
                .cloned()
                .ok_or_else(|| BrewError::not_found("namespace"))
        })
    }
    fn list_namespaces(
        &self,
        parent: Option<NamespaceIdent>,
    ) -> CatalogFuture<'_, Vec<NamespaceIdent>> {
        Box::pin(async move {
            Ok(self
                .0
                .lock()
                .unwrap()
                .namespaces
                .iter()
                .filter(|n| n.parent() == parent)
                .cloned()
                .collect())
        })
    }
    fn create_table(
        &self,
        ident: TableIdent,
        metadata: TableMetadata,
        a: AttemptId,
    ) -> CatalogFuture<'_, TableId> {
        Box::pin(async move {
            let id = metadata.table_id();
            self.ddl(
                a,
                Change::Table(None, Some(ident), id, Some(Arc::new(metadata))),
            )
            .await?;
            Ok(id)
        })
    }
    fn load_table(&self, ident: TableIdent) -> CatalogFuture<'_, TableId> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .names
                .get(&ident)
                .copied()
                .ok_or_else(|| BrewError::not_found("table"))
        })
    }
    fn list_tables(&self, ns: NamespaceIdent) -> CatalogFuture<'_, Vec<TableIdent>> {
        Box::pin(async move {
            let mut tables: Vec<_> = self
                .0
                .lock()
                .unwrap()
                .names
                .keys()
                .filter(|t| t.namespace() == &ns)
                .cloned()
                .collect();
            tables.sort();
            Ok(tables)
        })
    }
    fn rename_table(
        &self,
        from: TableIdent,
        to: TableIdent,
        expected: TableId,
        a: AttemptId,
    ) -> CatalogFuture<'_, ()> {
        self.ddl(a, Change::Table(Some(from), Some(to), expected, None))
    }
    fn drop_table(
        &self,
        ident: TableIdent,
        expected: TableId,
        a: AttemptId,
    ) -> CatalogFuture<'_, ()> {
        self.ddl(a, Change::Table(Some(ident), None, expected, None))
    }
    fn load_snapshot(
        &self,
        id: TableId,
        version: Option<CommitNumber>,
    ) -> CatalogFuture<'_, Snapshot> {
        Box::pin(async move {
            let db = self.0.lock().unwrap();
            if !db.names.values().any(|v| *v == id) {
                return Err(BrewError::not_found("table"));
            }
            let list = &db.versions[&id];
            snapshot(
                version
                    .map_or_else(|| list.last(), |n| list.iter().find(|s| s.commit() == n))
                    .ok_or_else(|| BrewError::not_found("version"))?,
            )
        })
    }
    fn commit_many(&self, commits: Vec<Commit>) -> CatalogFuture<'_, Vec<Snapshot>> {
        Box::pin(async move {
            let attempt = commits
                .first()
                .ok_or_else(|| BrewError::invalid_input("empty"))?
                .attempt_id;
            if commits.iter().any(|c| c.attempt_id != attempt) {
                return Err(BrewError::invalid_input("mixed attempts"));
            }
            let mut db = self.0.lock().unwrap();
            db.change(attempt, Change::Data(commits.clone()))?;
            if self.1.swap(false, std::sync::atomic::Ordering::SeqCst) {
                // The commit is durable, but the response lost its snapshot.
                return Ok(Vec::new());
            }
            commits
                .iter()
                .map(|c| snapshot(&db.versions[&c.table_id][c.number.get() as usize]))
                .collect()
        })
    }
    fn resolve(&self, a: AttemptId) -> CatalogFuture<'_, CommitStatus> {
        Box::pin(async move {
            let db = self.0.lock().unwrap();
            if db.fail_lookup {
                return Err(BrewError::io_error("decision store unavailable"));
            }
            Ok(db
                .decisions
                .get(&a)
                .map_or(CommitStatus::Unknown, |(_, d)| *d))
        })
    }
    fn reserve_file_seq(&self, id: TableId, count: u64) -> CatalogFuture<'_, FileSeqRange> {
        Box::pin(async move {
            let old = *self.0.lock().unwrap().water.get(&id).unwrap_or(&0);
            FileSeqRange::reserve(id, old, count, |id, expected, new| async move {
                let mut db = self.0.lock().unwrap();
                if !db.names.values().any(|v| *v == id)
                    || *db.water.entry(id).or_default() != expected
                {
                    return Err(conflict());
                }
                db.water.insert(id, new);
                Ok(())
            })
            .await
        })
    }
}
fn metadata() -> TableMetadata {
    let id = ColumnId::new(1);
    TableMetadata::try_new(TableMetadataParts {
        table_id: TableId::new_v7(),
        format_version: 1,
        features: Default::default(),
        schemas: vec![TableSchema {
            id: 1,
            columns: vec![Column {
                id,
                field: Field::non_null("a", LogicalType::Int32),
            }],
        }],
        current_schema_id: 1,
        last_column_id: id,
        primary_key: vec![],
        partition_specs: vec![PartitionSpec {
            id: 1,
            fields: vec![],
        }],
        default_partition_spec_id: 1,
        sort_orders: vec![SortOrder {
            id: 1,
            fields: vec![],
        }],
        default_sort_order_id: 1,
        ttl: None,
        properties: Default::default(),
    })
    .unwrap()
}

fn ns(parts: &[&str]) -> NamespaceIdent {
    NamespaceIdent::new(parts.iter().map(|s| s.to_string()).collect()).unwrap()
}

fn table(catalog: Arc<dyn CellarCatalog>, name: &str) -> Table {
    let ident = TableIdent::new(ns(&["db"]), name.into()).unwrap();
    run(Table::create(
        catalog,
        ident,
        metadata(),
        AttemptId::new_v7(),
    ))
    .unwrap()
}

fn edit(t: &Table, number: u64, a: AttemptId) -> Commit {
    let snapshot = run(t.snapshot()).unwrap();
    let mut next = snapshot.metadata().parts().clone();
    next.last_column_id = ColumnId::new(1 + number as u32);
    Commit {
        table_id: t.id(),
        number: CommitNumber::new(number),
        attempt_id: a,
        seq_high_water: SequenceNumber::ZERO,
        actions: vec![Action::SetMetadata(Arc::new(
            TableMetadata::try_new(next).unwrap(),
        ))],
    }
}

fn setup() -> Arc<Fixture> {
    let db = Arc::new(Fixture::default());
    run(db.create_namespace(ns(&["db"]), AttemptId::new_v7())).unwrap();
    db
}

#[test]
fn names_preserve_component_boundaries_and_handles_follow_ids() {
    let db = setup();
    let a = AttemptId::new_v7;
    assert!(NamespaceIdent::new(vec![]).is_err());
    for bad in ["", "  ", "a\0b"] {
        assert!(NamespaceIdent::new(vec!["db".into(), bad.into()]).is_err());
        assert!(TableIdent::new(ns(&["db"]), bad.into()).is_err());
    }
    assert_eq!(ns(&["Case.Name", "x/y"]).levels(), &["Case.Name", "x/y"]);
    let nested = ns(&["db", "a.b", "c"]);
    let parent = nested.parent().unwrap();
    assert_ne!(nested, ns(&["db", "a", "b", "c"]));
    assert!(run(db.create_namespace(nested.clone(), a())).is_err());
    run(db.create_namespace(parent.clone(), a())).unwrap();
    run(db.create_namespace(nested.clone(), a())).unwrap();
    assert_eq!(
        run(db.list_namespaces(Some(parent.clone()))).unwrap(),
        std::slice::from_ref(&nested)
    );
    assert!(run(db.drop_namespace(parent.clone(), a())).is_err());
    let renamed = ns(&["db", "a.b", "d"]);
    run(db.rename_namespace(nested.clone(), renamed.clone(), a())).unwrap();
    assert!(run(db.get_namespace(nested)).is_err());
    let old = table(db.clone(), "orders");
    let name = TableIdent::new(renamed.clone(), "moved".into()).unwrap();
    assert!(
        run(Table::create(
            db.clone(),
            name.clone(),
            metadata(),
            AttemptId::nil()
        ))
        .is_err()
    );
    assert!(
        run(Table::create(
            db.clone(),
            old.ident().clone(),
            metadata(),
            a()
        ))
        .is_err()
    );
    let rename = a();
    for _ in 0..2 {
        run(db.rename_table(old.ident().clone(), name.clone(), old.id(), rename)).unwrap();
    }
    assert!(run(db.drop_namespace(renamed.clone(), a())).is_err());
    assert!(run(db.rename_namespace(renamed.clone(), ns(&["dest"]), a())).is_err());
    assert_eq!(
        run(db.list_tables(renamed.clone())).unwrap(),
        std::slice::from_ref(&name)
    );
    let loaded = run(Table::load(db.clone(), name.clone())).unwrap();
    assert_eq!(old.id(), loaded.id());
    let pinned = run(old.snapshot()).unwrap();
    run(db.drop_table(name.clone(), old.id(), a())).unwrap();
    let new = run(Table::create(db.clone(), name.clone(), metadata(), a())).unwrap();
    assert_ne!(new.id(), old.id());
    assert!(run(db.drop_table(name.clone(), old.id(), a())).is_err());
    assert!(run(old.snapshot()).is_err());
    assert!(run(old.reserve_file_seq(1)).is_err());
    assert!(run(old.commit(edit(&new, 1, a()))).is_err());
    assert_eq!(run(new.snapshot()).unwrap().commit(), CommitNumber::ZERO);
    assert_eq!(pinned.table_id(), old.id());
    run(db.drop_table(name, new.id(), a())).unwrap();
    run(db.drop_namespace(renamed, a())).unwrap();
}

#[test]
fn uncertain_reply_resolves_to_original_version_and_ranges_never_rewind() {
    let db = setup();
    let t = table(db.clone(), "t");
    let a = AttemptId::new_v7();
    let first = edit(&t, 1, a);
    assert_eq!(run(db.resolve(a)).unwrap(), CommitStatus::Unknown);
    let initial = run(t.snapshot()).unwrap();
    let range = run(t.reserve_file_seq(7)).unwrap();
    assert_eq!(range.try_next().unwrap().0.get(), 1);
    db.1.store(true, std::sync::atomic::Ordering::SeqCst);
    let lost = run(t.commit(first.clone())).err().unwrap();
    assert_eq!(lost.kind(), ErrorKind::CommitOutcomeUnknown);
    assert_eq!(lost.metadata().attempt_id, Some(a));
    db.0.lock().unwrap().fail_lookup = true;
    assert_eq!(run(db.resolve(a)).unwrap_err().kind(), ErrorKind::IoError);
    db.0.lock().unwrap().fail_lookup = false;
    assert_eq!(run(db.resolve(a)).unwrap(), CommitStatus::Committed);
    run(t.commit(edit(&t, 2, AttemptId::new_v7()))).unwrap();
    assert_eq!(run(t.commit(first)).unwrap().commit().get(), 1);
    assert!(run(t.commit(edit(&t, 3, a))).is_err());
    assert_eq!(run(t.snapshot()).unwrap().commit().get(), 2);
    assert_eq!(
        run(t.snapshot_at(CommitNumber::new(1)))
            .unwrap()
            .metadata()
            .parts()
            .last_column_id,
        ColumnId::new(2)
    );
    assert_eq!(initial.metadata().parts().last_column_id, ColumnId::new(1));
    assert!(run(t.snapshot_at(CommitNumber::new(3))).is_err());
    assert_eq!(
        run(t.reserve_file_seq(1))
            .unwrap()
            .try_next()
            .unwrap()
            .0
            .get(),
        8
    );
}

#[test]
fn competing_expected_versions_have_one_winner() {
    let t = table(setup(), "race");
    let barrier = std::sync::Barrier::new(2);
    let compete = || {
        let c = edit(&t, 1, AttemptId::new_v7());
        barrier.wait();
        run(t.commit(c)).map(|s| s.commit()).map_err(|e| e.kind())
    };
    let results = std::thread::scope(|scope| {
        let peer = scope.spawn(compete);
        [compete(), peer.join().unwrap()]
    });
    assert!(results.contains(&Ok(CommitNumber::new(1))));
    assert!(results.contains(&Err(ErrorKind::WriteConflict)));
}

#[test]
fn shared_attempt_publishes_all_tables_or_none() {
    let db: Arc<dyn CellarCatalog> = setup();
    let left = table(db.clone(), "left");
    let right = table(db.clone(), "right");
    let a = AttemptId::new_v7();
    assert!(run(db.commit_many(vec![])).is_err());
    let repeat = edit(&left, 1, AttemptId::new_v7());
    assert!(run(db.commit_many(vec![repeat.clone(), repeat])).is_err());
    assert!(
        run(db.commit_many(vec![
            edit(&left, 1, AttemptId::new_v7()),
            edit(&right, 1, AttemptId::new_v7())
        ]))
        .is_err()
    );
    let pair = vec![edit(&left, 1, a), edit(&right, 1, a)];
    let results = run(db.commit_many(pair.clone())).unwrap();
    assert_eq!(
        results.iter().map(Snapshot::table_id).collect::<Vec<_>>(),
        [left.id(), right.id()]
    );
    let mut pinned = SnapshotSet::default();
    for version in results {
        pinned.pin_once(version).unwrap();
    }
    pinned.check_expired().unwrap();
    for id in [left.id(), right.id()] {
        assert_eq!(pinned.get(id).unwrap().commit().get(), 1);
    }
    let failed = AttemptId::new_v7();
    assert!(run(db.commit_many(vec![edit(&left, 2, failed), edit(&right, 1, failed)])).is_err());
    assert_eq!(run(db.resolve(failed)).unwrap(), CommitStatus::Aborted);
    assert_eq!(run(db.resolve(a)).unwrap(), CommitStatus::Committed);
    assert_eq!(run(db.commit_many(pair)).unwrap().len(), 2);
    for t in [left, right] {
        assert_eq!(run(t.snapshot()).unwrap().commit().get(), 1);
    }
}
