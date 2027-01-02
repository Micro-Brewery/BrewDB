//! Interleave session transactions against a deliberately coarse test double.
//! Whole-directory CAS here exercises the contract without prescribing storage.
use brew_catalog::{
    Catalog, CatalogEntry, ObjectId, RelationEntry, SchemaEntry, TableEntry, ViewEntry,
};
use brew_common::{
    BrewError, BrewResult, Column, ColumnId, DatabaseId, ErrorKind, Field, LogicalType,
};
use brew_txn::{
    Access::{PersistentWrite, Read},
    Decision, Transaction, TransactionContext, TransactionManager, TxnFuture, TxnId,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

#[derive(Default, Clone)]
struct Directory {
    schemas: BTreeMap<String, Arc<SchemaEntry>>,
    relations: HashMap<ObjectId, BTreeMap<String, RelationEntry>>,
    issued: HashSet<ObjectId>,
}

#[derive(Default)]
struct Published {
    current: Arc<Directory>,
    decisions: HashMap<TxnId, Decision>,
}

struct TestCatalog(DatabaseId, Arc<Mutex<Published>>);
struct Tx {
    id: TxnId,
    store: Arc<Mutex<Published>>,
    base: Arc<Directory>,
    local: Directory,
}

impl TransactionManager for TestCatalog {
    fn database_id(&self) -> DatabaseId {
        self.0
    }
    fn begin(&self, id: TxnId) -> TxnFuture<'_, Box<dyn Transaction>> {
        Box::pin(async move {
            let base = self.1.lock().unwrap().current.clone();
            Ok(Box::new(Tx {
                id,
                store: self.1.clone(),
                local: (*base).clone(),
                base,
            }) as Box<dyn Transaction>)
        })
    }
    fn resolve(&self, id: TxnId) -> TxnFuture<'_, Option<Decision>> {
        Box::pin(async move { Ok(self.1.lock().unwrap().decisions.get(&id).copied()) })
    }
}
impl Transaction for Tx {
    fn commit(self: Box<Self>) -> TxnFuture<'static, ()> {
        Box::pin(async move {
            let mut store = self.store.lock().unwrap();
            if !Arc::ptr_eq(&store.current, &self.base) {
                store.decisions.insert(self.id, Decision::Aborted);
                return Err(stale());
            }
            store.current = Arc::new(self.local);
            store.decisions.insert(self.id, Decision::Committed);
            Ok(())
        })
    }
    fn rollback(self: Box<Self>) -> TxnFuture<'static, ()> {
        Box::pin(async move {
            drop(self);
            Ok(())
        })
    }
}

fn stale() -> BrewError {
    BrewError::write_conflict("stale binding")
}
fn occupied() -> BrewError {
    BrewError::already_exists("occupied name or ID")
}
fn restricted() -> BrewError {
    BrewError::constraint_violation("object still referenced")
}

impl TestCatalog {
    fn new() -> Self {
        Self(DatabaseId::new_v7(), Default::default())
    }
    fn local<'a>(&self, tx: &'a mut dyn Transaction) -> BrewResult<&'a mut Directory> {
        tx.downcast_mut::<Tx>()
            .filter(|t| Arc::ptr_eq(&self.1, &t.store))
            .map(|t| &mut t.local)
            .ok_or_else(|| BrewError::invalid_input("foreign transaction"))
    }
}

impl Catalog for TestCatalog {
    fn get_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        name: &'a str,
    ) -> TxnFuture<'a, Option<Arc<SchemaEntry>>> {
        Box::pin(async move {
            Ok(self
                .local(tx)?
                .schemas
                .get(&name.to_ascii_lowercase())
                .cloned())
        })
    }
    fn list_schemas<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
    ) -> TxnFuture<'a, Vec<Arc<SchemaEntry>>> {
        Box::pin(async move { Ok(self.local(tx)?.schemas.values().cloned().collect()) })
    }
    fn create_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        schema: Arc<SchemaEntry>,
    ) -> TxnFuture<'a, ()> {
        Box::pin(async move {
            let d = self.local(tx)?;
            let e = schema.entry();
            if e.version() != 1 || d.schemas.contains_key(&e.name_key()) || !d.issued.insert(e.id())
            {
                return Err(occupied());
            }
            d.relations.insert(e.id(), BTreeMap::new());
            d.schemas.insert(e.name_key(), schema);
            Ok(())
        })
    }
    fn replace_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a SchemaEntry,
        next: Arc<SchemaEntry>,
    ) -> TxnFuture<'a, ()> {
        Box::pin(async move {
            let d = self.local(tx)?;
            let old = expected.entry();
            let current = d.schemas.get(&old.name_key()).ok_or_else(stale)?;
            current.entry().validate_expected(old)?;
            old.validate_successor(next.entry())?;
            if !d.relations[&old.id()].is_empty() {
                return Err(restricted());
            }
            let key = next.entry().name_key();
            if old.name_key() != key && d.schemas.contains_key(&key) {
                return Err(occupied());
            }
            d.schemas.remove(&old.name_key());
            d.schemas.insert(key, next);
            Ok(())
        })
    }
    fn drop_schema<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a SchemaEntry,
    ) -> TxnFuture<'a, ()> {
        Box::pin(async move {
            let d = self.local(tx)?;
            let old = expected.entry();
            d.schemas
                .get(&old.name_key())
                .ok_or_else(stale)?
                .entry()
                .validate_expected(old)?;
            if !d.relations[&old.id()].is_empty() {
                return Err(restricted());
            }
            d.schemas.remove(&old.name_key());
            d.relations.remove(&old.id());
            Ok(())
        })
    }
    fn get_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        schema: ObjectId,
        name: &'a str,
    ) -> TxnFuture<'a, Option<RelationEntry>> {
        Box::pin(async move {
            Ok(self
                .local(tx)?
                .relations
                .get(&schema)
                .ok_or_else(stale)?
                .get(&name.to_ascii_lowercase())
                .cloned())
        })
    }
    fn list_relations<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        schema: ObjectId,
    ) -> TxnFuture<'a, Vec<RelationEntry>> {
        Box::pin(async move {
            Ok(self
                .local(tx)?
                .relations
                .get(&schema)
                .ok_or_else(stale)?
                .values()
                .cloned()
                .collect())
        })
    }
    fn create_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        relation: RelationEntry,
    ) -> TxnFuture<'a, ()> {
        Box::pin(async move {
            let d = self.local(tx)?;
            d.validate(&relation)?;
            let set = d
                .relations
                .get_mut(&relation.schema_id())
                .ok_or_else(stale)?;
            let e = relation.entry();
            if e.version() != 1 || set.contains_key(&e.name_key()) || !d.issued.insert(e.id()) {
                return Err(occupied());
            }
            set.insert(e.name_key(), relation);
            Ok(())
        })
    }
    fn replace_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a RelationEntry,
        next: RelationEntry,
    ) -> TxnFuture<'a, ()> {
        Box::pin(async move {
            let d = self.local(tx)?;
            d.validate(&next)?;
            let set = d
                .relations
                .get_mut(&expected.schema_id())
                .ok_or_else(stale)?;
            let key = expected.entry().name_key();
            let current = set.get(&key).ok_or_else(stale)?;
            current.validate_expected(expected)?;
            current.validate_successor(&next)?;
            let dest = next.entry().name_key();
            if key != dest && set.contains_key(&dest) {
                return Err(occupied());
            }
            set.remove(&key);
            set.insert(dest, next);
            Ok(())
        })
    }
    fn drop_relation<'a>(
        &'a self,
        tx: &'a mut dyn Transaction,
        expected: &'a RelationEntry,
    ) -> TxnFuture<'a, ()> {
        Box::pin(async move {
            let d = self.local(tx)?;
            let id = expected.entry().id();
            if d.relations
                .values()
                .flat_map(|s| s.values())
                .any(|r| r.dependencies().contains(&id))
            {
                return Err(restricted());
            }
            let set = d
                .relations
                .get_mut(&expected.schema_id())
                .ok_or_else(stale)?;
            let key = expected.entry().name_key();
            set.get(&key)
                .ok_or_else(stale)?
                .validate_expected(expected)?;
            set.remove(&key);
            Ok(())
        })
    }
}

impl Directory {
    fn validate(&self, r: &RelationEntry) -> BrewResult<()> {
        r.validate_dependencies(|id| {
            self.relations
                .values()
                .flat_map(|s| s.values())
                .find(|e| e.entry().id() == id)
        })
    }
}

fn run(f: impl Future<Output = BrewResult<()>>) -> BrewResult<()> {
    // Test handles only return immediately ready futures.
    let Poll::Ready(result) = std::pin::pin!(f).poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("unexpected wait")
    };
    result
}

fn entry(name: &str) -> CatalogEntry {
    CatalogEntry::new(ObjectId::new_v7(), name.into(), 1).unwrap()
}

fn table(parent: ObjectId) -> RelationEntry {
    let id = ColumnId::new(1);
    let columns = vec![Column {
        id,
        field: Field::non_null("id", LogicalType::Int64),
    }];
    RelationEntry::Table(Arc::new(
        TableEntry::new(entry("orders"), parent, columns, vec![id]).unwrap(),
    ))
}

#[test]
fn shared_namespace_dependencies_and_stale_handles() -> BrewResult<()> {
    run(async {
        let db: &dyn Catalog = &TestCatalog::new();
        let mut ctx = TransactionContext::new();
        ctx.begin()?;
        let tx = ctx.transaction(db, PersistentWrite).await?;
        assert!(TestCatalog::new().list_schemas(tx).await.is_err());
        let schema = Arc::new(SchemaEntry::new(entry("public")));
        let parent = schema.entry().id();
        db.create_schema(tx, schema.clone()).await?;
        assert_eq!(
            db.get_schema(tx, "PUBLIC").await?.unwrap().entry().id(),
            parent
        );
        let old = table(parent);
        db.create_relation(tx, old.clone()).await?;
        let view = |name: &str| {
            RelationEntry::View(Arc::new(
                ViewEntry::new(
                    entry(name),
                    parent,
                    "select * from orders".into(),
                    vec![old.entry().id()],
                )
                .unwrap(),
            ))
        };
        let error = db.create_relation(tx, view("ORDERS")).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::AlreadyExists);
        let v = view("recent");
        db.create_relation(tx, v.clone()).await?;
        assert!(db.drop_schema(tx, &schema).await.is_err());
        let moved = Arc::new(schema.renamed("archive".into())?);
        assert!(db.replace_schema(tx, &schema, moved.clone()).await.is_err());
        assert!(db.drop_relation(tx, &old).await.is_err());
        assert!(
            db.replace_relation(tx, &old, old.renamed("recent".into())?)
                .await
                .is_err()
        );
        db.drop_relation(tx, &v).await?;
        let renamed = old.renamed("tmp".into())?;
        db.replace_relation(tx, &old, renamed.clone()).await?;
        assert!(db.get_relation(tx, parent, "orders").await?.is_none());
        db.drop_relation(tx, &renamed).await?;
        assert!(db.create_relation(tx, old.clone()).await.is_err());
        let new = table(parent);
        db.create_relation(tx, new.clone()).await?;
        assert_eq!(
            db.drop_relation(tx, &old).await.unwrap_err().kind(),
            ErrorKind::WriteConflict
        );
        assert!(db.create_relation(tx, v).await.is_err());
        assert_eq!(
            db.list_relations(tx, parent).await?[0].entry().id(),
            new.entry().id()
        );
        db.drop_relation(tx, &new).await?;
        db.replace_schema(tx, &schema, moved.clone()).await?;
        db.drop_schema(tx, &moved).await?;
        assert!(db.list_schemas(tx).await?.is_empty());
        ctx.rollback().await
    })
}

#[test]
fn concurrent_creates_old_reader_and_rollback() -> BrewResult<()> {
    run(async {
        let db: &dyn Catalog = &TestCatalog::new();
        let mut writer = TransactionContext::new();
        let schema = Arc::new(SchemaEntry::new(entry("public")));
        let parent = schema.entry().id();
        writer.begin()?;
        db.create_schema(writer.transaction(db, PersistentWrite).await?, schema)
            .await?;
        writer.commit().await?;

        let mut rival = TransactionContext::new();
        let mut reader = TransactionContext::new();
        writer.begin()?;
        rival.begin()?;
        reader.begin()?;
        let winner = table(parent);
        db.create_relation(
            writer.transaction(db, PersistentWrite).await?,
            winner.clone(),
        )
        .await?;
        db.create_relation(rival.transaction(db, PersistentWrite).await?, table(parent))
            .await?;
        let tx = reader.transaction(db, Read).await?;
        assert!(db.list_relations(tx, parent).await?.is_empty());
        writer.commit().await?;
        assert_eq!(
            rival.commit().await.unwrap_err().kind(),
            ErrorKind::WriteConflict
        );
        assert!(db.list_relations(tx, parent).await?.is_empty());
        reader.commit().await?;

        writer.begin()?;
        db.drop_relation(writer.transaction(db, PersistentWrite).await?, &winner)
            .await?;
        writer.rollback().await?;
        reader.begin()?;
        let found = db
            .get_relation(reader.transaction(db, Read).await?, parent, "orders")
            .await?
            .unwrap();
        assert_eq!(found.entry().id(), winner.entry().id());
        reader.commit().await
    })
}
