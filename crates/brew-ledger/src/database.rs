//! System database bindings. Each live ID and its exact UTF-8 name have
//! the same publication revision. The ID key survives unregistering a name.
mod codec;

use crate::{Decision, Key, Ledger, LedgerRead, Namespace, Record, Revision, ScanOptions, WriteOp};
use brew_common::{AttemptId, BrewError, BrewResult, DatabaseId};
use std::collections::BTreeMap;

const SCAN_PAGE_SIZE: usize = 128;
const PREFIX: &[u8] = b"database/";
const FORMAT_KEY: &[u8] = b"database/format";
const FORMAT: &[u8] = b"BrewDB-Database-Registry\x01";
const ID_PREFIX: &[u8] = b"database/id/";
const NAME_PREFIX: &[u8] = b"database/name/";
const RETIRED: &[u8] = b"\0";

/// Persistent registration of a database in the Ledger system namespace.
///
/// The entry records the engine binding and its properties. Runtime attachment
/// handles and SQL catalog objects are managed separately. Retain the original
/// entry and attempt ID when retrying a registration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseEntry {
    pub id: DatabaseId,
    pub name: String,
    pub engine: String,
    pub properties: BTreeMap<String, String>,
}

impl DatabaseEntry {
    /// Allocate a fresh identity. Validation takes place at publication.
    pub fn new(name: impl Into<String>, engine: impl Into<String>) -> Self {
        Self {
            id: DatabaseId::new_v7(),
            name: name.into(),
            engine: engine.into(),
            properties: BTreeMap::new(),
        }
    }
}

/// Borrowed access to an initialized registry. Names are case-sensitive.
pub struct DatabaseRegistry<'a> {
    ledger: &'a dyn Ledger,
    format: Revision,
}

impl std::fmt::Debug for DatabaseRegistry<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseRegistry")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

fn key(prefix: &[u8], suffix: &[u8]) -> Key {
    Key {
        namespace: Namespace::System,
        key: [prefix, suffix].concat(),
    }
}
fn name_key(name: &str) -> Key {
    key(NAME_PREFIX, name.as_bytes())
}
fn id_key(id: DatabaseId) -> Key {
    key(ID_PREFIX, &id.to_bytes())
}
fn marker() -> Key {
    key(FORMAT_KEY, &[])
}
fn corrupt() -> BrewError {
    BrewError::corruption("inconsistent database registry")
}
fn revision(record: &Record) -> BrewResult<Revision> {
    record.revision.ok_or_else(corrupt)
}
fn read_id(bytes: &[u8]) -> BrewResult<DatabaseId> {
    let id = DatabaseId::from_bytes(bytes.try_into().map_err(|_| corrupt())?);
    if id.is_nil() {
        return Err(corrupt());
    }
    Ok(id)
}
fn validate_pair(
    name: &str,
    id: DatabaseId,
    index: &Record,
    record: &Record,
) -> BrewResult<(DatabaseEntry, Revision)> {
    let entry = codec::decode(&record.value)?;
    if entry.id != id
        || entry.name != name
        || read_id(&index.value)? != id
        || revision(index)? != revision(record)?
    {
        return Err(corrupt());
    }
    Ok((entry, revision(record)?))
}

fn scan(limit: usize) -> ScanOptions {
    ScanOptions {
        namespace: Namespace::System,
        prefix: PREFIX.to_vec(),
        after: None,
        limit,
    }
}

impl<'a> DatabaseRegistry<'a> {
    /// Create the format marker only in an empty registry key range.
    /// A retry with the original attempt verifies the same Ledger intent.
    pub async fn initialize(ledger: &'a dyn Ledger, attempt: AttemptId) -> BrewResult<Self> {
        let mut txn = ledger.begin(attempt).await?;
        let page = txn.scan(&scan(1)).await?;
        if page
            .entries
            .first()
            .is_some_and(|(key, _)| *key != marker())
        {
            return Err(corrupt());
        }
        txn.apply(
            marker(),
            WriteOp::Put {
                expected: None,
                value: FORMAT.to_vec(),
            },
        )?;
        match txn.commit().await? {
            Decision::Committed(_) => Self::open(ledger).await,
            Decision::Conflict => Err(BrewError::already_exists(
                "database registry initialization conflict",
            )),
        }
    }

    /// Check the format and both directions of the index on one pinned view.
    pub async fn open(ledger: &'a dyn Ledger) -> BrewResult<Self> {
        let snapshot = ledger.snapshot().await?;
        let format = read_format(snapshot.as_ref()).await?;
        entries(snapshot.as_ref()).await?;
        Ok(Self { ledger, format })
    }

    async fn snapshot(&self) -> BrewResult<Box<dyn LedgerRead>> {
        let view = self.ledger.snapshot().await?;
        if read_format(view.as_ref()).await? != self.format {
            return Err(corrupt());
        }
        Ok(view)
    }

    pub async fn get(&self, name: &str) -> BrewResult<Option<(DatabaseEntry, Revision)>> {
        codec::validate_name(name)?;
        let view = self.snapshot().await?;
        let Some(index) = view.get(&name_key(name)).await? else {
            return Ok(None);
        };
        let id = read_id(&index.value)?;
        let record = view.get(&id_key(id)).await?.ok_or_else(corrupt)?;
        validate_pair(name, id, &index, &record).map(Some)
    }

    pub async fn get_by_id(&self, id: DatabaseId) -> BrewResult<Option<(DatabaseEntry, Revision)>> {
        if id.is_nil() {
            return Err(BrewError::invalid_input("nil database ID"));
        }
        let view = self.snapshot().await?;
        let Some(record) = view.get(&id_key(id)).await? else {
            return Ok(None);
        };
        if record.value == RETIRED {
            return Ok(None);
        }
        let entry = codec::decode(&record.value)?;
        let index = view
            .get(&name_key(&entry.name))
            .await?
            .ok_or_else(corrupt)?;
        if entry.id != id || read_id(&index.value)? != id || revision(&index)? != revision(&record)?
        {
            return Err(corrupt());
        }
        Ok(Some((entry, revision(&record)?)))
    }

    /// List live entries in bytewise name order at a single revision.
    pub async fn list(&self) -> BrewResult<Vec<(DatabaseEntry, Revision)>> {
        let view = self.snapshot().await?;
        entries(view.as_ref()).await
    }

    /// Require absence for creation or an exact revision for replacement.
    /// A replacement cannot change the name or ID.
    pub async fn put(
        &self,
        attempt: AttemptId,
        entry: &DatabaseEntry,
        expected: Option<Revision>,
    ) -> BrewResult<Decision> {
        let index = WriteOp::Put {
            expected,
            value: entry.id.to_bytes().to_vec(),
        };
        self.publish(attempt, entry.id, &entry.name, index, codec::encode(entry)?)
            .await
    }

    /// Retire an ID permanently. No database-scoped records are touched.
    pub async fn delete(
        &self,
        attempt: AttemptId,
        id: DatabaseId,
        name: &str,
        expected: Revision,
    ) -> BrewResult<Decision> {
        codec::validate_name(name)?;
        if id.is_nil() {
            return Err(BrewError::invalid_input("nil database ID"));
        }
        self.publish(
            attempt,
            id,
            name,
            WriteOp::Delete(expected),
            RETIRED.to_vec(),
        )
        .await
    }

    async fn publish(
        &self,
        attempt: AttemptId,
        id: DatabaseId,
        name: &str,
        index_op: WriteOp,
        value: Vec<u8>,
    ) -> BrewResult<Decision> {
        let expected = index_op.expected();
        let mut txn = self.ledger.begin(attempt).await?;
        let by_name = name_key(name);
        let by_id = id_key(id);
        // A revision identifies a commit, not a unique database. Verify the
        // actual pair before mutating it, even for a multi-entry raw commit.
        if let Some(version) = expected {
            let index = txn.get(&by_name).await?;
            let record = txn.get(&by_id).await?;
            if let (Some(index), Some(record)) = (index, record)
                && revision(&index)? == version
                && revision(&record)? == version
            {
                validate_pair(name, id, &index, &record)?;
            }
        }
        txn.apply(marker(), WriteOp::Check(Some(self.format)))?;
        txn.apply(by_name, index_op)?;
        txn.apply(by_id, WriteOp::Put { expected, value })?;
        txn.commit().await
    }
}

async fn read_format(view: &dyn LedgerRead) -> BrewResult<Revision> {
    let row = view
        .get(&marker())
        .await?
        .ok_or_else(|| BrewError::not_found("database registry not initialized"))?;
    if row.value != FORMAT {
        if row
            .value
            .split_last()
            .is_some_and(|(_, magic)| magic == &FORMAT[..FORMAT.len() - 1])
        {
            return Err(BrewError::unsupported(
                "unsupported database registry version",
            ));
        }
        return Err(corrupt());
    }
    revision(&row)
}

async fn entries(view: &dyn LedgerRead) -> BrewResult<Vec<(DatabaseEntry, Revision)>> {
    let mut options = scan(SCAN_PAGE_SIZE);
    let mut pending = BTreeMap::new();
    let mut result = Vec::new();
    loop {
        let page = view.scan(&options).await?;
        for (key, row) in page.entries {
            let bytes = key.key.as_slice();
            // All ID keys sort before name keys, including across page boundaries.
            if let Some(suffix) = bytes.strip_prefix(ID_PREFIX) {
                let id = read_id(suffix)?;
                if row.value == RETIRED {
                    continue;
                }
                let entry = codec::decode(&row.value)?;
                if entry.id != id || pending.insert(id, (entry, revision(&row)?)).is_some() {
                    return Err(corrupt());
                }
            } else if let Some(name) = bytes.strip_prefix(NAME_PREFIX) {
                let id = read_id(&row.value)?;
                let (entry, version) = pending.remove(&id).ok_or_else(corrupt)?;
                if entry.name.as_bytes() != name || version != revision(&row)? {
                    return Err(corrupt());
                }
                result.push((entry, version));
            } else if bytes != FORMAT_KEY {
                return Err(corrupt());
            }
        }
        options.after = page.next_after;
        if options.after.is_none() {
            break;
        }
    }
    if !pending.is_empty() {
        return Err(corrupt());
    }
    Ok(result)
}
