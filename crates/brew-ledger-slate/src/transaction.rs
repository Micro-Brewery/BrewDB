use super::{
    Inner,
    codec::{self, Reads},
    io,
};
use brew_common::{BrewError, BrewResult};
use brew_ledger::metrics::{ActiveView, Operation};
use brew_ledger::{
    Decision, Key, LedgerFuture, LedgerRead, LedgerTransaction, Record, Revision, ScanOptions,
    ScanResult, TxnId, WriteOp,
};
use slatedb::{DbTransaction, ErrorKind, IsolationLevel, KeyValue, WriteHandle};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, atomic::Ordering},
};

pub(super) fn record(row: KeyValue) -> BrewResult<Record> {
    Ok(Record {
        revision: Some(codec::revision(row.seq)?),
        value: row.value.to_vec(),
    })
}

pub(super) struct Transaction {
    pub(super) active: Option<ActiveView>,
    inner: Arc<Inner>,
    txn: DbTransaction,
    txn_id: Option<TxnId>,
    at: Option<Revision>,
    ops: BTreeMap<Key, WriteOp>,
    reads: Mutex<Reads>,
    failed: bool,
}

impl Transaction {
    pub(super) fn new(
        inner: Arc<Inner>,
        txn: DbTransaction,
        txn_id: Option<TxnId>,
        at: Option<Revision>,
    ) -> Self {
        Self {
            active: None,
            inner,
            txn,
            txn_id,
            at,
            ops: BTreeMap::new(),
            reads: Mutex::default(),
            failed: false,
        }
    }

    fn reads(&self) -> BrewResult<MutexGuard<'_, Reads>> {
        self.reads
            .lock()
            .map_err(|_| BrewError::internal("read set poisoned"))
    }

    pub(super) async fn page(&self, o: &ScanOptions) -> BrewResult<ScanResult> {
        o.validate()?;
        codec::check_len(o.namespace, &o.prefix)?;
        if let Some(after) = &o.after {
            codec::check_len(o.namespace, after)?;
        }
        self.inner.check()?;
        if self.txn_id.is_some() {
            self.reads()?.prefixes.insert(Key {
                namespace: o.namespace,
                key: o.prefix.clone(),
            });
        }
        let ns = codec::namespace(o.namespace);
        let mut lower = ns.clone();
        lower.extend(&o.prefix);
        // Always scan the full range for SSI, even on partial and empty pages.
        let mut upper = lower.clone();
        while upper.last() == Some(&255) {
            upper.pop();
        }
        let last = upper
            .last_mut()
            .ok_or_else(|| BrewError::internal("missing key tag"))?;
        *last += 1;
        let mut iter = self
            .txn
            .scan(lower.as_slice()..upper.as_slice())
            .await
            .map_err(io)?;
        if let Some(after) = &o.after {
            let mut target = ns.clone();
            target.extend(after);
            target.push(0);
            iter.seek(target).await.map_err(io)?;
        }
        // Merge the staged changes first and keep at most one extra visible row.
        let mut rows = BTreeMap::new();
        for (k, op) in &self.ops {
            if k.namespace == o.namespace
                && k.key.starts_with(&o.prefix)
                && o.after.as_ref().is_none_or(|a| k.key > *a)
                && let WriteOp::Put { value, .. } = op
            {
                rows.insert(
                    k.clone(),
                    Record {
                        revision: None,
                        value: value.clone(),
                    },
                );
                if rows.len() > o.limit {
                    break;
                }
            }
        }
        while let Some(row) = iter.next().await.map_err(io)? {
            let key = Key {
                namespace: o.namespace,
                key: row.key[ns.len()..].to_vec(),
            };
            if rows.len() > o.limit && rows.last_key_value().is_some_and(|(k, _)| k <= &key) {
                break;
            }
            if matches!(
                self.ops.get(&key),
                Some(WriteOp::Put { .. } | WriteOp::Delete(_))
            ) {
                continue;
            }
            rows.insert(key, record(row)?);
            if rows.len().saturating_sub(1) > o.limit {
                rows.pop_last();
            }
        }
        let next_after = if rows.len() > o.limit {
            rows.pop_last();
            rows.last_key_value().map(|(k, _)| k.key.clone())
        } else {
            None
        };
        Ok(ScanResult {
            revision: self.at,
            entries: rows.into_iter().collect(),
            next_after,
        })
    }

    async fn submit(self) -> BrewResult<(Decision, bool)> {
        let Self {
            active: _active,
            inner,
            txn,
            txn_id,
            ops,
            reads,
            failed,
            ..
        } = self;
        if failed || ops.values().all(|op| matches!(op, WriteOp::Check(_))) {
            return Err(BrewError::invalid_input("commit requires a valid mutation"));
        }
        let decision_key =
            codec::decision_key(txn_id.ok_or_else(|| BrewError::internal("snapshot commit"))?);
        let reads = reads
            .into_inner()
            .map_err(|_| BrewError::internal("read set poisoned"))?;
        let mut intent = codec::intent(&ops, reads);
        // SlateDB asserts a u32 length limit. The intent contains every key
        // and payload, plus a final byte for the decision.
        if intent.len() >= u32::MAX as usize {
            return Err(BrewError::invalid_input(
                "Ledger intent exceeds SlateDB value limit",
            ));
        }
        let shared = inner.publication.read().await;
        inner.check()?;
        if let Some(row) = txn.get_key_value(&decision_key).await.map_err(io)? {
            return codec::outcome(row, Some(&intent)).map(|d| (d, true));
        }
        let mut valid = true;
        for (key, op) in &ops {
            let expected = match op {
                WriteOp::Check(v) | WriteOp::Put { expected: v, .. } => *v,
                WriteOp::Delete(r) => Some(*r),
            };
            let current = txn
                .get_key_value(codec::encode(key))
                .await
                .map_err(io)?
                .map(|kv| codec::revision(kv.seq))
                .transpose()?;
            if current != expected {
                valid = false;
                break;
            }
        }
        if valid {
            for (key, op) in ops {
                let key = codec::encode(&key);
                match op {
                    WriteOp::Put { value, .. } => txn.put(key, value).map_err(io)?,
                    WriteOp::Delete(_) => txn.delete(key).map_err(io)?,
                    WriteOp::Check(_) => (),
                }
            }
            // The marker's native commit sequence gives the latest successful revision.
            // Blind updates must not create conflicts between unrelated data keys.
            txn.unmark_write([codec::LATEST]).map_err(io)?;
            txn.put(codec::LATEST, b"1").map_err(io)?;
            intent.push(1);
            txn.put(decision_key.as_slice(), intent.as_slice())
                .map_err(io)?;
            if let Some(handle) = inner.publish(txn).await? {
                return Ok((
                    Decision::Committed(codec::revision(handle.seqnum())?),
                    false,
                ));
            }
            intent.pop();
        } else {
            txn.rollback()
        }
        // Persist rejection separately after discarding the failed data transaction.
        // Another caller with this transaction ID may have committed in the meantime.
        let reject = inner
            .db
            .begin(IsolationLevel::SerializableSnapshot)
            .map_err(io)?;
        if reject.get(&decision_key).await.map_err(io)?.is_none() {
            intent.push(0);
            reject
                .put(decision_key.as_slice(), intent.as_slice())
                .map_err(io)?;
            if inner.publish(reject).await?.is_some() {
                return Ok((Decision::Conflict, false));
            }
            intent.pop();
        }
        // A racing commit won. Wait for admitted publishers before using its decision.
        drop(shared);
        let snapshot = {
            let _exclusive = inner.publication.write().await;
            inner.check()?;
            inner.db.snapshot().map_err(io)?
        };
        let row = snapshot
            .get_key_value(decision_key)
            .await
            .map_err(io)?
            .ok_or_else(|| BrewError::io_error("transaction unresolved"))?;
        codec::outcome(row, Some(&intent)).map(|d| (d, true))
    }
}

impl Inner {
    async fn publish(&self, txn: DbTransaction) -> BrewResult<Option<WriteHandle>> {
        // If the background task is aborted or unwinds during publication,
        // stop granting new views until recovery establishes durability.
        struct Pending<'a>(Option<&'a Inner>);
        impl Drop for Pending<'_> {
            fn drop(&mut self) {
                if let Some(inner) = self.0 {
                    inner.failed.store(true, Ordering::Release);
                    inner.close_reason();
                }
            }
        }
        let mut pending = Pending(Some(self));
        #[cfg(all(test, unix))]
        recovery::pause(recovery::BEFORE_COMMIT, 0);
        let result = match txn.commit().await {
            Ok(Some(handle)) => handle,
            Err(e) if e.kind() == ErrorKind::Transaction => {
                pending.0 = None;
                return Ok(None);
            }
            Err(e) => return Err(io(e)),
            Ok(None) => return Err(BrewError::internal("missing commit handle")),
        };

        #[cfg(all(test, unix))]
        recovery::before_flush(self, &result);
        self.metrics
            .durable(result.await_durable())
            .await
            .map_err(io)?;
        #[cfg(all(test, unix))]
        recovery::pause(recovery::DURABLE, result.seqnum());
        pending.0 = None;
        Ok(Some(result))
    }
}

impl LedgerRead for Transaction {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(self.inner.metrics.observe(Operation::Get, async move {
            self.inner.check()?;
            codec::validate(key)?;
            if self.txn_id.is_some() {
                self.reads()?.keys.insert(key.clone());
            }
            match self.ops.get(key) {
                Some(WriteOp::Delete(_)) => Ok(None),
                Some(WriteOp::Put { value, .. }) => Ok(Some(Record {
                    revision: None,
                    value: value.clone(),
                })),
                _ => self
                    .txn
                    .get_key_value(codec::encode(key))
                    .await
                    .map_err(io)?
                    .map(record)
                    .transpose(),
            }
        }))
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(
            self.inner
                .metrics
                .observe(Operation::Scan, self.page(options)),
        )
    }
}

impl LedgerTransaction for Transaction {
    fn revision(&self) -> Option<Revision> {
        self.at
    }
    fn apply(&mut self, key: Key, op: WriteOp) -> BrewResult<()> {
        self.inner.check()?;
        if self.failed {
            return Err(BrewError::invalid_input("transaction already failed"));
        }
        self.failed = true;
        codec::validate(&key)?;
        if self.ops.contains_key(&key) {
            return Err(BrewError::invalid_input("duplicate key"));
        }
        self.ops.insert(key, op);
        self.failed = false;
        Ok(())
    }
    fn rollback(self: Box<Self>) -> LedgerFuture<'static, ()> {
        Box::pin(async move {
            self.inner
                .metrics
                .clone()
                .observe(Operation::Rollback, async move {
                    self.txn.rollback();
                    Ok(())
                })
                .await
        })
    }
    fn commit(self: Box<Self>) -> LedgerFuture<'static, Decision> {
        Box::pin(async move {
            let metrics = self.inner.metrics.clone();
            tokio::spawn(async move { metrics.commit(self.submit()).await })
                .await
                .map_err(io)?
        })
    }
}

#[cfg(all(test, unix))]
mod recovery;
