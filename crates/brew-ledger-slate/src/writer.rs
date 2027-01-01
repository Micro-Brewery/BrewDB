//! Writer admission. The persistent claim outlives a process, has no timeout,
//! and reserves an epoch before SlateDB can touch the manifest or WAL.
use super::io;
use brew_common::{BrewError, BrewResult};
use brew_filesystem::FileLock;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path};
use slatedb::{admin::Admin, config::EpochClaim};
use std::sync::{Arc, Mutex};

pub(super) enum Writer {
    Local(Mutex<Option<FileLock>>),
    Remote {
        store: Arc<dyn ObjectStore>,
        tag: String,
        epoch: u64,
    },
}

const FREE: u8 = 0;
const ACTIVE: u8 = 1;
const INITIALIZING: u8 = 2;

fn encode(epoch: u64, state: u8) -> [u8; 26] {
    let mut bytes = [1; 26];
    bytes[1..9].copy_from_slice(&epoch.to_be_bytes());
    bytes[9] = state;
    // Content-derived ETags must not repeat after an accidental delete and recovery.
    bytes[10..].copy_from_slice(&brew_common::AttemptId::new_v7().to_bytes());
    bytes
}

fn decode(bytes: &[u8]) -> BrewResult<(u64, u8)> {
    if bytes.len() != 26 || bytes[0] != 1 || !matches!(bytes[9], FREE | ACTIVE | INITIALIZING) {
        return Err(BrewError::corruption("invalid Ledger OWNER"));
    }
    let epoch = u64::from_be_bytes(bytes[1..9].try_into().unwrap());
    if epoch == 0 || epoch == u64::MAX {
        return Err(BrewError::corruption("invalid Ledger writer epoch"));
    }
    Ok((epoch, bytes[9]))
}

async fn publish(
    store: &dyn ObjectStore,
    previous: Option<&str>,
    epoch: u64,
    state: u8,
) -> BrewResult<String> {
    let mode = match previous {
        None => PutMode::Create,
        Some(tag) => PutMode::Update(UpdateVersion {
            e_tag: Some(tag.to_owned()),
            version: None,
        }),
    };
    let result = store
        .put_opts(
            &Path::from("OWNER"),
            encode(epoch, state).to_vec().into(),
            mode.into(),
        )
        .await
        .map_err(|e| match e {
            object_store::Error::Precondition { .. }
            | object_store::Error::AlreadyExists { .. } => {
                BrewError::already_exists("Ledger writer changed")
            }
            _ => io(e),
        })?;
    result
        .e_tag
        .ok_or_else(|| BrewError::io_error("missing Ledger owner version"))
}

impl Writer {
    pub(super) async fn claim(
        store: Arc<dyn ObjectStore>,
        lock: Option<FileLock>,
        create: bool,
        takeover: bool,
    ) -> BrewResult<(Self, EpochClaim)> {
        let mut previous = None;
        let mut reserved = 0;
        if !create && lock.is_none() {
            match store.get(&Path::from("OWNER")).await {
                Ok(obj) => {
                    let tag = obj
                        .meta
                        .e_tag
                        .clone()
                        .ok_or_else(|| BrewError::io_error("missing Ledger owner version"))?;
                    let (epoch, state) = decode(&obj.bytes().await.map_err(io)?)?;
                    if state == INITIALIZING || state == ACTIVE && !takeover {
                        return Err(BrewError::already_exists(
                            "Ledger writer is active or initializing",
                        ));
                    }
                    reserved = epoch;
                    previous = Some(tag);
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(io(e)),
            }
        }
        let current = if create {
            0
        } else {
            Admin::builder("db", store.clone())
                .build()
                .read_manifest(None)
                .await
                .map_err(io)?
                .ok_or_else(|| BrewError::corruption("missing Ledger manifest"))?
                .writer_epoch()
        };
        if current >= u64::MAX - 1 {
            return Err(BrewError::corruption("Ledger writer epoch exhausted"));
        }
        if let Some(lock) = lock {
            return Ok((
                Self::Local(Mutex::new(Some(lock))),
                EpochClaim::ExpectCurrent(current),
            ));
        }
        if !create && !takeover && (previous.is_none() || current != reserved) {
            return Err(BrewError::io_error(
                "missing or mismatched OWNER, stop previous writers and explicitly take over",
            ));
        }
        // A previous opener can stall after reserving an epoch and before
        // touching SlateDB. Never reuse that epoch even if its manifest is old.
        let epoch = current.max(reserved) + 1;
        if epoch == u64::MAX {
            return Err(BrewError::corruption("Ledger writer epoch exhausted"));
        }
        let tag = publish(
            store.as_ref(),
            previous.as_deref(),
            epoch,
            if create { INITIALIZING } else { ACTIVE },
        )
        .await?;
        Ok((
            Self::Remote { store, tag, epoch },
            EpochClaim::AssignIfGreater(epoch),
        ))
    }

    pub(super) async fn activate(&mut self) -> BrewResult<()> {
        if let Self::Remote { store, tag, epoch } = self {
            *tag = publish(store.as_ref(), Some(tag), *epoch, ACTIVE).await?;
        }
        Ok(())
    }

    pub(super) async fn verify(
        &self,
        metrics: &brew_ledger::metrics::LedgerMetrics,
    ) -> BrewResult<()> {
        if let Self::Remote { store, tag, .. } = self
            && store
                .head(&Path::from("OWNER"))
                .await
                .map_err(io)?
                .e_tag
                .as_ref()
                != Some(tag)
        {
            metrics.fenced();
            return Err(BrewError::io_error("Ledger writer fenced"));
        }
        Ok(())
    }

    pub(super) async fn release(&self) -> BrewResult<()> {
        match self {
            Self::Local(lock) => drop(
                lock.lock()
                    .map_err(|_| BrewError::internal("Ledger lock poisoned"))?
                    .take(),
            ),
            Self::Remote { store, tag, epoch } => {
                publish(store.as_ref(), Some(tag), *epoch, FREE).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_format_rejects_invalid_states_and_distinguishes_reuse() {
        let record = encode(1, ACTIVE);
        assert_eq!(decode(&record).unwrap(), (1, ACTIVE));
        assert_ne!(record, encode(1, ACTIVE));
        assert!(decode(&record[..25]).is_err());
        for invalid in [encode(0, FREE), encode(u64::MAX, ACTIVE), encode(7, 3)] {
            assert!(decode(&invalid).is_err());
        }
        let mut unknown = record;
        unknown[0] = 2;
        assert!(decode(&unknown).is_err());
    }
}
