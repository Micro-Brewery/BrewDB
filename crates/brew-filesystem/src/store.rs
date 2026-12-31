//! Conditional object access. Call blocking operations from I/O threads.
//! Keys are relative to one root. Versions are opaque and scoped to a key.
use crate::FileId;
use std::collections::BTreeMap;
use std::io::{Error, ErrorKind, Result};
use std::ops::Range;
use std::sync::RwLock;
use std::time::SystemTime;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub version: String,
    pub modified: SystemTime,
    pub size: u64,
}

#[derive(Debug, Clone)]
pub struct Object {
    pub meta: ObjectMeta,
    pub bytes: Vec<u8>,
}

/// A conditional conflict is AlreadyExists. Other write errors may have landed.
/// Resolve uncertain mutable writes at the catalog layer using the original attempt.
pub trait ObjectStore: Send + Sync {
    fn put_immutable(&self, key: &str, data: &[u8]) -> Result<String>;
    fn compare_and_swap(&self, key: &str, version: &str, data: &[u8]) -> Result<String>;
    /// None corresponds to HTTP 304. Missing keys return NotFound.
    fn get_if_changed(&self, key: &str, version: Option<&str>) -> Result<Option<Object>>;
    fn get(&self, key: &str) -> Result<Object> {
        self.get_if_changed(key, None)?
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "unexpected unconditional 304"))
    }
    fn metadata(&self, key: &str) -> Result<ObjectMeta>;
    /// Exact, nonempty, half-open range. Short reads fail.
    fn read_range_into(&self, key: &str, range: Range<u64>, dst: &mut [u8]) -> Result<()>;
    /// List descendants of a directory, with the empty directory denoting the root.
    fn list(&self, dir: &str) -> Result<Vec<String>>;
    fn delete(&self, key: &str) -> Result<()>;

    /// Immutable retries may only accept the exact same bytes. Local read-back
    /// passes the durability barrier even if an earlier link lost its reply.
    fn ensure_immutable(&self, key: &str, data: &[u8]) -> Result<String> {
        self.put_immutable(key, data)
            .or_else(|error| match self.get(key) {
                Ok(obj) if obj.bytes == data => Ok(obj.meta.version),
                _ => Err(error),
            })
    }
}

pub(super) fn validate(key: &str) -> Result<()> {
    if key.contains(['\\', '\0', ':'])
        || key
            .split('/')
            .any(|part| matches!(part, "" | "." | ".." | ".brew-fs"))
    {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "invalid relative object key",
        ));
    }
    Ok(())
}
pub(super) fn range_len(r: &Range<u64>) -> Result<usize> {
    r.end
        .checked_sub(r.start)
        .filter(|v| *v > 0)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "invalid object range"))
}
pub(super) fn conflict() -> Error {
    Error::new(ErrorKind::AlreadyExists, "object condition failed")
}

/// Verify both conditions and their effects on a disposable key before use.
pub fn probe_conditional_writes(store: &dyn ObjectStore) -> Result<()> {
    let key = format!(".probe-{}", FileId::new_v7());
    let invalid = || Error::new(ErrorKind::Unsupported, "conditional write probe failed");
    let rejected = |result: Result<String>| match result {
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(invalid()),
    };
    let first = store.ensure_immutable(&key, b"first")?;
    let result = (|| {
        rejected(store.put_immutable(&key, b"duplicate"))?;
        let read = store.get(&key)?;
        if read.meta.version != first || read.bytes != b"first" {
            return Err(invalid());
        }
        let next = match store.compare_and_swap(&key, &first, b"second") {
            Ok(v) => v,
            Err(e) if e.kind() != ErrorKind::AlreadyExists => {
                let seen = store.get(&key)?;
                if seen.bytes == b"second" {
                    seen.meta.version
                } else if seen.meta.version == first {
                    store.compare_and_swap(&key, &first, b"second")?
                } else {
                    return Err(e);
                }
            }
            Err(e) => return Err(e),
        };
        if next == first {
            return Err(invalid());
        }
        rejected(store.compare_and_swap(&key, &first, b"stale"))?;
        let read = store.get(&key)?;
        if read.meta.version != next || read.bytes != b"second" {
            return Err(invalid());
        }
        Ok(())
    })();
    let cleanup = store.delete(&key);
    result.and(cleanup)
}

#[derive(Debug)]
pub struct MemoryStore(RwLock<BTreeMap<String, Object>>);
impl MemoryStore {
    pub fn open() -> Result<Self> {
        let store = Self(RwLock::default());
        probe_conditional_writes(&store)?;
        Ok(store)
    }
    fn publish(&self, key: &str, expected: Option<&str>, data: &[u8]) -> Result<String> {
        validate(key)?;
        let bytes = data.to_vec();
        let mut map = self.0.write().unwrap();
        if map.get(key).map(|o| o.meta.version.as_str()) != expected {
            return Err(conflict());
        }
        let version = FileId::new_v7().to_string();
        let meta = ObjectMeta {
            version: version.clone(),
            modified: SystemTime::now(),
            size: bytes.len() as u64,
        };
        map.insert(key.to_owned(), Object { meta, bytes });
        Ok(version)
    }
    fn with_object<T>(&self, key: &str, f: impl FnOnce(&Object) -> Result<T>) -> Result<T> {
        validate(key)?;
        f(self.0.read().unwrap().get(key).ok_or(ErrorKind::NotFound)?)
    }
}
impl ObjectStore for MemoryStore {
    fn put_immutable(&self, k: &str, data: &[u8]) -> Result<String> {
        self.publish(k, None, data)
    }
    fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> Result<String> {
        self.publish(k, Some(v), data)
    }
    fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        self.with_object(k, |o| {
            Ok((Some(o.meta.version.as_str()) != v).then(|| o.clone()))
        })
    }
    fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.with_object(k, |o| Ok(o.meta.clone()))
    }
    fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> Result<()> {
        if range_len(&r)? != dst.len() {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.with_object(k, |o| {
            if r.end > o.meta.size {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            dst.copy_from_slice(&o.bytes[r.start as usize..r.end as usize]);
            Ok(())
        })
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        let prefix = if dir.is_empty() {
            String::new()
        } else {
            validate(dir)?;
            format!("{dir}/")
        };
        Ok(self
            .0
            .read()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect())
    }
    fn delete(&self, k: &str) -> Result<()> {
        validate(k)?;
        self.0.write().unwrap().remove(k);
        Ok(())
    }
}
