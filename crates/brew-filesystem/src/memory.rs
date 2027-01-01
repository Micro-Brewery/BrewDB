use crate::metrics::{KeyMetrics, Op};
use crate::{
    FileId, FileSystem, FsCapabilities, Object, ObjectMeta, conflict, probe_conditional_writes,
    range_len, validate,
};
use std::{collections::BTreeMap, io::ErrorKind, ops::Range, sync::RwLock, time::SystemTime};

#[derive(Debug)]
pub struct MemoryFileSystem {
    objects: RwLock<BTreeMap<String, Object>>,
    metrics: KeyMetrics,
}
impl MemoryFileSystem {
    /// Register completed key operations for this backend once per registry.
    /// Attach after startup probes and before sharing the mount.
    pub fn with_metrics(
        mut self,
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<Self> {
        self.metrics = KeyMetrics::register(registry, "memory", None)?;
        Ok(self)
    }

    pub async fn new() -> std::io::Result<Self> {
        let store = Self {
            objects: RwLock::default(),
            metrics: KeyMetrics::default(),
        };
        probe_conditional_writes(&store).await?;
        Ok(store)
    }
    fn publish(&self, key: &str, mode: crate::Publish<'_>, data: &[u8]) -> std::io::Result<String> {
        validate(key)?;
        let bytes = data.to_vec();
        let mut map = self.objects.write().unwrap();
        let current = map.get(key).map(|o| o.meta.version.as_str());
        let allowed = match mode {
            crate::Publish::Overwrite => true,
            crate::Publish::Create => current.is_none(),
            crate::Publish::Update(expected) => current == Some(expected),
        };
        if !allowed {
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
    fn with_object<T>(
        &self,
        key: &str,
        f: impl FnOnce(&Object) -> std::io::Result<T>,
    ) -> std::io::Result<T> {
        validate(key)?;
        f(self
            .objects
            .read()
            .unwrap()
            .get(key)
            .ok_or(ErrorKind::NotFound)?)
    }
}
#[async_trait::async_trait]
impl FileSystem for MemoryFileSystem {
    fn capabilities(&self) -> FsCapabilities {
        FsCapabilities::READ
            .union(FsCapabilities::RANGE_READ)
            .union(FsCapabilities::CONDITIONAL)
    }
    async fn overwrite(&self, k: &str, data: &[u8]) -> std::io::Result<String> {
        self.metrics
            .measure(Op::Overwrite, |_| data.len(), async {
                self.publish(k, crate::Publish::Overwrite, data)
            })
            .await
    }
    async fn put_immutable(&self, k: &str, data: &[u8]) -> std::io::Result<String> {
        self.metrics
            .measure(Op::Put, |_| data.len(), async {
                self.publish(k, crate::Publish::Create, data)
            })
            .await
    }
    async fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> std::io::Result<String> {
        self.metrics
            .measure(Op::Cas, |_| data.len(), async {
                self.publish(k, crate::Publish::Update(v), data)
            })
            .await
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> std::io::Result<Option<Object>> {
        self.metrics
            .measure(
                Op::Get,
                |o: &Option<Object>| o.as_ref().map_or(0, |o| o.bytes.len()),
                async {
                    self.with_object(k, |o| {
                        Ok((Some(o.meta.version.as_str()) != v).then(|| o.clone()))
                    })
                },
            )
            .await
    }
    async fn metadata(&self, k: &str) -> std::io::Result<ObjectMeta> {
        self.metrics
            .measure(Op::Head, |_| 0, async {
                self.with_object(k, |o| Ok(o.meta.clone()))
            })
            .await
    }
    async fn get_range(&self, k: &str, r: Range<u64>) -> std::io::Result<Object> {
        self.metrics
            .measure(Op::RangeRead, |o: &Object| o.bytes.len(), async {
                self.with_object(k, |o| {
                    let end = r.end.min(o.meta.size);
                    range_len(&(r.start..end))?;
                    Ok(Object {
                        meta: o.meta.clone(),
                        bytes: o.bytes[r.start as usize..end as usize].to_vec(),
                    })
                })
            })
            .await
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> std::io::Result<()> {
        let len = dst.len();
        self.metrics
            .measure(Op::RangeRead, |_| len, async {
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
            })
            .await
    }
    async fn list(&self, dir: &str) -> std::io::Result<Vec<String>> {
        self.metrics
            .measure(Op::List, |_| 0, async {
                let prefix = if dir.is_empty() {
                    String::new()
                } else {
                    validate(dir)?;
                    format!("{dir}/")
                };
                Ok(self
                    .objects
                    .read()
                    .unwrap()
                    .keys()
                    .filter(|k| k.starts_with(&prefix))
                    .cloned()
                    .collect())
            })
            .await
    }
    async fn delete(&self, k: &str) -> std::io::Result<()> {
        self.metrics
            .measure(Op::Delete, |_| 0, async {
                validate(k)?;
                self.objects.write().unwrap().remove(k);
                Ok(())
            })
            .await
    }
}
