use crate::{
    FileId, FileSystem, FsCapabilities, Object, ObjectMeta, conflict, probe_conditional_writes,
    range_len, validate,
};
use std::{collections::BTreeMap, io::ErrorKind, ops::Range, sync::RwLock, time::SystemTime};

#[derive(Debug)]
pub struct MemoryFileSystem(RwLock<BTreeMap<String, Object>>);
impl MemoryFileSystem {
    pub async fn new() -> std::io::Result<Self> {
        let store = Self(RwLock::default());
        probe_conditional_writes(&store).await?;
        Ok(store)
    }
    fn publish(&self, key: &str, mode: crate::Publish<'_>, data: &[u8]) -> std::io::Result<String> {
        validate(key)?;
        let bytes = data.to_vec();
        let mut map = self.0.write().unwrap();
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
        f(self.0.read().unwrap().get(key).ok_or(ErrorKind::NotFound)?)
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
        self.publish(k, crate::Publish::Overwrite, data)
    }
    async fn put_immutable(&self, k: &str, data: &[u8]) -> std::io::Result<String> {
        self.publish(k, crate::Publish::Create, data)
    }
    async fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> std::io::Result<String> {
        self.publish(k, crate::Publish::Update(v), data)
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> std::io::Result<Option<Object>> {
        self.with_object(k, |o| {
            Ok((Some(o.meta.version.as_str()) != v).then(|| o.clone()))
        })
    }
    async fn metadata(&self, k: &str) -> std::io::Result<ObjectMeta> {
        self.with_object(k, |o| Ok(o.meta.clone()))
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> std::io::Result<()> {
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
    async fn list(&self, dir: &str) -> std::io::Result<Vec<String>> {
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
    async fn delete(&self, k: &str) -> std::io::Result<()> {
        validate(k)?;
        self.0.write().unwrap().remove(k);
        Ok(())
    }
}
