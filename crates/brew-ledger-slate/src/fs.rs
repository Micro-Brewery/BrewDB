//! Private ObjectStore boundary for SlateDB. Paths seen by SlateDB are relative
//! to one ledger, including paths returned by list.
use std::{fmt, io, sync::Arc};

use brew_filesystem::{FileSystem, FsCapabilities};
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    CopyOptions, Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result, UploadPart, path::Path,
};
use slatedb::bytes::Bytes;

#[derive(Clone)]
pub(super) struct SlateFileSystem {
    fs: Arc<dyn FileSystem>,
    prefix: Arc<str>,
}

impl fmt::Display for SlateFileSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BrewDB FileSystem")
    }
}

impl fmt::Debug for SlateFileSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

fn unsupported(msg: &'static str) -> Error {
    Error::NotSupported { source: msg.into() }
}

fn generic(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic {
        store: "BrewDB",
        source: e.into(),
    }
}

fn convert(path: &Path, e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::NotFound => Error::NotFound {
            path: path.to_string(),
            source: e.into(),
        },
        io::ErrorKind::AlreadyExists => Error::AlreadyExists {
            path: path.to_string(),
            source: e.into(),
        },
        io::ErrorKind::Unsupported => Error::NotSupported { source: e.into() },
        io::ErrorKind::PermissionDenied => Error::PermissionDenied {
            path: path.to_string(),
            source: e.into(),
        },
        _ => generic(e),
    }
}

fn meta(location: Path, m: brew_filesystem::ObjectMeta) -> ObjectMeta {
    ObjectMeta {
        location,
        last_modified: m.modified.into(),
        size: m.size,
        e_tag: Some(m.version),
        version: None,
    }
}

impl SlateFileSystem {
    pub(super) fn new(fs: Arc<dyn FileSystem>, prefix: &str) -> io::Result<Self> {
        if prefix.is_empty()
            || prefix.contains([':', '\\', '?', '#'])
            || prefix
                .split('/')
                .any(|p| matches!(p, "" | "." | ".." | ".brew-fs"))
            || Path::parse(prefix).is_err()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if !fs.capabilities().contains(
            FsCapabilities::CONDITIONAL
                .union(FsCapabilities::READ)
                .union(FsCapabilities::RANGE_READ),
        ) {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(Self {
            fs,
            prefix: prefix.into(),
        })
    }

    fn key(&self, path: &Path) -> String {
        format!("{}/{path}", self.prefix)
    }

    // LocalFileSystem performs blocking fsync and locking inside its futures.
    async fn run<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        if self.fs.capabilities().contains(FsCapabilities::BLOCKING) {
            let handle = tokio::runtime::Handle::current();
            tokio::task::spawn_blocking(move || handle.block_on(work))
                .await
                .map_err(generic)?
        } else {
            work.await
        }
    }

    async fn read(&self, path: Path, opts: GetOptions) -> Result<GetResult> {
        if opts.version.is_some() {
            return Err(unsupported("versioned reads"));
        }
        let key = self.key(&path);
        let err = |e| convert(&path, e);
        let (m, mut bytes) = if opts.head {
            (self.fs.metadata(&key).await.map_err(err)?, Bytes::new())
        } else {
            let object = match &opts.range {
                Some(GetRange::Bounded(r)) => self.fs.get_range(&key, r.clone()).await,
                _ => self.fs.get(&key).await,
            }
            .map_err(err)?;
            (object.meta, Bytes::from(object.bytes))
        };
        let meta = meta(path.clone(), m);
        opts.check_preconditions(&meta)?;
        let range = match &opts.range {
            None => 0..meta.size,
            Some(range) => range.as_range(meta.size).map_err(generic)?,
        };
        if !opts.head {
            // Offset and suffix reads need the full size to resolve their bounds.
            if matches!(opts.range, Some(GetRange::Offset(_) | GetRange::Suffix(_))) {
                if bytes.len() as u64 != meta.size {
                    return Err(generic("inconsistent object size"));
                }
                bytes = bytes.slice(range.start as usize..range.end as usize);
            }
            if bytes.len() as u64 != range.end - range.start {
                return Err(generic("inconsistent range length"));
            }
        }
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlateFileSystem {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if !opts.attributes.is_empty() {
            return Err(unsupported("object attributes"));
        }
        let key = self.key(path);
        let fs = self.fs.clone();
        let path = path.clone();
        self.run(async move {
            let bytes: Bytes = payload.into();
            let tag = match opts.mode {
                PutMode::Create => fs.put_immutable(&key, &bytes).await,
                PutMode::Overwrite => fs.overwrite(&key, &bytes).await,
                PutMode::Update(v) => {
                    if v.version.is_some() {
                        return Err(unsupported("versioned updates"));
                    }
                    let expected = v.e_tag.ok_or_else(|| unsupported("updates without ETag"))?;
                    match fs.compare_and_swap(&key, &expected, &bytes).await {
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::AlreadyExists | io::ErrorKind::NotFound
                            ) =>
                        {
                            return Err(Error::Precondition {
                                path: path.to_string(),
                                source: e.into(),
                            });
                        }
                        result => result,
                    }
                }
            }
            .map_err(|e| convert(&path, e))?;
            Ok(PutResult {
                e_tag: Some(tag),
                version: None,
                extensions: Default::default(),
            })
        })
        .await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        if !opts.attributes.is_empty() {
            return Err(unsupported("object attributes"));
        }
        Ok(Box::new(Upload {
            store: self.clone(),
            path: path.clone(),
            parts: Vec::new(),
        }))
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let store = self.clone();
        let path = path.clone();
        self.run(async move { store.read(path, opts).await }).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.clone();
        locations
            .and_then(move |path| {
                let key = store.key(&path);
                let fs = store.fs.clone();
                let store = store.clone();
                async move {
                    store
                        .run(async move {
                            match fs.delete(&key).await {
                                Ok(()) => Ok(path),
                                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(path),
                                Err(e) => Err(convert(&path, e)),
                            }
                        })
                        .await
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let store = self.clone();
        let prefix = prefix.cloned().unwrap_or_default();
        stream::once(async move {
            let dir = if prefix.as_ref().is_empty() {
                store.prefix.to_string()
            } else {
                store.key(&prefix)
            };
            let fs = store.fs.clone();
            let root = format!("{}/", store.prefix);
            store
                .run(async move {
                    let mut entries = Vec::new();
                    let keys = fs
                        .list_with_metadata(&dir)
                        .await
                        .map_err(|e| convert(&prefix, e))?;
                    for (key, m) in keys {
                        let relative = key
                            .strip_prefix(&root)
                            .ok_or_else(|| generic("listing escaped ledger root"))?;
                        let path = Path::parse(relative)?;
                        if path.as_ref() != relative
                            || path == prefix
                            || !path.prefix_matches(&prefix)
                        {
                            return Err(generic("listing escaped requested directory"));
                        }
                        entries.push(meta(path, m));
                    }
                    Ok(stream::iter(entries.into_iter().map(Ok)))
                })
                .await
        })
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(unsupported("delimiter listing"))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(unsupported("copy"))
    }
}

// SlateDB's SST BufWriter switches to multipart for large tables. FileSystem
// only publishes complete objects, so retain parts until the single publication.
#[derive(Debug)]
struct Upload {
    store: SlateFileSystem,
    path: Path,
    parts: Vec<PutPayload>,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        self.parts.push(payload);
        Box::pin(async { Ok(()) })
    }
    async fn complete(&mut self) -> Result<PutResult> {
        let payload = std::mem::take(&mut self.parts)
            .into_iter()
            .flatten()
            .collect();
        self.store
            .put_opts(&self.path, payload, PutMode::Overwrite.into())
            .await
    }
    async fn abort(&mut self) -> Result<()> {
        self.parts.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_filesystem::MemoryFileSystem;
    use object_store::ObjectStoreExt;

    #[test]
    fn prefix_conditions_ranges_and_multipart() {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let fs = Arc::new(MemoryFileSystem::new().await.unwrap());
                for invalid in [
                    "",
                    "/root",
                    "root/",
                    "root//db",
                    "x/../db",
                    "x/.brew-fs",
                    "s3://bucket",
                ] {
                    assert!(SlateFileSystem::new(fs.clone(), invalid).is_err());
                }
                fs.put_immutable("ledger2/db/data", b"sibling")
                    .await
                    .unwrap();
                let store = SlateFileSystem::new(fs.clone(), "ledger").unwrap();
                let path = Path::from("db/data");
                let put = store
                    .put_opts(&path, "first".into(), PutMode::Create.into())
                    .await
                    .unwrap();
                assert!(matches!(
                    store
                        .put_opts(&path, "again".into(), PutMode::Create.into())
                        .await,
                    Err(Error::AlreadyExists { .. })
                ));
                let update = PutMode::Update(put.into());
                let next = store
                    .put_opts(&path, "second".into(), update.clone().into())
                    .await
                    .unwrap();
                assert!(matches!(
                    store.put_opts(&path, "stale".into(), update.into()).await,
                    Err(Error::Precondition { .. })
                ));
                assert!(matches!(
                    store
                        .get_opts(
                            &path,
                            GetOptions {
                                if_none_match: next.e_tag,
                                ..Default::default()
                            }
                        )
                        .await,
                    Err(Error::NotModified { .. })
                ));
                assert_eq!(store.get_range(&path, 1..100).await.unwrap(), "econd");
                let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
                assert_eq!(objects.len(), 1);
                assert_eq!(objects[0].location, path);
                let mut aborted = store.put_multipart(&path).await.unwrap();
                aborted.put_part("garbage".into()).await.unwrap();
                aborted.abort().await.unwrap();
                let mut upload = store.put_multipart(&path).await.unwrap();
                upload.put_part("par".into()).await.unwrap();
                upload.put_part("ts".into()).await.unwrap();
                assert_eq!(
                    store.get(&path).await.unwrap().bytes().await.unwrap(),
                    "second"
                );
                upload.complete().await.unwrap();
                assert_eq!(
                    store.get(&path).await.unwrap().bytes().await.unwrap(),
                    "parts"
                );
                store.delete(&path).await.unwrap();
                assert!(matches!(
                    store.head(&path).await,
                    Err(Error::NotFound { .. })
                ));
                assert_eq!(fs.get("ledger2/db/data").await.unwrap().bytes, b"sibling");
            });
    }
}

#[cfg(test)]
mod gc;
