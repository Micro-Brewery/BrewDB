//! Asynchronous S3 access. The caller polls futures on its network executor.
use crate::metrics::{KeyMetrics, Op};
use std::io::{Error, ErrorKind, Result};
use std::ops::Range;

use crate::{FsCapabilities, http::HttpMetrics};
use futures_util::TryStreamExt;
use object_store::{
    GetOptions, ObjectStore as _, ObjectStoreExt as _, PutMode, UpdateVersion, aws::AmazonS3,
    path::Path,
};

use crate::{FileSystem, Object, ObjectMeta, probe_conditional_writes};
use crate::{conflict, range_len, validate};

#[derive(Debug)]
pub struct S3FileSystem {
    metrics: KeyMetrics,
    client: AmazonS3,
    http: HttpMetrics,
}

fn convert(e: object_store::Error) -> Error {
    match e {
        object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. } => {
            conflict()
        }
        object_store::Error::NotFound { .. } => ErrorKind::NotFound.into(),
        _ => Error::other(e),
    }
}

fn path(key: &str) -> Result<Path> {
    validate(key)?;
    Path::parse(key).map_err(|e| Error::new(ErrorKind::InvalidInput, e))
}
// Reject wildcard and list syntax before handing a single version to HTTP.
fn check_version(v: &str) -> Result<()> {
    if v.trim().is_empty() || v.contains([',', '*']) {
        return Err(ErrorKind::InvalidInput.into());
    }
    Ok(())
}
fn tag(value: Option<String>) -> Result<String> {
    value
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "missing ETag"))
}
fn meta(m: object_store::ObjectMeta) -> Result<ObjectMeta> {
    Ok(ObjectMeta {
        version: tag(m.e_tag)?,
        modified: m.last_modified.into(),
        size: m.size,
    })
}

impl S3FileSystem {
    /// Register completed key operations for this backend once per registry.
    /// Attach after startup probes and before sharing the mount.
    pub fn with_metrics(
        mut self,
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<Self> {
        let http = self.http.clone();
        self.metrics =
            KeyMetrics::register(registry, "s3", Some(Box::new(move || http.attempts())))?;
        Ok(self)
    }

    /// Build one reusable client from the host's AWS environment.
    pub async fn from_env(bucket: &str) -> Result<Self> {
        let http = HttpMetrics::default();
        let client = object_store::aws::AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_http_connector(http.clone())
            .build()
            .map_err(convert)?;
        let fs = Self {
            client,
            http,
            metrics: KeyMetrics::default(),
        };
        probe_conditional_writes(&fs).await?;
        Ok(fs)
    }
    /// Includes probe and SDK retries, counted once per HTTP attempt.
    pub fn http_attempts(&self) -> u64 {
        self.http.attempts()
    }
    async fn range_response(&self, k: &str, r: Range<u64>) -> Result<object_store::GetResult> {
        range_len(&r)?;
        let opts = GetOptions {
            range: Some(r.into()),
            ..Default::default()
        };
        self.client.get_opts(&path(k)?, opts).await.map_err(convert)
    }
    async fn put(&self, k: &str, data: &[u8], mode: PutMode) -> Result<String> {
        let p = path(k)?;
        let res = self
            .client
            .put_opts(&p, data.to_vec().into(), mode.into())
            .await
            .map_err(convert)?;
        tag(res.e_tag)
    }
}
#[async_trait::async_trait]
impl FileSystem for S3FileSystem {
    fn capabilities(&self) -> FsCapabilities {
        FsCapabilities::READ
            .union(FsCapabilities::RANGE_READ)
            .union(FsCapabilities::CONDITIONAL)
    }

    async fn overwrite(&self, k: &str, data: &[u8]) -> Result<String> {
        self.metrics
            .measure(Op::Overwrite, |_| data.len(), async {
                self.put(k, data, PutMode::Overwrite).await
            })
            .await
    }
    async fn put_immutable(&self, k: &str, data: &[u8]) -> Result<String> {
        self.metrics
            .measure(Op::Put, |_| data.len(), async {
                self.put(k, data, PutMode::Create).await
            })
            .await
    }
    async fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> Result<String> {
        self.metrics
            .measure(Op::Cas, |_| data.len(), async {
                check_version(v)?;
                self.put(
                    k,
                    data,
                    PutMode::Update(UpdateVersion {
                        e_tag: Some(v.to_owned()),
                        version: None,
                    }),
                )
                .await
            })
            .await
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        self.metrics
            .measure(
                Op::Get,
                |o: &Option<Object>| o.as_ref().map_or(0, |o| o.bytes.len()),
                async {
                    if let Some(v) = v {
                        check_version(v)?;
                    }
                    let opts = GetOptions {
                        if_none_match: v.map(str::to_owned),
                        ..Default::default()
                    };
                    match self.client.get_opts(&path(k)?, opts).await {
                        Err(object_store::Error::NotModified { .. }) if v.is_some() => Ok(None),
                        Err(e) => Err(convert(e)),
                        Ok(obj) => {
                            let meta = meta(obj.meta.clone())?;
                            let bytes = obj.bytes().await.map_err(convert)?.to_vec();
                            if bytes.len() as u64 != meta.size {
                                return Err(ErrorKind::UnexpectedEof.into());
                            }
                            Ok(Some(Object { meta, bytes }))
                        }
                    }
                },
            )
            .await
    }
    async fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.metrics
            .measure(Op::Head, |_| 0, async {
                meta(self.client.head(&path(k)?).await.map_err(convert)?)
            })
            .await
    }
    async fn get_range(&self, k: &str, r: Range<u64>) -> Result<Object> {
        self.metrics
            .measure(Op::RangeRead, |o: &Object| o.bytes.len(), async {
                let response = self.range_response(k, r.clone()).await?;
                let meta = meta(response.meta.clone())?;
                let expected = r.start..r.end.min(meta.size);
                if response.range != expected {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                let bytes = response.bytes().await.map_err(convert)?.to_vec();
                if bytes.len() != range_len(&expected)? {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                Ok(Object { meta, bytes })
            })
            .await
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> Result<()> {
        let len = dst.len();
        self.metrics
            .measure(Op::RangeRead, |_| len, async {
                if range_len(&r)? != dst.len() {
                    return Err(ErrorKind::InvalidInput.into());
                }
                let response = self.range_response(k, r.clone()).await?;
                if response.range != r {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                let mut chunks = response.into_stream();
                let mut remaining = dst;
                while let Some(chunk) = chunks.try_next().await.map_err(convert)? {
                    let (out, tail) = remaining
                        .split_at_mut_checked(chunk.len())
                        .ok_or(ErrorKind::InvalidData)?;
                    out.copy_from_slice(&chunk);
                    remaining = tail;
                }
                if !remaining.is_empty() {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                Ok(())
            })
            .await
    }
    async fn list(&self, dir: &str) -> Result<Vec<String>> {
        Ok(self
            .list_with_metadata(dir)
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect())
    }
    async fn list_with_metadata(&self, dir: &str) -> Result<Vec<(String, ObjectMeta)>> {
        self.metrics
            .measure(Op::List, |_| 0, async {
                let prefix = if dir.is_empty() {
                    None
                } else {
                    Some(path(dir)?)
                };
                let mut entries: Vec<_> = self
                    .client
                    .list(prefix.as_ref())
                    .map_err(convert)
                    .and_then(|m| async move { Ok((m.location.to_string(), meta(m)?)) })
                    .try_collect()
                    .await?;
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                Ok(entries)
            })
            .await
    }
    async fn delete(&self, k: &str) -> Result<()> {
        self.metrics
            .measure(Op::Delete, |_| 0, async {
                self.client.delete(&path(k)?).await.map_err(convert)
            })
            .await
    }
}
