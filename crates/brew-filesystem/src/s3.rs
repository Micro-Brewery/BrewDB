//! Synchronous I/O-thread adapter. The host owns the async runtime and credentials.
use std::io::{Error, ErrorKind, Result};
use std::ops::Range;

use futures_util::TryStreamExt;
use object_store::{
    GetOptions, ObjectStore as _, PutMode, UpdateVersion, aws::AmazonS3, path::Path,
};
use tokio::runtime::Handle;

use crate::store::{conflict, range_len, validate};
use crate::{Object, ObjectMeta, ObjectStore, probe_conditional_writes};

#[derive(Debug)]
pub struct S3Store {
    client: AmazonS3,
    runtime: Handle,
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

impl S3Store {
    /// Use from blocking I/O threads with a live multi-thread runtime.
    pub fn open(client: AmazonS3, runtime: Handle) -> Result<Self> {
        if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "S3 requires a multi-thread runtime",
            ));
        }
        let store = Self { client, runtime };
        probe_conditional_writes(&store)?;
        Ok(store)
    }
    fn run<T>(&self, op: impl Future<Output = Result<T>>) -> Result<T> {
        if Handle::try_current().is_ok() {
            return Err(Error::new(
                ErrorKind::WouldBlock,
                "S3 operations require a blocking I/O thread",
            ));
        }
        self.runtime.block_on(op)
    }
    fn put(&self, k: &str, data: &[u8], mode: PutMode) -> Result<String> {
        self.run(async {
            let p = path(k)?;
            let res = self
                .client
                .put_opts(&p, data.to_vec().into(), mode.into())
                .await
                .map_err(convert)?;
            tag(res.e_tag)
        })
    }
}
impl ObjectStore for S3Store {
    fn put_immutable(&self, k: &str, data: &[u8]) -> Result<String> {
        self.put(k, data, PutMode::Create)
    }
    fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> Result<String> {
        check_version(v)?;
        self.put(
            k,
            data,
            PutMode::Update(UpdateVersion {
                e_tag: Some(v.to_owned()),
                version: None,
            }),
        )
    }
    fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        self.run(async {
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
        })
    }
    fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.run(async { meta(self.client.head(&path(k)?).await.map_err(convert)?) })
    }
    fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> Result<()> {
        if range_len(&r)? != dst.len() {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.run(async {
            let bytes = self.client.get_range(&path(k)?, r).await.map_err(convert)?;
            if bytes.len() != dst.len() {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            dst.copy_from_slice(&bytes);
            Ok(())
        })
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        self.run(async {
            let prefix = if dir.is_empty() {
                None
            } else {
                Some(path(dir)?)
            };
            let mut keys: Vec<String> = self
                .client
                .list(prefix.as_ref())
                .map_ok(|m| m.location.to_string())
                .try_collect()
                .await
                .map_err(convert)?;
            keys.sort();
            Ok(keys)
        })
    }
    fn delete(&self, k: &str) -> Result<()> {
        self.run(async { self.client.delete(&path(k)?).await.map_err(convert) })
    }
}
