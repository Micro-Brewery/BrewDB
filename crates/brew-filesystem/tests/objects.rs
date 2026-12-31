use brew_filesystem::{FileId, FileSystem, LocalFileSystem, MemoryFileSystem};
use std::io::ErrorKind;

async fn exercise(s: &dyn FileSystem) {
    let dir = FileId::new_v7().to_string();
    let key = format!("{dir}/object");
    let v = s.put_immutable(&key, b"original").await.unwrap();
    assert_eq!(
        s.rename(&key, "moved").await.unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    assert_eq!(
        s.put_immutable(&key, b"original").await.unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(s.ensure_immutable(&key, b"original").await.unwrap(), v);
    assert!(s.ensure_immutable(&key, b"conflict").await.is_err());
    let mut buf = [0; 3];
    s.read_range_into(&key, 1..4, &mut buf).await.unwrap();
    assert_eq!(&buf, b"rig");
    let partial = s.get_range(&key, 1..100).await.unwrap();
    assert_eq!(partial.bytes, b"riginal");
    assert_eq!(partial.meta.size, 8);
    assert_eq!(partial.meta.version, v);
    assert!(s.read_range_into(&key, 1..100, &mut [0; 99]).await.is_err());
    assert!(s.get_if_changed(&key, Some(&v)).await.unwrap().is_none());
    for invalid in ["*", &format!("{v}, {v}")] {
        assert!(s.compare_and_swap(&key, invalid, b"invalid").await.is_err());
    }
    let next = s.compare_and_swap(&key, &v, b"replacement").await.unwrap();
    assert_eq!(s.metadata(&key).await.unwrap().version, next);
    assert_eq!(
        s.get_if_changed(&key, Some(&v))
            .await
            .unwrap()
            .unwrap()
            .bytes,
        b"replacement"
    );
    assert_eq!(s.list(&dir).await.unwrap(), std::slice::from_ref(&key));
    s.delete(&key).await.unwrap();
    assert!(s.list(&dir).await.unwrap().is_empty());
    assert_eq!(s.get(&key).await.unwrap_err().kind(), ErrorKind::NotFound);
    s.overwrite(&key, b"one").await.unwrap();
    let version = s.overwrite(&key, b"two").await.unwrap();
    let object = s.get(&key).await.unwrap();
    assert_eq!(object.bytes, b"two");
    assert_eq!(object.meta.version, version);
    let entries = s.list_with_metadata(&dir).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, key);
    assert_eq!(entries[0].1.version, version);
    assert_eq!(entries[0].1.size, object.meta.size);
    s.delete(&key).await.unwrap();
    for bad in ["", "/abs", "a/../b", "a//b", "a/.brew-fs/clock", "a/./b"] {
        assert_eq!(
            s.put_immutable(bad, b"invalid").await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

#[test]
fn memory_objects() {
    futures_executor::block_on(async { exercise(&MemoryFileSystem::new().await.unwrap()).await });
}

#[cfg(unix)]
#[test]
fn local_objects() {
    futures_executor::block_on(async {
        let root = std::env::temp_dir().join(FileId::new_v7().to_string());
        let s = LocalFileSystem::at(format!("file://{}", root.display()))
            .await
            .unwrap();
        assert!(
            s.open(
                "outside",
                brew_filesystem::FileOpenOptions::immutable_read(
                    brew_filesystem::FileIdentity::new(
                        brew_common::DatabaseId::new_v7(),
                        FileId::new_v7(),
                        1
                    )
                )
            )
            .is_err()
        );
        exercise(&s).await;
        std::os::unix::fs::symlink(root.parent().unwrap(), root.join("alias")).unwrap();
        assert!(s.get("alias/file").await.is_err());
        assert!(s.list("").await.unwrap().is_empty());
        std::fs::remove_dir_all(root).unwrap();
    });
}

#[cfg(feature = "s3")]
#[test]
fn s3_objects() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let bucket =
            std::env::var("BREW_TEST_BUCKET").expect("set BREW_TEST_BUCKET to a disposable bucket");
        let fs = brew_filesystem::S3FileSystem::from_env(&bucket)
            .await
            .unwrap();
        let before = fs.http_attempts();
        assert!(before > 0);
        exercise(&fs).await;
        assert!(fs.http_attempts() > before);
    });
}

#[test]
fn scoped_mounts_and_capabilities() {
    use brew_filesystem::{FileSystemRegistry, FsCapabilities};
    use std::sync::Arc;
    futures_executor::block_on(async {
        let mut mounts = FileSystemRegistry::default();
        let a: Arc<dyn FileSystem> = Arc::new(MemoryFileSystem::new().await.unwrap());
        let b: Arc<dyn FileSystem> = Arc::new(MemoryFileSystem::new().await.unwrap());
        mounts.register("a", "mem://bucket/", a.clone()).unwrap();
        mounts.register("a", "mem://bucket/sub", b.clone()).unwrap();
        mounts.register("b", "mem://bucket", b.clone()).unwrap();
        assert!(mounts.register("a", "mem://bucket", b.clone()).is_err());
        let (fs, key) = mounts.resolve("a", "mem://bucket/submarine/k").unwrap();
        assert_eq!(key, "submarine/k");
        assert!(Arc::ptr_eq(&fs, &a));
        assert!(fs.capabilities().contains(FsCapabilities::CONDITIONAL));
        assert!(!fs.capabilities().contains(FsCapabilities::DIRECT_IO));
        fs.put_immutable(key, b"private").await.unwrap();
        let (other, k) = mounts.resolve("b", "mem://bucket/submarine/k").unwrap();
        assert_eq!(other.get(k).await.unwrap_err().kind(), ErrorKind::NotFound);
        let (fs, k) = mounts.resolve("a", "mem://bucket/sub/k").unwrap();
        assert!(Arc::ptr_eq(&fs, &b));
        assert_eq!(k, "k");
        assert!(mounts.resolve("unknown", "mem://bucket/k").is_err());
        for bad in [
            "mem://bucket/../k",
            "mem://bucket2/k",
            "mem://bucket/k?token=x",
            "mem://bucket//k",
        ] {
            assert!(mounts.resolve("a", bad).is_err())
        }
    });
}
