use brew_common::{MetricValue, MetricsRegistry};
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
        let mut registry = MetricsRegistry::new();
        let fs = brew_filesystem::S3FileSystem::from_env(&bucket)
            .await
            .unwrap();
        let fs = fs.with_metrics(&mut registry).unwrap();
        let before = fs.http_attempts();
        assert!(before > 0);
        check_metrics(&fs, &registry, "s3").await;
        let snapshot = registry.collect().unwrap();
        let http = snapshot
            .samples
            .iter()
            .find(|s| s.descriptor.name == "filesystem.http.attempts")
            .unwrap();
        assert_eq!(http.value, MetricValue::Counter(fs.http_attempts()));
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

async fn check_metrics(fs: &dyn FileSystem, registry: &MetricsRegistry, backend: &str) {
    let key = FileId::new_v7().to_string();
    let version = fs.put_immutable(&key, b"abc").await.unwrap();
    assert!(fs.put_immutable(&key, b"failed").await.is_err());
    assert!(
        fs.get_if_changed(&key, Some(&version))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(fs.get(&key).await.unwrap().bytes, b"abc");
    assert_eq!(fs.get_range(&key, 1..8).await.unwrap().bytes, b"bc");
    assert!(fs.read_range_into(&key, 1..8, &mut [0; 7]).await.is_err());
    drop(fs.get(&key)); // Not polled.
    fs.delete(&key).await.unwrap();
    let samples = registry.collect().unwrap().samples;
    let count = |name: &str, op: Option<&str>| {
        let sample = samples
            .iter()
            .find(|s| {
                let d = &s.descriptor;
                d.name == name
                    && d.labels.contains(&("backend", backend))
                    && d.labels
                        .iter()
                        .find(|(k, _)| *k == "operation")
                        .map(|p| p.1)
                        == op
            })
            .unwrap();
        match &sample.value {
            MetricValue::Counter(c) => *c,
            MetricValue::Histogram(h) => h.count(),
            _ => panic!(),
        }
    };
    for (op, n, errors) in [
        ("get", 2, 0),
        ("range_read", 2, 1),
        ("put", 2, 1),
        ("delete", 1, 0),
    ] {
        assert_eq!(count("filesystem.operations", Some(op)), n);
        assert_eq!(count("filesystem.duration", Some(op)), n);
        assert_eq!(count("filesystem.errors", Some(op)), errors);
    }
    assert_eq!(count("filesystem.read_bytes", None), 5);
    assert_eq!(count("filesystem.write_bytes", None), 3);
}

#[test]
fn mount_metrics() {
    futures_executor::block_on(async {
        let mut registry = MetricsRegistry::new();
        let memory = MemoryFileSystem::new()
            .await
            .unwrap()
            .with_metrics(&mut registry)
            .unwrap();
        check_metrics(&memory, &registry, "memory").await;
        let len = registry.descriptors().count();
        assert!(
            MemoryFileSystem::new()
                .await
                .unwrap()
                .with_metrics(&mut registry)
                .is_err()
        );
        assert_eq!(len, registry.descriptors().count());
        #[cfg(unix)]
        {
            let root = std::env::temp_dir().join(FileId::new_v7().to_string());
            let local = LocalFileSystem::at(&root)
                .await
                .unwrap()
                .with_metrics(&mut registry)
                .unwrap();
            check_metrics(&local, &registry, "local").await;
            std::fs::remove_dir_all(root).unwrap();
        }
        drop(memory);
        assert!(registry.collect().unwrap().samples.is_empty());
    });
}
