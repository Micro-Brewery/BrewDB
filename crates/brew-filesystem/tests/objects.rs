use brew_filesystem::{FileId, LocalStore, MemoryStore, ObjectStore};
use std::io::ErrorKind;

fn exercise(s: &dyn ObjectStore) {
    let dir = FileId::new_v7().to_string();
    let key = format!("{dir}/object");
    let v = s.put_immutable(&key, b"original").unwrap();
    assert_eq!(
        s.put_immutable(&key, b"original").unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(s.ensure_immutable(&key, b"original").unwrap(), v);
    assert!(s.ensure_immutable(&key, b"conflict").is_err());
    let mut buf = [0; 3];
    s.read_range_into(&key, 1..4, &mut buf).unwrap();
    assert_eq!(&buf, b"rig");
    assert!(s.read_range_into(&key, 1..100, &mut [0; 99]).is_err());
    assert!(s.get_if_changed(&key, Some(&v)).unwrap().is_none());
    for invalid in ["*", &format!("{v}, {v}")] {
        assert!(s.compare_and_swap(&key, invalid, b"invalid").is_err());
    }
    let next = s.compare_and_swap(&key, &v, b"replacement").unwrap();
    assert_eq!(s.metadata(&key).unwrap().version, next);
    assert_eq!(
        s.get_if_changed(&key, Some(&v)).unwrap().unwrap().bytes,
        b"replacement"
    );
    assert_eq!(s.list(&dir).unwrap(), std::slice::from_ref(&key));
    s.delete(&key).unwrap();
    assert!(s.list(&dir).unwrap().is_empty());
    assert_eq!(s.get(&key).unwrap_err().kind(), ErrorKind::NotFound);
    for bad in ["", "/abs", "a/../b", "a//b", "a/.brew-fs/clock", "a/./b"] {
        assert_eq!(
            s.put_immutable(bad, b"invalid").unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

#[test]
fn memory_objects() {
    exercise(&MemoryStore::open().unwrap());
}

#[cfg(unix)]
#[test]
fn local_objects() {
    let root = std::env::temp_dir().join(FileId::new_v7().to_string());
    let s = LocalStore::open(&root).unwrap();
    exercise(&s);
    std::os::unix::fs::symlink(root.parent().unwrap(), root.join("alias")).unwrap();
    assert!(s.get("alias/file").is_err());
    assert!(s.list("").unwrap().is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "s3")]
#[test]
fn s3_objects() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let client = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(
            std::env::var("BREW_TEST_BUCKET").expect("set BREW_TEST_BUCKET to a disposable bucket"),
        )
        .build()
        .unwrap();
    exercise(&brew_filesystem::S3Store::open(client, rt.handle().clone()).unwrap());
}
