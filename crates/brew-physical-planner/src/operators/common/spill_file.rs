//! The last file handle owns cleanup, including when a query stops before
//! the first read. Consumers never reopen or delete a path.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Seek, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{Error, Result, metrics::Counters};

/// Keep the same counters when handing a file from writer to reader.
/// Count below both buffers, where short transfers and read-ahead are visible.
#[derive(Debug)]
pub(crate) struct SpillFile<T = File> {
    inner: T,
    counters: Option<Arc<Counters>>,
}

impl<T> SpillFile<T> {
    pub(crate) fn new(inner: T, counters: Option<Arc<Counters>>) -> Self {
        Self { inner, counters }
    }

    fn record_read(&self, bytes: usize) {
        if bytes != 0
            && let Some(counters) = &self.counters
        {
            counters.read_back(bytes as u64);
        }
    }
}

impl<T: Read> Read for SpillFile<T> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(bytes)?;
        self.record_read(n);
        Ok(n)
    }
}

impl SpillFile {
    pub(crate) fn rewind(&mut self) -> io::Result<()> {
        self.inner.rewind()
    }

    #[cfg(test)]
    pub(crate) fn set_len(&self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }

    /// Sort readers share a handle but always supply their own offset. Count
    /// each returned prefix even if the rest of the block fails to arrive.
    pub(crate) fn read_exact_at(&self, mut bytes: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !bytes.is_empty() {
            #[cfg(unix)]
            let result = std::os::unix::fs::FileExt::read_at(&self.inner, bytes, offset);
            #[cfg(windows)]
            let result = std::os::windows::fs::FileExt::seek_read(&self.inner, bytes, offset);
            let n = match result {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            self.record_read(n);
            offset += n as u64;
            bytes = &mut bytes[n..];
        }
        Ok(())
    }
}

impl<W: Write> Write for SpillFile<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(bytes)?;
        if written != 0
            && let Some(counters) = &self.counters
        {
            counters.spilled(written as u64);
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub(crate) fn create(tag: &str, counters: Option<Arc<Counters>>) -> Result<BufWriter<SpillFile>> {
    let dir = std::env::temp_dir();
    let file = create_in(&dir, tag).map_err(|e| {
        Error::io(format!("could not create a spill file for {tag} in {}: {e}", dir.display()))
    })?;
    Ok(BufWriter::with_capacity(1 << 20, SpillFile::new(file, counters)))
}

fn create_in(dir: &Path, tag: &str) -> io::Result<File> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // No directory entry, even briefly. Older kernels and some filesystems
        // need the exclusive-create fallback. Propagate actual I/O failures.
        match OpenOptions::new()
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_TMPFILE | libc::O_EXCL)
            .open(dir)
        {
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(libc::EOPNOTSUPP | libc::EISDIR | libc::EINVAL)
                ) => {}
            result => return result,
        }
    }
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    create_named(dir, tag, &NEXT)
}

fn create_named(dir: &Path, tag: &str, next: &AtomicUsize) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_DELETE_ON_CLOSE: u32 = 0x0400_0000;
        options.custom_flags(FILE_FLAG_DELETE_ON_CLOSE).share_mode(0);
    }
    // The sequence only reduces collisions. Exclusive creation decides ownership.
    for _ in 0..64 {
        let id = next.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("brew-{tag}-{}-{id}", std::process::id()));
        let file = match options.open(&path) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            result => result?,
        };
        #[cfg(unix)]
        if let Err(first) = unlink(&path, &file) {
            // Retry once while the file is still empty, checking identity
            // again. If both fail, report the original error and the name.
            if unlink(&path, &file).is_err() {
                return Err(io::Error::new(
                    first.kind(),
                    format!("could not unlink {}: {first}", path.display()),
                ));
            }
        }
        return Ok(file);
    }
    Err(io::Error::new(io::ErrorKind::AlreadyExists, "no free spill file name"))
}

#[cfg(unix)]
fn unlink(path: &Path, file: &File) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let owned = file.metadata()?;
    let current = path.symlink_metadata()?;
    if (owned.dev(), owned.ino()) != (current.dev(), current.ino()) {
        return Err(io::Error::other("spill file was replaced during creation"));
    }
    // Fail before any query data is written. Never retry by name on Drop.
    std::fs::remove_file(path)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::fs;
    use std::io::{Read, Seek, Write};

    #[test]
    fn a_failed_read_keeps_the_prefix_and_the_original_error() {
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("injected spill failure"))
            }
        }
        let counts = Arc::new(Counters::new(0, 0, "Aggregate"));
        let mut file = SpillFile::new(b"abc".as_slice().chain(Broken), Some(counts.clone()));
        let error = file.read_exact(&mut [0; 8]).unwrap_err();
        assert_eq!(error.to_string(), "injected spill failure");
        assert_eq!(counts.bytes_read_back(), 3);
    }

    #[test]
    fn concurrent_positional_reads_count_overlapping_ranges() {
        let counts = Arc::new(Counters::new(0, 0, "Sort"));
        let mut writer = create("overlap", Some(counts.clone())).unwrap();
        writer.write_all(b"abcdef").unwrap();
        let file = writer.into_inner().unwrap();
        std::thread::scope(|scope| {
            for offset in 0..4 {
                let file = &file;
                scope.spawn(move || {
                    let mut bytes = [0; 3];
                    file.read_exact_at(&mut bytes, offset as u64).unwrap();
                    assert_eq!(bytes, b"abcdef"[offset..offset + 3]);
                });
            }
        });
        assert_eq!(counts.bytes_read_back(), 12);
        assert_eq!(counts.snapshot().bytes_spilled, 6);
    }

    #[test]
    fn a_short_write_charges_only_the_prefix_even_if_the_retry_fails() {
        let counts = Arc::new(Counters::new(0, 0, "Sort"));
        let mut bytes = [0; 3];
        let mut writer = SpillFile::new(bytes.as_mut_slice(), Some(counts.clone()));
        let error = writer.write_all(b"payload").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert_eq!(&bytes, b"pay");
        assert_eq!(counts.snapshot().bytes_spilled, 3);
    }

    #[test]
    fn concurrent_buffers_charge_their_own_writes_even_on_drop() {
        let counts = Arc::new(Counters::new(0, 0, "Aggregate"));
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let mut writer =
                        BufWriter::new(SpillFile::new(io::sink(), Some(counts.clone())));
                    writer.write_all(b"first").unwrap();
                    writer.flush().unwrap();
                    writer.flush().unwrap();
                    writer.write_all(b"last").unwrap();
                });
            }
        });
        assert_eq!(counts.snapshot().bytes_spilled, 4 * (5 + 4));
    }

    // Each test owns a fresh directory. Do not change TMPDIR under other threads.
    fn in_directory(tag: &str, test: impl FnOnce(&Path)) {
        let dir = std::env::temp_dir().join(format!("brew-{tag}-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        test(&dir);
        fs::remove_dir(dir).expect("no spill left behind");
    }

    pub(crate) fn with_read_only_file(tag: &str, test: impl FnOnce(File)) {
        in_directory(tag, |dir| {
            let path = dir.join("read-only");
            File::create_new(&path).unwrap();
            test(File::open(&path).unwrap());
            fs::remove_file(path).unwrap();
        });
    }

    #[test]
    fn a_collision_does_not_truncate_or_remove_the_existing_file() {
        in_directory("collision", |dir| {
            let path = dir.join(format!("brew-test-{}-0", std::process::id()));
            fs::write(&path, b"sentinel").unwrap();
            let next = AtomicUsize::new(0);
            let mut file = create_named(dir, "test", &next).unwrap();
            file.write_all(b"payload").unwrap();
            drop(file);
            assert_eq!(next.load(Ordering::Relaxed), 2);
            assert_eq!(fs::read(&path).unwrap(), b"sentinel");
            fs::remove_file(path).unwrap();
        });
    }

    #[test]
    fn repeated_creation_and_early_drop_are_independent() {
        in_directory("repeat", |dir| {
            let err = create_in(&dir.join("missing"), "test").unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::NotFound);
            let mut first = create_in(dir, "test").unwrap();
            first.write_all(b"first").unwrap();
            let mut second = create_in(dir, "test").unwrap();
            second.write_all(b"second").unwrap();
            drop(second);
            first.rewind().unwrap();
            let mut bytes = Vec::new();
            first.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, b"first");
        });
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_refuses_a_replacement() {
        in_directory("replacement", |dir| {
            let path = dir.join("owned");
            let file = File::create_new(&path).unwrap();
            fs::remove_file(&path).unwrap();
            fs::write(&path, b"sentinel").unwrap();
            assert!(unlink(&path, &file).is_err());
            drop(file);
            assert_eq!(fs::read(&path).unwrap(), b"sentinel");
            fs::remove_file(path).unwrap();
        });
    }
}
