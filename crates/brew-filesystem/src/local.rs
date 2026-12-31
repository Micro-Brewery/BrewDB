//! Atomic local publication on a trusted, exclusively store-managed directory.
//! Process-crash safety only. All writers must use the same lock and clock protocol.
use std::fs::{self, File};
use std::io::{Error, ErrorKind, Read, Result, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::store::{conflict, range_len, validate};
use crate::{FileId, Object, ObjectMeta, ObjectStore, probe_conditional_writes};

#[derive(Debug)]
pub struct LocalStore {
    root: PathBuf,
}

struct Stage(PathBuf);
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(unix)]
fn lock(path: &Path) -> Result<File> {
    use std::os::fd::AsRawFd;
    let f = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    // SAFETY: f owns the descriptor for the entire syscall. Closing releases flock.
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(Error::last_os_error());
    }
    Ok(f)
}
#[cfg(not(unix))]
fn lock(_: &Path) -> Result<File> {
    Err(ErrorKind::Unsupported.into())
}

// Fixed cross-process stripes bound lock files even across probes and GC.
// Collisions only serialize publication. Never remove locks under live writers.
fn publication_lock(path: &Path) -> Result<File> {
    let dir = path.parent().unwrap().join(".brew-fs/locks");
    fs::create_dir_all(&dir)?;
    let slot = path
        .file_name()
        .unwrap()
        .as_encoded_bytes()
        .iter()
        .fold(0u8, |hash, b| hash.wrapping_mul(31).wrapping_add(*b));
    lock(&dir.join(format!("{slot:02x}")))
}

fn meta(f: &File) -> Result<ObjectMeta> {
    let m = f.metadata()?;
    let modified = m.modified()?;
    let stamp = modified
        .duration_since(UNIX_EPOCH)
        .map_err(Error::other)?
        .as_nanos();
    Ok(ObjectMeta {
        version: format!("{stamp}-{}", m.len()),
        modified,
        size: m.len(),
    })
}

/// Reserve a timestamp before publishing. Store the floor in the inode metadata
/// itself so a killed writer cannot leave a half-written counter.
fn stamp(file: &File, control: &Path) -> Result<()> {
    let floor = lock(&control.join("clock"))?;
    let last = floor.metadata()?.modified()?;
    let next = SystemTime::now().max(last + Duration::from_nanos(1));
    file.set_modified(next)?;
    let actual = file.metadata()?.modified()?;
    if actual <= last {
        return Err(Error::new(
            ErrorKind::Unsupported,
            "insufficient mtime precision",
        ));
    }
    floor.set_modified(actual)?;
    if floor.metadata()?.modified()? != actual {
        return Err(ErrorKind::Unsupported.into());
    }
    floor.sync_all()
}

impl LocalStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        fs::create_dir_all(&root)?;
        let store = Self {
            root: root.as_ref().canonicalize()?,
        };
        probe_conditional_writes(&store)?;
        Ok(store)
    }
    fn path(&self, key: &str) -> Result<PathBuf> {
        validate(key)?;
        let mut path = self.root.clone();
        for part in key.split('/') {
            path.push(part);
            match path.symlink_metadata() {
                Ok(m) if m.is_symlink() => return Err(ErrorKind::InvalidInput.into()),
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(path)
    }

    fn sync_dirs(&self, path: &Path) -> Result<()> {
        for parent in path.ancestors().skip(1) {
            File::open(parent)?.sync_all()?;
            if parent == self.root {
                break;
            }
        }
        Ok(())
    }

    fn publish(&self, key: &str, expected: Option<&str>, data: &[u8]) -> Result<String> {
        let path = self.path(key)?;
        let control = path.parent().unwrap().join(".brew-fs");
        fs::create_dir_all(&control)?;
        let tmp = control.join(FileId::new_v7().to_string());
        let mut f = File::create_new(&tmp)?;
        let stage = Stage(tmp);
        f.write_all(data)?;
        stamp(&f, &control)?;
        f.sync_all()?;
        let version = meta(&f)?.version;
        if let Some(expected) = expected {
            let _guard = publication_lock(&path)?;
            match File::open(&path) {
                Ok(current) if meta(&current)?.version == expected => {}
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                _ => return Err(conflict()),
            }
            fs::rename(&stage.0, &path)?;
        } else {
            fs::hard_link(&stage.0, &path)?;
        }
        self.sync_dirs(&path)?;
        Ok(version)
    }
}
impl ObjectStore for LocalStore {
    fn put_immutable(&self, k: &str, data: &[u8]) -> Result<String> {
        self.publish(k, None, data)
    }
    fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> Result<String> {
        self.publish(k, Some(v), data)
    }
    fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        let path = self.path(k)?;
        let mut f = File::open(&path)?;
        let meta = meta(&f)?;
        if v == Some(&meta.version) {
            return Ok(None);
        }
        // A previous process may have died between publication and directory sync.
        f.sync_all()?;
        self.sync_dirs(&path)?;
        let mut bytes = Vec::new();
        f.read_to_end(&mut bytes)?;
        Ok(Some(Object { meta, bytes }))
    }
    fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        meta(&File::open(self.path(k)?)?)
    }
    fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> Result<()> {
        if range_len(&r)? != dst.len() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let mut f = File::open(self.path(k)?)?;
        if r.end > f.metadata()?.len() {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        f.seek(SeekFrom::Start(r.start))?;
        f.read_exact(dst)
    }
    fn list(&self, dir: &str) -> Result<Vec<String>> {
        let mut todo = vec![if dir.is_empty() {
            self.root.clone()
        } else {
            self.path(dir)?
        }];
        let mut keys = vec![];
        while let Some(path) = todo.pop() {
            let entries = match fs::read_dir(path) {
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                r => r?,
            };
            for entry in entries {
                let entry = entry?;
                if entry.file_name() == ".brew-fs" {
                    continue;
                }
                let ty = entry.file_type()?;
                if ty.is_dir() {
                    todo.push(entry.path())
                } else if ty.is_file() {
                    let path = entry.path();
                    keys.push(
                        path.strip_prefix(&self.root)
                            .unwrap()
                            .to_str()
                            .ok_or(ErrorKind::InvalidData)?
                            .to_owned(),
                    );
                }
            }
        }
        keys.sort();
        Ok(keys)
    }
    fn delete(&self, k: &str) -> Result<()> {
        let path = self.path(k)?;
        if !path.try_exists()? {
            return Ok(());
        }
        let _guard = publication_lock(&path)?;
        match fs::remove_file(&path) {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
            Ok(()) => self.sync_dirs(&path),
        }
    }
}
