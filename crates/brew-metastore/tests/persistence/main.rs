//! M1.1 comparison only. Single owner, existing empty scratch directory, no
//! production initialization, checkpoint, migration or multi-process fencing.
#![cfg(unix)]
mod frame;
use brew_common::{AttemptId, BrewError, BrewResult, DatabaseId};
use brew_metastore::{
    Change, CommitRequest, Decision, Key, Metastore, Record, RecordId, Revision, Version,
};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    num::NonZeroU64,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Mutex,
    time::Instant,
};

fn bad() -> BrewError {
    BrewError::corruption("invalid metastore trial frame")
}
#[derive(Default, Debug, PartialEq, Eq)]
struct State {
    attempts: HashMap<AttemptId, (CommitRequest, Decision)>,
    history: HashMap<Key, Vec<(Revision, Option<Record>)>>,
    used: HashSet<RecordId>,
    revision: u64,
}
impl State {
    fn at(&self, key: &Key, at: Option<Revision>) -> Option<&Record> {
        let entries = self.history.get(key)?;
        let end = at.map_or(entries.len(), |r| entries.partition_point(|e| e.0 <= r));
        entries[..end].last()?.1.as_ref()
    }
    fn evaluate(&self, req: &CommitRequest) -> BrewResult<Decision> {
        for (key, op) in req.changes() {
            if self.at(key, None).map(|r| r.version) != op.expected()
                || matches!(op, Change::Create { id, .. } if self.used.contains(id))
            {
                return Ok(Decision::Conflict);
            }
        }
        let n = self.revision.checked_add(1).ok_or_else(bad)?;
        Ok(Decision::Committed(Revision(NonZeroU64::new(n).unwrap())))
    }
    fn apply(&mut self, req: CommitRequest, outcome: Decision) {
        if let Decision::Committed(revision) = outcome {
            self.revision = revision.0.get();
            for (key, op) in req.changes() {
                let record = match op {
                    Change::Check(_) => continue,
                    Change::Create { id, value } => {
                        self.used.insert(*id);
                        Some(Record {
                            version: Version { id: *id, revision },
                            value: value.clone(),
                        })
                    }
                    Change::Replace { expected, value } => Some(Record {
                        version: Version {
                            id: expected.id,
                            revision,
                        },
                        value: value.clone(),
                    }),
                    Change::Delete(_) => None,
                };
                self.history
                    .entry(key.clone())
                    .or_default()
                    .push((revision, record));
            }
        }
        self.attempts.insert(req.attempt(), (req, outcome));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Wal,
    Files,
}
const BOTH: [Layout; 2] = [Layout::Wal, Layout::Files];
struct Trial {
    dir: PathBuf,
    wal: Option<File>,
    state: State,
    failed: bool,
    pause: Option<&'static str>,
}
fn pause() {
    println!("PAUSED");
    std::io::stdout().flush().unwrap();
    // Bounded fallback if a test parent disappears.
    std::thread::sleep(std::time::Duration::from_secs(20));
    panic!("parent did not kill child")
}
impl Trial {
    fn open(dir: &Path, layout: Layout) -> BrewResult<Candidate> {
        let mut state = State::default();
        let wal = if layout == Layout::Wal {
            let path = dir.join("wal");
            let file = File::options().create(true).append(true).open(&path)?;
            let data = fs::read(path)?;
            let valid = frame::replay(&data, &mut state, true)?;
            if valid < data.len() {
                file.set_len(valid as u64)?;
            }
            file.sync_all()?;
            File::open(dir)?.sync_all()?;
            Some(file)
        } else {
            let mut paths = fs::read_dir(dir)?
                .map(|e| e.map(|e| e.path()))
                .collect::<std::io::Result<Vec<_>>>()?;
            paths.sort();
            for p in paths {
                if p == dir.join("pending") {
                    fs::remove_file(p)?;
                    continue;
                }
                if p != dir.join(format!("{:020}", state.attempts.len())) {
                    return Err(bad());
                }
                frame::replay(&fs::read(p)?, &mut state, false)?;
            }
            File::open(dir)?.sync_all()?;
            None
        };
        Ok(Candidate(Mutex::new(Self {
            dir: dir.into(),
            wal,
            state,
            failed: false,
            pause: None,
        })))
    }
    fn persist(&mut self, data: &[u8]) -> BrewResult<()> {
        let mut staging;
        let out = if let Some(wal) = self.wal.as_mut() {
            wal
        } else {
            staging = File::create_new(self.dir.join("pending"))?;
            &mut staging
        };
        if self.pause == Some("partial") {
            out.write_all(&data[..data.len() / 2])?;
            pause();
        }
        out.write_all(data)?;
        out.sync_all()?;
        if self.wal.is_none() {
            fs::rename(
                self.dir.join("pending"),
                self.dir.join(format!("{:020}", self.state.attempts.len())),
            )?;
            File::open(&self.dir)?.sync_all()?;
        }
        if self.pause == Some("durable") {
            pause()
        }
        Ok(())
    }
}

struct Candidate(Mutex<Trial>);
impl Candidate {
    fn lock(&self) -> BrewResult<std::sync::MutexGuard<'_, Trial>> {
        let db = self.0.lock().unwrap();
        if db.failed {
            return Err(BrewError::io_error("reopen after uncertain outcome"));
        }
        Ok(db)
    }
}
impl Metastore for Candidate {
    fn commit(&self, req: &CommitRequest) -> BrewResult<Decision> {
        let mut db = self.lock()?;
        if let Some((original, d)) = db.state.attempts.get(&req.attempt()) {
            if original != req {
                return Err(BrewError::invalid_input("attempt payload mismatch"));
            }
            return Ok(*d);
        }
        let d = db.state.evaluate(req)?;
        db.failed = true;
        db.persist(&frame::encode(req, d))?;
        db.state.apply(req.clone(), d);
        db.failed = false;
        Ok(d)
    }
    fn decision(&self, id: AttemptId) -> BrewResult<Option<Decision>> {
        Ok(self.lock()?.state.attempts.get(&id).map(|(_, d)| *d))
    }
    fn read(&self, k: &Key, at: Option<Revision>) -> BrewResult<Option<Record>> {
        let db = self.lock()?;
        if at.is_some_and(|r| r.0.get() > db.state.revision) {
            return Err(BrewError::invalid_input("future revision"));
        }
        Ok(db.state.at(k, at).cloned())
    }
}
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("brew-m11-{}", AttemptId::new_v7()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn request(id: u128, ops: Vec<(Key, Change)>) -> CommitRequest {
    CommitRequest::new(AttemptId::from_u128(id), ops).unwrap()
}
fn create(id: u128) -> Change {
    Change::Create {
        id: RecordId::from_u128(id),
        value: vec![1; 256],
    }
}
fn version(id: u128, r: u64) -> Version {
    Version {
        id: RecordId::from_u128(id),
        revision: Revision(NonZeroU64::new(r).unwrap()),
    }
}
fn replace(expected: Version, v: u8) -> Change {
    Change::Replace {
        expected,
        value: vec![v; 256],
    }
}
fn catalog() -> Key {
    Key::Catalog("warehouse".into())
}
fn managed() -> Key {
    Key::Managed {
        database: DatabaseId::from_u128(1),
        key: b"orders".to_vec(),
    }
}
fn seed() -> CommitRequest {
    request(1, vec![(catalog(), create(1)), (managed(), create(2))])
}
fn update() -> CommitRequest {
    request(
        2,
        vec![
            (catalog(), replace(version(1, 1), 2)),
            (managed(), replace(version(2, 1), 3)),
        ],
    )
}

#[test]
fn canonical_requests_reject_ambiguous_writes() {
    let valid = AttemptId::new_v7();
    for ops in [
        vec![],
        vec![(catalog(), Change::Check(None))],
        vec![(catalog(), create(1)), (catalog(), create(2))],
        vec![(catalog(), create(1)), (managed(), create(1))],
        vec![(managed(), create(0))],
        vec![(Key::Mount(String::new()), create(1))],
    ] {
        assert!(CommitRequest::new(valid, ops).is_err());
    }
    assert!(CommitRequest::new(AttemptId::nil(), seed().changes().to_vec()).is_err());
    assert_eq!(
        seed(),
        request(1, seed().changes().iter().cloned().rev().collect())
    );
}
#[test]
fn identical_retries_conflicts_and_history() {
    for layout in BOTH {
        let dir = Scratch::new();
        let db = Trial::open(&dir.0, layout).unwrap();
        let first = db.commit(&seed()).unwrap();
        assert_eq!(first, Decision::Committed(version(1, 1).revision));
        let stale = request(
            3,
            vec![
                (catalog(), replace(version(1, 1), 9)),
                (managed(), Change::Check(Some(version(2, 2)))),
            ],
        );
        assert_eq!(db.commit(&stale).unwrap(), Decision::Conflict);
        assert_eq!(
            db.read(&catalog(), None).unwrap().unwrap().value,
            vec![1; 256]
        );
        assert_eq!(
            db.commit(&update()).unwrap(),
            Decision::Committed(version(1, 2).revision)
        );
        assert_eq!(
            db.commit(&request(
                4,
                vec![(catalog(), Change::Delete(version(1, 2)))]
            ))
            .unwrap(),
            Decision::Committed(version(1, 3).revision)
        );
        assert_eq!(
            db.commit(&request(5, vec![(catalog(), create(1))]))
                .unwrap(),
            Decision::Conflict
        );
        assert_eq!(
            db.commit(&request(6, vec![(catalog(), create(3))]))
                .unwrap(),
            Decision::Committed(version(3, 4).revision)
        );
        drop(db);
        let db = Trial::open(&dir.0, layout).unwrap();
        assert_eq!(db.commit(&seed()).unwrap(), first);
        assert_eq!(db.commit(&stale).unwrap(), Decision::Conflict);
        assert!(
            db.commit(&request(1, vec![(catalog(), create(8))]))
                .is_err()
        );
        assert_eq!(
            db.read(&catalog(), None).unwrap().unwrap().version,
            version(3, 4)
        );
        assert_eq!(
            db.read(&catalog(), Some(version(1, 2).revision))
                .unwrap()
                .unwrap()
                .version,
            version(1, 2)
        );
        assert_eq!(
            db.read(&catalog(), Some(version(1, 3).revision)).unwrap(),
            None
        );
    }
}
#[test]
fn rejected_attempt_stays_rejected_when_precondition_becomes_true() {
    for layout in BOTH {
        let dir = Scratch::new();
        let db = Trial::open(&dir.0, layout).unwrap();
        let ops = vec![
            (catalog(), Change::Check(Some(version(1, 1)))),
            (Key::Mount("db".into()), create(3)),
        ];
        let before = request(3, ops.clone());
        assert_eq!(db.commit(&before).unwrap(), Decision::Conflict);
        db.commit(&seed()).unwrap();
        drop(db);
        let db = Trial::open(&dir.0, layout).unwrap();
        assert_eq!(db.commit(&before).unwrap(), Decision::Conflict);
        assert_eq!(db.read(&Key::Mount("db".into()), None).unwrap(), None);
        assert_eq!(
            db.commit(&request(4, ops)).unwrap(),
            Decision::Committed(version(3, 2).revision)
        );
        assert_eq!(
            db.read(&catalog(), None).unwrap().unwrap().version,
            version(1, 1)
        );
    }
}

#[test]
fn one_winner_per_version() {
    for layout in BOTH {
        let dir = Scratch::new();
        let db = Trial::open(&dir.0, layout).unwrap();
        db.commit(&seed()).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let run = |id| {
            let r = request(id, vec![(managed(), replace(version(2, 1), id as u8))]);
            barrier.wait();
            db.commit(&r).unwrap()
        };
        let results = std::thread::scope(|s| {
            let other = s.spawn(|| run(3));
            [run(2), other.join().unwrap()]
        });
        assert_eq!(
            results.iter().filter(|d| **d == Decision::Conflict).count(),
            1
        );
        drop(db);
        let db = Trial::open(&dir.0, layout).unwrap();
        for (id, d) in (2..=3).zip(results) {
            assert_eq!(db.decision(AttemptId::from_u128(id)).unwrap(), Some(d));
        }
    }
}
#[test]
fn kill_and_reopen() {
    use std::os::unix::process::ExitStatusExt;
    if let Some(root) = std::env::var_os("BREW_M11_CHILD") {
        let layout = if std::env::var("LAYOUT").unwrap() == "Wal" {
            Layout::Wal
        } else {
            Layout::Files
        };
        let db = Trial::open(Path::new(&root), layout).unwrap();
        db.commit(&seed()).unwrap();
        db.lock().unwrap().pause = Some(match std::env::var("PHASE").unwrap().as_str() {
            "partial" => "partial",
            "durable" => "durable",
            _ => "returned",
        });
        db.commit(&update()).unwrap();
        pause();
    }
    for layout in BOTH {
        for phase in ["partial", "durable", "returned"] {
            let dir = Scratch::new();
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "kill_and_reopen", "--nocapture"])
                .env("BREW_M11_CHILD", &dir.0)
                .env("LAYOUT", format!("{layout:?}"))
                .env("PHASE", phase)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let ready = BufReader::new(child.stdout.take().unwrap())
                .lines()
                .any(|l| l.unwrap().contains("PAUSED"));
            if ready {
                child.kill().unwrap();
            }
            assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
            let db = Trial::open(&dir.0, layout).unwrap();
            let expected = Decision::Committed(version(2, 2).revision);
            assert_eq!(
                db.decision(update().attempt()).unwrap(),
                (phase != "partial").then_some(expected)
            );
            for (k, id) in [(catalog(), 1), (managed(), 2)] {
                assert_eq!(
                    db.read(&k, None).unwrap().unwrap().version,
                    version(id, if phase == "partial" { 1 } else { 2 })
                );
            }
            assert_eq!(db.commit(&update()).unwrap(), expected);
            drop(db);
            let db = Trial::open(&dir.0, layout).unwrap();
            assert_eq!(db.commit(&update()).unwrap(), expected);
            assert_eq!(db.lock().unwrap().state.attempts.len(), 2);
        }
    }
}
#[test]
fn damaged_complete_frame_fails_closed() {
    for layout in BOTH {
        let dir = Scratch::new();
        Trial::open(&dir.0, layout)
            .unwrap()
            .commit(&seed())
            .unwrap();
        let file = fs::read_dir(&dir.0)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut data = fs::read(&file).unwrap();
        *data.last_mut().unwrap() ^= 1;
        fs::write(file, data).unwrap();
        assert!(Trial::open(&dir.0, layout).is_err());
    }
}

/// Repeat exactly the same trace on both layouts. Only the explicit release
/// experiment emits samples. The ordinary gate still checks full replay.
#[test]
fn paired_trace() {
    let output = std::env::var_os("BREW_M11_SAMPLES");
    let mut csv = String::from("layout,round,operation,index,ns\n");
    let rounds = if output.is_some() { 12 } else { 1 };
    for round in 0..rounds {
        let mut layouts = BOTH;
        if round % 2 == 1 {
            layouts.reverse()
        }
        let mut previous = None;
        for layout in layouts {
            let dir = Scratch::new();
            let db = Trial::open(&dir.0, layout).unwrap();
            let mut samples = Vec::new();
            for i in 0..32u64 {
                let a = Key::Mount(format!("m{i:02}"));
                let b = Key::Managed {
                    database: DatabaseId::from_u128(1),
                    key: format!("key{i:02}").into_bytes(),
                };
                let id = u128::from(i) * 2 + 1;
                let rev = i * 3 + 1;
                let first = version(id, rev);
                let old = version(id + 1, rev);
                let current = version(id + 1, rev + 1);
                let ops = [
                    (
                        "create",
                        vec![(a.clone(), create(id)), (b.clone(), create(id + 1))],
                        Some(rev),
                    ),
                    ("update", vec![(b.clone(), replace(old, 2))], Some(rev + 1)),
                    (
                        "conflict",
                        vec![(a.clone(), replace(first, 3)), (b.clone(), replace(old, 3))],
                        None,
                    ),
                    (
                        "batch",
                        vec![(a, replace(first, 4)), (b, replace(current, 4))],
                        Some(rev + 2),
                    ),
                ];
                for (name, changes, expected) in ops {
                    let req = request(samples.len() as u128 + 1, changes);
                    let start = Instant::now();
                    let outcome = db.commit(&req).unwrap();
                    samples.push((name, start.elapsed().as_nanos()));
                    assert_eq!(
                        outcome,
                        expected.map_or(Decision::Conflict, |r| Decision::Committed(
                            version(1, r).revision
                        ))
                    );
                }
            }
            let before = db.0.into_inner().unwrap().state;
            let start = Instant::now();
            let reopened = Trial::open(&dir.0, layout).unwrap();
            samples.push(("reopen", start.elapsed().as_nanos()));
            assert_eq!(before, reopened.0.into_inner().unwrap().state);
            if let Some(other) = previous {
                assert_eq!(before, other)
            }
            previous = Some(before);
            for (index, (name, ns)) in samples.iter().enumerate() {
                use std::fmt::Write as _;
                writeln!(csv, "{layout:?},{round},{name},{index},{ns}").unwrap();
            }
        }
    }
    if let Some(path) = output {
        fs::write(path, csv).unwrap();
    }
}
