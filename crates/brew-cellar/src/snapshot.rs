//! Retained table versions. Local pins protect in-process resources. The
//! retention deadline bounds access to files subject to remote collection.
use crate::{CommitNumber, ManifestRoot, SequenceNumber, TableId, TableMetadata, TableState};
use brew_common::{BrewError, BrewResult};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

/// Owns one already acquired local version pin. The last snapshot clone
/// releases it, including on cancellation and failed snapshot construction.
pub struct CommitPinGuard {
    table_id: TableId,
    commit: CommitNumber,
    release: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl CommitPinGuard {
    pub fn new(
        table_id: TableId,
        commit: CommitNumber,
        release: impl FnOnce() + Send + Sync + 'static,
    ) -> Self {
        Self {
            table_id,
            commit,
            release: Some(Box::new(release)),
        }
    }
}

impl fmt::Debug for CommitPinGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommitPinGuard")
            .field("table_id", &self.table_id)
            .field("commit", &self.commit)
            .finish_non_exhaustive()
    }
}

impl Drop for CommitPinGuard {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

type Clock = Arc<dyn Fn() -> BrewResult<Duration> + Send + Sync>;
static BOOT_CLOCK: LazyLock<Clock> = LazyLock::new(|| Arc::new(Snapshot::boot_time));

/// Immutable table version. Check expiry before accessing retained files.
#[derive(Clone)]
pub struct Snapshot {
    state: Arc<TableState>,
    pin: Arc<CommitPinGuard>,
    deadline: Duration,
    now: Clock,
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("pin", &self.pin)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    /// Suspend-aware monotonic reading. It is local to one boot and must
    /// never be serialized as a durable timestamp.
    #[cfg(target_os = "linux")]
    pub fn boot_time() -> BrewResult<Duration> {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: ts is valid and writable for the duration of the syscall.
        if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) } != 0 {
            return Err(BrewError::internal(format!(
                "CLOCK_BOOTTIME: {}",
                std::io::Error::last_os_error()
            )));
        }
        Ok(Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn boot_time() -> BrewResult<Duration> {
        Err(BrewError::unsupported(
            "supply a suspend-aware clock with Snapshot::with_clock",
        ))
    }

    /// Use the confirmation time of the retained version. Rereading a
    /// historical version does not renew its retention window.
    pub fn new(
        state: Arc<TableState>,
        pin: CommitPinGuard,
        confirmed_at: Duration,
        retention: Duration,
        staleness: Duration,
        grace: Duration,
    ) -> BrewResult<Self> {
        Self::with_clock(
            state,
            pin,
            confirmed_at,
            retention,
            staleness,
            grace,
            BOOT_CLOCK.clone(),
        )
    }

    /// Supply a monotonic clock counting suspended time. Snapshots pinned
    /// together must share this clock instance and confirmation time domain.
    pub fn with_clock(
        state: Arc<TableState>,
        pin: CommitPinGuard,
        confirmed_at: Duration,
        retention: Duration,
        staleness: Duration,
        grace: Duration,
        now: Clock,
    ) -> BrewResult<Self> {
        if pin.table_id.is_nil()
            || pin.table_id != state.metadata().table_id()
            || pin.commit != state.commit()
            || state.seq_high_water() < SequenceNumber::ZERO
        {
            return Err(BrewError::invalid_input(
                "invalid snapshot identity or sequence",
            ));
        }
        let deadline = retention
            .checked_sub(staleness.max(grace))
            .filter(|window| !window.is_zero())
            .and_then(|window| confirmed_at.checked_add(window))
            .ok_or_else(|| BrewError::invalid_input("invalid snapshot retention window"))?;
        let current = now()?;
        if current < confirmed_at {
            return Err(BrewError::invalid_input(
                "snapshot confirmation is in the future",
            ));
        }
        let snapshot = Self {
            state,
            pin: Arc::new(pin),
            deadline,
            now,
        };
        snapshot.check_at(current)?;
        Ok(snapshot)
    }

    pub fn table_id(&self) -> TableId {
        self.pin.table_id
    }
    pub fn commit(&self) -> CommitNumber {
        self.pin.commit
    }
    pub fn seq_high_water(&self) -> SequenceNumber {
        self.state.seq_high_water()
    }
    pub fn metadata(&self) -> &TableMetadata {
        self.state.metadata()
    }
    pub fn manifest(&self) -> &ManifestRoot {
        self.state.manifest()
    }
    pub fn state(&self) -> &TableState {
        &self.state
    }
    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    fn check_at(&self, now: Duration) -> BrewResult<()> {
        if now >= self.deadline {
            return Err(BrewError::query_expired("snapshot retention elapsed")
                .with_context(format!("table_id={}", self.table_id())));
        }
        Ok(())
    }
    pub fn check_expired(&self) -> BrewResult<()> {
        self.check_at((self.now)()?)
    }
}

/// One pin per table for repeatable reads within a transaction. Versions
/// may be acquired at different times across tables.
#[derive(Default, Debug)]
pub struct SnapshotSet {
    tables: HashMap<TableId, Snapshot>,
    earliest: Option<Snapshot>,
}

impl SnapshotSet {
    pub fn get(&self, table_id: TableId) -> Option<&Snapshot> {
        self.tables.get(&table_id)
    }

    /// Reject a second pin even at the same version. Reuse the existing
    /// snapshot via get() for self joins and repeated reads.
    pub fn pin_once(&mut self, snapshot: Snapshot) -> BrewResult<()> {
        if self.tables.contains_key(&snapshot.table_id()) {
            return Err(BrewError::invalid_input("table already pinned"));
        }
        if self
            .earliest
            .as_ref()
            .is_some_and(|first| !Arc::ptr_eq(&first.now, &snapshot.now))
        {
            return Err(BrewError::invalid_input("different snapshot clocks"));
        }
        let now = (snapshot.now)()?;
        if let Some(first) = &self.earliest {
            first.check_at(now)?;
        }
        snapshot.check_at(now)?;
        if self
            .earliest_deadline()
            .is_none_or(|at| at > snapshot.deadline)
        {
            self.earliest = Some(snapshot.clone());
        }
        self.tables.insert(snapshot.table_id(), snapshot);
        Ok(())
    }

    pub fn earliest_deadline(&self) -> Option<Duration> {
        self.earliest.as_ref().map(Snapshot::deadline)
    }
    /// Constant-time check at a morsel boundary.
    pub fn check_expired(&self) -> BrewResult<()> {
        if let Some(first) = &self.earliest {
            first.check_expired()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GenerationId;
    use brew_common::ErrorKind;
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::sync::atomic::{AtomicU64, Ordering};

    fn state() -> Arc<TableState> {
        Arc::new(TableState::new(
            Arc::new(crate::manifest::tests::table()),
            GenerationId(NonZeroU64::MIN),
            NonZeroUsize::MIN,
        ))
    }
    fn pin(state: &TableState) -> CommitPinGuard {
        CommitPinGuard::new(state.metadata().table_id(), state.commit(), || {})
    }
    fn seconds(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn invalid_pin_and_time_bounds_release_the_guard() {
        let state = state();
        let id = state.metadata().table_id();
        let released = Arc::new(AtomicU64::new(0));
        let cases = [
            (TableId::nil(), 0, 0, 10, 0, 0),
            (TableId::new_v7(), 0, 0, 10, 0, 0),
            (id, 1, 0, 10, 0, 0),
            (id, 0, 0, 10, 10, 0),
            (id, 0, 0, 10, 0, 11),
            (id, 0, 1, u64::MAX, 0, 0),
            (id, 0, 2, 10, 0, 0),
        ];
        for (table, num, at, t, s, g) in cases {
            let count = released.clone();
            let guard = CommitPinGuard::new(table, CommitNumber::new(num), move || {
                count.fetch_add(1, Ordering::Relaxed);
            });
            let err = Snapshot::with_clock(
                state.clone(),
                guard,
                seconds(at),
                seconds(t),
                seconds(s),
                seconds(g),
                Arc::new(|| Ok(seconds(1))),
            )
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput);
        }
        assert_eq!(released.load(Ordering::Relaxed), cases.len() as u64);
    }

    #[test]
    fn one_pin_per_table_and_expiry_at_earliest_deadline() {
        let time = Arc::new(AtomicU64::new(1));
        let now = time.clone();
        let calls = Arc::new(AtomicU64::new(0));
        let count_calls = calls.clone();
        let clock: Clock = Arc::new(move || {
            count_calls.fetch_add(1, Ordering::Relaxed);
            Ok(seconds(now.load(Ordering::Relaxed)))
        });
        let a = state();
        let b = state();
        let released = Arc::new(AtomicU64::new(0));
        let count = released.clone();
        let guard = CommitPinGuard::new(a.metadata().table_id(), a.commit(), move || {
            count.fetch_add(1, Ordering::Relaxed);
        });
        let snap = Snapshot::with_clock(
            a.clone(),
            guard,
            seconds(1),
            seconds(10),
            seconds(3),
            seconds(2),
            clock.clone(),
        )
        .unwrap();
        assert_eq!(snap.deadline(), seconds(8));
        let mut set = SnapshotSet::default();
        assert_eq!(set.earliest_deadline(), None);
        set.check_expired().unwrap();
        set.pin_once(snap.clone()).unwrap();
        assert!(set.pin_once(snap.clone()).is_err());
        assert!(std::ptr::eq(
            set.get(snap.table_id()).unwrap().state(),
            a.as_ref()
        ));
        let load_b = |clock| {
            Snapshot::with_clock(
                b.clone(),
                pin(&b),
                seconds(1),
                seconds(10),
                seconds(1),
                seconds(5),
                clock,
            )
        };
        assert!(
            set.pin_once(load_b(Arc::new(|| Ok(seconds(1)))).unwrap())
                .is_err()
        );
        let second = load_b(clock.clone()).unwrap();
        let before = calls.load(Ordering::Relaxed);
        set.pin_once(second).unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), before + 1);
        assert_eq!(set.earliest_deadline(), Some(seconds(6)));
        time.store(5, Ordering::Relaxed);
        set.check_expired().unwrap();
        time.store(6, Ordering::Relaxed);
        let err = set.check_expired().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::QueryExpired);
        assert_eq!(
            err.metadata().context,
            [format!("table_id={}", b.metadata().table_id())]
        );
        assert_eq!(load_b(clock).unwrap_err().kind(), ErrorKind::QueryExpired);
        snap.check_expired().unwrap();
        drop(set);
        assert_eq!(released.load(Ordering::Relaxed), 0);
        drop(snap);
        assert_eq!(released.load(Ordering::Relaxed), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn default_snapshots_share_the_boot_clock() {
        let mut set = SnapshotSet::default();
        for _ in 0..2 {
            let table = state();
            let at = Snapshot::boot_time().unwrap();
            let snapshot = Snapshot::new(
                table.clone(),
                pin(&table),
                at,
                seconds(3600),
                seconds(1),
                seconds(10),
            )
            .unwrap();
            set.pin_once(snapshot).unwrap();
        }
        set.check_expired().unwrap();
    }
}
