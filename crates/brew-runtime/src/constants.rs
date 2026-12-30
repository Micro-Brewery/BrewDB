//! Internal runtime policies. None of these are configuration keys.

pub(crate) mod worker_pool {
    /// Tasks per worker. The Chase-Lev ring masks indices with capacity - 1.
    pub(crate) const LOCAL_CAPACITY: usize = 256;
    /// Move one eighth of a full ring under the injection lock, retaining the newest work.
    pub(crate) const OVERFLOW_BATCH: usize = 32;
    /// Tasks per steal batch. Peer steals include the task immediately executed.
    pub(crate) const MAX_STEAL_BATCH: usize = 32;
    /// Force a global poll after this many consecutive local pops to bound starvation.
    pub(crate) const LOCAL_POLL_STREAK_LIMIT: u32 = 16;
    /// Spin iterations before parking, to absorb short gaps between submissions.
    pub(crate) const PARK_SPIN_ITERS: u32 = 32;

    const _: () = {
        assert!(LOCAL_CAPACITY.is_power_of_two());
        assert!(OVERFLOW_BATCH > 0 && OVERFLOW_BATCH <= LOCAL_CAPACITY);
        assert!(MAX_STEAL_BATCH > 0 && MAX_STEAL_BATCH <= LOCAL_CAPACITY);
        assert!(LOCAL_POLL_STREAK_LIMIT > 0);
    };
}

pub(crate) mod io {
    use std::time::Duration;

    /// Recheck cancellation and both admission resources at least once per tick
    /// while waiting. The remaining admission timeout caps each wait.
    pub(crate) const ADMISSION_WAIT_STEP: Duration = Duration::from_millis(5);
    /// Backend poll timeout in microseconds, bounding idle shutdown latency.
    pub(crate) const COMPLETION_POLL_TIMEOUT_US: u64 = 5_000;
    /// Prevent a failing backend from busy-looping the dispatcher.
    pub(crate) const POLL_ERROR_BACKOFF: Duration = Duration::from_millis(1);
    /// Keep diagnostic history bounded independently of the lifetime fallback counter.
    pub(crate) const MAX_RECENT_FALLBACK_EVENTS: usize = 64;
}

pub(crate) mod memory {
    use std::time::Duration;

    // Long-lived ancestors see all writers. Bound per-query storage separately.
    pub(crate) const SHARED_SHARDS: usize = 64;
    pub(crate) const QUERY_SHARDS: usize = 16;
    const _: () = {
        assert!(SHARED_SHARDS.is_power_of_two());
        assert!(QUERY_SHARDS.is_power_of_two());
    };

    /// Maximum sleep between reclaim checks. Release notifications can wake
    /// waiters earlier and the remaining hard-limit timeout always wins.
    pub(crate) const RECLAIM_WAIT_STEP: Duration = Duration::from_millis(10);
}
