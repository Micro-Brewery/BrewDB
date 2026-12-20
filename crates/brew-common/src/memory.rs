//! How much memory a query is allowed to hold.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{Error, Result};

/// A budget shared by everything running against one database.
///
/// Cheap to clone, and a clone shares the total with the budget it came from, so two queries running
/// at once are held to one limit between them rather than to one each. That is what DuckDB's
/// `memory_limit` means and it is the only reading that is any use: a limit that each query gets a
/// fresh copy of is not a limit on the process.
///
/// # What it counts
///
/// What an operator says it is holding. Nothing here hooks the allocator, so the number is the sum
/// of what the buffering operators reserved and not the resident size of the process. The gap is
/// real and it is in one direction, since an operator charges for what it asked for and never for
/// more.
///
/// How large the gap is decides whether the limit is any use. Under reporting is the safe direction
/// only while it is small: a budget that is spent at two fifths of the real footprint is not a
/// conservative limit, it is a limit that lets a query take two and a half times what it was
/// allowed and get killed from outside anyway, which is exactly what it was there to prevent. #227
/// found the aggregate doing that and it is why the operators charge a container for its capacity
/// rather than its length and add [`ALLOCATION`] per block. [`Memory::peak`] is the accounted side
/// of that comparison, so the gap can be measured rather than assumed.
///
/// The operators that reserve are the ones that buffer without bound, which is sorting, grouping,
/// duplicate elimination, joining, set operations and the result a query hands back. A streaming
/// operator holds one chunk and gives it away again, so charging it would be counting the same
/// megabyte once per level of the tree.
///
/// # Why a reservation rather than a pair of calls
///
/// [`Memory::reserve`] hands back a [`Reservation`] that releases what it took when it is dropped,
/// so an operator that fails halfway through, or a query stopped by an interrupt, gives its memory
/// back without anybody writing the release. A pair of `take` and `give` calls is the version where
/// the release is missed on the error path, and the error path here is the one that matters, since
/// running out of memory is itself an error and it unwinds through every operator below.
#[derive(Debug, Clone)]
pub struct Memory {
    inner: Arc<Budget>,
    /// A private request still uses the same counters and charges the runtime budget.
    statement_limit: Option<u64>,
}

#[derive(Debug)]
struct Budget {
    parent: Option<Memory>,
    used: AtomicU64,
    /// The limit, with [`NO_LIMIT`] meaning there is none.
    ///
    /// Atomic rather than plain, because `SET memory_limit` changes it while queries are running
    /// and the budget is shared by every one of them. A query that is already holding more than a
    /// new limit allows is not stopped: it keeps what it has and is refused the next time it asks
    /// for more, which is what DuckDB does and is the only behaviour that does not turn a setting
    /// into a way of killing whatever happens to be running.
    limit: AtomicU64,
    /// The most that has ever been held at once, which nothing gives back.
    ///
    /// Added for #227, where the question was how far the accounting is from what the process
    /// actually takes, and the only way to ask it was to run a query under `/usr/bin/time -v` and
    /// compare by hand. Now the accounted side of that comparison is a number the database will
    /// say, so a test can assert on it and a benchmark can print it beside the resident set.
    peak: AtomicU64,
}

/// What the limit holds when there is no limit.
///
/// A sentinel rather than an `Option`, because an `Option<u64>` is not atomic and a lock around the
/// limit would be a lock taken on every reservation.
const NO_LIMIT: u64 = u64::MAX;

/// What the allocator takes on top of a block, for every block handed out.
///
/// Every general purpose allocator keeps a header beside the block and rounds the size up to an
/// alignment, and none of them will say by how much. Sixteen is glibc's, an eight byte header and a
/// sixteen byte alignment, and it is a floor rather than an average, so a caller that adds this per
/// allocation is still under reporting and is under reporting by much less than one that adds
/// nothing.
///
/// It matters because the things this budget counts are made of small allocations. A hash table of
/// seventeen million groups is seventeen million blocks, and sixteen bytes apiece is a quarter of a
/// gigabyte that was invisible before #227.
pub const ALLOCATION: u64 = 16;

/// The budget owner can change the limit. Borrowers only receive a Memory handle.
#[derive(Debug)]
pub struct MemoryControl(Memory);

impl std::ops::Deref for MemoryControl {
    type Target = Memory;
    fn deref(&self) -> &Memory {
        &self.0
    }
}

impl MemoryControl {
    #[must_use]
    pub fn new(limit: Option<u64>, parent: Option<&Memory>) -> Self {
        Self(parent.map_or_else(|| Memory::new(limit), |p| p.child(limit)))
    }

    /// Use a statement limit in place of the database default without changing other queries.
    #[must_use]
    pub fn for_statement(&self, limit: Option<u64>) -> Memory {
        Memory { inner: Arc::clone(&self.inner), statement_limit: Some(limit.unwrap_or(NO_LIMIT)) }
    }

    /// Changes the limit for queries using the database default.
    ///
    /// A limit below what is already held is allowed and refuses the next reservation rather than
    /// stopping anything, which is what DuckDB does and is the only behaviour that does not turn a
    /// setting into a way of killing whatever happens to be running.
    pub fn set_limit(&self, limit: Option<u64>) {
        self.inner.limit.store(limit.unwrap_or(NO_LIMIT), Ordering::Relaxed);
    }
}

impl Default for Memory {
    fn default() -> Self {
        Self::unlimited()
    }
}

impl Memory {
    /// A budget nothing is refused against, which still counts what is held.
    ///
    /// The counting is kept because [`Memory::used`] is worth reading whether or not there is a
    /// limit, and because a query that behaves differently depending on whether a limit is set is a
    /// query whose limit cannot be tested by setting one.
    #[must_use]
    pub fn unlimited() -> Self {
        Self::new(None)
    }

    /// A budget of this many bytes.
    #[must_use]
    pub fn with_limit(bytes: u64) -> Self {
        Self::new(Some(bytes))
    }

    /// A budget of this many bytes, or no limit at all.
    #[must_use]
    pub fn new(limit: Option<u64>) -> Self {
        let limit = AtomicU64::new(limit.unwrap_or(NO_LIMIT));
        Self {
            statement_limit: None,
            inner: Arc::new(Budget {
                parent: None,
                used: AtomicU64::new(0),
                limit,
                peak: AtomicU64::new(0),
            }),
        }
    }

    /// The limit, if there is one.
    #[must_use]
    pub fn limit(&self) -> Option<u64> {
        match self.statement_limit.unwrap_or_else(|| self.inner.limit.load(Ordering::Relaxed)) {
            NO_LIMIT => None,
            limit => Some(limit),
        }
    }

    /// How many bytes are held right now.
    #[must_use]
    pub fn used(&self) -> u64 {
        self.inner.used.load(Ordering::Relaxed)
    }

    /// The most that was ever held at once since the last [`Memory::forget_peak`].
    ///
    /// [`Memory::used`] falls back to zero when a query ends, so it answers what is held and never
    /// what was held, and what was held is the number worth knowing. It is what a query cost, it is
    /// what has to be compared against the resident set to find out whether the accounting means
    /// anything, and it is the one to print beside a benchmark row.
    ///
    /// It is a property of the budget rather than of a query, so two queries running at once share
    /// one and it is the peak of the pair.
    #[must_use]
    pub fn peak(&self) -> u64 {
        self.inner.peak.load(Ordering::Relaxed)
    }

    /// Puts the high water mark back to what is held right now.
    ///
    /// Back to what is held rather than to zero, because a mark below the current total would be a
    /// number that says less was held than is held.
    pub fn forget_peak(&self) {
        self.inner.peak.store(self.used(), Ordering::Relaxed);
    }

    /// A reservation on this budget that is holding nothing yet.
    ///
    /// What a buffering operator starts with, because it is built before it has read anything and
    /// its constructor has no error to report. It grows as the input arrives.
    #[must_use]
    pub fn reservation(&self) -> Reservation {
        Reservation { memory: self.clone(), bytes: 0 }
    }

    /// Takes `bytes` out of the budget, to be given back when the reservation is dropped.
    ///
    /// Reserving nothing always works and is the way an operator gets a handle it can grow later.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorCode::OutOfMemory`] when the limit is set and this would pass it. Nothing is
    /// taken in that case, so a caller that carries on after catching it is holding what it held
    /// before.
    pub fn reserve(&self, bytes: u64) -> Result<Reservation> {
        self.take(bytes)?;
        Ok(Reservation { memory: self.clone(), bytes })
    }

    /// An independently bounded account whose reservations also charge this budget.
    #[must_use]
    pub fn child(&self, limit: Option<u64>) -> Self {
        Self {
            statement_limit: None,
            inner: Arc::new(Budget {
                parent: Some(self.clone()),
                used: AtomicU64::new(0),
                peak: AtomicU64::new(0),
                limit: AtomicU64::new(limit.unwrap_or(NO_LIMIT)),
            }),
        }
    }

    fn take(&self, bytes: u64) -> Result<()> {
        if let Some(parent) = self.inner.parent.as_ref() {
            parent.take(bytes)?;
            if let Err(error) = self.take_local(bytes) {
                parent.give(bytes);
                return Err(error);
            }
            return Ok(());
        }
        self.take_local(bytes)
    }

    /// Adds to the total, or reports that it cannot.
    ///
    /// The loop is a compare and exchange rather than a fetch and add with a check afterwards,
    /// because a fetch and add that has to be undone is a window in which another thread sees a
    /// total that was never allowed and refuses a query that would have fit.
    fn take_local(&self, bytes: u64) -> Result<()> {
        let Some(limit) = self.limit() else {
            let was = self.inner.used.fetch_add(bytes, Ordering::Relaxed);
            self.inner.peak.fetch_max(was + bytes, Ordering::Relaxed);
            return Ok(());
        };
        let mut used = self.inner.used.load(Ordering::Relaxed);
        loop {
            let wanted = used.saturating_add(bytes);
            if wanted > limit {
                return Err(Error::out_of_memory(format!(
                    "could not allocate {} ({}/{} used)",
                    human(bytes),
                    human(used),
                    human(limit)
                )));
            }
            match self.inner.used.compare_exchange_weak(
                used,
                wanted,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    self.inner.peak.fetch_max(wanted, Ordering::Relaxed);
                    return Ok(());
                }
                Err(now) => used = now,
            }
        }
    }

    /// Gives bytes back.
    fn give(&self, bytes: u64) {
        self.inner.used.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(parent) = &self.inner.parent {
            parent.give(bytes);
        }
    }
}

/// Memory one operator is holding, given back when this is dropped.
///
/// It starts at whatever [`Memory::reserve`] was asked for and grows from there, which is the shape
/// a buffering operator wants: it does not know how much it will hold until it has read its input,
/// and it wants to be told as soon as the answer is too much rather than after the last row.
#[derive(Debug)]
pub struct Reservation {
    memory: Memory,
    bytes: u64,
}

impl Reservation {
    /// How much this reservation is holding.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Transfer part of this charge to an independently owned reservation
    /// on the same budget. Neither the budget nor its parents change.
    ///
    /// # Errors
    ///
    /// A request larger than the held charge leaves this reservation intact.
    pub fn split(&mut self, bytes: u64) -> Result<Self> {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .ok_or_else(|| Error::internal("cannot split more bytes than reserved"))?;
        Ok(Self { memory: self.memory.clone(), bytes })
    }

    /// Takes another `bytes` out of the same budget.
    ///
    /// # Errors
    ///
    /// [`crate::ErrorCode::OutOfMemory`] when the limit is set and this would pass it. The
    /// reservation is unchanged in that case and still releases what it already held.
    pub fn grow(&mut self, bytes: u64) -> Result<()> {
        self.memory.take(bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    /// Gives `bytes` of it back, or everything if that is more than this is holding.
    ///
    /// For an operator that charged several things against one reservation and has dropped one of
    /// them. The aggregate charges its hash table, its accumulators and its distinct sets together,
    /// and then hands the keys out of the table into the rows it is building, at which point the
    /// table is gone and the accumulators are not. Waiting for the whole reservation would charge a
    /// table that no longer exists for the whole of the conversion, which is exactly the moment the
    /// operator is holding the most.
    pub fn shrink(&mut self, bytes: u64) {
        let given = bytes.min(self.bytes);
        self.memory.give(given);
        self.bytes -= given;
    }

    /// Gives everything back now rather than at the end of the scope.
    ///
    /// For an operator that has finished with its buffer and is about to hand out what it built
    /// from it, where waiting for the drop would hold two copies against the limit at once.
    pub fn release(&mut self) {
        self.memory.give(self.bytes);
        self.bytes = 0;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.memory.give(self.bytes);
    }
}

/// Allocate an empty vector and charge its capacity to the caller's reservation.
/// Keep the charge until the vector is dropped. Heap allocations owned by its
/// elements are separate.
///
/// # Errors
///
/// Budget or allocation failure leaves the reservation unchanged.
pub fn reserved_vec<T>(capacity: usize, held: &mut Reservation) -> Result<Vec<T>> {
    if capacity == 0 {
        return Ok(Vec::new());
    }
    let requested = capacity
        .checked_mul(size_of::<T>())
        .filter(|&size| size <= isize::MAX as usize)
        .ok_or_else(|| Error::out_of_memory("operator buffer too large"))?
        as u64;
    held.grow(requested)?;
    let mut values = Vec::new();
    if values.try_reserve_exact(capacity).is_err() {
        held.shrink(requested);
        return Err(Error::out_of_memory("could not allocate operator buffer"));
    }
    let extra = (values.capacity() * size_of::<T>()) as u64 - requested;
    if extra != 0
        && let Err(error) = held.grow(extra)
    {
        drop(values);
        held.shrink(requested);
        return Err(error);
    }
    Ok(values)
}

/// A size the way an error message says one.
///
/// The shape DuckDB prints, which is one decimal place and the binary units, so that
/// `9.2 MiB/9.2 MiB used` in a message from here reads as the same sentence as the one from there.
///
/// It truncates rather than rounding, which was measured rather than chosen. 9,751,000 bytes is
/// 9.2993 mebibytes and the pin prints `9.2 MiB` for it, both in an out of memory message and in
/// `SELECT current_setting('memory_limit')`, so the digit it drops is dropped and not carried. The
/// arithmetic is in whole tenths for the same reason: a division by 1024 in floating point puts a
/// number that is exactly 9.3 a hair under it often enough to matter at one decimal place.
///
/// This is not the formatter `--print-config` uses. A configuration dump prints a size with a unit
/// only when the byte count divides by it exactly, because somebody reading a dump is comparing it
/// against what they set.
pub fn human(bytes: u64) -> String {
    let mut divisor = 1u128;
    for unit in ["bytes", "KiB", "MiB", "GiB", "TiB", "PiB"] {
        if u128::from(bytes) < divisor * 1024 || unit == "PiB" {
            if unit == "bytes" {
                return format!("{bytes} bytes");
            }
            let tenths = u128::from(bytes) * 10 / divisor;
            return format!("{}.{} {unit}", tenths / 10, tenths % 10);
        }
        divisor *= 1024;
    }
    unreachable!("the loop returns on its last unit")
}

/// A size written the way a person writes one, in bytes.
///
/// `KB`, `MB`, `GB` and `TB` are powers of a thousand, and `KiB`, `MiB`, `GiB` and `TiB` are powers
/// of 1024. That is what DuckDB does, measured on the pinned binary: `SET memory_limit='1GB'` reads
/// back as `953.6 MiB` and `SET memory_limit='1GiB'` reads back as `1.0 GiB`. A script that says
/// `10GB` has to get the same number from both engines, so the two spellings are two numbers here
/// even though treating them as one is tidier.
///
/// A number with no unit is bytes, which DuckDB refuses and this accepts, because this is also the
/// function a harness calls to turn a number it already has into a limit. `SET memory_limit` does
/// not take that path, so the statement still refuses a bare number the way the binary does.
///
/// Case does not matter, a space before the unit is allowed and the number may have a fraction,
/// because all three appear in the wild and DuckDB takes all three. The messages are word for word
/// the ones the binary prints, so a script that matches on them matches on both engines.
///
/// # Errors
///
/// For text that is not a number, a number below zero, a unit that is not one of the nine, and a
/// size that does not fit in a `u64`.
pub fn parse_size(text: &str) -> Result<u64> {
    let text = text.trim();
    let digits = text.trim_end_matches(|c: char| c.is_ascii_alphabetic() || c.is_whitespace());
    let unit = text[digits.len()..].trim().to_ascii_uppercase();
    let number: f64 =
        digits.trim().parse().map_err(|_| Error::parser("Memory must have a number (e.g. 1GB)"))?;
    let scale: f64 = match unit.as_str() {
        "" | "B" => 1.0,
        "KB" => 1e3,
        "MB" => 1e6,
        "GB" => 1e9,
        "TB" => 1e12,
        "KIB" => 1024.0,
        "MIB" => 1024f64.powi(2),
        "GIB" => 1024f64.powi(3),
        "TIB" => 1024f64.powi(4),
        other => {
            let other = other.to_ascii_lowercase();
            return Err(Error::parser(format!(
                "Unknown unit for memory: '{other}' (expected: KB, MB, GB, TB for 1000^i units or \
                 KiB, MiB, GiB, TiB for 1024^i units)"
            )));
        }
    };
    let bytes = number * scale;
    if !bytes.is_finite() || bytes < 0.0 {
        return Err(Error::parser(format!("\"{text}\" is not a size")));
    }
    if bytes >= SIZE_CEILING {
        return Err(Error::parser(format!("\"{text}\" is larger than a 64 bit size")));
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the range is checked on the line above and a size is a whole number of bytes"
    )]
    Ok(bytes as u64)
}

/// The first size that does not survive the trip through an `f64` and back.
///
/// A size is parsed as a float so that `1.5GB` is a size, and a float at or past this cannot be
/// turned into a `u64`. Two to the sixty fourth rather than `u64::MAX`, because `u64::MAX` is not a
/// float and comparing against the nearest one that is would let a value through that does not fit.
const SIZE_CEILING: f64 = 18_446_744_073_709_551_616.0;

#[cfg(test)]
mod tests {
    use super::{Memory, human};

    #[test]
    fn split_transfers_charge_without_taking_more_from_either_budget() {
        let parent = Memory::with_limit(100);
        let _other = parent.reserve(10).unwrap();
        let child = parent.child(Some(90));
        let mut held = child.reserve(90).unwrap();
        let mut part = held.split(40).unwrap();
        assert_eq!(part.bytes(), 40);
        assert!(held.split(51).is_err());
        assert_eq!(held.bytes(), 50);
        assert_eq!((parent.used(), child.used()), (100, 90));
        assert!(part.grow(1).is_err());
        drop(held);
        assert_eq!((parent.used(), child.used()), (50, 40));
        let rest = part.split(40).unwrap();
        assert_eq!(part.bytes(), 0);
        drop(rest);
        assert_eq!((parent.used(), child.used()), (10, 0));
    }

    #[test]
    fn statement_requests_share_accounting_and_respect_the_runtime_cap() {
        let runtime = Memory::with_limit(100);
        let database = super::MemoryControl::new(Some(20), Some(&runtime));
        let larger = database.for_statement(Some(80));
        let held = larger.reserve(50).unwrap();
        assert_eq!(database.used(), 50);
        assert_eq!(database.limit(), Some(20));
        assert!(database.reserve(1).is_err());
        assert_eq!(runtime.used(), 50);
        assert!(database.for_statement(None).reserve(51).is_err());
        drop(held);
        assert_eq!(runtime.used(), 0);
        assert!(database.for_statement(Some(5)).reserve(6).is_err());
        assert!(database.reserve(20).is_ok());
    }

    #[test]
    fn the_peak_remembers_what_used_forgets() {
        let memory = Memory::with_limit(1 << 20);
        {
            let _held = memory.reserve(1000).expect("room for the first");
            let _more = memory.reserve(2000).expect("room for the second");
            assert_eq!(memory.used(), 3000);
            assert_eq!(memory.peak(), 3000);
        }
        assert_eq!(memory.used(), 0);
        assert_eq!(memory.peak(), 3000, "what was held is the number worth knowing");
        let held = memory.reserve(500).expect("room again");
        assert_eq!(memory.peak(), 3000, "a smaller total does not move the mark down");
        memory.forget_peak();
        assert_eq!(memory.peak(), 500, "forgetting goes back to what is held, not to zero");
        drop(held);
    }

    #[test]
    fn a_budget_with_no_limit_still_has_a_peak() {
        // The unlimited path is a plain add rather than the compare and exchange loop, so it is a
        // second place the mark has to be moved and a second place to forget to.
        let memory = Memory::unlimited();
        let held = memory.reserve(4096).expect("nothing is refused");
        drop(held);
        assert_eq!(memory.used(), 0);
        assert_eq!(memory.peak(), 4096);
    }

    #[test]
    fn a_shrink_gives_back_part_and_never_more_than_it_holds() {
        let memory = Memory::with_limit(1000);
        let mut held = memory.reserve(800).expect("room for this");
        held.shrink(300);
        assert_eq!(held.bytes(), 500);
        assert_eq!(memory.used(), 500, "the budget got the difference back");
        memory.reserve(400).expect("which is room for something else");
        // A reservation that is asked for more than it has gives what it has. The alternative is an
        // arithmetic overflow in an operator that miscounted, and the operator that miscounted is
        // the one that would never find out.
        held.shrink(u64::MAX);
        assert_eq!(held.bytes(), 0);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_refused_reservation_does_not_move_the_mark() {
        let memory = Memory::with_limit(1000);
        let held = memory.reserve(900).expect("room for this");
        memory.reserve(200).expect_err("no room for that");
        assert_eq!(memory.peak(), 900, "what was refused was never held");
        drop(held);
    }

    #[test]
    fn an_unlimited_budget_refuses_nothing_and_still_counts() {
        let memory = Memory::unlimited();
        assert_eq!(memory.limit(), None);
        let held = memory.reserve(1 << 30).expect("nothing is refused");
        assert_eq!(memory.used(), 1 << 30);
        assert_eq!(held.bytes(), 1 << 30);
    }

    #[test]
    fn a_reservation_gives_its_bytes_back_when_it_is_dropped() {
        let memory = Memory::with_limit(1024);
        {
            let _held = memory.reserve(1000).expect("a thousand of a thousand and twenty four");
            assert_eq!(memory.used(), 1000);
        }
        assert_eq!(memory.used(), 0);
        memory.reserve(1000).expect("the room is back");
    }

    #[test]
    fn passing_the_limit_is_an_out_of_memory_error_that_says_the_numbers() {
        let memory = Memory::with_limit(10 * 1024 * 1024);
        let _held = memory.reserve(9 * 1024 * 1024).expect("nine of ten");
        let error = memory.reserve(2 * 1024 * 1024).expect_err("eleven of ten");
        assert_eq!(error.code().duckdb_name(), "Out of Memory Error");
        assert_eq!(error.message(), "could not allocate 2.0 MiB (9.0 MiB/10.0 MiB used)");
    }

    #[test]
    fn a_refused_reservation_takes_nothing() {
        let memory = Memory::with_limit(100);
        memory.reserve(200).expect_err("twice the limit");
        assert_eq!(memory.used(), 0);
        memory.reserve(100).expect("the limit is still all there");
    }

    #[test]
    fn a_reservation_grows_until_it_cannot() {
        let memory = Memory::with_limit(100);
        let mut held = memory.reserve(0).expect("nothing is always available");
        held.grow(60).expect("sixty of a hundred");
        held.grow(40).expect("and the other forty");
        held.grow(1).expect_err("there is no more");
        assert_eq!(held.bytes(), 100, "the refused growth changed nothing");
        assert_eq!(memory.used(), 100);
    }

    #[test]
    fn releasing_early_frees_the_room_before_the_scope_ends() {
        let memory = Memory::with_limit(100);
        let mut held = memory.reserve(100).expect("all of it");
        held.release();
        assert_eq!(memory.used(), 0);
        assert_eq!(held.bytes(), 0);
        // And the drop that follows does not take the total below zero.
        drop(held);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn two_handles_on_one_budget_are_held_to_it_between_them() {
        // A limit each query gets a fresh copy of is not a limit on the process.
        let memory = Memory::with_limit(100);
        let other = memory.clone();
        let _held = memory.reserve(60).expect("sixty");
        other.reserve(60).expect_err("the other sixty does not fit beside it");
    }

    #[test]
    fn a_size_reads_the_way_duckdb_writes_one() {
        assert_eq!(human(0), "0 bytes");
        assert_eq!(human(512), "512 bytes");
        assert_eq!(human(256 * 1024), "256.0 KiB");
        assert_eq!(human(10 * 1024 * 1024), "10.0 MiB");
        // The two the pin prints, read off it with a memory limit set to each number and then with
        // a query that runs out of it. 9,751,000 bytes is 9.2993 mebibytes and the answer is 9.2,
        // so the tenth is truncated and not rounded.
        assert_eq!(human(9_751_000), "9.2 MiB");
        assert_eq!(human(10_000_000), "9.5 MiB");
        assert_eq!(human(1_000_000_000), "953.6 MiB");
        assert_eq!(human(3 * 1024 * 1024 * 1024), "3.0 GiB");
        assert_eq!(human(5 * 1024u64.pow(5)), "5.0 PiB");
        // The last unit runs off the end rather than there being a unit past it, because a size
        // that big is a bug in whatever asked for it and not a number anybody reads.
        assert_eq!(human(u64::MAX), "16383.9 PiB");
    }
}
