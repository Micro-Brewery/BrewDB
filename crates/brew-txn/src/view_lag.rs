//! Canonical transaction read-freshness bound `S` ([`ViewLag`]).

use std::fmt;
use std::time::Duration;

/// Default replica view freshness lag `S` (1 second).
pub const DEFAULT_VIEW_LAG: Duration = Duration::from_secs(1);

/// Canonicalized replica read freshness configuration (`S`).
///
/// Internally stores a single `Duration` so `ViewLag::bounded(Duration::ZERO)` and
/// [`ViewLag::LINEARIZABLE`] are strictly identical under `PartialEq`, `Eq`, `Ord`, and `Hash`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct ViewLag(Duration);

impl ViewLag {
    /// Strictly linearizable read (`S = 0`), mandatory for write-statement read paths.
    pub const LINEARIZABLE: Self = Self(Duration::ZERO);

    /// Default bounded-staleness read (`S = 1 s`).
    pub const DEFAULT: Self = Self(DEFAULT_VIEW_LAG);

    /// Constructs a [`ViewLag`] from a `Duration`, canonicalizing `Duration::ZERO` to
    /// [`Self::LINEARIZABLE`].
    #[inline]
    pub const fn bounded(lag: Duration) -> Self {
        Self(lag)
    }

    /// Returns the strictly linearizable freshness policy (`S = 0`).
    #[inline]
    pub const fn linearizable() -> Self {
        Self::LINEARIZABLE
    }

    /// Returns the freshness bound as a `Duration` (`Duration::ZERO` for linearizable).
    #[inline]
    pub const fn as_duration(self) -> Duration {
        self.0
    }

    /// Returns `true` iff this policy requires strictly linearizable reads (`S == 0`).
    #[inline]
    pub const fn is_linearizable(self) -> bool {
        self.0.is_zero()
    }
}

impl Default for ViewLag {
    #[inline]
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for ViewLag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_linearizable() {
            f.write_str("linearizable")
        } else {
            write!(f, "bounded({}ms)", self.0.as_millis())
        }
    }
}
