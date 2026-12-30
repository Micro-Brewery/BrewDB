//! Four-band memory watermark configuration (`MemoryWatermarks`) owned by `brew-runtime`.

use brew_common::{BrewError, Ratio};

/// Four-band memory watermark configuration (`0.50 <= soft < spill < hard <= 0.95`).
///
/// Guarantees at least 5%–8% `ReservedHeadroom` for `CriticalCommit` allocations
/// (`docs/zh/design/runtime.md` §4.4 and `docs/zh/design/server.md` §7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MemoryWatermarks {
    soft: Ratio,
    spill: Ratio,
    hard: Ratio,
}

impl MemoryWatermarks {
    pub const MIN_SOFT_RATIO: f64 = 0.50;
    pub const MAX_HARD_RATIO: f64 = 0.95;

    pub fn new(soft: f64, spill: f64, hard: f64) -> Result<Self, BrewError> {
        let soft = Ratio::new(soft)?;
        let spill = Ratio::new(spill)?;
        let hard = Ratio::new(hard)?;
        Self::from_ratios(soft, spill, hard)
    }

    pub fn from_ratios(soft: Ratio, spill: Ratio, hard: Ratio) -> Result<Self, BrewError> {
        if soft.get() < Self::MIN_SOFT_RATIO {
            return Err(BrewError::invalid_input(format!(
                "runtime.memory_soft_limit_ratio ({}) must be >= {}",
                soft.get(),
                Self::MIN_SOFT_RATIO
            )));
        }
        if hard.get() > Self::MAX_HARD_RATIO {
            return Err(BrewError::invalid_input(format!(
                "runtime.memory_hard_limit_ratio ({}) must be <= {} to protect ReservedHeadroom",
                hard.get(),
                Self::MAX_HARD_RATIO
            )));
        }
        if !(soft < spill && spill < hard) {
            return Err(BrewError::invalid_input(format!(
                "memory watermarks must satisfy soft ({soft}) < spill ({spill}) < hard ({hard})"
            )));
        }

        Ok(Self { soft, spill, hard })
    }

    #[inline]
    pub const fn soft(&self) -> Ratio {
        self.soft
    }

    #[inline]
    pub const fn spill(&self) -> Ratio {
        self.spill
    }

    #[inline]
    pub const fn hard(&self) -> Ratio {
        self.hard
    }

    /// Fraction of `EngineBudget` reserved exclusively for `CriticalCommit` operations.
    #[inline]
    pub fn reserved_headroom_ratio(&self) -> Ratio {
        let headroom = (1.0 - self.hard.get()).clamp(0.0, 1.0);
        Ratio::new(headroom).expect("clamped headroom is always in [0.0, 1.0]")
    }
}

impl Default for MemoryWatermarks {
    fn default() -> Self {
        Self::new(0.75, 0.85, 0.92).expect("default memory watermarks are valid")
    }
}
