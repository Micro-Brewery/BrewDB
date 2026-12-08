//! Storage-layer predicate sampling hook for [`brew_common::bounds::Zones`].
//!
//! Keeps storage engines independent of `brew-functions`: callers such as the cardinality
//! estimator supply a vectorized predicate callback (preserving lazy `TextSource` and trigram
//! fast paths), while storage implementations own sampling, caching, and row reading.

use std::sync::Arc;

use brew_common::bounds::{Bound, Zones};
use brew_vector::Vector;

/// Vectorized string predicate evaluator supplied by the planner (`LIKE` / `ILIKE` / etc.).
pub type VectorPredicate<'a> = &'a dyn Fn(&Vector) -> Option<Vec<bool>>;

/// Optional sampled/exact string-predicate evaluation supported by a [`Zones`] implementation.
pub trait SampledZones: std::fmt::Debug + Send + Sync {
    /// Estimates the fraction of rows in `column` matching `(function, pattern)` using `eval`.
    fn matching_with(
        &self,
        column: usize,
        function: &str,
        pattern: &str,
        eval: VectorPredicate<'_>,
    ) -> Option<f64>;

    /// Counts rows in `column` matching any of `branches` (each paired with its evaluator).
    fn counted_with(
        &self,
        column: usize,
        branches: &[(&str, &str)],
        evals: &[VectorPredicate<'_>],
    ) -> Option<u64>;

    /// Returns the values of `key` for rows where `column` matches `(function, pattern)`,
    /// when the table is small enough and at most `most` rows match.
    fn picked_with(
        &self,
        column: usize,
        function: &str,
        pattern: &str,
        key: usize,
        most: usize,
        eval: VectorPredicate<'_>,
    ) -> Option<Vec<Bound>>;
}

/// Extracts the [`SampledZones`] hook from a [`Zones`] instance when supported.
#[must_use]
pub fn as_sampled(zones: &dyn Zones) -> Option<&Arc<dyn SampledZones>> {
    zones.sampler()?.downcast_ref::<Arc<dyn SampledZones>>()
}
