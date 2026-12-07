//! Optimizer statistics, layout decisions, and metadata annotations stored beside a logical [`Plan`].
//!
//! Keeping these side tables in [`PlanAnnotations`] keeps [`Plan`] itself focused on pure
//! relational IR (operator arena, expression arena, fields, rows, positions, root) while allowing
//! binder, optimizer, and explain passes to attach cardinality measurements, zone maps, frequency
//! synopses, aggregate hints, mirror candidates, and column origins without polluting the IR.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use brew_common::bounds::{Frequencies, Zones};
use brew_common::{ColumnFacts, Origin, Stat};

/// Non-semantic statistics, physical-layout hints, and diagnostic annotations attached to a
/// [`crate::plan::Plan`].
///
/// Nothing here changes what rows a plan computes: printing and parsing a plan discards these
/// entries, and cloning a plan shares the heavy immutable statistics handles (`Arc<ColumnFacts>`,
/// `Arc<dyn Zones>`, `Arc<dyn Frequencies>`) in constant time.
#[derive(Debug, Clone, Default)]
pub struct PlanAnnotations {
    measured: BTreeMap<u32, Stat<u64>>,
    distincts: BTreeMap<u32, BTreeMap<String, Stat<u64>>>,
    facts: BTreeMap<u32, (Arc<ColumnFacts>, bool)>,
    zones: BTreeMap<u32, Arc<dyn Zones>>,
    frequencies: BTreeMap<u32, Arc<dyn Frequencies>>,
    presized: BTreeMap<u32, u64>,
    dense: BTreeMap<u32, (i128, u64)>,
    ends: BTreeMap<u32, (i128, u64)>,
    ascending: BTreeMap<u32, BTreeSet<String>>,
    widths: BTreeMap<u32, BTreeMap<String, u64>>,
    clustered: BTreeSet<u32>,
    grouped: BTreeSet<u32>,
    mirrors: Vec<(String, bool, u64)>,
    declined: Vec<String>,
    origins: Vec<Option<Origin>>,
}

impl PlanAnnotations {
    /// Creates an empty annotation set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Column origins recorded for each result column, when available.
    #[must_use]
    pub fn origins(&self) -> &[Option<Origin>] {
        &self.origins
    }

    /// Sets the result column origins.
    pub fn set_origins(&mut self, origins: Vec<Option<Origin>>) {
        self.origins = origins;
    }

    /// Drops every catalog/file fact recorded for table index `index`.
    pub fn forget_facts(&mut self, index: u32) {
        self.distincts.remove(&index);
        self.facts.remove(&index);
        self.zones.remove(&index);
        self.frequencies.remove(&index);
        self.ascending.remove(&index);
        self.widths.remove(&index);
    }

    /// Records the measured row count for table index `index`.
    pub fn measure(&mut self, index: u32, rows: Stat<u64>) {
        self.measured.insert(index, rows);
    }

    /// Returns the measured row count for `index`, or [`Stat::Unknown`].
    #[must_use]
    pub fn measured(&self, index: u32) -> Stat<u64> {
        self.measured.get(&index).copied().unwrap_or(Stat::Unknown)
    }

    /// Number of table indices with a recorded row-count measurement.
    #[must_use]
    pub fn measured_count(&self) -> usize {
        self.measured.len()
    }

    /// Records a distinct-value count for `column` on table index `index`.
    pub fn measure_distinct(&mut self, index: u32, column: &str, distinct: Stat<u64>) {
        self.distincts.entry(index).or_default().insert(column.to_owned(), distinct);
    }

    /// Attaches shared stored-table column facts for `index`.
    pub fn set_facts(&mut self, index: u32, facts: Arc<ColumnFacts>, ascending: bool) {
        self.facts.insert(index, (facts, ascending));
    }

    /// Returns the distinct count recorded for `column` on `index`, or [`Stat::Unknown`].
    #[must_use]
    pub fn distinct_measured(&self, index: u32, column: &str) -> Stat<u64> {
        self.distincts
            .get(&index)
            .and_then(|columns| columns.get(column))
            .or_else(|| self.facts.get(&index).and_then(|(facts, _)| facts.distincts.get(column)))
            .copied()
            .unwrap_or(Stat::Unknown)
    }

    /// Total number of per-column distinct counts recorded across all tables.
    #[must_use]
    pub fn distinct_count(&self) -> usize {
        let facts = self.facts.values().map(|(facts, _)| facts.distincts.len());
        self.distincts.values().map(BTreeMap::len).chain(facts).sum()
    }

    /// Attaches zone-map bounds for `index`.
    pub fn set_zones(&mut self, index: u32, zones: Arc<dyn Zones>) {
        self.zones.insert(index, zones);
    }

    /// Returns zone-map bounds for `index`, if present.
    #[must_use]
    pub fn zones(&self, index: u32) -> Option<&Arc<dyn Zones>> {
        self.zones.get(&index)
    }

    /// Number of table indices carrying zone-map bounds.
    #[must_use]
    pub fn zones_count(&self) -> usize {
        self.zones.len()
    }

    /// Returns the zone maps when exactly one table in the plan carries them.
    #[must_use]
    pub fn sole_zones(&self) -> Option<&Arc<dyn Zones>> {
        let mut found = self.zones.values();
        let only = found.next()?;
        found.next().is_none().then_some(only)
    }

    /// Attaches frequency synopses for `index`.
    pub fn set_frequencies(&mut self, index: u32, frequencies: Arc<dyn Frequencies>) {
        self.frequencies.insert(index, frequencies);
    }

    /// Returns frequency synopses for `index`, if present.
    #[must_use]
    pub fn frequencies(&self, index: u32) -> Option<&Arc<dyn Frequencies>> {
        self.frequencies.get(&index)
    }

    /// Number of table indices carrying frequency synopses.
    #[must_use]
    pub fn frequencies_count(&self) -> usize {
        self.frequencies.len()
    }

    /// Copies all store measurements and synopses from table index `was` to `fresh`.
    pub fn follow(&mut self, was: u32, fresh: u32) {
        if let Some(&rows) = self.measured.get(&was) {
            self.measured.insert(fresh, rows);
        }
        if let Some(distincts) = self.distincts.get(&was).cloned() {
            self.distincts.insert(fresh, distincts);
        }
        if let Some(facts) = self.facts.get(&was).cloned() {
            self.facts.insert(fresh, facts);
        }
        if let Some(zones) = self.zones.get(&was).cloned() {
            self.zones.insert(fresh, zones);
        }
        if let Some(frequencies) = self.frequencies.get(&was).cloned() {
            self.frequencies.insert(fresh, frequencies);
        }
    }

    /// Clears all store statistics (`statistics = off` ablation).
    pub fn forget_statistics(&mut self) {
        self.zones.clear();
        self.frequencies.clear();
        self.distincts.clear();
        self.facts.clear();
        self.ascending.clear();
        self.widths.clear();
    }

    /// Records the pre-sized group count hint for aggregate output table index `index`.
    pub fn presize(&mut self, index: u32, groups: u64) {
        self.presized.insert(index, groups);
    }

    /// Returns the pre-sized group count hint for `index`, if set.
    #[must_use]
    pub fn presized(&self, index: u32) -> Option<u64> {
        self.presized.get(&index).copied()
    }

    /// Number of aggregates carrying a pre-size hint.
    #[must_use]
    pub fn presized_count(&self) -> usize {
        self.presized.len()
    }

    /// Records a dense integer grouping key range `(low, values)` for aggregate `index`.
    pub fn densify(&mut self, index: u32, low: i128, values: u64) {
        self.dense.insert(index, (low, values));
    }

    /// Returns the dense integer grouping key range for `index`, if set.
    #[must_use]
    pub fn dense(&self, index: u32) -> Option<(i128, u64)> {
        self.dense.get(&index).copied()
    }

    /// Records bounded integer key ends `(low, values)` for aggregate `index`.
    pub fn bound_key(&mut self, index: u32, low: i128, values: u64) {
        self.ends.insert(index, (low, values));
    }

    /// Returns bounded integer key ends for `index`, if set.
    #[must_use]
    pub fn key_ends(&self, index: u32) -> Option<(i128, u64)> {
        self.ends.get(&index).copied()
    }

    /// Number of aggregates carrying a dense key range hint.
    #[must_use]
    pub fn dense_count(&self) -> usize {
        self.dense.len()
    }

    /// Marks `column` on table index `index` as stored in ascending order with no nulls.
    pub fn mark_ascending(&mut self, index: u32, column: &str) {
        self.ascending.entry(index).or_default().insert(column.to_owned());
    }

    /// Returns whether `column` on table index `index` is stored in ascending order.
    #[must_use]
    pub fn ascending(&self, index: u32, column: &str) -> bool {
        self.ascending.get(&index).is_some_and(|columns| columns.contains(column))
            || self
                .facts
                .get(&index)
                .is_some_and(|(facts, ascending)| *ascending && facts.ascending.contains(column))
    }

    /// Records average non-null byte width for string `column` on table index `index`.
    pub fn measure_width(&mut self, index: u32, column: &str, bytes: u64) {
        self.widths.entry(index).or_default().insert(column.to_owned(), bytes);
    }

    /// Returns average byte width for `column` on `index`, if recorded.
    #[must_use]
    pub fn width_measured(&self, index: u32, column: &str) -> Option<u64> {
        self.widths
            .get(&index)
            .and_then(|columns| columns.get(column))
            .or_else(|| self.facts.get(&index).and_then(|(facts, _)| facts.widths.get(column)))
            .copied()
    }

    /// Marks aggregate `index` as receiving its single grouping key in ascending order.
    pub fn cluster(&mut self, index: u32) {
        self.clustered.insert(index);
    }

    /// Returns whether aggregate `index` is marked clustered.
    #[must_use]
    pub fn clustered(&self, index: u32) -> bool {
        self.clustered.contains(&index)
    }

    /// Marks aggregate `index` as receiving each grouping key as a contiguous run.
    pub fn cluster_grouped(&mut self, index: u32) {
        self.clustered.insert(index);
        self.grouped.insert(index);
    }

    /// Returns whether aggregate `index` is marked grouped (contiguous runs, arbitrary order).
    #[must_use]
    pub fn grouped(&self, index: u32) -> bool {
        self.grouped.contains(&index)
    }

    /// Records a Parquet file eligible for native mirroring.
    pub fn want_mirror(&mut self, path: &str, binary_as_string: bool, rows: u64) {
        let wanted = (path.to_string(), binary_as_string, rows);
        if !self.mirrors.contains(&wanted) {
            self.mirrors.push(wanted);
        }
    }

    /// Returns Parquet files recorded for mirroring in encounter order.
    #[must_use]
    pub fn wanted_mirrors(&self) -> &[(String, bool, u64)] {
        &self.mirrors
    }

    /// Records a diagnostic reason why an extreme-over-join rewrite was declined.
    pub fn decline(&mut self, reason: String) {
        if !self.declined.contains(&reason) {
            self.declined.push(reason);
        }
    }

    /// Returns recorded decline reasons for `EXPLAIN`.
    #[must_use]
    pub fn declined(&self) -> &[String] {
        &self.declined
    }
}
