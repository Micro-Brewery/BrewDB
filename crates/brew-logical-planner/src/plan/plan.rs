//! The arena a plan lives in, and the invariant that keeps its indices honest.

use crate as logical;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use brew_common::bounds::{Frequencies, Zones};
use brew_common::{ColumnFacts, Error, Field, LogicalType, Origin, Result, Span, Stat, Value};

use crate::plan::reducer::Reducer;
use crate::plan::{ExprRef, NodeRef, Slice, StrRef, ValueRef};
use brew_expr::{Arm, ColumnBinding, Expr, SortKey};

/// A bound logical plan.
///
/// Flat relational pools, one expression arena and a root. Everything refers to everything else by `u32` index, and the one
/// structural rule is that **a reference always points backwards**: a node's children have smaller
/// indices than the node, and an expression's operands have smaller indices than the expression.
/// Building bottom up gives that for free, it makes a cycle impossible rather than merely unlikely,
/// and it means a walk of the whole plan is a loop over a vector in either direction instead of a
/// recursion with a visited set. [`Plan::validate`] checks it.
///
/// A fresh plan is [`crate::plan::Dummy`] at the root, which is one row and no columns. That is a valid
/// plan rather than a placeholder, so there is no state in which a `Plan` exists and cannot be
/// printed.
///
/// There is no `PartialEq`. Two plans that compute the same thing can have different arena layouts
/// after a rewrite reorders pools, so comparing arenas would report differences that are not
/// differences. The textual form is what plans are compared by, and it is canonical because
/// printing walks from the root and never touches an unreachable entry.
#[derive(Debug, Clone)]
pub struct Plan {
    nodes: crate::plan::arena::OperatorArena,
    /// Source ranges parallel to `nodes`.
    node_spans: Vec<Span>,
    /// One expression owner; relational nodes share its names, lists and ordering keys.
    expressions: brew_expr::ExprArena,
    fields: Vec<Field>,
    rows: Vec<Slice>,
    /// Column positions, which is what a recursive definition's key is.
    positions: Vec<u32>,
    root: NodeRef,
    /// How many rows the binder measured behind a table index, where it measured anything.
    ///
    /// Beside the pools rather than in them because it is not part of what the plan computes. A
    /// plan prints and parses back without this, two plans that differ only here are the same plan,
    /// and a pass that drops the node an entry belongs to leaves a stale entry nobody reads. What
    /// it is for is the one fact that cannot be recovered from the shape of the tree: the binder
    /// has the Parquet footer open in its hand and the optimizer does not, and by the time anything
    /// wants the number the file is closed.
    measured: BTreeMap<u32, Stat<u64>>,
    /// How many distinct values the binder measured in one column behind a table index.
    ///
    /// Here for the same reason as `measured` and out of the same footer read. By column name and
    /// not by the position the column has in the scan, because column pruning moves the position
    /// and moves nothing else, and a number keyed to a position a pass has since changed is worse
    /// than no number.
    distincts: BTreeMap<u32, BTreeMap<String, Stat<u64>>>,
    /// What a stored table knows about its columns by name, by table index, as the binder found it
    /// in the catalog, and whether its ascending columns may be used. Read under `distincts`,
    /// `ascending` and `widths`, which answer first where a pass wrote a column of its own.
    facts: BTreeMap<u32, (Arc<ColumnFacts>, bool)>,
    /// The minimum and the maximum per part of the table bound at an index, where anything kept
    /// them.
    ///
    /// Here for the same reason as `measured`, and behind a trait object rather than as numbers
    /// because of how many numbers there are. A Parquet file this matters on has a hundred and five
    /// columns in eight thousand row groups, which is one and a half million pairs, and they are
    /// already parsed and already in memory on the side that read the footer. What the planner
    /// wants out of them is one number per filter, so the question goes to the bounds rather than
    /// the bounds onto the plan.
    ///
    /// Shared and never mutated, so cloning a plan shares these rather than copying them, which is
    /// what makes the optimizer running its passes twice to check they settle cost nothing here.
    zones: BTreeMap<u32, Arc<dyn Zones>>,
    /// How many rows hold each value of a column, where the table bound at an index counted.
    ///
    /// Here for the reason `zones` is here and behind a trait object for the same reason. A
    /// synopsis is per column and the planner wants one number out of it per equality, so the
    /// question goes to the store.
    frequencies: BTreeMap<u32, Arc<dyn Frequencies>>,
    /// How many groups the optimizer is willing to say an aggregate will produce, by the table
    /// index the aggregate binds its output to.
    ///
    /// Beside the pools for the reason `measured` is, and the reason is sharper here: this is a
    /// decision and not a fact, it changes no answer, and a plan that lost it on the way to the
    /// executor is the same plan run slightly slower. Keyed by the aggregate's own table index
    /// rather than by a node reference because a node reference is a position in an arena that
    /// every later pass is allowed to move, and the table index is the one name an aggregate keeps
    /// from the binder to the executor.
    presized: BTreeMap<u32, u64>,
    /// The range an aggregate's single integer grouping key is known to lie inside, by the same
    /// table index, as the smallest value and how many values the range covers.
    ///
    /// Beside `presized` and for the same reasons. This one is also a decision and not a fact: an
    /// aggregate that never hears it groups the way it always did, and an aggregate that hears it
    /// keeps the hash table anyway and uses this as a shortcut to the slot. What it is not allowed
    /// to be is narrower than the column, which is why the pass that writes it takes nothing but an
    /// exact pair of ends.
    dense: BTreeMap<u32, (i128, u64)>,
    /// The ends of the one integer grouping key of an aggregate, in the shape of `dense`, where
    /// `dense` turned the range down for being sparse but it is still narrow enough for the
    /// operator to address its values in a map of its own. Also a decision, written by the same
    /// pass.
    ends: BTreeMap<u32, (i128, u64)>,
    /// The columns a table is stored in ascending order of, by table index and name, as the binder
    /// read them off the store's own summaries. A fact about the file, like `distincts`.
    ascending: BTreeMap<u32, BTreeSet<String>>,
    /// How many bytes a value of a string column takes on average, by table index and name, as the
    /// binder read them off the store's own summaries. A fact about the file, like `distincts`.
    widths: BTreeMap<u32, BTreeMap<String, u64>>,
    /// The aggregates whose one grouping key arrives in ascending order, by output index, so that a
    /// group can be closed as soon as the key moves past it. A decision, like `dense`, written by
    /// one pass, `brew_optimizer`'s `cluster`.
    clustered: BTreeSet<u32>,
    /// The clustered aggregates whose key is grouped rather than ascending: each value's rows are
    /// one run, in no particular order between runs. Written by the same pass as `clustered`, and a
    /// subset of it.
    grouped: BTreeSet<u32>,
    /// The Parquet files this plan read directly and could have read from a native mirror, each
    /// with whether its binary columns were read as text and how many rows its footer states.
    ///
    /// Beside the pools for the reason `measured` is. The binder cannot build a mirror, since that
    /// is a whole load into a file of its own, so it binds the file as it always did and leaves the
    /// wish here for the database to act on before it binds the statement again. Document 33 is
    /// what a mirror is and when one is trusted.
    mirrors: Vec<(String, bool, u64)>,
    /// The join trees of the [`crate::plan::Consistent`] nodes, which each point at one by position.
    ///
    /// A pool rather than a field of the node, because a node is a fixed size and a join tree over
    /// seventeen relations is not, and every other variable length thing a node holds is a run in a
    /// pool for the same reason.
    reducers: Vec<Reducer>,
    /// Why an aggregate that looked like one a [`crate::plan::Consistent`] could answer was left alone.
    ///
    /// Beside the plan rather than in it, because a declined rewrite leaves no node behind to hang
    /// the reason on, and the reason is the one thing a reader of a slow plan wants: an aggregate
    /// over a join that ran the join may have missed the rewrite by a single predicate, and which
    /// predicate is not something the plan itself can say. `EXPLAIN` prints these under the tree.
    declined: Vec<String>,
    /// The table column that each column of the result reads with no change, where there is one.
    ///
    /// Beside the pools for the reason `measured` is. Only the binder still knows which result
    /// column is a plain table column, and only a PostgreSQL client asks, after the plan has run.
    origins: Vec<Option<Origin>>,
    /// What binding a prepared statement left behind for running the plan again with other values,
    /// while the binder is watching for it. See [`Plan::watch_parameters`].
    watch: Option<Box<Watch>>,
}

/// The constants a plan holds its parameters' values in and the stored tables it read facts off,
/// which is what a plan kept by a prepared statement needs to run again with other values in a
/// catalog whose rows have moved on.
#[derive(Debug, Clone, Default)]
pub struct Watched {
    /// Each constant that holds a parameter's value, with the parameter's name.
    pub slots: Vec<(ValueRef, String)>,
    /// Each stored table the binder read facts off, by table index, with its catalog, schema and
    /// table names and whether its ascending columns were wanted.
    pub tables: Vec<(u32, [String; 3], bool)>,
}

/// [`Watched`] while the binder is still at it, with whether anything has read a parameter's value.
///
/// A plan that read one made something of the value, a row count or a folded call, that the slot
/// no longer reaches, so a later value set into the slot would not reach it either. Atomic only
/// because a plan is shared between threads, and nothing reads the flag until the binder is done.
#[derive(Debug, Default)]
struct Watch {
    watched: Watched,
    read: AtomicBool,
}

impl Clone for Watch {
    fn clone(&self) -> Self {
        Self {
            watched: self.watched.clone(),
            read: AtomicBool::new(self.read.load(Ordering::Relaxed)),
        }
    }
}

impl Default for Plan {
    fn default() -> Self {
        Self::new()
    }
}

impl Plan {
    /// Direct read-only view of the embedded bound expression arena.
    #[must_use]
    pub fn expr_arena(&self) -> &brew_expr::ExprArena {
        &self.expressions
    }

    /// Direct mutable access to the embedded bound expression arena for expression rewriters.
    pub fn expr_arena_mut(&mut self) -> &mut brew_expr::ExprArena {
        &mut self.expressions
    }

    /// Registry version selected before binding, including calls later folded to constants.
    #[must_use]
    pub fn function_version(&self) -> Option<u64> {
        self.expressions.function_version()
    }
    /// Attach the binding environment's version before building expressions.
    pub fn set_function_version(&mut self, version: u64) {
        self.expressions.set_function_version(version)
    }
    /// Attach an already selected implementation to an arena-local identity token.
    pub fn bind_function(&mut self, function: brew_expr::function::BoundFunction) -> StrRef {
        self.expressions.bind_function(function)
    }
    /// Read a bound implementation by its arena identity; never resolves a SQL name.
    #[must_use]
    pub fn function(&self, name: StrRef) -> Option<&brew_expr::function::BoundFunction> {
        self.expressions.function(name)
    }
    /// SQL display spelling for a function token; identity stays in the bound lease.
    #[must_use]
    pub fn function_name(&self, name: StrRef) -> &str {
        self.expressions.function_name(name)
    }
    /// Whether a bound call has effects or cannot be treated as immutable.
    #[must_use]
    pub fn function_volatile(&self, name: StrRef) -> bool {
        self.expressions.function_volatile(name)
    }

    /// Whether two expressions of this plan are the same expression, by shape rather than by
    /// reference.
    #[must_use]
    pub fn same_expr(&self, left: ExprRef, right: ExprRef) -> bool {
        brew_expr::ExprAccess::same_expr(self, left, right)
    }

    /// An empty plan, which is one row and no columns.
    #[must_use]
    pub fn new() -> Self {
        let mut plan = Self::without_nodes();
        plan.add_node(logical::Dummy);
        plan
    }

    /// A plan with nothing in it at all, which is not a state anybody outside this crate can hold.
    ///
    /// The reader needs it: it builds the root from the text and would otherwise start from a
    /// [`crate::plan::Dummy`] that nothing points at, and an unreachable node in a freshly parsed plan is
    /// a difference between a plan and the same plan printed and read back.
    pub(crate) fn without_nodes() -> Self {
        Self {
            nodes: crate::plan::arena::OperatorArena::default(),
            node_spans: Vec::new(),
            expressions: brew_expr::ExprArena::default(),
            fields: Vec::new(),
            rows: Vec::new(),
            positions: Vec::new(),
            root: 0,
            measured: BTreeMap::new(),
            distincts: BTreeMap::new(),
            facts: BTreeMap::new(),
            zones: BTreeMap::new(),
            frequencies: BTreeMap::new(),
            presized: BTreeMap::new(),
            dense: BTreeMap::new(),
            ends: BTreeMap::new(),
            ascending: BTreeMap::new(),
            widths: BTreeMap::new(),
            clustered: BTreeSet::new(),
            grouped: BTreeSet::new(),
            mirrors: Vec::new(),
            reducers: Vec::new(),
            declined: Vec::new(),
            origins: Vec::new(),
            watch: None,
        }
    }

    /// The node the plan is rooted at.
    #[must_use]
    pub fn root(&self) -> NodeRef {
        self.root
    }

    /// Roots the plan at `node`.
    pub fn set_root(&mut self, node: NodeRef) {
        self.root = node;
    }

    /// The table column that each column of the result reads with no change, where there is one.
    /// Empty when the binder did not record them.
    #[must_use]
    pub fn origins(&self) -> &[Option<Origin>] {
        &self.origins
    }

    /// Records the table column of each column of the result.
    pub fn set_origins(&mut self, origins: Vec<Option<Origin>>) {
        self.origins = origins;
    }

    /// Starts noting which constants hold a parameter's value and which stored tables facts are
    /// read off, for a prepared statement that keeps its plan to run again with other values.
    pub fn watch_parameters(&mut self) {
        self.watch = Some(Box::default());
    }

    /// Appends the value `name` was given, noted as that parameter's when the plan is watched.
    pub fn add_parameter(&mut self, name: &str, value: Value) -> ValueRef {
        let reference = self.add_value(value);
        if let Some(watch) = &mut self.watch {
            watch.watched.slots.push((reference, name.to_owned()));
        }
        reference
    }

    /// Notes, when the plan is watched, that the facts of the stored table `names` were read for the
    /// table index `index`, with `ascending` as [`Self::set_facts`] was given it.
    pub fn note_table(&mut self, index: u32, names: [&str; 3], ascending: bool) {
        if let Some(watch) = &mut self.watch {
            watch.watched.tables.push((index, names.map(str::to_owned), ascending));
        }
    }

    /// Says the plan holds something the values of its parameters cannot be set into again, such
    /// as the instant `now()` was folded to.
    pub fn spoil_parameters(&mut self) {
        if let Some(watch) = &self.watch {
            watch.read.store(true, Ordering::Relaxed);
        }
    }

    /// Stops watching, and answers what was noted, or `None` when the plan was not watched or
    /// something read a parameter's value while it was.
    pub fn take_parameters(&mut self) -> Option<Watched> {
        let watch = self.watch.take()?;
        (!watch.read.load(Ordering::Relaxed)).then_some(watch.watched)
    }

    /// Sets the constant at `reference` to `value`, which is how a kept plan is given the values of
    /// another execution.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn set_value(&mut self, reference: ValueRef, value: Value) {
        self.expressions.set_value(reference, value)
    }

    /// Forgets every fact recorded about the table bound at `index`, so that they can be read again
    /// off a catalog whose rows have changed.
    pub fn forget_facts(&mut self, index: u32) {
        self.distincts.remove(&index);
        self.facts.remove(&index);
        self.zones.remove(&index);
        self.frequencies.remove(&index);
        self.ascending.remove(&index);
        self.widths.remove(&index);
    }

    /// Records what the binder found out about the table bound at `index`.
    ///
    /// Called once per bound table that anybody measured, and never called for one nobody did,
    /// because a table with no entry reads back as [`Stat::Unknown`] and that is the right answer
    /// for it. Recording [`Stat::Unknown`] explicitly would say the same thing and is allowed.
    pub fn measure(&mut self, index: u32, rows: Stat<u64>) {
        self.measured.insert(index, rows);
    }

    /// What the binder found out about the table bound at `index`, or [`Stat::Unknown`].
    #[must_use]
    pub fn measured(&self, index: u32) -> Stat<u64> {
        self.measured.get(&index).copied().unwrap_or(Stat::Unknown)
    }

    /// How many tables anybody measured, which is what a test about this asks.
    #[must_use]
    pub fn measured_count(&self) -> usize {
        self.measured.len()
    }

    /// Records how many distinct values the column called `column` of the table bound at `index`
    /// holds.
    ///
    /// Called only for the columns somebody counted, which behind a Parquet scan is the columns
    /// the writer stated a count for and is usually a handful of the low cardinality ones.
    ///
    /// A [`Stat`] and not a number, because a Parquet footer counts per row group and the question
    /// is about the column, so the two are the same number only where the file is one row group.
    pub fn measure_distinct(&mut self, index: u32, column: &str, distinct: Stat<u64>) {
        self.distincts.entry(index).or_default().insert(column.to_owned(), distinct);
    }

    /// Records what the stored table bound at `index` knows about its columns, which answers every
    /// column [`Self::measure_distinct`], [`Self::mark_ascending`] and [`Self::measure_width`] were
    /// not called for. `ascending` says whether its ascending columns count, since not every
    /// binder wants them.
    pub fn set_facts(&mut self, index: u32, facts: Arc<ColumnFacts>, ascending: bool) {
        self.facts.insert(index, (facts, ascending));
    }

    /// How many distinct values that column holds, where the binder counted.
    #[must_use]
    pub fn distinct_measured(&self, index: u32, column: &str) -> Stat<u64> {
        self.distincts
            .get(&index)
            .and_then(|columns| columns.get(column))
            .or_else(|| self.facts.get(&index).and_then(|(facts, _)| facts.distincts.get(column)))
            .copied()
            .unwrap_or(Stat::Unknown)
    }

    /// How many columns anybody counted, which is what a test about this asks.
    #[must_use]
    pub fn distinct_count(&self) -> usize {
        let facts = self.facts.values().map(|(facts, _)| facts.distincts.len());
        self.distincts.values().map(BTreeMap::len).chain(facts).sum()
    }

    /// Records what the table bound at `index` keeps as bounds per part of itself.
    ///
    /// Called only for a table something can answer for, which today is a `read_parquet` of a
    /// single file. A table with no entry answers `None` and the estimate falls back to the guess
    /// it made before there was anything better, which is the right answer for a store that keeps
    /// no bounds as well as for one nobody asked.
    pub fn set_zones(&mut self, index: u32, zones: Arc<dyn Zones>) {
        self.zones.insert(index, zones);
    }

    /// What the table bound at `index` keeps as bounds, where anything does.
    #[must_use]
    pub fn zones(&self, index: u32) -> Option<&Arc<dyn Zones>> {
        self.zones.get(&index)
    }

    /// How many tables carry bounds, which is what a test about this asks.
    #[must_use]
    pub fn zones_count(&self) -> usize {
        self.zones.len()
    }

    /// The bounds of the one table that has any, where exactly one does.
    ///
    /// For a caller that has a column name and no index to look it up by. The binder picking a
    /// partition width for a load is the one, and it is worth a method rather than a walk of the
    /// plan because the column bindings it holds point at the projection over the scan rather than
    /// at the scan, and following them back through a projection is a job for the optimizer.
    ///
    /// `None` for a plan with no bounds anywhere and for a plan with two, both of which mean the
    /// same thing to a caller that only has a name: there is no single store the name belongs to.
    /// A load reads one table or one file, so the case this answers is the case it is for, and a
    /// load that reads two gets the answer a load that reads none does.
    #[must_use]
    pub fn sole_zones(&self) -> Option<&Arc<dyn Zones>> {
        let mut found = self.zones.values();
        let only = found.next()?;
        found.next().is_none().then_some(only)
    }

    /// Records what the table bound at `index` counted about how common each of its values is.
    ///
    /// Called only for a store that keeps a frequency synopsis, which today is a native table. A
    /// table with no entry answers `None` and the estimate divides by the distinct count as it did
    /// before, which is the right answer for a store that counted nothing.
    pub fn set_frequencies(&mut self, index: u32, frequencies: Arc<dyn Frequencies>) {
        self.frequencies.insert(index, frequencies);
    }

    /// What the table bound at `index` counted per value, where anything did.
    #[must_use]
    pub fn frequencies(&self, index: u32) -> Option<&Arc<dyn Frequencies>> {
        self.frequencies.get(&index)
    }

    /// Gives the table bound at `fresh` everything the stores said about the one bound at `was`.
    ///
    /// For a pass that reads a table again under an index of its own. Every answer here is kept by
    /// table index, so a copy that is not given them reads back as a table nobody measured, and an
    /// equality on it falls back from the synopsis to the distinct count. In JOB 33a that turned
    /// the 84,843 companies with `country_code = '[us]'` into 1,093 and put them first in the order.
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

    /// How many tables carry a frequency synopsis, which is what a test about this asks.
    #[must_use]
    pub fn frequencies_count(&self) -> usize {
        self.frequencies.len()
    }

    /// Throws away everything the stores said about themselves, as if no store had said anything.
    ///
    /// This is `statistics = off` from `docs/specs/stats/09-measurement.md` section 9.3, and it is one
    /// method rather than a flag threaded through every consumer for a reason worth stating. A flag
    /// per consumer is a list somebody has to keep complete, and the consumer added next year is the
    /// one that is not on it. Taking the answers away instead means every consumer that exists and
    /// every consumer anybody writes later reads `None` or `Stat::Unknown` through the same door it
    /// already reads a real answer through, and takes the path it took before there was a directory
    /// worth asking. There is nothing to forget to do.
    ///
    /// What this does not reach is the row group and stripe skipping the readers do while the query
    /// runs, which reads a file's bounds rather than the plan's. That skipping cannot change an
    /// answer, only how long one takes, so the differential half of the ablation does not need it.
    /// The measurement half does, and it is not here yet.
    pub fn forget_statistics(&mut self) {
        self.zones.clear();
        self.frequencies.clear();
        self.distincts.clear();
        self.facts.clear();
        self.ascending.clear();
        self.widths.clear();
    }

    /// Records how many groups the aggregate binding its output to `index` is expected to produce.
    ///
    /// Written by one pass, `brew_optimizer`'s `presize`, and only for an aggregate whose count it got
    /// from a statistic it is willing to stand behind. An aggregate with no entry reads back `None`
    /// and its table grows the way it always did, which is the behaviour this whole entry is an
    /// optimization of.
    pub fn presize(&mut self, index: u32, groups: u64) {
        self.presized.insert(index, groups);
    }

    /// How many groups the aggregate binding its output to `index` is expected to produce, where
    /// anybody said.
    #[must_use]
    pub fn presized(&self, index: u32) -> Option<u64> {
        self.presized.get(&index).copied()
    }

    /// How many aggregates carry a group count, which is what a test about this asks.
    #[must_use]
    pub fn presized_count(&self) -> usize {
        self.presized.len()
    }

    /// Records the range the single integer grouping key of the aggregate at `index` lies inside.
    ///
    /// `low` is the smallest value the column can hold and `values` is how many values the range
    /// covers, so the largest is `low + values - 1`. Written by one pass, `brew_optimizer`'s `dense`, and
    /// only from a pair of ends a store really looked at.
    pub fn densify(&mut self, index: u32, low: i128, values: u64) {
        self.dense.insert(index, (low, values));
    }

    /// The range that aggregate's grouping key lies inside, where anybody said.
    #[must_use]
    pub fn dense(&self, index: u32) -> Option<(i128, u64)> {
        self.dense.get(&index).copied()
    }

    /// Records the ends of the one integer grouping key of the aggregate at `index`, in the shape
    /// [`Plan::densify`] takes, for a range too sparse for that but narrow enough to be a map.
    pub fn bound_key(&mut self, index: u32, low: i128, values: u64) {
        self.ends.insert(index, (low, values));
    }

    /// The ends that aggregate's grouping key lies inside, where anybody said.
    #[must_use]
    pub fn key_ends(&self, index: u32) -> Option<(i128, u64)> {
        self.ends.get(&index).copied()
    }

    /// How many aggregates carry a key range, which is what a test about this asks.
    #[must_use]
    pub fn dense_count(&self) -> usize {
        self.dense.len()
    }

    /// Records that the table bound to `index` stores its rows in ascending order of `column`,
    /// with no null in it.
    pub fn mark_ascending(&mut self, index: u32, column: &str) {
        self.ascending.entry(index).or_default().insert(column.to_owned());
    }

    /// Whether the table bound to `index` stores its rows in ascending order of `column`.
    #[must_use]
    pub fn ascending(&self, index: u32, column: &str) -> bool {
        self.ascending.get(&index).is_some_and(|columns| columns.contains(column))
            || self
                .facts
                .get(&index)
                .is_some_and(|(facts, ascending)| *ascending && facts.ascending.contains(column))
    }

    /// Records that a value of the string column called `column` of the table bound at `index` takes
    /// `bytes` bytes on average, counting only the values that are not null.
    pub fn measure_width(&mut self, index: u32, column: &str, bytes: u64) {
        self.widths.entry(index).or_default().insert(column.to_owned(), bytes);
    }

    /// How many bytes a value of that column takes on average, where the store said.
    #[must_use]
    pub fn width_measured(&self, index: u32, column: &str) -> Option<u64> {
        self.widths
            .get(&index)
            .and_then(|columns| columns.get(column))
            .or_else(|| self.facts.get(&index).and_then(|(facts, _)| facts.widths.get(column)))
            .copied()
    }

    /// Records that the aggregate binding its output to `index` sees its one key in ascending order.
    pub fn cluster(&mut self, index: u32) {
        self.clustered.insert(index);
    }

    /// Whether the aggregate binding its output to `index` sees its one key in ascending order.
    #[must_use]
    pub fn clustered(&self, index: u32) -> bool {
        self.clustered.contains(&index)
    }

    /// Records that the aggregate binding its output to `index` sees each value of its one key as
    /// a single run of rows, in whatever order the runs come.
    pub fn cluster_grouped(&mut self, index: u32) {
        self.clustered.insert(index);
        self.grouped.insert(index);
    }

    /// Whether the aggregate's key was clustered as grouped rather than as ascending, which is what
    /// tells the operator not to expect the key to go up.
    #[must_use]
    pub fn grouped(&self, index: u32) -> bool {
        self.grouped.contains(&index)
    }

    /// Records that the Parquet file at `path` was read directly and could have been mirrored.
    pub fn want_mirror(&mut self, path: &str, binary_as_string: bool, rows: u64) {
        let wanted = (path.to_string(), binary_as_string, rows);
        if !self.mirrors.contains(&wanted) {
            self.mirrors.push(wanted);
        }
    }

    /// The files [`Plan::want_mirror`] recorded, in the order the binder met them.
    #[must_use]
    pub fn wanted_mirrors(&self) -> &[(String, bool, u64)] {
        &self.mirrors
    }

    /// How many nodes are in the arena, reachable or not.
    #[must_use]
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// How many expressions are in the arena, reachable or not.
    #[must_use]
    pub fn expr_count(&self) -> usize {
        self.expressions.expr_count()
    }

    // Builders. Each one appends and hands back the index, which is why building bottom up gives
    // the backwards-reference invariant without anybody having to think about it.

    /// Appends a node.
    pub fn add_node(&mut self, node: impl crate::plan::arena::InsertOperator) -> NodeRef {
        let id = node.insert(self, Span::new(0, 0));
        let span = self
            .node(id)
            .inputs()
            .map(|child| self.node_span(child))
            .fold(Span::new(0, 0), merge_span);
        self.node_spans[id as usize] = span;
        id
    }

    /// Append a concrete operator with its original source range.
    pub fn add_node_at(&mut self, node: impl crate::plan::arena::InsertOperator, span: Span) -> NodeRef {
        node.insert(self, span)
    }

    pub(crate) fn insert_operator<T: crate::plan::LogicalOperator + Clone>(
        &mut self,
        node: T,
        span: Span,
    ) -> NodeRef {
        self.node_spans.push(span);
        self.nodes.push(node)
    }

    /// Replace one operator while retaining its logical identity and source range.
    pub fn replace_node(&mut self, at: NodeRef, node: impl crate::plan::arena::InsertOperator) {
        let old_span = self.node_spans[at as usize];
        let appended = node.insert(self, old_span);
        self.nodes.replace_position(at as usize, appended as usize);
        self.node_spans.pop();
    }

    /// Appends an expression and the type it evaluates to.
    pub fn add_expr(&mut self, expr: Expr, ty: LogicalType) -> ExprRef {
        self.expressions.add_expr(expr, ty)
    }

    /// Appends an expression and its type with the source range that produced it.
    pub fn add_expr_at(&mut self, expr: Expr, ty: LogicalType, span: Span) -> ExprRef {
        self.expressions.add_expr_at(expr, ty, span)
    }

    /// Appends a constant.
    pub fn add_value(&mut self, value: Value) -> ValueRef {
        self.expressions.add_value(value)
    }

    /// Appends a constant expression, taking its type from the value.
    ///
    /// The shorthand for the common case. A typed null needs [`Plan::add_expr`] with
    /// [`Expr::Constant`] instead, since a `NULL` literal knows its type from context and not from
    /// itself.
    pub fn add_constant(&mut self, value: Value) -> ExprRef {
        self.expressions.add_constant(value)
    }

    /// Interns a string, returning an existing entry if there is one.
    ///
    /// A linear scan, because a plan's string table is table names, column names and function
    /// names and runs to tens of entries. A hash map here would be a second copy of every string
    /// to save a scan nobody can measure.
    ///
    /// # Panics
    ///
    /// If the string table has more than `u32::MAX` entries. Every pool in the arena is indexed by
    /// a `u32` and the reference type says so, so a plan that large is not a plan this type can
    /// hold and there is nothing sensible to return instead.
    pub fn intern(&mut self, text: &str) -> StrRef {
        self.expressions.intern(text)
    }

    /// Appends a run to the expression list pool.
    pub fn add_expr_list(&mut self, exprs: &[ExprRef]) -> Slice {
        self.expressions.add_expr_list(exprs)
    }

    /// Appends a run to the name list pool.
    pub fn add_name_list(&mut self, names: &[StrRef]) -> Slice {
        self.expressions.add_name_list(names)
    }

    /// Appends a run to the field pool, which is what a scan's or a `VALUES`' output schema is.
    pub fn add_fields(&mut self, fields: &[Field]) -> Slice {
        extend(&mut self.fields, fields.iter().cloned())
    }

    /// Appends a run to the sort key pool.
    pub fn add_sort_keys(&mut self, keys: &[SortKey]) -> Slice {
        self.expressions.add_sort_keys(keys)
    }

    /// Appends a run to the `CASE` arm pool.
    pub fn add_arms(&mut self, arms: &[Arm]) -> Slice {
        self.expressions.add_arms(arms)
    }

    /// Appends a run to the row pool, each element itself a run of the expression list pool.
    pub fn add_rows(&mut self, rows: &[Slice]) -> Slice {
        extend(&mut self.rows, rows.iter().copied())
    }

    /// Appends a run to the column position pool.
    pub fn add_positions(&mut self, positions: &[u32]) -> Slice {
        extend(&mut self.positions, positions.iter().copied())
    }

    // Accessors. Every one panics on an out of range index rather than returning an option,
    // because a reference that does not resolve is a bug in whoever built the plan and the useful
    // thing to do with it is to stop at the place that would otherwise silently do nothing.

    /// The node at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn node(&self, reference: NodeRef) -> &dyn crate::plan::LogicalOperator {
        &self.nodes[reference as usize]
    }

    /// The expression at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn expr(&self, reference: ExprRef) -> &Expr {
        self.expressions.expr(reference)
    }

    /// The type the expression at `reference` evaluates to.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn expr_type(&self, reference: ExprRef) -> &LogicalType {
        self.expressions.expr_type(reference)
    }

    /// The source range carried by a node.
    #[must_use]
    pub fn node_span(&self, reference: NodeRef) -> Span {
        self.node_spans[reference as usize]
    }

    /// The source range carried by an expression.
    #[must_use]
    pub fn expr_span(&self, reference: ExprRef) -> Span {
        self.expressions.expr_span(reference)
    }

    /// The constant at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn value(&self, reference: ValueRef) -> &Value {
        if let Some(watch) = &self.watch
            && watch.watched.slots.iter().any(|&(slot, _)| slot == reference)
        {
            watch.read.store(true, Ordering::Relaxed);
        }
        self.expressions.value(reference)
    }

    /// The string at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn string(&self, reference: StrRef) -> &str {
        self.expressions.string(reference)
    }

    /// The expression run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn expr_list(&self, slice: Slice) -> &[ExprRef] {
        self.expressions.expr_list(slice)
    }

    /// The name run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn name_list(&self, slice: Slice) -> &[StrRef] {
        self.expressions.name_list(slice)
    }

    /// The field run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn field_list(&self, slice: Slice) -> &[Field] {
        &self.fields[slice.range()]
    }

    /// The sort key run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn sort_key_list(&self, slice: Slice) -> &[SortKey] {
        self.expressions.sort_key_list(slice)
    }

    /// The `CASE` arm run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn arm_list(&self, slice: Slice) -> &[Arm] {
        self.expressions.arm_list(slice)
    }

    /// The row run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn row_list(&self, slice: Slice) -> &[Slice] {
        &self.rows[slice.range()]
    }

    /// The column position run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn position_list(&self, slice: Slice) -> &[u32] {
        &self.positions[slice.range()]
    }

    // Rewriters. Two of them, both narrow on purpose. A pass that wants to change what an
    // expression computes adds a new expression and points at it, because the type of an
    // expression is stored beside it and a general `expr_mut` is a way to change one without the
    // other. These two cannot: a binding does not carry a type and a node does not have one.

    /// Rewrites one operator's expression roots through its logical contract.
    /// Existing references, input identities and source ranges are retained.
    ///
    /// # Panics
    /// If `reference` is outside the operator arena.
    pub fn rewrite_node_expressions(
        &mut self,
        reference: NodeRef,
        rewrite: &mut dyn FnMut(&mut Plan, ExprRef) -> ExprRef,
    ) {
        let mut operator = self.node(reference).snapshot();
        operator.rewrite_expressions(self, rewrite);
        if !self.node(reference).equals(operator.as_ref()) {
            self.replace_node(reference, operator);
        }
    }

    /// Points a column reference at a different column.
    ///
    /// What column pruning does after it narrows a scan, since dropping a column moves every column
    /// after it up. The type does not change, because it is the same column of the same operator
    /// read from a different position.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena, or if it is not a column reference, both of which are
    /// bugs in the pass rather than anything a plan can be.
    pub fn rebind(&mut self, reference: ExprRef, binding: ColumnBinding) {
        self.expressions.rebind(reference, binding)
    }

    /// Calls `found` for every lambda parameter one expression reads.
    ///
    /// The other half of [`Plan::read_columns`], which leaves parameters out because no operator
    /// has to keep them. Whatever runs a lambda's body does have to, since a body inside another
    /// body reads the outer one's parameters the way it reads a column.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn read_parameters(&self, reference: ExprRef, found: &mut impl FnMut(ColumnBinding)) {
        brew_expr::ExprAccess::read_parameters(self, reference, found)
    }

    /// Calls `visit` with every expression one expression is made of, one level down.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn for_each_operand(&self, reference: ExprRef, visit: &mut impl FnMut(ExprRef)) {
        brew_expr::ExprAccess::for_each_operand(self, reference, visit)
    }

    /// Calls `found` for every column one expression reads, with the reference that reads it.
    ///
    /// The reference and not only the binding, because a caller that has to write one of these
    /// columns down somewhere else needs its type and its span, and the plan records both per
    /// expression rather than per binding.
    ///
    /// This lives here rather than in a pass because more than one crate asks the question and
    /// there is one match arm per `Expr` variant, so a variant added and forgotten about should be
    /// a compile error in one file instead of several.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn read_columns(&self, reference: ExprRef, found: &mut impl FnMut(ExprRef, ColumnBinding)) {
        brew_expr::ExprAccess::read_columns(self, reference, found)
    }

    /// Calls `found` for every column one node reads, not counting the nodes under it.
    ///
    /// The node on its own rather than the subtree, because a caller asking where a column is read
    /// wants one node at a time and the walk down is its own business. [`Self::subtree_columns`] is
    /// the walk down for a caller that wants the whole of one.
    ///
    /// Each logical operator supplies its expression roots through the common contract, so
    /// extension operators participate in the same column traversal.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn node_columns(&self, at: NodeRef, found: &mut impl FnMut(ExprRef, ColumnBinding)) {
        // The row id counts as a column this node reads, for the reason the fetch's row does:
        // it is an input to the operator rather than something it hands on.

        // An end that is not a number reads a column, and in a correlated subquery that column
        // can be one of the outer row.

        self.node(at).visit_expressions(self, &mut |expr, _scope| self.read_columns(expr, found));
    }

    /// Calls `found` for every column read anywhere in the subtree rooted at `at`.
    ///
    /// A caller rewriting what one operator's rows mean has to reach every reference underneath it,
    /// and reaching them by looping over the arena would reach the ones above it too, since the
    /// arena holds one plan and not one subtree.
    ///
    /// A `CteScan` is a leaf here. What it reads is somewhere else in the plan and a caller that
    /// followed it would be rewriting a definition this subtree does not own.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn subtree_columns(&self, at: NodeRef, found: &mut impl FnMut(ExprRef, ColumnBinding)) {
        self.node_columns(at, found);
        for child in self.node(at).inputs() {
            self.subtree_columns(child, found);
        }
    }

    /// Adds a join tree to the pool and hands back its position, for a [`crate::plan::Consistent`].
    ///
    /// # Panics
    ///
    /// If the pool already holds `u32::MAX` of them.
    pub fn add_reducer(&mut self, reducer: Reducer) -> u32 {
        self.reducers.push(reducer);
        u32::try_from(self.reducers.len() - 1).expect("fewer than u32::MAX join trees")
    }

    /// The join tree at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the pool.
    #[must_use]
    pub fn reducer(&self, reference: u32) -> &Reducer {
        &self.reducers[reference as usize]
    }

    /// Writes down why a rewrite into a [`crate::plan::Consistent`] was declined, once per reason.
    ///
    /// Once rather than per call, because the passes run twice in a debug build and a note that was
    /// written again on the second run would say the same thing twice.
    pub fn note_declined(&mut self, reason: String) {
        if !self.declined.contains(&reason) {
            self.declined.push(reason);
        }
    }

    /// Every reason written down by [`Plan::note_declined`], in the order they were first written.
    #[must_use]
    pub fn declined(&self) -> &[String] {
        &self.declined
    }

    /// The node at `reference`, to be rewritten in place.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn node_mut(&mut self, reference: NodeRef) -> &mut dyn crate::plan::LogicalOperator {
        &mut self.nodes[reference as usize]
    }

    /// Checks the plan invariant.
    ///
    /// `docs/specs/09-optimizer.md` section 9.1 says every pass preserves an invariant that is checked in
    /// debug builds, and this is that check. It is not a type checker and it does not know what
    /// any function returns. What it knows is what this crate can get wrong on its own: an index
    /// that points at nothing, an index that points forwards and could therefore be a cycle, a
    /// projection with more expressions than names, a ragged `VALUES`, a filter on something that
    /// is not boolean, a one-armed conjunction, and an aggregate somewhere an aggregate cannot be.
    ///
    /// Every one of those is a bug that produces a wrong answer or a hang rather than an error, and
    /// `docs/specs/16-testing.md` section 16.9 is specifically about not shipping the first kind.
    ///
    /// # Errors
    ///
    /// With a message naming the node or expression index that broke the rule, because the useful
    /// question about a malformed plan is always which part of it.
    ///
    /// # Panics
    ///
    /// If a pool has more than `u32::MAX` entries, which is the same bound every reference in the
    /// arena already carries.
    pub fn validate(&self) -> Result<()> {
        if self.nodes.len() != self.node_spans.len() {
            return Err(Error::internal(format!(
                "the plan has {} nodes and {} node spans",
                self.nodes.len(),
                self.node_spans.len()
            )));
        }
        self.expressions.validate()?;
        self.validate_logical_expressions()?;
        if self.root as usize >= self.nodes.len() {
            return Err(Error::internal(format!(
                "the plan is rooted at node {} and has {} nodes",
                self.root,
                self.nodes.len()
            )));
        }
        for index in 0..self.nodes.len() {
            self.validate_node(u32::try_from(index).expect("index came from a length"))?;
        }
        Ok(())
    }

    /// Reject execution input slots at a logical-planning boundary in constant time.
    ///
    /// # Errors
    /// If the arena contains a physical input reference, even in an unreachable expression.
    pub fn validate_logical_expressions(&self) -> Result<()> {
        if self.expressions.has_input_slots() {
            return Err(Error::internal("logical plan contains a physical input slot"));
        }
        Ok(())
    }

    fn validate_node(&self, reference: NodeRef) -> Result<()> {
        // One, or two for a key over two columns, because the shape this node names is the
        // equalities of a declared relationship. Anything more is a filter the rewrite
        // should have left above the join, and accepting one here would mean silently
        // dropping it.

        // Section 5.2's four. Right and full need the parent rows nothing pointed at,
        // which is the backward direction, and the rest are not joins over a key at all.

        // Same rule as the plain limit above. A share that skipped every row would answer
        // nothing and say nothing about why.

        // Ties are the rows after the last one counted, so there has to be a count, and
        // the offset is the same rule as for a plain limit.

        // Not a bound the query could have written, and a limit that skipped every row
        // would be a silent wrong answer rather than a failure further down.

        let node = self.node(reference);
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", node.keyword())))
        };
        for child in node.inputs() {
            if child >= reference {
                return Err(Error::internal(format!(
                    "node {reference} has child {child}, which is not behind it"
                )));
            }
        }
        node.validate(self, reference)?;

        // An aggregate is legal only as a direct element of an Aggregate node's aggregate list,
        // per the note on Expr::Aggregate. Everything else that reaches one is a plan the printer
        // would emit and the reader would misread as a scalar function, which is a wrong answer
        // rather than an error.
        for crate::plan::ExpressionRoot { expression: expr, scope } in self.top_level_exprs(node) {
            let aggregate_allowed = scope == crate::plan::ExpressionScope::Aggregate;
            let window_allowed = scope == crate::plan::ExpressionScope::Window;
            self.checked_expr(expr, reference)?;
            if window_allowed && let Expr::Window { args, filter, order, .. } = *self.expr(expr) {
                let keys: Vec<ExprRef> =
                    self.sort_key_list(order).iter().map(|key| key.expr).collect();
                let nested =
                    self.expr_list(args).iter().chain(filter.iter()).chain(keys.iter()).any(
                        |&child| self.reaches_a_window(child) || self.reaches_an_aggregate(child),
                    );
                if nested {
                    return fail("has a window or aggregate inside a window function");
                }
                continue;
            }
            if self.reaches_a_window(expr) {
                return fail("has a window function outside a window list");
            }
            if aggregate_allowed && let Expr::Aggregate { args, filter, .. } = *self.expr(expr) {
                let nested = self
                    .expr_list(args)
                    .iter()
                    .chain(filter.iter())
                    .any(|&child| self.reaches_an_aggregate(child));
                if nested {
                    return fail("has an aggregate inside an aggregate");
                }
                continue;
            }
            if self.reaches_an_aggregate(expr) {
                return fail("has an aggregate outside an aggregate list");
            }
        }
        Ok(())
    }

    /// Every expression root held directly by an operator, with its evaluation scope.
    /// Pool references must be valid; validation checks them before calling this visitor.
    #[must_use]
    pub fn top_level_exprs(&self, node: &dyn crate::plan::LogicalOperator) -> Vec<crate::plan::ExpressionRoot> {
        // The ends of a limit hold an expression only when the query wrote something the
        // binder could not work out, which is a column read off the row the limit is given.

        let mut expressions = Vec::new();
        node.visit_expressions(self, &mut |expression, scope| {
            expressions.push(crate::plan::ExpressionRoot { expression, scope })
        });
        expressions
    }

    /// Whether an aggregate is anywhere in this expression, itself included.
    ///
    /// A plain recursion terminates because operands point backwards, which is checked before this
    /// runs.
    fn reaches_an_aggregate(&self, reference: ExprRef) -> bool {
        match *self.expr(reference) {
            Expr::Aggregate { .. } => true,
            Expr::Window { args, filter, order, .. } => {
                self.expr_list(args).iter().any(|&child| self.reaches_an_aggregate(child))
                    || filter.is_some_and(|child| self.reaches_an_aggregate(child))
                    || self
                        .sort_key_list(order)
                        .iter()
                        .any(|key| self.reaches_an_aggregate(key.expr))
            }
            Expr::Column(_) | Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => false,
            Expr::Cast { input, .. } | Expr::Lambda { body: input, .. } => {
                self.reaches_an_aggregate(input)
            }
            Expr::Compare { left, right, .. } => {
                self.reaches_an_aggregate(left) || self.reaches_an_aggregate(right)
            }
            Expr::Conjunction { children: list, .. } | Expr::Function { args: list, .. } => {
                self.expr_list(list).iter().any(|&child| self.reaches_an_aggregate(child))
            }
            Expr::Case { arms, otherwise } => {
                self.arm_list(arms).iter().any(|arm| {
                    self.reaches_an_aggregate(arm.when) || self.reaches_an_aggregate(arm.then)
                }) || otherwise.is_some_and(|child| self.reaches_an_aggregate(child))
            }
        }
    }

    fn reaches_a_window(&self, reference: ExprRef) -> bool {
        match *self.expr(reference) {
            Expr::Window { .. } => true,
            Expr::Column(_) | Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => false,
            Expr::Cast { input, .. } | Expr::Lambda { body: input, .. } => {
                self.reaches_a_window(input)
            }
            Expr::Compare { left, right, .. } => {
                self.reaches_a_window(left) || self.reaches_a_window(right)
            }
            Expr::Conjunction { children, .. }
            | Expr::Function { args: children, .. }
            | Expr::Aggregate { args: children, filter: None, .. } => {
                self.expr_list(children).iter().any(|&child| self.reaches_a_window(child))
            }
            Expr::Aggregate { args, filter: Some(filter), .. } => {
                self.expr_list(args).iter().any(|&child| self.reaches_a_window(child))
                    || self.reaches_a_window(filter)
            }
            Expr::Case { arms, otherwise } => {
                self.arm_list(arms)
                    .iter()
                    .any(|arm| self.reaches_a_window(arm.when) || self.reaches_a_window(arm.then))
                    || otherwise.is_some_and(|child| self.reaches_a_window(child))
            }
        }
    }

    // Operators validate their own fields without exposing the owning pools.
    pub(crate) fn string_count(&self) -> usize {
        self.expressions.string_count()
    }
    pub(crate) fn name_count(&self) -> usize {
        self.expressions.name_count()
    }
    pub(crate) fn sort_key_count(&self) -> usize {
        self.expressions.sort_key_count()
    }
    pub(crate) fn row_count(&self) -> usize {
        self.rows.len()
    }
    pub(crate) fn position_count(&self) -> usize {
        self.positions.len()
    }
    pub(crate) fn reducer_count(&self) -> usize {
        self.reducers.len()
    }

    pub(crate) fn checked_expr(&self, reference: ExprRef, node: NodeRef) -> Result<()> {
        if reference as usize >= self.expressions.expr_count() {
            return Err(Error::internal(format!(
                "node {node} names expression {reference}, which is not in the arena"
            )));
        }
        Ok(())
    }

    pub(crate) fn checked_expr_list(&self, slice: Slice, owner: u32) -> Result<&[ExprRef]> {
        self.expressions.checked_expr_list(slice, owner)
    }

    pub(crate) fn checked_field_list(&self, slice: Slice, owner: u32) -> Result<&[Field]> {
        let end = slice.start as usize + slice.len as usize;
        if end > self.fields.len() {
            return Err(Error::internal(format!(
                "{owner} names a field run that is not in the pool"
            )));
        }
        Ok(self.field_list(slice))
    }
}

/// Appends and hands back the index, which is the only place a pool length becomes a reference.
///
/// # Panics
///
/// If the pool has more than `u32::MAX` entries, which is a plan of four billion nodes and is a
/// bug somewhere upstream rather than a query anybody wrote.
fn merge_span(left: Span, right: Span) -> Span {
    match (left.is_empty(), right.is_empty()) {
        (true, _) => right,
        (_, true) => left,
        (false, false) => Span::new(left.start.min(right.start), left.end.max(right.end)),
    }
}

/// Appends a run and hands back the slice that names it.
///
/// # Panics
///
/// If the arena grows beyond the `u32` reference range.
fn extend<T>(pool: &mut Vec<T>, items: impl Iterator<Item = T>) -> Slice {
    let start = u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries");
    pool.extend(items);
    let len =
        u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries") - start;
    Slice { start, len }
}

impl brew_expr::ExprAccess for Plan {
    fn expr(&self, reference: ExprRef) -> &Expr {
        self.expr(reference)
    }
    fn expr_type(&self, reference: ExprRef) -> &LogicalType {
        self.expr_type(reference)
    }
    fn expr_span(&self, reference: ExprRef) -> Span {
        self.expr_span(reference)
    }
    fn value(&self, reference: ValueRef) -> &Value {
        self.value(reference)
    }
    fn string(&self, reference: StrRef) -> &str {
        self.string(reference)
    }
    fn expr_list(&self, slice: Slice) -> &[ExprRef] {
        self.expr_list(slice)
    }
    fn name_list(&self, slice: Slice) -> &[StrRef] {
        self.name_list(slice)
    }
    fn sort_key_list(&self, slice: Slice) -> &[SortKey] {
        self.sort_key_list(slice)
    }
    fn arm_list(&self, slice: Slice) -> &[Arm] {
        self.arm_list(slice)
    }
    fn function(&self, name: StrRef) -> Option<&brew_expr::function::BoundFunction> {
        self.function(name)
    }
    fn function_version(&self) -> Option<u64> {
        self.function_version()
    }
}

#[cfg(test)]
mod tests {
    use crate as logical;
    use crate::plan::JoinKind;

    use super::*;
    use brew_expr::{ColumnBinding, CompareOp};

    #[test]
    fn a_fresh_plan_is_a_valid_plan() {
        let plan = Plan::new();
        assert_eq!(*plan.node(plan.root()), logical::Dummy);
        plan.validate().expect("an empty plan is one row and no columns, which is legal");
    }

    #[test]
    fn every_node_and_expression_carries_a_span_through_an_in_place_rewrite() {
        let mut plan = Plan::new();
        let expr = plan.add_expr_at(
            Expr::Column(ColumnBinding::new(7, 0)),
            LogicalType::Integer,
            Span::new(7, 12),
        );
        let node = plan
            .add_node_at(logical::Filter { input: plan.root(), predicate: expr }, Span::new(0, 18));
        let root = plan.root();
        let exprs = plan.add_expr_list(&[expr]);
        plan.replace_node(
            node,
            Box::new(logical::Project { input: root, index: 9, exprs, names: Slice::EMPTY })
                as Box<dyn crate::plan::LogicalOperator>,
        );
        assert_eq!(plan.expr_span(expr), Span::new(7, 12));
        assert_eq!(plan.node_span(node), Span::new(0, 18));
        assert_eq!(plan.node_spans.len(), plan.nodes.len());
        plan.expressions.validate().expect("expression pools remain aligned");
    }

    #[test]
    fn interning_the_same_string_twice_gives_the_same_reference() {
        let mut plan = Plan::new();
        let first = plan.intern("hits");
        let second = plan.intern("hits");
        let other = plan.intern("visits");
        assert_eq!(first, second);
        assert_ne!(first, other);
        assert_eq!(plan.string(first), "hits");
    }

    #[test]
    fn a_constant_takes_its_type_from_its_value() {
        let mut plan = Plan::new();
        let one = plan.add_constant(Value::Integer(1));
        assert_eq!(*plan.expr_type(one), LogicalType::Integer);
        plan.validate().expect("a constant that agrees with itself is valid");
    }

    /// The one case where a constant's stored type is allowed to differ from the value's, because
    /// `NULL::VARCHAR` is a varchar expression holding an untyped null.
    #[test]
    fn a_typed_null_is_allowed_to_disagree_with_its_value() {
        let mut plan = Plan::new();
        let null = plan.add_value(Value::Null);
        plan.add_expr(Expr::Constant(null), LogicalType::Varchar);
        plan.validate().expect("a typed null is the point of carrying types separately");
    }

    #[test]
    fn a_constant_that_disagrees_with_its_value_is_caught() {
        let mut plan = Plan::new();
        let value = plan.add_value(Value::Integer(1));
        plan.add_expr(Expr::Constant(value), LogicalType::Varchar);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("disagrees"), "unhelpful message: {message}");
    }

    #[test]
    fn a_filter_on_something_that_is_not_boolean_is_caught() {
        let mut plan = Plan::new();
        let one = plan.add_constant(Value::Integer(1));
        let filter = plan.add_node(logical::Filter { input: 0, predicate: one });
        plan.set_root(filter);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("BOOLEAN"), "unhelpful message: {message}");
    }

    #[test]
    fn a_projection_with_more_expressions_than_names_is_caught() {
        let mut plan = Plan::new();
        let one = plan.add_constant(Value::Integer(1));
        let two = plan.add_constant(Value::Integer(2));
        let exprs = plan.add_expr_list(&[one, two]);
        let name = plan.intern("a");
        let names = plan.add_name_list(&[name]);
        let project = plan.add_node(logical::Project { input: 0, index: 1, exprs, names });
        plan.set_root(project);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("names and expressions"), "unhelpful message: {message}");
    }

    #[test]
    fn a_ragged_values_is_caught() {
        let mut plan = Plan::new();
        let one = plan.add_constant(Value::Integer(1));
        let two = plan.add_constant(Value::Integer(2));
        let wide = plan.add_expr_list(&[one, two]);
        let narrow = plan.add_expr_list(&[one]);
        let rows = plan.add_rows(&[wide, narrow]);
        let columns = plan.add_fields(&[
            Field::new("a", LogicalType::Integer),
            Field::new("b", LogicalType::Integer),
        ]);
        let values = plan.add_node(logical::Values { index: 0, columns, rows });
        plan.set_root(values);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("number of columns"), "unhelpful message: {message}");
    }

    #[test]
    fn an_aggregate_outside_an_aggregate_list_is_caught() {
        let mut plan = Plan::new();
        let name = plan.intern("count_star");
        let count = plan.add_expr(
            Expr::Aggregate { name, args: Slice::EMPTY, distinct: false, filter: None },
            LogicalType::BigInt,
        );
        let zero = plan.add_constant(Value::BigInt(0));
        let compare = plan.add_expr(
            Expr::Compare { op: CompareOp::Greater, left: count, right: zero },
            LogicalType::Boolean,
        );
        let filter = plan.add_node(logical::Filter { input: 0, predicate: compare });
        plan.set_root(filter);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("aggregate outside"), "unhelpful message: {message}");
    }

    #[test]
    fn an_aggregate_inside_an_aggregate_list_is_fine() {
        let mut plan = Plan::new();
        let name = plan.intern("count_star");
        let count = plan.add_expr(
            Expr::Aggregate { name, args: Slice::EMPTY, distinct: false, filter: None },
            LogicalType::BigInt,
        );
        let aggregates = plan.add_expr_list(&[count]);
        let aggregate = plan.add_node(logical::Aggregate {
            input: 0,
            index: 1,
            groups: Slice::EMPTY,
            aggregates,
        });
        plan.set_root(aggregate);
        plan.validate().expect("this is the one place an aggregate belongs");
    }

    #[test]
    fn a_window_function_outside_a_window_list_is_caught() {
        let mut plan = Plan::new();
        let name = plan.intern("row_number");
        let call = plan.add_expr(
            Expr::Window {
                name,
                args: Slice::EMPTY,
                distinct: false,
                filter: None,
                ignore_nulls: false,
                order: Slice::EMPTY,
            },
            LogicalType::BigInt,
        );
        let exprs = plan.add_expr_list(&[call]);
        let label = plan.intern("n");
        let names = plan.add_name_list(&[label]);
        let project = plan.add_node(logical::Project { input: 0, index: 1, exprs, names });
        plan.set_root(project);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("window function outside"), "unhelpful message: {message}");
    }

    /// A link join reads one forward link per child row, and both halves of that sentence are
    /// checked here. A kind a forward link cannot answer is refused, because right and full need
    /// the parent rows nothing pointed at and a forward link is not asked that question. More than
    /// two conditions is refused, because the conditions are the link's key and no key is wider.
    #[test]
    fn a_link_join_is_refused_for_what_a_forward_link_cannot_answer() {
        let refused = |kind, count: usize| {
            let mut plan = Plan::new();
            let left = plan.add_expr(Expr::Column(ColumnBinding::new(0, 0)), LogicalType::BigInt);
            let on = plan.add_expr(
                Expr::Compare { op: CompareOp::Equal, left, right: left },
                LogicalType::Boolean,
            );
            let conditions = plan.add_expr_list(&vec![on; count]);
            let rid = plan.add_expr(Expr::Column(ColumnBinding::new(0, 1)), LogicalType::BigInt);
            let child = plan.add_node(logical::Dummy);
            let parent = plan.add_node(logical::Dummy);
            let join = plan.add_node(logical::LinkJoin {
                child,
                parent,
                kind,
                conditions,
                rid,
                keyed: false,
            });
            plan.set_root(join);
            plan.validate().map(|()| String::new()).unwrap_or_else(|error| error.to_string())
        };

        for kind in [JoinKind::Right, JoinKind::Full, JoinKind::Mark, JoinKind::Positional] {
            let message = refused(kind, 1);
            assert!(
                message.contains("a forward link cannot answer"),
                "{kind:?} was allowed: {message}"
            );
        }
        for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Semi, JoinKind::Anti] {
            assert_eq!(refused(kind, 1), "", "{kind:?} is one of section 5.2's four");
        }
        assert_eq!(refused(JoinKind::Inner, 2), "", "two is a key over two columns");
        let message = refused(JoinKind::Inner, 3);
        assert!(message.contains("a relationship's key"), "unhelpful message: {message}");
        let message = refused(JoinKind::Inner, 0);
        assert!(message.contains("a relationship's key"), "unhelpful message: {message}");
    }

    /// The backwards-reference rule is what makes a cycle impossible, so the check for it has to
    /// actually fire rather than being a comment about how nobody would do that.
    #[test]
    fn a_node_that_refers_to_itself_is_caught() {
        let mut plan = Plan::new();
        let filter = plan.add_node(logical::Filter { input: 0, predicate: 0 });
        let one = plan.add_constant(Value::Boolean(true));
        plan.replace_node(
            (filter as usize) as u32,
            Box::new(logical::Filter { input: filter, predicate: one })
                as Box<dyn crate::plan::LogicalOperator>,
        );
        plan.set_root(filter);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("not behind it"), "unhelpful message: {message}");
    }

    #[test]
    fn an_expression_that_refers_forwards_is_caught() {
        let mut plan = Plan::new();
        let left = plan.add_constant(Value::Integer(1));
        let forward = u32::try_from(plan.expr_count()).unwrap() + 1;
        plan.add_expr_at(
            Expr::Compare { op: CompareOp::Equal, left, right: forward },
            LogicalType::Boolean,
            Span::new(0, 0),
        );
        plan.add_constant(Value::Integer(2));
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("not behind it"), "unhelpful message: {message}");
    }

    #[test]
    fn a_root_that_is_not_in_the_arena_is_caught() {
        let mut plan = Plan::new();
        plan.set_root(17);
        let message = plan.validate().unwrap_err().to_string();
        assert!(message.contains("rooted at node 17"), "unhelpful message: {message}");
    }

    #[test]
    fn a_table_nobody_measured_reads_back_as_unknown_rather_than_as_zero() {
        // The difference is the whole reason this is a map and not a vector of counts. A table of
        // no rows and a table nobody counted are not the same table, and an optimizer that reads
        // the second as the first will build its hash table from the wrong side.
        let plan = Plan::new();
        assert_eq!(plan.measured(0), Stat::Unknown);
        assert_eq!(plan.measured_count(), 0);
    }

    #[test]
    fn what_the_binder_measured_comes_back_the_way_it_went_in() {
        let mut plan = Plan::new();
        plan.measure(4, Stat::exact(4096, brew_common::Provenance::RowCount));
        assert_eq!(plan.measured(4), Stat::exact(4096, brew_common::Provenance::RowCount));
        assert_eq!(plan.measured(5), Stat::Unknown);
        assert_eq!(plan.measured_count(), 1);
    }

    #[test]
    fn a_counted_column_comes_back_by_name_and_an_uncounted_one_comes_back_as_nothing() {
        // The name and the index both have to match, because two scans in one query can produce a
        // column of the same name and they are not the same column.
        let mut plan = Plan::new();
        plan.measure_distinct(
            4,
            "n_nationkey",
            Stat::exact(25, brew_common::Provenance::Dictionary),
        );
        assert_eq!(
            plan.distinct_measured(4, "n_nationkey"),
            Stat::exact(25, brew_common::Provenance::Dictionary)
        );
        assert_eq!(plan.distinct_measured(4, "n_name"), Stat::Unknown);
        assert_eq!(plan.distinct_measured(5, "n_nationkey"), Stat::Unknown);
        assert_eq!(plan.distinct_count(), 1);
    }

    /// A store that says it has one column called `d` and that a filter on it leaves 42 rows.
    #[derive(Debug)]
    struct Stub;

    impl Zones for Stub {
        fn column(&self, name: &str) -> Option<usize> {
            (name == "d").then_some(0)
        }

        fn surviving(&self, _tests: &[brew_common::bounds::Test]) -> Option<u64> {
            Some(42)
        }

        fn spread(
            &self,
            tests: &[brew_common::bounds::Test],
        ) -> Option<brew_common::bounds::Spread> {
            Some(brew_common::bounds::Spread { fraction: 0.5, read: tests.len() })
        }

        fn extreme(
            &self,
            _column: usize,
            _end: brew_common::bounds::End,
        ) -> Stat<brew_common::bounds::Bound> {
            Stat::Unknown
        }

        fn nulls(&self, _column: usize) -> Stat<u64> {
            Stat::Unknown
        }
    }

    #[test]
    fn a_table_with_no_bounds_recorded_answers_nothing_and_is_not_an_empty_set_of_bounds() {
        // Same distinction as the row counts above. A store nobody asked and a store that rules
        // nothing out are different, and the estimator falls back to its guess only for the first.
        let mut plan = Plan::new();
        assert!(plan.zones(0).is_none());
        assert_eq!(plan.zones_count(), 0);
        plan.set_zones(3, Arc::new(Stub));
        assert!(plan.zones(3).is_some());
        assert!(plan.zones(4).is_none(), "the index has to match, two scans are two stores");
        assert_eq!(plan.zones_count(), 1);
    }

    /// A store that says it counted one column called `d` and that one value holds 7 of its rows.
    #[derive(Debug)]
    struct Common;

    impl Frequencies for Common {
        fn column(&self, name: &str) -> Option<usize> {
            (name == "d").then_some(0)
        }

        fn rows(&self) -> u64 {
            100
        }

        fn rows_with(&self, _column: usize, _value: &brew_common::bounds::Bound) -> Stat<u64> {
            Stat::exact(7, brew_common::stat::Provenance::FrequencySynopsis)
        }

        fn remainder(&self, _column: usize) -> Option<brew_common::bounds::Remainder> {
            None
        }
    }

    #[test]
    fn a_table_with_no_counts_recorded_answers_nothing_and_is_not_a_store_that_counted_zero() {
        let mut plan = Plan::new();
        assert!(plan.frequencies(0).is_none());
        assert_eq!(plan.frequencies_count(), 0);
        plan.set_frequencies(3, Arc::new(Common));
        assert!(plan.frequencies(3).is_some());
        assert!(plan.frequencies(4).is_none(), "the index has to match, two scans are two stores");
        assert_eq!(plan.frequencies_count(), 1);
    }

    #[test]
    fn the_store_recorded_for_a_table_is_the_one_that_answers_for_it() {
        let mut plan = Plan::new();
        plan.set_zones(0, Arc::new(Stub));
        let zones = plan.zones(0).expect("just recorded");
        assert_eq!(zones.column("d"), Some(0));
        assert_eq!(zones.column("e"), None);
        assert_eq!(zones.surviving(&[]), Some(42));
    }

    #[test]
    fn a_column_binding_is_two_numbers_and_nothing_else() {
        let binding = ColumnBinding::new(3, 7);
        assert_eq!(binding.table, 3);
        assert_eq!(binding.column, 7);
        assert_eq!(size_of::<ColumnBinding>(), 8);
    }
}
