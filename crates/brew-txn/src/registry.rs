//! Database-wide claims, wait-die ordering and changes visible to older snapshots.
use brew_catalog::QualifiedName;
use brew_common::Error;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

/// Which rows the open transactions have written, and which rows were committed since the oldest
/// of them took its snapshot. One per database.
#[derive(Debug, Default)]
pub(crate) struct Registry {
    next: u64,
    open: HashMap<u64, Claims>,
    done: Vec<Done>,
}

/// The [`Registry`] and what a write waiting on one of its transactions sleeps on. One per
/// database.
#[derive(Debug, Default)]
pub(crate) struct Board {
    registry: Mutex<Registry>,
    /// Told whenever a transaction ends.
    ended: Condvar,
}

impl Board {
    pub(crate) fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// [`Registry::end`], waking whoever waits for a transaction to end.
    pub(crate) fn end(&self, me: u64, committed: bool) {
        self.lock().end(me, committed);
        self.ended.notify_all();
    }

    /// Waits until transaction `holder` has ended or `deadline` has passed, and says which.
    pub(crate) fn wait_for(&self, holder: u64, deadline: Instant) -> bool {
        let mut registry = self.lock();
        while registry.open.contains_key(&holder) {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            registry = self
                .ended
                .wait_timeout(registry, deadline - now)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        true
    }
}

/// What a write met in [`Registry::clashes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Clash {
    /// A row the open transaction of this id holds.
    Open(u64),
    /// A row committed after the writer's snapshot, which waiting cannot help.
    Done,
}

/// What one open transaction has written.
#[derive(Debug, Default)]
struct Claims {
    /// The revision its snapshot was taken at.
    at: u64,
    /// By table, updated and deleted rows together, apart for each set of columns written and for
    /// deltas.
    tables: HashMap<i64, Vec<Marks>>,
    /// The tables it created, whose names nobody else may create until it is done.
    creating: Vec<QualifiedName>,
    /// The tables it altered or made a trigger on, which nobody else may do either to until it is
    /// done.
    holding: Vec<QualifiedName>,
}

/// Rows of one table, numbered in one frame.
#[derive(Debug, Clone)]
pub struct Marks {
    /// The frame the numbers are in. See `Table::frame`.
    pub(crate) frame: u64,
    pub(crate) rows: BTreeSet<u64>,
    /// Every row, for a write that could not say which.
    pub(crate) all: bool,
    /// The columns written, or `None` for every one, which is what a delete and any write that
    /// does not say are.
    pub(crate) columns: Option<Box<[usize]>>,
    /// Whether the write only added to the columns, which two writers can both do to a row and
    /// both commit, see [`merge`].
    pub(crate) delta: bool,
}

impl Marks {
    /// Every column of `rows` in `frame`, or of every row when `all` says so.
    pub(crate) fn rows(frame: u64, rows: BTreeSet<u64>, all: bool) -> Self {
        Self { frame, rows, all, columns: None, delta: false }
    }

    /// Whether these rows and `other` share one that the two writes cannot both make.
    ///
    /// Two deltas never meet, since each adds to what the other left, `08-concurrency.md`
    /// section 8.5. A delta and any other write meet only in a column they both write, and two
    /// other writes meet in any row they share, as the pin's do.
    fn meets(&self, other: &Self) -> bool {
        if self.delta && other.delta {
            return false;
        }
        if (self.delta || other.delta)
            && let (Some(mine), Some(theirs)) = (&self.columns, &other.columns)
            && !mine.iter().any(|column| theirs.contains(column))
        {
            return false;
        }
        self.shares(other)
    }

    /// Whether these rows and `other` share one, whatever was written to it.
    fn shares(&self, other: &Self) -> bool {
        if self.all || other.all {
            return true;
        }
        if self.frame != other.frame {
            return false;
        }
        let (small, large) =
            if self.rows.len() <= other.rows.len() { (self, other) } else { (other, self) };
        small.rows.iter().any(|row| large.rows.contains(row))
    }
}

/// Rows of a table a commit changed.
#[derive(Debug)]
struct Done {
    oid: i64,
    /// The revision the commit drew.
    at: u64,
    marks: Marks,
}

impl Registry {
    /// Numbers a transaction taking its snapshot at revision `at`.
    pub(crate) fn begin(&mut self, at: u64) -> u64 {
        self.next += 1;
        self.open.insert(self.next, Claims { at, ..Claims::default() });
        self.next
    }

    /// Whether a write of `marks` in the table `oid` meets a row another open transaction wrote, or
    /// a row committed after revision `since`. `me` is the transaction writing, if it is one.
    ///
    /// An update also meets a delete of the same row, and the other way round. The pin lets both
    /// commit and the update is lost when the delete commits last, so brew diverges on purpose
    /// here (`18-compat.md` section 18.8, question 2).
    pub(crate) fn clashes(
        &self,
        me: Option<u64>,
        oid: i64,
        marks: &Marks,
        since: u64,
    ) -> Option<Clash> {
        let done = self
            .done
            .iter()
            .any(|done| done.oid == oid && done.at > since && done.marks.meets(marks));
        if done {
            return Some(Clash::Done);
        }
        // The oldest holder, since a writer older than that one is older than every holder.
        self.open
            .iter()
            .filter(|(id, _)| Some(**id) != me)
            .filter(|(_, claims)| {
                claims
                    .tables
                    .get(&oid)
                    .is_some_and(|held| held.iter().any(|held| held.meets(marks)))
            })
            .map(|(id, _)| *id)
            .min()
            .map(Clash::Open)
    }

    /// Whether writer `me`, a transaction or a statement outside one, may wait for `holder` rather
    /// than fail, by wait-die: when it holds nothing, or when it is the older of the two.
    pub(crate) fn may_wait(&self, me: Option<u64>, holder: u64) -> bool {
        let Some(me) = me else { return true };
        let holds_nothing = self
            .open
            .get(&me)
            .is_none_or(|claims| claims.tables.is_empty() && claims.creating.is_empty());
        holds_nothing || me < holder
    }

    /// Records that transaction `me` wrote `marks` in the table `oid`.
    pub(crate) fn mark(&mut self, me: u64, oid: i64, marks: Marks) {
        let Some(claims) = self.open.get_mut(&me) else { return };
        let held = claims.tables.entry(oid).or_default();
        let like =
            held.iter_mut().find(|held| held.delta == marks.delta && held.columns == marks.columns);
        match like {
            Some(held) if held.frame == marks.frame => {
                held.all |= marks.all;
                held.rows.extend(marks.rows);
            }
            Some(held) => held.all = true,
            None => held.push(marks),
        }
    }

    /// Records rows a statement outside any transaction changed, for the open transactions whose
    /// snapshots are older than it.
    pub(crate) fn committed(&mut self, oid: i64, marks: Marks) {
        if !self.open.is_empty() {
            let at = brew_catalog::next_revision();
            self.done.push(Done { oid, at, marks });
        }
    }

    /// The tables where a commit since the snapshot of transaction `me` wrote a row it wrote too,
    /// which only a delta and a write of other columns let both do. Its commit puts the two
    /// together there rather than writing its rows over theirs, see [`merge`].
    pub(crate) fn blends(&self, me: u64) -> HashSet<i64> {
        let Some(claims) = self.open.get(&me) else { return HashSet::new() };
        claims
            .tables
            .iter()
            .filter(|(oid, held)| {
                self.done.iter().any(|done| {
                    done.oid == **oid
                        && done.at > claims.at
                        && held.iter().any(|held| held.shares(&done.marks))
                })
            })
            .map(|(oid, _)| *oid)
            .collect()
    }

    /// The rows of the table `oid` each commit after revision `since` updated or deleted, for a
    /// transaction still open whose snapshot was taken at `since` or before.
    pub(crate) fn changed_since(&self, oid: i64, since: u64) -> Vec<Marks> {
        self.done
            .iter()
            .filter(|done| done.oid == oid && done.at > since)
            .map(|done| done.marks.clone())
            .collect()
    }

    /// Whether any transaction is open, which is when a write has to say which rows it changed.
    pub(crate) fn watched(&self) -> bool {
        !self.open.is_empty()
    }

    /// Whether another open transaction created a table of this name.
    pub(crate) fn creating(&self, me: Option<u64>, name: &QualifiedName) -> bool {
        self.open
            .iter()
            .filter(|(id, _)| Some(**id) != me)
            .any(|(_, claims)| claims.creating.iter().any(|held| same(held, name)))
    }

    /// Whether another open transaction altered this table or made a trigger on it.
    pub(crate) fn holding(&self, me: Option<u64>, name: &QualifiedName) -> bool {
        self.open
            .iter()
            .filter(|(id, _)| Some(**id) != me)
            .any(|(_, claims)| claims.holding.iter().any(|held| same(held, name)))
    }

    /// Records that transaction `me` altered this table or made a trigger on it.
    pub(crate) fn hold(&mut self, me: u64, name: QualifiedName) {
        if let Some(claims) = self.open.get_mut(&me) {
            claims.holding.push(name);
        }
    }

    /// Records that transaction `me` created a table of this name.
    pub(crate) fn create(&mut self, me: u64, name: QualifiedName) {
        if let Some(claims) = self.open.get_mut(&me) {
            claims.creating.push(name);
        }
    }

    /// Closes transaction `me`, keeping what it wrote for the transactions still open when it
    /// committed, and forgetting what nobody still open can need.
    pub(crate) fn end(&mut self, me: u64, committed: bool) {
        let Some(claims) = self.open.remove(&me) else { return };
        if committed && !self.open.is_empty() {
            let at = brew_catalog::next_revision();
            for (oid, held) in claims.tables {
                self.done.extend(held.into_iter().map(|marks| Done { oid, at, marks }));
            }
        }
        match self.open.values().map(|claims| claims.at).min() {
            Some(oldest) => self.done.retain(|done| done.at > oldest),
            None => self.done.clear(),
        }
    }
}

fn same(a: &QualifiedName, b: &QualifiedName) -> bool {
    brew_catalog::same_name(&a.catalog, &b.catalog)
        && brew_catalog::same_name(&a.schema, &b.schema)
        && brew_catalog::same_name(&a.table, &b.table)
}

/// The pin's text for a write of a row somebody else wrote first.
pub(crate) fn conflict(delete: bool) -> Error {
    Error::transaction(if delete { "Conflict on tuple deletion!" } else { "Conflict on update!" })
}

/// The pin's text for a table two transactions both created.
pub(crate) fn create_conflict(name: &QualifiedName) -> Error {
    Error::transaction(format!("Catalog write-write conflict on create with \"{}\"", name.table))
}

/// The pin's text for an alter of a table another open transaction changed in the catalog.
pub(crate) fn alter_conflict(name: &QualifiedName) -> Error {
    Error::transaction(format!("Catalog write-write conflict on alter with \"{}\"", name.table))
}
