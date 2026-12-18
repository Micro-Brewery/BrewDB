//! Persisted database recovery, checkpointing, WAL replay, and ATTACH coordination.

pub(crate) use crate::checkpoint::{
    appendable, appended, attached_files, check_block_size, holds_a_file, index, marks,
    numbered_rows, option_flag, outweighs_dropped, rebind, same_views, seal, sketch, split, stored,
    write_parts,
};

/// Persisted catalog recovery into the instance's state and page cache.
pub(crate) fn restore_catalog(
    state: &mut DatabaseState,
    path: &Path,
    pages: &Arc<dyn PersistedPageCache>,
) -> Result<Option<LogAnchor>> {
    let mut anchor = None;
    if path.exists() {
        let store = crate::persisted_store();
        let persisted_catalog = store.open_catalog(path, Some(pages.as_ref()))?;
        for name in persisted_catalog.names() {
            state.create_snapshot_table(persisted_catalog.table(&name)?)?;
        }
        // Tables precede views so catalog name validation keeps the same error order.
        let database = state.catalog.base_catalog().to_string();
        for view in &persisted_catalog.views() {
            create_cask_entry(state, &database, view)?;
        }
        anchor = persisted_catalog.log_anchor();
    }
    Ok(anchor)
}

/// Replay into the instance's state without changing its cleanup order on failure.
pub(crate) fn recover_database(
    state: &mut DatabaseState,
    path: &Path,
    anchor: Option<&LogAnchor>,
    writable: bool,
    settings: &Settings,
) -> Result<Option<Journal>> {
    // Retain replayed lanes until the next checkpoint. Opening must not checkpoint all replayed
    // rows, and a second crash must still replay commits before and after this open.
    let (journal, changes) = Journal::recover(path, anchor, writable)?;
    replay_changes(state, changes, settings)?;
    Ok(writable.then_some(journal))
}

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, MutexGuard};

use brew_catalog::{Catalog, DEFAULT_CATALOG, QualifiedName, TableMeta, same_name};
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_io::{Filesystem, RealFilesystem};
use brew_logical_planner::bind::{Bound, Write};
use brew_storage::RowStorageMut;
use brew_storage::persisted::{
    Filed, LogAnchor, PersistedBatchWriter, PersistedDatabaseStore, PersistedPageCache, ViewEntry,
    atomic_publish, scratch_path,
};
use brew_vector::Chunk;

use brew_txn::journal::{Change, Replayed};
pub(crate) type Journal = brew_txn::journal::Journal<Flight>;
use crate::settings::{Settings, Visibility};
use crate::state::{DatabaseState, declared_is_stored, storage_constraints_of};

use crate::database::*;

pub(crate) fn persist(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    database: &str,
) -> Result<()> {
    persist_anchored(path, state, pages, database, None, false, &BTreeSet::new())
}

/// Whether a schema change is one a Ddl record carries, which replay runs again from its text.
///
/// A table created without rows, a view, and a drop of either, all in the file's own database. The
/// text has to name at replay what it named when it ran, so a search path that was set, which
/// replay does not have, keeps a change off the log, and so does anything a table's rows would
/// have to come with.
pub(crate) fn replayable(bound: &Bound, path: &brew_catalog::SearchPath) -> bool {
    let home = |name: &QualifiedName| name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG);
    path.entries().is_empty()
        && match bound {
            Bound::CreateTable(create) => create.source.is_none() && home(&create.name),
            Bound::CreateView(create) => home(&create.name),
            Bound::DropTable(drop) => drop.names.iter().all(home),
            _ => false,
        }
}

/// Stages a `setval` for each counter of the file whose values the log does not cover yet, so that
/// a replay after a crash starts each counter after every value this commit wrote. One record covers
/// [`brew_common::sequence::PREFETCH`] values, so most commits stage nothing.
pub(crate) fn stage_counters(catalog: &Catalog, journal: &mut Journal) {
    for held in catalog.sequences() {
        if !same_name(&held.name().catalog, DEFAULT_CATALOG) {
            continue;
        }
        let Some((value, called)) = held.counter().ahead() else { continue };
        let name = format!(
            "{}.{}",
            brew_parser::quoted(&held.name().schema),
            brew_parser::quoted(&held.name().table)
        );
        let sql = format!("SELECT setval('{}', {value}, {called})", name.replace('\'', "''"));
        let record = journal.encode_ddl(&sql);
        journal.stage(record);
    }
}

/// Runs a schema change a Ddl record carried against `catalog`, through a database in memory that
/// borrows the catalog for the statement. `runner` is that database, made at the first one.
pub(crate) fn replay_statement(
    runner: &mut Option<Database>,
    settings: &Settings,
    state: &mut DatabaseState,
    sql: &str,
) -> Result<()> {
    let runner = match runner {
        Some(runner) => runner,
        None => runner.insert(
            settings.runtime.open_internal(":memory:", settings.config().with_threads(1)?)?,
        ),
    };
    std::mem::swap(&mut *runner.shared.write(), state);
    let ran = runner.execute(sql);
    std::mem::swap(&mut *runner.shared.write(), state);
    ran.map(drop)
}

/// Puts what the log committed after the file's last checkpoint back into the tables, in order.
///
/// Appends go straight in. A table an update or a delete touches is read into memory once, takes
/// that change and every one after it there, and is replaced at the end, or before the next
/// schema change, which runs against the catalog as the changes before it left it.
pub(crate) fn replay_changes(
    state: &mut DatabaseState,
    changes: Vec<Replayed>,
    settings: &Settings,
) -> Result<()> {
    let mut pending = Pending::default();
    let workers = settings.config().threads();
    let mut runner = None;
    let mut changes = changes.into_iter().peekable();
    loop {
        // The row changes up to the next statement, which no table's columns change in.
        let mut span = Vec::new();
        while let Some(next) = changes.next_if(|replayed| !replayed.is_statement()) {
            span.push(next);
        }
        if !span.is_empty() {
            replay_span(state, &span, workers, &mut pending)?;
        }
        let Some(replayed) = changes.next() else { break };
        let Some(sql) = replayed.statement()? else { continue };
        pending.settle(state, workers)?;
        replay_statement(&mut runner, settings, state, &sql)?;
    }
    pending.settle(state, workers)
}

/// The row changes replay has taken and not yet put into the state.
#[derive(Default)]
pub(crate) struct Pending {
    /// The tables an update or a delete touched, read into memory with every change since.
    pub(crate) held: Vec<(QualifiedName, Vec<Chunk>)>,
    /// Plain appends to a table nothing else has touched yet, gathered so they go in a batch at a
    /// time. An append counts its statistics on as many threads as it is given, and a log of small
    /// inserts replayed one record at a time spent most of its open doing that on one.
    pub(crate) appends: Vec<(QualifiedName, Vec<Chunk>)>,
}

impl Pending {
    /// Takes one decoded change to the table `name`, whose columns are `fields`.
    pub(crate) fn take(
        &mut self,
        state: &mut DatabaseState,
        name: &QualifiedName,
        fields: &[Field],
        change: Change,
        workers: usize,
    ) -> Result<()> {
        let at = match self.held.iter().position(|(held, _)| held == name) {
            Some(at) => at,
            None => match change {
                Change::Insert(chunks) => {
                    let at = match self.appends.iter().position(|(pending, _)| pending == name) {
                        Some(at) => at,
                        None => {
                            self.appends.push((name.clone(), Vec::new()));
                            self.appends.len() - 1
                        }
                    };
                    self.appends[at].1.extend(chunks);
                    if self.appends[at].1.len() >= APPEND_BATCH {
                        let (name, chunks) = self.appends.swap_remove(at);
                        state.row_storage_mut(&name)?.append_all(chunks, workers)?;
                    }
                    return Ok(());
                }
                change => {
                    // The table's own appends go in first, because the change reads its rows.
                    if let Some(at) = self.appends.iter().position(|(pending, _)| pending == name) {
                        let (name, chunks) = self.appends.swap_remove(at);
                        state.row_storage_mut(&name)?.append_all(chunks, workers)?;
                    }
                    // A table still in its file takes the change beside the file, the way the
                    // statement did, rather than read every row into memory to take a few.
                    if state.row_storage(name)?.takes_rows() {
                        return beside(state.row_storage_mut(name)?, change);
                    }
                    let rows = state.row_storage(name)?.rows();
                    let all = (0..fields.len()).collect::<Vec<_>>();
                    let chunks = (0..rows.chunk_count())
                        .map(|at| rows.read(at, &all).and_then(Chunk::settled))
                        .collect::<Result<Vec<_>>>()?;
                    self.held.push((name.clone(), chunks));
                    let at = self.held.len() - 1;
                    return change.apply(fields, &mut self.held[at].1);
                }
            },
        };
        change.apply(fields, &mut self.held[at].1)
    }
}

impl Pending {
    /// Puts everything taken into the state.
    pub(crate) fn settle(&mut self, state: &mut DatabaseState, workers: usize) -> Result<()> {
        for (name, chunks) in self.appends.drain(..) {
            state.row_storage_mut(&name)?.append_all(chunks, workers)?;
        }
        for (name, chunks) in self.held.drain(..) {
            state.row_storage_mut(&name)?.replace_all(chunks, 1)?;
        }
        Ok(())
    }
}

pub(crate) fn beside(table: &mut dyn RowStorageMut, change: Change) -> Result<()> {
    let numbers = |runs: &[(u64, u64)]| {
        runs.iter().flat_map(|&(first, len)| first..first + len).collect::<Vec<_>>()
    };
    match change {
        Change::Delete(runs) => table.take_rows(&numbers(&runs)),
        Change::Update(runs, new) => {
            let numbers = numbers(&runs);
            let width = table.columns().len();
            // Where each new row is, by its place among them.
            let places = new
                .iter()
                .enumerate()
                .flat_map(|(at, chunk)| (0..chunk.len()).map(move |row| (at, row)))
                .collect::<Vec<_>>();
            if places.len() != numbers.len() || new.iter().any(|chunk| chunk.width() != width) {
                return Err(Error::internal("an update record's rows differ from its row numbers"));
            }
            let old = table.patched_rows(&numbers, &[], &[])?;
            let mut set = vec![false; width];
            let mut next = 0;
            for chunk in &old {
                for (column, set) in set.iter_mut().enumerate().filter(|(_, set)| !**set) {
                    *set = (0..chunk.len()).any(|row| {
                        let (at, place) = places[next + row];
                        !same(&chunk.value_at(row, column), &new[at].value_at(place, column))
                    });
                }
                next += chunk.len();
            }
            let targets = (0..width).filter(|&column| set[column]).collect::<Vec<_>>();
            if targets.is_empty() {
                return Ok(());
            }
            table.patch_rows(&numbers, &targets, &new)
        }
        Change::Insert(_) => Err(Error::internal("an insert taken beside a file")),
    }
}

/// Whether two values are the same value and not only equal, so `-0.0` is not `0.0`. A value
/// that holds a float somewhere inside it is compared by how it prints, which tells those apart.
pub(crate) fn same(one: &Value, two: &Value) -> bool {
    one == two
        && (matches!(
            one,
            Value::Null
                | Value::Boolean(_)
                | Value::TinyInt(_)
                | Value::SmallInt(_)
                | Value::Integer(_)
                | Value::BigInt(_)
                | Value::HugeInt(_)
                | Value::Varchar(_)
                | Value::Date(_)
                | Value::Timestamp(_)
        ) || format!("{one:?}") == format!("{two:?}"))
}

/// Replays `span`, row changes with no statement between them, so that every table keeps the
/// columns it has now for all of them.
///
/// A thread decodes the span a run at a time, each run side by side on `workers` threads, while
/// this one puts the run before it into the tables. Decoding and appending each took about half of
/// an open, one after the other, and the appends count their statistics on threads of their own,
/// so the two overlap rather than wait on each other.
pub(crate) fn replay_span(
    state: &mut DatabaseState,
    span: &[Replayed],
    workers: usize,
    pending: &mut Pending,
) -> Result<()> {
    let mut tables: Vec<(QualifiedName, Vec<Field>)> = Vec::new();
    let mut of = Vec::with_capacity(span.len());
    for replayed in span {
        let name = QualifiedName {
            catalog: DEFAULT_CATALOG.to_string(),
            schema: replayed.schema.clone(),
            table: replayed.table.clone(),
        };
        let at = match tables.iter().position(|(held, _)| *held == name) {
            Some(at) => at,
            None => {
                let columns = state.catalog.table(&name)?.columns().to_vec();
                tables.push((name, columns));
                tables.len() - 1
            }
        };
        of.push(at);
    }
    let (tables, of) = (&tables, &of);
    std::thread::scope(|scope| {
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || {
            let mut start = 0;
            while start < span.len() {
                let mut end = start;
                let mut bytes = 0;
                while end < span.len()
                    && end - start < DECODE_RUN
                    && (end - start < workers || bytes < DECODE_BYTES)
                {
                    bytes += span[end].size();
                    end += 1;
                }
                let decoded = decode_run(tables, &of[start..], &span[start..end], workers);
                start = end;
                let failed = decoded.is_err();
                // A closed channel is the applying side stopping on an error of its own.
                if send.send(decoded).is_err() || failed {
                    return;
                }
            }
        });
        for decoded in receive {
            for (table, change) in decoded? {
                let (name, fields) = &tables[table];
                pending.take(state, name, fields, change, workers)?;
            }
        }
        Ok(())
    })
}

/// The changes of `run` decoded on up to `workers` threads, each with the index in `tables` of its
/// table, which `of` holds a record at a time.
pub(crate) fn decode_run(
    tables: &[(QualifiedName, Vec<Field>)],
    of: &[usize],
    run: &[Replayed],
    workers: usize,
) -> Result<Vec<(usize, Change)>> {
    let per = run.len().div_ceil(workers.max(1)).max(1);
    let decode = move |start: usize, records: &[Replayed]| {
        records
            .iter()
            .zip(&of[start..])
            .map(|(replayed, &table)| Ok((table, replayed.change(&tables[table].1)?)))
            .collect::<Result<Vec<_>>>()
    };
    let parts = if run.len() <= per {
        vec![decode(0, run)]
    } else {
        std::thread::scope(|scope| {
            let handles = run
                .chunks(per)
                .enumerate()
                .map(|(part, records)| scope.spawn(move || decode(part * per, records)))
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|_| Err(Error::internal("a replay decoder stopped")))
                })
                .collect()
        })
    };
    let mut decoded = Vec::with_capacity(run.len());
    for part in parts {
        decoded.extend(part?);
    }
    Ok(decoded)
}

/// The most row changes decoded together, the unit the decoding thread hands over. Small enough
/// that the appends start soon after the open does, and large enough that each of the decoding
/// threads gets a few dozen records of it.
pub(crate) const DECODE_RUN: usize = 512;

/// How many bytes of the log a run stops at once each decoding thread has a record of it. A run
/// counted only in records waited for 512 of them however large they were, and a log of 50,000
/// row inserts held its first 41 million rows back from the appends while they were decoded.
pub(crate) const DECODE_BYTES: usize = 16 << 20;

/// How many replayed inserts into one table go in as one append.
pub(crate) const APPEND_BATCH: usize = 256;

/// A checkpoint of the default database, which writes the log's anchor into the file and then
/// recycles the segments that made redundant, or with `closing` the whole log.
///
/// The anchor is written whatever else the checkpoint finds to do, because a checkpoint that
/// found the tables clean still moves the cut, and a log it recycled without the file saying so
/// would be replayed from an older cut the next time the file is opened. That costs a new catalog
/// on a checkpoint that would otherwise have written nothing, and only when the log has moved
/// since the last one.
pub(crate) fn persist_main(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    journal: &mut Option<Journal>,
    closing: bool,
    upkeep: &Upkeep,
) -> Result<()> {
    let Some(journal) = journal.as_mut() else {
        let refresh = drifted(state, DEFAULT_CATALOG);
        reclustered(state, upkeep, &refresh, |state| {
            persist_anchored(path, state, pages, DEFAULT_CATALOG, None, false, &refresh)
        })?;
        return relink(path, state, pages, &upkeep.links, &refresh);
    };
    // A checkpoint in flight lands first, since this one writes the file from where it left it.
    land(state, journal, true, upkeep.workers)?;
    let anchor = journal.anchor();
    // What the file is about to say of each counter, read before it is written, so a value a
    // counter hands out while the file is written is logged at the next commit.
    let counters: Vec<_> = state
        .catalog
        .sequences()
        .filter(|held| same_name(&held.name().catalog, DEFAULT_CATALOG))
        .map(|held| (Arc::clone(held.counter()), held.counter().snapshot().1))
        .collect();
    let refresh = drifted(state, DEFAULT_CATALOG);
    reclustered(state, upkeep, &refresh, |state| {
        persist_anchored(path, state, pages, DEFAULT_CATALOG, Some(&anchor), false, &refresh)
    })?;
    relink(path, state, pages, &upkeep.links, &refresh)?;
    for (counter, uses) in counters {
        counter.covered(uses);
    }
    if closing {
        return journal.close();
    }
    let tables =
        state.catalog.stored_tables_in(DEFAULT_CATALOG).map(TableMeta::oid).collect::<Vec<_>>();
    journal.checkpointed(&tables, state.catalog.generation())
}

pub(crate) fn reclustered(
    state: &mut DatabaseState,
    upkeep: &Upkeep,
    whole: &BTreeSet<String>,
    write: impl FnOnce(&mut DatabaseState) -> Result<()>,
) -> Result<()> {
    let before =
        crate::recluster::reorder(state, DEFAULT_CATALOG, upkeep.depth, whole, upkeep.workers)?;
    let written = write(state);
    if written.is_err() {
        crate::recluster::restore(state, before);
    }
    written
}

/// What a checkpoint of the default database looks after besides writing what changed, read from
/// the settings once per checkpoint.
pub(crate) struct Upkeep {
    workers: usize,
    /// How far a clustered table may decay before it is put back in order, see
    /// [`crate::recluster`].
    pub(crate) depth: f64,
    /// The relationships declared for links, see [`index`].
    pub(crate) links: String,
}

impl Upkeep {
    pub(crate) fn of(settings: &crate::settings::Snapshot) -> Self {
        Self {
            depth: settings.recluster_depth(),
            links: settings.links(),
            workers: settings.open.threads(),
        }
    }
}

pub(crate) const DRIFT_SHARE: usize = 10;

pub(crate) fn drifted(state: &DatabaseState, database: &str) -> BTreeSet<String> {
    state
        .catalog
        .stored_tables_in(database)
        .filter(|table| {
            let Some(storage) = state.row_storage_by_oid(table.oid()) else { return false };
            let rows = storage.rows();
            let Some(tail) = rows.appended_rows() else { return false };
            let Some((reader, mask)) = rows.file() else { return false };
            let held = reader.row_count();
            let gone = mask.map_or(0, |gone| gone.total() + gone.patched_rows());
            let changed = storage.drift().saturating_add(tail).saturating_add(gone);
            held > 0 && changed.saturating_mul(DRIFT_SHARE) >= held.saturating_add(tail)
        })
        .map(|table| table.name().table.clone())
        .collect()
}

pub(crate) fn relink(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    links: &str,
    refresh: &BTreeSet<String>,
) -> Result<()> {
    if refresh.is_empty() {
        return Ok(());
    }
    sketch(path, state, pages, |state| {
        index(path, state, links, pages, Some(refresh))?;
        seal(path, state, pages)
    })
}

pub(crate) struct Flight {
    pub(crate) handle: std::thread::JoinHandle<Result<DatabaseState>>,
    /// The anchor the file is being written with.
    pub(crate) anchor: LogAnchor,
    /// What the log held when the copy was taken, which the file now covers.
    pub(crate) logged: u64,
    /// The tables of the copy, by name, with each one's oid and revision then.
    pub(crate) tables: Vec<(QualifiedName, i64, u64)>,
    /// What the file is about to say of each counter, see [`persist_main`].
    pub(crate) counters: Vec<(Arc<brew_common::sequence::Counter>, u64)>,
}

impl std::fmt::Debug for Flight {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Flight")
            .field("durable", &self.anchor.durable)
            .field("logged", &self.logged)
            .field("tables", &self.tables.len())
            .finish_non_exhaustive()
    }
}

pub(crate) fn launch(
    path: &Path,
    state: &DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    journal: &mut Journal,
) -> bool {
    if journal.flight.is_some() {
        return true;
    }
    if !journal.steady() || journal.needs_checkpoint() {
        return false;
    }
    let anchor = journal.anchor();
    let counters: Vec<_> = state
        .catalog
        .sequences()
        .filter(|held| same_name(&held.name().catalog, DEFAULT_CATALOG))
        .map(|held| (Arc::clone(held.counter()), held.counter().snapshot().1))
        .collect();
    let tables = state
        .catalog
        .stored_tables_in(DEFAULT_CATALOG)
        .filter(|table| state.row_storage_by_oid(table.oid()).is_some())
        .map(|table| (table.name().clone(), table.oid(), table.revision()))
        .collect();
    let mut copy = state.clone();
    let (file, written, pool) = (path.to_path_buf(), anchor.clone(), pages.clone());
    let spawned =
        std::thread::Builder::new().name("brew-checkpoint".to_string()).spawn(move || {
            let refresh = BTreeSet::new();
            persist_anchored(
                &file,
                &mut copy,
                &pool,
                DEFAULT_CATALOG,
                Some(&written),
                false,
                &refresh,
            )
            .map(|()| copy)
        });
    let Ok(handle) = spawned else { return false };
    journal.open_window();
    journal.flight = Some(Flight { handle, anchor, logged: journal.logged(), tables, counters });
    true
}

pub(crate) fn land(
    state: &mut DatabaseState,
    journal: &mut Journal,
    wait: bool,
    workers: usize,
) -> Result<()> {
    let Some(flight) = journal.flight.take_if(|flight| wait || flight.handle.is_finished()) else {
        return Ok(());
    };
    let since = journal.since();
    let written = match flight.handle.join() {
        Ok(Ok(written)) => written,
        Ok(Err(_)) | Err(_) => return Ok(()),
    };
    let since = since.ok().flatten();
    let mut changed = Vec::new();
    for (name, oid, revision) in &flight.tables {
        let Ok(table) = state.catalog.table(name) else { continue };
        if table.oid() != *oid {
            continue;
        }
        if table.revision() != *revision {
            changed.push(name.clone());
            continue;
        }
        let Ok(then) = written.row_storage(name) else { continue };
        let Some(reader) = then.rows().checkpoint_snapshot() else { continue };
        let drift = then.drift();
        if let Ok(storage) = state.row_storage_mut(name)
            && storage.rebind_snapshot(reader).is_ok()
        {
            storage.set_drift(drift);
        }
    }
    if let Some(since) = since
        && !changed.is_empty()
    {
        rebase(state, &written, &changed, since, workers);
    }
    for (counter, uses) in flight.counters {
        counter.covered(uses);
    }
    let tables = flight.tables.iter().map(|(_, oid, _)| *oid).collect::<Vec<_>>();
    journal.landed(&flight.anchor, flight.logged, &tables, written.catalog.generation())
}

pub(crate) fn rebase(
    state: &mut DatabaseState,
    written: &DatabaseState,
    changed: &[QualifiedName],
    since: Vec<Replayed>,
    workers: usize,
) {
    let statement = |replayed: &Replayed| {
        replayed.statement().ok().flatten().is_none_or(|sql| !sql.starts_with("SELECT setval("))
    };
    if since.iter().any(|replayed| replayed.is_statement() && statement(replayed)) {
        return;
    }
    let named = |replayed: &Replayed, name: &QualifiedName| {
        same_name(&replayed.schema, &name.schema) && same_name(&replayed.table, &name.table)
    };
    let mut since = since;
    for name in changed {
        let records;
        (records, since) = since
            .into_iter()
            .partition(|replayed| !replayed.is_statement() && named(replayed, name));
        let Ok((now_meta, now_storage_ref)) = state.table_and_storage(name) else { continue };
        let Ok((then_meta, _)) = written.table_and_storage(name) else { continue };
        if now_meta.columns() != then_meta.columns() || now_meta.oid() != then_meta.oid() {
            continue;
        }
        let now_len = now_storage_ref.rows().len();
        let frame = now_storage_ref.frame();
        let now_meta_cloned = now_meta.clone();
        let Ok(now_storage) = state.table_storage_arc(name) else { continue };
        let Ok(then_storage) = written.table_storage_arc(name) else { continue };
        if state.replace_table(name, then_meta.clone(), then_storage).is_err() {
            continue;
        }
        // This partition contains only row changes for one table, never DDL.
        let mut pending = Pending::default();
        let played = replay_span(state, &records, workers, &mut pending)
            .and_then(|()| pending.settle(state, workers))
            .is_ok()
            && state.row_storage(name).is_ok_and(|rs| rs.rows().len() == now_len);
        if played {
            if let Ok(storage) = state.row_storage_mut(name) {
                storage.renumber_as(frame);
            }
        } else {
            let _ = state.replace_table(name, now_meta_cloned, now_storage);
        }
    }
}

pub(crate) fn vacuum_main(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    journal: &mut Option<Journal>,
    upkeep: &Upkeep,
) -> Result<()> {
    persist_main(path, state, pages, journal, false, upkeep)?;
    let names = state
        .catalog
        .stored_tables_in(DEFAULT_CATALOG)
        .filter(|table| state.row_storage_by_oid(table.oid()).is_some())
        .map(|table| table.name().clone())
        .collect::<Vec<_>>();
    if names.is_empty() || !wasted(path, state, &names)? {
        return Ok(());
    }
    let anchor = journal.as_ref().map(Journal::anchor);
    persist_anchored(path, state, pages, DEFAULT_CATALOG, anchor.as_ref(), true, &BTreeSet::new())
}

pub(crate) const VACUUM_SLACK: u64 = 1 << 20;

pub(crate) fn wasted(path: &Path, state: &DatabaseState, names: &[QualifiedName]) -> Result<bool> {
    let size = std::fs::metadata(path)?.len();
    let mut live = 0u64;
    for name in names {
        let Ok(storage) = state.row_storage(name) else { continue };
        let rows = storage.rows();
        if rows.gone().is_some_and(|gone| gone.total() > 0) {
            return Ok(true);
        }
        let Some(reader) = rows.checkpoint_snapshot() else { continue };
        let (data_and_indexes, directory) = reader.storage_footprint();
        live = live.saturating_add(data_and_indexes).saturating_add(directory);
    }
    let dead = size.saturating_sub(live);
    Ok(dead > VACUUM_SLACK && dead.saturating_mul(10) > size)
}

pub(crate) fn persist_anchored(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    database: &str,
    anchor: Option<&LogAnchor>,
    whole: bool,
    refresh: &BTreeSet<String>,
) -> Result<()> {
    let names = state
        .catalog
        .stored_tables_in(database)
        .filter(|table| state.row_storage_by_oid(table.oid()).is_some())
        .map(|table| table.name().clone())
        .collect::<Vec<_>>();
    let views = views(&state.catalog, database);
    let held = committed(path)?;
    let mut stale = stale(state, &names, held.as_ref());
    stale.extend(refresh.iter().cloned());
    let changes = changes(state, &names);
    let mut clean = true;
    for table in state.catalog.stored_tables_in(database) {
        let Some(storage) = state.row_storage_by_oid(table.oid()) else { continue };
        clean &= !stale.contains(&table.name().table)
            && storage.rows().is_stored()
            && storage.clustering_is_stored()
            && declared_is_stored(table, storage)?;
    }
    let anchored = |held: &Held| anchor.is_none_or(|anchor| held.anchor.as_ref() == Some(anchor));
    if clean
        && !whole
        && held.as_ref().is_some_and(|held| {
            held.tables == wanted(&names) && same_views(&held.views, &views) && anchored(held)
        })
    {
        return Ok(());
    }
    if names.is_empty() {
        let temporary = scratch(path)?;
        crate::persisted_store().write_empty(&temporary, &views, anchor)?;
        return rename(&temporary, path);
    }
    let restated = !whole && restate(path, state, &names, held.as_ref(), &stale)?;
    let marks = marks(state, &names, &stale)?;
    let marked = state.catalog.stored_tables_in(database).all(|table| {
        let Some(storage) = state.row_storage_by_oid(table.oid()) else { return true };
        !stale.contains(&table.name().table)
            && (storage.rows().is_stored() || storage.rows().markable())
            && storage.clustering_is_stored()
    });
    let dropped = held.as_ref().map(|held| dropped(&held.tables, &names)).unwrap_or_default();
    if restated
        && marked
        && held.as_ref().is_some_and(|held| wanted(&names).is_subset(&held.tables))
        && (dropped.is_empty()
            || outweighs_dropped(path, state, &names, &BTreeMap::new(), &dropped)?)
    {
        crate::persisted_store().restate_dropping(path, &views, anchor, &marks, &dropped)?;
        rebind(path, state, &names, pages)?;
        return settle(state, &names, &changes, |_| false);
    }
    if restated && let Some(whole) = appended(path, state, &names, &views, anchor, marks, &stale)? {
        rebind(path, state, &names, pages)?;
        return settle(state, &names, &changes, |name| whole.contains(name));
    }
    let temporary = scratch(path)?;
    let store = crate::persisted_store();
    let mut writer: Option<Box<dyn PersistedBatchWriter>> = None;
    let mut orders = crate::ordered::Orders::default();
    for name in &names {
        let (table, storage) = state.table_and_storage(name)?;
        let fields = table.columns().to_vec();
        let mut open = match writer.take() {
            None => store.begin_create(&temporary, name.table.clone(), fields.clone())?,
            Some(mut writer) => {
                writer.next_table(name.table.clone(), fields.clone())?;
                writer
            }
        };
        if let Some(clustering) = table.clustering() {
            open.declare(clustering.clone())?;
        }
        let constraints = storage_constraints_of(table)?;
        if !constraints.is_empty() {
            open.constrain(constraints)?;
        }
        match orders.of(state, name, &|_| true)? {
            Some(order) => crate::ordered::write(open.as_mut(), storage.rows(), &order, &fields)?,
            None => write_parts(open.as_mut(), storage.rows(), 0, &fields)?,
        }
        writer = Some(open);
    }
    let mut writer = writer.ok_or_else(|| Error::internal("a catalog with tables wrote none"))?;
    if let Some(anchor) = anchor {
        writer.set_log_anchor(anchor.clone());
    }
    writer.set_views(views);
    writer.finish()?;
    rename(&temporary, path)?;
    rebind(path, state, &names, pages)?;
    settle(state, &names, &changes, |_| true)
}

pub(crate) fn changes(state: &DatabaseState, names: &[QualifiedName]) -> BTreeMap<String, usize> {
    names
        .iter()
        .filter_map(|name| {
            let changed = state.row_storage(name).ok()?.rows().appended_rows()?;
            Some((name.table.clone(), changed))
        })
        .collect()
}

pub(crate) fn settle(
    state: &mut DatabaseState,
    names: &[QualifiedName],
    changes: &BTreeMap<String, usize>,
    whole: impl Fn(&str) -> bool,
) -> Result<()> {
    for name in names {
        let Ok(storage) = state.row_storage_mut(name) else { continue };
        if whole(&name.table) {
            storage.set_drift(0);
        } else if let Some(changed) = changes.get(&name.table) {
            storage.set_drift(storage.drift().saturating_add(*changed));
        }
    }
    Ok(())
}

pub(crate) fn restate(
    path: &Path,
    state: &DatabaseState,
    names: &[QualifiedName],
    held: Option<&Held>,
    stale: &BTreeSet<String>,
) -> Result<bool> {
    let Some(held) = held else { return Ok(true) };
    for name in names {
        let Ok((table, storage)) = state.table_and_storage(name) else { continue };
        let carried = !stale.contains(&name.table)
            && (storage.rows().is_stored() || storage.rows().markable());
        if !carried || declared_is_stored(table, storage)? || !held.tables.contains(&name.table) {
            continue;
        }
        let not_null: Vec<bool> = table.columns().iter().map(|column| column.not_null).collect();
        if !crate::persisted_store().restate_constraints(
            path,
            &name.table,
            storage_constraints_of(table)?,
            &not_null,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A path beside the database for the file being built, with anything left there removed first.
///
/// Named after the process, so two processes checkpointing the same database do not write over one
/// another's half finished file. What is left there by a process that died is this process's to
/// remove, because the name says it was this process's, and a build that refused would be a build
/// that never checkpoints again after one crash.
pub(crate) fn scratch(path: &Path) -> Result<PathBuf> {
    scratch_path(path)
}

/// Publishes the file that was built beside the database, which is what makes a rewrite atomic.
pub(crate) fn rename(temporary: &Path, path: &Path) -> Result<()> {
    publish(&RealFilesystem::new(), temporary, path)
}

/// Renames a finished file over the one it replaces, then syncs the directory the name is in.
///
/// The rename is atomic, which says that a reader sees the old file or the new one and never half
/// of each. It says nothing about the new name having reached the disk. That is the directory's
/// own write and it is only durable once the directory is synced, so without the second call a
/// power loss after the rename can bring the machine back with the directory still naming the old
/// file. The data and the slot were synced before the rename, so the new file is intact on disk
/// with nothing pointing at it, and a load that was acknowledged is gone.
pub(crate) fn publish(fs: &dyn Filesystem, temporary: &Path, path: &Path) -> Result<()> {
    atomic_publish(fs, temporary, path)
}

/// What the committed file holds, or `None` for a path nothing has been written to yet.
///
/// A path that is there but is not a Cask file this build can read is an error rather than a
/// `None`, because the caller's other answer is to write the whole file, and writing over something
/// that might be somebody else's is worse than refusing.
pub(crate) fn committed(path: &Path) -> Result<Option<Held>> {
    if !path.exists() {
        return Ok(None);
    }
    let held = crate::persisted_store().open_catalog(path, None)?;
    let names = held.names();
    Ok(Some(Held {
        filed: names.iter().filter_map(|name| Some((name.clone(), held.filed(name)?))).collect(),
        tables: names.into_iter().collect(),
        views: held.views(),
        anchor: held.log_anchor(),
    }))
}

/// The tables of `names` whose rows are read from a version of the table that the committed file
/// `held` no longer has, see [`Filed`].
///
/// A checkpoint that wrote the file from a copy of the catalog while commits went on leaves those
/// behind, see [`land`]: a table changed since the copy was taken keeps reading the pages it read
/// before, and the file has the copy's version of it. What the checkpoint paths carry forward,
/// extend or mark gone they do by the file's version, so such a table is written again whole.
pub(crate) fn stale(
    state: &DatabaseState,
    names: &[QualifiedName],
    held: Option<&Held>,
) -> BTreeSet<String> {
    names
        .iter()
        .filter(|name| {
            let Ok(storage) = state.row_storage(name) else { return false };
            let Some((reader, _)) = storage.rows().file() else { return false };
            let Some(filed) = reader.filed() else {
                return false;
            };
            held.and_then(|held| held.filed.get(&name.table)) != Some(&filed)
        })
        .map(|name| name.table.clone())
        .collect()
}

/// What the committed file says it holds, without reading a table directory for any of it.
pub(crate) struct Held {
    /// The names of its tables, which is all a checkpoint has to know about them.
    pub(crate) tables: BTreeSet<String>,
    /// Where it has each of them, see [`stale`].
    pub(crate) filed: BTreeMap<String, Filed>,
    /// Its views, whole, since a view is entirely in the catalog level.
    pub(crate) views: Vec<ViewEntry>,
    /// How much of the log it holds.
    pub(crate) anchor: Option<LogAnchor>,
}

/// The tables with the row count the committed catalog records for each of them.
///
/// Only one caller needs the counts and it needs them for one question, which is whether a table
/// already in the file would be in the way of a load streaming into it. See [`appendable`].
pub(crate) fn held_rows(
    store: &dyn PersistedDatabaseStore,
    path: &Path,
) -> Result<Option<BTreeMap<String, usize>>> {
    if !path.exists() {
        return Ok(None);
    }
    let held = store.open_catalog(path, None)?;
    Ok(Some(
        held.names()
            .into_iter()
            .filter_map(|name| Some((name.clone(), held.table_rows(&name)?)))
            .collect(),
    ))
}

/// The same set of names, taken from the catalog instead.
pub(crate) fn wanted(names: &[QualifiedName]) -> BTreeSet<String> {
    names.iter().map(|name| name.table.clone()).collect()
}

/// The tables of `held`, the ones a committed file holds, that are not in the catalog's `names`
/// any more because they were dropped since.
pub(crate) fn dropped<'a>(
    held: impl IntoIterator<Item = &'a String>,
    names: &[QualifiedName],
) -> Vec<String> {
    let wanted = wanted(names);
    held.into_iter().filter(|name| !wanted.contains(*name)).cloned().collect()
}

/// The views a file written from this catalog now would hold.
///
/// The column list goes in as it stands, cache and all. See
/// `brew_catalog::Catalog::create_snapshot_view` for why a file carries a cache at all.
pub(crate) fn views(catalog: &Catalog, database: &str) -> Vec<ViewEntry> {
    let macros = catalog
        .macros()
        .filter(|made| made.name.catalog.eq_ignore_ascii_case(database))
        .map(|made| ViewEntry {
            name: format!("{KEPT}{} {}", made.kind(), made.name.table),
            sql: made
                .overloads
                .iter()
                .map(|held| if held.aggregating { '1' } else { '0' })
                .collect(),
            statement: made.sql(),
            aliases: Vec::new(),
            columns: Vec::new(),
        });
    let sequences = catalog
        .sequences()
        .filter(|held| same_name(&held.name().catalog, database))
        .map(kept_sequence);
    // First, because a macro is bound again as it is read back and a typed parameter can name one.
    let types =
        catalog.types().filter(|held| same_name(&held.name().catalog, database)).map(kept_type);
    let views = catalog.stored_views_in(database).map(|view| ViewEntry {
        name: view.name().table.clone(),
        sql: view.sql().to_string(),
        statement: view.statement().to_string(),
        aliases: view.aliases().to_vec(),
        columns: view.columns(),
    });
    types.chain(views).chain(macros).chain(sequences).collect()
}

/// The kind of entry a sequence is in a file's list of views, after [`KEPT`].
pub(crate) const SEQUENCE: &str = "sequence ";

/// A sequence as an entry of a file's list of views. `sql` holds the options and the place the
/// counter has got to, as numbers with a space between them, and `aliases` holds the table that
/// owns it. `statement` makes the sequence again and is there for a person who reads the file.
pub(crate) fn kept_sequence(held: &brew_catalog::Sequence) -> ViewEntry {
    let brew_common::sequence::Options { increment, min, max, start, cycle } =
        held.counter().options();
    let (counter, uses) = held.counter().snapshot();
    let name = &held.name().table;
    let cycle_word = if cycle { " CYCLE" } else { "" };
    ViewEntry {
        name: format!("{KEPT}{SEQUENCE}{name}"),
        sql: format!("{increment} {min} {max} {start} {} {counter} {uses}", u8::from(cycle)),
        statement: format!(
            "CREATE SEQUENCE {} INCREMENT BY {increment} MINVALUE {min} MAXVALUE {max} START WITH \
             {start}{cycle_word};",
            brew_parser::quoted(name)
        ),
        aliases: held.owner().map(|owner| owner.table.clone()).into_iter().collect(),
        columns: Vec::new(),
    }
}

/// The kind of entry a type `CREATE TYPE` made is in a file's list of views, after [`KEPT`].
pub(crate) const TYPE: &str = "type ";

/// A made type as an entry of a file's list of views. `sql` holds the type it stands for as it is
/// written, and `aliases` the other made types its definition named, which go in before it.
pub(crate) fn kept_type(held: &brew_catalog::UserType) -> ViewEntry {
    let name = &held.name().table;
    ViewEntry {
        name: format!("{KEPT}{TYPE}{name}"),
        sql: held.ty().to_string(),
        statement: format!("CREATE TYPE {} AS {};", brew_parser::quoted(name), held.ty()),
        aliases: held.uses().iter().map(|used| used.table.clone()).collect(),
        columns: Vec::new(),
    }
}

/// Puts a type that a file kept back into `database`.
pub(crate) fn create_kept_type(
    catalog: &mut Catalog,
    database: &str,
    name: &str,
    kept: &ViewEntry,
) -> Result<()> {
    let ty = LogicalType::parse(&kept.sql)?;
    let held = |table: &str| QualifiedName {
        catalog: database.to_string(),
        schema: brew_catalog::DEFAULT_SCHEMA.to_string(),
        table: table.to_string(),
    };
    let uses = kept.aliases.iter().map(|used| held(used)).collect();
    catalog.create_type(held(name), ty, uses, false, false)
}

/// Puts a sequence that a file kept back into `database`, with the table that owns it.
pub(crate) fn create_kept_sequence(
    catalog: &mut Catalog,
    database: &str,
    name: &str,
    kept: &ViewEntry,
) -> Result<()> {
    let damaged = || Error::invalid_input(format!("the file keeps sequence \"{name}\" damaged"));
    let numbers: Vec<i64> = kept
        .sql
        .split(' ')
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()
        .map_err(|_| damaged())?;
    let &[increment, min, max, start, cycle, counter, uses] = numbers.as_slice() else {
        return Err(damaged());
    };
    let options = brew_common::sequence::Options { increment, min, max, start, cycle: cycle != 0 };
    let uses = u64::try_from(uses).map_err(|_| damaged())?;
    let counter = brew_common::sequence::Counter::resume(name, options, counter, uses);
    let held = QualifiedName {
        catalog: database.to_string(),
        schema: brew_catalog::DEFAULT_SCHEMA.to_string(),
        table: name.to_string(),
    };
    catalog.create_sequence(held.clone(), counter, false, false)?;
    if let Some(owner) = kept.aliases.first() {
        let owner = QualifiedName { table: owner.clone(), ..held.clone() };
        catalog.own_sequence(&held, owner)?;
    }
    Ok(())
}

/// What the name of an entry in a file's list of views begins with when the entry is not a view
/// but some other part of the catalog kept as the statement that makes it. A view made in SQL
/// does not have one there. A macro is kept that way, with its statement in `statement` and a `1` or a `0` in
/// `sql` for each overload, saying whether that body aggregates.
pub(crate) const KEPT: char = '\0';

/// Puts an entry of a file's list of views back into `database`: a view as a view, and a macro
/// kept there under a [`KEPT`] name as the macro its statement makes.
pub(crate) fn create_cask_entry(
    state: &mut DatabaseState,
    database: &str,
    view: &ViewEntry,
) -> Result<()> {
    if !view.name.starts_with(KEPT) {
        return state.create_snapshot_view_in(database, view);
    }
    if let Some(name) = view.name[KEPT.len_utf8()..].strip_prefix(SEQUENCE) {
        return create_kept_sequence(&mut state.catalog, database, name, view);
    }
    if let Some(name) = view.name[KEPT.len_utf8()..].strip_prefix(TYPE) {
        return create_kept_type(&mut state.catalog, database, name, view);
    }
    let aggregating: Vec<bool> = view.sql.chars().map(|flag| flag == '1').collect();
    let made = brew_logical_planner::bind::kept_macro(&view.statement, database, &aggregating)?;
    state.catalog.create_macro(made, false, false)
}

/// What kind of write a statement is and the database it writes, in the words the pin's read only
/// refusal uses, or `None` for a statement that writes no table.
pub(crate) fn written_database(bound: &Bound) -> Option<(&'static str, &str)> {
    match bound {
        Bound::CreateTable(create) => Some(("CREATE", &create.name.catalog)),
        Bound::CreateView(create) => Some(("CREATE", &create.name.catalog)),
        Bound::DropTable(drop) => Some(("DROP", &drop.names.first()?.catalog)),
        Bound::Insert(insert) => Some((
            match insert.write {
                Write::Append => "INSERT",
                Write::Update => "UPDATE",
                Write::Delete => "DELETE",
            },
            &insert.name.catalog,
        )),
        Bound::Alter(alter) => Some(("ALTER", &alter.name.as_ref()?.catalog)),
        _ => None,
    }
}

/// Runs an `ATTACH`.
///
/// A path of `:memory:` or nothing at all is a database held in memory, named `memory` unless the
/// statement names it, which is why a second unnamed one clashes with the first the way it does in
/// the pin. Any other path is a Cask file, named after the file without its extension unless
/// the statement names it. Its tables and views are read in now and written back when it is
/// detached, when it is checkpointed by name, and when the database closes. A file that is not
/// there yet is made empty now, the way the pin makes one.
pub(crate) fn attach_database(
    attach: brew_logical_planner::bind::Attach,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    path: &brew_catalog::SearchPath,
) -> Result<()> {
    let memory = attach.path.is_empty() || attach.path == MEMORY;
    // Whether the statement asked for a mode, which the pin holds a second attach of the same
    // name to, and otherwise leaves automatic.
    let mut access = None;
    let mut untyped_macros = false;
    for (name, value) in &attach.options {
        let name = name.to_ascii_lowercase();
        match name.as_str() {
            "read_only" | "readonly" => {
                access = Some(value.as_ref().map_or(Ok(true), option_flag)?)
            }
            "read_write" | "readwrite" => {
                access = Some(!value.as_ref().map_or(Ok(true), option_flag)?);
            }
            "block_size" => {
                let size = value.as_ref().map(Value::to_string).unwrap_or_default();
                let size = size.parse::<u64>().map_err(|_| {
                    Error::invalid_input(format!("the block size must be a number, got {size}"))
                })?;
                check_block_size(size)?;
            }
            "type" => {
                let kind = value.as_ref().map(Value::to_string).unwrap_or_default();
                if !kind.eq_ignore_ascii_case("duckdb") {
                    return Err(Error::not_implemented(format!(
                        "ATTACH of a database of type {kind}, since only Cask files are read so far"
                    )));
                }
            }
            // A Cask file keeps what any version of the pin's would, except that the pin keeps
            // a typed macro parameter only from v1.4.0 on and refuses one before that.
            "storage_version" => {
                let version = value.as_ref().map(Value::to_string).unwrap_or_default();
                let numbers: Option<Vec<u32>> = version
                    .trim_start_matches(['v', 'V'])
                    .split('.')
                    .map(|part| part.parse().ok())
                    .collect();
                untyped_macros = numbers.is_some_and(|numbers| numbers < vec![1, 4]);
            }
            // How the pin lays out, reads and recovers its own file, which a Cask file has no
            // use for, and whether the name is listed, which nothing here hides yet.
            "row_group_size"
            | "compress"
            | "io_mode"
            | "mmap_reserve_size"
            | "recovery_mode"
            | "vacuum_rebuild_indexes"
            | "hidden" => {}
            "encryption_key" | "encryption_cipher" | "default_table" => {
                return Err(Error::not_implemented(format!("the {name} option of ATTACH")));
            }
            _ => return Err(Error::binder(format!("Unrecognized option for attach \"{name}\""))),
        }
    }
    let name = match attach.alias {
        Some(alias) => alias,
        None if memory => DEFAULT_CATALOG.to_string(),
        None => Path::new(&attach.path)
            .file_stem()
            .map_or_else(|| attach.path.clone(), |stem| stem.to_string_lossy().into_owned()),
    };
    let read_only = access.unwrap_or(false);
    if let Some(held) = state.catalog.attached(&name) {
        if (attach.if_not_exists || attach.or_replace)
            && access.is_some_and(|asked| asked != held.read_only())
        {
            let mode = |read_only: bool| if read_only { "READ_ONLY" } else { "READ_WRITE" };
            return Err(Error::binder(format!(
                "Database \"{name}\" is already attached in {} mode, cannot re-attach in {} mode",
                mode(held.read_only()),
                mode(read_only)
            )));
        }
        if attach.if_not_exists {
            return Ok(());
        }
        // The pin keeps a database that is attached again from the same place, contents and all,
        // and only replaces one that came from somewhere else.
        let place = held.path().unwrap_or(MEMORY);
        let asked = if memory { MEMORY } else { attach.path.as_str() };
        if attach.or_replace && place == asked {
            return Ok(());
        }
        if attach.or_replace && !held.internal() {
            let file = held.path().filter(|_| !held.read_only()).map(PathBuf::from);
            let held = held.name().to_string();
            if let Some(path) = file {
                persist(&path, state, pages, &held)?;
            }
            state.detach(&held, path)?;
        }
    }
    if memory {
        if read_only {
            return Err(Error::catalog("Cannot launch in-memory database in read-only mode!"));
        }
        return state.catalog.attach_file(&name, None, false);
    }
    let path = PathBuf::from(&attach.path);
    let same = |held: &str| {
        let held = Path::new(held);
        held == path
            || std::fs::canonicalize(held)
                .ok()
                .zip(std::fs::canonicalize(&path).ok())
                .is_some_and(|(held, path)| held == path)
    };
    if let Some(holder) =
        state.catalog.databases().iter().find(|held| held.path().is_some_and(same))
    {
        return Err(Error::resource_in_use(format!(
            "Unique file handle conflict: Cannot attach \"{name}\" - the database file \"{}\" is \
             already attached by database \"{}\"",
            attach.path,
            holder.name()
        )));
    }
    if !path.exists() {
        if read_only {
            return Err(Error::io(format!(
                "Cannot open database \"{}\" in read-only mode: database does not exist",
                attach.path
            )));
        }
        // Made before the name goes in, so a path that cannot be written is refused with nothing
        // left attached.
        crate::persisted_store().write_empty(&path, &[], None)?;
    }
    let persisted_catalog = crate::persisted_store().open_catalog(&path, Some(pages.as_ref()))?;
    state.catalog.attach_file(&name, Some(attach.path.clone()), read_only)?;
    if untyped_macros {
        state.catalog.keep_untyped_macros(&name);
    }
    for table in persisted_catalog.names() {
        state.create_snapshot_table_in(&name, persisted_catalog.table(&table)?)?;
    }
    for view in &persisted_catalog.views() {
        create_cask_entry(state, &name, view)?;
    }
    Ok(())
}

impl Shared {
    /// Whether the log has passed `checkpoint_threshold` since the last checkpoint, or four times
    /// that while a checkpoint is in flight, see [`Self::checkpoint`].
    pub(crate) fn over(&self, journal: &Journal) -> bool {
        let threshold = self.config_snapshot().checkpoint_threshold();
        match journal.flight {
            Some(_) => journal.over(threshold.saturating_mul(4)),
            None => journal.over(threshold),
        }
    }
}

impl Shared {
    /// [`Self::over`], taking the journal's lock for the look.
    pub(crate) fn log_full(&self) -> bool {
        self.committed_journal().as_ref().is_some_and(|held| self.over(held))
    }

    /// Ending an unchanged transaction needs no exclusive catalog access. Check the
    /// journal under the writer lock and release it before reading the catalog.
    /// Sequence counters can advance even in a transaction that rolled back.
    pub(crate) fn settle_transaction(&self, writing: MutexGuard<'_, ()>) -> Result<()> {
        self.check_catalog_available()?;
        if self.conn.txn.transacting() {
            return Ok(());
        }
        let pending = {
            let held = self.committed_journal();
            let Some(journal) = held.as_ref() else { return Ok(()) };
            journal.has_changes()
                || self.over(journal)
                || journal.flight.as_ref().is_some_and(|flight| flight.handle.is_finished())
        };
        if pending || self.checked_read()?.catalog.sequences().any(|held| held.counter().moved()) {
            return self.settle(writing);
        }
        Ok(())
    }

    pub(crate) fn settle(&self, writing: MutexGuard<'_, ()>) -> Result<()> {
        self.check_catalog_available()?;
        if self.conn.txn.transacting() {
            return Ok(());
        }
        let Some(path) = self.instance.path.as_ref().filter(|_| self.instance.writable) else {
            return Ok(());
        };
        let mut state = self.committed();
        let mut journal = self.committed_journal();
        let Some(held) = journal.as_mut() else { return Ok(()) };
        // A checkpoint in flight that is done lands here, so the commit after it finds the log
        // short again.
        land(&mut state, held, false, self.budget().pool.threads())?;
        stage_counters(&state.catalog, held);
        // A block the lane refused is followed by the checkpoint, which makes the same rows
        // durable the slow way.
        if !held.needs_checkpoint() {
            match held.enqueue(
                self.commit_sync(),
                self.conn.worker,
                self.config_snapshot().log_lanes(),
            ) {
                Ok(None) if !self.over(held) => return Ok(()),
                Ok(None) => return self.checkpoint(path, &mut state, &mut journal),
                Ok(Some(pending)) => {
                    if self.config_snapshot().visibility() == Visibility::Committed {
                        drop(journal);
                        drop(state);
                        drop(writing);
                        let waited = pending.wait();
                        if waited.is_ok() && !self.log_full() {
                            return Ok(());
                        }
                        let _writing = self.writing();
                        self.check_catalog_available()?;
                        let mut state = self.committed();
                        let mut journal = self.committed_journal();
                        // Another commit may have checkpointed while this one waited.
                        if waited.is_ok() && !journal.as_ref().is_some_and(|held| self.over(held)) {
                            return Ok(());
                        }
                        if waited.is_ok() {
                            return self.checkpoint(path, &mut state, &mut journal);
                        }
                        return persist_main(
                            path,
                            &mut state,
                            &self.instance.pages,
                            &mut journal,
                            false,
                            &Upkeep::of(&self.config_snapshot()),
                        );
                    }
                    if pending.wait().is_ok() {
                        if !journal.as_ref().is_some_and(|held| self.over(held)) {
                            return Ok(());
                        }
                        return self.checkpoint(path, &mut state, &mut journal);
                    }
                }
                Err(_) => {}
            }
        }
        let upkeep = Upkeep::of(&self.config_snapshot());
        persist_main(path, &mut state, &self.instance.pages, &mut journal, false, &upkeep)
    }
}

impl Shared {
    pub(crate) fn checkpoint(
        &self,
        path: &Path,
        state: &mut DatabaseState,
        journal: &mut Option<Journal>,
    ) -> Result<()> {
        let upkeep = Upkeep::of(&self.config_snapshot());
        if self.config_snapshot().background_checkpoint()
            && let Some(held) = journal.as_mut()
        {
            if held.flight.is_some() {
                land(state, held, true, upkeep.workers)?;
                if !self.over(held) {
                    return Ok(());
                }
            }
            // A table to put back in order or to write whole for its statistics is written before
            // the commit returns, see `crate::recluster` and [`drifted`].
            if !crate::recluster::any_decayed(state, DEFAULT_CATALOG, upkeep.depth)
                && drifted(state, DEFAULT_CATALOG).is_empty()
                && launch(path, state, &self.instance.pages, held)
            {
                return Ok(());
            }
        }
        persist_main(path, state, &self.instance.pages, journal, false, &upkeep)
    }
}

impl Shared {
    /// Lands the checkpoint in flight, if there is one, for a write of the file that does not go
    /// through [`persist_main`]. `state` is the committed one, held.
    ///
    /// # Errors
    ///
    /// If the log cannot recycle what the file now holds.
    pub(crate) fn land_flight(&self, state: &mut DatabaseState) -> Result<()> {
        match self.committed_journal().as_mut() {
            Some(journal) => land(state, journal, true, self.budget().pool.threads()),
            None => Ok(()),
        }
    }
}
