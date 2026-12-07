//! Transitional persistence implementation; see README.md for removal owners.

/// Native/catalog recovery adapter, replaced by R41-R44.
/// The instance keeps its catalog, page pool and recovered anchor through handle assembly.
pub(crate) fn restore_catalog(
    catalog: &mut Catalog,
    path: &Path,
    pages: &brew_storage_native::PagePool,
) -> Result<Option<LogAnchor>> {
    let mut anchor = None;
    if path.exists() {
        let native = brew_storage_native::Catalog::open_in(path, pages)?;
        let names = native.names().map(str::to_string).collect::<Vec<_>>();
        for name in names {
            catalog.create_native_table(Arc::new(native.table(&name)?))?;
        }
        // Tables precede views so catalog name validation keeps the same error order.
        let views = native.views().cloned().collect::<Vec<_>>();
        let database = catalog.default_catalog().to_string();
        for view in &views {
            create_native_entry(catalog, &database, view)?;
        }
        anchor = native.log_anchor().cloned();
    }
    Ok(anchor)
}

/// Replay into the instance's catalog without changing its cleanup order on failure.
pub(crate) fn recover_database(
    catalog: &mut Catalog,
    path: &Path,
    anchor: Option<&LogAnchor>,
    writable: bool,
) -> Result<Option<Journal>> {
    // Retain replayed lanes until the next checkpoint. Opening must not checkpoint all replayed
    // rows, and a second crash must still replay commits before and after this open.
    let (journal, changes) = Journal::recover(path, anchor, writable)?;
    replay_changes(catalog, changes)?;
    Ok(writable.then_some(journal))
}

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, MutexGuard};

use brew_logical_planner::bind::{Bound, Write};
use brew_catalog::{Catalog, DEFAULT_CATALOG, QualifiedName, same_name};
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_io::{Filesystem, RealFilesystem};
use brew_storage_native::LogAnchor;
use brew_vector::Chunk;

use crate::config::Config;
use crate::journal::{Change, Journal, Replayed};
use crate::settings::{Settings, Visibility};

use crate::adapters::*;
use crate::database::*;

/// Writes the whole catalog as a complete native snapshot and publishes it by rename.
///
/// Every table goes into one file under one generation, so the rename that publishes it publishes
/// all of them at once and a reader never sees half a checkpoint.
///
/// A table already backed by the file is carried forward by its directory pointer rather than read
/// back out and written again, which is what the two header slots are for. The tables that changed
/// go on the end of the file in a new generation, and the slot write that publishes them is what
/// makes the whole of it atomic. A checkpoint over a catalog where nothing changed still does
/// nothing.
///
/// The rewrite below it is still there for the cases the append cannot answer. A generation that
/// names a table the catalog dropped since leaves it out and gives its space to the free list, as
/// long as the tables kept hold more than it did. One that does not name a table the catalog says
/// is native is one where the file and the catalog disagree about which tables exist, and the
/// honest answer is to write all of them again.
///
/// The tables are rebound afterwards. Without that the catalog would go on reading the generation
/// before this one, which still answers correctly because its bytes are unchanged, but which would
/// be kept alive by every checkpoint for as long as the database is open.
pub(crate) fn persist(
    path: &Path,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
    database: &str,
) -> Result<()> {
    persist_anchored(path, catalog, pages, database, None, false, &BTreeSet::new())
}

/// Whether a schema change is one a Ddl record carries, which replay runs again from its text.
///
/// A table created without rows, a view, and a drop of either, all in the file's own database. The
/// text has to name at replay what it named when it ran, so a search path that was set, which
/// replay does not have, keeps a change off the log, and so does anything a table's rows would
/// have to come with.
pub(crate) fn replayable(bound: &Bound, catalog: &Catalog) -> bool {
    let home = |name: &QualifiedName| name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG);
    catalog.search_path().is_empty()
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
    catalog: &mut Catalog,
    sql: &str,
) -> Result<()> {
    let runner = match runner {
        Some(runner) => runner,
        None => runner.insert(Database::with_config(Config::default().with_threads(1)?)),
    };
    std::mem::swap(&mut *runner.shared.write(), catalog);
    let ran = runner.execute(sql);
    std::mem::swap(&mut *runner.shared.write(), catalog);
    ran.map(drop)
}

/// Puts what the log committed after the file's last checkpoint back into the tables, in order.
///
/// Appends go straight in. A table an update or a delete touches is read into memory once, takes
/// that change and every one after it there, and is replaced at the end, or before the next
/// schema change, which runs against the catalog as the changes before it left it.
pub(crate) fn replay_changes(catalog: &mut Catalog, changes: Vec<Replayed>) -> Result<()> {
    let mut pending = Pending::default();
    let workers = std::thread::available_parallelism().map_or(1, usize::from);
    let mut runner = None;
    let mut changes = changes.into_iter().peekable();
    loop {
        // The row changes up to the next statement, which no table's columns change in.
        let mut span = Vec::new();
        while let Some(next) = changes.next_if(|replayed| !replayed.is_statement()) {
            span.push(next);
        }
        if !span.is_empty() {
            replay_span(catalog, &span, workers, &mut pending)?;
        }
        let Some(replayed) = changes.next() else { break };
        let Some(sql) = replayed.statement()? else { continue };
        pending.settle(catalog, workers)?;
        replay_statement(&mut runner, catalog, &sql)?;
    }
    pending.settle(catalog, workers)
}

/// The row changes replay has taken and not yet put into the catalog.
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
        catalog: &mut Catalog,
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
                        catalog.table_mut(&name)?.append_all(chunks, workers)?;
                    }
                    return Ok(());
                }
                change => {
                    // The table's own appends go in first, because the change reads its rows.
                    if let Some(at) = self.appends.iter().position(|(pending, _)| pending == name) {
                        let (name, chunks) = self.appends.swap_remove(at);
                        catalog.table_mut(&name)?.append_all(chunks, workers)?;
                    }
                    // A table still in its file takes the change beside the file, the way the
                    // statement did, rather than read every row into memory to take a few.
                    if catalog.table(name)?.takes_rows() {
                        return beside(catalog.table_mut(name)?, change);
                    }
                    let rows = catalog.table(name)?.rows();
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
    /// Puts everything taken into the catalog.
    pub(crate) fn settle(&mut self, catalog: &mut Catalog, workers: usize) -> Result<()> {
        for (name, chunks) in self.appends.drain(..) {
            catalog.table_mut(&name)?.append_all(chunks, workers)?;
        }
        for (name, chunks) in self.held.drain(..) {
            catalog.table_mut(&name)?.replace_all(chunks, 1)?;
        }
        Ok(())
    }
}

/// Puts a delete or an update into a table that is still in its file, marking the rows gone or
/// writing the new ones beside the file, see [`brew_catalog::Table::takes_rows`].
///
/// The record of an update holds every column of the rows it wrote, and not which of them it
/// set, so those are the columns whose values differ from the rows there now. A column it did not
/// set keeps what the file says about it, which is what lets a filter on it still skip parts.
pub(crate) fn beside(table: &mut brew_catalog::Table, change: Change) -> Result<()> {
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
    catalog: &mut Catalog,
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
                let columns = catalog.table(&name)?.columns().to_vec();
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
                pending.take(catalog, name, fields, change, workers)?;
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
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
    journal: &mut Option<Journal>,
    closing: bool,
    upkeep: &Upkeep,
) -> Result<()> {
    let Some(journal) = journal.as_mut() else {
        let refresh = drifted(catalog, DEFAULT_CATALOG);
        reclustered(catalog, upkeep.depth, &refresh, |catalog| {
            persist_anchored(path, catalog, pages, DEFAULT_CATALOG, None, false, &refresh)
        })?;
        return relink(path, catalog, pages, &upkeep.links, &refresh);
    };
    // A checkpoint in flight lands first, since this one writes the file from where it left it.
    land(catalog, journal, true)?;
    let anchor = journal.anchor();
    // What the file is about to say of each counter, read before it is written, so a value a
    // counter hands out while the file is written is logged at the next commit.
    let counters: Vec<_> = catalog
        .sequences()
        .filter(|held| same_name(&held.name().catalog, DEFAULT_CATALOG))
        .map(|held| (Arc::clone(held.counter()), held.counter().snapshot().1))
        .collect();
    let refresh = drifted(catalog, DEFAULT_CATALOG);
    reclustered(catalog, upkeep.depth, &refresh, |catalog| {
        persist_anchored(path, catalog, pages, DEFAULT_CATALOG, Some(&anchor), false, &refresh)
    })?;
    relink(path, catalog, pages, &upkeep.links, &refresh)?;
    for (counter, uses) in counters {
        counter.covered(uses);
    }
    if closing {
        return journal.close();
    }
    let tables =
        catalog.stored_tables_in(DEFAULT_CATALOG).map(brew_catalog::Table::oid).collect::<Vec<_>>();
    journal.checkpointed(&tables, catalog.generation())
}

/// `write` with every clustered table of the default database that decayed past `depth`, or that
/// `whole` says is written whole anyway, put back in order first, see [`crate::recluster`]. A
/// write that fails gets the tables back as they were, since the file and the log still number
/// their rows the old way.
pub(crate) fn reclustered(
    catalog: &mut Catalog,
    depth: f64,
    whole: &BTreeSet<String>,
    write: impl FnOnce(&mut Catalog) -> Result<()>,
) -> Result<()> {
    let before = crate::recluster::reorder(catalog, DEFAULT_CATALOG, depth, whole)?;
    let written = write(catalog);
    if written.is_err() {
        crate::recluster::restore(catalog, before);
    }
    written
}

/// What a checkpoint of the default database looks after besides writing what changed, read from
/// the settings once per checkpoint.
pub(crate) struct Upkeep {
    /// How far a clustered table may decay before it is put back in order, see
    /// [`crate::recluster`].
    pub(crate) depth: f64,
    /// The relationships declared for links, see [`index`].
    pub(crate) links: String,
}

impl Upkeep {
    pub(crate) fn of(settings: &Settings) -> Self {
        Self { depth: settings.recluster_depth(), links: settings.links() }
    }
}

/// The share of a table, in tenths, that may change before a checkpoint writes it again whole
/// rather than extend it or mark rows gone, `engine-v4/10-freezing-and-checkpoint.md` section 10.10.
///
/// A table extended in place keeps its extremes and sums but loses its frequencies, distinct
/// counts and sketches, and a table with rows marked gone loses all of them, since the file's
/// numbers no longer say what the rows are. Its links and key maps go the same way. Only a table
/// written whole gets them back, and writing a large table whole at every checkpoint is what
/// extending is there to avoid. A tenth is where the planner's estimates from the old numbers
/// stop being close enough to trust.
pub(crate) const DRIFT_SHARE: usize = 10;

/// The tables of `database` that changed by a tenth or more since a checkpoint last wrote them
/// whole, counting what this checkpoint is about to write, see [`DRIFT_SHARE`].
///
/// A row appended counts once and a row deleted or updated counts once: the rows appended by the
/// table's count and its tail, and the rows deleted or updated by its record of them, which holds
/// every one since the table was written whole, the file's and the ones since. Only tables the
/// file holds and rows were appended to or deleted from are asked, since one held whole in memory
/// is written whole anyway and one nothing changed in is not written at all.
pub(crate) fn drifted(catalog: &Catalog, database: &str) -> BTreeSet<String> {
    catalog
        .stored_tables_in(database)
        .filter(|table| {
            let (held, tail, gone) = match table.rows() {
                brew_catalog::Rows::Grown(reader, tail) => (reader.row_count(), tail.len(), 0),
                brew_catalog::Rows::Masked(reader, gone, tail) => {
                    (reader.row_count(), tail.len(), gone.total() + gone.patched_rows())
                }
                brew_catalog::Rows::Native(_) | brew_catalog::Rows::Memory(_) => return false,
            };
            let changed = table.drift().saturating_add(tail).saturating_add(gone);
            held > 0 && changed.saturating_mul(DRIFT_SHARE) >= held.saturating_add(tail)
        })
        .map(|table| table.name().table.clone())
        .collect()
}

/// Builds again the key maps and links of the tables of `refresh`, which a checkpoint just wrote
/// whole for [`drifted`], and the text sections and key runs the file is missing. A table written
/// whole is written without them, and the links into it from a table that was not written name
/// rows by a numbering the planner checks against the file, so those are built again too.
pub(crate) fn relink(
    path: &Path,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
    links: &str,
    refresh: &BTreeSet<String>,
) -> Result<()> {
    if refresh.is_empty() {
        return Ok(());
    }
    sketch(path, catalog, pages, |catalog| {
        index(path, catalog, links, pages, Some(refresh))?;
        seal(path, catalog, pages)
    })
}

/// A checkpoint of the default database on a thread of its own, which a commit that takes the log
/// past `checkpoint_threshold` starts rather than write the file before it returns,
/// `engine-v4/10-freezing-and-checkpoint.md` section 10.6.
///
/// It writes a copy of the catalog as it was when it started, with the log's anchor as it was
/// then, so the file says it holds every commit up to that cut. Commits go on meanwhile, logged as
/// before, and the log keeps every one after the cut. [`land`] puts the file it wrote back into
/// the catalog and recycles what the cut made redundant.
pub(crate) struct Flight {
    pub(crate) handle: std::thread::JoinHandle<Result<Catalog>>,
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

/// Starts a [`Flight`] of the default database, under the writer, catalog and log locks of the
/// commit that took the log past its threshold. Says whether one is in flight afterwards: false
/// when the log is not one a later open replays over the file, and the caller checkpoints inline.
pub(crate) fn launch(
    path: &Path,
    catalog: &Catalog,
    pages: &brew_storage_native::PagePool,
    journal: &mut Journal,
) -> bool {
    if journal.flight.is_some() {
        return true;
    }
    if !journal.steady() || journal.needs_checkpoint() {
        return false;
    }
    let anchor = journal.anchor();
    let counters: Vec<_> = catalog
        .sequences()
        .filter(|held| same_name(&held.name().catalog, DEFAULT_CATALOG))
        .map(|held| (Arc::clone(held.counter()), held.counter().snapshot().1))
        .collect();
    let tables = catalog
        .stored_tables_in(DEFAULT_CATALOG)
        .map(|table| (table.name().clone(), table.oid(), table.revision()))
        .collect();
    let mut copy = catalog.clone();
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

/// Puts the file a [`Flight`] wrote back into `catalog`, once it is done, or with `wait` after
/// waiting for it.
///
/// A table nothing changed since the copy was taken reads the file's version of it from here on. A
/// changed one is played forward from that version by the records committed since, the way an open
/// replays the log, when they say all of what changed and play back to the same rows. Any other is
/// left reading what it read, and the next checkpoint writes it again whole, see [`stale`].
///
/// A checkpoint that failed lands as nothing: the file is as it was, the log keeps everything, and
/// the next commit past the threshold starts another.
///
/// # Errors
///
/// If the log cannot recycle what the file now holds.
pub(crate) fn land(catalog: &mut Catalog, journal: &mut Journal, wait: bool) -> Result<()> {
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
        let Ok(table) = catalog.table(name) else { continue };
        if table.oid() != *oid {
            continue;
        }
        if table.revision() != *revision {
            changed.push(name.clone());
            continue;
        }
        let Ok(then) = written.table(name) else { continue };
        let reader = match then.rows() {
            brew_catalog::Rows::Native(reader) | brew_catalog::Rows::Masked(reader, ..) => {
                reader.clone()
            }
            _ => continue,
        };
        if let Ok(table) = catalog.table_mut(name)
            && table.rebind_native(reader).is_ok()
        {
            table.set_drift(then.drift());
        }
    }
    if let Some(since) = since
        && !changed.is_empty()
    {
        rebase(catalog, &written, &changed, since);
    }
    for (counter, uses) in flight.counters {
        counter.covered(uses);
    }
    let tables = flight.tables.iter().map(|(_, oid, _)| *oid).collect::<Vec<_>>();
    journal.landed(&flight.anchor, flight.logged, &tables, written.generation())
}

/// Plays the tables `changed` forward from the version of them a [`Flight`] wrote, in `written`,
/// by `since`, the records committed after it took its copy, and puts each one that comes out with
/// the rows it has now in its place in `catalog`.
///
/// Only when the records hold no schema change, other than the `setval` a commit logs for its
/// counters, since a replay that ran one again would run it on a copy of the catalog that has it
/// already. The rows come out in the same order, so each table keeps the numbering it had and a
/// transaction that read it still finds its rows by number.
pub(crate) fn rebase(
    catalog: &mut Catalog,
    written: &Catalog,
    changed: &[QualifiedName],
    since: Vec<Replayed>,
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
        let Ok(now) = catalog.table(name) else { continue };
        let Ok(then) = written.table(name) else { continue };
        if now.columns() != then.columns() || now.oid() != then.oid() {
            continue;
        }
        let (now, frame) = (now.clone(), now.frame());
        let Ok(slot) = catalog.table_mut(name) else { continue };
        *slot = then.clone();
        let played = replay_changes(catalog, records).is_ok()
            && catalog.table(name).is_ok_and(|table| table.rows().len() == now.rows().len());
        let Ok(slot) = catalog.table_mut(name) else { continue };
        if played {
            slot.renumber_as(frame);
        } else {
            *slot = now;
        }
    }
}

/// A `VACUUM` of the default database: a checkpoint, and then the whole file written again when
/// it holds space nothing reads, see [`wasted`]. The checkpoint first is what makes every table
/// one the file holds, so that what is live can be told from the file alone, and it is cheap,
/// since it only writes what changed.
pub(crate) fn vacuum_main(
    path: &Path,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
    journal: &mut Option<Journal>,
    upkeep: &Upkeep,
) -> Result<()> {
    persist_main(path, catalog, pages, journal, false, upkeep)?;
    let names = catalog
        .stored_tables_in(DEFAULT_CATALOG)
        .map(|table| table.name().clone())
        .collect::<Vec<_>>();
    if names.is_empty() || !wasted(path, catalog, &names)? {
        return Ok(());
    }
    let anchor = journal.as_ref().map(Journal::anchor);
    persist_anchored(path, catalog, pages, DEFAULT_CATALOG, anchor.as_ref(), true, &BTreeSet::new())
}

/// How much of a file a `VACUUM` leaves to space nothing reads before it writes the file again: a
/// tenth of it, and never less than this, so a small file is not written again for the few pages
/// its headers take.
pub(crate) const VACUUM_SLACK: u64 = 1 << 20;

/// Whether a file every table of which it holds has rows deleted out of it, or more space than a
/// tenth that no table reads, which a checkpoint leaves when it writes a table again and not the
/// whole file, see [`mostly_live`].
pub(crate) fn wasted(path: &Path, catalog: &Catalog, names: &[QualifiedName]) -> Result<bool> {
    let size = std::fs::metadata(path)?.len();
    let mut live = 0u64;
    for name in names {
        let rows = catalog.table(name)?.rows();
        if rows.gone().is_some_and(|gone| gone.total() > 0) {
            return Ok(true);
        }
        let reader = match rows {
            brew_catalog::Rows::Native(reader) | brew_catalog::Rows::Masked(reader, ..) => reader,
            _ => continue,
        };
        let Some(reader) = brew_storage_native::native_reader(reader.as_ref()) else { continue };
        let layout = reader.layout();
        live = live
            .saturating_add(layout.columns_total())
            .saturating_add(layout.indexes)
            .saturating_add(layout.directory);
    }
    let dead = size.saturating_sub(live);
    Ok(dead > VACUUM_SLACK && dead.saturating_mul(10) > size)
}

/// [`persist`], writing `anchor` into the file when there is one, and carrying the file's own
/// forward when there is not. With `whole` every table is written again into a new file, even
/// those the file already holds, which drops the rows deleted from them and the space no table
/// reads any more. The tables of `refresh` are written again whole whatever else happens to the
/// file, see [`drifted`].
pub(crate) fn persist_anchored(
    path: &Path,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
    database: &str,
    anchor: Option<&LogAnchor>,
    whole: bool,
    refresh: &BTreeSet<String>,
) -> Result<()> {
    let names =
        catalog.stored_tables_in(database).map(|table| table.name().clone()).collect::<Vec<_>>();
    let views = views(catalog, database);
    // Nothing to write is every table already in the file and the file holding no other. The second
    // half is what a drop leaves behind: every table that is left is still native, and without
    // asking the file which tables it names the checkpoint would decide there was nothing to do and
    // the dropped one would still be there on the next open.
    // Every table already in the file, and every declaration in the file already the one the
    // catalog holds. The second half is what stops a `CLUSTER BY` on a table that was checkpointed
    // before the declaration existed from being decided as nothing to do and quietly lost.
    let held = committed(path)?;
    let mut stale = stale(catalog, &names, held.as_ref());
    stale.extend(refresh.iter().cloned());
    let changes = changes(catalog, &names);
    let mut clean = true;
    for table in catalog.stored_tables_in(database) {
        clean &= !stale.contains(&table.name().table)
            && table.rows().is_stored()
            && table.clustering_is_stored()
            && table.declared_is_stored()?;
    }
    // The views are compared by what they are rather than by their whole record, because the column
    // list on a record is a cache the binder writes over every time somebody selects from the view.
    // Comparing that too would make a plain `SELECT` from a view leave the file looking out of date,
    // and the next checkpoint would write the whole database again to store a list that answers the
    // same questions it already answered.
    let anchored = |held: &Held| anchor.is_none_or(|anchor| held.anchor.as_ref() == Some(anchor));
    if clean
        && !whole
        && held.as_ref().is_some_and(|held| {
            held.tables == wanted(&names) && same_views(&held.views, &views) && anchored(held)
        })
    {
        return Ok(());
    }
    // A database with no table in it is still a database, and the file has to say so or the tables
    // that were dropped out of it are all still there the next time it is opened. There is nothing
    // to append in that case and nothing to carry forward either, so it goes straight to the
    // rewrite below it, written as an empty file and renamed over whatever was there.
    if names.is_empty() {
        let temporary = scratch(path)?;
        brew_storage_native::Writer::empty(&temporary, &views, anchor)?;
        return rename(&temporary, path);
    }
    // Only the views moved, or rows were deleted from tables the file holds and nothing else
    // happened to them, so nothing has to be written again. Everything the file holds is still the
    // right bytes in the right place and the commit is a new catalog naming the same pages, with
    // the rows gone written down beside the tables they went from.
    let restated = !whole && restate(path, catalog, &names, held.as_ref(), &stale)?;
    let marks = marks(catalog, &names, &stale)?;
    let marked = catalog.stored_tables_in(database).all(|table| {
        !stale.contains(&table.name().table)
            && (table.rows().is_stored() || table.rows().markable())
            && table.clustering_is_stored()
    });
    // A table dropped since the file was committed is left out of the new catalog and its runs go
    // on the free list, which keeps a drop from costing the whole file written again. That is only
    // done while what is left holds more than the dropped tables did, see [`outweighs_dropped`].
    let dropped = held.as_ref().map(|held| dropped(&held.tables, &names)).unwrap_or_default();
    if restated
        && marked
        && held.as_ref().is_some_and(|held| wanted(&names).is_subset(&held.tables))
        && (dropped.is_empty()
            || outweighs_dropped(path, catalog, &names, &BTreeMap::new(), &dropped)?)
    {
        brew_storage_native::Writer::restate_dropping(path, &views, anchor, &marks, &dropped)?;
        rebind(path, catalog, &names, pages)?;
        return settle(catalog, &names, &changes, |_| false);
    }
    if restated && let Some(whole) = appended(path, catalog, &names, &views, anchor, marks, &stale)?
    {
        rebind(path, catalog, &names, pages)?;
        return settle(catalog, &names, &changes, |name| whole.contains(name));
    }
    let temporary = scratch(path)?;
    let mut writer: Option<brew_storage_native::Writer> = None;
    let mut orders = crate::ordered::Orders::default();
    for name in &names {
        let table = catalog.table(name)?;
        let fields = table.columns().to_vec();
        let mut open = match writer.take() {
            None => brew_storage_native::Writer::create(&temporary, name.table.clone(), fields.clone())?,
            Some(writer) => writer.next(name.table.clone(), fields.clone())?,
        };
        if let Some(clustering) = table.clustering() {
            open = open.declare(clustering.clone())?;
        }
        let constraints = table.stored_constraints()?;
        if !constraints.is_empty() {
            open = open.constrain(constraints)?;
        }
        match orders.of(catalog, name, &|_| true)? {
            Some(order) => crate::ordered::write(&mut open, table.rows(), &order, &fields)?,
            None => write_parts(&mut open, table.rows(), 0, &fields)?,
        }
        writer = Some(open);
    }
    let mut writer = writer.ok_or_else(|| Error::internal("a catalog with tables wrote none"))?;
    if let Some(anchor) = anchor {
        writer = writer.with_log_anchor(anchor.clone());
    }
    writer.with_views(views).finish()?;
    rename(&temporary, path)?;
    rebind(path, catalog, &names, pages)?;
    settle(catalog, &names, &changes, |_| true)
}

/// The rows appended to each table of `names` since the file last held it, for the tables a
/// checkpoint is about to write something of. The rows deleted or updated are not counted here,
/// since the file keeps every one of them since the table was written whole and the table reads
/// them back from it, see [`drifted`].
pub(crate) fn changes(catalog: &Catalog, names: &[QualifiedName]) -> BTreeMap<String, usize> {
    names
        .iter()
        .filter_map(|name| {
            let changed = match catalog.table(name).ok()?.rows() {
                brew_catalog::Rows::Grown(_, tail) | brew_catalog::Rows::Masked(_, _, tail) => {
                    tail.len()
                }
                brew_catalog::Rows::Native(_) | brew_catalog::Rows::Memory(_) => return None,
            };
            Some((name.table.clone(), changed))
        })
        .collect()
}

/// Brings each table's count of rows changed since it was last written whole up to date once a
/// checkpoint wrote the file, see [`drifted`]. A table `whole` says was written whole starts again
/// from nought, and one extended adds the rows it was extended with, from [`changes`].
pub(crate) fn settle(
    catalog: &mut Catalog,
    names: &[QualifiedName],
    changes: &BTreeMap<String, usize>,
    whole: impl Fn(&str) -> bool,
) -> Result<()> {
    for name in names {
        let table = catalog.table_mut(name)?;
        if whole(&name.table) {
            table.set_drift(0);
        } else if let Some(changed) = changes.get(&name.table) {
            table.set_drift(table.drift().saturating_add(*changed));
        }
    }
    Ok(())
}

/// Writes into the file what each table it holds is now declared with, where that changed and the
/// rows did not, so that the paths that carry a table forward by pointer carry the new declaration
/// with it. A `CREATE INDEX` on a table of a hundred million rows is then a new directory rather
/// than the table written again.
///
/// Returns false when a table could not be restated because the file is of a format this build
/// writes no directory into, and the caller writes the whole file instead. The readers still hold
/// the declarations they were opened with until the caller rebinds them, which every path after
/// this one does.
pub(crate) fn restate(
    path: &Path,
    catalog: &Catalog,
    names: &[QualifiedName],
    held: Option<&Held>,
    stale: &BTreeSet<String>,
) -> Result<bool> {
    let Some(held) = held else { return Ok(true) };
    for name in names {
        let table = catalog.table(name)?;
        let carried =
            !stale.contains(&name.table) && (table.rows().is_stored() || table.rows().markable());
        if !carried || table.declared_is_stored()? || !held.tables.contains(&name.table) {
            continue;
        }
        let not_null: Vec<bool> = table.columns().iter().map(|column| column.not_null).collect();
        if !brew_storage_native::restate(path, &name.table, table.stored_constraints()?, &not_null)? {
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
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    if temporary.exists() {
        std::fs::remove_file(&temporary).map_err(|error| Error::io(error.to_string()))?;
    }
    Ok(temporary)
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
    fs.rename(temporary, path)?;
    fs.sync_dir(directory_of(path))
}

/// The directory a path's name lives in. A bare file name has an empty parent rather than none,
/// and the directory it means is the current one.
pub(crate) fn directory_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// What the committed file holds, or `None` for a path nothing has been written to yet.
///
/// A path that is there but is not a native file this build can read is an error rather than a
/// `None`, because the caller's other answer is to write the whole file, and writing over something
/// that might be somebody else's is worse than refusing.
pub(crate) fn committed(path: &Path) -> Result<Option<Held>> {
    if !path.exists() {
        return Ok(None);
    }
    let held = brew_storage_native::Catalog::open(path)?;
    Ok(Some(Held {
        tables: held.names().map(str::to_string).collect(),
        filed: held
            .names()
            .filter_map(|name| Some((name.to_string(), held.filed(name)?)))
            .collect(),
        views: held.views().cloned().collect(),
        anchor: held.log_anchor().cloned(),
    }))
}

/// The tables of `names` whose rows are read from a version of the table that the committed file
/// `held` no longer has, see `brew_storage_native::Filed`.
///
/// A checkpoint that wrote the file from a copy of the catalog while commits went on leaves those
/// behind, see [`land`]: a table changed since the copy was taken keeps reading the pages it read
/// before, and the file has the copy's version of it. What the checkpoint paths carry forward,
/// extend or mark gone they do by the file's version, so such a table is written again whole.
pub(crate) fn stale(
    catalog: &Catalog,
    names: &[QualifiedName],
    held: Option<&Held>,
) -> BTreeSet<String> {
    names
        .iter()
        .filter(|name| {
            let Ok(table) = catalog.table(name) else { return false };
            let reader = match table.rows() {
                brew_catalog::Rows::Native(reader)
                | brew_catalog::Rows::Grown(reader, _)
                | brew_catalog::Rows::Masked(reader, ..) => reader,
                brew_catalog::Rows::Memory(_) => return false,
            };
            let Some(reader) = brew_storage_native::native_reader(reader.as_ref()) else {
                return false;
            };
            held.and_then(|held| held.filed.get(&name.table)) != Some(&reader.filed())
        })
        .map(|name| name.table.clone())
        .collect()
}

/// What the committed file says it holds, without reading a table directory for any of it.
pub(crate) struct Held {
    /// The names of its tables, which is all a checkpoint has to know about them.
    pub(crate) tables: BTreeSet<String>,
    /// Where it has each of them, see [`stale`].
    pub(crate) filed: BTreeMap<String, brew_storage_native::Filed>,
    /// Its views, whole, since a view is entirely in the catalog level.
    pub(crate) views: Vec<brew_storage_native::ViewEntry>,
    /// How much of the log it holds.
    pub(crate) anchor: Option<LogAnchor>,
}

/// The tables with the row count the committed catalog records for each of them.
///
/// Only one caller needs the counts and it needs them for one question, which is whether a table
/// already in the file would be in the way of a load streaming into it. See [`appendable`].
pub(crate) fn held_rows(path: &Path) -> Result<Option<BTreeMap<String, usize>>> {
    if !path.exists() {
        return Ok(None);
    }
    let held = brew_storage_native::Catalog::open(path)?;
    Ok(Some(held.rows().map(|(name, rows)| (name.to_string(), rows)).collect()))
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
/// `brew_catalog::Catalog::create_native_view` for why a file carries a cache at all.
pub(crate) fn views(catalog: &Catalog, database: &str) -> Vec<brew_storage_native::ViewEntry> {
    let macros = catalog
        .macros()
        .filter(|made| made.name.catalog.eq_ignore_ascii_case(database))
        .map(|made| brew_storage_native::ViewEntry {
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
    let views = catalog.stored_views_in(database).map(|view| brew_storage_native::ViewEntry {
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
pub(crate) fn kept_sequence(held: &brew_catalog::Sequence) -> brew_storage_native::ViewEntry {
    let brew_common::sequence::Options { increment, min, max, start, cycle } =
        held.counter().options();
    let (counter, uses) = held.counter().snapshot();
    let name = &held.name().table;
    let cycle_word = if cycle { " CYCLE" } else { "" };
    brew_storage_native::ViewEntry {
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
pub(crate) fn kept_type(held: &brew_catalog::UserType) -> brew_storage_native::ViewEntry {
    let name = &held.name().table;
    brew_storage_native::ViewEntry {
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
    kept: &brew_storage_native::ViewEntry,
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
    kept: &brew_storage_native::ViewEntry,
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
pub(crate) fn create_native_entry(
    catalog: &mut Catalog,
    database: &str,
    view: &brew_storage_native::ViewEntry,
) -> Result<()> {
    if !view.name.starts_with(KEPT) {
        return catalog.create_native_view_in(database, view);
    }
    if let Some(name) = view.name[KEPT.len_utf8()..].strip_prefix(SEQUENCE) {
        return create_kept_sequence(catalog, database, name, view);
    }
    if let Some(name) = view.name[KEPT.len_utf8()..].strip_prefix(TYPE) {
        return create_kept_type(catalog, database, name, view);
    }
    let aggregating: Vec<bool> = view.sql.chars().map(|flag| flag == '1').collect();
    let made = brew_logical_planner::bind::kept_macro(&view.statement, database, &aggregating)?;
    catalog.create_macro(made, false, false)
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
/// the pin. Any other path is a native file, named after the file without its extension unless
/// the statement names it. Its tables and views are read in now and written back when it is
/// detached, when it is checkpointed by name, and when the database closes. A file that is not
/// there yet is made empty now, the way the pin makes one.
pub(crate) fn attach_database(
    attach: brew_logical_planner::bind::Attach,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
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
                        "ATTACH of a database of type {kind}, since only native files are read so far"
                    )));
                }
            }
            // A native file keeps what any version of the pin's would, except that the pin keeps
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
            // How the pin lays out, reads and recovers its own file, which a native file has no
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
    if let Some(held) = catalog.attached(&name) {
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
                persist(&path, catalog, pages, &held)?;
            }
            catalog.detach(&held)?;
        }
    }
    if memory {
        if read_only {
            return Err(Error::catalog("Cannot launch in-memory database in read-only mode!"));
        }
        return catalog.attach_file(&name, None, false);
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
    if let Some(holder) = catalog.databases().iter().find(|held| held.path().is_some_and(same)) {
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
        brew_storage_native::Writer::empty(&path, &[], None)?;
    }
    let native = brew_storage_native::Catalog::open_in(&path, pages)?;
    catalog.attach_file(&name, Some(attach.path.clone()), read_only)?;
    if untyped_macros {
        catalog.keep_untyped_macros(&name);
    }
    let tables = native.names().map(str::to_string).collect::<Vec<_>>();
    for table in tables {
        catalog.create_native_table_in(&name, Arc::new(native.table(&table)?))?;
    }
    for view in native.views().cloned().collect::<Vec<_>>() {
        create_native_entry(catalog, &name, &view)?;
    }
    Ok(())
}

impl Shared {
    /// Marks the commit of what is being written to checkpoint rather than log.
    pub(crate) fn unlogged(&self) {
        if let Some(journal) = self.journal().as_mut() {
            journal.dirty();
        }
    }
}

impl Shared {
    /// Whether the log has passed `checkpoint_threshold` since the last checkpoint, or four times
    /// that while a checkpoint is in flight, see [`Self::checkpoint`].
    pub(crate) fn over(&self, journal: &Journal) -> bool {
        let threshold = self.inner.settings.checkpoint_threshold();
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

    /// Makes what the statement that just ran committed durable, which outside a transaction is
    /// every statement and inside one is the `COMMIT`.
    ///
    /// Appends the log can carry go to it as one block. Anything else checkpoints the default
    /// database, which writes what changed into the file along with the new cut. A statement that
    /// failed comes here too, because what it did before it failed is not undone.
    ///
    /// Takes the writer lock the statement ran under, so nothing commits between the statement and
    /// this. Under `visibility = committed` the lock is let go once the block is queued and before
    /// the wait, so the next statement's block can join the same sync.
    ///
    /// A commit that takes the log past `checkpoint_threshold` checkpoints once its block is
    /// durable, so what an open after a crash has to replay stays under that size.
    pub(crate) fn settle(&self, writing: MutexGuard<'_, ()>) -> Result<()> {
        if self.transacting() {
            return Ok(());
        }
        let Some(path) = self.inner.path.as_ref().filter(|_| self.inner.writable) else {
            return Ok(());
        };
        let mut catalog = self.committed();
        let mut journal = self.committed_journal();
        let Some(held) = journal.as_mut() else { return Ok(()) };
        // A checkpoint in flight that is done lands here, so the commit after it finds the log
        // short again.
        land(&mut catalog, held, false)?;
        stage_counters(&catalog, held);
        // A block the lane refused is followed by the checkpoint, which makes the same rows
        // durable the slow way.
        if !held.needs_checkpoint() {
            match held.enqueue(
                self.commit_sync(),
                self.conn.worker,
                self.inner.settings.log_lanes(),
            ) {
                Ok(None) if !self.over(held) => return Ok(()),
                Ok(None) => return self.checkpoint(path, &mut catalog, &mut journal),
                Ok(Some(pending)) => {
                    if self.inner.settings.visibility() == Visibility::Committed {
                        drop(journal);
                        drop(catalog);
                        drop(writing);
                        let waited = pending.wait();
                        if waited.is_ok() && !self.log_full() {
                            return Ok(());
                        }
                        let _writing = self.writing();
                        let mut catalog = self.committed();
                        let mut journal = self.committed_journal();
                        // Another commit may have checkpointed while this one waited.
                        if waited.is_ok() && !journal.as_ref().is_some_and(|held| self.over(held)) {
                            return Ok(());
                        }
                        if waited.is_ok() {
                            return self.checkpoint(path, &mut catalog, &mut journal);
                        }
                        return persist_main(
                            path,
                            &mut catalog,
                            &self.inner.pages,
                            &mut journal,
                            false,
                            &Upkeep::of(&self.inner.settings),
                        );
                    }
                    if pending.wait().is_ok() {
                        if !journal.as_ref().is_some_and(|held| self.over(held)) {
                            return Ok(());
                        }
                        return self.checkpoint(path, &mut catalog, &mut journal);
                    }
                }
                Err(_) => {}
            }
        }
        let upkeep = Upkeep::of(&self.inner.settings);
        persist_main(path, &mut catalog, &self.inner.pages, &mut journal, false, &upkeep)
    }
}

impl Shared {
    /// The checkpoint a commit makes once the log it wrote passed `checkpoint_threshold`: started
    /// on a thread of its own under `background_checkpoint`, see [`Flight`], and written before it
    /// returns otherwise.
    ///
    /// A log that grows to four times the threshold while one is in flight waits for it, so a
    /// checkpoint slower than the commits does not leave the log to grow without end.
    pub(crate) fn checkpoint(
        &self,
        path: &Path,
        catalog: &mut Catalog,
        journal: &mut Option<Journal>,
    ) -> Result<()> {
        let upkeep = Upkeep::of(&self.inner.settings);
        if self.inner.settings.background_checkpoint()
            && let Some(held) = journal.as_mut()
        {
            if held.flight.is_some() {
                land(catalog, held, true)?;
                if !self.over(held) {
                    return Ok(());
                }
            }
            // A table to put back in order or to write whole for its statistics is written before
            // the commit returns, see `crate::recluster` and [`drifted`].
            if !crate::recluster::any_decayed(catalog, DEFAULT_CATALOG, upkeep.depth)
                && drifted(catalog, DEFAULT_CATALOG).is_empty()
                && launch(path, catalog, &self.inner.pages, held)
            {
                return Ok(());
            }
        }
        persist_main(path, catalog, &self.inner.pages, journal, false, &upkeep)
    }
}

impl Shared {
    /// Lands the checkpoint in flight, if there is one, for a write of the file that does not go
    /// through [`persist_main`]. `catalog` is the committed one, held.
    ///
    /// # Errors
    ///
    /// If the log cannot recycle what the file now holds.
    pub(crate) fn land_flight(&self, catalog: &mut Catalog) -> Result<()> {
        match self.committed_journal().as_mut() {
            Some(journal) => land(catalog, journal, true),
            None => Ok(()),
        }
    }
}
