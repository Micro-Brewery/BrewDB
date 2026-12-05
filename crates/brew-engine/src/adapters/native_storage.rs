//! Transitional native_storage implementation; see README.md for removal owners.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use brew_catalog::{Catalog, DEFAULT_CATALOG, Key, KeyLog, QualifiedName};
use brew_common::{Clustering, Error, Field, LogicalType, Result, Value};
use brew_execution_common::legacy::Sink;
use brew_execution_common::{Lease, Morsel, Progress};
use brew_io::RealFilesystem;
use brew_common::metrics::{LoadProfile, Span, Stage};
use brew_storage_native::LogAnchor;
use brew_storage_native::graph::Edge;
use brew_vector::{Chunk, Data, Form, Selection, Vector};

use crate::adapters::*;
use crate::database::*;

/// What a load's global dictionaries may hold between them before the fastest growing one stops
/// taking values, which is a quarter of the memory limit.
///
/// The cap is there so a load cannot run out of memory on its dictionaries, and a fixed one was
/// wrong both ways. At 512 MB it demoted `URL` on ten million rows of ClickBench on a machine with
/// gigabytes to spare, and a demoted column is flattened on every read, which took `GROUP BY URL`
/// from 0.09 s to 2.2 s and every `URL` filter from about 0.1 s to 0.8 s. A quarter sits next to
/// the half [`page_budget`] gives the pages, so a tight limit still demotes early. No limit never
/// demotes for size.
pub(crate) fn dictionary_budget(limit: Option<u64>) -> u64 {
    limit.map_or(u64::MAX, |limit| limit / 4)
}

/// Checks a block size the way the pin does before it makes a file, even though a native file is
/// not laid out in blocks of that size.
pub(crate) fn check_block_size(size: u64) -> Result<()> {
    const SMALLEST: u64 = 16384;
    const LARGEST: u64 = 262_144;
    if !size.is_power_of_two() {
        return Err(Error::invalid_input(format!(
            "the block size must be a power of two, got {size}"
        )));
    }
    if size < SMALLEST {
        return Err(Error::invalid_input(format!(
            "the block size must be greater or equal than the minimum block size of {SMALLEST}, \
             got {size}"
        )));
    }
    if size > LARGEST {
        return Err(Error::invalid_input(format!(
            "the block size must be lesser or equal than the maximum block size of {LARGEST}, \
             got {size}"
        )));
    }
    Ok(())
}

pub(crate) fn option_flag(value: &Value) -> Result<bool> {
    match value {
        Value::Boolean(flag) => Ok(*flag),
        Value::Null => Ok(false),
        other => match other.to_string().to_ascii_lowercase().as_str() {
            "true" | "1" | "on" => Ok(true),
            "false" | "0" | "off" => Ok(false),
            text => Err(Error::binder(format!("Could not read \"{text}\" as a boolean"))),
        },
    }
}

/// Whether `database` is written to a file, which is the database the session opened when it has
/// one and any attached database with a file behind it that is not read only.
pub(crate) fn holds_a_file(inner: &Inner, catalog: &Catalog, database: &str) -> bool {
    if database.eq_ignore_ascii_case(DEFAULT_CATALOG) {
        return inner.path.is_some() && inner.writable;
    }
    catalog.attached(database).is_some_and(|held| held.path().is_some() && !held.read_only())
}

/// Refuses a column whose type the database file cannot store so far. This runs before the catalog
/// changes, because the file is written after the statement, and a table that it cannot write
/// would make every later write fail.
pub(crate) fn stored(name: &str, ty: &LogicalType) -> Result<()> {
    if brew_storage_native::stores(ty) {
        return Ok(());
    }
    Err(Error::not_implemented(format!(
        "column \"{name}\" of type {ty} in a database file, which cannot store it so far"
    )))
}

/// The attached databases with a file behind them that may be written, by name and path.
pub(crate) fn attached_files(catalog: &Catalog) -> Vec<(String, PathBuf)> {
    catalog
        .databases()
        .iter()
        .filter(|database| !database.read_only())
        .filter_map(|database| Some((database.name().to_string(), database.path()?.into())))
        .collect()
}

/// Whether two lists of views are the same views, ignoring the column cache on each.
pub(crate) fn same_views(
    held: &[brew_storage_native::ViewEntry],
    wanted: &[brew_storage_native::ViewEntry],
) -> bool {
    held.len() == wanted.len()
        && held.iter().zip(wanted).all(|(held, wanted)| {
            held.name == wanted.name
                && held.sql == wanted.sql
                && held.statement == wanted.statement
                && held.aliases == wanted.aliases
        })
}

/// Builds a key map over the parent column of every declared relationship.
///
/// A second pass, after the tables are in the file and not before, because a key map is derived
/// from a column and the column has to be readable to be derived from. Section 3.8 of
/// docs/specs/graph/03-the-file-format.md is where that is a rule rather than a convenience: a load that
/// inserts parent and child in one statement cannot know the parent's row ids while it is still
/// writing them.
///
/// Nothing here refuses anything. Section 3.1 says deleting every graph section changes no answer,
/// which cuts both ways: a relationship naming a table that is not here, or a column no form can
/// map, is passed over rather than made into an error, because the query it was declared for will
/// run either way and only the time is different. What did and did not get built is `brew_links()`.
pub(crate) fn index(
    path: &Path,
    catalog: &mut Catalog,
    links: &str,
    pages: &brew_storage_native::PagePool,
    only: Option<&BTreeSet<String>>,
) -> Result<()> {
    let declared = brew_exec::declared(catalog, links);
    if declared.is_empty() {
        return Ok(());
    }
    // A list and not a map, because a qualified name does not order and the count here is the
    // count of declared relationships. One entry per parent table, because section 3.7's budget is
    // a table's budget and a table whose maps are built one column at a time would spend it twice.
    let mut wanted: Vec<(QualifiedName, Vec<usize>)> = Vec::new();
    for link in &declared {
        let [column] = &link.parent.columns[..] else { continue };
        let Some(table) = catalog
            .stored_tables_in(DEFAULT_CATALOG)
            .find(|table| table.name().table.eq_ignore_ascii_case(&link.parent.table))
        else {
            continue;
        };
        let Some(at) = table.column_index(column) else { continue };
        // A key no form can map is passed over like the rest, and not refused at the build, which
        // would fail the checkpoint over a relationship that only ever made a query faster.
        if !brew_storage_native::graph::mappable(&table.columns()[at].ty) {
            continue;
        }
        let name = table.name().clone();
        if only.is_some_and(|only| !only.contains(&name.table)) {
            continue;
        }
        match wanted.iter_mut().find(|(held, _)| held == &name) {
            Some((_, columns)) if columns.contains(&at) => {}
            Some((_, columns)) => columns.push(at),
            None => wanted.push((name, vec![at])),
        }
    }
    // A table whose links are built again has all of them built, since a child table's links share
    // one budget and are attached together.
    let mut edges = edges_of(catalog, &declared);
    if let Some(only) = only {
        let touched = edges
            .iter()
            .filter(|edge| only.contains(&edge.child) || only.contains(&edge.parent))
            .map(|edge| edge.child.clone())
            .collect::<BTreeSet<_>>();
        edges.retain(|edge| touched.contains(&edge.child));
    }
    if wanted.is_empty() && (only.is_none() || edges.is_empty()) {
        return Ok(());
    }
    for (name, columns) in &wanted {
        brew_storage_native::graph::build_key_maps(path, &name.table, columns)?;
    }
    // The second pass section 3.8 asks for, and it is a second pass over the file and not only over
    // the declarations: a link is built by looking a child's keys up in the parent's key map, and
    // the loop above is what put that map in the file. Doing both in one walk would mean building
    // a link against a map that is still in memory, which works until the relationship's two tables
    // arrive in the other order.
    let mut names = wanted.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
    if !edges.is_empty() {
        brew_storage_native::graph::build_links(path, &edges)?;
        for edge in &edges {
            let Some(name) = catalog
                .stored_tables_in(DEFAULT_CATALOG)
                .find(|table| table.name().table == edge.child)
                .map(|table| table.name().clone())
            else {
                continue;
            };
            if !names.contains(&name) {
                names.push(name);
            }
        }
    }
    rebind(path, catalog, &names, pages)
}

/// Sketches the long text columns of every table in the file that has no current sketch, and
/// records the rows of each value of its coded text columns. See `brew_storage_native::postings`.
///
/// Apart from [`index`] because nothing has to be declared for it: a text sketch answers a `LIKE`
/// on the column it was built from and on nothing else, so the file is all it needs. A table whose
/// sketches are current is passed over, which is what keeps a checkpoint that changed one table
/// from reading the text of all of them. See `brew_storage_native::grams`.
///
/// `beside` runs on this thread while the text is read on another, and a checkpoint passes the
/// links. Neither reads what the other writes, and the two are paid at once rather than one after
/// the other: on JOB the links held a core and a half for 20 seconds and the text sections took 18
/// more after them. The file sees one attach at a time, which `brew_storage_native::attach` sees to.
pub(crate) fn sketch(
    path: &Path,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
    beside: impl FnOnce(&mut Catalog) -> Result<()>,
) -> Result<()> {
    let native = brew_storage_native::Catalog::open_in(path, pages)?;
    let mut stale = Vec::new();
    for name in native.names() {
        let reader = native.table(name)?;
        let grams = !brew_storage_native::grams::current(&reader);
        let postings = !brew_storage_native::postings::current(&reader);
        if grams || postings {
            stale.push((reader, grams, postings));
        }
    }
    drop(native);
    let tables =
        stale.iter().map(|(reader, _, _)| reader.table().name().to_owned()).collect::<Vec<_>>();
    // Each reader goes once its table is done, and the global dictionaries it opened with it.
    let text = move || -> Result<()> {
        for (reader, grams, postings) in stale {
            if grams {
                brew_storage_native::grams::build_text_grams_of(path, &reader)?;
            }
            if postings {
                brew_storage_native::postings::build_value_rows_of(path, &reader)?;
            }
        }
        Ok(())
    };
    let (sketched, linked) = if tables.is_empty() {
        (Ok(()), beside(catalog))
    } else {
        std::thread::scope(|scope| {
            let sketching = scope.spawn(text);
            let linked = beside(catalog);
            let sketched = sketching
                .join()
                .unwrap_or_else(|_| Err(Error::internal("the text sections' thread panicked")));
            (sketched, linked)
        })
    };
    linked?;
    sketched?;
    let mut names = Vec::new();
    for table in &tables {
        if let Some(name) = catalog
            .tables()
            .find(|held| held.name().table == *table)
            .map(|held| held.name().clone())
        {
            names.push(name);
        }
    }
    if names.is_empty() {
        return Ok(());
    }
    rebind(path, catalog, &names, pages)
}

/// The declared relationships whose four names all resolve, as the link builder wants them.
///
/// A declaration that names a table or a column that is not there is dropped rather than reported.
/// `brew_links()` is where a user finds out, because it reads the declaration and the file side by
/// side and can say which half is missing; a checkpoint can only refuse to index, and by section
/// 3.1 refusing to index is not an error.
pub(crate) fn edges_of(catalog: &Catalog, declared: &[brew_storage_native::graph_model::Relationship]) -> Vec<Edge> {
    let mut edges = Vec::new();
    for link in declared {
        let find = |name: &str| {
            catalog
                .stored_tables_in(DEFAULT_CATALOG)
                .find(|table| table.name().table.eq_ignore_ascii_case(name))
        };
        let (Some(child_table), Some(parent_table)) =
            (find(&link.child.table), find(&link.parent.table))
        else {
            continue;
        };
        let (Some(child_column), Some(parent_column)) =
            (key_in(child_table, &link.child.columns), key_in(parent_table, &link.parent.columns))
        else {
            continue;
        };
        edges.push(Edge {
            child: child_table.name().table.clone(),
            child_column,
            parent: parent_table.name().table.clone(),
            parent_column,
        });
    }
    edges
}

/// The number the graph sections name a key over these columns by, when there is one.
///
/// One column is its index and two are a pair, which is `brew_storage_native::graph::key_of`. The columns
/// have to be of the same count on both sides of a relationship, and the parser already refuses one
/// whose sides differ, so this does not check it again. A column of a type with no integer key form
/// has no number, so a relationship over text is passed over rather than failing the build.
pub(crate) fn key_in(table: &brew_catalog::Table, columns: &[String]) -> Option<usize> {
    let at = columns.iter().map(|column| table.column_index(column)).collect::<Option<Vec<_>>>()?;
    if !at.iter().all(|&at| brew_storage_native::graph::mappable(&table.columns()[at].ty)) {
        return None;
    }
    brew_storage_native::graph::key_of(&at)
}

/// Seals the keys of every table of the file into a run each, for the keys and unique indexes
/// whose run is missing or covers too little of the table now. See `brew_catalog::sealed`.
///
/// A lookup on a table just opened then reads the run rather than the key of every row of the
/// file. It runs after the links and beside the text sections, which read other columns and write
/// sections of their own.
pub(crate) fn seal(
    path: &Path,
    catalog: &mut Catalog,
    pages: &brew_storage_native::PagePool,
) -> Result<()> {
    let wanted = catalog
        .stored_tables_in(DEFAULT_CATALOG)
        .map(|table| {
            let keys = table.point_keys().into_iter().map(<[usize]>::to_vec).collect::<Vec<_>>();
            (table.name().clone(), keys)
        })
        .filter(|(_, keys)| !keys.is_empty())
        .collect::<Vec<_>>();
    if wanted.is_empty() {
        return Ok(());
    }
    let native = brew_storage_native::Catalog::open_in(path, pages)?;
    let mut names = Vec::new();
    for (name, keys) in &wanted {
        let Ok(reader) = native.table(&name.table) else { continue };
        let mut payloads = Vec::new();
        for key in keys {
            if brew_catalog::sealed::current(&reader, key) {
                continue;
            }
            if let Some(payload) = brew_catalog::sealed::seal(&reader, key)? {
                payloads.push((key.len(), brew_catalog::sealed::id(key), payload));
            }
        }
        if payloads.is_empty() {
            continue;
        }
        let attachments = payloads
            .iter()
            .map(|(columns, id, payload)| brew_storage_native::section::Attachment {
                kind: *brew_storage_native::section::KEY_RUNS,
                id: *id,
                flags: 0,
                header_bytes: u32::try_from(brew_catalog::sealed::head_bytes(*columns))
                    .unwrap_or(u32::MAX),
                bytes: payload,
            })
            .collect::<Vec<_>>();
        brew_storage_native::attach(path, &name.table, &attachments)?;
        names.push(name.clone());
    }
    drop(native);
    if names.is_empty() {
        return Ok(());
    }
    rebind(path, catalog, &names, pages)
}

/// Points every table at the generation the file now holds.
pub(crate) fn rebind(
    path: &Path,
    catalog: &mut Catalog,
    names: &[QualifiedName],
    pages: &brew_storage_native::PagePool,
) -> Result<()> {
    let native = brew_storage_native::Catalog::open_in(path, pages)?;
    for name in names {
        let reader = native.table(&name.table)?;
        catalog.table_mut(name)?.rebind_native(Arc::new(reader))?;
    }
    Ok(())
}

/// Writes the tables that changed into a new generation over the committed file, if it can.
///
/// It can when the file exists and names exactly the tables the catalog says are already native.
/// Then the ones it names are carried forward untouched and the rest are appended, and the cost of
/// the checkpoint is the size of what changed rather than the size of the database. That is the
/// difference between loading eight TPC-H tables one statement at a time and loading one of them
/// eight times over.
///
/// A table the file holds with no rows counts as one of the ones that changed rather than as a
/// disagreement, when the catalog has rows for it now. That is what a loading script leaves behind:
/// the schema is committed empty by one statement and each table is filled by the next. A table
/// with a primary key cannot stream into the file, because the sink does not check keys, so it
/// fills in memory and arrives here. Before this, it arrived as a disagreement, and every one of
/// those statements rewrote the whole database, which made loading the 21 tables of the JOB schema
/// one at a time cost more than twenty times what loading them took.
///
/// A table the file holds with rows, which rows were appended to since, is extended rather than
/// written again: its stripes stay where they are and only the rows since are written after them,
/// see `brew_storage_native::Writer::extend`. Before this, one row inserted into a table of a hundred
/// million made the next checkpoint write all hundred million again.
///
/// It cannot when the file is not there, when nothing in the catalog is native yet, or when the two
/// disagree about which tables exist, and the caller writes the whole file instead. A file that is
/// there but is not a native file this build can read is an error either way, so the error from
/// reading it is returned rather than swallowed into a rewrite that would overwrite it.
pub(crate) fn appended(
    path: &Path,
    catalog: &mut Catalog,
    names: &[QualifiedName],
    views: &[brew_storage_native::ViewEntry],
    anchor: Option<&LogAnchor>,
    mut marks: Vec<(String, brew_storage_native::GoneRows)>,
    stale: &BTreeSet<String>,
) -> Result<Option<BTreeSet<String>>> {
    let Some(held) = held_rows(path)? else { return Ok(None) };
    if held.is_empty() {
        return Ok(None);
    }
    // A table some rows were deleted from is carried forward too, with the rows gone written down
    // beside it, see [`marks`]. One that rows were appended to as well is extended below.
    let growing = |name: &str| {
        names.iter().any(|held| {
            held.table == name
                && catalog.table(held).is_ok_and(|table| table.rows().grown_from().is_some())
        })
    };
    // A table whose declared row order the file does not hold yet is written again, because one
    // carried forward or extended keeps the entry the file has, which has no declaration.
    let declared = |name: &str| {
        names.iter().any(|held| {
            held.table == name
                && catalog.table(held).is_ok_and(|table| table.file_declares_clustering())
        })
    };
    let native = names
        .iter()
        .filter(|name| !stale.contains(&name.table))
        .filter(|name| catalog.table(name).is_ok_and(|table| table.rows().is_stored()))
        .map(|name| name.table.clone())
        .chain(marks.iter().filter(|(name, _)| !growing(name)).map(|(name, _)| name.clone()))
        .filter(|name| declared(name))
        .collect::<BTreeSet<_>>();
    let dirty =
        names.iter().filter(|name| !native.contains(&name.table)).cloned().collect::<Vec<_>>();
    // A table the file holds that rows were only appended to keeps its stripes, and this
    // generation writes the appended rows after them. Where it has to be written whole instead,
    // which is a file of an older format, it is one of the disagreements below.
    let mut extended = BTreeMap::new();
    for name in dirty.iter().filter(|name| !stale.contains(&name.table)) {
        let table = catalog.table(name)?;
        let Some((rows, parts)) = table.rows().grown_from() else { continue };
        if !table.file_declares_clustering() {
            continue;
        }
        let marked = marks.iter().any(|(marked, _)| *marked == name.table);
        if held.get(&name.table) == Some(&rows)
            && brew_storage_native::extendable(path, &name.table, table.columns(), rows, marked)?
        {
            extended.insert(name.table.clone(), parts);
        }
    }
    // The rows gone from a table written again whole are not in what is written, so the record
    // goes only with the tables carried forward or extended.
    marks.retain(|(name, _)| native.contains(name) || extended.contains_key(name));
    // Every table the file holds is carried forward as it is, extended, or written again by this
    // generation, which drops the old entry of the same name when it starts the table. A table
    // written again with rows in it leaves its old stripes in the file as space nothing names, and
    // that is only worth it while most of the file is still live. Past that the whole file is
    // written again, which is what gives the space back.
    let again = |name: &String| held.contains_key(name) && !extended.contains_key(name);
    let rewritten = dirty.iter().any(|d| again(&d.table) && held[&d.table] > 0);
    // A table the file holds that the catalog dropped is left out of this generation, and the
    // space it held is dead the same way a table written again leaves its old stripes dead.
    let dropped = dropped(held.keys(), names);
    let emptied = dropped.iter().any(|name| held[name] > 0);
    let carried = held.keys().all(|name| {
        native.contains(name)
            || extended.contains_key(name)
            || dirty.iter().any(|d| &d.table == name)
            || dropped.contains(name)
    });
    if !carried || !native.iter().all(|name| held.contains_key(name)) {
        return Ok(None);
    }
    if rewritten && !mostly_live(path, catalog, names, &extended)? {
        return Ok(None);
    }
    if emptied && !outweighs_dropped(path, catalog, names, &extended, &dropped)? {
        return Ok(None);
    }
    let mut writer: Option<brew_storage_native::Writer> = None;
    let mut orders = crate::ordered::Orders::default();
    let whole = |name: &QualifiedName| {
        dirty.iter().any(|d| d == name) && !extended.contains_key(&name.table)
    };
    for name in &dirty {
        let table = catalog.table(name)?;
        let fields = table.columns().to_vec();
        let kept = extended.get(&name.table).copied();
        let copy = fields.clone();
        let table_name = name.table.clone();
        let mut open = match (writer.take(), kept, again(&name.table)) {
            (None, Some(_), _) => brew_storage_native::Writer::extend(path, table_name, copy)?,
            (None, None, true) => brew_storage_native::Writer::replace(path, table_name, copy)?,
            (None, None, false) => brew_storage_native::Writer::open(path, table_name, copy)?,
            (Some(writer), Some(_), _) => writer.next_extending(table_name, copy)?,
            (Some(writer), None, true) => writer.next_replacing(table_name, copy)?,
            (Some(writer), None, false) => writer.next(table_name, copy)?,
        };
        // The tables already in the file keep theirs, because they are carried forward by
        // directory pointer and their bytes are not rewritten. Only the ones being written here
        // need it said again.
        if let Some(clustering) = table.clustering() {
            open = open.declare(clustering.clone())?;
        }
        // Said even when there is nothing, because a table extended in place starts from what
        // its old directory held, and an index dropped since is still in that.
        open = open.constrain(table.stored_constraints()?)?;
        let order = if kept.is_none() { orders.of(catalog, name, &whole)? } else { None };
        match order {
            Some(order) => crate::ordered::write(&mut open, table.rows(), &order, &fields)?,
            None => write_parts(&mut open, table.rows(), kept.unwrap_or(0), &fields)?,
        }
        writer = Some(open);
    }
    let Some(mut writer) = writer else { return Ok(None) };
    writer = writer.dropping(&dropped).with_marks(marks);
    if let Some(anchor) = anchor {
        writer = writer.with_log_anchor(anchor.clone());
    }
    // Told rather than carried forward, because the caller's list is the catalog's and the writer's
    // is whatever the committed generation had. A view that was dropped since then is only missing
    // from the first of those.
    writer.with_views(views.to_vec()).finish()?;
    let whole = dirty.into_iter().filter(|name| !extended.contains_key(&name.table));
    Ok(Some(whole.map(|name| name.table).collect()))
}

/// The rows deleted from each table since its file last said, for the tables whose file is still
/// the one they were read from, see `brew_catalog::Rows::marks`. A checkpoint writes these down
/// beside the tables rather than write the rows they kept again.
pub(crate) fn marks(
    catalog: &Catalog,
    names: &[QualifiedName],
    stale: &BTreeSet<String>,
) -> Result<Vec<(String, brew_storage_native::GoneRows)>> {
    let mut marks = Vec::new();
    for name in names.iter().filter(|name| !stale.contains(&name.table)) {
        if let Some(gone) = catalog.table(name)?.rows().marks()? {
            marks.push((name.table.clone(), gone));
        }
    }
    Ok(marks)
}

/// Whether the tables a checkpoint keeps where they are, the native ones and the ones it extends,
/// hold at least half of the file. Below that, a checkpoint that writes a table again rather than
/// the whole file would leave a file that is mostly space nothing names, and writing the whole
/// file costs at most twice what the tables being written cost anyway.
///
/// So the space a table written again leaves behind is given back by the first checkpoint after
/// it reaches half the file, and a database whose small tables take updates and deletes does not
/// write its large tables again at every checkpoint.
pub(crate) fn mostly_live(
    path: &Path,
    catalog: &Catalog,
    names: &[QualifiedName],
    extended: &BTreeMap<String, usize>,
) -> Result<bool> {
    let size = std::fs::metadata(path)?.len();
    Ok(live_bytes(catalog, names, extended)?.saturating_mul(2) >= size)
}

/// Whether the tables a checkpoint keeps hold at least as much of the file as the tables of
/// `dropped` held before they were dropped, so leaving those out leaves a file at least half live
/// as far as tables go.
///
/// This is not [`mostly_live`], which weighs the tables kept against the whole file, because a
/// small file is mostly statistics, sketches and catalogs, and those count as dead there. A load
/// that sorts each table through a staging table drops one the size of the table it just filled,
/// and weighed against the file that was a rewrite of the database for a table that was a small
/// share of it. The space a drop gives back goes on the free list and the next tables are written into
/// it, so what has to stay bounded is how much a single drop leaves dead, not the file's overhead.
pub(crate) fn outweighs_dropped(
    path: &Path,
    catalog: &Catalog,
    names: &[QualifiedName],
    extended: &BTreeMap<String, usize>,
    dropped: &[String],
) -> Result<bool> {
    let held = brew_storage_native::Catalog::open(path)?;
    let mut dead = 0u64;
    for name in dropped {
        dead = dead.saturating_add(held.held_bytes(name)?);
    }
    Ok(live_bytes(catalog, names, extended)? >= dead)
}

/// The bytes the tables a checkpoint keeps where they are take in the file, the share of each a
/// table with rows gone from it still reads, see [`mostly_live`].
pub(crate) fn live_bytes(
    catalog: &Catalog,
    names: &[QualifiedName],
    extended: &BTreeMap<String, usize>,
) -> Result<u64> {
    let mut live = 0u64;
    for name in names {
        let reader = match catalog.table(name)?.rows() {
            brew_catalog::Rows::Native(reader) => reader,
            brew_catalog::Rows::Masked(reader, _, tail)
                if tail.is_empty() || extended.contains_key(&name.table) =>
            {
                reader
            }
            brew_catalog::Rows::Grown(reader, _) if extended.contains_key(&name.table) => reader,
            _ => continue,
        };
        let Some(reader) = brew_storage_native::native_reader(reader.as_ref()) else { continue };
        let layout = reader.layout();
        let mut held = layout.columns_total().saturating_add(layout.indexes);
        // Rows gone from a table still take their space, so only the share left counts as live.
        if let Some(gone) = catalog.table(name)?.rows().gone() {
            let rows = reader.table().rows().max(1) as u128;
            let left = rows.saturating_sub(gone.total() as u128);
            held = u64::try_from(u128::from(held) * left / rows).unwrap_or(held);
        }
        live = live.saturating_add(held).saturating_add(layout.directory);
    }
    Ok(live)
}

/// How many rows a checkpoint gathers small chunks into before writing them as one part.
pub(crate) const PART_ROWS: usize = 8_192;

/// Writes a table's chunks from `from` on, with runs of small ones joined into parts of about
/// [`PART_ROWS`] rows.
///
/// Each chunk handed to the writer is a part of its own in the file. A table filled by single row
/// inserts holds a chunk for every one, and written one for one that was a thousand parts of one
/// row for a thousand inserts, which cost the checkpoint a second and every scan after it a
/// thousand part headers to walk.
pub(crate) fn write_parts(
    open: &mut brew_storage_native::Writer,
    rows: &brew_catalog::Rows,
    from: usize,
    fields: &[Field],
) -> Result<()> {
    let columns = (0..fields.len()).collect::<Vec<_>>();
    let mut held: Vec<Chunk> = Vec::new();
    let mut count = 0;
    for at in from..rows.chunk_count() {
        let chunk = rows.read(at, &columns)?;
        // What is held goes out before a chunk that would take it past a part, because a chunk is
        // at most one vector long and two 5,000-row chunks joined are not.
        if !held.is_empty() && count + chunk.len() > PART_ROWS {
            open.append(&joined(&held, fields, count)?)?;
            held.clear();
            count = 0;
        }
        if chunk.len() >= PART_ROWS {
            open.append(&chunk)?;
            continue;
        }
        count += chunk.len();
        held.push(chunk);
    }
    if !held.is_empty() {
        open.append(&joined(&held, fields, count)?)?;
    }
    Ok(())
}

/// Chunks of the same columns laid end to end as one, `rows` long.
pub(crate) fn joined(held: &[Chunk], fields: &[Field], rows: usize) -> Result<Chunk> {
    if let [only] = held {
        return Ok(only.clone());
    }
    let mut columns = Vec::with_capacity(fields.len());
    for (column, field) in fields.iter().enumerate() {
        let pieces = held.iter().map(|chunk| chunk.column(column)).collect::<Result<Vec<_>>>()?;
        if let Ok(Some(vector)) = brew_vector::concat(&field.ty, &pieces) {
            columns.push(vector);
            continue;
        }
        let mut values = Vec::with_capacity(rows);
        for vector in &pieces {
            for row in 0..vector.len() {
                values.push(vector.try_value_at(row)?);
            }
        }
        columns.push(Vector::from_values(field.ty.clone(), &values)?);
    }
    Chunk::with_rows(columns, rows)
}

/// The rows of a table at the given numbers, which are in order, with every column of each.
pub(crate) fn numbered_rows(
    table: &brew_catalog::Table,
    numbers: &[u64],
) -> Result<Vec<Vec<Value>>> {
    let rows = table.rows();
    let columns: Vec<usize> = (0..table.columns().len()).collect();
    let mut found = Vec::with_capacity(numbers.len());
    let mut wanted = numbers.iter().copied().peekable();
    let mut base = 0;
    for at in 0..rows.chunk_count() {
        let end = base + rows.chunk_len(at)? as u64;
        if wanted.peek().is_some_and(|&number| number < end) {
            let chunk = rows.read(at, &columns)?;
            while let Some(number) = wanted.next_if(|&number| number < end) {
                found.push(chunk.row((number - base) as usize).collect());
            }
        }
        base = end;
    }
    Ok(found)
}

/// The rows an `UPDATE` or a `DELETE` source produced, split by the flag column after the table's.
///
/// The first half is what the table holds afterwards, which is every row for an `UPDATE` and the
/// unflagged ones for a `DELETE`. The second is the flagged rows, the ones the statement changed or
/// took out, and it is only built when a `RETURNING` list wants them. The count is how many were
/// flagged either way. The flag column is taken off both.
///
/// Last come the row numbers of the flagged rows among all the rows, and how many rows there were,
/// which is what a log record names them by. Without `keeping` the first half is left empty, for a
/// delete that only needs those numbers.
pub(crate) fn split(
    chunks: Vec<Chunk>,
    delete: bool,
    wanted: bool,
    keeping: bool,
) -> Result<Split> {
    let mut kept = Vec::with_capacity(chunks.len());
    let mut changed = Vec::new();
    let mut count = 0;
    let mut flagged = Vec::new();
    let mut scanned = 0;
    for chunk in chunks {
        let width = chunk.width().saturating_sub(1);
        let hit = hits(&chunk, width)?;
        count += hit.len();
        flagged.extend(hit.iter().map(|row| (scanned + row) as u64));
        scanned += chunk.len();
        let columns: Vec<usize> = (0..width).collect();
        let chunk = chunk.project(&columns)?;
        if wanted && !hit.is_empty() {
            changed.push(chunk.clone().select(&hit)?);
        }
        if !keeping {
            continue;
        }
        if delete {
            let rest = hit.complement(chunk.len());
            if !rest.is_empty() {
                kept.push(chunk.select(&rest)?);
            }
        } else {
            kept.push(chunk);
        }
    }
    Ok((kept, changed, count, flagged, scanned))
}

/// The rows of `chunk` whose column `flag` is true, which is the source of every `UPDATE` and
/// `DELETE` and so has as many rows as the table. The bytes of a flat column are read as they are,
/// because a value made and dropped for each of them was most of what a narrow update cost.
pub(crate) fn hits(chunk: &Chunk, flag: usize) -> Result<Selection> {
    let flags = chunk.column(flag)?;
    if let Some(Data::Bool(bytes)) = flags.data() {
        return Ok(Selection::from_predicate(chunk.len(), |row| {
            bytes[row] && !flags.is_null_at(row)
        }));
    }
    Ok(Selection::from_predicate(chunk.len(), |row| {
        chunk.value_at(row, flag) == Value::Boolean(true)
    }))
}

/// What [`split`] hands back.
pub(crate) type Split = (Vec<Chunk>, Vec<Chunk>, usize, Vec<u64>, usize);

/// Whether a table can be written straight into the file as its own generation.
///
/// The writer carries forward the tables the file names and nothing else, so the file and the
/// catalog have to already agree about which those are. A table the file names and the catalog has
/// dropped would come back, and a table the catalog holds that the file does not name would be left
/// out of the generation this commits and would only reach the file at the next rewrite, which is a
/// rewrite this was meant to avoid.
///
/// The target is counted out of both sides rather than assumed to be in the catalog, because a
/// `CREATE TABLE AS SELECT` asks this before it has made the entry.
pub(crate) fn appendable(path: &Path, catalog: &Catalog, target: &QualifiedName) -> Result<bool> {
    let Some(held) = held_rows(path)? else { return Ok(false) };
    // A committed table of this name with rows in it is one the writer would collide with, because
    // carrying those rows forward means reading and rewriting its pages. One with no rows is not:
    // the generation being written takes its place. That is what lets a schema created and
    // committed by an earlier statement still be loaded by a stream instead of through memory.
    if held.get(&target.table).is_some_and(|rows| *rows > 0) {
        return Ok(false);
    }
    // Everything the new generation carries forward, which is the file's tables without the one
    // being written. It has to match the catalog's other tables exactly for the same reason it
    // always did: a table in one and not the other is rows this generation would not carry.
    let carried =
        held.keys().filter(|name| *name != &target.table).cloned().collect::<BTreeSet<_>>();
    let others = catalog.stored_tables().filter(|table| table.name() != target).count();
    let native = catalog
        .stored_tables()
        .filter(|table| table.name() != target && table.rows().is_stored())
        .map(|table| table.name().table.clone())
        .collect::<BTreeSet<_>>();
    // The count as well as the set, because a table that is in neither is a table with rows in
    // memory that this generation would not carry.
    // Views are not asked about, because the writer that follows this carries forward whatever the
    // committed generation says about them and does not have to be told. A view made or dropped
    // since then is settled by the checkpoint after it, which sees the two lists differ.
    Ok(carried == native && others == native.len())
}

/// One pipeline instance's place in the source, and the run of chunks it is holding.
///
/// The run is what makes the sink safe to instance. A stripe has to be a contiguous run of the
/// source in order, and the writer cannot work out which of several interleaved callers a chunk
/// belongs to, so each instance groups its own and hands over whole stripes.
///
/// It is also where one instance's share of the load profile's convert stage is counted. Convert is
/// everything upstream of the writer, the scan and the operators between it and here, and nothing
/// times that directly. So the instance times itself from the first thing it is handed to
/// [`Sink::combine`], takes off the time it spent inside the writer, which the writer charges to
/// its own stages, and charges what is left once, at the end. Rows and bytes are plain integers
/// here and go to the profile in the same one call.
#[derive(Debug, Default)]
pub(crate) struct NativePlace {
    pub(crate) morsel: u64,
    pub(crate) chunk: u64,
    pub(crate) held: Vec<((u64, u64), Chunk)>,
    /// What `held` was charged to the load profile, given back once it is encoded.
    pub(crate) holding: u64,
    /// The stripe `held` goes into once there are [`FEED_PARTS`] of them, and how many parts it
    /// has been handed so far.
    pub(crate) building: Option<brew_storage_native::Building>,
    /// What `building` was last charged to the load profile, given back once it is written.
    pub(crate) built: u64,
    pub(crate) fed: usize,
    pub(crate) started: Option<Span>,
    pub(crate) inside_wall: u64,
    pub(crate) inside_cpu: u64,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    /// The keys of the rows this instance kept, one log for each key of the table.
    pub(crate) logs: Vec<KeyLog>,
}

impl NativePlace {
    /// Starts the instance's clock the first time it is called, on the thread that fills it.
    pub(crate) fn start(&mut self) {
        if self.started.is_none() {
            self.started = Some(Span::start());
        }
    }
}

/// A writer that has been told what order the rows it is about to take are meant to be in.
///
/// The declaration has to go down with the table the sink writes, and not only at a checkpoint that
/// rewrites the file. A streaming load is the path a table of any size takes, the rows arriving at
/// it are already sorted because the binder put the sort there, and without this the file would hold
/// the right rows in the right order with nothing saying so. The table is then rebound to what the
/// file says, so the declaration would be gone from the catalog as well, on the statement that
/// honoured it.
///
/// The keys go down with it for the same reason. A table loaded this way is not written again at
/// the next checkpoint, so a key the file does not hold is a key the next open does not have.
pub(crate) fn declared(
    writer: brew_storage_native::Writer,
    clustering: Option<Clustering>,
    keys: &[Key],
) -> Result<brew_storage_native::Writer> {
    let writer = match clustering {
        None => writer,
        Some(clustering) => writer.declare(clustering)?,
    };
    if keys.is_empty() {
        return Ok(writer);
    }
    let mut stored = brew_storage_native::Constraints::default();
    for key in keys {
        let columns = key
            .columns
            .iter()
            .map(|&column| u16::try_from(column))
            .collect::<std::result::Result<Vec<u16>, _>>()
            .map_err(|_| Error::internal("a key over a column past what a file can name"))?;
        stored.keys.push((columns, key.primary));
    }
    writer.constrain(stored)
}

/// How many rows a load asks the scan under it to gather small row groups into, as one morsel.
///
/// The sink never lets a stripe span two morsels, so a Parquet file of eight thousand row groups
/// loaded a group at a time is eight thousand row stripes, written one at a time behind the
/// writer's lock. Loading the ClickBench ten million row sample (1,203 groups) on the 32 thread
/// gamingpc took 76.4 s that way. Gathered, it took 17.0 s at 32,768 rows, 20.8 s at 131,072 and
/// 19.9 s at 524,288, and the smallest target wrote a 2.31 GiB file against 1.55 GiB for the other
/// two, because short stripes compress worse. The largest peaked at 6.46 GiB of memory against 3.37
/// GiB, so this is the middle one: the file size and query speed of a full stripe at half its peak.
pub(crate) const GATHER_ROWS: usize = 131_072;

/// How many chunks a load instance holds before it encodes them into the stripe it is building.
///
/// A stripe is [`brew_storage_native::STRIPE_PARTS`] chunks, and an instance used to hold them all decoded
/// until the stripe was full. Loading ClickBench `hits_0` at six threads on server2 peaked at about
/// 1.03 GB that way and at about 0.89 GB feeding eight at a time, with the same file. Sixteen at a
/// time peaked the same as eight. Eight keeps a batch big enough that spreading its columns over
/// the encode workers is still worth starting them.
pub(crate) const FEED_PARTS: usize = 8;

/// The root of a file-backed initial insert.
#[derive(Debug)]
pub(crate) struct NativeSink {
    pub(crate) writer: Mutex<Option<brew_storage_native::Writer>>,
    /// Encodes a stripe as far as it can be without the writer, so that the lock is held for the
    /// dictionary merge and the write rather than the whole encode.
    pub(crate) preparer: brew_storage_native::Preparer,
    /// Merges a prepared stripe into the table's dictionaries one column lock at a time, so the
    /// writer's own lock is held only for the write.
    pub(crate) merger: brew_storage_native::Merger,
    /// The file being written, when it is not the database itself, and what gets renamed over the
    /// database at the end. `None` for an append, which writes the database in place and has
    /// nothing to rename: the bytes go past the catalog the committed generation points at, and
    /// the file still reads as that generation until the last write lands in the header.
    pub(crate) temporary: Option<PathBuf>,
    pub(crate) target: PathBuf,
    pub(crate) name: QualifiedName,
    pub(crate) fields: Vec<Field>,
    pub(crate) profile: Arc<LoadProfile>,
    /// The table's primary key and unique constraints, which the rows are checked against once
    /// they have all arrived and before the file says they are there.
    pub(crate) keys: Vec<Key>,
    /// What the instances noted of the keys, one log for each key.
    pub(crate) logged: Mutex<Vec<KeyLog>>,
    /// Whether the check found a key twice, which is the caller's sign to load the rows through
    /// the table instead and let it name the key the way the pin does.
    pub(crate) repeated: AtomicBool,
}

impl NativeSink {
    /// Checks the chunk's NOT NULL columns and holds it for the next stripe.
    pub(crate) fn keep(&self, chunk: Chunk, place: &mut NativePlace) -> Result<Progress> {
        for (at, field) in self.fields.iter().enumerate().filter(|(_, field)| field.not_null) {
            let vector = chunk.column(at)?;
            let null = match vector.form() {
                Form::Dictionary | Form::Rle => (0..vector.len()).any(|row| vector.is_null_at(row)),
                _ => vector.validity().has_nulls(vector.len()),
            };
            if null {
                let row = (0..vector.len()).find(|&row| vector.is_null_at(row)).unwrap_or(0);
                let row = brew_catalog::row_of(&chunk, row)?;
                return Err(brew_catalog::null_in(&self.name, &field.name, &row));
            }
        }
        if !self.keys.is_empty() {
            place.logs.resize_with(self.keys.len(), KeyLog::default);
            for (log, key) in place.logs.iter_mut().zip(&self.keys) {
                log.record(&chunk, key)?;
            }
        }
        self.begin(place);
        place.rows = place.rows.saturating_add(chunk.len() as u64);
        let footprint = chunk.footprint() as u64;
        place.bytes = place.bytes.saturating_add(footprint);
        place.holding = place.holding.saturating_add(footprint);
        self.profile.hold(footprint);
        place.held.push(((place.morsel, place.chunk), chunk));
        place.chunk = place.chunk.saturating_add(1);
        if place.held.len() == FEED_PARTS {
            self.feed(place)?;
        }
        if place.fed.saturating_add(place.held.len()) == brew_storage_native::STRIPE_PARTS {
            self.hand_over(place)?;
        }
        Ok(Progress::More)
    }

    pub(crate) fn create(
        target: &Path,
        name: QualifiedName,
        fields: Vec<Field>,
        clustering: Option<Clustering>,
        limit: Option<u64>,
        keys: Vec<Key>,
    ) -> Result<Self> {
        let temporary = target.with_extension(format!("{}.tmp", std::process::id()));
        if temporary.exists() {
            std::fs::remove_file(&temporary).map_err(|error| Error::io(error.to_string()))?;
        }
        let profile = LoadProfile::begin(name.table.clone());
        let writer = brew_storage_native::Writer::create(&temporary, name.table.clone(), fields.clone())?
            .with_profile(Arc::clone(&profile))
            .with_dictionary_cap(dictionary_budget(limit));
        let mut writer = declared(writer, clustering, &keys)?;
        Ok(Self {
            preparer: writer.preparer(),
            merger: writer.merger()?,
            writer: Mutex::new(Some(writer)),
            temporary: Some(temporary),
            target: target.to_path_buf(),
            name,
            fields,
            profile,
            keys,
            logged: Mutex::default(),
            repeated: AtomicBool::new(false),
        })
    }

    /// The same sink against a file that is already a database, as the generation after the one it
    /// holds.
    pub(crate) fn open(
        target: &Path,
        name: QualifiedName,
        fields: Vec<Field>,
        clustering: Option<Clustering>,
        limit: Option<u64>,
        keys: Vec<Key>,
    ) -> Result<Self> {
        let profile = LoadProfile::begin(name.table.clone());
        let writer = brew_storage_native::Writer::open(target, name.table.clone(), fields.clone())?
            .with_profile(Arc::clone(&profile))
            .with_dictionary_cap(dictionary_budget(limit));
        let mut writer = declared(writer, clustering, &keys)?;
        Ok(Self {
            preparer: writer.preparer(),
            merger: writer.merger()?,
            writer: Mutex::new(Some(writer)),
            temporary: None,
            target: target.to_path_buf(),
            name,
            fields,
            profile,
            keys,
            logged: Mutex::default(),
            repeated: AtomicBool::new(false),
        })
    }

    /// Runs `work` on the writer under its lock, charging the wait for the lock as a write wait.
    pub(crate) fn locked<T>(
        &self,
        work: impl FnOnce(&mut brew_storage_native::Writer) -> Result<T>,
    ) -> Result<T> {
        let waiting = Instant::now();
        let mut writer =
            self.writer.lock().map_err(|_| Error::internal("native writer panicked"))?;
        self.profile.waited(Stage::Write, elapsed_ns(waiting));
        work(
            writer
                .as_mut()
                .ok_or_else(|| Error::internal("native writer was already committed"))?,
        )
    }

    /// Starts the instance's clock and counts it among the callers sharing the encode, the first
    /// time it is handed anything.
    pub(crate) fn begin(&self, place: &mut NativePlace) {
        if place.started.is_none() {
            self.preparer.join();
        }
        place.start();
    }

    /// Encodes the chunks this instance is holding into the stripe it is building, and lets them go.
    pub(crate) fn feed(&self, place: &mut NativePlace) -> Result<()> {
        if place.held.is_empty() {
            return Ok(());
        }
        let parts = std::mem::take(&mut place.held);
        let holding = std::mem::take(&mut place.holding);
        place.fed = place.fed.saturating_add(parts.len());
        let inside = Span::start();
        let building = place.building.get_or_insert_with(|| self.preparer.start());
        let fed = self.preparer.feed(building, parts);
        // The rows are charged until they are encoded, which is when they are let go, and what
        // the stripe built from them is charged from here until it is written. The stripe is
        // charged first so the two never both look let go at once.
        let now = building.held();
        if now >= place.built {
            self.profile.hold(now - place.built);
        } else {
            self.profile.release(place.built - now);
        }
        place.built = now;
        self.profile.release(holding);
        let (wall, cpu) = inside.stop();
        place.inside_wall = place.inside_wall.saturating_add(wall);
        place.inside_cpu = place.inside_cpu.saturating_add(cpu);
        fed
    }

    /// Hands the stripe this instance is building to the writer.
    pub(crate) fn hand_over(&self, place: &mut NativePlace) -> Result<()> {
        self.feed(place)?;
        place.fed = 0;
        let Some(building) = place.building.take() else { return Ok(()) };
        // Once a stripe, so both clocks. The waits for the lock are write waits: they are the time
        // one instance spent while another was writing its stripe, which is the cost of the writer
        // being one file behind one lock.
        //
        // The lock is taken once, to write. The encode before it needs nothing of the writer, and
        // the merge takes the lock of each column it merges into instead, so two stripes merge at
        // once unless they want the same column at the same moment. That is what lets thirty two
        // instances keep going when one of them is merging `URL`.
        let inside = Span::start();
        let appended = self.preparer.finish(building).and_then(|prepared| {
            let merged = self.merger.merge(prepared)?;
            let mut paged = merged.pages()?;
            self.merger.give_back(&mut paged)?;
            self.locked(|writer| writer.write(paged))
        });
        let (wall, cpu) = inside.stop();
        place.inside_wall = place.inside_wall.saturating_add(wall);
        place.inside_cpu = place.inside_cpu.saturating_add(cpu);
        self.profile.release(std::mem::take(&mut place.built));
        // The stripe's rows, its pages and whatever the encode built along the way were all just
        // let go, which is the moment the allocator has the most to hand back.
        brew_common::heap::release();
        appended
    }
}

impl Sink for NativeSink {
    type Local = NativePlace;

    fn parallel(&self) -> bool {
        // The writer is one file behind one lock, but a stripe is encoded before the lock is taken
        // and its pages are built between the two times it is, so what one instance holds the
        // lock for is the dictionary merge and the write. More than one instance buys the read,
        // which is decoding a row group of the Parquet source, and the encode, which is most of
        // what a load costs.
        true
    }

    fn local(&self) -> Self::Local {
        NativePlace::default()
    }

    fn gather(&self) -> usize {
        GATHER_ROWS
    }

    fn at(&self, morsel: &Morsel, place: &mut Self::Local) -> Result<()> {
        self.begin(place);
        // A stripe never spans two morsels, so that its parts are a run of the source with nothing
        // from another instance in the middle of them. The cost is a short stripe at the end of
        // each morsel, and a morsel on ClickBench is a whole row group of about a million rows, or
        // a run of small groups gathered up to GATHER_ROWS.
        self.hand_over(place)?;
        place.morsel = morsel.index();
        place.chunk = 0;
        Ok(())
    }

    fn keeps_morsels(&self) -> bool {
        true
    }

    fn sink(&self, chunk: &Chunk, place: &mut Self::Local) -> Result<Progress> {
        self.keep(chunk.clone(), place)
    }

    /// Keeps the chunk itself rather than a copy of it, which on a `lineitem` load from CSV was
    /// about a tenth of the page faults and all of the copying the sink did.
    fn sink_taking(&self, chunk: &mut Chunk, place: &mut Self::Local) -> Result<Progress> {
        self.keep(std::mem::replace(chunk, Chunk::empty(&[])), place)
    }

    fn combine(&self, mut local: Self::Local) -> Result<()> {
        if !local.logs.is_empty() {
            let mut logged =
                self.logged.lock().map_err(|_| Error::internal("a key log panicked"))?;
            logged.resize_with(self.keys.len(), KeyLog::default);
            for (log, theirs) in logged.iter_mut().zip(std::mem::take(&mut local.logs)) {
                log.merge(theirs);
            }
        }
        // Counted out before its last stripe, which is when the others may have finished already
        // and there are cores for it to spread over.
        if local.started.is_some() {
            self.preparer.leave();
        }
        let handed = self.hand_over(&mut local);
        if let Some(started) = local.started.take() {
            let (wall, cpu) = started.stop();
            self.profile.charge(
                Stage::Convert,
                wall.saturating_sub(local.inside_wall),
                cpu.saturating_sub(local.inside_cpu),
            );
            self.profile.moved(Stage::Convert, 0, local.bytes, local.rows);
        }
        handed
    }

    fn finalize(&self, _threads: &Lease<'_>) -> Result<()> {
        // Before the commit, so a load that repeats a key leaves the database as it was.
        let mut logged = std::mem::take(
            &mut *self.logged.lock().map_err(|_| Error::internal("a key log panicked"))?,
        );
        if logged.iter_mut().any(KeyLog::repeats) {
            self.repeated.store(true, Ordering::Relaxed);
            if let Some(temporary) = &self.temporary {
                let _ = std::fs::remove_file(temporary);
            }
            return Err(Error::constraint("a streamed load repeated a key"));
        }
        drop(logged);
        let writer = self
            .writer
            .lock()
            .map_err(|_| Error::internal("native writer panicked"))?
            .take()
            .ok_or_else(|| Error::internal("native writer was already committed"))?;
        writer.finish()?;
        let Some(temporary) = &self.temporary else {
            self.profile.finish();
            return Ok(());
        };
        let renamed = {
            let _timing = self.profile.span(Stage::Publish);
            publish(&RealFilesystem::new(), temporary, &self.target)
        };
        self.profile.finish();
        renamed
    }
}

impl Drop for NativeSink {
    /// A load that failed or was cancelled still ends, and its profile says how long it ran before
    /// it did. A profile that was finished already keeps the time it had.
    fn drop(&mut self) {
        self.profile.finish();
    }
}
