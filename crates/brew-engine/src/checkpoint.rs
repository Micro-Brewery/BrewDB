//! Catalog-level persisted storage helpers, maintenance indexing, and streamed load sink.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use brew_catalog::{Catalog, DEFAULT_CATALOG, Key, QualifiedName, TableMeta};
use brew_common::{Clustering, Error, Field, LogicalType, Result, Value};
use brew_storage::graph_model::{Edge, Relationship};
use brew_storage::persisted::{
    Constraints, GoneRows, KEY_RUNS_SECTION, LogAnchor, PersistedBatchWriter, PersistedPageCache,
    PersistedStreamWriter, SectionAttachment, StreamWriteSpec, ViewEntry,
};
use brew_storage::{RowAccess, RowStorage};
use brew_vector::{Chunk, Data, Selection, Vector};

use crate::database::*;
use crate::persistence::{dropped, held_rows};
use crate::state::{DatabaseState, key_specs, storage_constraints_of};

pub(crate) use brew_storage::persisted::check_block_size;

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
pub(crate) fn holds_a_file(instance: &DatabaseInstance, catalog: &Catalog, database: &str) -> bool {
    if database.eq_ignore_ascii_case(DEFAULT_CATALOG) {
        return instance.path.is_some() && instance.writable;
    }
    catalog.attached(database).is_some_and(|held| held.path().is_some() && !held.read_only())
}

/// Refuses a column whose type the database file cannot store so far. This runs before the catalog
/// changes, because the file is written after the statement, and a table that it cannot write
/// would make every later write fail.
pub(crate) fn stored(name: &str, ty: &LogicalType) -> Result<()> {
    if crate::persisted_store().stores_type(ty) {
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
pub(crate) fn same_views(held: &[ViewEntry], wanted: &[ViewEntry]) -> bool {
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
    state: &mut DatabaseState,
    links: &str,
    pages: &Arc<dyn PersistedPageCache>,
    only: Option<&BTreeSet<String>>,
) -> Result<()> {
    let store = crate::persisted_store();
    let declared = brew_system_tables::declared_links(&state.catalog, links);
    if declared.is_empty() {
        return Ok(());
    }
    let mut wanted: Vec<(QualifiedName, Vec<usize>)> = Vec::new();
    for link in &declared {
        let [column] = &link.parent.columns[..] else { continue };
        let Some(table) = state
            .catalog
            .stored_tables_in(DEFAULT_CATALOG)
            .find(|table| table.name().table.eq_ignore_ascii_case(&link.parent.table))
        else {
            continue;
        };
        if state.row_storage_by_oid(table.oid()).is_none() {
            continue;
        }
        let Some(at) = table.column_index(column) else { continue };
        if !store.is_mappable_key_type(&table.columns()[at].ty) {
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
    let mut edges = edges_of(&state.catalog, &declared);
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
        store.build_key_maps(path, &name.table, columns)?;
    }
    let mut names = wanted.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
    if !edges.is_empty() {
        store.build_links(path, &edges)?;
        for edge in &edges {
            let Some(name) = state
                .catalog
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
    rebind(path, state, &names, pages)
}

pub(crate) fn sketch(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
    beside: impl FnOnce(&mut DatabaseState) -> Result<()>,
) -> Result<()> {
    let pending = crate::persisted_store().prepare_text_sketches(path, pages.as_ref())?;
    let tables = pending.tables().to_vec();
    let (sketched, linked) = if tables.is_empty() {
        (Ok(()), beside(state))
    } else {
        std::thread::scope(|scope| {
            let sketching = scope.spawn(move || pending.build());
            let linked = beside(state);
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
        if let Some(name) = state
            .catalog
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
    rebind(path, state, &names, pages)
}

/// The declared relationships whose four names all resolve, as the link builder wants them.
pub(crate) fn edges_of(catalog: &Catalog, declared: &[Relationship]) -> Vec<Edge> {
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
pub(crate) fn key_in(table: &TableMeta, columns: &[String]) -> Option<usize> {
    let store = crate::persisted_store();
    let at = columns.iter().map(|column| table.column_index(column)).collect::<Option<Vec<_>>>()?;
    if !at.iter().all(|&at| store.is_mappable_key_type(&table.columns()[at].ty)) {
        return None;
    }
    store.key_of(&at)
}

/// Seals the keys of every table of the file into a run each, for the keys and unique indexes
/// whose run is missing or covers too little of the table now. See `brew_storage::sealed`.
pub(crate) fn seal(
    path: &Path,
    state: &mut DatabaseState,
    pages: &Arc<dyn PersistedPageCache>,
) -> Result<()> {
    let store = crate::persisted_store();
    let wanted = state
        .catalog
        .stored_tables_in(DEFAULT_CATALOG)
        .filter_map(|table| {
            let storage = state.row_storage_by_oid(table.oid())?;
            let keys = storage.point_keys().into_iter().map(<[usize]>::to_vec).collect::<Vec<_>>();
            Some((table.name().clone(), keys))
        })
        .filter(|(_, keys)| !keys.is_empty())
        .collect::<Vec<_>>();
    if wanted.is_empty() {
        return Ok(());
    }
    let persisted_catalog = store.open_catalog(path, Some(pages.as_ref()))?;
    let mut names = Vec::new();
    for (name, keys) in &wanted {
        let Ok(reader) = persisted_catalog.table(&name.table) else { continue };
        let mut payloads = Vec::new();
        for key in keys {
            if brew_storage::sealed::current(reader.as_ref(), key) {
                continue;
            }
            if let Some(payload) = brew_storage::sealed::seal(reader.as_ref(), key)? {
                payloads.push((key.len(), brew_storage::sealed::id(key), payload));
            }
        }
        if payloads.is_empty() {
            continue;
        }
        let attachments = payloads
            .into_iter()
            .map(|(columns, id, bytes)| SectionAttachment {
                kind: *KEY_RUNS_SECTION,
                id,
                flags: 0,
                header_bytes: u32::try_from(brew_storage::sealed::head_bytes(columns))
                    .unwrap_or(u32::MAX),
                bytes,
            })
            .collect::<Vec<_>>();
        store.attach_sections(path, &name.table, &attachments)?;
        names.push(name.clone());
    }
    drop(persisted_catalog);
    if names.is_empty() {
        return Ok(());
    }
    rebind(path, state, &names, pages)
}

/// Points every table at the generation the file now holds.
pub(crate) fn rebind(
    path: &Path,
    state: &mut DatabaseState,
    names: &[QualifiedName],
    pages: &Arc<dyn PersistedPageCache>,
) -> Result<()> {
    let persisted_catalog = crate::persisted_store().open_catalog(path, Some(pages.as_ref()))?;
    for name in names {
        if state.row_storage(name).is_err() {
            continue;
        }
        let reader = persisted_catalog.table(&name.table)?;
        state.row_storage_mut(name)?.rebind_snapshot(reader)?;
    }
    Ok(())
}

pub(crate) fn appended(
    path: &Path,
    state: &mut DatabaseState,
    names: &[QualifiedName],
    views: &[ViewEntry],
    anchor: Option<&LogAnchor>,
    mut marks: Vec<(String, GoneRows)>,
    stale: &BTreeSet<String>,
) -> Result<Option<BTreeSet<String>>> {
    let store = crate::persisted_store();
    let Some(held) = held_rows(path)? else { return Ok(None) };
    if held.is_empty() {
        return Ok(None);
    }
    let growing = |name: &str| {
        names.iter().any(|held| {
            held.table == name
                && state.row_storage(held).is_ok_and(|rs| rs.rows().grown_from().is_some())
        })
    };
    let declared = |name: &str| {
        names.iter().any(|held| {
            held.table == name
                && state.row_storage(held).is_ok_and(RowStorage::file_declares_clustering)
        })
    };
    let reusable = names
        .iter()
        .filter(|name| !stale.contains(&name.table))
        .filter(|name| state.row_storage(name).is_ok_and(|rs| rs.rows().is_stored()))
        .map(|name| name.table.clone())
        .chain(marks.iter().filter(|(name, _)| !growing(name)).map(|(name, _)| name.clone()))
        .filter(|name| declared(name))
        .collect::<BTreeSet<_>>();
    let dirty =
        names.iter().filter(|name| !reusable.contains(&name.table)).cloned().collect::<Vec<_>>();
    let mut extended = BTreeMap::new();
    for name in dirty.iter().filter(|name| !stale.contains(&name.table)) {
        let (table, storage) = state.table_and_storage(name)?;
        let Some((rows, parts)) = storage.rows().grown_from() else { continue };
        if !storage.file_declares_clustering() {
            continue;
        }
        let marked = marks.iter().any(|(marked, _)| *marked == name.table);
        if held.get(&name.table) == Some(&rows)
            && store.can_extend(path, &name.table, table.columns(), rows, marked)?
        {
            extended.insert(name.table.clone(), parts);
        }
    }
    marks.retain(|(name, _)| reusable.contains(name) || extended.contains_key(name));
    let again = |name: &String| held.contains_key(name) && !extended.contains_key(name);
    let rewritten = dirty.iter().any(|d| again(&d.table) && held[&d.table] > 0);
    let dropped = dropped(held.keys(), names);
    let emptied = dropped.iter().any(|name| held[name] > 0);
    let carried = held.keys().all(|name| {
        reusable.contains(name)
            || extended.contains_key(name)
            || dirty.iter().any(|d| &d.table == name)
            || dropped.contains(name)
    });
    if !carried || !reusable.iter().all(|name| held.contains_key(name)) {
        return Ok(None);
    }
    if rewritten && !mostly_live(path, state, names, &extended)? {
        return Ok(None);
    }
    if emptied && !outweighs_dropped(path, state, names, &extended, &dropped)? {
        return Ok(None);
    }
    let mut writer: Option<Box<dyn PersistedBatchWriter>> = None;
    let mut orders = crate::ordered::Orders::default();
    let whole = |name: &QualifiedName| {
        dirty.iter().any(|d| d == name) && !extended.contains_key(&name.table)
    };
    for name in &dirty {
        let (table, storage) = state.table_and_storage(name)?;
        let fields = table.columns().to_vec();
        let kept = extended.get(&name.table).copied();
        let copy = fields.clone();
        let table_name = name.table.clone();
        let mut open = match (writer.take(), kept, again(&name.table)) {
            (None, Some(_), _) => store.begin_extend(path, table_name, copy)?,
            (None, None, true) => store.begin_replace(path, table_name, copy)?,
            (None, None, false) => store.begin_open(path, table_name, copy)?,
            (Some(mut writer), Some(_), _) => {
                writer.next_extend(table_name, copy)?;
                writer
            }
            (Some(mut writer), None, true) => {
                writer.next_replace(table_name, copy)?;
                writer
            }
            (Some(mut writer), None, false) => {
                writer.next_table(table_name, copy)?;
                writer
            }
        };
        if let Some(clustering) = table.clustering() {
            open.declare(clustering.clone())?;
        }
        open.constrain(storage_constraints_of(table)?)?;
        let order = if kept.is_none() { orders.of(state, name, &whole)? } else { None };
        match order {
            Some(order) => crate::ordered::write(open.as_mut(), storage.rows(), &order, &fields)?,
            None => write_parts(open.as_mut(), storage.rows(), kept.unwrap_or(0), &fields)?,
        }
        writer = Some(open);
    }
    let Some(mut writer) = writer else { return Ok(None) };
    writer.set_dropped(dropped);
    writer.set_marks(marks);
    if let Some(anchor) = anchor {
        writer.set_log_anchor(anchor.clone());
    }
    writer.set_views(views.to_vec());
    writer.finish()?;
    let whole = dirty.into_iter().filter(|name| !extended.contains_key(&name.table));
    Ok(Some(whole.map(|name| name.table).collect()))
}

pub(crate) fn marks(
    state: &DatabaseState,
    names: &[QualifiedName],
    stale: &BTreeSet<String>,
) -> Result<Vec<(String, GoneRows)>> {
    let mut marks = Vec::new();
    for name in names.iter().filter(|name| !stale.contains(&name.table)) {
        let Ok(storage) = state.row_storage(name) else { continue };
        if let Some(gone) = storage.rows().marks()? {
            marks.push((name.table.clone(), gone));
        }
    }
    Ok(marks)
}

pub(crate) fn mostly_live(
    path: &Path,
    state: &DatabaseState,
    names: &[QualifiedName],
    extended: &BTreeMap<String, usize>,
) -> Result<bool> {
    let size = std::fs::metadata(path)?.len();
    Ok(live_bytes(state, names, extended)?.saturating_mul(2) >= size)
}

pub(crate) fn outweighs_dropped(
    path: &Path,
    state: &DatabaseState,
    names: &[QualifiedName],
    extended: &BTreeMap<String, usize>,
    dropped: &[String],
) -> Result<bool> {
    let held = crate::persisted_store().open_catalog(path, None)?;
    let mut dead = 0u64;
    for name in dropped {
        dead = dead.saturating_add(held.held_bytes(name)?);
    }
    Ok(live_bytes(state, names, extended)? >= dead)
}

pub(crate) fn live_bytes(
    state: &DatabaseState,
    names: &[QualifiedName],
    extended: &BTreeMap<String, usize>,
) -> Result<u64> {
    let mut live = 0u64;
    for name in names {
        let Ok(storage) = state.row_storage(name) else { continue };
        live =
            live.saturating_add(storage.rows().retained_bytes(extended.contains_key(&name.table)));
    }
    Ok(live)
}

/// How many rows a checkpoint gathers small chunks into before writing them as one part.
pub(crate) const PART_ROWS: usize = 8_192;

pub(crate) fn write_parts(
    open: &mut dyn PersistedBatchWriter,
    rows: &dyn RowAccess,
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
pub(crate) fn numbered_rows(table: &dyn RowStorage, numbers: &[u64]) -> Result<Vec<Vec<Value>>> {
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
pub(crate) fn appendable(
    path: &Path,
    state: &DatabaseState,
    target: &QualifiedName,
) -> Result<bool> {
    let Some(held) = held_rows(path)? else { return Ok(false) };
    if held.get(&target.table).is_some_and(|rows| *rows > 0) {
        return Ok(false);
    }
    let carried =
        held.keys().filter(|name| *name != &target.table).cloned().collect::<BTreeSet<_>>();
    let others = state
        .catalog
        .stored_tables()
        .filter(|table| table.name() != target && state.row_storage_by_oid(table.oid()).is_some())
        .count();
    let persisted = state
        .catalog
        .stored_tables()
        .filter(|table| {
            table.name() != target
                && state.row_storage_by_oid(table.oid()).is_some_and(|rs| rs.rows().is_stored())
        })
        .map(|table| table.name().table.clone())
        .collect::<BTreeSet<_>>();
    Ok(carried == persisted && others == persisted.len())
}

fn key_constraints(keys: &[Key]) -> Result<Constraints> {
    let mut stored = Constraints::default();
    for key in keys {
        let columns = key
            .columns
            .iter()
            .map(|&column| u16::try_from(column))
            .collect::<std::result::Result<Vec<u16>, _>>()
            .map_err(|_| Error::internal("a key over a column past what a file can name"))?;
        stored.keys.push((columns, key.primary));
    }
    Ok(stored)
}

/// A stream remains private until the engine has released the read side of the query.
pub(crate) struct PendingLoad {
    writer: Arc<dyn PersistedStreamWriter>,
    published: bool,
}
impl PendingLoad {
    pub(crate) fn open(
        path: &Path,
        target: &brew_logical_planner::InsertTarget,
        clustering: Option<Clustering>,
        keys: &[Key],
        memory: &brew_common::Memory,
        create_new_file: bool,
    ) -> Result<(Self, Arc<brew_physical_planner::InsertGlobalState>)> {
        let spec = StreamWriteSpec {
            target: path.to_path_buf(),
            table_name: target.name.table.clone(),
            fields: target.fields.to_vec(),
            clustering,
            constraints: key_constraints(keys)?,
            memory_limit: memory.limit(),
            create_new_file,
        };
        let writer = crate::persisted_store().open_stream_writer(spec)?;
        let global = brew_physical_planner::InsertGlobalState::streaming(
            target.clone(),
            memory,
            writer.clone(),
            key_specs(keys),
        );
        Ok((Self { writer, published: false }, global))
    }
    pub(crate) fn publish(
        mut self,
        global: &brew_physical_planner::InsertGlobalState,
    ) -> Result<()> {
        global.take_stream(&self.writer)?;
        self.writer.commit()?;
        self.published = true;
        Ok(())
    }
}
impl Drop for PendingLoad {
    fn drop(&mut self) {
        if !self.published {
            self.writer.abort();
        }
    }
}
