//! Cask database-file implementation of [`brew_storage::persisted::PersistedDatabaseStore`].
//!
//! Keeps all Cask format mechanics — stripe preparation, concurrent dictionary merging, page
//! pooling, text-sketch building, graph section indexing, and atomic snapshot publication — inside
//! `brew-storage-cask`, behind storage-agnostic traits in `brew-storage`.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::cask::rows::CaskRows;
use brew_common::metrics::{LoadProfile, Span, Stage};
use brew_common::{Clustering, Error, Field, LogicalType, Result};
use brew_io::{Filesystem, RealFilesystem};
use brew_storage::MemoryTable;
use brew_storage::engine::{
    LocalTableWriter, TableStorage, TableWriter, WriteCapabilities, WriteContext, WriteWorkers,
};
use brew_storage::graph_model::Edge;
use brew_storage::key_set::KeySpec;
use brew_storage::persisted::{
    ColumnarSnapshot, Constraints, ContentHasher, Filed, GoneRows, LoadPublication, LogAnchor,
    PendingTextSketches, PersistedBatchWriter, PersistedCatalog, PersistedDatabaseStore,
    PersistedLoad, PersistedPageCache, SectionAttachment, StreamWriteSpec, ViewEntry,
    dictionary_budget, parent_dir, scratch_path,
};
use brew_vector::Chunk;

use crate::{
    Building, CaskTable, Catalog, ContentNamer, Merger, PagePool, Preparer, Reader, STRIPE_PARTS,
    Writer,
};

/// Preferred morsel gather target for streaming Cask loads (balances compression and peak RAM).
const GATHER_ROWS: usize = 131_072;

/// Number of chunks buffered per worker lane before encoding into the active stripe.
const FEED_PARTS: usize = 8;

/// Cask single-file implementation of [`PersistedDatabaseStore`].
#[derive(Debug, Default, Clone, Copy)]
pub struct CaskStore;

impl CaskStore {
    /// Creates a new Cask persisted database store handle.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

#[derive(Debug)]
struct CaskPageCache(PagePool);

impl CaskPageCache {
    fn from_cache(cache: &dyn PersistedPageCache) -> Result<&PagePool> {
        cache
            .as_any()
            .downcast_ref::<Self>()
            .map(|wrapped| &wrapped.0)
            .ok_or_else(|| Error::internal("expected Cask PersistedPageCache"))
    }
}

impl PersistedPageCache for CaskPageCache {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn last_statement(&self) {
        self.0.last_statement();
    }

    fn rereads(&self, columns: &[(&str, &str)]) {
        self.0.rereads(columns);
    }

    fn following(&self) -> Arc<dyn PersistedPageCache> {
        Arc::new(Self(PagePool::following(&self.0)))
    }
}

#[derive(Debug, Default)]
struct CaskContentHasher(ContentNamer);

impl ContentHasher for CaskContentHasher {
    fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    fn finish(self: Box<Self>) -> u128 {
        self.0.finish()
    }
}

#[derive(Debug)]
struct CaskCatalogHandle(Catalog);

impl PersistedCatalog for CaskCatalogHandle {
    fn names(&self) -> Vec<String> {
        self.0.names().map(str::to_owned).collect()
    }

    fn table(&self, name: &str) -> Result<Arc<dyn ColumnarSnapshot>> {
        Ok(Arc::new(self.0.table(name)?))
    }

    fn views(&self) -> Vec<ViewEntry> {
        self.0.views().cloned().collect()
    }

    fn log_anchor(&self) -> Option<LogAnchor> {
        self.0.log_anchor().cloned()
    }

    fn filed(&self, name: &str) -> Option<Filed> {
        self.0.filed(name)
    }

    fn table_rows(&self, name: &str) -> Option<usize> {
        self.0.rows().find_map(|(table, rows)| (table == name).then_some(rows))
    }

    fn held_bytes(&self, name: &str) -> Result<u64> {
        self.0.held_bytes(name)
    }
}

#[derive(Debug)]
struct CaskBatchWriter {
    writer: Option<Writer>,
}

impl CaskBatchWriter {
    fn new(writer: Writer) -> Self {
        Self { writer: Some(writer) }
    }

    fn take(&mut self) -> Result<Writer> {
        self.writer.take().ok_or_else(|| Error::internal("cask batch writer was already finalized"))
    }

    fn as_mut(&mut self) -> Result<&mut Writer> {
        self.writer
            .as_mut()
            .ok_or_else(|| Error::internal("cask batch writer was already finalized"))
    }
}

impl PersistedBatchWriter for CaskBatchWriter {
    fn next_table(&mut self, name: String, fields: Vec<Field>) -> Result<()> {
        let writer = self.take()?;
        self.writer = Some(writer.next(name, fields)?);
        Ok(())
    }

    fn next_extend(&mut self, name: String, fields: Vec<Field>) -> Result<()> {
        let writer = self.take()?;
        self.writer = Some(writer.next_extending(name, fields)?);
        Ok(())
    }

    fn next_replace(&mut self, name: String, fields: Vec<Field>) -> Result<()> {
        let writer = self.take()?;
        self.writer = Some(writer.next_replacing(name, fields)?);
        Ok(())
    }

    fn declare(&mut self, clustering: Clustering) -> Result<()> {
        let writer = self.take()?;
        self.writer = Some(writer.declare(clustering)?);
        Ok(())
    }

    fn constrain(&mut self, constraints: Constraints) -> Result<()> {
        let writer = self.take()?;
        self.writer = Some(writer.constrain(constraints)?);
        Ok(())
    }

    fn append(&mut self, chunk: &Chunk) -> Result<()> {
        self.as_mut()?.append(chunk)
    }

    fn set_views(&mut self, views: Vec<ViewEntry>) {
        if let Some(writer) = self.writer.take() {
            self.writer = Some(writer.with_views(views));
        }
    }

    fn set_log_anchor(&mut self, anchor: LogAnchor) {
        if let Some(writer) = self.writer.take() {
            self.writer = Some(writer.with_log_anchor(anchor));
        }
    }

    fn set_marks(&mut self, marks: Vec<(String, GoneRows)>) {
        if let Some(writer) = self.writer.take() {
            self.writer = Some(writer.with_marks(marks));
        }
    }

    fn set_dropped(&mut self, dropped: Vec<String>) {
        if let Some(writer) = self.writer.take() {
            self.writer = Some(writer.dropping(&dropped));
        }
    }

    fn set_dictionary_cap(&mut self, cap: u64) {
        if let Some(writer) = self.writer.take() {
            self.writer = Some(writer.with_dictionary_cap(cap));
        }
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        let writer = self.take()?;
        writer.finish()?;
        Ok(())
    }
}

#[derive(Debug)]
struct CaskPendingTextSketches {
    path: PathBuf,
    tables: Vec<String>,
    stale: Vec<(Reader, bool, bool)>,
}

impl PendingTextSketches for CaskPendingTextSketches {
    fn tables(&self) -> &[String] {
        &self.tables
    }

    fn build(self: Box<Self>) -> Result<()> {
        for (reader, grams, postings) in self.stale {
            if grams {
                crate::grams::build_text_grams_of(&self.path, &reader)?;
            }
            if postings {
                crate::postings::build_value_rows_of(&self.path, &reader)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct CaskStreamWriter {
    writer: Mutex<Option<Writer>>,
    preparer: Preparer,
    merger: Merger,
    target: PathBuf,
    profile: Arc<LoadProfile>,
}

impl CaskStreamWriter {
    fn open(spec: StreamWriteSpec, temporary: Option<&Path>) -> Result<Arc<Self>> {
        let profile = LoadProfile::begin(spec.table_name.clone());
        let mut writer = if let Some(tmp) = temporary {
            Writer::create(tmp, spec.table_name, spec.fields)?
        } else {
            Writer::open(&spec.target, spec.table_name, spec.fields)?
        };
        writer = writer
            .with_profile(Arc::clone(&profile))
            .with_dictionary_cap(dictionary_budget(spec.memory_limit));
        if let Some(clustering) = spec.clustering {
            writer = writer.declare(clustering)?;
        }
        if !spec.constraints.is_empty() {
            writer = writer.constrain(spec.constraints)?;
        }
        let preparer = writer.preparer();
        let merger = writer.merger()?;
        Ok(Arc::new(Self {
            writer: Mutex::new(Some(writer)),
            preparer,
            merger,
            target: spec.target,
            profile,
        }))
    }

    fn locked<T>(&self, work: impl FnOnce(&mut Writer) -> Result<T>) -> Result<T> {
        let waiting = Instant::now();
        let mut writer = self.writer.lock().map_err(|_| Error::internal("Cask writer panicked"))?;
        let elapsed = u64::try_from(waiting.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.profile.waited(Stage::Write, elapsed);
        work(writer.as_mut().ok_or_else(|| Error::internal("Cask writer was already committed"))?)
    }

    fn feed(&self, lane: &mut CaskStreamLaneState) -> Result<()> {
        if lane.held.is_empty() {
            return Ok(());
        }
        let parts = std::mem::take(&mut lane.held);
        let holding = std::mem::take(&mut lane.holding);
        lane.fed = lane.fed.saturating_add(parts.len());
        let inside = Span::start();
        let building = lane.building.get_or_insert_with(|| self.preparer.start());
        let fed = self.preparer.feed(building, parts);
        let now = building.held();
        if now >= lane.built {
            self.profile.hold(now - lane.built);
        } else {
            self.profile.release(lane.built - now);
        }
        lane.built = now;
        self.profile.release(holding);
        let (wall, cpu) = inside.stop();
        lane.inside_wall = lane.inside_wall.saturating_add(wall);
        lane.inside_cpu = lane.inside_cpu.saturating_add(cpu);
        fed
    }

    fn hand_over(&self, lane: &mut CaskStreamLaneState) -> Result<()> {
        self.feed(lane)?;
        lane.fed = 0;
        let Some(building) = lane.building.take() else { return Ok(()) };
        let inside = Span::start();
        let appended = self.preparer.finish(building).and_then(|prepared| {
            let merged = self.merger.merge(prepared)?;
            let mut paged = merged.pages()?;
            self.merger.give_back(&mut paged)?;
            self.locked(|writer| writer.write(paged))
        });
        let (wall, cpu) = inside.stop();
        lane.inside_wall = lane.inside_wall.saturating_add(wall);
        lane.inside_cpu = lane.inside_cpu.saturating_add(cpu);
        self.profile.release(std::mem::take(&mut lane.built));
        brew_common::heap::release();
        appended
    }
}

#[derive(Debug, Default)]
struct CaskStreamLaneState {
    morsel: u64,
    chunk: u64,
    held: Vec<((u64, u64), Chunk)>,
    holding: u64,
    building: Option<Building>,
    built: u64,
    fed: usize,
    started: Option<Span>,
    inside_wall: u64,
    inside_cpu: u64,
    rows: u64,
    bytes: u64,
}

#[derive(Debug)]
struct CaskStreamLane {
    shared: Arc<CaskStreamWriter>,
    state: CaskStreamLaneState,
}

impl CaskStreamLane {
    fn ensure_started(&mut self) {
        if self.state.started.is_none() {
            self.shared.preparer.join();
            self.state.started = Some(Span::start());
        }
    }
}

impl LocalTableWriter for CaskStreamLane {
    fn start_morsel(&mut self, morsel: u64) -> Result<()> {
        self.ensure_started();
        self.shared.hand_over(&mut self.state)?;
        self.state.morsel = morsel;
        self.state.chunk = 0;
        Ok(())
    }

    fn push(&mut self, chunk: Chunk) -> Result<()> {
        self.ensure_started();
        self.state.rows = self.state.rows.saturating_add(chunk.len() as u64);
        let footprint = chunk.footprint() as u64;
        self.state.bytes = self.state.bytes.saturating_add(footprint);
        self.state.holding = self.state.holding.saturating_add(footprint);
        self.shared.profile.hold(footprint);
        self.state.held.push(((self.state.morsel, self.state.chunk), chunk));
        self.state.chunk = self.state.chunk.saturating_add(1);
        if self.state.held.len() == FEED_PARTS {
            self.shared.feed(&mut self.state)?;
        }
        if self.state.fed.saturating_add(self.state.held.len()) == STRIPE_PARTS {
            self.shared.hand_over(&mut self.state)?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        if self.state.started.is_some() {
            self.shared.preparer.leave();
        }
        let handed = self.shared.hand_over(&mut self.state);
        if let Some(started) = self.state.started.take() {
            let (wall, cpu) = started.stop();
            self.shared.profile.charge(
                Stage::Convert,
                wall.saturating_sub(self.state.inside_wall),
                cpu.saturating_sub(self.state.inside_cpu),
            );
            self.shared.profile.moved(Stage::Convert, 0, self.state.bytes, self.state.rows);
        }
        handed
    }
}

impl WriteWorkers for CaskStreamWriter {
    fn capabilities(&self) -> WriteCapabilities {
        WriteCapabilities { parallel: true, keeps_morsels: true, gather_rows: GATHER_ROWS }
    }

    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter> {
        Box::new(CaskStreamLane { shared: self, state: CaskStreamLaneState::default() })
    }
}

type StageSnapshot<'a> = dyn FnMut(Arc<dyn ColumnarSnapshot>) -> Result<()> + 'a;

/// The coordinator alone owns the scratch path. Workers may outlive
/// publication and must never remove a later load's file on drop.
#[derive(Debug)]
struct CaskLoad {
    stream: Arc<CaskStreamWriter>,
    serial: Option<Box<dyn LocalTableWriter>>,
    temporary: Option<PathBuf>,
}

impl CaskLoad {
    fn open(spec: StreamWriteSpec) -> Result<Self> {
        let temporary = spec.create_new_file.then(|| scratch_path(&spec.target)).transpose()?;
        let stream = CaskStreamWriter::open(spec, temporary.as_deref()).inspect_err(|_| {
            if let Some(path) = &temporary {
                let _ = RealFilesystem::new().remove(path);
            }
        })?;
        Ok(Self { stream, serial: None, temporary })
    }

    fn commit(
        &mut self,
        views: Option<Vec<ViewEntry>>,
        stage: Option<&mut StageSnapshot<'_>>,
    ) -> Result<LoadPublication> {
        let writer = self
            .stream
            .writer
            .lock()
            .map_err(|_| Error::internal("Cask writer panicked"))?
            .take()
            .ok_or_else(|| Error::internal("Cask writer was already committed"))?;
        let writer = if let Some(views) = views { writer.with_views(views) } else { writer };
        let name = writer.table.name.clone();
        let (_, publication) = writer.finish_with(|slot, bytes| {
            if let Some(stage) = stage {
                let path = self.temporary.as_deref().unwrap_or(&self.stream.target);
                let catalog = Catalog::staged(path, &self.stream.target, slot, bytes)?;
                stage(Arc::new(catalog.table(&name)?))?;
            }
            Ok(())
        })?;
        if let Some(temporary) = &self.temporary {
            // The slot still belongs to the scratch file. Only rename makes
            // it visible, after which a directory sync failure cannot abort it.
            if let LoadPublication::SyncFailed(error) | LoadPublication::Unknown(error) =
                publication
            {
                return Err(error);
            }
            let _timing = self.stream.profile.span(Stage::Publish);
            let fs = RealFilesystem::new();
            fs.rename(temporary, &self.stream.target)?;
            self.temporary = None;
            return Ok(fs
                .sync_dir(parent_dir(&self.stream.target))
                .err()
                .map_or(LoadPublication::Published, LoadPublication::SyncFailed));
        }
        Ok(publication)
    }
}

impl Drop for CaskLoad {
    fn drop(&mut self) {
        // An explicit abort, an error, and an unwind before rename all
        // relinquish the same resources, even with outstanding worker Arcs.
        self.stream.writer.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        if let Some(path) = &self.temporary {
            let _ = RealFilesystem::new().remove(path);
        }
        self.stream.profile.finish();
    }
}

impl TableWriter for CaskLoad {
    fn workers(&self) -> Option<Arc<dyn WriteWorkers>> {
        Some(self.stream.clone())
    }

    fn append(&mut self, chunk: &Chunk) -> Result<u64> {
        self.append_owned(chunk.clone())
    }

    fn append_owned(&mut self, chunk: Chunk) -> Result<u64> {
        let rows = chunk.len() as u64;
        self.serial.get_or_insert_with(|| self.stream.clone().local()).push(chunk)?;
        Ok(rows)
    }

    fn delete_rows(&mut self, _: &[u64]) -> Result<u64> {
        Err(Error::not_implemented("a load cannot delete rows"))
    }

    fn update_rows(&mut self, _: &[u64], _: &Chunk) -> Result<u64> {
        Err(Error::not_implemented("a load cannot update rows"))
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        if let Some(lane) = self.serial.take() {
            lane.finish()?;
        }
        match self.commit(None, None)? {
            LoadPublication::SyncFailed(error) | LoadPublication::Unknown(error) => Err(error),
            _ => Ok(()),
        }
    }

    fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

impl PersistedLoad for CaskLoad {
    fn workers(&self) -> Option<Arc<dyn WriteWorkers>> {
        TableWriter::workers(self)
    }

    fn finish(
        mut self: Box<Self>,
        context: &WriteContext<'_>,
        views: Vec<ViewEntry>,
        stage: &mut dyn FnMut(Arc<dyn ColumnarSnapshot>) -> Result<()>,
    ) -> Result<LoadPublication> {
        self.commit(
            Some(views),
            Some(&mut |reader| {
                stage(reader)?;
                context.cancel.check()
            }),
        )
    }

    fn abort(self: Box<Self>) {}
}

impl PersistedDatabaseStore for CaskStore {
    fn stores_type(&self, ty: &LogicalType) -> bool {
        crate::stores(ty)
    }

    fn is_mappable_key_type(&self, ty: &LogicalType) -> bool {
        crate::graph::mappable(ty)
    }

    fn key_of(&self, columns: &[usize]) -> Option<usize> {
        crate::graph::key_of(columns)
    }

    fn new_page_cache(&self, budget_bytes: Option<usize>) -> Arc<dyn PersistedPageCache> {
        let pool = match budget_bytes {
            Some(bytes) => PagePool::new(bytes),
            None => PagePool::default(),
        };
        Arc::new(CaskPageCache(pool))
    }

    fn new_content_hasher(&self) -> Box<dyn ContentHasher> {
        Box::new(CaskContentHasher::default())
    }

    fn open_catalog(
        &self,
        path: &Path,
        cache: Option<&dyn PersistedPageCache>,
    ) -> Result<Box<dyn PersistedCatalog>> {
        let catalog = match cache {
            Some(cache) => Catalog::open_in(path, CaskPageCache::from_cache(cache)?)?,
            None => Catalog::open(path)?,
        };
        Ok(Box::new(CaskCatalogHandle(catalog)))
    }

    fn write_empty(
        &self,
        path: &Path,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
    ) -> Result<()> {
        Writer::empty(path, views, anchor)
    }

    fn begin_create(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(CaskBatchWriter::new(Writer::create(path, table, fields)?)))
    }

    fn begin_open(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(CaskBatchWriter::new(Writer::open(path, table, fields)?)))
    }

    fn begin_extend(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(CaskBatchWriter::new(Writer::extend(path, table, fields)?)))
    }

    fn begin_replace(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(CaskBatchWriter::new(Writer::replace(path, table, fields)?)))
    }

    fn can_extend(
        &self,
        path: &Path,
        table: &str,
        fields: &[Field],
        rows: usize,
        marked: bool,
    ) -> Result<bool> {
        crate::extendable(path, table, fields, rows, marked)
    }

    fn restate_constraints(
        &self,
        path: &Path,
        table: &str,
        constraints: Constraints,
        not_null: &[bool],
    ) -> Result<bool> {
        crate::restate(path, table, constraints, not_null)
    }

    fn restate_dropping(
        &self,
        path: &Path,
        views: &[ViewEntry],
        anchor: Option<&LogAnchor>,
        marks: &[(String, GoneRows)],
        dropped: &[String],
    ) -> Result<()> {
        Writer::restate_dropping(path, views, anchor, marks, dropped)
    }

    fn keep_device_card(&self, path: &Path) -> Result<()> {
        Writer::keep_device_card(path)
    }

    fn attach_sections(
        &self,
        path: &Path,
        table: &str,
        attachments: &[SectionAttachment],
    ) -> Result<()> {
        let converted: Vec<crate::section::Attachment<'_>> = attachments
            .iter()
            .map(|a| crate::section::Attachment {
                kind: a.kind,
                id: a.id,
                flags: a.flags,
                header_bytes: a.header_bytes,
                bytes: &a.bytes,
            })
            .collect();
        crate::attach(path, table, &converted)?;
        Ok(())
    }

    fn build_key_maps(&self, path: &Path, table: &str, columns: &[usize]) -> Result<()> {
        crate::graph::build_key_maps(path, table, columns)?;
        Ok(())
    }

    fn build_links(&self, path: &Path, edges: &[Edge]) -> Result<()> {
        crate::graph::build_links(path, edges)?;
        Ok(())
    }

    fn prepare_text_sketches(
        &self,
        path: &Path,
        cache: &dyn PersistedPageCache,
    ) -> Result<Box<dyn PendingTextSketches>> {
        let pool = CaskPageCache::from_cache(cache)?;
        let cask = Catalog::open_in(path, pool)?;
        let mut stale = Vec::new();
        for name in cask.names() {
            let reader = cask.table(name)?;
            let grams = !crate::grams::current(&reader);
            let postings = !crate::postings::current(&reader);
            if grams || postings {
                stale.push((reader, grams, postings));
            }
        }
        let tables = stale.iter().map(|(r, _, _)| r.table().name().to_owned()).collect();
        Ok(Box::new(CaskPendingTextSketches { path: path.to_path_buf(), tables, stale }))
    }

    fn open_load(&self, spec: StreamWriteSpec) -> Result<Box<dyn PersistedLoad>> {
        Ok(Box::new(CaskLoad::open(spec)?))
    }

    fn open_stream_writer(&self, spec: StreamWriteSpec) -> Result<Box<dyn TableWriter>> {
        Ok(Box::new(CaskLoad::open(spec)?))
    }

    fn create_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        columns: Vec<Field>,
    ) -> Result<Arc<dyn TableStorage>> {
        Ok(Arc::new(CaskTable::new(catalog, schema, table, columns)?))
    }

    fn table_from_rows(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        columns: Vec<Field>,
        rows: MemoryTable,
    ) -> Result<Arc<dyn TableStorage>> {
        Ok(Arc::new(CaskTable::from_rows(catalog, schema, table, columns, CaskRows::Memory(rows))?))
    }

    fn open_persisted_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
        reader: Arc<dyn ColumnarSnapshot>,
        clustering: Option<Clustering>,
        guards: Vec<KeySpec>,
        non_unique_indexes: Vec<Vec<usize>>,
        revision: u64,
    ) -> Result<Arc<dyn TableStorage>> {
        let mut cask =
            CaskTable::from_persisted(catalog, schema, table, reader, guards, non_unique_indexes)?;
        cask.set_clustering(clustering);
        cask.set_revision(revision);
        Ok(Arc::new(cask))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::Value;
    use brew_vector::Vector;

    #[test]
    fn initial_load_slot_write_and_sync_failures_have_distinct_outcomes() -> Result<()> {
        use brew_io::{OpenMode, SimFilesystem};
        let path = Path::new("/data.brew");
        for (fail_sync, fail_check) in [(false, false), (false, true), (true, false)] {
            let fs = SimFilesystem::new();
            let fields = vec![Field::new("id", LogicalType::Integer)];
            Writer::create_in(&fs, path, "old", fields.clone())?.finish()?;
            let writer = Writer::open_in(&fs, path, "d", fields)?;
            let result = writer.finish_with(|_, _| {
                // The next two operations are the slot switch and its sync.
                fs.fail_at(fs.op_count() + usize::from(fail_sync));
                if fail_check {
                    fs.fail_read_at(fs.reads_served());
                }
                Ok(())
            });
            match (fail_sync, fail_check) {
                (true, _) => assert!(matches!(result, Ok((_, LoadPublication::SyncFailed(_))))),
                (_, true) => assert!(matches!(result, Ok((_, LoadPublication::Unknown(_))))),
                _ => assert!(result.is_err()),
            }
            let file = fs.open(path, OpenMode::Read)?;
            let (slot, _, _) = crate::committed_slot(&*file, file.len()?)?;
            assert_eq!(slot.generation, if fail_sync { 2 } else { 1 });
        }
        Ok(())
    }

    #[test]
    fn initial_load_checks_the_whole_slot_after_an_ambiguous_write() -> Result<()> {
        use brew_io::{Crash, OpenMode, SimFilesystem};
        let path = Path::new("/data.brew");
        for exact in [true, false] {
            let fs = SimFilesystem::new();
            let fields = vec![Field::new("id", LogicalType::Integer)];
            Writer::create_in(&fs, path, "old", fields.clone())?.finish()?;
            fs.sync_dir(Path::new("/"))?;
            let file = fs.open(path, OpenMode::ReadWrite)?;
            let (old, _, _) = crate::committed_slot(&*file, file.len()?)?;
            let writer = Writer::open_in(&fs, path, "d", fields)?;
            let (_, outcome) = writer.finish_with(|slot, _| {
                // Make the bytes visible before the failed write. A valid
                // directory with the expected generation alone is insufficient.
                let visible =
                    if exact { slot } else { crate::Slot { generation: slot.generation, ..old } };
                file.write_at(crate::slot_offset(slot.generation), &visible.bytes())?;
                fs.fail_at(fs.op_count());
                Ok(())
            })?;
            if exact {
                assert!(matches!(outcome, LoadPublication::SyncFailed(_)));
            } else {
                assert!(matches!(outcome, LoadPublication::Unknown(_)));
            }
            let crashed = fs.crash(&Crash::LosingUnsynced);
            let after = crashed.open(path, OpenMode::Read)?;
            let (durable, _, _) = crate::committed_slot(&*after, after.len()?)?;
            assert_eq!(durable.bytes(), old.bytes());
        }
        Ok(())
    }

    #[test]
    fn interrupted_staging_removes_the_scratch_file_before_workers_drop() -> Result<()> {
        let path =
            std::env::temp_dir().join(format!("brew-stage-panic-{}.brew", std::process::id()));
        let scratch = scratch_path(&path)?;
        let writer = CaskStore.open_load(StreamWriteSpec {
            target: path.clone(),
            table_name: "t".into(),
            fields: vec![Field::new("id", LogicalType::Integer)],
            clustering: None,
            constraints: Constraints::default(),
            memory_limit: None,
            create_new_file: true,
        })?;
        let workers = writer.workers().unwrap();
        let ctx = WriteContext { rows: 0, max_threads: 1, cancel: &brew_common::Cancel::new() };
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            writer.finish(&ctx, vec![], &mut |_| panic!("interrupted staging"))
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"interrupted staging"));
        assert!(!path.exists());
        assert!(!scratch.exists());
        std::fs::write(&scratch, b"later load")?;
        drop(workers);
        assert_eq!(std::fs::read(&scratch)?, b"later load");
        std::fs::remove_file(scratch)?;
        Ok(())
    }

    #[test]
    fn a_failed_load_removes_only_its_scratch_file() -> Result<()> {
        let path =
            std::env::temp_dir().join(format!("brew-load-rename-{}.brew", std::process::id()));
        let scratch = scratch_path(&path)?;
        let spec = || StreamWriteSpec {
            target: path.clone(),
            table_name: "t".into(),
            fields: vec![Field::new("id", LogicalType::Integer)],
            clustering: None,
            constraints: Constraints::default(),
            memory_limit: None,
            create_new_file: true,
        };
        let mut invalid = spec();
        invalid.constraints.keys.push((vec![9], true));
        assert!(CaskStore.open_load(invalid).is_err());
        assert!(!scratch.exists());
        let ctx = WriteContext { rows: 0, max_threads: 1, cancel: &brew_common::Cancel::new() };
        let writer = CaskStore.open_load(spec())?;
        assert!(scratch.is_file());
        let error =
            writer.finish(&ctx, vec![], &mut |_| Err(Error::io("reject snapshot"))).unwrap_err();
        assert_eq!(error.message(), "reject snapshot");
        assert!(!scratch.exists() && !path.exists());

        // A real rename onto a directory fails after the staged slot has synced.
        let writer = CaskStore.open_load(spec())?;
        let result = writer.finish(&ctx, vec![], &mut |_| {
            std::fs::create_dir(&path)?;
            Ok(())
        });
        assert!(result.is_err());
        assert!(!scratch.exists());
        std::fs::remove_dir(path)?;
        Ok(())
    }

    #[test]
    fn a_load_can_use_the_serial_table_writer_contract() {
        let path =
            std::env::temp_dir().join(format!("brew-serial-load-{}.brew", std::process::id()));
        let spec = || StreamWriteSpec {
            target: path.clone(),
            table_name: "t".to_owned(),
            fields: vec![Field::new("id", LogicalType::Integer)],
            clustering: None,
            constraints: Constraints::default(),
            memory_limit: None,
            create_new_file: true,
        };
        let chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::Integer, &[Value::Integer(7)]).unwrap(),
        ])
        .unwrap();
        let mut writer = CaskStore.open_stream_writer(spec()).unwrap();
        assert_eq!(writer.append(&chunk).unwrap(), 1);
        writer.abort().unwrap();
        assert!(!path.exists());

        let mut writer = CaskStore.open_stream_writer(spec()).unwrap();
        assert_eq!(writer.append(&chunk).unwrap(), 1);
        assert_eq!(writer.append_owned(chunk).unwrap(), 1);
        writer.finish().unwrap();
        let reader = CaskStore.open_catalog(&path, None).unwrap().table("t").unwrap();
        assert_eq!(reader.row_count(), 2);
        drop(reader);
        std::fs::remove_file(path).unwrap();
    }
}
