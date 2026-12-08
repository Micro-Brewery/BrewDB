//! Native database-file implementation of [`brew_storage::persisted::PersistedDatabaseStore`].
//!
//! Keeps all native format mechanics — stripe preparation, concurrent dictionary merging, page
//! pooling, text-sketch building, graph section indexing, and atomic snapshot publication — inside
//! `brew-storage-native`, behind storage-agnostic traits in `brew-storage`.

use std::any::Any;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use brew_common::metrics::{LoadProfile, Span, Stage};
use brew_common::{Clustering, Error, Field, LogicalType, Result};
use brew_io::RealFilesystem;
use brew_storage::graph_model::Edge;
use brew_storage::persisted::{
    Constraints, ContentHasher, Filed, GoneRows, LogAnchor, PendingTextSketches,
    PersistedBatchWriter, PersistedCatalog, PersistedDatabaseStore, PersistedPageCache,
    PersistedStreamLane, PersistedStreamWriter, PersistedTable, SectionAttachment,
    StreamWriteSpec, ViewEntry, atomic_publish, dictionary_budget, scratch_path,
};
use brew_vector::Chunk;

use crate::{
    Building, Catalog, ContentNamer, Merger, PagePool, Preparer, Reader, STRIPE_PARTS, Writer,
};

/// Preferred morsel gather target for streaming native loads (balances compression and peak RAM).
const GATHER_ROWS: usize = 131_072;

/// Number of chunks buffered per worker lane before encoding into the active stripe.
const FEED_PARTS: usize = 8;

/// Native single-file implementation of [`PersistedDatabaseStore`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NativePersistedStore;

impl NativePersistedStore {
    /// Creates a new native persisted database store handle.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

#[derive(Debug)]
struct NativePageCache(PagePool);

impl NativePageCache {
    fn from_cache(cache: &dyn PersistedPageCache) -> Result<&PagePool> {
        cache
            .as_any()
            .downcast_ref::<Self>()
            .map(|wrapped| &wrapped.0)
            .ok_or_else(|| Error::internal("expected native PersistedPageCache"))
    }
}

impl PersistedPageCache for NativePageCache {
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
struct NativeContentHasher(ContentNamer);

impl ContentHasher for NativeContentHasher {
    fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    fn finish(self: Box<Self>) -> u128 {
        self.0.finish()
    }
}

#[derive(Debug)]
struct NativeCatalogHandle(Catalog);

impl PersistedCatalog for NativeCatalogHandle {
    fn names(&self) -> Vec<String> {
        self.0.names().map(str::to_owned).collect()
    }

    fn table(&self, name: &str) -> Result<Arc<dyn PersistedTable>> {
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
struct NativeBatchWriter {
    writer: Option<Writer>,
}

impl NativeBatchWriter {
    fn new(writer: Writer) -> Self {
        Self { writer: Some(writer) }
    }

    fn take(&mut self) -> Result<Writer> {
        self.writer
            .take()
            .ok_or_else(|| Error::internal("native batch writer was already finalized"))
    }

    fn as_mut(&mut self) -> Result<&mut Writer> {
        self.writer
            .as_mut()
            .ok_or_else(|| Error::internal("native batch writer was already finalized"))
    }
}

impl PersistedBatchWriter for NativeBatchWriter {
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
struct NativePendingTextSketches {
    path: PathBuf,
    tables: Vec<String>,
    stale: Vec<(Reader, bool, bool)>,
}

impl PendingTextSketches for NativePendingTextSketches {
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
struct NativeStreamWriter {
    writer: Mutex<Option<Writer>>,
    preparer: Preparer,
    merger: Merger,
    temporary: Option<PathBuf>,
    target: PathBuf,
    profile: Arc<LoadProfile>,
}

impl NativeStreamWriter {
    fn open(spec: StreamWriteSpec) -> Result<Arc<Self>> {
        let profile = LoadProfile::begin(spec.table_name.clone());
        let (temporary, mut writer) = if spec.create_new_file {
            let tmp = scratch_path(&spec.target)?;
            let writer = Writer::create(&tmp, spec.table_name, spec.fields)?;
            (Some(tmp), writer)
        } else {
            let writer = Writer::open(&spec.target, spec.table_name, spec.fields)?;
            (None, writer)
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
            temporary,
            target: spec.target,
            profile,
        }))
    }

    fn locked<T>(&self, work: impl FnOnce(&mut Writer) -> Result<T>) -> Result<T> {
        let waiting = Instant::now();
        let mut writer =
            self.writer.lock().map_err(|_| Error::internal("native writer panicked"))?;
        let elapsed = u64::try_from(waiting.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.profile.waited(Stage::Write, elapsed);
        work(
            writer
                .as_mut()
                .ok_or_else(|| Error::internal("native writer was already committed"))?,
        )
    }

    fn feed(&self, lane: &mut NativeStreamLaneState) -> Result<()> {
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

    fn hand_over(&self, lane: &mut NativeStreamLaneState) -> Result<()> {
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

impl Drop for NativeStreamWriter {
    fn drop(&mut self) {
        self.profile.finish();
    }
}

#[derive(Debug, Default)]
struct NativeStreamLaneState {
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
struct NativeStreamLane {
    shared: Arc<NativeStreamWriter>,
    state: NativeStreamLaneState,
}

impl NativeStreamLane {
    fn ensure_started(&mut self) {
        if self.state.started.is_none() {
            self.shared.preparer.join();
            self.state.started = Some(Span::start());
        }
    }
}

impl PersistedStreamLane for NativeStreamLane {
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

impl PersistedStreamWriter for NativeStreamWriter {
    fn gather_rows(&self) -> usize {
        GATHER_ROWS
    }

    fn profile(&self) -> Arc<LoadProfile> {
        Arc::clone(&self.profile)
    }

    fn new_lane(&self) -> Box<dyn PersistedStreamLane> {
        // Clone via Arc from the owning call site; we hold a self-arc in the outer wrapper.
        unreachable!("NativeStreamWriterHandle supplies lanes")
    }

    fn commit(&self) -> Result<()> {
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
            atomic_publish(&RealFilesystem::new(), temporary, &self.target)
        };
        self.profile.finish();
        renamed
    }

    fn abort(&self) {
        if let Ok(mut guard) = self.writer.lock() {
            let _ = guard.take();
        }
        if let Some(temporary) = &self.temporary {
            let _ = brew_io::Filesystem::remove(&RealFilesystem::new(), temporary);
        }
        self.profile.finish();
    }
}

#[derive(Debug)]
struct NativeStreamWriterHandle(Arc<NativeStreamWriter>);

impl PersistedStreamWriter for NativeStreamWriterHandle {
    fn gather_rows(&self) -> usize {
        self.0.gather_rows()
    }

    fn profile(&self) -> Arc<LoadProfile> {
        self.0.profile()
    }

    fn new_lane(&self) -> Box<dyn PersistedStreamLane> {
        Box::new(NativeStreamLane {
            shared: Arc::clone(&self.0),
            state: NativeStreamLaneState::default(),
        })
    }

    fn commit(&self) -> Result<()> {
        self.0.commit()
    }

    fn abort(&self) {
        self.0.abort();
    }
}

impl PersistedDatabaseStore for NativePersistedStore {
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
        Arc::new(NativePageCache(pool))
    }

    fn new_content_hasher(&self) -> Box<dyn ContentHasher> {
        Box::new(NativeContentHasher::default())
    }

    fn open_catalog(
        &self,
        path: &Path,
        cache: Option<&dyn PersistedPageCache>,
    ) -> Result<Box<dyn PersistedCatalog>> {
        let catalog = match cache {
            Some(cache) => Catalog::open_in(path, NativePageCache::from_cache(cache)?)?,
            None => Catalog::open(path)?,
        };
        Ok(Box::new(NativeCatalogHandle(catalog)))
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
        Ok(Box::new(NativeBatchWriter::new(Writer::create(path, table, fields)?)))
    }

    fn begin_open(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(NativeBatchWriter::new(Writer::open(path, table, fields)?)))
    }

    fn begin_extend(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(NativeBatchWriter::new(Writer::extend(path, table, fields)?)))
    }

    fn begin_replace(
        &self,
        path: &Path,
        table: String,
        fields: Vec<Field>,
    ) -> Result<Box<dyn PersistedBatchWriter>> {
        Ok(Box::new(NativeBatchWriter::new(Writer::replace(path, table, fields)?)))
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
        let pool = NativePageCache::from_cache(cache)?;
        let native = Catalog::open_in(path, pool)?;
        let mut stale = Vec::new();
        for name in native.names() {
            let reader = native.table(name)?;
            let grams = !crate::grams::current(&reader);
            let postings = !crate::postings::current(&reader);
            if grams || postings {
                stale.push((reader, grams, postings));
            }
        }
        let tables = stale.iter().map(|(r, _, _)| r.table().name().to_owned()).collect();
        Ok(Box::new(NativePendingTextSketches { path: path.to_path_buf(), tables, stale }))
    }

    fn open_stream_writer(&self, spec: StreamWriteSpec) -> Result<Arc<dyn PersistedStreamWriter>> {
        Ok(Arc::new(NativeStreamWriterHandle(NativeStreamWriter::open(spec)?)))
    }
}
