//! A bound file destination owns schema and encoder options. Only an execution's
//! writer owns output files, buffered chunks and pending replacements.

mod field_ids;
mod layout;
mod options;
mod partition;
mod sink;

use std::any::Any;
use std::borrow::Cow;
use std::sync::Arc;

use brew_common::{Cancel, Error, Field, Result, SessionTimeZone, random::Generator};
use brew_formats::file::{FileFormat, for_write};
use brew_functions::table_function::WriteBindArgs;
use brew_storage::engine::{
    TableStorage, TableWriter, TxnContext, WriteContext, WriteOutput, WriteResult,
};
use brew_storage::format::CopyFormatOptions;
use brew_storage::table_scanner::{ScanCapabilities, ScanRequest, TableScanner, TableStatistics};
use brew_vector::Chunk;

use partition::{Partitioned, Returns};
use sink::Sink;

/// Per-binding configuration. No filesystem lookup or open occurs during binding.
#[derive(Debug)]
struct WritePlan {
    path: String,
    fields: Vec<Field>,
    codec: &'static dyn FileFormat,
    format: CopyFormatOptions,
    partitioned: Partitioned,
    zone: SessionTimeZone,
    random: Option<Arc<Generator>>,
}

/// Validate the format and partitioning options before admitting a write.
pub(crate) fn bind_write(keys: &[&str], args: &WriteBindArgs<'_>) -> Result<Arc<dyn TableStorage>> {
    // The read index also recognizes extension aliases. Only canonical formats
    // previously supported by COPY TO have an encoder.
    if keys.first() != Some(&args.format) {
        return Err(Error::catalog(format!(
            "Copy Function with name {} does not exist!",
            args.format
        )));
    }
    let (format, partitioned) = options::parse(args)?;
    Ok(Arc::new(FileWriteTarget(Arc::new(WritePlan {
        path: args.path.to_owned(),
        fields: args.schema.to_vec(),
        codec: for_write(&format),
        format,
        partitioned,
        zone: args.context.session.session_time_zone(),
        random: args.context.session.random().cloned(),
    }))))
}

#[derive(Debug)]
struct FileWriteTarget(Arc<WritePlan>);

impl TableStatistics for FileWriteTarget {}

impl TableStorage for FileWriteTarget {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn backend_name(&self) -> &'static str {
        "file"
    }
    fn schema(&self) -> &[Field] {
        &self.0.fields
    }
    fn revision(&self) -> u64 {
        0
    }
    fn statistics(&self) -> &dyn TableStatistics {
        self
    }
    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities::default()
    }

    fn create_scanner(
        &self,
        _txn: &TxnContext,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        Err(Error::transaction("cannot scan a write-only file destination"))
    }

    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        if txn.read_only {
            return Err(Error::transaction("cannot write in a read-only transaction"));
        }
        Ok(Box::new(FileTableWriter { plan: Arc::clone(&self.0), sink: None, chunks: Vec::new() }))
    }
}

#[derive(Debug)]
struct FileTableWriter {
    plan: Arc<WritePlan>,
    // Single-file output is encoded incrementally starting at the first non-empty chunk.
    sink: Option<Sink>,
    // Partition enumeration and per-thread layout use all input batches in their original order.
    chunks: Vec<Chunk>,
}

impl FileTableWriter {
    fn push(&mut self, chunk: Cow<'_, Chunk>) -> Result<u64> {
        // An EXPORT_STATE expression can deliver its underlying layout vector.
        if chunk.width() != self.plan.fields.len()
            || chunk
                .columns()
                .iter()
                .zip(&self.plan.fields)
                .any(|(column, field)| column.logical_type().storage() != field.ty.storage())
        {
            return Err(Error::internal("COPY input does not match the bound output schema"));
        }
        let rows = chunk.len() as u64;
        if !chunk.is_empty() {
            if self.plan.partitioned.directory() {
                self.chunks.push(chunk.into_owned());
            } else {
                self.single()?.write_chunk(&chunk)?;
            }
        }
        Ok(rows)
    }

    fn single(&mut self) -> Result<&mut Sink> {
        Ok(match self.sink {
            Some(ref mut sink) => sink,
            None => self.sink.insert(Sink::open(&self.plan, &self.plan.path, &self.plan.fields)?),
        })
    }

    fn publish(mut self, max_threads: usize, cancel: &Cancel) -> Result<WriteResult> {
        cancel.check()?;
        let mut files = Vec::new();
        let rows =
            if self.plan.partitioned.skip_empty && self.sink.is_none() && self.chunks.is_empty() {
                0
            } else if self.plan.partitioned.directory() {
                layout::write(&self.plan, &self.chunks, max_threads, cancel, &mut files)?
            } else {
                let sink = match self.sink.take() {
                    Some(sink) => sink,
                    None => Sink::open(&self.plan, &self.plan.path, &self.plan.fields)?,
                };
                sink.finish(&mut files, cancel)?
            };
        let output = match self.plan.partitioned.returns {
            Returns::Count => None,
            Returns::Files => Some(WriteOutput::Files(files.into_iter().map(|f| f.path).collect())),
            Returns::Stats => Some(WriteOutput::Stats(files)),
        };
        Ok(WriteResult { rows: rows as u64, output })
    }
}

impl TableWriter for FileTableWriter {
    fn append(&mut self, chunk: &Chunk) -> Result<u64> {
        self.push(Cow::Borrowed(chunk))
    }

    fn append_owned(&mut self, chunk: Chunk) -> Result<u64> {
        self.push(Cow::Owned(chunk))
    }

    fn delete_rows(&mut self, _row_ids: &[u64]) -> Result<u64> {
        Err(Error::not_implemented("file output does not support deletes"))
    }

    fn update_rows(&mut self, _row_ids: &[u64], _chunk: &Chunk) -> Result<u64> {
        Err(Error::not_implemented("file output does not support updates"))
    }

    fn finish(self: Box<Self>) -> Result<()> {
        self.publish(1, &Cancel::new()).map(drop)
    }

    fn finish_with_result(self: Box<Self>, context: &WriteContext<'_>) -> Result<WriteResult> {
        self.publish(context.max_threads, context.cancel)
    }

    fn abort(self: Box<Self>) -> Result<()> {
        // Explicitly disabling temporary output opts into direct truncation even when
        // the materialized query failed before it yielded its first batch.
        let split = &self.plan.partitioned;
        if self.sink.is_none()
            && !split.directory()
            && split.use_tmp_file == Some(false)
            && std::path::Path::new(&self.plan.path).is_file()
        {
            std::fs::File::create(&self.plan.path).map_err(|e| Error::io(e.to_string()))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
