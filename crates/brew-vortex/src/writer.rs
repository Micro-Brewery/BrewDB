use crate::{dtype, encoding, fb::footer::SegmentSpec, footer, layout};
use brew_common::{BrewError, BrewResult, Schema};
use brew_vector::Chunk;

/// Appends full batches in physical order. Each column receives one flat
/// segment per nonempty batch. The result is a self-contained Vortex file.
#[derive(Debug)]
pub struct VortexWriter {
    schema: Schema,
    dtype: Vec<u8>,
    bytes: Vec<u8>,
    ids: Vec<String>,
    segments: Vec<SegmentSpec>,
    batches: Vec<u64>,
    rows: u64,
}

impl VortexWriter {
    /// Validate the schema and start an empty file.
    pub fn new(schema: Schema) -> BrewResult<Self> {
        schema.validate()?;
        let dtype = dtype::encode(&schema)?;
        Ok(Self {
            schema,
            dtype,
            bytes: footer::MAGIC.to_vec(),
            ids: vec![],
            segments: vec![],
            batches: vec![],
            rows: 0,
        })
    }

    /// Append a dense chunk. Callers must materialize filtered chunks first.
    /// A rejected batch never changes the resulting file.
    pub fn write(&mut self, chunk: &Chunk) -> BrewResult<()> {
        if chunk.selection().is_some() {
            return Err(BrewError::unsupported(
                "materialize the selection before writing Vortex",
            ));
        }
        if chunk.row_count() > brew_vector::MAX_VECTOR_CHUNK_SIZE {
            return Err(BrewError::invalid_input(
                "Vortex batch exceeds vector row limit",
            ));
        }
        chunk.validate_against(&self.schema)?;
        if chunk.row_count() == 0 {
            return Ok(());
        }
        let n = chunk.row_count() as u64;
        let rows = self
            .rows
            .checked_add(n)
            .ok_or_else(|| BrewError::invalid_input("Vortex row count overflow"))?;
        u32::try_from(self.segments.len().saturating_add(self.schema.len()))
            .map_err(|_| BrewError::invalid_input("too many Vortex segments"))?;
        let checkpoint = (self.bytes.len(), self.segments.len(), self.ids.len());
        for (field, col) in self.schema.iter().zip(chunk.columns()) {
            let result = encoding::encode(col, field.nullable, &mut self.ids)
                .and_then(|data| footer::append(&mut self.bytes, &data));
            match result {
                Ok(spec) => self.segments.push(spec),
                Err(error) => {
                    self.bytes.truncate(checkpoint.0);
                    self.segments.truncate(checkpoint.1);
                    self.ids.truncate(checkpoint.2);
                    return Err(error);
                }
            }
        }
        self.batches.push(n);
        self.rows = rows;
        Ok(())
    }

    /// Finalize the column directory, type and standard Vortex trailer.
    pub fn finish(mut self) -> BrewResult<Vec<u8>> {
        let layout = layout::encode(self.schema.len(), self.rows, &self.batches);
        footer::finish(
            &mut self.bytes,
            &self.dtype,
            &layout,
            &self.ids,
            &self.segments,
        )?;
        Ok(self.bytes)
    }
}
