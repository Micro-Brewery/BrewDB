//! Per-file encoder and output ownership. Dropping a pending output cleans it
//! up on open, append, flush, cancellation and rename errors.

use std::fs::{self, File};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use brew_common::{Cancel, Error, Field, Result};
use brew_formats::file::FileWriter;
use brew_storage::engine::WrittenFile;
use brew_vector::Chunk;

use super::{WritePlan, partition::Partitioned};

#[derive(Debug)]
struct Output {
    destination: String,
    path: String,
    cleanup: bool,
}

impl Output {
    fn new(destination: &str, layout: &Partitioned) -> Result<Self> {
        let target = Path::new(destination);
        let existed = target.exists();
        // A fresh single-file target can have multiple executions in flight too.
        // Directory mode retains direct creation for newly numbered files.
        let temporary = layout
            .use_tmp_file
            .unwrap_or_else(|| if existed { target.is_file() } else { !layout.directory() });
        if destination != "/dev/stdout" && temporary && target.file_name().is_some() {
            // Separate executions can write the same destination. Only the writer
            // that reserved a temporary name may remove or publish it.
            static NEXT: AtomicU64 = AtomicU64::new(0);
            loop {
                let id = NEXT.fetch_add(1, Ordering::Relaxed);
                let path =
                    target.with_file_name(format!(".brew-copy-{}-{id}.tmp", std::process::id()));
                match File::create_new(&path) {
                    Ok(_) => {
                        return Ok(Self {
                            destination: destination.to_owned(),
                            path: path.to_string_lossy().into_owned(),
                            cleanup: true,
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(e) => {
                        return Err(Error::io(format!("Cannot open file \"{destination}\": {e}")));
                    }
                }
            }
        }
        Ok(Self {
            destination: destination.to_owned(),
            path: destination.to_owned(),
            cleanup: !existed,
        })
    }

    fn publish(mut self) -> Result<String> {
        if self.path != self.destination {
            fs::rename(&self.path, &self.destination).map_err(|error| {
                Error::io(format!(
                    "Could not rename \"{}\" to \"{}\": {error}",
                    self.path, self.destination
                ))
            })?;
        }
        self.cleanup = false;
        Ok(std::mem::take(&mut self.destination))
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        if self.cleanup {
            let _ = fs::remove_file(&self.path);
        }
    }
}

#[derive(Debug)]
pub(super) struct Sink {
    // Drop the encoder before removing a partially written file.
    writer: Box<dyn FileWriter>,
    output: Output,
}

impl Sink {
    pub(super) fn open(plan: &WritePlan, path: &str, fields: &[Field]) -> Result<Self> {
        let output = Output::new(path, &plan.partitioned)?;
        let writer = plan.codec.open_writer(&output.path, fields, &plan.format, plan.zone)?;
        Ok(Self { writer, output })
    }

    pub(super) fn size(&self) -> u64 {
        self.writer.bytes_written()
    }

    pub(super) fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        self.writer.write_chunk(chunk)
    }

    pub(super) fn write(&mut self, chunks: &[Chunk], cancel: &Cancel) -> Result<()> {
        for chunk in chunks {
            cancel.check()?;
            self.write_chunk(chunk)?;
        }
        Ok(())
    }

    pub(super) fn finish(self, files: &mut Vec<WrittenFile>, cancel: &Cancel) -> Result<usize> {
        cancel.check()?;
        let stats = self.writer.finish()?;
        cancel.check()?;
        let rows = stats.rows;
        let path = self.output.publish()?;
        files.push(WrittenFile { path, stats, partition: None });
        Ok(rows)
    }
}
