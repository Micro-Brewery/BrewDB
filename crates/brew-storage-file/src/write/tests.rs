use std::fs;
use std::path::PathBuf;

use brew_common::{LogicalType, Session, Value};
use brew_formats::file::{CSV, FileReader, FileWriter, ReadOptions};
use brew_functions::table::TableFunctionBindContext;
use brew_storage::engine::TxnId;
use brew_storage::format::{CsvWriteOptions, WrittenFileStats};
use brew_vector::Vector;

use super::*;

struct Directory(PathBuf);

impl Directory {
    fn new(case: &str) -> Self {
        let path = std::env::temp_dir().join(format!("brew-write-{case}-{}", std::process::id()));
        fs::create_dir(&path).expect("new test directory");
        Self(path)
    }

    fn path(&self) -> String {
        self.0.join("out.csv").to_string_lossy().into_owned()
    }

    fn assert_original(&self) {
        assert_eq!(fs::read_to_string(self.path()).unwrap(), "original");
        assert_eq!(fs::read_dir(&self.0).unwrap().count(), 1);
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn chunk(value: i32) -> Result<Chunk> {
    Chunk::new(vec![Vector::from_values(LogicalType::Integer, &[Value::Integer(value)])?])
}

fn fields() -> Vec<Field> {
    vec![Field::new("n", LogicalType::Integer)]
}

fn target(dir: &Directory) -> Result<Arc<dyn TableStorage>> {
    bind_write(
        &["csv"],
        &WriteBindArgs {
            path: &dir.path(),
            format: "csv",
            schema: &fields(),
            options: &[],
            context: TableFunctionBindContext::new(&Session::default()),
        },
    )
}

fn txn() -> TxnContext {
    TxnContext::read_write(TxnId(0), 0)
}

#[test]
fn binding_and_opening_writers_do_not_touch_the_destination() -> Result<()> {
    let dir = Directory::new("independent");
    let storage = target(&dir)?;
    assert!(storage.create_writer(&TxnContext::read_only(TxnId(0), 0)).is_err());
    assert!(storage.create_scanner(&txn(), &ScanRequest::default()).is_err());
    let mut left = storage.create_writer(&txn())?;
    let mut right = storage.create_writer(&txn())?;
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
    fs::write(dir.path(), "original").unwrap();
    left.append(&chunk(1)?)?;
    right.append(&chunk(2)?)?;
    left.abort()?;
    assert_eq!(fs::read_to_string(dir.path()).unwrap(), "original");
    right.finish()?;
    assert_eq!(fs::read_to_string(dir.path()).unwrap(), "n\n2\n");
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    Ok(())
}

#[test]
fn aborting_one_writer_cannot_remove_another_writers_new_file() -> Result<()> {
    let dir = Directory::new("overlap");
    let storage = target(&dir)?;
    let mut late = storage.create_writer(&txn())?;
    let mut first = storage.create_writer(&txn())?;
    late.append(&chunk(1)?)?;
    first.append(&chunk(2)?)?;
    first.finish()?;
    late.abort()?;
    assert_eq!(fs::read_to_string(dir.path()).unwrap(), "n\n2\n");
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    Ok(())
}

#[test]
fn cancelled_publication_keeps_the_destination_and_cleans_the_pending_file() -> Result<()> {
    let dir = Directory::new("cancel");
    fs::write(dir.path(), "original").unwrap();
    let mut writer = target(&dir)?.create_writer(&txn())?;
    let rows = writer.append(&chunk(1)?)?;
    let cancel = Cancel::new();
    cancel.cancel();
    assert!(
        writer.finish_with_result(&WriteContext { rows, max_threads: 1, cancel: &cancel }).is_err()
    );
    dir.assert_original();
    Ok(())
}

#[test]
fn failed_rename_removes_only_the_pending_output() -> Result<()> {
    let dir = Directory::new("rename");
    fs::write(dir.path(), "original").unwrap();
    let mut writer = target(&dir)?.create_writer(&txn())?;
    writer.append(&chunk(1)?)?;
    let moved = dir.0.join("moved");
    fs::rename(dir.path(), &moved).unwrap();
    fs::create_dir(dir.path()).unwrap();
    let error = writer.finish().unwrap_err();
    assert!(error.to_string().contains("Could not rename"), "{error}");
    fs::remove_dir(dir.path()).unwrap();
    fs::rename(moved, dir.path()).unwrap();
    dir.assert_original();
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Fail {
    Append,
    Finish,
}

impl FileFormat for Fail {
    fn kind(&self) -> brew_formats::file::FormatKind {
        brew_formats::file::FormatKind::Csv
    }

    fn name(&self) -> &'static str {
        "fail"
    }

    fn open_reader(&self, _: &str, _: ReadOptions<'_>) -> Result<FileReader> {
        unreachable!("a write target never opens a reader")
    }

    fn open_writer(
        &self,
        path: &str,
        fields: &[Field],
        options: &CopyFormatOptions,
        zone: SessionTimeZone,
    ) -> Result<Box<dyn FileWriter>> {
        Ok(Box::new(FailingWriter(*self, CSV.open_writer(path, fields, options, zone)?)))
    }
}

#[derive(Debug)]
struct FailingWriter(Fail, Box<dyn FileWriter>);

impl FileWriter for FailingWriter {
    fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        self.1.write_chunk(chunk)?;
        match self.0 {
            Fail::Append => Err(Error::io("failed append")),
            Fail::Finish => Ok(()),
        }
    }

    fn bytes_written(&self) -> u64 {
        self.1.bytes_written()
    }

    fn finish(self: Box<Self>) -> Result<WrittenFileStats> {
        self.1.finish()?;
        Err(Error::io("failed finish"))
    }
}

#[test]
fn encoder_errors_clean_up_both_new_and_replacement_files() -> Result<()> {
    let dir = Directory::new("encoder");
    for existing in [false, true] {
        if existing {
            fs::write(dir.path(), "original").unwrap();
        }
        for failure in [&Fail::Append, &Fail::Finish] {
            let target = FileWriteTarget(Arc::new(WritePlan {
                path: dir.path(),
                fields: fields(),
                codec: failure,
                format: CopyFormatOptions::Csv(CsvWriteOptions::default()),
                partitioned: Partitioned::default(),
                zone: SessionTimeZone::default(),
                random: None,
            }));
            let mut writer = target.create_writer(&txn())?;
            match failure {
                Fail::Append => {
                    assert!(writer.append(&chunk(1)?).is_err());
                    writer.abort()?;
                }
                Fail::Finish => {
                    writer.append(&chunk(1)?)?;
                    assert!(writer.finish().is_err());
                }
            }
            if existing {
                dir.assert_original();
            } else {
                assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
            }
        }
    }
    Ok(())
}

#[test]
fn directory_writer_retains_the_original_batch_allocation() -> Result<()> {
    let plan = Arc::new(WritePlan {
        path: String::new(),
        fields: fields(),
        codec: &CSV,
        format: CopyFormatOptions::Csv(CsvWriteOptions::default()),
        partitioned: Partitioned { per_thread: true, ..Default::default() },
        zone: SessionTimeZone::default(),
        random: None,
    });
    let mut writer = FileTableWriter { plan, sink: None, chunks: Vec::new() };
    let input = chunk(42)?;
    let columns = input.columns().as_ptr();
    assert_eq!(writer.append_owned(input)?, 1);
    assert_eq!(writer.chunks[0].columns().as_ptr(), columns);
    Ok(())
}

#[test]
fn sparse_partitions_keep_row_order_file_numbers_and_keys() -> Result<()> {
    let dir = Directory::new("sparse");
    let target = FileWriteTarget(Arc::new(WritePlan {
        path: dir.path(),
        fields: vec![Field::new("k", LogicalType::Integer), Field::new("n", LogicalType::Integer)],
        codec: &CSV,
        format: CopyFormatOptions::Csv(CsvWriteOptions::default()),
        partitioned: Partitioned {
            columns: vec![0],
            flat: true,
            pattern: vec![partition::NamePiece::Offset],
            extension: "csv".to_owned(),
            returns: Returns::Stats,
            ..Default::default()
        },
        zone: SessionTimeZone::default(),
        random: None,
    }));
    let mut writer = target.create_writer(&txn())?;
    use Value::{Integer, Null};
    // Both 2 and NULL skip the middle chunk. The files sort by key, NULL last.
    for (keys, ids) in [
        (vec![Integer(2), Null, Integer(2)], vec![Integer(1), Integer(2), Integer(3)]),
        (vec![Integer(1)], vec![Integer(4)]),
        (vec![Null, Integer(2)], vec![Integer(5), Integer(6)]),
    ] {
        writer.append_owned(Chunk::new(vec![
            Vector::from_values(LogicalType::Integer, &keys)?,
            Vector::from_values(LogicalType::Integer, &ids)?,
        ])?)?;
    }
    let result = writer.finish_with_result(&WriteContext {
        rows: 6,
        max_threads: 1,
        cancel: &Cancel::new(),
    })?;
    assert_eq!(result.rows, 6);
    let Some(WriteOutput::Stats(files)) = result.output else { panic!("missing file stats") };
    assert_eq!(files.len(), 3);
    for (i, (key, csv)) in [
        (Value::Varchar("1".into()), "n\n4\n"),
        (Value::Varchar("2".into()), "n\n1\n3\n6\n"),
        (Null, "n\n2\n5\n"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(files[i].partition, Some(vec![("k".into(), key)]));
        assert_eq!(
            PathBuf::from(&files[i].path),
            PathBuf::from(dir.path()).join(format!("{i}.csv"))
        );
        assert_eq!(fs::read_to_string(&files[i].path).unwrap(), csv);
    }
    Ok(())
}
