//! SQL surface and type rules for file readers. Format keys select COPY defaults.
use brew_common::{Error, Field, LogicalType, Result};
use brew_functions::kernels::json::scan;
use brew_functions::table::{Columns, ResolvedTable, TableDeclaration, TableExecution};
use brew_storage::format::ParquetMetadataKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FileKind {
    Csv,
    Parquet,
    Json(scan::Function),
    Contents { binary: bool },
    Paths,
    Footer(ParquetMetadataKind),
    BloomProbe,
}
#[derive(Debug, Clone, Copy)]
pub(super) struct FileDefinition {
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub formats: &'static [&'static str],
    pub kind: FileKind,
}
impl FileDefinition {
    const fn new(name: &'static str, kind: FileKind) -> Self {
        Self { name, kind, aliases: &[], formats: &[] }
    }
    pub(super) fn name(self) -> &'static str {
        self.name
    }
    pub(super) fn json(self) -> Option<scan::Function> {
        if let FileKind::Json(kind) = self.kind { Some(kind) } else { None }
    }
    pub(super) fn parquet_metadata_kind(self) -> Option<ParquetMetadataKind> {
        if let FileKind::Footer(kind) = self.kind { Some(kind) } else { None }
    }
    pub(super) fn reads_contents(self) -> bool {
        matches!(self.kind, FileKind::Contents { .. })
    }
    pub(super) fn lists_files(self) -> bool {
        self.reads_contents() || self.kind == FileKind::Paths
    }
    pub(super) fn declaration(self) -> TableDeclaration {
        let mut sql = TableDeclaration::new(
            self.name,
            TableExecution::Storage { row_fetch: self.kind == FileKind::Parquet },
        );
        sql.parameters = self.parameters();
        sql.aliases = self.aliases;
        sql.listed_parameters = self.json().map(scan::listed);
        sql.overloads = match self.kind {
            FileKind::BloomProbe => &[&["VARCHAR", "VARCHAR", "ANY"]],
            FileKind::Json(scan::Function::Single)
            | FileKind::Csv
            | FileKind::Parquet
            | FileKind::Footer(_) => &[&["VARCHAR"]],
            FileKind::Json(_) => &[&["ANY[]"], &["VARCHAR"], &["VARIANT"]],
            FileKind::Paths | FileKind::Contents { .. } => {
                &[&["VARCHAR"], &["ANY[]"], &["VARIANT"]]
            }
        };
        sql
    }
    pub(super) fn parameters(self) -> &'static [(&'static str, LogicalType)] {
        static READ_PARQUET: &[(&str, LogicalType)] = &[
            ("binary_as_string", LogicalType::Boolean),
            ("can_have_nan", LogicalType::Boolean),
            ("file_row_number", LogicalType::Boolean),
            ("filename", LogicalType::Null),
            ("hive_partitioning", LogicalType::Boolean),
            ("hive_types", LogicalType::Null),
            ("hive_types_autocast", LogicalType::Boolean),
            ("union_by_name", LogicalType::Boolean),
        ];
        // Built on first use rather than written out as a constant, because `names` takes a list
        // and a list type holds its element in a box, which a constant cannot make.
        static READ_CSV: std::sync::LazyLock<Vec<(&str, LogicalType)>> =
            std::sync::LazyLock::new(|| {
                vec![
                    ("all_varchar", LogicalType::Boolean),
                    ("allow_quoted_nulls", LogicalType::Boolean),
                    ("auto_detect", LogicalType::Boolean),
                    ("auto_type_candidates", LogicalType::Null),
                    ("buffer_size", LogicalType::UBigInt),
                    ("column_names", LogicalType::list(LogicalType::Varchar)),
                    ("column_types", LogicalType::Null),
                    ("columns", LogicalType::Null),
                    ("comment", LogicalType::Varchar),
                    ("dateformat", LogicalType::Varchar),
                    ("delim", LogicalType::Varchar),
                    ("dtypes", LogicalType::Null),
                    ("escape", LogicalType::Varchar),
                    ("filename", LogicalType::Null),
                    ("files_to_sniff", LogicalType::BigInt),
                    ("force_not_null", LogicalType::list(LogicalType::Varchar)),
                    ("header", LogicalType::Boolean),
                    ("hive_partitioning", LogicalType::Boolean),
                    ("hive_types", LogicalType::Null),
                    ("hive_types_autocast", LogicalType::Boolean),
                    ("ignore_errors", LogicalType::Boolean),
                    ("max_line_size", LogicalType::Varchar),
                    ("maximum_line_size", LogicalType::Varchar),
                    ("names", LogicalType::list(LogicalType::Varchar)),
                    ("new_line", LogicalType::Varchar),
                    ("null_padding", LogicalType::Boolean),
                    ("nullstr", LogicalType::Varchar),
                    ("parallel", LogicalType::Boolean),
                    ("quote", LogicalType::Varchar),
                    ("sample_size", LogicalType::BigInt),
                    ("sep", LogicalType::Varchar),
                    ("skip", LogicalType::BigInt),
                    ("strict_mode", LogicalType::Boolean),
                    ("timestampformat", LogicalType::Varchar),
                    ("types", LogicalType::Null),
                    ("union_by_name", LogicalType::Boolean),
                ]
            });
        static READ_CONTENTS: &[(&str, LogicalType)] = &[("allow_empty", LogicalType::Boolean)];
        match self.kind {
            FileKind::Parquet => READ_PARQUET,
            FileKind::Csv => READ_CSV.as_slice(),
            FileKind::Contents { .. } => READ_CONTENTS,
            FileKind::Json(kind) => scan::parameters(kind),
            _ => &[],
        }
    }
    pub(super) fn resolve(self, spelled: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        let function = self;
        if function.lists_files() {
            return contents(function, arguments);
        }
        if function.kind == FileKind::BloomProbe {
            return bloom_probe(self.name, arguments);
        }
        // Two overloads, one path and a list of them, which is DuckDB's pair. The list is where
        // `read_parquet(['a.parquet', 'b.parquet'])` binds. An empty list is a list of the untyped
        // null and it binds here too, because a list with nothing in it is a fine list and the
        // objection to it is that it names no file, which is what the reader says about it rather
        // than what this table says.
        let single = arguments.len() == 1 && arguments[0] == LogicalType::Varchar;
        // The one file reader has no list overload.
        let many = arguments.len() == 1
            && function.json() != Some(scan::Function::Single)
            && matches!(&arguments[0], LogicalType::List(element)
                if **element == LogicalType::Varchar || **element == LogicalType::Null);
        // A bare null matches, and is a sentence about nulls rather than about overloads, which is
        // what DuckDB answers `read_parquet(NULL)` with. It is left as a null rather than cast to a
        // path so that the binder still has a null to recognise when it goes looking for the name.
        let nothing = arguments.len() == 1 && arguments[0] == LogicalType::Null;
        if !single && !many && !nothing {
            return Err(match self.json() {
                Some(kind) => json_no_overload(kind, spelled, arguments),
                None => no_overload(function, arguments),
            });
        }
        // A list keeps the type it arrived with rather than being cast to a list of strings, because
        // the two that reach here are already one of those and a cast between two list types is
        // machinery this does not need. The reader reads the values and not the declaration.
        let wanted = if many {
            arguments[0].clone()
        } else if nothing {
            LogicalType::Null
        } else {
            LogicalType::Varchar
        };
        Ok(ResolvedTable {
            function: self.name,
            arguments: vec![wanted],
            columns: Columns::Storage,
        })
    }
}
pub(super) const READERS: &[FileDefinition] = &[
    FileDefinition {
        aliases: &["parquet_scan"],
        formats: &["parquet"],
        ..FileDefinition::new("read_parquet", FileKind::Parquet)
    },
    FileDefinition {
        aliases: &["read_csv_auto"],
        formats: &["csv", "tsv"],
        ..FileDefinition::new("read_csv", FileKind::Csv)
    },
    FileDefinition {
        aliases: &["read_json_auto"],
        formats: &["json", "jsonl", "ndjson"],
        ..FileDefinition::new("read_json", FileKind::Json(scan::Function::Json))
    },
    FileDefinition {
        aliases: &["read_ndjson_auto"],
        formats: &[],
        ..FileDefinition::new("read_ndjson", FileKind::Json(scan::Function::Ndjson))
    },
    FileDefinition {
        aliases: &["read_json_objects_auto"],
        formats: &[],
        ..FileDefinition::new("read_json_objects", FileKind::Json(scan::Function::Objects))
    },
    FileDefinition::new("read_ndjson_objects", FileKind::Json(scan::Function::NdjsonObjects)),
    FileDefinition::new("read_single_json_file", FileKind::Json(scan::Function::Single)),
];
pub(super) const METADATA: &[FileDefinition] = &[
    FileDefinition::new("read_text", FileKind::Contents { binary: false }),
    FileDefinition::new("read_blob", FileKind::Contents { binary: true }),
    FileDefinition::new("glob", FileKind::Paths),
    FileDefinition::new("parquet_metadata", FileKind::Footer(ParquetMetadataKind::Columns)),
    FileDefinition::new("parquet_schema", FileKind::Footer(ParquetMetadataKind::Schema)),
    FileDefinition::new("parquet_kv_metadata", FileKind::Footer(ParquetMetadataKind::KeyValue)),
    FileDefinition::new("parquet_file_metadata", FileKind::Footer(ParquetMetadataKind::File)),
    FileDefinition::new("parquet_full_metadata", FileKind::Footer(ParquetMetadataKind::Full)),
    FileDefinition::new("parquet_bloom_probe", FileKind::BloomProbe),
];
fn contents(function: FileDefinition, arguments: &[LogicalType]) -> Result<ResolvedTable> {
    let path =
        matches!(arguments, [LogicalType::Varchar | LogicalType::Null | LogicalType::List(_)]);
    if !path {
        let name = function.name();
        let named = if function.reads_contents() { ", allow_empty : BOOLEAN" } else { "" };
        let mut candidates = String::new();
        for first in ["VARCHAR", "ANY[]", "VARIANT"] {
            candidates.push_str(&format!("\t\"{name}\"({first}{named})\n"));
        }
        return Err(Error::binder(format!(
            "No function matches the given name and argument types '{name}({})'. You might need \
             to add explicit type casts.\n\tCandidate functions:\n{candidates}",
            arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
        )));
    }
    Ok(ResolvedTable {
        function: function.name,
        arguments: arguments.to_vec(),
        columns: Columns::Fixed(if function.kind == FileKind::Paths {
            vec![Field::new("file", LogicalType::Varchar)]
        } else {
            content_fields(function.kind == FileKind::Contents { binary: true })
        }),
    })
}

/// The columns of `read_text`, or of `read_blob` when `blob` is set, which differ only in what
/// the content is.
#[must_use]
fn content_fields(blob: bool) -> Vec<Field> {
    vec![
        Field::new("filename", LogicalType::Varchar),
        Field::new("content", if blob { LogicalType::Blob } else { LogicalType::Varchar }),
        Field::new("size", LogicalType::BigInt),
        Field::new("last_modified", LogicalType::TimestampTz),
    ]
}

/// `parquet_bloom_probe(path, column, value)`, whose path is a pattern or a list of them the way
/// the footer tables take it, whose column is a name and whose value is anything.
///
/// A null column or value resolves, so that the binder can turn it down in the pin's words, which
/// are about nulls rather than overloads. The value keeps its own type, and each file casts it to
/// the column's.
fn bloom_probe(function: &'static str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
    let path = match arguments.first() {
        Some(LogicalType::List(element))
            if matches!(**element, LogicalType::Varchar | LogicalType::Null) =>
        {
            Some(arguments[0].clone())
        }
        Some(LogicalType::Null) => Some(LogicalType::Null),
        Some(LogicalType::Varchar) => Some(LogicalType::Varchar),
        _ => None,
    };
    let column = matches!(arguments.get(1), Some(LogicalType::Varchar | LogicalType::Null));
    let (Some(path), true, 3) = (path, column, arguments.len()) else {
        let name = function;
        return Err(Error::binder(format!(
            "No function matches the given name and argument types '{name}({})'. You might need \
             to add explicit type casts.\n\tCandidate functions:\n\t\"{name}\"(VARCHAR, VARCHAR, \
             ANY)\n\t\"{name}\"(ANY[], VARCHAR, ANY)\n\t\"{name}\"(VARIANT, VARCHAR, ANY)\n",
            arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
        )));
    };
    let fields = vec![
        Field::new("file_name", LogicalType::Varchar),
        Field::new("row_group_id", LogicalType::BigInt),
        Field::new("bloom_filter_excludes", LogicalType::Boolean),
    ];
    let wanted = vec![path, arguments[1].clone(), arguments[2].clone()];
    Ok(ResolvedTable { function, arguments: wanted, columns: Columns::Fixed(fields) })
}
/// DuckDB's message for a call that matched a name and no overload of it.
///
/// For a reader the candidate list it prints carries fifteen named parameters that none of them
/// accept here, so what is listed is the two overloads that exist. The first line is the one a test
/// in the wild asserts on and it is reproduced exactly. The tables that print a footer take no
/// named parameter, and their list is the pin's three overloads with the name quoted.
fn no_overload(function: FileDefinition, arguments: &[LogicalType]) -> Error {
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    let name = function.name();
    let candidates = if function.parquet_metadata_kind().is_some() {
        ["VARCHAR", "ANY[]", "VARIANT"].map(|first| format!("\t\"{name}\"({first})\n")).concat()
    } else {
        format!("\t{name}(VARCHAR)\n\t{name}(VARCHAR[])\n")
    };
    Error::binder(format!(
        "No function matches the given name and argument types '{name}({})'. You might need to \
         add explicit type casts.\n\tCandidate functions:\n{candidates}",
        written.join(", ")
    ))
}

/// The pin's message for a JSON reader call that matched no overload, which lists all three of its
/// overloads with every named parameter, in its catalog's order, after the positional one.
fn json_no_overload(kind: scan::Function, spelled: &str, arguments: &[LogicalType]) -> Error {
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    let mut named = String::new();
    for name in scan::listed(kind) {
        let ty = scan::parameters(kind).iter().find(|(parameter, _)| parameter == name);
        let ty = match ty {
            Some((_, LogicalType::Null)) | None => "ANY".to_string(),
            Some((_, ty)) => ty.to_string(),
        };
        // Quoted when the name is a keyword, which three of them are.
        if matches!(*name, "columns" | "compression" | "array") {
            named.push_str(&format!(", \"{name}\" : {ty}"));
        } else {
            named.push_str(&format!(", {name} : {ty}"));
        }
    }
    let firsts: &[&str] = if kind == scan::Function::Single {
        &["VARCHAR"]
    } else {
        &["VARCHAR", "ANY[]", "VARIANT"]
    };
    let mut candidates = String::new();
    for first in firsts {
        candidates.push_str(&format!("\t\"{spelled}\"({first}{named})\n"));
    }
    Error::binder(format!(
        "No function matches the given name and argument types '{spelled}({})'. You might need \
         to add explicit type casts.\n\tCandidate functions:\n{candidates}",
        written.join(", ")
    ))
}
