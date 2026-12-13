//! Binding shared by SQL and registered file readers. Catalog type lookup is supplied by the caller.
use crate::common::coercion::forced;
use crate::file_scan::{FileTableStorage, json_schema};
use crate::kernels::json::scan;
use crate::table::NamedParameter;
use crate::{FILE_ROW_NUMBER, TableFunction};
use brew_common::{Error, Field, LogicalType, Result, Stat, Value};
use brew_storage::format::{
    Extras, Footers, FormatInspector, Given, MAIN_FILE, Retype, TYPES_SET, content_files,
    csv_columns, csv_types, files, union_fields,
};

impl NamedParameter {
    /// Normalize a folded option. CSV and Hive type names are resolved before inference.
    ///
    /// # Errors
    /// Reports invalid option types, names and null values.
    pub fn normalize(
        self,
        inspector: &dyn FormatInspector,
        value: Value,
        given: &LogicalType,
        copy: bool,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Value> {
        let Self { function, name: parameter, wanted } = self;
        // The multi file options, which the pin parses in one place for every reader.
        let shared = matches!(
            parameter,
            "filename"
                | "hive_partitioning"
                | "hive_types"
                | "hive_types_autocast"
                | "union_by_name"
        ) || function.reads_contents();
        if value == Value::Null && shared {
            // The ones the shared file options refuse rather than the reader's own list.
            return Err(Error::invalid_input(format!(
                "Cannot use NULL as argument for \"{parameter}\""
            )));
        }
        // The one the pin reads as a string before it looks at it, so a null is an empty one.
        if value == Value::Null && parameter == "new_line" && function.json().is_none() {
            return Err(Error::invalid_input("This is not accepted as a newline: "));
        }
        let format = matches!(parameter, "dateformat" | "timestampformat");
        if value == Value::Null && format && function == TableFunction::ReadCsv {
            return Err(Error::invalid_input("Could not parse DATEFORMAT: Empty format string"));
        }
        if value == Value::Null && parameter == "comment" && function == TableFunction::ReadCsv {
            return Ok(Value::Varchar(String::new()));
        }
        if value == Value::Null {
            return Err(Error::binder(null_parameter(function, parameter)));
        }
        if function.json().is_some() || parameter == "filename" {
            return Ok(value);
        }
        let written = |ty: LogicalType| Value::Varchar(ty.to_string());
        let types = |types: Vec<LogicalType>| Value::List {
            element: LogicalType::Varchar,
            values: types.into_iter().map(written).collect(),
        };
        match parameter {
            "hive_types" => {
                let (LogicalType::Struct(fields), Value::Struct(values)) = (given, &value) else {
                    return Err(Error::invalid_input(format!(
                        "'hive_types' only accepts a STRUCT('name':VARCHAR, ...), but '{given}' was \
                 provided"
                    )));
                };
                let mut written = Vec::with_capacity(values.len());
                for (field, (name, child)) in fields.iter().zip(values) {
                    let Value::Varchar(text) = child else {
                        return Err(Error::invalid_input(format!(
                            "hive_types: \"{name}\" must be a VARCHAR, instead: '{}' was provided",
                            field.ty
                        )));
                    };
                    let ty = read(text)?;
                    written.push((name.clone(), Value::Varchar(ty.to_string())));
                }
                return Ok(Value::Struct(written));
            }
            "columns" => {
                let (names, columns) = csv_columns(&value, read)?;
                return Ok(Value::Struct(
                    names.into_iter().zip(columns.into_iter().map(written)).collect(),
                ));
            }
            "types" | "dtypes" | "column_types" => {
                return Ok(match csv_types(parameter, &value, read)? {
                    Retype::Named(named) => Value::Struct(
                        named.into_iter().map(|(name, ty)| (name, written(ty))).collect(),
                    ),
                    Retype::Positional(list) => types(list),
                });
            }
            "auto_type_candidates" => return Ok(types(inspector.csv_candidates(&value, read)?)),
            _ => {}
        }
        // `nullstr` takes one string or a list of them, which is the one parameter so far that
        // takes two types, and the parameter table has room for one.
        let listed = parameter == "nullstr" && *given == LogicalType::list(LogicalType::Varchar);
        if parameter == "nullstr" && given != wanted && !listed {
            return Err(Error::binder(
                "CSV Reader function option \"nullstr\" requires a string or a list as input",
            ));
        }
        if given == wanted || listed {
            return Ok(value);
        }
        // Anything else is cast to the type the parameter wants, so `header=0` is false and
        // `delim=1` is the string `1`, as the pin casts it.
        match crate::common::cast_value(&value, wanted, false) {
            Ok(value) => Ok(value),
            Err(_) if copy => Err(Error::invalid_input(format!(
                "Copy option \"{parameter}\" expected an argument of type {wanted} - the argument \
                 \"{value}\" of type {given} could not be cast as this type"
            ))),
            Err(error) => {
                Err(Error::invalid_input(format!("Failed to cast value: {}", error.message())))
            }
        }
    }
}

/// DuckDB's complaint about a named parameter that was given a null, which is a different sentence
/// for almost every parameter.
///
/// Three of them were measured on `v2.0.0-dev84237` and no two agree: `binary_as_string` is the
/// first, `all_varchar` is the second and `header` is the third. They read like three people each
/// writing the message in front of them, which is what they are, and a harness that compares error
/// text compares all of it. Anything not measured gets the first one, which is the most general of
/// the three.
fn null_parameter(function: TableFunction, parameter: &str) -> String {
    if function.json().is_some() {
        return format!("Cannot use NULL as argument to key \"{parameter}\"");
    }
    match parameter {
        "header" | "auto_detect" | "null_padding" | "ignore_errors" | "strict_mode"
        | "allow_quoted_nulls" | "parallel" => {
            format!("\"{parameter}\" expects a non-null boolean value (e.g. TRUE or 1)")
        }
        "force_not_null" => format!("Invalid value for '{parameter}' parameter"),
        "auto_type_candidates" => "read_csv auto_types requires a list as input".to_string(),
        "buffer_size" | "files_to_sniff" | "max_line_size" | "maximum_line_size"
        | "sample_size" | "skip" => {
            format!("\"{parameter}\" expects a non-null integer value")
        }
        "columns" => format!("{} columns requires a struct as input", function.name()),
        "types" | "dtypes" | "column_types" => {
            format!("{} \"{parameter}\" requires a struct or list as input", function.name())
        }
        "all_varchar" => format!("{} \"{parameter}\" cannot be NULL", function.name()),
        _ => format!("Cannot use NULL as argument to \"{parameter}\""),
    }
}

/// A file call after constant folding. Repeated SQL options retain their order.
pub type FileSettings = Vec<(&'static str, Value)>;

/// Read patterns without glob expansion, preserving the reader's null and empty-list errors.
///
/// # Errors
/// The argument must be a nonempty path list or a path.
pub fn patterns(value: Value, name: &str) -> Result<Vec<String>> {
    match value {
        Value::Varchar(path) => Ok(vec![path]),
        // DuckDB's own wording, which says list because its other overload takes one.
        Value::Null => Err(Error::parser(format!("{name} cannot take NULL list as parameter"))),
        // An empty list reaches the reader rather than failing to bind, because `[]` carries an
        // element type of the untyped null and a null promotes to VARCHAR, so the call resolves.
        // The pin says this, and it says it as an IO error rather than as a binder one, since
        // the list was a fine list and the objection is that there is no file in it.
        Value::List { values, .. } if values.is_empty() => {
            Err(Error::io(format!("\"{name}\" needs at least one file to read")))
        }
        Value::List { values, .. } => values
            .iter()
            .map(|value| match value {
                Value::Varchar(path) => Ok(path.clone()),
                _ => {
                    Err(Error::parser(format!("{name} reader cannot take NULL input as parameter")))
                }
            })
            .collect(),
        other => Err(Error::internal(format!("a file name bound as VARCHAR arrived as {other}"))),
    }
}

/// File discovery is complete before the catalog checks for an existing Cask mirror.
#[derive(Debug)]
pub struct FileBinding {
    inspector: &'static dyn FormatInspector,
    function: TableFunction,
    named: FileSettings,
    paths: Vec<String>,
    extras: Extras,
    given: Given,
    copy: Option<Vec<Field>>,
}

/// Last occurrence wins for scalar reader flags.
pub(crate) fn enabled(named: &[(&str, Value)], flag: &str) -> bool {
    named
        .iter()
        .rev()
        .find_map(|(key, value)| match value {
            Value::Boolean(on) if *key == flag => Some(*on),
            _ => None,
        })
        .unwrap_or(false)
}

impl FileBinding {
    /// # Errors
    /// Reports invalid reader options, missing files or inconsistent partition layouts.
    pub fn prepare(
        inspector: &'static dyn FormatInspector,
        function: TableFunction,
        argument: Value,
        named: FileSettings,
        copy: Option<Vec<Field>>,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Self> {
        if !function.scans_files() {
            return Err(Error::internal("file binding requires a file reader"));
        }
        let given = if function == TableFunction::ReadCsv {
            inspector.csv_given(&named)?
        } else {
            Given::default()
        };
        if given.fixed && given.types.is_none() && copy.is_none() {
            return Err(Error::binder(
                "read_csv requires columns to be specified through the 'columns' option. Use \
                 read_csv_auto or set read_csv(..., AUTO_DETECT=TRUE) to automatically guess \
                 columns.",
            ));
        }
        let empty_allowed = function.json().is_some() && scan::allows_empty(&named)?;
        let mut paths = Vec::new();
        for pattern in patterns(argument, function.name())? {
            if function == TableFunction::ReadSingleJsonFile {
                if !std::path::Path::new(&pattern).is_file() {
                    return Err(Error::io(format!(
                        "Cannot open file \"{pattern}\": No such file or directory"
                    )));
                }
                paths.push(pattern);
            } else if empty_allowed {
                paths.extend(content_files(&pattern)?);
            } else {
                paths.extend(files(&pattern)?);
            }
        }
        let mut binding =
            Self { inspector, function, named, paths, extras: Extras::default(), given, copy };
        if binding.copy.is_none() && function.json().is_none() {
            binding.set_extras(read)?;
        }
        Ok(binding)
    }

    fn set_extras(&mut self, read: &mut dyn FnMut(&str) -> Result<LogicalType>) -> Result<()> {
        let mut types: Vec<(String, LogicalType)> = Vec::new();
        for (parameter, value) in &self.named {
            let ("hive_types", Value::Struct(fields)) = (*parameter, value) else { continue };
            for (name, written) in fields {
                let Value::Varchar(text) = written else { continue };
                let ty = read(text)?;
                types.retain(|(other, _)| other != name);
                types.push((name.clone(), ty));
            }
        }

        self.extras = self.inspector.extras(&self.named, &self.paths, &types)?;
        self.named.retain(|(name, _)| !matches!(*name, "filename" | "hive_partitioning"));
        if let Some(name) = &self.extras.filename {
            self.named.push(("filename", Value::Varchar(name.clone())));
        }
        if !self.extras.hive.is_empty() {
            self.named.push(("hive_partitioning", Value::Boolean(true)));
        }
        Ok(())
    }

    /// Only a plain Parquet read has the same columns as a persisted mirror.
    #[must_use]
    pub fn mirror_input(&self) -> Option<(&[String], bool)> {
        (self.function == TableFunction::ReadParquet
            && self.extras.is_empty()
            && !enabled(&self.named, FILE_ROW_NUMBER))
        .then(|| (self.paths.as_slice(), enabled(&self.named, "binary_as_string")))
    }

    /// Infer a schema once and hand back the storage and the settings to serialize in a plan.
    /// The optional outline comes from the SQL mirror check.
    ///
    /// # Errors
    /// Propagates format, schema and partition errors.
    pub fn finish(
        mut self,
        outline: Option<Footers>,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<(FileTableStorage, FileSettings)> {
        let mut rows = Stat::Unknown;
        let mut distincts = Vec::new();
        let mut zones = None;
        let mut json = None;
        let inspector = self.inspector;
        let paths = &self.paths;
        let merge = |a: &LogicalType, b: &LogicalType| forced(a, b).unwrap_or(LogicalType::Varchar);
        let mut fields = match self.function {
            TableFunction::ReadCsv => {
                let fields = if let Some(into) = self.copy {
                    let fields = copy_csv(inspector, paths, &self.given, &into, &mut self.named)?;
                    // COPY supplied names and a width after sniffing. Check them against the original options.
                    self.given = inspector.csv_given(&self.named)?;
                    fields
                } else if self.given.union_by_name {
                    union_fields(
                        paths,
                        |path| inspector.csv_file_fields(path, self.given.clone()),
                        merge,
                    )?
                } else {
                    let (fields, main) = inspector.csv_fields(paths, self.given.clone())?;
                    if paths.len() > 1 {
                        self.given.main = Some(paths[main].clone());
                        self.named.push((MAIN_FILE, Value::Varchar(paths[main].clone())));
                    }
                    fields
                };
                if let Some(name) = self.given.force_not_null.iter().find(|name| {
                    *name != "*"
                        && !fields.iter().any(|field| field.name.eq_ignore_ascii_case(name))
                }) {
                    return Err(Error::binder(format!(
                        "\"force_not_null\" expected to find {name}, but it was not found in the table"
                    )));
                }
                fields
            }
            TableFunction::ReadParquet => {
                let footers = match outline {
                    Some(outline) => outline,
                    None => inspector.parquet_footers(paths)?,
                };
                rows = footers.rows;
                zones = footers.zones;
                let mut fields = if enabled(&self.named, "union_by_name") {
                    union_fields(paths, |path| inspector.parquet_file_fields(path), merge)?
                } else {
                    distincts = footers.distincts;
                    footers.fields
                };
                if enabled(&self.named, "binary_as_string") {
                    for field in &mut fields {
                        if field.ty == LogicalType::Blob {
                            field.ty = LogicalType::Varchar;
                        }
                    }
                }
                if enabled(&self.named, FILE_ROW_NUMBER) {
                    if fields.iter().any(|field| field.name == FILE_ROW_NUMBER) {
                        return Err(Error::binder(format!(
                            "Duplicate column name \"{FILE_ROW_NUMBER}\": the file already has a \
                             column of that name, so file_row_number cannot add one"
                        )));
                    }
                    fields.push(Field::required(FILE_ROW_NUMBER.to_owned(), LogicalType::BigInt));
                }
                fields
            }
            _ => {
                let kind =
                    self.function.json().ok_or_else(|| Error::internal("invalid JSON reader"))?;
                if let Some(into) = self.copy {
                    self.named.retain(|(key, _)| *key != "columns");
                    let columns = into
                        .into_iter()
                        .map(|f| (f.name, Value::Varchar(f.ty.to_string())))
                        .collect();
                    self.named.push(("columns", Value::Struct(columns)));
                }
                let options = scan::Options::parse(kind, &self.named, Some(read))?;
                let (fields, settled) = json_schema(inspector, &options, paths)?;
                self.named.push((scan::SETTLED, Value::Varchar(settled.written())));
                json = Some((options, settled));
                fields
            }
        };
        // Hive partition keys replace physical values. Their old statistics no longer apply.
        let replaced = inspector.add_extras(&mut fields, &self.extras)?;
        if !replaced.is_empty() {
            zones = None;
            distincts.retain(|(key, _)| !replaced.contains(key));
        }
        let mut storage = FileTableStorage::resolved(
            inspector,
            self.function,
            self.paths,
            fields,
            &self.named,
            self.given,
            json,
        );
        storage.rows = rows;
        storage.distincts = distincts;
        storage.zones = zones;
        Ok((storage, self.named))
    }
}

// COPY fixes the width and column names, but delimiter and header detection still inspect the file.
fn copy_csv(
    inspector: &dyn FormatInspector,
    paths: &[String],
    given: &Given,
    into: &[Field],
    named: &mut FileSettings,
) -> Result<Vec<Field>> {
    let given = &Given { width: Some(into.len()), ..given.clone() };
    let (sniffed, _) = inspector.csv_fields(paths, given.clone())?;
    // A file with nothing in it is read as no rows whatever the table looks like.
    let empty = || {
        paths.iter().try_fold(true, |all, path| {
            Ok::<_, Error>(all && inspector.csv_file_empty(path, given.clone())?)
        })
    };
    if sniffed.len() != into.len() && !empty()? {
        let set: Vec<String> =
            into.iter().map(|field| format!("'{}' : '{}'", field.name, field.ty)).collect();
        return Err(Error::invalid_input(format!(
            "Error when sniffing file \"{}\".\nIt was not possible to automatically detect the \
                 CSV parsing dialect\n* Columns are set as: \"columns = {{ {}}}\", and they \
                 contain: {} columns. It does not match the number of columns found by the \
                 sniffer: {}. Verify the columns parameter is correctly set.",
            paths.first().map_or("", String::as_str),
            set.join(", "),
            into.len(),
            sniffed.len()
        )));
    }
    let width = i64::try_from(into.len()).unwrap_or(i64::MAX);
    let names: Vec<Value> = into.iter().map(|field| Value::Varchar(field.name.clone())).collect();
    let names = Value::List { element: LogicalType::Varchar, values: names };

    named.push(("names", names));
    named.push((TYPES_SET, Value::BigInt(width)));
    Ok(into.to_vec())
}
