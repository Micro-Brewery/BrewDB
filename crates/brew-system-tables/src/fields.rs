use brew_common::{Field, LogicalType};

/// The columns `brew_device_card()` produces, one row per sync call the platform has.
///
/// The first row is the call `commit_sync = full` uses, and the columns after `plausible` are about
/// the device rather than the call, so they repeat on every row. One row per call rather than one
/// row with a column per call, because which calls there are depends on the platform and a column
/// that is null on every Linux machine is a column nobody can write a query against. The latencies
/// are microseconds as doubles, because that is the unit the spec states them in and a p50 of 24 µs
/// and one of 3,347 µs should both read as what they are.
#[must_use]
pub fn device_card_fields() -> Vec<Field> {
    vec![
        Field::new("path", LogicalType::Varchar),
        Field::new("device", LogicalType::Varchar),
        Field::new("filesystem", LogicalType::Varchar),
        Field::new("sync_call", LogicalType::Varchar),
        Field::new("chosen", LogicalType::Boolean),
        Field::new("p50_4k_us", LogicalType::Double),
        Field::new("p99_4k_us", LogicalType::Double),
        Field::new("p50_64k_us", LogicalType::Double),
        Field::new("p99_64k_us", LogicalType::Double),
        Field::new("plausible", LogicalType::Boolean),
        Field::new("write_mib_s", LogicalType::Double),
        Field::new("syncs_1", LogicalType::BigInt),
        Field::new("syncs_2", LogicalType::BigInt),
        Field::new("syncs_4", LogicalType::BigInt),
        Field::new("syncs_8", LogicalType::BigInt),
        Field::new("scaling", LogicalType::Double),
        Field::new("plp", LogicalType::Varchar),
        Field::new("memory_backed", LogicalType::Boolean),
        Field::new("lanes", LogicalType::Integer),
        Field::new("iterations", LogicalType::Integer),
    ]
}

/// The columns `pragma_table_info()` produces, which is SQLite's six.
///
/// DuckDB answers to this because SQLite did, and the six are SQLite's names, its order and its
/// types right down to `cid` being a 32 bit integer where everything else in these tables is a
/// bigint. The one departure from SQLite is that `notnull` and `pk` are booleans rather than the
/// zero or one SQLite prints, which was measured rather than assumed.
///
/// `dflt_value` and `pk` are null and false on everything brew can declare, because `DEFAULT`,
/// `PRIMARY KEY` and `UNIQUE` are all refused by `CREATE TABLE` today. They are here rather than
/// left out because the width of a result is part of the result. `DESCRIBE` says the same three
/// nothings in its own three columns and for the same reason.
#[must_use]
pub fn table_info_fields() -> Vec<Field> {
    vec![
        Field::new("cid", LogicalType::Integer),
        Field::new("name", LogicalType::Varchar),
        Field::new("type", LogicalType::Varchar),
        Field::new("notnull", LogicalType::Boolean),
        Field::new("dflt_value", LogicalType::Varchar),
        Field::new("pk", LogicalType::Boolean),
    ]
}

/// The columns `DESCRIBE` answers with, which is what `pragma_show()` produces too.
///
/// One list rather than two because the two really are the same six columns: `pragma_show('t')` and
/// `DESCRIBE t` return the same rows on the pin, which is what you would expect of a pragma that
/// exists so a client can write the describe as a function call and select from it.
#[must_use]
pub fn describe_fields() -> Vec<Field> {
    ["column_name", "column_type", "null", "key", "default", "extra"]
        .iter()
        .map(|name| Field::new(*name, LogicalType::Varchar))
        .collect()
}

/// The columns `pragma_storage_info()` produces, which is DuckDB's sixteen.
///
/// The names, the order and the types are the pin's, measured against 1.5.5 rather than read off
/// the documentation, down to `additional_block_ids` being a list of bigints on a table that has
/// nothing to put in it.
///
/// What each one means here is the interesting part, because the words are DuckDB's and the
/// storage is ours. A row group is a stripe and a segment is a part, which is the same split under
/// both names: the unit a file is written in and the unit a scan reads. `compression` is what the
/// encoder chose for that part, spelled the way `brew-encoding` spells a cascade, so it reads
/// `DICT(PACKED, PACKED)` rather than one of DuckDB's single words. `block_id` is where in the file
/// the column page holding the part starts, because a page is what a read actually moves, and
/// `block_offset` is where the part sits inside it. `segment_info` carries the stored size of the
/// part, which is the one number in the row nothing else says.
///
/// `has_updates` is false and `persistent` is true on everything, and both will mean something the
/// day a Cask table has a delta region to report. They are here rather than left out because the
/// width of a result is part of the result.
#[must_use]
pub fn storage_info_fields() -> Vec<Field> {
    vec![
        Field::new("row_group_id", LogicalType::BigInt),
        Field::new("column_name", LogicalType::Varchar),
        Field::new("column_id", LogicalType::BigInt),
        Field::new("column_path", LogicalType::Varchar),
        Field::new("segment_id", LogicalType::BigInt),
        Field::new("segment_type", LogicalType::Varchar),
        Field::new("start", LogicalType::BigInt),
        Field::new("count", LogicalType::BigInt),
        Field::new("compression", LogicalType::Varchar),
        Field::new("stats", LogicalType::Varchar),
        Field::new("has_updates", LogicalType::Boolean),
        Field::new("persistent", LogicalType::Boolean),
        Field::new("block_id", LogicalType::BigInt),
        Field::new("block_offset", LogicalType::BigInt),
        Field::new("segment_info", LogicalType::Varchar),
        Field::new("additional_block_ids", LogicalType::list(LogicalType::BigInt)),
    ]
}

/// The columns `pragma_version()` produces.
///
/// Three columns rather than one, because a build has three things worth asking about: which release
/// it is, which source it was made from and what that release is called. brew answers all three
/// about itself rather than reporting a DuckDB version, for the reason `crate` level compatibility
/// does not extend to lying about which engine is running. `crates/brew-system-tables/src/engine_info.rs` is
/// where the three values are decided and it argues the case there.
#[must_use]
pub fn version_fields() -> Vec<Field> {
    ["library_version", "source_id", "codename"]
        .iter()
        .map(|name| Field::new(*name, LogicalType::Varchar))
        .collect()
}

/// The column `pragma_platform()` produces, which is the name a build is published under.
#[must_use]
pub fn platform_fields() -> Vec<Field> {
    vec![Field::new("platform", LogicalType::Varchar)]
}

/// The column `pragma_user_agent()` produces, which is the line a client sends to say who it is.
#[must_use]
pub fn user_agent_fields() -> Vec<Field> {
    vec![Field::new("user_agent", LogicalType::Varchar)]
}

/// The columns `pragma_database_size()` produces, one row per attached database.
///
/// Three of the nine are a size written for a person to read rather than a number, which is DuckDB's
/// choice and not a helpful one for a client doing arithmetic, but the width and the types of a
/// result are part of the result. The four block columns are the ones that mean something only once
/// there is a file underneath, so they are the ones brew answers zero to and says why.
#[must_use]
pub fn database_size_fields() -> Vec<Field> {
    vec![
        Field::new("database_name", LogicalType::Varchar),
        Field::new("database_size", LogicalType::Varchar),
        Field::new("block_size", LogicalType::BigInt),
        Field::new("total_blocks", LogicalType::BigInt),
        Field::new("used_blocks", LogicalType::BigInt),
        Field::new("free_blocks", LogicalType::BigInt),
        Field::new("wal_size", LogicalType::Varchar),
        Field::new("memory_usage", LogicalType::Varchar),
        Field::new("memory_limit", LogicalType::Varchar),
    ]
}

/// The columns `brew_strategies()` produces.
///
/// Named here rather than in the executor because the binder resolves the call and the executor
/// fills it, and a table whose two halves disagree about its own columns is a bug that shows up as
/// a wrong answer rather than as a compile error.
///
/// Nine columns and every one of them earns its place at a seam that has no implementations yet,
/// which is twenty six of the twenty seven today. `seam`, `milestone` and `seam_description` say
/// what the seam is and which milestone owes it its first two implementations, and they are filled
/// whether or not anything is registered. The other six describe an implementation and are null
/// when there is none, which is how the table says that a seam is planned rather than built without
/// anybody having to read a design document to find out.
#[must_use]
pub fn strategy_fields() -> Vec<Field> {
    vec![
        Field::new("seam", LogicalType::Varchar),
        Field::new("milestone", LogicalType::Varchar),
        Field::new("seam_description", LogicalType::Varchar),
        Field::new("implementation", LogicalType::Varchar),
        Field::new("implementation_description", LogicalType::Varchar),
        Field::new("provenance", LogicalType::Varchar),
        Field::new("determinism", LogicalType::Varchar),
        Field::new("is_reference", LogicalType::Boolean),
        Field::new("is_default", LogicalType::Boolean),
    ]
}

/// The columns `brew_statement_metrics()` produces.
///
/// One row per statement the process kept, oldest first, which is the last sixty four to finish.
/// `id` is the number the process gave the statement as it finished and `sql` is its text, cut at
/// four kilobytes. Every other column is wall nanoseconds.
///
/// The four frontend phases are milestone C0's: `parse_ns`, `bind_ns`, `rewrite_ns`, which is the
/// optimizer passes in front of join ordering, and `optimize_ns`, which is the rest of the
/// optimizer. They do not overlap and `frontend_ns` is the four added up. `physical_ns` is building
/// the operator tree, or on the compiled engine generating and compiling its code, which
/// `codegen_ns` repeats so that the compile time of a query stands out, zero on the vectorized engine.
/// `lower_ns`, `qir_ns` and `backend_ns` split `codegen_ns` into the compiled engine's physical
/// plan, generating QIR and the backend, and `qir_insts` and `code_bytes` are how much QIR and
/// machine code it made.
/// `execute_ns` is running it and `total_ns` is the whole statement. A statement that did not
/// run a plan, `CREATE TABLE` or `SET`, has its parse, bind and total and
/// zero for the rest. `cpu_ns` is the CPU time of every thread the plan ran on.
///
/// The last eight are the execution split by kind of work, which is the operators' own time summed
/// over threads: `scan_ns` is reading and decoding, `filter_ns` deciding which rows a predicate
/// keeps, `build_ns` keeping a join's side and building its table, `probe_ns` looking rows up in
/// it, `aggregate_ns` grouping, `strings_ns` expression steps on strings, `materialize_ns` copying
/// rows into new chunks, and `other_ns` the rest.
#[must_use]
pub fn statement_metric_fields() -> Vec<Field> {
    vec![
        Field::new("id", LogicalType::BigInt),
        Field::new("sql", LogicalType::Varchar),
        Field::new("parse_ns", LogicalType::BigInt),
        Field::new("bind_ns", LogicalType::BigInt),
        Field::new("rewrite_ns", LogicalType::BigInt),
        Field::new("optimize_ns", LogicalType::BigInt),
        Field::new("frontend_ns", LogicalType::BigInt),
        Field::new("physical_ns", LogicalType::BigInt),
        Field::new("codegen_ns", LogicalType::BigInt),
        Field::new("lower_ns", LogicalType::BigInt),
        Field::new("qir_ns", LogicalType::BigInt),
        Field::new("backend_ns", LogicalType::BigInt),
        Field::new("qir_insts", LogicalType::BigInt),
        Field::new("code_bytes", LogicalType::BigInt),
        Field::new("execute_ns", LogicalType::BigInt),
        Field::new("total_ns", LogicalType::BigInt),
        Field::new("cpu_ns", LogicalType::BigInt),
        Field::new("scan_ns", LogicalType::BigInt),
        Field::new("filter_ns", LogicalType::BigInt),
        Field::new("build_ns", LogicalType::BigInt),
        Field::new("probe_ns", LogicalType::BigInt),
        Field::new("aggregate_ns", LogicalType::BigInt),
        Field::new("strings_ns", LogicalType::BigInt),
        Field::new("materialize_ns", LogicalType::BigInt),
        Field::new("other_ns", LogicalType::BigInt),
    ]
}

/// The columns `brew_codec_metrics()` produces.
///
/// One row per codec of the integer and string cascades, and one `(choosing)` row per family for
/// the time spent deciding what to offer. Only the top level of a cascade is counted, so a codec's
/// `time_ms` is everything its offers cost with what they cascaded into, and a family's rows add up
/// to its encode time. `share` is a row's part of its family's time and `kept_share` is the part of
/// its offers that were written, both between 0 and 1, and null where there is nothing to divide.
/// The counts are for the whole process since it started.
#[must_use]
pub fn codec_metric_fields() -> Vec<Field> {
    vec![
        Field::new("family", LogicalType::Varchar),
        Field::new("codec", LogicalType::Varchar),
        Field::new("offers", LogicalType::BigInt),
        Field::new("kept", LogicalType::BigInt),
        Field::new("kept_share", LogicalType::Double),
        Field::new("time_ms", LogicalType::Double),
        Field::new("share", LogicalType::Double),
    ]
}

/// The columns `brew_write_metrics()` produces.
///
/// One row per stage that ran in each of the loads the process has kept, and one `total` row per
/// load, which is section 16.2 of `engine-v4/16-measurement.md`. `load` is the number the process
/// gave the load, so the rows of one load group together and a later load has a larger number.
/// Wall time in a stage row is summed over the workers that ran it, which is what makes it
/// comparable with CPU time, and the `total` row's wall time is how long the statement took.
///
/// `waits` and `wait_ms` are the time a stage spent on something other than its own work. For
/// write it is instances queued on the writer's lock, and for publish it is the syncs.
///
/// `accounted_peak` and `peak_rss` are the two peaks section 16.4 asks a load to report, in bytes,
/// and only the `total` row has them since memory is not charged by stage. The first is the most
/// the load's holders said they held at once and the second is the process's peak resident set,
/// null where the kernel does not report one.
#[must_use]
pub fn write_metric_fields() -> Vec<Field> {
    vec![
        Field::new("load", LogicalType::BigInt),
        Field::new("target", LogicalType::Varchar),
        Field::new("stage", LogicalType::Varchar),
        Field::new("wall_ms", LogicalType::Double),
        Field::new("cpu_ms", LogicalType::Double),
        Field::new("bytes_in", LogicalType::BigInt),
        Field::new("bytes_out", LogicalType::BigInt),
        Field::new("rows", LogicalType::BigInt),
        Field::new("waits", LogicalType::BigInt),
        Field::new("wait_ms", LogicalType::Double),
        Field::new("finished", LogicalType::Boolean),
        Field::new("accounted_peak", LogicalType::BigInt),
        Field::new("peak_rss", LogicalType::BigInt),
    ]
}

/// The columns `brew_links()` produces.
///
/// Section 2.6 of docs/specs/graph/02-the-data-model.md asks this table for what was declared, what was
/// verified, and what is physically there, and the three are separate columns because they are
/// separate claims. `cardinality` is what the build observed and not what a declaration asserted:
/// section 2.3 says a declared relationship whose parent side turns out not to be unique is
/// reported `unverified` and gets no structure, so a reader who sees `unverified` here is being told
/// why the join they expected to be fast is not.
///
/// `key_map_bytes` is filled whether or not the map was kept, which is the whole point of section
/// 3.7's budget record: a relationship that did not fit is a number rather than a silence, so
/// raising `graph_budget` is a decision somebody can make from what this says.
///
/// The link columns are what milestone G2 fills. They are here and null rather than absent for the
/// reason `brew_strategies()` lists a seam with no implementations: a structure that is planned and
/// not built is a commitment, and a table that showed only what exists would make the layer look
/// finished.
///
/// The five degree columns are section 7.2 and 7.4 of docs/specs/stats/07-graph-statistics.md, and they
/// are five rather than a histogram because a histogram in a cell is something nobody reads. They
/// are the numbers a reader acts on: the mean says how far a traversal expands, the maximum and the
/// ninety ninth percentile together say whether that expansion is even, and `gather_locality` says
/// whether following the link touches cache or memory. `degree_p99` is a bucket's upper bound
/// rather than an exact percentile, which is what a log bucketed histogram holds.
///
/// `parent_unique` and `child_total` are section 7.3's two certificates, which are what license
/// join elimination, outer to inner and semi join removal. They are null rather than false when
/// nothing was measured, because an unproven certificate and a disproven one lead a planner to the
/// same place by different roads and only one of them is a fact about the data.
#[must_use]
pub fn link_fields() -> Vec<Field> {
    vec![
        Field::new("name", LogicalType::Varchar),
        Field::new("child_table", LogicalType::Varchar),
        Field::new("child_key", LogicalType::Varchar),
        Field::new("parent_table", LogicalType::Varchar),
        Field::new("parent_key", LogicalType::Varchar),
        Field::new("cardinality", LogicalType::Varchar),
        Field::new("key_map", LogicalType::Varchar),
        Field::new("key_map_bytes", LogicalType::BigInt),
        Field::new("link", LogicalType::Varchar),
        Field::new("link_bytes", LogicalType::BigInt),
        Field::new("degree_mean", LogicalType::Double),
        Field::new("degree_max", LogicalType::BigInt),
        Field::new("degree_p99", LogicalType::BigInt),
        Field::new("gather_locality", LogicalType::Double),
        Field::new("parent_unique", LogicalType::Boolean),
        Field::new("child_total", LogicalType::Boolean),
        Field::new("note", LogicalType::Varchar),
    ]
}

/// The columns `duckdb_keywords()` produces, which is DuckDB's two.
#[must_use]
pub fn keyword_fields() -> Vec<Field> {
    vec![
        Field::new("keyword_name", LogicalType::Varchar),
        Field::new("keyword_category", LogicalType::Varchar),
    ]
}

/// The columns `duckdb_extensions()` produces, which is DuckDB's ten in its order.
///
/// `aliases` is the one list column in any of these tables. It is the other names an extension
/// answers to, so `httpfs` carries `[http, https, s3]` and most of them carry an empty list, and an
/// empty list is not a null: the pin returns `[]` on every row that has no alias.
#[must_use]
pub fn extension_fields() -> Vec<Field> {
    vec![
        Field::new("extension_name", LogicalType::Varchar),
        Field::new("loaded", LogicalType::Boolean),
        Field::new("installed", LogicalType::Boolean),
        Field::new("install_path", LogicalType::Varchar),
        Field::new("description", LogicalType::Varchar),
        Field::new("aliases", LogicalType::list(LogicalType::Varchar)),
        Field::new("extension_version", LogicalType::Varchar),
        Field::new("install_mode", LogicalType::Varchar),
        Field::new("installed_from", LogicalType::Varchar),
        Field::new("signature_key_fingerprint", LogicalType::Varchar),
    ]
}

/// The columns `duckdb_optimizers()` produces, which is DuckDB's one.
#[must_use]
pub fn optimizer_fields() -> Vec<Field> {
    vec![Field::new("name", LogicalType::Varchar)]
}

/// The column `duckdb_dialects()` produces.
#[must_use]
pub fn dialect_fields() -> Vec<Field> {
    vec![Field::new("dialect_name", LogicalType::Varchar)]
}

/// The columns `duckdb_grammar_extensions()` produces.
#[must_use]
pub fn grammar_extension_fields() -> Vec<Field> {
    vec![Field::new("name", LogicalType::Varchar), Field::new("description", LogicalType::Varchar)]
}

/// The columns `duckdb_variables()` produces, which are the pin's three. The value is its text,
/// the way the pin prints it there.
#[must_use]
pub fn variable_fields() -> Vec<Field> {
    vec![
        Field::new("name", LogicalType::Varchar),
        Field::new("value", LogicalType::Varchar),
        Field::new("type", LogicalType::Varchar),
    ]
}

/// The columns `duckdb_prepared_statements()` produces, which are the pin's four. Each type is
/// written out as text, and a list is null where the pin has nothing to say, see
/// `brew_common::PreparedStatement`.
#[must_use]
pub fn prepared_statement_fields() -> Vec<Field> {
    let names = LogicalType::list(LogicalType::Varchar);
    vec![
        Field::new("name", LogicalType::Varchar),
        Field::new("statement", LogicalType::Varchar),
        Field::new("parameter_types", names.clone()),
        Field::new("result_types", names),
    ]
}

/// The four categories DuckDB sorts a keyword into.
///
/// The vendored grammar does not carry these. It carries five keyword rules, `reserved_keyword`,
/// `unreserved_keyword`, `column_name_keyword`, `func_name_keyword` and `type_name_keyword`, and
/// `brew_common::generated::keywords::KEYWORDS` is a mask over those five because they are not disjoint. DuckDB's table
/// reports PostgreSQL's four categories instead, where `type_function` is the one category that the
/// grammar spells as two rules, because a word usable as a type name is usable as a function name.
///
/// So a word can produce two rows, and six of them do: `columns`, `generated`, `map`, `struct`,
/// `try_cast` and `tuple` are each in the column name class and in the type function class. That is
/// why the pinned binary returns 505 rows over 499 distinct words, and a table that deduplicated
/// them would be 499 rows and wrong.
///
/// A word whose mask is zero is in no class at all. The grammar spells fifteen words directly in
/// some rule, `ascending` and `variant` among them, which makes them matchable as literals and
/// keywords nowhere, and the pinned binary leaves all fifteen out of this table.
#[must_use]
pub fn keyword_categories(classes: u8) -> Vec<&'static str> {
    use brew_common::generated::keywords::{
        COLUMN_NAME, FUNC_NAME, RESERVED, TYPE_NAME, UNRESERVED,
    };
    let mut out = Vec::new();
    if classes & RESERVED != 0 {
        out.push("reserved");
    }
    if classes & UNRESERVED != 0 {
        out.push("unreserved");
    }
    if classes & COLUMN_NAME != 0 {
        out.push("column_name");
    }
    if classes & (FUNC_NAME | TYPE_NAME) != 0 {
        out.push("type_function");
    }
    out
}
