//! Resolve SQL names against metadata and one statement's search path.
use super::{
    Catalog, DEFAULT_CATALOG, DEFAULT_SCHEMA, Entry, Macro, PG_CATALOG, SYSTEM_CATALOG,
    TEMP_CATALOG, UserType, in_the_system_catalog, missing,
};
use crate::{QualifiedName, SearchEntry, SearchPath, same_name};
use brew_common::{Error, Result};

/// Version of both inputs to a cached name lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NameStamp {
    pub metadata: u64,
    pub path: u64,
}

/// A borrowed namespace. Neither the catalog nor the path is changed during resolution.
#[derive(Clone, Copy, Debug)]
pub struct NameResolver<'a> {
    catalog: &'a Catalog,
    path: &'a SearchPath,
}

impl std::ops::Deref for NameResolver<'_> {
    type Target = Catalog;

    fn deref(&self) -> &Catalog {
        self.catalog
    }
}

impl<'a> NameResolver<'a> {
    #[must_use]
    pub fn new(catalog: &'a Catalog, path: &'a SearchPath) -> Self {
        Self { catalog, path }
    }

    /// Resolve against the session snapshot bound at statement entry.
    #[must_use]
    pub fn for_session(catalog: &'a Catalog, session: &'a brew_common::Session) -> Self {
        Self::new(catalog, SearchPath::of(session))
    }

    /// Find the index before applying a schema change.
    pub fn resolve_index(&self, parts: &[&str]) -> Result<Option<QualifiedName>> {
        Ok(self.candidates(parts)?.into_iter().find(|candidate| self.index_in(candidate).is_some()))
    }

    /// Cache identity includes both metadata and the validated search path.
    #[must_use]
    pub fn naming(&self) -> NameStamp {
        NameStamp { metadata: self.catalog.shape(), path: self.path.revision }
    }

    /// Direct inserts also depend on the generation of the target table.
    #[must_use]
    pub fn insert_stamp(&self) -> NameStamp {
        NameStamp { metadata: self.catalog.generation(), path: self.path.revision }
    }

    /// The catalog an unqualified name resolves in, which is the first entry of the search path's
    /// when one is set.
    #[must_use]
    pub fn default_catalog(&self) -> &str {
        match self.path.entries.first() {
            Some(entry) if !entry.catalog.is_empty() => &entry.catalog,
            _ => DEFAULT_CATALOG,
        }
    }

    /// The schema an unqualified name resolves in, which is the first entry of the search path's
    /// when one is set.
    #[must_use]
    pub fn default_schema(&self) -> &str {
        self.path.entries.first().map_or(DEFAULT_SCHEMA, |entry| &entry.schema)
    }

    /// The search path the way `current_setting('search_path')` writes it, empty when none is set.
    #[must_use]
    pub fn search_path(&self) -> String {
        SearchPath::text(&self.path.entries)
    }

    /// The schemas on the search path, which `current_schemas` lists. Only the ones that were set
    /// unless `implicit` is, and then `temp.main` before them and the default database's `main`,
    /// `system.main` and `system.pg_catalog` after them.
    #[must_use]
    pub fn search_schemas(&self, implicit: bool) -> Vec<String> {
        let set = self.path.entries.iter().map(|entry| entry.schema.clone());
        if !implicit {
            return set.collect();
        }
        let mut schemas = vec!["main".to_string()];
        schemas.extend(set);
        schemas.extend(["main", "main", "pg_catalog"].map(String::from));
        schemas
    }

    /// The whole search path as pairs of a database and a schema, in the order the pin walks it:
    /// `temp.main`, the entries that were set, then `main` with no database, `system.main` and
    /// `system.pg_catalog`. An entry written without a database has an empty one, and so does the
    /// implicit `main`, which is how the pin holds them and what `in_search_path` compares.
    #[must_use]
    pub fn search_pairs(&self) -> Vec<(String, String)> {
        let mut pairs = vec![("temp".to_string(), "main".to_string())];
        pairs.extend(
            self.path.entries.iter().map(|entry| (entry.catalog.clone(), entry.schema.clone())),
        );
        pairs.push((String::new(), "main".to_string()));
        pairs.push(("system".to_string(), "main".to_string()));
        pairs.push(("system".to_string(), "pg_catalog".to_string()));
        pairs
    }

    /// Takes a `SET schema`, when `one` is set, or a `SET search_path`, with the pin's checks: each
    /// entry has to name a schema that is there, or for a lone name a database, which stands for
    /// its `main`. A lone schema is taken to be in the database the path already starts in.
    ///
    /// # Errors
    ///
    /// For text the path cannot be read out of, for an entry that names nothing, and for a
    /// `SET schema` into `temp` or `system`.
    pub fn validate_path(&self, text: &str, one: bool) -> Result<Vec<SearchEntry>> {
        let set = if one { "SET schema" } else { "SET search_path" };
        let mut entries = if one {
            vec![crate::search::parse_one(text)?]
        } else {
            crate::search::parse_list(text)?
        };
        let first =
            self.path.entries.first().map(|entry| entry.catalog.clone()).unwrap_or_default();
        for entry in &mut entries {
            let catalog =
                if entry.catalog.is_empty() { self.default_catalog() } else { &entry.catalog };
            if let Ok(schema) = self.catalog.schema(catalog, &entry.schema) {
                entry.schema = schema.name.clone();
                if entry.catalog.is_empty() {
                    entry.catalog.clone_from(&first);
                }
                continue;
            }
            if entry.catalog.is_empty()
                && let Ok(database) = self.database(&entry.schema)
                && let Some(main) = database.schemas.first()
            {
                entry.catalog = database.name.clone();
                entry.schema = main.name.clone();
                continue;
            }
            // A schema only `system` has, which is `pg_catalog` or `information_schema`, is taken
            // as written, case and all, and points nowhere new: a bare name is still found in
            // `system` after the path, and one created there is refused, as on the pin.
            if entry.catalog.is_empty()
                && self.catalog.schema(SYSTEM_CATALOG, &entry.schema).is_ok()
            {
                continue;
            }
            return Err(Error::catalog(format!(
                "{set}: No catalog + schema named \"{}\" found.",
                entry.text()
            )));
        }
        if one
            && let Some(entry) = entries.first()
            && (same_name(&entry.catalog, TEMP_CATALOG)
                || same_name(&entry.catalog, SYSTEM_CATALOG))
        {
            return Err(Error::catalog(format!(
                "{set} cannot be set to internal schema \"{}\"",
                entry.catalog
            )));
        }
        Ok(entries)
    }

    /// Where a search path entry points, with the default database filled in.
    fn searched(&self, entry: &SearchEntry) -> (String, String) {
        let catalog = if entry.catalog.is_empty() {
            DEFAULT_CATALOG.to_string()
        } else {
            entry.catalog.clone()
        };
        (catalog, entry.schema.clone())
    }

    /// The database and the schema a written schema name means, for `CREATE SCHEMA` and `DROP
    /// SCHEMA`.
    ///
    /// One part is a schema in the default database and two are a database and a schema in it. The
    /// pin blames the first part that is not an attached database when that reading fails, which
    /// for three parts is the middle one once the first is a database.
    ///
    /// # Errors
    ///
    /// If a part that has to be a database is not one.
    pub fn schema_name(&self, parts: &[&str]) -> Result<(String, String)> {
        let not_one = |part: &str| Error::catalog(format!("\"{part}\" is not a catalog or schema"));
        match parts {
            [schema] => Ok((self.default_catalog().to_string(), (*schema).to_string())),
            [catalog, schema] => match self.database(catalog) {
                Ok(database) => Ok((database.name.clone(), (*schema).to_string())),
                Err(_) => Err(not_one(catalog)),
            },
            [catalog, middle, ..] if self.database(catalog).is_ok() => Err(not_one(middle)),
            [first, ..] => Err(not_one(first)),
            [] => Err(Error::internal("a schema name with no parts")),
        }
    }

    /// Turns the parts of a written name into the full name of a sequence that exists, reading it
    /// the way a table name is read and the temporary schema first.
    ///
    /// # Errors
    ///
    /// If the name has more than three parts or no sequence has it.
    pub fn resolve_sequence(&self, parts: &[&str]) -> Result<QualifiedName> {
        if parts.len() > 3 {
            return Err(Error::catalog(format!(
                "Sequence with name \"{}\" does not exist because schema \"{}\" does not exist.",
                parts.join("."),
                parts[..parts.len() - 1].join(".")
            )));
        }
        for candidate in self.candidates(parts)? {
            if let Ok(schema) = self.catalog.schema(&candidate.catalog, &candidate.schema)
                && let Some(held) = schema
                    .sequences
                    .iter()
                    .find(|held| same_name(&held.name.table, &candidate.table))
            {
                return Ok(held.name.clone());
            }
        }
        Err(Error::catalog(format!(
            "Sequence with name {} does not exist!",
            parts.last().copied().unwrap_or_default()
        )))
    }

    /// The made type a written name stands for, read the way a table name is read and the
    /// temporary schema first, and `None` when there is none.
    #[must_use]
    pub fn resolve_type(&self, parts: &[&str]) -> Option<&'a UserType> {
        if parts.is_empty() || parts.len() > 3 {
            return None;
        }
        for candidate in self.candidates(parts).ok()? {
            if let Ok(schema) = self.catalog.schema(&candidate.catalog, &candidate.schema) {
                let found =
                    schema.types.iter().find(|held| same_name(&held.name.table, &candidate.table));
                if found.is_some() {
                    return found;
                }
            }
        }
        None
    }

    /// The macro a written name calls, read the way a table name is read with the temporary schema
    /// first. `table` says which kind, and `None` takes either, the scalar one first.
    #[must_use]
    pub fn resolve_macro(&self, parts: &[&str], table: Option<bool>) -> Option<&'a Macro> {
        let candidates = self.candidates(parts).ok()?;
        candidates.iter().find_map(|candidate| self.catalog.find_macro(candidate, table))
    }

    /// Turns the parts of a written name into the full name of a table or a view that exists.
    ///
    /// One part is a table in the default schema. Three parts are a catalog, a schema and a table.
    /// Two parts are the interesting case: they are a schema and a table if the first part names a
    /// schema in the default catalog, and a catalog and a table otherwise, which is the order
    /// DuckDB tries them in and matters for `information_schema.tables` and for `memory.hits`
    /// meaning what they each look like they mean.
    ///
    /// The name that comes back is the one the object was created with rather than the one that was
    /// written, so a plan built from it prints the spelling a person would recognise.
    ///
    /// # Errors
    ///
    /// If the name has no parts or more than three, or if it does not resolve to either.
    pub fn resolve(&self, parts: &[&str]) -> Result<QualifiedName> {
        self.resolve_as(parts, Entry::Table)
    }

    /// The same as [`Catalog::resolve`], except that a name which is not there is reported as a
    /// missing `wanted` rather than as a missing table.
    ///
    /// A statement that says which of the two it meant gets to say it in the complaint, so `DROP
    /// VIEW gone` is a missing view and `DROP TABLE gone` is a missing table over the same absent
    /// name. A statement that does not say, such as a read, is resolving a table as far as the
    /// message is concerned, which is why plain `resolve` passes [`Entry::Table`].
    ///
    /// # Errors
    ///
    /// If the name has no parts or more than three, or if it does not resolve to either.
    pub fn resolve_as(&self, parts: &[&str], wanted: Entry) -> Result<QualifiedName> {
        let candidates = self.candidates(parts)?;
        let mut first_error = None;
        for candidate in &candidates {
            let held = match self.catalog.schema(&candidate.catalog, &candidate.schema) {
                Ok(schema) => schema.kind(&candidate.table),
                // The first reading is the preferred one, so its complaint is the one that names
                // the piece the writer most likely meant and got wrong. A read of a table in a
                // schema that is not there says both, the way the pin does.
                Err(error) => {
                    let error = if wanted == Entry::Table
                        && self.database(&candidate.catalog).is_ok()
                    {
                        Error::catalog(format!(
                            "Table with name \"{}.{}\" does not exist because schema \"{}\" does \
                             not exist.",
                            candidate.schema, candidate.table, candidate.schema
                        ))
                    } else {
                        error
                    };
                    first_error = first_error.or(Some(error));
                    continue;
                }
            };
            match held {
                Some(Entry::Table) => return Ok(self.table(candidate)?.name().clone()),
                Some(Entry::View) => return Ok(self.view(candidate)?.name().clone()),
                None => {
                    first_error = first_error.or_else(|| Some(missing(wanted, &candidate.table)));
                }
            }
        }
        Err(first_error.unwrap_or_else(|| missing(wanted, &parts.join("."))))
    }

    /// The full name a `CREATE` of this written name would make, without requiring it to exist.
    ///
    /// # Errors
    ///
    /// If the name has no parts or more than three, or if the schema it names is missing.
    pub fn resolve_for_create(&self, parts: &[&str]) -> Result<QualifiedName> {
        let candidates = self.written(parts)?;
        let mut first_error = None;
        for candidate in &candidates {
            match self.catalog.schema(&candidate.catalog, &candidate.schema) {
                Ok(_) if same_name(&candidate.catalog, TEMP_CATALOG) => {
                    // A create that names `temp` out loud is a create of a temporary table written
                    // the long way, and upstream refuses it from the parser rather than making one.
                    return Err(Error::parser(format!(
                        "Only TEMPORARY table names can use the \"{TEMP_CATALOG}\" catalog"
                    )));
                }
                Ok(_) if self.database(&candidate.catalog)?.internal => {
                    return Err(in_the_system_catalog());
                }
                Ok(_) => return Ok(candidate.clone()),
                Err(error) => first_error = first_error.or(Some(error)),
            }
        }
        Err(first_error.unwrap_or_else(|| {
            Error::catalog(format!("Schema with name {} does not exist!", parts.join(".")))
        }))
    }

    /// The readings of a written name, best first.
    ///
    /// The tail of both lists is the search path, which is the reason `information_schema.tables`
    /// and a bare `duckdb_views` find anything at all: neither is in the database a session creates
    /// in, and a name that is not found where it was written is looked for in `system` before it is
    /// reported missing. Upstream's path is `temp.main`, the current database's `main`, `system.main`
    /// and `system.pg_catalog`, which `current_schemas(true)` prints.
    ///
    /// `temp.main` comes first, which is what makes a temporary table shadow a stored one of the
    /// same name. Both exist at once and a bare name finds the temporary one, so `CREATE TABLE t`
    /// after `CREATE TEMPORARY TABLE t` makes a second table rather than complaining, and the
    /// `SELECT` that follows reads the temporary one. The catalog a bare `CREATE` writes into is
    /// still the default one, so the two directions genuinely differ and the pin differs the same
    /// way.
    pub(super) fn candidates(&self, parts: &[&str]) -> Result<Vec<QualifiedName>> {
        let mut readings = self.written(parts)?;
        // Only a name that did not say which database it meant can land in `temp`, so a one part
        // name gets the temporary schema in front and a two part name gets it as another schema to
        // try. A three part name said the database out loud and is left alone.
        match parts {
            [table] => readings.insert(0, QualifiedName::new(TEMP_CATALOG, DEFAULT_SCHEMA, *table)),
            [first, table] => readings.insert(0, QualifiedName::new(TEMP_CATALOG, *first, *table)),
            _ => {}
        }
        Ok(readings)
    }

    /// The readings of a written name with the temporary schema left out, which is what a `CREATE`
    /// wants.
    ///
    /// A bare `CREATE TABLE t` writes into the default database even when a temporary `t` is in
    /// scope, so the list a create resolves against is the one that existed before `temp` held
    /// anything. `CREATE TEMPORARY` does not come through here at all; it has
    /// [`Catalog::resolve_for_create_temporary`].
    fn written(&self, parts: &[&str]) -> Result<Vec<QualifiedName>> {
        match parts {
            [table] => {
                // The pin's order: the path, then the default database's `main`, then the two
                // schemas of `system`.
                let mut readings: Vec<QualifiedName> = self
                    .path
                    .entries
                    .iter()
                    .map(|entry| {
                        let (catalog, schema) = self.searched(entry);
                        QualifiedName::new(catalog, schema, *table)
                    })
                    .collect();
                readings.push(QualifiedName::new(DEFAULT_CATALOG, DEFAULT_SCHEMA, *table));
                readings.push(QualifiedName::new(SYSTEM_CATALOG, DEFAULT_SCHEMA, *table));
                readings.push(QualifiedName::new(SYSTEM_CATALOG, PG_CATALOG, *table));
                Ok(readings)
            }
            [first, table] => {
                // A database named on its own is read in the schema the path has for it, and in
                // its `main` when the path has none.
                let schema = self
                    .path
                    .entries
                    .iter()
                    .find(|entry| same_name(&self.searched(entry).0, first))
                    .map_or(DEFAULT_SCHEMA, |entry| entry.schema.as_str());
                let mut readings = vec![QualifiedName::new(self.default_catalog(), *first, *table)];
                if !same_name(self.default_catalog(), DEFAULT_CATALOG) {
                    readings.push(QualifiedName::new(DEFAULT_CATALOG, *first, *table));
                }
                readings.push(QualifiedName::new(*first, schema, *table));
                readings.push(QualifiedName::new(SYSTEM_CATALOG, *first, *table));
                Ok(readings)
            }
            [catalog, schema, table] => Ok(vec![QualifiedName::new(*catalog, *schema, *table)]),
            _ => Err(Error::catalog(format!(
                "a name of {} parts, and a table name has one, two or three",
                parts.len()
            ))),
        }
    }
}
