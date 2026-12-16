//! The search path, which is where a name written without a database or a schema is looked for and
//! where a `CREATE` of one goes.
//!
//! `SET schema`, `SET search_path` and `USE` all write it, and each entry is a schema with the
//! database it is in when that was written. An entry with no database is in the default one. The
//! text is read the way the pin reads it, so a dot splits a database from a schema, a comma splits
//! one entry from the next, and double quotes keep either as part of a name.

use crate::{DEFAULT_CATALOG, DEFAULT_SCHEMA};
use brew_common::config::{ConfigKey, RegistryBuilder, Scope, text_of};
use brew_common::{Error, Result, Session};

pub const SEARCH_PATH: ConfigKey<SearchPath> = ConfigKey::new("search_path");

/// A parsed path is shared by every statement inheriting this configuration value.
#[derive(Debug)]
pub struct SearchPath {
    pub(crate) entries: Vec<SearchEntry>,
    pub(crate) revision: u64,
}

pub static EMPTY_PATH: SearchPath = SearchPath::EMPTY;

impl SearchPath {
    /// The catalog an unqualified name resolves in, which is the first entry of the search path's
    /// when one is set.
    #[must_use]
    pub fn default_catalog(&self) -> &str {
        self.entries.first().map_or(DEFAULT_CATALOG, SearchEntry::database)
    }

    /// The schema an unqualified name resolves in, which is the first entry of the search path's
    /// when one is set.
    #[must_use]
    pub fn default_schema(&self) -> &str {
        self.entries.first().map_or(DEFAULT_SCHEMA, |entry| &entry.schema)
    }

    /// The search path the way `current_setting('search_path')` writes it, empty when none is set.
    #[must_use]
    pub fn setting(&self) -> String {
        SearchPath::text(&self.entries)
    }

    /// The schemas on the search path, which `current_schemas` lists. Only the ones that were set
    /// unless `implicit` is, and then `temp.main` before them and the default database's `main`,
    /// `system.main` and `system.pg_catalog` after them.
    #[must_use]
    pub fn search_schemas(&self, implicit: bool) -> Vec<String> {
        let set = self.entries.iter().map(|entry| entry.schema.clone());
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
        pairs
            .extend(self.entries.iter().map(|entry| (entry.catalog.clone(), entry.schema.clone())));
        pairs.push((String::new(), "main".to_string()));
        pairs.push(("system".to_string(), "main".to_string()));
        pairs.push(("system".to_string(), "pg_catalog".to_string()));
        pairs
    }

    pub const EMPTY: Self = Self { entries: Vec::new(), revision: 0 };

    #[must_use]
    pub fn of(session: &Session) -> &Self {
        session.config().and_then(|c| c.get(SEARCH_PATH).ok()).unwrap_or(&EMPTY_PATH)
    }

    #[must_use]
    pub fn entries(&self) -> &[SearchEntry] {
        &self.entries
    }

    /// Return a replacement only when DDL invalidated this path. A dropped active
    /// schema returns to main, while missing later schemas stay in the path.
    #[must_use]
    pub fn reconciled(&self, catalog: &crate::Catalog) -> Option<Vec<SearchEntry>> {
        let attached = |entry: &SearchEntry| {
            entry.catalog.is_empty() || catalog.attached(&entry.catalog).is_some()
        };
        let active = self.entries.iter().find(|entry| attached(entry));
        let missing = active.is_some_and(|entry| {
            let db = if entry.catalog.is_empty() { catalog.base_catalog() } else { &entry.catalog };
            !(catalog.has_schema(db, &entry.schema)
                || (entry.catalog.is_empty()
                    && catalog.has_schema(crate::SYSTEM_CATALOG, &entry.schema)))
        });
        if missing {
            let name = &active?.catalog;
            let db = if crate::same_name(name, catalog.base_catalog()) {
                String::new()
            } else {
                name.clone()
            };
            return Some(vec![SearchEntry { catalog: db, schema: DEFAULT_SCHEMA.to_owned() }]);
        }
        if self.entries.iter().all(attached) {
            return None;
        }
        Some(self.entries.iter().filter(|entry| attached(entry)).cloned().collect())
    }

    #[must_use]
    pub fn text(entries: &[SearchEntry]) -> String {
        entries.iter().map(SearchEntry::text).collect::<Vec<_>>().join(",")
    }
}

/// Catalog-dependent validation is done when attaching the session or query layer.
pub fn register(registry: &mut RegistryBuilder) -> Result<()> {
    registry.register(
        SEARCH_PATH,
        &[Scope::Session, Scope::Query],
        &[],
        SearchPath::EMPTY,
        |value| {
            let entries = parse_list(&text_of(value))?;
            Ok(SearchPath { entries, revision: crate::next_revision() })
        },
        |path| SearchPath::text(&path.entries),
    )
}

/// One entry of the search path: the database, empty when none was written, and the schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchEntry {
    /// The database, or empty for the default one.
    pub catalog: String,
    /// The schema inside it.
    pub schema: String,
}

impl SearchEntry {
    pub(crate) fn database(&self) -> &str {
        if self.catalog.is_empty() { DEFAULT_CATALOG } else { &self.catalog }
    }

    /// The entry the way `current_setting('search_path')` writes it.
    #[must_use]
    pub fn text(&self) -> String {
        if self.catalog.is_empty() {
            quoted(&self.schema)
        } else {
            format!("{}.{}", quoted(&self.catalog), quoted(&self.schema))
        }
    }
}

/// Every entry of a written search path, none for an empty one.
///
/// # Errors
///
/// For an empty part, more than two parts in one entry, or a quote that is never closed, in the
/// pin's words.
pub fn parse_list(text: &str) -> Result<Vec<SearchEntry>> {
    let chars: Vec<char> = text.chars().collect();
    let mut at = 0;
    let mut out = Vec::new();
    while at < chars.len() {
        out.push(parse_entry(&chars, &mut at)?);
    }
    Ok(out)
}

/// The one entry a `SET schema` names.
///
/// # Errors
///
/// For what [`parse_list`] refuses, and for text that holds more than one entry.
pub fn parse_one(text: &str) -> Result<SearchEntry> {
    let chars: Vec<char> = text.chars().collect();
    let mut at = 0;
    let entry = parse_entry(&chars, &mut at)?;
    if at < chars.len() {
        return Err(Error::parser(format!(
            "Failed to convert entry \"{text}\" to CatalogSearchEntry - expected a single entry"
        )));
    }
    Ok(entry)
}

/// One entry from `at`, leaving `at` past the comma that ended it.
fn parse_entry(chars: &[char], at: &mut usize) -> Result<SearchEntry> {
    let mut parts: Vec<String> = Vec::new();
    loop {
        let mut part = String::new();
        let mut last = true;
        while *at < chars.len() {
            match chars[*at] {
                '"' => {
                    *at += 1;
                    loop {
                        let Some(&c) = chars.get(*at) else {
                            return Err(Error::parser("Unterminated quote in qualified name!"));
                        };
                        *at += 1;
                        if c != '"' {
                            part.push(c);
                        } else if chars.get(*at) == Some(&'"') {
                            part.push('"');
                            *at += 1;
                        } else {
                            break;
                        }
                    }
                }
                '.' => {
                    last = false;
                    break;
                }
                ',' => break,
                c => {
                    part.push(c);
                    *at += 1;
                }
            }
        }
        if part.is_empty() {
            return Err(Error::parser("Unexpected dot - empty CatalogSearchEntry"));
        }
        parts.push(part);
        if parts.len() > 2 {
            return Err(Error::parser(
                "Too many dots - expected [schema] or [catalog.schema] for CatalogSearchEntry",
            ));
        }
        *at += 1;
        if last {
            break;
        }
    }
    let schema = parts.pop().unwrap_or_default();
    Ok(SearchEntry { catalog: parts.pop().unwrap_or_default(), schema })
}

/// A name in double quotes when it holds a dot, a comma or a quote, which are the three characters
/// the reading above would take apart, and as it is otherwise.
fn quoted(name: &str) -> String {
    if name.contains(['.', ',', '"']) {
        format!("\"{}\"", name.replace('"', "\"\""))
    } else {
        name.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(catalog: &str, schema: &str) -> SearchEntry {
        SearchEntry { catalog: catalog.to_string(), schema: schema.to_string() }
    }

    #[test]
    fn a_path_is_read_the_way_the_pin_reads_it() {
        assert_eq!(parse_list("s2,s1").unwrap(), [entry("", "s2"), entry("", "s1")]);
        assert_eq!(parse_list("memory.s1").unwrap(), [entry("memory", "s1")]);
        assert_eq!(parse_list("\"a.b\".\"c\"\"d\"").unwrap(), [entry("a.b", "c\"d")]);
        assert!(parse_list("").unwrap().is_empty());
        assert_eq!(
            parse_list("a..b").unwrap_err().message(),
            "Unexpected dot - empty CatalogSearchEntry"
        );
        assert!(parse_list("a.b.c").unwrap_err().message().starts_with("Too many dots"));
        assert!(parse_one("a,b").unwrap_err().message().starts_with("Failed to convert entry"));
        assert_eq!(entry("a.b", "c\"d").text(), "\"a.b\".\"c\"\"d\"");
    }
}
