//! Startup registration. A scope identifies a storage profile including endpoint
//! and credential identity. Never fall back across scopes.
use crate::{FileSystem, validate};
use std::{
    collections::HashMap,
    io::{ErrorKind, Result},
    sync::Arc,
};

#[derive(Default)]
pub struct FileSystemRegistry {
    scopes: HashMap<String, HashMap<String, Arc<dyn FileSystem>>>,
}

fn location(uri: &str) -> Result<&str> {
    let (scheme, rest) = uri.split_once("://").ok_or(ErrorKind::InvalidInput)?;
    if !scheme
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_lowercase)
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"+-.".contains(&b))
        || uri.contains(['?', '#', '\\', '\0'])
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if (authority.is_empty() && scheme != "file")
        || authority.contains('@')
        || authority.contains(char::is_whitespace)
        || (scheme == "file" && (!authority.is_empty() || !rest.starts_with('/')))
    {
        return Err(ErrorKind::InvalidInput.into());
    }
    if !path.is_empty() {
        validate(path.strip_suffix('/').unwrap_or(path))?;
    }
    Ok(uri.strip_suffix('/').unwrap_or(uri))
}

impl FileSystemRegistry {
    /// Register an explicit mount. Duplicate bindings must never replace a client.
    pub fn register(&mut self, scope: &str, mount: &str, fs: Arc<dyn FileSystem>) -> Result<()> {
        if scope.is_empty() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let root = location(mount)?;
        let mounts = self.scopes.entry(scope.to_owned()).or_default();
        if mounts.contains_key(root) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        mounts.insert(root.to_owned(), fs);
        Ok(())
    }
    /// Match the longest whole path prefix, returning a backend-relative key.
    pub fn resolve<'a>(&self, scope: &str, uri: &'a str) -> Result<(Arc<dyn FileSystem>, &'a str)> {
        let path = location(uri)?;
        let mounts = self.scopes.get(scope).ok_or(ErrorKind::NotFound)?;
        let mut prefix = path;
        loop {
            if let Some(fs) = mounts.get(prefix) {
                return Ok((Arc::clone(fs), path[prefix.len()..].trim_start_matches('/')));
            }
            prefix = prefix.rsplit_once('/').ok_or(ErrorKind::NotFound)?.0;
        }
    }
}

impl std::fmt::Debug for FileSystemRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileSystemRegistry")
            .field("scope_count", &self.scopes.len())
            .finish_non_exhaustive()
    }
}
