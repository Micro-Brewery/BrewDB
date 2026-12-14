//! Shared registration records, name indexes and overload selection.
use brew_common::{Error, LogicalType, Result};
use brew_expr::function::{FunctionDescriptor, Registration};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) fn normalized_name(name: &str) -> Cow<'_, str> {
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    }
}

/// Reusable immutable registry state, also usable for higher-layer factory contracts.
#[derive(Debug)]
struct State<T, D> {
    version: u64,
    names: BTreeMap<String, Vec<Arc<Registration<T, D>>>>,
    keys: BTreeMap<String, Arc<Registration<T, D>>>,
}
/// A read-only view captured at one registry version.
#[derive(Debug)]
pub struct RegistryView<T, D = FunctionDescriptor>(Arc<State<T, D>>);
impl<T, D> Clone for RegistryView<T, D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T, D> PartialEq for RegistryView<T, D> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl<T, D> Default for RegistryView<T, D> {
    fn default() -> Self {
        Self(Arc::new(State { version: 0, names: BTreeMap::new(), keys: BTreeMap::new() }))
    }
}
impl<T, D> RegistryView<T, D> {
    #[must_use]
    pub fn version(&self) -> u64 {
        self.0.version
    }
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.0.names.contains_key(normalized_name(name).as_ref())
    }
    pub(crate) fn overloads(&self, name: &str) -> &[Arc<Registration<T, D>>] {
        self.0.names.get(normalized_name(name).as_ref()).map_or(&[], Vec::as_slice)
    }
    pub(crate) fn spellings(&self) -> impl Iterator<Item = (&str, &Arc<Registration<T, D>>)> {
        self.0
            .names
            .iter()
            .flat_map(|(name, entries)| entries.iter().map(move |entry| (name.as_str(), entry)))
    }
    pub(crate) fn key(&self, key: &str) -> Option<&Arc<Registration<T, D>>> {
        self.0.keys.get(normalized_name(key).as_ref())
    }
    /// Publish all spellings and secondary keys together after conflict checks.
    pub(crate) fn publish(
        &mut self,
        names: BTreeSet<String>,
        keys: BTreeSet<String>,
        entry: Arc<Registration<T, D>>,
    ) -> Result<()> {
        if let Some(key) = keys.iter().find(|key| self.0.keys.contains_key(*key)) {
            return Err(Error::binder(format!("table function format conflict for {key}")));
        }
        let state = Arc::make_mut(&mut self.0);
        state.version = entry.version();
        for key in keys {
            state.keys.insert(key, Arc::clone(&entry));
        }
        for name in names {
            state.names.entry(name).or_default().push(Arc::clone(&entry));
        }
        Ok(())
    }
}
impl<T, D> Clone for State<T, D> {
    fn clone(&self) -> Self {
        Self { version: self.version, names: self.names.clone(), keys: self.keys.clone() }
    }
}
pub(crate) fn spellings<'a>(
    name: &str,
    aliases: impl ExactSizeIterator<Item = &'a str>,
) -> Result<BTreeSet<String>> {
    let count = aliases.len() + 1;
    let mut names: BTreeSet<_> = aliases.map(str::to_ascii_lowercase).collect();
    names.insert(name.to_ascii_lowercase());
    if names.len() != count
        || names.iter().any(|n| n.is_empty() || n.starts_with("__brew_registered_"))
    {
        return Err(Error::binder("empty, repeated or reserved function registration name"));
    }
    Ok(names)
}

pub(crate) fn cast_cost<'a>(
    given: impl Iterator<Item = &'a LogicalType>,
    wanted: impl Iterator<Item = &'a LogicalType>,
) -> Option<i64> {
    given.zip(wanted).try_fold(0, |sum, (from, to)| {
        if from == to {
            Some(sum)
        } else {
            brew_common::implicit::cost(from, to).map(|cost| sum + cost.max(1))
        }
    })
}

/// Candidates report no cost when their arity, names or types do not match.
pub(crate) fn select_overload<'a, T>(
    name: &str,
    entries: &'a [T],
    cost: impl Fn(&T) -> Option<i64>,
) -> Result<Option<&'a T>> {
    let mut best = None;
    let mut score = i64::MAX;
    let mut ambiguous = false;
    for entry in entries {
        if let Some(candidate) = cost(entry) {
            if candidate < score {
                best = Some(entry);
                score = candidate;
                ambiguous = false;
            } else if candidate == score {
                ambiguous = true;
            }
        }
    }
    if ambiguous {
        return Err(Error::binder(format!("ambiguous registered overload for {name}")));
    }
    Ok(best)
}

impl<T> RegistryView<T> {
    /// Resolve exact overloads first, then the lowest implicit cast cost. Ties are errors.
    pub fn resolve(
        &self,
        name: &str,
        args: &[LogicalType],
    ) -> Result<Option<Arc<Registration<T>>>> {
        select_overload(name, self.overloads(name), |entry| {
            let wanted = &entry.descriptor().signature.arguments;
            if args.len() != wanted.len() {
                return None;
            }
            cast_cost(args.iter(), wanted.iter())
        })
        .map(|entry| entry.cloned())
    }
}
/// Copy-on-write registration. Mutations publish one new version after all conflicts are checked.
#[derive(Debug)]
pub struct Registry<T> {
    view: RegistryView<T>,
}
impl<T> Default for Registry<T> {
    fn default() -> Self {
        Self { view: RegistryView::default() }
    }
}
impl<T> Registry<T> {
    #[must_use]
    pub fn view(&self) -> RegistryView<T> {
        self.view.clone()
    }
    /// Atomically register a canonical name, aliases and one overload. No replacement is implicit.
    pub fn register(
        &mut self,
        descriptor: FunctionDescriptor,
        implementation: T,
    ) -> Result<Arc<Registration<T>>> {
        let version = self
            .view
            .version()
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        self.register_version(descriptor, implementation, version)
    }
    pub(super) fn register_version(
        &mut self,
        descriptor: FunctionDescriptor,
        implementation: T,
        version: u64,
    ) -> Result<Arc<Registration<T>>> {
        if !descriptor.parallel_safe || !descriptor.retry_safe || descriptor.side_effects {
            return Err(Error::binder(
                "this registry currently requires parallel-safe, retry-safe functions without side effects",
            ));
        }
        let names = spellings(&descriptor.name, descriptor.aliases.iter().map(String::as_str))?;
        for name in &names {
            if self.view.0.names.get(name).is_some_and(|entries| {
                entries
                    .iter()
                    .any(|e| e.descriptor().signature.arguments == descriptor.signature.arguments)
            }) {
                return Err(Error::binder(format!("function registration conflict for {name}")));
            }
        }

        let entry = Arc::new(Registration::new(version, descriptor, implementation)?);
        self.view.publish(names, BTreeSet::new(), Arc::clone(&entry))?;
        Ok(entry)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generic_registry_alias_conflicts_are_atomic_and_views_keep_implementations() {
        let mut registry = Registry::default();
        let mut descriptor =
            FunctionDescriptor::scalar("one", vec![LogicalType::Integer], LogicalType::Integer);
        descriptor.aliases = vec!["alias".into()];
        let original = registry.register(descriptor.clone(), 42_u32).unwrap();
        let before = registry.view();
        descriptor.name = "other".into();
        assert!(registry.register(descriptor, 7).is_err());
        assert!(!registry.view().contains("other"));
        assert_eq!(registry.view().version(), before.version());
        drop(registry);
        let selected = before.resolve("ALIAS", &[LogicalType::Integer]).unwrap().unwrap();
        assert_eq!(selected.id(), original.id());
        assert_eq!(*selected.implementation(), 42);
        let mut other = Registry::default();
        let another = other
            .register(
                FunctionDescriptor::scalar("one", vec![LogicalType::Integer], LogicalType::Integer),
                42,
            )
            .unwrap();
        assert_ne!(selected.id(), another.id());
    }
    #[test]
    fn equal_cost_overloads_and_duplicate_aliases_are_refused() {
        let mut registry = Registry::default();
        for ty in [LogicalType::TinyInt, LogicalType::SmallInt] {
            registry
                .register(FunctionDescriptor::scalar("ambiguous", vec![ty.clone()], ty), ())
                .unwrap();
        }
        assert!(registry.view().resolve("ambiguous", &[LogicalType::Null]).is_err());
        let mut descriptor = FunctionDescriptor::scalar("duplicate", vec![], LogicalType::Integer);
        descriptor.aliases = vec!["DUPLICATE".into()];
        assert!(registry.register(descriptor, ()).is_err());
    }
}
