//! Immutable SQL objects. The containing database supplies the identity scope.
//! Names are single resolved components, never dotted paths.
use brew_common::{BrewError, BrewResult, Column, ColumnId, DatabaseId, LogicalType};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

brew_common::define_uuid_v7_id!(
    /// Stable identity of a schema, table or view. Names and versions can change.
    ObjectId,
    ordered = true
);

fn check_id(id: ObjectId) -> BrewResult<()> {
    if id.version() != 7 || id.variant() != 2 {
        return Err(BrewError::invalid_input(
            "expected a UUIDv7 catalog identity",
        ));
    }
    Ok(())
}

fn check_name(name: &str) -> BrewResult<()> {
    if name.trim().is_empty() || name.contains('\0') {
        return Err(BrewError::invalid_input("invalid catalog name"));
    }
    Ok(())
}

fn next(version: u64) -> BrewResult<u64> {
    version
        .checked_add(1)
        .ok_or_else(|| BrewError::invalid_input("catalog version exhausted"))
}

/// A durable registration. Detaching a runtime database leaves this intact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseEntry {
    id: DatabaseId,
    name: String,
    version: u64,
    engine: String,
    properties: BTreeMap<String, String>,
}

impl DatabaseEntry {
    pub fn new(
        id: DatabaseId,
        name: String,
        version: u64,
        engine: String,
        properties: BTreeMap<String, String>,
    ) -> BrewResult<Self> {
        check_name(&name)?;
        check_name(&engine)?;
        if id.version() != 7 || id.variant() != 2 || version == 0 {
            return Err(BrewError::invalid_input(
                "invalid database identity or version",
            ));
        }
        for key in properties.keys() {
            check_name(key)?;
        }
        Ok(Self {
            id,
            name,
            version,
            engine,
            properties,
        })
    }

    pub fn id(&self) -> DatabaseId {
        self.id
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn name_key(&self) -> String {
        self.name.to_ascii_lowercase()
    }
    pub fn version(&self) -> u64 {
        self.version
    }
    pub fn engine(&self) -> &str {
        &self.engine
    }
    pub fn properties(&self) -> &BTreeMap<String, String> {
        &self.properties
    }

    pub fn renamed(&self, name: String) -> BrewResult<Self> {
        check_name(&name)?;
        Ok(Self {
            name,
            version: next(self.version)?,
            ..self.clone()
        })
    }
}

/// A name collision domain within a database or schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CatalogNamespace {
    Schemas,
    Relations,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CatalogType {
    Schema,
    Table,
    View,
}

impl CatalogType {
    pub fn namespace(self) -> CatalogNamespace {
        match self {
            Self::Schema => CatalogNamespace::Schemas,
            Self::Table | Self::View => CatalogNamespace::Relations,
        }
    }
}

/// Identity and display name of one SQL definition. Versions start at one.
/// A data-only commit leaves this version unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogEntry {
    id: ObjectId,
    name: String,
    version: u64,
}

impl CatalogEntry {
    pub fn new(id: ObjectId, name: String, version: u64) -> BrewResult<Self> {
        check_id(id)?;
        check_name(&name)?;
        if version == 0 {
            return Err(BrewError::invalid_input("zero catalog version"));
        }
        Ok(Self { id, name, version })
    }

    pub fn id(&self) -> ObjectId {
        self.id
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn name_key(&self) -> String {
        self.name.to_ascii_lowercase()
    }
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn renamed(&self, name: String) -> BrewResult<Self> {
        Self::new(self.id, name, next(self.version)?)
    }

    /// Check an expected binding against the current immutable definition.
    pub fn validate_expected(&self, expected: &Self) -> BrewResult<()> {
        if self.id != expected.id
            || self.version != expected.version
            || !self.name.eq_ignore_ascii_case(&expected.name)
        {
            return Err(BrewError::write_conflict("catalog binding changed"));
        }
        Ok(())
    }

    pub fn validate_successor(&self, proposed: &Self) -> BrewResult<()> {
        if self.id != proposed.id || self.version.checked_add(1) != Some(proposed.version) {
            return Err(BrewError::invalid_input("invalid catalog successor"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaEntry(CatalogEntry);

impl SchemaEntry {
    pub fn new(entry: CatalogEntry) -> Self {
        Self(entry)
    }
    pub fn entry(&self) -> &CatalogEntry {
        &self.0
    }
    pub fn kind(&self) -> CatalogType {
        CatalogType::Schema
    }
    pub fn renamed(&self, name: String) -> BrewResult<Self> {
        self.0.renamed(name).map(Self)
    }
}

fn check_parent(entry: &CatalogEntry, schema_id: ObjectId) -> BrewResult<()> {
    check_id(schema_id)?;
    if schema_id == entry.id {
        return Err(BrewError::invalid_input(
            "relation cannot be its own schema",
        ));
    }
    Ok(())
}

/// The logical definition visible to SQL at one catalog version.
/// Column order is independent of stable column identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableEntry {
    entry: CatalogEntry,
    schema_id: ObjectId,
    columns: Arc<[Column]>,
    primary_key: Arc<[ColumnId]>,
}

impl TableEntry {
    pub fn new(
        entry: CatalogEntry,
        schema_id: ObjectId,
        columns: Vec<Column>,
        primary_key: Vec<ColumnId>,
    ) -> BrewResult<Self> {
        check_parent(&entry, schema_id)?;
        if columns.is_empty() {
            return Err(BrewError::invalid_input("empty table schema"));
        }
        let mut names = BTreeSet::new();
        let mut fields = BTreeMap::new();
        for Column { id, field } in &columns {
            check_name(&field.name)?;
            field.validate()?;
            if *id == ColumnId::ZERO
                || field.logical_type == LogicalType::Null
                || !names.insert(field.name.to_ascii_lowercase())
                || fields.insert(*id, field).is_some()
            {
                return Err(BrewError::invalid_input(
                    "invalid or duplicate table column",
                ));
            }
        }
        for id in &primary_key {
            let Some(field) = fields.remove(id) else {
                return Err(BrewError::invalid_input(
                    "unknown or duplicate primary key column",
                ));
            };
            if field.nullable || !field.logical_type.is_orderable() {
                return Err(BrewError::invalid_input(
                    "primary key requires non-null orderable columns",
                ));
            }
        }
        Ok(Self {
            entry,
            schema_id,
            columns: columns.into(),
            primary_key: primary_key.into(),
        })
    }

    /// Project the current native definition without allocating another table
    /// identity. The caller supplies the SQL version and owning SQL schema.
    pub fn from_cellar(
        name: String,
        version: u64,
        schema_id: ObjectId,
        metadata: &brew_cellar::TableMetadata,
    ) -> BrewResult<Self> {
        let id = ObjectId::from_bytes(metadata.table_id().to_bytes());
        Self::new(
            CatalogEntry::new(id, name, version)?,
            schema_id,
            metadata.current_schema().columns.clone(),
            metadata.primary_key().to_vec(),
        )
    }

    pub fn entry(&self) -> &CatalogEntry {
        &self.entry
    }
    pub fn schema_id(&self) -> ObjectId {
        self.schema_id
    }
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }
    pub fn primary_key(&self) -> &[ColumnId] {
        &self.primary_key
    }

    pub fn renamed(&self, name: String) -> BrewResult<Self> {
        Ok(Self {
            entry: self.entry.renamed(name)?,
            ..self.clone()
        })
    }
}

/// SQL text and the stable identities of the relations bound in this database.
/// The catalog checks existence, visibility and indirect cycles transactionally.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewEntry {
    entry: CatalogEntry,
    schema_id: ObjectId,
    sql: String,
    dependencies: Arc<[ObjectId]>,
}

impl ViewEntry {
    pub fn new(
        entry: CatalogEntry,
        schema_id: ObjectId,
        sql: String,
        mut dependencies: Vec<ObjectId>,
    ) -> BrewResult<Self> {
        check_parent(&entry, schema_id)?;
        if sql.trim().is_empty() || sql.contains('\0') {
            return Err(BrewError::invalid_input("invalid view SQL"));
        }
        for &id in &dependencies {
            check_id(id)?;
            if id == entry.id || id == schema_id {
                return Err(BrewError::invalid_input("invalid view dependency"));
            }
        }
        dependencies.sort_unstable();
        dependencies.dedup();
        Ok(Self {
            entry,
            schema_id,
            sql,
            dependencies: dependencies.into(),
        })
    }

    pub fn entry(&self) -> &CatalogEntry {
        &self.entry
    }
    pub fn schema_id(&self) -> ObjectId {
        self.schema_id
    }
    pub fn sql(&self) -> &str {
        &self.sql
    }
    pub fn dependencies(&self) -> &[ObjectId] {
        &self.dependencies
    }
    pub fn renamed(&self, name: String) -> BrewResult<Self> {
        Ok(Self {
            entry: self.entry.renamed(name)?,
            ..self.clone()
        })
    }
}

/// Lookup returns the first matching relation, regardless of its kind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelationEntry {
    Table(Arc<TableEntry>),
    View(Arc<ViewEntry>),
}

impl RelationEntry {
    pub fn entry(&self) -> &CatalogEntry {
        match self {
            Self::Table(t) => t.entry(),
            Self::View(v) => v.entry(),
        }
    }
    pub fn schema_id(&self) -> ObjectId {
        match self {
            Self::Table(t) => t.schema_id(),
            Self::View(v) => v.schema_id(),
        }
    }
    pub fn kind(&self) -> CatalogType {
        match self {
            Self::Table(_) => CatalogType::Table,
            Self::View(_) => CatalogType::View,
        }
    }
    pub fn dependencies(&self) -> &[ObjectId] {
        match self {
            Self::Table(_) => &[],
            Self::View(v) => v.dependencies(),
        }
    }
    pub fn renamed(&self, name: String) -> BrewResult<Self> {
        Ok(match self {
            Self::Table(t) => Self::Table(Arc::new(t.renamed(name)?)),
            Self::View(v) => Self::View(Arc::new(v.renamed(name)?)),
        })
    }
    /// Check a proposed relation against the database-local transaction view.
    /// Use an explicit DFS stack so a long chain of views cannot overflow the call stack.
    pub fn validate_dependencies<'a>(
        &'a self,
        lookup: impl Fn(ObjectId) -> Option<&'a RelationEntry>,
    ) -> BrewResult<()> {
        if self.dependencies().is_empty() {
            return Ok(());
        }
        let mut active = BTreeSet::new();
        let mut done = BTreeSet::new();
        let mut stack = vec![(self.entry().id(), self.dependencies().iter())];
        active.insert(self.entry().id());
        while let Some((id, edges)) = stack.last_mut() {
            let Some(&target) = edges.next() else {
                active.remove(id);
                done.insert(*id);
                stack.pop();
                continue;
            };
            if done.contains(&target) {
                continue;
            }
            if !active.insert(target) {
                return Err(BrewError::constraint_violation("cyclic view dependency"));
            }
            let relation = lookup(target)
                .filter(|r| r.entry().id() == target)
                .ok_or_else(|| BrewError::not_found("missing view dependency"))?;
            stack.push((target, relation.dependencies().iter()));
        }
        Ok(())
    }

    /// A name, version and ID alone do not identify a binding in another scope.
    pub fn validate_expected(&self, expected: &Self) -> BrewResult<()> {
        if self.schema_id() != expected.schema_id() || self.kind() != expected.kind() {
            return Err(BrewError::write_conflict("relation scope or kind changed"));
        }
        self.entry().validate_expected(expected.entry())
    }

    pub fn validate_successor(&self, proposed: &Self) -> BrewResult<()> {
        self.entry().validate_successor(proposed.entry())?;
        if self.schema_id() != proposed.schema_id() || self.kind() != proposed.kind() {
            return Err(BrewError::invalid_input(
                "cannot change relation kind or schema",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_cellar::{
        PartitionSpec, SortOrder, TableId, TableMetadata, TableMetadataParts, TableSchema,
    };
    use brew_common::{Field, LogicalType};

    fn column(id: u32, name: &str) -> Column {
        Column {
            id: ColumnId::new(id),
            field: Field::non_null(name, LogicalType::Int32),
        }
    }

    #[test]
    fn registration_and_identity_boundaries() {
        let id = DatabaseId::new_v7();
        let db =
            DatabaseEntry::new(id, "Sales".into(), 1, "cellar".into(), BTreeMap::new()).unwrap();
        let changed = db.renamed("Sales.Q1".into()).unwrap();
        assert_eq!(changed.id(), id);
        assert_eq!(changed.version(), 2);
        assert_eq!(changed.name_key(), "sales.q1");
        assert_eq!(db.name(), "Sales");
        assert!(
            DatabaseEntry::new(
                DatabaseId::nil(),
                "db".into(),
                1,
                "engine".into(),
                BTreeMap::new()
            )
            .is_err()
        );

        let id = ObjectId::new_v7();
        for bad in ["", "  ", "a\0b"] {
            assert!(CatalogEntry::new(id, bad.into(), 1).is_err());
        }
        assert!(CatalogEntry::new(id, "s".into(), 0).is_err());
        assert!(CatalogEntry::new(ObjectId::nil(), "s".into(), 1).is_err());
        let last = CatalogEntry::new(id, "s".into(), u64::MAX).unwrap();
        assert!(last.renamed("s2".into()).is_err());
        assert_eq!(
            CatalogType::View.namespace(),
            CatalogType::Table.namespace()
        );
        assert_ne!(
            CatalogType::Schema.namespace(),
            CatalogType::Table.namespace()
        );
    }

    #[test]
    fn native_table_preserves_ids_and_reuses_columns_on_rename() {
        let table_id = TableId::new_v7();
        let cols = vec![column(7, "id"), column(2, "amount")];
        let metadata = TableMetadata::try_new(TableMetadataParts {
            table_id,
            format_version: 1,
            features: Default::default(),
            schemas: vec![TableSchema {
                id: 3,
                columns: cols.clone(),
            }],
            current_schema_id: 3,
            last_column_id: cols[0].id,
            primary_key: vec![cols[0].id],
            partition_specs: vec![PartitionSpec {
                id: 1,
                fields: vec![],
            }],
            default_partition_spec_id: 1,
            sort_orders: vec![SortOrder {
                id: 1,
                fields: vec![],
            }],
            default_sort_order_id: 1,
            ttl: None,
            properties: Default::default(),
        })
        .unwrap();
        let table = TableEntry::from_cellar("t".into(), 5, ObjectId::new_v7(), &metadata).unwrap();
        assert_eq!(table.entry().id().to_bytes(), table_id.to_bytes());
        assert_eq!(table.columns(), cols);
        assert_eq!(table.primary_key(), &[ColumnId::new(7)]);
        let new = table.renamed("new".into()).unwrap();
        assert!(Arc::ptr_eq(&new.columns, &table.columns));
        table.entry().validate_successor(new.entry()).unwrap();
        assert!(new.entry().validate_expected(table.entry()).is_err());

        // Cellar preserves literal spelling. SQL must reject ambiguous projections.
        let mut parts = metadata.parts().clone();
        parts.schemas[0].columns[1].field.name = "ID".into();
        let ambiguous = TableMetadata::try_new(parts).unwrap();
        assert!(TableEntry::from_cellar("t".into(), 5, table.schema_id(), &ambiguous).is_err());
    }

    #[test]
    fn validate_table_before_binding() {
        let parent = ObjectId::new_v7();
        let entry = CatalogEntry::new(ObjectId::new_v7(), "t".into(), 1).unwrap();
        let invalid = |cols, pk| TableEntry::new(entry.clone(), parent, cols, pk).is_err();
        assert!(invalid(vec![], vec![]));
        assert!(invalid(vec![column(0, "x")], vec![]));
        assert!(invalid(vec![column(1, "x"), column(1, "y")], vec![]));
        assert!(invalid(vec![column(1, "x"), column(2, "X")], vec![]));
        let k = ColumnId::new(1);
        assert!(invalid(vec![column(2, "x")], vec![k]));
        assert!(invalid(vec![column(1, "x")], vec![k, k]));
        let mut nullable = column(1, "x");
        nullable.field.nullable = true;
        assert!(invalid(vec![nullable], vec![k]));
    }

    #[test]
    fn view_diamond_and_cycle() {
        let schema = ObjectId::new_v7();
        let view = |deps| {
            let entry = CatalogEntry::new(ObjectId::new_v7(), "v".into(), 1).unwrap();
            RelationEntry::View(Arc::new(
                ViewEntry::new(entry, schema, "SELECT 1".into(), deps).unwrap(),
            ))
        };
        let base = view(vec![]);
        let left = view(vec![base.entry().id(); 2]);
        let right = view(vec![base.entry().id()]);
        let top = view(vec![left.entry().id(), right.entry().id()]);
        assert_eq!(left.dependencies().len(), 1);
        let visible = [&left, &right, &base];
        top.validate_dependencies(|id| visible.iter().copied().find(|r| r.entry().id() == id))
            .unwrap();
        assert!(top.validate_dependencies(|_| None).is_err());
        let changed = RelationEntry::View(Arc::new(
            ViewEntry::new(
                base.entry().renamed("b".into()).unwrap(),
                schema,
                "SELECT 1".into(),
                vec![top.entry().id()],
            )
            .unwrap(),
        ));
        assert!(
            changed
                .validate_dependencies(|id| [&top, &left, &right]
                    .into_iter()
                    .find(|r| r.entry().id() == id))
                .is_err()
        );
    }
}
