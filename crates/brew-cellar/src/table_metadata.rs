//! Checked table metadata. Version numbers are local to the table and independent
//! of SQL schema identities, commit numbers and row sequence numbers.
use brew_common::{BrewError, BrewResult, Field, LogicalType, TableConfigOverrides};
use std::collections::{BTreeMap, BTreeSet};
use std::{fmt, str::FromStr};

brew_common::define_uuid_v7_id!(
    /// Stable identity of a Cellar table across renames and metadata revisions.
    TableId,
    ordered = true
);

/// Stable per-table column identifier (aligned with Iceberg Field ID).
///
/// Preserved across column renames and reorders; never reused after drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ColumnId(u32);

impl ColumnId {
    /// Zero sentinel column identifier.
    pub const ZERO: Self = Self(0);
    /// Maximum representable column identifier.
    pub const MAX: Self = Self(u32::MAX);

    #[inline]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        self.checked_add(1)
    }

    #[inline]
    pub const fn checked_add(self, rhs: u32) -> Option<Self> {
        match self.0.checked_add(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: u32) -> Option<Self> {
        match self.0.checked_sub(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for ColumnId {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u32>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid ColumnId `{s}`: {e}")))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableFeatures {
    pub reader: BTreeSet<String>,
    pub writer: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub id: ColumnId,
    pub field: Field,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSchema {
    pub id: u32,
    pub columns: Vec<Column>,
}

impl TableSchema {
    pub fn column(&self, id: ColumnId) -> Option<&Column> {
        self.columns.iter().find(|col| col.id == id)
    }

    fn require(&self, id: ColumnId) -> BrewResult<&Field> {
        self.column(id).map(|col| &col.field).ok_or_else(|| {
            BrewError::invalid_input(format!("column {id} missing in table schema {}", self.id))
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionField {
    pub source_id: ColumnId,
    pub transform: PartitionTransform,
}

/// An empty field list describes an unpartitioned file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionSpec {
    pub id: u32,
    pub fields: Vec<PartitionField>,
}

impl PartitionSpec {
    /// Check all transforms against the same schema used to write a file.
    pub fn validate(&self, schema: &TableSchema) -> BrewResult<()> {
        use LogicalType::*;
        use PartitionTransform::*;
        let mut seen = BTreeSet::new();
        for field in &self.fields {
            let ty = &schema.require(field.source_id)?.logical_type;
            let valid = match field.transform {
                Identity => ty.is_hashable(),
                Year | Month | Day => matches!(ty, Date32 | Timestamp { .. }),
                Hour => matches!(ty, Timestamp { .. }),
                Bucket(n) => n > 0 && ty.is_hashable(),
                Truncate(n) => {
                    n > 0
                        && matches!(
                            ty,
                            Int8 | Int16
                                | Int32
                                | Int64
                                | Int128
                                | UInt8
                                | UInt16
                                | UInt32
                                | UInt64
                                | Decimal128 { .. }
                                | Utf8
                                | Binary
                        )
                }
            };
            if !valid || !seen.insert(field) {
                return Err(BrewError::invalid_input(format!(
                    "invalid or duplicate partition field {field:?}"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortField {
    pub source_id: ColumnId,
    pub descending: bool,
    pub nulls_first: bool,
}

/// An empty field list carries no ordering guarantee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortOrder {
    pub id: u32,
    pub fields: Vec<SortField>,
}

impl SortOrder {
    pub fn validate(&self, schema: &TableSchema) -> BrewResult<()> {
        let mut seen = BTreeSet::new();
        for field in &self.fields {
            if !schema.require(field.source_id)?.logical_type.is_orderable()
                || !seen.insert(field.source_id)
            {
                return Err(BrewError::invalid_input("invalid or duplicate sort field"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TtlSpec {
    pub timestamp_column_id: ColumnId,
    pub retention_ms: u64,
}

/// Unchecked input. Schema versions include the full history in increasing ID order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMetadataParts {
    pub table_id: TableId,
    pub format_version: u32,
    pub features: TableFeatures,
    pub schemas: Vec<TableSchema>,
    pub current_schema_id: u32,
    pub last_column_id: ColumnId,
    pub primary_key: Vec<ColumnId>,
    pub partition_specs: Vec<PartitionSpec>,
    pub default_partition_spec_id: u32,
    pub sort_orders: Vec<SortOrder>,
    pub default_sort_order_id: u32,
    pub ttl: Option<TtlSpec>,
    pub properties: TableConfigOverrides,
}

/// Immutable metadata validated for reading. Writers must also call
/// [Self::validate_write] to check any additional write requirements.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMetadata {
    parts: TableMetadataParts,
    pub(crate) unknown_sections: bool,
}

impl TableMetadata {
    pub fn try_new(parts: TableMetadataParts) -> BrewResult<Self> {
        if parts.format_version != 1 {
            return Err(BrewError::unsupported(format!(
                "Cellar format {}",
                parts.format_version
            )));
        }
        for feature in parts.features.reader.iter().chain(&parts.features.writer) {
            if feature.trim().is_empty() {
                return Err(BrewError::invalid_input("empty table feature"));
            }
        }
        if let Some(feature) = parts.features.reader.first() {
            return Err(BrewError::unsupported(format!(
                "required reader feature {feature}"
            )));
        }
        if parts.table_id.is_nil() {
            return Err(BrewError::invalid_input("nil table ID"));
        }
        validate_schemas(&parts)?;
        let table = Self {
            parts,
            unknown_sections: false,
        };
        let current = table.current_schema();
        if let Some(ttl) = &table.parts.ttl {
            let field = current.require(ttl.timestamp_column_id)?;
            if ttl.retention_ms == 0
                || field.nullable
                || !matches!(field.logical_type, LogicalType::Timestamp { .. })
            {
                return Err(BrewError::invalid_input(
                    "TTL requires positive retention and a non-null timestamp",
                ));
            }
        }
        let mut ids = BTreeSet::new();
        for spec in &table.parts.partition_specs {
            if !ids.insert(spec.id) || !table.parts.schemas.iter().any(|s| spec.validate(s).is_ok())
            {
                return Err(BrewError::invalid_input(
                    "duplicate or invalid partition spec",
                ));
            }
        }
        table
            .partition_spec(table.parts.default_partition_spec_id)
            .ok_or_else(|| BrewError::invalid_input("missing default partition spec"))?
            .validate(current)?;
        ids.clear();
        for order in &table.parts.sort_orders {
            if !ids.insert(order.id)
                || !table
                    .parts
                    .schemas
                    .iter()
                    .any(|s| order.validate(s).is_ok())
            {
                return Err(BrewError::invalid_input("duplicate or invalid sort order"));
            }
        }
        table
            .sort_order(table.parts.default_sort_order_id)
            .ok_or_else(|| BrewError::invalid_input("missing default sort order"))?
            .validate(current)?;
        Ok(table)
    }

    pub fn validate_write(&self) -> BrewResult<()> {
        if self.unknown_sections {
            return Err(BrewError::unsupported(
                "cannot rewrite unknown metadata sections",
            ));
        }
        if let Some(feature) = self.parts.features.writer.first() {
            return Err(BrewError::unsupported(format!(
                "required writer feature {feature}"
            )));
        }
        Ok(())
    }

    pub fn parts(&self) -> &TableMetadataParts {
        &self.parts
    }
    pub fn table_id(&self) -> TableId {
        self.parts.table_id
    }
    pub fn primary_key(&self) -> &[ColumnId] {
        &self.parts.primary_key
    }
    pub fn current_schema(&self) -> &TableSchema {
        self.parts.schemas.last().expect("validated current schema")
    }
    pub fn schema(&self, id: u32) -> Option<&TableSchema> {
        self.parts
            .schemas
            .binary_search_by_key(&id, |s| s.id)
            .ok()
            .map(|i| &self.parts.schemas[i])
    }
    pub fn partition_spec(&self, id: u32) -> Option<&PartitionSpec> {
        self.parts.partition_specs.iter().find(|s| s.id == id)
    }
    pub fn sort_order(&self, id: u32) -> Option<&SortOrder> {
        self.parts.sort_orders.iter().find(|s| s.id == id)
    }
}

// SQL coercions can depend on the actual values. Metadata-only widening
// must preserve every representable value and its ordering. In particular,
// converting days or timestamp ticks to a finer unit can overflow.
fn can_evolve(old: &LogicalType, new: &LogicalType) -> bool {
    use LogicalType::*;
    old == new
        || match (old, new) {
            (Float32, Float64) => true,
            (
                Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64,
                Int16 | Int32 | Int64 | Int128 | UInt16 | UInt32 | UInt64,
            )
            | (Decimal128 { .. }, Decimal128 { .. }) => old.can_implicitly_cast_to(new),
            _ => false,
        }
}

fn validate_schemas(parts: &TableMetadataParts) -> BrewResult<()> {
    if parts.schemas.last().map(|s| s.id) != Some(parts.current_schema_id)
        || parts.schemas.windows(2).any(|w| w[0].id >= w[1].id)
    {
        return Err(BrewError::invalid_input(
            "expected ordered schemas ending at current ID",
        ));
    }
    let pk: BTreeSet<_> = parts.primary_key.iter().copied().collect();
    if pk.len() != parts.primary_key.len() {
        return Err(BrewError::invalid_input("duplicate primary key column"));
    }
    let mut previous = BTreeMap::<ColumnId, &Field>::new();
    let mut high = ColumnId::ZERO;
    for schema in &parts.schemas {
        if schema.columns.is_empty() {
            return Err(BrewError::invalid_input("empty table schema"));
        }
        let mut names = BTreeSet::new();
        let mut current = BTreeMap::new();
        for Column { id, field } in &schema.columns {
            field.logical_type.validate()?;
            if field.name.trim().is_empty()
                || matches!(field.logical_type, LogicalType::Null)
                || !names.insert(&field.name)
                || current.insert(*id, field).is_some()
            {
                return Err(BrewError::invalid_input("invalid or duplicate column"));
            }
            if let Some(old) = previous.get(id) {
                if (old.nullable && !field.nullable)
                    || !can_evolve(&old.logical_type, &field.logical_type)
                {
                    return Err(BrewError::invalid_input("incompatible column evolution"));
                }
            } else if *id <= high {
                return Err(BrewError::invalid_input("reused column ID"));
            }
        }
        for id in &pk {
            let field = schema.require(*id)?;
            if field.nullable || !field.logical_type.is_orderable() {
                return Err(BrewError::invalid_input(
                    "primary key requires non-null orderable columns",
                ));
            }
        }
        high = high.max(*current.last_key_value().unwrap().0);
        previous = current;
    }
    if parts.last_column_id < high {
        return Err(BrewError::invalid_input(
            "last column ID below allocated ID",
        ));
    }
    Ok(())
}
