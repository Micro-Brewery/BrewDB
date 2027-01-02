//! Sequential TableMetadata v1. Discriminants are part of the disk contract.

use super::binary::{Decoder, Encoder};
use crate::{
    Column, ColumnId, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder,
    TableFeatures, TableId, TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
use brew_common::{
    BrewError, BrewResult, ConfigOptions, ErrorKind, Field, LogicalType, StructField,
    TableConfigOverrides, TimeUnit,
};
use std::collections::{BTreeMap, BTreeSet};

const TABLE: u8 = 1;
const REQUIRED: u16 = 0x8000;
const FEATURES: u16 = REQUIRED | 1;
const SCHEMAS: u16 = REQUIRED | 2;
const PRIMARY_KEY: u16 = REQUIRED | 3;
const PARTITION_SPECS: u16 = REQUIRED | 4;
const SORT_ORDERS: u16 = REQUIRED | 5;
const TTL: u16 = REQUIRED | 6;
const PROPERTIES: u16 = REQUIRED | 7;
const MAX_DEPTH: usize = 64;

impl TableMetadata {
    /// Encode an independently checksummed metadata object. Read-only features
    /// and skipped extensions prohibit writing a potentially lossy replacement.
    pub fn encode(&self) -> BrewResult<Vec<u8>> {
        self.validate_write()?;
        let p = self.parts();
        let mut out = Encoder::object(TABLE);
        out.bytes(&p.table_id.to_bytes());
        out.u32(p.format_version);
        out.u32(p.current_schema_id);
        out.u32(p.last_column_id.get());
        out.u32(p.default_partition_spec_id);
        out.u32(p.default_sort_order_id);

        out.section(FEATURES, |w| {
            for set in [&p.features.reader, &p.features.writer] {
                w.count(set.len())?;
                for name in set {
                    w.string(name)?;
                }
            }
            Ok(())
        })?;
        out.section(SCHEMAS, |w| {
            w.count(p.schemas.len())?;
            for schema in &p.schemas {
                w.u32(schema.id);
                w.count(schema.columns.len())?;
                for c in &schema.columns {
                    w.u32(c.id.get());
                    w.string(&c.field.name)?;
                    w.byte(c.field.nullable.into());
                    w.logical_type(&c.field.logical_type, 1)?;
                }
            }
            Ok(())
        })?;
        out.section(PRIMARY_KEY, |w| {
            w.count(p.primary_key.len())?;
            for id in &p.primary_key {
                w.u32(id.get());
            }
            Ok(())
        })?;
        out.section(PARTITION_SPECS, |w| {
            w.count(p.partition_specs.len())?;
            for spec in &p.partition_specs {
                w.u32(spec.id);
                w.count(spec.fields.len())?;
                for field in &spec.fields {
                    use PartitionTransform::*;
                    w.u32(field.source_id.get());
                    match field.transform {
                        Identity => w.byte(0),
                        Year => w.byte(1),
                        Month => w.byte(2),
                        Day => w.byte(3),
                        Hour => w.byte(4),
                        Bucket(n) => {
                            w.byte(5);
                            w.u32(n);
                        }
                        Truncate(n) => {
                            w.byte(6);
                            w.u32(n);
                        }
                    }
                }
            }
            Ok(())
        })?;
        out.section(SORT_ORDERS, |w| {
            w.count(p.sort_orders.len())?;
            for order in &p.sort_orders {
                w.u32(order.id);
                w.count(order.fields.len())?;
                for f in &order.fields {
                    w.u32(f.source_id.get());
                    w.byte(f.descending.into());
                    w.byte(f.nulls_first.into());
                }
            }
            Ok(())
        })?;
        if let Some(ttl) = &p.ttl {
            out.section(TTL, |w| {
                w.u32(ttl.timestamp_column_id.get());
                w.bytes(&ttl.retention_ms.to_le_bytes());
                Ok(())
            })?;
        }
        out.section(PROPERTIES, |w| {
            w.count(p.properties.len())?;
            for (key, value) in p.properties.iter() {
                w.string(key)?;
                w.string(value)?;
            }
            Ok(())
        })?;
        out.finish()
    }

    /// Decode with no registered configuration namespaces. For tables with
    /// overrides, supply their baseline to [Self::decode_with_config].
    pub fn decode(bytes: &[u8]) -> BrewResult<Self> {
        Self::decode_with_config(bytes, &ConfigOptions::new())
    }

    /// Decode, validate overrides as a batch, and check the read contract.
    /// Unknown optional sections make this object read-only.
    pub fn decode_with_config(bytes: &[u8], baseline: &ConfigOptions) -> BrewResult<Self> {
        let mut r = Decoder::object(bytes, TABLE)?;
        let table_id = TableId::from_bytes(r.array()?);
        let format_version = r.u32()?;
        let current_schema_id = r.u32()?;
        let last_column_id = ColumnId::new(r.u32()?);
        let default_partition_spec_id = r.u32()?;
        let default_sort_order_id = r.u32()?;

        let features = r.read_section(FEATURES, |d| {
            Ok(TableFeatures {
                reader: d.set()?,
                writer: d.set()?,
            })
        })?;
        let schemas = r.read_section(SCHEMAS, |d| {
            d.list(5, |d| {
                Ok(TableSchema {
                    id: d.u32()?,
                    columns: d.list(7, |d| {
                        Ok(Column {
                            id: ColumnId::new(d.u32()?),
                            field: Field {
                                name: d.string()?,
                                nullable: d.boolean()?,
                                logical_type: d.logical_type(1)?,
                            },
                        })
                    })?,
                })
            })
        })?;
        let primary_key =
            r.read_section(PRIMARY_KEY, |d| d.list(4, |d| Ok(ColumnId::new(d.u32()?))))?;
        let partition_specs = r.read_section(PARTITION_SPECS, |d| {
            d.list(5, |d| {
                Ok(PartitionSpec {
                    id: d.u32()?,
                    fields: d.list(5, |d| {
                        use PartitionTransform::*;
                        Ok(PartitionField {
                            source_id: ColumnId::new(d.u32()?),
                            transform: match d.byte()? {
                                0 => Identity,
                                1 => Year,
                                2 => Month,
                                3 => Day,
                                4 => Hour,
                                5 => Bucket(d.u32()?),
                                6 => Truncate(d.u32()?),
                                _ => {
                                    return Err(BrewError::corruption(
                                        "unknown partition transform",
                                    ));
                                }
                            },
                        })
                    })?,
                })
            })
        })?;
        let sort_orders = r.read_section(SORT_ORDERS, |d| {
            d.list(5, |d| {
                Ok(SortOrder {
                    id: d.u32()?,
                    fields: d.list(6, |d| {
                        Ok(SortField {
                            source_id: ColumnId::new(d.u32()?),
                            descending: d.boolean()?,
                            nulls_first: d.boolean()?,
                        })
                    })?,
                })
            })
        })?;
        let ttl = if r.peek_tag()? == TTL {
            Some(r.read_section(TTL, |d| {
                Ok(TtlSpec {
                    timestamp_column_id: ColumnId::new(d.u32()?),
                    retention_ms: u64::from_le_bytes(d.array()?),
                })
            })?)
        } else {
            None
        };
        let overrides = r.read_section(PROPERTIES, |d| {
            let mut map = BTreeMap::new();
            for _ in 0..d.count(2)? {
                let key = d.string()?;
                if map.last_key_value().is_some_and(|(k, _)| k >= &key) {
                    return Err(BrewError::corruption("unordered table properties"));
                }
                map.insert(key, d.string()?);
            }
            Ok(map)
        })?;
        let mut last = PROPERTIES & !REQUIRED;
        let unknown_sections = !r.empty();
        while !r.empty() {
            let tag = r.u16()?;
            if tag & !REQUIRED <= last {
                return Err(BrewError::corruption("unordered metadata sections"));
            }
            r.section()?;
            if tag & REQUIRED != 0 {
                return Err(BrewError::unsupported("required metadata section"));
            }
            last = tag;
        }
        let properties = TableConfigOverrides::try_from_map(baseline, overrides)?;
        let mut metadata = Self::try_new(TableMetadataParts {
            table_id,
            format_version,
            current_schema_id,
            last_column_id,
            default_partition_spec_id,
            default_sort_order_id,
            features,
            schemas,
            primary_key,
            partition_specs,
            sort_orders,
            ttl,
            properties,
        })
        .map_err(|err| {
            if err.kind() == ErrorKind::Unsupported {
                err
            } else {
                BrewError::corruption("invalid table metadata").with_source(err)
            }
        })?;
        metadata.unknown_sections = unknown_sections;
        Ok(metadata)
    }
}

impl Encoder {
    fn unit(&mut self, unit: TimeUnit) {
        self.byte(match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 1,
            TimeUnit::Microsecond => 2,
            TimeUnit::Nanosecond => 3,
        });
    }

    fn logical_type(&mut self, ty: &LogicalType, depth: usize) -> BrewResult<()> {
        use LogicalType::*;
        if depth > MAX_DEPTH {
            return Err(BrewError::invalid_input("metadata nesting limit"));
        }
        match ty {
            Null => self.byte(0),
            Bool => self.byte(1),
            Int8 => self.byte(2),
            Int16 => self.byte(3),
            Int32 => self.byte(4),
            Int64 => self.byte(5),
            Int128 => self.byte(6),
            UInt8 => self.byte(7),
            UInt16 => self.byte(8),
            UInt32 => self.byte(9),
            UInt64 => self.byte(10),
            Float32 => self.byte(11),
            Float64 => self.byte(12),
            Decimal128 { precision, scale } => self.bytes(&[13, *precision, *scale as u8]),
            Date32 => self.byte(14),
            Time64(u) => {
                self.byte(15);
                self.unit(*u);
            }
            Timestamp { unit, timezone } => {
                self.byte(16);
                self.unit(*unit);
                self.byte(timezone.is_some().into());
                if let Some(tz) = timezone {
                    self.string(tz)?;
                }
            }
            Interval => self.byte(17),
            Uuid => self.byte(18),
            Utf8 => self.byte(19),
            Binary => self.byte(20),
            FixedSizeBinary(n) => {
                self.byte(21);
                self.u32(*n);
            }
            List(t) => {
                self.byte(22);
                self.logical_type(t, depth + 1)?;
            }
            Struct(fields) => {
                self.byte(23);
                self.count(fields.len())?;
                for f in fields {
                    self.string(&f.name)?;
                    self.byte(f.nullable.into());
                    self.logical_type(&f.data_type, depth + 1)?;
                }
            }
        }
        Ok(())
    }
}

impl Decoder<'_> {
    fn read_section<T>(
        &mut self,
        tag: u16,
        read: impl FnOnce(&mut Self) -> BrewResult<T>,
    ) -> BrewResult<T> {
        if self.u16()? != tag {
            return Err(BrewError::corruption(
                "missing or unordered metadata section",
            ));
        }
        let mut payload = self.section()?;
        let value = read(&mut payload)?;
        if !payload.empty() {
            return Err(BrewError::corruption("trailing metadata section bytes"));
        }
        Ok(value)
    }

    fn set(&mut self) -> BrewResult<BTreeSet<String>> {
        let mut set = BTreeSet::new();
        for _ in 0..self.count(1)? {
            let name = self.string()?;
            if set.last().is_some_and(|s| s >= &name) {
                return Err(BrewError::corruption("unordered table features"));
            }
            set.insert(name);
        }
        Ok(set)
    }

    fn unit(&mut self) -> BrewResult<TimeUnit> {
        Ok(match self.byte()? {
            0 => TimeUnit::Second,
            1 => TimeUnit::Millisecond,
            2 => TimeUnit::Microsecond,
            3 => TimeUnit::Nanosecond,
            _ => return Err(BrewError::corruption("invalid temporal unit")),
        })
    }

    fn logical_type(&mut self, depth: usize) -> BrewResult<LogicalType> {
        use LogicalType::*;
        if depth > MAX_DEPTH {
            return Err(BrewError::corruption("metadata nesting limit"));
        }
        Ok(match self.byte()? {
            0 => Null,
            1 => Bool,
            2 => Int8,
            3 => Int16,
            4 => Int32,
            5 => Int64,
            6 => Int128,
            7 => UInt8,
            8 => UInt16,
            9 => UInt32,
            10 => UInt64,
            11 => Float32,
            12 => Float64,
            13 => Decimal128 {
                precision: self.byte()?,
                scale: self.byte()? as i8,
            },
            14 => Date32,
            15 => Time64(self.unit()?),
            16 => Timestamp {
                unit: self.unit()?,
                timezone: if self.boolean()? {
                    Some(self.string()?)
                } else {
                    None
                },
            },
            17 => Interval,
            18 => Uuid,
            19 => Utf8,
            20 => Binary,
            21 => FixedSizeBinary(self.u32()?),
            22 => List(Box::new(self.logical_type(depth + 1)?)),
            23 => Struct(self.list(3, |d| {
                Ok(StructField {
                    name: d.string()?,
                    nullable: d.boolean()?,
                    data_type: d.logical_type(depth + 1)?,
                })
            })?),
            _ => return Err(BrewError::corruption("unknown logical type")),
        })
    }
}
