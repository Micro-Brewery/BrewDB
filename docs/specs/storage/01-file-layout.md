# Native file layout

## 01.1 Format identity

`brew-storage-cask` writes format 31 and accepts an explicit readable set, currently 22 through 31. The eight-byte file magic is `BREWNV10`. Directory and catalog tags are separate markers; reading the magic suffix as the version is incorrect. [Constants, type tags and reader](../../../crates/brew-storage-cask/src/lib.rs)

Backward readability is limited to layouts the reader explicitly understands. Unknown extension tags can require rejection even when the numeric format is accepted. Optional trailing records do not mean that every old reader can ignore every new record.

The old format-4, format-5, format-7 and format-22 descriptions record individual implementation steps, not four simultaneous current formats. Historical results remain in [early evidence](../perf/storage/early-format-evidence.md).

## 01.2 Header and publication slots

The 80-byte header includes two 28-byte slots beginning at offsets 16 and 44. A slot contains a catalog offset, catalog length, generation and checksum. Generation 1 uses the first slot and later generations alternate.

Opening validates magic and readable version, checks slot spans and directory-size limits and validates the catalog bytes. It selects the highest valid slot, not simply the highest generation number in an unchecked header. If no committed directory is valid, opening fails.

The two slots protect the previous committed catalog while a replacement is published. They do not make unchecked page pointers safe or replace WAL recovery. [Publication and recovery](07-transactions-and-recovery.md)

## 01.3 Catalog and tables

The committed catalog names every table in the file and points to each table's directory. `Catalog::open` loads the catalog; `Catalog::table` opens a named table. A single-table `Reader::open` convenience interface is not a limitation of the database format.

A table directory describes logical fields, rows, stripes, dictionaries, statistics and extension sections. Table generations identify the column data against which derived structures are valid. File/catalog generation and table-data generation have different roles: attaching a section can publish a new catalog without changing every table's rows.

Views, constraints and other persisted catalog information have explicit encodings and support boundaries. They must not be inferred from the existence of a SQL catalog row.

## 01.4 Parts, stripes and pages

| Unit | Purpose |
| --- | --- |
| Execution vector | Current bounded batch of up to 8,192 rows |
| MemoryTable row group | 122,880-row grouping in that in-memory implementation |
| Hot/frozen stripe | 524,288-row stripe in the mutable/frozen directory |
| Native part | Appended chunk with its actual row count recorded |
| Native stripe | Up to 64 parts grouped for directory and column-page placement |
| Stripe column page | One column's part payloads stored together |
| Part index | Per-column lengths/checksums locating individual parts |
| Optional section extent | Opaque checked payload for a derived structure |

The main directory does not repeat every part/column offset. A stripe index holds the finer locations, and sparse access can read the required column's index. Scans can read a whole column extent and slice parts from it.

This is the implemented layout, not the earlier fixed 122,880-row block and sixteen-block superblock proposal. Rows per native part need not equal the maximum vector width.

## 01.5 Validity and types

Pages encode validity separately from values. Type tags in the directory determine interpretation; little-endian fixed-width representations and offset/payload layouts follow the concrete codec. Readers check lengths, offsets and decoded shapes before constructing vectors.

The current format supports scalar and nested types beyond the original scalar-only milestone. Nested persistence does not establish child-column storage or VARIANT shredding. [Type and encoding coverage](04-encoding-and-dictionaries.md)

## 01.6 Checksums and compatibility

Catalogs, table directories, indexes, dictionary blocks and data parts have their own integrity boundaries. Format 31 marks parts using `part_checksum` in the high bit of their encoded length; unmarked older parts use the older checksum. Extent checksums also carry the corresponding distinction.

Writing into a compatible older file preserves its applicable checksum convention where required. A checksum change must be reviewed with both encoder and decoder, existing-format behavior and corruption tests. Hardcoding the version-5 four-lane checksum description as the current algorithm would be wrong.

## 01.7 Row identity and optional structures

Native row ordinals map to recorded part boundaries. Graph links, statistics and projections attach generation-sensitive information rather than modifying arbitrary user columns. Stored sections are not interchangeable with core table pages.

A stale optional section can be ignored when its consumer has a correct fallback. Required directory corruption or selected data-page failure must not become a null value or silently truncated result. [Section contract](08-indexes-and-relationships.md)
