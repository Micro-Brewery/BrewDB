# External files and native mirrors

## 09.1 Separate paths

Native database tables, direct external-format scans and cached native mirrors are different storage paths. SQL mentioning a Parquet filename can bind to either direct decoding or a valid mirror.

CSV, JSON and Parquet readers retain their own type, option and projection behavior. The Parquet mirror mechanism does not establish an equivalent cache for every external format or remote source. [Parquet](../../../crates/brew-formats/src/parquet/mod.rs), [CSV](../../../crates/brew-formats/src/csv/mod.rs), [JSON](../../../crates/brew-formats/src/json/mod.rs)

## 09.2 Mirror lifecycle

An admitted mirror is a native table representing what a particular Parquet file returns under the supported options. The database can build or reopen it, and the catalog holds it outside user-visible schemas. User CHECKPOINT and SHOW TABLES do not treat it as a user-created table. [Builder](../../../crates/brew-engine/src/mirror.rs), [catalog](../../../crates/brew-catalog/src/mirror.rs)

A missing mirror can require a conversion load before the query, so first-use latency and warmed mirror-query time are different measurements. The original external file remains the source of truth.

## 09.3 Identity and invalidation

The cache key includes file path, filesystem stamp, supported read options, Parquet footer bytes and native content-name/version information. The catalog checks the file stamp when reusing a held mirror; building also checks whether the file changed while read.

The stamp includes device/inode where available, size and modification time. Footer naming is not a hash of every Parquet data page. Tests and claims must describe this implemented invalidation scope rather than promising arbitrary content-change detection independent of file identity and stamps.

A source that changes or cannot provide the required local-file identity must not silently reuse an old table. A failed or unsupported mirror request retains the applicable direct-reader behavior rather than inventing rows.

## 09.4 Controls and location

Mirroring is enabled by default unless `BREW_PARQUET_MIRROR=0`. The default row threshold is `1 << 20`, configurable through `BREW_MIRROR_ROWS` or the config API. Admission still depends on the bound read shape and source. [Config](../../../crates/brew-engine/src/config.rs)

`BREW_MIRROR_DIR` selects a directory. Otherwise the implementation uses the platform cache convention available to it, including XDG cache or the user's cache directory. A mirror is derived cache state, not part of the user's database schema.

The build uses the opening database's thread and memory configuration with mirroring disabled recursively. The resulting reader participates in native page retention and statement-lifecycle hints.

## 09.5 Performance configuration

To measure the direct Parquet decoder, explicitly disable mirroring and record any other decoded/OS cache state. To measure mirrors, record whether conversion was included, whether a mirror already existed, its native identity and the source stamp.

A four-path comparison includes each engine's native database and external-file path. A cached-native run must be labeled as such instead of being attributed to repeated Parquet decoding. Different configurations answer different performance questions.

Historical mirror results retain their original measurements under [storage evidence](../perf/storage/00-README.md). They are not current full-suite results for this checkout.

## 09.6 Verification

Exercise initial creation, reuse, option differences, source replacement, size/timestamp changes, changes during build, disabled mode and unsupported admission. Record the actual bound source and file accesses.

[Shell mirror tests](../../../crates/brew-cli/tests/mirror.rs) exercise user-facing behavior. New cache-key changes need invalidation tests; faster reuse with stale results is not a valid optimization.
