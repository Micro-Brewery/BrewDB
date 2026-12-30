//! Contract tests for `brew-formats` relocated types (`FileFormat`, `FileSource`, `ExternalFileStats`).

use brew_common::{ErrorKind, StorageLocation};
use brew_formats::{ExternalFileStats, FileFormat, FileSource};
use brew_runtime::CachePolicy;

#[test]
fn file_format_from_str_extension_and_file_source_routing() {
    assert_eq!("vortex".parse::<FileFormat>().unwrap(), FileFormat::Vortex);
    assert_eq!(
        "PARQUET".parse::<FileFormat>().unwrap(),
        FileFormat::Parquet
    );
    assert_eq!("csv".parse::<FileFormat>().unwrap(), FileFormat::Csv);
    assert_eq!("json".parse::<FileFormat>().unwrap(), FileFormat::Json);
    assert_eq!("jsonl".parse::<FileFormat>().unwrap(), FileFormat::Ndjson);
    assert_eq!("arrow".parse::<FileFormat>().unwrap(), FileFormat::ArrowIpc);
    assert_eq!(
        "arrow_ipc".parse::<FileFormat>().unwrap(),
        FileFormat::ArrowIpc
    );
    assert_eq!(
        "unknown".parse::<FileFormat>().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    assert_eq!(
        FileFormat::from_extension(".vortex"),
        Some(FileFormat::Vortex)
    );
    assert_eq!(FileFormat::from_extension("pq"), Some(FileFormat::Parquet));

    let loc = StorageLocation::parse("s3://my-bucket/ext/data.vortex").unwrap();
    let ext_vortex = FileSource::external_raw(loc.clone(), FileFormat::Vortex)
        .with_byte_size(4096)
        .with_etag("etag-1");
    assert!(!ext_vortex.uses_shared_buffer_cache());
    assert_eq!(ext_vortex.cache_policy, CachePolicy::BypassCache);
    assert_eq!(ext_vortex.location, loc);

    let cached_src = FileSource::new(loc, FileFormat::Vortex, CachePolicy::SharedCache);
    assert!(cached_src.uses_shared_buffer_cache());

    let stats = ExternalFileStats {
        row_count: None,
        uncompressed_bytes: None,
        on_disk_bytes: 8192,
    };
    assert_eq!(stats.on_disk_bytes, 8192);
}
