//! Check the committed corpus without downloading or compiling upstream Vortex.
use brew_vortex::VortexReader;
use serde_json::Value;
use std::{collections::BTreeSet, fs, path::Path, sync::Arc};

#[test]
fn immutable_official_files_match_the_inventory() {
    let manifest: Value = serde_json::from_str(include_str!("fixtures/manifest.json")).unwrap();
    let edition = manifest["edition"].as_str().unwrap();
    assert_eq!(edition, "core2026.08.3");
    assert_eq!(manifest["vortex"], "0.99.0");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(edition);
    let mut files = BTreeSet::new();
    for case in manifest["files"].as_array().unwrap() {
        let name = case["file"].as_str().unwrap();
        assert!(files.insert(name.to_owned()), "duplicate fixture {name}");
        let bytes = fs::read(root.join(name)).unwrap();
        assert_eq!(
            case["crc32"],
            format!("{:08x}", crc32fast::hash(&bytes)),
            "{name}"
        );
        let reader = VortexReader::open(Arc::from(bytes)).unwrap();
        assert_eq!(case["rows"], reader.row_count(), "{name}");
        let schema = reader
            .schema()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        assert_eq!(case["schema"], serde_json::json!(schema), "{name}");
        let columns = (0..schema.len()).collect::<Vec<_>>();
        reader
            .read(&columns, 0..reader.row_count())
            .unwrap()
            .validate_against(reader.schema())
            .unwrap();
    }
    let actual = fs::read_dir(root)
        .unwrap()
        .map(|p| p.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".vortex"))
        .collect::<BTreeSet<_>>();
    assert!(!actual.is_empty());
    assert_eq!(files, actual, "update the inventory when adding fixtures");
}
