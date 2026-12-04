use std::{
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use sha2::{Digest, Sha256};

use super::*;
use crate::{config::Publication, lake::CagedLayout, services::catalog};

#[test]
fn ingest_archives_artifact_and_records_catalog_metadata_idempotently() -> Result<()> {
    let root = test_root();
    let lake_root = root.join("lake");
    let source_dir = root.join("source");
    std::fs::create_dir_all(&source_dir)?;
    let source = source_dir.join("Official Table.csv");
    let contents = b"competence,value\n2026-11,42\n";
    let expected_sha256 = format!("{:x}", Sha256::digest(contents));
    std::fs::write(&source, contents)?;

    ingest(
        &lake_root,
        "2026-11",
        &source,
        "https://example.test/official-table.csv",
        ArtifactKind::OfficialTable,
        Some("2026-11"),
    )?;

    let layout = CagedLayout::new(&lake_root, Publication::parse("2026-11")?);
    let connection = catalog::open(&layout.catalog_path())?;
    let (relative_path, recorded_name, recorded_sha256, recorded_size): (
        String,
        String,
        String,
        u64,
    ) = connection.query_row(
        "SELECT relative_path, original_name, sha256, size_bytes FROM caged_artifact",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    assert_eq!(recorded_name, "Official Table.csv");
    assert_eq!(recorded_sha256, expected_sha256);
    assert_eq!(recorded_size, contents.len() as u64);
    assert_eq!(std::fs::read(lake_root.join(relative_path))?, contents);

    ingest(
        &lake_root,
        "2026-11",
        &source,
        "https://example.test/official-table.csv",
        ArtifactKind::OfficialTable,
        Some("2026-11"),
    )?;
    let row_count: i64 =
        connection.query_row("SELECT COUNT(*) FROM caged_artifact", [], |row| row.get(0))?;
    assert_eq!(row_count, 1);

    drop(connection);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn ingest_rejects_missing_source_url_before_creating_lake_artifacts() -> Result<()> {
    let root = test_root();
    let source = root.join("artifact.csv");
    std::fs::create_dir_all(&root)?;
    std::fs::write(&source, b"artifact")?;
    let lake_root = root.join("lake");

    let result = ingest(
        &lake_root,
        "2026-11",
        &source,
        "  ",
        ArtifactKind::Microdata,
        None,
    );

    assert!(result.is_err());
    assert!(!lake_root.exists());
    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn test_root() -> PathBuf {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!("iris-caged-test-{unique}"))
}
