use super::super::snapshot::Snapshot;
use super::difference::{Attributes, changed_fields, classify};
use super::load::FIELDS;
use super::*;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use chrono::Utc;
use parquet::arrow::ArrowWriter;
use rusqlite::Connection;
use std::sync::Arc;
use std::{
    fs::File,
    path::{Path, PathBuf},
};

#[test]
fn classifies_observed_changes_with_conservative_labels() {
    assert_eq!(classify(Some("02"), None, &[]), "ativo_apenas_base");
    assert_eq!(classify(None, Some("02"), &[]), "ativo_apenas_comparacao");
    assert_eq!(
        classify(Some("02"), Some("01"), &["situacao_cadastral"]),
        "situacao_mudou"
    );
    assert_eq!(
        classify(Some("02"), Some("02"), &["cnae"]),
        "atributo_cadastral_mudou"
    );
    assert_eq!(classify(Some("01"), Some("01"), &[]), "presente_nas_duas");
}

#[test]
fn changed_fields_include_situation_and_cadastral_attributes() {
    let base = [
        Some("AL".to_owned()),
        Some("0001".to_owned()),
        Some("6201501".to_owned()),
        Some("0001".to_owned()),
        Some("01".to_owned()),
    ];
    let comparison = [
        Some("BA".to_owned()),
        Some("0002".to_owned()),
        Some("6201502".to_owned()),
        Some("0002".to_owned()),
        Some("03".to_owned()),
    ];
    let changed = changed_fields(
        Attributes {
            uf: &base[0],
            municipality: &base[1],
            cnae: &base[2],
            legal_nature: &base[3],
            company_size: &base[4],
        },
        Attributes {
            uf: &comparison[0],
            municipality: &comparison[1],
            cnae: &comparison[2],
            legal_nature: &comparison[3],
            company_size: &comparison[4],
        },
        Some("02"),
        Some("01"),
    );
    assert_eq!(
        changed,
        [
            "situacao_cadastral",
            "territorio_uf",
            "territorio_municipio",
            "cnae",
            "natureza_juridica",
            "porte",
        ]
    );
}

#[test]
fn absence_in_a_snapshot_is_not_reported_as_an_attribute_change() {
    let base = [
        Some("AL".to_owned()),
        Some("0001".to_owned()),
        Some("6201501".to_owned()),
        Some("0001".to_owned()),
        Some("01".to_owned()),
    ];
    let absent = [None, None, None, None, None];
    let changed = changed_fields(
        Attributes {
            uf: &base[0],
            municipality: &base[1],
            cnae: &base[2],
            legal_nature: &base[3],
            company_size: &base[4],
        },
        Attributes {
            uf: &absent[0],
            municipality: &absent[1],
            cnae: &absent[2],
            legal_nature: &absent[3],
            company_size: &absent[4],
        },
        Some("02"),
        None,
    );
    assert!(changed.is_empty());
}

#[test]
fn invalid_cnpj_is_quarantined_with_source_lineage() -> Result<()> {
    let root = test_directory("invalid-cnpj");
    let snapshot = write_snapshot_fixture(
        &root,
        &[
            [
                "00000001000101",
                "02",
                "AL",
                "0001",
                "6201501",
                "0001",
                "01",
                "Estabelecimentos0.zip",
                "sha-valid",
                "501",
            ],
            [
                "0000000100010X",
                "02",
                "AL",
                "0001",
                "6201501",
                "0001",
                "01",
                "Estabelecimentos0.zip",
                "sha-invalid",
                "502",
            ],
        ],
    )?;
    let mut database = Connection::open_in_memory()?;
    initialize_comparison_db(&database)?;
    let quarantine_path = root.join("quarantine.jsonl");
    let invalid = load_snapshot(&mut database, &snapshot, "base", &quarantine_path)?;

    assert_eq!(invalid, 1);
    let valid_rows =
        database.query_row("SELECT COUNT(*) FROM base", [], |row| row.get::<_, u64>(0))?;
    assert_eq!(valid_rows, 1);
    let quarantine = std::fs::read_to_string(&quarantine_path)?;
    assert!(quarantine.contains("Estabelecimentos0.zip"));
    assert!(quarantine.contains("502"));
    assert!(quarantine.contains("invalid_cnpj14"));

    drop(database);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn conflicting_duplicate_cnpj_blocks_snapshot_load() -> Result<()> {
    let root = test_directory("duplicate-cnpj");
    let snapshot = write_snapshot_fixture(
        &root,
        &[
            [
                "00000001000101",
                "02",
                "AL",
                "0001",
                "6201501",
                "0001",
                "01",
                "Estabelecimentos0.zip",
                "sha-1",
                "601",
            ],
            [
                "00000001000101",
                "02",
                "AL",
                "0001",
                "6201501",
                "0001",
                "03",
                "Estabelecimentos1.zip",
                "sha-2",
                "602",
            ],
        ],
    )?;
    let mut database = Connection::open_in_memory()?;
    initialize_comparison_db(&database)?;
    let quarantine_path = root.join("quarantine.jsonl");
    let error = load_snapshot(&mut database, &snapshot, "base", &quarantine_path)
        .expect_err("conflicting duplicate must block the snapshot");

    assert!(error.to_string().contains("conflicting_duplicate_cnpj14"));
    let quarantine = std::fs::read_to_string(&quarantine_path)?;
    assert!(quarantine.contains("conflicting_duplicate_cnpj14"));
    assert!(quarantine.contains("602"));

    drop(database);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn test_directory(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "iris-comparison-{name}-{}",
        Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ))
}

fn write_snapshot_fixture(root: &Path, rows: &[[&str; 10]]) -> Result<Snapshot> {
    let artifact_dir = root.join("uf=AL");
    std::fs::create_dir_all(&artifact_dir)?;
    let schema = Arc::new(Schema::new(
        FIELDS
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let columns = (0..FIELDS.len())
        .map(|column_index| {
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| Some(row[column_index]))
                    .collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect();
    let artifact_path = artifact_dir.join("part.parquet");
    let mut writer = ArrowWriter::try_new(File::create(&artifact_path)?, schema.clone(), None)?;
    writer.write(&RecordBatch::try_new(schema, columns)?)?;
    writer.close()?;
    std::fs::write(
        root.join("silver_manifest.json"),
        serde_json::to_vec(&serde_json::json!({
            "artifacts": [{"path": "uf=AL/part.parquet"}]
        }))?,
    )?;

    Ok(Snapshot {
        period: "2026-11".into(),
        silver_run_id: "fixture-silver".into(),
        gold_run_id: "fixture-gold".into(),
        dir: root.to_path_buf(),
        silver_manifest_sha256: String::new(),
        gold_manifest_sha256: String::new(),
        gold_active: 0,
        silver_rows: rows.len() as u64,
        cnae_dimension: "unavailable".into(),
        municipality_mapping: "pending".into(),
        cnae_unmapped_active: 0,
        municipality_pending_active: 0,
        bronze_inputs: Vec::new(),
        silver_schema_version: "1".into(),
        gold_schema_version: "1".into(),
    })
}
