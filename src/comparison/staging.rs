use std::{fs::File, io::Write, path::Path};

use anyhow::{Context, Result, bail};
use arrow_array::{Array, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use super::cnpj::{Snapshot, safe_artifact_path};

const FIELDS: [&str; 10] = [
    "cnpj14",
    "situacao_cadastral",
    "uf",
    "municipio_rfb",
    "cnae_principal",
    "natureza_juridica",
    "porte",
    "source_file",
    "source_sha256",
    "source_record_number",
];

pub(super) fn initialize_comparison_db(db: &Connection) -> Result<()> {
    db.execute_batch(
        "PRAGMA journal_mode=OFF;
         PRAGMA synchronous=OFF;
         CREATE TABLE base (
             cnpj14 TEXT PRIMARY KEY,
             status TEXT NOT NULL,
             uf TEXT NOT NULL,
             municipio TEXT NOT NULL,
             cnae TEXT NOT NULL,
             natureza TEXT NOT NULL,
             porte TEXT NOT NULL
         );
         CREATE TABLE newer (
             cnpj14 TEXT PRIMARY KEY,
             status TEXT NOT NULL,
             uf TEXT NOT NULL,
             municipio TEXT NOT NULL,
             cnae TEXT NOT NULL,
             natureza TEXT NOT NULL,
             porte TEXT NOT NULL
         );
         CREATE TABLE differences (
             cnpj14 TEXT PRIMARY KEY,
             status_base TEXT,
             status_newer TEXT,
             active_base INTEGER NOT NULL,
             active_newer INTEGER NOT NULL,
             category TEXT NOT NULL,
             changed_fields TEXT NOT NULL,
             uf_base TEXT,
             uf_newer TEXT,
             municipio_base TEXT,
             municipio_newer TEXT,
             cnae_base TEXT,
             cnae_newer TEXT,
             natureza_base TEXT,
             natureza_newer TEXT,
             porte_base TEXT,
             porte_newer TEXT
         );",
    )?;
    Ok(())
}

#[derive(Serialize)]
struct ComparisonReject {
    period: String,
    source_file: String,
    source_sha256: String,
    source_record_number: String,
    reason: String,
}

pub(super) fn load_snapshot(
    db: &mut Connection,
    snapshot: &Snapshot,
    table: &str,
    quarantine_path: &Path,
) -> Result<u64> {
    let mut invalid_rows = 0;
    let mut quarantine = File::create(quarantine_path)?;
    let insert_sql = format!(
        "INSERT INTO {table} (cnpj14,status,uf,municipio,cnae,natureza,porte)
         VALUES (?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(cnpj14) DO NOTHING"
    );
    let mut insert = db.prepare(&insert_sql)?;
    let manifest_path = snapshot.dir.join("silver_manifest.json");
    let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(manifest_path)?)?;

    for artifact in manifest["artifacts"]
        .as_array()
        .context("Silver manifest artifacts missing")?
    {
        let relative = artifact["path"].as_str().context("artifact path missing")?;
        let path = safe_artifact_path(&snapshot.dir, relative)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?.build()?;

        for batch in reader {
            let batch = batch?;
            let columns = read_string_columns(&batch, &path)?;
            let transaction = db.unchecked_transaction()?;

            for row_index in 0..batch.num_rows() {
                if has_null_comparison_field(&columns, row_index) {
                    write_reject(
                        &mut quarantine,
                        snapshot,
                        &columns,
                        row_index,
                        "missing_comparison_field",
                    )?;
                    invalid_rows += 1;
                    continue;
                }

                let key = columns[0].value(row_index);
                if !crate::domain::is_valid_cnpj14(key) {
                    write_reject(
                        &mut quarantine,
                        snapshot,
                        &columns,
                        row_index,
                        "invalid_cnpj14",
                    )?;
                    invalid_rows += 1;
                    continue;
                }

                let inserted = insert.execute(params![
                    key,
                    columns[1].value(row_index),
                    columns[2].value(row_index),
                    columns[3].value(row_index),
                    columns[4].value(row_index),
                    columns[5].value(row_index),
                    columns[6].value(row_index),
                ])?;
                if inserted == 0 {
                    let previous = find_existing(&transaction, table, key)?
                        .context("duplicate insert did not find its existing CNPJ14")?;
                    let current = (1..=6)
                        .map(|column| columns[column].value(row_index).to_owned())
                        .collect::<Vec<_>>();
                    let reason = if previous == current {
                        "duplicate_cnpj14"
                    } else {
                        "conflicting_duplicate_cnpj14"
                    };
                    write_reject(&mut quarantine, snapshot, &columns, row_index, reason)?;
                    bail!(
                        "{reason} in {} at source record {} (quarantine: {})",
                        path.display(),
                        columns[9].value(row_index),
                        quarantine_path.display()
                    )
                }
            }
            transaction.commit()?;
        }
    }

    Ok(invalid_rows)
}

fn read_string_columns<'a>(
    batch: &'a RecordBatch,
    artifact_path: &Path,
) -> Result<Vec<&'a StringArray>> {
    FIELDS
        .iter()
        .map(|name| {
            let index = batch
                .schema()
                .index_of(name)
                .with_context(|| format!("{} lacks {name}", artifact_path.display()))?;
            batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .with_context(|| format!("Silver field {name} must be UTF-8"))
        })
        .collect()
}

fn has_null_comparison_field(columns: &[&StringArray], row_index: usize) -> bool {
    columns.iter().any(|column| column.is_null(row_index))
        || (0..10).any(|index| columns[index].value(row_index).is_empty())
}

fn write_reject(
    writer: &mut File,
    snapshot: &Snapshot,
    columns: &[&StringArray],
    row_index: usize,
    reason: &str,
) -> Result<()> {
    let value = |index: usize, fallback: &str| -> String {
        if columns[index].is_null(row_index) {
            fallback.to_owned()
        } else {
            columns[index].value(row_index).to_owned()
        }
    };
    serde_json::to_writer(
        &mut *writer,
        &ComparisonReject {
            period: snapshot.period.clone(),
            source_file: value(7, "unknown"),
            source_sha256: value(8, "unknown"),
            source_record_number: value(9, "unknown"),
            reason: reason.to_owned(),
        },
    )?;
    writer.write_all(b"\n")?;
    Ok(())
}

fn find_existing(
    transaction: &rusqlite::Transaction<'_>,
    table: &str,
    key: &str,
) -> Result<Option<Vec<String>>> {
    let query =
        format!("SELECT status,uf,municipio,cnae,natureza,porte FROM {table} WHERE cnpj14=?1");
    transaction
        .query_row(&query, [key], |row| {
            (0..6).map(|index| row.get(index)).collect()
        })
        .optional()
        .map_err(Into::into)
}

pub(super) fn insert_differences(db: &Connection) -> Result<()> {
    let mut query=db.prepare("SELECT b.cnpj14,b.status,b.uf,b.municipio,b.cnae,b.natureza,b.porte,n.status,n.uf,n.municipio,n.cnae,n.natureza,n.porte FROM base b LEFT JOIN newer n USING(cnpj14) UNION ALL SELECT n.cnpj14,NULL,NULL,NULL,NULL,NULL,NULL,n.status,n.uf,n.municipio,n.cnae,n.natureza,n.porte FROM newer n LEFT JOIN base b USING(cnpj14) WHERE b.cnpj14 IS NULL")?;
    let rows = query.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Option<String>>(1)?,
            r.get::<_, Option<String>>(2)?,
            r.get::<_, Option<String>>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, Option<String>>(6)?,
            r.get::<_, Option<String>>(7)?,
            r.get::<_, Option<String>>(8)?,
            r.get::<_, Option<String>>(9)?,
            r.get::<_, Option<String>>(10)?,
            r.get::<_, Option<String>>(11)?,
            r.get::<_, Option<String>>(12)?,
        ))
    })?;
    let mut insert=db.prepare("INSERT INTO differences VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)")?;
    for row in rows {
        let v = row?;
        let changed = changed_fields(
            (&v.2, &v.3, &v.4, &v.5, &v.6),
            (&v.8, &v.9, &v.10, &v.11, &v.12),
            v.1.as_deref(),
            v.7.as_deref(),
        );
        let (active_base, active_newer) =
            (v.1.as_deref() == Some("02"), v.7.as_deref() == Some("02"));
        let category = classify(v.1.as_deref(), v.7.as_deref(), &changed);
        insert.execute(params![
            v.0,
            v.1,
            v.7,
            active_base as i32,
            active_newer as i32,
            category,
            changed.join(","),
            v.2,
            v.8,
            v.3,
            v.9,
            v.4,
            v.10,
            v.5,
            v.11,
            v.6,
            v.12
        ])?;
    }
    Ok(())
}

fn classify(status_base: Option<&str>, status_new: Option<&str>, changed: &[&str]) -> &'static str {
    match (status_base, status_new) {
        (Some(a), Some(b)) if a != b => "situacao_mudou",
        (Some(_), Some(_)) if !changed.is_empty() => "atributo_cadastral_mudou",
        (Some("02"), Some("02")) => "ativo_nas_duas",
        (Some(_), Some(_)) => "presente_nas_duas",
        (Some("02"), None) => "ativo_apenas_base",
        (Some(_), None) => "inativo_apenas_base",
        (None, Some("02")) => "ativo_apenas_comparacao",
        (None, Some(_)) => "inativo_apenas_comparacao",
        _ => "nao_comparavel",
    }
}
fn changed_fields(
    base: (
        &Option<String>,
        &Option<String>,
        &Option<String>,
        &Option<String>,
        &Option<String>,
    ),
    new: (
        &Option<String>,
        &Option<String>,
        &Option<String>,
        &Option<String>,
        &Option<String>,
    ),
    status_base: Option<&str>,
    status_new: Option<&str>,
) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if matches!((status_base, status_new), (Some(base), Some(new)) if base != new) {
        fields.push("situacao_cadastral")
    }
    if field_changed(base.0, new.0) {
        fields.push("territorio_uf")
    }
    if field_changed(base.1, new.1) {
        fields.push("territorio_municipio")
    }
    if field_changed(base.2, new.2) {
        fields.push("cnae")
    }
    if field_changed(base.3, new.3) {
        fields.push("natureza_juridica")
    }
    if field_changed(base.4, new.4) {
        fields.push("porte")
    }
    fields
}

fn field_changed(base: &Option<String>, comparison: &Option<String>) -> bool {
    matches!((base.as_deref(), comparison.as_deref()), (Some(base), Some(comparison)) if base != comparison)
}
#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use chrono::Utc;
    use parquet::arrow::ArrowWriter;
    use std::path::PathBuf;
    use std::sync::Arc;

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
            (&base[0], &base[1], &base[2], &base[3], &base[4]),
            (
                &comparison[0],
                &comparison[1],
                &comparison[2],
                &comparison[3],
                &comparison[4],
            ),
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
            (&base[0], &base[1], &base[2], &base[3], &base[4]),
            (&absent[0], &absent[1], &absent[2], &absent[3], &absent[4]),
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
}
