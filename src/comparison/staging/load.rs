use std::{fs::File, io::Write, path::Path};

use anyhow::{Context, Result, bail};
use arrow_array::{Array, RecordBatch, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use super::super::snapshot::{Snapshot, safe_artifact_path};

pub(super) const FIELDS: [&str; 10] = [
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

#[derive(Serialize)]
struct ComparisonReject {
    period: String,
    source_file: String,
    source_sha256: String,
    source_record_number: String,
    reason: String,
}

pub(in crate::comparison) fn load_snapshot(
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
