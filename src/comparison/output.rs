use std::{fs::File, path::Path, sync::Arc};

use anyhow::{Context, Result};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use rusqlite::Connection;

use super::cnpj::RULES_VERSION;

const BATCH_SIZE: usize = 4096;

#[derive(Debug, Default)]
pub(super) struct AggregateSummary {
    pub rows: u64,
    pub classified_keys: u64,
    pub active_base: u64,
    pub active_comparison: u64,
}

pub(super) struct OutputSummary {
    pub category_counts: serde_json::Value,
    pub aggregate: AggregateSummary,
}

struct DetailRow {
    cnpj14: String,
    status_base: Option<String>,
    status_comparison: Option<String>,
    active_base: bool,
    active_comparison: bool,
    category: String,
    changed_fields: String,
    uf_base: Option<String>,
    uf_comparison: Option<String>,
    municipality_base: Option<String>,
    municipality_comparison: Option<String>,
    cnae_base: Option<String>,
    cnae_comparison: Option<String>,
    nature_base: Option<String>,
    nature_comparison: Option<String>,
    porte_base: Option<String>,
    porte_comparison: Option<String>,
}

struct AggregateRow {
    category: String,
    uf_base: String,
    uf_comparison: String,
    municipality_base: String,
    municipality_comparison: String,
    cnae_base: String,
    cnae_comparison: String,
    nature_base: String,
    nature_comparison: String,
    key_count: u64,
    active_base: u64,
    active_comparison: u64,
}

pub(super) fn write_outputs(
    db: &Connection,
    details_path: &Path,
    aggregates_path: &Path,
    base_period: &str,
    comparison_period: &str,
    base_silver_run_id: &str,
    comparison_silver_run_id: &str,
    comparison_run_id: &str,
) -> Result<OutputSummary> {
    let categories = write_details(
        db,
        details_path,
        base_period,
        comparison_period,
        base_silver_run_id,
        comparison_silver_run_id,
        comparison_run_id,
    )?;
    let aggregate = write_aggregates(
        db,
        aggregates_path,
        base_period,
        comparison_period,
        comparison_run_id,
    )?;

    Ok(OutputSummary {
        category_counts: serde_json::to_value(categories)?,
        aggregate,
    })
}

fn write_details(
    db: &Connection,
    path: &Path,
    base_period: &str,
    comparison_period: &str,
    base_silver_run_id: &str,
    comparison_silver_run_id: &str,
    comparison_run_id: &str,
) -> Result<std::collections::BTreeMap<String, u64>> {
    let schema = Arc::new(detail_schema());
    let mut writer = new_writer(path, schema.clone())?;
    let mut statement = db.prepare(
        "SELECT cnpj14,status_base,status_newer,active_base,active_newer,
                category,changed_fields,uf_base,uf_newer,municipio_base,
                municipio_newer,cnae_base,cnae_newer,natureza_base,
                natureza_newer,porte_base,porte_newer
         FROM differences ORDER BY cnpj14",
    )?;
    let rows = statement.query_map([], |row| {
        Ok(DetailRow {
            cnpj14: row.get(0)?,
            status_base: row.get(1)?,
            status_comparison: row.get(2)?,
            active_base: row.get(3)?,
            active_comparison: row.get(4)?,
            category: row.get(5)?,
            changed_fields: row.get(6)?,
            uf_base: row.get(7)?,
            uf_comparison: row.get(8)?,
            municipality_base: row.get(9)?,
            municipality_comparison: row.get(10)?,
            cnae_base: row.get(11)?,
            cnae_comparison: row.get(12)?,
            nature_base: row.get(13)?,
            nature_comparison: row.get(14)?,
            porte_base: row.get(15)?,
            porte_comparison: row.get(16)?,
        })
    })?;

    let mut counts = std::collections::BTreeMap::<String, u64>::new();
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    for row in rows {
        let row = row?;
        *counts.entry(row.category.clone()).or_default() += 1;
        batch.push(row);
        if batch.len() == BATCH_SIZE {
            write_detail_batch(
                &mut writer,
                &schema,
                &batch,
                base_period,
                comparison_period,
                base_silver_run_id,
                comparison_silver_run_id,
                comparison_run_id,
            )?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        write_detail_batch(
            &mut writer,
            &schema,
            &batch,
            base_period,
            comparison_period,
            base_silver_run_id,
            comparison_silver_run_id,
            comparison_run_id,
        )?;
    }
    writer.close()?;
    restrict_detail_file_permissions(path)?;
    Ok(counts)
}

fn write_detail_batch(
    writer: &mut ArrowWriter<File>,
    schema: &Arc<Schema>,
    rows: &[DetailRow],
    base_period: &str,
    comparison_period: &str,
    base_silver_run_id: &str,
    comparison_silver_run_id: &str,
    comparison_run_id: &str,
) -> Result<()> {
    let columns: Vec<ArrayRef> = vec![
        string_column(rows.iter().map(|row| Some(row.cnpj14.as_str()))),
        string_column(rows.iter().map(|row| row.status_base.as_deref())),
        string_column(rows.iter().map(|row| row.status_comparison.as_deref())),
        Arc::new(BooleanArray::from(
            rows.iter().map(|row| row.active_base).collect::<Vec<_>>(),
        )),
        Arc::new(BooleanArray::from(
            rows.iter()
                .map(|row| row.active_comparison)
                .collect::<Vec<_>>(),
        )),
        string_column(rows.iter().map(|row| Some(row.category.as_str()))),
        string_column(rows.iter().map(|row| Some(row.changed_fields.as_str()))),
        string_column(rows.iter().map(|row| row.uf_base.as_deref())),
        string_column(rows.iter().map(|row| row.uf_comparison.as_deref())),
        string_column(rows.iter().map(|row| row.municipality_base.as_deref())),
        string_column(
            rows.iter()
                .map(|row| row.municipality_comparison.as_deref()),
        ),
        string_column(rows.iter().map(|row| row.cnae_base.as_deref())),
        string_column(rows.iter().map(|row| row.cnae_comparison.as_deref())),
        string_column(rows.iter().map(|row| row.nature_base.as_deref())),
        string_column(rows.iter().map(|row| row.nature_comparison.as_deref())),
        string_column(rows.iter().map(|row| row.porte_base.as_deref())),
        string_column(rows.iter().map(|row| row.porte_comparison.as_deref())),
        repeated_string(base_period, rows.len()),
        repeated_string(comparison_period, rows.len()),
        repeated_string(base_silver_run_id, rows.len()),
        repeated_string(comparison_silver_run_id, rows.len()),
        repeated_string(comparison_run_id, rows.len()),
        repeated_string(RULES_VERSION, rows.len()),
    ];
    writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
    Ok(())
}

fn write_aggregates(
    db: &Connection,
    path: &Path,
    base_period: &str,
    comparison_period: &str,
    comparison_run_id: &str,
) -> Result<AggregateSummary> {
    let schema = Arc::new(aggregate_schema());
    let mut writer = new_writer(path, schema.clone())?;
    let mut statement = db.prepare(
        "SELECT category,COALESCE(uf_base,''),COALESCE(uf_newer,''),
                COALESCE(municipio_base,''),COALESCE(municipio_newer,''),
                COALESCE(cnae_base,''),COALESCE(cnae_newer,''),
                COALESCE(natureza_base,''),COALESCE(natureza_newer,''),
                COUNT(*),SUM(active_base),SUM(active_newer)
         FROM differences
         GROUP BY category,uf_base,uf_newer,municipio_base,municipio_newer,
                  cnae_base,cnae_newer,natureza_base,natureza_newer
         ORDER BY category,uf_base,municipio_base,cnae_base",
    )?;
    let rows = statement.query_map([], |row| {
        Ok(AggregateRow {
            category: row.get(0)?,
            uf_base: row.get(1)?,
            uf_comparison: row.get(2)?,
            municipality_base: row.get(3)?,
            municipality_comparison: row.get(4)?,
            cnae_base: row.get(5)?,
            cnae_comparison: row.get(6)?,
            nature_base: row.get(7)?,
            nature_comparison: row.get(8)?,
            key_count: row.get(9)?,
            active_base: row.get(10)?,
            active_comparison: row.get(11)?,
        })
    })?;

    let mut summary = AggregateSummary::default();
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    for row in rows {
        let row = row?;
        summary.rows = checked_sum(summary.rows, 1, "aggregate row count")?;
        summary.classified_keys = checked_sum(
            summary.classified_keys,
            row.key_count,
            "aggregate key count",
        )?;
        summary.active_base =
            checked_sum(summary.active_base, row.active_base, "base active count")?;
        summary.active_comparison = checked_sum(
            summary.active_comparison,
            row.active_comparison,
            "comparison active count",
        )?;
        batch.push(row);
        if batch.len() == BATCH_SIZE {
            write_aggregate_batch(
                &mut writer,
                &schema,
                &batch,
                base_period,
                comparison_period,
                comparison_run_id,
            )?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        write_aggregate_batch(
            &mut writer,
            &schema,
            &batch,
            base_period,
            comparison_period,
            comparison_run_id,
        )?;
    }
    writer.close()?;
    Ok(summary)
}

fn write_aggregate_batch(
    writer: &mut ArrowWriter<File>,
    schema: &Arc<Schema>,
    rows: &[AggregateRow],
    base_period: &str,
    comparison_period: &str,
    comparison_run_id: &str,
) -> Result<()> {
    let columns: Vec<ArrayRef> = vec![
        string_column(rows.iter().map(|row| Some(row.category.as_str()))),
        string_column(rows.iter().map(|row| Some(row.uf_base.as_str()))),
        string_column(rows.iter().map(|row| Some(row.uf_comparison.as_str()))),
        string_column(rows.iter().map(|row| Some(row.municipality_base.as_str()))),
        string_column(
            rows.iter()
                .map(|row| Some(row.municipality_comparison.as_str())),
        ),
        string_column(rows.iter().map(|row| Some(row.cnae_base.as_str()))),
        string_column(rows.iter().map(|row| Some(row.cnae_comparison.as_str()))),
        string_column(rows.iter().map(|row| Some(row.nature_base.as_str()))),
        string_column(rows.iter().map(|row| Some(row.nature_comparison.as_str()))),
        Arc::new(UInt64Array::from(
            rows.iter().map(|row| row.key_count).collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from(
            rows.iter().map(|row| row.active_base).collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from(
            rows.iter()
                .map(|row| row.active_comparison)
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            rows.iter()
                .map(|row| absolute_variation(row.active_base, row.active_comparison))
                .collect::<Result<Vec<_>>>()?,
        )),
        Arc::new(Float64Array::from(
            rows.iter()
                .map(|row| percentage_variation(row.active_base, row.active_comparison))
                .collect::<Vec<_>>(),
        )),
        repeated_string(base_period, rows.len()),
        repeated_string(comparison_period, rows.len()),
        repeated_string(comparison_run_id, rows.len()),
    ];
    writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
    Ok(())
}

fn detail_schema() -> Schema {
    let mut fields = vec![
        Field::new("cnpj14", DataType::Utf8, false),
        Field::new("status_base", DataType::Utf8, true),
        Field::new("status_comparacao", DataType::Utf8, true),
        Field::new("ativo_base", DataType::Boolean, false),
        Field::new("ativo_comparacao", DataType::Boolean, false),
        Field::new("categoria_diferenca", DataType::Utf8, false),
        Field::new("campos_alterados", DataType::Utf8, false),
    ];
    for name in [
        "uf_base",
        "uf_comparacao",
        "municipio_rfb_base",
        "municipio_rfb_comparacao",
        "cnae_base",
        "cnae_comparacao",
        "natureza_base",
        "natureza_comparacao",
        "porte_base",
        "porte_comparacao",
    ] {
        fields.push(Field::new(name, DataType::Utf8, true));
    }
    for name in [
        "periodo_base",
        "periodo_comparacao",
        "silver_run_id_base",
        "silver_run_id_comparacao",
        "comparison_run_id",
        "comparison_rules_version",
    ] {
        fields.push(Field::new(name, DataType::Utf8, false));
    }
    Schema::new(fields)
}

fn aggregate_schema() -> Schema {
    Schema::new(
        [
            "categoria_diferenca",
            "uf_base",
            "uf_comparacao",
            "municipio_rfb_base",
            "municipio_rfb_comparacao",
            "cnae_base",
            "cnae_comparacao",
            "natureza_base",
            "natureza_comparacao",
        ]
        .into_iter()
        .map(|name| Field::new(name, DataType::Utf8, false))
        .chain([
            Field::new("quantidade_chaves", DataType::UInt64, false),
            Field::new("ativos_base", DataType::UInt64, false),
            Field::new("ativos_comparacao", DataType::UInt64, false),
            Field::new("variacao_absoluta", DataType::Int64, false),
            Field::new("variacao_percentual", DataType::Float64, true),
        ])
        .chain([
            Field::new("periodo_base", DataType::Utf8, false),
            Field::new("periodo_comparacao", DataType::Utf8, false),
            Field::new("comparison_run_id", DataType::Utf8, false),
        ])
        .collect::<Vec<_>>(),
    )
}

fn new_writer(path: &Path, schema: Arc<Schema>) -> Result<ArrowWriter<File>> {
    Ok(ArrowWriter::try_new(
        File::create(path)?,
        schema,
        Some(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .build(),
        ),
    )?)
}

fn string_column<'a>(values: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(StringArray::from(values.collect::<Vec<_>>()))
}

fn repeated_string(value: &str, count: usize) -> ArrayRef {
    Arc::new(StringArray::from(vec![value; count]))
}

fn checked_sum(current: u64, value: u64, name: &str) -> Result<u64> {
    current
        .checked_add(value)
        .with_context(|| format!("{name} overflow"))
}

pub(super) fn absolute_variation(base: u64, comparison: u64) -> Result<i64> {
    let base = i64::try_from(base).context("base count exceeds PostgreSQL BIGINT")?;
    let comparison =
        i64::try_from(comparison).context("comparison count exceeds PostgreSQL BIGINT")?;
    comparison
        .checked_sub(base)
        .context("absolute variation exceeds PostgreSQL BIGINT")
}

pub(super) fn percentage_variation(base: u64, comparison: u64) -> Option<f64> {
    (base != 0).then(|| (comparison as f64 - base as f64) / base as f64 * 100.0)
}

#[cfg(unix)]
fn restrict_detail_file_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
fn restrict_detail_file_permissions(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variation_uses_null_for_zero_denominator() -> Result<()> {
        assert_eq!(absolute_variation(12, 17)?, 5);
        assert_eq!(absolute_variation(17, 12)?, -5);
        assert_eq!(percentage_variation(0, 12), None);
        assert_eq!(percentage_variation(20, 30), Some(50.0));
        Ok(())
    }
}
