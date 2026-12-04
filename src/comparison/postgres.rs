use std::{fs::File, path::Path};

use anyhow::{Context, Result, bail};
use arrow_array::{Array, StringArray, UInt64Array};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use postgres::{Client, NoTls};

pub(super) struct ActiveGoldSnapshot {
    pub gold_run_id: String,
    pub silver_run_id: String,
    pub manifest_sha256: String,
}

pub(super) struct ComparisonPublication<'a> {
    pub comparison_run_id: &'a str,
    pub base_period: &'a str,
    pub comparison_period: &'a str,
    pub base_silver_run_id: &'a str,
    pub comparison_silver_run_id: &'a str,
    pub base_gold_run_id: &'a str,
    pub comparison_gold_run_id: &'a str,
    pub code_version: &'a str,
    pub rules_version: &'a str,
    pub manifest_sha256: &'a str,
}

pub(super) fn active_gold_snapshot(period: &str) -> Result<ActiveGoldSnapshot> {
    let database_url = std::env::var("DATABASE_URL")
        .context("DATABASE_URL is required to resolve published M2 snapshots")?;
    let mut client = Client::connect(&database_url, NoTls)
        .context("connecting to PostgreSQL to resolve Gold snapshot")?;
    let row = client
        .query_opt(
            "SELECT p.gold_run_id, m.silver_run_id, m.manifest_sha256 \
             FROM gold.dataset_publication p \
             JOIN gold.run_metadata m ON m.gold_run_id = p.gold_run_id \
             WHERE p.dataset = 'cnpj_active_establishments' \
               AND p.publication = $1 \
               AND m.publication = p.publication \
               AND m.schema_version = '1' \
               AND m.status = 'published'",
            &[&period],
        )?
        .with_context(|| format!("no published Gold pointer for CNPJ snapshot {period}"))?;

    Ok(ActiveGoldSnapshot {
        gold_run_id: row.get(0),
        silver_run_id: row.get(1),
        manifest_sha256: row.get(2),
    })
}

pub(super) fn publish(
    publication: ComparisonPublication<'_>,
    directory: &Path,
    expected_aggregate_rows: u64,
) -> Result<()> {
    let database_url = std::env::var("DATABASE_URL")
        .context("DATABASE_URL required for PostgreSQL publication")?;
    let mut client = Client::connect(&database_url, NoTls)?;
    client.batch_execute(include_str!("../../migrations/postgres/001_gold.sql"))?;
    client.batch_execute(include_str!(
        "../../migrations/postgres/002_gold_snapshot_history.sql"
    ))?;
    client.batch_execute(include_str!("../../migrations/postgres/003_comparison.sql"))?;

    let mut transaction = client.transaction()?;
    transaction.batch_execute(
        "CREATE TEMP TABLE comparison_stage \
         (LIKE gold.fato_variacao_estabelecimentos INCLUDING DEFAULTS) \
         ON COMMIT DROP",
    )?;
    let aggregate_path = directory.join("agregados_variacao_estabelecimentos.parquet");
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(aggregate_path)?)?.build()?;
    let insert_stage = transaction.prepare(
        "INSERT INTO comparison_stage (
            periodo_base, periodo_comparacao, categoria_diferenca,
            uf_base, uf_comparacao, municipio_rfb_base, municipio_rfb_comparacao,
            cnae_base, cnae_comparacao, natureza_base, natureza_comparacao,
            quantidade_chaves, ativos_base, ativos_comparacao,
            variacao_absoluta, variacao_percentual,
            comparison_run_id, comparison_rules_version
         ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18
         )",
    )?;
    let mut staged_rows = 0_u64;

    for batch in reader {
        let batch = batch?;
        for row_index in 0..batch.num_rows() {
            let string_value = |column_name: &str| -> Result<&str> {
                let column_index = batch.schema().index_of(column_name)?;
                let values = batch
                    .column(column_index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("aggregate column expected UTF-8")?;
                if values.is_null(row_index) {
                    bail!("aggregate column {column_name} cannot be null")
                }
                Ok(values.value(row_index))
            };
            let count_value = |column_name: &str| -> Result<i64> {
                let column_index = batch.schema().index_of(column_name)?;
                let values = batch
                    .column(column_index)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .context("aggregate count expected uint64")?;
                i64::try_from(values.value(row_index))
                    .with_context(|| format!("{column_name} exceeds PostgreSQL BIGINT"))
            };
            let absolute_variation = int64_value(&batch, "variacao_absoluta", row_index)?;
            let percentage_variation = float64_value(&batch, "variacao_percentual", row_index)?;
            transaction.execute(
                &insert_stage,
                &[
                    &string_value("periodo_base")?,
                    &string_value("periodo_comparacao")?,
                    &string_value("categoria_diferenca")?,
                    &string_value("uf_base")?,
                    &string_value("uf_comparacao")?,
                    &string_value("municipio_rfb_base")?,
                    &string_value("municipio_rfb_comparacao")?,
                    &string_value("cnae_base")?,
                    &string_value("cnae_comparacao")?,
                    &string_value("natureza_base")?,
                    &string_value("natureza_comparacao")?,
                    &count_value("quantidade_chaves")?,
                    &count_value("ativos_base")?,
                    &count_value("ativos_comparacao")?,
                    &absolute_variation,
                    &percentage_variation,
                    &publication.comparison_run_id,
                    &publication.rules_version,
                ],
            )?;
            staged_rows += 1;
        }
    }

    if staged_rows != expected_aggregate_rows {
        bail!(
            "PostgreSQL staging loaded {staged_rows} aggregate rows, expected {expected_aggregate_rows}"
        )
    }

    let actual_staged_rows: i64 = transaction
        .query_one("SELECT COUNT(*) FROM comparison_stage", &[])?
        .get(0);
    if u64::try_from(actual_staged_rows)? != expected_aggregate_rows {
        bail!("PostgreSQL staging row count does not reconcile")
    }

    transaction.execute(
        "INSERT INTO gold.comparison_run (
            comparison_run_id, periodo_base, periodo_comparacao,
            base_silver_run_id, comparison_silver_run_id,
            base_gold_run_id, comparison_gold_run_id,
            code_version, comparison_rules_version, manifest_sha256, status
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'published')",
        &[
            &publication.comparison_run_id,
            &publication.base_period,
            &publication.comparison_period,
            &publication.base_silver_run_id,
            &publication.comparison_silver_run_id,
            &publication.base_gold_run_id,
            &publication.comparison_gold_run_id,
            &publication.code_version,
            &publication.rules_version,
            &publication.manifest_sha256,
        ],
    )?;
    let inserted_rows = transaction.execute(
        "INSERT INTO gold.fato_variacao_estabelecimentos (
            periodo_base, periodo_comparacao, categoria_diferenca,
            uf_base, uf_comparacao, municipio_rfb_base, municipio_rfb_comparacao,
            cnae_base, cnae_comparacao, natureza_base, natureza_comparacao,
            quantidade_chaves, ativos_base, ativos_comparacao,
            variacao_absoluta, variacao_percentual,
            comparison_run_id, comparison_rules_version
         ) SELECT
            periodo_base, periodo_comparacao, categoria_diferenca,
            uf_base, uf_comparacao, municipio_rfb_base, municipio_rfb_comparacao,
            cnae_base, cnae_comparacao, natureza_base, natureza_comparacao,
            quantidade_chaves, ativos_base, ativos_comparacao,
            variacao_absoluta, variacao_percentual,
            comparison_run_id, comparison_rules_version
         FROM comparison_stage",
        &[],
    )?;
    if u64::try_from(inserted_rows)? != expected_aggregate_rows {
        bail!("PostgreSQL final aggregate count does not reconcile")
    }

    transaction.execute(
        "INSERT INTO gold.comparison_publication (
            dataset, periodo_base, periodo_comparacao, comparison_run_id, published_at
         ) VALUES ('cnpj_establishments',$1,$2,$3,now())
         ON CONFLICT (dataset) DO UPDATE SET
            periodo_base=EXCLUDED.periodo_base,
            periodo_comparacao=EXCLUDED.periodo_comparacao,
            comparison_run_id=EXCLUDED.comparison_run_id,
            published_at=now()",
        &[
            &publication.base_period,
            &publication.comparison_period,
            &publication.comparison_run_id,
        ],
    )?;
    transaction.commit()?;
    Ok(())
}

fn int64_value(
    batch: &arrow_array::RecordBatch,
    column_name: &str,
    row_index: usize,
) -> Result<i64> {
    let column_index = batch.schema().index_of(column_name)?;
    let values = batch
        .column(column_index)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .context("absolute variation expected int64")?;
    Ok(values.value(row_index))
}

fn float64_value(
    batch: &arrow_array::RecordBatch,
    column_name: &str,
    row_index: usize,
) -> Result<Option<f64>> {
    let column_index = batch.schema().index_of(column_name)?;
    let values = batch
        .column(column_index)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .context("percentage variation expected float64")?;
    Ok(if values.is_null(row_index) {
        None
    } else {
        Some(values.value(row_index))
    })
}
