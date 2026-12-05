use std::{
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use anyhow::{Context, Result, bail};
use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use chrono::Utc;
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use postgres::{Client, NoTls};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tracing::info;

const GOLD_SCHEMA_VERSION: &str = "1";
const SOURCE: &str = "Receita Federal — Dados Abertos CNPJ";

#[derive(Debug, Serialize)]
struct GoldReport {
    gold_run_id: String,
    silver_run_id: String,
    publication: String,
    status: String,
    silver_rows: u64,
    active_rows: u64,
    distinct_active: u64,
    gold_rows: u64,
    unmapped_cnae_rows: u64,
    pending_municipality_rows: u64,
    source: String,
    universe: String,
    cnae_dimension: String,
    municipality_mapping: String,
    output_path: String,
    output_sha256: String,
    output_bytes: u64,
    manifest_sha256: String,
    silver_input_hashes: serde_json::Value,
}

pub fn run(
    lake: &Path,
    publication: &str,
    silver_run: &str,
    dry_run: bool,
    publish_postgres: bool,
) -> Result<()> {
    if dry_run && publish_postgres {
        bail!("--dry-run and --publish-postgres are mutually exclusive");
    }
    if silver_run.is_empty()
        || !silver_run
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        bail!("--silver-run must contain only ASCII letters, digits, '-' or '_'");
    }
    let universe = format!(
        "Estabelecimentos com situação cadastral ativa (02), fotografia {publication}, Nordeste"
    );
    let silver_dir = lake
        .join("silver/cnpj")
        .join(publication)
        .join(format!("run={silver_run}"));
    let manifest_path = silver_dir.join("silver_manifest.json");
    let manifest: serde_json::Value = serde_json::from_slice(
        &std::fs::read(&manifest_path)
            .with_context(|| format!("reading Silver manifest {}", manifest_path.display()))?,
    )?;
    if manifest.get("status").and_then(|v| v.as_str()) != Some("published")
        || manifest.get("publication").and_then(|v| v.as_str()) != Some(publication)
    {
        bail!("Silver manifest is not published for requested publication");
    }
    if manifest.get("silver_run_id").and_then(|v| v.as_str()) != Some(silver_run) {
        bail!("Silver manifest run ID does not match --silver-run");
    }
    if manifest.get("schema_version").and_then(|v| v.as_str()) != Some("1") {
        bail!("unsupported Silver schema version");
    }
    let parquet_files = discover_parquet(&silver_dir)?;
    if parquet_files.is_empty() {
        bail!("Silver run contains no Parquet artifacts")
    }
    let manifest_artifacts = manifest
        .get("artifacts")
        .and_then(|v| v.as_array())
        .context("Silver manifest has no artifact hashes")?;
    for artifact in manifest_artifacts {
        let relative = artifact
            .get("path")
            .and_then(|v| v.as_str())
            .context("invalid Silver artifact path")?;
        let expected = artifact
            .get("sha256")
            .and_then(|v| v.as_str())
            .context("invalid Silver artifact hash")?;
        let expected_size = artifact
            .get("size_bytes")
            .and_then(|v| v.as_u64())
            .context("invalid Silver artifact size")?;
        let path = silver_dir.join(relative);
        if !path.is_file()
            || std::fs::metadata(&path)?.len() != expected_size
            || hash_file(&path)? != expected
        {
            bail!("Silver artifact hash validation failed: {}", path.display())
        }
    }
    let gold_run = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let started = Instant::now();
    info!(
        event = "gold_cnpj_run_started",
        publication,
        gold_run_id = gold_run,
        silver_run_id = silver_run,
        input_files = parquet_files.len(),
        publish_postgres
    );
    let staging = lake
        .join("staging/gold/cnpj")
        .join(publication)
        .join(&gold_run);
    std::fs::create_dir_all(&staging)?;
    let work = Connection::open(staging.join("aggregate.sqlite"))?;
    work.execute_batch("CREATE TABLE establishment (cnpj14 TEXT PRIMARY KEY, uf TEXT NOT NULL, municipio_rfb TEXT NOT NULL, cnae_principal TEXT NOT NULL, natureza_juridica TEXT NOT NULL);")?;
    let mut silver_rows = 0u64;
    let mut active_rows = 0u64;
    for path in &parquet_files {
        let file_started = Instant::now();
        let file = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("unknown");
        let silver_rows_before = silver_rows;
        let active_rows_before = active_rows;
        let mut next_file_progress = 250_000u64;
        info!(
            event = "gold_cnpj_file_started",
            publication,
            gold_run_id = gold_run,
            file
        );
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
        for batch in reader {
            let batch = batch?;
            silver_rows += batch.num_rows() as u64;
            let col = |name: &str| -> Result<usize> {
                batch
                    .schema()
                    .index_of(name)
                    .with_context(|| format!("Silver schema missing {name}"))
            };
            let cnpj = string_col(&batch, col("cnpj14")?)?;
            let status = string_col(&batch, col("situacao_cadastral")?)?;
            let uf = string_col(&batch, col("uf")?)?;
            let municipality = string_col(&batch, col("municipio_rfb")?)?;
            let cnae = string_col(&batch, col("cnae_principal")?)?;
            let nature = string_col(&batch, col("natureza_juridica")?)?;
            let tx = work.unchecked_transaction()?;
            let mut lookup = tx.prepare_cached("SELECT uf,municipio_rfb,cnae_principal,natureza_juridica FROM establishment WHERE cnpj14=?1")?;
            let mut insert =
                tx.prepare_cached("INSERT INTO establishment VALUES (?1,?2,?3,?4,?5)")?;
            for i in 0..batch.num_rows() {
                if status.value(i) != "02" {
                    continue;
                }
                active_rows += 1;
                let key = cnpj.value(i);
                if !crate::domain::is_valid_cnpj14(key) {
                    bail!("invalid active CNPJ14 in {} row {}", path.display(), i + 1)
                }
                let vals = (
                    uf.value(i),
                    municipality.value(i),
                    cnae.value(i),
                    nature.value(i),
                );
                let existing: Option<(String, String, String, String)> = lookup
                    .query_row([key], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                    .optional()?;
                if let Some(old) = existing {
                    if old != (vals.0.into(), vals.1.into(), vals.2.into(), vals.3.into()) {
                        bail!("conflicting duplicate CNPJ14 {key}")
                    }
                } else {
                    insert.execute(params![key, vals.0, vals.1, vals.2, vals.3])?;
                }
            }
            drop(lookup);
            drop(insert);
            tx.commit()?;
            let file_rows = silver_rows - silver_rows_before;
            if file_rows >= next_file_progress {
                info!(
                    event = "gold_cnpj_file_progress",
                    publication,
                    gold_run_id = gold_run,
                    file,
                    rows_processed = file_rows,
                    active_rows = active_rows - active_rows_before
                );
                next_file_progress = (file_rows / 250_000 + 1) * 250_000;
            }
        }
        info!(
            event = "gold_cnpj_file_completed",
            publication,
            gold_run_id = gold_run,
            file,
            rows = silver_rows - silver_rows_before,
            active_rows = active_rows - active_rows_before,
            elapsed_ms = file_started.elapsed().as_millis() as u64
        );
    }
    let distinct_active: i64 =
        work.query_row("SELECT COUNT(*) FROM establishment", [], |r| r.get(0))?;
    if distinct_active as u64 != active_rows {
        bail!("active CNPJ14 duplicates detected: rows={active_rows}, distinct={distinct_active}");
    }
    let report_path = lake
        .join("reports/gold/cnpj")
        .join(publication)
        .join(format!("{gold_run}.json"));
    let out = staging.join("fato_estabelecimentos_ativos.parquet");
    let schema = Arc::new(gold_schema());
    let mut writer = ArrowWriter::try_new(
        File::create(&out)?,
        schema.clone(),
        Some(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .build(),
        ),
    )?;
    let mut statement=work.prepare("SELECT uf,municipio_rfb,cnae_principal,natureza_juridica,COUNT(*) FROM establishment GROUP BY uf,municipio_rfb,cnae_principal,natureza_juridica ORDER BY uf,municipio_rfb,cnae_principal,natureza_juridica")?;
    let rows = statement.query_map([], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, u64>(4)?,
        ))
    })?;
    let mut chunk: Vec<Vec<String>> = Vec::with_capacity(5000);
    let mut totals = std::collections::BTreeMap::<String, u64>::new();
    let mut gold_rows = 0u64;
    for row in rows {
        let (uf, municipio, cnae, natureza, count) = row?;
        *totals.entry(uf.clone()).or_default() += count;
        chunk.push(vec![
            publication.into(),
            uf,
            municipio,
            String::new(),
            "pendente".into(),
            cnae,
            String::new(),
            String::new(),
            natureza,
            count.to_string(),
            "unavailable".into(),
            String::new(),
            silver_run.into(),
            gold_run.clone(),
        ]);
        if chunk.len() == 5000 {
            gold_rows += chunk.len() as u64;
            write_gold(&mut writer, &schema, &chunk)?;
            chunk.clear();
        }
    }
    if !chunk.is_empty() {
        gold_rows += chunk.len() as u64;
        write_gold(&mut writer, &schema, &chunk)?;
    }
    writer.close()?;
    if totals.values().sum::<u64>() != distinct_active as u64 {
        bail!("Gold aggregate does not reconcile to distinct active total")
    }
    drop(statement);
    drop(work);
    std::fs::remove_file(staging.join("aggregate.sqlite"))?;
    let output_bytes = std::fs::metadata(&out)?.len();
    let output_sha256 = hash_file(&out)?;
    info!(
        event = "gold_cnpj_aggregation_completed",
        publication,
        gold_run_id = gold_run,
        silver_run_id = silver_run,
        silver_rows,
        active_rows,
        distinct_active,
        aggregate_rows = gold_rows,
        output_bytes,
        output_sha256
    );
    let mut report = GoldReport {
        gold_run_id: gold_run.clone(),
        silver_run_id: silver_run.into(),
        publication: publication.into(),
        status: if publish_postgres {
            "validating"
        } else {
            "validated"
        }
        .into(),
        silver_rows,
        active_rows,
        distinct_active: distinct_active as u64,
        gold_rows,
        unmapped_cnae_rows: distinct_active as u64,
        pending_municipality_rows: distinct_active as u64,
        source: SOURCE.into(),
        universe: universe.clone(),
        cnae_dimension: "unavailable; codes preserved without inference".into(),
        municipality_mapping: "pending; Receita code retained, IBGE null".into(),
        output_path: out.display().to_string(),
        output_sha256: output_sha256.clone(),
        output_bytes,
        manifest_sha256: String::new(),
        silver_input_hashes: manifest
            .get("input_hashes")
            .cloned()
            .unwrap_or(serde_json::json!([])),
    };
    let gold_manifest = serde_json::json!({
        "gold_run_id": gold_run,
        "publication": publication,
        "silver_run_id": silver_run,
        "schema_version": GOLD_SCHEMA_VERSION,
        "status": "validated",
        "source": SOURCE,
        "universe": universe,
        "active_cnpj14": distinct_active,
        "unmapped_cnae_rows": report.unmapped_cnae_rows,
        "pending_municipality_rows": report.pending_municipality_rows,
        "parquet_sha256": output_sha256,
        "parquet_bytes": output_bytes,
        "silver_input_hashes": report.silver_input_hashes.clone(),
        "cnae_dimension": "unavailable",
        "municipality_mapping": "pending"
    });
    std::fs::write(
        staging.join("gold_manifest.json"),
        serde_json::to_vec_pretty(&gold_manifest)?,
    )?;
    report.manifest_sha256 = hash_file(&staging.join("gold_manifest.json"))?;
    let destination = lake
        .join("gold/cnpj")
        .join(publication)
        .join(format!("run={gold_run}"));
    std::fs::create_dir_all(destination.parent().unwrap())?;
    if destination.exists() {
        bail!("Gold run already exists: {}", destination.display())
    }
    std::fs::rename(&staging, &destination)?;
    let final_report = GoldReport {
        output_path: destination
            .join("fato_estabelecimentos_ativos.parquet")
            .display()
            .to_string(),
        status: if publish_postgres {
            "published"
        } else {
            "validated"
        }
        .into(),
        ..report
    };
    if publish_postgres {
        publish(&final_report)?;
    }
    std::fs::create_dir_all(report_path.parent().unwrap())?;
    std::fs::write(&report_path, serde_json::to_vec_pretty(&final_report)?)?;
    info!(
        event = "gold_cnpj_run_completed",
        publication,
        gold_run_id = final_report.gold_run_id,
        silver_run_id = final_report.silver_run_id,
        status = final_report.status,
        distinct_active = final_report.distinct_active,
        aggregate_rows = final_report.gold_rows,
        output_bytes = final_report.output_bytes,
        output_sha256 = final_report.output_sha256,
        manifest_sha256 = final_report.manifest_sha256,
        report_path = %report_path.display(),
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(())
}

fn publish(report: &GoldReport) -> Result<()> {
    let started = Instant::now();
    info!(
        event = "gold_postgres_publish_started",
        publication = report.publication,
        gold_run_id = report.gold_run_id,
        expected_rows = report.gold_rows
    );
    let url =
        std::env::var("DATABASE_URL").context("DATABASE_URL is required for --publish-postgres")?;
    let mut client = Client::connect(&url, NoTls).context("connecting to PostgreSQL")?;
    client.batch_execute(include_str!("../../migrations/postgres/001_gold.sql"))?;
    client.batch_execute(include_str!(
        "../../migrations/postgres/002_gold_snapshot_history.sql"
    ))?;
    let mut tx = client.transaction()?;
    let path = Path::new(&report.output_path);
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;
    let insert=tx.prepare("INSERT INTO gold.fato_estabelecimentos_ativos(publication,uf,municipio_rfb,codigo_ibge7,status_mapeamento_municipio,cnae_principal,cnae_divisao,cnae_secao,natureza_juridica,quantidade_estabelecimentos,dimensao_cnae_versao,mapeamento_municipio_versao,silver_run_id,gold_run_id) VALUES ($1,$2,$3,NULL,'pendente',$4,NULL,NULL,$5,$6,'unavailable',NULL,$7,$8) ON CONFLICT DO NOTHING")?;
    let mut inserted = 0u64;
    let mut processed_rows = 0u64;
    let mut next_progress = 10_000u64;
    for batch in reader {
        let batch = batch?;
        for i in 0..batch.num_rows() {
            let s = |n: &str| -> Result<&str> {
                let ix = batch.schema().index_of(n)?;
                Ok(batch
                    .column(ix)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("expected string Parquet column")?
                    .value(i))
            };
            let count_ix = batch.schema().index_of("quantidade_estabelecimentos")?;
            let count = batch
                .column(count_ix)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .context("expected uint64 count")?
                .value(i);
            let postgres_count = i64::try_from(count).context("count exceeds PostgreSQL BIGINT")?;
            inserted += tx.execute(
                &insert,
                &[
                    &s("publicacao")?,
                    &s("uf")?,
                    &s("municipio_rfb")?,
                    &s("cnae_principal")?,
                    &s("natureza_juridica")?,
                    &postgres_count,
                    &report.silver_run_id,
                    &report.gold_run_id,
                ],
            )?;
        }
        processed_rows += batch.num_rows() as u64;
        if processed_rows >= next_progress {
            info!(
                event = "gold_postgres_publish_progress",
                publication = report.publication,
                gold_run_id = report.gold_run_id,
                rows_processed = processed_rows,
                rows_inserted = inserted
            );
            next_progress = (processed_rows / 10_000 + 1) * 10_000;
        }
    }
    if inserted != report.gold_rows {
        bail!(
            "PostgreSQL loaded {inserted} rows, expected {}",
            report.gold_rows
        )
    }
    tx.execute("INSERT INTO gold.run_metadata(gold_run_id,publication,silver_run_id,code_version,schema_version,row_count,manifest_sha256,status,source,universe) VALUES($1,$2,$3,'0.1.0',$4,$5,$6,'published',$7,$8) ON CONFLICT(gold_run_id) DO NOTHING",&[&report.gold_run_id,&report.publication,&report.silver_run_id,&GOLD_SCHEMA_VERSION,&(report.gold_rows as i64),&report.manifest_sha256,&report.source,&report.universe])?;
    tx.execute("INSERT INTO gold.dataset_publication(dataset,publication,gold_run_id,source,universe) VALUES('cnpj_active_establishments',$1,$2,$3,$4) ON CONFLICT(dataset,publication) DO UPDATE SET gold_run_id=EXCLUDED.gold_run_id,published_at=now(),source=EXCLUDED.source,universe=EXCLUDED.universe",&[&report.publication,&report.gold_run_id,&report.source,&report.universe])?;
    tx.commit()?;
    info!(
        event = "gold_postgres_publish_completed",
        publication = report.publication,
        gold_run_id = report.gold_run_id,
        rows_processed = processed_rows,
        rows_inserted = inserted,
        elapsed_ms = started.elapsed().as_millis() as u64
    );
    Ok(())
}

fn discover_parquet(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            files.extend(discover_parquet(&entry.path())?)
        } else if entry.path().extension().is_some_and(|e| e == "parquet") {
            files.push(entry.path())
        }
    }
    files.sort();
    Ok(files)
}
fn string_col(batch: &RecordBatch, index: usize) -> Result<&StringArray> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected UTF-8 string column")
}
fn gold_schema() -> Schema {
    Schema::new(vec![
        Field::new("publicacao", DataType::Utf8, false),
        Field::new("uf", DataType::Utf8, false),
        Field::new("municipio_rfb", DataType::Utf8, false),
        Field::new("codigo_ibge7", DataType::Utf8, true),
        Field::new("status_mapeamento_municipio", DataType::Utf8, false),
        Field::new("cnae_principal", DataType::Utf8, false),
        Field::new("cnae_divisao", DataType::Utf8, true),
        Field::new("cnae_secao", DataType::Utf8, true),
        Field::new("natureza_juridica", DataType::Utf8, false),
        Field::new("quantidade_estabelecimentos", DataType::UInt64, false),
        Field::new("dimensao_cnae_versao", DataType::Utf8, false),
        Field::new("mapeamento_municipio_versao", DataType::Utf8, true),
        Field::new("silver_run_id", DataType::Utf8, false),
        Field::new("gold_run_id", DataType::Utf8, false),
    ])
}
fn write_gold(
    writer: &mut ArrowWriter<File>,
    schema: &Arc<Schema>,
    rows: &[Vec<String>],
) -> Result<()> {
    let str_cols = [0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13];
    let mut cols: Vec<Option<ArrayRef>> = vec![None; 14];
    for i in str_cols {
        cols[i] = Some(Arc::new(StringArray::from(
            rows.iter()
                .map(|r| {
                    if r[i].is_empty() {
                        None
                    } else {
                        Some(r[i].as_str())
                    }
                })
                .collect::<Vec<_>>(),
        )))
    }
    cols[9] = Some(Arc::new(UInt64Array::from(
        rows.iter()
            .map(|r| r[9].parse::<u64>())
            .collect::<std::result::Result<Vec<_>, _>>()?,
    )));
    writer.write(&RecordBatch::try_new(
        schema.clone(),
        cols.into_iter().map(Option::unwrap).collect(),
    )?)?;
    Ok(())
}
fn hash_file(path: &Path) -> Result<String> {
    let mut f = File::open(path)?;
    let mut h = Sha256::new();
    std::io::copy(&mut f, &mut ShaWriter(&mut h))?;
    Ok(format!("{:x}", h.finalize()))
}
struct ShaWriter<'a>(&'a mut Sha256);
impl std::io::Write for ShaWriter<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.update(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;

    #[test]
    fn aggregates_only_active_unique_establishments_and_writes_gold() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "iris-gold-test-{}",
            Utc::now().timestamp_nanos_opt().unwrap_or_default()
        ));
        let silver = root.join("silver/cnpj/2026-11/run=silver-fixture/uf=AL");
        std::fs::create_dir_all(&silver)?;
        let schema = Arc::new(Schema::new(
            vec![
                "publicacao",
                "cnpj14",
                "situacao_cadastral",
                "uf",
                "municipio_rfb",
                "cnae_principal",
                "natureza_juridica",
            ]
            .into_iter()
            .map(|n| Field::new(n, DataType::Utf8, false))
            .collect::<Vec<_>>(),
        ));
        let values: [&[&str]; 7] = [
            &["2026-11", "2026-11", "2026-11"],
            &["00000001000101", "00000001000102", "00000001000103"],
            &["02", "02", "01"],
            &["AL", "AL", "AL"],
            &["0001", "0001", "0001"],
            &["6201501", "6201501", "6201501"],
            &["0001", "0001", "0001"],
        ];
        let arrays = values
            .iter()
            .map(|column| Arc::new(StringArray::from(column.to_vec())) as ArrayRef)
            .collect();
        let parquet_path = silver.join("part.parquet");
        let mut writer = ArrowWriter::try_new(File::create(&parquet_path)?, schema.clone(), None)?;
        writer.write(&RecordBatch::try_new(schema, arrays)?)?;
        writer.close()?;
        let hash = hash_file(&parquet_path)?;
        let bytes = std::fs::metadata(&parquet_path)?.len();
        let manifest = serde_json::json!({"silver_run_id":"silver-fixture","publication":"2026-11","status":"published","schema_version":"1","artifacts":[{"path":"uf=AL/part.parquet","sha256":hash,"size_bytes":bytes}]});
        std::fs::write(
            root.join("silver/cnpj/2026-11/run=silver-fixture/silver_manifest.json"),
            serde_json::to_vec(&manifest)?,
        )?;
        run(&root, "2026-11", "silver-fixture", true, false)?;
        let reports = root.join("reports/gold/cnpj/2026-11");
        let report = std::fs::read_dir(reports)?
            .next()
            .context("Gold report missing")??;
        let parsed: serde_json::Value = serde_json::from_slice(&std::fs::read(report.path())?)?;
        assert_eq!(parsed["distinct_active"], 2);
        assert_eq!(parsed["gold_rows"], 1);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
